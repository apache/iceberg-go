// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package io

import (
	"bytes"
	"context"
	"io"
	"io/fs"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	memBuckets   = map[string]*MemFS{}
	memBucketsMu sync.Mutex
	nextMemFSID  atomic.Uint64
)

func openOrCreateMemBucket(bucket string) *MemFS {
	memBucketsMu.Lock()
	defer memBucketsMu.Unlock()
	if b, ok := memBuckets[bucket]; ok {
		return b
	}
	b := NewMemFS()
	memBuckets[bucket] = b

	return b
}

func init() {
	MustRegister("mem", func(_ context.Context, parsed *url.URL, _ map[string]string) (IO, error) {
		return openOrCreateMemBucket(parsed.Host), nil
	})
}

// MemFS is a simple in-memory IO implementation used for testing and lightweight workloads.
// Files are stored per named bucket and persist for the lifetime of the process.
// Use the "mem://bucket/path" URI scheme to access files.
type MemFS struct {
	mu    sync.RWMutex
	id    uint64
	files map[string][]byte // immutable snapshots, keyed by full URI
}

var _ StorageIdentityIO = (*MemFS)(nil)

// NewMemFS creates an initialized MemFS ready for use.
func NewMemFS() *MemFS {
	return &MemFS{files: map[string][]byte{}}
}

func (m *MemFS) StorageIdentity() (string, error) {
	m.mu.Lock()
	if m.id == 0 {
		m.id = nextMemFSID.Add(1)
	}
	id := m.id
	m.mu.Unlock()

	return "mem:" + strconv.FormatUint(id, 10), nil
}

func (m *MemFS) Open(_ context.Context, name string) (File, error) {
	m.mu.RLock()
	data, ok := m.files[name]
	m.mu.RUnlock()
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}

	// WriteFile stores a copy that is never mutated. Replacing or removing
	// a path does not change the bytes held by an already-open reader.
	return &memFile{data: data, name: path.Base(name)}, nil
}

func (m *MemFS) Remove(_ context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.files[name]; !ok {
		return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
	}

	delete(m.files, name)

	return nil
}

// Create opens a writer for name. Write sequentially and finish writing before
// closing. Multiple callers may close the writer concurrently. Every Close
// returns the first call's result. The first Close releases buffered data
// whether publishing succeeds or fails.
func (m *MemFS) Create(ctx context.Context, name string) (FileWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &memWriter{fs: m, name: name, ctx: ctx}, nil
}

func (m *MemFS) WriteFile(ctx context.Context, name string, content []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cp := make([]byte, len(content))
	copy(cp, content)
	m.mu.Lock()
	m.files[name] = cp
	m.mu.Unlock()

	return nil
}

func (m *MemFS) WalkDir(ctx context.Context, root string, fn fs.WalkDirFunc) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	type walkEntry struct {
		path  string
		size  int64
		isDir bool
	}

	root = strings.TrimRight(root, "/")

	m.mu.RLock()
	entriesByPath := make(map[string]walkEntry)
	addEntry := func(entry walkEntry) {
		current, exists := entriesByPath[entry.path]
		if !exists || (!entry.isDir && current.isDir) {
			entriesByPath[entry.path] = entry
		}
	}
	for key, data := range m.files {
		if err := ctx.Err(); err != nil {
			m.mu.RUnlock()

			return err
		}

		if !memPathInRoot(key, root) {
			continue
		}

		if key == root {
			addEntry(walkEntry{path: key, size: int64(len(data))})

			continue
		}

		addEntry(walkEntry{path: root, isDir: true})
		relative := strings.TrimPrefix(key, root+"/")
		// Keep empty-root paths relative (e.g. "/a/b" is walked as "a/b").
		filePath, start := relative, 0
		if root != "" {
			filePath = key
			start = len(key) - len(relative)
		}
		for i := range len(relative) {
			if relative[i] == '/' {
				addEntry(walkEntry{path: filePath[:start+i], isDir: true})
			}
		}
		addEntry(walkEntry{path: filePath, size: int64(len(data))})
	}
	m.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	if len(entriesByPath) == 0 {
		err := fn(root, nil, &fs.PathError{Op: "lstat", Path: root, Err: fs.ErrNotExist})
		if err == fs.SkipDir || err == fs.SkipAll {
			return nil
		}

		return err
	}
	if rootEntry, ok := entriesByPath[root]; ok && !rootEntry.isDir {
		entriesByPath = map[string]walkEntry{root: rootEntry}
	}

	paths := make([]string, 0, len(entriesByPath))
	for entryPath := range entriesByPath {
		if err := ctx.Err(); err != nil {
			return err
		}

		paths = append(paths, entryPath)
	}
	sort.Slice(paths, func(i, j int) bool {
		return memWalkPathLess(root, paths[i], paths[j])
	})
	if err := ctx.Err(); err != nil {
		return err
	}

	var skipPrefix string
	for _, entryPath := range paths {
		if err := ctx.Err(); err != nil {
			return err
		}

		if skipPrefix != "" && strings.HasPrefix(entryPath, skipPrefix) {
			continue
		}

		entry := entriesByPath[entryPath]
		info := &memFileInfo{name: path.Base(entry.path), size: entry.size, isDir: entry.isDir}
		err := fn(entry.path, fs.FileInfoToDirEntry(info), nil)
		switch err {
		case nil:
		case fs.SkipAll:
			return nil
		case fs.SkipDir:
			if entry.isDir {
				skipPrefix = entry.path + "/"
			} else {
				skipPrefix = path.Dir(entry.path) + "/"
			}
		default:
			return err
		}
	}

	return nil
}

func memPathInRoot(path, root string) bool {
	return root == "" || path == root || strings.HasPrefix(path, root+"/")
}

func memWalkPathLess(root, left, right string) bool {
	if left == root {
		return true
	}
	if right == root {
		return false
	}

	left = strings.TrimPrefix(strings.TrimPrefix(left, root), "/")
	right = strings.TrimPrefix(strings.TrimPrefix(right, root), "/")
	for {
		leftEnd := strings.IndexByte(left, '/')
		rightEnd := strings.IndexByte(right, '/')

		leftPart, rightPart := left, right
		if leftEnd >= 0 {
			leftPart = left[:leftEnd]
		}
		if rightEnd >= 0 {
			rightPart = right[:rightEnd]
		}

		if leftPart != rightPart {
			return leftPart < rightPart
		}
		if leftEnd < 0 || rightEnd < 0 {
			return leftEnd < 0 && rightEnd >= 0
		}

		left = left[leftEnd+1:]
		right = right[rightEnd+1:]
	}
}

type memFile struct {
	data []byte
	name string
	pos  int64
}

func (f *memFile) Read(p []byte) (int, error) {
	if f.pos >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[f.pos:])
	f.pos += int64(n)

	return n, nil
}

func (f *memFile) Seek(offset int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = f.pos + offset
	case io.SeekEnd:
		abs = int64(len(f.data)) + offset
	default:
		return 0, &fs.PathError{Op: "seek", Path: f.name, Err: fs.ErrInvalid}
	}
	if abs < 0 {
		return 0, &fs.PathError{Op: "seek", Path: f.name, Err: fs.ErrInvalid}
	}
	f.pos = abs

	return f.pos, nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, &fs.PathError{Op: "readat", Path: f.name, Err: fs.ErrInvalid}
	}
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[off:])
	if n < len(p) {
		return n, io.EOF
	}

	return n, nil
}

func (f *memFile) Close() error { return nil }

func (f *memFile) Stat() (fs.FileInfo, error) {
	return &memFileInfo{name: f.name, size: int64(len(f.data))}, nil
}

type memFileInfo struct {
	name  string
	size  int64
	isDir bool
}

func (fi *memFileInfo) Name() string { return fi.name }
func (fi *memFileInfo) Size() int64  { return fi.size }
func (fi *memFileInfo) Mode() fs.FileMode {
	if fi.isDir {
		return fs.ModeDir
	}

	return 0
}
func (fi *memFileInfo) ModTime() time.Time { return time.Time{} }
func (fi *memFileInfo) IsDir() bool        { return fi.isDir }
func (fi *memFileInfo) Sys() any           { return nil }

type memWriter struct {
	fs        *MemFS
	name      string
	ctx       context.Context
	buf       bytes.Buffer
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

func (w *memWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, &fs.PathError{Op: "write", Path: w.name, Err: fs.ErrClosed}
	}

	return w.buf.Write(p)
}

func (w *memWriter) ReadFrom(r io.Reader) (int64, error) {
	if w.closed {
		return 0, &fs.PathError{Op: "readfrom", Path: w.name, Err: fs.ErrClosed}
	}

	return w.buf.ReadFrom(r)
}

func (w *memWriter) Close() error {
	w.closeOnce.Do(func() {
		w.closed = true
		w.closeErr = w.fs.WriteFile(w.ctx, w.name, w.buf.Bytes())
		w.buf = bytes.Buffer{}
	})

	return w.closeErr
}
