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

// Package blobfs implements the iceberg-go/io FileIO interfaces on top of a gocloud.dev blob bucket.
// It links no cloud SDK of its own.
// The backend packages under io/gocloud each supply a bucket for their cloud.
package blobfs

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	pathpkg "path"
	"slices"
	"strings"
	"sync"
	"time"

	icebergio "github.com/apache/iceberg-go/io"
	"gocloud.dev/blob"
	"gocloud.dev/gcerrors"
)

// blobOpenFile describes a single open blob as a File.
// It implements the iceberg-go/io.File interface.
// It is based on gocloud.dev/blob.iofsOpenFile which:
// - Doesn't support the `io.ReaderAt` interface
// - Is not externally accessible, so copied here
type blobOpenFile struct {
	*blob.Reader

	name, key string
	b         *fileIO
	ctx       context.Context
}

func (f *blobOpenFile) ReadAt(p []byte, off int64) (n int, err error) {
	var rdr io.ReadCloser
	if f.b.newRangeReader != nil {
		rdr, err = f.b.newRangeReader(f.ctx, f.key, off, int64(len(p)))
	} else {
		rdr, err = f.b.NewRangeReader(f.ctx, f.key, off, int64(len(p)), nil)
	}
	if err != nil {
		return 0, err
	}
	// not using internal.CheckedClose due to import cycle
	defer func() { err = errors.Join(err, rdr.Close()) }()

	return io.ReadFull(rdr, p)
}

// Functions to implement the `Stat()` function in the `io/fs.File` interface

func (f *blobOpenFile) Name() string               { return f.name }
func (f *blobOpenFile) Mode() fs.FileMode          { return fs.ModeIrregular }
func (f *blobOpenFile) Sys() any                   { return f.b }
func (f *blobOpenFile) IsDir() bool                { return false }
func (f *blobOpenFile) Stat() (fs.FileInfo, error) { return f, nil }

// KeyExtractor extracts the object key from an input path.
type KeyExtractor func(path string) (string, error)

// ErrEmptyObjectKey is returned by object location extractors when a URI names
// a bucket or container but no object key within it.
var ErrEmptyObjectKey = errors.New("object key is empty")

// ErrUnsupportedObjectAuthority is returned when this single-bucket FileIO is
// asked to access a URI for another bucket or container. Load a FileIO for that
// URI to access it; this backend does not route across authorities.
var ErrUnsupportedObjectAuthority = errors.New("object URI authority is not supported by this FileIO")

// ObjectLocation is a parsed object-store URI:
// the scheme, the authority owning the object, and the object key within that authority.
type ObjectLocation struct {
	scheme       string
	authority    string
	key          string
	uriPrefix    string
	hasAuthority bool
}

func splitObjectLocation(location string) (ObjectLocation, error) {
	scheme, rest, ok := strings.Cut(location, "://")
	if !ok {
		return ObjectLocation{key: location}, nil
	}

	authorityEnd := strings.IndexAny(rest, "/?#")
	if authorityEnd == -1 {
		authorityEnd = len(rest)
	}

	authority := rest[:authorityEnd]
	if authority == "" {
		return ObjectLocation{}, fmt.Errorf("URI authority is empty: %s", location)
	}

	key := ""
	if authorityEnd < len(rest) {
		if rest[authorityEnd] != '/' {
			return ObjectLocation{}, fmt.Errorf("URI authority %q must be followed by an object path: %s",
				authority, location)
		}

		// Keep object keys raw. Cloud object names are opaque strings, so this
		// intentionally does not URL-unescape literal %, spaces, ? or #.
		key = strings.TrimPrefix(rest[authorityEnd:], "/")
	}

	return NewObjectLocation(scheme, authority, key), nil
}

// Scheme returns the URI scheme, empty for a location parsed from a bare key.
func (o ObjectLocation) Scheme() string { return o.scheme }

// Authority returns the bucket or container owning the object,
// empty for a location parsed from a bare key.
func (o ObjectLocation) Authority() string { return o.authority }

// Key returns the object key within the authority.
func (o ObjectLocation) Key() string { return o.key }

// NewObjectLocation builds a location for a URI carrying an explicit authority.
// Backends parsing their own URI grammar use it so the URI prefix stays
// consistent with the scheme and authority they parsed.
func NewObjectLocation(scheme, authority, key string) ObjectLocation {
	return ObjectLocation{
		scheme:       scheme,
		authority:    authority,
		key:          key,
		uriPrefix:    scheme + "://" + authority + "/",
		hasAuthority: true,
	}
}

// ObjectLocationExtractor resolves an input path to the object location this
// FileIO acts on, rejecting paths belonging to another authority.
type ObjectLocationExtractor func(location string) (ObjectLocation, error)

// KeyExtractorFromObjectLocation adapts an extractor to a KeyExtractor by
// keeping only the object key.
func KeyExtractorFromObjectLocation(extract ObjectLocationExtractor) KeyExtractor {
	return func(location string) (string, error) {
		parsed, err := extract(location)
		if err != nil {
			return "", err
		}

		return parsed.key, nil
	}
}

// DefaultObjectLocationExtractor extracts locations from URIs of the form scheme://bucket/key,
// accepting only the given schemes and bucket.
func DefaultObjectLocationExtractor(bucketName string, allowedSchemes ...string) ObjectLocationExtractor {
	return func(location string) (ObjectLocation, error) {
		parsed, err := splitObjectLocation(location)
		if err != nil {
			return ObjectLocation{}, err
		}

		if parsed.hasAuthority {
			if len(allowedSchemes) > 0 && !slices.Contains(allowedSchemes, parsed.scheme) {
				return ObjectLocation{}, fmt.Errorf("URI scheme %q is not supported by this FileIO (allowed: %s): %s",
					parsed.scheme, strings.Join(allowedSchemes, ", "), location)
			}
			if parsed.authority != bucketName {
				return ObjectLocation{}, fmt.Errorf("%w: URI authority %q does not match configured authority %q",
					ErrUnsupportedObjectAuthority,
					parsed.authority, bucketName)
			}
		} else {
			parsed.key = strings.TrimPrefix(location, bucketName+"/")
		}

		if parsed.key == "" {
			return parsed, fmt.Errorf("%w: %s", ErrEmptyObjectKey, location)
		}

		return parsed, nil
	}
}

// defaultKeyExtractor extracts the object key by removing the scheme and bucket name from the URI.
// e.g., s3://bucket/path/file -> path/file.
func defaultKeyExtractor(bucketName string, allowedSchemes ...string) KeyExtractor {
	return KeyExtractorFromObjectLocation(DefaultObjectLocationExtractor(bucketName, allowedSchemes...))
}

// FileIO is the iceberg-go/io implementation backed by a gocloud.dev bucket.
// Close closes the bucket passed to New.
type FileIO interface {
	icebergio.ReadFileIO
	icebergio.WriteFileIO
	icebergio.ListableIO
	icebergio.BulkRemovableIO
	icebergio.StatIO
	icebergio.RenameIO
	icebergio.RenameNoReplaceIO
	icebergio.RemoveAllIO
	icebergio.MkdirAllIO
	io.Closer
}

// Option configures a FileIO created by NewWithOptions.
type Option func(*fileIO)

// BatchDeleter deletes normalized object keys from the underlying bucket in
// batches. Implementations must make a best-effort attempt to delete all keys,
// treat missing keys as deleted, and return the keys confirmed deleted along
// with any joined error for failed keys.
type BatchDeleter func(ctx context.Context, keys []string) (deleted []string, err error)

// WithBatchDeleter configures DeleteFiles to delegate key deletion to fn
// instead of issuing per-key Bucket.Delete calls. A nil fn leaves the default
// behavior unchanged.
func WithBatchDeleter(fn BatchDeleter) Option {
	return func(bfs *fileIO) {
		bfs.batchDeleter = fn
	}
}

type fileIO struct {
	*blob.Bucket

	extractObject ObjectLocationExtractor
	ctx           context.Context
	batchDeleter  BatchDeleter

	closeMu sync.RWMutex
	closed  bool

	// newRangeReader is an optional hook for testing.
	// It allows injecting a mock reader to verify Close calls.
	newRangeReader func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
}

func (bfs *fileIO) Close() error {
	bfs.closeMu.Lock()
	bfs.closed = true
	err := bfs.Bucket.Close()
	bfs.closeMu.Unlock()

	return err
}

var _ FileIO = (*fileIO)(nil)

// deleteFilesMaxConcurrency bounds the number of in-flight object-store
// deletes without creating one goroutine per path for large cleanup jobs.
const deleteFilesMaxConcurrency = 16

type blobFileInfo struct {
	name    string
	size    int64
	mode    fs.FileMode
	modTime time.Time
	sys     any
}

// blobFileInfo implements the fs.FileInfo interface for a blob object
var _ fs.FileInfo = (*blobFileInfo)(nil)

func (f blobFileInfo) Name() string       { return f.name }
func (f blobFileInfo) Size() int64        { return f.size }
func (f blobFileInfo) Mode() fs.FileMode  { return f.mode }
func (f blobFileInfo) ModTime() time.Time { return f.modTime }
func (f blobFileInfo) IsDir() bool        { return f.mode.IsDir() }
func (f blobFileInfo) Sys() any           { return f.sys }

// preprocess returns the object key from an input path
func (bfs *fileIO) preprocess(path string) (string, error) {
	location, err := bfs.resolveLocation(path)
	if err != nil {
		return "", err
	}

	return location.key, nil
}

// blobErrToFsErr converts a gocloud blob error to an error from the fs package; this is
// necessary for comply with certain iceberg-go/io interface functions that expect fs.ErrNotExist
// for missing files, rather than the gocloud error.
func blobErrToFsErr(op, name string, err error) error {
	if gcerrors.Code(err) == gcerrors.NotFound {
		err = fs.ErrNotExist
	}

	return &fs.PathError{Op: op, Path: name, Err: err}
}

// directoryMarker turns a key into a string which can be interpreted as a directory marker
// for path based operations
func directoryMarker(key string) string {
	key = strings.TrimRight(key, "/")
	if key == "" {
		return ""
	}

	return key + "/"
}

// directoryName returns the last component of a key, which is interpreted as the directory name
func directoryName(key string) string {
	key = strings.TrimRight(key, "/")
	if key == "" {
		return "."
	}

	return pathpkg.Base(key)
}

func (bfs *fileIO) Open(_ context.Context, path string) (icebergio.File, error) {
	// The returned File is read after Open returns, so its reads stay bound to
	// the FileIO's lifetime context (bfs.ctx) rather than this per-call ctx.
	originalPath := path
	var err error
	path, err = bfs.preprocess(path)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: originalPath, Err: err}
	}
	if !fs.ValidPath(path) {
		return nil, &fs.PathError{Op: "open", Path: originalPath, Err: fs.ErrInvalid}
	}

	key, name := path, pathpkg.Base(path)

	r, err := bfs.NewReader(bfs.ctx, key, nil)
	if err != nil {
		return nil, blobErrToFsErr("open", originalPath, err)
	}

	return &blobOpenFile{Reader: r, name: name, key: key, b: bfs, ctx: bfs.ctx}, nil
}

func (bfs *fileIO) Remove(ctx context.Context, name string) error {
	key, err := bfs.preprocess(name)
	if err != nil {
		return &fs.PathError{Op: "remove", Path: name, Err: err}
	}

	if err := bfs.Delete(ctx, key); err != nil {
		if gcerrors.Code(err) == gcerrors.NotFound {
			marker := directoryMarker(key)
			if marker != "" {
				if markerErr := bfs.Delete(ctx, marker); markerErr == nil {
					return nil
				} else if gcerrors.Code(markerErr) != gcerrors.NotFound {
					return &fs.PathError{Op: "remove", Path: name, Err: markerErr}
				}
			}

			err = fs.ErrNotExist
		}

		return &fs.PathError{Op: "remove", Path: name, Err: err}
	}

	return nil
}

func (bfs *fileIO) WriteFile(ctx context.Context, name string, content []byte) error {
	key, err := bfs.preprocess(name)
	if err != nil {
		return &fs.PathError{Op: "write file", Path: name, Err: err}
	}

	return bfs.Upload(ctx, key, bytes.NewReader(content), &blob.WriterOptions{
		ContentType: defaultUploadContentType,
	})
}

// Create returns a writer that overwrites the blob stored at name.
//
// The caller must call Close on the returned writer, even if the write is
// aborted.
func (bfs *fileIO) Create(ctx context.Context, name string) (icebergio.FileWriter, error) {
	key, err := bfs.preprocess(name)
	if err != nil {
		return nil, &fs.PathError{Op: "new writer", Path: name, Err: err}
	}
	if !fs.ValidPath(key) {
		return nil, &fs.PathError{Op: "new writer", Path: name, Err: fs.ErrInvalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &writer{
		ctx:  ctx,
		name: key,
		b:    bfs,
		buf:  getUploadBuf(),
	}, nil
}

// New returns a FileIO backed by bucket,
// using extractObject to map input paths to object keys within it.
func New(ctx context.Context, bucket *blob.Bucket, extractObject ObjectLocationExtractor) FileIO {
	return NewWithOptions(ctx, bucket, extractObject)
}

// NewWithOptions returns a FileIO backed by bucket, applying opts to customize
// backend-specific behavior such as batched deletions.
func NewWithOptions(ctx context.Context, bucket *blob.Bucket, extractObject ObjectLocationExtractor, opts ...Option) FileIO {
	bfs := &fileIO{Bucket: bucket, extractObject: extractObject, ctx: ctx}
	for _, opt := range opts {
		if opt != nil {
			opt(bfs)
		}
	}

	return bfs
}

func (bfs *fileIO) resolveLocation(root string) (ObjectLocation, error) {
	if bfs.extractObject == nil {
		return ObjectLocation{}, errors.New("blob file IO missing object location extractor")
	}

	return bfs.extractObject(root)
}

func walkedURIPath(location ObjectLocation, walked string) string {
	if walked == "." {
		return location.uriPrefix
	}

	if walked == "" {
		return location.uriPrefix
	}

	return location.uriPrefix + walked
}

// walkFS walks a bucket for fs.WalkDir, treating any key with children as a directory,
// so the 0-byte directory blobs of ADLS hierarchical namespaces (OneLake) aren't files.
type walkFS struct {
	bfs *fileIO
	ctx context.Context
}

var (
	_ fs.StatFS    = walkFS{}
	_ fs.ReadDirFS = walkFS{}
)

func (w walkFS) Open(name string) (fs.File, error) { return w.bfs.Bucket.Open(name) }

func (w walkFS) Stat(name string) (fs.FileInfo, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrInvalid}
	}

	if name == "." {
		return walkDirEntry{name: "."}, nil
	}

	// One child is enough to make name a directory, so fetch a single key.
	children, _, err := w.bfs.ListPage(w.ctx, blob.FirstPageToken, 1, &blob.ListOptions{Prefix: name + "/"})
	if err != nil {
		return nil, blobErrToFsErr("stat", name, err)
	}
	if len(children) > 0 {
		return walkDirEntry{name: pathpkg.Base(name)}, nil
	}

	attrs, err := w.bfs.Attributes(w.ctx, name)
	if err != nil {
		return nil, blobErrToFsErr("stat", name, err)
	}

	return blobFileInfo{
		name:    pathpkg.Base(name),
		size:    attrs.Size,
		mode:    fs.ModeIrregular,
		modTime: attrs.ModTime,
		sys:     attrs,
	}, nil
}

// ReadDir lists the children of name. A directory with nothing under it reads as empty:
// an ADLS hierarchical namespace lists a directory after its last object is deleted.
func (w walkFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrInvalid}
	}

	prefix := ""
	if name != "." {
		prefix = name + "/"
	}

	var files []*blob.ListObject
	dirs := map[string]bool{}
	iter := w.bfs.List(&blob.ListOptions{Prefix: prefix, Delimiter: "/"})
	for {
		obj, err := iter.Next(w.ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, blobErrToFsErr("readdir", name, err)
		}

		if obj.Key == prefix {
			// The "name/" marker of the directory being read, not a child of it.
			continue
		}

		if obj.IsDir {
			dirs[strings.TrimSuffix(strings.TrimPrefix(obj.Key, prefix), "/")] = true
		} else {
			files = append(files, obj)
		}
	}

	entries := make([]fs.DirEntry, 0, len(dirs)+len(files))
	for child := range dirs {
		entries = append(entries, walkDirEntry{name: child})
	}
	for _, obj := range files {
		child := strings.TrimPrefix(obj.Key, prefix)
		if obj.Size == 0 && dirs[child] {
			// A hierarchical-namespace blob for a child directory. An empty directory's blob
			// can't be told apart without hdi_isfolder metadata, so it stays a 0-byte file.
			continue
		}

		entries = append(entries, walkFileEntry{blobFileInfo{
			name:    pathpkg.Base(obj.Key),
			size:    obj.Size,
			mode:    fs.ModeIrregular,
			modTime: obj.ModTime,
			sys:     obj,
		}})
	}

	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })

	return entries, nil
}

// walkDirEntry is a directory found by walkFS. It implements fs.FileInfo and
// fs.DirEntry.
type walkDirEntry struct{ name string }

func (d walkDirEntry) Name() string               { return d.name }
func (d walkDirEntry) Size() int64                { return 0 }
func (d walkDirEntry) Mode() fs.FileMode          { return fs.ModeDir }
func (d walkDirEntry) Type() fs.FileMode          { return fs.ModeDir }
func (d walkDirEntry) ModTime() time.Time         { return time.Time{} }
func (d walkDirEntry) IsDir() bool                { return true }
func (d walkDirEntry) Sys() any                   { return nil }
func (d walkDirEntry) Info() (fs.FileInfo, error) { return d, nil }

// walkFileEntry is an object found by walkFS. Its Info().Sys() is the
// *blob.ListObject it was listed from.
type walkFileEntry struct{ blobFileInfo }

func (f walkFileEntry) Type() fs.FileMode          { return f.mode.Type() }
func (f walkFileEntry) Info() (fs.FileInfo, error) { return f.blobFileInfo, nil }

func (bfs *fileIO) WalkDir(ctx context.Context, root string, fn fs.WalkDirFunc) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	location, err := bfs.resolveLocation(root)
	var walkPath string
	if err != nil {
		if !errors.Is(err, ErrEmptyObjectKey) {
			return &fs.PathError{Op: "walk dir", Path: root, Err: err}
		}

		walkPath = "."
	} else {
		// fs.WalkDir rejects a path with a trailing slash, and a directory
		// root is often written with one.
		walkPath = strings.TrimRight(location.key, "/")
		if walkPath == "" {
			walkPath = "."
		}
	}

	return fs.WalkDir(walkFS{bfs: bfs, ctx: ctx}, walkPath, func(path string, d fs.DirEntry, err error) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		if location.hasAuthority {
			path = walkedURIPath(location, path)
		}

		return fn(path, d, err)
	})
}

func (bfs *fileIO) deleteFile(ctx context.Context, p string) (bool, error) {
	key, err := bfs.preprocess(p)
	if err != nil {
		return false, fmt.Errorf("failed to delete %s: %w", p, err)
	}

	if err := bfs.Delete(ctx, key); err != nil {
		// Missing files are not errors per the interface contract.
		if gcerrors.Code(err) == gcerrors.NotFound {
			return true, nil
		}

		return false, fmt.Errorf("failed to delete %s: %w", p, err)
	}

	return true, nil
}

func (bfs *fileIO) DeleteFiles(ctx context.Context, paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}

	if bfs.batchDeleter != nil {
		return bfs.deleteFilesBatch(ctx, paths)
	}

	type result struct {
		deleted bool
		err     error
	}

	results := make([]result, len(paths))
	workers := min(len(paths), deleteFilesMaxConcurrency)

	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workers)

	for range workers {
		go func() {
			defer wg.Done()

			for idx := range jobs {
				results[idx].deleted, results[idx].err = bfs.deleteFile(ctx, paths[idx])
			}
		}()
	}

	for idx := range paths {
		jobs <- idx
	}
	close(jobs)
	wg.Wait()

	deleted := make([]string, 0, len(paths))
	var errs error
	for idx, result := range results {
		if result.deleted {
			deleted = append(deleted, paths[idx])
		}

		if result.err != nil {
			errs = errors.Join(errs, result.err)
		}
	}

	return deleted, errs
}

func (bfs *fileIO) deleteFilesBatch(ctx context.Context, paths []string) ([]string, error) {
	bfs.closeMu.RLock()
	defer bfs.closeMu.RUnlock()
	if bfs.closed {
		return nil, bfs.Delete(ctx, "")
	}

	type validPath struct {
		path string
		key  string
	}

	valid := make([]validPath, 0, len(paths))
	uniqueKeys := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	var errs error

	for _, p := range paths {
		key, err := bfs.preprocess(p)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("failed to delete %s: %w", p, err))

			continue
		}

		valid = append(valid, validPath{path: p, key: key})
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			uniqueKeys = append(uniqueKeys, key)
		}
	}

	if len(uniqueKeys) == 0 {
		return nil, errs
	}

	deletedKeys, batchErr := bfs.batchDeleter(ctx, uniqueKeys)
	if batchErr != nil {
		errs = errors.Join(errs, batchErr)
	}

	deletedSet := make(map[string]struct{}, len(deletedKeys))
	for _, key := range deletedKeys {
		deletedSet[key] = struct{}{}
	}

	deleted := make([]string, 0, len(valid))
	for _, vp := range valid {
		if _, ok := deletedSet[vp.key]; ok {
			deleted = append(deleted, vp.path)
		}
	}

	return deleted, errs
}

// MkdirAll mimics creating a directory by creating a zero-length object for each component of the path
func (bfs *fileIO) MkdirAll(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return &fs.PathError{Op: "mkdir", Path: path, Err: err}
	}

	key, err := bfs.preprocess(path)
	if err != nil {
		return &fs.PathError{Op: "mkdir", Path: path, Err: err}
	}

	key = strings.Trim(key, "/")
	if key == "" || key == "." {
		return nil
	}

	parts := strings.Split(key, "/")
	for idx := range parts {
		if err := ctx.Err(); err != nil {
			return &fs.PathError{Op: "mkdir", Path: path, Err: err}
		}

		marker := strings.Join(parts[:idx+1], "/") + "/"
		if err := bfs.WriteAll(ctx, marker, nil, nil); err != nil {
			return &fs.PathError{Op: "mkdir", Path: path, Err: err}
		}
	}

	return nil
}

// ReadFile reads the contents of the file at the given path and returns it as a byte slice.
func (bfs *fileIO) ReadFile(ctx context.Context, path string) ([]byte, error) {
	key, err := bfs.preprocess(path)
	if err != nil {
		return nil, &fs.PathError{Op: "ReadFile", Path: path, Err: err}
	}

	data, err := bfs.ReadAll(ctx, key)
	if err != nil {
		return nil, blobErrToFsErr("ReadFile", path, err)
	}

	return data, nil
}

// Stat interprets the input path as a directory or file and returns the corresponding FileInfo.
// If the path does not exist, it returns fs.ErrNotExist
func (bfs *fileIO) Stat(ctx context.Context, path string) (fs.FileInfo, error) {
	key, err := bfs.preprocess(path)
	if err != nil {
		return nil, &fs.PathError{Op: "Stat", Path: path, Err: err}
	}

	// If the path ends with a slash, we know by path semantics that we can
	// check for a directory immediately and skip needing to check it as both an object
	// or a directory marker.
	if strings.HasSuffix(key, "/") {
		if attrs, markerErr := bfs.Attributes(ctx, key); markerErr == nil {
			return blobFileInfo{
				name:    directoryName(key),
				mode:    fs.ModeDir,
				modTime: attrs.ModTime,
				sys:     attrs,
			}, nil
		} else if gcerrors.Code(markerErr) != gcerrors.NotFound {
			return nil, blobErrToFsErr("Stat", path, markerErr)
		}
	}

	attrs, err := bfs.Attributes(ctx, key)
	// if there is no error and we have attributes, we can return a FileInfo for object
	if err == nil {
		return blobFileInfo{
			name:    pathpkg.Base(key),
			size:    attrs.Size,
			mode:    fs.ModeIrregular,
			modTime: attrs.ModTime,
			sys:     attrs,
		}, nil
	}

	if gcerrors.Code(err) != gcerrors.NotFound {
		return nil, blobErrToFsErr("Stat", path, err)
	}

	marker := directoryMarker(key)
	// if the marker exists, we can return a FileInfo for the directory
	if marker != "" {
		if attrs, markerErr := bfs.Attributes(ctx, marker); markerErr == nil {
			return blobFileInfo{
				name:    directoryName(key),
				mode:    fs.ModeDir,
				modTime: attrs.ModTime,
				sys:     attrs,
			}, nil
		} else if gcerrors.Code(markerErr) != gcerrors.NotFound {
			return nil, blobErrToFsErr("Stat", path, markerErr)
		}
	}

	prefix := marker
	if prefix == "" {
		prefix = key
	}

	iter := bfs.List(&blob.ListOptions{Prefix: prefix})
	if obj, listErr := iter.Next(ctx); listErr == nil {
		return blobFileInfo{
			name: directoryName(key),
			mode: fs.ModeDir,
			sys:  obj,
		}, nil
	} else if listErr != io.EOF {
		return nil, blobErrToFsErr("Stat", path, listErr)
	}

	return nil, &fs.PathError{Op: "Stat", Path: path, Err: fs.ErrNotExist}
}

// Rename renames one file from oldpath to newpath, replacing newpath if it
// already exists. When both paths resolve to the same object key, Rename
// keeps the object in place. A missing source returns an error matching
// [fs.ErrNotExist].
func (bfs *fileIO) Rename(ctx context.Context, oldpath, newpath string) error {
	if err := ctx.Err(); err != nil {
		return &fs.PathError{Op: "Rename", Path: oldpath, Err: err}
	}

	oldKey, err := bfs.preprocess(oldpath)
	if err != nil {
		return &fs.PathError{Op: "Rename", Path: oldpath, Err: err}
	}

	newKey, err := bfs.preprocess(newpath)
	if err != nil {
		return &fs.PathError{Op: "Rename", Path: newpath, Err: err}
	}

	// Two different URIs can resolve to the same object. Copying and then
	// deleting that key would remove the object instead of renaming it.
	if oldKey == newKey {
		if _, err := bfs.Attributes(ctx, oldKey); err != nil {
			return blobErrToFsErr("Rename", oldpath, err)
		}

		return nil
	}

	if err := bfs.Copy(ctx, newKey, oldKey, nil); err != nil {
		return blobErrToFsErr("Rename", oldpath, err)
	}

	// The destination is already published. Finish source cleanup even if the
	// caller cancels, so a committed rename is not reported as failed.
	if err := bfs.Delete(context.WithoutCancel(ctx), oldKey); err != nil && gcerrors.Code(err) != gcerrors.NotFound {
		return blobErrToFsErr("Rename", oldpath, err)
	}

	return nil
}

// RenameNoReplace renames one file/object (non-recursive) from oldpath to newpath, returning an error if newpath already exists.
func (bfs *fileIO) RenameNoReplace(ctx context.Context, oldpath, newpath string) error {
	if err := ctx.Err(); err != nil {
		return &fs.PathError{Op: "RenameNoReplace", Path: newpath, Err: err}
	}

	if _, err := bfs.Stat(ctx, newpath); err == nil {
		return &fs.PathError{Op: "RenameNoReplace", Path: newpath, Err: fs.ErrExist}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	return bfs.Rename(ctx, oldpath, newpath)
}

// RemoveAll removes either a single file or interprets the path as and removes both
// it and and all its children.
func (bfs *fileIO) RemoveAll(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return &fs.PathError{Op: "RemoveAll", Path: name, Err: err}
	}

	key, err := bfs.preprocess(name)
	if err != nil {
		return &fs.PathError{Op: "RemoveAll", Path: name, Err: err}
	}

	if err := bfs.Delete(ctx, key); err != nil && gcerrors.Code(err) != gcerrors.NotFound {
		return &fs.PathError{Op: "RemoveAll", Path: name, Err: err}
	}

	prefix := directoryMarker(key)
	if prefix == "" {
		prefix = key
	}

	iter := bfs.List(&blob.ListOptions{Prefix: prefix})
	for {
		if err := ctx.Err(); err != nil {
			return &fs.PathError{Op: "RemoveAll", Path: name, Err: err}
		}

		obj, err := iter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return &fs.PathError{Op: "RemoveAll", Path: name, Err: err}
		}
		// If the err in question was NotFound, that just means the object was already deleted,
		// so we can ignore it and continue deleting the rest of the objects.
		if err := bfs.Delete(ctx, obj.Key); err != nil && gcerrors.Code(err) != gcerrors.NotFound {
			return &fs.PathError{Op: "RemoveAll", Path: name, Err: err}
		}
	}

	return nil
}

const (
	defaultUploadContentType = "application/octet-stream"

	// maxBufferedUploadSize is the maximum size buffered in memory before
	// spilling to a streaming blob.Writer. Matching the S3 transfer manager's
	// 16 MiB multipart threshold lets small and medium Iceberg files upload
	// via Bucket.Upload without crossing an unbuffered io.Pipe on every write.
	maxBufferedUploadSize = 16 << 20

	// streamBufSize is the bufio.Writer size used after spilling to a
	// streaming blob.Writer so small writes still avoid per-write pipe hops.
	streamBufSize = 256 << 10
)

var (
	uploadBufPool = sync.Pool{
		New: func() any { return new(bytes.Buffer) },
	}
	streamBufWriterPool = sync.Pool{
		New: func() any { return bufio.NewWriterSize(nil, streamBufSize) },
	}
)

func getUploadBuf() *bytes.Buffer {
	buf := uploadBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

func putUploadBuf(buf *bytes.Buffer) {
	if buf == nil {
		return
	}
	if buf.Cap() <= maxBufferedUploadSize {
		buf.Reset()
		uploadBufPool.Put(buf)
	}
}

// writer is the FileWriter returned by Create.
// It buffers up to maxBufferedUploadSize bytes in a pooled buffer and uploads
// via Bucket.Upload on Close, spilling to a buffered streaming blob.Writer if
// writes exceed the threshold.
type writer struct {
	ctx    context.Context
	name   string
	b      *fileIO
	buf    *bytes.Buffer
	bw     *blob.Writer
	sbw    *bufio.Writer
	closed bool
}

func (f *writer) Name() string { return f.name }
func (f *writer) Sys() any     { return f.b }

func (f *writer) spill() error {
	bw, err := f.b.NewWriter(f.ctx, f.name, &blob.WriterOptions{
		ContentType: defaultUploadContentType,
	})
	if err != nil {
		return err
	}
	sbw := streamBufWriterPool.Get().(*bufio.Writer)
	sbw.Reset(bw)
	if f.buf != nil && f.buf.Len() > 0 {
		if _, err := sbw.Write(f.buf.Bytes()); err != nil {
			sbw.Reset(nil)
			streamBufWriterPool.Put(sbw)
			_ = bw.Close()
			return err
		}
	}
	putUploadBuf(f.buf)
	f.buf = nil
	f.bw = bw
	f.sbw = sbw
	return nil
}

func (f *writer) Write(p []byte) (int, error) {
	if f.closed {
		return 0, errors.New("blobfs: write on closed writer")
	}
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	if f.sbw != nil {
		return f.sbw.Write(p)
	}
	if f.buf.Len()+len(p) > maxBufferedUploadSize {
		if err := f.spill(); err != nil {
			return 0, err
		}
		return f.sbw.Write(p)
	}
	return f.buf.Write(p)
}

func (f *writer) ReadFrom(r io.Reader) (int64, error) {
	if f.closed {
		return 0, errors.New("blobfs: write on closed writer")
	}
	var total int64
	var scratch [32 << 10]byte
	for {
		n, rerr := r.Read(scratch[:])
		if n > 0 {
			wn, werr := f.Write(scratch[:n])
			total += int64(wn)
			if werr != nil {
				return total, werr
			}
		}
		if rerr == io.EOF {
			return total, nil
		}
		if rerr != nil {
			return total, rerr
		}
	}
}

func (f *writer) Close() error {
	if f.closed {
		return nil
	}
	f.closed = true

	if f.sbw != nil {
		flushErr := f.sbw.Flush()
		f.sbw.Reset(nil)
		streamBufWriterPool.Put(f.sbw)
		f.sbw = nil
		closeErr := f.bw.Close()
		f.bw = nil
		if flushErr != nil {
			return flushErr
		}
		return closeErr
	}

	buf := f.buf
	f.buf = nil
	defer putUploadBuf(buf)

	var data []byte
	if buf != nil {
		data = buf.Bytes()
	}
	return f.b.Upload(f.ctx, f.name, bytes.NewReader(data), &blob.WriterOptions{
		ContentType: defaultUploadContentType,
	})
}
