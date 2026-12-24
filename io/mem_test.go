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

package io_test

import (
	"context"
	"io"
	"io/fs"
	"testing"
	"time"

	icebergio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMemIO_BasicOperations(t *testing.T) {
	ctx := context.Background()

	memIO, err := icebergio.LoadFS(ctx, map[string]string{}, "mem://bucket/")
	require.NoError(t, err)
	require.NotNil(t, memIO)

	writeIO, ok := memIO.(icebergio.WriteFileIO)
	require.True(t, ok, "mem IO should implement WriteFileIO")

	testData := []byte("Hello, Iceberg!")
	err = writeIO.WriteFile(context.Background(), "test-file.txt", testData)
	require.NoError(t, err)

	file, err := memIO.Open(context.Background(), "test-file.txt")
	require.NoError(t, err)
	defer file.Close()

	content, err := io.ReadAll(file)
	require.NoError(t, err)
	assert.Equal(t, testData, content)

	err = memIO.Remove(context.Background(), "test-file.txt")
	require.NoError(t, err)

	_, err = memIO.Open(context.Background(), "test-file.txt")
	assert.Error(t, err)
}

func TestMemIO_Create(t *testing.T) {
	ctx := context.Background()

	memIO, err := icebergio.LoadFS(ctx, map[string]string{}, "mem://bucket/")
	require.NoError(t, err)

	writeIO := memIO.(icebergio.WriteFileIO)

	writer, err := writeIO.Create(context.Background(), "created-file.txt")
	require.NoError(t, err)
	require.NotNil(t, writer)

	testData := []byte("Data written via Create")
	n, err := writer.Write(testData)
	require.NoError(t, err)
	assert.Equal(t, len(testData), n)

	err = writer.Close()
	require.NoError(t, err)

	file, err := memIO.Open(context.Background(), "created-file.txt")
	require.NoError(t, err)
	defer file.Close()

	content, err := io.ReadAll(file)
	require.NoError(t, err)
	assert.Equal(t, testData, content)
}

func TestMemIO_MultipleFiles(t *testing.T) {
	ctx := context.Background()

	memIO, err := icebergio.LoadFS(ctx, map[string]string{}, "mem://bucket/")
	require.NoError(t, err)

	writeIO := memIO.(icebergio.WriteFileIO)

	files := map[string][]byte{
		"file1.txt": []byte("Content of file 1"),
		"file2.txt": []byte("Content of file 2"),
		"file3.txt": []byte("Content of file 3"),
	}

	for name, content := range files {
		err := writeIO.WriteFile(context.Background(), name, content)
		require.NoError(t, err)
	}

	for name, expectedContent := range files {
		file, err := memIO.Open(context.Background(), name)
		require.NoError(t, err)

		content, err := io.ReadAll(file)
		require.NoError(t, err)
		assert.Equal(t, expectedContent, content)

		err = file.Close()
		require.NoError(t, err)
	}

	err = memIO.Remove(context.Background(), "file2.txt")
	require.NoError(t, err)

	_, err = memIO.Open(context.Background(), "file2.txt")
	assert.Error(t, err)

	file1, err := memIO.Open(context.Background(), "file1.txt")
	require.NoError(t, err)
	file1.Close()

	file3, err := memIO.Open(context.Background(), "file3.txt")
	require.NoError(t, err)
	file3.Close()
}

func TestMemIO_RemoveMissingReturnsNotExist(t *testing.T) {
	ctx := context.Background()

	memIO, err := icebergio.LoadFS(ctx, map[string]string{}, "mem://bucket/")
	require.NoError(t, err)
	require.ErrorIs(t, memIO.Remove(context.Background(), "does-not-exist.txt"), fs.ErrNotExist)
}

func TestMemIO_FileRejectsInvalidOffsets(t *testing.T) {
	memIO := icebergio.NewMemFS()
	require.NoError(t, memIO.WriteFile(context.Background(), "file.txt", []byte("abc")))

	file, err := memIO.Open(context.Background(), "file.txt")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })

	_, err = file.ReadAt(make([]byte, 1), -1)
	require.ErrorIs(t, err, fs.ErrInvalid)

	pos, err := file.Seek(1, io.SeekStart)
	require.NoError(t, err)
	require.Equal(t, int64(1), pos)

	_, err = file.Seek(0, 99)
	require.ErrorIs(t, err, fs.ErrInvalid)

	pos, err = file.Seek(0, io.SeekCurrent)
	require.NoError(t, err)
	require.Equal(t, int64(1), pos)
}

func TestMemIO_WalkDir(t *testing.T) {
	ctx := context.Background()

	memIO, err := icebergio.LoadFS(ctx, map[string]string{}, "mem://walkdir-bucket/")
	require.NoError(t, err)

	listable, ok := memIO.(icebergio.ListableIO)
	require.True(t, ok, "mem IO should implement ListableIO")

	writeIO := memIO.(icebergio.WriteFileIO)
	require.NoError(t, writeIO.WriteFile(context.Background(), "mem://walkdir-bucket/a/1.txt", []byte("1")))
	require.NoError(t, writeIO.WriteFile(context.Background(), "mem://walkdir-bucket/a/2.txt", []byte("2")))
	require.NoError(t, writeIO.WriteFile(context.Background(), "mem://walkdir-bucket/b/3.txt", []byte("3")))

	var walked []string
	err = listable.WalkDir(context.Background(), "mem://walkdir-bucket/a", func(path string, _ fs.DirEntry, err error) error {
		require.NoError(t, err)
		walked = append(walked, path)

		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"mem://walkdir-bucket/a",
		"mem://walkdir-bucket/a/1.txt",
		"mem://walkdir-bucket/a/2.txt",
	}, walked)
}

func TestMemIO_WalkDirDoesNotIncludeSiblingPrefixes(t *testing.T) {
	ctx := context.Background()

	memIO, err := icebergio.LoadFS(ctx, map[string]string{}, "mem://walkdir-boundary-bucket/")
	require.NoError(t, err)

	listable := memIO.(icebergio.ListableIO)
	writeIO := memIO.(icebergio.WriteFileIO)

	require.NoError(t, writeIO.WriteFile(context.Background(), "mem://walkdir-boundary-bucket/table/data.parquet", []byte("table")))
	require.NoError(t, writeIO.WriteFile(context.Background(), "mem://walkdir-boundary-bucket/table2/data.parquet", []byte("table2")))
	require.NoError(t, writeIO.WriteFile(context.Background(), "mem://walkdir-boundary-bucket/table_backup/data.parquet", []byte("backup")))

	for _, root := range []string{
		"mem://walkdir-boundary-bucket/table",
		"mem://walkdir-boundary-bucket/table/",
	} {
		t.Run(root, func(t *testing.T) {
			var walked []string
			err := listable.WalkDir(context.Background(), root, func(path string, _ fs.DirEntry, err error) error {
				require.NoError(t, err)
				walked = append(walked, path)

				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, []string{
				"mem://walkdir-boundary-bucket/table",
				"mem://walkdir-boundary-bucket/table/data.parquet",
			}, walked)
		})
	}
}

func TestMemIO_WalkDirCallbackCanRemoveFiles(t *testing.T) {
	memIO := icebergio.NewMemFS()
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/1.txt", []byte("1")))
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/2.txt", []byte("22")))

	done := make(chan error, 1)
	go func() {
		done <- memIO.WalkDir(context.Background(), "mem://bucket/root", func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}

			return memIO.Remove(context.Background(), path)
		})
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("WalkDir deadlocked when its callback removed a file")
	}

	_, err := memIO.Open(context.Background(), "mem://bucket/root/1.txt")
	require.ErrorIs(t, err, fs.ErrNotExist)
	_, err = memIO.Open(context.Background(), "mem://bucket/root/2.txt")
	require.ErrorIs(t, err, fs.ErrNotExist)
}

func TestMemIO_WalkDirStopsWhenContextIsCanceled(t *testing.T) {
	memIO := icebergio.NewMemFS()
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/a.txt", nil))
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/b.txt", nil))

	ctx, cancel := context.WithCancel(context.Background())
	var walked []string
	err := memIO.WalkDir(ctx, "mem://bucket/root", func(path string, _ fs.DirEntry, err error) error {
		require.NoError(t, err)
		walked = append(walked, path)
		cancel()

		return nil
	})

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []string{"mem://bucket/root"}, walked)
}

func TestMemIO_WalkDirEmitsDirectoriesLexicallyAndHonorsSkipDir(t *testing.T) {
	memIO := icebergio.NewMemFS()
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/b/file.txt", []byte("b")))
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/a/nested/file.txt", []byte("a")))

	var walked []string
	err := memIO.WalkDir(context.Background(), "mem://bucket/root", func(path string, d fs.DirEntry, err error) error {
		require.NoError(t, err)
		walked = append(walked, path)
		if path == "mem://bucket/root/a" {
			require.True(t, d.IsDir())

			return fs.SkipDir
		}

		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, []string{
		"mem://bucket/root",
		"mem://bucket/root/a",
		"mem://bucket/root/b",
		"mem://bucket/root/b/file.txt",
	}, walked)
}

func TestMemIO_WalkDirUsesPreorderTraversal(t *testing.T) {
	memIO := icebergio.NewMemFS()
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/a/child.txt", nil))
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/a.txt", nil))

	var walked []string
	require.NoError(t, memIO.WalkDir(context.Background(), "mem://bucket/root", func(path string, _ fs.DirEntry, err error) error {
		require.NoError(t, err)
		walked = append(walked, path)

		return nil
	}))
	assert.Equal(t, []string{
		"mem://bucket/root",
		"mem://bucket/root/a",
		"mem://bucket/root/a/child.txt",
		"mem://bucket/root/a.txt",
	}, walked)
}

func TestMemIO_WalkDirTreatsFileRootAsFile(t *testing.T) {
	memIO := icebergio.NewMemFS()
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root", []byte("root")))
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/child.txt", nil))

	var walked []string
	require.NoError(t, memIO.WalkDir(context.Background(), "mem://bucket/root", func(path string, d fs.DirEntry, err error) error {
		require.NoError(t, err)
		assert.False(t, d.IsDir())
		walked = append(walked, path)

		return nil
	}))
	assert.Equal(t, []string{"mem://bucket/root"}, walked)
}

func TestMemIO_WalkDirReportsMissingRoot(t *testing.T) {
	memIO := icebergio.NewMemFS()
	var callbackErr error

	err := memIO.WalkDir(context.Background(), "mem://bucket/missing", func(_ string, d fs.DirEntry, err error) error {
		assert.Nil(t, d)
		callbackErr = err

		return err
	})

	require.ErrorIs(t, err, fs.ErrNotExist)
	require.ErrorIs(t, callbackErr, fs.ErrNotExist)
}

func TestMemIO_WalkDirHonorsSkipAtRootAndSkipAll(t *testing.T) {
	memIO := icebergio.NewMemFS()
	require.NoError(t, memIO.WriteFile(context.Background(), "mem://bucket/root/a.txt", nil))

	for _, skipErr := range []error{fs.SkipDir, fs.SkipAll} {
		var walked []string
		err := memIO.WalkDir(context.Background(), "mem://bucket/root", func(path string, _ fs.DirEntry, err error) error {
			require.NoError(t, err)
			walked = append(walked, path)

			return skipErr
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"mem://bucket/root"}, walked)
	}
}

func TestMemIO_WalkDirNestedPrefixes(t *testing.T) {
	memIO := icebergio.NewMemFS()
	for name, data := range map[string][]byte{
		"mem://bucket/root/a/b/c/deep.parquet": []byte("deep"),
		"mem://bucket/root/a/first.parquet":    []byte("first!"),
		"mem://bucket/root/ab/second.parquet":  []byte("second file"),
	} {
		require.NoError(t, memIO.WriteFile(context.Background(), name, data))
	}

	type visitedEntry struct {
		path  string
		isDir bool
		size  int64
	}
	var got []visitedEntry
	err := memIO.WalkDir(context.Background(), "mem://bucket/root", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		got = append(got, visitedEntry{path: path, isDir: d.IsDir(), size: info.Size()})

		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, []visitedEntry{
		{path: "mem://bucket/root", isDir: true},
		{path: "mem://bucket/root/a", isDir: true},
		{path: "mem://bucket/root/a/b", isDir: true},
		{path: "mem://bucket/root/a/b/c", isDir: true},
		{path: "mem://bucket/root/a/b/c/deep.parquet", size: 4},
		{path: "mem://bucket/root/a/first.parquet", size: 6},
		{path: "mem://bucket/root/ab", isDir: true},
		{path: "mem://bucket/root/ab/second.parquet", size: 11},
	}, got)
}

func TestStorageIdentityLocalAndMemFS(t *testing.T) {
	idOf := func(fsys icebergio.StorageIdentityIO) string {
		id, err := fsys.StorageIdentity()
		require.NoError(t, err)
		require.NotEmpty(t, id)

		return id
	}
	localID := idOf(icebergio.LocalFS{})
	assert.Equal(t, localID, idOf(icebergio.LocalFS{}))
	t.Run("local identity changes across chdir", func(t *testing.T) {
		dirA, dirB := t.TempDir(), t.TempDir()
		t.Chdir(dirA)
		idA := idOf(icebergio.LocalFS{})
		assert.Equal(t, idA, idOf(icebergio.LocalFS{}))
		t.Chdir(dirB)
		assert.NotEqual(t, idA, idOf(icebergio.LocalFS{}))
	})
	m1, m2 := icebergio.NewMemFS(), icebergio.NewMemFS()
	var zero1, zero2 icebergio.MemFS
	assert.Equal(t, idOf(m1), idOf(m1))
	assert.NotEqual(t, idOf(m1), idOf(m2))
	z1 := idOf(&zero1)
	assert.Equal(t, z1, idOf(&zero1))
	assert.NotEqual(t, z1, idOf(&zero2))
	assert.NotEqual(t, idOf(m1), z1)

	loadID := func(loc string) string {
		fsys, err := icebergio.LoadFS(t.Context(), nil, loc)
		require.NoError(t, err)

		return idOf(fsys.(icebergio.StorageIdentityIO))
	}
	assert.Equal(t, loadID("mem://bucket-a/path"), loadID("mem://bucket-a/other"))
	assert.NotEqual(t, loadID("mem://bucket-a/path"), loadID("mem://bucket-b/path"))
}
