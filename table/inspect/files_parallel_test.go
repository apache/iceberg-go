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

package inspect

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"path"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type parallelInspectManifest struct {
	iceberg.ManifestFile
	path    string
	entries func(context.Context, func(iceberg.ManifestEntry, error) bool)
}

func (m parallelInspectManifest) FilePath() string { return m.path }

func (m parallelInspectManifest) Entries(ctx context.Context, _ iceio.IO, _ bool) iter.Seq2[iceberg.ManifestEntry, error] {
	return func(yield func(iceberg.ManifestEntry, error) bool) {
		m.entries(ctx, yield)
	}
}

func newParallelInspectReader(
	ctx context.Context,
	mem memory.Allocator,
	manifests []iceberg.ManifestFile,
	sourceErr error,
) array.RecordReader {
	schema := arrow.NewSchema([]arrow.Field{{Name: "snapshot_id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	i := inspector{alloc: mem}

	return i.manifestEntryReaderFromManifestSource(ctx, schema, nil, false, nil,
		func(bldr *array.RecordBuilder, entry iceberg.ManifestEntry) error {
			bldr.Field(0).(*array.Int64Builder).Append(entry.SnapshotID())

			return nil
		},
		func(context.Context) iter.Seq2[iceberg.ManifestFile, error] {
			return func(yield func(iceberg.ManifestFile, error) bool) {
				for _, manifest := range manifests {
					if !yield(manifest, nil) {
						return
					}
				}
				if sourceErr != nil {
					yield(nil, sourceErr)
				}
			}
		})
}

func yieldParallelInspectEntries(start, count int, yield func(iceberg.ManifestEntry, error) bool) {
	for id := start; id < start+count; id++ {
		entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(id)), nil, nil, nil)
		if !yield(entry, nil) {
			return
		}
	}
}

// Model a single connection acquired by the second manifest before the first.
// The first Open can only proceed once the second file has been closed.
type singleConnectionManifestIO struct {
	iceio.IO
	secondClosed chan struct{}
}

func (fs *singleConnectionManifestIO) Open(ctx context.Context, name string) (iceio.File, error) {
	switch path.Base(name) {
	case "inspect-0.avro":
		select {
		case <-fs.secondClosed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case "inspect-1.avro":
		f, err := fs.IO.Open(ctx, name)
		if err != nil {
			return nil, err
		}

		return &singleConnectionManifestFile{File: f, closed: fs.secondClosed}, nil
	}

	return fs.IO.Open(ctx, name)
}

type singleConnectionManifestFile struct {
	iceio.File
	closed chan struct{}
}

func (f *singleConnectionManifestFile) Close() error {
	defer close(f.closed)

	return f.File.Close()
}

func TestInspectManifestEntriesWithSingleConnection(t *testing.T) {
	// Two full chunks force the second worker to wait for the consumer.
	const rows = 1 + 2*inspectManifestEntryChunkSize
	spec := *iceberg.UnpartitionedSpec
	entries := make([]iceberg.ManifestEntry, rows)
	for i := range entries {
		file := newTestDataFile(t, spec, fmt.Sprintf("file-%d.parquet", i), nil)
		entries[i] = iceberg.NewManifestEntry(iceberg.EntryStatusADDED, new(int64(1)), nil, nil, file)
	}
	tbl := inspectFilesTableWithManifests(t, spec,
		inspectManifestSpec{content: iceberg.ManifestContentData, entries: entries[:1]},
		inspectManifestSpec{content: iceberg.ManifestContentData, entries: entries[1:]})
	fs, err := tbl.FS(t.Context())
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		// The virtual clock advances to the deadline only if the reader stalls.
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		limited := &singleConnectionManifestIO{IO: fs, secondClosed: make(chan struct{})}
		reader, err := Files(ctx, withFS(tbl, func(context.Context) (iceio.IO, error) { return limited, nil }))
		require.NoError(t, err)

		paths, _ := inspectFileRows(t, reader)
		require.Len(t, paths, rows)
		for i, entry := range entries {
			require.Equal(t, entry.DataFile().FilePath(), paths[i])
		}
	})
}

type inspectFileHookIO struct {
	iceio.IO
	wrap func(context.Context, string, iceio.File) iceio.File
}

func (fs inspectFileHookIO) Open(ctx context.Context, name string) (iceio.File, error) {
	f, err := fs.IO.Open(ctx, name)
	if err != nil {
		return nil, err
	}

	return fs.wrap(ctx, path.Base(name), f), nil
}

func withInspectFileHook(t *testing.T, tbl *table.Table, wrap func(context.Context, string, iceio.File) iceio.File) *table.Table {
	t.Helper()
	fs, err := tbl.FS(t.Context())
	require.NoError(t, err)

	return withFS(tbl, func(context.Context) (iceio.IO, error) {
		return inspectFileHookIO{IO: fs, wrap: wrap}, nil
	})
}

type lateManifestReadErrorFile struct {
	iceio.File
	readErr error
}

func (f *lateManifestReadErrorFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	if err == io.EOF {
		return n, f.readErr
	}

	return n, err
}

func TestInspectManifestEntriesPreserveFullBatchesBeforeReadError(t *testing.T) {
	// Fail while reading the next Avro block, after a full Arrow batch and one
	// more row. Only the complete batch should be delivered before the error.
	spec := *iceberg.UnpartitionedSpec
	entries := inspectDataFileEntries(t, spec, tblutils.RecordBatchSize+1)
	tbl := inspectDataFilesTable(t, spec, entries)
	readErr := errors.New("late manifest read failure")
	tbl = withInspectFileHook(t, tbl, func(_ context.Context, name string, f iceio.File) iceio.File {
		if name == "data-manifest.avro" {
			return &lateManifestReadErrorFile{File: f, readErr: readErr}
		}

		return f
	})

	reader, err := Files(t.Context(), tbl)
	require.NoError(t, err)
	defer reader.Release()

	require.True(t, reader.Next())
	require.EqualValues(t, tblutils.RecordBatchSize, reader.RecordBatch().NumRows())
	require.False(t, reader.Next())
	require.ErrorIs(t, reader.Err(), readErr)
	require.ErrorContains(t, reader.Err(), "data-manifest.avro")
}

type partialManifestFile struct {
	iceio.File
	ctx   context.Context
	reads *atomic.Int32
}

func (f *partialManifestFile) Read(p []byte) (int, error) {
	if f.reads.Add(1) > 1 {
		return 0, errors.New("unexpected read after cancellation")
	}
	// A read already in progress can return data after cancellation.
	<-f.ctx.Done()

	return f.File.Read(p[:min(1, len(p))])
}

func TestInspectManifestEntriesStopBetweenReads(t *testing.T) {
	const batch = tblutils.RecordBatchSize
	spec := *iceberg.UnpartitionedSpec
	entries := inspectDataFileEntries(t, spec, batch+1)
	tbl := inspectFilesTableWithManifests(t, spec,
		inspectManifestSpec{entries: entries[:batch]},
		inspectManifestSpec{entries: entries[batch:]})

	for _, stop := range []string{"cancel", "release"} {
		t.Run(stop, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				var reads atomic.Int32
				tracked := withInspectFileHook(t, tbl, func(ctx context.Context, name string, f iceio.File) iceio.File {
					if name == "inspect-1.avro" {
						return &partialManifestFile{File: f, ctx: ctx, reads: &reads}
					}

					return f
				})
				reader, err := Files(ctx, tracked)
				require.NoError(t, err)
				assert.True(t, reader.Next())
				synctest.Wait()
				assert.NoError(t, ctx.Err())
				assert.EqualValues(t, 1, reads.Load(), "the second manifest should be mid-read")
				if stop == "cancel" {
					cancel()
					assert.False(t, reader.Next())
					assert.ErrorIs(t, reader.Err(), context.Canceled)
				}
				reader.Release()
				if stop == "release" {
					require.NoError(t, ctx.Err(), "release must not wait for the deadline")
				}
				require.EqualValues(t, 1, reads.Load(), "prefetch must not issue another read")
			})
		})
	}
}

func TestInspectManifestEntriesDeferredStreaming(t *testing.T) {
	const batch = tblutils.RecordBatchSize
	spec := *iceberg.UnpartitionedSpec
	entries := inspectDataFileEntries(t, spec, batch+2)
	// Exercise both streaming paths with small Avro files by varying only
	// the lengths advertised in the manifest list.
	tbl := inspectFilesTableWithManifests(t, spec,
		inspectManifestSpec{entries: entries[:batch]},
		inspectManifestSpec{entries: entries[batch : batch+1], listedLength: new(int64(table.ManifestTargetSizeBytesDefault + 1))},
		inspectManifestSpec{entries: entries[batch+1:], listedLength: new(int64(0))})

	readFirstBatch := func(t *testing.T, ctx context.Context) (array.RecordReader, <-chan string) {
		t.Helper()
		opened := make(chan string, 2)
		tracked := withInspectFileHook(t, tbl, func(_ context.Context, name string, f iceio.File) iceio.File {
			if name == "inspect-1.avro" || name == "inspect-2.avro" {
				opened <- name
			}

			return f
		})
		reader, err := Files(ctx, tracked)
		require.NoError(t, err)
		if assert.True(t, reader.Next()) {
			assert.EqualValues(t, batch, reader.RecordBatch().NumRows())
		}
		synctest.Wait()
		assert.Empty(t, opened, "both streaming manifests must wait for their turn")

		return reader, opened
	}

	t.Run("read in order", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			reader, opened := readFirstBatch(t, ctx)
			paths, _ := inspectFileRows(t, reader)
			require.Equal(t, []string{
				entries[batch].DataFile().FilePath(),
				entries[batch+1].DataFile().FilePath(),
			}, paths)
			require.Len(t, opened, 2)
			require.Equal(t, "inspect-1.avro", <-opened)
			require.Equal(t, "inspect-2.avro", <-opened)
		})
	})

	t.Run("release while waiting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			reader, opened := readFirstBatch(t, ctx)
			reader.Release()
			require.NoError(t, ctx.Err(), "release must not wait for the deadline")
			require.Empty(t, opened, "release must not open queued manifests")
		})
	})
}

func TestInspectManifestEntriesPreserveOrderAndBoundPrefetch(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const window = inspectManifestReadConcurrency
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		unblock := make(chan struct{})
		started := make(chan int, window+1)
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)

		manifests := make([]iceberg.ManifestFile, 0, window+1)
		for index := range window + 1 {
			manifests = append(manifests, parallelInspectManifest{
				path: fmt.Sprintf("manifest-%d.avro", index),
				entries: func(ctx context.Context, yield func(iceberg.ManifestEntry, error) bool) {
					started <- index
					if index == 0 {
						select {
						case <-unblock:
						case <-ctx.Done():
							return
						}
						yieldParallelInspectEntries(0, tblutils.RecordBatchSize-1, yield)

						return
					}
					yieldParallelInspectEntries(tblutils.RecordBatchSize+index-2, 1, yield)
				},
			})
		}

		reader := newParallelInspectReader(ctx, mem, manifests, nil)
		require.Empty(t, started, "reader must open manifests lazily")
		type result struct {
			batches []int64
			ids     []int64
			err     error
		}
		done := make(chan result, 1)
		go func() {
			defer reader.Release()
			var out result
			for reader.Next() {
				batch := reader.RecordBatch()
				out.batches = append(out.batches, batch.NumRows())
				out.ids = append(out.ids, batch.Column(0).(*array.Int64).Int64Values()...)
			}
			out.err = reader.Err()
			done <- out
		}()

		synctest.Wait()
		require.Len(t, started, window, "completed later manifests must still occupy their slots")
		require.Empty(t, done, "rows from later manifests must wait for the first manifest")
		close(unblock)

		out := <-done
		require.NoError(t, out.err)
		require.Equal(t, []int64{tblutils.RecordBatchSize, window - 1}, out.batches)
		wantIDs := make([]int64, tblutils.RecordBatchSize+window-1)
		for i := range wantIDs {
			wantIDs[i] = int64(i)
		}
		require.Equal(t, wantIDs, out.ids)
		synctest.Wait()
		mem.AssertSize(t, 0)
	})
}

func TestInspectManifestEntriesReturnFirstErrorInManifestOrder(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"later manifest error", "manifest source error"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				unblock := make(chan struct{})
				fastFailure := make(chan struct{})
				firstErr := errors.New("first manifest error")
				laterErr := errors.New(kind)
				manifests := []iceberg.ManifestFile{parallelInspectManifest{
					path: "first.avro",
					entries: func(ctx context.Context, yield func(iceberg.ManifestEntry, error) bool) {
						select {
						case <-unblock:
							yield(nil, firstErr)
						case <-ctx.Done():
						}
					},
				}}
				var sourceErr error
				if kind == "later manifest error" {
					manifests = append(manifests, parallelInspectManifest{
						path: "second.avro",
						entries: func(_ context.Context, yield func(iceberg.ManifestEntry, error) bool) {
							yield(nil, laterErr)
							close(fastFailure)
						},
					})
				} else {
					sourceErr = laterErr
				}

				reader := newParallelInspectReader(ctx, mem, manifests, sourceErr)
				done := make(chan error, 1)
				go func() {
					defer reader.Release()
					for reader.Next() {
					}
					done <- reader.Err()
				}()
				synctest.Wait()
				require.Empty(t, done, "later errors must wait for earlier manifests")
				if sourceErr == nil {
					select {
					case <-fastFailure:
					default:
						t.Fatal("the later manifest did not report its error in parallel")
					}
				}
				close(unblock)
				err := <-done
				require.ErrorIs(t, err, firstErr)
				require.ErrorContains(t, err, "read manifest first.avro")
				synctest.Wait()
				mem.AssertSize(t, 0)
			})
		})
	}
}

func TestInspectManifestEntriesReleaseStopsPrefetch(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const laterRows = 4 * tblutils.RecordBatchSize
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		var read atomic.Int32
		laterClosed := make(chan struct{})
		reader := newParallelInspectReader(t.Context(), mem, []iceberg.ManifestFile{
			parallelInspectManifest{
				path: "first.avro",
				entries: func(_ context.Context, yield func(iceberg.ManifestEntry, error) bool) {
					yieldParallelInspectEntries(0, tblutils.RecordBatchSize, yield)
				},
			},
			parallelInspectManifest{
				path: "second.avro",
				entries: func(_ context.Context, yield func(iceberg.ManifestEntry, error) bool) {
					defer close(laterClosed)
					yieldParallelInspectEntries(tblutils.RecordBatchSize, laterRows,
						func(entry iceberg.ManifestEntry, err error) bool {
							read.Add(1)

							return yield(entry, err)
						})
				},
			},
		}, nil)
		reading := reader.Next()
		synctest.Wait()
		decoded := read.Load()
		reader.Release()

		require.True(t, reading)
		require.Positive(t, decoded, "later manifests should decode in parallel")
		require.LessOrEqual(t, decoded, int32(2*inspectManifestEntryChunkSize),
			"prefetch may hold one ready chunk and one in progress")
		select {
		case <-laterClosed:
		default:
			t.Fatal("releasing the Arrow reader did not join the manifest iterator")
		}
		mem.AssertSize(t, 0)
	})
}

func TestInspectManifestEntriesCancellationStopsQueuedReads(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		var started, stopped atomic.Int32
		manifests := make([]iceberg.ManifestFile, inspectManifestReadConcurrency+1)
		for i := range manifests {
			manifests[i] = parallelInspectManifest{
				path: fmt.Sprintf("manifest-%d.avro", i),
				entries: func(ctx context.Context, _ func(iceberg.ManifestEntry, error) bool) {
					started.Add(1)
					<-ctx.Done()
					stopped.Add(1)
				},
			}
		}
		reader := newParallelInspectReader(ctx, mem, manifests, nil)
		done := make(chan error, 1)
		go func() {
			defer reader.Release()
			for reader.Next() {
			}
			done <- reader.Err()
		}()

		synctest.Wait()
		require.EqualValues(t, inspectManifestReadConcurrency, started.Load())
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		synctest.Wait()
		require.EqualValues(t, inspectManifestReadConcurrency, started.Load())
		require.Equal(t, started.Load(), stopped.Load())
		mem.AssertSize(t, 0)
	})
}
