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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	tblutils "github.com/apache/iceberg-go/table/internal"
)

// DataFiles returns the live data files in the current snapshot. Deleted
// manifest entries are omitted, matching the data_files metadata table.
func DataFiles(ctx context.Context, tbl *table.Table, opts ...Option) (array.RecordReader, error) {
	return newInspector(tbl, opts...).dataFiles(ctx)
}

func (i inspector) dataFiles(ctx context.Context) (array.RecordReader, error) {
	return i.inspectFiles(ctx, "data files", DataFilesSchema, false,
		func(manifest iceberg.ManifestFile) bool {
			return manifest.ManifestContent() == iceberg.ManifestContentData
		})
}

// Files returns all live data and delete files in the current snapshot.
// Deleted manifest entries are omitted.
func Files(ctx context.Context, tbl *table.Table, opts ...Option) (array.RecordReader, error) {
	return newInspector(tbl, opts...).files(ctx)
}

func (i inspector) files(ctx context.Context) (array.RecordReader, error) {
	return i.inspectFiles(ctx, "files", FilesSchema, false, nil)
}

// AllFiles returns the live data and delete files reachable from every
// snapshot currently tracked by the table. Shared manifests are scanned once,
// while duplicate file rows from different manifests are preserved.
func AllFiles(ctx context.Context, tbl *table.Table, opts ...Option) (array.RecordReader, error) {
	return newInspector(tbl, opts...).allFiles(ctx)
}

func (i inspector) allFiles(ctx context.Context) (array.RecordReader, error) {
	return i.inspectFiles(ctx, "all files", AllFilesSchema, true, nil)
}

// AllDataFiles returns the live data files reachable from every snapshot
// currently tracked by the table.
func AllDataFiles(ctx context.Context, tbl *table.Table, opts ...Option) (array.RecordReader, error) {
	return newInspector(tbl, opts...).allDataFiles(ctx)
}

func (i inspector) allDataFiles(ctx context.Context) (array.RecordReader, error) {
	return i.inspectFiles(ctx, "all data files", AllDataFilesSchema, true,
		func(manifest iceberg.ManifestFile) bool {
			return manifest.ManifestContent() == iceberg.ManifestContentData
		})
}

// AllDeleteFiles returns the live delete files reachable from every snapshot
// currently tracked by the table.
func AllDeleteFiles(ctx context.Context, tbl *table.Table, opts ...Option) (array.RecordReader, error) {
	return newInspector(tbl, opts...).allDeleteFiles(ctx)
}

func (i inspector) allDeleteFiles(ctx context.Context) (array.RecordReader, error) {
	return i.inspectFiles(ctx, "all delete files", AllDeleteFilesSchema, true,
		func(manifest iceberg.ManifestFile) bool {
			return manifest.ManifestContent() == iceberg.ManifestContentDeletes
		})
}

type inspectFilesSchema func(*iceberg.StructType) *iceberg.Schema

func (i inspector) inspectFiles(
	ctx context.Context,
	name string,
	schemaFn inspectFilesSchema,
	allSnapshots bool,
	includeManifest func(iceberg.ManifestFile) bool,
) (array.RecordReader, error) {
	partitionType, err := tblutils.UnifiedPartitionType(i.tbl.Metadata().PartitionSpecs(), i.tbl.Schema())
	if err != nil {
		return nil, fmt.Errorf("inspect %s: %w", name, err)
	}
	arrowSchema, err := table.SchemaToArrowSchema(schemaFn(partitionType), nil, true, false)
	if err != nil {
		return nil, fmt.Errorf("inspect %s: build arrow schema: %w", name, err)
	}

	appendFile := newInspectContentFileAppender(partitionType)
	appendEntry := func(bldr *array.RecordBuilder, entry iceberg.ManifestEntry) error {
		return appendFile(bldr, entry.DataFile())
	}
	var rr array.RecordReader
	if allSnapshots {
		rr, err = i.allManifestEntryReader(ctx, arrowSchema, true, includeManifest, appendEntry)
	} else {
		rr, err = i.manifestEntryReader(ctx, arrowSchema, true, includeManifest, appendEntry)
	}
	if err != nil {
		return nil, fmt.Errorf("inspect %s: %w", name, err)
	}

	return rr, nil
}

// manifestEntryReader streams manifest entries into bounded Arrow record
// batches, with a limited number of manifest reads in flight.
func (i inspector) manifestEntryReader(
	ctx context.Context,
	arrowSchema *arrow.Schema,
	discardDeleted bool,
	includeManifest func(iceberg.ManifestFile) bool,
	appendEntry func(*array.RecordBuilder, iceberg.ManifestEntry) error,
) (array.RecordReader, error) {
	snapshot := i.tbl.Metadata().CurrentSnapshot()
	if snapshot == nil {
		return array.ReaderFromIter(arrowSchema, emptyInspectRecordBatch(i.alloc, arrowSchema)), nil
	}

	provider := i.tbl.ManifestProvider()
	manifests, err := provider.Manifests(ctx, *snapshot)
	if err != nil {
		return nil, err
	}
	fs, err := provider.FS(ctx)
	if err != nil {
		return nil, err
	}

	return i.manifestEntryReaderFromManifestSource(
		ctx, arrowSchema, fs, discardDeleted, includeManifest, appendEntry,
		func(context.Context) iter.Seq2[iceberg.ManifestFile, error] {
			return func(yield func(iceberg.ManifestFile, error) bool) {
				for manifest := range manifests {
					if !yield(manifest, nil) {
						return
					}
				}
			}
		}), nil
}

// allManifestEntryReader scans each manifest reachable from the table's
// tracked snapshots exactly once. Manifest paths are immutable and unique, so
// the path is the stable identity used by Java and PyIceberg's all_* tables.
func (i inspector) allManifestEntryReader(
	ctx context.Context,
	arrowSchema *arrow.Schema,
	discardDeleted bool,
	includeManifest func(iceberg.ManifestFile) bool,
	appendEntry func(*array.RecordBuilder, iceberg.ManifestEntry) error,
) (array.RecordReader, error) {
	snapshots := i.tbl.Metadata().Snapshots()
	if len(snapshots) == 0 {
		return array.ReaderFromIter(arrowSchema, emptyInspectRecordBatch(i.alloc, arrowSchema)), nil
	}

	provider := i.tbl.ManifestProvider()
	fs, err := provider.FS(ctx)
	if err != nil {
		return nil, err
	}

	return i.manifestEntryReaderFromManifestSource(
		ctx, arrowSchema, fs, discardDeleted, includeManifest, appendEntry,
		func(ctx context.Context) iter.Seq2[iceberg.ManifestFile, error] {
			return provider.UniqueManifests(ctx, snapshots)
		}), nil
}

type inspectManifestSource func(context.Context) iter.Seq2[iceberg.ManifestFile, error]

func (i inspector) manifestEntryReaderFromManifestSource(
	ctx context.Context,
	arrowSchema *arrow.Schema,
	fs iceio.IO,
	discardDeleted bool,
	includeManifest func(iceberg.ManifestFile) bool,
	appendEntry func(*array.RecordBuilder, iceberg.ManifestEntry) error,
	source inspectManifestSource,
) array.RecordReader {
	return array.ReaderFromIter(arrowSchema, func(yield func(arrow.RecordBatch, error) bool) {
		bldr := array.NewRecordBuilder(i.alloc, arrowSchema)
		defer bldr.Release()

		rows := 0
		emitted := false
		emit := func() bool {
			if rows == 0 {
				return true
			}

			batch := bldr.NewRecordBatch()
			rows = 0
			emitted = true

			return yield(batch, nil)
		}
		emitEmpty := func() {
			batch := bldr.NewRecordBatch()
			emitted = true
			_ = yield(batch, nil)
		}
		yieldError := func(err error) {
			_ = yield(nil, err)
		}

		for read := range prefetchInspectManifestEntries(ctx, fs, discardDeleted, includeManifest, source) {
			if read.err != nil {
				yieldError(read.err)

				return
			}
			for chunk := range read.chunks {
				for _, entry := range chunk.entries {
					if err := ctx.Err(); err != nil {
						yieldError(err)

						return
					}
					if err := appendEntry(bldr, entry); err != nil {
						yieldError(fmt.Errorf("append manifest entry from %s: %w", read.path, err))

						return
					}
					rows++
					if rows == tblutils.RecordBatchSize && !emit() {
						return
					}
				}
				if chunk.err != nil {
					yieldError(fmt.Errorf("read manifest %s: %w", read.path, chunk.err))

					return
				}
			}
		}
		if err := ctx.Err(); err != nil {
			yieldError(err)

			return
		}

		if rows > 0 {
			_ = emit()
		} else if !emitted {
			emitEmpty()
		}
	})
}

const (
	inspectManifestReadConcurrency = 8
	inspectManifestEntryChunkSize  = 128
)

type inspectManifestRead struct {
	path   string
	chunks <-chan inspectManifestEntryChunk
	turn   chan struct{}
	err    error
}

type inspectManifestEntryChunk struct {
	entries []iceberg.ManifestEntry
	err     error
}

// prefetchInspectManifestEntries starts reads in source order and yields each
// stream in that order. A read occupies its slot until its stream is consumed,
// even if decoding has finished. Each stream queues at most one decoded chunk.
func prefetchInspectManifestEntries(
	ctx context.Context,
	fs iceio.IO,
	discardDeleted bool,
	includeManifest func(iceberg.ManifestFile) bool,
	source inspectManifestSource,
) iter.Seq[inspectManifestRead] {
	return func(yield func(inspectManifestRead) bool) {
		readCtx, cancel := context.WithCancel(ctx)
		var workers sync.WaitGroup
		defer func() {
			cancel()
			workers.Wait()
		}()

		reads := make(chan inspectManifestRead, inspectManifestReadConcurrency)
		inFlight := make(chan struct{}, inspectManifestReadConcurrency)
		workers.Go(func() {
			defer close(reads)
			for manifest, err := range source(readCtx) {
				if err != nil {
					select {
					case reads <- inspectManifestRead{err: err}:
					case <-readCtx.Done():
					}

					return
				}
				if readCtx.Err() != nil {
					return
				}
				if includeManifest != nil && !includeManifest(manifest) {
					continue
				}
				select {
				case inFlight <- struct{}{}:
				case <-readCtx.Done():
					return
				}
				chunks := make(chan inspectManifestEntryChunk, 1)
				turn := make(chan struct{})
				workers.Go(func() {
					buffered := inspectManifestIO{IO: fs, manifest: manifest, turn: turn}
					readInspectManifestChunks(readCtx, buffered, manifest, discardDeleted, chunks)
				})
				// A slot reserves space in reads even if the consumer is paused.
				reads <- inspectManifestRead{path: manifest.FilePath(), chunks: chunks, turn: turn}
			}
		})

		for read := range reads {
			if readCtx.Err() != nil {
				return
			}
			if read.turn != nil {
				close(read.turn)
			}
			if !yield(read) || read.err != nil {
				return
			}
			<-inFlight
		}
	}
}

// A worker waiting to deliver a chunk must not hold a connection that an
// earlier manifest needs. Buffer the encoded bytes and close the file before
// decoding. With eight reads in flight, the reader can buffer about 64 MiB
// of encoded data (8 MiB per manifest), in addition to decoded entries.
// Larger manifests and those of unknown length stream only on their turn.
type inspectManifestIO struct {
	iceio.IO
	manifest iceberg.ManifestFile
	turn     <-chan struct{}
}

func (m inspectManifestIO) Open(ctx context.Context, name string) (iceio.File, error) {
	const limit = table.ManifestTargetSizeBytesDefault
	if size := m.manifest.Length(); size > 0 && size <= limit {
		file, err := m.IO.Open(ctx, name)
		if err != nil {
			return nil, err
		}
		// Use the advertised length as a hint. Bound the actual read as well.
		var buf bytes.Buffer
		buf.Grow(int(size) + bytes.MinRead)
		src := manifestPrefetchReader{ctx: ctx, r: io.LimitReader(file, limit+1)}
		n, readErr := buf.ReadFrom(src)
		closeErr := file.Close()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if readErr != nil && n == 0 {
			return nil, readErr
		}
		if n <= limit || readErr != nil {
			return &inspectManifestFile{
				Reader:   bytes.NewReader(buf.Bytes()),
				readErr:  readErr,
				closeErr: closeErr,
			}, nil
		}
		if closeErr != nil {
			return nil, closeErr
		}
		// The file was larger than advertised. Reopen it in order below.
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.turn:
		return m.IO.Open(ctx, name)
	}
}

// File.Read is not bound to the context passed to Open. Check it between
// reads so cancellation or early release stops a partial download.
type manifestPrefetchReader struct {
	ctx context.Context
	r   io.Reader
}

func (r manifestPrefetchReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}

	return r.r.Read(p)
}

type inspectManifestFile struct {
	*bytes.Reader
	readErr  error
	closeErr error
}

// Replay a failed read at its original offset so the decoder can emit
// complete Avro blocks preceding the error.
func (f *inspectManifestFile) Read(p []byte) (int, error) {
	if f.readErr != nil && f.Len() == 0 {
		return 0, f.readErr
	}

	return f.Reader.Read(p)
}

// Report close errors at the end of iteration, as ManifestFile.Entries does.
func (f *inspectManifestFile) Close() error { return f.closeErr }

func (*inspectManifestFile) Stat() (fs.FileInfo, error) { return nil, errors.ErrUnsupported }

func readInspectManifestChunks(
	ctx context.Context,
	fs iceio.IO,
	manifest iceberg.ManifestFile,
	discardDeleted bool,
	out chan<- inspectManifestEntryChunk,
) {
	defer close(out)
	if ctx.Err() != nil {
		return
	}
	send := func(chunk inspectManifestEntryChunk) bool {
		select {
		case out <- chunk:
			return true
		case <-ctx.Done():
			return false
		}
	}
	var entries []iceberg.ManifestEntry
	for entry, err := range manifest.Entries(ctx, fs, discardDeleted) {
		if err != nil {
			send(inspectManifestEntryChunk{entries: entries, err: err})

			return
		}
		if ctx.Err() != nil {
			return
		}
		if entries == nil {
			entries = make([]iceberg.ManifestEntry, 0, inspectManifestEntryChunkSize)
		}
		entries = append(entries, entry)
		if len(entries) == inspectManifestEntryChunkSize {
			if !send(inspectManifestEntryChunk{entries: entries}) {
				return
			}
			entries = nil
		}
	}
	if len(entries) > 0 {
		send(inspectManifestEntryChunk{entries: entries})
	}
}

func emptyInspectRecordBatch(alloc memory.Allocator, schema *arrow.Schema) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		bldr := array.NewRecordBuilder(alloc, schema)
		defer bldr.Release()

		batch := bldr.NewRecordBatch()
		_ = yield(batch, nil)
	}
}
