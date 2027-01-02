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

package table_test

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

type countingParquetIO struct {
	iceio.LocalFS
	mu    sync.Mutex
	reads map[string][]int
}

func (c *countingParquetIO) Open(ctx context.Context, name string) (iceio.File, error) {
	f, err := c.LocalFS.Open(ctx, name)
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(name, ".parquet") {
		return f, nil
	}

	return &countingParquetFile{File: f, name: name, parent: c}, nil
}

func (c *countingParquetIO) record(name string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reads == nil {
		c.reads = make(map[string][]int)
	}
	c.reads[name] = append(c.reads[name], n)
}

func (c *countingParquetIO) reset() {
	c.mu.Lock()
	c.reads = nil
	c.mu.Unlock()
}

// stats returns the ReadAt count and largest request across every Parquet file.
func (c *countingParquetIO) stats() (count, maxLen int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, lens := range c.reads {
		for _, n := range lens {
			maxLen = max(maxLen, n)
		}
		count += len(lens)
	}

	return count, maxLen
}

// statsFor returns the ReadAt count and largest request for files whose name
// contains substr.
func (c *countingParquetIO) statsFor(substr string) (count, maxLen int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for name, lens := range c.reads {
		if !strings.Contains(name, substr) {
			continue
		}
		for _, n := range lens {
			maxLen = max(maxLen, n)
		}
		count += len(lens)
	}

	return count, maxLen
}

func livePositionDeletePaths(t *testing.T, tbl *table.Table) []string {
	t.Helper()

	ctx := t.Context()
	fs, err := tbl.FS(ctx)
	require.NoError(t, err)
	manifests, err := tbl.CurrentSnapshot().Manifests(ctx, fs)
	require.NoError(t, err)

	var paths []string
	for _, manifest := range manifests {
		if manifest.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for entry, err := range manifest.Entries(ctx, fs, true) {
			require.NoError(t, err)
			file := entry.DataFile()
			if file.ContentType() == iceberg.EntryContentPosDeletes && !table.IsDeletionVector(file) {
				paths = append(paths, file.FilePath())
			}
		}
	}

	return paths
}

type countingParquetFile struct {
	iceio.File
	name   string
	parent *countingParquetIO
}

func (f *countingParquetFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	f.parent.record(f.name, len(p))

	return n, err
}

type parquetAllocatorStats struct {
	allocCalls   int
	reallocCalls int
	// totalAllocBytes sums the sizes requested from Allocate and Reallocate.
	totalAllocBytes int64
	peakLiveBytes   int64
}

// trackingAllocator counts allocation traffic so tests can observe reader
// memory behaviour that the decoded rows cannot show.
type trackingAllocator struct {
	checked *memory.CheckedAllocator
	mu      sync.Mutex
	live    int64
	stats   parquetAllocatorStats
}

func newTrackingAllocator() *trackingAllocator {
	return &trackingAllocator{checked: memory.NewCheckedAllocator(memory.NewGoAllocator())}
}

func (a *trackingAllocator) Allocate(size int) []byte {
	buf := a.checked.Allocate(size)
	a.record(int64(size), int64(size), 1, 0)

	return buf
}

func (a *trackingAllocator) Reallocate(size int, buf []byte) []byte {
	out := a.checked.Reallocate(size, buf)
	a.record(int64(size-len(buf)), int64(size), 0, 1)

	return out
}

func (a *trackingAllocator) Free(buf []byte) {
	a.checked.Free(buf)
	a.record(-int64(len(buf)), 0, 0, 0)
}

func (a *trackingAllocator) record(live, requested int64, allocs, reallocs int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.live += live
	a.stats.allocCalls += allocs
	a.stats.reallocCalls += reallocs
	a.stats.totalAllocBytes += requested
	a.stats.peakLiveBytes = max(a.stats.peakLiveBytes, a.live)
}

func (a *trackingAllocator) snapshot() parquetAllocatorStats {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.stats
}

func (a *trackingAllocator) assertReleased(t *testing.T) {
	t.Helper()
	a.checked.AssertSize(t, 0)
}

func newParquetReadPropsTableBase(t *testing.T, extraProps iceberg.Properties) (*table.Table, *countingParquetIO) {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	props := iceberg.Properties{
		table.PropertyFormatVersion: "2",
		table.ParquetCompressionKey: "uncompressed",
		"parquet.enable.dictionary": "false",
	}
	maps.Copy(props, extraProps)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location, props)
	require.NoError(t, err)

	counter := &countingParquetIO{}
	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return counter, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "parquet_read_props"}, meta, metaLoc, fsF, cat), counter
}

func appendIDDataRows(t *testing.T, tbl *table.Table, numRows, rowBytes int) (*table.Table, []int64, []string) {
	t.Helper()

	arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	require.NoError(t, err)

	wantIDs := make([]int64, numRows)
	wantVals := make([]string, numRows)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	idBuilder := builder.Field(0).(*array.Int64Builder)
	strBuilder := builder.Field(1).(*array.StringBuilder)
	for i := range numRows {
		wantIDs[i] = int64(i)
		val := fmt.Sprintf("%04d-%s", i, strings.Repeat(string(byte('a'+(i%26))), rowBytes))
		wantVals[i] = val
		idBuilder.Append(int64(i))
		strBuilder.Append(val)
	}
	rec := builder.NewRecordBatch()
	defer rec.Release()
	reader, err := array.NewRecordReader(arrowSchema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer reader.Release()

	tbl, err = tbl.Append(t.Context(), reader, nil)
	require.NoError(t, err)

	return tbl, wantIDs, wantVals
}

func newParquetReadPropsTable(
	t *testing.T,
	extraProps iceberg.Properties,
	numRows int,
	rowBytes int,
) (*table.Table, *countingParquetIO, []int64, []string) {
	t.Helper()

	tbl, counter := newParquetReadPropsTableBase(t, extraProps)
	tbl, wantIDs, wantVals := appendIDDataRows(t, tbl, numRows, rowBytes)

	return tbl, counter, wantIDs, wantVals
}

func scanIDAndData(t *testing.T, tbl *table.Table, opts ...table.ScanOption) ([]int64, []string) {
	t.Helper()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	return scanIDAndDataWith(t, mem, tbl, opts...)
}

func scanIDAndDataWith(t *testing.T, mem memory.Allocator, tbl *table.Table, opts ...table.ScanOption) ([]int64, []string) {
	t.Helper()

	ctx := compute.WithAllocator(t.Context(), mem)
	_, records, err := tbl.Scan(opts...).ToArrowRecords(ctx)
	require.NoError(t, err)

	var ids []int64
	var vals []string
	for rec, err := range records {
		require.NoError(t, err)
		ids = append(ids, rec.Column(0).(*array.Int64).Int64Values()...)
		strCol := rec.Column(1).(*array.String)
		for i := range strCol.Len() {
			vals = append(vals, strCol.Value(i))
		}
		rec.Release()
	}

	return ids, vals
}

func TestParquetBufferedStreamAndBufferSize(t *testing.T) {
	// 512 rows * 1 KiB (~512 KiB column chunk) split across small pages so
	// buffered stream refills are bounded by buffer-size-bytes.
	tbl, counter, wantIDs, wantVals := newParquetReadPropsTable(t, iceberg.Properties{
		table.ParquetPageSizeBytesKey: "4096",
		table.ParquetPageRowLimitKey:  "4",
	}, 512, 1024)

	counter.reset()
	gotIDs, gotVals := scanIDAndData(t, tbl)
	require.Equal(t, wantIDs, gotIDs)
	require.Equal(t, wantVals, gotVals)
	unbufferedReads, unbufferedMaxLen := counter.stats()
	require.Greater(t, unbufferedMaxLen, 256*1024, "unbuffered scan should read the column chunk in one ReadAt")

	counter.reset()
	gotIDs, gotVals = scanIDAndData(t, tbl, table.WithOptions(iceberg.Properties{
		table.ParquetBufferedStreamEnabledKey: "true",
		table.ParquetBufferSizeBytesKey:       "16384",
	}))
	require.Equal(t, wantIDs, gotIDs)
	require.Equal(t, wantVals, gotVals)
	smallBufReads, smallBufMaxLen := counter.stats()
	require.Greater(t, smallBufReads, unbufferedReads)
	require.LessOrEqual(t, smallBufMaxLen, 16384)
	require.NotContains(t, tbl.Metadata().Properties(), table.ParquetBufferedStreamEnabledKey)
	require.NotContains(t, tbl.Metadata().Properties(), table.ParquetBufferSizeBytesKey)

	counter.reset()
	gotIDs, gotVals = scanIDAndData(t, tbl, table.WithOptions(iceberg.Properties{
		table.ParquetBufferedStreamEnabledKey: "true",
		table.ParquetBufferSizeBytesKey:       "131072",
	}))
	require.Equal(t, wantIDs, gotIDs)
	require.Equal(t, wantVals, gotVals)
	largeBufReads, largeBufMaxLen := counter.stats()
	require.Greater(t, largeBufReads, unbufferedReads)
	require.Less(t, largeBufReads, smallBufReads)
	require.LessOrEqual(t, largeBufMaxLen, 131072)

	txn := tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(iceberg.Properties{
		table.ParquetBufferedStreamEnabledKey: "true",
		table.ParquetBufferSizeBytesKey:       "16384",
	}))
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)

	counter.reset()
	gotIDs, gotVals = scanIDAndData(t, tbl)
	require.Equal(t, wantIDs, gotIDs)
	require.Equal(t, wantVals, gotVals)
	tablePropReads, tablePropMaxLen := counter.stats()
	require.Equal(t, smallBufReads, tablePropReads)
	require.LessOrEqual(t, tablePropMaxLen, 16384)

	counter.reset()
	gotIDs, gotVals = scanIDAndData(t, tbl, table.WithOptions(iceberg.Properties{
		table.ParquetBufferedStreamEnabledKey: "false",
	}))
	require.Equal(t, wantIDs, gotIDs)
	require.Equal(t, wantVals, gotVals)
	overrideReads, _ := counter.stats()
	require.Equal(t, unbufferedReads, overrideReads)
	require.Equal(t, "true", tbl.Metadata().Properties()[table.ParquetBufferedStreamEnabledKey])
}

func TestParquetPageStreamingPreAllocAndValidation(t *testing.T) {
	// 4096 rows * 1 KiB puts ~4 MiB in one zstd-compressed PLAIN data page, far
	// above the ~1 MiB stream buffer, so page streaming must lower peak live memory.
	tbl, counter, wantIDs, wantVals := newParquetReadPropsTable(t, iceberg.Properties{
		table.ParquetCompressionKey:   "zstd",
		table.ParquetPageSizeBytesKey: "8388608",
	}, 4096, 1024)

	scan := func(t *testing.T, target *table.Table, c *countingParquetIO, wantIDs []int64, wantVals []string, opts iceberg.Properties) (parquetAllocatorStats, int) {
		t.Helper()
		alloc := newTrackingAllocator()
		c.reset()
		ids, vals := scanIDAndDataWith(t, alloc, target, table.WithOptions(opts))
		require.Equal(t, wantIDs, ids)
		require.Equal(t, wantVals, vals)
		alloc.assertReleased(t)
		reads, _ := c.stats()

		return alloc.snapshot(), reads
	}

	plain, plainReads := scan(t, tbl, counter, wantIDs, wantVals, iceberg.Properties{table.ParquetBatchSizeKey: "512"})
	streamed, streamedReads := scan(t, tbl, counter, wantIDs, wantVals, iceberg.Properties{
		table.ParquetBatchSizeKey:            "512",
		table.ParquetPageStreamingEnabledKey: "true",
	})
	t.Logf("page streaming (zstd) peak live bytes: off=%d reallocs=%d reads=%d; on=%d reallocs=%d reads=%d",
		plain.peakLiveBytes, plain.reallocCalls, plainReads,
		streamed.peakLiveBytes, streamed.reallocCalls, streamedReads)
	require.Equal(t, plainReads, streamedReads, "page streaming must not change the ReadAt pattern")
	require.Less(t, streamed.peakLiveBytes, plain.peakLiveBytes,
		"page streaming must not keep the whole uncompressed page live")

	// Also cover uncompressed pages: arrow-go borrows uncompressed in-memory pages
	// zero-copy when page streaming is off, so streaming does not reduce peak memory
	// here, but it must still decode identically with the same ReadAt pattern.
	uncompTbl, uncompCounter, uncompIDs, uncompVals := newParquetReadPropsTable(t, iceberg.Properties{
		table.ParquetCompressionKey:   "uncompressed",
		table.ParquetPageSizeBytesKey: "8388608",
	}, 4096, 1024)
	uncompPlain, uncompPlainReads := scan(t, uncompTbl, uncompCounter, uncompIDs, uncompVals, iceberg.Properties{table.ParquetBatchSizeKey: "512"})
	uncompStreamed, uncompStreamedReads := scan(t, uncompTbl, uncompCounter, uncompIDs, uncompVals, iceberg.Properties{
		table.ParquetBatchSizeKey:            "512",
		table.ParquetPageStreamingEnabledKey: "true",
	})
	t.Logf("page streaming (uncompressed) peak live bytes: off=%d reads=%d; on=%d reads=%d",
		uncompPlain.peakLiveBytes, uncompPlainReads, uncompStreamed.peakLiveBytes, uncompStreamedReads)
	require.Equal(t, uncompPlainReads, uncompStreamedReads, "page streaming must not change the ReadAt pattern")

	noPreAlloc, _ := scan(t, tbl, counter, wantIDs, wantVals, iceberg.Properties{table.ParquetBatchSizeKey: "4096"})
	preAlloc, _ := scan(t, tbl, counter, wantIDs, wantVals, iceberg.Properties{
		table.ParquetBatchSizeKey:          "4096",
		table.ParquetPreAllocBinaryDataKey: "true",
	})
	t.Logf("pre-alloc binary data: off reallocs=%d total=%d; on reallocs=%d total=%d",
		noPreAlloc.reallocCalls, noPreAlloc.totalAllocBytes, preAlloc.reallocCalls, preAlloc.totalAllocBytes)
	require.LessOrEqual(t, preAlloc.reallocCalls, noPreAlloc.reallocCalls,
		"pre-allocation must not increase builder reallocations")
	require.Less(t, preAlloc.totalAllocBytes, noPreAlloc.totalAllocBytes,
		"pre-allocation must allocate fewer bytes in total")
	require.NotContains(t, tbl.Metadata().Properties(), table.ParquetPageStreamingEnabledKey)
	require.NotContains(t, tbl.Metadata().Properties(), table.ParquetPreAllocBinaryDataKey)

	gotIDs, gotVals := scanIDAndData(t, tbl, table.WithOptions(iceberg.Properties{
		table.ParquetPageStreamingEnabledKey:  "true",
		table.ParquetBufferedStreamEnabledKey: "true",
		table.ParquetBufferSizeBytesKey:       "32768",
		table.ParquetPreAllocBinaryDataKey:    "true",
	}))
	require.Equal(t, wantIDs, gotIDs)
	require.Equal(t, wantVals, gotVals)

	txn := tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(iceberg.Properties{
		table.ParquetPageStreamingEnabledKey: "true",
		table.ParquetPreAllocBinaryDataKey:   "true",
	}))
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)
	gotIDs, gotVals = scanIDAndData(t, tbl)
	require.Equal(t, wantIDs, gotIDs)
	require.Equal(t, wantVals, gotVals)

	for _, tc := range []struct {
		key string
		val string
	}{
		{table.ParquetPageStreamingEnabledKey, "yes"},
		{table.ParquetBufferedStreamEnabledKey, "2"},
		{table.ParquetBufferSizeBytesKey, "0"},
		{table.ParquetPreAllocBinaryDataKey, "abc"},
	} {
		_, _, err := tbl.Scan(table.WithOptions(iceberg.Properties{tc.key: tc.val})).ToArrowRecords(t.Context())
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, tc.key)
	}

	txn = tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(iceberg.Properties{table.ParquetPageStreamingEnabledKey: "invalid"}))
	tbl, err = txn.Commit(t.Context())
	require.NoError(t, err)
	_, _, err = tbl.Scan().ToArrowRecords(t.Context())
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, table.ParquetPageStreamingEnabledKey)
	_, err = tbl.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, table.ParquetPageStreamingEnabledKey)
}

// A v3 partial delete folds the file's v2 position deletes, so it must validate
// and apply the table's reader properties before it reads them.
func TestV3PartialDeleteAppliesParquetReadPropertiesBeforeFold(t *testing.T) {
	// Small delete-file pages let the buffered stream show up as chunked reads.
	tbl, counter := newParquetReadPropsTableBase(t, iceberg.Properties{
		table.WriteDeleteModeKey:      table.WriteModeMergeOnRead,
		table.ParquetPageSizeBytesKey: "4096",
		table.ParquetBatchSizeKey:     "64",
	})
	tbl, _, _ = appendIDDataRows(t, tbl, 12000, 16)

	var err error
	tbl, err = tbl.Delete(t.Context(), iceberg.LessThan(iceberg.Reference("id"), int64(11000)), nil)
	require.NoError(t, err)
	require.Equal(t, 1, livePositionDeleteFiles(t, tbl))
	posDeleteFile := livePositionDeletePaths(t, tbl)[0]

	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpgradeFormatVersion(3))
	tbl, err = txn.Commit(t.Context())
	require.NoError(t, err)

	txn = tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(iceberg.Properties{table.ParquetBufferedStreamEnabledKey: "yes"}))
	tbl, err = txn.Commit(t.Context())
	require.NoError(t, err)

	counter.reset()
	_, err = tbl.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(11999)), nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, table.ParquetBufferedStreamEnabledKey)
	reads, _ := counter.stats()
	require.Zero(t, reads, "the delete must fail before it reads position delete files")

	txn = tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(iceberg.Properties{
		table.ParquetBufferedStreamEnabledKey: "true",
		table.ParquetBufferSizeBytesKey:       "16384",
	}))
	tbl, err = txn.Commit(t.Context())
	require.NoError(t, err)

	counter.reset()
	_, err = tbl.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(11999)), nil)
	require.NoError(t, err)
	foldReads, foldMaxLen := counter.statsFor(posDeleteFile)
	t.Logf("fold reads of the position delete file: count=%d max=%d bytes", foldReads, foldMaxLen)
	require.Greater(t, foldReads, 1, "the fold must read the position delete file through the buffered stream")
	require.LessOrEqual(t, foldMaxLen, 16384, "the fold must use the table's buffer-size-bytes")
}
