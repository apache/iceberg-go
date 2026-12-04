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

package table

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
	avro "github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

type morselBarrierIO struct {
	iceio.LocalFS

	mu                 sync.Mutex
	targetPath         string
	dataEndOffset      int64
	wantParallelReads  int
	failOnOpen         int
	failErr            error
	failClosePath      string
	failCloseErr       error
	activeOpens        int
	maxConcurrentOpens int
	totalOpens         int
	activeDataReads    int
	maxConcurrentReads int
	barrier            chan struct{}
	barrierBroken      bool
}

func newMorselBarrierIO(targetPath string, dataEndOffset int64, wantParallelReads int) *morselBarrierIO {
	return &morselBarrierIO{
		targetPath:        targetPath,
		dataEndOffset:     dataEndOffset,
		wantParallelReads: wantParallelReads,
		barrier:           make(chan struct{}),
	}
}

func (b *morselBarrierIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if name == b.targetPath {
		b.mu.Lock()
		nextOpen := b.totalOpens + 1
		failOn, failErr := b.failOnOpen, b.failErr
		if failOn > 0 && nextOpen == failOn && failErr != nil {
			b.totalOpens = nextOpen
			if !b.barrierBroken {
				b.barrierBroken = true
				close(b.barrier)
			}
			b.mu.Unlock()

			return nil, failErr
		}
		b.mu.Unlock()
	}

	f, err := b.LocalFS.Open(ctx, name)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	track := name == b.targetPath || (b.failClosePath != "" && name == b.failClosePath)
	if name == b.targetPath {
		b.activeOpens++
		b.totalOpens++
		if b.activeOpens > b.maxConcurrentOpens {
			b.maxConcurrentOpens = b.activeOpens
		}
	}
	b.mu.Unlock()

	if !track {
		return f, nil
	}

	return &morselBarrierFile{File: f, path: name, owner: b}, nil
}

func (b *morselBarrierIO) noteClose(path string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if path == b.targetPath {
		b.activeOpens--
	}
	if b.failClosePath != "" && path == b.failClosePath {
		return b.failCloseErr
	}

	return nil
}

func (b *morselBarrierIO) enterDataRead() {
	b.mu.Lock()
	b.activeDataReads++
	if b.activeDataReads > b.maxConcurrentReads {
		b.maxConcurrentReads = b.activeDataReads
	}
	if b.wantParallelReads > 0 && b.activeDataReads >= b.wantParallelReads && !b.barrierBroken {
		b.barrierBroken = true
		close(b.barrier)
	}
	barrier := b.barrier
	want := b.wantParallelReads
	b.mu.Unlock()

	if want > 1 {
		select {
		case <-barrier:
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (b *morselBarrierIO) leaveDataRead() {
	b.mu.Lock()
	b.activeDataReads--
	b.mu.Unlock()
}

func (b *morselBarrierIO) stats() (activeOpens, maxConcOpens, maxConcReads, totalOpens int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.activeOpens, b.maxConcurrentOpens, b.maxConcurrentReads, b.totalOpens
}

type morselBarrierFile struct {
	iceio.File

	path  string
	owner *morselBarrierIO
	once  sync.Once
}

func (f *morselBarrierFile) ReadAt(p []byte, off int64) (int, error) {
	// Gate only row-group page reads (below dataEndOffset), leaving footer reads unblocked.
	if f.path == f.owner.targetPath && f.owner.wantParallelReads > 1 && off < f.owner.dataEndOffset {
		f.owner.enterDataRead()
		defer f.owner.leaveDataRead()
	}

	return f.File.ReadAt(p, off)
}

func (f *morselBarrierFile) Close() error {
	var injectedErr error
	f.once.Do(func() {
		injectedErr = f.owner.noteClose(f.path)
	})
	closeErr := f.File.Close()
	if injectedErr != nil {
		return injectedErr
	}

	return closeErr
}

func parquetDataEndOffset(tb testing.TB, path string) int64 {
	tb.Helper()

	f, err := os.Open(path)
	require.NoError(tb, err)
	defer f.Close()

	rdr, err := file.NewParquetReader(f)
	require.NoError(tb, err)
	defer rdr.Close()

	meta := rdr.MetaData()
	var maxEnd int64
	for rg := range meta.NumRowGroups() {
		rgMeta := meta.RowGroup(rg)
		for col := range rgMeta.NumColumns() {
			cc, err := rgMeta.ColumnChunk(col)
			require.NoError(tb, err)
			start := cc.DataPageOffset()
			if cc.HasDictionaryPage() && cc.DictionaryPageOffset() >= 0 && cc.DictionaryPageOffset() < start {
				start = cc.DictionaryPageOffset()
			}
			if end := start + cc.TotalCompressedSize(); end > maxEnd {
				maxEnd = end
			}
		}
	}

	return maxEnd
}

func parquetRowGroupOffsets(tb testing.TB, path string) []int64 {
	tb.Helper()

	f, err := os.Open(path)
	require.NoError(tb, err)
	defer f.Close()

	rdr, err := file.NewParquetReader(f)
	require.NoError(tb, err)
	defer rdr.Close()

	meta := rdr.MetaData()
	offsets := make([]int64, meta.NumRowGroups())
	for rg := range meta.NumRowGroups() {
		cc, err := meta.RowGroup(rg).ColumnChunk(0)
		require.NoError(tb, err)
		off := cc.DataPageOffset()
		if cc.HasDictionaryPage() && cc.DictionaryPageOffset() >= 0 && cc.DictionaryPageOffset() < off {
			off = cc.DictionaryPageOffset()
		}
		offsets[rg] = off
	}

	return offsets
}

// morselEqualityDataValue is the data-column value at row id in the
// multi-row-group fixtures; tests derive equality-delete keys from it.
func morselEqualityDataValue(id int) string {
	return fmt.Sprintf("%s-%06d", strings.Repeat("m", 64), id)
}

func writeMultiRGParquetDataFile(tb testing.TB, arrowSchema *arrow.Schema, path string, firstID, numRGs, rowsPerRG int) iceberg.DataFile {
	tb.Helper()

	totalRows := numRGs * rowsPerRG
	mem := memory.DefaultAllocator
	idBldr := array.NewInt64Builder(mem)
	defer idBldr.Release()
	dataBldr := array.NewStringBuilder(mem)
	defer dataBldr.Release()

	for i := range totalRows {
		idBldr.Append(int64(firstID + i))
		dataBldr.Append(morselEqualityDataValue(firstID + i))
	}
	idArr := idBldr.NewArray()
	defer idArr.Release()
	dataArr := dataBldr.NewArray()
	defer dataArr.Release()

	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{idArr, dataArr}, int64(totalRows))
	defer rec.Release()
	arrowTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer arrowTable.Release()

	fw, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	defer fw.Close()
	chunkSize := int64(max(rowsPerRG, 1))
	require.NoError(tb, pqarrow.WriteTable(arrowTable, fw, chunkSize,
		parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps()))

	info, err := os.Stat(path)
	require.NoError(tb, err)

	bldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, int64(totalRows), info.Size())
	require.NoError(tb, err)

	return bldr.Build()
}

func writePosDeleteParquetFile(tb testing.TB, path, targetFilePath string, positions []int64) iceberg.DataFile {
	tb.Helper()

	mem := memory.DefaultAllocator
	arrowSchema, err := SchemaToArrowSchemaWithOptions(iceberg.PositionalDeleteSchema, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(tb, err)

	fpBldr := array.NewStringBuilder(mem)
	defer fpBldr.Release()
	posBldr := array.NewInt64Builder(mem)
	defer posBldr.Release()
	for _, pos := range positions {
		fpBldr.Append(targetFilePath)
		posBldr.Append(pos)
	}
	fpArr := fpBldr.NewArray()
	defer fpArr.Release()
	posArr := posBldr.NewArray()
	defer posArr.Release()

	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{fpArr, posArr}, int64(len(positions)))
	defer rec.Release()
	arrowTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer arrowTable.Release()

	fw, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	defer fw.Close()
	require.NoError(tb, pqarrow.WriteTable(arrowTable, fw, int64(max(len(positions), 1)),
		parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps()))

	info, err := os.Stat(path)
	require.NoError(tb, err)

	bldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, int64(len(positions)), info.Size())
	require.NoError(tb, err)

	return bldr.Build()
}

func writeEqDeleteParquetFile(tb testing.TB, path string, ids []int64) iceberg.DataFile {
	tb.Helper()

	eqSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	arrowSchema, err := SchemaToArrowSchemaWithOptions(eqSchema, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(tb, err)

	mem := memory.DefaultAllocator
	idBldr := array.NewInt64Builder(mem)
	defer idBldr.Release()
	for _, id := range ids {
		idBldr.Append(id)
	}
	idArr := idBldr.NewArray()
	defer idArr.Release()

	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{idArr}, int64(len(ids)))
	defer rec.Release()
	arrowTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer arrowTable.Release()

	fw, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	defer fw.Close()
	require.NoError(tb, pqarrow.WriteTable(arrowTable, fw, int64(max(len(ids), 1)),
		parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps()))

	info, err := os.Stat(path)
	require.NoError(tb, err)

	bldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, int64(len(ids)), info.Size())
	require.NoError(tb, err)
	bldr.EqualityFieldIDs([]int{1})

	return bldr.Build()
}

func writeStringEqDeleteParquetFile(tb testing.TB, path string, values []string) iceberg.DataFile {
	tb.Helper()

	eqSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	arrowSchema, err := SchemaToArrowSchemaWithOptions(eqSchema, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(tb, err)

	mem := memory.DefaultAllocator
	dataBldr := array.NewStringBuilder(mem)
	defer dataBldr.Release()
	for _, v := range values {
		dataBldr.Append(v)
	}
	dataArr := dataBldr.NewArray()
	defer dataArr.Release()

	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{dataArr}, int64(len(values)))
	defer rec.Release()
	arrowTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer arrowTable.Release()

	fw, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(tb, err)
	defer fw.Close()
	require.NoError(tb, pqarrow.WriteTable(arrowTable, fw, int64(max(len(values), 1)),
		parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps()))

	info, err := os.Stat(path)
	require.NoError(tb, err)

	bldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, int64(len(values)), info.Size())
	require.NoError(tb, err)
	bldr.EqualityFieldIDs([]int{2})

	return bldr.Build()
}

func collectUnorderedRows(t *testing.T, ctx context.Context, scan *Scan, tasks []FileScanTask) []string {
	t.Helper()

	_, records, err := scan.readTasksUnordered(ctx, tasks)
	require.NoError(t, err)

	var rows []string
	for rec, err := range records {
		require.NoError(t, err)
		for r := range int(rec.NumRows()) {
			parts := make([]string, rec.NumCols())
			for c := range int(rec.NumCols()) {
				parts[c] = rec.Column(c).ValueStr(r)
			}
			rows = append(rows, strings.Join(parts, "|"))
		}
		rec.Release()
	}

	return rows
}

func TestSingleFileRowGroupMorselConcurrency(t *testing.T) {
	for _, numWorkers := range []int{2, 4} {
		t.Run(fmt.Sprintf("workers_%d", numWorkers), func(t *testing.T) {
			dir := filepath.ToSlash(t.TempDir())
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
			)
			arrowSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)

			filePath := dir + "/data/single-multi-rg.parquet"
			dataFile := writeMultiRGParquetDataFile(t, arrowSchema, filePath, 0, 8, 64)
			dataEnd := parquetDataEndOffset(t, filePath)

			barrierIO := newMorselBarrierIO(filePath, dataEnd, 2)
			meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
				iceberg.Properties{PropertyFormatVersion: "2", ParquetCompressionKey: "uncompressed"})
			require.NoError(t, err)
			tbl := New(Identifier{"db", "morsel_single"}, meta, dir+"/metadata/v1.metadata.json",
				func(context.Context) (iceio.IO, error) { return barrierIO, nil }, nil)

			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			ctx := compute.WithAllocator(context.Background(), mem)

			group := CompactionTaskGroup{
				PartitionKey: "unpartitioned",
				Tasks:        []FileScanTask{{File: dataFile}},
			}
			res, err := ExecuteCompactionGroup(ctx, tbl, group,
				WithCompactionScanConcurrency(numWorkers),
				WithCompactionArrowBatchSize(32))
			require.NoError(t, err)
			require.Len(t, res.OldDataFiles, 1)
			require.Equal(t, filePath, res.OldDataFiles[0].FilePath())

			active, _, maxConcReads, totalOpens := barrierIO.stats()
			require.Equal(t, 0, active)
			require.GreaterOrEqual(t, maxConcReads, 2,
				"expected concurrent row-group ReadAt across workers on the same Parquet file")
			require.LessOrEqual(t, totalOpens, numWorkers,
				"expected per-worker reader reuse to bound file opens to worker count")

			var totalOut int64
			for _, f := range res.NewDataFiles {
				totalOut += f.Count()
			}
			require.Equal(t, int64(8*64), totalOut)
			mem.AssertSize(t, 0)
		})
	}
}

func TestMorselizedMultisetEquivalence(t *testing.T) {
	baseSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	baseArrowSchema, err := SchemaToArrowSchemaWithOptions(baseSchema, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(t, err)

	assertEquivalent := func(t *testing.T, tbl *Table, tasks []FileScanTask, opts ...ScanOption) []string {
		t.Helper()

		mem1 := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx1 := compute.WithAllocator(context.Background(), mem1)
		opts1 := append(slices.Clone(opts), WithMaxConcurrency(1), WithArrowBatchSize(17))
		want := collectUnorderedRows(t, ctx1, tbl.Scan(opts1...), tasks)
		mem1.AssertSize(t, 0)

		mem4 := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx4 := compute.WithAllocator(context.Background(), mem4)
		opts4 := append(slices.Clone(opts), WithMaxConcurrency(4), WithArrowBatchSize(17))
		got := collectUnorderedRows(t, ctx4, tbl.Scan(opts4...), tasks)
		mem4.AssertSize(t, 0)

		slices.Sort(want)
		slices.Sort(got)
		require.Equal(t, want, got)

		return got
	}

	t.Run("positional_deletes", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/posdel.parquet"
		df := writeMultiRGParquetDataFile(t, baseArrowSchema, filePath, 0, 4, 50)
		posDel := writePosDeleteParquetFile(t, dir+"/deletes/pos.parquet", filePath,
			[]int64{0, 1, 49, 50, 75, 100, 149, 150, 199})

		meta, err := NewMetadata(baseSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "posdel"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		got := assertEquivalent(t, tbl, []FileScanTask{{File: df, DeleteFiles: []iceberg.DataFile{posDel}}})
		require.Len(t, got, 200-9)
	})

	t.Run("deletion_vector", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/dv.parquet"
		df := writeMultiRGParquetDataFile(t, baseArrowSchema, filePath, 0, 4, 50)
		puffinPath, offset, length, card := writeDVPuffinFixture(t,
			[]uint64{0, 12, 49, 50, 88, 123, 150, 199}, filePath)
		dvFile := newDVMockDataFile(puffinPath, filePath, offset, length, card)

		meta, err := NewMetadata(baseSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "3"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "dv"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		got := assertEquivalent(t, tbl, []FileScanTask{{File: df, DeletionVectorFiles: []iceberg.DataFile{dvFile}}})
		require.Len(t, got, 200-8)
	})

	t.Run("equality_deletes", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/eqdel.parquet"
		df := writeMultiRGParquetDataFile(t, baseArrowSchema, filePath, 0, 4, 50)
		eqDel := writeEqDeleteParquetFile(t, dir+"/deletes/eq.parquet",
			[]int64{3, 51, 99, 100, 148, 199})

		meta, err := NewMetadata(baseSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "eqdel"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		got := assertEquivalent(t, tbl, []FileScanTask{{File: df, EqualityDeleteFiles: []iceberg.DataFile{eqDel}}})
		require.Len(t, got, 200-6)
	})

	t.Run("dictionary_columns_with_equality_deletes", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/dict-eqdel.parquet"
		df := writeMultiRGParquetDataFile(t, baseArrowSchema, filePath, 0, 4, 50)
		eqDel := writeEqDeleteParquetFile(t, dir+"/deletes/eq.parquet",
			[]int64{0, 49, 50, 100, 199})

		meta, err := NewMetadata(baseSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "dict_eqdel"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		tasks := []FileScanTask{{File: df, EqualityDeleteFiles: []iceberg.DataFile{eqDel}}}
		got := assertEquivalent(t, tbl, tasks, WithDictionaryColumns("data"))
		require.Len(t, got, 200-5)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		outSchema, records, err := tbl.Scan(WithMaxConcurrency(4), WithArrowBatchSize(17), WithDictionaryColumns("data")).
			readTasksUnordered(ctx, tasks)
		require.NoError(t, err)
		require.IsType(t, &arrow.DictionaryType{}, outSchema.Field(1).Type)
		for rec, err := range records {
			require.NoError(t, err)
			require.IsType(t, &array.Dictionary{}, rec.Column(1))
			rec.Release()
		}
		mem.AssertSize(t, 0)
	})

	t.Run("dictionary_data_column_equality_deletes", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/dict-data-eqdel.parquet"
		df := writeMultiRGParquetDataFile(t, baseArrowSchema, filePath, 0, 4, 50)
		// Deleting by the dictionary-encoded string column drives the
		// dictionaryEntryMemo path on each row group's own dictionary.
		eqDel := writeStringEqDeleteParquetFile(t, dir+"/deletes/eq-data.parquet", []string{
			morselEqualityDataValue(0), morselEqualityDataValue(49), morselEqualityDataValue(50),
			morselEqualityDataValue(100), morselEqualityDataValue(199),
		})

		meta, err := NewMetadata(baseSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "dict_data_eqdel"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		tasks := []FileScanTask{{File: df, EqualityDeleteFiles: []iceberg.DataFile{eqDel}}}
		got := assertEquivalent(t, tbl, tasks, WithDictionaryColumns("data"))
		require.Len(t, got, 200-5)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		_, records, err := tbl.Scan(WithMaxConcurrency(4), WithArrowBatchSize(17), WithDictionaryColumns("data")).
			readTasksUnordered(ctx, tasks)
		require.NoError(t, err)

		dictionaries := make(map[string]struct{})
		for rec, err := range records {
			require.NoError(t, err)
			dict, ok := rec.Column(1).(*array.Dictionary)
			require.True(t, ok)
			values := make([]string, dict.Dictionary().Len())
			for i := range values {
				values[i] = dict.Dictionary().ValueStr(i)
			}
			dictionaries[strings.Join(values, "\x00")] = struct{}{}
			rec.Release()
		}
		mem.AssertSize(t, 0)

		// Parquet encodes one dictionary per column chunk, so this proves the
		// filter ran over four distinct row-group dictionaries, not one.
		for rg := range 4 {
			values := make([]string, 50)
			for i := range values {
				values[i] = morselEqualityDataValue(rg*50 + i)
			}
			require.Contains(t, dictionaries, strings.Join(values, "\x00"))
		}
	})

	t.Run("v3_row_lineage", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/lineage.parquet"
		df := writeMultiRGParquetDataFile(t, baseArrowSchema, filePath, 0, 4, 50)
		firstRowID := int64(1000)
		seqNum := int64(7)

		meta, err := NewMetadata(baseSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "3"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "lineage"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		task := FileScanTask{
			File:               df,
			FirstRowID:         &firstRowID,
			DataSequenceNumber: &seqNum,
		}
		got := assertEquivalent(t, tbl, []FileScanTask{task},
			WithSelectedFields("id", iceberg.RowIDColumnName, iceberg.LastUpdatedSequenceNumberColumnName))
		require.Len(t, got, 200)
		require.Contains(t, got, "199|1199|7")
		require.Contains(t, got, "0|1000|7")
	})

	t.Run("byte_range_split_with_pos_deletes_and_lineage", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/split.parquet"
		df := writeMultiRGParquetDataFile(t, baseArrowSchema, filePath, 0, 4, 50)
		offsets := parquetRowGroupOffsets(t, filePath)
		require.Len(t, offsets, 4)

		// Select only RG1 (rows 50..99) and RG2 (rows 100..149) via byte range.
		start := offsets[1]
		length := offsets[3] - offsets[1]
		posDel := writePosDeleteParquetFile(t, dir+"/deletes/pos.parquet", filePath,
			[]int64{10, 50, 75, 100, 149, 180})
		firstRowID := int64(2000)
		seqNum := int64(5)

		meta, err := NewMetadata(baseSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "3"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "split"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		task := FileScanTask{
			File:               df,
			Start:              start,
			Length:             length,
			DeleteFiles:        []iceberg.DataFile{posDel},
			FirstRowID:         &firstRowID,
			DataSequenceNumber: &seqNum,
		}
		got := assertEquivalent(t, tbl, []FileScanTask{task},
			WithSelectedFields("id", iceberg.RowIDColumnName, iceberg.LastUpdatedSequenceNumberColumnName))
		require.Len(t, got, 100-4)
		require.Contains(t, got, "51|2051|5")
		require.Contains(t, got, "148|2148|5")
		require.NotContains(t, got, "50|2050|5")
		require.NotContains(t, got, "149|2149|5")
	})

	t.Run("schema_evolution_and_identity_partition", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/evolved.parquet"
		fileSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
		)
		fileArrowSchema, err := SchemaToArrowSchemaWithOptions(fileSchema, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		// Write Parquet file without partition column (field 3) or evolved column (field 4).
		rawDF := writeMultiRGParquetDataFile(t, fileArrowSchema, filePath, 0, 4, 40)

		tableSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
			iceberg.NestedField{ID: 3, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: false},
			iceberg.NestedField{ID: 4, Name: "tag", Type: iceberg.PrimitiveTypes.String, Required: false, InitialDefault: "default-tag"},
		)
		spec := iceberg.NewPartitionSpec(
			iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}},
		)
		bldr, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
			filePath, iceberg.ParquetFile, map[int]any{1000: "us-east"}, nil, nil, rawDF.Count(), rawDF.FileSizeBytes())
		require.NoError(t, err)
		partDF := bldr.Build()

		meta, err := NewMetadata(tableSchema, &spec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "3"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "evolved"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		got := assertEquivalent(t, tbl, []FileScanTask{{File: partDF}},
			WithSelectedFields("id", "region", "tag"))
		require.Len(t, got, 160)
		require.Contains(t, got, "159|us-east|default-tag")
	})

	t.Run("pruned_middle_row_groups_with_pos_deletes_and_lineage", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/pruned-middle.parquet"
		df := writeMultiRGParquetDataFile(t, baseArrowSchema, filePath, 0, 4, 50)
		// Delete rows in RG0 (0..49) and RG3 (150..199); RG1 (50..99) and RG2 (100..149) will be pruned.
		posDel := writePosDeleteParquetFile(t, dir+"/deletes/pos.parquet", filePath,
			[]int64{5, 49, 150, 175, 199})
		firstRowID := int64(5000)
		seqNum := int64(3)

		meta, err := NewMetadata(baseSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "3"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "pruned_middle"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		filter := iceberg.NewOr(
			iceberg.LessThan(iceberg.Reference("id"), int64(50)),
			iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(150)),
		)
		task := FileScanTask{
			File:               df,
			DeleteFiles:        []iceberg.DataFile{posDel},
			FirstRowID:         &firstRowID,
			DataSequenceNumber: &seqNum,
		}
		got := assertEquivalent(t, tbl, []FileScanTask{task},
			WithRowFilter(filter),
			WithSelectedFields("id", iceberg.RowIDColumnName, iceberg.LastUpdatedSequenceNumberColumnName))
		require.Len(t, got, 100-5)
		// Row id=151 sits at file position 151 even though RG1 and RG2 were pruned.
		require.Contains(t, got, "151|5151|3")
		require.NotContains(t, got, "150|5150|3")
		require.NotContains(t, got, "175|5175|3")
	})
}

func TestMorselizedEdgeCases(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	arrowSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(t, err)

	t.Run("zero_row_parquet_file", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/empty.parquet"
		df := writeMultiRGParquetDataFile(t, arrowSchema, filePath, 0, 0, 0)

		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "zero_row"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		rows := collectUnorderedRows(t, ctx, tbl.Scan(WithMaxConcurrency(4)), []FileScanTask{{File: df}})
		require.Empty(t, rows)
		mem.AssertSize(t, 0)
	})

	t.Run("all_row_groups_pruned", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/all-pruned.parquet"
		df := writeMultiRGParquetDataFile(t, arrowSchema, filePath, 0, 4, 32)

		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "all_pruned"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		rows := collectUnorderedRows(t, ctx,
			tbl.Scan(WithMaxConcurrency(4), WithRowFilter(iceberg.GreaterThan(iceberg.Reference("id"), int64(9999)))),
			[]FileScanTask{{File: df}})
		require.Empty(t, rows)
		mem.AssertSize(t, 0)
	})

	t.Run("single_row_group_no_extra_open", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/single-rg.parquet"
		df := writeMultiRGParquetDataFile(t, arrowSchema, filePath, 0, 1, 64)

		trackIO := newMorselBarrierIO(filePath, 0, 0)
		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "single_rg"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return trackIO, nil }, nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		rows := collectUnorderedRows(t, ctx, tbl.Scan(WithMaxConcurrency(4)), []FileScanTask{{File: df}})
		require.Len(t, rows, 64)

		active, _, _, totalOpens := trackIO.stats()
		require.Equal(t, 0, active)
		require.Equal(t, 1, totalOpens)
		mem.AssertSize(t, 0)
	})

	t.Run("concurrency_one_preserves_order_and_single_open", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		path0 := dir + "/data/f0.parquet"
		path1 := dir + "/data/f1.parquet"
		df0 := writeMultiRGParquetDataFile(t, arrowSchema, path0, 0, 4, 25)
		df1 := writeMultiRGParquetDataFile(t, arrowSchema, path1, 100, 4, 25)

		trackIO := newMorselBarrierIO(path0, 0, 0)
		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "conc1"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return trackIO, nil }, nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		_, records, err := tbl.Scan(WithMaxConcurrency(1), WithArrowBatchSize(13), WithSelectedFields("id")).
			readTasksUnordered(ctx, []FileScanTask{{File: df0}, {File: df1}})
		require.NoError(t, err)

		var ids []int64
		for rec, err := range records {
			require.NoError(t, err)
			col := rec.Column(0).(*array.Int64)
			for i := range col.Len() {
				ids = append(ids, col.Value(i))
			}
			rec.Release()
		}
		require.Len(t, ids, 200)
		for i := range 200 {
			require.Equal(t, int64(i), ids[i])
		}
		_, _, _, totalOpens := trackIO.stats()
		require.Equal(t, 1, totalOpens)
		mem.AssertSize(t, 0)
	})

	t.Run("mixed_parquet_and_avro", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		pqPath := dir + "/data/part.parquet"
		pqDF := writeMultiRGParquetDataFile(t, arrowSchema, pqPath, 0, 4, 25)

		avroPath := dir + "/data/part.avro"
		avroSc, err := avro.Parse(`{"type":"record","name":"row","fields":[{"name":"id","type":"long","field-id":1},{"name":"data","type":"string","field-id":2}]}`)
		require.NoError(t, err)
		var buf bytes.Buffer
		w, err := ocf.NewWriter(&buf, avroSc)
		require.NoError(t, err)
		for i := 100; i < 120; i++ {
			require.NoError(t, w.Encode(map[string]any{"id": int64(i), "data": fmt.Sprintf("avro-%d", i)}))
		}
		require.NoError(t, w.Close())
		require.NoError(t, os.WriteFile(avroPath, buf.Bytes(), 0o644))
		avroBldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
			avroPath, iceberg.AvroFile, nil, nil, nil, 20, int64(buf.Len()))
		require.NoError(t, err)
		avroDF := avroBldr.Build()

		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "mixed"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

		tasks := []FileScanTask{{File: pqDF}, {File: avroDF}}
		mem1 := memory.NewCheckedAllocator(memory.NewGoAllocator())
		want := collectUnorderedRows(t, compute.WithAllocator(context.Background(), mem1),
			tbl.Scan(WithMaxConcurrency(1), WithArrowBatchSize(16)), tasks)
		mem1.AssertSize(t, 0)

		mem4 := memory.NewCheckedAllocator(memory.NewGoAllocator())
		got := collectUnorderedRows(t, compute.WithAllocator(context.Background(), mem4),
			tbl.Scan(WithMaxConcurrency(4), WithArrowBatchSize(16)), tasks)
		mem4.AssertSize(t, 0)

		slices.Sort(want)
		slices.Sort(got)
		require.Equal(t, want, got)
		require.Len(t, got, 120)
	})

	t.Run("early_consumer_break", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/early-break.parquet"
		df := writeMultiRGParquetDataFile(t, arrowSchema, filePath, 0, 8, 64)

		trackIO := newMorselBarrierIO(filePath, 0, 0)
		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "early_break"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return trackIO, nil }, nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		_, records, err := tbl.Scan(WithMaxConcurrency(4), WithArrowBatchSize(16)).
			readTasksUnordered(ctx, []FileScanTask{{File: df}})
		require.NoError(t, err)

		seen := 0
		for rec, err := range records {
			require.NoError(t, err)
			rec.Release()
			seen++
			if seen == 2 {
				break
			}
		}
		require.Equal(t, 2, seen)

		active, _, _, _ := trackIO.stats()
		require.Equal(t, 0, active)
		mem.AssertSize(t, 0)
	})

	t.Run("mid_morsel_error_cleanup", func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		filePath := dir + "/data/mid-error.parquet"
		df := writeMultiRGParquetDataFile(t, arrowSchema, filePath, 0, 8, 64)

		boom := errors.New("boom: injected morsel open error")
		trackIO := newMorselBarrierIO(filePath, parquetDataEndOffset(t, filePath), 2)
		trackIO.failOnOpen = 2
		trackIO.failErr = boom

		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)
		tbl := New(Identifier{"db", "mid_error"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return trackIO, nil }, nil)

		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		ctx := compute.WithAllocator(context.Background(), mem)
		_, records, err := tbl.Scan(WithMaxConcurrency(4), WithArrowBatchSize(16)).
			readTasksUnordered(ctx, []FileScanTask{{File: df}})
		require.NoError(t, err)

		var gotErr error
		for rec, err := range records {
			if err != nil {
				gotErr = err

				break
			}
			rec.Release()
		}
		require.ErrorIs(t, gotErr, boom)

		active, _, _, _ := trackIO.stats()
		require.Equal(t, 0, active)
		mem.AssertSize(t, 0)
	})

	for _, tc := range []struct {
		name  string
		numRG int
		files int
	}{
		{name: "close_error_single_rg_more_tasks_than_workers", numRG: 1, files: 6},
		{name: "close_error_multi_rg_more_tasks_than_workers", numRG: 4, files: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.ToSlash(t.TempDir())
			tasks := make([]FileScanTask, tc.files)
			for i := range tc.files {
				p := fmt.Sprintf("%s/data/f-%02d.parquet", dir, i)
				tasks[i] = FileScanTask{File: writeMultiRGParquetDataFile(t, arrowSchema, p, i*tc.numRG*32, tc.numRG, 32)}
			}

			closeBoom := errors.New("boom: injected reader close error")
			trackIO := newMorselBarrierIO(tasks[0].File.FilePath(), 0, 0)
			trackIO.failClosePath = tasks[0].File.FilePath()
			trackIO.failCloseErr = closeBoom

			meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
				iceberg.Properties{PropertyFormatVersion: "2"})
			require.NoError(t, err)
			tbl := New(Identifier{"db", tc.name}, meta, dir+"/metadata/v1.metadata.json",
				func(context.Context) (iceio.IO, error) { return trackIO, nil }, nil)

			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			ctx := compute.WithAllocator(context.Background(), mem)
			_, records, err := tbl.Scan(WithMaxConcurrency(2), WithArrowBatchSize(16)).
				readTasksUnordered(ctx, tasks)
			require.NoError(t, err)

			var gotErr error
			for rec, err := range records {
				if err != nil {
					gotErr = err

					break
				}
				rec.Release()
			}
			require.ErrorIs(t, gotErr, closeBoom)

			active, _, _, _ := trackIO.stats()
			require.Equal(t, 0, active)
			mem.AssertSize(t, 0)
		})
	}
}

func BenchmarkSingleFileRowGroupMorselization(b *testing.B) {
	dir := filepath.ToSlash(b.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "v1", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "v2", Type: iceberg.PrimitiveTypes.Float64, Required: true},
		iceberg.NestedField{ID: 4, Name: "payload", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	arrowSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(b, err)

	const (
		numRGs    = 16
		rowsPerRG = 16384
		totalRows = numRGs * rowsPerRG
	)

	mem := memory.DefaultAllocator
	idBldr := array.NewInt64Builder(mem)
	v1Bldr := array.NewInt64Builder(mem)
	v2Bldr := array.NewFloat64Builder(mem)
	strBldr := array.NewStringBuilder(mem)
	for i := range totalRows {
		idBldr.Append(int64(i))
		v1Bldr.Append(int64(i * 31))
		v2Bldr.Append(float64(i) * 0.125)
		strBldr.Append(fmt.Sprintf("row-payload-value-%08d-%08d", i, i%997))
	}
	idArr := idBldr.NewArray()
	v1Arr := v1Bldr.NewArray()
	v2Arr := v2Bldr.NewArray()
	strArr := strBldr.NewArray()
	idBldr.Release()
	v1Bldr.Release()
	v2Bldr.Release()
	strBldr.Release()

	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{idArr, v1Arr, v2Arr, strArr}, totalRows)
	idArr.Release()
	v1Arr.Release()
	v2Arr.Release()
	strArr.Release()
	arrowTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	rec.Release()

	filePath := dir + "/data/large-multi-rg.parquet"
	fw, err := iceio.LocalFS{}.Create(context.Background(), filePath)
	require.NoError(b, err)
	defer fw.Close()
	require.NoError(b, pqarrow.WriteTable(arrowTable, fw, rowsPerRG,
		parquet.NewWriterProperties(
			parquet.WithStats(true),
			parquet.WithCompression(compress.Codecs.Zstd),
		),
		pqarrow.DefaultWriterProps()))
	arrowTable.Release()

	info, err := os.Stat(filePath)
	require.NoError(b, err)
	bldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		filePath, iceberg.ParquetFile, nil, nil, nil, totalRows, info.Size())
	require.NoError(b, err)
	df := bldr.Build()

	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
		iceberg.Properties{PropertyFormatVersion: "2"})
	require.NoError(b, err)
	tbl := New(Identifier{"db", "bench_morsel"}, meta, dir+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)
	tasks := []FileScanTask{{File: df}}

	for _, conc := range []int{1, 4} {
		b.Run(fmt.Sprintf("concurrency_%d", conc), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, records, err := tbl.Scan(WithMaxConcurrency(conc), WithArrowBatchSize(4096)).
					readTasksUnordered(context.Background(), tasks)
				require.NoError(b, err)

				var seen int64
				for batch, err := range records {
					require.NoError(b, err)
					seen += batch.NumRows()
					batch.Release()
				}
				if seen != totalRows {
					b.Fatalf("expected %d rows, got %d", totalRows, seen)
				}
			}
		})
	}
}
