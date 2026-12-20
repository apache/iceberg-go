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
	"context"
	"iter"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestChangelogReadRejectsNilScan(t *testing.T) {
	var scan *IncrementalChangelogScan
	_, _, err := scan.Read(context.Background(), nil)
	require.ErrorIs(t, err, ErrInvalidOperation)
}

func TestChangelogReadAcceptsDeletedRowTasks(t *testing.T) {
	data := changelogTestDataFile(t, "data/f2.parquet", iceberg.EntryContentData, iceberg.ParquetFile)
	added := changelogTestDataFile(t, "deletes/d2.parquet", iceberg.EntryContentPosDeletes, iceberg.ParquetFile)
	task, err := NewDeletedRowsScanTask(data, []iceberg.DataFile{added}, nil, 1, 44)
	require.NoError(t, err)

	require.NoError(t, readableChangelogTask(task))
}

func TestStampChangelogBatchCutsToTheRemainingBudget(t *testing.T) {
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.AppendValues([]int64{1, 2, 3}, nil)
	values := builder.NewArray()
	defer values.Release()
	dataSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	rec := array.NewRecordBatch(dataSchema, []arrow.Array{values}, int64(values.Len()))
	defer rec.Release()

	out := dataSchema
	var err error
	for _, field := range changelogArrowFields(false) {
		out, err = out.AddField(out.NumFields(), field)
		require.NoError(t, err)
	}
	file := changelogTestDataFile(t, "data.parquet", iceberg.EntryContentData, iceberg.ParquetFile)
	task, err := NewAddedRowsScanTask(file, nil, 0, 7)
	require.NoError(t, err)

	stamped, rows, err := stampChangelogBatch(context.Background(), out, false, rec, task, 2, 0)
	require.NoError(t, err)
	require.Equal(t, int64(2), rows)
	require.Equal(t, int64(2), stamped.NumRows())
	t.Cleanup(stamped.Release)
	require.Equal(t, []int64{1, 2}, stamped.Column(0).(*array.Int64).Int64Values())
}

func TestChangelogArrowSchemaRejectsReservedName(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: ChangelogChangeTypeColumn, Type: iceberg.PrimitiveTypes.Int64, Required: true,
	})
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, "mem://changelog-reserved", nil)
	require.NoError(t, err)
	tbl := New(Identifier{"db", "changelog"}, meta, "metadata.json", nil, nil)

	_, _, err = changelogArrowSchema(tbl.NewIncrementalChangelogScan().scan)
	require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	require.ErrorContains(t, err, ChangelogChangeTypeColumn)
}

func TestChangelogReadParallelReadsAheadOfHeadTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := filepath.ToSlash(t.TempDir())
		gateIO := &reorderGateIO{}

		schema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
		)
		arrowSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
			iceberg.Properties{PropertyFormatVersion: "2", ParquetCompressionKey: "uncompressed"})
		require.NoError(t, err)

		first := writeReorderDataFile(t, arrowSchema, dir+"/data/0.parquet", 0, 2, "a")
		second := writeReorderDataFile(t, arrowSchema, dir+"/data/1.parquet", 2, 2, "b")

		task0, err := NewAddedRowsScanTask(first, nil, 0, 1)
		require.NoError(t, err)
		task1, err := NewAddedRowsScanTask(second, nil, 1, 2)
		require.NoError(t, err)

		tbl := New(Identifier{"db", "changelog"}, meta, dir+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return gateIO, nil }, nil)

		gateIO.arm(first.FilePath(), nil)

		_, records, err := tbl.NewIncrementalChangelogScan(WithMaxConcurrency(2)).Read(
			context.Background(), []ChangelogScanTask{task0, task1})
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			for rec, err := range records {
				if err != nil {
					done <- err

					return
				}
				rec.Release()
			}
			done <- nil
		}()

		synctest.Wait()
		require.GreaterOrEqual(t, gateIO.gatedCloses(), 1, "second task should be read while the first is gated")
		gateIO.release()
		require.NoError(t, <-done)
	})
}

func TestChangelogParallelTaskClonesUseSingleFileConcurrency(t *testing.T) {
	dir := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	arrowSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(t, err)
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
		iceberg.Properties{PropertyFormatVersion: "2", ParquetCompressionKey: "uncompressed"})
	require.NoError(t, err)
	first := writeReorderDataFile(t, arrowSchema, dir+"/data/0.parquet", 0, 2, "a")
	second := writeReorderDataFile(t, arrowSchema, dir+"/data/1.parquet", 2, 2, "b")
	task0, err := NewAddedRowsScanTask(first, nil, 0, 1)
	require.NoError(t, err)
	task1, err := NewAddedRowsScanTask(second, nil, 1, 2)
	require.NoError(t, err)

	tbl := New(Identifier{"db", "changelog"}, meta, dir+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)

	scan := tbl.NewIncrementalChangelogScan(WithMaxConcurrency(2))
	var (
		mu   sync.Mutex
		seen []int
	)
	scan.scan.readRecords = func(as *arrowScan, ctx context.Context, tasks []FileScanTask) (*arrow.Schema, iter.Seq2[arrow.RecordBatch, error], error) {
		mu.Lock()
		seen = append(seen, as.concurrency)
		mu.Unlock()
		return (*arrowScan).GetRecords(as, ctx, tasks)
	}

	_, records, err := scan.Read(context.Background(), []ChangelogScanTask{task0, task1})
	require.NoError(t, err)
	for rec, err := range records {
		require.NoError(t, err)
		rec.Release()
	}

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, seen)
	for _, concurrency := range seen {
		require.Equal(t, 1, concurrency)
	}
}
