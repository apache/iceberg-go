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
	"iter"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestScanRowLineagePreservedAcrossPrunedRowGroups: a filter that prunes a
// leading row group must not renumber survivors' _row_id (= first_row_id +
// ORIGINAL position). Two row groups (ids 1..5, 6..10); id > 5 prunes the first
// via stats, and the unfiltered baseline spans both, exercising multiple batches.
func TestScanRowLineagePreservedAcrossPrunedRowGroups(t *testing.T) {
	ctx := context.Background()
	tbl := newV3RowLineageTestTable(t)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{table.ParquetRowGroupLimitKey: "5"}))
	tbl, err := tx.Commit(ctx)
	require.NoError(t, err)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"},` +
			`{"id":5,"data":"e"},{"id":6,"data":"f"},{"id":7,"data":"g"},{"id":8,"data":"h"},` +
			`{"id":9,"data":"i"},{"id":10,"data":"j"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)

	// Without two row groups there is nothing to prune and the test would pass
	// even with the bug (it was verified to fail without the fix).
	require.Equal(t, 2, parquetRowGroupCount(t, tbl), "file must have multiple row groups to prune")

	full := rowIDByID(t, tbl)
	require.Equal(t, map[int64]int64{1: 0, 2: 1, 3: 2, 4: 3, 5: 4, 6: 5, 7: 6, 8: 7, 9: 8, 10: 9}, full)

	got := rowIDByID(t, tbl,
		table.WithRowFilter(iceberg.GreaterThan(iceberg.Reference("id"), int64(5))))

	assert.Equal(t, map[int64]int64{6: 5, 7: 6, 8: 7, 9: 8, 10: 9}, got,
		"a pruned leading row group must not renumber surviving rows' _row_id")
}

// TestScanRowLineagePreservedThroughEqualityDeletes: equality deletes drop rows
// during the scan (a distinct pipeline step from DVs), so survivors must keep
// their original _row_id.
func TestScanRowLineagePreservedThroughEqualityDeletes(t *testing.T) {
	ctx := context.Background()
	tbl := newV3RowLineageTestTable(t)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"},{"id":5,"data":"e"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)
	require.Equal(t, map[int64]int64{1: 0, 2: 1, 3: 2, 4: 3, 5: 4}, rowIDByID(t, tbl))

	eqDelPath := tbl.Location() + "/data/eq-del.parquet"
	delSc, err := table.SchemaToArrowSchema(
		iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}),
		nil, true, false)
	require.NoError(t, err)
	writeParquetFile(t, eqDelPath, delSc, `[{"id": 2}, {"id": 4}]`)

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
		eqDelPath, iceberg.ParquetFile, nil, nil, nil, 2, 256)
	require.NoError(t, err)
	b.EqualityFieldIDs([]int{1})

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddDeletes(b.Build())
	require.NoError(t, rd.Commit(ctx))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	assert.Equal(t, map[int64]int64{1: 0, 3: 2, 5: 4}, rowIDByID(t, tbl),
		"equality-deleted rows must not renumber surviving rows' _row_id")
}

// TestScanRowLineagePreservedThroughPositionalDeletes: a legacy Parquet position-delete
// file, committed before the v3 upgrade, drops rows during the scan; survivors must
// keep their original _row_id.
func TestScanRowLineagePreservedThroughPositionalDeletes(t *testing.T) {
	ctx := context.Background()
	tbl := newV2RowLineageTestTable(t)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"},{"id":4,"data":"d"},{"id":5,"data":"e"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	dataPath := tasks[0].File.FilePath()

	// Delete positions 1 and 3 (id=2, id=4) of the data file.
	posDelPath := tbl.Location() + "/data/pos-del.parquet"
	posSc, err := table.SchemaToArrowSchema(iceberg.PositionalDeleteSchema, nil, true, false)
	require.NoError(t, err)
	writeParquetFile(t, posDelPath, posSc,
		fmt.Sprintf(`[{"file_path":%q,"pos":1},{"file_path":%q,"pos":3}]`, dataPath, dataPath))

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		posDelPath, iceberg.ParquetFile, nil, nil, nil, 2, 256)
	require.NoError(t, err)
	tbl = commitLegacyPosDelete(t, tbl, b.Build())

	assert.Equal(t, map[int64]int64{1: 0, 3: 2, 5: 4}, rowIDByID(t, tbl),
		"position-deleted rows must not renumber surviving rows' _row_id")
}

// parquetRowGroupCount opens the table's single data file and returns its
// Parquet row-group count.
func parquetRowGroupCount(t *testing.T, tbl *table.Table) int {
	t.Helper()

	tasks, err := tbl.Scan().PlanFiles(context.Background())
	require.NoError(t, err)
	require.Len(t, tasks, 1)

	f, err := iceio.LocalFS{}.Open(context.Background(), tasks[0].File.FilePath())
	require.NoError(t, err)
	rdr, err := file.NewParquetReader(f)
	require.NoError(t, err)
	defer rdr.Close()

	return rdr.NumRowGroups()
}

// TestScanRowLineageNullBeforeV3Upgrade: a snapshot written before a table was
// upgraded to v3 has no first-row-id, so its data files have a null
// first_row_id. Per the v3 reader requirements a reader must then produce null
// for both _row_id and _last_updated_sequence_number, although the files do have
// a data sequence number. The first v3 snapshot assigns first_row_id to the same
// files, and from then on both columns are inherited.
func TestScanRowLineageNullBeforeV3Upgrade(t *testing.T) {
	ctx := context.Background()
	mem := memory.DefaultAllocator
	tbl := newV2RowLineageTestTable(t)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	appendRows := func(tbl *table.Table, rows string) *table.Table {
		data, err := array.TableFromJSON(mem, arrowSchema, []string{rows})
		require.NoError(t, err)
		defer data.Release()
		tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
		require.NoError(t, err)

		return tbl
	}

	tbl = appendRows(tbl, `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}]`)
	v2Snapshot := tbl.CurrentSnapshot().SnapshotID

	tx := tbl.NewTransaction()
	require.NoError(t, tx.UpgradeFormatVersion(3))
	tbl, err := tx.Commit(ctx)
	require.NoError(t, err)

	// Upgraded but not yet written: the current snapshot is still the v2 one.
	assert.Equal(t, map[int64][2]*int64{1: {nil, nil}, 2: {nil, nil}},
		lineageByID(t, tbl, table.WithSnapshotID(v2Snapshot)),
		"a snapshot without first-row-id must read null for both lineage columns")

	tbl = appendRows(tbl, `[{"id": 3, "data": "c"}]`)

	assert.Equal(t, map[int64][2]*int64{1: {nil, nil}, 2: {nil, nil}},
		lineageByID(t, tbl, table.WithSnapshotID(v2Snapshot)),
		"the pre-upgrade snapshot must still read null after a v3 commit")

	// Each row keeps its data sequence number. Which file inherits row IDs
	// first follows the manifest-list order, so only check that the three rows
	// share 0..2 and that the v2-era file's two rows are consecutive.
	got := lineageByID(t, tbl)
	require.Len(t, got, 3)
	rowIDs := make([]int64, 0, len(got))
	for id, want := range map[int64]int64{1: 1, 2: 1, 3: 2} {
		lineage := got[id]
		require.NotNilf(t, lineage[0], "id %d must have a _row_id", id)
		require.NotNilf(t, lineage[1], "id %d must have a _last_updated_sequence_number", id)
		assert.Equalf(t, want, *lineage[1], "_last_updated_sequence_number of id %d", id)
		rowIDs = append(rowIDs, *lineage[0])
	}
	assert.ElementsMatch(t, []int64{0, 1, 2}, rowIDs)
	assert.Equal(t, *got[1][0]+1, *got[2][0], "rows of one data file get consecutive row IDs")
}

// TestScanRowLineageNullFirstRowIDIgnoresStoredValues: a data file with a null
// first_row_id must read null for _row_id and _last_updated_sequence_number even
// when it stores values for them. The v3 reader requirements keep stored
// non-null values only when first_row_id is set; Java and PyIceberg return null
// here. The control case reads the same file with a first_row_id to show the
// stored values are really in the file. Each case also runs with a positional
// delete, a pipeline stage that comes after the nulling step.
func TestScanRowLineageNullFirstRowIDIgnoresStoredValues(t *testing.T) {
	ctx := context.Background()
	tbl := newV3RowLineageTestTable(t)

	field := func(name string, id int, typ arrow.DataType, nullable bool) arrow.Field {
		return arrow.Field{
			Name: name, Type: typ, Nullable: nullable,
			Metadata: arrow.NewMetadata([]string{table.ArrowParquetFieldIDKey}, []string{strconv.Itoa(id)}),
		}
	}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		field("id", 1, arrow.PrimitiveTypes.Int64, false),
		field("data", 2, arrow.BinaryTypes.String, true),
		field(iceberg.RowIDColumnName, iceberg.RowIDFieldID, arrow.PrimitiveTypes.Int64, true),
		field(iceberg.LastUpdatedSequenceNumberColumnName, iceberg.LastUpdatedSequenceNumberFieldID,
			arrow.PrimitiveTypes.Int64, true),
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id": 1, "data": "a", "_row_id": 500, "_last_updated_sequence_number": 7},
		  {"id": 2, "data": "b", "_row_id": 501, "_last_updated_sequence_number": 7},
		  {"id": 3, "data": "c", "_row_id": 502, "_last_updated_sequence_number": 7}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	path := tbl.Location() + "/data/stored-lineage.parquet"
	out, err := iceio.LocalFS{}.Create(ctx, path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(data, out, data.NumRows(), parquet.NewWriterProperties(),
		pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))) // WriteTable closes out

	f, err := iceio.LocalFS{}.Open(ctx, path)
	require.NoError(t, err)
	info, err := f.Stat()
	require.NoError(t, err)
	require.NoError(t, f.Close())

	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path,
		iceberg.ParquetFile, nil, nil, nil, data.NumRows(), info.Size())
	require.NoError(t, err)
	dataFile := builder.Build()

	// Delete position 1 (id 2).
	posDelPath := tbl.Location() + "/data/stored-lineage-pos-del.parquet"
	posSc, err := table.SchemaToArrowSchema(iceberg.PositionalDeleteSchema, nil, true, false)
	require.NoError(t, err)
	writeParquetFile(t, posDelPath, posSc, fmt.Sprintf(`[{"file_path":%q,"pos":1}]`, path))
	posDelBuilder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		posDelPath, iceberg.ParquetFile, nil, nil, nil, 1, 256)
	require.NoError(t, err)
	posDel := posDelBuilder.Build()

	read := func(firstRowID *int64, deletes ...iceberg.DataFile) map[int64][2]*int64 {
		sequence := int64(3)
		task := table.FileScanTask{
			File: dataFile, Length: info.Size(), DeleteFiles: deletes,
			FirstRowID: firstRowID, DataSequenceNumber: &sequence,
		}
		_, itr, err := tbl.Scan(table.WithRowLineage()).ReadTasks(ctx, []table.FileScanTask{task})
		require.NoError(t, err)

		return lineageFromRecords(t, itr)
	}

	assert.Equal(t, map[int64][2]*int64{1: {nil, nil}, 2: {nil, nil}, 3: {nil, nil}}, read(nil),
		"a null first_row_id must read null for both lineage columns, whatever the file stores")
	assert.Equal(t, map[int64][2]*int64{1: {nil, nil}, 3: {nil, nil}}, read(nil, posDel),
		"a positional delete drops its row and the survivors still read null")

	ptr := func(v int64) *int64 { return &v }
	assert.Equal(t, map[int64][2]*int64{1: {ptr(500), ptr(7)}, 2: {ptr(501), ptr(7)}, 3: {ptr(502), ptr(7)}},
		read(ptr(1_000)), "with a first_row_id, stored non-null values are read without modification")
	assert.Equal(t, map[int64][2]*int64{1: {ptr(500), ptr(7)}, 3: {ptr(502), ptr(7)}},
		read(ptr(1_000), posDel), "a positional delete keeps the survivors' stored values")
}

// lineageByID scans tbl with row lineage and returns each row's _row_id and
// _last_updated_sequence_number keyed by id, with nil for a null value.
func lineageByID(t *testing.T, tbl *table.Table, opts ...table.ScanOption) map[int64][2]*int64 {
	t.Helper()

	opts = append(opts, table.WithRowLineage())
	_, itr, err := tbl.Scan(opts...).ToArrowRecords(context.Background())
	require.NoError(t, err)

	return lineageFromRecords(t, itr)
}

// lineageFromRecords returns each row's _row_id and
// _last_updated_sequence_number keyed by id, with nil for a null value.
func lineageFromRecords(t *testing.T, itr iter.Seq2[arrow.RecordBatch, error]) map[int64][2]*int64 {
	t.Helper()

	got := map[int64][2]*int64{}
	for rec, err := range itr {
		require.NoError(t, err)
		ids := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
		var cols [2]*array.Int64
		for i, name := range []string{iceberg.RowIDColumnName, iceberg.LastUpdatedSequenceNumberColumnName} {
			idx := rec.Schema().FieldIndices(name)
			require.NotEmptyf(t, idx, "%s must be projected", name)
			cols[i] = rec.Column(idx[0]).(*array.Int64)
		}
		for r := range int(rec.NumRows()) {
			var row [2]*int64
			for i, col := range cols {
				if !col.IsNull(r) {
					v := col.Value(r)
					row[i] = &v
				}
			}
			got[ids.Value(r)] = row
		}
		rec.Release()
	}

	return got
}
