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
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/dv"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPositionDeltaWriter_ReinsertPreservesRowID(t *testing.T) {
	ctx := context.Background()
	mem := memory.DefaultAllocator

	tbl := newV3RowLineageTestTable(t)

	// Append initial data: id=1, id=2 → _row_id 0, 1 in the initial file.
	dataSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	initial, err := array.TableFromJSON(mem, dataSchema, []string{
		`[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}]`,
	})
	require.NoError(t, err)
	defer initial.Release()

	tbl, err = tbl.Append(ctx, array.NewTableReader(initial, -1), nil)
	require.NoError(t, err)

	// Capture the initial data file so we can replace it via NewRewrite.
	initialFiles, err := planFilesAll(ctx, tbl)
	require.NoError(t, err)
	require.Len(t, initialFiles, 1)
	initialFile := initialFiles[0]

	// Create a PositionDeltaWriter and stage:
	//   - Reinsert(id=1, _row_id=0) — survivor with updated value.
	//   - Reinsert(id=2, _row_id=1) — unchanged value, passed through Reinsert
	//     to focus this test on row ID preservation.
	//   - Insert(id=99) — fresh row, gets synthesized _row_id at read time.
	w, err := table.NewPositionDeltaWriter(tbl)
	require.NoError(t, err)

	// Use _row_id values far outside any plausible synthesized first_row_id
	// range so the assertions actually prove preservation: if the writer
	// silently dropped _row_id and the reader fell back to synthesizing IDs
	// from the new file's first_row_id, the survivors would *not* land on
	// these high values. Picking small IDs (e.g. 0, 1) would be
	// indistinguishable from a synthesized 0/1 in the rewritten file.
	const (
		preservedRowID1 = int64(1) << 40
		preservedRowID2 = preservedRowID1 + 1
	)

	reinsertBatch := buildReinsertBatch(mem,
		[]int64{1, 2},
		[]string{"a_updated", "b"},
		[]int64{preservedRowID1, preservedRowID2},
	)
	defer reinsertBatch.Release()
	require.NoError(t, w.Reinsert(reinsertBatch))

	insertBatch := buildInsertBatch(mem, []int64{99}, []string{"new"})
	defer insertBatch.Release()
	require.NoError(t, w.Insert(insertBatch))

	dataFiles, err := w.Close(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, dataFiles)

	// Atomically replace the initial file with the writer's output. This is
	// a library-internal rewrite (NewRewrite skips the explicit first_row_id
	// requirement that AddDataFiles enforces for externally-written files).
	tx := tbl.NewTransaction()
	rw := tx.NewRewrite(nil)
	rw.DeleteFile(initialFile)
	for _, df := range dataFiles {
		rw.AddDataFile(df)
	}
	require.NoError(t, rw.Commit(ctx))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	// Scan with lineage — survivors must keep their original _row_ids; the
	// fresh row gets a new synthesized _row_id from the new file's first_row_id.
	scan := tbl.Scan(table.WithRowLineage())
	_, itr, err := scan.ToArrowRecords(ctx)
	require.NoError(t, err)

	rowsByID := map[int64]int64{}
	for rec, err := range itr {
		require.NoError(t, err)
		idCol := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
		rowIDCol := rec.Column(rec.Schema().FieldIndices(iceberg.RowIDColumnName)[0]).(*array.Int64)
		for i := range int(rec.NumRows()) {
			rowsByID[idCol.Value(i)] = rowIDCol.Value(i)
		}
		rec.Release()
	}

	require.Contains(t, rowsByID, int64(1))
	require.Contains(t, rowsByID, int64(2))
	require.Contains(t, rowsByID, int64(99))

	assert.Equal(t, preservedRowID1, rowsByID[1], "reinserted id=1 must preserve original _row_id")
	assert.Equal(t, preservedRowID2, rowsByID[2], "reinserted id=2 must preserve original _row_id")
	// The fresh row's synthesized _row_id must not collide with the preserved
	// survivors. With first_row_id allocated from a fresh assign-counter, it
	// will sit in a low range and the high preserved values are unreachable.
	assert.NotEqual(t, preservedRowID1, rowsByID[99])
	assert.NotEqual(t, preservedRowID2, rowsByID[99])
	newSeq := tbl.CurrentSnapshot().SequenceNumber
	assert.Equal(t, map[int64]int64{1: newSeq, 2: newSeq, 99: newSeq},
		readLineageColumnByID(t, ctx, tbl, iceberg.LastUpdatedSequenceNumberColumnName))
}

func TestPositionDeltaWriter_PreservesUpdateSequences(t *testing.T) {
	ctx := t.Context()
	mem := memory.DefaultAllocator
	tbl := newV3RowLineageTestTable(t)
	dataSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	initial, err := array.TableFromJSON(mem, dataSchema, []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"}]`,
	})
	require.NoError(t, err)
	defer initial.Release()
	tbl, err = tbl.Append(ctx, array.NewTableReader(initial, -1), nil)
	require.NoError(t, err)
	originalSeq := tbl.CurrentSnapshot().SequenceNumber
	files, err := planFilesAll(ctx, tbl)
	require.NoError(t, err)
	require.Len(t, files, 1)

	writer, err := table.NewPositionDeltaWriter(tbl)
	require.NoError(t, err)
	updated := buildReinsertBatchWithSequence(mem, []int64{1}, []string{"updated"}, []int64{0}, []int64{originalSeq})
	defer updated.Release()
	unchanged := buildReinsertBatchWithSequence(mem, []int64{2}, []string{"b"}, []int64{1}, []int64{originalSeq})
	defer unchanged.Release()
	require.NoError(t, writer.Reinsert(updated))
	require.NoError(t, writer.ReinsertUnchanged(unchanged))
	insert := buildInsertBatch(mem, []int64{3}, []string{"new"})
	defer insert.Release()
	require.NoError(t, writer.Insert(insert))
	output, err := writer.Close(ctx)
	require.NoError(t, err)

	tx := tbl.NewTransaction()
	rewrite := tx.NewRewrite(nil)
	rewrite.DeleteFile(files[0])
	for _, file := range output {
		rewrite.AddDataFile(file)
	}
	require.NoError(t, rewrite.Commit(ctx))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)
	newSeq := tbl.CurrentSnapshot().SequenceNumber
	require.Greater(t, newSeq, originalSeq)
	require.Equal(t, map[int64]int64{1: newSeq, 2: originalSeq, 3: newSeq},
		readLineageColumnByID(t, ctx, tbl, iceberg.LastUpdatedSequenceNumberColumnName))
}

func TestPositionDeltaWriter_E2ESequenceSemantics(t *testing.T) {
	for _, tc := range []struct {
		name             string
		moveUnchangedRow bool
	}{
		{name: "modified row uses new sequence"},
		{name: "unchanged moved row keeps sequence", moveUnchangedRow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mem := memory.DefaultAllocator
			tbl := newV3RowLineageTestTable(t)
			dataSchema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
				{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
			}, nil)
			initial, err := array.TableFromJSON(mem, dataSchema, []string{
				`[{"id":1,"data":"before"},{"id":2,"data":"untouched"}]`,
			})
			require.NoError(t, err)
			defer initial.Release()
			tbl, err = tbl.Append(ctx, array.NewTableReader(initial, -1), nil)
			require.NoError(t, err)
			oldSeq := tbl.CurrentSnapshot().SequenceNumber

			files, err := planFilesAll(ctx, tbl)
			require.NoError(t, err)
			require.Len(t, files, 1)
			rowIDs := readRowIDsByID(t, ctx, tbl)
			sequences := readLineageColumnByID(t, ctx, tbl, iceberg.LastUpdatedSequenceNumberColumnName)

			writer, err := table.NewPositionDeltaWriter(tbl)
			require.NoError(t, err)
			updated := buildReinsertBatchWithSequence(mem, []int64{1}, []string{"after"},
				[]int64{rowIDs[1]}, []int64{sequences[1]})
			defer updated.Release()
			// The scan sequence is intentionally supplied; Reinsert treats the row as modified.
			require.NoError(t, writer.Reinsert(updated))

			positions := []int64{0}
			if tc.moveUnchangedRow {
				unchanged := buildReinsertBatchWithSequence(mem, []int64{2}, []string{"untouched"},
					[]int64{rowIDs[2]}, []int64{sequences[2]})
				defer unchanged.Release()
				require.NoError(t, writer.ReinsertUnchanged(unchanged))
				positions = append(positions, 1)
			}

			dataFiles, err := writer.Close(ctx)
			require.NoError(t, err)
			require.NotEmpty(t, dataFiles)

			deletes := dv.NewDVWriter(iceio.LocalFS{}, func(specID int32) *iceberg.PartitionSpec {
				return tbl.Metadata().PartitionSpecByID(int(specID))
			})
			require.NoError(t, deletes.Add(files[0].FilePath(), positions,
				int32(files[0].SpecID()), files[0].Partition()))
			deleteFiles, err := deletes.Flush(ctx, tbl.Location()+"/data/position-delta-"+tc.name+".puffin")
			require.NoError(t, err)
			require.Len(t, deleteFiles, 1)

			tx := tbl.NewTransaction()
			require.NoError(t, tx.NewRowDelta(nil).AddRows(dataFiles...).AddDeletes(deleteFiles...).Commit(ctx))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)
			newSeq := tbl.CurrentSnapshot().SequenceNumber
			require.Greater(t, newSeq, oldSeq)
			require.Equal(t, map[int64]int64{1: newSeq, 2: oldSeq},
				readLineageColumnByID(t, ctx, tbl, iceberg.LastUpdatedSequenceNumberColumnName))
			require.Equal(t, map[int64]int64{1: rowIDs[1], 2: rowIDs[2]}, readRowIDsByID(t, ctx, tbl))
			require.Equal(t, map[int64]string{1: "after", 2: "untouched"}, readPositionDeltaDataByID(t, ctx, tbl))
		})
	}
}

func readPositionDeltaDataByID(t *testing.T, ctx context.Context, tbl *table.Table) map[int64]string {
	t.Helper()
	_, records, err := tbl.Scan().ToArrowRecords(ctx)
	require.NoError(t, err)
	dataByID := make(map[int64]string)
	for rec, err := range records {
		require.NoError(t, err)
		ids := rec.Column(rec.Schema().FieldIndices("id")[0]).(*array.Int64)
		data := rec.Column(rec.Schema().FieldIndices("data")[0]).(*array.String)
		for i := range int(rec.NumRows()) {
			dataByID[ids.Value(i)] = data.Value(i)
		}
		rec.Release()
	}

	return dataByID
}

// buildReinsertBatch creates an Arrow record batch with id, data, and _row_id
// columns suitable for PositionDeltaWriter.Reinsert.
func buildReinsertBatch(mem memory.Allocator, ids []int64, data []string, rowIDs []int64) arrow.RecordBatch {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: iceberg.RowIDColumnName, Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	idBldr := array.NewInt64Builder(mem)
	defer idBldr.Release()
	idBldr.AppendValues(ids, nil)

	dataBldr := array.NewStringBuilder(mem)
	defer dataBldr.Release()
	for _, s := range data {
		dataBldr.Append(s)
	}

	rowIDBldr := array.NewInt64Builder(mem)
	defer rowIDBldr.Release()
	rowIDBldr.AppendValues(rowIDs, nil)

	idArr := idBldr.NewArray()
	defer idArr.Release()
	dataArr := dataBldr.NewArray()
	defer dataArr.Release()
	rowIDArr := rowIDBldr.NewArray()
	defer rowIDArr.Release()

	return array.NewRecordBatch(schema, []arrow.Array{idArr, dataArr, rowIDArr}, int64(len(ids)))
}

func buildReinsertBatchWithSequence(mem memory.Allocator, ids []int64, data []string, rowIDs, sequences []int64) arrow.RecordBatch {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: iceberg.RowIDColumnName, Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: iceberg.LastUpdatedSequenceNumberColumnName, Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	builder.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
	for _, value := range data {
		builder.Field(1).(*array.StringBuilder).Append(value)
	}
	builder.Field(2).(*array.Int64Builder).AppendValues(rowIDs, nil)
	builder.Field(3).(*array.Int64Builder).AppendValues(sequences, nil)

	return builder.NewRecordBatch()
}

// buildInsertBatch creates an Arrow record batch with id and data columns.
func buildInsertBatch(mem memory.Allocator, ids []int64, data []string) arrow.RecordBatch {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	idBldr := array.NewInt64Builder(mem)
	defer idBldr.Release()
	idBldr.AppendValues(ids, nil)

	dataBldr := array.NewStringBuilder(mem)
	defer dataBldr.Release()
	for _, s := range data {
		dataBldr.Append(s)
	}

	idArr := idBldr.NewArray()
	defer idArr.Release()
	dataArr := dataBldr.NewArray()
	defer dataArr.Release()

	return array.NewRecordBatch(schema, []arrow.Array{idArr, dataArr}, int64(len(ids)))
}

// planFilesAll returns every data file currently visible in the table's
// scan plan — used by tests that want to take a single existing data file
// and feed it back into NewRewrite.
func planFilesAll(ctx context.Context, tbl *table.Table) ([]iceberg.DataFile, error) {
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		return nil, err
	}
	files := make([]iceberg.DataFile, 0, len(tasks))
	for _, t := range tasks {
		files = append(files, t.File)
	}

	return files, nil
}

func TestPositionDeltaWriter_RequiresV3(t *testing.T) {
	tbl := newV3RowLineageTestTable(t)
	// newV3RowLineageTestTable already creates a v3 table, so this should succeed.
	w, err := table.NewPositionDeltaWriter(tbl)
	require.NoError(t, err)
	require.NotNil(t, w)
}

func TestPositionDeltaWriter_NilTable(t *testing.T) {
	w, err := table.NewPositionDeltaWriter(nil)
	require.Error(t, err)
	assert.True(t, errors.Is(err, iceberg.ErrInvalidArgument))
	require.Nil(t, w)
}

func TestPositionDeltaWriter_ReinsertRejectsNullRowID(t *testing.T) {
	mem := memory.DefaultAllocator
	tbl := newV3RowLineageTestTable(t)

	w, err := table.NewPositionDeltaWriter(tbl)
	require.NoError(t, err)

	// Build a batch with a null _row_id.
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: iceberg.RowIDColumnName, Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	idBldr := array.NewInt64Builder(mem)
	defer idBldr.Release()
	idBldr.Append(1)
	rowIDBldr := array.NewInt64Builder(mem)
	defer rowIDBldr.Release()
	rowIDBldr.AppendNull()

	idArr := idBldr.NewArray()
	defer idArr.Release()
	rowIDArr := rowIDBldr.NewArray()
	defer rowIDArr.Release()

	batch := array.NewRecordBatch(schema, []arrow.Array{idArr, rowIDArr}, 1)
	defer batch.Release()

	err = w.Reinsert(batch)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must not contain null")
}

func TestPositionDeltaWriter_ReinsertRejectsMissingColumn(t *testing.T) {
	mem := memory.DefaultAllocator
	tbl := newV3RowLineageTestTable(t)

	w, err := table.NewPositionDeltaWriter(tbl)
	require.NoError(t, err)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)

	idBldr := array.NewInt64Builder(mem)
	defer idBldr.Release()
	idBldr.Append(1)
	idArr := idBldr.NewArray()
	defer idArr.Release()

	batch := array.NewRecordBatch(schema, []arrow.Array{idArr}, 1)
	defer batch.Release()

	err = w.Reinsert(batch)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must contain _row_id")
}

func TestPositionDeltaWriter_RejectsDuplicateRowIDColumns(t *testing.T) {
	for _, layout := range []struct {
		name       string
		appendRows func(first, second *array.Int64Builder)
	}{
		{"both null", func(first, second *array.Int64Builder) {
			first.AppendNull()
			second.AppendNull()
		}},
		{"both non-null", func(first, second *array.Int64Builder) {
			first.Append(10)
			second.Append(11)
		}},
	} {
		t.Run(layout.name, func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64},
				{Name: iceberg.RowIDColumnName, Type: arrow.PrimitiveTypes.Int64, Nullable: true},
				{Name: iceberg.RowIDColumnName, Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			}, nil)
			builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
			defer builder.Release()
			builder.Field(0).(*array.Int64Builder).Append(1)
			layout.appendRows(builder.Field(1).(*array.Int64Builder), builder.Field(2).(*array.Int64Builder))
			batch := builder.NewRecordBatch()
			defer batch.Release()

			for _, operation := range []struct {
				name string
				call func(*table.PositionDeltaWriter) error
			}{
				{"Reinsert", func(w *table.PositionDeltaWriter) error { return w.Reinsert(batch) }},
				{"Insert", func(w *table.PositionDeltaWriter) error { return w.Insert(batch) }},
			} {
				t.Run(operation.name, func(t *testing.T) {
					writer, err := table.NewPositionDeltaWriter(newV3RowLineageTestTable(t))
					require.NoError(t, err)
					err = operation.call(writer)
					require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
					require.ErrorContains(t, err, "multiple _row_id columns")
				})
			}
		})
	}
}

func TestPositionDeltaWriter_ValidatesUpdateSequenceColumns(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reinsert  bool
		seqFields int
		seqType   arrow.DataType
		nonNull   bool
		wantError string
	}{
		{"duplicate on reinsert", true, 2, arrow.PrimitiveTypes.Int64, false, "multiple " + iceberg.LastUpdatedSequenceNumberColumnName},
		{"duplicate on insert", false, 2, arrow.PrimitiveTypes.Int64, false, "multiple " + iceberg.LastUpdatedSequenceNumberColumnName},
		{"wrong type", true, 1, arrow.BinaryTypes.String, true, "must be int64"},
		{"insert with existing sequence", false, 1, arrow.PrimitiveTypes.Int64, true, "must be all null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := []arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}
			if tc.reinsert {
				fields = append(fields, arrow.Field{Name: iceberg.RowIDColumnName, Type: arrow.PrimitiveTypes.Int64})
			}
			for range tc.seqFields {
				fields = append(fields, arrow.Field{Name: iceberg.LastUpdatedSequenceNumberColumnName, Type: tc.seqType, Nullable: true})
			}
			builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(fields, nil))
			defer builder.Release()
			for i := range fields {
				switch b := builder.Field(i).(type) {
				case *array.Int64Builder:
					if i < len(fields)-tc.seqFields || tc.nonNull {
						b.Append(1)
					} else {
						b.AppendNull()
					}
				case *array.StringBuilder:
					b.Append("invalid")
				}
			}
			batch := builder.NewRecordBatch()
			defer batch.Release()
			writer, err := table.NewPositionDeltaWriter(newV3RowLineageTestTable(t))
			require.NoError(t, err)
			if tc.reinsert {
				err = writer.Reinsert(batch)
			} else {
				err = writer.Insert(batch)
			}
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}

func TestPositionDeltaWriter_ReinsertUnchangedRequiresSequence(t *testing.T) {
	for _, tc := range []struct {
		name        string
		includeSeq  bool
		wantErrText string
	}{
		{name: "missing sequence", wantErrText: "must contain " + iceberg.LastUpdatedSequenceNumberColumnName},
		{name: "null sequence", includeSeq: true, wantErrText: "must not contain null values"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := []arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
				{Name: iceberg.RowIDColumnName, Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			}
			if tc.includeSeq {
				fields = append(fields, arrow.Field{
					Name: iceberg.LastUpdatedSequenceNumberColumnName,
					Type: arrow.PrimitiveTypes.Int64, Nullable: true,
				})
			}
			builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(fields, nil))
			defer builder.Release()
			builder.Field(0).(*array.Int64Builder).Append(1)
			builder.Field(1).(*array.Int64Builder).Append(1)
			if tc.includeSeq {
				builder.Field(2).(*array.Int64Builder).AppendNull()
			}
			batch := builder.NewRecordBatch()
			defer batch.Release()

			writer, err := table.NewPositionDeltaWriter(newV3RowLineageTestTable(t))
			require.NoError(t, err)
			err = writer.ReinsertUnchanged(batch)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, tc.wantErrText)
		})
	}
}
