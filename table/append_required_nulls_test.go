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
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newRequiredNullsTestTable(t *testing.T, spec iceberg.PartitionSpec) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		)},
		iceberg.NestedField{ID: 4, Name: "l", Type: iceberg.NewListType(5, iceberg.PrimitiveTypes.Int32, true)},
	)
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	return table.New(table.Identifier{"db", "required_nulls"}, meta, location+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, &rowDeltaCatalog{metadata: meta})
}

func requiredNullsArrowSchema(nullable bool) *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: nullable},
		{Name: "s", Type: arrow.StructOf(
			arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: nullable}), Nullable: true},
		{Name: "l", Type: arrow.ListOfField(
			arrow.Field{Name: "element", Type: arrow.PrimitiveTypes.Int32, Nullable: nullable}), Nullable: true},
	}, nil)
}

func TestAppendRejectsNullsInRequiredFields(t *testing.T) {
	tests := []struct {
		name     string
		nullable bool
		rows     string
		field    string
	}{
		{
			name:     "top-level column",
			nullable: true,
			rows:     `[{"id": 1, "s": {"x": 1}, "l": [1]}, {"id": null, "s": {"x": 2}, "l": [2]}]`,
			field:    "required field id",
		},
		{
			name:     "non-nullable arrow field holding nulls",
			nullable: false,
			rows:     `[{"id": null, "s": {"x": 1}, "l": [1]}]`,
			field:    "required field id",
		},
		{
			name:     "struct field under a non-null struct",
			nullable: true,
			rows:     `[{"id": 1, "s": {"x": null}, "l": [1]}]`,
			field:    "required field s.x",
		},
		{
			name:     "list element",
			nullable: true,
			rows:     `[{"id": 1, "s": {"x": 1}, "l": [1, null, 3]}]`,
			field:    "required field l.element",
		},
	}

	specs := map[string]iceberg.PartitionSpec{
		"unpartitioned": *iceberg.UnpartitionedSpec,
		"partitioned": iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: 4},
		}),
	}

	for specName, spec := range specs {
		for _, tt := range tests {
			t.Run(specName+"/"+tt.name, func(t *testing.T) {
				tbl := newRequiredNullsTestTable(t, spec)
				sc := requiredNullsArrowSchema(tt.nullable)
				rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc, strings.NewReader(tt.rows))
				require.NoError(t, err)
				defer rec.Release()

				rdr, err := array.NewRecordReader(sc, []arrow.RecordBatch{rec})
				require.NoError(t, err)
				defer rdr.Release()

				tx := tbl.NewTransaction()
				err = tx.Append(t.Context(), rdr, nil)
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
				assert.ErrorContains(t, err, "cannot write null values to "+tt.field)
			})
		}
	}
}

func TestAppendTableRejectsNullsInRequiredFields(t *testing.T) {
	tbl := newRequiredNullsTestTable(t, *iceberg.UnpartitionedSpec)
	sc := requiredNullsArrowSchema(true)
	data, err := array.TableFromJSON(memory.DefaultAllocator, sc,
		[]string{`[{"id": null, "s": null, "l": null}]`})
	require.NoError(t, err)
	defer data.Release()

	tx := tbl.NewTransaction()
	err = tx.AppendTable(t.Context(), data, 1024, nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.ErrorContains(t, err, "cannot write null values to required field id")
}

func TestAppendAllowsNullsUnderNullOptionalParents(t *testing.T) {
	tbl := newRequiredNullsTestTable(t, *iceberg.UnpartitionedSpec)
	sc := requiredNullsArrowSchema(true)
	data, err := array.TableFromJSON(memory.DefaultAllocator, sc,
		[]string{`[{"id": 1, "s": null, "l": null}, {"id": 2, "s": {"x": 2}, "l": [2]}]`})
	require.NoError(t, err)
	defer data.Release()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AppendTable(t.Context(), data, 1024, nil))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	result, err := tbl.Scan().ToArrowTable(t.Context())
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 2, result.NumRows())
	s := result.Column(1).Data().Chunk(0)
	assert.True(t, s.IsNull(0))
	assert.True(t, s.IsValid(1))
	l := result.Column(2).Data().Chunk(0)
	assert.True(t, l.IsNull(0))
	assert.True(t, l.IsValid(1))
}

func TestWriteRecordsRejectsNullsInNonNullableArrowFields(t *testing.T) {
	tbl := newRequiredNullsTestTable(t, *iceberg.UnpartitionedSpec)
	sc := requiredNullsArrowSchema(false)
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc,
		strings.NewReader(`[{"id": null, "s": {"x": 1}, "l": [1]}]`))
	require.NoError(t, err)
	defer rec.Release()

	records := func(yield func(arrow.RecordBatch, error) bool) {
		rec.Retain()
		yield(rec, nil)
	}

	var writeErr error
	for _, err := range table.WriteRecords(t.Context(), tbl, sc, records) {
		if err != nil {
			writeErr = err

			break
		}
	}
	require.ErrorIs(t, writeErr, iceberg.ErrInvalidArgument)
	assert.ErrorContains(t, writeErr, "cannot write null values to required field id")
}

func TestAppendRejectsUnknownNullCountInRequiredListElement(t *testing.T) {
	tbl := newRequiredNullsTestTable(t, *iceberg.UnpartitionedSpec)
	sc, err := table.SchemaToArrowSchemaWithOptions(tbl.Schema(), table.ArrowSchemaOptions{
		IncludeFieldIDs: true, TableProperties: tbl.Properties(),
	})
	require.NoError(t, err)

	base, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc, strings.NewReader(
		`[{"id": 1, "s": {"x": 1}, "l": [10, null, 30]}]`))
	require.NoError(t, err)
	defer base.Release()

	original := base.Column(2).(*array.List)
	elements := array.NewSlice(original.ListValues(), 0, int64(original.ListValues().Len()))
	defer elements.Release()
	require.Equal(t, array.UnknownNullCount, elements.Data().NullN())

	data := array.NewData(original.DataType(), original.Len(), original.Data().Buffers(),
		[]arrow.ArrayData{elements.Data()}, original.Data().NullN(), original.Data().Offset())
	rebuilt := array.NewListData(data)
	data.Release()
	defer rebuilt.Release()

	rec := array.NewRecordBatch(sc, []arrow.Array{base.Column(0), base.Column(1), rebuilt}, base.NumRows())
	defer rec.Release()
	rdr, err := array.NewRecordReader(sc, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rdr.Release()

	tx := tbl.NewTransaction()
	err = tx.Append(t.Context(), rdr, nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "cannot write null values to required field l.element")
}

// TestAppendKeepsRequiredNullErrorAcrossBatches checks that the error survives
// when more batches follow the bad one. Once the writer stops, later Add calls
// used to return ErrWriterClosed or context.Canceled instead.
func TestAppendKeepsRequiredNullErrorAcrossBatches(t *testing.T) {
	specs := map[string]iceberg.PartitionSpec{
		"unpartitioned": *iceberg.UnpartitionedSpec,
		"partitioned": iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: 4},
		}),
	}

	sc := requiredNullsArrowSchema(true)
	bad, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc,
		strings.NewReader(`[{"id": 1, "s": {"x": null}, "l": [1]}]`))
	require.NoError(t, err)
	defer bad.Release()
	good, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc,
		strings.NewReader(`[{"id": 1, "s": {"x": 1}, "l": [1]}]`))
	require.NoError(t, err)
	defer good.Release()

	batches := []arrow.RecordBatch{bad}
	for range 200 {
		batches = append(batches, good)
	}

	for name, spec := range specs {
		t.Run(name, func(t *testing.T) {
			for range 20 {
				rdr, err := array.NewRecordReader(sc, batches)
				require.NoError(t, err)

				err = newRequiredNullsTestTable(t, spec).NewTransaction().Append(t.Context(), rdr, nil)
				rdr.Release()
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
				require.ErrorContains(t, err, "cannot write null values to required field s.x")
			}
		})
	}
}
