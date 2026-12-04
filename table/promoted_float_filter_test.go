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
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// promotedFloatCases filter a column written as float and then promoted to
// double. The rows are id=1 {1.1f}, id=2 {0.5f}, id=3 {NULL}, id=4 {NaN}.
// Read as double, 1.1f is 1.100000023841858, so it is greater than the double
// literal 1.1 and never equal to it.
func promotedFloatCases() []struct {
	name   string
	filter iceberg.BooleanExpression
	want   []int64
} {
	f := iceberg.Reference("f")

	return []struct {
		name   string
		filter iceberg.BooleanExpression
		want   []int64
	}{
		{"greater than", iceberg.GreaterThan(f, 1.1), []int64{1}},
		{"greater than or equal", iceberg.GreaterThanEqual(f, 1.1), []int64{1}},
		{"less than", iceberg.LessThan(f, 1.1), []int64{2}},
		{"less than or equal", iceberg.LessThanEqual(f, 1.1), []int64{2}},
		{"equal", iceberg.EqualTo(f, 1.1), []int64{}},
		{"not equal", iceberg.NotEqualTo(f, 1.1), []int64{1, 2, 4}},
		{"not equal negated", iceberg.NewNot(iceberg.EqualTo(f, 1.1)), []int64{1, 2, 4}},
		{"equal negated", iceberg.NewNot(iceberg.NotEqualTo(f, 1.1)), []int64{}},
		{"in", iceberg.IsIn(f, 1.1, 0.5), []int64{2}},
		{"in without float values", iceberg.IsIn(f, 1.1, 2.2), []int64{}},
		{"not in", iceberg.NotIn(f, 1.1, 0.5), []int64{1, 4}},
		{"not in without float values", iceberg.NotIn(f, 1.1, 2.2), []int64{1, 2, 4}},
		// literals a float holds exactly behave as before
		{"equal exact", iceberg.EqualTo(f, float64(float32(1.1))), []int64{1}},
		{"greater than exact", iceberg.GreaterThan(f, float64(float32(1.1))), []int64{}},
		{"greater than or equal exact", iceberg.GreaterThanEqual(f, 0.5), []int64{1, 2}},
		// literals beyond the float range
		{"less than above float range", iceberg.LessThan(f, 1e300), []int64{1, 2}},
		{"greater than above float range", iceberg.GreaterThan(f, 1e300), []int64{}},
		{"greater than below float range", iceberg.GreaterThan(f, -1e300), []int64{1, 2}},
	}
}

func TestScanFilterOnPromotedFloatColumn(t *testing.T) {
	for _, c := range promotedFloatCases() {
		t.Run(c.name, func(t *testing.T) {
			tbl := newPromotedFloatTable(t, "2")

			ids := scanIDsMatching(t, tbl, c.filter)
			slices.Sort(ids)
			require.Equal(t, c.want, ids)
		})
	}
}

func TestCopyOnWriteDeleteOnPromotedFloatColumn(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		for _, c := range promotedFloatCases() {
			t.Run("v"+version+"/"+c.name, func(t *testing.T) {
				ctx := context.Background()
				tbl := newPromotedFloatTable(t, version)

				txn := tbl.NewTransaction()
				require.NoError(t, txn.Delete(ctx, c.filter, nil))
				tbl, err := txn.Commit(ctx)
				require.NoError(t, err)

				want := slices.DeleteFunc([]int64{1, 2, 3, 4}, func(id int64) bool {
					return slices.Contains(c.want, id)
				})
				ids := scanIDs(t, tbl)
				slices.Sort(ids)
				require.Equal(t, want, ids)
			})
		}
	}
}

func newPromotedFloatTable(t *testing.T, version string) *table.Table {
	t.Helper()
	ctx := context.Background()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "f", Type: iceberg.PrimitiveTypes.Float32, Required: false},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion: version,
			table.WriteDeleteModeKey:    table.WriteModeCopyOnWrite,
		})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "promoted_float"}, meta, metaLoc, fsF, cat)

	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "f", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
	}, nil))
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4}, nil)
	bldr.Field(1).(*array.Float32Builder).AppendValues(
		[]float32{1.1, 0.5, 0, float32(math.NaN())}, []bool{true, true, false, true})
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rdr.Release()

	tbl, err = tbl.Append(ctx, rdr, nil)
	require.NoError(t, err)

	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpdateSchema(true, false).UpdateColumn([]string{"f"}, table.ColumnUpdate{
		FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Float64},
	}).Commit())
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)
	require.Equal(t, iceberg.PrimitiveTypes.Float64, tbl.Schema().Field(1).Type)

	return tbl
}
