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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// A copy-on-write delete must remove only the rows the filter is true for.
// Rows where the filter is NULL (because a referenced column is NULL) don't
// match it and must survive the rewrite.
func TestCopyOnWriteDeleteKeepsRowsWhereFilterIsNull(t *testing.T) {
	age := iceberg.Reference("age")
	name := iceberg.Reference("name")

	// rows: id=1 {25, "a"}, id=2 {30, NULL}, id=3 {NULL, "c"}, id=4 {40, "d"}
	cases := []struct {
		name   string
		filter iceberg.BooleanExpression
		want   []int64
	}{
		{"equal", iceberg.EqualTo(age, int64(30)), []int64{1, 3, 4}},
		{"greater than", iceberg.GreaterThan(age, int64(35)), []int64{1, 2, 3}},
		{"in", iceberg.IsIn(age, int64(30), int64(40)), []int64{1, 3}},
		// binding reduces the set to one value and the predicate to Equal
		{"in with duplicate values", iceberg.IsIn(age, int64(30), int64(30)), []int64{1, 3, 4}},
		{"not in", iceberg.NotIn(age, int64(30), int64(40)), []int64{2, 3, 4}},
		{"not in with duplicate values", iceberg.NotIn(age, int64(30), int64(30)), []int64{2, 3}},
		{"not", iceberg.NewNot(iceberg.EqualTo(age, int64(30))), []int64{2, 3}},
		{"is null", iceberg.IsNull(age), []int64{1, 2, 4}},
		{"and", iceberg.NewAnd(iceberg.EqualTo(age, int64(30)), iceberg.EqualTo(name, "c")), []int64{1, 2, 3, 4}},
		{"or", iceberg.NewOr(iceberg.EqualTo(age, int64(25)), iceberg.EqualTo(name, "c")), []int64{2, 4}},
		{"not and", iceberg.NewNot(iceberg.NewAnd(iceberg.EqualTo(age, int64(30)), iceberg.EqualTo(name, "c"))), []int64{2, 3}},
		// the literal is outside the file's bounds, so every non-NULL row
		// matches and only the NULL row keeps the file from being deleted whole
		{"not equal outside bounds", iceberg.NotEqualTo(age, int64(100)), []int64{3}},
		{"not outside bounds", iceberg.NewNot(iceberg.EqualTo(age, int64(100))), []int64{3}},
		{"not in outside bounds", iceberg.NotIn(age, int64(100), int64(200)), []int64{3}},
	}

	for _, version := range []string{"2", "3"} {
		for _, c := range cases {
			t.Run("v"+version+"/"+c.name, func(t *testing.T) {
				ctx := context.Background()
				tbl := newCopyOnWriteNullRowsTable(t, version)

				txn := tbl.NewTransaction()
				require.NoError(t, txn.Delete(ctx, c.filter, nil))
				tbl, err := txn.Commit(ctx)
				require.NoError(t, err)

				ids := scanIDs(t, tbl)
				slices.Sort(ids)
				require.Equal(t, c.want, ids)

				// the NULL row keeps the file from being deleted whole, so
				// the file must have been rewritten rather than dropped,
				// unless no row matched and the file was kept as it is
				summary := tbl.CurrentSnapshot().Summary.Properties
				if len(c.want) == 4 {
					require.Empty(t, summary["deleted-data-files"])
					require.Empty(t, summary["added-data-files"])
				} else {
					require.Equal(t, "1", summary["deleted-data-files"])
					require.Equal(t, "1", summary["added-data-files"])
				}
			})
		}
	}
}

// A filtered overwrite rewrites matched files through the same path.
func TestCopyOnWriteOverwriteKeepsRowsWhereFilterIsNull(t *testing.T) {
	ctx := context.Background()
	tbl := newCopyOnWriteNullRowsTable(t, "2")

	arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":5,"age":30,"name":"e"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	txn := tbl.NewTransaction()
	require.NoError(t, txn.OverwriteTable(ctx, data, 1024, nil,
		table.WithOverwriteFilter(iceberg.EqualTo(iceberg.Reference("age"), int64(30)))))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	ids := scanIDs(t, tbl)
	slices.Sort(ids)
	require.Equal(t, []int64{1, 3, 4, 5}, ids)
}

// For floating-point columns, NaN compares false rather than NULL, so a delete
// must remove exactly the rows a scan with the same filter returns.
func TestCopyOnWriteDeleteMatchesScanWithNaNAndNull(t *testing.T) {
	x := iceberg.Reference("x")

	cases := []struct {
		name   string
		filter iceberg.BooleanExpression
	}{
		{"less than", iceberg.LessThan(x, 5.0)},
		{"greater than or equal", iceberg.GreaterThanEqual(x, 5.0)},
		{"not less than", iceberg.NewNot(iceberg.LessThan(x, 5.0))},
		{"not equal", iceberg.NotEqualTo(x, 1.0)},
		{"is nan", iceberg.IsNaN(x)},
		{"not nan", iceberg.NotNaN(x)},
		{"not is nan", iceberg.NewNot(iceberg.IsNaN(x))},
	}

	for _, version := range []string{"2", "3"} {
		for _, c := range cases {
			t.Run("v"+version+"/"+c.name, func(t *testing.T) {
				tbl := newCopyOnWriteNaNTable(t, version,
					[]float64{1, math.NaN(), 10, 0}, []bool{true, true, true, false})
				requireDeleteMatchesScan(t, tbl, c.filter)
			})
		}
	}
}

// Row-group pruning on the rows to keep must not skip a NaN row. Parquet
// min/max leave NaN out, so with every other value on one side of 5 a pruning
// filter of x >= 5 for NOT(x < 5) would drop the whole row group.
func TestCopyOnWriteDeleteKeepsNaNRowsInPrunedRowGroups(t *testing.T) {
	x := iceberg.Reference("x")

	cases := []struct {
		name   string
		values []float64
		filter iceberg.BooleanExpression
	}{
		{"less than", []float64{1, math.NaN(), 2}, iceberg.LessThan(x, 5.0)},
		{"less than or equal", []float64{1, math.NaN(), 2}, iceberg.LessThanEqual(x, 5.0)},
		{"greater than", []float64{10, math.NaN(), 20}, iceberg.GreaterThan(x, 5.0)},
		{"greater than or equal", []float64{10, math.NaN(), 20}, iceberg.GreaterThanEqual(x, 5.0)},
		{"or", []float64{1, math.NaN(), 20}, iceberg.NewOr(iceberg.LessThan(x, 5.0), iceberg.GreaterThan(x, 10.0))},
		{"and", []float64{1, math.NaN(), 2}, iceberg.NewAnd(iceberg.GreaterThan(x, 0.0), iceberg.LessThan(x, 5.0))},
	}

	for _, version := range []string{"2", "3"} {
		for _, c := range cases {
			t.Run("v"+version+"/"+c.name, func(t *testing.T) {
				tbl := newCopyOnWriteNaNTable(t, version, c.values, nil)
				requireDeleteMatchesScan(t, tbl, c.filter)
			})
		}
	}
}

// Rows of a file written before the filtered column was added read as NULL
// and must survive, also for IsNaN, which is false rather than NULL for them.
// NotNaN is true for a NULL, like in Java's Evaluator, so those rows match it
// and are deleted along with every other non-NaN row.
func TestCopyOnWriteDeleteKeepsRowsOfFilesWithoutTheColumn(t *testing.T) {
	x := iceberg.Reference("x")

	cases := []struct {
		name   string
		filter iceberg.BooleanExpression
		want   []int64
	}{
		{"is nan", iceberg.IsNaN(x), []int64{1, 2, 3, 4, 5}},
		{"is nan and", iceberg.NewAnd(iceberg.IsNaN(x), iceberg.GreaterThan(iceberg.Reference("id"), int64(0))), []int64{1, 2, 3, 4, 5}},
		{"not nan", iceberg.NotNaN(x), []int64{6}},
		{"not is nan", iceberg.NewNot(iceberg.IsNaN(x)), []int64{6}},
		{"less than", iceberg.LessThan(x, 5.0), []int64{1, 2, 3, 4, 6}},
		{"is null", iceberg.IsNull(x), []int64{5, 6}},
	}

	for _, version := range []string{"2", "3"} {
		for _, c := range cases {
			t.Run("v"+version+"/"+c.name, func(t *testing.T) {
				ctx := context.Background()
				// ids 1 to 4 are written before x exists
				tbl := newCopyOnWriteNullRowsTable(t, version)

				txn := tbl.NewTransaction()
				require.NoError(t, txn.UpdateSchema(true, false).
					AddColumn([]string{"x"}, iceberg.PrimitiveTypes.Float64, "", false, nil).Commit())
				tbl, err := txn.Commit(ctx)
				require.NoError(t, err)

				arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
				require.NoError(t, err)
				bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
				defer bldr.Release()
				bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{5, 6}, nil)
				bldr.Field(1).(*array.Int64Builder).AppendValues([]int64{50, 60}, nil)
				bldr.Field(2).(*array.StringBuilder).AppendValues([]string{"e", "f"}, nil)
				bldr.Field(3).(*array.Float64Builder).AppendValues([]float64{1, math.NaN()}, nil)
				rec := bldr.NewRecordBatch()
				defer rec.Release()

				rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
				require.NoError(t, err)
				defer rdr.Release()

				tbl, err = tbl.Append(ctx, rdr, nil)
				require.NoError(t, err)

				txn = tbl.NewTransaction()
				require.NoError(t, txn.Delete(ctx, c.filter, nil))
				tbl, err = txn.Commit(ctx)
				require.NoError(t, err)

				ids := scanIDs(t, tbl)
				slices.Sort(ids)
				require.Equal(t, c.want, ids)
			})
		}
	}
}

// A delete drops a data file without reading it when the file's bounds prove
// that every row matches a startsWith or notStartsWith filter. The test
// removes the file from disk first, so the delete fails if it reads the file.
func TestCopyOnWriteDeleteDropsFileByPrefixBounds(t *testing.T) {
	name := iceberg.Reference("name")

	cases := []struct {
		name   string
		filter iceberg.BooleanExpression
		want   []int64
	}{
		{"starts with", iceberg.StartsWith(name, "ab"), []int64{1, 2, 3, 4}},
		{"not starts with", iceberg.NotStartsWith(name, "b"), []int64{2}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			// ids 1 to 4 have names "a", NULL, "c" and "d"
			tbl := newCopyOnWriteNullRowsTable(t, "2")
			before := dataFilePaths(t, tbl)

			arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
			require.NoError(t, err)
			data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
				`[{"id":5,"age":50,"name":"abc"},{"id":6,"age":60,"name":"abd"}]`,
			})
			require.NoError(t, err)
			defer data.Release()
			rdr := array.NewTableReader(data, -1)
			defer rdr.Release()
			tbl, err = tbl.Append(ctx, rdr, nil)
			require.NoError(t, err)

			added := slices.DeleteFunc(dataFilePaths(t, tbl), func(p string) bool {
				return slices.Contains(before, p)
			})
			require.Len(t, added, 1)
			require.NoError(t, os.Remove(strings.TrimPrefix(added[0], "file://")))

			txn := tbl.NewTransaction()
			require.NoError(t, txn.Delete(ctx, c.filter, nil))
			tbl, err = txn.Commit(ctx)
			require.NoError(t, err)

			ids := scanIDs(t, tbl)
			slices.Sort(ids)
			require.Equal(t, c.want, ids)
		})
	}
}

func dataFilePaths(t *testing.T, tbl *table.Table) []string {
	t.Helper()

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)

	paths := make([]string, 0, len(tasks))
	for _, task := range tasks {
		paths = append(paths, task.File.FilePath())
	}

	return paths
}

// requireDeleteMatchesScan deletes filter from tbl and checks that exactly the
// rows a scan with the same filter returns were removed.
func requireDeleteMatchesScan(t *testing.T, tbl *table.Table, filter iceberg.BooleanExpression) {
	t.Helper()
	ctx := context.Background()

	before := scanIDs(t, tbl)
	require.NotEmpty(t, before)
	matched := scanIDsMatching(t, tbl, filter)
	want := slices.DeleteFunc(before, func(id int64) bool {
		return slices.Contains(matched, id)
	})
	slices.Sort(want)

	txn := tbl.NewTransaction()
	require.NoError(t, txn.Delete(ctx, filter, nil))
	tbl, err := txn.Commit(ctx)
	require.NoError(t, err)

	ids := scanIDs(t, tbl)
	slices.Sort(ids)
	require.Equal(t, want, ids, "scan with the filter matched %v", matched)
}

func newCopyOnWriteNullRowsTable(t *testing.T, version string) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "age", Type: iceberg.PrimitiveTypes.Int64, Required: false},
		iceberg.NestedField{ID: 3, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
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
	tbl := table.New(table.Identifier{"db", "cow_null_rows"}, meta, metaLoc, fsF, cat)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "age", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"age":25,"name":"a"},{"id":2,"age":30,"name":null},` +
			`{"id":3,"age":null,"name":"c"},{"id":4,"age":40,"name":"d"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	rdr := array.NewTableReader(data, -1)
	defer rdr.Release()

	tbl, err = tbl.Append(context.Background(), rdr, nil)
	require.NoError(t, err)

	return tbl
}

func newCopyOnWriteNaNTable(t *testing.T, version string, values []float64, valid []bool) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Float64, Required: false},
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
	tbl := table.New(table.Identifier{"db", "cow_nan_rows"}, meta, metaLoc, fsF, cat)

	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "x", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil))
	defer bldr.Release()
	for i := range values {
		bldr.Field(0).(*array.Int64Builder).Append(int64(i + 1))
	}
	bldr.Field(1).(*array.Float64Builder).AppendValues(values, valid)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rdr.Release()

	tbl, err = tbl.Append(context.Background(), rdr, nil)
	require.NoError(t, err)

	return tbl
}

func scanIDsMatching(t *testing.T, tbl *table.Table, filter iceberg.BooleanExpression) []int64 {
	t.Helper()

	out, err := tbl.Scan(table.WithRowFilter(filter)).ToArrowTable(t.Context())
	require.NoError(t, err)
	defer out.Release()

	ids := []int64{}
	for _, chunk := range out.Column(0).Data().Chunks() {
		ids = append(ids, chunk.(*array.Int64).Int64Values()...)
	}

	return ids
}

// Regression test for #3009: boolean IN / NOT IN sets with both true and false
// must evaluate against bit-packed boolean buffers rather than byte-per-value.
func TestBooleanInFilterAndDelete(t *testing.T) {
	ctx := t.Context()
	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Bool, Required: false},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion: "2",
			table.WriteDeleteModeKey:    table.WriteModeCopyOnWrite,
		})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "bool_in"}, meta, metaLoc, fsF, cat)

	arrowSchema, err := table.SchemaToArrowSchema(schema, nil, false, false)
	require.NoError(t, err)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{
		`[{"id":1,"b":true},{"id":2,"b":false},{"id":3,"b":null},{"id":4,"b":true},{"id":5,"b":false}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	rdr := array.NewTableReader(data, -1)
	defer rdr.Release()
	tbl, err = tbl.Append(ctx, rdr, nil)
	require.NoError(t, err)

	b := iceberg.Reference("b")
	inBoth := iceberg.IsIn(b, true, false)
	notInBoth := iceberg.NotIn(b, true, false)

	gotIn := scanIDsMatching(t, tbl, inBoth)
	slices.Sort(gotIn)
	require.Equal(t, []int64{1, 2, 4, 5}, gotIn)
	require.Empty(t, scanIDsMatching(t, tbl, notInBoth))

	txn := tbl.NewTransaction()
	require.NoError(t, txn.Delete(ctx, notInBoth, nil))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	remaining := scanIDs(t, tbl)
	slices.Sort(remaining)
	require.Equal(t, []int64{1, 2, 3, 4, 5}, remaining)
}
