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
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newUnknownWriteTable(t *testing.T, spec iceberg.PartitionSpec, fields ...iceberg.NestedField) *Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	meta, err := NewMetadata(iceberg.NewSchema(0, fields...), &spec, UnsortedSortOrder, location,
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)

	return New(Identifier{"default", "unknown_write"}, meta, location+"/metadata/00000.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, &countingCatalog{metadata: meta})
}

func unknownWriteRows(t *testing.T, sc *iceberg.Schema, rows string) arrow.Table {
	t.Helper()

	arrowSchema, err := SchemaToArrowSchema(sc, nil, true, false)
	require.NoError(t, err)
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(rows))
	require.NoError(t, err)
	defer rec.Release()

	tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	t.Cleanup(tbl.Release)

	return tbl
}

func scanUnknownWriteRows(t *testing.T, tbl *Table, filter iceberg.BooleanExpression) string {
	t.Helper()

	_, records, err := tbl.Scan(WithRowFilter(filter)).ToArrowRecords(t.Context())
	require.NoError(t, err)

	var rows []string
	for rec, err := range records {
		require.NoError(t, err)
		data, err := rec.MarshalJSON()
		require.NoError(t, err)
		rec.Release()
		if body := strings.Trim(strings.TrimSpace(string(data)), "[]"); body != "" {
			rows = append(rows, body)
		}
	}

	return "[" + strings.Join(rows, ",") + "]"
}

func promoteUnknown(t *testing.T, tbl *Table, typ iceberg.Type, path ...string) *Table {
	t.Helper()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.UpdateSchema(true, false).UpdateColumn(path, ColumnUpdate{
		FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: typ},
	}).Commit())
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

func parquetColumnPaths(t *testing.T, path string) []string {
	t.Helper()

	rdr, err := file.OpenParquetFile(path, false)
	require.NoError(t, err)
	defer rdr.Close()

	sc := rdr.MetaData().Schema
	paths := make([]string, sc.NumColumns())
	for i := range paths {
		paths[i] = sc.Column(i).Path()
	}

	return paths
}

func TestWriteOmitsUnknownFields(t *testing.T) {
	inner := func(firstID int) iceberg.StructType {
		return iceberg.NewStructType(
			iceberg.NestedField{ID: firstID, Name: "u", Type: iceberg.UnknownType{}},
			iceberg.NestedField{ID: firstID + 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32})
	}
	fields := []iceberg.NestedField{
		{ID: 1, Name: "unk", Type: iceberg.UnknownType{}},
		{ID: 2, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
		{ID: 3, Name: "s", Type: inner(10)},
		{ID: 4, Name: "l", Type: iceberg.NewListType(20, inner(21), false)},
		{ID: 5, Name: "m", Type: iceberg.NewMapType(30, iceberg.PrimitiveTypes.String, 31, inner(32), false)},
	}
	rows := `[
		{"unk":null,"id":1,"s":{"u":null,"a":7},"l":[{"u":null,"a":8},null],"m":[{"key":"k","value":{"u":null,"a":9}}]},
		{"unk":null,"id":1,"s":null,"l":null,"m":null}
	]`

	for _, tt := range []struct {
		name   string
		source string
	}{
		{name: "unpartitioned"},
		{name: "partitioned", source: "id"},
		{name: "partitioned by the unknown column", source: "unk"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := *iceberg.UnpartitionedSpec
			if tt.source != "" {
				field, ok := iceberg.NewSchema(0, fields...).FindFieldByName(tt.source)
				require.True(t, ok)
				spec = iceberg.NewPartitionSpec(iceberg.PartitionField{
					SourceIDs: []int{field.ID}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
				})
			}

			tbl := newUnknownWriteTable(t, spec, fields...)
			tbl, err := tbl.AppendTable(t.Context(), unknownWriteRows(t, tbl.Schema(), rows), 10, nil)
			require.NoError(t, err)

			tasks, err := tbl.Scan().PlanFiles(t.Context())
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			dataFile := tasks[0].File
			assert.Equal(t, []string{"id", "s.a", "l.list.element.a", "m.key_value.key", "m.key_value.value.a"},
				parquetColumnPaths(t, dataFile.FilePath()))

			for _, name := range []string{"unk", "s.u", "l.element.u", "m.value.u"} {
				field, ok := tbl.Schema().FindFieldByName(name)
				require.True(t, ok, name)
				assert.NotContains(t, dataFile.ValueCounts(), field.ID, name)
				assert.NotContains(t, dataFile.ColumnSizes(), field.ID, name)
			}

			assert.JSONEq(t, rows, scanUnknownWriteRows(t, tbl, iceberg.AlwaysTrue{}))
		})
	}
}

func TestWriteRejectsFieldsWithOnlyUnknown(t *testing.T) {
	id := iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32}
	onlyUnknown := iceberg.NewStructType(iceberg.NestedField{ID: 10, Name: "u", Type: iceberg.UnknownType{}})

	for _, tt := range []struct {
		name   string
		fields []iceberg.NestedField
		errMsg string
	}{
		{
			name:   "struct",
			fields: []iceberg.NestedField{id, {ID: 2, Name: "s", Type: onlyUnknown}},
			errMsg: "cannot write struct s with only unknown fields to data files",
		},
		{
			name:   "list",
			fields: []iceberg.NestedField{id, {ID: 2, Name: "l", Type: iceberg.NewListType(10, iceberg.UnknownType{}, false)}},
			errMsg: "cannot write list l with unknown elements to data files",
		},
		{
			name: "map",
			fields: []iceberg.NestedField{id, {
				ID: 2, Name: "m",
				Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.UnknownType{}, false),
			}},
			errMsg: "cannot write map m with unknown values to data files",
		},
		{
			name:   "struct in a list",
			fields: []iceberg.NestedField{id, {ID: 2, Name: "l", Type: iceberg.NewListType(11, onlyUnknown, false)}},
			errMsg: "cannot write struct l.element with only unknown fields to data files",
		},
		{
			name:   "all columns",
			fields: []iceberg.NestedField{{ID: 1, Name: "unk", Type: iceberg.UnknownType{}}},
			errMsg: "cannot write data files for a schema with only unknown columns",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tbl := newUnknownWriteTable(t, *iceberg.UnpartitionedSpec, tt.fields...)
			_, err := tbl.AppendTable(t.Context(), unknownWriteRows(t, tbl.Schema(), `[{}]`), 10, nil)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, tt.errMsg)
		})
	}
}

func TestOmitUnknownFieldsKeepsOtherSchemas(t *testing.T) {
	sc := iceberg.NewSchemaWithIdentifiers(3, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "l", Type: iceberg.NewListType(3, iceberg.PrimitiveTypes.String, true)})

	got, err := omitUnknownFields(sc)
	require.NoError(t, err)
	assert.Same(t, sc, got)
}

// Files written before unknown columns were omitted have an INT32 column for
// them. They must stay readable, and compaction must drop the column.
func TestUnknownColumnStoredByOlderWriters(t *testing.T) {
	tbl := newUnknownWriteTable(t, *iceberg.UnpartitionedSpec,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "unk", Type: iceberg.UnknownType{}})

	oldRows := unknownWriteRows(t, tbl.Schema(), `[{"id":1,"unk":null}]`)
	oldPath := tbl.Location() + "/old.parquet"
	out, err := os.Create(oldPath)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(oldRows, out, 10, parquet.NewWriterProperties(),
		pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema())))
	require.Equal(t, []string{"id", "unk"}, parquetColumnPaths(t, oldPath))

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{oldPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	tbl, err = tbl.AppendTable(t.Context(), unknownWriteRows(t, tbl.Schema(), `[{"id":2,"unk":null}]`), 10, nil)
	require.NoError(t, err)

	assertRows := func(tbl *Table) {
		t.Helper()
		var got []map[string]any
		require.NoError(t, json.Unmarshal([]byte(scanUnknownWriteRows(t, tbl, iceberg.AlwaysTrue{})), &got))
		assert.ElementsMatch(t, []map[string]any{{"id": 1.0, "unk": nil}, {"id": 2.0, "unk": nil}}, got)
	}
	assertRows(tbl)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	tx = tbl.NewTransaction()
	_, err = tx.RewriteDataFiles(t.Context(), []CompactionTaskGroup{{Tasks: tasks}}, RewriteDataFilesOptions{})
	require.NoError(t, err)
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	tasks, err = tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	assert.NotContains(t, parquetColumnPaths(t, tasks[0].File.FilePath()), "unk")
	assertRows(tbl)
}

func TestFilterOnPromotedUnknownColumn(t *testing.T) {
	for _, typ := range []iceberg.Type{
		iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.UUID,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			tbl := newUnknownWriteTable(t, *iceberg.UnpartitionedSpec,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
				iceberg.NestedField{ID: 2, Name: "unk", Type: iceberg.UnknownType{}})
			rows := `[{"id":1,"unk":null}]`
			tbl, err := tbl.AppendTable(t.Context(), unknownWriteRows(t, tbl.Schema(), rows), 10, nil)
			require.NoError(t, err)

			tbl = promoteUnknown(t, tbl, typ, "unk")
			assert.JSONEq(t, rows, scanUnknownWriteRows(t, tbl, iceberg.IsNull(iceberg.Reference("unk"))))
			assert.JSONEq(t, `[]`, scanUnknownWriteRows(t, tbl, iceberg.NotNull(iceberg.Reference("unk"))))
		})
	}
}

// The delete file does not have the unknown key column, so the reader must use
// null for it, both before and after the column gets another type.
func TestEqualityDeleteWithUnknownKey(t *testing.T) {
	for _, tt := range []struct {
		name string
		spec iceberg.PartitionSpec
	}{
		{name: "unpartitioned", spec: *iceberg.UnpartitionedSpec},
		{name: "partitioned", spec: iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
		})},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tbl := newUnknownWriteTable(t, tt.spec,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
				iceberg.NestedField{ID: 2, Name: "unk", Type: iceberg.UnknownType{}},
				iceberg.NestedField{ID: 3, Name: "s", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 4, Name: "u", Type: iceberg.UnknownType{}},
					iceberg.NestedField{ID: 5, Name: "a", Type: iceberg.PrimitiveTypes.Int32})})
			tbl, err := tbl.AppendTable(t.Context(), unknownWriteRows(t, tbl.Schema(),
				`[{"id":1,"unk":null,"s":{"u":null,"a":1}},{"id":2,"unk":null,"s":null},{"id":3,"unk":null,"s":{"u":null,"a":3}}]`), 10, nil)
			require.NoError(t, err)

			deleteKeys := func(rows string, names ...string) {
				t.Helper()
				ids := make([]int, len(names))
				for i, name := range names {
					field, ok := tbl.Schema().FindFieldByName(name)
					require.True(t, ok)
					ids[i] = field.ID
				}
				deleteSchema, err := equalityDeleteSchema(tbl.Schema(), ids)
				require.NoError(t, err)
				keys := unknownWriteRows(t, deleteSchema, rows)

				tx := tbl.NewTransaction()
				require.NoError(t, tx.CommitEqualityDeletes(t.Context(), ids, func(yield func(arrow.RecordBatch, error) bool) {
					rdr := array.NewTableReader(keys, 0)
					defer rdr.Release()
					for rdr.Next() {
						rec := rdr.RecordBatch()
						rec.Retain()
						if !yield(rec, nil) {
							return
						}
					}
				}, nil))
				tbl, err = tx.Commit(t.Context())
				require.NoError(t, err)
			}
			deleteKeys(`[{"id":1,"unk":null}]`, "id", "unk")
			deleteKeys(`[{"id":2,"s":null}]`, "id", "s.u", "s.a")

			tasks, err := tbl.Scan().PlanFiles(t.Context())
			require.NoError(t, err)
			deleteColumns := make(map[string][]string)
			for _, task := range tasks {
				for _, deleteFile := range task.EqualityDeleteFiles {
					deleteColumns[deleteFile.FilePath()] = parquetColumnPaths(t, deleteFile.FilePath())
				}
			}
			assert.ElementsMatch(t, [][]string{{"id"}, {"id", "s.a"}}, slices.Collect(maps.Values(deleteColumns)))

			want := `[{"id":3,"unk":null,"s":{"u":null,"a":3}}]`
			assert.JSONEq(t, want, scanUnknownWriteRows(t, tbl, iceberg.AlwaysTrue{}))

			tbl = promoteUnknown(t, tbl, iceberg.PrimitiveTypes.String, "unk")
			assert.JSONEq(t, want, scanUnknownWriteRows(t, tbl, iceberg.AlwaysTrue{}))

			tbl, err = tbl.AppendTable(t.Context(), unknownWriteRows(t, tbl.Schema(),
				`[{"id":1,"unk":"x","s":null}]`), 10, nil)
			require.NoError(t, err)
			assert.JSONEq(t, `[{"id":1,"unk":"x","s":null}]`,
				scanUnknownWriteRows(t, tbl, iceberg.EqualTo(iceberg.Reference("unk"), "x")))
		})
	}
}

func TestAddMissingEqualityKeysSkipsColumnsThatAreNotNull(t *testing.T) {
	tableSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "optional", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "required", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 3, Name: "with_default", Type: iceberg.PrimitiveTypes.String, InitialDefault: "x"})
	refs := make(arrowFieldRefsByID)

	schema, missing, err := addMissingEqualityKeys(arrow.NewSchema(nil, nil), refs, tableSchema, []int{1, 2, 3})
	require.NoError(t, err)
	require.Len(t, missing, 1)
	assert.Equal(t, "optional", missing[0].Name)
	assert.Equal(t, 1, schema.NumFields())
	assert.Equal(t, arrowFieldRefsByID{1: {{path: []int{0}}}}, refs)
}
