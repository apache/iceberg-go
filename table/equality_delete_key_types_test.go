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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An equality delete applies when the key of a data row and the key of a
// delete row encode to the same bytes. These key types take encoder arms that
// the integer, string and temporal keys of the other tests never reach: bool
// and fixed have their own, uuid and decimal use the generic fallback. Each
// key type is read from a Parquet file written outside the table and from one
// the table's own writer produced; decimal(9,2) fits 32 bits and
// decimal(38,10) needs all 128.
func TestEqualityDeleteKeyTypes(t *testing.T) {
	tests := []struct {
		name    string
		keyType iceberg.Type
		// a is the key of rows 1 and 3, b the key of row 2; row 4 has a null key.
		a, b string
	}{
		{name: "bool", keyType: iceberg.PrimitiveTypes.Bool, a: `true`, b: `false`},
		// Arrow reads fixed-size binary from JSON as base64: "AQIDBA==" is
		// 01 02 03 04 and "AQIDBQ==" is 01 02 03 05.
		{name: "fixed", keyType: iceberg.MustFixedTypeOf(4), a: `"AQIDBA=="`, b: `"AQIDBQ=="`},
		{
			name: "uuid", keyType: iceberg.PrimitiveTypes.UUID,
			a: `"f79c3e09-677c-4bbd-a479-3f349cb785e7"`, b: `"f79c3e09-677c-4bbd-a479-3f349cb785e8"`,
		},
		{name: "decimal(9,2)", keyType: iceberg.MustDecimalTypeOf(9, 2), a: `"12.34"`, b: `"12.35"`},
		{
			name: "decimal(38,10)", keyType: iceberg.MustDecimalTypeOf(38, 10),
			a: `"1234567890123456789012345678.0123456789"`, b: `"1234567890123456789012345678.0123456788"`,
		},
	}

	for _, tt := range tests {
		dataJSON := `[
			{"row_id": 1, "key": ` + tt.a + `},
			{"row_id": 2, "key": ` + tt.b + `},
			{"row_id": 3, "key": ` + tt.a + `},
			{"row_id": 4, "key": null}
		]`
		for _, source := range []string{"added file", "table writer"} {
			for _, del := range []struct {
				name       string
				deleteJSON string
				wantRows   []int64
			}{
				{name: "delete repeated value and null", deleteJSON: `[{"key": ` + tt.a + `}, {"key": null}]`, wantRows: []int64{2}},
				{name: "delete single value", deleteJSON: `[{"key": ` + tt.b + `}]`, wantRows: []int64{1, 3, 4}},
			} {
				t.Run(tt.name+"/"+source+"/"+del.name, func(t *testing.T) {
					schema := iceberg.NewSchema(0,
						iceberg.NestedField{ID: 1, Name: "row_id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
						iceberg.NestedField{ID: 2, Name: "key", Type: tt.keyType},
					)
					tbl := identityPartitionTestTable(t, schema, *iceberg.UnpartitionedSpec,
						iceberg.Properties{PropertyFormatVersion: "2"})
					arrowSchema, err := SchemaToArrowSchema(schema, nil, false, false)
					require.NoError(t, err)

					txn := tbl.NewTransaction()
					if source == "added file" {
						dataPath := tbl.Location() + "/data/data-001.parquet"
						writeKeyTypesParquet(t, dataPath, arrowSchema, dataJSON)
						require.NoError(t, txn.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
					} else {
						rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(dataJSON))
						require.NoError(t, err)
						defer rec.Release()
						data := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
						defer data.Release()
						require.NoError(t, txn.AppendTable(t.Context(), data, rec.NumRows(), nil))
					}
					tbl, err = txn.Commit(t.Context())
					require.NoError(t, err)
					require.Equal(t, []int64{1, 2, 3, 4}, scanRowIDs(t, tbl))

					deleteSchema, err := SchemaToArrowSchema(iceberg.NewSchema(0,
						iceberg.NestedField{ID: 2, Name: "key", Type: tt.keyType}), nil, true, false)
					require.NoError(t, err)
					deletePath := tbl.Location() + "/data/eq-delete-001.parquet"
					deleteRows := writeKeyTypesParquet(t, deletePath, deleteSchema, del.deleteJSON)
					info, err := os.Stat(deletePath)
					require.NoError(t, err)

					b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
						deletePath, iceberg.ParquetFile, nil, nil, nil, deleteRows, info.Size())
					require.NoError(t, err)
					b.EqualityFieldIDs([]int{2})

					txn = tbl.NewTransaction()
					rowDelta := txn.NewRowDelta(nil)
					rowDelta.AddDeletes(b.Build())
					require.NoError(t, rowDelta.Commit(t.Context()))
					tbl, err = txn.Commit(t.Context())
					require.NoError(t, err)

					assert.Equal(t, del.wantRows, scanRowIDs(t, tbl))
				})
			}
		}
	}
}

// writeKeyTypesParquet writes the JSON rows to a Parquet file at path and
// returns the number of rows.
func writeKeyTypesParquet(t *testing.T, path string, schema *arrow.Schema, rows string) int64 {
	t.Helper()

	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(rows))
	require.NoError(t, err)
	defer rec.Release()
	data := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec})
	defer data.Release()

	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	f, err := os.Create(path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(data, f, rec.NumRows(),
		parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps()))

	return rec.NumRows()
}

// scanRowIDs returns the row_id of every row a scan of tbl returns, sorted.
func scanRowIDs(t *testing.T, tbl *Table) []int64 {
	t.Helper()

	_, records, err := tbl.Scan().ToArrowRecords(t.Context())
	require.NoError(t, err)

	ids := []int64{}
	for rec, err := range records {
		require.NoError(t, err)
		indices := rec.Schema().FieldIndices("row_id")
		require.Len(t, indices, 1)
		ids = append(ids, rec.Column(indices[0]).(*array.Int64).Int64Values()...)
		rec.Release()
	}
	slices.Sort(ids)

	return ids
}

// The per-column encoder, which keys equality deletes, and the generic
// per-value encoder, its fallback, write the same bytes for a bool and a
// fixed: a tag byte, 0 for null and 1 otherwise, then one byte for a bool or
// the raw bytes for a fixed. TestMakeColEncoderMatchesGenericForNullFastPathTypes
// compares the two encoders for the numeric and temporal types.
func TestMakeColEncoderMatchesGenericForBoolAndFixed(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bools := array.NewBooleanBuilder(mem)
	defer bools.Release()
	bools.AppendValues([]bool{false, true, false, true, false}, []bool{true, true, false, true, true})
	boolArray := bools.NewArray()
	defer boolArray.Release()

	fixed := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 3})
	defer fixed.Release()
	fixed.AppendValues([][]byte{{9, 9, 9}, {1, 2, 3}, nil, {0, 0, 0}, {255, 254, 253}}, []bool{true, true, false, true, true})
	fixedArray := fixed.NewArray()
	defer fixedArray.Release()

	// Each slice drops the first row, so a non-zero array offset is covered.
	boolSlice := array.NewSlice(boolArray, 1, 5)
	defer boolSlice.Release()
	fixedSlice := array.NewSlice(fixedArray, 1, 5)
	defer fixedSlice.Release()

	tests := []struct {
		name string
		arr  arrow.Array
		want [][]byte
	}{
		{name: "bool", arr: boolArray, want: [][]byte{{1, 0}, {1, 1}, {0}, {1, 1}, {1, 0}}},
		{name: "sliced bool", arr: boolSlice, want: [][]byte{{1, 1}, {0}, {1, 1}, {1, 0}}},
		{name: "fixed", arr: fixedArray, want: [][]byte{{1, 9, 9, 9}, {1, 1, 2, 3}, {0}, {1, 0, 0, 0}, {1, 255, 254, 253}}},
		{name: "sliced fixed", arr: fixedSlice, want: [][]byte{{1, 1, 2, 3}, {0}, {1, 0, 0, 0}, {1, 255, 254, 253}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, len(tt.want), tt.arr.Len())
			encoder := makeColEncoder(tt.arr)

			var fast, generic bytes.Buffer
			for row := range tt.arr.Len() {
				fast.Reset()
				generic.Reset()

				encoder(&fast, row)
				encodeArrowValue(&generic, tt.arr, row)

				assert.Equal(t, tt.want[row], fast.Bytes(), "column encoder, row %d", row)
				assert.Equal(t, tt.want[row], generic.Bytes(), "generic encoder, row %d", row)
			}
		})
	}
}
