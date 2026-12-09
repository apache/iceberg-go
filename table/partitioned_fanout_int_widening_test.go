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
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table/stats"
	"github.com/stretchr/testify/require"
)

func buildNarrowIntArray(t *testing.T, dt arrow.DataType, values ...int64) arrow.Array {
	t.Helper()

	mem := memory.NewGoAllocator()
	switch dt.(type) {
	case *arrow.Int8Type:
		b := array.NewInt8Builder(mem)
		defer b.Release()
		for _, v := range values {
			b.Append(int8(v))
		}

		return b.NewArray()
	case *arrow.Int16Type:
		b := array.NewInt16Builder(mem)
		defer b.Release()
		for _, v := range values {
			b.Append(int16(v))
		}

		return b.NewArray()
	case *arrow.Int32Type:
		b := array.NewInt32Builder(mem)
		defer b.Release()
		for _, v := range values {
			b.Append(int32(v))
		}

		return b.NewArray()
	case *arrow.Int64Type:
		b := array.NewInt64Builder(mem)
		defer b.Release()
		for _, v := range values {
			b.Append(v)
		}

		return b.NewArray()
	case *arrow.Uint8Type:
		b := array.NewUint8Builder(mem)
		defer b.Release()
		for _, v := range values {
			b.Append(uint8(v))
		}

		return b.NewArray()
	case *arrow.Uint16Type:
		b := array.NewUint16Builder(mem)
		defer b.Release()
		for _, v := range values {
			b.Append(uint16(v))
		}

		return b.NewArray()
	default:
		t.Fatalf("unsupported Arrow integer type %s", dt)

		return nil
	}
}

// Narrow Arrow integer columns (Int8, Int16, Int32, Uint8, Uint16) pass schema
// checks for an Iceberg long column via int-to-long promotion (issue 2668).
// Per the Iceberg spec (Appendix B bucket transform, Appendix D single-value
// serialization, and truncate transform), converted values must widen to int64
// with sign preservation for signed inputs so long transforms and literal
// encodings match an Arrow Int64 input of the same value, while Iceberg int
// columns continue returning int32.
func TestNarrowArrowIntPartitionWidening(t *testing.T) {
	tests := []struct {
		name      string
		arrowType arrow.DataType
		values    []int64
	}{
		{
			name:      "int8",
			arrowType: arrow.PrimitiveTypes.Int8,
			values:    []int64{math.MinInt8, -1, 0, math.MaxInt8},
		},
		{
			name:      "int16",
			arrowType: arrow.PrimitiveTypes.Int16,
			values:    []int64{math.MinInt16, -1, 0, math.MaxInt16},
		},
		{
			name:      "int32",
			arrowType: arrow.PrimitiveTypes.Int32,
			values:    []int64{math.MinInt32, -1, 0, math.MaxInt32},
		},
		{
			name:      "uint8",
			arrowType: arrow.PrimitiveTypes.Uint8,
			values:    []int64{0, 1, math.MaxUint8},
		},
		{
			name:      "uint16",
			arrowType: arrow.PrimitiveTypes.Uint16,
			values:    []int64{0, 1, math.MaxUint16},
		},
	}

	transforms := []struct {
		name      string
		transform iceberg.Transform
	}{
		{name: "identity", transform: iceberg.IdentityTransform{}},
		{name: "bucket", transform: iceberg.BucketTransform{NumBuckets: 16}},
		{name: "truncate", transform: iceberg.TruncateTransform{Width: 10}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, value := range tt.values {
				func() {
					col := buildNarrowIntArray(t, tt.arrowType, value)
					defer col.Release()

					// Iceberg long: must widen to int64 (with sign extension for signed types).
					gotLong, err := getArrowValueAsIcebergValue(col, 0, iceberg.PrimitiveTypes.Int64)
					require.NoError(t, err)
					require.Equal(t, value, gotLong)

					gotLongLit, err := getArrowValueAsIcebergLiteral(col, 0, iceberg.PrimitiveTypes.Int64)
					require.NoError(t, err)
					wantLongLit := iceberg.Int64Literal(value)
					require.Equal(t, wantLongLit, gotLongLit)
					gotLongBytes, err := gotLongLit.MarshalBinary()
					require.NoError(t, err)
					wantLongBytes, err := wantLongLit.MarshalBinary()
					require.NoError(t, err)
					require.Equal(t, wantLongBytes, gotLongBytes)

					// Iceberg int: must remain int32.
					gotInt, err := getArrowValueAsIcebergValue(col, 0, iceberg.PrimitiveTypes.Int32)
					require.NoError(t, err)
					require.Equal(t, int32(value), gotInt)

					// Compare partition extraction against an Int64 column holding the same value.
					longCol := buildNarrowIntArray(t, arrow.PrimitiveTypes.Int64, value)
					defer longCol.Release()

					narrowRec := array.NewRecordBatch(
						arrow.NewSchema([]arrow.Field{{Name: "id", Type: tt.arrowType}}, nil),
						[]arrow.Array{col}, 1,
					)
					defer narrowRec.Release()

					longRec := array.NewRecordBatch(
						arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil),
						[]arrow.Array{longCol}, 1,
					)
					defer longRec.Release()

					longSchema := iceberg.NewSchema(0, iceberg.NestedField{
						ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64,
					})
					intSchema := iceberg.NewSchema(0, iceberg.NestedField{
						ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32,
					})

					for _, tr := range transforms {
						spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
							SourceIDs: []int{1}, FieldID: 1000,
							Name: "id_part", Transform: tr.transform,
						})

						gotParts, err := getRecordPartitions(spec, longSchema, narrowRec)
						require.NoError(t, err, "%s on long", tr.name)
						require.Len(t, gotParts, 1)

						wantParts, err := getRecordPartitions(spec, longSchema, longRec)
						require.NoError(t, err, "%s on reference int64", tr.name)
						require.Len(t, wantParts, 1)

						require.Equal(t, wantParts[0].partitionRec.Get(0), gotParts[0].partitionRec.Get(0),
							"%s partition value mismatch for %s(%d)", tr.name, tt.name, value)
						require.Equal(t, wantParts[0].partitionValues, gotParts[0].partitionValues,
							"%s partition map mismatch for %s(%d)", tr.name, tt.name, value)

						// Verify int columns continue extracting int32 partition values cleanly.
						intParts, err := getRecordPartitions(spec, intSchema, narrowRec)
						require.NoError(t, err, "%s on int", tr.name)
						require.Len(t, intParts, 1)
						if _, ok := tr.transform.(iceberg.IdentityTransform); ok {
							require.Equal(t, int32(value), intParts[0].partitionRec.Get(0))
						}
					}
				}()
			}
		})
	}
}

// NDV sketching falls back from ndvValueBytes to getArrowValueAsIcebergLiteral
// when the Arrow array is narrower than an Iceberg long column. Per Iceberg
// spec Appendix D (single-value serialization), long values serialize as 8-byte
// little-endian integers, so narrow Arrow integer inputs must produce the exact
// same Theta sketch as an Arrow Int64 input of the same values.
func TestNDVSketchesWidenNarrowArrowIntsForLong(t *testing.T) {
	longField := iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64}

	tests := []struct {
		name      string
		arrowType arrow.DataType
		values    []int64
	}{
		{name: "int8", arrowType: arrow.PrimitiveTypes.Int8, values: []int64{math.MinInt8, -1, 0, math.MaxInt8}},
		{name: "int16", arrowType: arrow.PrimitiveTypes.Int16, values: []int64{math.MinInt16, -1, 0, math.MaxInt16}},
		{name: "int32", arrowType: arrow.PrimitiveTypes.Int32, values: []int64{math.MinInt32, -1, 0, math.MaxInt32}},
		{name: "uint8", arrowType: arrow.PrimitiveTypes.Uint8, values: []int64{0, 1, math.MaxUint8}},
		{name: "uint16", arrowType: arrow.PrimitiveTypes.Uint16, values: []int64{0, 1, math.MaxUint16}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			narrowCol := buildNarrowIntArray(t, tt.arrowType, tt.values...)
			defer narrowCol.Release()
			longCol := buildNarrowIntArray(t, arrow.PrimitiveTypes.Int64, tt.values...)
			defer longCol.Release()

			narrowRec := array.NewRecordBatch(
				arrow.NewSchema([]arrow.Field{{Name: "id", Type: tt.arrowType}}, nil),
				[]arrow.Array{narrowCol}, int64(len(tt.values)),
			)
			defer narrowRec.Release()

			longRec := array.NewRecordBatch(
				arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil),
				[]arrow.Array{longCol}, int64(len(tt.values)),
			)
			defer longRec.Release()

			narrowTarget := &ndvTarget{field: longField, sketch: stats.NewSketch()}
			require.NoError(t, addRecordToSketches(narrowRec, map[int]*ndvTarget{0: narrowTarget}))

			longTarget := &ndvTarget{field: longField, sketch: stats.NewSketch()}
			require.NoError(t, addRecordToSketches(longRec, map[int]*ndvTarget{0: longTarget}))

			require.Equal(t, longTarget.sketch.Serialize(), narrowTarget.sketch.Serialize())
		})
	}
}

// End-to-end regression test for issue 2668: writing narrow Arrow integer
// columns to a long-typed table partitioned by identity(id), bucket(16, id), or
// truncate(10, id) must succeed in both fanout and clustered modes, produce the
// same partition value as Arrow Int64 input, and round-trip via scan.
func TestWriteRecordsLongPartitionWithNarrowArrowInts(t *testing.T) {
	bucket16 := iceberg.BucketTransform{NumBuckets: 16}
	truncate10 := iceberg.TruncateTransform{Width: 10}

	expectedBucket := func(v int64) int32 {
		out := bucket16.Apply(iceberg.Optional[iceberg.Literal]{
			Valid: true,
			Val:   iceberg.Int64Literal(v),
		})
		require.True(t, out.Valid)

		return out.Val.Any().(int32)
	}
	expectedTruncate := func(v int64) int64 {
		out := truncate10.Apply(iceberg.Optional[iceberg.Literal]{
			Valid: true,
			Val:   iceberg.Int64Literal(v),
		})
		require.True(t, out.Valid)

		return out.Val.Any().(int64)
	}

	modes := []struct {
		name string
		opts []WriteRecordOption
	}{
		{name: "fanout"},
		{name: "clustered", opts: []WriteRecordOption{WithClusteredWrite()}},
	}

	cases := []struct {
		name      string
		inputType arrow.DataType
		rowsJSON  string
		value     int64
	}{
		{name: "int32", inputType: arrow.PrimitiveTypes.Int32, rowsJSON: `[{"id":-1}]`, value: -1},
		{name: "int16", inputType: arrow.PrimitiveTypes.Int16, rowsJSON: `[{"id":-1}]`, value: -1},
		{name: "int8", inputType: arrow.PrimitiveTypes.Int8, rowsJSON: `[{"id":-1}]`, value: -1},
		{name: "uint16", inputType: arrow.PrimitiveTypes.Uint16, rowsJSON: `[{"id":65535}]`, value: math.MaxUint16},
		{name: "uint8", inputType: arrow.PrimitiveTypes.Uint8, rowsJSON: `[{"id":255}]`, value: math.MaxUint8},
	}

	transforms := []struct {
		name      string
		transform iceberg.Transform
		wantPart  func(int64) any
	}{
		{
			name:      "identity",
			transform: iceberg.IdentityTransform{},
			wantPart:  func(v int64) any { return v },
		},
		{
			name:      "bucket16",
			transform: bucket16,
			wantPart:  func(v int64) any { return expectedBucket(v) },
		},
		{
			name:      "truncate10",
			transform: truncate10,
			wantPart:  func(v int64) any { return expectedTruncate(v) },
		},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			for _, tr := range transforms {
				t.Run(tr.name, func(t *testing.T) {
					for _, tc := range cases {
						t.Run(tc.name, func(t *testing.T) {
							ctx := t.Context()
							location := t.TempDir()
							schema := iceberg.NewSchema(0, iceberg.NestedField{
								ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true,
							})
							spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
								SourceIDs: []int{1}, FieldID: 1000,
								Name: "id_part", Transform: tr.transform,
							})
							meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, location, nil)
							require.NoError(t, err)

							tbl := New(
								Identifier{"test", "narrow_int_long_partition"},
								meta,
								filepath.Join(location, "metadata", "v1.metadata.json"),
								func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
								&sequentialCatalog{metadata: meta},
							)

							arrowSchema := arrow.NewSchema([]arrow.Field{{
								Name: "id", Type: tc.inputType, Metadata: writerFieldIDMeta("1"),
							}}, nil)
							records := func(yield func(arrow.RecordBatch, error) bool) {
								record, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(tc.rowsJSON))
								yield(record, err)
							}

							var files []iceberg.DataFile
							for file, err := range WriteRecords(ctx, tbl, arrowSchema, records, mode.opts...) {
								require.NoError(t, err)
								files = append(files, file)
							}
							require.Len(t, files, 1)
							require.Equal(t, map[int]any{1000: tr.wantPart(tc.value)}, files[0].Partition())

							txn := tbl.NewTransaction()
							require.NoError(t, txn.AddDataFiles(ctx, files, nil))
							tbl, err = txn.Commit(ctx)
							require.NoError(t, err)

							scanned, err := tbl.Scan(
								WithRowFilter(iceberg.EqualTo(iceberg.Reference("id"), tc.value)),
							).ToArrowTable(ctx)
							require.NoError(t, err)
							defer scanned.Release()

							require.EqualValues(t, 1, scanned.NumRows())
							require.EqualValues(t, tc.value, scanned.Column(0).Data().Chunk(0).(*array.Int64).Value(0))
						})
					}
				})
			}
		})
	}
}
