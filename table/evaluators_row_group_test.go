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
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	parquetschema "github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildRowGroupMetricsMetadata(t testing.TB, rowGroups, columns int, withStats bool) *metadata.FileMetaData {
	t.Helper()
	fields := make(parquetschema.FieldList, columns)
	for i := range fields {
		fields[i] = parquetschema.NewByteArrayNode(fmt.Sprintf("field_%d", i), parquet.Repetitions.Required, int32(i+1))
	}
	root, err := parquetschema.NewGroupNode("schema", parquet.Repetitions.Required, fields, -1)
	if err != nil {
		t.Fatal(err)
	}

	builder := metadata.NewFileMetadataBuilder(parquetschema.NewSchema(root), parquet.NewWriterProperties(), nil)
	for rowGroup := range rowGroups {
		rg := builder.AppendRowGroup()
		rg.SetNumRows(1)
		for column := range columns {
			chunk := rg.NextColumnChunk()
			if withStats {
				var stats metadata.EncodedStatistics
				stats.SetMin([]byte("a"))
				stats.SetMax([]byte("z"))
				stats.SetNullCount(0)
				chunk.SetStats(stats)
			}
			if err := chunk.Finish(metadata.ChunkMetaInfo{
				NumValues:        1,
				DataPageOffset:   int64(100 + rowGroup*columns + column),
				IndexPageOffset:  -1,
				CompressedSize:   8,
				UncompressedSize: 8,
			}, false, false, metadata.EncodingStats{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := rg.Finish(int64(columns*8), int16(rowGroup)); err != nil {
			t.Fatal(err)
		}
	}

	meta, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}

	return meta
}

// buildDecimalRowGroupMetadata builds a single row group holding one decimal
// column with the supplied plain-encoded min and max statistics. The min and
// max are kept distinct so that confusing the lower bound with the upper one is
// detectable.
func buildDecimalRowGroupMetadata(t testing.TB, physical parquet.Type, typeLen int, precision, scale int32, minEnc, maxEnc []byte) *metadata.FileMetaData {
	t.Helper()
	node, err := parquetschema.NewPrimitiveNodeLogical("decimal", parquet.Repetitions.Required,
		parquetschema.NewDecimalLogicalType(precision, scale), physical, typeLen, 1)
	require.NoError(t, err)
	root, err := parquetschema.NewGroupNode("schema", parquet.Repetitions.Required,
		parquetschema.FieldList{node}, -1)
	require.NoError(t, err)

	size := int64(len(minEnc) + len(maxEnc))
	builder := metadata.NewFileMetadataBuilder(parquetschema.NewSchema(root), parquet.NewWriterProperties(), nil)
	rg := builder.AppendRowGroup()
	rg.SetNumRows(2)
	chunk := rg.NextColumnChunk()
	var stats metadata.EncodedStatistics
	stats.SetMin(minEnc)
	stats.SetMax(maxEnc)
	stats.SetNullCount(0)
	chunk.SetStats(stats)
	require.NoError(t, chunk.Finish(metadata.ChunkMetaInfo{
		NumValues:        2,
		DataPageOffset:   100,
		IndexPageOffset:  -1,
		CompressedSize:   size,
		UncompressedSize: size,
	}, false, false, metadata.EncodingStats{}))
	require.NoError(t, rg.Finish(size, 0))

	meta, err := builder.Finish()
	require.NoError(t, err)

	return meta
}

func testDecimalRowGroup(t *testing.T, meta *metadata.FileMetaData, field iceberg.Type, pred iceberg.BooleanExpression) bool {
	t.Helper()
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "decimal", Type: field, Required: true,
	})
	expr, err := iceberg.BindExpr(schema, pred, true)
	require.NoError(t, err)
	eval := &inclusiveMetricsEval{expr: expr}
	keep, err := eval.TestRowGroup(meta, 0, []int{0})
	require.NoError(t, err)

	return keep
}

// decimalOf builds a decimal predicate value from an unscaled value at the
// given scale. Named to avoid shadowing by the package's many "dec" locals.
func decimalOf(unscaled int64, scale int) iceberg.Decimal {
	return iceberg.Decimal{Val: decimal128.FromI64(unscaled), Scale: scale}
}

// Parquet writes INT32/INT64-backed decimal statistics little-endian, while an
// Iceberg bound is big-endian two's complement. Decoding the raw stat bytes as
// an Iceberg bound therefore yields a wildly wrong value and prunes row groups
// that do match, so those bounds are byte-reversed first. A
// FIXED_LEN_BYTE_ARRAY-backed decimal is big-endian in Parquet's plain encoding
// too, so it needs no conversion. Each case asserts in both directions: a row
// group that can match must survive, and one that cannot must be pruned, so
// neither a corrupted bound nor a silently dropped one passes.
// See apache/iceberg-go#1876.
func TestInclusiveMetricsEvalIntBackedDecimalRowGroup(t *testing.T) {
	const scale = 2

	// Unscaled bounds of the synthetic row group, at scale 2. A negative
	// value takes the decoder's sign-bit path, so the mixed range covers it
	// for the lower bound and the all-negative range for the upper bound.
	ranges := []struct {
		name                     string
		minUnscaled, maxUnscaled int64
	}{
		{name: "mixed sign", minUnscaled: -659, maxUnscaled: 12345},
		{name: "both negative", minUnscaled: -12345, maxUnscaled: -659},
	}

	int32LE := func(v int64) []byte {
		return binary.LittleEndian.AppendUint32(nil, uint32(int32(v)))
	}
	int64LE := func(v int64) []byte {
		return binary.LittleEndian.AppendUint64(nil, uint64(v))
	}
	// Big-endian two's complement, sign-extended to 16 bytes, as Parquet
	// stores a FIXED_LEN_BYTE_ARRAY decimal and as Iceberg expects a bound.
	flbaBE := func(v int64) []byte {
		b := make([]byte, 8, 16)
		if v < 0 {
			copy(b, bytes.Repeat([]byte{0xff}, 8))
		}

		return binary.BigEndian.AppendUint64(b, uint64(v))
	}

	types := []struct {
		name      string
		physical  parquet.Type
		typeLen   int
		precision int
		encode    func(int64) []byte
	}{
		{
			name:     "INT32-backed decimal",
			physical: parquet.Types.Int32, typeLen: -1, precision: 9,
			encode: int32LE,
		},
		{
			name:     "INT64-backed decimal",
			physical: parquet.Types.Int64, typeLen: -1, precision: 18,
			encode: int64LE,
		},
		{
			// Control: already big-endian, so reversing it would break it.
			name:     "FIXED_LEN_BYTE_ARRAY decimal",
			physical: parquet.Types.FixedLenByteArray, typeLen: 16, precision: 38,
			encode: flbaBE,
		},
	}

	for _, rng := range ranges {
		for _, tt := range types {
			t.Run(rng.name+"/"+tt.name, func(t *testing.T) {
				minUnscaled, maxUnscaled := rng.minUnscaled, rng.maxUnscaled
				meta := buildDecimalRowGroupMetadata(t, tt.physical, tt.typeLen,
					int32(tt.precision), scale, tt.encode(minUnscaled), tt.encode(maxUnscaled))
				field := iceberg.MustDecimalTypeOf(tt.precision, scale)
				ref := iceberg.Reference("decimal")

				keep := func(pred iceberg.BooleanExpression) bool {
					return testDecimalRowGroup(t, meta, field, pred)
				}

				// One positive and one negative assertion per bound. The
				// "keeps" catch a bound decoded wrongly or swapped with its
				// partner; the "prunes" catch a bound dropped rather than
				// converted, which would silently disable decimal pruning.
				assert.True(t, keep(iceberg.EqualTo(ref, decimalOf(minUnscaled, scale))),
					"pruned a row group whose minimum matches")
				assert.True(t, keep(iceberg.EqualTo(ref, decimalOf(maxUnscaled, scale))),
					"pruned a row group whose maximum matches")
				assert.False(t, keep(iceberg.LessThan(ref, decimalOf(minUnscaled, scale))),
					"failed to prune using the lower bound")
				assert.False(t, keep(iceberg.GreaterThan(ref, decimalOf(maxUnscaled, scale))),
					"failed to prune using the upper bound")

				// Equality one step outside each bound. Redundant against every
				// regression we could think of, kept as cheap insurance: equality
				// just past a bound is the most common real query shape, and an
				// off-by-one there would otherwise rest on LessThan/GreaterThan
				// alone.
				assert.False(t, keep(iceberg.EqualTo(ref, decimalOf(minUnscaled-1, scale))),
					"failed to prune a value one below the lower bound")
				assert.False(t, keep(iceberg.EqualTo(ref, decimalOf(maxUnscaled+1, scale))),
					"failed to prune a value one above the upper bound")
			})
		}
	}
}

// TestInclusiveMetricsEvalRealParquetDecimalRowGroup covers the same ground
// without hand-written statistics: it writes a real Parquet file with an
// INT32-backed decimal column and prunes against the metadata the writer
// produced, so the fixture above cannot drift from what Parquet actually emits.
func TestInclusiveMetricsEvalRealParquetDecimalRowGroup(t *testing.T) {
	const (
		precision, scale = 9, 2
		minUnscaled      = -659
		maxUnscaled      = 12345
	)

	node, err := parquetschema.NewPrimitiveNodeLogical("decimal", parquet.Repetitions.Required,
		parquetschema.NewDecimalLogicalType(precision, scale), parquet.Types.Int32, -1, 1)
	require.NoError(t, err)
	root, err := parquetschema.NewGroupNode("schema", parquet.Repetitions.Required,
		parquetschema.FieldList{node}, -1)
	require.NoError(t, err)

	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root,
		file.WithWriterProps(parquet.NewWriterProperties(parquet.WithStats(true))))
	rgw, err := w.AppendRowGroupChecked()
	require.NoError(t, err)
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	i32w, ok := cw.(*file.Int32ColumnChunkWriter)
	require.True(t, ok, "expected an Int32ColumnChunkWriter, got %T", cw)
	_, err = i32w.WriteBatch([]int32{minUnscaled, maxUnscaled}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rdr.Close()) })

	meta := rdr.MetaData()
	chunk, err := meta.RowGroup(0).ColumnChunk(0)
	require.NoError(t, err)
	stats, err := chunk.Statistics()
	require.NoError(t, err)
	require.True(t, intBackedDecimal(stats.Descr()),
		"writer did not produce an INT32-backed decimal, so this test no longer covers the bug")

	field := iceberg.MustDecimalTypeOf(precision, scale)
	ref := iceberg.Reference("decimal")
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "decimal", Type: field, Required: true,
	})

	keep := func(pred iceberg.BooleanExpression) bool {
		expr, err := iceberg.BindExpr(schema, pred, true)
		require.NoError(t, err)
		eval := &inclusiveMetricsEval{expr: expr}
		result, err := eval.TestRowGroup(meta, 0, []int{0})
		require.NoError(t, err)

		return result
	}

	assert.True(t, keep(iceberg.EqualTo(ref, decimalOf(minUnscaled, scale))),
		"pruned a row group holding the written minimum")
	assert.True(t, keep(iceberg.EqualTo(ref, decimalOf(maxUnscaled, scale))),
		"pruned a row group holding the written maximum")
	assert.False(t, keep(iceberg.LessThan(ref, decimalOf(minUnscaled, scale))),
		"failed to prune below the written minimum")
	assert.False(t, keep(iceberg.GreaterThan(ref, decimalOf(maxUnscaled, scale))),
		"failed to prune above the written maximum")
}

// TestInclusiveMetricsEvalRowGroupValueCountIncludesNulls writes a row group
// whose column holds as many nulls as values. Parquet's column statistics
// count only the non-null values, so reading them as the Iceberg value count
// makes the column look like it holds nulls only, and any predicate on it
// prunes a row group that has matching rows.
func TestInclusiveMetricsEvalRowGroupValueCountIncludesNulls(t *testing.T) {
	node := parquetschema.NewInt32Node("id", parquet.Repetitions.Optional, 1)
	root, err := parquetschema.NewGroupNode("schema", parquet.Repetitions.Required,
		parquetschema.FieldList{node}, -1)
	require.NoError(t, err)

	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root,
		file.WithWriterProps(parquet.NewWriterProperties(parquet.WithStats(true))))
	rgw, err := w.AppendRowGroupChecked()
	require.NoError(t, err)
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	i32w, ok := cw.(*file.Int32ColumnChunkWriter)
	require.True(t, ok, "expected an Int32ColumnChunkWriter, got %T", cw)
	// Two values followed by two nulls.
	_, err = i32w.WriteBatch([]int32{1, 2}, []int16{1, 1, 0, 0}, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rdr.Close()) })

	meta := rdr.MetaData()
	chunk, err := meta.RowGroup(0).ColumnChunk(0)
	require.NoError(t, err)
	stats, err := chunk.Statistics()
	require.NoError(t, err)
	require.Equal(t, stats.NullCount(), stats.NumValues(),
		"writer did not produce equal null and non-null counts, so this test no longer covers the bug")

	ref := iceberg.Reference("id")
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32,
	})

	keep := func(pred iceberg.BooleanExpression) bool {
		expr, err := iceberg.BindExpr(schema, pred, true)
		require.NoError(t, err)
		eval := &inclusiveMetricsEval{expr: expr}
		result, err := eval.TestRowGroup(meta, 0, []int{0})
		require.NoError(t, err)

		return result
	}

	assert.True(t, keep(iceberg.EqualTo(ref, int32(1))),
		"pruned a row group holding the written value")
	assert.True(t, keep(iceberg.LessThan(ref, int32(3))),
		"pruned a row group with values below the bound")
	assert.True(t, keep(iceberg.NotNull(ref)),
		"pruned a row group holding non-null values")
	assert.False(t, keep(iceberg.EqualTo(ref, int32(3))),
		"failed to prune a value outside the written range")
}

func TestInclusiveMetricsEvalRowGroupMetricsLifecycle(t *testing.T) {
	withStats := buildRowGroupMetricsMetadata(t, 1, 2, true)
	withoutStats := buildRowGroupMetricsMetadata(t, 1, 2, false)
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "field_0", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "field_1", Type: iceberg.PrimitiveTypes.String},
	)
	expr, err := iceberg.BindExpr(schema,
		iceberg.NotStartsWith(iceberg.Reference("field_0"), "a"), true)
	require.NoError(t, err)
	eval := &inclusiveMetricsEval{expr: expr}

	firstKeep, err := eval.TestRowGroup(withoutStats, 0, []int{0, 1})
	require.NoError(t, err)
	assert.True(t, firstKeep)
	assert.NotNil(t, eval.valueCounts)
	assert.NotNil(t, eval.nullCounts)
	assert.Nil(t, eval.lowerBounds)
	assert.Nil(t, eval.upperBounds)
	assert.True(t, eval.mayContainNull(1), "a missing null count must be treated as unknown")

	keep, err := eval.TestRowGroup(withStats, 0, []int{0, 1})
	require.NoError(t, err)
	assert.True(t, keep)
	assert.Len(t, eval.valueCounts, 2)
	assert.Len(t, eval.nullCounts, 2)
	assert.Len(t, eval.lowerBounds, 2)
	assert.Len(t, eval.upperBounds, 2)

	keep, err = eval.TestRowGroup(withoutStats, 0, []int{0, 1})
	require.NoError(t, err)
	assert.Equal(t, firstKeep, keep)
	assert.True(t, eval.mayContainNull(1), "a missing null count must be treated as unknown")
	assert.NotNil(t, eval.valueCounts)
	assert.NotNil(t, eval.nullCounts)
	assert.NotNil(t, eval.lowerBounds)
	assert.NotNil(t, eval.upperBounds)
	assert.Empty(t, eval.valueCounts)
	assert.Empty(t, eval.nullCounts)
	assert.Empty(t, eval.lowerBounds)
	assert.Empty(t, eval.upperBounds)
}

func timestampRowGroupMeta(t *testing.T, node parquetschema.Node, values ...int64) *metadata.FileMetaData {
	t.Helper()

	root, err := parquetschema.NewGroupNode("schema", parquet.Repetitions.Required,
		parquetschema.FieldList{node}, -1)
	require.NoError(t, err)

	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root,
		file.WithWriterProps(parquet.NewWriterProperties(parquet.WithStats(true))))
	rgw, err := w.AppendRowGroupChecked()
	require.NoError(t, err)
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch(values, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rdr.Close()) })

	return rdr.MetaData()
}

// An Iceberg timestamp is in microseconds, but a Parquet TIMESTAMP(MILLIS)
// column keeps its statistics in milliseconds. Read as-is they are 1000 times
// too small and prune row groups that match. The "prunes" assertions guard
// against the fix dropping the bounds instead of converting them, and the
// microsecond rows are a control that must behave identically.
func TestInclusiveMetricsEvalMillisTimestampRowGroup(t *testing.T) {
	const (
		minMillis = int64(1_700_000_000_000)
		maxMillis = minMillis + 1_500
	)

	logical := func(unit parquetschema.TimeUnitType, utc bool) parquetschema.Node {
		node, err := parquetschema.NewPrimitiveNodeLogical("ts", parquet.Repetitions.Required,
			parquetschema.NewTimestampLogicalType(utc, unit), parquet.Types.Int64, -1, 1)
		require.NoError(t, err)

		return node
	}
	convertedOnly, err := parquetschema.NewPrimitiveNodeConverted("ts", parquet.Repetitions.Required,
		parquet.Types.Int64, parquetschema.ConvertedTypes.TimestampMillis, 0, 0, 0, 1)
	require.NoError(t, err)

	tests := []struct {
		name      string
		node      parquetschema.Node
		icebergTy iceberg.Type
		perMilli  int64 // stored units per millisecond
	}{
		{"millis logical timestamp", logical(parquetschema.TimeUnitMillis, false), iceberg.PrimitiveTypes.Timestamp, 1},
		{"millis logical timestamptz", logical(parquetschema.TimeUnitMillis, true), iceberg.PrimitiveTypes.TimestampTz, 1},
		{"millis converted type only", convertedOnly, iceberg.PrimitiveTypes.Timestamp, 1},
		{"micros control", logical(parquetschema.TimeUnitMicros, false), iceberg.PrimitiveTypes.Timestamp, 1000},
		{"micros timestamptz control", logical(parquetschema.TimeUnitMicros, true), iceberg.PrimitiveTypes.TimestampTz, 1000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := timestampRowGroupMeta(t, tt.node, minMillis*tt.perMilli, maxMillis*tt.perMilli)
			schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "ts", Type: tt.icebergTy, Required: true})
			ref := iceberg.Reference("ts")
			lit := func(micros int64) iceberg.Timestamp { return iceberg.Timestamp(micros) }
			keep := func(pred iceberg.BooleanExpression) bool {
				expr, err := iceberg.BindExpr(schema, pred, true)
				require.NoError(t, err)
				eval := &inclusiveMetricsEval{expr: expr}
				result, err := eval.TestRowGroup(meta, 0, []int{0})
				require.NoError(t, err)

				return result
			}

			minMicros, maxMicros := minMillis*1000, maxMillis*1000
			assert.True(t, keep(iceberg.EqualTo(ref, lit(minMicros))), "pruned a row group whose minimum matches")
			assert.True(t, keep(iceberg.EqualTo(ref, lit(maxMicros))), "pruned a row group whose maximum matches")
			assert.True(t, keep(iceberg.GreaterThanEqual(ref, lit(maxMicros))), "pruned a row group for >= its maximum")
			assert.True(t, keep(iceberg.LessThanEqual(ref, lit(minMicros))), "pruned a row group for <= its minimum")
			assert.False(t, keep(iceberg.LessThan(ref, lit(minMicros))), "failed to prune below the minimum")
			assert.False(t, keep(iceberg.GreaterThan(ref, lit(maxMicros))), "failed to prune above the maximum")
			assert.False(t, keep(iceberg.EqualTo(ref, lit(maxMicros+1))), "failed to prune one microsecond above the maximum")
			assert.False(t, keep(iceberg.EqualTo(ref, lit(minMicros-1))), "failed to prune one microsecond below the minimum")
		})
	}
}

// A millisecond bound too large to express in microseconds must leave the
// column without bounds, which keeps the row group, rather than wrap around
// and prune it.
func TestInclusiveMetricsEvalMillisTimestampOverflowKeepsRowGroup(t *testing.T) {
	node, err := parquetschema.NewPrimitiveNodeLogical("ts", parquet.Repetitions.Required,
		parquetschema.NewTimestampLogicalType(false, parquetschema.TimeUnitMillis), parquet.Types.Int64, -1, 1)
	require.NoError(t, err)

	const hugeMillis = math.MaxInt64/1000 + 1
	meta := timestampRowGroupMeta(t, node, 0, hugeMillis)
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true})

	expr, err := iceberg.BindExpr(schema,
		iceberg.GreaterThanEqual(iceberg.Reference("ts"), iceberg.Timestamp(5_000_000_000_000_000_000)), true)
	require.NoError(t, err)
	eval := &inclusiveMetricsEval{expr: expr}
	keep, err := eval.TestRowGroup(meta, 0, []int{0})
	require.NoError(t, err)
	assert.True(t, keep)
}

func TestInclusiveMetricsEvalMillisTimestampNonMicrosTypeOmitsBounds(t *testing.T) {
	const (
		minMillis = int64(1_700_000_000_000)
		maxMillis = minMillis + 1_500
	)

	tests := []struct {
		name      string
		utc       bool
		icebergTy iceberg.Type
	}{
		{"timestamp_ns", false, iceberg.PrimitiveTypes.TimestampNs},
		{"timestamptz_ns", true, iceberg.PrimitiveTypes.TimestampTzNs},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node, err := parquetschema.NewPrimitiveNodeLogical("ts", parquet.Repetitions.Required,
				parquetschema.NewTimestampLogicalType(tt.utc, parquetschema.TimeUnitMillis), parquet.Types.Int64, -1, 1)
			require.NoError(t, err)

			meta := timestampRowGroupMeta(t, node, minMillis, maxMillis)
			schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "ts", Type: tt.icebergTy, Required: false})
			ref := iceberg.Reference("ts")
			keep := func(pred iceberg.BooleanExpression) bool {
				expr, err := iceberg.BindExpr(schema, pred, true)
				require.NoError(t, err)
				eval := &inclusiveMetricsEval{expr: expr}
				result, err := eval.TestRowGroup(meta, 0, []int{0})
				require.NoError(t, err)

				return result
			}

			// Bounds must be omitted for non-microsecond target types, so range
			// and equality predicates never prune.
			assert.True(t, keep(iceberg.LessThan(ref, iceberg.TimestampNano(0))))
			assert.True(t, keep(iceberg.GreaterThan(ref, iceberg.TimestampNano(math.MaxInt64))))
			assert.True(t, keep(iceberg.EqualTo(ref, iceberg.TimestampNano(minMillis*1000))))

			// Value and null counts remain available for IsNull / NotNull.
			assert.False(t, keep(iceberg.IsNull(ref)))
			assert.True(t, keep(iceberg.NotNull(ref)))
		})
	}
}

// A decimal bound outside 1 to 16 bytes is not a decimal128, so the row group
// is kept instead of pruned on a misdecoded bound or failing the scan.
func TestInclusiveMetricsEvalMalformedDecimalBoundsKeepRowGroup(t *testing.T) {
	valid := []byte{0x30, 0x39} // 123.45
	long := bytes.Repeat([]byte{0x01}, 17)
	tests := []struct {
		name     string
		physical parquet.Type
		typeLen  int
		min, max []byte
	}{
		{"byte array empty", parquet.Types.ByteArray, -1, []byte{}, []byte{}},
		{"byte array 17 bytes", parquet.Types.ByteArray, -1, long, long},
		{"byte array valid min with 17 byte max", parquet.Types.ByteArray, -1, valid, long},
		{"byte array 17 byte min with valid max", parquet.Types.ByteArray, -1, long, valid},
		{"fixed 17 bytes", parquet.Types.FixedLenByteArray, 17, long, long},
	}

	ref := iceberg.Reference("decimal")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			typ := iceberg.MustDecimalTypeOf(38, 2)
			meta := buildDecimalRowGroupMetadata(t, tt.physical, tt.typeLen, 38, 2, tt.min, tt.max)

			assert.True(t, testDecimalRowGroup(t, meta, typ, iceberg.EqualTo(ref, decimalOf(12345, 2))))
			assert.True(t, testDecimalRowGroup(t, meta, typ, iceberg.GreaterThan(ref, decimalOf(0, 2))))
		})
	}

	t.Run("byte array valid bounds still prune", func(t *testing.T) {
		typ := iceberg.MustDecimalTypeOf(38, 2)
		meta := buildDecimalRowGroupMetadata(t, parquet.Types.ByteArray, -1, 38, 2, valid, valid)

		assert.True(t, testDecimalRowGroup(t, meta, typ, iceberg.EqualTo(ref, decimalOf(12345, 2))))
		assert.False(t, testDecimalRowGroup(t, meta, typ, iceberg.GreaterThan(ref, decimalOf(12345, 2))))
	})
}
