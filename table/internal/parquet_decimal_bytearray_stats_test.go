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

package internal_test

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// decimalByteArrayRowGroup is one row group of a decimal column stored as
// BYTE_ARRAY: the unscaled values in big-endian two's complement, and one
// definition level per row, 0 for a null.
type decimalByteArrayRowGroup struct {
	values    []parquet.ByteArray
	defLevels []int16
}

// writeDecimalByteArrayFile writes an optional decimal(precision, scale)
// column named "value" that Parquet stores as BYTE_ARRAY, one row group per
// element of rowGroups, and returns the file's metadata. The Go writer stores
// decimals as FIXED_LEN_BYTE_ARRAY, so only a file from another writer has
// this layout.
func writeDecimalByteArrayFile(t *testing.T, precision, scale int32, rowGroups []decimalByteArrayRowGroup) *metadata.FileMetaData {
	t.Helper()

	node, err := schema.NewPrimitiveNodeLogical("value", parquet.Repetitions.Optional,
		schema.NewDecimalLogicalType(precision, scale), parquet.Types.ByteArray, -1, 1)
	require.NoError(t, err)
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{node}, -1)
	require.NoError(t, err)

	var buf bytes.Buffer
	writer := file.NewParquetWriter(&buf, root,
		file.WithWriterProps(parquet.NewWriterProperties(parquet.WithStats(true))))
	for _, rg := range rowGroups {
		rgw, err := writer.AppendRowGroupChecked()
		require.NoError(t, err)
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw.(*file.ByteArrayColumnChunkWriter).WriteBatch(rg.values, rg.defLevels, nil)
		require.NoError(t, err)
		require.NoError(t, cw.Close())
		require.NoError(t, rgw.Close())
	}
	require.NoError(t, writer.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rdr.Close()) })
	require.Equal(t, parquet.Types.ByteArray, rdr.MetaData().Schema.Column(0).PhysicalType())

	return rdr.MetaData()
}

// Parquet allows a decimal to be stored as BYTE_ARRAY, the unscaled value in
// big-endian two's complement and in any length that holds it. The bounds of
// such a column come from statistics whose min and max differ in length and
// sign, so they must be compared and decoded as numbers, not as bytes.
func TestDataFileStatsFromMetaDecimalByteArray(t *testing.T) {
	tests := []struct {
		name             string
		precision, scale int
		rowGroups        []decimalByteArrayRowGroup
		wantValues       int64
		wantNulls        int64
		wantLower        iceberg.Decimal
		wantLowerStr     string
		wantUpper        iceberg.Decimal
		wantUpperStr     string
	}{
		{
			name: "decimal(20,2)", precision: 20, scale: 2,
			rowGroups: []decimalByteArrayRowGroup{{
				values: []parquet.ByteArray{
					{0x30, 0x39}, // 123.45
					// -678.90 with one more sign byte than it needs.
					{0xFF, 0xFE, 0xF6, 0xCE},
					// 123456789012345678.90 takes nine bytes: its top bit is
					// set, so a zero byte carries the sign.
					{0x00, 0xAB, 0x54, 0xA9, 0x8C, 0xEB, 0x1F, 0x0A, 0xD2},
					{0x05}, // 0.05
				},
				defLevels: []int16{1, 1, 0, 1, 1},
			}},
			wantValues: 5, wantNulls: 1,
			wantLower:    iceberg.Decimal{Val: decimal128.FromI64(-67890), Scale: 2},
			wantLowerStr: "-678.90",
			wantUpper:    iceberg.Decimal{Val: decimal128.New(0, 12345678901234567890), Scale: 2},
			wantUpperStr: "123456789012345678.90",
		},
		{
			// The lower bound is in the first row group and the upper bound
			// in the second, each in the full sixteen bytes.
			name: "decimal(38,10) over two row groups", precision: 38, scale: 10,
			rowGroups: []decimalByteArrayRowGroup{
				{
					values: []parquet.ByteArray{
						// -10^37
						{0xF8, 0x7A, 0x11, 0xEF, 0x2A, 0x25, 0xB9, 0x26, 0xFF, 0x0B, 0xC9, 0x60, 0x00, 0x00, 0x00, 0x00},
						{0x01},
					},
					defLevels: []int16{1, 0, 1},
				},
				{
					values: []parquet.ByteArray{
						{0xFF}, // -0.0000000001
						// 10^37
						{0x07, 0x85, 0xEE, 0x10, 0xD5, 0xDA, 0x46, 0xD9, 0x00, 0xF4, 0x36, 0xA0, 0x00, 0x00, 0x00, 0x00},
					},
					defLevels: []int16{1, 1},
				},
			},
			wantValues: 5, wantNulls: 1,
			wantLower:    iceberg.Decimal{Val: decimal128.New(-542101086242752218, 18378004118569484288), Scale: 10},
			wantLowerStr: "-1000000000000000000000000000.0000000000",
			wantUpper:    iceberg.Decimal{Val: decimal128.New(542101086242752217, 68739955140067328), Scale: 10},
			wantUpperStr: "1000000000000000000000000000.0000000000",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			typ := iceberg.MustDecimalTypeOf(tt.precision, tt.scale)
			meta := writeDecimalByteArrayFile(t, int32(tt.precision), int32(tt.scale), tt.rowGroups)

			df := decimalByteArrayDataFile(t, meta, typ)
			assert.Equal(t, tt.wantValues, df.ValueCounts()[1])
			assert.Equal(t, tt.wantNulls, df.NullValueCounts()[1])

			require.Contains(t, df.LowerBoundValues(), 1)
			require.Contains(t, df.UpperBoundValues(), 1)
			assertBounds(t, df.LowerBoundValues()[1], typ, tt.wantLower)
			assertBounds(t, df.UpperBoundValues()[1], typ, tt.wantUpper)
			assert.Equal(t, tt.wantLowerStr, decimalBoundString(t, typ, df.LowerBoundValues()[1]))
			assert.Equal(t, tt.wantUpperStr, decimalBoundString(t, typ, df.UpperBoundValues()[1]))
		})
	}
}

// A column with only nulls has no min or max, so it gets counts and no bounds.
func TestDataFileStatsFromMetaDecimalByteArrayAllNull(t *testing.T) {
	typ := iceberg.MustDecimalTypeOf(20, 2)
	meta := writeDecimalByteArrayFile(t, 20, 2, []decimalByteArrayRowGroup{
		{defLevels: []int16{0, 0}},
	})

	df := decimalByteArrayDataFile(t, meta, typ)
	assert.Equal(t, int64(2), df.ValueCounts()[1])
	assert.Equal(t, int64(2), df.NullValueCounts()[1])
	assert.NotContains(t, df.LowerBoundValues(), 1)
	assert.NotContains(t, df.UpperBoundValues(), 1)
}

// decimalByteArrayDataFile builds the data file of meta the way adding an
// existing Parquet file to a table does, with full metrics for the column.
func decimalByteArrayDataFile(t *testing.T, meta *metadata.FileMetaData, typ iceberg.DecimalType) iceberg.DataFile {
	t.Helper()

	format := internal.GetFileFormat(iceberg.ParquetFile)
	tblSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "value", Type: typ})
	mapping, err := format.PathToIDMapping(tblSchema)
	require.NoError(t, err)

	stats := format.DataFileStatsFromMeta(internal.Metadata(meta), map[int]internal.StatisticsCollector{
		1: {
			FieldID:    1,
			ColName:    "value",
			IcebergTyp: typ,
			Mode:       internal.MetricsMode{Typ: internal.MetricModeFull},
		},
	}, mapping, nil, nil)
	require.NotNil(t, stats)

	return stats.ToDataFile(internal.DataFileOpts{
		Schema:   tblSchema,
		Spec:     *iceberg.UnpartitionedSpec,
		Path:     "decimal-byte-array.parquet",
		Format:   iceberg.ParquetFile,
		Content:  iceberg.EntryContentData,
		FileSize: meta.GetSourceFileSize(),
	})
}

// decimalBoundString returns a serialized decimal bound as a decimal string.
func decimalBoundString(t *testing.T, typ iceberg.DecimalType, bound []byte) string {
	t.Helper()

	lit, err := iceberg.LiteralFromBytes(typ, bound)
	require.NoError(t, err)

	return lit.(iceberg.TypedLiteral[iceberg.Decimal]).Value().String()
}

// A bound that is empty or longer than a decimal128 is not a decimal: the
// column's bounds are dropped and its counts kept, as for a malformed
// fixed-length decimal.
func TestDataFileStatsFromMetaWithMalformedDecimalByteArrayStats(t *testing.T) {
	tests := []struct {
		name string
		min  []byte
		max  []byte
	}{
		{name: "empty", min: []byte{}, max: []byte{}},
		{name: "17 bytes", min: bytes.Repeat([]byte{0x01}, 17), max: bytes.Repeat([]byte{0x01}, 17)},
		{name: "valid min with 17 byte max", min: []byte{0x30, 0x39}, max: bytes.Repeat([]byte{0x01}, 17)},
		{name: "17 byte min with valid max", min: bytes.Repeat([]byte{0x01}, 17), max: []byte{0x30, 0x39}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			typ := iceberg.MustDecimalTypeOf(20, 2)
			meta := writeDecimalByteArrayFile(t, 20, 2, []decimalByteArrayRowGroup{
				{values: []parquet.ByteArray{{0x30, 0x39}}, defLevels: []int16{1, 0}},
			})
			st := meta.RowGroups[0].Columns[0].MetaData.Statistics
			st.Min, st.MinValue = tt.min, tt.min
			st.Max, st.MaxValue = tt.max, tt.max

			format := internal.GetFileFormat(iceberg.ParquetFile)
			var stats *internal.DataFileStatistics
			require.NotPanics(t, func() {
				stats = format.DataFileStatsFromMeta(internal.Metadata(meta), map[int]internal.StatisticsCollector{
					1: {FieldID: 1, ColName: "value", IcebergTyp: typ, Mode: internal.MetricsMode{Typ: internal.MetricModeFull}},
				}, map[string]int{"value": 1}, nil, nil)
			})
			require.NotNil(t, stats)
			assert.NotContains(t, stats.ColAggs, 1)
			assert.Equal(t, int64(2), stats.ValueCounts[1])
			assert.Equal(t, int64(1), stats.NullValueCounts[1])
		})
	}
}
