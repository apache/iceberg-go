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
	"context"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	avro "github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

// supportedPrimitivesAvroSchema has the columns of SUPPORTED_PRIMITIVES in
// Java's DataTestBase, with the same names, field IDs and nullability, in the
// Avro form the Iceberg spec gives each type.
const supportedPrimitivesAvroSchema = `{"type":"record","name":"row","fields":[
	{"name":"id","field-id":100,"type":"long"},
	{"name":"data","field-id":101,"type":["null","string"],"default":null},
	{"name":"b","field-id":102,"type":"boolean"},
	{"name":"i","field-id":103,"type":["null","int"],"default":null},
	{"name":"l","field-id":104,"type":"long"},
	{"name":"f","field-id":105,"type":["null","float"],"default":null},
	{"name":"d","field-id":106,"type":"double"},
	{"name":"date","field-id":107,"type":["null",{"type":"int","logicalType":"date"}],"default":null},
	{"name":"ts_tz","field-id":108,"type":{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":true}},
	{"name":"ts","field-id":109,"type":{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":false}},
	{"name":"s","field-id":110,"type":"string"},
	{"name":"uuid","field-id":111,"type":{"type":"fixed","name":"uuid_fixed","size":16,"logicalType":"uuid"}},
	{"name":"fixed","field-id":112,"type":{"type":"fixed","name":"fixed_7","size":7}},
	{"name":"bytes","field-id":113,"type":["null","bytes"],"default":null},
	{"name":"dec_9_0","field-id":114,"type":{"type":"fixed","name":"decimal_9_0","size":4,"logicalType":"decimal","precision":9,"scale":0}},
	{"name":"dec_11_2","field-id":115,"type":{"type":"fixed","name":"decimal_11_2","size":5,"logicalType":"decimal","precision":11,"scale":2}},
	{"name":"dec_38_10","field-id":116,"type":{"type":"fixed","name":"decimal_38_10","size":16,"logicalType":"decimal","precision":38,"scale":10}},
	{"name":"time","field-id":117,"type":{"type":"long","logicalType":"time-micros"}}
]}`

func avroRat(t *testing.T, s string) *big.Rat {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	require.True(t, ok, s)

	return r
}

// readAvroBatch reads the only batch of an Avro data file through the file
// source the scanner uses.
func readAvroBatch(t *testing.T, path string, rows int64) arrow.RecordBatch {
	t.Helper()
	reader := openAvroFile(t, path, rows)
	records, err := reader.GetRecords(context.Background(), nil, nil)
	require.NoError(t, err)
	t.Cleanup(records.Release)
	require.True(t, records.Next(), "no batch: %v", records.Err())
	batch := records.RecordBatch()
	require.Equal(t, rows, batch.NumRows())
	batch.Retain()
	t.Cleanup(batch.Release)
	require.False(t, records.Next())
	require.NoError(t, records.Err())

	return batch
}

// avroValueString is the value as Arrow prints it, except that a decimal is
// always in plain notation.
func avroValueString(col arrow.Array, row int) string {
	if dec, ok := col.(*array.Decimal128); ok && !dec.IsNull(row) {
		return dec.Value(row).ToString(dec.DataType().(*arrow.Decimal128Type).Scale)
	}

	return col.ValueStr(row)
}

func avroIDField(name string, typ arrow.DataType, nullable bool, id int) arrow.Field {
	return arrow.Field{
		Name: name, Type: typ, Nullable: nullable,
		Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{strconv.Itoa(id)}),
	}
}

// TestAvroReadsSupportedPrimitives ports the column list of Java's generic
// Avro round trip (TestGenericAvro over DataTestBase.SUPPORTED_PRIMITIVES):
// every primitive column type, required and optional, read back with its
// Arrow type, field ID, value and nulls.
func TestAvroReadsSupportedPrimitives(t *testing.T) {
	path := writeAvroOCF(t, supportedPrimitivesAvroSchema,
		map[string]any{
			"id": int64(1), "data": "optional", "b": true, "i": int32(-7), "l": int64(1) << 40,
			"f": float32(1.5), "d": -2.25,
			// The timestamps are one microsecond past 2023-11-14T22:13:20Z.
			"date":  time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC),
			"ts_tz": time.Date(2023, 11, 14, 22, 13, 20, 1000, time.UTC),
			"ts":    time.Date(2023, 11, 14, 22, 13, 20, 1000, time.UTC),
			"s":     "required",
			"uuid":  [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
			"fixed": [7]byte{1, 2, 3, 4, 5, 6, 7}, "bytes": []byte{0xca, 0xfe},
			"dec_9_0": avroRat(t, "123456789"), "dec_11_2": avroRat(t, "-123456789.01"),
			"dec_38_10": avroRat(t, "1234567890123456789012345678.0123456789"),
			// 01:02:03.000004
			"time": 3723*time.Second + 4*time.Microsecond,
		},
		map[string]any{
			"id": int64(2), "data": nil, "b": false, "i": nil, "l": int64(-1),
			"f": nil, "d": 0.0,
			"date": nil,
			// One microsecond before the epoch.
			"ts_tz": time.Date(1969, 12, 31, 23, 59, 59, 999_999_000, time.UTC),
			"ts":    time.Date(1969, 12, 31, 23, 59, 59, 999_999_000, time.UTC),
			"s":     "",
			"uuid":  [16]byte{15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0},
			"fixed": [7]byte{}, "bytes": nil,
			"dec_9_0": avroRat(t, "-1"), "dec_11_2": avroRat(t, "0.01"),
			"dec_38_10": avroRat(t, "-0.0000000001"),
			"time":      time.Duration(0),
		},
	)
	batch := readAvroBatch(t, path, 2)

	want := arrow.NewSchema([]arrow.Field{
		avroIDField("id", arrow.PrimitiveTypes.Int64, false, 100),
		avroIDField("data", arrow.BinaryTypes.String, true, 101),
		avroIDField("b", arrow.FixedWidthTypes.Boolean, false, 102),
		avroIDField("i", arrow.PrimitiveTypes.Int32, true, 103),
		avroIDField("l", arrow.PrimitiveTypes.Int64, false, 104),
		avroIDField("f", arrow.PrimitiveTypes.Float32, true, 105),
		avroIDField("d", arrow.PrimitiveTypes.Float64, false, 106),
		avroIDField("date", arrow.FixedWidthTypes.Date32, true, 107),
		avroIDField("ts_tz", &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, false, 108),
		avroIDField("ts", &arrow.TimestampType{Unit: arrow.Microsecond}, false, 109),
		avroIDField("s", arrow.BinaryTypes.String, false, 110),
		avroIDField("uuid", extensions.NewUUIDType(), false, 111),
		avroIDField("fixed", &arrow.FixedSizeBinaryType{ByteWidth: 7}, false, 112),
		avroIDField("bytes", arrow.BinaryTypes.Binary, true, 113),
		avroIDField("dec_9_0", &arrow.Decimal128Type{Precision: 9, Scale: 0}, false, 114),
		avroIDField("dec_11_2", &arrow.Decimal128Type{Precision: 11, Scale: 2}, false, 115),
		avroIDField("dec_38_10", &arrow.Decimal128Type{Precision: 38, Scale: 10}, false, 116),
		avroIDField("time", &arrow.Time64Type{Unit: arrow.Microsecond}, false, 117),
	}, nil)
	require.Truef(t, want.Equal(batch.Schema()), "schema:\n%s\nwant:\n%s", batch.Schema(), want)

	// Each column as Arrow prints it, row 1 then row 2.
	wantValues := map[string][2]string{
		"id":        {"1", "2"},
		"data":      {"optional", "(null)"},
		"b":         {"true", "false"},
		"i":         {"-7", "(null)"},
		"l":         {"1099511627776", "-1"},
		"f":         {"1.5", "(null)"},
		"d":         {"-2.25", "0"},
		"date":      {"2024-03-01", "(null)"},
		"ts_tz":     {"2023-11-14T22:13:20.000001Z", "1969-12-31T23:59:59.999999Z"},
		"ts":        {"2023-11-14T22:13:20.000001", "1969-12-31T23:59:59.999999"},
		"s":         {"required", ""},
		"uuid":      {"00010203-0405-0607-0809-0a0b0c0d0e0f", "0f0e0d0c-0b0a-0908-0706-050403020100"},
		"fixed":     {"AQIDBAUGBw==", "AAAAAAAAAA=="}, // base64 of the 7 bytes
		"bytes":     {"yv4=", "(null)"},               // base64 of ca fe
		"dec_9_0":   {"123456789", "-1"},
		"dec_11_2":  {"-123456789.01", "0.01"},
		"dec_38_10": {"1234567890123456789012345678.0123456789", "-0.0000000001"},
		"time":      {"01:02:03.000004", "00:00:00.000000"},
	}
	require.Len(t, wantValues, int(batch.NumCols()))
	for i, field := range batch.Schema().Fields() {
		col := batch.Column(i)
		for row, wantValue := range wantValues[field.Name] {
			assert.Equalf(t, wantValue, avroValueString(col, row), "column %q row %d", field.Name, row)
			assert.Equalf(t, wantValue == "(null)", col.IsNull(row), "column %q row %d null", field.Name, row)
		}
	}
}

// TestAvroReadsOtherColumnEncodings covers Avro encodings the reader accepts
// beyond the ones Iceberg writers produce for the primitive types: a decimal
// stored as bytes, millisecond times, nanosecond timestamps and an enum.
func TestAvroReadsOtherColumnEncodings(t *testing.T) {
	const schema = `{"type":"record","name":"row","fields":[
		{"name":"dec_bytes","field-id":1,"type":["null",{"type":"bytes","logicalType":"decimal","precision":6,"scale":3}],"default":null},
		{"name":"time_ms","field-id":2,"type":["null",{"type":"int","logicalType":"time-millis"}],"default":null},
		{"name":"ts_ns","field-id":3,"type":["null",{"type":"long","logicalType":"timestamp-nanos","adjust-to-utc":false}],"default":null},
		{"name":"color","field-id":4,"type":["null",{"type":"enum","name":"color","symbols":["RED","GREEN"]}],"default":null},
		{"name":"date","field-id":5,"type":{"type":"int","logicalType":"date"}}
	]}`
	path := writeAvroOCF(t, schema,
		map[string]any{
			"dec_bytes": avroRat(t, "-123.456"),
			// 01:02:03.004
			"time_ms": 3723*time.Second + 4*time.Millisecond,
			"ts_ns":   time.Date(2023, 11, 14, 22, 13, 20, 1, time.UTC),
			"color":   "GREEN",
			// The day before the epoch.
			"date": time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC),
		},
		map[string]any{"dec_bytes": nil, "time_ms": nil, "ts_ns": nil, "color": nil, "date": time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)},
	)
	batch := readAvroBatch(t, path, 2)

	want := arrow.NewSchema([]arrow.Field{
		avroIDField("dec_bytes", &arrow.Decimal128Type{Precision: 6, Scale: 3}, true, 1),
		avroIDField("time_ms", &arrow.Time64Type{Unit: arrow.Microsecond}, true, 2),
		avroIDField("ts_ns", &arrow.TimestampType{Unit: arrow.Nanosecond}, true, 3),
		avroIDField("color", arrow.BinaryTypes.String, true, 4),
		avroIDField("date", arrow.FixedWidthTypes.Date32, false, 5),
	}, nil)
	require.Truef(t, want.Equal(batch.Schema()), "schema:\n%s\nwant:\n%s", batch.Schema(), want)

	for i, wantValues := range [][2]string{
		{"-123.456", "(null)"},
		{"01:02:03.004000", "(null)"},
		{"2023-11-14T22:13:20.000000001", "(null)"},
		{"GREEN", "(null)"},
		{"1969-12-31", "1970-01-01"},
	} {
		for row, wantValue := range wantValues {
			assert.Equalf(t, wantValue, avroValueString(batch.Column(i), row), "column %q row %d", batch.ColumnName(i), row)
		}
	}
	assert.Equal(t, arrow.Date32(-1), batch.Column(4).(*array.Date32).Value(0))
}

// TestAvroReadsMapIDsFromArrayProperties reads an array-backed map whose key
// and value IDs are the key-id and value-id properties of the array. Iceberg
// writers put field-id on the fields of the entry record instead; the reader
// accepts this form as a fallback.
func TestAvroReadsMapIDsFromArrayProperties(t *testing.T) {
	const schema = `{"type":"record","name":"row","fields":[{"name":"by_id","field-id":1,
		"type":{"type":"array","logicalType":"map","key-id":2,"value-id":3,"items":{"type":"record","name":"entry","fields":[
			{"name":"key","type":"long"},
			{"name":"value","type":"double"}
		]}}}]}`
	path := writeAvroOCF(t, schema, map[string]any{"by_id": []any{
		map[string]any{"key": int64(4), "value": 0.5},
	}})
	batch := readAvroBatch(t, path, 1)

	want := arrow.NewSchema([]arrow.Field{avroIDField("by_id", arrow.MapOfFields(
		avroIDField("key", arrow.PrimitiveTypes.Int64, false, 2),
		avroIDField("value", arrow.PrimitiveTypes.Float64, false, 3)), false, 1)}, nil)
	require.Truef(t, want.Equal(batch.Schema()), "schema:\n%s\nwant:\n%s", batch.Schema(), want)
	got := batch.Column(0).(*array.Map)
	require.Equal(t, int64(4), got.Keys().(*array.Int64).Value(0))
	require.Equal(t, 0.5, got.Items().(*array.Float64).Value(0))
}

// TestAvroRejectsUnsupportedColumnSchemas opens files whose writer schema the
// reader refuses, each with the error it reports.
func TestAvroRejectsUnsupportedColumnSchemas(t *testing.T) {
	field := func(typ string) string {
		return `{"type":"record","name":"row","fields":[{"name":"v","field-id":1,"type":` + typ + `}]}`
	}
	const badDate = `{"type":"long","logicalType":"date"}`
	for _, tt := range []struct {
		name, schema string
		wantErr      error
		wantText     string
	}{
		{
			"root is not a record", `{"type":"array","items":"long"}`,
			iceberg.ErrInvalidSchema, "Avro data must have a root record",
		},
		{
			"date on long", field(badDate),
			iceberg.ErrInvalidSchema, "Avro date requires int, got long",
		},
		{
			"time-micros on int", field(`{"type":"int","logicalType":"time-micros"}`),
			iceberg.ErrInvalidSchema, "Avro time-micros requires long, got int",
		},
		{
			"uuid on bytes", field(`{"type":"bytes","logicalType":"uuid"}`),
			iceberg.ErrInvalidSchema, "Avro UUID must use fixed(16)",
		},
		{
			"uuid on fixed(8)", field(`{"type":"fixed","name":"u","size":8,"logicalType":"uuid"}`),
			iceberg.ErrInvalidSchema, "Avro UUID must use fixed(16)",
		},
		{
			"decimal wider than 38 digits", field(`{"type":"bytes","logicalType":"decimal","precision":39,"scale":2}`),
			iceberg.ErrInvalidSchema, "invalid Avro decimal(39,2)",
		},
		{
			"adjust-to-utc is not a boolean", field(`{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":"yes"}`),
			iceberg.ErrInvalidSchema, "Avro adjust-to-utc must be a boolean",
		},
		{
			"array-backed map with a three-field entry", field(`{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","fields":[
				{"name":"key","type":"long"},{"name":"value","type":"long"},{"name":"extra","type":"long"}]}}`),
			iceberg.ErrInvalidSchema, "invalid Avro array-backed map",
		},
		{
			"array-backed map with nullable key", field(`{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","fields":[
				{"name":"key","type":["null","long"]},{"name":"value","type":"long"}]}}`),
			iceberg.ErrInvalidSchema, "Avro map key must not be null",
		},
		// A column type the reader refuses is refused at any depth.
		{
			"bad type in a struct", field(`{"type":"record","name":"r","fields":[{"name":"x","type":` + badDate + `}]}`),
			iceberg.ErrInvalidSchema, `avro field "v": record field "x": invalid schema: Avro date requires int, got long`,
		},
		{
			"bad type in a list", field(`{"type":"array","items":` + badDate + `}`),
			iceberg.ErrInvalidSchema, "Avro date requires int, got long",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := writeAvroOCF(t, tt.schema)
			stat, err := os.Stat(path)
			require.NoError(t, err)
			df, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
				path, iceberg.AvroFile, nil, nil, nil, 0, stat.Size())
			require.NoError(t, err)
			src, err := internal.GetFile(context.Background(), iceio.LocalFS{}, df.Build(), false)
			require.NoError(t, err)

			_, err = src.GetReader(context.Background())
			require.ErrorIs(t, err, tt.wantErr)
			require.ErrorContains(t, err, tt.wantText)
		})
	}
}

// TestAvroRejectsDecimalBeyondDeclaredPrecision reads a decimal stored as
// bytes, whose length the schema does not bound, holding more digits than the
// declared precision. The file is encoded as plain bytes under a header that
// declares decimal(4,2), since the Avro writer refuses such a value itself.
func TestAvroRejectsDecimalBeyondDeclaredPrecision(t *testing.T) {
	const (
		header = `{"type":"record","name":"row","fields":[{"name":"v","field-id":1,
			"type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":2}}]}`
		plain = `{"type":"record","name":"row","fields":[{"name":"v","field-id":1,"type":"bytes"}]}`
	)
	sc, err := avro.Parse(plain)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "data.avro")
	out, err := os.Create(path)
	require.NoError(t, err)
	writer, err := ocf.NewWriter(out, sc, ocf.WithSchema(header))
	require.NoError(t, err)
	// 0x3039 is 12345: 123.45 at scale 2, five digits.
	require.NoError(t, writer.Encode(map[string]any{"v": []byte{0x30, 0x39}}))
	require.NoError(t, writer.Close())
	require.NoError(t, out.Close())

	reader := openAvroFile(t, path, 1)
	records, err := reader.GetRecords(context.Background(), nil, nil)
	require.NoError(t, err)
	defer records.Release()

	require.False(t, records.Next())
	require.ErrorIs(t, records.Err(), iceberg.ErrInvalidSchema)
	require.ErrorContains(t, records.Err(), `avro field "v": invalid schema: Avro decimal exceeds declared precision or scale`)
}
