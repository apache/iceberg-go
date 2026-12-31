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

package iceberg_test

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseTransform(t *testing.T) {
	tests := []struct {
		toparse  string
		expected iceberg.Transform
	}{
		{"identity", iceberg.IdentityTransform{}},
		{"IdEnTiTy", iceberg.IdentityTransform{}},
		{"void", iceberg.VoidTransform{}},
		{"VOId", iceberg.VoidTransform{}},
		{"year", iceberg.YearTransform{}},
		{"yEAr", iceberg.YearTransform{}},
		{"month", iceberg.MonthTransform{}},
		{"MONtH", iceberg.MonthTransform{}},
		{"day", iceberg.DayTransform{}},
		{"DaY", iceberg.DayTransform{}},
		{"hour", iceberg.HourTransform{}},
		{"hOuR", iceberg.HourTransform{}},
		{"bucket[5]", iceberg.BucketTransform{NumBuckets: 5}},
		{"bucket[100]", iceberg.BucketTransform{NumBuckets: 100}},
		{"BUCKET[5]", iceberg.BucketTransform{NumBuckets: 5}},
		{"bUCKeT[100]", iceberg.BucketTransform{NumBuckets: 100}},
		{"truncate[10]", iceberg.TruncateTransform{Width: 10}},
		{"truncate[255]", iceberg.TruncateTransform{Width: 255}},
		{"TRUNCATE[10]", iceberg.TruncateTransform{Width: 10}},
		{"tRuNCATe[255]", iceberg.TruncateTransform{Width: 255}},
	}

	for _, tt := range tests {
		t.Run(tt.toparse, func(t *testing.T) {
			transform, err := iceberg.ParseTransform(tt.toparse)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, transform)

			txt, err := transform.MarshalText()
			assert.NoError(t, err)
			assert.Equal(t, strings.ToLower(tt.toparse), string(txt))
		})
	}

	// A bucket/truncate width that parses as a number but is out of range is an
	// error, matching Java's Bucket.get/Truncate.get preconditions.
	errorTests := []struct {
		name    string
		toparse string
	}{
		{"bucket zero", "bucket[0]"},
		{"truncate zero", "truncate[0]"},
		{"bucket atoi overflow", "bucket[999999999999999999999999999999999999999]"},
		{"truncate atoi overflow", "truncate[999999999999999999999999999999999999999]"},
		{"bucket int32 overflow", "bucket[4294967296]"},
		{"truncate int32 overflow", "truncate[4294967296]"},
		{"empty string", ""},
	}

	for _, tt := range errorTests {
		t.Run(tt.name, func(t *testing.T) {
			tr, err := iceberg.ParseTransform(tt.toparse)
			assert.Nil(t, tr)
			assert.ErrorIs(t, err, iceberg.ErrInvalidTransform)
			assert.ErrorContains(t, err, tt.toparse)
		})
	}

	// Unrecognized transform strings parse to an UnknownTransform (v3 requires
	// readers to load unknown transforms) and round-trip verbatim, preserving
	// the original casing.
	unknownTests := []struct {
		name    string
		toparse string
	}{
		{"foobar", "foobar"},
		{"bucket no brackets", "bucket"},
		{"truncate no brackets", "truncate"},
		{"bucket extra suffix", "bucketx[5]"},
		{"bucket extra token", "bucket_extra[5]"},
		{"bucket trailing data", "bucket[5]x"},
		{"bucket plus sign", "bucket[+5]"},
		{"truncate extra suffix", "truncatefoo[10]"},
		{"truncate extra token", "truncate_garbage[4]"},
		{"truncate trailing data", "truncate[10]x"},
		{"truncate whitespace", "truncate[ 10]"},
		{"preserves original case", "Custom_V2[3]"},
		// Java's width pattern is (\w+)\[(\d+)\], so a reserved name with a
		// missing/negative/non-numeric width simply doesn't match and becomes an
		// unknown transform rather than an error.
		{"bucket empty brackets", "bucket[]"},
		{"truncate empty brackets", "truncate[]"},
		{"bucket negative", "bucket[-1]"},
		{"truncate negative", "truncate[-1]"},
		{"bucket non-numeric", "bucket[abc]"},
		{"truncate non-numeric", "truncate[abc]"},
	}

	for _, tt := range unknownTests {
		t.Run("unknown/"+tt.name, func(t *testing.T) {
			tr, err := iceberg.ParseTransform(tt.toparse)
			require.NoError(t, err)
			_, ok := tr.(iceberg.UnknownTransform)
			require.True(t, ok)
			assert.Equal(t, tt.toparse, tr.String())

			txt, err := tr.MarshalText()
			require.NoError(t, err)
			assert.Equal(t, tt.toparse, string(txt))

			// Human rendering is of the value, never the transform name.
			u := tr.(iceberg.UnknownTransform)
			assert.Equal(t, "null", u.ToHumanString(iceberg.StringType{}, nil))
			assert.Equal(t, "abc", u.ToHumanString(iceberg.StringType{}, "abc"))
		})
	}
}

func TestUnknownTransformEquals(t *testing.T) {
	custom, err := iceberg.ParseTransform("custom_transform[42]")
	require.NoError(t, err)

	same, err := iceberg.ParseTransform("custom_transform[42]")
	require.NoError(t, err)
	assert.True(t, custom.Equals(same))

	other, err := iceberg.ParseTransform("other_transform[42]")
	require.NoError(t, err)
	assert.False(t, custom.Equals(other))

	// Names compare byte-for-byte, matching Java's UnknownTransform.
	upper, err := iceberg.ParseTransform("Custom_Transform[42]")
	require.NoError(t, err)
	assert.False(t, custom.Equals(upper))

	assert.False(t, custom.Equals(iceberg.IdentityTransform{}))
}

func TestBuiltInTransformEqualsAcceptsPointerAndValue(t *testing.T) {
	unknown, err := iceberg.ParseTransform("custom_transform[42]")
	require.NoError(t, err)
	unknownValue := unknown.(iceberg.UnknownTransform)

	tests := []struct {
		name    string
		value   iceberg.Transform
		pointer iceberg.Transform
	}{
		{"identity", iceberg.IdentityTransform{}, &iceberg.IdentityTransform{}},
		{"void", iceberg.VoidTransform{}, &iceberg.VoidTransform{}},
		{"unknown", unknownValue, &unknownValue},
		{"bucket", iceberg.BucketTransform{NumBuckets: 16}, &iceberg.BucketTransform{NumBuckets: 16}},
		{"truncate", iceberg.TruncateTransform{Width: 8}, &iceberg.TruncateTransform{Width: 8}},
		{"year", iceberg.YearTransform{}, &iceberg.YearTransform{}},
		{"month", iceberg.MonthTransform{}, &iceberg.MonthTransform{}},
		{"day", iceberg.DayTransform{}, &iceberg.DayTransform{}},
		{"hour", iceberg.HourTransform{}, &iceberg.HourTransform{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.True(t, tt.value.Equals(tt.pointer))
			assert.True(t, tt.pointer.Equals(tt.value))
			assert.True(t, tt.pointer.Equals(tt.pointer))
		})
	}
}

// The zero value is constructible outside the package; it must not serialize
// to "transform": "".
func TestUnknownTransformRejectsEmptyName(t *testing.T) {
	_, err := iceberg.UnknownTransform{}.MarshalText()
	require.ErrorIs(t, err, iceberg.ErrInvalidTransform)

	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32})
	_, err = iceberg.NewPartitionSpecOpts(
		iceberg.AddPartitionFieldBySourceID(1, "custom", iceberg.UnknownTransform{}, schema, nil),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidTransform)
}

func TestToHumanStringValues(t *testing.T) {
	decVal, _ := decimal.Decimal128FromString("14.21", 4, 2)
	negDecVal, _ := decimal.Decimal128FromString("-1.50", 9, 2)

	tests := []struct {
		transform iceberg.Transform
		typ       iceberg.Type
		input     any
		expected  string
	}{
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(47), "2017"},
		{iceberg.MonthTransform{}, iceberg.PrimitiveTypes.Int32, int32(575), "2017-12"},
		{iceberg.DayTransform{}, iceberg.PrimitiveTypes.Date, int32(17501), "2017-12-01"},
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, nil, "null"},
		{iceberg.MonthTransform{}, iceberg.PrimitiveTypes.Int32, nil, "null"},
		{iceberg.DayTransform{}, iceberg.PrimitiveTypes.Date, nil, "null"},
		{iceberg.HourTransform{}, iceberg.PrimitiveTypes.Int32, nil, "null"},
		{iceberg.HourTransform{}, iceberg.PrimitiveTypes.Int32, int32(420042), "2017-12-01-18"},
		{iceberg.HourTransform{}, iceberg.PrimitiveTypes.Int32, int32(4645896), "2500-01-01-00"},
		{iceberg.HourTransform{}, iceberg.PrimitiveTypes.Int32, int32(-4119936), "1500-01-01-00"},
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(-1), "1969"},
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(-1035), "0935"},
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(-1969), "0001"},
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(-1970), "0000"},
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(-1971), "-001"},
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(10375), "12345"},
		{iceberg.MonthTransform{}, iceberg.PrimitiveTypes.Int32, int32(-1), "1969-12"},
		{iceberg.DayTransform{}, iceberg.PrimitiveTypes.Date, int32(-1), "1969-12-31"},
		{iceberg.HourTransform{}, iceberg.PrimitiveTypes.Int32, int32(-1), "1969-12-31-23"},
		{iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(0), "1970"},
		{iceberg.MonthTransform{}, iceberg.PrimitiveTypes.Int32, int32(0), "1970-01"},
		{iceberg.DayTransform{}, iceberg.PrimitiveTypes.Date, int32(0), "1970-01-01"},
		{iceberg.HourTransform{}, iceberg.PrimitiveTypes.Int32, int32(0), "1970-01-01-00"},
		{iceberg.VoidTransform{}, iceberg.PrimitiveTypes.String, nil, "null"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.String, nil, "null"},
		{iceberg.TruncateTransform{Width: 1}, iceberg.PrimitiveTypes.Binary, []byte{0x00, 0x01, 0x02, 0x03}, "AAECAw=="},
		{iceberg.TruncateTransform{Width: 1}, iceberg.MustDecimalTypeOf(9, 2), iceberg.Decimal{
			Val: decVal, Scale: 2,
		}, "14.21"},
		{iceberg.TruncateTransform{Width: 1}, iceberg.PrimitiveTypes.Int32, int32(123), "123"},
		{iceberg.TruncateTransform{Width: 1}, iceberg.PrimitiveTypes.Int64, int64(123), "123"},
		{iceberg.TruncateTransform{Width: 1}, iceberg.PrimitiveTypes.String, "foo", "foo"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.String, nil, "null"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Date, iceberg.Date(17501), "2017-12-01"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(0), "00:00"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(36_000_000_000), "10:00"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(36_000_100_000), "10:00:00.100"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(36_000_000_001), "10:00:00.000001"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(36_775_000_000), "10:12:55"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(36_775_123_000), "10:12:55.123"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(36_775_123_400), "10:12:55.123400"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(36_775_000_001), "10:12:55.000001"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(86_399_999_999), "23:59:59.999999"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Time, iceberg.Time(36775038194), "10:12:55.038194"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Timestamp, iceberg.Timestamp(1512151975038194), "2017-12-01T18:12:55.038194"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.TimestampNs, iceberg.TimestampNano(1512151975038194001), "2017-12-01T18:12:55.038194001"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Int64, int64(-1234567890000), "-1234567890000"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.String, "a/b/c=d", "a/b/c=d"},
		{iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Binary, []byte("foo"), "Zm9v"},
		{iceberg.IdentityTransform{}, iceberg.MustDecimalTypeOf(9, 2), iceberg.Decimal{Val: negDecVal, Scale: 2}, "-1.50"},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.transform.ToHumanString(tt.typ, tt.input))
		})
	}
}

func TestToHumanString(t *testing.T) {
	decVal, _ := decimal.Decimal128FromString("14.21", 4, 2)
	tsMicros := iceberg.Timestamp(1705314600000000)
	tsNanos := iceberg.TimestampNano(1705314600000000001)

	tests := []struct {
		name      string
		transform iceberg.Transform
		typ       iceberg.Type
		input     any
		expected  string
	}{
		{"identity_tstz_micros", iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.TimestampTz, tsMicros, "2024-01-15T10:30:00+00:00"},
		{"identity_ts_micros", iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Timestamp, tsMicros, "2024-01-15T10:30:00"},
		{"identity_tstz_nanos", iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.TimestampTzNs, tsNanos, "2024-01-15T10:30:00.000000001+00:00"},
		{"identity_ts_nanos", iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.TimestampNs, tsNanos, "2024-01-15T10:30:00.000000001"},
		{"identity_date", iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.Date, iceberg.Date(17501), "2017-12-01"},
		{"identity_string", iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.String, "a/b/c=d", "a/b/c=d"},
		{"identity_nil", iceberg.IdentityTransform{}, iceberg.PrimitiveTypes.TimestampTz, nil, "null"},
		{"year", iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, int32(47), "2017"},
		{"month", iceberg.MonthTransform{}, iceberg.PrimitiveTypes.Int32, int32(575), "2017-12"},
		{"day", iceberg.DayTransform{}, iceberg.PrimitiveTypes.Date, iceberg.Date(17501), "2017-12-01"},
		{"hour", iceberg.HourTransform{}, iceberg.PrimitiveTypes.Int32, int32(420042), "2017-12-01-18"},
		{"year_nil", iceberg.YearTransform{}, iceberg.PrimitiveTypes.Int32, nil, "null"},
		{"bucket", iceberg.BucketTransform{NumBuckets: 16}, iceberg.PrimitiveTypes.Int32, int32(7), "7"},
		{"bucket_nil", iceberg.BucketTransform{NumBuckets: 16}, iceberg.PrimitiveTypes.Int32, nil, "null"},
		{"truncate_int32", iceberg.TruncateTransform{Width: 1}, iceberg.PrimitiveTypes.Int32, int32(123), "123"},
		{"truncate_string", iceberg.TruncateTransform{Width: 1}, iceberg.PrimitiveTypes.String, "foo", "foo"},
		{"truncate_bytes", iceberg.TruncateTransform{Width: 1}, iceberg.PrimitiveTypes.Binary, []byte{0x00, 0x01, 0x02, 0x03}, "AAECAw=="},
		{"truncate_decimal", iceberg.TruncateTransform{Width: 1}, iceberg.MustDecimalTypeOf(4, 2), iceberg.Decimal{Val: decVal, Scale: 2}, "14.21"},
		{"truncate_nil", iceberg.TruncateTransform{Width: 1}, iceberg.PrimitiveTypes.String, nil, "null"},
		{"void", iceberg.VoidTransform{}, iceberg.PrimitiveTypes.TimestampTz, tsMicros, "null"},
		{"void_nil", iceberg.VoidTransform{}, iceberg.PrimitiveTypes.String, nil, "null"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.transform.ToHumanString(tt.typ, tt.input))
		})
	}
}

func TestPartitionToPath_TimeIdentityMatchesJava(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "event_time", Type: iceberg.PrimitiveTypes.Time, Required: true},
	)
	spec := iceberg.NewPartitionSpecID(0,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.IdentityTransform{}, Name: "event_time",
		},
	)

	tests := []struct {
		name     string
		micros   iceberg.Time
		expected string
	}{
		{"whole minute", 36_000_000_000, "event_time=10%3A00"},
		{"whole second", 36_775_000_000, "event_time=10%3A12%3A55"},
		{"milliseconds", 36_775_123_000, "event_time=10%3A12%3A55.123"},
		{"microseconds", 36_775_123_400, "event_time=10%3A12%3A55.123400"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, spec.PartitionToPath(partitionRecord{tt.micros}, schema))
		})
	}
}

func TestPartitionToPath_TimestampTzIdentity(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "created_ts_tz", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 2, Name: "created_ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
		iceberg.NestedField{ID: 3, Name: "created_ts_tz_ns", Type: iceberg.PrimitiveTypes.TimestampTzNs, Required: true},
		iceberg.NestedField{ID: 4, Name: "created_ts_ns", Type: iceberg.PrimitiveTypes.TimestampNs, Required: true},
	)

	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.IdentityTransform{}, Name: "created_ts_tz",
		},
		iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001,
			Transform: iceberg.IdentityTransform{}, Name: "created_ts",
		},
		iceberg.PartitionField{
			SourceIDs: []int{3}, FieldID: 1002,
			Transform: iceberg.IdentityTransform{}, Name: "created_ts_tz_ns",
		},
		iceberg.PartitionField{
			SourceIDs: []int{4}, FieldID: 1003,
			Transform: iceberg.IdentityTransform{}, Name: "created_ts_ns",
		},
	)

	tsMicros := iceberg.Timestamp(1705314600000000)
	tsNanos := iceberg.TimestampNano(1705314600000000001)
	record := partitionRecord{tsMicros, tsMicros, tsNanos, tsNanos}

	expected := strings.Join([]string{
		"created_ts_tz=2024-01-15T10%3A30%3A00%2B00%3A00",
		"created_ts=2024-01-15T10%3A30%3A00",
		"created_ts_tz_ns=2024-01-15T10%3A30%3A00.000000001%2B00%3A00",
		"created_ts_ns=2024-01-15T10%3A30%3A00.000000001",
	}, "/")

	assert.Equal(t, expected, spec.PartitionToPath(record, schema))
}

func TestPartitionToPath_YearMatchesJava(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Date, Required: true},
	)
	spec := iceberg.NewPartitionSpecID(0,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.YearTransform{}, Name: "ts_year",
		},
	)

	tests := []struct {
		name     string
		year     int32
		expected string
	}{
		{"four digit year", int32(47), "ts_year=2017"},
		{"year below 1000 is zero padded", int32(-1035), "ts_year=0935"},
		{"year 1 is zero padded", int32(-1969), "ts_year=0001"},
		{"negative year keeps the sign in the padded width", int32(-1971), "ts_year=-001"},
		{"five digit year is not truncated", int32(10375), "ts_year=12345"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, spec.PartitionToPath(partitionRecord{tt.year}, schema))
		})
	}
}

func TestManifestPartitionVals(t *testing.T) {
	// Sanity checks that the source and result types of the transform are
	// compatible with their use to generate partition data in manifests.
	ts := time.Date(1971, 2, 10, 10, 20, 30, 4_000_000, time.UTC)
	tests := []struct {
		transform    iceberg.Transform
		input        iceberg.Literal
		expectResult iceberg.Literal
	}{
		{
			transform:    iceberg.HourTransform{},
			input:        iceberg.TimestampLiteral(ts.UnixMicro()),
			expectResult: iceberg.Int32Literal((365+40)*24 + 10),
		},
		{
			transform:    iceberg.DayTransform{},
			input:        iceberg.TimestampLiteral(ts.UnixMicro()),
			expectResult: iceberg.DateLiteral(365 + 40),
		},
		{
			transform:    iceberg.MonthTransform{},
			input:        iceberg.TimestampLiteral(ts.UnixMicro()),
			expectResult: iceberg.Int32Literal(13),
		},
		{
			transform:    iceberg.YearTransform{},
			input:        iceberg.TimestampLiteral(ts.UnixMicro()),
			expectResult: iceberg.Int32Literal(1),
		},
		{
			transform:    iceberg.TruncateTransform{Width: 100},
			input:        iceberg.Int64Literal(123456789),
			expectResult: iceberg.Int64Literal(123456700),
		},
		{
			transform:    iceberg.IdentityTransform{},
			input:        iceberg.StringLiteral("foobar"),
			expectResult: iceberg.StringLiteral("foobar"),
		},
		{
			transform:    iceberg.BucketTransform{NumBuckets: 128},
			input:        iceberg.StringLiteral("foobar"),
			expectResult: iceberg.Int32Literal(61),
		},
	}
	for _, tt := range tests {
		t.Run(reflect.TypeOf(tt.transform).String(), func(t *testing.T) {
			result := tt.transform.Apply(iceberg.Optional[iceberg.Literal]{Val: tt.input, Valid: true})
			require.True(t, result.Valid)
			assert.Equal(t, tt.expectResult, result.Val)

			schema := iceberg.NewSchema(0, iceberg.NestedField{
				Name: "abc",
				ID:   1,
				Type: tt.input.Type(),
			})
			partitionSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				Name:      "transformed_abc",
				SourceIDs: []int{1},
				FieldID:   1000,
				Transform: tt.transform,
			})
			dataFile, err := iceberg.NewDataFileBuilder(
				partitionSpec, iceberg.EntryContentData,
				"1234.parquet", iceberg.ParquetFile,
				map[int]any{1000: result.Val.Any()},
				nil, nil,
				100, 100_000,
			)
			require.NoError(t, err)
			snapshotID := int64(123)
			seqNum := int64(456)
			manifestEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, &seqNum, dataFile.Build())
			var buf bytes.Buffer
			manifestFile, err := iceberg.WriteManifest(
				"abc.avro", &buf,
				2, partitionSpec, schema, 123,
				[]iceberg.ManifestEntry{manifestEntry},
			)
			require.NoError(t, err)

			// Now make sure we can deserialize and re-serialize the manifest, too.
			entries, err := iceberg.ReadManifest(manifestFile, &buf, false)
			require.NoError(t, err)

			buf.Reset()
			_, err = iceberg.WriteManifest(
				"abc.avro", &buf,
				2, partitionSpec, schema, 123,
				entries,
			)
			require.NoError(t, err)
		})
	}
}

func TestBucketTransform_NumBucketsValidation(t *testing.T) {
	testValidation := func(t *testing.T, transform iceberg.BucketTransform, errorContains string) {
		t.Helper()

		out := transform.Apply(iceberg.Optional[iceberg.Literal]{
			Valid: true,
			Val:   iceberg.Int32Literal(123),
		})
		require.False(t, out.Valid)

		fn := transform.Transformer(iceberg.PrimitiveTypes.String)
		transformed := fn("abc")
		require.False(t, transformed.Valid)

		schema := iceberg.NewSchema(1, iceberg.NestedField{
			ID:   1,
			Name: "id",
			Type: iceberg.PrimitiveTypes.Int64,
		})
		bound, err := iceberg.EqualTo(iceberg.Reference("id"), int64(42)).Bind(schema, true)
		require.NoError(t, err)

		_, err = transform.Project("id_bucket", bound.(iceberg.BoundPredicate))
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, errorContains)
	}

	t.Run("non-positive", func(t *testing.T) {
		testValidation(t, iceberg.BucketTransform{}, "numBuckets > 0")
	})
	t.Run("int32-overflow", func(t *testing.T) {
		testValidation(t, iceberg.BucketTransform{NumBuckets: overflowingInt32TransformParameter(t)}, "numBuckets <=")
	})
}

func overflowingInt32TransformParameter(t *testing.T) int {
	t.Helper()
	if strconv.IntSize < 64 {
		t.Skip("an int cannot exceed math.MaxInt32 on this platform")
	}

	value := uint64(1) << 32

	return int(value)
}

func TestTruncateTransform_WidthValidation(t *testing.T) {
	testValidation := func(t *testing.T, transform iceberg.TruncateTransform, errorContains string) {
		t.Helper()

		out := transform.Apply(iceberg.Optional[iceberg.Literal]{
			Valid: true,
			Val:   iceberg.Int32Literal(123),
		})
		require.False(t, out.Valid)

		fn, err := transform.Transformer(iceberg.PrimitiveTypes.Int32)
		require.Nil(t, fn)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, errorContains)

		schema := iceberg.NewSchema(1, iceberg.NestedField{
			ID:   1,
			Name: "id",
			Type: iceberg.PrimitiveTypes.Int64,
		})
		bound, err := iceberg.EqualTo(iceberg.Reference("id"), int64(42)).Bind(schema, true)
		require.NoError(t, err)

		_, err = transform.Project("id_truncate", bound.(iceberg.BoundPredicate))
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, errorContains)
	}

	t.Run("non-positive", func(t *testing.T) {
		testValidation(t, iceberg.TruncateTransform{}, "width > 0")
	})
	t.Run("int32-overflow", func(t *testing.T) {
		testValidation(t, iceberg.TruncateTransform{Width: overflowingInt32TransformParameter(t)}, "width <=")
	})
}

func TestTruncateTransform_MarshalTextRejectsInvalidWidths(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		_, err := iceberg.TruncateTransform{Width: 0}.MarshalText()
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, "width > 0")
	})
	t.Run("negative", func(t *testing.T) {
		_, err := iceberg.TruncateTransform{Width: -1}.MarshalText()
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, "width > 0")
	})
	t.Run("int32-overflow", func(t *testing.T) {
		_, err := iceberg.TruncateTransform{Width: overflowingInt32TransformParameter(t)}.MarshalText()
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, "width <=")
	})
	t.Run("valid", func(t *testing.T) {
		txt, err := iceberg.TruncateTransform{Width: 16}.MarshalText()
		require.NoError(t, err)
		assert.Equal(t, "truncate[16]", string(txt))
	})
}

func TestBucketTransform_MarshalTextRejectsInvalidBuckets(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		_, err := iceberg.BucketTransform{NumBuckets: 0}.MarshalText()
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, "numBuckets > 0")
	})
	t.Run("negative", func(t *testing.T) {
		_, err := iceberg.BucketTransform{NumBuckets: -1}.MarshalText()
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, "numBuckets > 0")
	})
	t.Run("int32-overflow", func(t *testing.T) {
		_, err := iceberg.BucketTransform{NumBuckets: overflowingInt32TransformParameter(t)}.MarshalText()
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, "numBuckets <=")
	})
	t.Run("valid", func(t *testing.T) {
		txt, err := iceberg.BucketTransform{NumBuckets: 16}.MarshalText()
		require.NoError(t, err)
		assert.Equal(t, "bucket[16]", string(txt))
	})
}

func TestBucketTransformUnsupportedSourceTypeDoesNotPanic(t *testing.T) {
	transform := iceberg.BucketTransform{NumBuckets: 16}
	fn := transform.Transformer(iceberg.PrimitiveTypes.Bool)
	require.NotPanics(t, func() {
		result := fn(true)
		require.False(t, result.Valid)
	})
}

func TestCanTransform(t *testing.T) {
	tests := []struct {
		transform  iceberg.Transform
		allowed    []iceberg.Type
		notAllowed []iceberg.Type
	}{
		{
			transform: iceberg.IdentityTransform{},
			allowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Bool, iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64,
				iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Date,
				iceberg.PrimitiveTypes.Time, iceberg.PrimitiveTypes.Timestamp, iceberg.PrimitiveTypes.TimestampTz,
				iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.UUID,
				iceberg.MustDecimalTypeOf(2, 1), iceberg.MustFixedTypeOf(2),
			},
			notAllowed: []iceberg.Type{
				iceberg.NewStructType(), iceberg.NewListType(0, nil, false), iceberg.NewMapType(0, nil, 0, nil, false),
				iceberg.VariantType{},
				iceberg.GeometryType{},
				iceberg.GeographyType{},
			},
		},
		{
			transform: iceberg.VoidTransform{},
			allowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Bool, iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64,
				iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Date,
				iceberg.PrimitiveTypes.Time, iceberg.PrimitiveTypes.Timestamp, iceberg.PrimitiveTypes.TimestampTz,
				iceberg.PrimitiveTypes.TimestampNs, iceberg.PrimitiveTypes.TimestampTzNs,
				iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.UUID,
				iceberg.MustDecimalTypeOf(2, 1), iceberg.MustFixedTypeOf(2), iceberg.NewStructType(), iceberg.NewListType(0, nil, false), iceberg.NewMapType(0, nil, 0, nil, false),
				iceberg.VariantType{},
				iceberg.GeographyType{},
				iceberg.GeometryType{},
			},
			notAllowed: []iceberg.Type{},
		},
		{
			transform: iceberg.BucketTransform{},
			allowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.Date,
				iceberg.PrimitiveTypes.Time, iceberg.PrimitiveTypes.Timestamp, iceberg.PrimitiveTypes.TimestampTz,
				iceberg.PrimitiveTypes.TimestampNs, iceberg.PrimitiveTypes.TimestampTzNs,
				iceberg.MustDecimalTypeOf(2, 1), iceberg.PrimitiveTypes.String, iceberg.MustFixedTypeOf(2), iceberg.PrimitiveTypes.Binary,
				iceberg.PrimitiveTypes.UUID,
			},
			notAllowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Bool, iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64,
				iceberg.NewStructType(), iceberg.NewListType(0, nil, false), iceberg.NewMapType(0, nil, 0, nil, false),
				iceberg.VariantType{},
				iceberg.GeometryType{},
				iceberg.GeographyType{},
			},
		},
		{
			transform: iceberg.TruncateTransform{},
			allowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.String,
				iceberg.PrimitiveTypes.Binary, iceberg.MustDecimalTypeOf(2, 1),
			},
			notAllowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Bool, iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64,
				iceberg.PrimitiveTypes.Date, iceberg.PrimitiveTypes.Time, iceberg.PrimitiveTypes.Timestamp,
				iceberg.PrimitiveTypes.TimestampTz, iceberg.PrimitiveTypes.UUID, iceberg.MustFixedTypeOf(2),
				iceberg.PrimitiveTypes.TimestampNs, iceberg.PrimitiveTypes.TimestampTzNs,
				iceberg.NewStructType(), iceberg.NewListType(0, nil, false), iceberg.NewMapType(0, nil, 0, nil, false),
				iceberg.VariantType{},
				iceberg.GeometryType{},
				iceberg.GeographyType{},
			},
		},
		{
			transform: iceberg.YearTransform{},
			allowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Date, iceberg.PrimitiveTypes.Timestamp, iceberg.PrimitiveTypes.TimestampTz,
				iceberg.PrimitiveTypes.TimestampNs, iceberg.PrimitiveTypes.TimestampTzNs,
			},
			notAllowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Bool, iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64,
				iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Time,
				iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.UUID,
				iceberg.MustDecimalTypeOf(2, 1), iceberg.MustFixedTypeOf(2), iceberg.NewStructType(), iceberg.NewListType(0, nil, false), iceberg.NewMapType(0, nil, 0, nil, false),
				iceberg.VariantType{},
				iceberg.GeographyType{},
				iceberg.GeometryType{},
			},
		},
		{
			transform: iceberg.MonthTransform{},
			allowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Date, iceberg.PrimitiveTypes.Timestamp, iceberg.PrimitiveTypes.TimestampTz,
				iceberg.PrimitiveTypes.TimestampNs, iceberg.PrimitiveTypes.TimestampTzNs,
			},
			notAllowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Bool, iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64,
				iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Time,
				iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.UUID,
				iceberg.MustDecimalTypeOf(2, 1), iceberg.MustFixedTypeOf(2), iceberg.NewStructType(), iceberg.NewListType(0, nil, false), iceberg.NewMapType(0, nil, 0, nil, false),
				iceberg.VariantType{},
				iceberg.GeographyType{},
				iceberg.GeometryType{},
			},
		},
		{
			transform: iceberg.DayTransform{},
			allowed: []iceberg.Type{
				iceberg.PrimitiveTypes.TimestampNs, iceberg.PrimitiveTypes.TimestampTzNs,
				iceberg.PrimitiveTypes.Date, iceberg.PrimitiveTypes.Timestamp, iceberg.PrimitiveTypes.TimestampTz,
			},
			notAllowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Bool, iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64,
				iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Time,
				iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.UUID,
				iceberg.MustDecimalTypeOf(2, 1), iceberg.MustFixedTypeOf(2), iceberg.NewStructType(), iceberg.NewListType(0, nil, false), iceberg.NewMapType(0, nil, 0, nil, false),
				iceberg.VariantType{},
				iceberg.GeographyType{},
				iceberg.GeometryType{},
			},
		},
		{
			transform: iceberg.HourTransform{},
			allowed: []iceberg.Type{
				iceberg.PrimitiveTypes.TimestampNs, iceberg.PrimitiveTypes.TimestampTzNs,
				iceberg.PrimitiveTypes.Timestamp, iceberg.PrimitiveTypes.TimestampTz,
			},
			notAllowed: []iceberg.Type{
				iceberg.PrimitiveTypes.Bool, iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64,
				iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Time,
				iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.UUID,
				iceberg.PrimitiveTypes.Date, iceberg.MustDecimalTypeOf(2, 1), iceberg.MustFixedTypeOf(2),
				iceberg.NewStructType(), iceberg.NewListType(0, nil, false), iceberg.NewMapType(0, nil, 0, nil, false),
				iceberg.VariantType{},
				iceberg.GeographyType{},
				iceberg.GeometryType{},
			},
		},
	}

	for _, tt := range tests {
		for _, typ := range tt.allowed {
			assert.True(t, tt.transform.CanTransform(typ), "%s: expected CanTransform(%T) to be true", tt.transform.String(), typ)
		}
		for _, typ := range tt.notAllowed {
			assert.False(t, tt.transform.CanTransform(typ), "%s: expected CanTransform(%T) to be false", tt.transform.String(), typ)
		}
	}
}

func TestYearMonthTransformNanoseconds(t *testing.T) {
	type testCase struct {
		name  string
		ts    iceberg.TimestampNano
		year  int32
		month int32
	}

	values := []testCase{
		{
			name:  "post-epoch",
			ts:    iceberg.TimestampNano(time.Date(2024, time.February, 3, 4, 5, 6, 789_000_000, time.UTC).UnixNano()),
			year:  54,
			month: 649,
		},
		{
			name:  "pre-epoch",
			ts:    iceberg.TimestampNano(-1),
			year:  -1,
			month: -1,
		},
	}

	tests := []struct {
		name      string
		transform iceberg.TimeTransform
		expected  func(testCase) int32
	}{
		{name: "year", transform: iceberg.YearTransform{}, expected: func(tc testCase) int32 { return tc.year }},
		{name: "month", transform: iceberg.MonthTransform{}, expected: func(tc testCase) int32 { return tc.month }},
	}

	for _, tt := range tests {
		for _, tc := range values {
			t.Run(tt.name+"/"+tc.name+"/Apply", func(t *testing.T) {
				result := tt.transform.Apply(iceberg.Optional[iceberg.Literal]{
					Valid: true,
					Val:   iceberg.NewLiteral(tc.ts),
				})
				require.True(t, result.Valid)
				assert.Equal(t, iceberg.Int32Literal(tt.expected(tc)), result.Val)
			})

			for _, srcType := range []iceberg.Type{
				iceberg.PrimitiveTypes.TimestampNs,
				iceberg.PrimitiveTypes.TimestampTzNs,
			} {
				t.Run(tt.name+"/"+tc.name+"/Transformer/"+srcType.String(), func(t *testing.T) {
					fn, err := tt.transform.Transformer(srcType)
					require.NoError(t, err)

					result := fn(tc.ts)
					require.True(t, result.Valid)
					assert.Equal(t, tt.expected(tc), result.Val)
				})
			}

			t.Run(tt.name+"/"+tc.name+"/Project", func(t *testing.T) {
				schema := iceberg.NewSchema(1, iceberg.NestedField{
					ID:   1,
					Name: "ts",
					Type: iceberg.PrimitiveTypes.TimestampNs,
				})
				bound, err := iceberg.GreaterThanEqual(
					iceberg.Reference("ts"),
					tc.ts,
				).Bind(schema, true)
				require.NoError(t, err)

				projected, err := tt.transform.Project("ts_part", bound.(iceberg.BoundPredicate))
				require.NoError(t, err)
				assert.True(t, iceberg.GreaterThanEqual(
					iceberg.Reference("ts_part"),
					tt.expected(tc),
				).Equals(projected))
			})
		}
	}
}

func TestBucketTransformTimestampNanoseconds(t *testing.T) {
	transform := iceberg.BucketTransform{NumBuckets: 16}
	specBucket := int32(6)
	values := []struct {
		name       string
		nanos      iceberg.TimestampNano
		micros     iceberg.Timestamp
		wantBucket *int32
	}{
		{name: "post-epoch", nanos: iceberg.TimestampNano(123456789), micros: iceberg.Timestamp(123456)},
		{name: "sub-microsecond", nanos: iceberg.TimestampNano(1), micros: iceberg.Timestamp(0)},
		{name: "pre-epoch", nanos: iceberg.TimestampNano(-1), micros: iceberg.Timestamp(-1)},
		{name: "negative microsecond boundary", nanos: iceberg.TimestampNano(-1000), micros: iceberg.Timestamp(-1)},
		{
			name:       "spec appendix B",
			nanos:      iceberg.TimestampNano(time.Date(2017, 11, 16, 22, 31, 8, 1_001, time.UTC).UnixNano()),
			micros:     iceberg.Timestamp(time.Date(2017, 11, 16, 22, 31, 8, 1_001, time.UTC).UnixMicro()),
			wantBucket: &specBucket,
		},
	}

	for _, srcType := range []iceberg.Type{
		iceberg.PrimitiveTypes.TimestampNs,
		iceberg.PrimitiveTypes.TimestampTzNs,
	} {
		t.Run(srcType.String(), func(t *testing.T) {
			require.True(t, transform.CanTransform(srcType))

			fn := transform.Transformer(srcType)
			for _, tt := range values {
				t.Run(tt.name, func(t *testing.T) {
					applied := transform.Apply(iceberg.Optional[iceberg.Literal]{
						Valid: true,
						Val:   iceberg.NewLiteral(tt.nanos),
					})
					require.True(t, applied.Valid)
					expected := transform.Apply(iceberg.Optional[iceberg.Literal]{
						Valid: true,
						Val:   iceberg.NewLiteral(tt.micros),
					})
					require.True(t, expected.Valid)
					assert.Equal(t, expected.Val, applied.Val)
					if tt.wantBucket != nil {
						assert.Equal(t, iceberg.Int32Literal(*tt.wantBucket), applied.Val)
					}

					var transformed iceberg.Optional[int32]
					require.NotPanics(t, func() {
						transformed = fn(tt.nanos)
					})
					require.True(t, transformed.Valid)
					assert.Equal(t, applied.Val, iceberg.NewLiteral(transformed.Val))

					schema := iceberg.NewSchema(1, iceberg.NestedField{
						ID:   1,
						Name: "ts",
						Type: srcType,
					})
					bound, err := iceberg.EqualTo(iceberg.Reference("ts"), tt.nanos).Bind(schema, true)
					require.NoError(t, err)

					projected, err := transform.Project("ts_bucket", bound.(iceberg.BoundPredicate))
					require.NoError(t, err)
					assert.True(t, iceberg.EqualTo(
						iceberg.Reference("ts_bucket"),
						transformed.Val,
					).Equals(projected))
				})
			}
		})
	}
}

// TestBucketTransformerSpecHashVectors checks BucketTransform.Transformer, the
// hash the partitioned fanout writer uses to place rows, against the test
// values in Appendix B of the Iceberg table spec. Each value is the Go type
// the writer passes for that Iceberg type; the "uuid as bytes" row passes the
// uuid as []byte, which Transformer also accepts. A wrong hash writes rows to
// a bucket that other engines do not look in, so their scans miss the rows
// without an error.
func TestBucketTransformerSpecHashVectors(t *testing.T) {
	// The transform masks the hash's sign bit before the modulo, so with
	// 2^31-1 buckets the bucket compares the low 31 bits of the hash with
	// those of the spec's value.
	transform := iceberg.BucketTransform{NumBuckets: math.MaxInt32}
	bucketOf := func(hash int32) int32 {
		return (hash & math.MaxInt32) % math.MaxInt32
	}

	ts := time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC)
	tsMicro := time.Date(2017, 11, 16, 22, 31, 8, 1_000, time.UTC)
	tsNano := time.Date(2017, 11, 16, 22, 31, 8, 1_001, time.UTC)
	// 2017-11-16T14:31:08-08:00 is the same instant as ts, so the tz rows pass
	// the same values as the non-tz rows; they cover the type-switch arms, not
	// any zone handling.
	pst := time.FixedZone("", -8*60*60)
	tsTz := time.Date(2017, 11, 16, 14, 31, 8, 0, pst)
	tsTzMicro := time.Date(2017, 11, 16, 14, 31, 8, 1_000, pst)
	tsTzNano := time.Date(2017, 11, 16, 14, 31, 8, 1_001, pst)

	specUUID := uuid.MustParse("f79c3e09-677c-4bbd-a479-3f349cb785e7")

	tests := []struct {
		name  string
		typ   iceberg.Type
		value any
		hash  int32
	}{
		{"int", iceberg.PrimitiveTypes.Int32, int32(34), 2017239379},
		{"long", iceberg.PrimitiveTypes.Int64, int64(34), 2017239379},
		// 14.20
		{"decimal", iceberg.MustDecimalTypeOf(9, 2), iceberg.Decimal{Val: decimal128.FromI64(1420), Scale: 2}, -500754589},
		{"date", iceberg.PrimitiveTypes.Date, iceberg.Date(ts.Unix() / (24 * 60 * 60)), -653330422},
		{
			"time", iceberg.PrimitiveTypes.Time,
			iceberg.Time((22*time.Hour + 31*time.Minute + 8*time.Second).Microseconds()), -662762989,
		},
		{"timestamp", iceberg.PrimitiveTypes.Timestamp, iceberg.Timestamp(ts.UnixMicro()), -2047944441},
		{"timestamp with micros", iceberg.PrimitiveTypes.Timestamp, iceberg.Timestamp(tsMicro.UnixMicro()), -1207196810},
		{"timestamptz", iceberg.PrimitiveTypes.TimestampTz, iceberg.Timestamp(tsTz.UnixMicro()), -2047944441},
		{"timestamptz with micros", iceberg.PrimitiveTypes.TimestampTz, iceberg.Timestamp(tsTzMicro.UnixMicro()), -1207196810},
		{"timestamp_ns", iceberg.PrimitiveTypes.TimestampNs, iceberg.TimestampNano(ts.UnixNano()), -2047944441},
		{"timestamp_ns with nanos", iceberg.PrimitiveTypes.TimestampNs, iceberg.TimestampNano(tsNano.UnixNano()), -1207196810},
		{"timestamptz_ns", iceberg.PrimitiveTypes.TimestampTzNs, iceberg.TimestampNano(tsTz.UnixNano()), -2047944441},
		{"timestamptz_ns with nanos", iceberg.PrimitiveTypes.TimestampTzNs, iceberg.TimestampNano(tsTzNano.UnixNano()), -1207196810},
		{"string", iceberg.PrimitiveTypes.String, "iceberg", 1210000089},
		{"uuid", iceberg.PrimitiveTypes.UUID, specUUID, 1488055340},
		{"uuid as bytes", iceberg.PrimitiveTypes.UUID, specUUID[:], 1488055340},
		{"fixed", iceberg.MustFixedTypeOf(4), []byte{0x00, 0x01, 0x02, 0x03}, -188683207},
		{"binary", iceberg.PrimitiveTypes.Binary, []byte{0x00, 0x01, 0x02, 0x03}, -188683207},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.True(t, transform.CanTransform(tt.typ))
			got := transform.Transformer(tt.typ)(tt.value)
			require.True(t, got.Valid)
			assert.Equal(t, bucketOf(tt.hash), got.Val)
		})
	}
}

func TestBucketTransformUnsupportedTypeReturnsInvalidOptional(t *testing.T) {
	transform := iceberg.BucketTransform{NumBuckets: 16}
	fn := transform.Transformer(iceberg.PrimitiveTypes.Bool)

	assert.NotPanics(t, func() {
		result := fn(true)
		assert.False(t, result.Valid)
	})
}

func TestBucketProjectUnsupportedTypeReturnsNoProjection(t *testing.T) {
	transform := iceberg.BucketTransform{NumBuckets: 16}
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:   1,
		Name: "flag",
		Type: iceberg.PrimitiveTypes.Bool,
	})

	t.Run("EqualTo", func(t *testing.T) {
		bound, err := iceberg.EqualTo(iceberg.Reference("flag"), true).Bind(schema, true)
		require.NoError(t, err)

		projected, err := transform.Project("flag_bucket", bound.(iceberg.BoundPredicate))
		require.NoError(t, err)
		assert.Nil(t, projected)
	})

	t.Run("In", func(t *testing.T) {
		bound, err := iceberg.IsIn(iceberg.Reference("flag"), true, false).(iceberg.UnboundPredicate).Bind(schema, true)
		require.NoError(t, err)

		projected, err := transform.Project("flag_bucket", bound.(iceberg.BoundPredicate))
		require.NoError(t, err)
		assert.Nil(t, projected)
	})
}

func TestHourTransformPreEpoch(t *testing.T) {
	const microsecondsPerHour = int64(time.Hour / time.Microsecond)

	tests := []struct {
		name     string
		micros   int64
		expected int32
	}{
		// post-epoch sanity checks
		{"epoch", 0, 0},
		{"1us after epoch", 1, 0},
		{"exactly 1 hour", microsecondsPerHour, 1},
		{"1.5 hours", microsecondsPerHour + microsecondsPerHour/2, 1},

		// pre-epoch: the bug produced 0 for all of these
		{"1us before epoch", -1, -1},
		{"half hour before epoch", -microsecondsPerHour / 2, -1},
		{"exactly 1 hour before epoch", -microsecondsPerHour, -1},
		{"1us more than 1 hour before epoch", -microsecondsPerHour - 1, -2},
		{"exactly 2 hours before epoch", -2 * microsecondsPerHour, -2},
	}

	transform := iceberg.HourTransform{}

	t.Run("Transformer", func(t *testing.T) {
		fn, err := transform.Transformer(iceberg.PrimitiveTypes.Timestamp)
		require.NoError(t, err)

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				result := fn(iceberg.Timestamp(tt.micros))
				require.True(t, result.Valid)
				assert.Equal(t, tt.expected, result.Val)
			})
		}
	})

	t.Run("Apply", func(t *testing.T) {
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				result := transform.Apply(iceberg.Optional[iceberg.Literal]{
					Valid: true,
					Val:   iceberg.TimestampLiteral(tt.micros),
				})
				require.True(t, result.Valid)
				assert.Equal(t, iceberg.Int32Literal(tt.expected), result.Val)
			})
		}
	})
}

func TestDayTransformPreEpoch(t *testing.T) {
	const microsecondsPerDay = int64((time.Hour * 24) / time.Microsecond)

	tests := []struct {
		name     string
		micros   int64
		expected int32
	}{
		// post-epoch sanity checks
		{"epoch", 0, 0},
		{"1us after epoch", 1, 0},
		{"exactly 1 day", microsecondsPerDay, 1},
		{"1.5 days", microsecondsPerDay + microsecondsPerDay/2, 1},

		// pre-epoch: truncated division would produce 0 for these
		{"1us before epoch", -1, -1},
		{"half day before epoch", -microsecondsPerDay / 2, -1},
		{"exactly 1 day before epoch", -microsecondsPerDay, -1},
		{"1us more than 1 day before epoch", -microsecondsPerDay - 1, -2},
		{"exactly 2 days before epoch", -2 * microsecondsPerDay, -2},
	}

	transform := iceberg.DayTransform{}

	t.Run("Transformer", func(t *testing.T) {
		fn, err := transform.Transformer(iceberg.PrimitiveTypes.Timestamp)
		require.NoError(t, err)

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				result := fn(iceberg.Timestamp(tt.micros))
				require.True(t, result.Valid)
				assert.Equal(t, tt.expected, result.Val)
			})
		}
	})

	t.Run("Apply", func(t *testing.T) {
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				result := transform.Apply(iceberg.Optional[iceberg.Literal]{
					Valid: true,
					Val:   iceberg.TimestampLiteral(tt.micros),
				})
				require.True(t, result.Valid)
				assert.Equal(t, iceberg.DateLiteral(tt.expected), result.Val)
			})
		}
	})
}

func TestHourTransformNanoseconds(t *testing.T) {
	const nanosecondsPerHour = int64(time.Hour)

	tests := []struct {
		name     string
		nanos    int64
		expected int32
	}{
		{"epoch", 0, 0},
		{"1ns after epoch", 1, 0},
		{"exactly 1 hour", nanosecondsPerHour, 1},
		{"1.5 hours", nanosecondsPerHour + nanosecondsPerHour/2, 1},
		{"1ns before epoch", -1, -1},
		{"half hour before epoch", -nanosecondsPerHour / 2, -1},
		{"exactly 1 hour before epoch", -nanosecondsPerHour, -1},
		{"1ns more than 1 hour before epoch", -nanosecondsPerHour - 1, -2},
		{"exactly 2 hours before epoch", -2 * nanosecondsPerHour, -2},
	}

	transform := iceberg.HourTransform{}

	for _, srcType := range []iceberg.Type{
		iceberg.PrimitiveTypes.TimestampNs,
		iceberg.PrimitiveTypes.TimestampTzNs,
	} {
		t.Run("Transformer/"+srcType.String(), func(t *testing.T) {
			fn, err := transform.Transformer(srcType)
			require.NoError(t, err)

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					result := fn(iceberg.TimestampNano(tt.nanos))
					require.True(t, result.Valid)
					assert.Equal(t, tt.expected, result.Val)
				})
			}
		})
	}

	t.Run("Apply", func(t *testing.T) {
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				result := transform.Apply(iceberg.Optional[iceberg.Literal]{
					Valid: true,
					Val:   iceberg.TimestampNsLiteral(tt.nanos),
				})
				require.True(t, result.Valid)
				assert.Equal(t, iceberg.Int32Literal(tt.expected), result.Val)
			})
		}
	})
}

func TestDayTransformNanoseconds(t *testing.T) {
	const nanosecondsPerDay = int64(time.Hour * 24)

	tests := []struct {
		name     string
		nanos    int64
		expected int32
	}{
		{"epoch", 0, 0},
		{"1ns after epoch", 1, 0},
		{"exactly 1 day", nanosecondsPerDay, 1},
		{"1.5 days", nanosecondsPerDay + nanosecondsPerDay/2, 1},
		{"1ns before epoch", -1, -1},
		{"half day before epoch", -nanosecondsPerDay / 2, -1},
		{"exactly 1 day before epoch", -nanosecondsPerDay, -1},
		{"1ns more than 1 day before epoch", -nanosecondsPerDay - 1, -2},
		{"exactly 2 days before epoch", -2 * nanosecondsPerDay, -2},
	}

	transform := iceberg.DayTransform{}

	for _, srcType := range []iceberg.Type{
		iceberg.PrimitiveTypes.TimestampNs,
		iceberg.PrimitiveTypes.TimestampTzNs,
	} {
		t.Run("Transformer/"+srcType.String(), func(t *testing.T) {
			fn, err := transform.Transformer(srcType)
			require.NoError(t, err)

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					result := fn(iceberg.TimestampNano(tt.nanos))
					require.True(t, result.Valid)
					assert.Equal(t, tt.expected, result.Val)
				})
			}
		})
	}

	t.Run("Apply", func(t *testing.T) {
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				result := transform.Apply(iceberg.Optional[iceberg.Literal]{
					Valid: true,
					Val:   iceberg.TimestampNsLiteral(tt.nanos),
				})
				require.True(t, result.Valid)
				assert.Equal(t, iceberg.DateLiteral(tt.expected), result.Val)
			})
		}
	})
}

func TestTruncateTransform(t *testing.T) {
	tests := []struct {
		width    int
		value    iceberg.Literal
		expected iceberg.Literal
	}{
		{10, iceberg.Int32Literal(1), iceberg.Int32Literal(0)},
		{10, iceberg.Int32Literal(-1), iceberg.Int32Literal(-10)},
		{10, iceberg.Int32Literal(-10), iceberg.Int32Literal(-10)},
		{10, iceberg.Int32Literal(-11), iceberg.Int32Literal(-20)},
		{1, iceberg.Int32Literal(math.MinInt32), iceberg.Int32Literal(math.MinInt32)},
		{10, iceberg.Int32Literal(math.MinInt32), iceberg.Int32Literal(math.MaxInt32 - 1)},
		{1 << 30, iceberg.Int32Literal((1 << 30) - 1), iceberg.Int32Literal(0)},
		{(1 << 30) + 1, iceberg.Int32Literal((1 << 30) - 1), iceberg.Int32Literal(0)},
		{math.MaxInt32, iceberg.Int32Literal(math.MaxInt32 - 1), iceberg.Int32Literal(0)},
		{math.MaxInt32, iceberg.Int32Literal(math.MaxInt32), iceberg.Int32Literal(math.MaxInt32)},
		{math.MaxInt32, iceberg.Int32Literal(-1), iceberg.Int32Literal(-math.MaxInt32)},
		// The final subtraction retains signed integer wraparound at the minimum value.
		{math.MaxInt32, iceberg.Int32Literal(math.MinInt32), iceberg.Int32Literal(2)},
		{10, iceberg.Int64Literal(1), iceberg.Int64Literal(0)},
		{10, iceberg.Int64Literal(-1), iceberg.Int64Literal(-10)},
		{10, iceberg.Int64Literal(-10), iceberg.Int64Literal(-10)},
		{10, iceberg.Int64Literal(-11), iceberg.Int64Literal(-20)},
		{1, iceberg.Int64Literal(math.MinInt64), iceberg.Int64Literal(math.MinInt64)},
		{10, iceberg.Int64Literal(math.MaxInt64), iceberg.Int64Literal(math.MaxInt64 - 7)},
		{10, iceberg.Int64Literal(math.MinInt64), iceberg.Int64Literal(math.MaxInt64 - 1)},
		{math.MaxInt32, iceberg.Int64Literal(math.MaxInt64), iceberg.Int64Literal(math.MaxInt64 - 1)},
		{50, iceberg.DecimalLiteral{
			Val:   decimal128.FromI64(1065),
			Scale: 2,
		}, iceberg.DecimalLiteral{
			Val:   decimal128.FromI64(1050),
			Scale: 2,
		}},
		{3, iceberg.StringLiteral("abcdef"), iceberg.StringLiteral("abc")},
		{
			3, iceberg.BinaryLiteral([]byte{0x01, 0x02, 0x03, 0x04, 0x05}),
			iceberg.BinaryLiteral([]byte{0x01, 0x02, 0x03}),
		},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("type=%s/width=%d/value=%v", tt.value.Type(), tt.width, tt.value.Any()), func(t *testing.T) {
			transform := iceberg.TruncateTransform{Width: tt.width}
			transformer, err := transform.Transformer(tt.value.Type())
			require.NoError(t, err)
			assert.Equal(t, tt.expected.Any(), transformer(tt.value.Any()))
			assert.Nil(t, transformer(nil))

			result := transform.Apply(iceberg.Optional[iceberg.Literal]{Val: tt.value, Valid: true})
			require.True(t, result.Valid)
			assert.Equal(t, tt.expected, result.Val)
		})
	}
}

func TestTruncateTransformDecimal(t *testing.T) {
	t.Parallel()

	values := []string{
		"0", "1", "-1", "49", "-49", "50", "-50", "51", "-51",
		"9223372036854775808", "-9223372036854775808",
		"18446744073709551616", "-18446744073709551616",
		"99999999999999999999999999999999999999",
		"-99999999999999999999999999999999999999",
	}
	for _, width := range []int{1, 2, 3, 10, 50, 97, math.MaxInt32} {
		transform := iceberg.TruncateTransform{Width: width}
		for _, scale := range []int{0, 2, 9, 38} {
			transformer, err := transform.Transformer(iceberg.MustDecimalTypeOf(38, scale))
			require.NoError(t, err)
			for _, value := range values {
				t.Run(fmt.Sprintf("width=%d/scale=%d/value=%s", width, scale, value), func(t *testing.T) {
					t.Parallel()

					unscaled, ok := new(big.Int).SetString(value, 10)
					require.True(t, ok)
					input := iceberg.Decimal{Val: decimal128.FromBigInt(unscaled), Scale: scale}
					divisor := big.NewInt(int64(width))
					quotient := new(big.Int).Div(unscaled, divisor)
					expected := iceberg.Decimal{
						Val:   decimal128.FromBigInt(quotient.Mul(quotient, divisor)),
						Scale: scale,
					}

					assert.Equal(t, expected, transformer(input))
					result := transform.Apply(iceberg.Optional[iceberg.Literal]{
						Val:   iceberg.DecimalLiteral(input),
						Valid: true,
					})
					require.True(t, result.Valid)
					assert.Equal(t, iceberg.DecimalLiteral(expected), result.Val)
					assert.Equal(t, value, input.Val.BigInt().String())
				})
			}
		}
	}

	t.Run("null", func(t *testing.T) {
		transform := iceberg.TruncateTransform{Width: 50}
		transformer, err := transform.Transformer(iceberg.MustDecimalTypeOf(38, 2))
		require.NoError(t, err)
		assert.Nil(t, transformer(nil))
		assert.False(t, transform.Apply(iceberg.Optional[iceberg.Literal]{Valid: false}).Valid)
	})
}

func TestTruncateTransformProjectNumericBounds(t *testing.T) {
	tests := []struct {
		name      string
		fieldType iceberg.Type
		predicate iceberg.UnboundPredicate
	}{
		{
			name:      "int32 above maximum",
			fieldType: iceberg.PrimitiveTypes.Int32,
			predicate: iceberg.GreaterThan(iceberg.Reference("id"), int32(math.MaxInt32)),
		},
		{
			name:      "int32 below minimum",
			fieldType: iceberg.PrimitiveTypes.Int32,
			predicate: iceberg.LessThan(iceberg.Reference("id"), int32(math.MinInt32)),
		},
		{
			name:      "int64 above maximum",
			fieldType: iceberg.PrimitiveTypes.Int64,
			predicate: iceberg.GreaterThan(iceberg.Reference("id"), int64(math.MaxInt64)),
		},
		{
			name:      "int64 below minimum",
			fieldType: iceberg.PrimitiveTypes.Int64,
			predicate: iceberg.LessThan(iceberg.Reference("id"), int64(math.MinInt64)),
		},
		{
			name:      "int32 lower bound truncates below minimum",
			fieldType: iceberg.PrimitiveTypes.Int32,
			predicate: iceberg.GreaterThanEqual(iceberg.Reference("id"), int32(math.MinInt32+1)),
		},
		{
			name:      "int64 adjusted lower bound truncates below minimum",
			fieldType: iceberg.PrimitiveTypes.Int64,
			predicate: iceberg.GreaterThan(iceberg.Reference("id"), int64(math.MinInt64)),
		},
		{
			name:      "int32 upper bound needs two predicates",
			fieldType: iceberg.PrimitiveTypes.Int32,
			predicate: iceberg.LessThan(iceberg.Reference("id"), int32(0)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: tt.fieldType})
			bound, err := tt.predicate.Bind(schema, true)
			require.NoError(t, err)

			projected, err := (iceberg.TruncateTransform{Width: 10}).Project(
				"id_trunc", bound.(iceberg.BoundPredicate))
			require.NoError(t, err)
			assert.Nil(t, projected)
		})
	}
}

func TestTruncateProjectionAlignedWidth(t *testing.T) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32})
	bound, err := iceberg.LessThan(iceberg.Reference("id"), int32(0)).Bind(schema, true)
	require.NoError(t, err)

	field := iceberg.PartitionField{SourceIDs: []int{1}, Name: "part", Transform: &iceberg.TruncateTransform{Width: 8}}
	projected, err := field.ProjectInclusive(bound.(iceberg.BoundPredicate))
	require.NoError(t, err)
	assert.Equal(t, iceberg.LessThanEqual(iceberg.Reference("part"), int32(-8)), projected)

	field.SourceIDs = []int{2}
	projected, err = field.ProjectInclusive(bound.(iceberg.BoundPredicate))
	require.NoError(t, err)
	assert.Nil(t, projected)
}

func TestTruncateProjectionWrappedMinimum(t *testing.T) {
	id, part := iceberg.Reference("id"), iceberg.Reference("part")
	field := iceberg.PartitionField{SourceIDs: []int{1}, Name: "part", Transform: &iceberg.TruncateTransform{Width: 10}}
	wrapped32 := iceberg.EqualTo(part, int32(math.MaxInt32-1))
	wrapped64 := iceberg.EqualTo(part, int64(math.MaxInt64-1))

	tests := []struct {
		fieldType iceberg.Type
		predicate iceberg.UnboundPredicate
		expected  iceberg.BooleanExpression
	}{
		{iceberg.PrimitiveTypes.Int32, iceberg.LessThan(id, int32(0)), iceberg.NewOr(iceberg.LessThanEqual(part, int32(-10)), wrapped32)},
		{iceberg.PrimitiveTypes.Int32, iceberg.LessThanEqual(id, int32(math.MinInt32)), wrapped32},
		{iceberg.PrimitiveTypes.Int32, iceberg.GreaterThanEqual(id, int32(math.MinInt32)), nil},
		{iceberg.PrimitiveTypes.Int64, iceberg.LessThan(id, int64(0)), iceberg.NewOr(iceberg.LessThanEqual(part, int64(-10)), wrapped64)},
		{iceberg.PrimitiveTypes.Int64, iceberg.LessThanEqual(id, int64(math.MinInt64)), wrapped64},
		{iceberg.PrimitiveTypes.Int64, iceberg.GreaterThanEqual(id, int64(math.MinInt64)), nil},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s/%s", tt.fieldType, tt.predicate), func(t *testing.T) {
			schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: tt.fieldType})
			bound, err := tt.predicate.Bind(schema, true)
			require.NoError(t, err)

			projected, err := field.ProjectInclusive(bound.(iceberg.BoundPredicate))
			require.NoError(t, err)
			assert.Equal(t, tt.expected, projected)
		})
	}
}

type nonNumericBoundLiteralPredicate struct {
	iceberg.BoundLiteralPredicate
}

func (nonNumericBoundLiteralPredicate) Literal() iceberg.Literal {
	return iceberg.BoolLiteral(true)
}

func TestTruncateTransformProjectRejectsNonNumericLiteral(t *testing.T) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:   1,
		Name: "id",
		Type: iceberg.PrimitiveTypes.Int32,
	})
	bound, err := iceberg.EqualTo(iceberg.Reference("id"), int32(1)).Bind(schema, true)
	require.NoError(t, err)

	pred, ok := bound.(iceberg.BoundLiteralPredicate)
	require.True(t, ok)

	_, err = (iceberg.TruncateTransform{Width: 10}).Project(
		"id_trunc", nonNumericBoundLiteralPredicate{BoundLiteralPredicate: pred})
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "expected numeric literal, got boolean")
}

func TestTruncateTransformStringUnicode(t *testing.T) {
	tests := []struct {
		name     string
		width    int
		input    string
		expected string
	}{
		{
			name:     "truncate_unicode_string_width_2",
			width:    2,
			input:    "イロハニホヘト",
			expected: "イロ",
		},
		{
			name:     "truncate_unicode_string_width_3",
			width:    3,
			input:    "イロハニホヘト",
			expected: "イロハ",
		},
		{
			name:     "truncate_multibyte_string_width_1",
			width:    1,
			input:    "测试",
			expected: "测",
		},
		{
			name:     "truncate_mixed_unicode_and_ascii",
			width:    4,
			input:    "测试raul试测",
			expected: "测试ra",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transform := iceberg.TruncateTransform{Width: tt.width}

			fn, err := transform.Transformer(iceberg.PrimitiveTypes.String)
			require.NoError(t, err)

			gotAny := fn(tt.input)
			got, ok := gotAny.(string)
			require.True(t, ok, "Transformer must return string for StringType")
			assert.Equal(t, tt.expected, got, "Transformer truncated value must match Java's code-point semantics")
			assert.True(t, utf8.ValidString(got),
				"Transformer output must be valid UTF-8; got bytes %x for input %q",
				got, tt.input)

			result := transform.Apply(iceberg.Optional[iceberg.Literal]{
				Val: iceberg.StringLiteral(tt.input), Valid: true,
			})
			require.True(t, result.Valid)
			assert.Equal(t, iceberg.StringLiteral(tt.expected), result.Val,
				"Apply on StringLiteral must match Transformer semantics")
			assert.True(t, utf8.ValidString(string(result.Val.(iceberg.StringLiteral))),
				"Apply output must be valid UTF-8")
		})
	}
}

func TestTruncateStringDoesNotSplitUTF8(t *testing.T) {
	transform := iceberg.TruncateTransform{Width: 1}

	out := transform.Apply(iceberg.Optional[iceberg.Literal]{
		Valid: true,
		Val:   iceberg.StringLiteral("éx"),
	})
	require.True(t, out.Valid)
	got := string(out.Val.(iceberg.StringLiteral))
	require.True(t, utf8.ValidString(got), "truncate produced invalid UTF-8: %q", got)
	assert.Equal(t, "é", got)

	fn, err := transform.Transformer(iceberg.PrimitiveTypes.String)
	require.NoError(t, err)
	transformed := fn("éx").(string)
	require.True(t, utf8.ValidString(transformed), "transformer produced invalid UTF-8: %q", transformed)
	assert.Equal(t, "é", transformed)

	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:   1,
		Name: "s",
		Type: iceberg.PrimitiveTypes.String,
	})
	bound, err := iceberg.EqualTo(iceberg.Reference("s"), "éx").Bind(schema, true)
	require.NoError(t, err)

	projected, err := transform.Project("s_trunc", bound.(iceberg.BoundPredicate))
	require.NoError(t, err)
	assert.True(t, iceberg.EqualTo(iceberg.Reference("s_trunc"), "é").Equals(projected))

	binary := transform.Apply(iceberg.Optional[iceberg.Literal]{
		Valid: true,
		Val:   iceberg.BinaryLiteral([]byte("éx")),
	})
	require.True(t, binary.Valid)
	assert.Equal(t, iceberg.BinaryLiteral([]byte{0xc3}), binary.Val)
}
