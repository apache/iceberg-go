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
	"encoding/json"
	"testing"

	iceberg "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloneDefaultValue(t *testing.T) {
	original := map[string]any{
		"binary":  []byte{1, 2},
		"literal": iceberg.BinaryLiteral{3, 4},
		"nested": []any{
			map[string]any{"fixed": iceberg.FixedLiteral{5, 6}},
		},
	}

	cloned := iceberg.CloneDefaultValue(original).(map[string]any)
	cloned["binary"].([]byte)[0] = 9
	cloned["literal"].(iceberg.BinaryLiteral)[0] = 9
	nested, ok := cloned["nested"].([]any)
	require.True(t, ok)
	nestedMap := nested[0].(map[string]any)
	nestedMap["fixed"].(iceberg.FixedLiteral)[0] = 9
	cloned["added"] = true
	nestedMap["added"] = true
	nested[0] = "changed"

	assert.Equal(t, []byte{1, 2}, original["binary"])
	assert.Equal(t, iceberg.BinaryLiteral{3, 4}, original["literal"])
	assert.Equal(t, iceberg.FixedLiteral{5, 6}, original["nested"].([]any)[0].(map[string]any)["fixed"])
	assert.NotContains(t, original, "added")
	assert.NotContains(t, original["nested"].([]any)[0], "added")
}

func TestNewSchemaStoresByteDefaultsAsHex(t *testing.T) {
	tests := []struct {
		name  string
		typ   iceberg.Type
		value any
	}{
		{"binary bytes", iceberg.PrimitiveTypes.Binary, []byte{0x0a, 0xff}},
		{"binary literal", iceberg.PrimitiveTypes.Binary, iceberg.BinaryLiteral{0x0a, 0xff}},
		{"fixed bytes", iceberg.MustFixedTypeOf(2), []byte{0x0a, 0xff}},
		{"fixed literal", iceberg.MustFixedTypeOf(2), iceberg.FixedLiteral{0x0a, 0xff}},
		{"hex string", iceberg.PrimitiveTypes.Binary, "0aff"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "b", Type: tt.typ, InitialDefault: tt.value, WriteDefault: tt.value,
			})

			field := sc.Field(0)
			assert.Equal(t, "0aff", field.InitialDefault)
			assert.Equal(t, "0aff", field.WriteDefault)
		})
	}
}

func TestNewSchemaLeavesOtherDefaultsAlone(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, InitialDefault: "0aff"},
		iceberg.NestedField{ID: 2, Name: "i", Type: iceberg.PrimitiveTypes.Int32, InitialDefault: int32(7)},
		iceberg.NestedField{ID: 3, Name: "n", Type: iceberg.PrimitiveTypes.Binary},
	)

	assert.Equal(t, "0aff", sc.Field(0).InitialDefault)
	assert.Equal(t, int32(7), sc.Field(1).InitialDefault)
	assert.Nil(t, sc.Field(2).InitialDefault)
}

// A schema built in process must equal the same schema read back from
// metadata, where binary and fixed defaults are hex strings.
func TestNewSchemaByteDefaultsSurviveJSONRoundTrip(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "b", Type: iceberg.PrimitiveTypes.Binary, InitialDefault: []byte{1, 2}},
		iceberg.NestedField{ID: 2, Name: "f", Type: iceberg.MustFixedTypeOf(2), WriteDefault: iceberg.FixedLiteral{3, 4}},
	)

	data, err := json.Marshal(sc)
	require.NoError(t, err)

	var decoded iceberg.Schema
	require.NoError(t, json.Unmarshal(data, &decoded))
	assert.True(t, sc.Equals(&decoded), "built: %v, decoded: %v", sc.Fields(), decoded.Fields())
}

func TestNewSchemaByteDefaultIsIsolatedFromCaller(t *testing.T) {
	value := []byte{1, 2}
	sc := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "b", Type: iceberg.PrimitiveTypes.Binary, InitialDefault: value,
	})

	value[0] = 9
	assert.Equal(t, "0102", sc.Field(0).InitialDefault)
}

func TestNewSchemaNormalizesNestedByteDefaultsWithoutModifyingCaller(t *testing.T) {
	inner := iceberg.NewStructType(
		iceberg.NestedField{ID: 5, Name: "payload", Type: iceberg.PrimitiveTypes.Binary, InitialDefault: []byte{1, 2}},
		iceberg.NestedField{ID: 6, Name: "label", Type: iceberg.PrimitiveTypes.String, InitialDefault: "x"},
	)
	list := iceberg.NewListType(4, inner, true)
	mapType := iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, list, true)
	fields := []iceberg.NestedField{
		{ID: 1, Name: "m", Type: mapType},
		{ID: 7, Name: "top", Type: iceberg.PrimitiveTypes.Binary, WriteDefault: []byte{3}},
	}

	sc := iceberg.NewSchema(0, fields...)

	payload, ok := sc.FindFieldByID(5)
	require.True(t, ok)
	assert.Equal(t, "0102", payload.InitialDefault)
	label, ok := sc.FindFieldByID(6)
	require.True(t, ok)
	assert.Equal(t, "x", label.InitialDefault)
	top, ok := sc.FindFieldByID(7)
	require.True(t, ok)
	assert.Equal(t, "03", top.WriteDefault)

	assert.Equal(t, []byte{1, 2}, inner.Field(0).InitialDefault)
	assert.Same(t, list, mapType.ValueType())
	assert.Same(t, inner, list.Element())
	assert.Equal(t, []byte{3}, fields[1].WriteDefault)
}

// Date, time and timestamp defaults are stored as the ISO-8601 strings that
// metadata JSON holds, so a schema built in process equals the same schema
// read back from metadata.
func TestNewSchemaStoresTemporalDefaultsAsStrings(t *testing.T) {
	fields := []iceberg.NestedField{
		{ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.Date, InitialDefault: iceberg.Date(17486)},
		{ID: 2, Name: "t", Type: iceberg.PrimitiveTypes.Time, WriteDefault: iceberg.Time(81068123456)},
		{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, InitialDefault: iceberg.Timestamp(1510871468123456)},
		{ID: 4, Name: "tstz", Type: iceberg.PrimitiveTypes.TimestampTz, InitialDefault: iceberg.Timestamp(1510871468123456)},
		{ID: 5, Name: "ns", Type: iceberg.PrimitiveTypes.TimestampNs, InitialDefault: iceberg.TimestampNano(1510871468123456789)},
		{ID: 6, Name: "nstz", Type: iceberg.PrimitiveTypes.TimestampTzNs, WriteDefault: iceberg.TimestampNano(1510871468123456789)},
	}
	sc := iceberg.NewSchema(0, fields...)

	assert.Equal(t, "2017-11-16", sc.Field(0).InitialDefault)
	assert.Equal(t, "22:31:08.123456", sc.Field(1).WriteDefault)
	assert.Equal(t, "2017-11-16T22:31:08.123456", sc.Field(2).InitialDefault)
	assert.Equal(t, "2017-11-16T22:31:08.123456+00:00", sc.Field(3).InitialDefault)
	assert.Equal(t, "2017-11-16T22:31:08.123456789", sc.Field(4).InitialDefault)
	assert.Equal(t, "2017-11-16T22:31:08.123456789+00:00", sc.Field(5).WriteDefault)
	assert.Equal(t, iceberg.Date(17486), fields[0].InitialDefault, "caller's field must not change")

	data, err := json.Marshal(sc)
	require.NoError(t, err)
	var decoded iceberg.Schema
	require.NoError(t, json.Unmarshal(data, &decoded))
	assert.True(t, sc.Equals(&decoded), "built: %v, decoded: %v", sc.Fields(), decoded.Fields())
}

// A date with no string form that reads back is kept as it is, so writing
// the schema reports it instead of writing a value that cannot be parsed.
func TestNewSchemaKeepsUnrepresentableTemporalDefault(t *testing.T) {
	sc := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.Date, InitialDefault: iceberg.Date(3000000),
	})

	assert.Equal(t, iceberg.Date(3000000), sc.Field(0).InitialDefault)
	_, err := json.Marshal(sc)
	assert.ErrorIs(t, err, iceberg.ErrInvalidArgument)
}

// Per Iceberg spec Appendix D (JSON single-value serialization) and issue 2839,
// string temporal defaults are normalized to one canonical ISO-8601 form: UTC
// with a "+00:00" offset for timestamptz/timestamptz_ns and fixed microsecond
// or nanosecond precision matching temporalDefaultString.
func TestNewSchemaNormalizesStringTemporalDefaults(t *testing.T) {
	tests := []struct {
		name     string
		typ      iceberg.Type
		input    string
		expected string
	}{
		{"timestamptz positive offset", iceberg.PrimitiveTypes.TimestampTz, "2017-11-16T23:31:08.123456+01:00", "2017-11-16T22:31:08.123456+00:00"},
		{"timestamptz Z suffix", iceberg.PrimitiveTypes.TimestampTz, "2017-11-16T22:31:08.123456Z", "2017-11-16T22:31:08.123456+00:00"},
		{"timestamptz negative zero offset", iceberg.PrimitiveTypes.TimestampTz, "2017-11-16T22:31:08.123456-00:00", "2017-11-16T22:31:08.123456+00:00"},
		{"timestamptz negative sub-hour offset and short fraction", iceberg.PrimitiveTypes.TimestampTz, "2017-11-16T17:01:08.1-05:30", "2017-11-16T22:31:08.100000+00:00"},
		{"timestamptz whole seconds", iceberg.PrimitiveTypes.TimestampTz, "2017-11-16T22:31:08+00:00", "2017-11-16T22:31:08.000000+00:00"},
		{"timestamptz offset crosses epoch backwards", iceberg.PrimitiveTypes.TimestampTz, "1970-01-01T00:30:00+01:00", "1969-12-31T23:30:00.000000+00:00"},
		{"timestamptz_ns positive offset", iceberg.PrimitiveTypes.TimestampTzNs, "2017-11-16T23:31:08.123456789+01:00", "2017-11-16T22:31:08.123456789+00:00"},
		{"timestamptz_ns Z suffix short fraction", iceberg.PrimitiveTypes.TimestampTzNs, "2017-11-16T22:31:08.1Z", "2017-11-16T22:31:08.100000000+00:00"},
		{"timestamptz_ns whole seconds", iceberg.PrimitiveTypes.TimestampTzNs, "2017-11-16T22:31:08+00:00", "2017-11-16T22:31:08.000000000+00:00"},
		{"timestamptz_ns min int64 boundary with offset", iceberg.PrimitiveTypes.TimestampTzNs, "1677-09-21T01:12:43.145224192+01:00", "1677-09-21T00:12:43.145224192+00:00"},
		{"timestamp short fraction", iceberg.PrimitiveTypes.Timestamp, "2017-11-16T22:31:08.1", "2017-11-16T22:31:08.100000"},
		{"timestamp whole seconds", iceberg.PrimitiveTypes.Timestamp, "2017-11-16T22:31:08", "2017-11-16T22:31:08.000000"},
		{"timestamp_ns short fraction", iceberg.PrimitiveTypes.TimestampNs, "2017-11-16T22:31:08.1", "2017-11-16T22:31:08.100000000"},
		{"timestamp_ns whole seconds", iceberg.PrimitiveTypes.TimestampNs, "2017-11-16T22:31:08", "2017-11-16T22:31:08.000000000"},
		{"time short fraction", iceberg.PrimitiveTypes.Time, "22:31:08.1", "22:31:08.100000"},
		{"time whole seconds", iceberg.PrimitiveTypes.Time, "22:31:08", "22:31:08.000000"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fields := []iceberg.NestedField{{
				ID: 1, Name: "col", Type: tt.typ,
				InitialDefault: tt.input, WriteDefault: tt.input,
			}}
			sc := iceberg.NewSchema(0, fields...)
			assert.Equal(t, tt.expected, sc.Field(0).InitialDefault)
			assert.Equal(t, tt.expected, sc.Field(0).WriteDefault)
			assert.Equal(t, tt.input, fields[0].InitialDefault, "caller's field must not change")
		})
	}

	// Equivalent timestamptz spellings (typed, +00:00, +01:00, Z) must produce
	// equal schemas, and nested temporal strings normalize without mutating caller types.
	typed := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz,
		InitialDefault: iceberg.Timestamp(1510871468123456),
		WriteDefault:   iceberg.Timestamp(1510871468123456),
	})
	withOffset := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz,
		InitialDefault: "2017-11-16T23:31:08.123456+01:00",
		WriteDefault:   "2017-11-16T22:31:08.123456Z",
	})
	assert.True(t, typed.Equals(withOffset))

	inner := iceberg.NewStructType(iceberg.NestedField{
		ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz,
		InitialDefault: "2017-11-16T23:31:08.123456+01:00",
	})
	nested := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "s", Type: inner})
	nestedField, ok := nested.FindFieldByID(2)
	require.True(t, ok)
	assert.Equal(t, "2017-11-16T22:31:08.123456+00:00", nestedField.InitialDefault)
	assert.Equal(t, "2017-11-16T23:31:08.123456+01:00", inner.Field(0).InitialDefault)

	// Already-canonical string temporal defaults must not trigger defensive copies
	// of nested container types during normalizeDefaults (checked via FieldsRef,
	// since Schema.Field always returns a defensive clone).
	canonicalInner := iceberg.NewStructType(
		iceberg.NestedField{
			ID: 2, Name: "d", Type: iceberg.PrimitiveTypes.Date,
			InitialDefault: "2017-11-16", WriteDefault: "2017-11-16",
		},
		iceberg.NestedField{
			ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz,
			InitialDefault: "2017-11-16T22:31:08.123456+00:00",
			WriteDefault:   "2017-11-16T22:31:08.123456+00:00",
		},
	)
	canonicalSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "s", Type: canonicalInner})
	assert.Same(t, canonicalInner, canonicalSchema.FieldsRef(internal.SchemaRef{})[0].Type)
}

// Per issue 2839 and Iceberg Java's DateTimeUtil (which uses ISO_LOCAL_DATE and
// formats years outside 0000 to 9999 with an explicit sign such as "+10000-01-01"
// or "-0001-01-01"), a string temporal default that StringLiteral.To cannot parse
// or whose UTC instant falls outside 0000 to 9999 is kept as written across
// NewSchema, MarshalJSON, and UnmarshalJSON so existing tables remain writable.
func TestNewSchemaKeepsUnparseableStringTemporalDefault(t *testing.T) {
	tests := []struct {
		name  string
		typ   iceberg.Type
		value string
	}{
		{"java date after 9999", iceberg.PrimitiveTypes.Date, "+10000-01-01"},
		{"java negative year date", iceberg.PrimitiveTypes.Date, "-0001-01-01"},
		{"java timestamptz after 9999", iceberg.PrimitiveTypes.TimestampTz, "+10000-01-01T00:00:00+00:00"},
		{"invalid timestamptz", iceberg.PrimitiveTypes.TimestampTz, "not-a-timestamp"},
		{"timestamptz missing offset", iceberg.PrimitiveTypes.TimestampTz, "2017-11-16T22:31:08"},
		{"timestamp with unexpected offset", iceberg.PrimitiveTypes.Timestamp, "2017-11-16T22:31:08+00:00"},
		{"timestamptz shifts past year 9999", iceberg.PrimitiveTypes.TimestampTz, "9999-12-31T23:30:00-01:00"},
		{"timestamptz shifts before year 0000", iceberg.PrimitiveTypes.TimestampTz, "0000-01-01T00:30:00+01:00"},
		{"timestamptz_ns overflows int64 nanos", iceberg.PrimitiveTypes.TimestampTzNs, "2262-04-11T23:47:16.854775808Z"},
		{"invalid date", iceberg.PrimitiveTypes.Date, "not-a-date"},
		{"invalid time", iceberg.PrimitiveTypes.Time, "25:00:00"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "col", Type: tt.typ,
				InitialDefault: tt.value, WriteDefault: tt.value,
			})
			assert.Equal(t, tt.value, sc.Field(0).InitialDefault)
			assert.Equal(t, tt.value, sc.Field(0).WriteDefault)

			data, err := json.Marshal(sc)
			require.NoError(t, err)

			var raw struct {
				Fields []struct {
					InitialDefault string `json:"initial-default"`
					WriteDefault   string `json:"write-default"`
				} `json:"fields"`
			}
			require.NoError(t, json.Unmarshal(data, &raw))
			require.Len(t, raw.Fields, 1)
			assert.Equal(t, tt.value, raw.Fields[0].InitialDefault)
			assert.Equal(t, tt.value, raw.Fields[0].WriteDefault)

			var decoded iceberg.Schema
			require.NoError(t, json.Unmarshal(data, &decoded))
			assert.Equal(t, tt.value, decoded.Field(0).InitialDefault)
			assert.Equal(t, tt.value, decoded.Field(0).WriteDefault)
			assert.True(t, sc.Equals(&decoded))
		})
	}
}
