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
	"fmt"
	"math"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTypesBasic(t *testing.T) {
	tests := []struct {
		expected string
		typ      iceberg.Type
	}{
		{"boolean", iceberg.PrimitiveTypes.Bool},
		{"int", iceberg.PrimitiveTypes.Int32},
		{"long", iceberg.PrimitiveTypes.Int64},
		{"float", iceberg.PrimitiveTypes.Float32},
		{"double", iceberg.PrimitiveTypes.Float64},
		{"date", iceberg.PrimitiveTypes.Date},
		{"time", iceberg.PrimitiveTypes.Time},
		{"timestamp", iceberg.PrimitiveTypes.Timestamp},
		{"timestamptz", iceberg.PrimitiveTypes.TimestampTz},
		{"timestamp_ns", iceberg.PrimitiveTypes.TimestampNs},
		{"timestamptz_ns", iceberg.PrimitiveTypes.TimestampTzNs},
		{"uuid", iceberg.PrimitiveTypes.UUID},
		{"binary", iceberg.PrimitiveTypes.Binary},
		{"unknown", iceberg.PrimitiveTypes.Unknown},
		{"variant", iceberg.VariantType{}},
		{"fixed[0]", iceberg.MustFixedTypeOf(0)},
		{"fixed[5]", iceberg.MustFixedTypeOf(5)},
		{"decimal(9, 4)", iceberg.MustDecimalTypeOf(9, 4)},
		{"decimal(5, 5)", iceberg.MustDecimalTypeOf(5, 5)},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			data := `{
				"id": 1,
				"name": "test",
				"type": "` + tt.expected + `",
				"required": false
			}`

			var n iceberg.NestedField
			require.NoError(t, json.Unmarshal([]byte(data), &n))
			assert.Truef(t, n.Type.Equals(tt.typ), "expected: %s\ngot: %s", tt.typ, n.Type)

			out, err := json.Marshal(n)
			require.NoError(t, err)
			assert.JSONEq(t, data, string(out))
		})
	}
}

func TestFixedType(t *testing.T) {
	typ := iceberg.MustFixedTypeOf(5)
	assert.Equal(t, 5, typ.Len())
	assert.Equal(t, "fixed[5]", typ.String())
	assert.True(t, typ.Equals(iceberg.MustFixedTypeOf(5)))
	assert.False(t, typ.Equals(iceberg.MustFixedTypeOf(6)))
	assert.Equal(t, "fixed[0]", iceberg.MustFixedTypeOf(0).String())

	t.Run("FixedTypeOf validates length", func(t *testing.T) {
		assertFixedTypeOfPanicsWithInvalidArgument(t, -1)
	})
}

func TestFixedTypeInvalidParse(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{
			name: "malformed suffix",
			data: `{"id": 1, "name": "f", "type": "fixed[0]junk", "required": true}`,
		},
		{
			name: "malformed prefix",
			data: `{"id": 1, "name": "f", "type": "fixedfoo[16]", "required": true}`,
		},
		{
			name: "malformed short prefix",
			data: `{"id": 1, "name": "f", "type": "fixedx[5]", "required": true}`,
		},
		{
			name: "overflow",
			data: `{"id": 1, "name": "f", "type": "fixed[99999999999999999999]", "required": true}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var n iceberg.NestedField
			err := json.Unmarshal([]byte(tt.data), &n)
			assert.ErrorIs(t, err, iceberg.ErrInvalidTypeString)
		})
	}
}

func assertFixedTypeOfPanicsWithInvalidArgument(t *testing.T, length int) {
	t.Helper()

	defer func() {
		r := recover()
		require.NotNil(t, r)
		err, ok := r.(error)
		require.True(t, ok)
		assert.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	}()

	iceberg.MustFixedTypeOf(length)
}

func TestDecimalType(t *testing.T) {
	typ := iceberg.MustDecimalTypeOf(9, 2)
	assert.Equal(t, 9, typ.Precision())
	assert.Equal(t, 2, typ.Scale())
	assert.Equal(t, "decimal(9, 2)", typ.String())
	assert.True(t, typ.Equals(iceberg.MustDecimalTypeOf(9, 2)))
	assert.False(t, typ.Equals(iceberg.MustDecimalTypeOf(9, 3)))

	t.Run("DecimalTypeOf validates precision and scale", func(t *testing.T) {
		assert.PanicsWithError(t, "invalid argument: invalid precision 0: must be greater than 0", func() {
			iceberg.MustDecimalTypeOf(0, 2)
		})
		assert.PanicsWithError(t, "invalid argument: invalid precision 39: must be less than or equal to 38", func() {
			iceberg.MustDecimalTypeOf(39, 0)
		})
		assert.Equal(t, "decimal(10, 10)", iceberg.MustDecimalTypeOf(10, 10).String())
		assert.PanicsWithError(t, "invalid argument: invalid scale -1: must be greater than or equal to 0", func() {
			iceberg.MustDecimalTypeOf(10, -1)
		})
		assert.PanicsWithError(t, "invalid argument: invalid scale 6: must be less than or equal to precision 5", func() {
			iceberg.MustDecimalTypeOf(5, 6)
		})
	})
}

func TestDecimalTypeInvalidParse(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{
			name: "trailing chars",
			data: `{"id": 1, "name": "d", "type": "decimal(10,2)junk", "required": true}`,
		},
		{
			name: "precision zero",
			data: `{"id": 1, "name": "d", "type": "decimal(0,2)", "required": true}`,
		},
		{
			name: "negative scale syntax",
			data: `{"id": 1, "name": "d", "type": "decimal(10,-1)", "required": true}`,
		},
		{
			name: "precision too large",
			data: `{"id": 1, "name": "d", "type": "decimal(39,2)", "required": true}`,
		},
		{
			name: "scale greater than precision",
			data: `{"id": 1, "name": "d", "type": "decimal(5,6)", "required": true}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var n iceberg.NestedField
			err := json.Unmarshal([]byte(tt.data), &n)
			assert.ErrorIs(t, err, iceberg.ErrInvalidTypeString)
		})
	}
}

func TestStructType(t *testing.T) {
	typ := iceberg.NewStructType(
		iceberg.NestedField{ID: 1, Name: "required_field", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "optional_field", Type: iceberg.MustFixedTypeOf(5), Required: false},
		iceberg.NestedField{ID: 3, Name: "required_field", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 4, Name: "optional_field", Type: iceberg.MustDecimalTypeOf(8, 2), Required: false},
			iceberg.NestedField{ID: 5, Name: "required_field", Type: iceberg.PrimitiveTypes.Int64, Required: false},
		), Required: false},
	)

	assert.Len(t, typ.Fields(), 3)
	assert.False(t, typ.Equals(iceberg.NewStructType(iceberg.NestedField{ID: 1, Name: "optional_field", Type: iceberg.PrimitiveTypes.Int32, Required: true})))
	out, err := json.Marshal(typ)
	require.NoError(t, err)

	var actual iceberg.StructType
	require.NoError(t, json.Unmarshal(out, &actual))
	assert.True(t, typ.Equals(actual))
}

func TestStructTypeUnmarshalRequiresFields(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{"missing", `{"type":"struct"}`},
		{"null", `{"type":"struct","fields":null}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			typ := iceberg.NewStructType(
				iceberg.NestedField{ID: 1, Name: "existing", Type: iceberg.PrimitiveTypes.String, Required: true},
			)
			err := json.Unmarshal([]byte(tt.data), &typ)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			assert.ErrorContains(t, err, "fields")
			assert.Equal(t, 1, typ.NumFields())
		})
	}

	var empty iceberg.StructType
	require.NoError(t, json.Unmarshal([]byte(`{"type":"struct","fields":[]}`), &empty))
	assert.NotNil(t, empty.Fields())
	assert.Empty(t, empty.Fields())
}

func TestStructTypeEmptyFieldsJSON(t *testing.T) {
	typ := iceberg.StructType{}
	out, err := json.Marshal(typ)
	require.NoError(t, err)
	assert.JSONEq(t, `{"type":"struct","fields":[]}`, string(out))

	var decoded iceberg.StructType
	require.NoError(t, json.Unmarshal(out, &decoded))
	assert.NotNil(t, decoded.Fields())
	assert.Empty(t, decoded.Fields())
}

func TestNestedTypeValuesRoundTripJSON(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	list := iceberg.NewListType(2, iceberg.PrimitiveTypes.String, true)
	mapType := iceberg.NewMapType(3, iceberg.PrimitiveTypes.String, 4, iceberg.PrimitiveTypes.Int32, false)
	asStruct := schema.AsStruct()

	var s iceberg.StructType
	var l iceberg.ListType
	var m iceberg.MapType
	for _, tc := range []struct {
		value   iceberg.Type
		decoded any
		get     func() iceberg.Type
	}{
		{asStruct, &s, func() iceberg.Type { return s }},
		{list, &l, func() iceberg.Type { return l }},
		{mapType, &m, func() iceberg.Type { return m }},
	} {
		got, err := json.Marshal(tc.value)
		require.NoError(t, err)
		viaPtr, err := json.Marshal(&tc.value)
		require.NoError(t, err)
		assert.JSONEq(t, string(got), string(viaPtr))
		require.NoError(t, json.Unmarshal(got, tc.decoded))
		assert.True(t, tc.value.Equals(tc.get()))
	}

	// Values held in a typed map are not addressable; they must still encode.
	got, err := json.Marshal(map[string]iceberg.StructType{"s": asStruct})
	require.NoError(t, err)
	assert.Contains(t, string(got), `"fields"`)
}

func TestNestedStructUnmarshalRequiresFields(t *testing.T) {
	for _, nested := range []string{
		`{"type":"struct"}`,
		`{"type":"struct","fields":null}`,
	} {
		var schema iceberg.Schema
		data := `{"type":"struct","fields":[{"id":1,"name":"nested","required":false,"type":` + nested + `}]}`
		err := json.Unmarshal([]byte(data), &schema)
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	}
}

func TestListType(t *testing.T) {
	typ := iceberg.NewListType(1, iceberg.NewStructType(
		iceberg.NestedField{ID: 2, Name: "required_field", Type: iceberg.MustDecimalTypeOf(8, 2), Required: true},
		iceberg.NestedField{ID: 3, Name: "optional_field", Type: iceberg.PrimitiveTypes.Int64, Required: false},
	), false)

	assert.IsType(t, iceberg.StructType{}, typ.ElementField().Type)
	assert.Len(t, typ.ElementField().Type.(iceberg.NestedType).Fields(), 2)
	assert.Equal(t, 1, typ.ElementField().ID)
	assert.False(t, typ.Equals(iceberg.NewListType(1, iceberg.NewStructType(
		iceberg.NestedField{ID: 2, Name: "required_field", Type: iceberg.MustDecimalTypeOf(8, 2), Required: true},
	), true)))

	out, err := json.Marshal(typ)
	require.NoError(t, err)

	var actual iceberg.ListType
	require.NoError(t, json.Unmarshal(out, &actual))
	assert.True(t, typ.Equals(actual))
}

func TestListTypeUnmarshalRequiresElement(t *testing.T) {
	var typ iceberg.ListType
	err := json.Unmarshal([]byte(`{"element-id": 1, "element-required": false}`), &typ)
	require.Error(t, err)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'element' key")
}

func TestMapType(t *testing.T) {
	typ := iceberg.NewMapType(1, iceberg.PrimitiveTypes.Float64, 2, iceberg.PrimitiveTypes.UUID, false)

	assert.IsType(t, iceberg.PrimitiveTypes.Float64, typ.KeyField().Type)
	assert.Equal(t, 1, typ.KeyField().ID)
	assert.IsType(t, iceberg.PrimitiveTypes.UUID, typ.ValueField().Type)
	assert.Equal(t, 2, typ.ValueField().ID)
	assert.False(t, typ.Equals(iceberg.NewMapType(1, iceberg.PrimitiveTypes.Int64, 2, iceberg.PrimitiveTypes.UUID, false)))
	assert.False(t, typ.Equals(iceberg.NewMapType(1, iceberg.PrimitiveTypes.Float64, 2, iceberg.PrimitiveTypes.String, true)))

	out, err := json.Marshal(typ)
	require.NoError(t, err)

	var actual iceberg.MapType
	require.NoError(t, json.Unmarshal(out, &actual))
	assert.True(t, typ.Equals(actual))
}

func TestMapTypeUnmarshalRequiresKey(t *testing.T) {
	var typ iceberg.MapType
	err := json.Unmarshal([]byte(`{"key-id": 1, "value-id": 2, "value": "string"}`), &typ)
	require.Error(t, err)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'key' key")
}

func TestMapTypeUnmarshalRequiresValue(t *testing.T) {
	var typ iceberg.MapType
	err := json.Unmarshal([]byte(`{"key-id": 1, "key": "string", "value-id": 2}`), &typ)
	require.Error(t, err)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'value' key")
}

// nestedTypeWireFixture nests every composite type inside the others, with
// required and optional children, docs and defaults on nested fields.
func nestedTypeWireFixture() iceberg.StructType {
	return iceberg.NewStructType(
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "tags", Doc: "labels", Type: iceberg.NewListType(3, iceberg.PrimitiveTypes.String, false)},
		iceberg.NestedField{ID: 4, Name: "attrs", Required: true, Type: iceberg.NewMapType(5, iceberg.PrimitiveTypes.String, 6, iceberg.NewStructType(
			iceberg.NestedField{ID: 7, Name: "score", Type: iceberg.PrimitiveTypes.Float64, Required: true},
			iceberg.NestedField{ID: 8, Name: "note", Type: iceberg.PrimitiveTypes.String, InitialDefault: "n/a", WriteDefault: "none"},
		), true)},
		iceberg.NestedField{ID: 9, Name: "points", Type: iceberg.NewListType(10, iceberg.NewStructType(
			iceberg.NestedField{ID: 11, Name: "x", Type: iceberg.PrimitiveTypes.Float32, Required: true},
			iceberg.NestedField{ID: 12, Name: "y", Type: iceberg.PrimitiveTypes.Float32, Required: true},
		), true)},
		iceberg.NestedField{ID: 13, Name: "flags", Type: iceberg.NewMapType(14, iceberg.PrimitiveTypes.Int32, 15, iceberg.NewListType(16, iceberg.PrimitiveTypes.Bool, false), false)},
		iceberg.NestedField{ID: 17, Name: "active", Type: iceberg.PrimitiveTypes.Bool, InitialDefault: true},
	)
}

const nestedTypeWireJSON = `{"type":"struct","fields":[` +
	`{"type":"long","id":1,"name":"id","required":true},` +
	`{"type":{"type":"list","element-id":3,"element-required":false,"element":"string"},` +
	`"id":2,"name":"tags","required":false,"doc":"labels"},` +
	`{"type":{"type":"map","key-id":5,"value-id":6,"value-required":true,"key":"string",` +
	`"value":{"type":"struct","fields":[` +
	`{"type":"double","id":7,"name":"score","required":true},` +
	`{"type":"string","id":8,"name":"note","required":false,"initial-default":"n/a","write-default":"none"}]}},` +
	`"id":4,"name":"attrs","required":true},` +
	`{"type":{"type":"list","element-id":10,"element-required":true,` +
	`"element":{"type":"struct","fields":[` +
	`{"type":"float","id":11,"name":"x","required":true},` +
	`{"type":"float","id":12,"name":"y","required":true}]}},` +
	`"id":9,"name":"points","required":false},` +
	`{"type":{"type":"map","key-id":14,"value-id":15,"value-required":false,"key":"int",` +
	`"value":{"type":"list","element-id":16,"element-required":false,"element":"boolean"}},` +
	`"id":13,"name":"flags","required":false},` +
	`{"type":"boolean","id":17,"name":"active","required":false,"initial-default":true}]}`

// TestNestedTypeJSONWireFormat pins the exact bytes, key order included, that
// nested types encode to, and that decoding them rebuilds an equal type.
func TestNestedTypeJSONWireFormat(t *testing.T) {
	typ := nestedTypeWireFixture()

	out, err := json.Marshal(typ)
	require.NoError(t, err)
	assert.Equal(t, nestedTypeWireJSON, string(out))

	var decoded iceberg.StructType
	require.NoError(t, json.Unmarshal([]byte(nestedTypeWireJSON), &decoded))
	assert.True(t, typ.Equals(decoded), "decoded: %s", &decoded)

	again, err := json.Marshal(&decoded)
	require.NoError(t, err)
	assert.Equal(t, nestedTypeWireJSON, string(again))

	t.Run("in schema", func(t *testing.T) {
		sc := iceberg.NewSchema(0, typ.Fields()...)
		out, err := json.Marshal(sc)
		require.NoError(t, err)

		var decoded iceberg.Schema
		require.NoError(t, json.Unmarshal(out, &decoded))
		assert.True(t, sc.Equals(&decoded))
	})
}

// TestStructTypeUnmarshalIntoPopulatedTypeRejectsMissingFields keeps the
// existing value when required struct fields are absent.
func TestStructTypeUnmarshalIntoPopulatedTypeRejectsMissingFields(t *testing.T) {
	typ := iceberg.NewStructType(
		iceberg.NestedField{ID: 1, Name: "stale", Type: iceberg.PrimitiveTypes.String},
	)
	original := typ
	err := json.Unmarshal([]byte(`{"type":"struct"}`), &typ)
	require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.Equal(t, original, typ)
}

func TestStructTypeUnmarshalErrorLeavesTypeUnchanged(t *testing.T) {
	kept := func() iceberg.StructType {
		return iceberg.NewStructType(
			iceberg.NestedField{ID: 1, Name: "kept", Type: iceberg.PrimitiveTypes.String},
		)
	}
	typ := kept()

	err := json.Unmarshal([]byte(`{"type":"struct","fields":[`+
		`{"id":2,"name":"replaced","type":"int","required":true},`+
		`{"id":3,"name":"bad","required":false}]}`), &typ)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.Equal(t, kept(), typ)
}

func TestNewStructTypeCopiesFields(t *testing.T) {
	fields := []iceberg.NestedField{
		{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
	}
	st := iceberg.NewStructType(fields...)

	fields[0].Name = "changed"

	assert.Equal(t, "a", st.Field(0).Name)
}

func TestStructTypeFieldsReturnsCopy(t *testing.T) {
	st := iceberg.NewStructType(
		iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.String},
	)

	got := st.Fields()
	got[0].Name = "changed"
	got[1].Type = iceberg.PrimitiveTypes.Bool

	assert.Equal(t, "a", st.Field(0).Name)
	assert.Equal(t, iceberg.PrimitiveTypes.String, st.Field(1).Type)
}

func TestStructTypeFieldAccessors(t *testing.T) {
	st := iceberg.NewStructType(
		iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.String},
	)

	require.Equal(t, 2, st.NumFields())
	assert.Equal(t, "a", st.Field(0).Name)
	assert.Equal(t, 2, st.Field(1).ID)
	assert.Equal(t, []iceberg.NestedField{
		{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
		{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.String},
	}, st.Fields())
	assert.Zero(t, iceberg.NewStructType().NumFields())
	assert.Panics(t, func() { st.Field(2) })
}

var NonParameterizedTypes = []iceberg.Type{
	iceberg.PrimitiveTypes.Bool,
	iceberg.PrimitiveTypes.Int32,
	iceberg.PrimitiveTypes.Int64,
	iceberg.PrimitiveTypes.Float32,
	iceberg.PrimitiveTypes.Float64,
	iceberg.PrimitiveTypes.Date,
	iceberg.PrimitiveTypes.Time,
	iceberg.PrimitiveTypes.Timestamp,
	iceberg.PrimitiveTypes.TimestampTz,
	iceberg.PrimitiveTypes.TimestampNs,
	iceberg.PrimitiveTypes.TimestampTzNs,
	iceberg.PrimitiveTypes.String,
	iceberg.PrimitiveTypes.Binary,
	iceberg.PrimitiveTypes.UUID,
	iceberg.PrimitiveTypes.Unknown,
	iceberg.VariantType{},
}

func TestNonParameterizedTypeEquality(t *testing.T) {
	for i, in := range NonParameterizedTypes {
		for j, check := range NonParameterizedTypes {
			if i == j {
				assert.Truef(t, in.Equals(check), "expected %s == %s", in, check)
			} else {
				assert.Falsef(t, in.Equals(check), "expected %s != %s", in, check)
			}
		}
	}
}

func TestTypeStrings(t *testing.T) {
	tests := []struct {
		typ iceberg.Type
		str string
	}{
		{iceberg.PrimitiveTypes.Bool, "boolean"},
		{iceberg.PrimitiveTypes.Int32, "int"},
		{iceberg.PrimitiveTypes.Int64, "long"},
		{iceberg.PrimitiveTypes.Float32, "float"},
		{iceberg.PrimitiveTypes.Float64, "double"},
		{iceberg.PrimitiveTypes.Date, "date"},
		{iceberg.PrimitiveTypes.Time, "time"},
		{iceberg.PrimitiveTypes.Timestamp, "timestamp"},
		{iceberg.PrimitiveTypes.TimestampTz, "timestamptz"},
		{iceberg.PrimitiveTypes.TimestampNs, "timestamp_ns"},
		{iceberg.PrimitiveTypes.TimestampTzNs, "timestamptz_ns"},
		{iceberg.PrimitiveTypes.String, "string"},
		{iceberg.PrimitiveTypes.UUID, "uuid"},
		{iceberg.PrimitiveTypes.Binary, "binary"},
		{iceberg.PrimitiveTypes.Unknown, "unknown"},
		{iceberg.VariantType{}, "variant"},
		{iceberg.MustFixedTypeOf(22), "fixed[22]"},
		{iceberg.MustDecimalTypeOf(19, 18), "decimal(19, 18)"},
		{iceberg.NewStructType(
			iceberg.NestedField{ID: 1, Name: "required_field", Type: iceberg.PrimitiveTypes.String, Required: true, Doc: "this is a doc"},
			iceberg.NestedField{ID: 2, Name: "optional_field", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		), "struct<1: required_field: required string (this is a doc), 2: optional_field: required int>"},
		{iceberg.NewListType(22, iceberg.PrimitiveTypes.String, false), "list<string>"},
		{
			iceberg.NewMapType(19, iceberg.PrimitiveTypes.String, 25, iceberg.PrimitiveTypes.Float64, false),
			"map<string, double>",
		},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.str, tt.typ.String())
	}
}

func TestUnknownRequiredJSON(t *testing.T) {
	tests := []struct {
		name    string
		field   string
		invalid bool
	}{
		{
			name:    "required field",
			field:   `{"id":1,"name":"value","required":true,"type":"unknown"}`,
			invalid: true,
		},
		{
			name:    "nested required field",
			field:   `{"id":1,"name":"parent","required":false,"type":{"type":"struct","fields":[{"id":2,"name":"value","required":true,"type":"unknown"}]}}`,
			invalid: true,
		},
		{
			name:    "required list element",
			field:   `{"id":1,"name":"items","required":false,"type":{"type":"list","element-id":2,"element":"unknown","element-required":true}}`,
			invalid: true,
		},
		{
			name:    "unknown map key",
			field:   `{"id":1,"name":"items","required":false,"type":{"type":"map","key-id":2,"key":"unknown","value-id":3,"value":"string","value-required":false}}`,
			invalid: true,
		},
		{
			name:    "required map value",
			field:   `{"id":1,"name":"items","required":false,"type":{"type":"map","key-id":2,"key":"string","value-id":3,"value":"unknown","value-required":true}}`,
			invalid: true,
		},
		{
			name:  "optional field",
			field: `{"id":1,"name":"value","required":false,"type":"unknown","initial-default":null,"write-default":null}`,
		},
		{
			name:  "optional list element",
			field: `{"id":1,"name":"items","required":true,"type":{"type":"list","element-id":2,"element":"unknown","element-required":false}}`,
		},
		{
			name:  "optional map value",
			field: `{"id":1,"name":"items","required":true,"type":{"type":"map","key-id":2,"key":"string","value-id":3,"value":"unknown","value-required":false}}`,
		},
		{
			name:  "required known type",
			field: `{"id":1,"name":"value","required":true,"type":"string"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var field iceberg.NestedField
			err := json.Unmarshal([]byte(tt.field), &field)
			if tt.invalid {
				require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
				assert.ErrorContains(t, err, "must be optional")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestUnknownDefaultsJSON(t *testing.T) {
	tests := []struct {
		name  string
		field string
		want  string
	}{
		{
			name:  "initial default",
			field: `{"id":1,"name":"value","required":false,"type":"unknown","initial-default":false}`,
			want:  "must have null initial-default",
		},
		{
			name:  "write default",
			field: `{"id":1,"name":"value","required":false,"type":"unknown","write-default":0}`,
			want:  "must have null write-default",
		},
		{
			name:  "nested default",
			field: `{"id":1,"name":"parent","required":false,"type":{"type":"struct","fields":[{"id":2,"name":"value","required":false,"type":"unknown","initial-default":{}}]}}`,
			want:  "must have null initial-default",
		},
		{
			name:  "null defaults",
			field: `{"id":1,"name":"value","required":false,"type":"unknown","initial-default":null,"write-default":null}`,
		},
		{
			name:  "known type default",
			field: `{"id":1,"name":"value","required":false,"type":"string","initial-default":"hello","write-default":"world"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var field iceberg.NestedField
			err := json.Unmarshal([]byte(tt.field), &field)
			if tt.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
				assert.ErrorContains(t, err, tt.want)
			}
		})
	}
}

func TestUnknownTypeInNestedStructs(t *testing.T) {
	// Test UnknownType in all nested positions: top-level, struct fields, list elements, and map values
	listType := iceberg.NewListType(4, iceberg.UnknownType{}, false)

	standaloneMapType := iceberg.NewMapType(12, iceberg.StringType{}, 13, iceberg.UnknownType{}, false)

	schema := iceberg.NewSchema(
		1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
		iceberg.NestedField{ID: 2, Name: "top", Type: iceberg.UnknownType{}, Required: false},
		iceberg.NestedField{ID: 3, Name: "arr", Type: listType, Required: false},
		iceberg.NestedField{ID: 5, Name: "struct", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 6, Name: "inner_op", Type: iceberg.UnknownType{}, Required: false},
			iceberg.NestedField{ID: 7, Name: "inner_map", Type: iceberg.NewMapType(8, iceberg.StringType{}, 9, iceberg.UnknownType{}, false), Required: false},
			iceberg.NestedField{ID: 10, Name: "struct_arr", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 11, Name: "deep", Type: iceberg.UnknownType{}, Required: false},
			), Required: false},
		), Required: true},
		iceberg.NestedField{ID: 14, Name: "standalone_map", Type: standaloneMapType, Required: false},
	)

	out, err := json.Marshal(schema)
	require.NoError(t, err)

	var actual iceberg.Schema
	require.NoError(t, json.Unmarshal(out, &actual))

	// Test top-level UnknownType field
	topField, found := actual.FindFieldByName("top")
	require.True(t, found)
	assert.IsType(t, iceberg.UnknownType{}, topField.Type)
	assert.False(t, topField.Required)

	// Test UnknownType in list element
	arrField, found := actual.FindFieldByName("arr")
	require.True(t, found)
	arrType, ok := arrField.Type.(iceberg.ListType)
	require.True(t, ok)
	assert.IsType(t, iceberg.UnknownType{}, arrType.Element())
	assert.False(t, arrType.ElementRequired())

	// Test list type JSON serialization
	listOut, err := json.Marshal(listType)
	require.NoError(t, err)
	var actualListType iceberg.ListType
	require.NoError(t, json.Unmarshal(listOut, &actualListType))
	assert.True(t, listType.Equals(actualListType))
	assert.IsType(t, iceberg.UnknownType{}, actualListType.Element())

	// Test UnknownType in nested struct
	structField, found := actual.FindFieldByName("struct")
	require.True(t, found)
	structType, ok := structField.Type.(iceberg.StructType)
	require.True(t, ok)

	var innerOp iceberg.NestedField
	for _, f := range structType.Fields() {
		if f.ID == 6 {
			innerOp = f

			break
		}
	}
	require.Equal(t, 6, innerOp.ID)
	assert.IsType(t, iceberg.UnknownType{}, innerOp.Type)
	assert.False(t, innerOp.Required)

	// Test UnknownType as map value within struct
	var innerMap iceberg.NestedField
	for _, f := range structType.Fields() {
		if f.ID == 7 {
			innerMap = f

			break
		}
	}
	require.Equal(t, 7, innerMap.ID)
	nestedMapType, ok := innerMap.Type.(iceberg.MapType)
	require.True(t, ok)
	assert.IsType(t, iceberg.UnknownType{}, nestedMapType.ValueType())
	assert.False(t, nestedMapType.ValueRequired())

	// Test deep nesting: UnknownType in struct within struct
	var structArr iceberg.NestedField
	for _, f := range structType.Fields() {
		if f.ID == 10 {
			structArr = f

			break
		}
	}
	require.Equal(t, 10, structArr.ID)
	nestedStruct, ok := structArr.Type.(iceberg.StructType)
	require.True(t, ok)
	var deep iceberg.NestedField
	for _, f := range nestedStruct.Fields() {
		if f.ID == 11 {
			deep = f

			break
		}
	}
	require.Equal(t, 11, deep.ID)
	assert.IsType(t, iceberg.UnknownType{}, deep.Type)
	assert.False(t, deep.Required)

	// Test standalone map with UnknownType value
	mapField, found := actual.FindFieldByName("standalone_map")
	require.True(t, found)
	actualMapType, ok := mapField.Type.(iceberg.MapType)
	require.True(t, ok)
	assert.IsType(t, iceberg.UnknownType{}, actualMapType.ValueType())
	assert.False(t, actualMapType.ValueRequired())

	// Test map type JSON serialization
	mapOut, err := json.Marshal(standaloneMapType)
	require.NoError(t, err)
	var actualMapType2 iceberg.MapType
	require.NoError(t, json.Unmarshal(mapOut, &actualMapType2))
	assert.True(t, standaloneMapType.Equals(actualMapType2))
	assert.IsType(t, iceberg.UnknownType{}, actualMapType2.ValueType())
}

func TestUnknownTypeEquality(t *testing.T) {
	unknown1 := iceberg.UnknownType{}
	unknown2 := iceberg.UnknownType{}

	assert.True(t, unknown1.Equals(unknown2))
	assert.True(t, unknown2.Equals(unknown1))
	assert.Equal(t, "unknown", unknown1.String())
	assert.Equal(t, "unknown", unknown2.String())
}

func TestVariantTypeEquality(t *testing.T) {
	v1 := iceberg.VariantType{}
	v2 := iceberg.VariantType{}

	assert.True(t, v1.Equals(v2))
	assert.True(t, v2.Equals(v1))
	assert.False(t, v1.Equals(iceberg.BinaryType{}))
	assert.False(t, v1.Equals(iceberg.UnknownType{}))
}

func TestVariantTypeJSONRoundTrip(t *testing.T) {
	field := iceberg.NestedField{ID: 1, Name: "payload", Type: iceberg.VariantType{}, Required: false}
	data, err := json.Marshal(field)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"type":"variant"`)

	var out iceberg.NestedField
	require.NoError(t, json.Unmarshal(data, &out))
	assert.True(t, out.Type.Equals(iceberg.VariantType{}))
}

func TestVariantInSchema(t *testing.T) {
	sc := iceberg.NewSchema(
		0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.VariantType{}, Required: false},
	)
	data, err := json.Marshal(sc)
	require.NoError(t, err)

	var out iceberg.Schema
	require.NoError(t, json.Unmarshal(data, &out))
	assert.True(t, out.Field(1).Type.Equals(iceberg.VariantType{}))
}

func TestVariantInNestedTypes(t *testing.T) {
	sc := iceberg.NewSchema(
		0,
		iceberg.NestedField{ID: 1, Name: "events", Type: iceberg.NewListType(2, iceberg.VariantType{}, false)},
		iceberg.NestedField{ID: 3, Name: "metadata", Type: iceberg.NewMapType(4, iceberg.PrimitiveTypes.String, 5, iceberg.VariantType{}, false)},
	)

	data, err := json.Marshal(sc)
	require.NoError(t, err)

	var out iceberg.Schema
	require.NoError(t, json.Unmarshal(data, &out))

	listField := out.Field(0)
	listType, ok := listField.Type.(iceberg.ListType)
	require.True(t, ok)
	assert.True(t, listType.Element().Equals(iceberg.VariantType{}))

	mapField := out.Field(1)
	mapType, ok := mapField.Type.(iceberg.MapType)
	require.True(t, ok)
	assert.True(t, mapType.ValueType().Equals(iceberg.VariantType{}))
}

func TestVariantInStructField(t *testing.T) {
	sc := iceberg.NewSchema(
		0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "nested", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "name", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: 4, Name: "payload", Type: iceberg.VariantType{}},
		)},
	)

	data, err := json.Marshal(sc)
	require.NoError(t, err)

	var out iceberg.Schema
	require.NoError(t, json.Unmarshal(data, &out))

	nested, ok := out.Field(1).Type.(iceberg.StructType)
	require.True(t, ok)
	assert.True(t, nested.Field(0).Type.Equals(iceberg.PrimitiveTypes.String))
	assert.True(t, nested.Field(1).Type.Equals(iceberg.VariantType{}))
}

func TestNestedFieldUnmarshalMissingID(t *testing.T) {
	// "id" key is absent — json.Unmarshal should error instead of silently leaving the ID zero
	data := []byte(`{"name":"col","type":"string","required":false}`)

	var f iceberg.NestedField
	err := json.Unmarshal(data, &f)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'id'")
}

func TestNestedFieldUnmarshalWrongIDKey(t *testing.T) {
	// "field_id" instead of "id" — json.Unmarshal should error instead of silently ignore
	data := []byte(`{"field_id":1,"name":"col","type":"string","required":false}`)

	var f iceberg.NestedField
	err := json.Unmarshal(data, &f)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'id'")
}

func TestNestedFieldUnmarshalMissingName(t *testing.T) {
	// "name" key is absent — json.Unmarshal should error instead of silently leave as ""
	data := []byte(`{"id":1,"type":"string","required":false}`)

	var f iceberg.NestedField
	err := json.Unmarshal(data, &f)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'name'")
}

func TestNestedFieldUnmarshalMissingRequired(t *testing.T) {
	data := []byte(`{"id":1,"name":"col","type":"string"}`)

	var f iceberg.NestedField
	err := json.Unmarshal(data, &f)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'required'")
}

func TestNestedFieldUnmarshalMissingRequiredPreservesState(t *testing.T) {
	field := iceberg.NestedField{
		ID:             7,
		Name:           "old",
		Type:           iceberg.PrimitiveTypes.Int32,
		Required:       true,
		Doc:            "old doc",
		InitialDefault: "old initial default",
		WriteDefault:   "old write default",
	}
	original := field

	err := json.Unmarshal([]byte(`{"id":1,"name":"new","type":"string"}`), &field)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.Equal(t, original, field)
}

func TestListTypeUnmarshalMissingElementRequired(t *testing.T) {
	data := []byte(`{"type":"list","element-id":1,"element":"string"}`)

	var list iceberg.ListType
	err := json.Unmarshal(data, &list)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'element-required'")
}

func TestMapTypeUnmarshalMissingValueRequired(t *testing.T) {
	data := []byte(`{"type":"map","key-id":1,"key":"string","value-id":2,"value":"string"}`)

	var m iceberg.MapType
	err := json.Unmarshal(data, &m)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'value-required'")
}

func TestNestedFieldUnmarshalZeroIDIsValid(t *testing.T) {
	// id:0 is a valid field ID — should NOT be treated as a missing key
	data := []byte(`{"id":0,"name":"col","type":"string","required":false}`)

	var f iceberg.NestedField
	err := json.Unmarshal(data, &f)
	assert.NoError(t, err)
	assert.Equal(t, 0, f.ID)
	assert.Equal(t, "col", f.Name)
}

func TestNestedFieldUnmarshalMissingType(t *testing.T) {
	// "type" key is absent — json.Unmarshal should return ErrInvalidSchema
	// instead of leaving field.Type nil, which would panic in MarshalJSON.
	data := []byte(`{"id":1,"name":"col","required":false}`)

	var f iceberg.NestedField
	err := json.Unmarshal(data, &f)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'type'")
}

func TestNestedFieldUnmarshalWrongTypeKey(t *testing.T) {
	// "field_type" instead of "type" — same nil-type outcome, same error.
	data := []byte(`{"id":1,"name":"col","field_type":"long","required":false}`)

	var f iceberg.NestedField
	err := json.Unmarshal(data, &f)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "missing required 'type'")
}

func TestNestedFieldMarshalBinaryDefaultsAsHex(t *testing.T) {
	tests := []struct {
		name     string
		field    iceberg.NestedField
		expected string
	}{
		{
			name: "binary",
			field: iceberg.NestedField{
				ID: 1, Name: "data", Type: iceberg.PrimitiveTypes.Binary,
				InitialDefault: []byte{0, 1, 2, 0xff},
				WriteDefault:   iceberg.BinaryLiteral{0xde, 0xad},
			},
			expected: `{"id":1,"name":"data","required":false,"initial-default":"000102ff","write-default":"dead","type":"binary"}`,
		},
		{
			name: "fixed",
			field: iceberg.NestedField{
				ID: 2, Name: "fixed", Type: iceberg.MustFixedTypeOf(3),
				InitialDefault: iceberg.FixedLiteral{1, 2, 3},
			},
			expected: `{"id":2,"name":"fixed","required":false,"initial-default":"010203","type":"fixed[3]"}`,
		},
		{
			name: "empty binary",
			field: iceberg.NestedField{
				ID: 3, Name: "empty", Type: iceberg.PrimitiveTypes.Binary,
				InitialDefault: []byte{},
			},
			expected: `{"id":3,"name":"empty","required":false,"initial-default":"","type":"binary"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual, err := json.Marshal(tt.field)
			require.NoError(t, err)
			assert.JSONEq(t, tt.expected, string(actual))
		})
	}
}

// A decimal default must be written as its string form, as the spec's JSON
// single-value serialization and Java's SingleValueParser require. Decimal
// has no JSON encoding of its own, so it used to be written as
// {"Val":{},"Scale":2}, which loses the value.
func TestNestedFieldMarshalDecimalDefaultsAsString(t *testing.T) {
	typ := iceberg.MustDecimalTypeOf(9, 2)
	lit, err := iceberg.NewLiteral("14.20").To(typ)
	require.NoError(t, err)
	negative, err := iceberg.NewLiteral("-0.05").To(typ)
	require.NoError(t, err)

	field := iceberg.NestedField{
		ID: 1, Name: "price", Type: typ,
		// AddColumn stores a default literal's Any(), which is an iceberg.Decimal.
		InitialDefault: lit.Any(),
		WriteDefault:   negative.Any(),
	}

	actual, err := json.Marshal(field)
	require.NoError(t, err)
	assert.JSONEq(t,
		`{"id":1,"name":"price","required":false,"initial-default":"14.20","write-default":"-0.05","type":"decimal(9, 2)"}`,
		string(actual))

	var decoded iceberg.NestedField
	require.NoError(t, json.Unmarshal(actual, &decoded))
	assert.Equal(t, "14.20", decoded.InitialDefault)
	assert.Equal(t, "-0.05", decoded.WriteDefault)
}

// Date, time and timestamp defaults must be written as ISO-8601 strings, the
// spec's JSON single-value serialization. Java's SingleValueParser rejects a
// number for these types, so a table with such a default could not be loaded.
func TestNestedFieldMarshalTemporalDefaultsAsISOStrings(t *testing.T) {
	tests := []struct {
		typ      iceberg.Type
		input    string
		expected string
	}{
		{iceberg.PrimitiveTypes.Date, "2017-11-16", "2017-11-16"},
		{iceberg.PrimitiveTypes.Date, "1969-12-31", "1969-12-31"},
		{iceberg.PrimitiveTypes.Time, "22:31:08.123456", "22:31:08.123456"},
		{iceberg.PrimitiveTypes.Timestamp, "2017-11-16T22:31:08.123456", "2017-11-16T22:31:08.123456"},
		{iceberg.PrimitiveTypes.TimestampTz, "2017-11-16T22:31:08.123456+00:00", "2017-11-16T22:31:08.123456+00:00"},
		{iceberg.PrimitiveTypes.TimestampNs, "2017-11-16T22:31:08.123456789", "2017-11-16T22:31:08.123456789"},
		{iceberg.PrimitiveTypes.TimestampTzNs, "2017-11-16T22:31:08.123456789+00:00", "2017-11-16T22:31:08.123456789+00:00"},
	}

	for _, tt := range tests {
		t.Run(tt.typ.String()+"/"+tt.input, func(t *testing.T) {
			lit, err := iceberg.NewLiteral(tt.input).To(tt.typ)
			require.NoError(t, err)

			field := iceberg.NestedField{
				ID: 1, Name: "col", Type: tt.typ,
				// AddColumn stores a default literal's Any(), such as an iceberg.Date.
				InitialDefault: lit.Any(),
				WriteDefault:   lit.Any(),
			}

			actual, err := json.Marshal(field)
			require.NoError(t, err)

			var raw struct {
				InitialDefault any `json:"initial-default"`
				WriteDefault   any `json:"write-default"`
			}
			require.NoError(t, json.Unmarshal(actual, &raw))
			assert.Equal(t, tt.expected, raw.InitialDefault)
			assert.Equal(t, tt.expected, raw.WriteDefault)

			// The written string must parse back to the same value.
			back, err := iceberg.NewLiteral(tt.expected).To(tt.typ)
			require.NoError(t, err)
			assert.Equal(t, lit.Any(), back.Any())
		})
	}
}

// A numeric temporal default written by older iceberg-go versions still loads,
// exactly, as the spec's string form, and is written back as that string.
func TestNestedFieldRewritesLegacyNumericTemporalDefault(t *testing.T) {
	tests := []struct {
		typ      string
		value    string
		expected string
	}{
		{"date", "17486", "2017-11-16"},
		{"date", "-1", "1969-12-31"},
		{"time", "81068123456", "22:31:08.123456"},
		{"timestamp", "1510871468123456", "2017-11-16T22:31:08.123456"},
		{"timestamptz", "1510871468123456", "2017-11-16T22:31:08.123456+00:00"},
		// Beyond float64's 53-bit mantissa, so it must not decode through float64.
		{"timestamp_ns", "1510871468123456789", "2017-11-16T22:31:08.123456789"},
		{"timestamptz_ns", "1510871468123456789", "2017-11-16T22:31:08.123456789+00:00"},
	}

	for _, tt := range tests {
		t.Run(tt.typ+"/"+tt.value, func(t *testing.T) {
			var field iceberg.NestedField
			require.NoError(t, json.Unmarshal([]byte(`{"id":1,"name":"col","type":"`+tt.typ+
				`","required":false,"initial-default":`+tt.value+`,"write-default":`+tt.value+`}`), &field))
			assert.Equal(t, tt.expected, field.InitialDefault)
			assert.Equal(t, tt.expected, field.WriteDefault)

			actual, err := json.Marshal(field)
			require.NoError(t, err)
			assert.JSONEq(t, `{"id":1,"name":"col","type":"`+tt.typ+`","required":false,`+
				`"initial-default":"`+tt.expected+`","write-default":"`+tt.expected+`"}`, string(actual))
		})
	}
}

// A legacy numeric default with no string form that reads back still loads,
// as an int64, but writing it fails rather than writing a value that cannot
// be parsed.
func TestNestedFieldKeepsUnrepresentableLegacyTemporalDefault(t *testing.T) {
	var field iceberg.NestedField
	require.NoError(t, json.Unmarshal(
		[]byte(`{"id":1,"name":"day","type":"date","required":false,"initial-default":3000000}`), &field))
	assert.Equal(t, int64(3000000), field.InitialDefault)

	_, err := json.Marshal(field)
	assert.ErrorIs(t, err, iceberg.ErrInvalidArgument)
}

// Per Iceberg spec Appendix D (JSON single-value serialization) and issue 2839,
// string temporal defaults read from metadata JSON normalize to the same
// canonical ISO-8601 form (UTC "+00:00" for timestamptz/timestamptz_ns and
// fixed precision) that NewSchema stores, so equivalent schemas compare equal
// and rewrite into the spec's "+00:00" form.
func TestNestedFieldNormalizesStringTemporalDefaults(t *testing.T) {
	tests := []struct {
		typ      string
		input    string
		expected string
	}{
		{"timestamptz", "2017-11-16T23:31:08.123456+01:00", "2017-11-16T22:31:08.123456+00:00"},
		{"timestamptz", "2017-11-16T22:31:08.123456Z", "2017-11-16T22:31:08.123456+00:00"},
		{"timestamptz", "2017-11-16T22:31:08+00:00", "2017-11-16T22:31:08.000000+00:00"},
		{"timestamptz_ns", "2017-11-16T23:31:08.123456789+01:00", "2017-11-16T22:31:08.123456789+00:00"},
		{"timestamptz_ns", "2017-11-16T22:31:08.1Z", "2017-11-16T22:31:08.100000000+00:00"},
		{"timestamp", "2017-11-16T22:31:08.1", "2017-11-16T22:31:08.100000"},
		{"timestamp_ns", "2017-11-16T22:31:08.1", "2017-11-16T22:31:08.100000000"},
		{"time", "22:31:08.1", "22:31:08.100000"},
		{"date", "2017-11-16", "2017-11-16"},
	}

	for _, tt := range tests {
		t.Run(tt.typ+"/"+tt.input, func(t *testing.T) {
			var field iceberg.NestedField
			require.NoError(t, json.Unmarshal([]byte(`{"id":1,"name":"col","type":"`+tt.typ+
				`","required":false,"initial-default":"`+tt.input+`","write-default":"`+tt.input+`"}`), &field))
			assert.Equal(t, tt.expected, field.InitialDefault)
			assert.Equal(t, tt.expected, field.WriteDefault)

			actual, err := json.Marshal(field)
			require.NoError(t, err)
			assert.JSONEq(t, `{"id":1,"name":"col","type":"`+tt.typ+`","required":false,`+
				`"initial-default":"`+tt.expected+`","write-default":"`+tt.expected+`"}`, string(actual))
		})
	}

	// Schemas loaded from different offset spellings of the same instant must
	// compare equal to each other and to a schema built in process.
	var fromOffset, fromZ iceberg.Schema
	require.NoError(t, json.Unmarshal([]byte(`{"type":"struct","schema-id":0,"fields":[`+
		`{"id":1,"name":"ts","type":"timestamptz","required":false,`+
		`"initial-default":"2017-11-16T23:31:08.123456+01:00","write-default":"2017-11-16T23:31:08.123456+01:00"}]}`), &fromOffset))
	require.NoError(t, json.Unmarshal([]byte(`{"type":"struct","schema-id":0,"fields":[`+
		`{"id":1,"name":"ts","type":"timestamptz","required":false,`+
		`"initial-default":"2017-11-16T22:31:08.123456Z","write-default":"2017-11-16T22:31:08.123456Z"}]}`), &fromZ))
	inProcess := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz,
		InitialDefault: iceberg.Timestamp(1510871468123456),
		WriteDefault:   iceberg.Timestamp(1510871468123456),
	})
	assert.True(t, fromOffset.Equals(&fromZ))
	assert.True(t, fromOffset.Equals(inProcess))

	// A standalone NestedField marshaled directly without NewSchema also
	// writes the canonical "+00:00" form required by the spec.
	standalone := iceberg.NestedField{
		ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz,
		InitialDefault: "2017-11-16T23:31:08.123456+01:00",
	}
	actual, err := json.Marshal(standalone)
	require.NoError(t, err)
	assert.JSONEq(t, `{"id":1,"name":"ts","type":"timestamptz","required":false,`+
		`"initial-default":"2017-11-16T22:31:08.123456+00:00"}`, string(actual))
}

// Per issue 2839 and Iceberg Java's DateTimeUtil (which formats years outside
// 0000 to 9999 with a sign, such as "+10000-01-01" or "-0001-01-01"), a string
// temporal default that StringLiteral.To cannot parse or whose UTC instant
// falls outside 0000 to 9999 is kept as written across UnmarshalJSON and
// MarshalJSON so tables with such defaults still commit.
func TestNestedFieldKeepsUnparseableStringTemporalDefault(t *testing.T) {
	tests := []struct {
		name  string
		typ   string
		value string
	}{
		{"java date after 9999", "date", "+10000-01-01"},
		{"java negative year date", "date", "-0001-01-01"},
		{"java timestamptz after 9999", "timestamptz", "+10000-01-01T00:00:00+00:00"},
		{"offset shifts past year 9999", "timestamptz", "9999-12-31T23:30:00-01:00"},
		{"offset shifts before year 0000", "timestamptz", "0000-01-01T00:30:00+01:00"},
		{"timestamptz_ns overflows int64 nanos", "timestamptz_ns", "2262-04-11T23:47:16.854775808Z"},
		{"invalid string", "timestamptz", "not-a-timestamp"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, key := range []string{"initial-default", "write-default"} {
				input := `{"id":1,"name":"col","type":"` + tt.typ +
					`","required":false,"` + key + `":"` + tt.value + `"}`
				var field iceberg.NestedField
				require.NoError(t, json.Unmarshal([]byte(input), &field), key)
				if key == "initial-default" {
					assert.Equal(t, tt.value, field.InitialDefault, key)
				} else {
					assert.Equal(t, tt.value, field.WriteDefault, key)
				}

				actual, err := json.Marshal(field)
				require.NoError(t, err, key)
				assert.JSONEq(t, input, string(actual), key)
			}
		})
	}
}

// Per issue 2839 and StringLiteral.To, normalizing string temporal defaults
// inherits StringLiteral.To's fractional-second handling:
//   - timestamp, timestamptz, timestamp_ns, and timestamptz_ns accept extra
//     fractional digits via time.Parse and truncate them to the type's
//     precision (the one case where normalization changes the text's value
//     rather than only its spelling).
//   - time rejects more than 6 fractional digits via arrow.Time64FromString,
//     so those strings are kept as written.
func TestTemporalStringDefaultExtraFractionalDigits(t *testing.T) {
	tests := []struct {
		name        string
		typ         iceberg.Type
		input       string
		expected    string
		keptWritten bool
	}{
		{
			name:     "timestamptz truncates 9 fractional digits to micros",
			typ:      iceberg.PrimitiveTypes.TimestampTz,
			input:    "2017-11-16T22:31:08.123456789+00:00",
			expected: "2017-11-16T22:31:08.123456+00:00",
		},
		{
			name:     "timestamptz with offset truncates 9 fractional digits to UTC micros",
			typ:      iceberg.PrimitiveTypes.TimestampTz,
			input:    "2017-11-16T23:31:08.123456789+01:00",
			expected: "2017-11-16T22:31:08.123456+00:00",
		},
		{
			name:     "timestamp truncates 7 fractional digits without rounding",
			typ:      iceberg.PrimitiveTypes.Timestamp,
			input:    "2017-11-16T22:31:08.9999999",
			expected: "2017-11-16T22:31:08.999999",
		},
		{
			name:     "timestamp_ns truncates 10 fractional digits without rounding",
			typ:      iceberg.PrimitiveTypes.TimestampNs,
			input:    "2017-11-16T22:31:08.9999999999",
			expected: "2017-11-16T22:31:08.999999999",
		},
		{
			name:     "timestamptz_ns truncates 10 fractional digits to nanos",
			typ:      iceberg.PrimitiveTypes.TimestampTzNs,
			input:    "2017-11-16T22:31:08.1234567899+00:00",
			expected: "2017-11-16T22:31:08.123456789+00:00",
		},
		{
			name:        "time with 7 fractional digits is rejected by StringLiteral.To and kept as written",
			typ:         iceberg.PrimitiveTypes.Time,
			input:       "22:31:08.1234567",
			expected:    "22:31:08.1234567",
			keptWritten: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.keptWritten {
				_, err := iceberg.StringLiteral(tt.input).To(tt.typ)
				assert.ErrorIs(t, err, iceberg.ErrBadCast)
			} else {
				gotLit, err := iceberg.StringLiteral(tt.input).To(tt.typ)
				require.NoError(t, err)
				wantLit, err := iceberg.StringLiteral(tt.expected).To(tt.typ)
				require.NoError(t, err)
				assert.True(t, gotLit.Equals(wantLit))
			}

			sc := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "col", Type: tt.typ,
				InitialDefault: tt.input, WriteDefault: tt.input,
			})
			assert.Equal(t, tt.expected, sc.Field(0).InitialDefault)
			assert.Equal(t, tt.expected, sc.Field(0).WriteDefault)

			rawJSON := `{"id":1,"name":"col","type":"` + tt.typ.String() +
				`","required":false,"initial-default":"` + tt.input +
				`","write-default":"` + tt.input + `"}`
			expectedJSON := `{"id":1,"name":"col","type":"` + tt.typ.String() +
				`","required":false,"initial-default":"` + tt.expected +
				`","write-default":"` + tt.expected + `"}`

			var decoded iceberg.NestedField
			require.NoError(t, json.Unmarshal([]byte(rawJSON), &decoded))
			assert.Equal(t, tt.expected, decoded.InitialDefault)
			assert.Equal(t, tt.expected, decoded.WriteDefault)

			marshaled, err := json.Marshal(decoded)
			require.NoError(t, err)
			assert.JSONEq(t, expectedJSON, string(marshaled))

			standalone, err := json.Marshal(iceberg.NestedField{
				ID: 1, Name: "col", Type: tt.typ,
				InitialDefault: tt.input, WriteDefault: tt.input,
			})
			require.NoError(t, err)
			assert.JSONEq(t, expectedJSON, string(standalone))
		})
	}
}

func TestNestedFieldRejectsNonIntegerLegacyTemporalDefault(t *testing.T) {
	var field iceberg.NestedField
	err := json.Unmarshal(
		[]byte(`{"id":1,"name":"day","type":"date","required":false,"initial-default":1.5}`), &field)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
}

// Go formats years after 9999 without the sign that Java writes, such as
// "10183-09-21" for "+10183-09-21", and negative years in a form that
// StringLiteral.To cannot parse, so such a default cannot be written as a
// string that reads back. Writing it fails instead.
func TestNestedFieldRejectsUnrepresentableTemporalDefault(t *testing.T) {
	tests := []struct {
		name  string
		typ   iceberg.Type
		value any
	}{
		{"date after 9999", iceberg.PrimitiveTypes.Date, iceberg.Date(3000000)},
		{"date before 0000", iceberg.PrimitiveTypes.Date, iceberg.Date(-800000)},
		{"timestamp after 9999", iceberg.PrimitiveTypes.Timestamp, iceberg.Timestamp(253402300800000000)},
		{"timestamptz before 0000", iceberg.PrimitiveTypes.TimestampTz, iceberg.Timestamp(-62198755200000000)},
		{"negative time", iceberg.PrimitiveTypes.Time, iceberg.Time(-1)},
		{"time of 24:00", iceberg.PrimitiveTypes.Time, iceberg.Time(86400000000)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := json.Marshal(iceberg.NestedField{ID: 1, Name: "col", Type: tt.typ, InitialDefault: tt.value})
			assert.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			_, err = json.Marshal(iceberg.NestedField{ID: 1, Name: "col", Type: tt.typ, WriteDefault: tt.value})
			assert.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		})
	}

	// The first and last days that can be written read back.
	for _, day := range []string{"0000-01-01", "9999-12-31"} {
		lit, err := iceberg.NewLiteral(day).To(iceberg.PrimitiveTypes.Date)
		require.NoError(t, err)
		data, err := json.Marshal(iceberg.NestedField{
			ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Date, InitialDefault: lit.Any(),
		})
		require.NoError(t, err)
		assert.Contains(t, string(data), `"initial-default":"`+day+`"`)
	}
}

func TestTypeIFaceMarshalJSONNilType(t *testing.T) {
	// A NestedField with a nil Type must not panic during JSON marshalling.
	// Prior to this fix, typeIFace.MarshalJSON called t.Type.Type() on a nil
	// interface, causing an unrecovered panic.
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "col", Type: nil})
	_, err := json.Marshal(schema)
	require.Error(t, err)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
}

func TestPropUInt(t *testing.T) {
	props := iceberg.Properties{
		"n":       "42",
		"neg":     "-7",
		"garbage": "not-a-number",
		"maxuint": "18446744073709551615",
	}

	assert.Equal(t, uint(42), iceberg.PropUInt(props, "n", 0))
	assert.Equal(t, uint(99), iceberg.PropUInt(props, "neg", 99),
		"negative string must fall back, not wrap to a huge positive")
	assert.Equal(t, uint(77), iceberg.PropUInt(props, "garbage", 77), "falls back on parse error")
	assert.Equal(t, uint(5), iceberg.PropUInt(props, "missing", 5), "falls back on missing key")
	assert.Equal(t, uint64(math.MaxUint64), props.GetUInt64("maxuint", 0),
		"GetUInt64 must preserve the full uint64 range")
}

func TestGetInt64(t *testing.T) {
	props := iceberg.Properties{
		"n":        "42",
		"maxint64": "9223372036854775807",
		"neg":      "-7",
		"garbage":  "not-a-number",
	}

	assert.Equal(t, int64(42), props.GetInt64("n", 0))
	assert.Equal(t, int64(math.MaxInt64), props.GetInt64("maxint64", 0),
		"must preserve full int64 MaxInt64 value")
	assert.Equal(t, int64(-7), props.GetInt64("neg", 0))
	assert.Equal(t, int64(99), props.GetInt64("garbage", 99), "falls back on parse error")
	assert.Equal(t, int64(5), props.GetInt64("missing", 5), "falls back on missing key")

	// Verify the default itself survives round-trip without truncation on 32-bit.
	def := int64(math.MaxInt64)
	assert.Equal(t, def, props.GetInt64("missing", def),
		"default int64(math.MaxInt64) must not be truncated")
}

func TestGetBool(t *testing.T) {
	props := iceberg.Properties{
		"true":       "true",
		"false":      "false",
		"upperTrue":  "TRUE",
		"one":        "1",
		"zero":       "0",
		"yes":        "yes",
		"empty":      "",
		"whitespace": " true ",
	}

	assert.True(t, props.GetBool("true", false), "true must parse as true")
	assert.False(t, props.GetBool("false", true), "false must parse as false")
	assert.True(t, props.GetBool("upperTrue", false), "TRUE must parse as true")
	assert.True(t, props.GetBool("one", false), "1 must parse as true")
	assert.False(t, props.GetBool("zero", true), "0 must parse as false")

	assert.True(t, props.GetBool("yes", true), "unparseable value must return true default")
	assert.False(t, props.GetBool("yes", false), "unparseable value must return false default")
	assert.True(t, props.GetBool("empty", true), "empty string must return true default")
	assert.False(t, props.GetBool("empty", false), "empty string must return false default")
	assert.True(t, props.GetBool("whitespace", true), "whitespace-padded value must return true default")
	assert.False(t, props.GetBool("whitespace", false), "whitespace-padded value must return false default")

	assert.True(t, props.GetBool("missing", true), "missing key must return true default")
	assert.False(t, props.GetBool("missing", false), "missing key must return false default")

	var nilProps iceberg.Properties
	assert.True(t, nilProps.GetBool("missing", true), "nil properties must return true default")
	assert.False(t, nilProps.GetBool("missing", false), "nil properties must return false default")
}

func TestGetInt(t *testing.T) {
	props := iceberg.Properties{
		"pos":       "42",
		"zero":      "0",
		"neg":       "-7",
		"garbage":   "not-a-number",
		"float":     "1.5",
		"empty":     "",
		"overflow":  "9223372036854775808",
		"underflow": "-9223372036854775809",
	}

	assert.Equal(t, 42, props.GetInt("pos", -1))
	assert.Equal(t, 0, props.GetInt("zero", 99), "zero must parse as 0 rather than falling back")
	assert.Equal(t, -7, props.GetInt("neg", 99))
	assert.Equal(t, 99, props.GetInt("garbage", 99), "falls back on parse error")
	assert.Equal(t, 99, props.GetInt("float", 99), "falls back on float value")
	assert.Equal(t, 99, props.GetInt("empty", 99), "falls back on empty string")
	assert.Equal(t, 99, props.GetInt("overflow", 99), "falls back on value above math.MaxInt64")
	assert.Equal(t, 99, props.GetInt("underflow", 99), "falls back on value below math.MinInt64")
	assert.Equal(t, 5, props.GetInt("missing", 5), "falls back on missing key")

	var nilProps iceberg.Properties
	assert.Equal(t, 5, nilProps.GetInt("missing", 5), "nil properties must fall back to default")
}

func TestGeospatialDefaultsJSON(t *testing.T) {
	t.Run("nested geometry", func(t *testing.T) {
		const input = `{"type":"struct","fields":[
			{"id":1,"name":"event","required":false,"type":{"type":"struct","fields":[
				{"id":2,"name":"location","required":false,"type":"geometry","initial-default":"POINT (30 10)"}
			]}}
		]}`
		var schema iceberg.Schema
		err := json.Unmarshal([]byte(input), &schema)
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		require.ErrorContains(t, err, "location")
		require.ErrorContains(t, err, "initial-default")
	})

	geom, err := iceberg.GeometryTypeOf("srid:4326")
	require.NoError(t, err)
	geog, err := iceberg.GeographyTypeOf("OGC:CRS84", "karney")
	require.NoError(t, err)

	for _, typ := range []iceberg.Type{iceberg.GeometryType{}, iceberg.GeographyType{}, &geom, &geog} {
		t.Run(typ.String(), func(t *testing.T) {
			const point = "POINT (30 10)"
			for _, key := range []string{"initial-default", "write-default"} {
				input := fmt.Sprintf(`{"id":1,"name":"location","type":%q,"required":false,"%s":%q}`, typ, key, point)
				var decoded iceberg.NestedField
				err := json.Unmarshal([]byte(input), &decoded)
				require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
				require.ErrorContains(t, err, key)

				field := iceberg.NestedField{ID: 1, Name: "location", Type: typ}
				if key == "initial-default" {
					field.InitialDefault = point
				} else {
					field.WriteDefault = point
				}
				_, err = json.Marshal(field)
				require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
				require.ErrorContains(t, err, key)
			}

			input := fmt.Sprintf(`{"id":1,"name":"location","type":%q,"required":true,"initial-default":null,"write-default":null}`, typ)
			var field iceberg.NestedField
			require.NoError(t, json.Unmarshal([]byte(input), &field))
			data, err := json.Marshal(field)
			require.NoError(t, err)
			assert.JSONEq(t, fmt.Sprintf(`{"id":1,"name":"location","type":%q,"required":true}`, typ), string(data))
		})
	}
}

func TestGeometryType(t *testing.T) {
	t.Run("default CRS", func(t *testing.T) {
		geom := iceberg.GeometryType{}
		assert.Equal(t, "OGC:CRS84", geom.CRS())
		assert.Equal(t, "geometry", geom.String())
		assert.True(t, geom.Equals(iceberg.GeometryType{}))
	})

	t.Run("default CRS explicit", func(t *testing.T) {
		geom, err := iceberg.GeometryTypeOf("OGC:CRS84")
		require.NoError(t, err)
		assert.True(t, geom.Equals(iceberg.GeometryType{}))
	})

	t.Run("custom CRS", func(t *testing.T) {
		geom, err := iceberg.GeometryTypeOf("srid:3857")
		require.NoError(t, err)
		assert.Equal(t, "srid:3857", geom.CRS())
		assert.Equal(t, "geometry(srid:3857)", geom.String())
	})

	t.Run("CRS normalization", func(t *testing.T) {
		geom1, err := iceberg.GeometryTypeOf("OGC:CRS84")
		require.NoError(t, err)
		geom2 := iceberg.GeometryType{}
		assert.True(t, geom1.Equals(geom2))
		assert.Equal(t, "geometry", geom1.String())
	})

	t.Run("empty CRS error", func(t *testing.T) {
		_, err := iceberg.GeometryTypeOf("")
		assert.ErrorContains(t, err, "invalid CRS: (empty string)")
	})

	t.Run("whitespace default CRS", func(t *testing.T) {
		geom, err := iceberg.GeometryTypeOf("    OGC:CRS84    ")
		assert.NoError(t, err)
		assert.Equal(t, "OGC:CRS84", geom.CRS())
		assert.Equal(t, "geometry", geom.String())
	})

	t.Run("whitespace custom CRS", func(t *testing.T) {
		geom, err := iceberg.GeometryTypeOf("    srid:3857    ")
		assert.NoError(t, err)
		assert.Equal(t, "srid:3857", geom.CRS())
		assert.Equal(t, "geometry(srid:3857)", geom.String())
	})

	t.Run("JSON parsing - default", func(t *testing.T) {
		data := `{"id": 1, "name": "location", "type": "geometry", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geom, ok := n.Type.(iceberg.GeometryType)
		require.True(t, ok)
		assert.Equal(t, "OGC:CRS84", geom.CRS())

		out, err := json.Marshal(n)
		require.NoError(t, err)
		assert.JSONEq(t, data, string(out))
	})

	t.Run("JSON parsing - custom CRS", func(t *testing.T) {
		data := `{"id": 1, "name": "location", "type": "geometry(srid:4326)", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geom, ok := n.Type.(iceberg.GeometryType)
		require.True(t, ok)
		assert.Equal(t, "srid:4326", geom.CRS())

		out, err := json.Marshal(n)
		require.NoError(t, err)
		assert.JSONEq(t, data, string(out))
	})

	t.Run("JSON parsing - explicit default CRS", func(t *testing.T) {
		data := `{"id": 1, "name": "location", "type": "geometry(OGC:CRS84)", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geom, ok := n.Type.(iceberg.GeometryType)
		require.True(t, ok)
		assert.Equal(t, "OGC:CRS84", geom.CRS())
		assert.True(t, geom.Equals(iceberg.GeometryType{}))
		assert.True(t, iceberg.GeometryType{}.Equals(geom))

		out, err := json.Marshal(n)
		require.NoError(t, err)
		assert.JSONEq(t, data, string(out))
	})

	t.Run("JSON parsing - case insensitive", func(t *testing.T) {
		data := `{"id": 1, "name": "location", "type": "Geometry(SRID:4326)", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geom, ok := n.Type.(iceberg.GeometryType)
		require.True(t, ok)
		assert.Equal(t, "SRID:4326", geom.CRS())
	})

	t.Run("JSON parsing - whitespace tolerance", func(t *testing.T) {
		data := `{"id": 1, "name": "location", "type": "geometry( srid:4326 )", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geom, ok := n.Type.(iceberg.GeometryType)
		require.True(t, ok)
		assert.Equal(t, "srid:4326", geom.CRS())
	})

	t.Run("rejects extra argument", func(t *testing.T) {
		data := `{"id": 1, "name": "loc", "type": "geometry(srid:4326, extra)", "required": false}`
		var n iceberg.NestedField
		err := json.Unmarshal([]byte(data), &n)
		assert.ErrorIs(t, err, iceberg.ErrInvalidTypeString)
	})
}

func TestGeographyType(t *testing.T) {
	t.Run("default CRS and algorithm", func(t *testing.T) {
		geog := iceberg.GeographyType{}
		assert.Equal(t, "OGC:CRS84", geog.CRS())
		assert.Equal(t, "spherical", geog.Algorithm())
		assert.Equal(t, "geography", geog.String())
		assert.True(t, geog.Equals(iceberg.GeographyType{}))
	})

	t.Run("custom CRS only", func(t *testing.T) {
		geog, err := iceberg.GeographyTypeOf("srid:4269", "spherical")
		require.NoError(t, err)
		assert.Equal(t, "srid:4269", geog.CRS())
		assert.Equal(t, "spherical", geog.Algorithm())
		assert.Equal(t, "geography(srid:4269)", geog.String())
	})

	t.Run("default CRS and algorithm explicit", func(t *testing.T) {
		geog, err := iceberg.GeographyTypeOf("OGC:CRS84", "spherical")
		require.NoError(t, err)
		assert.True(t, geog.Equals(iceberg.GeographyType{}))
	})

	t.Run("default CRS with algorithm", func(t *testing.T) {
		geog, err := iceberg.GeographyTypeOf("OGC:CRS84", "karney")
		require.NoError(t, err)
		assert.Equal(t, "OGC:CRS84", geog.CRS())
		assert.Equal(t, "karney", geog.Algorithm())
		assert.Equal(t, "geography(OGC:CRS84, karney)", geog.String())
	})

	t.Run("custom CRS with algorithm", func(t *testing.T) {
		geog, err := iceberg.GeographyTypeOf("srid:4269", "karney")
		require.NoError(t, err)
		assert.Equal(t, "srid:4269", geog.CRS())
		assert.Equal(t, "karney", geog.Algorithm())
		assert.Equal(t, "geography(srid:4269, karney)", geog.String())
	})

	t.Run("empty CRS error", func(t *testing.T) {
		_, err := iceberg.GeographyTypeOf("", "")
		assert.ErrorContains(t, err, "invalid CRS: (empty string)")
	})

	t.Run("whitespace default algorithm", func(t *testing.T) {
		geog, err := iceberg.GeographyTypeOf("OGC:CRS84", "    spherical    ")
		assert.NoError(t, err)
		assert.Equal(t, "OGC:CRS84", geog.CRS())
		assert.Equal(t, "spherical", geog.Algorithm())
		assert.Equal(t, "geography", geog.String())
	})

	t.Run("whitespace default CRS and default algorithm", func(t *testing.T) {
		geog, err := iceberg.GeographyTypeOf("    OGC:CRS84    ", "    spherical    ")
		assert.NoError(t, err)
		assert.Equal(t, "OGC:CRS84", geog.CRS())
		assert.Equal(t, "spherical", geog.Algorithm())
		assert.Equal(t, "geography", geog.String())
	})

	t.Run("whitespace custom CRS and custom algorithm", func(t *testing.T) {
		geog, err := iceberg.GeographyTypeOf("    srid:3857    ", "    karney    ")
		assert.NoError(t, err)
		assert.Equal(t, "srid:3857", geog.CRS())
		assert.Equal(t, "karney", geog.Algorithm())
		assert.Equal(t, "geography(srid:3857, karney)", geog.String())
	})

	t.Run("JSON parsing - default", func(t *testing.T) {
		data := `{"id": 1, "name": "area", "type": "geography", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geog, ok := n.Type.(iceberg.GeographyType)
		require.True(t, ok)
		assert.Equal(t, "OGC:CRS84", geog.CRS())
		assert.Equal(t, "spherical", geog.Algorithm())

		out, err := json.Marshal(n)
		require.NoError(t, err)
		assert.JSONEq(t, data, string(out))
	})

	t.Run("JSON parsing - custom CRS", func(t *testing.T) {
		data := `{"id": 1, "name": "area", "type": "geography(srid:4269)", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geog, ok := n.Type.(iceberg.GeographyType)
		require.True(t, ok)
		assert.Equal(t, "srid:4269", geog.CRS())
		assert.Equal(t, "spherical", geog.Algorithm())

		out, err := json.Marshal(n)
		require.NoError(t, err)
		assert.JSONEq(t, data, string(out))
	})

	t.Run("JSON parsing - custom CRS with algorithm", func(t *testing.T) {
		data := `{"id": 1, "name": "area", "type": "geography(srid:4269, karney)", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geog, ok := n.Type.(iceberg.GeographyType)
		require.True(t, ok)
		assert.Equal(t, "srid:4269", geog.CRS())
		assert.Equal(t, "karney", geog.Algorithm())

		out, err := json.Marshal(n)
		require.NoError(t, err)
		assert.JSONEq(t, data, string(out))
	})

	t.Run("JSON parsing - explicit default CRS and algorithm", func(t *testing.T) {
		data := `{"id": 1, "name": "area", "type": "geography(OGC:CRS84, spherical)", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geog, ok := n.Type.(iceberg.GeographyType)
		require.True(t, ok)
		assert.Equal(t, "OGC:CRS84", geog.CRS())
		assert.Equal(t, "spherical", geog.Algorithm())
		assert.True(t, geog.Equals(iceberg.GeographyType{}))
		assert.True(t, iceberg.GeographyType{}.Equals(geog))

		out, err := json.Marshal(n)
		require.NoError(t, err)
		assert.JSONEq(t, data, string(out))
	})

	t.Run("JSON parsing - explicit parameters written back as read", func(t *testing.T) {
		srid4269, err := iceberg.GeographyTypeOf("srid:4269", "spherical")
		require.NoError(t, err)

		tests := []struct {
			typeStr  string
			expected string
			equals   iceberg.GeographyType
		}{
			{"geography(OGC:CRS84)", "geography(OGC:CRS84)", iceberg.GeographyType{}},
			{"geography(srid:4269, spherical)", "geography(srid:4269, spherical)", srid4269},
			{"Geography(OGC:CRS84, SPHERICAL)", "geography(OGC:CRS84, spherical)", iceberg.GeographyType{}},
		}
		for _, tt := range tests {
			t.Run(tt.typeStr, func(t *testing.T) {
				data := `{"id": 1, "name": "area", "type": "` + tt.typeStr + `", "required": false}`
				var n iceberg.NestedField
				require.NoError(t, json.Unmarshal([]byte(data), &n))
				geog, ok := n.Type.(iceberg.GeographyType)
				require.True(t, ok)
				assert.True(t, geog.Equals(tt.equals))
				assert.True(t, tt.equals.Equals(geog))

				out, err := json.Marshal(n)
				require.NoError(t, err)
				assert.JSONEq(t, `{"id": 1, "name": "area", "type": "`+tt.expected+`", "required": false}`, string(out))
			})
		}
	})

	t.Run("JSON parsing - case insensitive", func(t *testing.T) {
		data := `{"id": 1, "name": "area", "type": "Geography(SRID:4269, KARNEY)", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geog, ok := n.Type.(iceberg.GeographyType)
		require.True(t, ok)
		assert.Equal(t, "SRID:4269", geog.CRS())
		assert.Equal(t, "karney", geog.Algorithm())
	})

	t.Run("JSON parsing - whitespace tolerance", func(t *testing.T) {
		data := `{"id": 1, "name": "area", "type": "geography( srid:4269 , karney )", "required": false}`
		var n iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(data), &n))
		geog, ok := n.Type.(iceberg.GeographyType)
		require.True(t, ok)
		assert.Equal(t, "srid:4269", geog.CRS())
		assert.Equal(t, "karney", geog.Algorithm())
	})

	t.Run("JSON parsing - invalid algorithm", func(t *testing.T) {
		data := `{"id": 1, "name": "area", "type": "geography(srid:4269, invalid)", "required": false}`
		var n iceberg.NestedField
		err := json.Unmarshal([]byte(data), &n)
		assert.ErrorContains(t, err, "invalid edge interpolation algorithm")
	})

	t.Run("rejects missing comma between CRS and algorithm", func(t *testing.T) {
		data := `{"id": 1, "name": "area", "type": "geography(srid:4269 karney)", "required": false}`
		var n iceberg.NestedField
		err := json.Unmarshal([]byte(data), &n)
		assert.ErrorIs(t, err, iceberg.ErrInvalidTypeString)
	})
}

func TestNestedFieldEqualsWithNonComparableDefaults(t *testing.T) {
	nonComparableDefault := map[string]any{
		"meta": []any{"a", "b"},
		"cfg":  map[string]any{"enabled": true},
	}

	left := iceberg.NestedField{
		ID:             1,
		Name:           "payload",
		Type:           iceberg.PrimitiveTypes.String,
		Required:       true,
		InitialDefault: nonComparableDefault,
		WriteDefault:   []string{"a", "b"},
	}
	right := iceberg.NestedField{
		ID:       1,
		Name:     "payload",
		Type:     iceberg.PrimitiveTypes.String,
		Required: true,
		InitialDefault: map[string]any{
			"meta": []any{"a", "b"},
			"cfg":  map[string]any{"enabled": true},
		},
		WriteDefault: []string{"a", "b"},
	}

	assert.NotPanics(t, func() {
		assert.True(t, left.Equals(right))
	})

	right.WriteDefault = []string{"b", "a"}
	assert.False(t, left.Equals(right))
	assert.False(t, left.Equals(iceberg.NestedField{
		ID:       1,
		Name:     "payload",
		Type:     iceberg.PrimitiveTypes.String,
		Required: true,
	}))
}

func TestPromoteType(t *testing.T) {
	geom4326, err := iceberg.GeometryTypeOf("srid:4326")
	require.NoError(t, err)
	geom3857, err := iceberg.GeometryTypeOf("srid:3857")
	require.NoError(t, err)
	geog, err := iceberg.GeographyTypeOf("srid:4326", "spherical")
	require.NoError(t, err)
	geogKarney, err := iceberg.GeographyTypeOf("srid:4326", "karney")
	require.NoError(t, err)

	tests := []struct {
		name     string
		fileType iceberg.Type
		readType iceberg.Type
		want     iceberg.Type
		wantErr  bool
	}{
		{"int to long", iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.Int64, false},
		{"float to double", iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Float64, false},
		{"string to binary", iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.Binary, false},
		{"binary to string", iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.String, false},
		{"fixed[16] to uuid", iceberg.MustFixedTypeOf(16), iceberg.PrimitiveTypes.UUID, iceberg.PrimitiveTypes.UUID, false},
		{"unknown to any", iceberg.PrimitiveTypes.Unknown, iceberg.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.Int64, false},

		// Decimal: precision may widen, scale must stay the same.
		{"decimal widen precision", iceberg.MustDecimalTypeOf(9, 2), iceberg.MustDecimalTypeOf(18, 2), iceberg.MustDecimalTypeOf(18, 2), false},
		{"decimal same", iceberg.MustDecimalTypeOf(9, 2), iceberg.MustDecimalTypeOf(9, 2), iceberg.MustDecimalTypeOf(9, 2), false},
		{"decimal narrow precision", iceberg.MustDecimalTypeOf(18, 2), iceberg.MustDecimalTypeOf(9, 2), nil, true},
		{"decimal increase scale", iceberg.MustDecimalTypeOf(9, 2), iceberg.MustDecimalTypeOf(18, 4), nil, true},
		{"decimal decrease scale", iceberg.MustDecimalTypeOf(9, 4), iceberg.MustDecimalTypeOf(18, 2), nil, true},

		// Geo types never promote to or from binary; only identical types pass.
		{"geometry same", geom4326, geom4326, geom4326, false},
		{"geography same", geog, geog, geog, false},
		{"geometry to binary", geom4326, iceberg.PrimitiveTypes.Binary, nil, true},
		{"binary to geometry", iceberg.PrimitiveTypes.Binary, geom4326, nil, true},
		{"geography to binary", geog, iceberg.PrimitiveTypes.Binary, nil, true},
		{"binary to geography", iceberg.PrimitiveTypes.Binary, geog, nil, true},
		{"geometry crs mismatch", geom4326, geom3857, nil, true},
		{"geography algorithm mismatch", geog, geogKarney, nil, true},

		{"disallowed int to string", iceberg.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.String, nil, true},
		{"disallowed fixed[8] to uuid", iceberg.MustFixedTypeOf(8), iceberg.PrimitiveTypes.UUID, nil, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := iceberg.PromoteType(tt.fileType, tt.readType)
			if tt.wantErr {
				require.ErrorIs(t, err, iceberg.ErrResolve)

				return
			}

			require.NoError(t, err)
			assert.Truef(t, tt.want.Equals(got), "expected: %s\ngot: %s", tt.want, got)
		})
	}
}

func TestFixedTypeOfReturnsError(t *testing.T) {
	typ, err := iceberg.FixedTypeOf(16)
	require.NoError(t, err)
	assert.Equal(t, 16, typ.Len())

	typ, err = iceberg.FixedTypeOf(-1)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Equal(t, iceberg.FixedType{}, typ)
}

func TestDecimalTypeOfReturnsError(t *testing.T) {
	typ, err := iceberg.DecimalTypeOf(10, 2)
	require.NoError(t, err)
	assert.Equal(t, 10, typ.Precision())
	assert.Equal(t, 2, typ.Scale())

	for _, tc := range []struct {
		precision int
		scale     int
	}{
		{0, 0},
		{39, 0},
		{10, -1},
		{5, 6},
	} {
		typ, err := iceberg.DecimalTypeOf(tc.precision, tc.scale)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		assert.Equal(t, iceberg.DecimalType{}, typ)
	}
}

func TestTimestampToNanosChecksRange(t *testing.T) {
	tests := []struct {
		name      string
		micros    iceberg.Timestamp
		want      iceberg.TimestampNano
		overflows bool
	}{
		{
			name:   "zero",
			micros: 0,
			want:   0,
		},
		{
			name:   "maximum valid microseconds",
			micros: iceberg.Timestamp(math.MaxInt64 / 1000),
			want:   iceberg.TimestampNano((math.MaxInt64 / 1000) * 1000),
		},
		{
			name:   "minimum valid microseconds",
			micros: iceberg.Timestamp(math.MinInt64 / 1000),
			want:   iceberg.TimestampNano((math.MinInt64 / 1000) * 1000),
		},
		{
			name:      "positive overflow",
			micros:    iceberg.Timestamp(math.MaxInt64/1000 + 1),
			overflows: true,
		},
		{
			name:      "negative overflow",
			micros:    iceberg.Timestamp(math.MinInt64/1000 - 1),
			overflows: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.overflows {
				require.PanicsWithError(t,
					fmt.Sprintf("%s: timestamp %d is outside the nanosecond range", iceberg.ErrBadCast, tt.micros),
					func() { _ = tt.micros.ToNanos() },
				)

				return
			}

			assert.Equal(t, tt.want, tt.micros.ToNanos())
		})
	}
}

func TestLongDefaultsPreserveJSONPrecision(t *testing.T) {
	const input = `{"id":1,"name":"value","type":"long","required":true,"initial-default":9007199254740993,"write-default":-9007199254740993}`

	var field iceberg.NestedField
	require.NoError(t, json.Unmarshal([]byte(input), &field))
	assert.Equal(t, int64(9007199254740993), field.InitialDefault)
	assert.Equal(t, int64(-9007199254740993), field.WriteDefault)

	encoded, err := json.Marshal(field)
	require.NoError(t, err)
	assert.JSONEq(t, input, string(encoded))
	assert.Contains(t, string(encoded), `"initial-default":9007199254740993`)
	assert.Contains(t, string(encoded), `"write-default":-9007199254740993`)
}

func TestLongDefaultsSurviveSchemaJSONRoundTrip(t *testing.T) {
	original := iceberg.NewSchema(1,
		iceberg.NestedField{
			ID: 1, Name: "max", Type: iceberg.PrimitiveTypes.Int64,
			InitialDefault: int64(math.MaxInt64),
			WriteDefault:   int64(math.MinInt64),
		},
		iceberg.NestedField{
			ID: 2, Name: "small", Type: iceberg.PrimitiveTypes.Int64,
			InitialDefault: int64(7),
			WriteDefault:   int64(-7),
		},
	)

	data, err := json.Marshal(original)
	require.NoError(t, err)

	var decoded iceberg.Schema
	require.NoError(t, json.Unmarshal(data, &decoded))
	assert.Equal(t, int64(math.MaxInt64), decoded.Field(0).InitialDefault)
	assert.Equal(t, int64(math.MinInt64), decoded.Field(0).WriteDefault)
	assert.Equal(t, int64(7), decoded.Field(1).InitialDefault)
	assert.Equal(t, int64(-7), decoded.Field(1).WriteDefault)
	assert.True(t, original.Equals(&decoded))
}

func TestLongDefaultsRejectNonIntegralAndOutOfRangeJSON(t *testing.T) {
	invalid := []string{
		`1.5`,
		`1e2`,
		`9223372036854775808`,
		`-9223372036854775809`,
		`"42"`,
		`true`,
	}

	for _, value := range invalid {
		t.Run(value, func(t *testing.T) {
			for _, key := range []string{"initial-default", "write-default"} {
				input := `{"id":1,"name":"value","type":"long","required":false,"` + key + `":` + value + `}`
				var field iceberg.NestedField
				err := json.Unmarshal([]byte(input), &field)
				assert.ErrorIs(t, err, iceberg.ErrInvalidSchema, key)
			}
		})
	}
}

func TestLongDefaultsKeepNullAndMissingValues(t *testing.T) {
	for _, input := range []string{
		`{"id":1,"name":"value","type":"long","required":false}`,
		`{"id":1,"name":"value","type":"long","required":false,"initial-default":null,"write-default":null}`,
	} {
		var field iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(input), &field))
		assert.Nil(t, field.InitialDefault)
		assert.Nil(t, field.WriteDefault)
	}
}

func TestLongWriteDefaultExpressionPreservesJSONNumbers(t *testing.T) {
	const input = `{"id":1,"name":"value","type":"long","required":false,"write-default":{"type":"literal","value":9007199254740993,"data-type":"long"}}`

	var field iceberg.NestedField
	require.NoError(t, json.Unmarshal([]byte(input), &field))

	expression, ok := field.WriteDefault.(map[string]any)
	require.True(t, ok)
	assert.Equal(t, json.Number("9007199254740993"), expression["value"])

	encoded, err := json.Marshal(field)
	require.NoError(t, err)
	assert.JSONEq(t, input, string(encoded))
	assert.Contains(t, string(encoded), `"value":9007199254740993`)
}

func TestNonLongExpressionDefaultPreservesLongLiterals(t *testing.T) {
	const input = `{"id":1,"name":"value","type":"string","required":false,"write-default":{"type":"apply","function":"to_string","arguments":[{"type":"literal","value":9007199254740993,"data-type":"long"},{"type":"literal","value":-9223372036854775808,"data-type":"long"}]}}`

	var field iceberg.NestedField
	require.NoError(t, json.Unmarshal([]byte(input), &field))
	defaultExpression, ok := field.WriteDefault.(map[string]any)
	require.True(t, ok)
	arguments, ok := defaultExpression["arguments"].([]any)
	require.True(t, ok)
	require.Len(t, arguments, 2)
	first, ok := arguments[0].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, json.Number("9007199254740993"), first["value"])
	second, ok := arguments[1].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, json.Number("-9223372036854775808"), second["value"])

	encoded, err := json.Marshal(field)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"value":9007199254740993`)
	assert.Contains(t, string(encoded), `"value":-9223372036854775808`)
}

func TestMapInitialDefaultPreservesLongValues(t *testing.T) {
	const input = `{"id":1,"name":"lookup","type":{"type":"map","key-id":2,"key":"string","value-id":3,"value":"long","value-required":false},"required":false,"initial-default":{"keys":["k"],"values":[-9223372036854775808]}}`

	var field iceberg.NestedField
	require.NoError(t, json.Unmarshal([]byte(input), &field))
	defaultValue, ok := field.InitialDefault.(map[string]any)
	require.True(t, ok)
	values, ok := defaultValue["values"].([]any)
	require.True(t, ok)
	assert.Equal(t, []any{json.Number("-9223372036854775808")}, values)

	encoded, err := json.Marshal(field)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"values":[-9223372036854775808]`)
}

func TestListInitialDefaultPreservesLongValues(t *testing.T) {
	const input = `{"id":1,"name":"numbers","type":{"type":"list","element-id":2,"element":"long","element-required":false},"required":false,"initial-default":[9007199254740993,9223372036854775807]}`

	var field iceberg.NestedField
	require.NoError(t, json.Unmarshal([]byte(input), &field))
	assert.Equal(t, []any{json.Number("9007199254740993"), json.Number("9223372036854775807")}, field.InitialDefault)

	encoded, err := json.Marshal(field)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"initial-default":[9007199254740993,9223372036854775807]`)
}

func TestFloatDefaultsKeepAFraction(t *testing.T) {
	tests := []struct {
		name  string
		field iceberg.NestedField
		want  string
	}{
		{
			name:  "float",
			field: iceberg.NestedField{ID: 1, Name: "f", Type: iceberg.PrimitiveTypes.Float32, InitialDefault: float32(0), WriteDefault: float32(1)},
			want:  `"initial-default":0.0,"write-default":1.0`,
		},
		{
			name:  "double",
			field: iceberg.NestedField{ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.Float64, InitialDefault: float64(-2), WriteDefault: 1.25},
			want:  `"initial-default":-2.0,"write-default":1.25`,
		},
		{
			name:  "double exponent and negative zero",
			field: iceberg.NestedField{ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.Float64, InitialDefault: 1e21, WriteDefault: math.Copysign(0, -1)},
			want:  `"initial-default":1e+21,"write-default":-0.0`,
		},
		{
			// An int default decodes to float64 and must stay an int.
			name:  "int",
			field: iceberg.NestedField{ID: 1, Name: "i", Type: iceberg.PrimitiveTypes.Int32, InitialDefault: float64(42)},
			want:  `"initial-default":42}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded, err := json.Marshal(tt.field)
			require.NoError(t, err)
			assert.Contains(t, string(encoded), tt.want)
		})
	}

	// A whole-number default written by another writer still round-trips.
	var field iceberg.NestedField
	require.NoError(t, json.Unmarshal([]byte(`{"id":1,"name":"d","type":"double","required":false,"initial-default":0}`), &field))
	encoded, err := json.Marshal(field)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"initial-default":0.0`)
}

func TestNonLongScalarDefaultKeepsExistingNumericType(t *testing.T) {
	for _, input := range []string{
		`{"id":1,"name":"integer","type":"int","required":false,"initial-default":42}`,
		`{"id":1,"name":"double","type":"double","required":false,"initial-default":1.25}`,
	} {
		var field iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(input), &field))
		assert.IsType(t, float64(0), field.InitialDefault)
	}
}
