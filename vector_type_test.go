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

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var vectorElementTypes = []iceberg.VectorElementType{
	iceberg.VectorElementInt8,
	iceberg.VectorElementInt16,
	iceberg.VectorElementInt32,
	iceberg.VectorElementInt64,
	iceberg.VectorElementFloat16,
	iceberg.VectorElementFloat32,
	iceberg.VectorElementFloat64,
}

func TestVectorTypeJSONRoundTrip(t *testing.T) {
	for _, elem := range vectorElementTypes {
		t.Run(string(elem), func(t *testing.T) {
			typ, err := iceberg.VectorTypeOf(elem, 768)
			require.NoError(t, err)

			data, err := json.Marshal(iceberg.NestedField{ID: 1, Name: "emb", Type: typ})
			require.NoError(t, err)
			assert.JSONEq(t, `{"id":1,"name":"emb","required":false,"type":"vector(`+string(elem)+`, 768)"}`, string(data))

			var got iceberg.NestedField
			require.NoError(t, json.Unmarshal(data, &got))
			assert.True(t, typ.Equals(got.Type))
			assert.Equal(t, typ, got.Type)
		})
	}
}

func TestVectorTypeAccessorsAndString(t *testing.T) {
	typ, err := iceberg.VectorTypeOf(iceberg.VectorElementFloat32, 768)
	require.NoError(t, err)

	assert.Equal(t, iceberg.VectorElementFloat32, typ.Element())
	assert.Equal(t, 768, typ.Dimension())
	assert.Equal(t, "vector(float32, 768)", typ.String())
	assert.Equal(t, "vector(float32, 768)", typ.Type())

	other, err := iceberg.VectorTypeOf(iceberg.VectorElementFloat32, 767)
	require.NoError(t, err)
	assert.False(t, typ.Equals(other))

	otherElem, err := iceberg.VectorTypeOf(iceberg.VectorElementFloat64, 768)
	require.NoError(t, err)
	assert.False(t, typ.Equals(otherElem))
	assert.False(t, typ.Equals(iceberg.PrimitiveTypes.Float32))
}

func TestVectorTypeOfRejectsInvalidArguments(t *testing.T) {
	for _, dim := range []int{0, -1} {
		_, err := iceberg.VectorTypeOf(iceberg.VectorElementFloat32, dim)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, "dimension")
	}

	for _, elem := range []iceberg.VectorElementType{"", "int", "long", "float", "double", "string", "Float32"} {
		_, err := iceberg.VectorTypeOf(elem, 4)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument, "element %q", elem)
	}
}

func TestVectorTypeUnmarshalRejectsInvalidStrings(t *testing.T) {
	tests := []struct {
		name string
		json string
	}{
		{"zero dimension", `"vector(float32, 0)"`},
		{"negative dimension", `"vector(float32, -1)"`},
		{"dimension overflows int", `"vector(float32, 99999999999999999999)"`},
		{"unknown element", `"vector(decimal, 4)"`},
		{"field type name int", `"vector(int, 4)"`},
		{"field type name double", `"vector(double, 4)"`},
		{"trailing text", `"vector(float32, 4)x"`},
		{"missing dimension", `"vector(float32)"`},
		{"missing parameters", `"vector"`},
		{"extra parameter", `"vector(float32, 4, 5)"`},
		{"non-numeric dimension", `"vector(float32, four)"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got iceberg.NestedField
			err := json.Unmarshal([]byte(`{"id":1,"name":"v","required":false,"type":`+tt.json+`}`), &got)
			require.ErrorIs(t, err, iceberg.ErrInvalidTypeString)
		})
	}
}

// The inputs are the ones Java's TestTypes.fromTypeName accepts: "vector" and
// the element type name in any case, and whitespace around the parameters.
// The type is always written in lower case.
func TestVectorTypeUnmarshalAcceptsAnyCaseAndWhitespace(t *testing.T) {
	tests := []struct {
		json string
		want string
	}{
		{`"vector( int8 ,  3 )"`, "vector(int8, 3)"},
		{`"vector( float64 , 1536 )"`, "vector(float64, 1536)"},
		{`"Vector(Float32, 3)"`, "vector(float32, 3)"},
		{`"VECTOR(float32, 3)"`, "vector(float32, 3)"},
		{`"vector(INT8, 16)"`, "vector(int8, 16)"},
		{`"vector(Int16, 64)"`, "vector(int16, 64)"},
		{`"vector(Float16, 32)"`, "vector(float16, 32)"},
	}

	for _, tt := range tests {
		t.Run(tt.json, func(t *testing.T) {
			var got iceberg.NestedField
			require.NoError(t, json.Unmarshal([]byte(`{"id":1,"name":"v","required":false,"type":`+tt.json+`}`), &got))
			assert.Equal(t, tt.want, got.Type.String())

			data, err := json.Marshal(got)
			require.NoError(t, err)
			assert.JSONEq(t, `{"id":1,"name":"v","required":false,"type":"`+tt.want+`"}`, string(data))
		})
	}
}

func TestVectorElementTypeNameIsNotAFieldType(t *testing.T) {
	for _, elem := range vectorElementTypes {
		var got iceberg.NestedField
		err := json.Unmarshal([]byte(`{"id":1,"name":"v","required":false,"type":"`+string(elem)+`"}`), &got)
		require.Error(t, err, "element type name %q must not parse as a field type", elem)
	}
}

func TestVectorTypeInSchemaJSON(t *testing.T) {
	typ, err := iceberg.VectorTypeOf(iceberg.VectorElementInt8, 16)
	require.NoError(t, err)

	sc := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "emb", Type: typ},
		iceberg.NestedField{ID: 3, Name: "nested", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 4, Name: "emb2", Type: typ},
		)},
	)

	data, err := json.Marshal(sc)
	require.NoError(t, err)

	var got iceberg.Schema
	require.NoError(t, json.Unmarshal(data, &got))
	assert.True(t, sc.Equals(&got))

	byID, err := iceberg.IndexByID(&got)
	require.NoError(t, err)
	assert.Equal(t, typ, byID[2].Type)
	assert.Equal(t, typ, byID[4].Type)
}

func TestVectorIdentifierFieldRefused(t *testing.T) {
	typ, err := iceberg.VectorTypeOf(iceberg.VectorElementFloat32, 4)
	require.NoError(t, err)

	for _, fieldType := range []iceberg.Type{typ, &typ} {
		sc := iceberg.NewSchemaWithIdentifiers(1, []int{1},
			iceberg.NestedField{ID: 1, Name: "emb", Type: fieldType, Required: true})

		err = sc.ValidateIdentifierFields()
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema, "%T", fieldType)
		require.ErrorContains(t, err, "vector", "%T", fieldType)
	}
}

func TestVectorIdentityTransformRefused(t *testing.T) {
	typ, err := iceberg.VectorTypeOf(iceberg.VectorElementFloat32, 4)
	require.NoError(t, err)

	assert.False(t, iceberg.IdentityTransform{}.CanTransform(typ))
	assert.False(t, iceberg.IdentityTransform{}.CanTransform(&typ))
	assert.False(t, iceberg.BucketTransform{NumBuckets: 4}.CanTransform(typ))
	assert.False(t, iceberg.TruncateTransform{Width: 4}.CanTransform(typ))
	assert.False(t, iceberg.DayTransform{}.CanTransform(typ))

	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "emb", Type: typ})
	_, err = iceberg.NewPartitionSpecOpts(
		iceberg.AddPartitionFieldBySourceID(1, "emb_part", iceberg.IdentityTransform{}, sc, nil))
	require.Error(t, err)
}

func TestVectorColumnReferenceRefusedByName(t *testing.T) {
	typ, err := iceberg.VectorTypeOf(iceberg.VectorElementFloat32, 4)
	require.NoError(t, err)

	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "emb", Type: typ})

	for _, expr := range []iceberg.BooleanExpression{
		iceberg.IsNull(iceberg.Reference("emb")),
		iceberg.NotNull(iceberg.Reference("emb")),
		iceberg.LessThan(iceberg.Reference("emb"), "x"),
		iceberg.EqualTo(iceberg.Reference("emb"), "x"),
	} {
		_, err := iceberg.BindExpr(sc, expr, true)
		require.ErrorIs(t, err, iceberg.ErrNotImplemented, "%s", expr)
		require.ErrorContains(t, err, "vector")
	}
}
