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

package iceberg

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func rawJSON(s string) json.RawMessage { return json.RawMessage(s) }

var (
	refX     = refExpr{name: new("x")}
	applyF   = applyExpr{function: funcRef{identifier: []string{"f"}}, args: []funcArg{{value: refX}}}
	applyRaw = `{"type":"apply","function":"f","arguments":[{"type":"reference","name":"x"}]}`
)

func TestParseValueExpr(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  valueExpr
	}{
		{"bare constant", `34`, constExpr{value: rawJSON(`34`)}},
		{"bare string constant", `"a"`, constExpr{value: rawJSON(`"a"`)}},
		{"literal", `{"type":"literal","value":34}`, constExpr{value: rawJSON(`34`)}},
		{
			"literal with data-type", `{"type":"literal","value":"2022-08-14","data-type":"date"}`,
			constExpr{value: rawJSON(`"2022-08-14"`), dataType: PrimitiveTypes.Date},
		},
		{"reference by name", `{"type":"reference","name":"x"}`, refX},
		{"reference by id", `{"type":"reference","id":7}`, refExpr{id: new(7)}},
		{
			"apply with value and predicate arguments",
			`{"type":"apply","function":"if_else","arguments":[{"type":"is-null","child":{"type":"reference","name":"x"}},1,{"type":"reference","id":2}]}`,
			applyExpr{
				function: funcRef{identifier: []string{"if_else"}},
				args: []funcArg{
					{pred: &predNode{op: OpIsNull, operand: refX}},
					{value: constExpr{value: rawJSON(`1`)}},
					{value: refExpr{id: new(2)}},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseValueExpr(rawJSON(tt.input))
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestConstantDataTypeDecidesType(t *testing.T) {
	got, err := parseValueExpr(rawJSON(`{"type":"literal","value":"2022-08-14","data-type":"date"}`))
	require.NoError(t, err)
	lit, err := got.(constExpr).literal(nil)
	require.NoError(t, err)
	want, err := NewLiteral("2022-08-14").To(PrimitiveTypes.Date)
	require.NoError(t, err)
	assert.Equal(t, want, lit)
}

func TestParseLiterals(t *testing.T) {
	got, err := parseLiterals(rawJSON(`[1,{"type":"literal","value":"a","data-type":"string"}]`))
	require.NoError(t, err)
	assert.Equal(t, literalsExpr{values: []constExpr{
		{value: rawJSON(`1`)},
		{value: rawJSON(`"a"`), dataType: PrimitiveTypes.String},
	}}, got)

	got, err = parseLiterals(rawJSON(`{"type":"literals","values":[1,2],"data-type":"int"}`))
	require.NoError(t, err)
	assert.Equal(t, literalsExpr{values: []constExpr{
		{value: rawJSON(`1`), dataType: PrimitiveTypes.Int32},
		{value: rawJSON(`2`), dataType: PrimitiveTypes.Int32},
	}}, got)
}

func TestParseFuncRefSpellings(t *testing.T) {
	want := funcRef{identifier: []string{"f"}}
	for _, input := range []string{`"f"`, `["f"]`, `{"identifier":["f"]}`} {
		got, err := parseFuncRef(rawJSON(input))
		require.NoError(t, err)
		assert.Equal(t, want, got, input)
	}

	got, err := parseFuncRef(rawJSON(`{"catalog":"iceberg_functions","identifier":["ns","bucket"]}`))
	require.NoError(t, err)
	assert.Equal(t, funcRef{catalog: new("iceberg_functions"), identifier: []string{"ns", "bucket"}}, got)
}

func TestParsePredicateForms(t *testing.T) {
	c5 := constExpr{value: rawJSON(`5`)}
	tests := []struct {
		name  string
		input string
		want  *predNode
	}{
		{"true", `true`, &predNode{op: OpTrue}},
		{"false literal", `{"type":"literal","value":false}`, &predNode{op: OpFalse}},
		{"not", `{"type":"not","child":true}`, &predNode{op: OpNot, inner: &predNode{op: OpTrue}}},
		{"and", `{"type":"and","left":true,"right":false}`, &predNode{op: OpAnd, left: &predNode{op: OpTrue}, right: &predNode{op: OpFalse}}},
		{"or", `{"type":"or","left":true,"right":false}`, &predNode{op: OpOr, left: &predNode{op: OpTrue}, right: &predNode{op: OpFalse}}},
		{"unary over constant", `{"type":"is-null","child":5}`, &predNode{op: OpIsNull, operand: c5}},
		{"unary over reference", `{"type":"not-nan","child":{"type":"reference","name":"x"}}`, &predNode{op: OpNotNan, operand: refX}},
		{"unary over apply", `{"type":"is-nan","child":` + applyRaw + `}`, &predNode{op: OpIsNan, operand: applyF}},
		{"comparison of constant and reference", `{"type":"lt","left":5,"right":{"type":"reference","name":"x"}}`, &predNode{op: OpLT, lhs: c5, rhs: refX}},
		{"comparison of apply and constant", `{"type":"eq","left":` + applyRaw + `,"right":5}`, &predNode{op: OpEQ, lhs: applyF, rhs: c5}},
		{
			"set over apply", `{"type":"in","child":` + applyRaw + `,"values":[5]}`,
			&predNode{op: OpIn, operand: applyF, values: literalsExpr{values: []constExpr{c5}}},
		},
		{
			"set over reference with literals", `{"type":"not-in","child":{"type":"reference","name":"x"},"values":{"type":"literals","values":[5]}}`,
			&predNode{op: OpNotIn, operand: refX, values: literalsExpr{values: []constExpr{c5}}},
		},
		{"set over constant", `{"type":"in","child":5,"values":[5]}`, &predNode{op: OpIn, operand: c5, values: literalsExpr{values: []constExpr{c5}}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parsePredicate(rawJSON(tt.input))
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseRejections(t *testing.T) {
	for name, input := range map[string]string{
		"empty function name":        `{"type":"is-null","child":{"type":"apply","function":"","arguments":[]}}`,
		"empty function list":        `{"type":"is-null","child":{"type":"apply","function":[],"arguments":[]}}`,
		"empty function identifier":  `{"type":"is-null","child":{"type":"apply","function":{"catalog":"c","identifier":[]},"arguments":[]}}`,
		"missing function":           `{"type":"is-null","child":{"type":"apply","arguments":[]}}`,
		"eq with null right":         `{"type":"eq","left":{"type":"reference","name":"x"},"right":null}`,
		"eq with null literal left":  `{"type":"eq","left":{"type":"literal","value":null},"right":{"type":"reference","name":"x"}}`,
		"in with a null value":       `{"type":"in","child":{"type":"reference","name":"x"},"values":[1,null]}`,
		"in with null literals":      `{"type":"in","child":{"type":"reference","name":"x"},"values":{"type":"literals","values":[null]}}`,
		"eq with NaN left":           `{"type":"eq","left":{"type":"literal","value":"NaN","data-type":"double"},"right":{"type":"reference","name":"x"}}`,
		"eq with NaN opposite apply": `{"type":"eq","left":` + applyRaw + `,"right":{"type":"literal","value":"NaN","data-type":"float"}}`,
		"in over id with NaN":        `{"type":"in","child":{"type":"reference","id":1},"values":{"type":"literals","values":["NaN"],"data-type":"double"}}`,
		"reference at the top":       `{"type":"reference","name":"x"}`,
		"apply at the top":           applyRaw,
		"reference as not child":     `{"type":"not","child":{"type":"reference","name":"x"}}`,
		"apply as and operand":       `{"type":"and","left":true,"right":` + applyRaw + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parsePredicate(rawJSON(input))
			require.ErrorIs(t, err, ErrInvalidArgument)
		})
	}
}

func TestParseExprRejectsNaN(t *testing.T) {
	schema := NewSchema(0, NestedField{ID: 1, Name: "x", Type: PrimitiveTypes.Float64})
	for name, tt := range map[string]struct {
		input  string
		schema *Schema
	}{
		"eq with data-type":  {`{"type":"eq","left":{"type":"reference","name":"x"},"right":{"type":"literal","value":"NaN","data-type":"double"}}`, nil},
		"eq with field type": {`{"type":"eq","left":{"type":"reference","name":"x"},"right":"NaN"}`, schema},
		"in with data-type":  {`{"type":"in","child":{"type":"reference","name":"x"},"values":{"type":"literals","values":["NaN"],"data-type":"float"}}`, nil},
		"in with field type": {`{"type":"in","child":{"type":"reference","name":"x"},"values":[1.5,"NaN"]}`, schema},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseExpr([]byte(tt.input), tt.schema)
			require.ErrorIs(t, err, ErrInvalidArgument)
		})
	}

	// Without a type, "NaN" is a string constant.
	_, err := ParseExpr([]byte(`{"type":"eq","left":{"type":"reference","name":"x"},"right":"NaN"}`), nil)
	require.NoError(t, err)
}

func TestParseExprDataTypeWithoutSchema(t *testing.T) {
	got, err := ParseExpr([]byte(`{"type":"eq","left":{"type":"reference","name":"d"},"right":{"type":"literal","value":"2022-08-14","data-type":"date"}}`), nil)
	require.NoError(t, err)
	lit, err := NewLiteral("2022-08-14").To(PrimitiveTypes.Date)
	require.NoError(t, err)
	assert.True(t, LiteralPredicate(OpEQ, Reference("d"), lit).Equals(got), got.String())
}

func TestParseExprStillNotImplemented(t *testing.T) {
	for name, input := range map[string]string{
		"apply in a comparison": `{"type":"eq","left":` + applyRaw + `,"right":5}`,
		"apply with a catalog":  `{"type":"eq","left":{"type":"apply","function":["iceberg_functions","if_else"],"arguments":[true,1,2]},"right":1}`,
		"id reference in a set": `{"type":"in","child":{"type":"reference","id":1},"values":[1]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseExpr([]byte(input), nil)
			require.ErrorIs(t, err, ErrNotImplemented)
		})
	}
}
