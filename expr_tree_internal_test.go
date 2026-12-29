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
		{"literal", `{"type":"literal","value":34}`, constExpr{value: rawJSON(`34`), wrapped: true}},
		{
			"literal with data-type", `{"type":"literal","value":"2022-08-14","data-type":"date"}`,
			constExpr{value: rawJSON(`"2022-08-14"`), dataType: PrimitiveTypes.Date, wrapped: true},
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
		{value: rawJSON(`"a"`), dataType: PrimitiveTypes.String, wrapped: true},
	}}, got)

	got, err = parseLiterals(rawJSON(`{"type":"literals","values":[1,2],"data-type":"int"}`))
	require.NoError(t, err)
	assert.Equal(t, literalsExpr{values: []constExpr{
		{value: rawJSON(`1`), dataType: PrimitiveTypes.Int32},
		{value: rawJSON(`2`), dataType: PrimitiveTypes.Int32},
	}, object: true, dataType: PrimitiveTypes.Int32}, got)
}

func TestParseFuncRefSpellings(t *testing.T) {
	for input, form := range map[string]funcRefForm{`"f"`: funcRefName, `["f"]`: funcRefList, `{"identifier":["f"]}`: funcRefObject} {
		got, err := parseFuncRef(rawJSON(input))
		require.NoError(t, err)
		assert.Equal(t, funcRef{identifier: []string{"f"}, form: form}, got, input)
	}

	got, err := parseFuncRef(rawJSON(`{"catalog":"iceberg_functions","identifier":["ns","bucket"]}`))
	require.NoError(t, err)
	assert.Equal(t, funcRef{catalog: new("iceberg_functions"), identifier: []string{"ns", "bucket"}, form: funcRefObject}, got)
}

func TestParsePredicateForms(t *testing.T) {
	c5 := constExpr{value: rawJSON(`5`)}
	tests := []struct {
		name  string
		input string
		want  *predNode
	}{
		{"true", `true`, &predNode{op: OpTrue}},
		{"false literal", `{"type":"literal","value":false}`, &predNode{op: OpFalse, literal: true}},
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
			&predNode{op: OpNotIn, operand: refX, values: literalsExpr{values: []constExpr{c5}, object: true}},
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

// TestWritePredicateRoundTrip checks that the valid spec-form inputs of the
// parse tests write back in the form they were read in.
func TestWritePredicateRoundTrip(t *testing.T) {
	ref := func(name string) string { return `{"type":"reference","name":"` + name + `"}` }
	tests := []struct {
		name  string
		input string
		value bool // a value expression, not a predicate
	}{
		{"true", `true`, false},
		{"false literal", `{"type":"literal","value":false}`, false},
		{"not", `{"type":"not","child":true}`, false},
		{"and", `{"type":"and","left":true,"right":false}`, false},
		{"or", `{"type":"or","left":true,"right":false}`, false},
		{"unary over constant", `{"type":"is-null","child":5}`, false},
		{"unary over reference", `{"type":"not-nan","child":` + ref("x") + `}`, false},
		{"unary over apply", `{"type":"is-nan","child":` + applyRaw + `}`, false},
		{"comparison of constant and reference", `{"type":"lt","left":5,"right":` + ref("x") + `}`, false},
		{"comparison of apply and constant", `{"type":"eq","left":` + applyRaw + `,"right":5}`, false},
		{"set over apply", `{"type":"in","child":` + applyRaw + `,"values":[5]}`, false},
		{"set over reference with literals", `{"type":"not-in","child":` + ref("x") + `,"values":{"type":"literals","values":[5]}}`, false},
		{"set over constant", `{"type":"in","child":5,"values":[5]}`, false},
		{"is-null", `{"type":"is-null","child":` + ref("x") + `}`, false},
		{"not-null", `{"type":"not-null","child":` + ref("x") + `}`, false},
		{"is-nan", `{"type":"is-nan","child":` + ref("x") + `}`, false},
		{"lt", `{"type":"lt","left":` + ref("x") + `,"right":5}`, false},
		{"lt-eq", `{"type":"lt-eq","left":` + ref("x") + `,"right":5}`, false},
		{"gt", `{"type":"gt","left":` + ref("x") + `,"right":5}`, false},
		{"gt-eq", `{"type":"gt-eq","left":` + ref("x") + `,"right":5}`, false},
		{"eq", `{"type":"eq","left":` + ref("x") + `,"right":"a"}`, false},
		{"not-eq", `{"type":"not-eq","left":` + ref("x") + `,"right":1.5}`, false},
		{"starts-with", `{"type":"starts-with","left":` + ref("x") + `,"right":"ab"}`, false},
		{"not-starts-with", `{"type":"not-starts-with","left":` + ref("x") + `,"right":"ab"}`, false},
		{"right as literal", `{"type":"eq","left":` + ref("x") + `,"right":{"type":"literal","value":true}}`, false},
		{"in list", `{"type":"in","child":` + ref("x") + `,"values":[1,2]}`, false},
		{"not-in list", `{"type":"not-in","child":` + ref("x") + `,"values":["a","b"]}`, false},
		{"in literals", `{"type":"in","child":` + ref("x") + `,"values":{"type":"literals","values":[1,2],"data-type":"long"}}`, false},
		{"not-in literals", `{"type":"not-in","child":` + ref("x") + `,"values":{"type":"literals","values":["a"]}}`, false},
		{"in literals with another data-type", `{"type":"in","child":` + ref("i") + `,"values":{"type":"literals","values":[1,2],"data-type":"string"}}`, false},
		{"in literals of int", `{"type":"in","child":` + ref("x") + `,"values":{"type":"literals","values":[1,2],"data-type":"int"}}`, false},
		{"in mixed list", `{"type":"in","child":` + ref("x") + `,"values":[1,{"type":"literal","value":"a","data-type":"string"}]}`, false},
		{"date value", `{"type":"eq","left":` + ref("d") + `,"right":"2022-08-14"}`, false},
		{"date literal", `{"type":"eq","left":` + ref("d") + `,"right":{"type":"literal","value":"2022-08-14","data-type":"date"}}`, false},
		{"NaN string", `{"type":"eq","left":` + ref("x") + `,"right":"NaN"}`, false},
		{
			"inside and/not",
			`{"type":"and","left":{"type":"not","child":{"type":"is-null","child":` + ref("x") + `}},"right":{"type":"gt","left":` + ref("y") + `,"right":1}}`,
			false,
		},
		{"id reference", `{"type":"is-null","child":{"type":"reference","id":1}}`, false},
		{"apply child", `{"type":"is-null","child":{"type":"apply","function":"f","arguments":[]}}`, false},
		{"two references", `{"type":"eq","left":` + ref("x") + `,"right":` + ref("y") + `}`, false},
		{"bare string", `{"type":"is-null","child":"x"}`, false},
		{"in over id", `{"type":"in","child":{"type":"reference","id":1},"values":[1]}`, false},
		{"apply with a list function", `{"type":"eq","left":{"type":"apply","function":["iceberg_functions","if_else"],"arguments":[true,1,2]},"right":1}`, false},
		{"bare constant", `34`, true},
		{"bare string constant", `"a"`, true},
		{"literal", `{"type":"literal","value":34}`, true},
		{"literal with data-type", `{"type":"literal","value":"2022-08-14","data-type":"date"}`, true},
		{"reference by name", ref("x"), true},
		{"reference by id", `{"type":"reference","id":7}`, true},
		{
			"apply with value and predicate arguments",
			`{"type":"apply","function":"if_else","arguments":[{"type":"is-null","child":` + ref("x") + `},1,{"type":"reference","id":2}]}`,
			true,
		},
		{"apply with a one-name list", `{"type":"apply","function":["f"],"arguments":[]}`, true},
		{"apply with an identifier object", `{"type":"apply","function":{"identifier":["f"]},"arguments":[]}`, true},
		{
			"apply with a catalog",
			`{"type":"apply","function":{"catalog":"iceberg_functions","identifier":["ns","bucket"]},"arguments":[]}`,
			true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.value {
				tree, err := parseValueExpr(rawJSON(tt.input))
				require.NoError(t, err)
				out, err := writeValueExpr(tree)
				require.NoError(t, err)
				assert.JSONEq(t, tt.input, string(out))
				again, err := parseValueExpr(out)
				require.NoError(t, err)
				assert.Equal(t, tree, again)

				return
			}

			tree, err := parsePredicate(rawJSON(tt.input))
			require.NoError(t, err)
			out, err := writePredicate(tree)
			require.NoError(t, err)
			assert.JSONEq(t, tt.input, string(out))
			again, err := parsePredicate(out)
			require.NoError(t, err)
			assert.Equal(t, tree, again)
		})
	}
}

func TestWritePredicateRejectsDeprecatedForms(t *testing.T) {
	for name, input := range map[string]string{
		"top level":      `{"type":"is-null","term":"x"}`,
		"under and":      `{"type":"and","left":{"type":"eq","term":"x","value":1},"right":true}`,
		"under not":      `{"type":"not","child":{"type":"in","term":"x","values":[1]}}`,
		"apply argument": `{"type":"is-null","child":{"type":"apply","function":"f","arguments":[{"type":"is-null","term":"x"}]}}`,
	} {
		t.Run(name, func(t *testing.T) {
			tree, err := parsePredicate(rawJSON(input))
			require.NoError(t, err)
			_, err = writePredicate(tree)
			require.ErrorIs(t, err, ErrNotImplemented)
		})
	}
}
