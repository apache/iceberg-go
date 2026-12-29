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
	"math"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMarshalExpressionJSON checks that expressions serialize to the exact JSON
// that Java's ExpressionParser produces.
func TestMarshalExpressionJSON(t *testing.T) {
	tests := []struct {
		name string
		expr iceberg.BooleanExpression
		want string
	}{
		{
			name: "always true",
			expr: iceberg.AlwaysTrue{},
			want: `true`,
		},
		{
			name: "always false",
			expr: iceberg.AlwaysFalse{},
			want: `false`,
		},
		{
			name: "is null",
			expr: iceberg.IsNull(iceberg.Reference("a")),
			want: `{"type":"is-null","term":"a"}`,
		},
		{
			name: "not null",
			expr: iceberg.NotNull(iceberg.Reference("a")),
			want: `{"type":"not-null","term":"a"}`,
		},
		{
			name: "is nan",
			expr: iceberg.IsNaN(iceberg.Reference("f")),
			want: `{"type":"is-nan","term":"f"}`,
		},
		{
			name: "equal int",
			expr: iceberg.EqualTo(iceberg.Reference("name"), int32(25)),
			want: `{"type":"eq","term":"name","value":25}`,
		},
		{
			name: "less than or equal long",
			expr: iceberg.LessThanEqual(iceberg.Reference("c"), int64(50)),
			want: `{"type":"lt-eq","term":"c","value":50}`,
		},
		{
			name: "greater than double",
			expr: iceberg.GreaterThan(iceberg.Reference("d"), float64(3.5)),
			want: `{"type":"gt","term":"d","value":3.5}`,
		},
		{
			name: "whole double keeps a fraction",
			expr: iceberg.EqualTo(iceberg.Reference("d"), float64(1)),
			want: `{"type":"eq","term":"d","value":1.0}`,
		},
		{
			name: "zero float keeps a fraction",
			expr: iceberg.EqualTo(iceberg.Reference("f"), float32(0)),
			want: `{"type":"eq","term":"f","value":0.0}`,
		},
		{
			name: "large double keeps its exponent",
			expr: iceberg.EqualTo(iceberg.Reference("d"), float64(1e21)),
			want: `{"type":"eq","term":"d","value":1e+21}`,
		},
		{
			name: "not equal string",
			expr: iceberg.NotEqualTo(iceberg.Reference("s"), "abc"),
			want: `{"type":"not-eq","term":"s","value":"abc"}`,
		},
		{
			name: "starts with",
			expr: iceberg.StartsWith(iceberg.Reference("s"), "ab"),
			want: `{"type":"starts-with","term":"s","value":"ab"}`,
		},
		{
			name: "not starts with",
			expr: iceberg.NotStartsWith(iceberg.Reference("s"), "ab"),
			want: `{"type":"not-starts-with","term":"s","value":"ab"}`,
		},
		{
			name: "equal bool",
			expr: iceberg.EqualTo(iceberg.Reference("b"), true),
			want: `{"type":"eq","term":"b","value":true}`,
		},
		{
			name: "in ints (sorted)",
			expr: iceberg.IsIn(iceberg.Reference("c"), int32(52), int32(50), int32(51)),
			want: `{"type":"in","term":"c","values":[50,51,52]}`,
		},
		{
			name: "not in strings (sorted)",
			expr: iceberg.NotIn(iceberg.Reference("c"), "two", "one"),
			want: `{"type":"not-in","term":"c","values":["one","two"]}`,
		},
		{
			name: "not",
			expr: iceberg.NewNot(iceberg.GreaterThanEqual(iceberg.Reference("c"), int32(50))),
			want: `{"type":"not","child":{"type":"gt-eq","term":"c","value":50}}`,
		},
		{
			name: "and",
			expr: iceberg.NewAnd(
				iceberg.GreaterThanEqual(iceberg.Reference("c1"), int32(50)),
				iceberg.IsIn(iceberg.Reference("c2"), "one", "two"),
			),
			want: `{"type":"and","left":{"type":"gt-eq","term":"c1","value":50},"right":{"type":"in","term":"c2","values":["one","two"]}}`,
		},
		{
			name: "or with nested and",
			expr: iceberg.NewOr(
				iceberg.NewAnd(
					iceberg.IsIn(iceberg.Reference("c1"), int32(50)),
					iceberg.EqualTo(iceberg.Reference("c2"), "test"),
				),
				iceberg.IsNaN(iceberg.Reference("c3")),
			),
			// c1 IN (50) folds to c1 == 50
			want: `{"type":"or","left":{"type":"and","left":{"type":"eq","term":"c1","value":50},"right":{"type":"eq","term":"c2","value":"test"}},"right":{"type":"is-nan","term":"c3"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := json.Marshal(tt.expr)
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(got))
			// JSONEq is order-insensitive; also assert exact bytes to lock field order.
			assert.Equal(t, tt.want, string(got))
		})
	}
}

// TestMarshalExpressionTypedLiterals checks the wire encoding of the trickier
// literal types against SingleValueParser's format.
func TestMarshalExpressionTypedLiterals(t *testing.T) {
	tests := []struct {
		name string
		lit  any
		want string
	}{
		{"date", mustLit(t, "2022-08-14", iceberg.PrimitiveTypes.Date), `{"type":"eq","term":"d","value":"2022-08-14"}`},
		{"uuid", iceberg.UUIDLiteral(uuid.MustParse("f79c3e09-677c-4bbd-a479-3f349cb785e7")), `{"type":"eq","term":"d","value":"f79c3e09-677c-4bbd-a479-3f349cb785e7"}`},
		{"binary", iceberg.BinaryLiteral([]byte{0x01, 0x02, 0x03}), `{"type":"eq","term":"d","value":"010203"}`},
		{"decimal", mustLit(t, "3.14", iceberg.MustDecimalTypeOf(9, 2)), `{"type":"eq","term":"d","value":"3.14"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lit, ok := tt.lit.(iceberg.Literal)
			require.True(t, ok)
			expr := iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference("d"), lit)
			got, err := json.Marshal(expr)
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

// TestMarshalExpressionTimestamp checks the timestamp and timestamptz wire forms,
// which differ only by the UTC offset and so depend on the bound field type.
func TestMarshalExpressionTimestamp(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 2, Name: "tstz", Type: iceberg.PrimitiveTypes.TimestampTz},
	)
	lit := mustLit(t, "2022-08-14T10:00:00", iceberg.PrimitiveTypes.Timestamp)

	tests := []struct {
		field string
		want  string
	}{
		{"ts", `{"type":"eq","term":"ts","value":"2022-08-14T10:00:00"}`},
		{"tstz", `{"type":"eq","term":"tstz","value":"2022-08-14T10:00:00+00:00"}`},
	}
	for _, tt := range tests {
		t.Run(tt.field, func(t *testing.T) {
			bound, err := iceberg.BindExpr(schema,
				iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference(tt.field), lit), true)
			require.NoError(t, err)
			got, err := json.Marshal(bound)
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))

			// Parse back with the schema to resolve the value via the same type.
			parsed, err := iceberg.ParseExpr(got, schema)
			require.NoError(t, err)
			rebound, err := iceberg.BindExpr(schema, parsed, true)
			require.NoError(t, err)
			assert.Truef(t, bound.Equals(rebound), "want %s, got %s", bound, rebound)
		})
	}
}

// TestMarshalExpressionTimestampSubsecond guards the sub-second round-trip:
// fractional seconds must survive marshal+parse, and the nanosecond types must
// keep all nine digits rather than truncating to microseconds.
func TestMarshalExpressionTimestampSubsecond(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 2, Name: "tstz", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 3, Name: "tsns", Type: iceberg.PrimitiveTypes.TimestampNs},
		iceberg.NestedField{ID: 4, Name: "tstzns", Type: iceberg.PrimitiveTypes.TimestampTzNs},
	)
	tests := []struct {
		field string
		value string
		typ   iceberg.Type
		want  string
	}{
		{"ts", "2022-08-14T10:00:00.123456", iceberg.PrimitiveTypes.Timestamp, `{"type":"eq","term":"ts","value":"2022-08-14T10:00:00.123456"}`},
		{"tstz", "2022-08-14T10:00:00.123456+00:00", iceberg.PrimitiveTypes.TimestampTz, `{"type":"eq","term":"tstz","value":"2022-08-14T10:00:00.123456+00:00"}`},
		{"tsns", "2007-12-03T10:15:30.123456789", iceberg.PrimitiveTypes.TimestampNs, `{"type":"eq","term":"tsns","value":"2007-12-03T10:15:30.123456789"}`},
		{"tstzns", "2007-12-03T10:15:30.123456789+00:00", iceberg.PrimitiveTypes.TimestampTzNs, `{"type":"eq","term":"tstzns","value":"2007-12-03T10:15:30.123456789+00:00"}`},
	}
	for _, tt := range tests {
		t.Run(tt.field, func(t *testing.T) {
			bound, err := iceberg.BindExpr(schema,
				iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference(tt.field), mustLit(t, tt.value, tt.typ)), true)
			require.NoError(t, err)
			got, err := json.Marshal(bound)
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))

			parsed, err := iceberg.ParseExpr(got, schema)
			require.NoError(t, err)
			rebound, err := iceberg.BindExpr(schema, parsed, true)
			require.NoError(t, err)
			assert.Truef(t, bound.Equals(rebound), "want %s, got %s", bound, rebound)
		})
	}
}

// TestMarshalExpressionUnboundTimestamp covers the gap: an unbound timestamp
// predicate has no field type, so it can't be serialized.
func TestMarshalExpressionUnboundTimestamp(t *testing.T) {
	expr := iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference("ts"),
		mustLit(t, "2022-08-14T10:00:00", iceberg.PrimitiveTypes.Timestamp))
	_, err := json.Marshal(expr)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
}

// TestMarshalBoundExpression guards against bound expressions falling through to
// "{}": their MarshalJSON must delegate to the same encoder as the unbound ones.
func TestMarshalBoundExpression(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
	)
	bound, err := iceberg.BindExpr(schema, iceberg.EqualTo(iceberg.Reference("i"), int32(25)), true)
	require.NoError(t, err)

	got, err := json.Marshal(bound)
	require.NoError(t, err)
	assert.Equal(t, `{"type":"eq","term":"i","value":25}`, string(got))
}

// TestMarshalExpressionNonFiniteFloat checks that NaN/Inf bounds are rejected
// rather than producing invalid JSON.
func TestMarshalExpressionNonFiniteFloat(t *testing.T) {
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		expr := iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference("f"), iceberg.Float64Literal(v))
		_, err := json.Marshal(expr)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	}
}

// TestMarshalExpressionExtractNotSerializable proves an extract term errors on JSON
// marshal (both unbound and bound) rather than silently encoding to "term":{}.
func TestMarshalExpressionExtractNotSerializable(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "payload", Type: iceberg.VariantType{}},
	)

	unbound := iceberg.LiteralPredicate(iceberg.OpEQ,
		iceberg.Extract("payload", "$.a", iceberg.PrimitiveTypes.Int64), iceberg.NewLiteral(int64(5)))
	_, err := json.Marshal(unbound)
	require.ErrorIs(t, err, iceberg.ErrExtractNotSerializable)

	bound, err := iceberg.BindExpr(schema, unbound, true)
	require.NoError(t, err)
	_, err = json.Marshal(bound)
	require.ErrorIs(t, err, iceberg.ErrExtractNotSerializable)
}

// TestSanitizeExpressionExtractCollapses proves an unbound extract term collapses to always-true so the sanitized scan-report filter still marshals.
func TestSanitizeExpressionExtractCollapses(t *testing.T) {
	ext := iceberg.Extract("payload", "$.a", iceberg.PrimitiveTypes.Int64)

	sanitized, err := iceberg.SanitizeExpression(
		iceberg.LiteralPredicate(iceberg.OpEQ, ext, iceberg.NewLiteral(int64(5))))
	require.NoError(t, err)
	assert.Equal(t, iceberg.AlwaysTrue{}, sanitized)
	_, err = json.Marshal(sanitized)
	require.NoError(t, err)

	mixed := iceberg.NewAnd(
		iceberg.EqualTo(iceberg.Reference("id"), int32(5)),
		iceberg.LiteralPredicate(iceberg.OpEQ, ext, iceberg.NewLiteral(int64(5))))
	sanitized, err = iceberg.SanitizeExpression(mixed)
	require.NoError(t, err)
	raw, err := json.Marshal(sanitized)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"id"`, "the non-extract predicate survives in the sanitized filter")

	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "payload", Type: iceberg.VariantType{}})
	boundExt, err := iceberg.BindExpr(schema,
		iceberg.LiteralPredicate(iceberg.OpEQ, ext, iceberg.NewLiteral(int64(5))), true)
	require.NoError(t, err)
	sanitizedBound, err := iceberg.SanitizeExpression(boundExt)
	require.NoError(t, err)
	assert.Equal(t, iceberg.AlwaysTrue{}, sanitizedBound)

	negated, err := iceberg.SanitizeExpression(
		iceberg.NewNot(iceberg.LiteralPredicate(iceberg.OpEQ, ext, iceberg.NewLiteral(int64(5)))))
	require.NoError(t, err)
	assert.Equal(t, iceberg.AlwaysTrue{}, negated)

	negatedBound, err := iceberg.SanitizeExpression(iceberg.NewNot(boundExt))
	require.NoError(t, err)
	assert.Equal(t, iceberg.AlwaysTrue{}, negatedBound)
}

func mustLit(t *testing.T, s string, typ iceberg.Type) iceberg.Literal {
	t.Helper()
	lit, err := iceberg.NewLiteral(s).To(typ)
	require.NoError(t, err)

	return lit
}

// TestExpressionRoundTripSchemaless verifies that parsing without a schema
// normalizes literals to their base JSON kind, as the reference does.
func TestExpressionRoundTripSchemaless(t *testing.T) {
	tests := []struct {
		name string
		json string
		want iceberg.BooleanExpression
	}{
		{"true", `true`, iceberg.AlwaysTrue{}},
		{"false", `false`, iceberg.AlwaysFalse{}},
		{"literal true", `{"type":"literal","value":true}`, iceberg.AlwaysTrue{}},
		{"is null", `{"type":"is-null","term":"a"}`, iceberg.IsNull(iceberg.Reference("a"))},
		{"eq long", `{"type":"eq","term":"name","value":25}`, iceberg.EqualTo(iceberg.Reference("name"), int64(25))},
		{"eq double", `{"type":"eq","term":"d","value":3.5}`, iceberg.EqualTo(iceberg.Reference("d"), float64(3.5))},
		{"eq string", `{"type":"not-eq","term":"s","value":"abc"}`, iceberg.NotEqualTo(iceberg.Reference("s"), "abc")},
		{"eq bool", `{"type":"eq","term":"b","value":true}`, iceberg.EqualTo(iceberg.Reference("b"), true)},
		{"in longs", `{"type":"in","term":"c","values":[50,51]}`, iceberg.IsIn(iceberg.Reference("c"), int64(50), int64(51))},
		{
			"and",
			`{"type":"and","left":{"type":"gt-eq","term":"c1","value":50},"right":{"type":"is-nan","term":"c2"}}`,
			iceberg.NewAnd(
				iceberg.GreaterThanEqual(iceberg.Reference("c1"), int64(50)),
				iceberg.IsNaN(iceberg.Reference("c2")),
			),
		},
		{
			"reference object term",
			`{"type":"eq","term":{"type":"reference","term":"name"},"value":25}`,
			iceberg.EqualTo(iceberg.Reference("name"), int64(25)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := iceberg.ParseExpr([]byte(tt.json), nil)
			require.NoError(t, err)
			assert.Truef(t, tt.want.Equals(got), "want %s, got %s", tt.want, got)
		})
	}
}

// TestExpressionRoundTripWithSchema verifies that with a schema, literals are
// parsed into the referenced field's type, giving an identity round-trip.
func TestExpressionRoundTripWithSchema(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "l", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 3, Name: "s", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 4, Name: "b", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 5, Name: "f", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 6, Name: "d", Type: iceberg.PrimitiveTypes.Date},
		iceberg.NestedField{ID: 7, Name: "u", Type: iceberg.PrimitiveTypes.UUID},
		iceberg.NestedField{ID: 8, Name: "bin", Type: iceberg.PrimitiveTypes.Binary},
	)

	exprs := []iceberg.BooleanExpression{
		iceberg.EqualTo(iceberg.Reference("i"), int32(25)),
		iceberg.LessThan(iceberg.Reference("l"), int64(100)),
		iceberg.NotEqualTo(iceberg.Reference("s"), "abc"),
		iceberg.EqualTo(iceberg.Reference("b"), true),
		iceberg.GreaterThanEqual(iceberg.Reference("f"), float64(1.5)),
		iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference("d"), mustLit(t, "2022-08-14", iceberg.PrimitiveTypes.Date)),
		iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference("u"), iceberg.UUIDLiteral(uuid.MustParse("f79c3e09-677c-4bbd-a479-3f349cb785e7"))),
		iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference("bin"), iceberg.BinaryLiteral([]byte{0x01, 0x02, 0x03})),
		iceberg.IsIn(iceberg.Reference("i"), int32(1), int32(2), int32(3)),
		iceberg.NewAnd(
			iceberg.EqualTo(iceberg.Reference("i"), int32(1)),
			iceberg.NewNot(iceberg.IsNull(iceberg.Reference("s"))),
		),
	}

	for _, want := range exprs {
		t.Run(want.String(), func(t *testing.T) {
			data, err := json.Marshal(want)
			require.NoError(t, err)

			got, err := iceberg.ParseExpr(data, schema)
			require.NoError(t, err)
			assert.Truef(t, want.Equals(got), "want %s, got %s", want, got)
		})
	}
}

func TestUnmarshalExpressionErrors(t *testing.T) {
	tests := []struct {
		name string
		json string
	}{
		{"empty", ``},
		{"unknown type", `{"type":"bogus","term":"a"}`},
		{"unary with value", `{"type":"is-null","term":"a","value":1}`},
		{"literal missing value", `{"type":"eq","term":"a"}`},
		{"in missing values", `{"type":"in","term":"a"}`},
		{"missing term", `{"type":"eq","value":1}`},
		{"literal with stray values", `{"type":"eq","term":"a","value":1,"values":[1,2]}`},
		{"set with stray value", `{"type":"in","term":"a","values":[1],"value":1}`},
		{"literal null value", `{"type":"literal","value":null}`},
		{"literal node missing value", `{"type":"literal"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := iceberg.ParseExpr([]byte(tt.json), nil)
			require.Error(t, err)
		})
	}
}

func TestUnmarshalBooleanExpressionRejectsTrailingData(t *testing.T) {
	for _, input := range []string{
		`true false`,
		`false null`,
		`true{}`,
		`false garbage`,
	} {
		t.Run(input, func(t *testing.T) {
			_, err := iceberg.ParseExpr([]byte(input), nil)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		})
	}
}

// TestExpressionTransformTermRoundTrip covers a residual filter whose term is a
// partition transform, e.g. a Java server's bucket[100](id) <= 50.
func TestExpressionTransformTermRoundTrip(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
	)
	data := []byte(`{"type":"lt-eq","term":{"type":"transform","transform":"bucket[100]","term":"id"},"value":50}`)

	parsed, err := iceberg.ParseExpr(data, schema)
	require.NoError(t, err)

	// The parsed term resolves the transform's result type against the schema.
	want := iceberg.LiteralPredicate(iceberg.OpLTEQ,
		iceberg.NewUnboundTransform(iceberg.BucketTransform{NumBuckets: 100}, iceberg.Reference("id")),
		iceberg.Int32Literal(50))

	// And serializes back to the same wire form.
	got, err := json.Marshal(want)
	require.NoError(t, err)
	assert.JSONEq(t, string(data), string(got))

	reparsed, err := iceberg.ParseExpr(got, schema)
	require.NoError(t, err)
	assert.Truef(t, parsed.Equals(reparsed), "want %s, got %s", parsed, reparsed)

	// Transform terms bind like regular terms and can be evaluated against rows.
	bound, err := iceberg.BindExpr(schema, parsed, true)
	require.NoError(t, err)
	assert.IsType(t, iceberg.PrimitiveTypes.Int32, bound.(iceberg.BoundPredicate).Term().Type())

	transform := iceberg.BucketTransform{NumBuckets: 100}
	bucketed := transform.Apply(iceberg.Optional[iceberg.Literal]{
		Valid: true,
		Val:   iceberg.Int32Literal(7),
	})
	bucketedValue := bucketed.Val.(iceberg.TypedLiteral[int32]).Value()
	eval, err := iceberg.ExpressionEvaluator(schema, iceberg.EqualTo(
		iceberg.NewUnboundTransform(transform, iceberg.Reference("id")), bucketedValue), true)
	require.NoError(t, err)
	matched, err := eval(rowOf(int32(7)))
	require.NoError(t, err)
	assert.True(t, matched)
}

// TestUnboundTransformBind checks the transform term itself binds to a
// BoundTransform with the transform's result type.
func TestUnboundTransformBind(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
	)
	term := iceberg.NewUnboundTransform(iceberg.BucketTransform{NumBuckets: 100}, iceberg.Reference("id"))
	bound, err := term.Bind(schema, true)
	require.NoError(t, err)
	assert.True(t, bound.Type().Equals(iceberg.PrimitiveTypes.Int32))
}

func TestTransformTermPointerEqualityAndProjection(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
	)
	transform := &iceberg.BucketTransform{NumBuckets: 16}
	pointerTerm := iceberg.NewUnboundTransform(transform, iceberg.Reference("id"))
	valueTerm := iceberg.NewUnboundTransform(iceberg.BucketTransform{NumBuckets: 16}, iceberg.Reference("id"))

	assert.True(t, pointerTerm.Equals(pointerTerm))
	assert.True(t, pointerTerm.Equals(valueTerm))
	assert.True(t, valueTerm.Equals(pointerTerm))

	bound, err := iceberg.BindExpr(schema, iceberg.EqualTo(pointerTerm, int32(1)), true)
	require.NoError(t, err)
	assert.True(t, bound.Equals(bound))

	predicate, ok := bound.(iceberg.BoundPredicate)
	require.True(t, ok)
	projected, err := transform.Project("id_bucket", predicate)
	require.NoError(t, err)
	require.NotNil(t, projected)
	assert.True(t, iceberg.EqualTo(iceberg.Reference("id_bucket"), int32(1)).Equals(projected))
}

func TestUnboundTransformBindRejectsNilTransform(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
	)
	tests := []struct {
		name      string
		transform iceberg.Transform
	}{
		{name: "nil interface", transform: nil},
		{name: "typed nil pointer", transform: (*iceberg.BucketTransform)(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			term := iceberg.NewUnboundTransform(tt.transform, iceberg.Reference("id"))

			bound, err := term.Bind(schema, true)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, "transform cannot be nil")
			assert.Nil(t, bound)
		})
	}
}

func TestUnboundTransformNilTransformMethodsAreSafe(t *testing.T) {
	tests := []struct {
		name      string
		transform iceberg.Transform
	}{
		{name: "nil interface", transform: nil},
		{name: "typed nil pointer", transform: (*iceberg.BucketTransform)(nil)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			term := iceberg.NewUnboundTransform(tt.transform, iceberg.Reference("id"))

			assert.NotPanics(t, func() { _ = term.String() })
			assert.True(t, term.Equals(term))

			_, err := json.Marshal(term)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, "transform cannot be nil")
		})
	}
}

// TestUnmarshalExpressionTransformTermInvalid rejects an invalid transform
// string rather than panicking or binding nonsense.
func TestUnmarshalExpressionTransformTermInvalid(t *testing.T) {
	_, err := iceberg.ParseExpr(
		[]byte(`{"type":"eq","term":{"type":"transform","transform":"bucket[0]","term":"id"},"value":1}`), nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "cannot parse transform term")
}

// An unknown transform parses fine, but a filter expression over one can't be
// evaluated, so the term is rejected rather than silently mis-bound.
func TestUnmarshalExpressionTransformTermUnknown(t *testing.T) {
	_, err := iceberg.ParseExpr(
		[]byte(`{"type":"eq","term":{"type":"transform","transform":"custom_transform[42]","term":"id"},"value":1}`), nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "unknown transform in expression term")
}

// TestUnmarshalExpressionLiteralWrapper checks that a predicate value wrapped as
// {"type":"literal","value":...}, as the spec's JSON grammar allows, parses the
// same as the bare value.
func TestUnmarshalExpressionLiteralWrapper(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "d", Type: iceberg.PrimitiveTypes.Date},
	)

	tests := []struct {
		name    string
		schema  *iceberg.Schema
		wrapped string
		bare    string
	}{
		{
			"value takes the field type", schema,
			`{"type":"eq","term":"d","value":{"type":"literal","value":"2022-08-14"}}`,
			`{"type":"eq","term":"d","value":"2022-08-14"}`,
		},
		{
			"data-type is ignored", schema,
			`{"type":"eq","term":"d","value":{"type":"literal","value":"2022-08-14","data-type":"string"}}`,
			`{"type":"eq","term":"d","value":"2022-08-14"}`,
		},
		{
			"values mix wrapped and bare", schema,
			`{"type":"in","term":"i","values":[{"type":"literal","value":1},2]}`,
			`{"type":"in","term":"i","values":[1,2]}`,
		},
		{
			"schema-less value", nil,
			`{"type":"lt","term":"x","value":{"type":"literal","value":5}}`,
			`{"type":"lt","term":"x","value":5}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want, err := iceberg.ParseExpr([]byte(tt.bare), tt.schema)
			require.NoError(t, err)
			got, err := iceberg.ParseExpr([]byte(tt.wrapped), tt.schema)
			require.NoError(t, err)
			assert.Truef(t, want.Equals(got), "want %s, got %s", want, got)
		})
	}
}

func TestUnmarshalExpressionLiteralWrapperErrors(t *testing.T) {
	for name, value := range map[string]string{
		"not a literal": `{"type":"reference","term":"a"}`,
		"missing type":  `{"value":1}`,
		"missing value": `{"type":"literal"}`,
		"null value":    `{"type":"literal","value":null}`,
		"nested":        `{"type":"literal","value":{"type":"literal","value":1}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := iceberg.ParseExpr([]byte(`{"type":"eq","term":"a","value":`+value+`}`), nil)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		})
	}
}

// TestUnmarshalExpressionDeprecatedLiteralsObject checks that the deprecated
// set form reads a literals object, decoding with its data-type when there is
// no schema.
func TestUnmarshalExpressionDeprecatedLiteralsObject(t *testing.T) {
	got, err := iceberg.ParseExpr([]byte(`{"type":"in","term":"a","values":{"type":"literals","values":[1,2],"data-type":"int"}}`), nil)
	require.NoError(t, err)
	want := iceberg.IsIn(iceberg.Reference("a"), int32(1), int32(2))
	assert.Truef(t, want.Equals(got), "want %s, got %s", want, got)
}

// TestUnmarshalExpressionFixedLength rejects a fixed value whose decoded length
// doesn't match the column's declared length.
func TestUnmarshalExpressionFixedLength(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "f", Type: iceberg.MustFixedTypeOf(4)},
	)
	_, err := iceberg.ParseExpr([]byte(`{"type":"eq","term":"f","value":"0102"}`), schema)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
}

// TestUnmarshalExpressionCaseSensitive checks that ParseExpr resolves field
// names case-sensitively, since REST field names are authoritative.
func TestUnmarshalExpressionCaseSensitive(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
	)
	_, err := iceberg.ParseExpr([]byte(`{"type":"eq","term":"ID","value":1}`), schema)
	require.Error(t, err)
}

// A leaf name can resolve successfully to the wrong top-level field, silently
// changing a remote filter. Preserve the schema-qualified name when binding.
func TestMarshalBoundNestedReferencePreservesPath(t *testing.T) {
	t.Parallel()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "Nested", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "Value", Type: iceberg.PrimitiveTypes.Int32},
		)},
		iceberg.NestedField{ID: 3, Name: "Value", Type: iceberg.PrimitiveTypes.Int32},
	)
	ref := iceberg.Reference("nested.value")
	for _, tc := range []struct {
		name string
		expr iceberg.BooleanExpression
		want string
	}{
		{"unary", iceberg.IsNull(ref), `{"type":"is-null","term":"Nested.Value"}`},
		{"literal", iceberg.EqualTo(ref, int32(7)), `{"type":"eq","term":"Nested.Value","value":7}`},
		{"set", iceberg.IsIn(ref, int32(7), int32(8)), `{"type":"in","term":"Nested.Value","values":[7,8]}`},
		{
			"transform", iceberg.EqualTo(iceberg.NewUnboundTransform(iceberg.BucketTransform{NumBuckets: 16}, ref), int32(7)),
			`{"type":"eq","term":{"type":"transform","transform":"bucket[16]","term":"Nested.Value"},"value":7}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound, err := iceberg.BindExpr(schema, tc.expr, false)
			require.NoError(t, err)
			assert.Equal(t, "Value", bound.(iceberg.BoundPredicate).Ref().Field().Name)
			encoded, err := json.Marshal(bound)
			require.NoError(t, err)
			assert.JSONEq(t, tc.want, string(encoded))
			parsed, err := iceberg.ParseExpr(encoded, schema)
			require.NoError(t, err)
			rebound, err := iceberg.BindExpr(schema, parsed, true)
			require.NoError(t, err)
			assert.True(t, bound.Equals(rebound), "the round trip must retain the nested field ID")
			assert.Equal(t, 2, rebound.(iceberg.BoundPredicate).Ref().Field().ID)
		})
	}
}

func TestUnboundTransformRejectsWrappedReference(t *testing.T) {
	t.Parallel()
	// External wrappers can embed Reference, but binding
	// rejects them before they can reach BoundTransform.MarshalJSON.
	type wrappedReference struct {
		iceberg.Reference
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "Nested", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "Value", Type: iceberg.PrimitiveTypes.Int32},
		)},
	)
	term := iceberg.NewUnboundTransform(iceberg.BucketTransform{NumBuckets: 16},
		wrappedReference{iceberg.Reference("Nested.Value")})
	_, err := term.Bind(schema, true)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "transform terms must wrap a direct reference")
}

// TestUnmarshalExpressionSpecForms checks that the predicate forms of the
// expressions spec's JSON grammar parse the same as their deprecated twins.
func TestUnmarshalExpressionSpecForms(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "d", Type: iceberg.PrimitiveTypes.Date},
	)

	tests := []struct {
		name       string
		schema     *iceberg.Schema
		spec       string
		deprecated string
	}{
		{"is-null", nil, `{"type":"is-null","child":{"type":"reference","name":"x"}}`, `{"type":"is-null","term":"x"}`},
		{"not-null", nil, `{"type":"not-null","child":{"type":"reference","name":"x"}}`, `{"type":"not-null","term":"x"}`},
		{"is-nan", nil, `{"type":"is-nan","child":{"type":"reference","name":"x"}}`, `{"type":"is-nan","term":"x"}`},
		{"not-nan", nil, `{"type":"not-nan","child":{"type":"reference","name":"x"}}`, `{"type":"not-nan","term":"x"}`},
		{"lt", nil, `{"type":"lt","left":{"type":"reference","name":"x"},"right":5}`, `{"type":"lt","term":"x","value":5}`},
		{"lt-eq", nil, `{"type":"lt-eq","left":{"type":"reference","name":"x"},"right":5}`, `{"type":"lt-eq","term":"x","value":5}`},
		{"gt", nil, `{"type":"gt","left":{"type":"reference","name":"x"},"right":5}`, `{"type":"gt","term":"x","value":5}`},
		{"gt-eq", nil, `{"type":"gt-eq","left":{"type":"reference","name":"x"},"right":5}`, `{"type":"gt-eq","term":"x","value":5}`},
		{"eq", nil, `{"type":"eq","left":{"type":"reference","name":"x"},"right":"a"}`, `{"type":"eq","term":"x","value":"a"}`},
		{"not-eq", nil, `{"type":"not-eq","left":{"type":"reference","name":"x"},"right":1.5}`, `{"type":"not-eq","term":"x","value":1.5}`},
		{"starts-with", nil, `{"type":"starts-with","left":{"type":"reference","name":"x"},"right":"ab"}`, `{"type":"starts-with","term":"x","value":"ab"}`},
		{"not-starts-with", nil, `{"type":"not-starts-with","left":{"type":"reference","name":"x"},"right":"ab"}`, `{"type":"not-starts-with","term":"x","value":"ab"}`},
		{
			"right as literal", nil,
			`{"type":"eq","left":{"type":"reference","name":"x"},"right":{"type":"literal","value":true}}`,
			`{"type":"eq","term":"x","value":true}`,
		},
		{"in list", nil, `{"type":"in","child":{"type":"reference","name":"x"},"values":[1,2]}`, `{"type":"in","term":"x","values":[1,2]}`},
		{"not-in list", nil, `{"type":"not-in","child":{"type":"reference","name":"x"},"values":["a","b"]}`, `{"type":"not-in","term":"x","values":["a","b"]}`},
		{
			"in literals", nil,
			`{"type":"in","child":{"type":"reference","name":"x"},"values":{"type":"literals","values":[1,2],"data-type":"long"}}`,
			`{"type":"in","term":"x","values":[1,2]}`,
		},
		{
			"not-in literals", nil,
			`{"type":"not-in","child":{"type":"reference","name":"x"},"values":{"type":"literals","values":["a"]}}`,
			`{"type":"not-in","term":"x","values":["a"]}`,
		},
		{
			"value takes the field type", schema,
			`{"type":"eq","left":{"type":"reference","name":"d"},"right":"2022-08-14"}`,
			`{"type":"eq","term":"d","value":"2022-08-14"}`,
		},
		{
			"literals take the field type", schema,
			`{"type":"in","child":{"type":"reference","name":"i"},"values":{"type":"literals","values":[1,2],"data-type":"string"}}`,
			`{"type":"in","term":"i","values":[1,2]}`,
		},
		{
			"inside and/not", nil,
			`{"type":"and","left":{"type":"not","child":{"type":"is-null","child":{"type":"reference","name":"x"}}},"right":{"type":"gt","left":{"type":"reference","name":"y"},"right":1}}`,
			`{"type":"and","left":{"type":"not","child":{"type":"is-null","term":"x"}},"right":{"type":"gt","term":"y","value":1}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want, err := iceberg.ParseExpr([]byte(tt.deprecated), tt.schema)
			require.NoError(t, err)
			got, err := iceberg.ParseExpr([]byte(tt.spec), tt.schema)
			require.NoError(t, err)
			assert.Truef(t, want.Equals(got), "want %s, got %s", want, got)
		})
	}

	t.Run("date literal", func(t *testing.T) {
		got, err := iceberg.ParseExpr([]byte(`{"type":"eq","left":{"type":"reference","name":"d"},"right":"2022-08-14"}`), schema)
		require.NoError(t, err)
		want := iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference("d"), mustLit(t, "2022-08-14", iceberg.PrimitiveTypes.Date))
		assert.Truef(t, want.Equals(got), "want %s, got %s", want, got)
	})
}

// TestUnmarshalExpressionSpecFormsNotImplemented checks that forms the grammar
// allows but the predicate model can't hold report ErrNotImplemented, and that
// malformed input is still ErrInvalidArgument.
func TestUnmarshalExpressionSpecFormsNotImplemented(t *testing.T) {
	for name, input := range map[string]string{
		"id reference":    `{"type":"is-null","child":{"type":"reference","id":1}}`,
		"apply child":     `{"type":"is-null","child":{"type":"apply","function":"f","arguments":[]}}`,
		"literal on left": `{"type":"lt","left":5,"right":{"type":"reference","name":"x"}}`,
		"two references":  `{"type":"eq","left":{"type":"reference","name":"x"},"right":{"type":"reference","name":"y"}}`,
		"bare string":     `{"type":"is-null","child":"x"}`,
		"in over id":      `{"type":"in","child":{"type":"reference","id":1},"values":[1]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := iceberg.ParseExpr([]byte(input), nil)
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
		})
	}

	for name, input := range map[string]string{
		"term and child":     `{"type":"is-null","term":"x","child":{"type":"reference","name":"x"}}`,
		"missing right":      `{"type":"eq","left":{"type":"reference","name":"x"}}`,
		"left with value":    `{"type":"eq","left":{"type":"reference","name":"x"},"right":1,"value":1}`,
		"in missing values":  `{"type":"in","child":{"type":"reference","name":"x"}}`,
		"wrapped literals":   `{"type":"in","child":{"type":"reference","name":"x"},"values":{"type":"literals","values":[{"type":"literal","value":1}]}}`,
		"transform child":    `{"type":"is-null","child":{"type":"transform","transform":"identity","term":"x"}}`,
		"nameless reference": `{"type":"is-null","child":{"type":"reference"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := iceberg.ParseExpr([]byte(input), nil)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.NotErrorIs(t, err, iceberg.ErrNotImplemented)
		})
	}
}
