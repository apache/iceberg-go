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
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ExampleVisitor struct {
	visitHistory []string
}

func (e *ExampleVisitor) VisitTrue() []string {
	e.visitHistory = append(e.visitHistory, "TRUE")

	return e.visitHistory
}

func (e *ExampleVisitor) VisitFalse() []string {
	e.visitHistory = append(e.visitHistory, "FALSE")

	return e.visitHistory
}

func (e *ExampleVisitor) VisitNot([]string) []string {
	e.visitHistory = append(e.visitHistory, "NOT")

	return e.visitHistory
}

func (e *ExampleVisitor) VisitAnd(_, _ []string) []string {
	e.visitHistory = append(e.visitHistory, "AND")

	return e.visitHistory
}

func (e *ExampleVisitor) VisitOr(_, _ []string) []string {
	e.visitHistory = append(e.visitHistory, "OR")

	return e.visitHistory
}

func (e *ExampleVisitor) VisitUnbound(pred iceberg.UnboundPredicate) []string {
	e.visitHistory = append(e.visitHistory, strings.ToUpper(pred.Op().String()))

	return e.visitHistory
}

func (e *ExampleVisitor) VisitBound(pred iceberg.BoundPredicate) []string {
	e.visitHistory = append(e.visitHistory, strings.ToUpper(pred.Op().String()))

	return e.visitHistory
}

type FooBoundExprVisitor struct {
	ExampleVisitor
}

func (e *FooBoundExprVisitor) VisitBound(pred iceberg.BoundPredicate) []string {
	return iceberg.VisitBoundPredicate(pred, e)
}

func (e *FooBoundExprVisitor) VisitUnbound(pred iceberg.UnboundPredicate) []string {
	panic("found unbound predicate when evaluating")
}

func (e *FooBoundExprVisitor) VisitIn(iceberg.BoundTerm, iceberg.Set[iceberg.Literal]) []string {
	e.visitHistory = append(e.visitHistory, "IN")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitNotIn(iceberg.BoundTerm, iceberg.Set[iceberg.Literal]) []string {
	e.visitHistory = append(e.visitHistory, "NOT_IN")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitIsNan(iceberg.BoundTerm) []string {
	e.visitHistory = append(e.visitHistory, "IS_NAN")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitNotNan(iceberg.BoundTerm) []string {
	e.visitHistory = append(e.visitHistory, "NOT_NAN")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitIsNull(iceberg.BoundTerm) []string {
	e.visitHistory = append(e.visitHistory, "IS_NULL")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitNotNull(iceberg.BoundTerm) []string {
	e.visitHistory = append(e.visitHistory, "NOT_NULL")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitEqual(iceberg.BoundTerm, iceberg.Literal) []string {
	e.visitHistory = append(e.visitHistory, "EQUAL")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitNotEqual(iceberg.BoundTerm, iceberg.Literal) []string {
	e.visitHistory = append(e.visitHistory, "NOT_EQUAL")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitGreaterEqual(iceberg.BoundTerm, iceberg.Literal) []string {
	e.visitHistory = append(e.visitHistory, "GREATER_THAN_OR_EQUAL")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitGreater(iceberg.BoundTerm, iceberg.Literal) []string {
	e.visitHistory = append(e.visitHistory, "GREATER_THAN")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitLessEqual(iceberg.BoundTerm, iceberg.Literal) []string {
	e.visitHistory = append(e.visitHistory, "LESS_THAN_OR_EQUAL")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitLess(iceberg.BoundTerm, iceberg.Literal) []string {
	e.visitHistory = append(e.visitHistory, "LESS_THAN")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitStartsWith(iceberg.BoundTerm, iceberg.Literal) []string {
	e.visitHistory = append(e.visitHistory, "STARTS_WITH")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitNotStartsWith(iceberg.BoundTerm, iceberg.Literal) []string {
	e.visitHistory = append(e.visitHistory, "NOT_STARTS_WITH")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitBBoxIntersects(iceberg.BoundTerm, iceberg.BoundingBox) []string {
	e.visitHistory = append(e.visitHistory, "BBOX_INTERSECTS")

	return e.visitHistory
}

func (e *FooBoundExprVisitor) VisitBBoxNotIntersects(iceberg.BoundTerm, iceberg.BoundingBox) []string {
	e.visitHistory = append(e.visitHistory, "BBOX_NOT_INTERSECTS")

	return e.visitHistory
}

func TestBooleanExprVisitor(t *testing.T) {
	expr := iceberg.NewAnd(
		iceberg.NewOr(
			iceberg.NewNot(iceberg.EqualTo(iceberg.Reference("a"), int32(1))),
			iceberg.NewNot(iceberg.NotEqualTo(iceberg.Reference("b"), int32(0))),
			iceberg.EqualTo(iceberg.Reference("a"), int32(1)),
			iceberg.NotEqualTo(iceberg.Reference("b"), int32(0)),
		),
		iceberg.NewNot(iceberg.EqualTo(iceberg.Reference("a"), int32(1))),
		iceberg.NotEqualTo(iceberg.Reference("b"), int32(0)))

	visitor := ExampleVisitor{visitHistory: make([]string, 0)}
	result, err := iceberg.VisitExpr(expr, &visitor)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"EQUAL",
		"NOT",
		"NOTEQUAL",
		"NOT",
		"OR",
		"EQUAL",
		"OR",
		"NOTEQUAL",
		"OR",
		"EQUAL",
		"NOT",
		"AND",
		"NOTEQUAL",
		"AND",
	}, result)
}

type evaluatorVisitor struct {
	values  map[string]bool
	visited []string
}

func (e *evaluatorVisitor) VisitTrue() bool {
	e.visited = append(e.visited, "true")

	return true
}

func (e *evaluatorVisitor) VisitFalse() bool {
	e.visited = append(e.visited, "false")

	return false
}

func (e *evaluatorVisitor) VisitNot(child bool) bool { return !child }

func (e *evaluatorVisitor) VisitAnd(left, right bool) bool {
	e.visited = append(e.visited, "and")

	return left && right
}

func (e *evaluatorVisitor) VisitOr(left, right bool) bool {
	e.visited = append(e.visited, "or")

	return left || right
}

func (e *evaluatorVisitor) VisitUnbound(pred iceberg.UnboundPredicate) bool {
	ref := pred.Term().(iceberg.Reference)
	e.visited = append(e.visited, string(ref))

	return e.values[string(ref)]
}

func (*evaluatorVisitor) VisitBound(iceberg.BoundPredicate) bool {
	panic("unexpected bound predicate")
}

func TestVisitExprEvaluatorShortCircuits(t *testing.T) {
	tests := []struct {
		name    string
		expr    iceberg.BooleanExpression
		values  map[string]bool
		result  bool
		visited []string
	}{
		{
			name: "and when left is false",
			expr: iceberg.NewAnd(
				iceberg.EqualTo(iceberg.Reference("left"), int32(1)),
				iceberg.EqualTo(iceberg.Reference("right"), int32(1))),
			values:  map[string]bool{"left": false, "right": true},
			result:  false,
			visited: []string{"left", "false"},
		},
		{
			name: "or when left is true",
			expr: iceberg.NewOr(
				iceberg.EqualTo(iceberg.Reference("left"), int32(1)),
				iceberg.EqualTo(iceberg.Reference("right"), int32(1))),
			values:  map[string]bool{"left": true, "right": false},
			result:  true,
			visited: []string{"left", "true"},
		},
		{
			name: "and when left is true",
			expr: iceberg.NewAnd(
				iceberg.EqualTo(iceberg.Reference("left"), int32(1)),
				iceberg.EqualTo(iceberg.Reference("right"), int32(1))),
			values:  map[string]bool{"left": true, "right": false},
			result:  false,
			visited: []string{"left", "right", "and"},
		},
		{
			name: "or when left is false",
			expr: iceberg.NewOr(
				iceberg.EqualTo(iceberg.Reference("left"), int32(1)),
				iceberg.EqualTo(iceberg.Reference("right"), int32(1))),
			values:  map[string]bool{"left": false, "right": true},
			result:  true,
			visited: []string{"left", "right", "or"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			visitor := &evaluatorVisitor{values: tt.values}
			result, err := iceberg.VisitExprEvaluator(tt.expr, visitor)
			require.NoError(t, err)
			assert.Equal(t, tt.result, result)
			assert.Equal(t, tt.visited, visitor.visited)
		})
	}
}

func TestBindVisitorAlready(t *testing.T) {
	bound, err := iceberg.EqualTo(iceberg.Reference("foo"), "hello").
		Bind(tableSchemaSimple, false)
	require.NoError(t, err)

	_, err = iceberg.BindExpr(tableSchemaSimple, bound, true)
	assert.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.ErrorContains(t, err, "found already bound predicate: BoundEqual(term=BoundReference(field=1: foo: optional string, accessor=Accessor(position=0, inner=<nil>)), literal=hello)")
}

func TestAlwaysExprBinding(t *testing.T) {
	tests := []struct {
		expr     iceberg.BooleanExpression
		expected iceberg.BooleanExpression
	}{
		{iceberg.AlwaysTrue{}, iceberg.AlwaysTrue{}},
		{iceberg.AlwaysFalse{}, iceberg.AlwaysFalse{}},
		{iceberg.NewAnd(iceberg.AlwaysTrue{}, iceberg.AlwaysFalse{}), iceberg.AlwaysFalse{}},
		{iceberg.NewOr(iceberg.AlwaysTrue{}, iceberg.AlwaysFalse{}), iceberg.AlwaysTrue{}},
	}

	for _, tt := range tests {
		t.Run(tt.expr.String(), func(t *testing.T) {
			bound, err := iceberg.BindExpr(tableSchemaSimple, tt.expr, true)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, bound)
		})
	}
}

func TestTranslateColumnNamesMissingFieldInitialDefault(t *testing.T) {
	ref := iceberg.Reference("missing_col")
	tests := []struct {
		name     string
		field    iceberg.NestedField
		expr     iceberg.BooleanExpression
		expected iceberg.BooleanExpression
	}{
		{
			name: "matching equality",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Int32,
				InitialDefault: float64(42),
			},
			expr:     iceberg.EqualTo(ref, int32(42)),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "mismatching equality",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Int32,
				InitialDefault: float64(42),
			},
			expr:     iceberg.EqualTo(ref, int32(7)),
			expected: iceberg.AlwaysFalse{},
		},
		{
			name: "matching set",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Int32,
				InitialDefault: float64(42),
			},
			expr:     iceberg.IsIn(ref, int32(7), int32(42)),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "is null with non-null default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Int32,
				InitialDefault: float64(42),
			},
			expr:     iceberg.IsNull(ref),
			expected: iceberg.AlwaysFalse{},
		},
		{
			name: "not null with non-null default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Int32,
				InitialDefault: float64(42),
			},
			expr:     iceberg.NotNull(ref),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching binary metadata default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Binary,
				InitialDefault: "000102ff",
			},
			expr:     iceberg.EqualTo(ref, []byte{0, 1, 2, 0xff}),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching fixed metadata default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.MustFixedTypeOf(3),
				InitialDefault: "010203",
			},
			expr:     iceberg.EqualTo(ref, []byte{1, 2, 3}),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching legacy base64 metadata default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Binary,
				InitialDefault: "AAEC/w==",
			},
			expr:     iceberg.EqualTo(ref, []byte{0, 1, 2, 0xff}),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching native byte default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.MustFixedTypeOf(3),
				InitialDefault: []byte{1, 2, 3},
			},
			expr:     iceberg.EqualTo(ref, []byte{1, 2, 3}),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching numeric date default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Date,
				InitialDefault: iceberg.Date(1),
			},
			expr:     iceberg.EqualTo(ref, iceberg.Date(1)),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching ISO date default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Date,
				InitialDefault: "1970-01-02",
			},
			expr:     iceberg.EqualTo(ref, iceberg.Date(1)),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching timestamp metadata default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Timestamp,
				InitialDefault: "1970-01-01T00:00:00.000001",
			},
			expr:     iceberg.EqualTo(ref, iceberg.Timestamp(1)),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching boolean metadata default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Bool,
				InitialDefault: true,
			},
			expr:     iceberg.EqualTo(ref, true),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching UUID metadata default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.UUID,
				InitialDefault: "f79c3e09-677c-4bbd-a479-512f87f77acf",
			},
			expr:     iceberg.EqualTo(ref, "f79c3e09-677c-4bbd-a479-512f87f77acf"),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "matching decimal metadata default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.MustDecimalTypeOf(9, 2),
				InitialDefault: "12.34",
			},
			expr:     iceberg.EqualTo(ref, "12.34"),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "is null without default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Int32,
			},
			expr:     iceberg.IsNull(ref),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "equality without default",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Int32,
			},
			expr:     iceberg.EqualTo(ref, int32(42)),
			expected: iceberg.AlwaysFalse{},
		},
		{
			name: "geometry default fails open",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.GeometryType{},
				InitialDefault: "POINT (30 10)",
			},
			expr:     iceberg.IsNull(ref),
			expected: iceberg.AlwaysTrue{},
		},
		{
			name: "geography default fails open",
			field: iceberg.NestedField{
				ID: 2, Name: "missing_col", Type: iceberg.GeographyType{},
				InitialDefault: "POINT (30 10)",
			},
			expr:     iceberg.NotNull(ref),
			expected: iceberg.AlwaysTrue{},
		},
	}

	fileSchema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "existing_col", Type: iceberg.PrimitiveTypes.String},
	)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bound, err := iceberg.BindExpr(iceberg.NewSchema(1, tt.field), tt.expr, true)
			require.NoError(t, err)

			translated, err := iceberg.TranslateColumnNames(bound, fileSchema)
			require.NoError(t, err)
			assert.Truef(t, translated.Equals(tt.expected), "expected %s, got %s", tt.expected, translated)
		})
	}
}

func TestTranslateColumnNamesInitialDefaultErrorContext(t *testing.T) {
	field := iceberg.NestedField{
		ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Binary,
		InitialDefault: "GG",
	}
	bound, err := iceberg.BindExpr(
		iceberg.NewSchema(1, field),
		iceberg.EqualTo(iceberg.Reference("missing_col"), []byte{1}),
		true,
	)
	require.NoError(t, err)

	_, err = iceberg.TranslateColumnNames(bound, iceberg.NewSchema(1))
	require.ErrorContains(t, err, `initial-default for column "missing_col" (id 2)`)
	require.ErrorContains(t, err, "invalid hex")
}

// The {"type":"literal","value":...} wrapper belongs to the expression grammar
// only. A field default uses the spec's single-value JSON, which has no wrapper,
// so a wrapped default is malformed and must not be read as its inner value.
func TestTranslateColumnNamesRejectsWrappedInitialDefault(t *testing.T) {
	field := iceberg.NestedField{
		ID: 2, Name: "missing_col", Type: iceberg.PrimitiveTypes.Int32,
		InitialDefault: map[string]any{"type": "literal", "value": float64(42)},
	}
	bound, err := iceberg.BindExpr(
		iceberg.NewSchema(1, field),
		iceberg.EqualTo(iceberg.Reference("missing_col"), int32(42)),
		true,
	)
	require.NoError(t, err)

	_, err = iceberg.TranslateColumnNames(bound, iceberg.NewSchema(1))
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, `initial-default for column "missing_col" (id 2)`)
}

func TestTranslateColumnNamesNestedInitialDefaultDoesNotAssumeParentPresent(t *testing.T) {
	currentSchema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "location", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{
				ID: 3, Name: "country", Type: iceberg.PrimitiveTypes.String,
				InitialDefault: "US",
			},
		),
	})
	fileSchema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "location", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
		),
	})

	for _, expr := range []struct {
		name        string
		filter      iceberg.BooleanExpression
		invalidFold iceberg.BooleanExpression
	}{
		{
			name:        "matching default",
			filter:      iceberg.EqualTo(iceberg.Reference("location.country"), "US"),
			invalidFold: iceberg.AlwaysTrue{},
		},
		{
			name:        "is null",
			filter:      iceberg.IsNull(iceberg.Reference("location.country")),
			invalidFold: iceberg.AlwaysFalse{},
		},
	} {
		t.Run(expr.name, func(t *testing.T) {
			bound, err := iceberg.BindExpr(currentSchema, expr.filter, true)
			require.NoError(t, err)

			translated, err := iceberg.TranslateColumnNames(bound, fileSchema)
			require.NoError(t, err)
			require.False(t, translated.Equals(expr.invalidFold),
				"a nested default is not constant when its parent can be null")
		})
	}
}

// TestTranslateColumnNamesMissingColumnIsNull checks that a predicate over a
// column absent from the file, with no initial default, folds as it would for
// a stored null: IsNull and NotNaN match, every other predicate does not.
func TestTranslateColumnNamesMissingColumnIsNull(t *testing.T) {
	currentSchema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 3, Name: "payload", Type: iceberg.VariantType{}},
	)
	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	x := iceberg.Reference("x")
	extracted := iceberg.Extract("payload", "$.v", iceberg.PrimitiveTypes.Float64)

	for _, tt := range []struct {
		name     string
		expr     iceberg.BooleanExpression
		expected iceberg.BooleanExpression
	}{
		{"is null", iceberg.IsNull(x), iceberg.AlwaysTrue{}},
		{"not null", iceberg.NotNull(x), iceberg.AlwaysFalse{}},
		{"is nan", iceberg.IsNaN(x), iceberg.AlwaysFalse{}},
		{"not nan", iceberg.NotNaN(x), iceberg.AlwaysTrue{}},
		{"equal", iceberg.EqualTo(x, 1.0), iceberg.AlwaysFalse{}},
		{"variant is null", iceberg.IsNull(extracted), iceberg.AlwaysTrue{}},
		{"variant is nan", iceberg.IsNaN(extracted), iceberg.AlwaysFalse{}},
		{"variant not nan", iceberg.NotNaN(extracted), iceberg.AlwaysTrue{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bound, err := iceberg.BindExpr(currentSchema, tt.expr, true)
			require.NoError(t, err)

			translated, err := iceberg.TranslateColumnNames(bound, fileSchema)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, translated)
		})
	}
}

// A float column promoted to double is still float in old files. A double
// literal with no exact float value is replaced by the floats around it, so
// the float values compare as they do once widened to double.
func TestTranslateColumnNamesPromotedFloat(t *testing.T) {
	currentSchema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "f", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "g", Type: iceberg.PrimitiveTypes.Float64},
		)},
	)
	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "f", Type: iceberg.PrimitiveTypes.Float32},
		iceberg.NestedField{ID: 2, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "g", Type: iceberg.PrimitiveTypes.Float32},
		)},
	)
	f := iceberg.Reference("f")
	inf, negInf := float32(math.Inf(1)), float32(math.Inf(-1))
	// 1.1 lies between these two floats, and float32(1.1) is the one above
	above := float32(1.1)
	below := math.Nextafter32(above, negInf)
	// 1e-50 lies between 0 and the smallest positive float
	tiny := float32(math.SmallestNonzeroFloat32)

	for _, tt := range []struct {
		name     string
		expr     iceberg.BooleanExpression
		expected iceberg.BooleanExpression
	}{
		{"less than", iceberg.LessThan(f, 1.1), iceberg.LessThanEqual(f, below)},
		{"less than or equal", iceberg.LessThanEqual(f, 1.1), iceberg.LessThanEqual(f, below)},
		{"greater than", iceberg.GreaterThan(f, 1.1), iceberg.GreaterThanEqual(f, above)},
		{"greater than or equal", iceberg.GreaterThanEqual(f, 1.1), iceberg.GreaterThanEqual(f, above)},
		{
			"equal", iceberg.EqualTo(f, 1.1),
			iceberg.NewAnd(iceberg.EqualTo(f, below), iceberg.EqualTo(f, above)),
		},
		{
			"not equal", iceberg.NotEqualTo(f, 1.1),
			iceberg.NewOr(iceberg.NotEqualTo(f, below), iceberg.NotEqualTo(f, above)),
		},
		{"in", iceberg.IsIn(f, 1.1, 0.5, 2.0), iceberg.IsIn(f, float32(0.5), float32(2.0))},
		{
			"in without float values", iceberg.IsIn(f, 1e-50, 1.1),
			iceberg.NewAnd(iceberg.EqualTo(f, float32(0)), iceberg.EqualTo(f, tiny)),
		},
		{"not in", iceberg.NotIn(f, 1.1, 0.5, 2.0), iceberg.NotIn(f, float32(0.5), float32(2.0))},
		{
			"not in without float values", iceberg.NotIn(f, 1.1, 1e-50),
			iceberg.NewOr(iceberg.NotEqualTo(f, float32(0)), iceberg.NotEqualTo(f, tiny)),
		},
		{"above float range", iceberg.LessThan(f, 1e300), iceberg.LessThanEqual(f, float32(math.MaxFloat32))},
		{"above float range greater than", iceberg.GreaterThan(f, 1e300), iceberg.GreaterThanEqual(f, inf)},
		{"below float range", iceberg.LessThan(f, -1e300), iceberg.LessThanEqual(f, negInf)},
		{
			"below float range greater than", iceberg.GreaterThan(f, -1e300),
			iceberg.GreaterThanEqual(f, float32(-math.MaxFloat32)),
		},
		{"between zero and smallest float", iceberg.GreaterThan(f, 1e-50), iceberg.GreaterThanEqual(f, tiny)},
		{
			"nested", iceberg.GreaterThan(iceberg.Reference("s.g"), 1.1),
			iceberg.GreaterThanEqual(iceberg.Reference("s.g"), above),
		},
		// literals with an exact float value are kept as before
		{"exact", iceberg.GreaterThan(f, 0.5), iceberg.GreaterThan(f, 0.5)},
		{"exact in", iceberg.IsIn(f, 0.5, 2.0), iceberg.IsIn(f, 0.5, 2.0)},
		{"infinity", iceberg.LessThan(f, math.Inf(1)), iceberg.LessThan(f, math.Inf(1))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bound, err := iceberg.BindExpr(currentSchema, tt.expr, true)
			require.NoError(t, err)

			translated, err := iceberg.TranslateColumnNames(bound, fileSchema)
			require.NoError(t, err)
			assert.Truef(t, tt.expected.Equals(translated), "expected %s, got %s", tt.expected, translated)
		})
	}
}

func TestTranslateColumnNamesFlooredNanosecondTimestamp(t *testing.T) {
	currentSchema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 2, Name: "ns", Type: iceberg.PrimitiveTypes.TimestampTzNs},
	)
	// A Spark INT96 file stores the microsecond column in nanoseconds.
	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTzNs},
		iceberg.NestedField{ID: 2, Name: "ns", Type: iceberg.PrimitiveTypes.TimestampTzNs},
	)
	ts := iceberg.Reference("ts")
	// 2024-06-15T12:30:00.123456Z in microseconds, and the nanoseconds the
	// scan floors to it.
	const v = iceberg.Timestamp(1718454600123456)
	lo, hi := iceberg.TimestampNano(v*1000), iceberg.TimestampNano(v*1000+999)
	const w = iceberg.Timestamp(-1)
	wlo, whi := iceberg.TimestampNano(-1000), iceberg.TimestampNano(-1)
	equals := func(lo, hi iceberg.TimestampNano) iceberg.BooleanExpression {
		return iceberg.NewAnd(iceberg.GreaterThanEqual(ts, lo), iceberg.LessThanEqual(ts, hi))
	}
	differs := func(lo, hi iceberg.TimestampNano) iceberg.BooleanExpression {
		return iceberg.NewOr(iceberg.LessThan(ts, lo), iceberg.GreaterThan(ts, hi))
	}
	// The largest microsecond value with a nanosecond form floors from a
	// range that ends at the largest int64.
	const top = iceberg.Timestamp(math.MaxInt64 / 1000)
	const bottom = iceberg.Timestamp(math.MinInt64 / 1000)
	// The scan floors, so the smallest int64 floors one below bottom, to
	// lowest, from a range that starts at the smallest int64.
	const lowest = bottom - 1
	lowestHi := iceberg.TimestampNano(bottom)*1000 - 1
	never, always := equals(1, 0), differs(1, 0)

	for _, tt := range []struct {
		name     string
		expr     iceberg.BooleanExpression
		expected iceberg.BooleanExpression
	}{
		{"less than", iceberg.LessThan(ts, v), iceberg.LessThan(ts, lo)},
		{"less than or equal", iceberg.LessThanEqual(ts, v), iceberg.LessThanEqual(ts, hi)},
		{"greater than", iceberg.GreaterThan(ts, v), iceberg.GreaterThan(ts, hi)},
		{"greater than or equal", iceberg.GreaterThanEqual(ts, v), iceberg.GreaterThanEqual(ts, lo)},
		{"equal", iceberg.EqualTo(ts, v), equals(lo, hi)},
		{"not equal", iceberg.NotEqualTo(ts, v), differs(lo, hi)},
		{"before the epoch", iceberg.EqualTo(ts, w), equals(wlo, whi)},
		{"in", iceberg.IsIn(ts, v, w), iceberg.NewOr(equals(lo, hi), equals(wlo, whi))},
		{"not in", iceberg.NotIn(ts, v, w), iceberg.NewAnd(differs(lo, hi), differs(wlo, whi))},
		{
			"top of the nanosecond range", iceberg.GreaterThan(ts, top),
			iceberg.GreaterThan(ts, iceberg.TimestampNano(math.MaxInt64)),
		},
		// A literal outside the nanosecond range equals no stored value.
		{"after the nanosecond range, less than", iceberg.LessThan(ts, top+1), always},
		{"after the nanosecond range, greater than", iceberg.GreaterThan(ts, top+1), never},
		{"after the nanosecond range, equal", iceberg.EqualTo(ts, top+1), never},
		{"after the nanosecond range, not equal", iceberg.NotEqualTo(ts, top+1), always},
		{
			"bottom of the nanosecond range", iceberg.EqualTo(ts, lowest),
			equals(iceberg.TimestampNano(math.MinInt64), lowestHi),
		},
		{"bottom of the nanosecond range, less than or equal", iceberg.LessThanEqual(ts, lowest), iceberg.LessThanEqual(ts, lowestHi)},
		{
			"bottom of the nanosecond range, greater than or equal", iceberg.GreaterThanEqual(ts, lowest),
			iceberg.GreaterThanEqual(ts, iceberg.TimestampNano(math.MinInt64)),
		},
		{"before the nanosecond range, less than", iceberg.LessThanEqual(ts, lowest-1), never},
		{"before the nanosecond range, greater than", iceberg.GreaterThanEqual(ts, lowest-1), always},
		{"in drops members outside the range", iceberg.IsIn(ts, v, top+1), equals(lo, hi)},
		{"in with no member in range", iceberg.IsIn(ts, top+1, lowest-1), never},
		{"not in with no member in range", iceberg.NotIn(ts, top+1, lowest-1), always},
		{"null check is kept", iceberg.IsNull(ts), iceberg.IsNull(ts)},
		// A column the table declares in nanoseconds is compared as is.
		{
			"nanosecond column", iceberg.GreaterThan(iceberg.Reference("ns"), iceberg.TimestampNano(5)),
			iceberg.GreaterThan(iceberg.Reference("ns"), iceberg.TimestampNano(5)),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bound, err := iceberg.BindExpr(currentSchema, tt.expr, true)
			require.NoError(t, err)

			translated, err := iceberg.TranslateColumnNames(bound, fileSchema)
			require.NoError(t, err)
			assert.Truef(t, tt.expected.Equals(translated), "expected %s, got %s", tt.expected, translated)
		})
	}
}

func TestBoundBoolExprVisitor(t *testing.T) {
	tests := []struct {
		expr     iceberg.BooleanExpression
		expected []string
	}{
		{iceberg.NewAnd(iceberg.IsIn(iceberg.Reference("foo"), "foo", "bar"),
			iceberg.IsIn(iceberg.Reference("bar"), int32(1), int32(2))), []string{"IN", "IN", "AND"}},
		{
			iceberg.NewOr(iceberg.NewNot(iceberg.IsIn(iceberg.Reference("foo"), "foo", "bar")),
				iceberg.NewNot(iceberg.IsIn(iceberg.Reference("bar"), int32(1), int32(2)))),
			[]string{"IN", "NOT", "IN", "NOT", "OR"},
		},
		{iceberg.EqualTo(iceberg.Reference("bar"), int32(1)), []string{"EQUAL"}},
		{iceberg.NotEqualTo(iceberg.Reference("foo"), "foo"), []string{"NOT_EQUAL"}},
		{iceberg.AlwaysTrue{}, []string{"TRUE"}},
		{iceberg.AlwaysFalse{}, []string{"FALSE"}},
		{iceberg.NotIn(iceberg.Reference("foo"), "bar", "foo"), []string{"NOT_IN"}},
		{iceberg.IsNull(iceberg.Reference("foo")), []string{"IS_NULL"}},
		{iceberg.NotNull(iceberg.Reference("foo")), []string{"NOT_NULL"}},
		{iceberg.GreaterThan(iceberg.Reference("foo"), "foo"), []string{"GREATER_THAN"}},
		{iceberg.GreaterThanEqual(iceberg.Reference("foo"), "foo"), []string{"GREATER_THAN_OR_EQUAL"}},
		{iceberg.LessThan(iceberg.Reference("foo"), "foo"), []string{"LESS_THAN"}},
		{iceberg.LessThanEqual(iceberg.Reference("foo"), "foo"), []string{"LESS_THAN_OR_EQUAL"}},
		{iceberg.StartsWith(iceberg.Reference("foo"), "foo"), []string{"STARTS_WITH"}},
		{iceberg.NotStartsWith(iceberg.Reference("foo"), "foo"), []string{"NOT_STARTS_WITH"}},
	}

	for _, tt := range tests {
		t.Run(tt.expr.String(), func(t *testing.T) {
			bound, err := iceberg.BindExpr(tableSchemaNested,
				tt.expr,
				true)
			require.NoError(t, err)

			visitor := FooBoundExprVisitor{ExampleVisitor: ExampleVisitor{visitHistory: []string{}}}
			result, err := iceberg.VisitExpr(bound, &visitor)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// noGeoBoundVisitor is a BoundBooleanExprVisitor that deliberately does NOT
// implement BoundGeospatialExprVisitor. It models an external visitor written
// before geo support: VisitBoundPredicate must reject a bbox predicate with an
// ErrNotImplemented error rather than mis-dispatching it. The literal/set/unary
// methods are stubs - a bbox expr panics before any of them is reached.
type noGeoBoundVisitor struct {
	ExampleVisitor
}

func (e *noGeoBoundVisitor) VisitBound(pred iceberg.BoundPredicate) []string {
	return iceberg.VisitBoundPredicate(pred, e)
}

func (e *noGeoBoundVisitor) VisitUnbound(iceberg.UnboundPredicate) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitIn(iceberg.BoundTerm, iceberg.Set[iceberg.Literal]) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitNotIn(iceberg.BoundTerm, iceberg.Set[iceberg.Literal]) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitIsNan(iceberg.BoundTerm) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitNotNan(iceberg.BoundTerm) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitIsNull(iceberg.BoundTerm) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitNotNull(iceberg.BoundTerm) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitEqual(iceberg.BoundTerm, iceberg.Literal) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitNotEqual(iceberg.BoundTerm, iceberg.Literal) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitGreaterEqual(iceberg.BoundTerm, iceberg.Literal) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitGreater(iceberg.BoundTerm, iceberg.Literal) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitLessEqual(iceberg.BoundTerm, iceberg.Literal) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitLess(iceberg.BoundTerm, iceberg.Literal) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitStartsWith(iceberg.BoundTerm, iceberg.Literal) []string {
	return e.visitHistory
}

func (e *noGeoBoundVisitor) VisitNotStartsWith(iceberg.BoundTerm, iceberg.Literal) []string {
	return e.visitHistory
}

func geoVisitorSchema() *iceberg.Schema {
	return iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "geom", Type: iceberg.GeometryType{}, Required: false},
	)
}

// TestVisitBoundPredicateDispatchesBBox drives a bound bbox predicate through the
// type-assert-and-dispatch path in VisitBoundPredicate: a visitor implementing
// BoundGeospatialExprVisitor must have VisitBBoxIntersects invoked. This guards
// the extension wiring - a refactor breaking the BoundGeospatialExprVisitor[T]
// assertion would be caught here.
func TestVisitBoundPredicateDispatchesBBox(t *testing.T) {
	bound, err := iceberg.BBoxIntersects(iceberg.Reference("geom"),
		iceberg.BoundingBox{MinX: 0, MinY: 0, MaxX: 10, MaxY: 10}).Bind(geoVisitorSchema(), true)
	require.NoError(t, err)

	visitor := FooBoundExprVisitor{ExampleVisitor: ExampleVisitor{visitHistory: []string{}}}
	result, err := iceberg.VisitExpr(bound, &visitor)
	require.NoError(t, err)
	assert.Equal(t, []string{"BBOX_INTERSECTS"}, result)
}

// TestVisitBoundPredicateBBoxWithoutGeoVisitor pins the load-bearing error path an
// external caller hits: a BoundBooleanExprVisitor that does not implement
// BoundGeospatialExprVisitor, handed a bbox predicate, surfaces an error wrapping
// ErrNotImplemented (the panic recovered by VisitExpr) rather than mis-dispatching.
func TestVisitBoundPredicateBBoxWithoutGeoVisitor(t *testing.T) {
	bound, err := iceberg.BBoxIntersects(iceberg.Reference("geom"),
		iceberg.BoundingBox{MinX: 0, MinY: 0, MaxX: 10, MaxY: 10}).Bind(geoVisitorSchema(), true)
	require.NoError(t, err)

	visitor := noGeoBoundVisitor{ExampleVisitor: ExampleVisitor{visitHistory: []string{}}}
	_, err = iceberg.VisitExpr(bound, &visitor)
	require.Error(t, err)
	assert.ErrorIs(t, err, iceberg.ErrNotImplemented)
}

type rowTester []any

func (r rowTester) Size() int       { return len(r) }
func (r rowTester) Get(pos int) any { return r[pos] }
func (r rowTester) Set(pos int, val any) {
	r[pos] = val
}

func rowOf(vals ...any) rowTester {
	return rowTester(vals)
}

var testSchema = iceberg.NewSchema(1,
	iceberg.NestedField{
		ID: 13, Name: "x",
		Type: iceberg.PrimitiveTypes.Int32, Required: true,
	},
	iceberg.NestedField{
		ID: 14, Name: "y",
		Type: iceberg.PrimitiveTypes.Float64, Required: true,
	},
	iceberg.NestedField{
		ID: 15, Name: "z",
		Type: iceberg.PrimitiveTypes.Int32,
	},
	iceberg.NestedField{
		ID: 16, Name: "s1",
		Type: iceberg.NewStructType(iceberg.NestedField{
			ID: 17, Name: "s2", Required: true,
			Type: iceberg.NewStructType(iceberg.NestedField{
				ID: 18, Name: "s3", Required: true,
				Type: iceberg.NewStructType(iceberg.NestedField{
					ID: 19, Name: "s4", Required: true,
					Type: iceberg.NewStructType(iceberg.NestedField{
						ID: 20, Name: "i", Required: true,
						Type: iceberg.PrimitiveTypes.Int32,
					}),
				}),
			}),
		}),
	},
	iceberg.NestedField{ID: 21, Name: "s5", Type: iceberg.NewStructType(iceberg.NestedField{
		ID: 22, Name: "s6", Required: true, Type: iceberg.NewStructType(iceberg.NestedField{
			ID: 23, Name: "f", Required: true, Type: iceberg.PrimitiveTypes.Float32,
		}),
	})},
	iceberg.NestedField{ID: 24, Name: "s", Type: iceberg.PrimitiveTypes.String})

func TestExprEvaluator(t *testing.T) {
	type testCase struct {
		str    string
		row    rowTester
		result bool
	}

	tests := []struct {
		exp   iceberg.BooleanExpression
		cases []testCase
	}{
		{iceberg.AlwaysTrue{}, []testCase{{"always true", rowOf(), true}}},
		{iceberg.AlwaysFalse{}, []testCase{{"always false", rowOf(), false}}},
		{iceberg.LessThan(iceberg.Reference("x"), int32(7)), []testCase{
			{"7 < 7 => false", rowOf(7, 8, nil, nil), false},
			{"6 < 7 => true", rowOf(6, 8, nil, nil), true},
		}},
		{iceberg.LessThan(iceberg.Reference("s1.s2.s3.s4.i"), int32(7)), []testCase{
			{"7 < 7 => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(7))))), false},
			{"6 < 7 => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(6))))), true},
			{"nil < 7 => true", rowOf(7, 8, nil, nil), true},
		}},
		{iceberg.LessThanEqual(iceberg.Reference("x"), int32(7)), []testCase{
			{"7 <= 7 => true", rowOf(7, 8, nil), true},
			{"6 <= 7 => true", rowOf(6, 8, nil), true},
			{"8 <= 7 => false", rowOf(8, 8, nil), false},
		}},
		{iceberg.LessThanEqual(iceberg.Reference("s1.s2.s3.s4.i"), int32(7)), []testCase{
			{"7 <= 7 => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(7))))), true},
			{"6 <= 7 => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(6))))), true},
			{"8 <= 7 => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(8))))), false},
		}},
		{iceberg.GreaterThan(iceberg.Reference("x"), int32(7)), []testCase{
			{"7 > 7 => false", rowOf(7, 8, nil), false},
			{"6 > 7 => false", rowOf(6, 8, nil), false},
			{"8 > 7 => true", rowOf(8, 8, nil), true},
		}},
		{iceberg.GreaterThan(iceberg.Reference("s1.s2.s3.s4.i"), int32(7)), []testCase{
			{"7 > 7 => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(7))))), false},
			{"6 > 7 => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(6))))), false},
			{"8 > 7 => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(8))))), true},
		}},
		{iceberg.GreaterThanEqual(iceberg.Reference("x"), int32(7)), []testCase{
			{"7 >= 7 => true", rowOf(7, 8, nil), true},
			{"6 >= 7 => false", rowOf(6, 8, nil), false},
			{"8 >= 7 => true", rowOf(8, 8, nil), true},
		}},
		{iceberg.GreaterThanEqual(iceberg.Reference("s1.s2.s3.s4.i"), int32(7)), []testCase{
			{"7 >= 7 => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(7))))), true},
			{"6 >= 7 => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(6))))), false},
			{"8 >= 7 => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(8))))), true},
		}},
		{iceberg.EqualTo(iceberg.Reference("x"), int32(7)), []testCase{
			{"7 == 7 => true", rowOf(7, 8, nil), true},
			{"6 == 7 => false", rowOf(6, 8, nil), false},
		}},
		{iceberg.EqualTo(iceberg.Reference("s1.s2.s3.s4.i"), int32(7)), []testCase{
			{"7 == 7 => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(7))))), true},
			{"6 == 7 => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(6))))), false},
		}},
		{iceberg.NotEqualTo(iceberg.Reference("x"), int32(7)), []testCase{
			{"7 != 7 => false", rowOf(7, 8, nil), false},
			{"6 != 7 => true", rowOf(6, 8, nil), true},
		}},
		{iceberg.NotEqualTo(iceberg.Reference("s1.s2.s3.s4.i"), int32(7)), []testCase{
			{"7 != 7 => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(7))))), false},
			{"6 != 7 => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(6))))), true},
		}},
		{iceberg.IsNull(iceberg.Reference("z")), []testCase{
			{"nil is null", rowOf(1, 2, nil), true},
			{"3 is not null", rowOf(1, 2, 3), false},
		}},
		{iceberg.IsNull(iceberg.Reference("s1.s2.s3.s4.i")), []testCase{
			{"3 is not null", rowOf(1, 2, 3, rowOf(rowOf(rowOf(rowOf(3))))), false},
		}},
		{iceberg.NotNull(iceberg.Reference("z")), []testCase{
			{"nil is null", rowOf(1, 2, nil), false},
			{"3 is not null", rowOf(1, 2, 3), true},
		}},
		{iceberg.NotNull(iceberg.Reference("s1.s2.s3.s4.i")), []testCase{
			{"3 is not null", rowOf(1, 2, 3, rowOf(rowOf(rowOf(rowOf(3))))), true},
		}},
		{iceberg.IsNaN(iceberg.Reference("y")), []testCase{
			{"NaN is NaN", rowOf(1, math.NaN(), 3), true},
			{"2 is not NaN", rowOf(1, 2.0, 3), false},
		}},
		{iceberg.IsNaN(iceberg.Reference("s5.s6.f")), []testCase{
			{"NaN is NaN", rowOf(1, 2, 3, nil, rowOf(rowOf(math.NaN()))), true},
			{"4 is not NaN", rowOf(1, 2, 3, nil, rowOf(rowOf(4.0))), false},
			{"nil is not NaN", rowOf(1, 2, 3, nil, nil), false},
		}},
		{iceberg.NotNaN(iceberg.Reference("y")), []testCase{
			{"NaN is NaN", rowOf(1, math.NaN(), 3), false},
			{"2 is not NaN", rowOf(1, 2.0, 3), true},
		}},
		{iceberg.NotNaN(iceberg.Reference("s5.s6.f")), []testCase{
			{"NaN is NaN", rowOf(1, 2, 3, nil, rowOf(rowOf(math.NaN()))), false},
			{"4 is not NaN", rowOf(1, 2, 3, nil, rowOf(rowOf(4.0))), true},
		}},
		{iceberg.NewAnd(iceberg.EqualTo(iceberg.Reference("x"), int32(7)), iceberg.NotNull(iceberg.Reference("z"))), []testCase{
			{"7, 3 => true", rowOf(7, 0, 3), true},
			{"8, 3 => false", rowOf(8, 0, 3), false},
			{"7, null => false", rowOf(7, 0, nil), false},
			{"8, null => false", rowOf(8, 0, nil), false},
		}},
		{iceberg.NewAnd(iceberg.EqualTo(iceberg.Reference("s1.s2.s3.s4.i"), int32(7)),
			iceberg.NotNull(iceberg.Reference("s1.s2.s3.s4.i"))), []testCase{
			{"7, 7 => true", rowOf(5, 0, 3, rowOf(rowOf(rowOf(rowOf(7))))), true},
			{"8, 8 => false", rowOf(7, 0, 3, rowOf(rowOf(rowOf(rowOf(8))))), false},
			{"7, null => false", rowOf(5, 0, 3, nil), false},
			{"8, notnull => false", rowOf(7, 0, 3, rowOf(rowOf(rowOf(rowOf(8))))), false},
		}},
		{iceberg.NewOr(iceberg.EqualTo(iceberg.Reference("x"), int32(7)), iceberg.NotNull(iceberg.Reference("z"))), []testCase{
			{"7, 3 => true", rowOf(7, 0, 3), true},
			{"8, 3 => true", rowOf(8, 0, 3), true},
			{"7, null => true", rowOf(7, 0, nil), true},
			{"8, null => false", rowOf(8, 0, nil), false},
		}},
		{iceberg.NewOr(iceberg.EqualTo(iceberg.Reference("s1.s2.s3.s4.i"), int32(7)),
			iceberg.NotNull(iceberg.Reference("s1.s2.s3.s4.i"))), []testCase{
			{"7, 7 => true", rowOf(5, 0, 3, rowOf(rowOf(rowOf(rowOf(7))))), true},
			{"8, notnull => true", rowOf(7, 0, 3, rowOf(rowOf(rowOf(rowOf(8))))), true},
			{"7, null => false", rowOf(5, 0, 3, nil), false},
			{"8, notnull => true", rowOf(7, 0, 3, rowOf(rowOf(rowOf(rowOf(8))))), true},
		}},
		{iceberg.NewNot(iceberg.EqualTo(iceberg.Reference("x"), int32(7))), []testCase{
			{"not(7 == 7) => false", rowOf(7), false},
			{"not(8 == 7) => true", rowOf(8), true},
		}},
		{iceberg.NewNot(iceberg.EqualTo(iceberg.Reference("s1.s2.s3.s4.i"), int32(7))), []testCase{
			{"not(7 == 7) => false", rowOf(7, nil, nil, rowOf(rowOf(rowOf(rowOf(7))))), false},
			{"not(8 == 7) => true", rowOf(7, nil, nil, rowOf(rowOf(rowOf(rowOf(8))))), true},
		}},
		{iceberg.IsIn(iceberg.Reference("x"), int64(7), 8, math.MaxInt64), []testCase{
			{"7 in [7, 8, Int64Max] => true", rowOf(7, 8, nil), true},
			{"9 in [7, 8, Int64Max] => false", rowOf(9, 8, nil), false},
			{"8 in [7, 8, Int64Max] => true", rowOf(8, 8, nil), true},
		}},
		{iceberg.IsIn(iceberg.Reference("x"), int64(math.MaxInt64), math.MaxInt32, math.MinInt64), []testCase{
			{"Int32Max in [Int64Max, Int32Max, Int64Min] => true", rowOf(math.MaxInt32, 7.0, nil), true},
			{"6 in [Int64Max, Int32Max, Int64Min] => false", rowOf(6, 6.9, nil), false},
		}},
		{iceberg.IsIn(iceberg.Reference("y"), float64(7), 8, 9.1), []testCase{
			{"7.0 in [7, 8, 9.1] => true", rowOf(0, 7.0, nil), true},
			{"9.1 in [7, 8, 9.1] => true", rowOf(7, 9.1, nil), true},
			{"6.8 in [7, 8, 9.1] => false", rowOf(7, 6.8, nil), false},
		}},
		{iceberg.IsIn(iceberg.Reference("s1.s2.s3.s4.i"), int32(7), 8, 9), []testCase{
			{"7 in [7, 8, 9] => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(7))))), true},
			{"6 in [7, 8, 9] => true", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(6))))), false},
			{"nil in [7, 8, 9] => false", rowOf(7, 8, nil, nil), false},
		}},
		{iceberg.NotIn(iceberg.Reference("x"), int64(7), 8, math.MaxInt64), []testCase{
			{"7 not in [7, 8, Int64Max] => false", rowOf(7, 8, nil), false},
			{"9 not in [7, 8, Int64Max] => true", rowOf(9, 8, nil), true},
			{"8 not in [7, 8, Int64Max] => false", rowOf(8, 8, nil), false},
		}},
		{iceberg.NotIn(iceberg.Reference("x"), int64(math.MaxInt64), math.MaxInt32, math.MinInt64), []testCase{
			{"Int32Max not in [Int64Max, Int32Max, Int64Min] => false", rowOf(math.MaxInt32, 7.0, nil), false},
			{"6 not in [Int64Max, Int32Max, Int64Min] => true", rowOf(6, 6.9, nil), true},
		}},
		{iceberg.NotIn(iceberg.Reference("y"), float64(7), 8, 9.1), []testCase{
			{"7.0 not in [7, 8, 9.1] => false", rowOf(0, 7.0, nil), false},
			{"9.1 not in [7, 8, 9.1] => false", rowOf(7, 9.1, nil), false},
			{"6.8 not in [7, 8, 9.1] => true", rowOf(7, 6.8, nil), true},
		}},
		{iceberg.NotIn(iceberg.Reference("s1.s2.s3.s4.i"), int32(7), 8, 9), []testCase{
			{"7 not in [7, 8, 9] => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(7))))), false},
			{"6 not in [7, 8, 9] => false", rowOf(7, 8, nil, rowOf(rowOf(rowOf(rowOf(6))))), true},
		}},
		{iceberg.EqualTo(iceberg.Reference("s"), "abc"), []testCase{
			{"abc == abc => true", rowOf(1, 2, nil, nil, nil, "abc"), true},
			{"abd == abc => false", rowOf(1, 2, nil, nil, nil, "abd"), false},
		}},
		{iceberg.StartsWith(iceberg.Reference("s"), "abc"), []testCase{
			{"abc startsWith abc => true", rowOf(1, 2, nil, nil, nil, "abc"), true},
			{"xabc startsWith abc => false", rowOf(1, 2, nil, nil, nil, "xabc"), false},
			{"Abc startsWith abc => false", rowOf(1, 2, nil, nil, nil, "Abc"), false},
			{"a startsWith abc => false", rowOf(1, 2, nil, nil, nil, "a"), false},
			{"abcd startsWith abc => true", rowOf(1, 2, nil, nil, nil, "abcd"), true},
			{"nil startsWith abc => false", rowOf(1, 2, nil, nil, nil, nil), false},
		}},
		{iceberg.NotStartsWith(iceberg.Reference("s"), "abc"), []testCase{
			{"abc not startsWith abc => false", rowOf(1, 2, nil, nil, nil, "abc"), false},
			{"xabc not startsWith abc => true", rowOf(1, 2, nil, nil, nil, "xabc"), true},
			{"Abc not startsWith abc => true", rowOf(1, 2, nil, nil, nil, "Abc"), true},
			{"a not startsWith abc => true", rowOf(1, 2, nil, nil, nil, "a"), true},
			{"abcd not startsWith abc => false", rowOf(1, 2, nil, nil, nil, "abcd"), false},
			{"nil not startsWith abc => true", rowOf(1, 2, nil, nil, nil, nil), true},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.exp.String(), func(t *testing.T) {
			ev, err := iceberg.ExpressionEvaluator(testSchema, tt.exp, true)
			require.NoError(t, err)

			for _, c := range tt.cases {
				res, err := ev(c.row)
				require.NoError(t, err)

				assert.Equal(t, c.result, res, c.str)
			}
		})
	}
}

func TestEvaluatorCmpTypes(t *testing.T) {
	sc := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 3, Name: "c", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 4, Name: "d", Type: iceberg.PrimitiveTypes.Float32},
		iceberg.NestedField{ID: 5, Name: "e", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 6, Name: "f", Type: iceberg.PrimitiveTypes.Date},
		iceberg.NestedField{ID: 7, Name: "g", Type: iceberg.PrimitiveTypes.Time},
		iceberg.NestedField{ID: 8, Name: "h", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 9, Name: "i", Type: iceberg.MustDecimalTypeOf(9, 2)},
		iceberg.NestedField{ID: 10, Name: "j", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 11, Name: "k", Type: iceberg.PrimitiveTypes.Binary},
		iceberg.NestedField{ID: 12, Name: "l", Type: iceberg.PrimitiveTypes.UUID},
		iceberg.NestedField{ID: 13, Name: "m", Type: iceberg.MustFixedTypeOf(5)},
		iceberg.NestedField{ID: 14, Name: "n", Type: iceberg.PrimitiveTypes.TimestampNs},
		iceberg.NestedField{ID: 15, Name: "o", Type: iceberg.PrimitiveTypes.TimestampTzNs})

	rowData := rowOf(true,
		5, 5, float32(5.0), float64(5.0),
		29, 51661919000, 1503066061919234,
		iceberg.Decimal{Scale: 2, Val: decimal128.FromI64(3456)},
		"abcdef", []byte{0x01, 0x02, 0x03},
		uuid.New(), []byte{0xDE, 0xAD, 0xBE, 0xEF, 0x0},
		iceberg.TimestampNano(123456789), iceberg.TimestampNano(987654321))

	tests := []struct {
		ref iceberg.BooleanExpression
		exp bool
	}{
		{iceberg.EqualTo(iceberg.Reference("a"), true), true},
		{iceberg.EqualTo(iceberg.Reference("a"), false), false},
		{iceberg.EqualTo(iceberg.Reference("c"), int64(5)), true},
		{iceberg.EqualTo(iceberg.Reference("c"), int64(6)), false},
		{iceberg.EqualTo(iceberg.Reference("d"), int64(5)), true},
		{iceberg.EqualTo(iceberg.Reference("d"), int64(6)), false},
		{iceberg.EqualTo(iceberg.Reference("e"), int64(5)), true},
		{iceberg.EqualTo(iceberg.Reference("e"), int64(6)), false},
		{iceberg.EqualTo(iceberg.Reference("f"), "1970-01-30"), true},
		{iceberg.EqualTo(iceberg.Reference("f"), "1970-01-31"), false},
		{iceberg.EqualTo(iceberg.Reference("g"), "14:21:01.919"), true},
		{iceberg.EqualTo(iceberg.Reference("g"), "14:21:02.919"), false},
		{iceberg.EqualTo(iceberg.Reference("h"), "2017-08-18T14:21:01.919234"), true},
		{iceberg.EqualTo(iceberg.Reference("h"), "2017-08-19T14:21:01.919234"), false},
		{iceberg.LessThan(iceberg.Reference("i"), "32.22"), false},
		{iceberg.GreaterThan(iceberg.Reference("i"), "32.22"), true},
		{iceberg.LessThanEqual(iceberg.Reference("j"), "abcd"), false},
		{iceberg.GreaterThan(iceberg.Reference("j"), "abcde"), true},
		{iceberg.GreaterThan(iceberg.Reference("k"), []byte{0x00}), true},
		{iceberg.LessThan(iceberg.Reference("k"), []byte{0x00}), false},
		{iceberg.EqualTo(iceberg.Reference("l"), uuid.New().String()), false},
		{iceberg.EqualTo(iceberg.Reference("l"), rowData[11].(iceberg.UUID)), true},
		{iceberg.EqualTo(iceberg.Reference("m"), []byte{0xDE, 0xAD, 0xBE, 0xEF, 0x1}), false},
		{iceberg.EqualTo(iceberg.Reference("m"), []byte{0xDE, 0xAD, 0xBE, 0xEF, 0x0}), true},
		{iceberg.EqualTo(iceberg.Reference("n"), iceberg.TimestampNano(123456789)), true},
		{iceberg.GreaterThan(iceberg.Reference("n"), iceberg.TimestampNano(1)), true},
		{iceberg.EqualTo(iceberg.Reference("o"), iceberg.TimestampNano(987654321)), true},
		{iceberg.GreaterThan(iceberg.Reference("o"), iceberg.TimestampNano(1)), true},
	}

	for _, tt := range tests {
		t.Run(tt.ref.String(), func(t *testing.T) {
			ev, err := iceberg.ExpressionEvaluator(sc, tt.ref, true)
			require.NoError(t, err)

			res, err := ev(rowData)
			require.NoError(t, err)
			assert.Equal(t, tt.exp, res)
		})
	}
}

func TestEvaluatorTransformTerms(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
	)
	transform := iceberg.BucketTransform{NumBuckets: 100}
	term := iceberg.NewUnboundTransform(transform, iceberg.Reference("id"))
	bucketed := transform.Apply(iceberg.Optional[iceberg.Literal]{
		Valid: true,
		Val:   iceberg.Int32Literal(7),
	})
	bucket := bucketed.Val.(iceberg.TypedLiteral[int32]).Value()

	tests := []struct {
		name string
		expr iceberg.BooleanExpression
		want bool
	}{
		{name: "is null", expr: iceberg.IsNull(term), want: false},
		{name: "not null", expr: iceberg.NotNull(term), want: true},
		{name: "equal", expr: iceberg.EqualTo(term, bucket), want: true},
		{name: "in", expr: iceberg.IsIn(term, bucket, bucket+1), want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eval, err := iceberg.ExpressionEvaluator(schema, tt.expr, true)
			require.NoError(t, err)

			got, err := eval(rowOf(int32(7)))
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestEvaluatorDayTransform(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
	)
	term := iceberg.NewUnboundTransform(iceberg.DayTransform{}, iceberg.Reference("ts"))
	eval, err := iceberg.ExpressionEvaluator(schema, iceberg.EqualTo(term, iceberg.Date(0)), true)
	require.NoError(t, err)

	matched, err := eval(rowOf(iceberg.Timestamp(0)))
	require.NoError(t, err)
	assert.True(t, matched)
}

func TestRewriteNot(t *testing.T) {
	tests := []struct {
		expr, expected iceberg.BooleanExpression
	}{
		{
			iceberg.NewNot(iceberg.EqualTo(iceberg.Reference("x"), 34.56)),
			iceberg.NotEqualTo(iceberg.Reference("x"), 34.56),
		},
		{
			iceberg.NewNot(iceberg.NotEqualTo(iceberg.Reference("x"), 34.56)),
			iceberg.EqualTo(iceberg.Reference("x"), 34.56),
		},
		{
			iceberg.NewNot(iceberg.IsIn(iceberg.Reference("x"), 34.56, 23.45)),
			iceberg.NotIn(iceberg.Reference("x"), 34.56, 23.45),
		},
		{
			iceberg.NewNot(iceberg.NewAnd(
				iceberg.EqualTo(iceberg.Reference("x"), 34.56), iceberg.EqualTo(iceberg.Reference("y"), 34.56))),
			iceberg.NewOr(
				iceberg.NotEqualTo(iceberg.Reference("x"), 34.56), iceberg.NotEqualTo(iceberg.Reference("y"), 34.56)),
		},
		{
			iceberg.NewNot(iceberg.NewOr(
				iceberg.EqualTo(iceberg.Reference("x"), 34.56), iceberg.EqualTo(iceberg.Reference("y"), 34.56))),
			iceberg.NewAnd(iceberg.NotEqualTo(iceberg.Reference("x"), 34.56), iceberg.NotEqualTo(iceberg.Reference("y"), 34.56)),
		},
		{iceberg.NewNot(iceberg.AlwaysFalse{}), iceberg.AlwaysTrue{}},
		{iceberg.NewNot(iceberg.AlwaysTrue{}), iceberg.AlwaysFalse{}},
	}

	for _, tt := range tests {
		t.Run(tt.expr.String(), func(t *testing.T) {
			out, err := iceberg.RewriteNotExpr(tt.expr)
			require.NoError(t, err)
			assert.True(t, out.Equals(tt.expected))
		})
	}
}

// NaN fails both x < 5 and x >= 5, so a negated ordering comparison must keep
// matching NaN: https://github.com/apache/iceberg-go/issues/2131
func TestRewriteNotKeepsNaN(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 2, Name: "f", Type: iceberg.PrimitiveTypes.Float32},
		iceberg.NestedField{ID: 3, Name: "i", Type: iceberg.PrimitiveTypes.Int32},
	)
	x, f, i := iceberg.Reference("x"), iceberg.Reference("f"), iceberg.Reference("i")

	tests := []struct {
		name           string
		expr, expected iceberg.BooleanExpression
	}{
		{"less than", iceberg.NewNot(iceberg.LessThan(x, 5.0)), iceberg.NewOr(iceberg.GreaterThanEqual(x, 5.0), iceberg.IsNaN(x))},
		{"less than or equal", iceberg.NewNot(iceberg.LessThanEqual(x, 5.0)), iceberg.NewOr(iceberg.GreaterThan(x, 5.0), iceberg.IsNaN(x))},
		{"greater than", iceberg.NewNot(iceberg.GreaterThan(f, float32(5))), iceberg.NewOr(iceberg.LessThanEqual(f, float32(5)), iceberg.IsNaN(f))},
		{"greater than or equal", iceberg.NewNot(iceberg.GreaterThanEqual(x, 5.0)), iceberg.NewOr(iceberg.LessThan(x, 5.0), iceberg.IsNaN(x))},
		{"equal", iceberg.NewNot(iceberg.EqualTo(x, 5.0)), iceberg.NotEqualTo(x, 5.0)},
		{"is nan", iceberg.NewNot(iceberg.IsNaN(x)), iceberg.NotNaN(x)},
		{"integer", iceberg.NewNot(iceberg.LessThan(i, int32(5))), iceberg.GreaterThanEqual(i, int32(5))},
		{
			"not and",
			iceberg.NewNot(iceberg.NewAnd(iceberg.GreaterThan(x, 0.0), iceberg.LessThan(i, int32(5)))),
			iceberg.NewOr(iceberg.NewOr(iceberg.LessThanEqual(x, 0.0), iceberg.IsNaN(x)), iceberg.GreaterThanEqual(i, int32(5))),
		},
		{
			"not or",
			iceberg.NewNot(iceberg.NewOr(iceberg.LessThan(x, 0.0), iceberg.GreaterThan(x, 5.0))),
			iceberg.NewAnd(
				iceberg.NewOr(iceberg.GreaterThanEqual(x, 0.0), iceberg.IsNaN(x)),
				iceberg.NewOr(iceberg.LessThanEqual(x, 5.0), iceberg.IsNaN(x))),
		},
	}

	for _, tt := range tests {
		expected, err := iceberg.BindExpr(schema, tt.expected, true)
		require.NoError(t, err)

		t.Run("unbound/"+tt.name, func(t *testing.T) {
			// the unbound rewrite has no type, so an integer term gets an
			// is_nan branch that binding then drops
			out, err := iceberg.RewriteNotExpr(tt.expr)
			require.NoError(t, err)
			bound, err := iceberg.BindExpr(schema, out, true)
			require.NoError(t, err)
			assert.True(t, bound.Equals(expected), "got %s", bound)
		})

		t.Run("bound/"+tt.name, func(t *testing.T) {
			bound, err := iceberg.BindExpr(schema, tt.expr, true)
			require.NoError(t, err)
			out, err := iceberg.RewriteNotExpr(bound)
			require.NoError(t, err)
			assert.True(t, out.Equals(expected), "got %s", out)
		})
	}
}

func TestSanitizeExpression(t *testing.T) {
	// A literal predicate must keep its column and operation but never leak the
	// literal a user scanned with.
	eq := iceberg.EqualTo(iceberg.Reference("email"), "alice@example.com")
	sanitized, err := iceberg.SanitizeExpression(eq)
	require.NoError(t, err)

	raw, err := json.Marshal(sanitized)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "alice@example.com", "literal must not leak")
	assert.Contains(t, string(raw), "email", "column reference is preserved")
	assert.Contains(t, string(raw), "(redacted)")

	// IN keeps its arity (does not collapse to eq) while masking every member.
	in := iceberg.IsIn(iceberg.Reference("id"), int32(1), int32(2), int32(3))
	sanitized, err = iceberg.SanitizeExpression(in)
	require.NoError(t, err)

	raw, err = json.Marshal(in)
	require.NoError(t, err)
	require.Contains(t, string(raw), "\"in\"", "precondition: original is an in predicate")

	raw, err = json.Marshal(sanitized)
	require.NoError(t, err)
	assert.Contains(t, string(raw), "\"in\"", "in predicate must not collapse to eq")
	for _, v := range []string{"1", "2", "3"} {
		assert.NotContains(t, string(raw), "\""+v+"\"", "in literal must not leak")
	}

	// NOT IN rides the same set-predicate branch as IN: it must keep its op and
	// arity while masking every member.
	notIn := iceberg.NotIn(iceberg.Reference("id"), int32(4), int32(5))
	sanitized, err = iceberg.SanitizeExpression(notIn)
	require.NoError(t, err)
	raw, err = json.Marshal(sanitized)
	require.NoError(t, err)
	assert.Contains(t, string(raw), "not-in", "not-in predicate must not collapse or change op")
	for _, v := range []string{"4", "5"} {
		assert.NotContains(t, string(raw), "\""+v+"\"", "not-in literal must not leak")
	}

	// Unary predicates carry no literal and pass through unchanged; structure is
	// preserved across and/or/not.
	expr := iceberg.NewAnd(iceberg.IsNull(iceberg.Reference("name")), eq)
	sanitized, err = iceberg.SanitizeExpression(expr)
	require.NoError(t, err)
	raw, err = json.Marshal(sanitized)
	require.NoError(t, err)
	assert.Contains(t, string(raw), "is-null")
	assert.NotContains(t, string(raw), "alice@example.com")

	// Constant expressions are returned as-is.
	for _, c := range []iceberg.BooleanExpression{iceberg.AlwaysTrue{}, iceberg.AlwaysFalse{}} {
		got, err := iceberg.SanitizeExpression(c)
		require.NoError(t, err)
		assert.True(t, got.Equals(c))
	}
}

func TestSanitizeExpressionBoundNestedField(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "status", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{
			ID:   2,
			Name: "user",
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 3, Name: "email", Type: iceberg.PrimitiveTypes.String},
				iceberg.NestedField{ID: 4, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
			),
		},
	)

	tests := []struct {
		name          string
		expr          iceberg.BooleanExpression
		caseSensitive bool
		wantJSON      string
		forbidden     string
	}{
		{
			name:          "bound top-level literal control",
			expr:          iceberg.EqualTo(iceberg.Reference("status"), "secret"),
			caseSensitive: true,
			wantJSON:      `{"type":"eq","term":"status","value":"(redacted)"}`,
			forbidden:     "secret",
		},
		{
			name:          "bound nested literal",
			expr:          iceberg.EqualTo(iceberg.Reference("user.email"), "alice@example.com"),
			caseSensitive: true,
			wantJSON:      `{"type":"eq","term":"user.email","value":"(redacted)"}`,
			forbidden:     "alice@example.com",
		},
		{
			name:          "bound nested set",
			expr:          iceberg.IsIn(iceberg.Reference("user.id"), int64(10), int64(20)),
			caseSensitive: true,
			wantJSON:      `{"type":"in","term":"user.id","values":["(redacted)-1","(redacted)-2"]}`,
		},
		{
			name:          "bound nested unary",
			expr:          iceberg.IsNull(iceberg.Reference("user.email")),
			caseSensitive: true,
			wantJSON:      `{"type":"is-null","term":"user.email"}`,
		},
		{
			name: "bound nested transform",
			expr: iceberg.EqualTo(
				iceberg.NewUnboundTransform(iceberg.BucketTransform{NumBuckets: 16}, iceberg.Reference("user.id")),
				int32(5),
			),
			caseSensitive: true,
			wantJSON:      `{"type":"eq","term":{"type":"transform","transform":"bucket[16]","term":"user.id"},"value":"(redacted)"}`,
		},
		{
			// Unlike Iceberg Java (which preserves the caller's spelling such as "USER.EMAIL"
			// across NamedReference.bind and ExpressionUtil.sanitize), iceberg-go emits
			// the canonical schema path ("user.email") for case-insensitive bound refs.
			name:          "bound nested case-insensitive canonical path",
			expr:          iceberg.EqualTo(iceberg.Reference("USER.EMAIL"), "bob@example.com"),
			caseSensitive: false,
			wantJSON:      `{"type":"eq","term":"user.email","value":"(redacted)"}`,
			forbidden:     "bob@example.com",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bound, err := iceberg.BindExpr(schema, tc.expr, tc.caseSensitive)
			require.NoError(t, err)

			sanitized, err := iceberg.SanitizeExpression(bound)
			require.NoError(t, err)

			raw, err := json.Marshal(sanitized)
			require.NoError(t, err)
			assert.JSONEq(t, tc.wantJSON, string(raw))
			if tc.forbidden != "" {
				assert.NotContains(t, string(raw), tc.forbidden)
			}
		})
	}
}

func TestEvaluatorSignedZeroPredicates(t *testing.T) {
	for _, typ := range []iceberg.Type{iceberg.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float64} {
		schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "x", Type: typ})
		var values []iceberg.Literal
		var rows []iceberg.StructLike
		if typ.Equals(iceberg.PrimitiveTypes.Float32) {
			values = []iceberg.Literal{iceberg.Float32Literal(0), iceberg.Float32Literal(math.Float32frombits(1 << 31))}
			rows = []iceberg.StructLike{rowOf(float32(0)), rowOf(math.Float32frombits(1 << 31))}
		} else {
			values = []iceberg.Literal{iceberg.Float64Literal(0), iceberg.Float64Literal(math.Copysign(0, -1))}
			rows = []iceberg.StructLike{rowOf(float64(0)), rowOf(math.Copysign(0, -1))}
		}
		for _, literal := range values {
			for _, op := range []iceberg.Operation{iceberg.OpEQ, iceberg.OpNEQ, iceberg.OpLT, iceberg.OpLTEQ, iceberg.OpGT, iceberg.OpGTEQ} {
				evaluator, err := iceberg.ExpressionEvaluator(schema, iceberg.LiteralPredicate(op, iceberg.Reference("x"), literal), true)
				require.NoError(t, err)
				for _, row := range rows {
					matches, err := evaluator(row)
					require.NoError(t, err)
					expected := op == iceberg.OpEQ || op == iceberg.OpLTEQ || op == iceberg.OpGTEQ
					require.Equal(t, expected, matches, "%s %s", typ, op)
				}
			}
		}
	}
}
