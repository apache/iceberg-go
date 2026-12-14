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
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/apache/iceberg-go/internal"
)

// BooleanExprVisitor is an interface for recursively visiting the nodes of a
// boolean expression
type BooleanExprVisitor[T any] interface {
	VisitTrue() T
	VisitFalse() T
	VisitNot(childResult T) T
	VisitAnd(left, right T) T
	VisitOr(left, right T) T
	VisitUnbound(UnboundPredicate) T
	VisitBound(BoundPredicate) T
}

// BoundBooleanExprVisitor builds on BooleanExprVisitor by adding interface
// methods for visiting bound expressions, because we do casting of literals
// during binding you can assume that the BoundTerm and the Literal passed
// to a method have the same type. Sets passed to VisitIn and VisitNotIn are
// detached when dispatched through VisitBoundPredicate, so a visitor may
// modify them without affecting the predicate.
type BoundBooleanExprVisitor[T any] interface {
	BooleanExprVisitor[T]

	VisitIn(BoundTerm, Set[Literal]) T
	VisitNotIn(BoundTerm, Set[Literal]) T
	VisitIsNan(BoundTerm) T
	VisitNotNan(BoundTerm) T
	VisitIsNull(BoundTerm) T
	VisitNotNull(BoundTerm) T
	VisitEqual(BoundTerm, Literal) T
	VisitNotEqual(BoundTerm, Literal) T
	VisitGreaterEqual(BoundTerm, Literal) T
	VisitGreater(BoundTerm, Literal) T
	VisitLessEqual(BoundTerm, Literal) T
	VisitLess(BoundTerm, Literal) T
	VisitStartsWith(BoundTerm, Literal) T
	VisitNotStartsWith(BoundTerm, Literal) T
}

// BoundGeospatialExprVisitor is an optional extension a BoundBooleanExprVisitor
// may implement to handle the geospatial bbox predicates (BBoxIntersects /
// BBoxNotIntersects). It is deliberately kept out of BoundBooleanExprVisitor:
// adding methods to that interface would break every existing implementation -
// including external ones (query-engine adapters, downstream visitors) - which
// would then fail to compile until they grew geo methods they may not care
// about. This mirrors Java, which dispatches geospatial predicates outside its
// BoundExpressionVisitor. VisitBoundPredicate routes a bbox predicate here only
// when the visitor implements this interface; a visitor that does not is treated
// as not supporting geospatial predicates.
type BoundGeospatialExprVisitor[T any] interface {
	VisitBBoxIntersects(BoundTerm, BoundingBox) T
	VisitBBoxNotIntersects(BoundTerm, BoundingBox) T
}

// boundSetExtremaExprVisitor lets trusted evaluators prune an IN predicate
// from its precomputed minimum and maximum literals.
type boundSetExtremaExprVisitor[T any] interface {
	VisitInWithExtrema(BoundTerm, Set[Literal], Literal, Literal) T
}

// VisitExpr is a convenience function to use a given visitor to visit all parts of
// a boolean expression in-order. Values returned from the methods are passed to the
// subsequent methods, effectively "bubbling up" the results.
func VisitExpr[T any](expr BooleanExpression, visitor BooleanExprVisitor[T]) (res T, err error) {
	defer func() {
		if r := recover(); r != nil {
			switch e := r.(type) {
			case string:
				err = fmt.Errorf("error encountered during visitExpr: %s", e)
			case error:
				err = e
			}
		}
	}()

	return visitBoolExpr(expr, visitor), err
}

// VisitExprEvaluator traverses a boolean expression for a visitor whose
// boolean results represent expression truth. Unlike VisitExpr, it only visits
// the nodes required to determine the result: it skips the right side of an
// AND when the left side is false and the right side of an OR when the left
// side is true.
func VisitExprEvaluator(expr BooleanExpression, visitor BooleanExprVisitor[bool]) (res bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			switch e := r.(type) {
			case string:
				err = fmt.Errorf("error encountered during visitExpr: %s", e)
			case error:
				err = e
			}
		}
	}()

	return visitEvaluator(expr, visitor), err
}

func visitBoolExpr[T any](e BooleanExpression, visitor BooleanExprVisitor[T]) T {
	switch e := e.(type) {
	case AlwaysFalse:
		return visitor.VisitFalse()
	case AlwaysTrue:
		return visitor.VisitTrue()
	case AndExpr:
		left, right := visitBoolExpr(e.left, visitor), visitBoolExpr(e.right, visitor)

		return visitor.VisitAnd(left, right)
	case OrExpr:
		left, right := visitBoolExpr(e.left, visitor), visitBoolExpr(e.right, visitor)

		return visitor.VisitOr(left, right)
	case NotExpr:
		child := visitBoolExpr(e.child, visitor)

		return visitor.VisitNot(child)
	case UnboundPredicate:
		return visitor.VisitUnbound(e)
	case BoundPredicate:
		return visitor.VisitBound(e)
	}
	panic(fmt.Errorf("%w: VisitBooleanExpression type %s", ErrNotImplemented, e))
}

func visitEvaluator(e BooleanExpression, visitor BooleanExprVisitor[bool]) bool {
	switch e := e.(type) {
	case AlwaysFalse:
		return visitor.VisitFalse()
	case AlwaysTrue:
		return visitor.VisitTrue()
	case AndExpr:
		left := visitEvaluator(e.left, visitor)
		if !left {
			return visitor.VisitFalse()
		}

		return visitor.VisitAnd(left, visitEvaluator(e.right, visitor))
	case OrExpr:
		left := visitEvaluator(e.left, visitor)
		if left {
			return visitor.VisitTrue()
		}

		return visitor.VisitOr(left, visitEvaluator(e.right, visitor))
	case NotExpr:
		return visitor.VisitNot(visitEvaluator(e.child, visitor))
	case UnboundPredicate:
		return visitor.VisitUnbound(e)
	case BoundPredicate:
		return visitor.VisitBound(e)
	}
	panic(fmt.Errorf("%w: VisitBooleanExpression type %s", ErrNotImplemented, e))
}

// VisitBoundPredicate uses a BoundBooleanExprVisitor to call the appropriate method
// based on the type of operation in the predicate. This is a convenience function
// for implementing the VisitBound method of a BoundBooleanExprVisitor by simply calling
// iceberg.VisitBoundPredicate(pred, this).
//
// If the predicate is a geospatial bbox op (OpBBoxIntersects/OpBBoxNotIntersects)
// and the visitor does not also implement BoundGeospatialExprVisitor[T], this
// panics with an error wrapping ErrNotImplemented. When reached through VisitExpr
// that panic is recovered into a returned error; a caller invoking this directly
// must implement the extension or recover the panic itself.
// Set predicates are dispatched with detached literal sets.
func VisitBoundPredicate[T any](e BoundPredicate, visitor BoundBooleanExprVisitor[T]) T {
	_, trusted := visitor.(trustedBoundSetVisitor)

	return visitBoundPredicate(e, visitor, trusted)
}

// trustedBoundSetVisitor is implemented only inside this module, since
// outside code cannot name internal.BoundPredicateRef. Such visitors get the
// predicate's own sets and VisitInWithExtrema, and must not modify the sets.
type trustedBoundSetVisitor interface {
	BorrowBoundSets(internal.BoundPredicateRef)
}

func visitBoundPredicate[T any](e BoundPredicate, visitor BoundBooleanExprVisitor[T], borrowed bool) T {
	switch e.Op() {
	case OpIn:
		literals := literalSetForVisit(e, borrowed)
		if borrowed {
			if extrema, ok := e.(boundSetExtremaRef); ok {
				minLit, maxLit, hasExtrema := extrema.boundSetExtremaRef()
				if hasExtrema {
					if extremaVisitor, ok := visitor.(boundSetExtremaExprVisitor[T]); ok {
						return extremaVisitor.VisitInWithExtrema(e.Term(), literals, minLit, maxLit)
					}
				}
			}
		}

		return visitor.VisitIn(e.Term(), literals)
	case OpNotIn:
		return visitor.VisitNotIn(e.Term(), literalSetForVisit(e, borrowed))
	case OpIsNan:
		return visitor.VisitIsNan(e.Term())
	case OpNotNan:
		return visitor.VisitNotNan(e.Term())
	case OpIsNull:
		return visitor.VisitIsNull(e.Term())
	case OpNotNull:
		return visitor.VisitNotNull(e.Term())
	case OpEQ:
		return visitor.VisitEqual(e.Term(), e.(BoundLiteralPredicate).Literal())
	case OpNEQ:
		return visitor.VisitNotEqual(e.Term(), e.(BoundLiteralPredicate).Literal())
	case OpGTEQ:
		return visitor.VisitGreaterEqual(e.Term(), e.(BoundLiteralPredicate).Literal())
	case OpGT:
		return visitor.VisitGreater(e.Term(), e.(BoundLiteralPredicate).Literal())
	case OpLTEQ:
		return visitor.VisitLessEqual(e.Term(), e.(BoundLiteralPredicate).Literal())
	case OpLT:
		return visitor.VisitLess(e.Term(), e.(BoundLiteralPredicate).Literal())
	case OpStartsWith:
		return visitor.VisitStartsWith(e.Term(), e.(BoundLiteralPredicate).Literal())
	case OpNotStartsWith:
		return visitor.VisitNotStartsWith(e.Term(), e.(BoundLiteralPredicate).Literal())
	case OpBBoxIntersects, OpBBoxNotIntersects:
		// Geospatial predicates are dispatched through the optional
		// BoundGeospatialExprVisitor extension so visitors that predate (or don't
		// care about) geo support are not forced to implement them. A visitor that
		// doesn't implement it doesn't support geo predicates; panic here is
		// recovered into an error by VisitExpr.
		gv, ok := visitor.(BoundGeospatialExprVisitor[T])
		if !ok {
			panic(fmt.Errorf("%w: visitor %T does not support geospatial bbox predicates",
				ErrNotImplemented, visitor))
		}
		bbox := e.(BoundBBoxPredicate).BBox()
		if e.Op() == OpBBoxIntersects {
			return gv.VisitBBoxIntersects(e.Term(), bbox)
		}

		return gv.VisitBBoxNotIntersects(e.Term(), bbox)
	}
	panic(fmt.Errorf("%w: unhandled bound predicate type: %s", ErrNotImplemented, e))
}

func literalSetForVisit(predicate BoundPredicate, borrowed bool) Set[Literal] {
	setPredicate, ok := predicate.(BoundSetPredicate)
	if !ok {
		panic(fmt.Errorf("%w: %s predicate %T does not implement BoundSetPredicate",
			ErrNotImplemented, predicate.Op(), predicate))
	}
	if borrowed {
		return boundSetLiteralsForVisit(predicate)
	}

	return setPredicate.Literals()
}

// BindExpr recursively binds each portion of an expression using the provided schema.
// Because the expression can end up being simplified to just AlwaysTrue/AlwaysFalse,
// this returns a BooleanExpression.
func BindExpr(s *Schema, expr BooleanExpression, caseSensitive bool) (BooleanExpression, error) {
	return VisitExpr(expr, &bindVisitor{schema: s, caseSensitive: caseSensitive})
}

type bindVisitor struct {
	schema        *Schema
	caseSensitive bool
}

func (*bindVisitor) VisitTrue() BooleanExpression  { return AlwaysTrue{} }
func (*bindVisitor) VisitFalse() BooleanExpression { return AlwaysFalse{} }
func (*bindVisitor) VisitNot(child BooleanExpression) BooleanExpression {
	return NewNot(child)
}

func (*bindVisitor) VisitAnd(left, right BooleanExpression) BooleanExpression {
	return NewAnd(left, right)
}

func (*bindVisitor) VisitOr(left, right BooleanExpression) BooleanExpression {
	return NewOr(left, right)
}

func (b *bindVisitor) VisitUnbound(pred UnboundPredicate) BooleanExpression {
	expr, err := pred.Bind(b.schema, b.caseSensitive)
	if err != nil {
		panic(err)
	}

	return expr
}

func (*bindVisitor) VisitBound(pred BoundPredicate) BooleanExpression {
	panic(fmt.Errorf("%w: found already bound predicate: %s", ErrInvalidArgument, pred))
}

// ExpressionEvaluator returns a function which can be used to evaluate a given expression
// as long as a structlike value is passed which operates like and matches the passed in
// schema.
func ExpressionEvaluator(s *Schema, unbound BooleanExpression, caseSensitive bool) (func(StructLike) (bool, error), error) {
	bound, err := BindExpr(s, unbound, caseSensitive)
	if err != nil {
		return nil, err
	}

	return (&exprEvaluator{bound: bound}).Eval, nil
}

type exprEvaluator struct {
	bound BooleanExpression
	st    StructLike
}

func (e *exprEvaluator) Eval(st StructLike) (bool, error) {
	// Use a per-call evaluator so concurrent callers (e.g. parallel
	// manifest scans in table.Scan.collectManifestEntries) do not race
	// on the shared `st` field. Mirrors the fix in inclusiveMetricsEval
	// from #445.
	ev := exprEvaluator{bound: e.bound, st: st}

	return VisitExprEvaluator(ev.bound, &ev)
}

func (e *exprEvaluator) VisitUnbound(UnboundPredicate) bool {
	panic("found unbound predicate when evaluating expression")
}

func (e *exprEvaluator) VisitBound(pred BoundPredicate) bool {
	return visitBoundPredicate(pred, e, true)
}

func (*exprEvaluator) VisitTrue() bool                { return true }
func (*exprEvaluator) VisitFalse() bool               { return false }
func (*exprEvaluator) VisitNot(child bool) bool       { return !child }
func (*exprEvaluator) VisitAnd(left, right bool) bool { return left && right }
func (*exprEvaluator) VisitOr(left, right bool) bool  { return left || right }

func (e *exprEvaluator) VisitIn(term BoundTerm, literals Set[Literal]) bool {
	v := term.evalToLiteral(e.st)
	if !v.Valid {
		return false
	}

	return literals.Contains(v.Val)
}

func (e *exprEvaluator) VisitNotIn(term BoundTerm, literals Set[Literal]) bool {
	return !e.VisitIn(term, literals)
}

func (e *exprEvaluator) VisitIsNan(term BoundTerm) bool {
	switch term.Type().(type) {
	case Float32Type:
		v := typedTermEval[float32](e.st, term)
		if !v.Valid {
			break
		}

		return math.IsNaN(float64(v.Val))
	case Float64Type:
		v := typedTermEval[float64](e.st, term)
		if !v.Valid {
			break
		}

		return math.IsNaN(v.Val)
	}

	return false
}

func (e *exprEvaluator) VisitNotNan(term BoundTerm) bool {
	return !e.VisitIsNan(term)
}

func (e *exprEvaluator) VisitIsNull(term BoundTerm) bool {
	return term.evalIsNull(e.st)
}

func (e *exprEvaluator) VisitNotNull(term BoundTerm) bool {
	return !term.evalIsNull(e.st)
}

func nullsFirstCmp[T LiteralType](cmp Comparator[T], v1, v2 Optional[T]) int {
	if !v1.Valid {
		if !v2.Valid {
			// both are null
			return 0
		}
		// v1 is null, v2 is not
		return -1
	}

	if !v2.Valid {
		return 1
	}

	return cmp(v1.Val, v2.Val)
}

func typedTermEval[T LiteralType](st StructLike, term BoundTerm) Optional[T] {
	v := term.evalToLiteral(st)
	if !v.Valid {
		return Optional[T]{}
	}

	lit, ok := v.Val.(TypedLiteral[T])
	if !ok {
		panic(fmt.Errorf("%w: term %s evaluated to literal type %s, expected %s",
			ErrType, term, v.Val.Type(), NewLiteral(*new(T)).Type()))
	}

	return Optional[T]{Valid: true, Val: lit.Value()}
}

func typedCmp[T LiteralType](st StructLike, term BoundTerm, lit Literal) int {
	v := typedTermEval[T](st, term)
	var l Optional[T]

	rhs := lit.(TypedLiteral[T])
	if lit != nil {
		l.Valid = true
		l.Val = rhs.Value()
	}

	return nullsFirstCmp(rhs.Comparator(), v, l)
}

// Ordinary predicates use the same signed-zero equality as Arrow row filters.
func typedFloatCmp[T float32 | float64](st StructLike, term BoundTerm, lit Literal) int {
	rhs := lit.(TypedLiteral[T])
	compare := rhs.Comparator()

	return nullsFirstCmp(func(a, b T) int {
		if a == 0 && b == 0 {
			return 0
		}

		return compare(a, b)
	}, typedTermEval[T](st, term), Optional[T]{Valid: true, Val: rhs.Value()})
}

func doCmp(st StructLike, term BoundTerm, lit Literal) int {
	// we already properly casted and converted everything during binding
	// so we can type assert based on the term type
	switch term.Type().(type) {
	case BooleanType:
		return typedCmp[bool](st, term, lit)
	case Int32Type:
		return typedCmp[int32](st, term, lit)
	case Int64Type:
		return typedCmp[int64](st, term, lit)
	case Float32Type:
		return typedFloatCmp[float32](st, term, lit)
	case Float64Type:
		return typedFloatCmp[float64](st, term, lit)
	case DateType:
		return typedCmp[Date](st, term, lit)
	case TimeType:
		return typedCmp[Time](st, term, lit)
	case TimestampType, TimestampTzType:
		return typedCmp[Timestamp](st, term, lit)
	case TimestampNsType, TimestampTzNsType:
		return typedCmp[TimestampNano](st, term, lit)
	case BinaryType, FixedType, GeographyType, GeometryType:
		return typedCmp[[]byte](st, term, lit)
	case StringType:
		return typedCmp[string](st, term, lit)
	case UUIDType:
		return typedCmp[UUID](st, term, lit)
	case DecimalType:
		return typedCmp[Decimal](st, term, lit)
	case VariantType:
		panic("variant values are not comparable")
	}
	panic(ErrType)
}

func (e *exprEvaluator) VisitEqual(term BoundTerm, lit Literal) bool {
	return doCmp(e.st, term, lit) == 0
}

func (e *exprEvaluator) VisitNotEqual(term BoundTerm, lit Literal) bool {
	return doCmp(e.st, term, lit) != 0
}

// The ordering comparisons are false for a NaN value, following IEEE 754 as
// the Arrow row filter does. doCmp alone uses a total order for floating point.

func (e *exprEvaluator) VisitGreater(term BoundTerm, lit Literal) bool {
	return !e.VisitIsNan(term) && doCmp(e.st, term, lit) > 0
}

func (e *exprEvaluator) VisitGreaterEqual(term BoundTerm, lit Literal) bool {
	return !e.VisitIsNan(term) && doCmp(e.st, term, lit) >= 0
}

func (e *exprEvaluator) VisitLess(term BoundTerm, lit Literal) bool {
	return !e.VisitIsNan(term) && doCmp(e.st, term, lit) < 0
}

func (e *exprEvaluator) VisitLessEqual(term BoundTerm, lit Literal) bool {
	return !e.VisitIsNan(term) && doCmp(e.st, term, lit) <= 0
}

func (e *exprEvaluator) VisitStartsWith(term BoundTerm, lit Literal) bool {
	var value, prefix string

	switch lit := lit.(type) {
	case TypedLiteral[string]:
		val := typedTermEval[string](e.st, term)
		if !val.Valid {
			return false
		}
		prefix, value = lit.Value(), val.Val
	case TypedLiteral[[]byte]:
		val := typedTermEval[[]byte](e.st, term)
		if !val.Valid {
			return false
		}
		prefix, value = string(lit.Value()), string(val.Val)
	}

	return strings.HasPrefix(value, prefix)
}

func (e *exprEvaluator) VisitNotStartsWith(term BoundTerm, lit Literal) bool {
	return !e.VisitStartsWith(term, lit)
}

// VisitBBoxIntersects evaluates a geospatial bbox predicate at the row level.
// Row-level geometric evaluation (parsing each row's WKB and testing its
// bounding box) is a query-engine concern - the Iceberg spec only requires
// bbox-based data skipping, which happens in the metrics/manifest evaluators.
// Here the predicate conservatively keeps every row so it never drops a row that
// an engine's own ST_Intersects would retain.
func (e *exprEvaluator) VisitBBoxIntersects(BoundTerm, BoundingBox) bool {
	return true
}

func (e *exprEvaluator) VisitBBoxNotIntersects(BoundTerm, BoundingBox) bool {
	// Keep every row, for the same reason as VisitBBoxIntersects above: row-level
	// geometric evaluation is a query-engine concern, and bounds alone cannot
	// prove a row does not intersect. Must stay true - returning false here would
	// silently drop rows an engine's own predicate would retain.
	return true
}

// exprEvaluator handles geospatial predicates, so it implements the optional
// BoundGeospatialExprVisitor. The assertion keeps that wiring compile-checked now
// that the geo methods are no longer part of BoundBooleanExprVisitor.
var _ BoundGeospatialExprVisitor[bool] = (*exprEvaluator)(nil)

// RewriteNotExpr rewrites a boolean expression to remove "Not" nodes from the expression
// tree. This is because Projections assume there are no "not" nodes.
//
// Not nodes are replaced by negating the child in the tree. A negated ordering
// comparison also matches NaN, so NOT(x < 5) becomes x >= 5 OR is_nan(x): NaN
// fails both x < 5 and x >= 5, and the result must hold for the same rows as
// the NOT it replaces. That follows IEEE 754 comparison, as a scan's row
// filter and ExpressionEvaluator do.
func RewriteNotExpr(expr BooleanExpression) (BooleanExpression, error) {
	return VisitExpr(expr, rewriteNotVisitor{})
}

type rewriteNotVisitor struct{}

func (rewriteNotVisitor) VisitTrue() BooleanExpression  { return AlwaysTrue{} }
func (rewriteNotVisitor) VisitFalse() BooleanExpression { return AlwaysFalse{} }
func (rewriteNotVisitor) VisitNot(child BooleanExpression) BooleanExpression {
	return negateKeepingNaN(child)
}

// negateKeepingNaN negates expr, which contains no Not nodes, adding an is_nan
// branch to every negated ordering comparison on a floating-point term. And
// and Or recurse here rather than through Negate, which would drop the branch
// for their children.
func negateKeepingNaN(expr BooleanExpression) BooleanExpression {
	switch e := expr.(type) {
	case AndExpr:
		return NewOr(negateKeepingNaN(e.left), negateKeepingNaN(e.right))
	case OrExpr:
		return NewAnd(negateKeepingNaN(e.left), negateKeepingNaN(e.right))
	case UnboundPredicate:
		if isOrderingOp(e.Op()) {
			// IsNaN binds to AlwaysFalse for a term that isn't floating point.
			return NewOr(e.Negate(), IsNaN(e.Term()))
		}
	case BoundPredicate:
		if isOrderingOp(e.Op()) && isFloatingPoint(e.Term().Type()) {
			return NewOr(e.Negate(), createBoundUnaryPredicate(OpIsNan, e.Term()))
		}
	}

	return expr.Negate()
}

func isOrderingOp(op Operation) bool {
	switch op {
	case OpLT, OpLTEQ, OpGT, OpGTEQ:
		return true
	}

	return false
}

func isFloatingPoint(typ Type) bool {
	switch typ.(type) {
	case Float32Type, Float64Type:
		return true
	}

	return false
}

func (rewriteNotVisitor) VisitAnd(left, right BooleanExpression) BooleanExpression {
	return NewAnd(left, right)
}

func (rewriteNotVisitor) VisitOr(left, right BooleanExpression) BooleanExpression {
	return NewOr(left, right)
}

func (rewriteNotVisitor) VisitUnbound(pred UnboundPredicate) BooleanExpression {
	return pred
}

func (rewriteNotVisitor) VisitBound(pred BoundPredicate) BooleanExpression {
	return pred
}

// ExtractFieldIDs returns a slice containing the field IDs which are referenced
// by any terms in the given expression. This enables retrieving exactly which
// fields are needed for an expression.
func ExtractFieldIDs(expr BooleanExpression) ([]int, error) {
	res, err := VisitExpr(expr, expressionFieldIDs{})
	if err != nil {
		return nil, err
	}

	out := make([]int, 0, len(res))

	return slices.AppendSeq(out, maps.Keys(res)), nil
}

type expressionFieldIDs struct{}

func (expressionFieldIDs) VisitTrue() map[int]struct{} {
	return map[int]struct{}{}
}

func (expressionFieldIDs) VisitFalse() map[int]struct{} {
	return map[int]struct{}{}
}

func (expressionFieldIDs) VisitNot(child map[int]struct{}) map[int]struct{} {
	return child
}

func (expressionFieldIDs) VisitAnd(left, right map[int]struct{}) map[int]struct{} {
	maps.Insert(left, maps.All(right))

	return left
}

func (expressionFieldIDs) VisitOr(left, right map[int]struct{}) map[int]struct{} {
	maps.Insert(left, maps.All(right))

	return left
}

func (expressionFieldIDs) VisitUnbound(UnboundPredicate) map[int]struct{} {
	panic("expression field IDs only works for bound expressions")
}

func (expressionFieldIDs) VisitBound(pred BoundPredicate) map[int]struct{} {
	return map[int]struct{}{
		pred.Ref().Field().ID: {},
	}
}

// TranslateColumnNames converts the names of columns in an expression by looking up
// the field IDs in the file schema. If columns don't exist they are replaced with
// AlwaysFalse or AlwaysTrue depending on the operator and, for a predicate that
// is NULL for a null value, on whether it is under NOT.
func TranslateColumnNames(expr BooleanExpression, fileSchema *Schema) (BooleanExpression, error) {
	res, extracts, err := TranslateColumnNamesForScan(expr, fileSchema)
	if err != nil {
		return nil, err
	}
	if len(extracts) > 0 {
		return nil, fmt.Errorf("%w: variant extract terms require TranslateColumnNamesForScan", ErrNotImplemented)
	}

	return res, nil
}

// TranslateColumnNamesForPruning is TranslateColumnNames for expressions used
// only to prune files or row groups from statistics. It differs in keeping
// geospatial bbox predicates, rebuilt over the file's column name, so
// statistics-based evaluators can use them. Such an expression must never reach
// the record filter, which has no form for bbox predicates. A bbox over a column
// missing from the file becomes AlwaysTrue, which keeps the file.
func TranslateColumnNamesForPruning(expr BooleanExpression, fileSchema *Schema) (BooleanExpression, error) {
	tr := &scanTranslator{
		fileSchema: fileSchema,
		nextID:     fileSchema.HighestFieldID() + 1,
		byKey:      map[string]int{},
		keepBBox:   true,
	}

	res, err := VisitExpr(expr, tr)
	if err != nil {
		return nil, err
	}
	if len(tr.columns) > 0 {
		return nil, fmt.Errorf("%w: variant extract terms require TranslateColumnNamesForScan", ErrNotImplemented)
	}

	return resolveNullColumns(res, false), nil
}

// VariantExtractColumn describes a synthetic column that materializes one variant extract term for filtering.
type VariantExtractColumn struct {
	Term       BoundExtract
	FieldID    int
	Name       string
	SourcePath []string
}

// TranslateColumnNamesForScan translates a bound filter to the file schema, mapping variant extract terms to synthetic reference columns.
func TranslateColumnNamesForScan(expr BooleanExpression, fileSchema *Schema) (BooleanExpression, []VariantExtractColumn, error) {
	tr := &scanTranslator{
		fileSchema: fileSchema,
		nextID:     fileSchema.HighestFieldID() + 1,
		byKey:      map[string]int{},
	}

	res, err := VisitExpr(expr, tr)
	if err != nil {
		return nil, nil, err
	}

	return resolveNullColumns(res, false), tr.columns, nil
}

// nullColumn stands for a predicate over a column that is null for every row
// of a file, which is NULL rather than false. resolveNullColumns replaces it
// before translation returns, and it must not escape TranslateColumnNamesForScan:
// Op reports OpFalse, which is only right where no NOT applies.
type nullColumn struct{}

func (nullColumn) String() string            { return "NullColumn()" }
func (nullColumn) Op() Operation             { return OpFalse }
func (nullColumn) Negate() BooleanExpression { return nullColumn{} }
func (nullColumn) Equals(other BooleanExpression) bool {
	_, ok := other.(nullColumn)

	return ok
}

// resolveNullColumns replaces each nullColumn so that the expression is true
// for exactly the rows it is true for under three-valued logic, as the row
// filter evaluates a stored null. AND and OR are monotone, so a NULL can be
// read as false under an even number of NOTs and as true under an odd number:
// NOT(x = 5) must stay NULL, not become true.
func resolveNullColumns(expr BooleanExpression, negated bool) BooleanExpression {
	switch e := expr.(type) {
	case nullColumn:
		if negated {
			return AlwaysTrue{}
		}

		return AlwaysFalse{}
	case NotExpr:
		return NewNot(resolveNullColumns(e.child, !negated))
	case AndExpr:
		return NewAnd(resolveNullColumns(e.left, negated), resolveNullColumns(e.right, negated))
	case OrExpr:
		return NewOr(resolveNullColumns(e.left, negated), resolveNullColumns(e.right, negated))
	}

	return expr
}

type scanTranslator struct {
	fileSchema *Schema
	nextID     int
	nameSeq    int
	byKey      map[string]int
	columns    []VariantExtractColumn
	// keepBBox rebuilds bbox predicates instead of collapsing them to AlwaysTrue;
	// set only for statistics pruning (see TranslateColumnNamesForPruning).
	keepBBox bool
}

type defaultValueStruct []any

func (s defaultValueStruct) Size() int            { return len(s) }
func (s defaultValueStruct) Get(pos int) any      { return s[pos] }
func (s defaultValueStruct) Set(pos int, val any) { s[pos] = val }

func (*scanTranslator) VisitTrue() BooleanExpression  { return AlwaysTrue{} }
func (*scanTranslator) VisitFalse() BooleanExpression { return AlwaysFalse{} }
func (*scanTranslator) VisitNot(child BooleanExpression) BooleanExpression {
	return NewNot(child)
}

func (*scanTranslator) VisitAnd(left, right BooleanExpression) BooleanExpression {
	return NewAnd(left, right)
}

func (*scanTranslator) VisitOr(left, right BooleanExpression) BooleanExpression {
	return NewOr(left, right)
}

func (*scanTranslator) VisitUnbound(pred UnboundPredicate) BooleanExpression {
	panic(fmt.Errorf("%w: expected bound predicate, got: %s", ErrInvalidArgument, pred.Term()))
}

// nullColumnResult folds a predicate over a column that is null for every row
// of a file. IsNull and NotNaN match a null, as they do for a stored null in
// the row filter, and NotNull and IsNaN don't. Every other predicate is NULL.
func nullColumnResult(op Operation) BooleanExpression {
	switch op {
	case OpIsNull, OpNotNan:
		return AlwaysTrue{}
	case OpNotNull, OpIsNan:
		return AlwaysFalse{}
	default:
		return nullColumn{}
	}
}

func (t *scanTranslator) extractRef(ext BoundExtract) Reference {
	key := ext.String()
	idx, ok := t.byKey[key]
	if !ok {
		sourcePath := t.fileSchema.columnPathSegments(ext.Ref().Field().ID)
		idx = len(t.columns)
		t.columns = append(t.columns, VariantExtractColumn{
			Term:       ext,
			FieldID:    t.nextID,
			Name:       t.syntheticName(),
			SourcePath: sourcePath,
		})
		t.nextID++
		t.byKey[key] = idx
	}

	return Reference(t.columns[idx].Name)
}

// syntheticName returns a derived-column name absent from the file schema.
func (t *scanTranslator) syntheticName() string {
	for {
		name := fmt.Sprintf("_variant_extract_%d", t.nameSeq)
		t.nameSeq++
		if _, found := t.fileSchema.FindFieldByName(name); !found {
			return name
		}
	}
}

func unbindPredicate(pred BoundPredicate, ref Reference) UnboundPredicate {
	switch p := pred.(type) {
	case BoundUnaryPredicate:
		return p.AsUnbound(ref)
	case BoundLiteralPredicate:
		return p.AsUnbound(ref, p.Literal())
	case BoundSetPredicate:
		return p.AsUnbound(ref, boundSetLiteralsForVisit(p).Members())
	default:
		panic(fmt.Errorf("%w: unsupported predicate: %s", ErrNotImplemented, pred))
	}
}

func initialDefaultLiteral(field NestedField) (Literal, error) {
	switch typ := field.Type.(type) {
	case BinaryType, FixedType:
		if val, ok := field.InitialDefault.([]byte); ok {
			return BinaryLiteral(val).To(field.Type)
		}
		// Metadata defaults are spec hex strings. The shared decoder also accepts
		// legacy base64 written by iceberg-go v0.6.0.
		if val, ok := field.InitialDefault.(string); ok {
			fixedLen := -1
			if fixed, ok := typ.(FixedType); ok {
				fixedLen = fixed.Len()
			}
			decoded, err := internal.DecodeDefaultBytes(val, fixedLen)
			if err != nil {
				return nil, err
			}

			return BinaryLiteral(decoded).To(field.Type)
		}
	case DecimalType:
		if val, ok := field.InitialDefault.(Decimal); ok {
			return DecimalLiteral(val).To(field.Type)
		}
	}

	data, err := json.Marshal(field.InitialDefault)
	if err != nil {
		return nil, err
	}

	return decodeValue(data, field.Type)
}

func (t *scanTranslator) VisitBound(pred BoundPredicate) BooleanExpression {
	// A bbox predicate has no substrait/record-filter form; it is evaluated only
	// during metrics-based file pruning, so the record filter must conservatively
	// keep every row.
	if bb, ok := pred.(BoundBBoxPredicate); ok {
		if !t.keepBBox {
			return AlwaysTrue{}
		}
		name, found := t.fileSchema.FindColumnName(pred.Term().Ref().Field().ID)
		if !found {
			return AlwaysTrue{}
		}

		return &unboundBBoxPredicate{op: pred.Op(), term: Reference(name), bbox: bb.BBox()}
	}

	var ref Reference
	if ext, ok := pred.Term().(BoundExtract); ok {
		// If the variant column is absent from this file, the extracted path is null
		// for every row. Handle it here rather than fabricating an all-null derived
		// column downstream.
		if _, found := t.fileSchema.FindColumnName(ext.Ref().Field().ID); !found {
			return nullColumnResult(pred.Op())
		}
		ref = t.extractRef(ext)
	} else {
		fileColName, found := t.fileSchema.FindColumnName(pred.Term().Ref().Field().ID)
		if !found {
			// in the case of schema evolution, the column might not be present
			// in the file schema when reading older data
			field := pred.Ref().Field()
			// A nested field can still be null when an optional parent is null, so
			// its default is not a file-wide constant. Preserve the existing
			// missing-column behavior until translation has row-level parent state.
			if field.InitialDefault == nil || len(pred.Ref().PosPath()) > 1 {
				return nullColumnResult(pred.Op())
			}
			// The spec requires geo defaults to be null, but fail open for metadata
			// written by non-conforming V3 writers rather than aborting the scan.
			switch field.Type.(type) {
			case GeometryType, GeographyType:
				return AlwaysTrue{}
			}

			withContext := func(err error) error {
				return fmt.Errorf("initial-default for column %q (id %d): %w",
					field.Name, field.ID, err)
			}
			eval, err := ExpressionEvaluator(NewSchema(0, field),
				unbindPredicate(pred, Reference(field.Name)), true)
			if err != nil {
				panic(withContext(err))
			}

			lit, err := initialDefaultLiteral(field)
			if err != nil {
				panic(withContext(err))
			}

			matches, err := eval(defaultValueStruct{lit.Any()})
			if err != nil {
				panic(withContext(err))
			}
			if matches {
				return AlwaysTrue{}
			}

			return AlwaysFalse{}
		}
		ref = Reference(fileColName)

		// A file written before the column was promoted from float to double
		// still holds floats. Compare them without narrowing the literal.
		if fileField, ok := t.fileSchema.FindFieldByID(pred.Ref().Field().ID); ok {
			if fileField.Type.Equals(PrimitiveTypes.Float32) &&
				pred.Ref().Type().Equals(PrimitiveTypes.Float64) {
				return promotedFloatPredicate(pred, ref)
			}
			if flooredNanosecondColumn(fileField.Type, pred.Ref().Type()) {
				return flooredTimestampPredicate(pred, ref)
			}
		}
	}

	return unbindPredicate(pred, ref)
}

// floatNeighbors returns the largest float below and the smallest float above
// v when v has no exact float value. It returns ok false when v has an exact
// float value, or is infinite or NaN.
func floatNeighbors(v float64) (below, above float32, ok bool) {
	switch {
	case math.IsInf(v, 0):
		return 0, 0, false
	case v > math.MaxFloat32:
		return math.MaxFloat32, float32(math.Inf(1)), true
	case v < -math.MaxFloat32:
		return float32(math.Inf(-1)), -math.MaxFloat32, true
	}

	f := float32(v)
	switch {
	case float64(f) < v:
		return f, math.Nextafter32(f, float32(math.Inf(1))), true
	case float64(f) > v:
		return math.Nextafter32(f, float32(math.Inf(-1))), f, true
	}

	return 0, 0, false
}

// promotedFloatPredicate translates a predicate on a double column for a file
// written before the column was promoted from float. A float widens to a
// double exactly, so the predicate is rewritten to compare the float values
// with the nearest floats around the literal instead of narrowing the literal,
// which would round it to a float that rows can equal or exceed.
func promotedFloatPredicate(pred BoundPredicate, ref Reference) BooleanExpression {
	// x = v and x != v for a v with no exact float value. x equals at most one
	// of the two floats around v, so equalsBoth is false and differsFromOne is
	// true for every non-NULL value, NaN included. Both stay NULL for a NULL
	// row, as the double comparison does, also when the predicate is negated.
	equalsBoth := func(below, above float32) BooleanExpression {
		return NewAnd(EqualTo(ref, below), EqualTo(ref, above))
	}
	differsFromOne := func(below, above float32) BooleanExpression {
		return NewOr(NotEqualTo(ref, below), NotEqualTo(ref, above))
	}

	switch p := pred.(type) {
	case BoundLiteralPredicate:
		lit, ok := p.Literal().(Float64Literal)
		if !ok {
			break
		}
		below, above, ok := floatNeighbors(float64(lit))
		if !ok {
			break
		}

		switch p.Op() {
		case OpLT, OpLTEQ:
			return LessThanEqual(ref, below)
		case OpGT, OpGTEQ:
			return GreaterThanEqual(ref, above)
		case OpEQ:
			return equalsBoth(below, above)
		case OpNEQ:
			return differsFromOne(below, above)
		}
	case BoundSetPredicate:
		// A member with no exact float value never equals a row, so it is
		// dropped. When no member is left, the neighbors of a dropped member
		// give the predicate that is false (IN) or true (NOT IN) for every value.
		// Any of them works. The smallest one keeps the result deterministic.
		var exact []float32
		var below, above float32
		inexact := false
		for _, m := range boundSetLiteralsForVisit(p).Members() {
			v, ok := m.(Float64Literal)
			if !ok {
				return unbindPredicate(pred, ref)
			}
			if b, a, ok := floatNeighbors(float64(v)); ok {
				if !inexact || b < below {
					below, above = b, a
				}
				inexact = true
			} else {
				exact = append(exact, float32(v))
			}
		}
		if !inexact {
			break
		}

		switch {
		case p.Op() == OpIn && len(exact) > 0:
			return IsIn(ref, exact...)
		case p.Op() == OpIn:
			return equalsBoth(below, above)
		case p.Op() == OpNotIn && len(exact) > 0:
			return NotIn(ref, exact...)
		case p.Op() == OpNotIn:
			return differsFromOne(below, above)
		}
	}

	return unbindPredicate(pred, ref)
}

// flooredNanosecondColumn reports whether a file stores a microsecond column
// at nanosecond precision, as Spark's INT96 timestamps do. The scan floors
// such a column to the microsecond, so its filter must compare floored values.
func flooredNanosecondColumn(fileType, readType Type) bool {
	switch fileType.(type) {
	case TimestampNsType:
		_, ok := readType.(TimestampType)

		return ok
	case TimestampTzNsType:
		_, ok := readType.(TimestampTzType)

		return ok
	}

	return false
}

// flooredTimestampPredicate rewrites a predicate on a microsecond value v for a
// file that stores the column in nanoseconds, which the scan floors to the
// microsecond. A row matches v when its nanoseconds fall in
// [v*1000, v*1000+999], so the predicate becomes a range over that interval.
// Comparing the nanoseconds with v*1000 instead would let x > v match a row
// the scan returns as v. The range form also keeps row-group statistics and
// dictionary pruning correct, since both see the file's nanoseconds.
func flooredTimestampPredicate(pred BoundPredicate, ref Reference) BooleanExpression {
	equals := func(lo, hi TimestampNano) BooleanExpression {
		return NewAnd(GreaterThanEqual(ref, lo), LessThanEqual(ref, hi))
	}
	differs := func(lo, hi TimestampNano) BooleanExpression {
		return NewOr(LessThan(ref, lo), GreaterThan(ref, hi))
	}
	// A literal outside the nanosecond range equals no stored value. These
	// forms are false (never) or true (always) for every value and NULL for a
	// NULL row, as the original comparison is, also under NOT.
	never, always := equals(1, 0), differs(1, 0)

	// bounds returns the nanoseconds that floor to v, or reports v above
	// (+1) or below (-1) every stored value. The scan floors, so the stored
	// values span FloorDiv(MinInt64, 1000) to MaxInt64/1000 microseconds, and
	// the interval of the lowest one is clamped at MinInt64.
	minMicros := internal.FloorDiv(int64(math.MinInt64), 1000)
	bounds := func(lit Literal) (lo, hi TimestampNano, outside int, ok bool) {
		v, isTs := lit.(TimestampLiteral)
		switch {
		case !isTs:
			return 0, 0, 0, false
		case v > math.MaxInt64/1000:
			return 0, 0, 1, true
		case int64(v) < minMicros:
			return 0, 0, -1, true
		case int64(v) == minMicros:
			return math.MinInt64, TimestampNano(v+1)*1000 - 1, 0, true
		}
		lo = TimestampNano(v) * 1000
		if lo > math.MaxInt64-999 {
			return lo, math.MaxInt64, 0, true
		}

		return lo, lo + 999, 0, true
	}

	switch p := pred.(type) {
	case BoundLiteralPredicate:
		lo, hi, outside, ok := bounds(p.Literal())
		if !ok {
			break
		}
		if outside != 0 {
			switch p.Op() {
			case OpEQ:
				return never
			case OpNEQ:
				return always
			case OpLT, OpLTEQ:
				if outside > 0 {
					return always
				}

				return never
			case OpGT, OpGTEQ:
				if outside < 0 {
					return always
				}

				return never
			}

			break
		}
		switch p.Op() {
		case OpLT:
			return LessThan(ref, lo)
		case OpLTEQ:
			return LessThanEqual(ref, hi)
		case OpGT:
			return GreaterThan(ref, hi)
		case OpGTEQ:
			return GreaterThanEqual(ref, lo)
		case OpEQ:
			return equals(lo, hi)
		case OpNEQ:
			return differs(lo, hi)
		}
	case BoundSetPredicate:
		if p.Op() != OpIn && p.Op() != OpNotIn {
			break
		}
		// A member outside the nanosecond range matches no row, so it is
		// dropped. When none is left, IN is never true and NOT IN always.
		var out BooleanExpression
		for _, m := range boundSetLiteralsForVisit(p).Members() {
			lo, hi, outside, ok := bounds(m)
			if !ok {
				return unbindPredicate(pred, ref)
			}
			if outside != 0 {
				continue
			}
			switch {
			case out == nil && p.Op() == OpIn:
				out = equals(lo, hi)
			case out == nil:
				out = differs(lo, hi)
			case p.Op() == OpIn:
				out = NewOr(out, equals(lo, hi))
			default:
				out = NewAnd(out, differs(lo, hi))
			}
		}
		switch {
		case out != nil:
			return out
		case p.Op() == OpIn:
			return never
		default:
			return always
		}
	}

	return unbindPredicate(pred, ref)
}

// sanitizedLiteralMask is the placeholder substituted for every literal value in
// a sanitized expression. It carries no information about the original value.
const sanitizedLiteralMask = "(redacted)"

// SanitizeExpression returns a copy of expr with every predicate literal replaced
// by an opaque placeholder while preserving the boolean structure, column
// references, and operations. It lets a filter be emitted somewhere untrusted
// (e.g. a metrics ScanReport shipped to a REST sink) without leaking the literal
// values a user scanned with, mirroring the intent of Java's ExpressionUtil.sanitize.
//
// The only guarantee is that no user value leaks: the exact placeholder text is
// not part of the contract and may change. In particular, unlike Java — which
// substitutes type-shaped placeholders (e.g. "(2-digit-int)") — every literal is
// masked with the same marker, since the goal is to withhold the values, not to
// preserve their shape or stay structurally comparable across clients. Set
// predicates (IN / NOT IN) keep their arity so the operation is not
// misrepresented, but the members are masked.
func SanitizeExpression(expr BooleanExpression) (BooleanExpression, error) {
	res, err := VisitExpr(expr, sanitizeVisitor{})
	if err != nil {
		return nil, err
	}

	return res.expr, nil
}

// sanitizedResult is the masked expression plus whether its subtree held a non-serializable term.
type sanitizedResult struct {
	expr              BooleanExpression
	hasUnserializable bool
}

type sanitizeVisitor struct{}

func (sanitizeVisitor) VisitTrue() sanitizedResult  { return sanitizedResult{expr: AlwaysTrue{}} }
func (sanitizeVisitor) VisitFalse() sanitizedResult { return sanitizedResult{expr: AlwaysFalse{}} }
func (sanitizeVisitor) VisitNot(child sanitizedResult) sanitizedResult {
	// Over-broad but never AlwaysFalse: a NOT over any unserializable descendant collapses the whole subtree, dropping serializable siblings from the report.
	if child.hasUnserializable {
		return sanitizedResult{expr: AlwaysTrue{}, hasUnserializable: true}
	}

	return sanitizedResult{expr: NewNot(child.expr)}
}

func (sanitizeVisitor) VisitAnd(left, right sanitizedResult) sanitizedResult {
	return sanitizedResult{expr: NewAnd(left.expr, right.expr), hasUnserializable: left.hasUnserializable || right.hasUnserializable}
}

func (sanitizeVisitor) VisitOr(left, right sanitizedResult) sanitizedResult {
	return sanitizedResult{expr: NewOr(left.expr, right.expr), hasUnserializable: left.hasUnserializable || right.hasUnserializable}
}

func (sanitizeVisitor) VisitUnbound(pred UnboundPredicate) sanitizedResult {
	// An extract term has no REST expression-JSON form; keeping it would fail json.Marshal. Collapse it like bbox (mirrors VisitBound).
	if _, ok := pred.Term().(*unboundExtract); ok {
		return sanitizedResult{expr: AlwaysTrue{}, hasUnserializable: true}
	}

	switch p := pred.(type) {
	case *unboundBBoxPredicate:
		// A bbox predicate carries query-box coordinates, not a per-row user
		// literal, and has no REST expression-JSON form (see MarshalJSON).
		// Collapse it to always-true so the surrounding expression still
		// sanitizes and serializes; nothing user-provided leaks.
		return sanitizedResult{expr: AlwaysTrue{}, hasUnserializable: true}
	case *unboundUnaryPredicate:
		// No literal to mask; the op and term are safe to keep as-is.
		return sanitizedResult{expr: pred}
	case *unboundLiteralPredicate:
		return sanitizedResult{expr: sanitizeLiteralPredicate(p.op, p.term)}
	case *unboundSetPredicate:
		return sanitizedResult{expr: sanitizeSetPredicate(p.op, p.term, p.lits.Len())}
	default:
		panic(fmt.Errorf("%w: unsupported predicate: %s", ErrNotImplemented, pred))
	}
}

func (sanitizeVisitor) VisitBound(pred BoundPredicate) sanitizedResult {
	// A bbox predicate carries query-box coordinates, not a per-row user literal,
	// and has no REST expression-JSON form (see MarshalJSON), so it cannot be
	// rebuilt as a reference predicate like the cases below. Collapse it to
	// always-true so the surrounding expression still sanitizes and serializes;
	// nothing user-provided leaks. Matched before ref is taken and on the exported
	// BoundBBoxPredicate interface (mirrors scanTranslator).
	if _, ok := pred.(BoundBBoxPredicate); ok {
		return sanitizedResult{expr: AlwaysTrue{}, hasUnserializable: true}
	}

	// An extract term has no reference form; rebuilding over its Ref() would leak the whole variant column name. Collapse it like bbox.
	if _, ok := pred.Term().(BoundExtract); ok {
		return sanitizedResult{expr: AlwaysTrue{}, hasUnserializable: true}
	}

	// Rebuild over the column name as an unbound reference: the sanitized form is
	// only serialized or logged, and an unbound predicate with a masked string
	// literal serializes without needing the field's type.
	ref := Reference(boundRefName(pred.Term().Ref()))
	term := unboundTermForBound(pred.Term(), ref)
	switch p := pred.(type) {
	case BoundUnaryPredicate:
		return sanitizedResult{expr: UnaryPredicate(p.Op(), term)}
	case BoundLiteralPredicate:
		return sanitizedResult{expr: sanitizeLiteralPredicate(p.Op(), term)}
	case BoundSetPredicate:
		return sanitizedResult{expr: sanitizeSetPredicate(p.Op(), term, boundSetLiteralsForVisit(p).Len())}
	default:
		panic(fmt.Errorf("%w: unsupported predicate: %s", ErrNotImplemented, pred))
	}
}

func sanitizeLiteralPredicate(op Operation, term UnboundTerm) BooleanExpression {
	return LiteralPredicate(op, term, NewLiteral(sanitizedLiteralMask))
}

// sanitizeSetPredicate rebuilds a set predicate with count masked members. The
// masks are made distinct so the set does not collapse (which would turn IN into
// EQ); the suffix reveals only the number of values, never a value itself.
func sanitizeSetPredicate(op Operation, term UnboundTerm, count int) BooleanExpression {
	masks := make([]Literal, count)
	for i := range masks {
		masks[i] = NewLiteral(fmt.Sprintf("%s-%d", sanitizedLiteralMask, i+1))
	}

	return SetPredicate(op, term, masks)
}
