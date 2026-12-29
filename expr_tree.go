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
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
)

// The expression tree holds the JSON grammar of the expressions spec (Appendix
// B) as written, before any schema is applied. ParseExpr parses into it and
// then lowers it to the BooleanExpression model, which holds only a subset.

// valueExpr is an EXPR of the grammar: a constExpr, a refExpr or an applyExpr.
type valueExpr interface {
	isValueExpr()
}

// constExpr is a constant. Its value stays raw because the type that decodes
// it is only known when lowering: the field type with a schema, otherwise the
// data-type, otherwise the base JSON kind. wrapped records a constant read as
// a {"type":"literal",...} object, so it writes back as one.
type constExpr struct {
	value    json.RawMessage
	dataType Type
	wrapped  bool
}

// refExpr is a reference by name or by field id; exactly one is set.
type refExpr struct {
	name *string
	id   *int
}

// funcRef is a function reference in its normalized form: an optional catalog
// and an identifier of one or more names. form is the spelling it was read in.
type funcRef struct {
	catalog    *string
	identifier []string
	form       funcRefForm
}

// funcRefForm is a spelling of a FUNC_REF.
type funcRefForm uint8

const (
	funcRefName funcRefForm = iota
	funcRefList
	funcRefObject
)

type applyExpr struct {
	function funcRef
	args     []funcArg
}

// funcArg is an argument of an apply: either a value expression or a predicate.
type funcArg struct {
	value valueExpr
	pred  *predNode
}

func (constExpr) isValueExpr() {}
func (refExpr) isValueExpr()   {}
func (applyExpr) isValueExpr() {}

// literalsExpr is the LITERALS of a set test. object records the
// {"type":"literals",...} form, with its data-type if any.
type literalsExpr struct {
	values   []constExpr
	object   bool
	dataType Type
}

// predNode is a PREDICATE. op picks the fields in use: none for OpTrue and
// OpFalse, inner for OpNot, left and right for OpAnd and OpOr, operand for
// unary tests, lhs and rhs for comparisons, and operand and values for set
// tests. A deprecated term form is kept as its decoded node in deprecated and
// lowered by decodePredicate. literal records OpTrue and OpFalse read as a
// {"type":"literal",...} object.
type predNode struct {
	op          Operation
	inner       *predNode
	left, right *predNode
	operand     valueExpr
	lhs, rhs    valueExpr
	values      literalsExpr
	deprecated  *exprDecodeNode
	literal     bool
}

// valueExprNode is the union of the object keys of the value expressions.
type valueExprNode struct {
	Type      string            `json:"type"`
	Value     json.RawMessage   `json:"value"`
	Values    []json.RawMessage `json:"values"`
	DataType  json.RawMessage   `json:"data-type"`
	Name      *string           `json:"name"`
	ID        *int              `json:"id"`
	Function  json.RawMessage   `json:"function"`
	Arguments []json.RawMessage `json:"arguments"`
}

func parsePredicate(raw json.RawMessage) (*predNode, error) {
	// A bare boolean is AlwaysTrue/AlwaysFalse; anything else is a node object.
	tok, err := firstToken(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot parse expression: %s", ErrInvalidArgument, err)
	}
	if b, ok := tok.(bool); ok {
		return boolPredicate(b), nil
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, fmt.Errorf("%w: cannot parse expression from %s", ErrInvalidArgument, raw)
	}

	var node exprDecodeNode
	if err := json.Unmarshal(raw, &node); err != nil {
		return nil, fmt.Errorf("%w: cannot parse expression: %s", ErrInvalidArgument, err)
	}
	// A null values list is treated as absent, as with a nil slice.
	if bytes.Equal(node.Values, []byte("null")) {
		node.Values = nil
	}

	switch node.Type {
	case "literal":
		// {"type":"literal","value":<bool>} is an alternate spelling of a constant.
		// A missing or null value would unmarshal to false and silently become
		// AlwaysFalse, turning a corrupt payload into "filter everything out".
		if len(node.Value) == 0 || bytes.Equal(node.Value, []byte("null")) {
			return nil, fmt.Errorf("%w: literal expression is missing a boolean value", ErrInvalidArgument)
		}
		var bv bool
		if err := json.Unmarshal(node.Value, &bv); err != nil {
			return nil, fmt.Errorf("%w: cannot parse literal expression: %s", ErrInvalidArgument, err)
		}

		n := boolPredicate(bv)
		n.literal = true

		return n, nil
	case "reference", "apply":
		return nil, fmt.Errorf("%w: expected a predicate, got a %s value expression", ErrInvalidArgument, node.Type)
	}

	op, ok := jsonToOp[node.Type]
	if !ok {
		return nil, fmt.Errorf("%w: unknown expression type %q", ErrInvalidArgument, node.Type)
	}

	switch op {
	case OpNot:
		inner, err := parsePredicate(node.Child)
		if err != nil {
			return nil, err
		}

		return &predNode{op: op, inner: inner}, nil
	case OpAnd, OpOr:
		left, err := parsePredicate(node.Left)
		if err != nil {
			return nil, err
		}
		right, err := parsePredicate(node.Right)
		if err != nil {
			return nil, err
		}

		return &predNode{op: op, left: left, right: right}, nil
	}

	if len(node.Child) == 0 && len(node.Left) == 0 && len(node.Right) == 0 {
		return &predNode{op: op, deprecated: &node}, nil
	}
	if len(node.Term) != 0 {
		return nil, fmt.Errorf("%w: predicate %s must not have both a term and an operand", ErrInvalidArgument, node.Type)
	}

	return parseTest(op, node)
}

func boolPredicate(b bool) *predNode {
	if b {
		return &predNode{op: OpTrue}
	}

	return &predNode{op: OpFalse}
}

// parseTest reads the spec forms of a test: {"type":UNARY_OP,"child":EXPR},
// {"type":CMP_OP,"left":EXPR,"right":EXPR} and
// {"type":SET_OP,"child":EXPR,"values":LITERALS}.
func parseTest(op Operation, node exprDecodeNode) (*predNode, error) {
	switch {
	case unaryOps[op]:
		if len(node.Left) != 0 || len(node.Right) != 0 || len(node.Value) != 0 || node.Values != nil {
			return nil, fmt.Errorf("%w: unary predicate %s must have only a child", ErrInvalidArgument, node.Type)
		}
		operand, err := parseOperand(node.Child, node.Type)
		if err != nil {
			return nil, err
		}

		return &predNode{op: op, operand: operand}, nil
	case literalOps[op]:
		if len(node.Left) == 0 || len(node.Right) == 0 {
			return nil, fmt.Errorf("%w: predicate %s needs a left and a right", ErrInvalidArgument, node.Type)
		}
		if len(node.Child) != 0 || len(node.Value) != 0 || node.Values != nil {
			return nil, fmt.Errorf("%w: predicate %s must have only a left and a right", ErrInvalidArgument, node.Type)
		}
		lhs, err := parseValueExpr(node.Left)
		if err != nil {
			return nil, err
		}
		rhs, err := parseValueExpr(node.Right)
		if err != nil {
			return nil, err
		}
		for _, operand := range []valueExpr{lhs, rhs} {
			c, ok := operand.(constExpr)
			if ok && c.isNull() {
				return nil, fmt.Errorf("%w: predicate %s compares with a null constant", ErrInvalidArgument, node.Type)
			}
			if ok && c.isNaN() {
				return nil, fmt.Errorf("%w: predicate %s compares with a NaN constant", ErrInvalidArgument, node.Type)
			}
		}

		return &predNode{op: op, lhs: lhs, rhs: rhs}, nil
	case setOps[op]:
		if node.Values == nil {
			return nil, fmt.Errorf("%w: predicate %s is missing values", ErrInvalidArgument, node.Type)
		}
		if len(node.Left) != 0 || len(node.Right) != 0 || len(node.Value) != 0 {
			return nil, fmt.Errorf("%w: predicate %s must have only a child and values", ErrInvalidArgument, node.Type)
		}
		operand, err := parseOperand(node.Child, node.Type)
		if err != nil {
			return nil, err
		}
		values, err := parseLiterals(node.Values)
		if err != nil {
			return nil, err
		}
		for _, c := range values.values {
			if c.isNull() {
				return nil, fmt.Errorf("%w: predicate %s has a null value", ErrInvalidArgument, node.Type)
			}
			if c.isNaN() {
				return nil, fmt.Errorf("%w: predicate %s has a NaN value", ErrInvalidArgument, node.Type)
			}
		}

		return &predNode{op: op, operand: operand, values: values}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported predicate operation %s", ErrInvalidArgument, op)
	}
}

func parseOperand(raw json.RawMessage, nodeType string) (valueExpr, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: predicate %s is missing an operand", ErrInvalidArgument, nodeType)
	}

	return parseValueExpr(raw)
}

// parseValueExpr reads an EXPR. A JSON object is a node selected by its type;
// any other JSON value, a string included, is a bare constant.
func parseValueExpr(raw json.RawMessage) (valueExpr, error) {
	tok, err := firstToken(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot parse operand: %s", ErrInvalidArgument, err)
	}
	if tok != json.Delim('{') {
		return constExpr{value: raw}, nil
	}

	var node valueExprNode
	if err := json.Unmarshal(raw, &node); err != nil {
		return nil, fmt.Errorf("%w: cannot parse operand: %s", ErrInvalidArgument, err)
	}
	switch node.Type {
	case "literal":
		return parseLiteralNode(node)
	case "reference":
		switch {
		case node.Name != nil:
			return refExpr{name: node.Name}, nil
		case node.ID != nil:
			return refExpr{id: node.ID}, nil
		default:
			return nil, fmt.Errorf("%w: reference is missing a name", ErrInvalidArgument)
		}
	case "apply":
		function, err := parseFuncRef(node.Function)
		if err != nil {
			return nil, err
		}
		args := make([]funcArg, 0, len(node.Arguments))
		for _, a := range node.Arguments {
			arg, err := parseFuncArg(a)
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
		}

		return applyExpr{function: function, args: args}, nil
	default:
		return nil, fmt.Errorf("%w: cannot parse operand with type %q", ErrInvalidArgument, node.Type)
	}
}

// parseFuncArg reads a FUNC_ARG. An object whose type is a predicate operation
// is a predicate; anything else, bare true and false included, is a value
// expression, since a boolean constant and a constant predicate are spelled
// the same.
func parseFuncArg(raw json.RawMessage) (funcArg, error) {
	var probe struct {
		Type string `json:"type"`
	}
	if tok, err := firstToken(raw); err == nil && tok == json.Delim('{') {
		if err := json.Unmarshal(raw, &probe); err != nil {
			return funcArg{}, fmt.Errorf("%w: cannot parse argument: %s", ErrInvalidArgument, err)
		}
	}
	if _, isPredicate := jsonToOp[probe.Type]; isPredicate {
		pred, err := parsePredicate(raw)
		if err != nil {
			return funcArg{}, err
		}

		return funcArg{pred: pred}, nil
	}

	value, err := parseValueExpr(raw)
	if err != nil {
		return funcArg{}, err
	}

	return funcArg{value: value}, nil
}

func parseLiteralNode(node valueExprNode) (constExpr, error) {
	if len(node.Value) == 0 {
		return constExpr{}, fmt.Errorf("%w: literal is missing a value", ErrInvalidArgument)
	}
	dataType, err := parseDataType(node.DataType)
	if err != nil {
		return constExpr{}, err
	}

	return constExpr{value: node.Value, dataType: dataType, wrapped: true}, nil
}

func parseDataType(raw json.RawMessage) (Type, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var t typeIFace
	if err := json.Unmarshal(raw, &t); err != nil {
		return nil, fmt.Errorf("%w: cannot parse data-type: %s", ErrInvalidArgument, err)
	}

	return t.Type, nil
}

// parseFuncRef normalizes the four spellings of a FUNC_REF: a name, a list of
// names, {"identifier":[...]} and {"catalog":c,"identifier":[...]}.
func parseFuncRef(raw json.RawMessage) (funcRef, error) {
	tok, err := firstToken(raw)
	if err != nil || tok == nil {
		return funcRef{}, fmt.Errorf("%w: apply is missing a function", ErrInvalidArgument)
	}

	var ref funcRef
	switch tok {
	case json.Delim('['):
		ref.form = funcRefList
		if err := json.Unmarshal(raw, &ref.identifier); err != nil {
			return funcRef{}, fmt.Errorf("%w: cannot parse function reference: %s", ErrInvalidArgument, err)
		}
	case json.Delim('{'):
		var obj struct {
			Catalog    *string  `json:"catalog"`
			Identifier []string `json:"identifier"`
		}
		if err := json.Unmarshal(raw, &obj); err != nil {
			return funcRef{}, fmt.Errorf("%w: cannot parse function reference: %s", ErrInvalidArgument, err)
		}
		ref = funcRef{catalog: obj.Catalog, identifier: obj.Identifier, form: funcRefObject}
	default:
		name, ok := tok.(string)
		if !ok {
			return funcRef{}, fmt.Errorf("%w: cannot parse function reference from %s", ErrInvalidArgument, raw)
		}
		ref.identifier = []string{name}
	}

	if len(ref.identifier) == 0 {
		return funcRef{}, fmt.Errorf("%w: function reference has no name", ErrInvalidArgument)
	}
	if slices.Contains(ref.identifier, "") {
		return funcRef{}, fmt.Errorf("%w: function reference has an empty name", ErrInvalidArgument)
	}

	return ref, nil
}

// parseLiterals reads LITERALS: a list of literals, or a
// {"type":"literals","values":[...],"data-type":...} object of bare values.
func parseLiterals(raw json.RawMessage) (literalsExpr, error) {
	if tok, err := firstToken(raw); err == nil && tok == json.Delim('{') {
		var node valueExprNode
		if err := json.Unmarshal(raw, &node); err != nil {
			return literalsExpr{}, fmt.Errorf("%w: cannot parse literals: %s", ErrInvalidArgument, err)
		}
		if node.Type != "literals" {
			return literalsExpr{}, fmt.Errorf("%w: cannot parse type %q as literals", ErrInvalidArgument, node.Type)
		}
		if node.Values == nil {
			return literalsExpr{}, fmt.Errorf("%w: literals is missing values", ErrInvalidArgument)
		}
		dataType, err := parseDataType(node.DataType)
		if err != nil {
			return literalsExpr{}, err
		}
		values := make([]constExpr, 0, len(node.Values))
		for _, v := range node.Values {
			values = append(values, constExpr{value: v, dataType: dataType})
		}

		return literalsExpr{values: values, object: true, dataType: dataType}, nil
	}

	var list []json.RawMessage
	if err := json.Unmarshal(raw, &list); err != nil {
		return literalsExpr{}, fmt.Errorf("%w: cannot parse values: %s", ErrInvalidArgument, err)
	}
	values := make([]constExpr, 0, len(list))
	for _, v := range list {
		value, err := parseValueExpr(v)
		if err != nil {
			return literalsExpr{}, err
		}
		c, ok := value.(constExpr)
		if !ok {
			return literalsExpr{}, fmt.Errorf("%w: set values must be literals", ErrInvalidArgument)
		}
		values = append(values, c)
	}

	return literalsExpr{values: values}, nil
}

func (c constExpr) isNull() bool {
	return bytes.Equal(bytes.TrimSpace(c.value), []byte("null"))
}

// isNaN reports whether the constant decodes to NaN with its data-type. A
// constant that doesn't decode with it is left to lowering, where a field type
// may decide instead.
func (c constExpr) isNaN() bool {
	if c.dataType == nil {
		return false
	}
	lit, err := c.literal(nil)

	return err == nil && isNaNLiteral(lit)
}

// literal decodes the constant with fieldType, or with its data-type when
// there is no field type.
func (c constExpr) literal(fieldType Type) (Literal, error) {
	typ := fieldType
	if typ == nil {
		typ = c.dataType
	}

	return decodeValue(c.value, typ)
}

// lowerPredicate turns a tree into the BooleanExpression model. With a schema,
// a constant takes the type of the field it is compared with. Forms the model
// can't hold report ErrNotImplemented.
func lowerPredicate(n *predNode, schema *Schema, caseSensitive bool) (BooleanExpression, error) {
	switch n.op {
	case OpTrue:
		return AlwaysTrue{}, nil
	case OpFalse:
		return AlwaysFalse{}, nil
	case OpNot:
		inner, err := lowerPredicate(n.inner, schema, caseSensitive)
		if err != nil {
			return nil, err
		}

		return NewNot(inner), nil
	case OpAnd, OpOr:
		left, err := lowerPredicate(n.left, schema, caseSensitive)
		if err != nil {
			return nil, err
		}
		right, err := lowerPredicate(n.right, schema, caseSensitive)
		if err != nil {
			return nil, err
		}
		if n.op == OpAnd {
			return NewAnd(left, right), nil
		}

		return NewOr(left, right), nil
	}

	if n.deprecated != nil {
		return decodePredicate(n.op, *n.deprecated, schema, caseSensitive)
	}

	opName := opToJSON[n.op]
	switch {
	case unaryOps[n.op]:
		ref, err := lowerReference(n.operand, opName)
		if err != nil {
			return nil, err
		}

		return UnaryPredicate(n.op, ref), nil
	case literalOps[n.op]:
		ref, err := lowerReference(n.lhs, opName)
		if err != nil {
			return nil, err
		}
		var c constExpr
		switch rhs := n.rhs.(type) {
		case refExpr:
			return nil, fmt.Errorf("%w: predicate %s with a reference on the right", ErrNotImplemented, opName)
		case applyExpr:
			return nil, fmt.Errorf("%w: apply expressions", ErrNotImplemented)
		case constExpr:
			c = rhs
		}
		typ, err := termFieldType(ref, schema, caseSensitive)
		if err != nil {
			return nil, err
		}
		lit, err := lowerConstant(c, typ, opName)
		if err != nil {
			return nil, err
		}

		return LiteralPredicate(n.op, ref, lit), nil
	case setOps[n.op]:
		ref, err := lowerReference(n.operand, opName)
		if err != nil {
			return nil, err
		}
		typ, err := termFieldType(ref, schema, caseSensitive)
		if err != nil {
			return nil, err
		}
		lits := make([]Literal, 0, len(n.values.values))
		for _, c := range n.values.values {
			lit, err := lowerConstant(c, typ, opName)
			if err != nil {
				return nil, err
			}
			lits = append(lits, lit)
		}

		return SetPredicate(n.op, ref, lits), nil
	default:
		return nil, fmt.Errorf("%w: unsupported predicate operation %s", ErrInvalidArgument, n.op)
	}
}

// lowerReference returns the operand of a test, which the model only holds as
// a named reference.
func lowerReference(operand valueExpr, opName string) (Reference, error) {
	switch e := operand.(type) {
	case refExpr:
		if e.name == nil {
			return "", fmt.Errorf("%w: field ID references in expressions", ErrNotImplemented)
		}

		return Reference(*e.name), nil
	case applyExpr:
		return "", fmt.Errorf("%w: apply expressions", ErrNotImplemented)
	default:
		return "", fmt.Errorf("%w: predicate %s over a literal operand", ErrNotImplemented, opName)
	}
}

// lowerConstant decodes a constant compared with a field. With a schema the
// field type decides, so NaN is checked again once it is applied.
func lowerConstant(c constExpr, fieldType Type, opName string) (Literal, error) {
	lit, err := c.literal(fieldType)
	if err != nil {
		return nil, err
	}
	if isNaNLiteral(lit) {
		return nil, fmt.Errorf("%w: predicate %s compares with a NaN constant", ErrInvalidArgument, opName)
	}

	return lit, nil
}

// predicateJSON holds the object keys of a predicate in the spec forms.
type predicateJSON struct {
	Type   string          `json:"type"`
	Child  json.RawMessage `json:"child,omitempty"`
	Left   json.RawMessage `json:"left,omitempty"`
	Right  json.RawMessage `json:"right,omitempty"`
	Values json.RawMessage `json:"values,omitempty"`
}

// writePredicate writes a tree in the spec forms of Appendix B, each node in
// the form it was read in. A deprecated term form has no spec form here.
func writePredicate(n *predNode) (json.RawMessage, error) {
	var out predicateJSON
	var err error
	switch n.op {
	case OpTrue, OpFalse:
		if n.literal {
			return json.Marshal(struct {
				Type  string `json:"type"`
				Value bool   `json:"value"`
			}{"literal", n.op == OpTrue})
		}

		return json.Marshal(n.op == OpTrue)
	case OpNot:
		out.Child, err = writePredicate(n.inner)
	case OpAnd, OpOr:
		if out.Left, err = writePredicate(n.left); err == nil {
			out.Right, err = writePredicate(n.right)
		}
	default:
		if n.deprecated != nil {
			return nil, fmt.Errorf("%w: writing a deprecated term form", ErrNotImplemented)
		}
		switch {
		case unaryOps[n.op]:
			out.Child, err = writeValueExpr(n.operand)
		case literalOps[n.op]:
			if out.Left, err = writeValueExpr(n.lhs); err == nil {
				out.Right, err = writeValueExpr(n.rhs)
			}
		case setOps[n.op]:
			if out.Child, err = writeValueExpr(n.operand); err == nil {
				out.Values, err = writeLiterals(n.values)
			}
		default:
			return nil, fmt.Errorf("%w: unsupported predicate operation %s", ErrInvalidArgument, n.op)
		}
	}
	if err != nil {
		return nil, err
	}
	out.Type = opToJSON[n.op]

	return json.Marshal(out)
}

// writeValueExpr writes an EXPR. A constant with no data-type that wasn't read
// as a literal object is written bare.
func writeValueExpr(e valueExpr) (json.RawMessage, error) {
	switch e := e.(type) {
	case constExpr:
		if !e.wrapped && e.dataType == nil {
			return e.value, nil
		}

		return json.Marshal(struct {
			Type     string          `json:"type"`
			Value    json.RawMessage `json:"value"`
			DataType *typeIFace      `json:"data-type,omitempty"`
		}{"literal", e.value, writeDataType(e.dataType)})
	case refExpr:
		return json.Marshal(struct {
			Type string  `json:"type"`
			Name *string `json:"name,omitempty"`
			ID   *int    `json:"id,omitempty"`
		}{"reference", e.name, e.id})
	case applyExpr:
		function, err := writeFuncRef(e.function)
		if err != nil {
			return nil, err
		}
		args := make([]json.RawMessage, 0, len(e.args))
		for _, a := range e.args {
			var arg json.RawMessage
			if a.pred != nil {
				arg, err = writePredicate(a.pred)
			} else {
				arg, err = writeValueExpr(a.value)
			}
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
		}

		return json.Marshal(struct {
			Type      string            `json:"type"`
			Function  json.RawMessage   `json:"function"`
			Arguments []json.RawMessage `json:"arguments"`
		}{"apply", function, args})
	default:
		return nil, fmt.Errorf("%w: cannot write value expression %T", ErrInvalidArgument, e)
	}
}

// writeFuncRef writes a FUNC_REF in the form it was read in. A catalog needs
// the object form, and more than one name needs at least a list.
func writeFuncRef(f funcRef) (json.RawMessage, error) {
	switch {
	case f.form == funcRefObject || f.catalog != nil:
		return json.Marshal(struct {
			Catalog    *string  `json:"catalog,omitempty"`
			Identifier []string `json:"identifier"`
		}{f.catalog, f.identifier})
	case f.form == funcRefName && len(f.identifier) == 1:
		return json.Marshal(f.identifier[0])
	default:
		return json.Marshal(f.identifier)
	}
}

// writeLiterals writes LITERALS as a list of literals, or as a
// {"type":"literals",...} object of bare values when read as one.
func writeLiterals(l literalsExpr) (json.RawMessage, error) {
	values := make([]json.RawMessage, 0, len(l.values))
	for _, c := range l.values {
		if l.object {
			values = append(values, c.value)

			continue
		}
		v, err := writeValueExpr(c)
		if err != nil {
			return nil, err
		}
		values = append(values, v)
	}
	if !l.object {
		return json.Marshal(values)
	}

	return json.Marshal(struct {
		Type     string            `json:"type"`
		Values   []json.RawMessage `json:"values"`
		DataType *typeIFace        `json:"data-type,omitempty"`
	}{"literals", values, writeDataType(l.dataType)})
}

func writeDataType(t Type) *typeIFace {
	if t == nil {
		return nil
	}

	return &typeIFace{t}
}

// checkNoReferences rejects a value expression that refers to a field, by name
// or by id, anywhere in it. A deprecated term always refers to a field.
func checkNoReferences(e valueExpr) error {
	switch e := e.(type) {
	case refExpr:
		return fmt.Errorf("%w: expression must not reference a field", ErrInvalidArgument)
	case applyExpr:
		for _, a := range e.args {
			var err error
			if a.pred != nil {
				err = checkPredicateNoReferences(a.pred)
			} else {
				err = checkNoReferences(a.value)
			}
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func checkPredicateNoReferences(n *predNode) error {
	if n == nil {
		return nil
	}
	if n.deprecated != nil {
		return fmt.Errorf("%w: expression must not reference a field", ErrInvalidArgument)
	}
	for _, p := range []*predNode{n.inner, n.left, n.right} {
		if err := checkPredicateNoReferences(p); err != nil {
			return err
		}
	}
	for _, v := range []valueExpr{n.operand, n.lhs, n.rhs} {
		if v == nil {
			continue
		}
		if err := checkNoReferences(v); err != nil {
			return err
		}
	}

	return nil
}

// parseWriteDefaultExpression parses a write-default value expression and
// rejects one that refers to a field.
func parseWriteDefaultExpression(raw json.RawMessage) (valueExpr, error) {
	e, err := parseValueExpr(raw)
	if err != nil {
		return nil, err
	}
	if err := checkNoReferences(e); err != nil {
		return nil, err
	}

	return e, nil
}
