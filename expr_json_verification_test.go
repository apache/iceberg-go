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
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// expressionFixturesSkip names expression cases iceberg-go does not pass yet,
// with the reason. Listed cases still run, and fail once they pass so the
// entry gets removed.
var expressionFixturesSkip = map[string]string{
	"predicate/literal-as-predicate": `{"type":"literal","value":true} is read as AlwaysTrue, as Java does`,
}

type expressionFixtureCase struct {
	ID      string          `json:"id"`
	Valid   bool            `json:"valid"`
	Input   json.RawMessage `json:"input"`
	Decoded json.RawMessage `json:"decoded"`
}

// TestVerificationExpressions runs the expressions-spec/json cases of an
// iceberg-verification checkout, as expressions-spec/json/README.md describes.
// Valid value and predicate cases must also write back equal to their input.
func TestVerificationExpressions(t *testing.T) {
	dir := os.Getenv("ICEBERG_VERIFICATION_DIR")
	if dir == "" {
		t.Skip("ICEBERG_VERIFICATION_DIR is not set")
	}

	seen := make(map[string]bool)
	for _, surface := range []string{"value", "predicate", "deprecated"} {
		data, err := os.ReadFile(filepath.Join(dir, "expressions-spec", "json", surface, "cases.json"))
		require.NoError(t, err)
		var file struct {
			Cases []expressionFixtureCase `json:"cases"`
		}
		require.NoError(t, json.Unmarshal(data, &file), surface)
		require.NotEmpty(t, file.Cases, surface)

		for _, c := range file.Cases {
			name := surface + "/" + c.ID
			seen[name] = true
			t.Run(name, func(t *testing.T) {
				err := checkExpressionFixtureCase(surface, c)
				if reason, ok := expressionFixturesSkip[name]; ok {
					if err == nil {
						t.Fatal("case passes now; remove it from expressionFixturesSkip")
					}
					t.Skipf("%s: %v", reason, err)
				}
				if err != nil {
					t.Error(err)
				}
			})
		}
	}

	for name := range expressionFixturesSkip {
		if !seen[name] {
			t.Errorf("expressionFixturesSkip names %s, which is not a case", name)
		}
	}
}

func checkExpressionFixtureCase(surface string, c expressionFixtureCase) error {
	if !c.Valid {
		var err error
		if surface == "value" {
			_, err = parseValueExpr(c.Input)
		} else {
			// Some invalid inputs, such as a test with no operand, read as a
			// deprecated node and only fail when lowered.
			_, err = ParseExpr(c.Input, nil)
		}
		if err == nil {
			return errors.New("parse succeeded, want a rejection")
		}

		return nil
	}

	var got any
	var written json.RawMessage
	if surface == "value" {
		e, err := parseValueExpr(c.Input)
		if err != nil {
			return fmt.Errorf("input: %w", err)
		}
		if got, err = projectValueExpr(e); err != nil {
			return err
		}
		if written, err = writeValueExpr(e); err != nil {
			return fmt.Errorf("write: %w", err)
		}
	} else {
		n, err := parsePredicate(c.Input)
		if err != nil {
			return fmt.Errorf("input: %w", err)
		}
		if got, err = projectPredicate(n); err != nil {
			return err
		}
		// The writer has no deprecated form.
		if surface != "deprecated" {
			if written, err = writePredicate(n); err != nil {
				return fmt.Errorf("write: %w", err)
			}
		}
	}

	got, err := viaJSON(got)
	if err != nil {
		return err
	}
	var want any
	if err := json.Unmarshal(c.Decoded, &want); err != nil {
		return err
	}
	if surface == "deprecated" {
		// The model holds set values as a set, so their order is not kept.
		sortSetValues(got)
		sortSetValues(want)
	}
	diffs := diffDecodedExpr(surface+"/"+c.ID, got, want)

	if written != nil {
		var gotWritten, input any
		if err := json.Unmarshal(written, &gotWritten); err != nil {
			return err
		}
		if err := json.Unmarshal(c.Input, &input); err != nil {
			return err
		}
		if !reflect.DeepEqual(gotWritten, input) {
			diffs = append(diffs, fmt.Errorf("write: got %s, want %s", written, c.Input))
		}
	}

	return errors.Join(diffs...)
}

// projectPredicate turns a tree into the normal form of decoded.
func projectPredicate(n *predNode) (any, error) {
	switch n.op {
	case OpTrue:
		return true, nil
	case OpFalse:
		return false, nil
	case OpNot:
		child, err := projectPredicate(n.inner)

		return map[string]any{"type": "not", "child": child}, err
	case OpAnd, OpOr:
		left, err := projectPredicate(n.left)
		if err != nil {
			return nil, err
		}
		right, err := projectPredicate(n.right)

		return map[string]any{"type": opToJSON[n.op], "left": left, "right": right}, err
	}

	if n.deprecated != nil {
		expr, err := decodePredicate(n.op, *n.deprecated, nil, true)
		if err != nil {
			return nil, err
		}

		return projectDeprecated(expr)
	}

	out := map[string]any{"type": opToJSON[n.op]}
	var err error
	switch {
	case unaryOps[n.op]:
		out["child"], err = projectValueExpr(n.operand)
	case literalOps[n.op]:
		if out["left"], err = projectValueExpr(n.lhs); err == nil {
			out["right"], err = projectValueExpr(n.rhs)
		}
	case setOps[n.op]:
		out["child"], err = projectValueExpr(n.operand)
		values := make([]any, 0, len(n.values.values))
		for _, v := range n.values.values {
			values = append(values, projectConst(v))
		}
		out["values"] = values
	default:
		return nil, fmt.Errorf("unexpected operation %s", n.op)
	}

	return out, err
}

func projectValueExpr(e valueExpr) (any, error) {
	switch e := e.(type) {
	case constExpr:
		return projectConst(e), nil
	case refExpr:
		return map[string]any{"type": "reference", "id": e.id, "name": e.name}, nil
	case applyExpr:
		args := make([]any, 0, len(e.args))
		for _, a := range e.args {
			var arg any
			var err error
			if a.pred != nil {
				arg, err = projectPredicate(a.pred)
			} else {
				arg, err = projectValueExpr(a.value)
			}
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
		}

		return map[string]any{
			"type":      "apply",
			"function":  map[string]any{"catalog": e.function.catalog, "identifier": e.function.identifier},
			"arguments": args,
		}, nil
	default:
		return nil, fmt.Errorf("unexpected value expression %T", e)
	}
}

func projectConst(c constExpr) any {
	var dataType any
	if c.dataType != nil {
		dataType = c.dataType.String()
	}

	return map[string]any{"type": "literal", "value": c.value, "data-type": dataType}
}

// projectDeprecated projects the predicate decodePredicate made from a
// deprecated node, which holds a term and decoded literals.
func projectDeprecated(expr BooleanExpression) (any, error) {
	var term UnboundTerm
	out := map[string]any{"type": opToJSON[expr.(UnboundPredicate).Op()]}
	switch p := expr.(type) {
	case *unboundUnaryPredicate:
		term = p.term
	case *unboundLiteralPredicate:
		term = p.term
		out["right"] = projectLiteral(p.lit)
	case *unboundSetPredicate:
		term = p.term
		values := make([]any, 0, p.lits.Len())
		for _, l := range p.lits.Members() {
			values = append(values, projectLiteral(l))
		}
		out["values"] = values
	default:
		return nil, fmt.Errorf("unexpected predicate %T", expr)
	}

	t, err := projectTerm(term)
	if err != nil {
		return nil, err
	}
	if _, ok := expr.(*unboundLiteralPredicate); ok {
		out["left"] = t
	} else {
		out["child"] = t
	}

	return out, nil
}

func projectTerm(term UnboundTerm) (any, error) {
	switch term := term.(type) {
	case Reference:
		return map[string]any{"type": "reference", "id": nil, "name": string(term)}, nil
	case *UnboundTransform:
		arg, err := projectTerm(term.term)
		if err != nil {
			return nil, err
		}

		return map[string]any{
			"type":      "apply",
			"function":  map[string]any{"catalog": "iceberg_functions", "identifier": []string{term.transform.String()}},
			"arguments": []any{arg},
		}, nil
	default:
		return nil, fmt.Errorf("unexpected term %T", term)
	}
}

func projectLiteral(l Literal) any {
	return map[string]any{"type": "literal", "value": l, "data-type": l.Type().String()}
}

// viaJSON makes a projection comparable with a fixture's decoded value.
func viaJSON(v any) (any, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var out any
	err = json.Unmarshal(data, &out)

	return out, err
}

// sortSetValues orders every values list in a normal form by its JSON.
func sortSetValues(v any) {
	switch v := v.(type) {
	case map[string]any:
		if values, ok := v["values"].([]any); ok {
			slices.SortFunc(values, func(a, b any) int {
				x, _ := json.Marshal(a)
				y, _ := json.Marshal(b)

				return slices.Compare(x, y)
			})
		}
		for _, child := range v {
			sortSetValues(child)
		}
	case []any:
		for _, child := range v {
			sortSetValues(child)
		}
	}
}

// diffDecodedExpr reports every difference between got and want. A null
// data-type in want matches any type.
func diffDecodedExpr(path string, got, want any) []error {
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return []error{fmt.Errorf("%s: got %v, want %v", path, got, want)}
		}
		keys := slices.Collect(maps.Keys(w))
		for key := range g {
			if _, ok := w[key]; !ok {
				keys = append(keys, key)
			}
		}
		slices.Sort(keys)
		var diffs []error
		for _, key := range keys {
			if key == "data-type" && w["type"] == "literal" && w[key] == nil {
				if _, ok := g[key]; ok {
					continue
				}
			}
			gv, gok := g[key]
			wv, wok := w[key]
			if gok != wok {
				diffs = append(diffs, fmt.Errorf("%s.%s: got %v, want %v", path, key, gv, wv))

				continue
			}
			diffs = append(diffs, diffDecodedExpr(path+"."+key, gv, wv)...)
		}

		return diffs
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return []error{fmt.Errorf("%s: got %v, want %v", path, got, want)}
		}
		var diffs []error
		for i := range w {
			diffs = append(diffs, diffDecodedExpr(fmt.Sprintf("%s[%d]", path, i), g[i], w[i])...)
		}

		return diffs
	default:
		if !reflect.DeepEqual(got, want) {
			return []error{fmt.Errorf("%s: got %v, want %v", path, got, want)}
		}

		return nil
	}
}
