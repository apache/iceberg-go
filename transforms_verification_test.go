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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

// transformsFixturesSkip names partition transform cases iceberg-go does not
// pass yet, with the reason. Listed cases still run, and fail once they pass
// so the entry gets removed.
var transformsFixturesSkip = map[string]string{}

type transformsFixtureCase struct {
	ID    string `json:"id"`
	Input struct {
		Transform  string            `json:"transform"`
		SourceType string            `json:"source_type"`
		Values     []json.RawMessage `json:"values"`
	} `json:"input"`
	Decoded struct {
		ResultTypes []string          `json:"result_types"`
		Values      []json.RawMessage `json:"values"`
	} `json:"decoded"`
}

// TestVerificationPartitionTransforms runs the table-spec/partition-transforms
// cases of an iceberg-verification checkout, as
// table-spec/partition-transforms/README.md describes.
func TestVerificationPartitionTransforms(t *testing.T) {
	dir := os.Getenv("ICEBERG_VERIFICATION_DIR")
	if dir == "" {
		t.Skip("ICEBERG_VERIFICATION_DIR is not set")
	}

	seen := make(map[string]bool)
	for _, surface := range []string{"identity", "bucket", "truncate", "year", "month", "day", "hour", "void"} {
		data, err := os.ReadFile(filepath.Join(dir, "table-spec", "partition-transforms", surface, "cases.json"))
		require.NoError(t, err)
		var file struct {
			Cases []transformsFixtureCase `json:"cases"`
		}
		require.NoError(t, json.Unmarshal(data, &file), surface)
		require.NotEmpty(t, file.Cases, surface)

		for _, c := range file.Cases {
			name := surface + "/" + c.ID
			seen[name] = true
			t.Run(name, func(t *testing.T) {
				err := checkTransformsFixtureCase(c)
				if reason, ok := transformsFixturesSkip[name]; ok {
					if err == nil {
						t.Fatal("case passes now; remove it from transformsFixturesSkip")
					}
					t.Skipf("%s: %v", reason, err)
				}
				if err != nil {
					t.Error(err)
				}
			})
		}
	}

	for name := range transformsFixturesSkip {
		if !seen[name] {
			t.Errorf("transformsFixturesSkip names %s, which is not a case", name)
		}
	}
}

func checkTransformsFixtureCase(c transformsFixtureCase) error {
	transform, err := iceberg.ParseTransform(c.Input.Transform)
	if err != nil {
		return fmt.Errorf("transform %q: %w", c.Input.Transform, err)
	}
	src, err := parseTransformsFixtureType(c.Input.SourceType)
	if err != nil {
		return err
	}
	if err := iceberg.ValidatePartitionTransformSourceType(transform, src); err != nil {
		return fmt.Errorf("bind %s to %s: %w", transform, src, err)
	}
	if len(c.Input.Values) != len(c.Decoded.Values) {
		return fmt.Errorf("case has %d input values and %d decoded values", len(c.Input.Values), len(c.Decoded.Values))
	}

	var diffs []error
	result := transform.ResultType(src)
	allowed := false
	for _, s := range c.Decoded.ResultTypes {
		typ, err := parseTransformsFixtureType(s)
		if err != nil {
			return err
		}
		allowed = allowed || result.Equals(typ)
	}
	if !allowed {
		diffs = append(diffs, fmt.Errorf("result_type: got %s, want one of %v", result, c.Decoded.ResultTypes))
	}

	for i, raw := range c.Input.Values {
		in, err := decodeTransformsFixtureValue(raw, src)
		if err != nil {
			diffs = append(diffs, fmt.Errorf("values[%d]: input %s: %w", i, raw, err))

			continue
		}
		want, err := decodeTransformsFixtureValue(c.Decoded.Values[i], result)
		if err != nil {
			diffs = append(diffs, fmt.Errorf("values[%d]: expected %s: %w", i, c.Decoded.Values[i], err))

			continue
		}
		got := transform.Apply(in)
		if got.Valid != want.Valid || (got.Valid && !got.Val.Equals(want.Val)) {
			diffs = append(diffs, fmt.Errorf("values[%d]: %s of %s gave %s, want %s",
				i, transform, raw, transformsFixtureValueString(got), c.Decoded.Values[i]))
		}
	}

	return errors.Join(diffs...)
}

// parseTransformsFixtureType reads a type string the way a schema field's
// type is read.
func parseTransformsFixtureType(s string) (iceberg.Type, error) {
	typeJSON, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	var field iceberg.NestedField
	fieldJSON := fmt.Sprintf(`{"id":1,"name":"f","required":false,"type":%s}`, typeJSON)
	if err := json.Unmarshal([]byte(fieldJSON), &field); err != nil {
		return nil, fmt.Errorf("type %q: %w", s, err)
	}

	return field.Type, nil
}

// decodeTransformsFixtureValue decodes a language-neutral value of
// table-spec/partition-transforms/README.md as a literal of typ.
func decodeTransformsFixtureValue(raw json.RawMessage, typ iceberg.Type) (iceberg.Optional[iceberg.Literal], error) {
	if string(raw) == "null" {
		return iceberg.Optional[iceberg.Literal]{}, nil
	}

	var lit iceberg.Literal
	switch typ.(type) {
	case iceberg.BooleanType:
		var v bool
		if err := json.Unmarshal(raw, &v); err != nil {
			return iceberg.Optional[iceberg.Literal]{}, err
		}
		lit = iceberg.NewLiteral(v)
	case iceberg.Int32Type:
		var v int32
		if err := json.Unmarshal(raw, &v); err != nil {
			return iceberg.Optional[iceberg.Literal]{}, err
		}
		lit = iceberg.NewLiteral(v)
	case iceberg.Float32Type:
		var v float32
		if err := json.Unmarshal(raw, &v); err != nil {
			return iceberg.Optional[iceberg.Literal]{}, err
		}
		lit = iceberg.NewLiteral(v)
	case iceberg.Float64Type:
		var v float64
		if err := json.Unmarshal(raw, &v); err != nil {
			return iceberg.Optional[iceberg.Literal]{}, err
		}
		lit = iceberg.NewLiteral(v)
	default:
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return iceberg.Optional[iceberg.Literal]{}, err
		}
		switch typ.(type) {
		case iceberg.BinaryType, iceberg.FixedType:
			b, err := hex.DecodeString(s)
			if err != nil {
				return iceberg.Optional[iceberg.Literal]{}, err
			}
			lit = iceberg.BinaryLiteral(b)
			if _, ok := typ.(iceberg.FixedType); ok {
				lit = iceberg.FixedLiteral(b)
			}
		default:
			var err error
			if lit, err = iceberg.StringLiteral(s).To(typ); err != nil {
				return iceberg.Optional[iceberg.Literal]{}, err
			}
		}
	}

	return iceberg.Optional[iceberg.Literal]{Val: lit, Valid: true}, nil
}

func transformsFixtureValueString(v iceberg.Optional[iceberg.Literal]) string {
	if !v.Valid {
		return "null"
	}

	return v.Val.String()
}
