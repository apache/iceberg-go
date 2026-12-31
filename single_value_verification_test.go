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
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

var singleValueFixturesSkip = map[string]string{
	"json/json-decimal-negative-scale":                        "decimal(1, -20) cannot be parsed because DecimalTypeOf rejects negative scale",
	"json/json-decimal-exponent-too-small":                    "decimal(3, -20) cannot be parsed because DecimalTypeOf rejects negative scale",
	"json/json-decimal-exponent-too-small-two-digit-mantissa": "decimal(3, -20) cannot be parsed because DecimalTypeOf rejects negative scale",
}

// singleValueFixturesKnownGaps lists fixtures iceberg-go does not satisfy yet.
// Each must still fail; a case that starts passing has to be removed.
var singleValueFixturesKnownGaps = map[string]string{
	"json/json-timestamp-with-offset":              "timestamp offset rules are checked when adding a table schema, not when decoding a field",
	"json/json-timestamp-ns-with-offset":           "timestamp offset rules are checked when adding a table schema, not when decoding a field",
	"json/json-timestamptz-without-offset":         "timestamp offset rules are checked when adding a table schema, not when decoding a field",
	"json/json-timestamptz-ns-without-offset":      "timestamp offset rules are checked when adding a table schema, not when decoding a field",
	"json/json-timestamptz-with-non-utc-offset":    "timestamptz defaults with a non-UTC offset are accepted",
	"json/json-timestamptz-ns-with-non-utc-offset": "timestamptz defaults with a non-UTC offset are accepted",
}

type singleValueFixtureCase struct {
	ID    string `json:"id"`
	Valid bool   `json:"valid"`
	Input struct {
		Type  json.RawMessage `json:"type"`
		Bytes string          `json:"bytes"`
		JSON  string          `json:"json"`
	} `json:"input"`
	Decoded struct {
		Value json.RawMessage `json:"value"`
	} `json:"decoded"`
}

// TestVerificationSingleValue checks single-value serialization fixtures from an
// iceberg-verification checkout.
func TestVerificationSingleValue(t *testing.T) {
	dir := os.Getenv("ICEBERG_VERIFICATION_DIR")
	if dir == "" {
		t.Skip("ICEBERG_VERIFICATION_DIR is not set")
	}

	seen := make(map[string]bool)
	for _, surface := range []string{"binary", "json"} {
		path := filepath.Join(dir, "table-spec", "single-value-serialization", surface, "cases.json")
		data, err := os.ReadFile(path)
		require.NoError(t, err)

		var file struct {
			Cases []singleValueFixtureCase `json:"cases"`
		}
		require.NoError(t, json.Unmarshal(data, &file), surface)
		require.NotEmpty(t, file.Cases, surface)

		for _, c := range file.Cases {
			name := surface + "/" + c.ID
			seen[name] = true
			t.Run(name, func(t *testing.T) {
				typ, err := parseSingleValueFixtureType(c.Input.Type)
				if err != nil {
					if reason, ok := singleValueFixturesSkip[name]; ok {
						if negativeScaleDecimalBuilds(c.Input.Type) {
							t.Fatalf("DecimalTypeOf now accepts %s; remove it from singleValueFixturesSkip (%s)", c.Input.Type, reason)
						}
						t.Skipf("%s: cannot build type: %v", reason, err)
					}
					t.Fatalf("cannot build type: %v", err)
				}
				if reason, ok := singleValueFixturesSkip[name]; ok {
					t.Fatalf("type can now be built; remove it from singleValueFixturesSkip (%s)", reason)
				}

				if surface == "binary" {
					err = checkSingleValueBinaryCase(c, typ)
				} else {
					err = checkSingleValueJSONCase(c, typ)
				}
				if reason, ok := singleValueFixturesKnownGaps[name]; ok {
					if err == nil {
						t.Fatalf("case now passes; remove it from singleValueFixturesKnownGaps (%s)", reason)
					}
					t.Skipf("%s: %v", reason, err)
				}
				if err != nil {
					t.Error(err)
				}
			})
		}
	}

	for name := range singleValueFixturesSkip {
		if !seen[name] {
			t.Errorf("singleValueFixturesSkip names %s, which is not a case", name)
		}
	}
	for name := range singleValueFixturesKnownGaps {
		if !seen[name] {
			t.Errorf("singleValueFixturesKnownGaps names %s, which is not a case", name)
		}
	}
}

// negativeScaleDecimalBuilds probes DecimalTypeOf directly, because the type
// string parser rejects a negative scale before reaching the constructor.
func negativeScaleDecimalBuilds(raw json.RawMessage) bool {
	var typeName string
	if err := json.Unmarshal(raw, &typeName); err != nil {
		return false
	}
	var precision, scale int
	if _, err := fmt.Sscanf(typeName, "decimal(%d, %d)", &precision, &scale); err != nil || scale >= 0 {
		return false
	}
	_, err := iceberg.DecimalTypeOf(precision, scale)

	return err == nil
}

func parseSingleValueFixtureType(raw json.RawMessage) (iceberg.Type, error) {
	if len(raw) > 0 && raw[0] == '"' {
		var typeName string
		if err := json.Unmarshal(raw, &typeName); err != nil {
			return nil, err
		}

		return parseTransformsFixtureType(typeName)
	}

	fieldJSON, err := json.Marshal(struct {
		ID       int             `json:"id"`
		Name     string          `json:"name"`
		Required bool            `json:"required"`
		Type     json.RawMessage `json:"type"`
	}{ID: 1, Name: "f", Type: raw})
	if err != nil {
		return nil, err
	}

	var field iceberg.NestedField
	if err := json.Unmarshal(fieldJSON, &field); err != nil {
		return nil, err
	}

	return field.Type, nil
}

func checkSingleValueBinaryCase(c singleValueFixtureCase, typ iceberg.Type) error {
	input, err := hex.DecodeString(c.Input.Bytes)
	if err != nil {
		return fmt.Errorf("input bytes %q: %w", c.Input.Bytes, err)
	}
	if input == nil {
		input = []byte{}
	}

	want, err := decodeTransformsFixtureValue(c.Decoded.Value, typ)
	if err != nil {
		return fmt.Errorf("decode expected value %s: %w", c.Decoded.Value, err)
	}
	if !want.Valid {
		return errors.New("expected value is null")
	}

	var errs []error
	literal, err := iceberg.LiteralFromBytes(typ, input)
	if err != nil {
		errs = append(errs, fmt.Errorf("decode %s: %w", c.Input.Type, err))
	} else if !literal.Equals(want.Val) || !singleValueFloatBitsEqual(literal.Any(), want.Val.Any()) {
		errs = append(errs, fmt.Errorf("decoded value %s, want %s", literal, want.Val))
	}

	encoded, err := want.Val.MarshalBinary()
	switch _, isBoolean := typ.(iceberg.BooleanType); {
	case err != nil:
		errs = append(errs, fmt.Errorf("encode %s: %w", want.Val, err))
	case isBoolean && want.Val.Any() == true:
		if len(encoded) != 1 || encoded[0] == 0 {
			errs = append(errs, fmt.Errorf("true encoded as %X; want one non-zero byte", encoded))
		}
	case !bytes.Equal(encoded, input):
		errs = append(errs, fmt.Errorf("encoded bytes %X, want %X", encoded, input))
	}

	return errors.Join(errs...)
}

// singleValueFloatBitsEqual tells -0.0 from +0.0, which Literal.Equals does not.
func singleValueFloatBitsEqual(got, want any) bool {
	switch g := got.(type) {
	case float32:
		w, ok := want.(float32)

		return ok && math.Float32bits(g) == math.Float32bits(w)
	case float64:
		w, ok := want.(float64)

		return ok && math.Float64bits(g) == math.Float64bits(w)
	default:
		return true
	}
}

func checkSingleValueJSONCase(c singleValueFixtureCase, typ iceberg.Type) error {
	initialDefault := json.RawMessage(c.Input.JSON)
	fieldJSON, err := json.Marshal(struct {
		ID             int             `json:"id"`
		Name           string          `json:"name"`
		Required       bool            `json:"required"`
		Type           json.RawMessage `json:"type"`
		InitialDefault json.RawMessage `json:"initial-default"`
	}{ID: 1, Name: "f", Type: c.Input.Type, InitialDefault: initialDefault})
	if err != nil {
		return fmt.Errorf("build field JSON: %w", err)
	}

	var field iceberg.NestedField
	if err := json.Unmarshal(fieldJSON, &field); !c.Valid {
		if err == nil {
			return fmt.Errorf("invalid default was accepted: %s", c.Input.JSON)
		}

		return nil
	} else if err != nil {
		return fmt.Errorf("decode initial-default: %w", err)
	}

	var expected any
	decoder := json.NewDecoder(bytes.NewReader(c.Decoded.Value))
	decoder.UseNumber()
	if err := decoder.Decode(&expected); err != nil {
		return fmt.Errorf("decode expected value %s: %w", c.Decoded.Value, err)
	}

	switch typ.(type) {
	case iceberg.DateType, iceberg.TimeType, iceberg.TimestampType, iceberg.TimestampTzType, iceberg.TimestampNsType, iceberg.TimestampTzNsType:
		// The decoder keeps a string it cannot convert, which would fail later
		// when the default is materialized.
		s, ok := field.InitialDefault.(string)
		if !ok {
			return fmt.Errorf("initial-default is %T, want string", field.InitialDefault)
		}
		if _, err := iceberg.StringLiteral(s).To(typ); err != nil {
			return fmt.Errorf("initial-default %q does not convert: %w", s, err)
		}
	}

	got, err := normalizeSingleValueDefault(typ, field.InitialDefault, false)
	if err != nil {
		return fmt.Errorf("normalize initial-default %v: %w", field.InitialDefault, err)
	}
	want, err := normalizeSingleValueDefault(typ, expected, true)
	if err != nil {
		return fmt.Errorf("normalize expected value %s: %w", c.Decoded.Value, err)
	}
	if !reflect.DeepEqual(got, want) {
		return fmt.Errorf("initial-default %v, want %v", got, want)
	}

	return nil
}

// normalizeSingleValueDefault brings a parsed default (expected false) or a
// fixture's decoded.value (expected true) to a comparable form. Only the
// fixture side may spell a long as a string.
func normalizeSingleValueDefault(typ iceberg.Type, value any, expected bool) (any, error) {
	if value == nil {
		return nil, nil
	}

	switch t := typ.(type) {
	case iceberg.BooleanType:
		v, ok := value.(bool)
		if !ok {
			return nil, fmt.Errorf("expected boolean, got %T", value)
		}

		return v, nil
	case iceberg.Int32Type:
		v, err := normalizeSingleValueInteger(value, 32, expected)

		return int32(v), err
	case iceberg.Int64Type:
		return normalizeSingleValueInteger(value, 64, expected)
	case iceberg.Float32Type:
		return normalizeSingleValueFloat(value, 32)
	case iceberg.Float64Type:
		return normalizeSingleValueFloat(value, 64)
	case iceberg.DateType, iceberg.TimeType, iceberg.TimestampType, iceberg.TimestampTzType, iceberg.TimestampNsType, iceberg.TimestampTzNsType:
		v, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("expected string, got %T", value)
		}

		return normalizeSingleValueTemporal(typ, v)
	case iceberg.UUIDType:
		v, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("expected string, got %T", value)
		}
		literal, err := iceberg.StringLiteral(v).To(typ)
		if err != nil {
			return nil, err
		}

		return literal.Any(), nil
	case iceberg.DecimalType:
		literal, err := iceberg.StringLiteral(fmt.Sprint(value)).To(t)
		if err != nil {
			return nil, err
		}

		return literal.String(), nil
	case iceberg.BinaryType, iceberg.FixedType:
		return normalizeSingleValueHex(value)
	case iceberg.StringType:
		v, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("expected string, got %T", value)
		}

		return v, nil
	case iceberg.StructType:
		values, ok := value.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected object, got %T", value)
		}
		fields := make(map[string]iceberg.Type, t.NumFields())
		for _, field := range t.Fields() {
			fields[strconv.Itoa(field.ID)] = field.Type
		}
		normalized := make(map[string]any, len(values))
		for id, raw := range values {
			fieldType, ok := fields[id]
			if !ok {
				return nil, fmt.Errorf("unknown struct field ID %q", id)
			}
			v, err := normalizeSingleValueDefault(fieldType, raw, expected)
			if err != nil {
				return nil, fmt.Errorf("field ID %s: %w", id, err)
			}
			normalized[id] = v
		}

		return normalized, nil
	case iceberg.ListType:
		values, ok := value.([]any)
		if !ok {
			return nil, fmt.Errorf("expected array, got %T", value)
		}

		return normalizeSingleValueList(t.Element(), values, expected)
	case iceberg.MapType:
		values, ok := value.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected map encoding object, got %T", value)
		}
		keys, keysOK := values["keys"].([]any)
		items, itemsOK := values["values"].([]any)
		if !keysOK || !itemsOK || len(keys) != len(items) {
			return nil, fmt.Errorf("invalid map encoding object %v", values)
		}
		normalizedKeys, err := normalizeSingleValueList(t.KeyType(), keys, expected)
		if err != nil {
			return nil, err
		}
		normalizedValues, err := normalizeSingleValueList(t.ValueType(), items, expected)
		if err != nil {
			return nil, err
		}

		// Entry order is not significant, so compare the zipped pairs as a sorted set.
		entries := make([]string, len(normalizedKeys))
		for i := range normalizedKeys {
			entries[i] = fmt.Sprintf("%#v=%#v", normalizedKeys[i], normalizedValues[i])
		}
		sort.Strings(entries)

		return entries, nil
	default:
		return nil, fmt.Errorf("unsupported fixture type %s", typ)
	}
}

// normalizeSingleValueTemporal parses with the standard library, not iceberg's
// literal conversion, so a parser defect cannot cancel out on both sides.
func normalizeSingleValueTemporal(typ iceberg.Type, value string) (string, error) {
	var layout, canonical string
	switch typ.(type) {
	case iceberg.DateType:
		layout, canonical = time.DateOnly, time.DateOnly
	case iceberg.TimeType:
		layout, canonical = "15:04:05.999999999", "15:04:05.000000000"
	case iceberg.TimestampType, iceberg.TimestampNsType:
		layout, canonical = "2006-01-02T15:04:05.999999999", "2006-01-02T15:04:05.000000000"
	default:
		layout, canonical = time.RFC3339Nano, "2006-01-02T15:04:05.000000000Z"
	}
	parsed, err := time.Parse(layout, value)
	if err != nil {
		return "", err
	}

	return parsed.UTC().Format(canonical), nil
}

func normalizeSingleValueList(typ iceberg.Type, values []any, expected bool) ([]any, error) {
	normalized := make([]any, len(values))
	for i, value := range values {
		v, err := normalizeSingleValueDefault(typ, value, expected)
		if err != nil {
			return nil, fmt.Errorf("value %d: %w", i, err)
		}
		normalized[i] = v
	}

	return normalized, nil
}

func normalizeSingleValueInteger(value any, bitSize int, expected bool) (int64, error) {
	var text string
	switch v := value.(type) {
	case int:
		text = strconv.Itoa(v)
	case int32:
		text = strconv.FormatInt(int64(v), 10)
	case int64:
		text = strconv.FormatInt(v, 10)
	case float64:
		if math.Trunc(v) != v || v < float64(math.MinInt64) || v >= float64(math.MaxInt64) {
			return 0, fmt.Errorf("%v is outside int%d", value, bitSize)
		}
		text = strconv.FormatInt(int64(v), 10)
	case json.Number:
		text = v.String()
	case string:
		if !expected {
			return 0, fmt.Errorf("integer default is the string %q", v)
		}
		text = v
	default:
		return 0, fmt.Errorf("expected integer, got %T", value)
	}

	return strconv.ParseInt(text, 10, bitSize)
}

func normalizeSingleValueFloat(value any, bitSize int) (any, error) {
	var n float64
	switch v := value.(type) {
	case float64:
		n = v
	case float32:
		n = float64(v)
	case json.Number:
		parsed, err := v.Float64()
		if err != nil {
			return nil, err
		}
		n = parsed
	default:
		return nil, fmt.Errorf("expected float, got %T", value)
	}
	if bitSize == 32 {
		return float32(n), nil
	}

	return n, nil
}

func normalizeSingleValueHex(value any) (string, error) {
	var data []byte
	switch v := value.(type) {
	case string:
		decoded, err := hex.DecodeString(v)
		if err != nil {
			return "", err
		}
		data = decoded
	case []byte:
		data = v
	default:
		return "", fmt.Errorf("expected hex string or bytes, got %T", value)
	}

	return strings.ToUpper(hex.EncodeToString(data)), nil
}
