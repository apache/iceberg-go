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
	"iter"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/iceberg-go/internal"
	"github.com/geoarrow/geoarrow-go"
)

var (
	fixedRegex     = regexp.MustCompile(`^fixed\[(\d+)\]$`)
	decimalRegex   = regexp.MustCompile(`^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$`)
	geometryRegex  = regexp.MustCompile(`(?i)^geometry\s*(?:\(\s*([^),]+?)\s*\))?$`)
	geographyRegex = regexp.MustCompile(`(?i)^geography\s*(?:\(\s*([^\s,)]+)\s*(?:,\s*(\w+)\s*)?\))?$`)
	vectorRegex    = regexp.MustCompile(`(?i)^vector\(\s*(\w+)\s*,\s*(\d+)\s*\)$`)
)

type Properties map[string]string

// Get returns the value of the key if it exists, otherwise it returns the default value.
func (p Properties) Get(key, defVal string) string {
	if v, ok := p[key]; ok {
		return v
	}

	return defVal
}

func (p Properties) GetBool(key string, defVal bool) bool {
	if v, ok := p[key]; ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return defVal
		}

		return b
	}

	return defVal
}

func (p Properties) GetInt(key string, defVal int) int {
	if v, ok := p[key]; ok {
		i, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return defVal
		}

		return int(i)
	}

	return defVal
}

// GetInt64 reads a 64-bit integer property by key. A missing key or an
// unparseable value returns defVal. Unlike GetInt, this avoids truncating
// large int64 sentinel values (such as math.MaxInt64) on 32-bit platforms
// where int is only 32 bits wide.
func (p Properties) GetInt64(key string, defVal int64) int64 {
	if v, ok := p[key]; ok {
		i, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return defVal
		}

		return i
	}

	return defVal
}

// GetUInt64 reads an unsigned-integer property by key. A missing key,
// an unparseable value, or a negative value returns defVal. GetUInt64
// uses strconv.ParseUint, which rejects negatives rather than silently
// wrapping them to a large positive number.
func (p Properties) GetUInt64(key string, defVal uint64) uint64 {
	v, ok := p[key]
	if !ok {
		return defVal
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return defVal
	}

	return n
}

// PropUInt reads an unsigned-integer property by key, preserving the legacy
// fallback behavior while avoiding truncation on platforms where uint is
// narrower than uint64.
func PropUInt(p Properties, key string, defVal uint) uint {
	n := p.GetUInt64(key, uint64(defVal))
	if uint64(uint(n)) != n {
		return defVal
	}

	return uint(n)
}

// Type is an interface representing any of the available iceberg types,
// such as primitives (int32/int64/etc.) or nested types (list/struct/map).
type Type interface {
	fmt.Stringer
	Type() string
	Equals(Type) bool
}

// NestedType is an interface that allows access to the child fields of
// a nested type such as a list/struct/map type.
type NestedType interface {
	Type
	Fields() []NestedField
}

type typeIFace struct {
	Type
}

func (t *typeIFace) MarshalJSON() ([]byte, error) {
	if t.Type == nil {
		return nil, fmt.Errorf("%w: field type is nil; use the \"type\" JSON key with a valid Iceberg type such as \"long\", \"string\", or \"boolean\"", ErrInvalidSchema)
	}
	if nested, ok := t.Type.(NestedType); ok {
		return json.Marshal(nested)
	}

	return []byte(`"` + t.Type.Type() + `"`), nil
}

func (t *typeIFace) UnmarshalJSON(b []byte) error {
	var typename string
	err := json.Unmarshal(b, &typename)
	if err == nil {
		switch typename {
		case "boolean":
			t.Type = BooleanType{}
		case "int":
			t.Type = Int32Type{}
		case "long":
			t.Type = Int64Type{}
		case "float":
			t.Type = Float32Type{}
		case "double":
			t.Type = Float64Type{}
		case "date":
			t.Type = DateType{}
		case "time":
			t.Type = TimeType{}
		case "timestamp":
			t.Type = TimestampType{}
		case "timestamp_ns":
			t.Type = TimestampNsType{}
		case "timestamptz_ns":
			t.Type = TimestampTzNsType{}
		case "timestamptz":
			t.Type = TimestampTzType{}
		case "string":
			t.Type = StringType{}
		case "uuid":
			t.Type = UUIDType{}
		case "binary":
			t.Type = BinaryType{}
		case "unknown":
			t.Type = UnknownType{}
		case "variant":
			t.Type = VariantType{}
		case "geometry":
			t.Type = GeometryType{}
		case "geography":
			t.Type = GeographyType{}
		default:
			switch {
			case strings.HasPrefix(typename, "fixed"):
				matches := fixedRegex.FindStringSubmatch(typename)
				if len(matches) != 2 {
					return fmt.Errorf("%w: %s", ErrInvalidTypeString, typename)
				}

				n, err := strconv.Atoi(matches[1])
				if err != nil {
					return fmt.Errorf("%w: invalid fixed length %q: %v", ErrInvalidTypeString, matches[1], err)
				}
				t.Type = FixedType{len: n}
			case strings.HasPrefix(typename, "decimal"):
				matches := decimalRegex.FindStringSubmatch(typename)
				if len(matches) != 3 {
					return fmt.Errorf("%w: %s", ErrInvalidTypeString, typename)
				}

				prec, err := strconv.Atoi(matches[1])
				if err != nil {
					return fmt.Errorf("%w: %s", ErrInvalidTypeString, typename)
				}
				scale, err := strconv.Atoi(matches[2])
				if err != nil {
					return fmt.Errorf("%w: %s", ErrInvalidTypeString, typename)
				}
				if err := validateDecimalPrecisionScale(prec, scale); err != nil {
					return fmt.Errorf("%w: %w", ErrInvalidTypeString, err)
				}

				t.Type = DecimalType{precision: prec, scale: scale}
			// Java reads "vector" and the element type name in any case
			// (Types.fromTypeName) and writes both in lower case; so does this.
			case strings.HasPrefix(strings.ToLower(typename), "vector"):
				matches := vectorRegex.FindStringSubmatch(typename)
				if len(matches) != 3 {
					return fmt.Errorf("%w: %s", ErrInvalidTypeString, typename)
				}

				dim, err := strconv.Atoi(matches[2])
				if err != nil {
					return fmt.Errorf("%w: invalid vector dimension %q: %v", ErrInvalidTypeString, matches[2], err)
				}

				vec, err := VectorTypeOf(VectorElementType(strings.ToLower(matches[1])), dim)
				if err != nil {
					return fmt.Errorf("%w: %w", ErrInvalidTypeString, err)
				}
				t.Type = vec
			// note that geo type names are case insensitive but other type names are case sensitive.
			// matches java behavior - this behavior is intentional
			case strings.HasPrefix(strings.ToLower(typename), "geometry"):
				matches := geometryRegex.FindStringSubmatch(typename)
				if len(matches) != 2 {
					return fmt.Errorf("%w: %s", ErrInvalidTypeString, typename)
				}

				if matches[1] != "" {
					crs := strings.TrimSpace(matches[1])
					if _, err := GeometryTypeOf(crs); err != nil {
						return err
					}
					// keep an explicit default CRS so it is written back as read
					t.Type = GeometryType{crs: crs}
				} else {
					t.Type = GeometryType{}
				}
			case strings.HasPrefix(strings.ToLower(typename), "geography"):
				matches := geographyRegex.FindStringSubmatch(typename)
				if len(matches) != 3 {
					return fmt.Errorf("%w: %s", ErrInvalidTypeString, typename)
				}

				crs := DefaultGeoCRS
				if matches[1] != "" {
					crs = strings.TrimSpace(matches[1])
				}

				algorithm := defaultGeographyAlgorithm
				if matches[2] != "" {
					algorithm = strings.TrimSpace(matches[2])
				}

				if _, err := GeographyTypeOf(crs, algorithm); err != nil {
					return err
				}

				// keep an explicit default CRS or algorithm so it is written back as read
				var geog GeographyType
				if matches[1] != "" {
					geog.crs = crs
				}
				if matches[2] != "" {
					geog.algorithm = strings.ToLower(algorithm)
				}
				t.Type = geog
			default:
				return fmt.Errorf("%w: unrecognized field type", ErrInvalidSchema)
			}
		}

		return nil
	}

	aux := struct {
		TypeName string `json:"type"`
	}{}
	if err = json.Unmarshal(b, &aux); err != nil {
		return err
	}

	switch aux.TypeName {
	case "list":
		var l ListType
		err = l.UnmarshalJSON(b)
		t.Type = l
	case "map":
		var m MapType
		err = m.UnmarshalJSON(b)
		t.Type = m
	case "struct":
		var s StructType
		err = s.UnmarshalJSON(b)
		t.Type = s
	default:
		return fmt.Errorf("%w: %s", ErrInvalidTypeString, aux.TypeName)
	}

	return err
}

type NestedField struct {
	Type `json:"-"`

	ID             int    `json:"id"`
	Name           string `json:"name"`
	Required       bool   `json:"required"`
	Doc            string `json:"doc,omitempty"`
	InitialDefault any    `json:"initial-default,omitempty"`
	WriteDefault   any    `json:"write-default,omitempty"`
}

func optOrReq(required bool) string {
	if required {
		return "required"
	}

	return "optional"
}

func (n NestedField) String() string {
	doc := n.Doc
	if doc != "" {
		doc = " (" + doc + ")"
	}

	return fmt.Sprintf("%d: %s: %s %s%s",
		n.ID, n.Name, optOrReq(n.Required), n.Type, doc)
}

func (n *NestedField) Equals(other NestedField) bool {
	return n.ID == other.ID &&
		n.Name == other.Name &&
		n.Required == other.Required &&
		n.Doc == other.Doc &&
		reflect.DeepEqual(n.InitialDefault, other.InitialDefault) &&
		reflect.DeepEqual(n.WriteDefault, other.WriteDefault) &&
		n.Type.Equals(other.Type)
}

func (n NestedField) MarshalJSON() ([]byte, error) {
	var initialDefault, writeDefault *any
	if n.InitialDefault != nil {
		value, err := defaultValueToJSON(n.Type, n.InitialDefault)
		if err != nil {
			return nil, fmt.Errorf("initial-default for field %q: %w", n.Name, err)
		}
		initialDefault = &value
	}
	if n.WriteDefault != nil {
		value, err := defaultValueToJSON(n.Type, n.WriteDefault)
		if err != nil {
			return nil, fmt.Errorf("write-default for field %q: %w", n.Name, err)
		}
		writeDefault = &value
	}

	return json.Marshal(struct {
		Type           *typeIFace `json:"type"`
		ID             int        `json:"id"`
		Name           string     `json:"name"`
		Required       bool       `json:"required"`
		Doc            string     `json:"doc,omitempty"`
		InitialDefault *any       `json:"initial-default,omitempty"`
		WriteDefault   *any       `json:"write-default,omitempty"`
	}{
		Type: &typeIFace{n.Type},
		ID:   n.ID, Name: n.Name, Required: n.Required, Doc: n.Doc,
		InitialDefault: initialDefault, WriteDefault: writeDefault,
	})
}

func defaultValueToJSON(typ Type, value any) (any, error) {
	if encoded, ok := hexDefault(typ, value); ok {
		return encoded, nil
	}
	// Decimal has no JSON encoding of its own, and its decimal128 value has no
	// exported fields, so it would be written as {"Val":{},"Scale":2} and lose
	// the value. Write the spec's single-value form, a string such as "14.20".
	if d, ok := value.(Decimal); ok {
		return d.String(), nil
	}
	if s, ok, err := temporalDefaultString(typ, value); ok {
		return s, err
	}
	// Write float and double defaults with a fraction, as Float64Literal does.
	// Gate on the type: an int default also decodes to float64.
	switch typ.(type) {
	case Float32Type, Float64Type:
		switch v := value.(type) {
		case float32:
			return Float32Literal(v), nil
		case float64:
			return Float64Literal(v), nil
		}
	}

	return value, nil
}

// temporalDefaultString returns the spec's JSON single-value form of a date,
// time or timestamp default: an ISO-8601 string such as "2017-11-16" or
// "2017-11-16T22:31:08.123456+00:00", which Java's SingleValueParser requires.
// It accepts the typed value that AddColumn stores, the int64 that a numeric
// default written by older iceberg-go versions decodes to, and an ISO-8601
// string (parsed with [StringLiteral.To] and formatted in UTC with a "+00:00"
// offset for timestamptz/timestamptz_ns and the type's precision), and reports
// false for any other value.
//
// String defaults follow [StringLiteral.To]: timestamp strings with more
// fractional digits than the type holds are truncated to the type's precision
// (microseconds for timestamp/timestamptz, nanoseconds for
// timestamp_ns/timestamptz_ns), whereas time strings with more than 6
// fractional digits fail to parse. For any string that [StringLiteral.To]
// cannot parse (such as those over-precision times or Java's "+10000-01-01"
// for years after 9999) or whose UTC value falls outside the years 0000 to
// 9999, it reports false with a nil error so callers keep the string as
// written. It returns an error for a typed or legacy numeric value that has
// no string form that reads back: a date or timestamp outside the years 0000
// to 9999, which Go formats without the sign Java writes (such as
// "+10183-09-21") and [StringLiteral.To] cannot parse, or a time outside a
// single day.
func temporalDefaultString(typ Type, value any) (string, bool, error) {
	raw := value
	s, isStr := value.(string)
	if isStr && isTemporalType(typ) {
		lit, err := StringLiteral(s).To(typ)
		if err != nil {
			return "", false, nil
		}
		raw = lit.Any()
	}

	var (
		tm     time.Time
		layout string
		ok     bool
	)
	switch typ.(type) {
	case DateType:
		var v Date
		v, ok = temporalDefaultValue[Date](raw)
		tm, layout = v.ToTime(), "2006-01-02"
	case TimeType:
		var v Time
		v, ok = temporalDefaultValue[Time](raw)
		if ok && (v < 0 || int64(v) >= (24*time.Hour).Microseconds()) {
			return "", true, fmt.Errorf("%w: time default %d is not a time of day", ErrInvalidArgument, v)
		}
		tm, layout = v.ToTime(), "15:04:05.000000"
	case TimestampType:
		var v Timestamp
		v, ok = temporalDefaultValue[Timestamp](raw)
		tm, layout = v.ToTime(), "2006-01-02T15:04:05.000000"
	case TimestampTzType:
		var v Timestamp
		v, ok = temporalDefaultValue[Timestamp](raw)
		tm, layout = v.ToTime(), "2006-01-02T15:04:05.000000+00:00"
	case TimestampNsType:
		var v TimestampNano
		v, ok = temporalDefaultValue[TimestampNano](raw)
		tm, layout = v.ToTime(), "2006-01-02T15:04:05.000000000"
	case TimestampTzNsType:
		var v TimestampNano
		v, ok = temporalDefaultValue[TimestampNano](raw)
		tm, layout = v.ToTime(), "2006-01-02T15:04:05.000000000+00:00"
	}
	if !ok {
		return "", false, nil
	}
	if year := tm.Year(); year < 0 || year > 9999 {
		if isStr {
			return "", false, nil
		}

		return "", true, fmt.Errorf("%w: %s default %v is in year %d, outside the supported years 0000 to 9999",
			ErrInvalidArgument, typ, value, year)
	}

	return tm.Format(layout), true, nil
}

func temporalDefaultValue[T Date | Time | Timestamp | TimestampNano](value any) (T, bool) {
	switch v := value.(type) {
	case T:
		return v, true
	case int64:
		return T(v), true
	}

	return 0, false
}

// isTemporalType reports whether typ is a date, time or timestamp type, whose
// defaults metadata JSON holds as ISO-8601 strings.
func isTemporalType(typ Type) bool {
	switch typ.(type) {
	case DateType, TimeType, TimestampType, TimestampTzType, TimestampNsType, TimestampTzNsType:
		return true
	}

	return false
}

// decodeNestedFieldDefault preserves long values without converting them to float64.
// Nested JSON defaults may contain long literals even for other field types.
func decodeNestedFieldDefault(raw json.RawMessage, typ Type, allowExpression bool) (any, error) {
	if len(raw) == 0 {
		return nil, nil
	}

	trimmed := bytes.TrimSpace(raw)
	if _, isLong := typ.(Int64Type); isLong && (!allowExpression || len(trimmed) == 0 || trimmed[0] != '{') {
		var value *int64
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, fmt.Errorf("%w: invalid long default: %w", ErrInvalidSchema, err)
		}
		if value == nil {
			return nil, nil
		}

		return *value, nil
	}

	// Older iceberg-go versions wrote date, time and timestamp defaults as a
	// number of days, microseconds or nanoseconds. Decode it as an int64, since
	// a float64 cannot hold every nanosecond timestamp, and keep the string
	// form that the spec defines and NewSchema stores, so a reloaded schema
	// equals the one it was written from. A value with no string form stays
	// an int64; writing it fails.
	if isTemporalType(typ) && len(trimmed) > 0 && (trimmed[0] == '-' || (trimmed[0] >= '0' && trimmed[0] <= '9')) {
		var value int64
		if err := json.Unmarshal(trimmed, &value); err != nil {
			return nil, fmt.Errorf("%w: invalid %s default: %w", ErrInvalidSchema, typ, err)
		}
		if s, ok, err := temporalDefaultString(typ, value); ok && err == nil {
			return s, nil
		}

		return value, nil
	}

	// Preserve numbers in object and list defaults, including v4 expressions.
	// Other scalar defaults retain their existing Go representations.
	if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()

		var value any
		if err := decoder.Decode(&value); err != nil {
			return nil, fmt.Errorf("%w: invalid JSON default: %w", ErrInvalidSchema, err)
		}

		return value, nil
	}

	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, err
	}
	// Normalize string temporal defaults to the canonical ISO-8601 form that
	// NewSchema stores, so equivalent offsets or fractional digits compare
	// equal. An unparseable or out-of-range string (such as Java's "+10000-01-01")
	// stays as written across decode and marshal.
	if s, ok, err := temporalDefaultString(typ, value); ok && err == nil {
		return s, nil
	}

	return value, nil
}

func validateUnknownField(field NestedField) error {
	if _, ok := field.Type.(UnknownType); !ok {
		return nil
	}

	if field.Required {
		return fmt.Errorf("%w: unknown type field %q (id: %d) must be optional", ErrInvalidSchema, field.Name, field.ID)
	}
	if field.InitialDefault != nil {
		return fmt.Errorf("%w: unknown type field %q (id: %d) must have null initial-default", ErrInvalidSchema, field.Name, field.ID)
	}
	if field.WriteDefault != nil {
		return fmt.Errorf("%w: unknown type field %q (id: %d) must have null write-default", ErrInvalidSchema, field.Name, field.ID)
	}

	return nil
}

func (n *NestedField) UnmarshalJSON(b []byte) error {
	aux := struct {
		ID             *int            `json:"id"`
		Name           string          `json:"name"`
		Required       *bool           `json:"required"`
		Type           typeIFace       `json:"type"`
		Doc            string          `json:"doc"`
		InitialDefault json.RawMessage `json:"initial-default"`
		WriteDefault   json.RawMessage `json:"write-default"`
	}{}

	if err := json.Unmarshal(b, &aux); err != nil {
		return err
	}

	if aux.ID == nil {
		return fmt.Errorf("%w: field is missing required 'id' key in JSON", ErrInvalidSchema)
	}

	if aux.Name == "" {
		return fmt.Errorf("%w: field is missing required 'name' key in JSON", ErrInvalidSchema)
	}

	if aux.Type.Type == nil {
		return fmt.Errorf("%w: field %q is missing required 'type' key in JSON", ErrInvalidSchema, aux.Name)
	}

	if aux.Required == nil {
		return fmt.Errorf("%w: field is missing required 'required' key in JSON", ErrInvalidSchema)
	}

	initialDefault, err := decodeNestedFieldDefault(aux.InitialDefault, aux.Type.Type, false)
	if err != nil {
		return fmt.Errorf("invalid initial-default for field %q: %w", aux.Name, err)
	}
	writeDefault, err := decodeNestedFieldDefault(aux.WriteDefault, aux.Type.Type, true)
	if err != nil {
		return fmt.Errorf("invalid write-default for field %q: %w", aux.Name, err)
	}

	field := NestedField{
		Type: aux.Type.Type,
		ID:   *aux.ID, Name: aux.Name, Required: *aux.Required, Doc: aux.Doc,
		InitialDefault: initialDefault, WriteDefault: writeDefault,
	}
	if err := validateUnknownField(field); err != nil {
		return err
	}
	*n = field

	return nil
}

// detached returns n with its container defaults ([]any, map[string]any and
// byte slices) copied, so the caller cannot change a default owned by a type
// or schema. Scalar defaults are returned as they are, without allocating.
func (n NestedField) detached() NestedField {
	if n.InitialDefault != nil || n.WriteDefault != nil {
		n.cloneDefaults()
	}

	return n
}

func (n *NestedField) cloneDefaults() {
	n.InitialDefault = CloneDefaultValue(n.InitialDefault)
	n.WriteDefault = CloneDefaultValue(n.WriteDefault)
}

// detachFields returns a copy of fields whose container defaults are copied
// too. Types are immutable values, so copying the slice is enough for them.
func detachFields(fields []NestedField) []NestedField {
	if fields == nil {
		return nil
	}
	out := make([]NestedField, len(fields))
	for i, f := range fields {
		out[i] = f.detached()
	}

	return out
}

// ownFields is detachFields for constructors: it also replaces pointers to
// composite types with the values they point to (see normalizeType).
func ownFields(fields []NestedField) []NestedField {
	out := detachFields(fields)
	for i := range out {
		out[i].Type = normalizeType(out[i].Type)
	}

	return out
}

// compositePointer is implemented only by *StructType, *ListType and
// *MapType: deref has a pointer receiver, so the value types lack it.
type compositePointer interface{ deref() Type }

func (s *StructType) deref() Type {
	if s == nil {
		return StructType{}
	}

	return *s
}

func (l *ListType) deref() Type {
	if l == nil {
		return ListType{}
	}

	return *l
}

func (m *MapType) deref() Type {
	if m == nil {
		return MapType{}
	}

	return *m
}

// normalizeType stores composite types and variants as values. Their visitors
// match value types, so retaining a pointer would break schema traversal.
func normalizeType(t Type) Type {
	if p, ok := t.(compositePointer); ok {
		return p.deref()
	}
	if v, ok := t.(*VariantType); ok {
		if v == nil {
			return VariantType{}
		}

		return *v
	}

	return t
}

// StructType is a struct type. It is an immutable value: build one with
// NewStructType and read its fields with NumFields, Field, All or Fields.
// Copies of a StructType share their fields, which nothing can change. The
// zero value is a struct with no fields.
type StructType struct{ p *structType }

type structType struct{ fields []NestedField }

// newStructType returns a struct type that takes ownership of fields.
func newStructType(fields []NestedField) StructType {
	return StructType{p: &structType{fields: fields}}
}

// NewStructType returns a struct type with the given fields. The fields are
// copied, so later changes to a slice passed with fields... do not affect the
// returned type. A field type given as a pointer, such as *StructType, is
// stored as the value it points to.
func NewStructType(fields ...NestedField) StructType {
	if fields == nil {
		return StructType{}
	}

	return newStructType(ownFields(fields))
}

// fieldList returns the struct's own fields, for read-only use inside this
// package.
func (s StructType) fieldList() []NestedField {
	if s.p == nil {
		return nil
	}

	return s.p.fields
}

// Equals reports whether other is an equal struct type. A *StructType argument is
// compared by the value it points to, so a.Equals(&b) and (&b).Equals(a) agree.
func (s StructType) Equals(other Type) bool {
	st, ok := normalizeType(other).(StructType)
	if !ok {
		return false
	}

	return slices.EqualFunc(s.fieldList(), st.fieldList(), func(a, b NestedField) bool {
		return a.Equals(b)
	})
}

// NumFields returns the number of fields in the struct.
func (s StructType) NumFields() int { return len(s.fieldList()) }

// Field returns the i-th field of the struct. It panics if i is out of range.
func (s StructType) Field(i int) NestedField { return s.fieldList()[i].detached() }

// All returns an iterator over the struct's fields and their positions. It
// does not copy the field list.
func (s StructType) All() iter.Seq2[int, NestedField] {
	return func(yield func(int, NestedField) bool) {
		for i, f := range s.fieldList() {
			if !yield(i, f.detached()) {
				return
			}
		}
	}
}

// Fields returns a copy of the struct's fields. Use NumFields and Field, or
// All, to read the fields without copying them.
func (s StructType) Fields() []NestedField { return detachFields(s.fieldList()) }

// The JSON methods of the nested types name every serialized field instead of
// encoding through an alias of the type, so the wire format does not depend on
// which Go fields are exported.

func (s StructType) MarshalJSON() ([]byte, error) {
	fields := s.fieldList()
	if fields == nil {
		fields = []NestedField{}
	}

	return json.Marshal(struct {
		Type   string        `json:"type"`
		Fields []NestedField `json:"fields"`
	}{Type: s.Type(), Fields: fields})
}

// UnmarshalJSON replaces s with the decoded type. It never changes the fields
// of the type s held before, which other values may share.
func (s *StructType) UnmarshalJSON(b []byte) error {
	aux := struct {
		Fields *[]NestedField `json:"fields"`
	}{}
	if err := json.Unmarshal(b, &aux); err != nil {
		return err
	}
	if aux.Fields == nil {
		return fmt.Errorf("%w: struct is missing required 'fields' array in JSON", ErrInvalidSchema)
	}

	*s = newStructType(*aux.Fields)

	return nil
}

func (StructType) Type() string { return "struct" }
func (s StructType) String() string {
	var b strings.Builder
	b.WriteString("struct<")
	for i, f := range s.fieldList() {
		if i != 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d: %s: ",
			f.ID, f.Name)
		if f.Required {
			b.WriteString("required ")
		} else {
			b.WriteString("optional ")
		}
		b.WriteString(f.Type.String())
		if f.Doc != "" {
			b.WriteString(" (")
			b.WriteString(f.Doc)
			b.WriteByte(')')
		}
	}
	b.WriteString(">")

	return b.String()
}

// ListType is a list type. It is an immutable value: build one with
// NewListType. The zero ListType has no element type and is not a valid list
// type: it equals only another zero ListType and does not marshal to JSON.
type ListType struct{ p *listType }

type listType struct {
	elementID       int
	element         Type
	elementRequired bool
}

// NewListType returns a list type whose element field has the given ID, type
// and required flag. An element type given as a pointer, such as *StructType,
// is stored as the value it points to.
func NewListType(elementID int, element Type, required bool) ListType {
	return ListType{p: &listType{elementID: elementID, element: normalizeType(element), elementRequired: required}}
}

func (l ListType) data() listType {
	if l.p == nil {
		return listType{}
	}

	return *l.p
}

// ElementID returns the field ID of the list's element.
func (l ListType) ElementID() int { return l.data().elementID }

// Element returns the type of the list's element.
func (l ListType) Element() Type { return l.data().element }

// ElementRequired reports whether the list's elements are required.
func (l ListType) ElementRequired() bool { return l.data().elementRequired }

func (l ListType) MarshalJSON() ([]byte, error) {
	d := l.data()

	return json.Marshal(struct {
		Type            string     `json:"type"`
		ElementID       int        `json:"element-id"`
		ElementRequired bool       `json:"element-required"`
		Element         *typeIFace `json:"element"`
	}{
		Type: l.Type(), ElementID: d.elementID, ElementRequired: d.elementRequired,
		Element: &typeIFace{d.element},
	})
}

// Equals reports whether other is an equal list type. A *ListType argument is
// compared by the value it points to, so a.Equals(&b) and (&b).Equals(a) agree.
func (l ListType) Equals(other Type) bool {
	rhs, ok := normalizeType(other).(ListType)
	if !ok {
		return false
	}
	a, b := l.data(), rhs.data()

	return a.elementID == b.elementID &&
		typesEqual(a.element, b.element) &&
		a.elementRequired == b.elementRequired
}

// typesEqual reports whether a and b are equal types. A nil type, as held by
// a zero ListType or MapType, equals only another nil type.
func typesEqual(a, b Type) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.Equals(b)
}

func (l ListType) Fields() []NestedField {
	return []NestedField{l.ElementField()}
}

func (l ListType) ElementField() NestedField {
	d := l.data()

	return NestedField{
		ID:       d.elementID,
		Name:     "element",
		Type:     d.element,
		Required: d.elementRequired,
	}
}

func (ListType) Type() string     { return "list" }
func (l ListType) String() string { return fmt.Sprintf("list<%s>", l.Element()) }

// UnmarshalJSON replaces l with the decoded type. It never changes the type l
// held before, which other values may share.
func (l *ListType) UnmarshalJSON(b []byte) error {
	aux := struct {
		ID   *int      `json:"element-id"`
		Elem typeIFace `json:"element"`
		Req  *bool     `json:"element-required"`
	}{}
	if err := json.Unmarshal(b, &aux); err != nil {
		return err
	}

	if aux.ID == nil {
		return fmt.Errorf("%w: field is missing required 'element-id' key in JSON", ErrInvalidSchema)
	}
	if aux.Elem.Type == nil {
		return fmt.Errorf("%w: field is missing required 'element' key in JSON", ErrInvalidSchema)
	}
	if aux.Req == nil {
		return fmt.Errorf("%w: field is missing required 'element-required' key in JSON", ErrInvalidSchema)
	}

	decoded := NewListType(*aux.ID, aux.Elem.Type, *aux.Req)
	if err := validateUnknownField(decoded.ElementField()); err != nil {
		return err
	}
	*l = decoded

	return nil
}

// MapType is a map type. It is an immutable value: build one with NewMapType.
// The zero MapType has no key or value type and is not a valid map type: it
// equals only another zero MapType and does not marshal to JSON.
type MapType struct{ p *mapType }

type mapType struct {
	keyID         int
	keyType       Type
	valueID       int
	valueType     Type
	valueRequired bool
}

// NewMapType returns a map type with the given key and value fields. Map keys
// are always required. Key and value types given as pointers, such as
// *StructType, are stored as the values they point to.
func NewMapType(keyID int, key Type, valueID int, value Type, valueRequired bool) MapType {
	return MapType{p: &mapType{
		keyID: keyID, keyType: normalizeType(key),
		valueID: valueID, valueType: normalizeType(value), valueRequired: valueRequired,
	}}
}

func (m MapType) data() mapType {
	if m.p == nil {
		return mapType{}
	}

	return *m.p
}

// KeyID returns the field ID of the map's key.
func (m MapType) KeyID() int { return m.data().keyID }

// KeyType returns the type of the map's key.
func (m MapType) KeyType() Type { return m.data().keyType }

// ValueID returns the field ID of the map's value.
func (m MapType) ValueID() int { return m.data().valueID }

// ValueType returns the type of the map's value.
func (m MapType) ValueType() Type { return m.data().valueType }

// ValueRequired reports whether the map's values are required.
func (m MapType) ValueRequired() bool { return m.data().valueRequired }

func (m MapType) MarshalJSON() ([]byte, error) {
	d := m.data()

	return json.Marshal(struct {
		Type          string     `json:"type"`
		KeyID         int        `json:"key-id"`
		ValueID       int        `json:"value-id"`
		ValueRequired bool       `json:"value-required"`
		KeyType       *typeIFace `json:"key"`
		ValueType     *typeIFace `json:"value"`
	}{
		Type: m.Type(), KeyID: d.keyID, ValueID: d.valueID, ValueRequired: d.valueRequired,
		KeyType:   &typeIFace{d.keyType},
		ValueType: &typeIFace{d.valueType},
	})
}

// Equals reports whether other is an equal map type. A *MapType argument is
// compared by the value it points to, so a.Equals(&b) and (&b).Equals(a) agree.
func (m MapType) Equals(other Type) bool {
	rhs, ok := normalizeType(other).(MapType)
	if !ok {
		return false
	}
	a, b := m.data(), rhs.data()

	return a.keyID == b.keyID &&
		typesEqual(a.keyType, b.keyType) &&
		a.valueID == b.valueID &&
		typesEqual(a.valueType, b.valueType) &&
		a.valueRequired == b.valueRequired
}

func (m MapType) Fields() []NestedField {
	return []NestedField{m.KeyField(), m.ValueField()}
}

func (m MapType) KeyField() NestedField {
	d := m.data()

	return NestedField{
		Name:     "key",
		ID:       d.keyID,
		Type:     d.keyType,
		Required: true,
	}
}

func (m MapType) ValueField() NestedField {
	d := m.data()

	return NestedField{
		Name:     "value",
		ID:       d.valueID,
		Type:     d.valueType,
		Required: d.valueRequired,
	}
}

func (MapType) Type() string { return "map" }
func (m MapType) String() string {
	return fmt.Sprintf("map<%s, %s>", m.KeyType(), m.ValueType())
}

// UnmarshalJSON replaces m with the decoded type. It never changes the type m
// held before, which other values may share.
func (m *MapType) UnmarshalJSON(b []byte) error {
	aux := struct {
		KeyID    *int      `json:"key-id"`
		Key      typeIFace `json:"key"`
		ValueID  *int      `json:"value-id"`
		Value    typeIFace `json:"value"`
		ValueReq *bool     `json:"value-required"`
	}{}
	if err := json.Unmarshal(b, &aux); err != nil {
		return err
	}

	if aux.KeyID == nil {
		return fmt.Errorf("%w: field is missing required 'key-id' key in JSON", ErrInvalidSchema)
	}
	if aux.Key.Type == nil {
		return fmt.Errorf("%w: field is missing required 'key' key in JSON", ErrInvalidSchema)
	}

	if aux.ValueID == nil {
		return fmt.Errorf("%w: field is missing required 'value-id' key in JSON", ErrInvalidSchema)
	}
	if aux.Value.Type == nil {
		return fmt.Errorf("%w: field is missing required 'value' key in JSON", ErrInvalidSchema)
	}
	if aux.ValueReq == nil {
		return fmt.Errorf("%w: field is missing required 'value-required' key in JSON", ErrInvalidSchema)
	}

	decoded := NewMapType(*aux.KeyID, aux.Key.Type, *aux.ValueID, aux.Value.Type, *aux.ValueReq)
	if err := validateUnknownField(decoded.KeyField()); err != nil {
		return err
	}
	if err := validateUnknownField(decoded.ValueField()); err != nil {
		return err
	}
	*m = decoded

	return nil
}

func validateFixedLength(length int) error {
	if length < 0 {
		return fmt.Errorf("fixed length must be non-negative, got %d", length)
	}

	return nil
}

// FixedTypeOf returns the fixed type with the specified length.
// It returns ErrInvalidArgument if the length is negative.
func FixedTypeOf(n int) (FixedType, error) {
	if err := validateFixedLength(n); err != nil {
		return FixedType{}, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}

	return FixedType{len: n}, nil
}

// MustFixedTypeOf is like FixedTypeOf but panics if the length is negative.
func MustFixedTypeOf(n int) FixedType {
	typ, err := FixedTypeOf(n)
	if err != nil {
		panic(err)
	}

	return typ
}

type FixedType struct {
	len int
}

func (f FixedType) Equals(other Type) bool {
	rhs, ok := other.(FixedType)
	if !ok {
		return false
	}

	return f.len == rhs.len
}
func (f FixedType) Len() int       { return f.len }
func (f FixedType) Type() string   { return fmt.Sprintf("fixed[%d]", f.len) }
func (f FixedType) String() string { return fmt.Sprintf("fixed[%d]", f.len) }
func (f FixedType) primitive()     {}

// DecimalTypeOf returns the decimal type with the specified precision and scale.
// It returns ErrInvalidArgument if either value is outside the valid range.
func DecimalTypeOf(prec, scale int) (DecimalType, error) {
	if err := validateDecimalPrecisionScale(prec, scale); err != nil {
		return DecimalType{}, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}

	return DecimalType{precision: prec, scale: scale}, nil
}

// MustDecimalTypeOf is like DecimalTypeOf but panics for an invalid precision or scale.
func MustDecimalTypeOf(prec, scale int) DecimalType {
	typ, err := DecimalTypeOf(prec, scale)
	if err != nil {
		panic(err)
	}

	return typ
}

func validateDecimalPrecisionScale(precision, scale int) error {
	if precision <= 0 {
		return fmt.Errorf("invalid precision %d: must be greater than 0", precision)
	}
	if precision > 38 {
		return fmt.Errorf("invalid precision %d: must be less than or equal to 38", precision)
	}
	if scale < 0 {
		return fmt.Errorf("invalid scale %d: must be greater than or equal to 0", scale)
	}
	if scale > precision {
		return fmt.Errorf("invalid scale %d: must be less than or equal to precision %d", scale, precision)
	}

	return nil
}

type DecimalType struct {
	precision, scale int
}

func (d DecimalType) Equals(other Type) bool {
	rhs, ok := other.(DecimalType)
	if !ok {
		return false
	}

	return d.precision == rhs.precision &&
		d.scale == rhs.scale
}

func (d DecimalType) Type() string   { return fmt.Sprintf("decimal(%d, %d)", d.precision, d.scale) }
func (d DecimalType) String() string { return fmt.Sprintf("decimal(%d, %d)", d.precision, d.scale) }
func (d DecimalType) Precision() int { return d.precision }
func (d DecimalType) Scale() int     { return d.scale }
func (DecimalType) primitive()       {}

type Decimal struct {
	Val   decimal.Decimal128
	Scale int
}

func (d Decimal) String() string {
	return d.Val.ToString(int32(d.Scale))
}

type PrimitiveType interface {
	Type
	primitive()
}

type BooleanType struct{}

func (BooleanType) Equals(other Type) bool {
	_, ok := other.(BooleanType)

	return ok
}

func (BooleanType) primitive()     {}
func (BooleanType) Type() string   { return "boolean" }
func (BooleanType) String() string { return "boolean" }

// Int32Type is the "int"/"integer" type of the iceberg spec.
type Int32Type struct{}

func (Int32Type) Equals(other Type) bool {
	_, ok := other.(Int32Type)

	return ok
}

func (Int32Type) primitive()     {}
func (Int32Type) Type() string   { return "int" }
func (Int32Type) String() string { return "int" }

// Int64Type is the "long" type of the iceberg spec.
type Int64Type struct{}

func (Int64Type) Equals(other Type) bool {
	_, ok := other.(Int64Type)

	return ok
}

func (Int64Type) primitive()     {}
func (Int64Type) Type() string   { return "long" }
func (Int64Type) String() string { return "long" }

// Float32Type is the "float" type in the iceberg spec.
type Float32Type struct{}

func (Float32Type) Equals(other Type) bool {
	_, ok := other.(Float32Type)

	return ok
}

func (Float32Type) primitive()     {}
func (Float32Type) Type() string   { return "float" }
func (Float32Type) String() string { return "float" }

// Float64Type represents the "double" type of the iceberg spec.
type Float64Type struct{}

func (Float64Type) Equals(other Type) bool {
	_, ok := other.(Float64Type)

	return ok
}

func (Float64Type) primitive()     {}
func (Float64Type) Type() string   { return "double" }
func (Float64Type) String() string { return "double" }

type Date int32

func (d Date) ToTime() time.Time {
	return epochTM.AddDate(0, 0, int(d))
}

// DateType represents a calendar date without a timezone or time,
// represented as a 32-bit integer denoting the number of days since
// the unix epoch.
type DateType struct{}

func (DateType) Equals(other Type) bool {
	_, ok := other.(DateType)

	return ok
}

func (DateType) primitive()     {}
func (DateType) Type() string   { return "date" }
func (DateType) String() string { return "date" }

type Time int64

func (t Time) ToTime() time.Time {
	return time.UnixMicro(int64(t)).UTC()
}

// TimeType represents a number of microseconds since midnight.
type TimeType struct{}

func (TimeType) Equals(other Type) bool {
	_, ok := other.(TimeType)

	return ok
}

func (TimeType) primitive()     {}
func (TimeType) Type() string   { return "time" }
func (TimeType) String() string { return "time" }

type Timestamp int64

func (t Timestamp) ToTime() time.Time {
	return time.UnixMicro(int64(t)).UTC()
}

func (t Timestamp) ToDate() Date {
	const microsecondsPerDay = int64((time.Hour * 24) / time.Microsecond)

	return Date(int32(internal.FloorDiv(int64(t), microsecondsPerDay)))
}

func (t Timestamp) ToNanos() TimestampNano {
	// Both timestamp units use signed 64-bit values. The nanosecond value
	// must fit before scaling, otherwise multiplication silently wraps.
	if t < Timestamp(math.MinInt64/1000) || t > Timestamp(math.MaxInt64/1000) {
		panic(fmt.Errorf("%w: timestamp %d is outside the nanosecond range", ErrBadCast, t))
	}

	return TimestampNano(int64(t) * 1000)
}

type TimestampNano int64

func (t TimestampNano) ToTime() time.Time {
	return time.Unix(0, int64(t)).UTC()
}

func (t TimestampNano) ToMicros() Timestamp {
	return Timestamp(internal.FloorDiv(int64(t), 1000))
}

func (t TimestampNano) ToDate() Date {
	const nanosecondsPerDay = int64(time.Hour * 24)

	return Date(int32(internal.FloorDiv(int64(t), nanosecondsPerDay)))
}

// TimestampType represents a number of microseconds since the unix epoch
// without regard for timezone.
type TimestampType struct{}

func (TimestampType) Equals(other Type) bool {
	_, ok := other.(TimestampType)

	return ok
}

func (TimestampType) primitive()     {}
func (TimestampType) Type() string   { return "timestamp" }
func (TimestampType) String() string { return "timestamp" }

// TimestampTzType represents a timestamp stored as UTC representing the
// number of microseconds since the unix epoch.
type TimestampTzType struct{}

func (TimestampTzType) Equals(other Type) bool {
	_, ok := other.(TimestampTzType)

	return ok
}

func (TimestampTzType) primitive()     {}
func (TimestampTzType) Type() string   { return "timestamptz" }
func (TimestampTzType) String() string { return "timestamptz" }

type StringType struct{}

func (StringType) Equals(other Type) bool {
	_, ok := other.(StringType)

	return ok
}

func (StringType) primitive()     {}
func (StringType) Type() string   { return "string" }
func (StringType) String() string { return "string" }

type UUIDType struct{}

func (UUIDType) Equals(other Type) bool {
	_, ok := other.(UUIDType)

	return ok
}

func (UUIDType) primitive()     {}
func (UUIDType) Type() string   { return "uuid" }
func (UUIDType) String() string { return "uuid" }

type BinaryType struct{}

func (BinaryType) Equals(other Type) bool {
	_, ok := other.(BinaryType)

	return ok
}

func (BinaryType) primitive()     {}
func (BinaryType) Type() string   { return "binary" }
func (BinaryType) String() string { return "binary" }

// TimestampNsType represents a timestamp stored as nanoseconds since the unix epoch
// without regard for timezone. Requires format version 3+.
type TimestampNsType struct{}

func (TimestampNsType) Equals(other Type) bool {
	_, ok := other.(TimestampNsType)

	return ok
}

func (TimestampNsType) primitive()     {}
func (TimestampNsType) Type() string   { return "timestamp_ns" }
func (TimestampNsType) String() string { return "timestamp_ns" }

// TimestampTzNsType represents a timestamp stored as UTC with nanoseconds since
// the unix epoch. Requires format version 3+.
type TimestampTzNsType struct{}

func (TimestampTzNsType) Equals(other Type) bool {
	_, ok := other.(TimestampTzNsType)

	return ok
}

func (TimestampTzNsType) primitive()     {}
func (TimestampTzNsType) Type() string   { return "timestamptz_ns" }
func (TimestampTzNsType) String() string { return "timestamptz_ns" }

type UnknownType struct{}

func (UnknownType) Equals(other Type) bool {
	_, ok := other.(UnknownType)

	return ok
}

func (UnknownType) primitive()     {}
func (UnknownType) Type() string   { return "unknown" }
func (UnknownType) String() string { return "unknown" }

// VariantType represents semi-structured data stored using the Parquet Variant
// binary encoding. Requires Iceberg format version 3+.
type VariantType struct{}

func (VariantType) Equals(other Type) bool {
	_, ok := other.(VariantType)

	return ok
}

func (VariantType) Type() string   { return "variant" }
func (VariantType) String() string { return "variant" }

// DefaultGeoCRS is the CRS of the geometry and geography types when no CRS is
// given; a Parquet GEOMETRY or GEOGRAPHY logical type without a CRS means the
// same value.
const DefaultGeoCRS = "OGC:CRS84"

// GeometryType is the geometry type. The CRS may be held explicitly even when
// it is the default, so compare values through CRS() rather than the field.
type GeometryType struct {
	crs string
}

func GeometryTypeOf(crs string) (GeometryType, error) {
	if crs == "" {
		return GeometryType{}, fmt.Errorf("%w: invalid CRS: (empty string)", ErrInvalidTypeString)
	}
	crs = strings.TrimSpace(crs)
	if crs == DefaultGeoCRS {
		return GeometryType{}, nil
	}

	return GeometryType{crs: crs}, nil
}

func (g GeometryType) CRS() string {
	if g.crs == "" {
		return DefaultGeoCRS
	}

	return g.crs
}

func (g GeometryType) Equals(other Type) bool {
	rhs, ok := other.(GeometryType)
	if !ok {
		return false
	}

	return g.CRS() == rhs.CRS()
}

func (GeometryType) primitive() {}
func (g GeometryType) Type() string {
	if g.crs == "" {
		return "geometry"
	}

	return fmt.Sprintf("geometry(%s)", g.crs)
}

func (g GeometryType) String() string {
	return g.Type()
}

const defaultGeographyAlgorithm = string(geoarrow.EdgeSpherical)

func toGeoArrowEdgeInterpolation(s string) (geoarrow.EdgeInterpolation, error) {
	algo := geoarrow.EdgeInterpolation(strings.ToLower(strings.TrimSpace(s)))
	switch algo {
	case geoarrow.EdgeSpherical, geoarrow.EdgeVincenty,
		geoarrow.EdgeThomas, geoarrow.EdgeAndoyer, geoarrow.EdgeKarney:
		return algo, nil
	default:
		return "", fmt.Errorf("%w: invalid edge interpolation algorithm", ErrInvalidTypeString)
	}
}

// GeographyType is the geography type. The CRS and algorithm may be held
// explicitly even when they are the defaults, so compare values through CRS()
// and Algorithm() rather than the fields.
type GeographyType struct {
	crs       string
	algorithm string
}

func GeographyTypeOf(crs string, algorithm string) (GeographyType, error) {
	if crs == "" {
		return GeographyType{}, fmt.Errorf("%w: invalid CRS: (empty string)", ErrInvalidTypeString)
	}
	if algorithm == "" {
		return GeographyType{}, fmt.Errorf("%w: invalid algorithm: (empty string)", ErrInvalidTypeString)
	}
	crs = strings.TrimSpace(crs)
	normalizedCRS := crs
	if normalizedCRS == DefaultGeoCRS {
		normalizedCRS = ""
	}

	validatedAlg, err := toGeoArrowEdgeInterpolation(algorithm) // validate algorithm
	if err != nil {
		return GeographyType{}, fmt.Errorf("invalid algorithm: %w", err)
	}
	normalizedAlgorithm := string(validatedAlg)
	if validatedAlg == geoarrow.EdgeInterpolation(defaultGeographyAlgorithm) {
		normalizedAlgorithm = ""
	}

	return GeographyType{crs: normalizedCRS, algorithm: normalizedAlgorithm}, nil
}

func (g GeographyType) CRS() string {
	if g.crs == "" {
		return DefaultGeoCRS
	}

	return g.crs
}

func (g GeographyType) Algorithm() string {
	if g.algorithm == "" {
		return defaultGeographyAlgorithm
	}

	return g.algorithm
}

func (g GeographyType) Equals(other Type) bool {
	rhs, ok := other.(GeographyType)
	if !ok {
		return false
	}

	return g.CRS() == rhs.CRS() && g.Algorithm() == rhs.Algorithm()
}

func (GeographyType) primitive() {}
func (g GeographyType) Type() string {
	hasCRS := g.crs != ""
	hasAlgo := g.algorithm != ""

	if !hasCRS && !hasAlgo {
		return "geography"
	}
	if hasCRS && !hasAlgo {
		return fmt.Sprintf("geography(%s)", g.crs)
	}
	if !hasCRS && hasAlgo {
		return fmt.Sprintf("geography(%s, %s)", DefaultGeoCRS, g.algorithm)
	}

	return fmt.Sprintf("geography(%s, %s)", g.crs, g.algorithm)
}

func (g GeographyType) String() string {
	return g.Type()
}

// VectorElementType is the element type of a [VectorType]. Its value is the
// name used in the type string, for example "float32". Vector element types
// are not Iceberg types and cannot be the type of a field.
type VectorElementType string

const (
	VectorElementInt8    VectorElementType = "int8"
	VectorElementInt16   VectorElementType = "int16"
	VectorElementInt32   VectorElementType = "int32"
	VectorElementInt64   VectorElementType = "int64"
	VectorElementFloat16 VectorElementType = "float16"
	VectorElementFloat32 VectorElementType = "float32"
	VectorElementFloat64 VectorElementType = "float64"
)

// IsValid reports whether e is one of the element types the spec defines.
func (e VectorElementType) IsValid() bool {
	switch e {
	case VectorElementInt8, VectorElementInt16, VectorElementInt32, VectorElementInt64,
		VectorElementFloat16, VectorElementFloat32, VectorElementFloat64:
		return true
	default:
		return false
	}
}

// VectorType is the v4 vector(E, D) type: exactly D elements of element type
// E, none of them null and, for floating-point elements, all of them finite.
// It is not a list, and a vector column can only default to null. The zero
// value is not a valid type; use [VectorTypeOf].
type VectorType struct {
	element   VectorElementType
	dimension int
}

// VectorTypeOf returns vector(element, dimension). It returns
// ErrInvalidArgument if the element type is not one of the spec's seven
// element types or the dimension is not positive. Element type names are
// lower case here; only the type string parser accepts other cases.
func VectorTypeOf(element VectorElementType, dimension int) (VectorType, error) {
	if !element.IsValid() {
		return VectorType{}, fmt.Errorf("%w: invalid vector element type %q", ErrInvalidArgument, string(element))
	}
	if dimension < 1 {
		return VectorType{}, fmt.Errorf("%w: vector dimension must be at least 1, got %d", ErrInvalidArgument, dimension)
	}

	return VectorType{element: element, dimension: dimension}, nil
}

// Element returns the element type.
func (v VectorType) Element() VectorElementType { return v.element }

// Dimension returns the number of elements in each value.
func (v VectorType) Dimension() int { return v.dimension }

func (v VectorType) Equals(other Type) bool {
	rhs, ok := other.(VectorType)
	if !ok {
		return false
	}

	return v == rhs
}

func (VectorType) primitive() {}
func (v VectorType) Type() string {
	return fmt.Sprintf("vector(%s, %d)", v.element, v.dimension)
}

func (v VectorType) String() string { return v.Type() }

var PrimitiveTypes = struct {
	Bool          PrimitiveType
	Int32         PrimitiveType
	Int64         PrimitiveType
	Float32       PrimitiveType
	Float64       PrimitiveType
	Date          PrimitiveType
	Time          PrimitiveType
	Timestamp     PrimitiveType
	TimestampTz   PrimitiveType
	TimestampNs   PrimitiveType
	TimestampTzNs PrimitiveType
	String        PrimitiveType
	Binary        PrimitiveType
	UUID          PrimitiveType
	Unknown       PrimitiveType
}{
	Bool:          BooleanType{},
	Int32:         Int32Type{},
	Int64:         Int64Type{},
	Float32:       Float32Type{},
	Float64:       Float64Type{},
	Date:          DateType{},
	Time:          TimeType{},
	Timestamp:     TimestampType{},
	TimestampTz:   TimestampTzType{},
	TimestampNs:   TimestampNsType{},
	TimestampTzNs: TimestampTzNsType{},
	String:        StringType{},
	Binary:        BinaryType{},
	UUID:          UUIDType{},
	Unknown:       UnknownType{},
}

// PromoteType promotes the type being read from a file to a requested read type.
// fileType is the type from the file being read
// readType is the requested readType
func PromoteType(fileType, readType Type) (Type, error) {
	switch t := fileType.(type) {
	case Int32Type:
		if _, ok := readType.(Int64Type); ok {
			return readType, nil
		}
	case Float32Type:
		if _, ok := readType.(Float64Type); ok {
			return readType, nil
		}
	case StringType:
		if _, ok := readType.(BinaryType); ok {
			return readType, nil
		}
	// BinaryType never promotes to or from GeometryType/GeographyType: the spec
	// lists no promotions for geo types, and plain binary isn't guaranteed to
	// hold valid WKB. Geo types reach the Equals check in default, so a CRS or
	// edge-algorithm change errors as well.
	case BinaryType:
		if _, ok := readType.(StringType); ok {
			return readType, nil
		}
	case DecimalType:
		if rt, ok := readType.(DecimalType); ok {
			// Only precision may widen; scale must stay the same (spec: widen precision only).
			if t.scale == rt.scale && t.precision <= rt.precision {
				return readType, nil
			}

			return nil, fmt.Errorf("%w: cannot promote %s to %s",
				ErrResolve, fileType, readType)
		}
	case FixedType:
		if _, ok := readType.(UUIDType); ok && t.len == 16 {
			return readType, nil
		}
	case UnknownType:
		return readType, nil
	default:
		if fileType.Equals(readType) {
			return fileType, nil
		}
	}

	return nil, fmt.Errorf("%w: cannot promote %s to %s", ErrResolve, fileType, readType)
}
