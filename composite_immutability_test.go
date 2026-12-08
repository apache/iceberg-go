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
	"iter"
	"slices"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nestedSchema() *iceberg.Schema {
	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32})},
		iceberg.NestedField{ID: 3, Name: "l", Type: iceberg.NewListType(4, iceberg.PrimitiveTypes.Int32, true)},
		iceberg.NestedField{ID: 5, Name: "m", Type: iceberg.NewMapType(6, iceberg.PrimitiveTypes.String, 7, iceberg.PrimitiveTypes.Int64, false)},
	)
}

func assertIntact(t *testing.T, sc *iceberg.Schema, want string) {
	t.Helper()
	assert.Equal(t, want, sc.String())
	for _, id := range []int{1, 2, 3, 4, 5, 6, 7} {
		_, ok := sc.FindFieldByID(id)
		assert.True(t, ok, "FindFieldByID(%d)", id)
	}
	_, ok := sc.FindFieldByName("s.x")
	assert.True(t, ok)
}

// Overwriting a type the caller kept after passing it to NewSchema does not
// change the schema.
func TestOverwritingKeptTypeDoesNotChangeSchema(t *testing.T) {
	inner := iceberg.NewStructType(iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32})
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "s", Type: inner})
	want := sc.String()
	_, _ = sc.FindFieldByID(2)

	inner = iceberg.StructType{} // only the caller's copy changes
	p := &inner
	*p = iceberg.NewStructType()
	_ = inner

	assert.Equal(t, want, sc.String())
	_, ok := sc.FindFieldByName("s.x")
	assert.True(t, ok)
}

// writingVisitor writes through every type, field and default it is handed.
type writingVisitor struct{}

func (writingVisitor) Schema(*iceberg.Schema, struct{}) struct{} { return struct{}{} }

// The writes below are deliberate: each tries to change the schema through a
// value the visitor is handed, and the test checks none of them reach it.

//nolint:staticcheck // SA4009: overwriting the argument is the point.
func (writingVisitor) Struct(st iceberg.StructType, _ []struct{}) struct{} {
	st = iceberg.StructType{}
	_ = st

	return struct{}{}
}

func (writingVisitor) List(l iceberg.ListType, _ struct{}) struct{} {
	_ = json.Unmarshal([]byte(`{"type":"list","element-id":99,"element":"long","element-required":true}`), &l)

	return struct{}{}
}
func (writingVisitor) Map(iceberg.MapType, struct{}, struct{}) struct{} { return struct{}{} }
func (writingVisitor) Primitive(iceberg.PrimitiveType) struct{}         { return struct{}{} }
func (writingVisitor) Variant(iceberg.VariantType) struct{}             { return struct{}{} }
func (writingVisitor) Field(f iceberg.NestedField, _ struct{}) struct{} {
	if st, ok := f.Type.(iceberg.StructType); ok { //nolint:staticcheck // SA4006: deliberate write.
		st = iceberg.StructType{}
		_ = st
	}
	if m, ok := f.InitialDefault.(map[string]any); ok {
		m["injected"] = true
	}
	f.Type = iceberg.PrimitiveTypes.String

	return struct{}{}
}

func TestVisitorWritesDoNotChangeSchema(t *testing.T) {
	sc := nestedSchema()
	want := sc.String()
	_, err := iceberg.Visit[struct{}](sc, writingVisitor{})
	require.NoError(t, err)
	assertIntact(t, sc, want)

	withDefault := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "s", Type: iceberg.NewStructType(), InitialDefault: map[string]any{},
	})
	_, err = iceberg.Visit[struct{}](withDefault, writingVisitor{})
	require.NoError(t, err)
	f, _ := withDefault.FindFieldByID(1)
	assert.Equal(t, map[string]any{}, f.InitialDefault)
}

// injectDefault writes into a map default, as a visitor that keeps or edits
// the fields it is handed might.
func injectDefault(f iceberg.NestedField) {
	if m, ok := f.InitialDefault.(map[string]any); ok {
		m["injected"] = true
	}
}

type writingPreOrderVisitor struct{}

func (writingPreOrderVisitor) Schema(_ *iceberg.Schema, r func() struct{}) struct{} { return r() }
func (writingPreOrderVisitor) Struct(_ iceberg.StructType, rs []func() struct{}) struct{} {
	for _, r := range rs {
		r()
	}

	return struct{}{}
}

func (writingPreOrderVisitor) Field(f iceberg.NestedField, r func() struct{}) struct{} {
	injectDefault(f)

	return r()
}

func (writingPreOrderVisitor) List(_ iceberg.ListType, r func() struct{}) struct{} { return r() }
func (writingPreOrderVisitor) Map(_ iceberg.MapType, k, v func() struct{}) struct{} {
	k()

	return v()
}
func (writingPreOrderVisitor) Primitive(iceberg.PrimitiveType) struct{} { return struct{}{} }
func (writingPreOrderVisitor) Variant(iceberg.VariantType) struct{}     { return struct{}{} }

type writingPartnerVisitor struct{}

func (writingPartnerVisitor) Schema(*iceberg.Schema, struct{}, struct{}) struct{} { return struct{}{} }

func (writingPartnerVisitor) Struct(iceberg.StructType, struct{}, []struct{}) struct{} {
	return struct{}{}
}

func (writingPartnerVisitor) Field(f iceberg.NestedField, _, _ struct{}) struct{} {
	injectDefault(f)

	return struct{}{}
}

func (writingPartnerVisitor) BeforeField(f iceberg.NestedField, _ struct{}) { injectDefault(f) }
func (writingPartnerVisitor) List(iceberg.ListType, struct{}, struct{}) struct{} {
	return struct{}{}
}

func (writingPartnerVisitor) Map(iceberg.MapType, struct{}, struct{}, struct{}) struct{} {
	return struct{}{}
}

func (writingPartnerVisitor) Primitive(iceberg.PrimitiveType, struct{}) struct{} {
	return struct{}{}
}
func (writingPartnerVisitor) Variant(iceberg.VariantType, struct{}) struct{} { return struct{}{} }

type noPartners struct{}

func (noPartners) SchemaPartner(struct{}) struct{}             { return struct{}{} }
func (noPartners) FieldPartner(struct{}, int, string) struct{} { return struct{}{} }
func (noPartners) ListElementPartner(struct{}) struct{}        { return struct{}{} }
func (noPartners) MapKeyPartner(struct{}) struct{}             { return struct{}{} }
func (noPartners) MapValuePartner(struct{}) struct{}           { return struct{}{} }

// Every visitor entry point hands out copies of container defaults, at the
// top level and inside nested structs.
func TestVisitorsDoNotShareDefaults(t *testing.T) {
	newSchema := func() *iceberg.Schema {
		return iceberg.NewSchema(0, iceberg.NestedField{
			ID: 1, Name: "outer", InitialDefault: map[string]any{},
			Type: iceberg.NewStructType(iceberg.NestedField{
				ID: 2, Name: "inner", Type: iceberg.NewStructType(), InitialDefault: map[string]any{},
			}),
		})
	}
	assertDefaultsIntact := func(t *testing.T, sc *iceberg.Schema) {
		t.Helper()
		for _, id := range []int{1, 2} {
			f, ok := sc.FindFieldByID(id)
			require.True(t, ok)
			assert.Equal(t, map[string]any{}, f.InitialDefault, "field %d", id)
		}
	}

	t.Run("Visit", func(t *testing.T) {
		sc := newSchema()
		_, err := iceberg.Visit[struct{}](sc, writingVisitor{})
		require.NoError(t, err)
		assertDefaultsIntact(t, sc)
	})
	t.Run("PreOrderVisit", func(t *testing.T) {
		sc := newSchema()
		_, err := iceberg.PreOrderVisit[struct{}](sc, writingPreOrderVisitor{})
		require.NoError(t, err)
		assertDefaultsIntact(t, sc)
	})
	t.Run("VisitSchemaWithPartner", func(t *testing.T) {
		sc := newSchema()
		_, err := iceberg.VisitSchemaWithPartner[struct{}, struct{}](sc, struct{}{}, writingPartnerVisitor{}, noPartners{})
		require.NoError(t, err)
		assertDefaultsIntact(t, sc)
	})
}

// A pointer to a composite type still implements iceberg.Type, so it can be
// passed where a type is expected. Constructors store the value it points to,
// so the schema's lookups keep working.
func TestConstructorsStorePointedToCompositeTypes(t *testing.T) {
	structOf := func(id int) iceberg.StructType {
		return iceberg.NewStructType(iceberg.NestedField{ID: id, Name: "x", Type: iceberg.PrimitiveTypes.Int32})
	}
	topStruct, mapValue, listElem := structOf(2), structOf(8), structOf(12)
	list := iceberg.NewListType(4, iceberg.PrimitiveTypes.Int32, true)
	m := iceberg.NewMapType(6, iceberg.PrimitiveTypes.String, 7, &mapValue, false)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "s", Type: &topStruct}, // NewSchema
		iceberg.NestedField{ID: 3, Name: "l", Type: &list},      // NewSchema
		iceberg.NestedField{ID: 5, Name: "m", Type: &m},         // NewSchema, and NewMapType for the value
		iceberg.NestedField{ID: 9, Name: "nested", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 10, Name: "ls", Type: iceberg.NewListType(11, &listElem, false)}, // NewListType
		)},
	)

	for _, id := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12} {
		_, ok := sc.FindFieldByID(id)
		assert.True(t, ok, "FindFieldByID(%d)", id)
	}
	_, err := iceberg.IndexByID(sc)
	require.NoError(t, err)

	_, isValue := sc.Field(0).Type.(iceberg.StructType)
	assert.True(t, isValue)
	_, isValue = sc.Field(2).Type.(iceberg.MapType).ValueType().(iceberg.StructType)
	assert.True(t, isValue)

	// NewStructType normalizes its own fields.
	st := iceberg.NewStructType(iceberg.NestedField{ID: 1, Name: "s", Type: &topStruct})
	_, isValue = st.Field(0).Type.(iceberg.StructType)
	assert.True(t, isValue)

	assert.True(t, iceberg.NewStructType(
		iceberg.NestedField{ID: 1, Name: "l", Type: nilPointer[iceberg.ListType]()},
	).Field(0).Type.Equals(iceberg.ListType{}), "a nil pointer becomes the zero value")
}

// nilPointer returns a typed nil pointer without naming the pointer type,
// which TestNoPointerCompositeTypeChecks rejects.
func nilPointer[T any]() *T { return nil }

// json.Unmarshal into a type read from the schema, directly or through an
// iceberg.Type interface value, does not change the schema.
func TestUnmarshalIntoReadTypeDoesNotChangeSchema(t *testing.T) {
	sc := nestedSchema()
	want := sc.String()
	_, _ = sc.FindFieldByID(4)

	f, _ := sc.FindFieldByID(3)
	newList := []byte(`{"type":"list","element-id":7,"element":"long","element-required":true}`)
	err := json.Unmarshal(newList, &f.Type) // interface holds a value: json cannot write through it
	assert.Error(t, err)
	lt := sc.Field(1).Type.(iceberg.ListType)
	require.NoError(t, json.Unmarshal(newList, &lt))
	assert.Equal(t, 7, lt.ElementID(), "the caller's copy is replaced")

	st := sc.AsStruct()
	require.NoError(t, json.Unmarshal([]byte(`{"type":"struct","fields":[]}`), &st))

	assertIntact(t, sc, want)
	_, has7 := sc.FindFieldByID(7)
	assert.True(t, has7, "7 is the map value id, unchanged")
}

// NewSchema(fields...) does not alias the caller's slice.
func TestNewSchemaCopiesFields(t *testing.T) {
	fields := []iceberg.NestedField{{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32}}
	sc := iceberg.NewSchema(0, fields...)
	_, _ = sc.FindFieldByName("a")
	fields[0].Name = "b"
	assert.Equal(t, "a", sc.Field(0).Name)
}

// Every read path hands out copies of container defaults, including bytes
// nested inside them, so changing a default read from a schema never reaches
// the schema.
func TestReadsAreDetached(t *testing.T) {
	deepDefault := func() map[string]any { return map[string]any{"nested": []any{[]byte{3, 4}}} }
	newSchema := func() *iceberg.Schema {
		return iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "person", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, WriteDefault: deepDefault()},
			)},
			iceberg.NestedField{ID: 3, Name: "payload", Type: iceberg.PrimitiveTypes.Binary, WriteDefault: deepDefault()},
		)
	}
	inner := func(sc *iceberg.Schema) iceberg.StructType { return sc.Field(0).Type.(iceberg.StructType) }
	collect := func(seq iter.Seq2[int, iceberg.NestedField]) []iceberg.NestedField {
		var out []iceberg.NestedField
		for _, f := range seq {
			out = append(out, f)
		}

		return out
	}
	mustFind := func(f iceberg.NestedField, ok bool) iceberg.NestedField {
		require.True(t, ok)

		return f
	}

	readers := []struct {
		name string
		read func(sc *iceberg.Schema) []iceberg.NestedField
	}{
		{"Schema.Field", func(sc *iceberg.Schema) []iceberg.NestedField { return []iceberg.NestedField{sc.Field(1)} }},
		{"Schema.Fields", func(sc *iceberg.Schema) []iceberg.NestedField { return sc.Fields() }},
		{"Schema.All", func(sc *iceberg.Schema) []iceberg.NestedField { return collect(sc.All()) }},
		{"FindFieldByID", func(sc *iceberg.Schema) []iceberg.NestedField {
			return []iceberg.NestedField{mustFind(sc.FindFieldByID(2)), mustFind(sc.FindFieldByID(3))}
		}},
		{"FindFieldByName", func(sc *iceberg.Schema) []iceberg.NestedField {
			return []iceberg.NestedField{mustFind(sc.FindFieldByName("person.name")), mustFind(sc.FindFieldByName("payload"))}
		}},
		{"FindFieldByNameCaseInsensitive", func(sc *iceberg.Schema) []iceberg.NestedField {
			return []iceberg.NestedField{
				mustFind(sc.FindFieldByNameCaseInsensitive("PERSON.NAME")),
				mustFind(sc.FindFieldByNameCaseInsensitive("PAYLOAD")),
			}
		}},
		{"FlatFields", func(sc *iceberg.Schema) []iceberg.NestedField {
			fields, err := sc.FlatFields()
			require.NoError(t, err)

			return slices.Collect(fields)
		}},
		{"IndexByID", func(sc *iceberg.Schema) []iceberg.NestedField {
			idx, err := iceberg.IndexByID(sc)
			require.NoError(t, err)

			return []iceberg.NestedField{idx[2], idx[3]}
		}},
		{"FindTypeByID", func(sc *iceberg.Schema) []iceberg.NestedField {
			typ, ok := sc.FindTypeByID(1)
			require.True(t, ok)

			return typ.(iceberg.StructType).Fields()
		}},
		{"AsStruct", func(sc *iceberg.Schema) []iceberg.NestedField { return sc.AsStruct().Fields() }},
		{"StructType.Field", func(sc *iceberg.Schema) []iceberg.NestedField {
			return []iceberg.NestedField{inner(sc).Field(0)}
		}},
		{"StructType.Fields", func(sc *iceberg.Schema) []iceberg.NestedField { return inner(sc).Fields() }},
		{"StructType.All", func(sc *iceberg.Schema) []iceberg.NestedField { return collect(inner(sc).All()) }},
	}

	for _, r := range readers {
		t.Run(r.name, func(t *testing.T) {
			sc := newSchema()
			_, _ = sc.FindFieldByID(2) // build the ID index first, so it is checked too
			tampered := 0
			for _, f := range r.read(sc) {
				if m, ok := f.WriteDefault.(map[string]any); ok {
					m["nested"].([]any)[0].([]byte)[0] = 9
					m["added"] = true
					tampered++
				}
			}
			require.Positive(t, tampered, "the reader returned no field with a default")

			// The schema's own fields and its ID index both keep the original.
			assert.Equal(t, deepDefault(), inner(sc).Field(0).WriteDefault)
			assert.Equal(t, deepDefault(), sc.Field(1).WriteDefault)
			for _, id := range []int{2, 3} {
				f := mustFind(sc.FindFieldByID(id))
				assert.Equal(t, deepDefault(), f.WriteDefault, "FindFieldByID(%d)", id)
			}
		})
	}
}

// A pointer to a composite type equals the value it points to, whichever
// side of Equals it is on.
func TestCompositeEqualsIsSymmetricWithPointers(t *testing.T) {
	newStruct := func() iceberg.StructType {
		return iceberg.NewStructType(iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int32})
	}
	newList := func() iceberg.ListType { return iceberg.NewListType(1, iceberg.PrimitiveTypes.Int32, true) }
	newMap := func() iceberg.MapType {
		return iceberg.NewMapType(1, iceberg.PrimitiveTypes.String, 2, iceberg.PrimitiveTypes.Int32, false)
	}
	st, st2 := newStruct(), newStruct()
	l, l2 := newList(), newList()
	m, m2 := newMap(), newMap()
	otherList := iceberg.NewListType(1, iceberg.PrimitiveTypes.Int64, true)

	cases := []struct {
		name     string
		val, ptr iceberg.Type
		want     bool
	}{
		{"struct", st, &st2, true},
		{"list", l, &l2, true},
		{"map", m, &m2, true},
		{"different list", l, &otherList, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, c.val.Equals(c.ptr), "value.Equals(pointer)")
			assert.Equal(t, c.want, c.ptr.Equals(c.val), "pointer.Equals(value)")

			byValue := iceberg.NestedField{ID: 10, Name: "f", Type: c.val}
			byPointer := iceberg.NestedField{ID: 10, Name: "f", Type: c.ptr}
			assert.Equal(t, c.want, byValue.Equals(byPointer), "NestedField value.Equals(pointer)")
			assert.Equal(t, c.want, byPointer.Equals(byValue), "NestedField pointer.Equals(value)")
		})
	}

	// A nil pointer equals the zero value. Calling Equals on a nil pointer
	// panics in the method wrapper Go generates, before any code here runs.
	assert.True(t, iceberg.StructType{}.Equals(nilPointer[iceberg.StructType]()))
	assert.True(t, iceberg.ListType{}.Equals(nilPointer[iceberg.ListType]()))
	assert.True(t, iceberg.MapType{}.Equals(nilPointer[iceberg.MapType]()))
}

// The zero StructType is a valid empty struct. Zero ListType and MapType
// values are not valid types, but comparing them must not panic. == keeps
// identity semantics.
func TestZeroValuesAndEquality(t *testing.T) {
	var st iceberg.StructType
	assert.Equal(t, 0, st.NumFields())
	assert.Equal(t, "struct<>", st.String())
	assert.True(t, st.Equals(iceberg.NewStructType()))
	var lt iceberg.ListType
	assert.Equal(t, 0, lt.ElementID())

	list := iceberg.NewListType(0, iceberg.PrimitiveTypes.Int32, false)
	assert.True(t, lt.Equals(iceberg.ListType{}))
	assert.False(t, lt.Equals(list))
	assert.False(t, list.Equals(lt))

	var mt iceberg.MapType
	m0 := iceberg.NewMapType(0, iceberg.PrimitiveTypes.String, 0, iceberg.PrimitiveTypes.Int32, false)
	assert.True(t, mt.Equals(iceberg.MapType{}))
	assert.False(t, mt.Equals(m0))
	assert.False(t, m0.Equals(mt))

	a := iceberg.NewListType(1, iceberg.PrimitiveTypes.Int32, true)
	b := iceberg.NewListType(1, iceberg.PrimitiveTypes.Int32, true)
	var ta, tb, ta2 iceberg.Type = a, b, a
	assert.True(t, ta == ta2, "copies of one value are ==")
	assert.False(t, ta == tb, "separately built types are not ==, as with pointers")
	assert.True(t, ta.Equals(tb))
	m := map[iceberg.Type]int{ta: 1, iceberg.NewStructType(): 2} // comparable: no runtime panic
	assert.Len(t, m, 2)
}

// Public reads do not allocate (scalar defaults).
func TestPublicReadsDoNotAllocate(t *testing.T) {
	sc := nestedSchema()
	_, _ = sc.FindFieldByID(2)
	inner := sc.Field(0).Type.(iceberg.StructType)
	var sink int
	allocs := testing.AllocsPerRun(100, func() {
		f, _ := sc.FindFieldByID(2)
		sink += f.ID
		sink += sc.Field(1).ID
		sink += inner.Field(0).ID
		for _, f := range sc.All() {
			sink += f.ID
		}
		for _, f := range inner.All() {
			sink += f.ID
		}
		var typ iceberg.Type = inner
		if st, ok := typ.(iceberg.StructType); ok {
			sink += st.NumFields()
		}
	})
	assert.Zero(t, allocs)
	_ = sink
}
