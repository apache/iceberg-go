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
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each scenario from #2062, re-run against value-typed composites. On main
// every one of these changes the schema; here none can.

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

// S2: overwriting a type kept after passing it to NewSchema.
func TestS2OverwriteKeptValue(t *testing.T) {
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

// S3 and S6: a visitor writing through what it is handed.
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

func TestS3S6Visitor(t *testing.T) {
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

// S4: json.Unmarshal into a type read from the schema, directly and through
// an iceberg.Type interface value.
func TestS4UnmarshalIntoReadType(t *testing.T) {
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

// S5: NewSchema(fields...) no longer aliases the caller's slice.
func TestS5NewSchemaCopiesFields(t *testing.T) {
	fields := []iceberg.NestedField{{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32}}
	sc := iceberg.NewSchema(0, fields...)
	_, _ = sc.FindFieldByName("a")
	fields[0].Name = "b"
	assert.Equal(t, "a", sc.Field(0).Name)
}

// Reads hand out values: changing them never reaches the schema, and
// container defaults are copied.
func TestReadsAreDetached(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32, WriteDefault: map[string]any{"k": 1}},
		)},
	)
	want := sc.String()

	fs := sc.Fields()
	fs[0].Name = "changed"
	f := sc.Field(0)
	f.Name = "changed" //nolint:govet // unusedwrite: checking the write doesn't reach sc.
	for _, f := range sc.All() {
		f.Name = "changed" //nolint:govet // unusedwrite: checking the write doesn't reach sc.
	}
	inner := sc.Field(0).Type.(iceberg.StructType)
	x := inner.Field(0)
	x.WriteDefault.(map[string]any)["k"] = 2
	for _, f := range inner.All() {
		f.WriteDefault.(map[string]any)["k"] = 3
	}
	byID, _ := sc.FindFieldByID(2)
	byID.WriteDefault.(map[string]any)["k"] = 4

	assert.Equal(t, want, sc.String())
	got, _ := sc.FindFieldByID(2)
	assert.Equal(t, map[string]any{"k": 1}, got.WriteDefault)
}

// Zero values are valid empty types, and == keeps identity semantics.
func TestZeroValuesAndEquality(t *testing.T) {
	var st iceberg.StructType
	assert.Equal(t, 0, st.NumFields())
	assert.Equal(t, "struct<>", st.String())
	assert.True(t, st.Equals(iceberg.NewStructType()))
	var lt iceberg.ListType
	assert.Equal(t, 0, lt.ElementID())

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
