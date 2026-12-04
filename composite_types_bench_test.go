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
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
)

// wideNested is 50 top-level structs of 3 children: 200 fields.
func wideNested() []iceberg.NestedField {
	fields := make([]iceberg.NestedField, 50)
	for i := range fields {
		base := 1000 + i*10
		fields[i] = iceberg.NestedField{ID: i + 1, Name: fmt.Sprintf("s%d", i), Type: iceberg.NewStructType(
			iceberg.NestedField{ID: base + 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64},
			iceberg.NestedField{ID: base + 2, Name: "b", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: base + 3, Name: "c", Type: iceberg.NewListType(base+4, iceberg.PrimitiveTypes.Int32, true)},
		)}
	}

	return fields
}

var sink int

func BenchmarkSchemaFields(b *testing.B) {
	sc := iceberg.NewSchema(0, wideNested()...)
	for b.Loop() {
		sink += len(sc.Fields())
	}
}

func BenchmarkSchemaFieldLoop(b *testing.B) {
	sc := iceberg.NewSchema(0, wideNested()...)
	for b.Loop() {
		for i := range sc.NumFields() {
			sink += sc.Field(i).ID
		}
	}
}

func BenchmarkSchemaFindFieldByIDNested(b *testing.B) {
	sc := iceberg.NewSchema(0, wideNested()...)
	_, _ = sc.FindFieldByID(1)
	for b.Loop() {
		f, _ := sc.FindFieldByID(25) // a struct with nested children
		sink += f.ID
	}
}

func BenchmarkSchemaAsStruct(b *testing.B) {
	sc := iceberg.NewSchema(0, wideNested()...)
	for b.Loop() {
		st := sc.AsStruct()
		sink += st.NumFields()
	}
}

func BenchmarkNewSchema(b *testing.B) {
	fields := wideNested()
	for b.Loop() {
		sink += iceberg.NewSchema(0, fields...).NumFields()
	}
}

func BenchmarkSchemaUnmarshalJSON(b *testing.B) {
	data, err := json.Marshal(iceberg.NewSchema(0, wideNested()...))
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		var sc iceberg.Schema
		if err := json.Unmarshal(data, &sc); err != nil {
			b.Fatal(err)
		}
		sink += sc.NumFields()
	}
}

func BenchmarkIndexByID(b *testing.B) {
	sc := iceberg.NewSchema(0, wideNested()...)
	for b.Loop() {
		idx, _ := iceberg.IndexByID(sc)
		sink += len(idx)
	}
}
