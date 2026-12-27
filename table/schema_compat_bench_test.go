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

package table

import (
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

func buildDeepNestedSchema(groups, fieldsPerGroup int) *iceberg.Schema {
	id := 1
	nextID := func() int {
		v := id
		id++
		return v
	}
	top := make([]iceberg.NestedField, 0, groups)
	for g := range groups {
		children := make([]iceberg.NestedField, 0, fieldsPerGroup)
		for f := range fieldsPerGroup {
			children = append(children, iceberg.NestedField{
				ID:   nextID(),
				Name: fmt.Sprintf("f_%d_%d", g, f),
				Type: iceberg.PrimitiveTypes.String,
			})
		}
		top = append(top, iceberg.NestedField{
			ID:   nextID(),
			Name: fmt.Sprintf("group_%d", g),
			Type: iceberg.NewStructType(children...),
		})
	}
	return iceberg.NewSchema(0, top...)
}

func TestCheckSchemaCompatMismatchReportsDiff(t *testing.T) {
	requested := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)
	provided := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)

	err := checkSchemaCompat(requested, provided)
	require.Error(t, err)
	require.Contains(t, err.Error(), "mismatch in fields:")
	require.Contains(t, err.Error(), "❌")
	require.Contains(t, err.Error(), "1: id: required long")
}

func BenchmarkCheckSchemaCompatNested(b *testing.B) {
	sc := buildDeepNestedSchema(20, 20)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := checkSchemaCompat(sc, sc); err != nil {
			b.Fatal(err)
		}
	}
}
