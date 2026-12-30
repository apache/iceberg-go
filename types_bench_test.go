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

func BenchmarkNestedSchemaUnmarshalJSON(b *testing.B) {
	id := 1
	nextID := func() int {
		v := id
		id++
		return v
	}
	var makeLevel func(depth int) iceberg.Type
	makeLevel = func(depth int) iceberg.Type {
		if depth == 0 {
			return iceberg.PrimitiveTypes.String
		}
		fields := make([]iceberg.NestedField, 4)
		for i := range fields {
			fields[i] = iceberg.NestedField{
				ID:   nextID(),
				Name: fmt.Sprintf("f_%d_%d", depth, i),
				Type: makeLevel(depth - 1),
			}
		}
		return iceberg.NewStructType(fields...)
	}

	top := make([]iceberg.NestedField, 5)
	for i := range top {
		top[i] = iceberg.NestedField{
			ID:   nextID(),
			Name: fmt.Sprintf("root_%d", i),
			Type: iceberg.NewListType(nextID(), makeLevel(3), false),
		}
	}
	raw, err := json.Marshal(iceberg.NewSchema(0, top...))
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var s iceberg.Schema
		if err := json.Unmarshal(raw, &s); err != nil {
			b.Fatal(err)
		}
	}
}
