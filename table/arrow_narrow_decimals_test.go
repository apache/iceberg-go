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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSchemaToArrowSchemaUseNarrowDecimals(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "d7", Type: iceberg.MustDecimalTypeOf(7, 4)},
		iceberg.NestedField{ID: 2, Name: "d9", Type: iceberg.MustDecimalTypeOf(9, 2)},
		iceberg.NestedField{ID: 3, Name: "d10", Type: iceberg.MustDecimalTypeOf(10, 2)},
		iceberg.NestedField{ID: 4, Name: "d15", Type: iceberg.MustDecimalTypeOf(15, 4)},
		iceberg.NestedField{ID: 5, Name: "d18", Type: iceberg.MustDecimalTypeOf(18, 6)},
		iceberg.NestedField{ID: 6, Name: "d19", Type: iceberg.MustDecimalTypeOf(19, 4)},
	)

	// Default keeps Decimal128 for all precisions.
	defaultSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(t, err)
	for i := range defaultSchema.NumFields() {
		assert.Equal(t, arrow.DECIMAL128, defaultSchema.Field(i).Type.ID(), "default field %s", defaultSchema.Field(i).Name)
	}

	// Opt-in narrows <=9 to Decimal32 and 10..18 to Decimal64.
	narrowSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{
		IncludeFieldIDs:   true,
		UseNarrowDecimals: true,
	})
	require.NoError(t, err)
	want := []arrow.DataType{
		&arrow.Decimal32Type{Precision: 7, Scale: 4},
		&arrow.Decimal32Type{Precision: 9, Scale: 2},
		&arrow.Decimal64Type{Precision: 10, Scale: 2},
		&arrow.Decimal64Type{Precision: 15, Scale: 4},
		&arrow.Decimal64Type{Precision: 18, Scale: 6},
		&arrow.Decimal128Type{Precision: 19, Scale: 4},
	}
	for i, w := range want {
		assert.Equal(t, w, narrowSchema.Field(i).Type, "narrow field %s", narrowSchema.Field(i).Name)
	}

	// TypeToArrowTypeWithOptions matches.
	typ, err := TypeToArrowTypeWithOptions(iceberg.MustDecimalTypeOf(7, 4), ArrowSchemaOptions{UseNarrowDecimals: true})
	require.NoError(t, err)
	assert.Equal(t, &arrow.Decimal32Type{Precision: 7, Scale: 4}, typ)
}

func TestNarrowDecimalComparatorAndPartitionEquality(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	b32 := array.NewDecimal32Builder(mem, &arrow.Decimal32Type{Precision: 7, Scale: 4})
	b32.AppendValues([]decimal.Decimal32{-10, 42, 42}, nil)
	a32 := b32.NewArray()
	b32.Release()
	defer a32.Release()

	cmp32, err := newValueComparator(a32.DataType())
	require.NoError(t, err)
	assert.Less(t, cmp32.compare(a32, 0, a32, 1), 0)
	assert.Equal(t, 0, cmp32.compare(a32, 1, a32, 2))
	assert.False(t, sameAdjacentPartitionSource(a32, 1))
	assert.True(t, sameAdjacentPartitionSource(a32, 2))

	b64 := array.NewDecimal64Builder(mem, &arrow.Decimal64Type{Precision: 15, Scale: 4})
	b64.AppendValues([]decimal.Decimal64{-100_000_000_000, 123_456_789_012, 123_456_789_012}, nil)
	a64 := b64.NewArray()
	b64.Release()
	defer a64.Release()

	cmp64, err := newValueComparator(a64.DataType())
	require.NoError(t, err)
	assert.Less(t, cmp64.compare(a64, 0, a64, 1), 0)
	assert.Equal(t, 0, cmp64.compare(a64, 1, a64, 2))
	assert.False(t, sameAdjacentPartitionSource(a64, 1))
	assert.True(t, sameAdjacentPartitionSource(a64, 2))
}
