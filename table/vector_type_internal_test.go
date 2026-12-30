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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func vectorTypeForTest(t *testing.T) iceberg.VectorType {
	t.Helper()

	typ, err := iceberg.VectorTypeOf(iceberg.VectorElementFloat32, 4)
	require.NoError(t, err)

	return typ
}

// vectorTypeFormsForTest returns the vector type as a value and as a pointer.
// Both implement iceberg.Type, and a schema keeps whichever it was given.
func vectorTypeFormsForTest(t *testing.T) []iceberg.Type {
	t.Helper()

	typ := vectorTypeForTest(t)

	return []iceberg.Type{typ, &typ}
}

func TestVectorSchemaRequiresFormatVersion4(t *testing.T) {
	for _, typ := range vectorTypeFormsForTest(t) {
		sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "emb", Type: typ})

		for _, version := range []int{1, 2, 3} {
			err := checkSchemaCompatibility(sc, version)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema, "%T v%d", typ, version)
			require.ErrorContains(t, err, "vector(float32, 4) is not supported until v4", "%T v%d", typ, version)
		}

		require.NoError(t, checkSchemaCompatibility(sc, 4), "%T", typ)
	}
}

func TestVectorSchemaRequiresFormatVersion4WhenNested(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "arr", Type: iceberg.NewListType(2, vectorTypeForTest(t), false)},
	)

	err := checkSchemaCompatibility(sc, 3)
	require.ErrorContains(t, err, "invalid type for arr.element: vector(float32, 4) is not supported until v4")
}

func TestVectorDefaultsMustBeNull(t *testing.T) {
	def := "x"

	for _, typ := range vectorTypeFormsForTest(t) {
		t.Run(fmt.Sprintf("initial-default %T", typ), func(t *testing.T) {
			sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "emb", Type: typ, InitialDefault: &def})
			err := checkSchemaCompatibility(sc, 4)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, "vector(float32, 4) type field 'emb' (id: 1) must have null initial-default")
		})

		t.Run(fmt.Sprintf("write-default %T", typ), func(t *testing.T) {
			sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "emb", Type: typ, WriteDefault: &def})
			err := checkSchemaCompatibility(sc, 4)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, "vector(float32, 4) type field 'emb' (id: 1) must have null write-default")
		})
	}
}

func TestVectorNonNullDefaultRefusedInsideStruct(t *testing.T) {
	def := "x"
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.NewStructType(
		iceberg.NestedField{ID: 2, Name: "emb", Type: vectorTypeForTest(t), InitialDefault: &def},
	)})

	err := checkSchemaCompatibility(sc, 4)
	require.Error(t, err)
	require.ErrorContains(t, err, "vector(float32, 4)")
}

func TestVectorSchemaToArrowRefusedByName(t *testing.T) {
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "emb", Type: vectorTypeForTest(t)})

	_, err := SchemaToArrowSchema(sc, nil, true, false)
	require.ErrorIs(t, err, iceberg.ErrNotImplemented)
	require.ErrorContains(t, err, "vector(float32, 4)")
}

func TestVectorColumnNotSketchable(t *testing.T) {
	assert.False(t, ndvSketchable(vectorTypeForTest(t)))
}

func TestVectorAddColumnRefusesDefault(t *testing.T) {
	for _, typ := range vectorTypeFormsForTest(t) {
		u := &UpdateSchema{}
		err := u.addColumn([]string{"emb"}, typ, "", false, iceberg.NewLiteral("x"))
		require.ErrorContains(t, err, "default values are not supported for vector(float32, 4)", "%T", typ)
	}
}
