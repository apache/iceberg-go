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
	"context"
	"encoding/json"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var originalSchema = iceberg.NewSchema(1,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
	iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
	iceberg.NestedField{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
	iceberg.NestedField{ID: 4, Name: "address", Type: iceberg.NewStructType(
		iceberg.NestedField{ID: 5, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
		iceberg.NestedField{ID: 6, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
	), Required: false, Doc: ""},
	iceberg.NestedField{ID: 7, Name: "tags", Type: iceberg.NewListType(8, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
	iceberg.NestedField{ID: 9, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
)

var testMetadata, _ = NewMetadata(originalSchema, nil, UnsortedSortOrder, "", nil)

func TestNewUpdateSchemaWithNilTransactionReturnsError(t *testing.T) {
	err := NewUpdateSchema(nil, true, false).Commit()
	require.ErrorIs(t, err, ErrInvalidMetadata)
	assert.ErrorContains(t, err, "transaction is nil")
}

func TestUpdateSchemaStaleLastColumnIDAssignsFreshID(t *testing.T) {
	// Field "z" has ID 3, but the stale counter says 2. The new column
	// must get an ID above every existing one (4), not reuse ID 3.
	data := strings.Replace(ExampleTableMetadataV2,
		`"last-column-id": 3`, `"last-column-id": 2`, 1)
	meta, err := ParseMetadataString(data)
	require.NoError(t, err)
	require.Equal(t, 2, meta.LastColumnID())

	tbl := New([]string{"id"}, meta, "", nil, nil)
	txn := tbl.NewTransaction()

	newSchema, err := txn.UpdateSchema(true, false).
		AddColumn([]string{"w"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
		Apply()
	require.NoError(t, err)

	w, ok := newSchema.FindFieldByName("w")
	require.True(t, ok)
	assert.Equal(t, 4, w.ID)
}

func TestUpdateSchemaAssignsIDAboveHistoricalSchemas(t *testing.T) {
	// Field "old" (ID 5) exists only in the older schema 0, as if it was
	// dropped, and last-column-id is still 3. The new column must not reuse
	// the dropped column's ID.
	data := strings.Replace(ExampleTableMetadataV2,
		`"schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]`,
		`"schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}, {"id": 5, "name": "old", "required": false, "type": "long"}]`,
		1)
	require.NotEqual(t, ExampleTableMetadataV2, data)
	meta, err := ParseMetadataString(data)
	require.NoError(t, err)
	require.Equal(t, 3, meta.LastColumnID())

	tbl := New([]string{"id"}, meta, "", nil, nil)
	txn := tbl.NewTransaction()

	newSchema, err := txn.UpdateSchema(true, false).
		AddColumn([]string{"w"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
		Apply()
	require.NoError(t, err)

	w, ok := newSchema.FindFieldByName("w")
	require.True(t, ok)
	assert.Equal(t, 6, w.ID)

	// Even a rename should fix the stored counter (3 -> 5).
	require.NoError(t, txn.UpdateSchema(true, false).
		RenameColumn([]string{"y"}, "y2").
		Commit())
	written, err := txn.txnMeta()
	require.NoError(t, err)
	assert.Equal(t, 5, written.LastColumnID())
}

func TestAddColumn(t *testing.T) {
	t.Run("test update schema with add primitive type on top level", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("male")).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
			{ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 7, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 8, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			), Required: false, Doc: ""},
			{ID: 5, Name: "tags", Type: iceberg.NewListType(9, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 6, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{
				ID:             12,
				Name:           "gender",
				Type:           iceberg.PrimitiveTypes.String,
				Required:       false,
				Doc:            "",
				InitialDefault: "male",
				WriteDefault:   "male",
			},
		}, newSchema.Fields())
	})

	t.Run("test update schema with add list of primitive type on top level", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).AddColumn([]string{"files"}, iceberg.NewListType(0, iceberg.PrimitiveTypes.String, false), "", false, nil).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
			{ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 7, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 8, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			), Required: false, Doc: ""},
			{ID: 5, Name: "tags", Type: iceberg.NewListType(9, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 6, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 12, Name: "files", Type: iceberg.NewListType(13, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
		}, newSchema.Fields())
	})

	t.Run("test update schema with add map of primitive type on top level", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).AddColumn([]string{"files"}, iceberg.NewMapType(0, iceberg.PrimitiveTypes.String, 0, iceberg.PrimitiveTypes.String, false), "", false, nil).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
			{ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 7, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 8, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			), Required: false, Doc: ""},
			{ID: 5, Name: "tags", Type: iceberg.NewListType(9, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 6, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 12, Name: "files", Type: iceberg.NewMapType(13, iceberg.PrimitiveTypes.String, 14, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
		}, newSchema.Fields())
	})

	t.Run("test update schema with add struct type on top level", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).AddColumn([]string{"files"}, iceberg.NewStructType(
			iceberg.NestedField{ID: 7, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			iceberg.NestedField{ID: 8, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
		), "", false, nil).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
			{ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 7, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 8, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			), Required: false, Doc: ""},
			{ID: 5, Name: "tags", Type: iceberg.NewListType(9, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 6, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 12, Name: "files", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 13, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 14, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			), Required: false, Doc: ""},
		}, newSchema.Fields())
	})

	t.Run("test update schema with add primitive in struct", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).AddColumn([]string{"address", "code"}, iceberg.PrimitiveTypes.String, "", false, nil).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
			{ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 7, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 8, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 12, Name: "code", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			), Required: false, Doc: ""},
			{ID: 5, Name: "tags", Type: iceberg.NewListType(9, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 6, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
		}, newSchema.Fields())
	})

	t.Run("test update schema with add struct in struct", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).AddColumn([]string{"address", "code"}, iceberg.NewStructType(
			iceberg.NestedField{ID: 7, Name: "code-1", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			iceberg.NestedField{ID: 8, Name: "code-2", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
		), "", false, nil).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
			{ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 7, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 8, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 12, Name: "code", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 13, Name: "code-1", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
					iceberg.NestedField{ID: 14, Name: "code-2", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				), Required: false, Doc: ""},
			)},
			{ID: 5, Name: "tags", Type: iceberg.NewListType(9, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 6, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
		}, newSchema.Fields())
	})

	t.Run("test update schema with multiple adds", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).AddColumn([]string{"address", "code"}, iceberg.NewStructType(
			iceberg.NestedField{ID: 7, Name: "code-1", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			iceberg.NestedField{ID: 8, Name: "code-2", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
		), "", false, nil).AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).AddColumn([]string{"files"}, iceberg.NewListType(0, iceberg.PrimitiveTypes.String, false), "", false, nil).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
			{ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 7, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 8, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 12, Name: "code", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 13, Name: "code-1", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
					iceberg.NestedField{ID: 14, Name: "code-2", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				), Required: false, Doc: ""},
			), Required: false, Doc: ""},
			{ID: 5, Name: "tags", Type: iceberg.NewListType(9, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 6, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 15, Name: "gender", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			{ID: 16, Name: "files", Type: iceberg.NewListType(17, iceberg.PrimitiveTypes.String, false)},
		}, newSchema.Fields())
	})

	t.Run("test update schema with add geometry and geography columns", func(t *testing.T) {
		metaV3, err := NewMetadata(originalSchema, nil, UnsortedSortOrder, "", iceberg.Properties{
			PropertyFormatVersion: "3",
		})
		assert.NoError(t, err)

		table := New([]string{"id"}, metaV3, "", nil, nil)
		txn := table.NewTransaction()

		geog, err := iceberg.GeographyTypeOf("srid:4269", "karney")
		assert.NoError(t, err)

		upd := NewUpdateSchema(txn, true, true).
			AddColumn([]string{"geom"}, iceberg.GeometryType{}, "", false, nil).
			AddColumn([]string{"geog"}, geog, "", false, nil)
		err = upd.Commit()
		assert.NoError(t, err)

		newSchema := txn.meta.CurrentSchema()
		assert.NotNil(t, newSchema)

		geomField, ok := newSchema.FindFieldByName("geom")
		assert.True(t, ok)
		assert.Equal(t, 12, geomField.ID)
		assert.Equal(t, iceberg.GeometryType{}, geomField.Type)

		geogField, ok := newSchema.FindFieldByName("geog")
		assert.True(t, ok)
		assert.Equal(t, 13, geogField.ID)
		assert.True(t, geogField.Type.Equals(geog))
	})

	t.Run("test update schema with add geometry and geography columns errors in v2", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		geog, err := iceberg.GeographyTypeOf("srid:4269", "karney")
		assert.NoError(t, err)

		upd := NewUpdateSchema(txn, true, true).
			AddColumn([]string{"geom"}, iceberg.GeometryType{}, "", false, nil).
			AddColumn([]string{"geog"}, geog, "", false, nil)
		err = upd.Commit()
		assert.Error(t, err)
		assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		assert.Contains(t, err.Error(), "is not supported until v3")
	})
}

func TestUpdateColumnAddedInSameUpdate(t *testing.T) {
	newUpdate := func(caseSensitive, allowIncompatibleChanges bool) *UpdateSchema {
		tbl := New([]string{"id"}, testMetadata, "", nil, nil)

		return NewUpdateSchema(tbl.NewTransaction(), caseSensitive, allowIncompatibleChanges)
	}
	doc := func(d string) ColumnUpdate {
		return ColumnUpdate{Doc: iceberg.Optional[string]{Valid: true, Val: d}}
	}
	toLong := ColumnUpdate{FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int64}}
	required := ColumnUpdate{Required: iceberg.Optional[bool]{Valid: true, Val: true}}

	t.Run("doc", func(t *testing.T) {
		sc, err := newUpdate(true, false).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"gender"}, doc("hello")).
			Apply()
		require.NoError(t, err)

		field, ok := sc.FindFieldByName("gender")
		require.True(t, ok)
		assert.Equal(t, iceberg.NestedField{ID: 12, Name: "gender", Type: iceberg.PrimitiveTypes.String, Doc: "hello"}, field)
	})

	t.Run("type", func(t *testing.T) {
		sc, err := newUpdate(true, false).
			AddColumn([]string{"value"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
			UpdateColumn([]string{"value"}, toLong).
			Apply()
		require.NoError(t, err)

		field, ok := sc.FindFieldByName("value")
		require.True(t, ok)
		assert.Equal(t, iceberg.NestedField{ID: 12, Name: "value", Type: iceberg.PrimitiveTypes.Int64}, field)
	})

	t.Run("two updates in a row", func(t *testing.T) {
		sc, err := newUpdate(true, false).
			AddColumn([]string{"value"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
			UpdateColumn([]string{"value"}, doc("a value")).
			UpdateColumn([]string{"value"}, toLong).
			Apply()
		require.NoError(t, err)

		field, ok := sc.FindFieldByName("value")
		require.True(t, ok)
		assert.Equal(t, iceberg.NestedField{ID: 12, Name: "value", Type: iceberg.PrimitiveTypes.Int64, Doc: "a value"}, field)
	})

	t.Run("nested column", func(t *testing.T) {
		sc, err := newUpdate(true, false).
			AddColumn([]string{"address", "street"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"address", "street"}, doc("a street")).
			Apply()
		require.NoError(t, err)

		field, ok := sc.FindFieldByName("address.street")
		require.True(t, ok)
		assert.Equal(t, iceberg.NestedField{ID: 12, Name: "street", Type: iceberg.PrimitiveTypes.String, Doc: "a street"}, field)
	})

	t.Run("case-insensitive name", func(t *testing.T) {
		sc, err := newUpdate(false, false).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"GENDER"}, doc("hello")).
			Apply()
		require.NoError(t, err)

		field, ok := sc.FindFieldByName("gender")
		require.True(t, ok)
		assert.Equal(t, "hello", field.Doc)
	})

	t.Run("case-insensitive name added in mixed case", func(t *testing.T) {
		sc, err := newUpdate(false, false).
			AddColumn([]string{"Gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"gender"}, doc("hello")).
			MoveFirst([]string{"GENDER"}).
			Apply()
		require.NoError(t, err)

		first := sc.Fields()[0]
		assert.Equal(t, "Gender", first.Name)
		assert.Equal(t, "hello", first.Doc)
	})

	t.Run("case-sensitive name must match", func(t *testing.T) {
		_, err := newUpdate(true, false).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"GENDER"}, doc("hello")).
			Apply()
		require.ErrorContains(t, err, "field not found: GENDER")
	})

	t.Run("rename is rejected", func(t *testing.T) {
		_, err := newUpdate(true, true).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			RenameColumn([]string{"gender"}, "sex").
			Apply()
		require.ErrorContains(t, err, "cannot rename a column added in the same update: gender")
	})

	t.Run("rename through UpdateColumn is rejected", func(t *testing.T) {
		_, err := newUpdate(true, true).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"gender"}, ColumnUpdate{
				Name: iceberg.Optional[string]{Valid: true, Val: "sex"},
				Doc:  iceberg.Optional[string]{Valid: true, Val: "hello"},
			}).
			Apply()
		require.ErrorContains(t, err, "cannot rename a column added in the same update: gender")
	})

	t.Run("rename of an existing column still works", func(t *testing.T) {
		sc, err := newUpdate(true, false).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			RenameColumn([]string{"age"}, "years").
			Apply()
		require.NoError(t, err)

		_, ok := sc.FindFieldByName("years")
		assert.True(t, ok)
		_, ok = sc.FindFieldByName("age")
		assert.False(t, ok)
	})

	t.Run("required with an initial default", func(t *testing.T) {
		sc, err := newUpdate(true, false).
			AddColumn([]string{"value"}, iceberg.PrimitiveTypes.Int32, "", false, iceberg.Int32Literal(1)).
			UpdateColumn([]string{"value"}, required).
			Apply()
		require.NoError(t, err)

		field, ok := sc.FindFieldByName("value")
		require.True(t, ok)
		assert.True(t, field.Required)
	})

	t.Run("required without an initial default is rejected", func(t *testing.T) {
		_, err := newUpdate(true, false).
			AddColumn([]string{"value"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
			UpdateColumn([]string{"value"}, required).
			Apply()
		require.ErrorContains(t, err, "cannot change column nullability from optional to required: value")
	})

	t.Run("required on an existing column is rejected", func(t *testing.T) {
		_, err := newUpdate(true, false).
			AddColumn([]string{"value"}, iceberg.PrimitiveTypes.Int32, "", false, iceberg.Int32Literal(1)).
			UpdateColumn([]string{"age"}, required).
			Apply()
		require.ErrorContains(t, err, "cannot change column nullability from optional to required: age")
	})

	t.Run("write default", func(t *testing.T) {
		md, err := NewMetadata(iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}),
			iceberg.UnpartitionedSpec, UnsortedSortOrder, "s3://bucket/table",
			iceberg.Properties{PropertyFormatVersion: "3"})
		require.NoError(t, err)
		txn := New([]string{"table"}, md, "", nil, nil).NewTransaction()

		sc, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"value"}, iceberg.PrimitiveTypes.Int32, "", false, iceberg.Int32Literal(1)).
			UpdateColumn([]string{"value"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.Int32Literal(7)},
			}).
			Apply()
		require.NoError(t, err)

		// As in Java, only the write default changes; the initial default stays.
		field, ok := sc.FindFieldByName("value")
		require.True(t, ok)
		assert.Equal(t, int32(1), field.InitialDefault)
		assert.Equal(t, int32(7), field.WriteDefault)
	})

	t.Run("name mapping", func(t *testing.T) {
		mappingAfter := func(t *testing.T, u *UpdateSchema) iceberg.NameMapping {
			t.Helper()
			updates, _, err := u.BuildUpdates()
			require.NoError(t, err)
			for _, upd := range updates {
				if props, ok := upd.(*setPropertiesUpdate); ok {
					var mapping iceberg.NameMapping
					require.NoError(t, json.Unmarshal([]byte(props.Updates[DefaultNameMappingKey]), &mapping))

					return mapping
				}
			}
			t.Fatal("no name mapping update")

			return nil
		}
		gender := func(mapping iceberg.NameMapping) *iceberg.MappedField {
			for i := range mapping {
				if mapping[i].FieldID != nil && *mapping[i].FieldID == 12 {
					return &mapping[i]
				}
			}

			return nil
		}
		withMapping := func() *UpdateSchema {
			tbl := New([]string{"id"}, testMetadata, "", nil, nil)

			return NewUpdateSchema(tbl.NewTransaction(), true, false,
				WithNameMapping(testMetadata.CurrentSchema().NameMapping()))
		}

		mapping := mappingAfter(t, withMapping().
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"gender"}, doc("hello")))
		field := gender(mapping)
		require.NotNil(t, field)
		assert.Equal(t, []string{"gender"}, field.Names)

		// A rejected rename fails the whole update, so no mapping is built.
		_, _, err := withMapping().
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			RenameColumn([]string{"gender"}, "sex").
			BuildUpdates()
		require.ErrorContains(t, err, "cannot rename a column added in the same update: gender")
	})

	t.Run("required on an existing column with an initial default is rejected", func(t *testing.T) {
		// Only a column added in this update may use its initial default to
		// become required; an existing column may hold nulls in old files.
		existing := iceberg.NestedField{ID: 1, Name: "value", Type: iceberg.PrimitiveTypes.Int32, InitialDefault: int32(1), WriteDefault: int32(1)}
		md, err := NewMetadata(iceberg.NewSchema(0, existing),
			iceberg.UnpartitionedSpec, UnsortedSortOrder, "s3://bucket/table",
			iceberg.Properties{PropertyFormatVersion: "3"})
		require.NoError(t, err)
		txn := New([]string{"table"}, md, "", nil, nil).NewTransaction()

		_, err = NewUpdateSchema(txn, true, false).
			UpdateColumn([]string{"value"}, required).
			Apply()
		require.ErrorContains(t, err, "cannot change column nullability from optional to required: value")
	})

	t.Run("required with only a write default is rejected", func(t *testing.T) {
		// Java's testAddColumnWithUpdateColumnDefaultToRequiredColumn: a write
		// default doesn't set the initial default, so the column can't be
		// made required.
		_, err := newUpdate(true, false).
			AddColumn([]string{"data"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"data"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.StringLiteral("unknown")},
			}).
			UpdateColumn([]string{"data"}, required).
			Apply()
		require.ErrorContains(t, err, "cannot change column nullability from optional to required: data")
	})

	t.Run("required to optional", func(t *testing.T) {
		sc, err := newUpdate(true, true).
			AddColumn([]string{"value"}, iceberg.PrimitiveTypes.Int32, "", true, nil).
			UpdateColumn([]string{"value"}, ColumnUpdate{Required: iceberg.Optional[bool]{Valid: true, Val: false}}).
			Apply()
		require.NoError(t, err)

		field, ok := sc.FindFieldByName("value")
		require.True(t, ok)
		assert.False(t, field.Required)
	})

	t.Run("deleted then re-added column", func(t *testing.T) {
		// As in Java, the name resolves to the deleted column first.
		_, err := newUpdate(true, true).
			DeleteColumn([]string{"age"}).
			AddColumn([]string{"age"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"age"}, doc("years")).
			Apply()
		require.ErrorContains(t, err, "field that has been deleted cannot be updated: age")
	})

	t.Run("case-insensitive rename is rejected", func(t *testing.T) {
		_, err := newUpdate(false, true).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			RenameColumn([]string{"GENDER"}, "sex").
			Apply()
		require.ErrorContains(t, err, "cannot rename a column added in the same update: GENDER")
	})

	t.Run("move after an added column with a case-insensitive name", func(t *testing.T) {
		sc, err := newUpdate(false, false).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			MoveAfter([]string{"age"}, []string{"GENDER"}).
			Apply()
		require.NoError(t, err)

		names := make([]string, 0, len(sc.Fields()))
		for _, f := range sc.Fields() {
			names = append(names, f.Name)
		}
		assert.Equal(t, []string{"id", "name", "address", "tags", "properties", "gender", "age"}, names)
	})

	t.Run("column added by UnionByNameWith", func(t *testing.T) {
		newColumn := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "gender", Type: iceberg.PrimitiveTypes.String})
		sc, err := newUpdate(false, false).
			UnionByNameWith(newColumn).
			UpdateColumn([]string{"GENDER"}, doc("hello")).
			MoveFirst([]string{"GENDER"}).
			Apply()
		require.NoError(t, err)

		first := sc.Fields()[0]
		assert.Equal(t, "gender", first.Name)
		assert.Equal(t, "hello", first.Doc)
	})

	t.Run("move with a case-insensitive name", func(t *testing.T) {
		sc, err := newUpdate(false, false).
			AddColumn([]string{"gender"}, iceberg.PrimitiveTypes.String, "", false, nil).
			MoveFirst([]string{"GENDER"}).
			Apply()
		require.NoError(t, err)
		assert.Equal(t, "gender", sc.Fields()[0].Name)
	})
}

func TestAddColumnNameAlreadyExists(t *testing.T) {
	str := iceberg.PrimitiveTypes.String

	rejected := []struct {
		name          string
		caseSensitive bool
		build         func(*UpdateSchema) *UpdateSchema
		wantErr       string
	}{
		{
			name:          "top-level column",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.AddColumn([]string{"name"}, str, "", false, nil)
			},
			wantErr: "cannot add column, name already exists: name",
		},
		{
			name:          "nested column",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.AddColumn([]string{"address", "city"}, str, "", false, nil)
			},
			wantErr: "cannot add column, name already exists: address.city",
		},
		{
			name:          "column with different case in case-insensitive mode",
			caseSensitive: false,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.AddColumn([]string{"NAME"}, str, "", false, nil)
			},
			wantErr: "cannot add column, name already exists: NAME",
		},
		{
			name:          "column with only a doc update",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.UpdateColumn([]string{"name"}, ColumnUpdate{Doc: iceberg.Optional[string]{Valid: true, Val: "doc"}}).
					AddColumn([]string{"name"}, str, "", false, nil)
			},
			wantErr: "cannot add column, name already exists: name",
		},
		{
			name:          "name another column is renamed to",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"age"}, "years").
					AddColumn([]string{"years"}, str, "", false, nil)
			},
			wantErr: "cannot add column, name already exists: years",
		},
		{
			name:          "name another column is renamed to, by union",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"age"}, "years").
					UnionByNameWith(iceberg.NewSchema(0,
						iceberg.NestedField{ID: 1, Name: "years", Type: str},
					))
			},
			wantErr: "cannot add column, name already exists: years",
		},
		{
			name:          "name a nested column is renamed to",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"address", "city"}, "town").
					AddColumn([]string{"address", "town"}, str, "", false, nil)
			},
			wantErr: "cannot add column, name already exists: address.town",
		},
		{
			name:          "column added with different case in case-insensitive mode",
			caseSensitive: false,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.AddColumn([]string{"x"}, str, "", false, nil).
					AddColumn([]string{"X"}, str, "", false, nil)
			},
			wantErr: "cannot add column, name already exists: X",
		},
	}

	for _, tt := range rejected {
		t.Run(tt.name, func(t *testing.T) {
			txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()

			_, err := tt.build(NewUpdateSchema(txn, tt.caseSensitive, false)).Apply()
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, tt.wantErr)

			err = tt.build(NewUpdateSchema(txn, tt.caseSensitive, false)).Commit()
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}

	allowed := []struct {
		name    string
		build   func(*UpdateSchema) *UpdateSchema
		checkID func(t *testing.T, s *iceberg.Schema)
	}{
		{
			name: "name of a deleted column",
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.DeleteColumn([]string{"name"}).
					AddColumn([]string{"name"}, str, "", false, nil)
			},
			checkID: func(t *testing.T, s *iceberg.Schema) {
				f, ok := s.FindFieldByName("name")
				require.True(t, ok)
				assert.Equal(t, 12, f.ID)
			},
		},
		{
			name: "name of a column renamed away",
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"name"}, "full_name").
					AddColumn([]string{"name"}, str, "", false, nil)
			},
			checkID: func(t *testing.T, s *iceberg.Schema) {
				f, ok := s.FindFieldByName("name")
				require.True(t, ok)
				assert.Equal(t, 12, f.ID)
				f, ok = s.FindFieldByName("full_name")
				require.True(t, ok)
				assert.Equal(t, 2, f.ID)
			},
		},
	}

	for _, tt := range allowed {
		t.Run(tt.name, func(t *testing.T) {
			txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()

			s, err := tt.build(NewUpdateSchema(txn, true, false)).Apply()
			require.NoError(t, err)
			tt.checkID(t, s)
		})
	}
}

func TestRenameColumnNameAlreadyExists(t *testing.T) {
	str := iceberg.PrimitiveTypes.String

	rejected := []struct {
		name          string
		caseSensitive bool
		build         func(*UpdateSchema) *UpdateSchema
		wantErr       string
	}{
		{
			name:          "existing column",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"name"}, "age")
			},
			wantErr: "cannot rename column, name already exists: age",
		},
		{
			name:          "existing column with different case in case-insensitive mode",
			caseSensitive: false,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"name"}, "AGE")
			},
			wantErr: "cannot rename column, name already exists: AGE",
		},
		{
			name:          "added column with different case in case-insensitive mode",
			caseSensitive: false,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.AddColumn([]string{"x"}, str, "", false, nil).
					RenameColumn([]string{"age"}, "X")
			},
			wantErr: "cannot rename column, name already exists: X",
		},
		{
			name:          "renamed column with different case in case-insensitive mode",
			caseSensitive: false,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"name"}, "y").
					RenameColumn([]string{"age"}, "Y")
			},
			wantErr: "cannot rename column, name already exists: Y",
		},
		{
			name:          "nested added column with different case in case-insensitive mode",
			caseSensitive: false,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.AddColumn([]string{"address", "town"}, str, "", false, nil).
					RenameColumn([]string{"address", "city"}, "Town")
			},
			wantErr: "cannot rename column, name already exists: address.Town",
		},
	}

	for _, tt := range rejected {
		t.Run(tt.name, func(t *testing.T) {
			txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()

			_, err := tt.build(NewUpdateSchema(txn, tt.caseSensitive, false)).Apply()
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, tt.wantErr)

			err = tt.build(NewUpdateSchema(txn, tt.caseSensitive, false)).Commit()
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}

	allowed := []struct {
		name          string
		caseSensitive bool
		build         func(*UpdateSchema) *UpdateSchema
		wantIDs       map[string]int
	}{
		{
			name:          "same column with different case in case-insensitive mode",
			caseSensitive: false,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"name"}, "Name")
			},
			wantIDs: map[string]int{"Name": 2},
		},
		{
			name:          "same column with different case in case-sensitive mode",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"name"}, "Name")
			},
			wantIDs: map[string]int{"Name": 2},
		},
		{
			name:          "name of a column renamed away",
			caseSensitive: true,
			build: func(u *UpdateSchema) *UpdateSchema {
				return u.RenameColumn([]string{"name"}, "full_name").
					RenameColumn([]string{"age"}, "name")
			},
			wantIDs: map[string]int{"full_name": 2, "name": 3},
		},
	}

	for _, tt := range allowed {
		t.Run(tt.name, func(t *testing.T) {
			txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()

			applied, err := tt.build(NewUpdateSchema(txn, tt.caseSensitive, false)).Apply()
			require.NoError(t, err)

			require.NoError(t, tt.build(NewUpdateSchema(txn, tt.caseSensitive, false)).Commit())

			for _, s := range []*iceberg.Schema{applied, txn.meta.CurrentSchema()} {
				for name, id := range tt.wantIDs {
					f, ok := s.FindFieldByName(name)
					require.True(t, ok, name)
					assert.Equal(t, id, f.ID)
				}
			}
		})
	}

	// The first rename of a swap asks for a name that is still in use.
	t.Run("swapped names", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()

		_, err := NewUpdateSchema(txn, true, false).
			RenameColumn([]string{"name"}, "age").
			RenameColumn([]string{"age"}, "name").
			Apply()
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		require.ErrorContains(t, err, "cannot rename column, name already exists: age")
	})
}

func TestApplyChanges(t *testing.T) {
	t.Run("test apply changes on schema", func(t *testing.T) {
		deletes := map[int]struct{}{
			2: {},
		}
		updates := map[int]iceberg.NestedField{
			3: {Name: "age", Type: iceberg.PrimitiveTypes.Int64, Required: true, Doc: ""},
		}
		adds := map[int][]iceberg.NestedField{
			-1: {
				{ID: 12, Name: "gender", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			},
		}
		moves := map[int][]move{
			4: {
				{FieldID: 6, RelativeTo: 5, Op: MoveOpBefore},
			},
		}

		st, err := iceberg.Visit(originalSchema, &applyChanges{
			deletes: deletes,
			updates: updates,
			adds:    adds,
			moves:   moves,
		})
		assert.NoError(t, err)
		assert.NotNil(t, st)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int64, Required: true, Doc: ""},
			{ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 6, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
				iceberg.NestedField{ID: 5, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			), Required: false, Doc: ""},
			{ID: 7, Name: "tags", Type: iceberg.NewListType(8, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 9, Name: "properties", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.PrimitiveTypes.String, false), Required: false, Doc: ""},
			{ID: 12, Name: "gender", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
		}, st.(iceberg.StructType).Fields())
	})

	t.Run("test apply changes on add field that delete in same time", func(t *testing.T) {
		originalSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			iceberg.NestedField{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
		)
		deletes := map[int]struct{}{
			2: {},
		}
		adds := map[int][]iceberg.NestedField{
			-1: {
				{ID: 4, Name: "name", Type: iceberg.PrimitiveTypes.UUID, Required: false, Doc: ""},
			},
		}

		st, err := iceberg.Visit(originalSchema, &applyChanges{
			deletes: deletes,
			adds:    adds,
		})
		assert.NoError(t, err)
		assert.NotNil(t, st)

		assert.Equal(t, []iceberg.NestedField{
			{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
			{ID: 4, Name: "name", Type: iceberg.PrimitiveTypes.UUID, Required: false, Doc: ""},
		}, st.(iceberg.StructType).Fields())
	})

	t.Run("test move with missing target fails", func(t *testing.T) {
		_, err := iceberg.Visit(originalSchema, &applyChanges{
			deletes: map[int]struct{}{2: {}},
			moves: map[int][]move{
				TableRootID: {{FieldID: 3, RelativeTo: 2, Op: MoveOpBefore}},
			},
		})
		require.ErrorContains(t, err, "cannot move field 3: target field 2 not found")
	})
}

func TestDeleteColumn(t *testing.T) {
	t.Run("test delete top level column", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).DeleteColumn([]string{"name"}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		fields := newSchema.Fields()
		assert.Len(t, fields, 5)

		fieldNames := make([]string, len(fields))
		for i, field := range fields {
			fieldNames[i] = field.Name
		}
		assert.Contains(t, fieldNames, "id")
		assert.Contains(t, fieldNames, "age")
		assert.Contains(t, fieldNames, "address")
		assert.NotContains(t, fieldNames, "name")
	})

	t.Run("test delete nested column", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).DeleteColumn([]string{"address", "city"}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		addressField, ok := newSchema.FindFieldByName("address")
		assert.True(t, ok)

		structType, ok := addressField.Type.(iceberg.StructType)
		assert.True(t, ok)
		assert.Len(t, structType.Fields(), 1)
		assert.Equal(t, "zip", structType.Fields()[0].Name)
	})

	t.Run("test delete non-existent column", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).DeleteColumn([]string{"non_existent"}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "field not found")
	})

	t.Run("test delete top level column with own update fails", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).
			UpdateColumn([]string{"age"}, ColumnUpdate{
				Doc: iceberg.Optional[string]{Valid: true, Val: "the age"},
			}).
			DeleteColumn([]string{"age"}).
			Apply()
		require.ErrorContains(t, err, "field that has updates cannot be deleted: age")
	})

	t.Run("test delete nested column with own update fails", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).
			UpdateColumn([]string{"address", "city"}, ColumnUpdate{
				Doc: iceberg.Optional[string]{Valid: true, Val: "the city"},
			}).
			DeleteColumn([]string{"address", "city"}).
			Apply()
		require.ErrorContains(t, err, "field that has updates cannot be deleted: address.city")
	})

	t.Run("test delete parent struct with updated child succeeds", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).
			UpdateColumn([]string{"address", "city"}, ColumnUpdate{
				Doc: iceberg.Optional[string]{Valid: true, Val: "the city"},
			}).
			DeleteColumn([]string{"address"}).
			Apply()
		require.NoError(t, err)
		require.NotNil(t, newSchema)

		_, ok := newSchema.FindFieldByName("address")
		assert.False(t, ok, "address struct should be deleted")

		// The staged child update is discarded with its parent; every other
		// top-level column must survive untouched.
		for _, name := range []string{"id", "name", "age", "tags", "properties"} {
			_, ok := newSchema.FindFieldByName(name)
			assert.True(t, ok, "field %s should remain", name)
		}
	})

	// deleting a column while an unrelated column has a pending update must still succeed,
	// and that update must be applied to the surviving column.
	t.Run("test delete column with unrelated pending update succeeds", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).
			UpdateColumn([]string{"age"}, ColumnUpdate{
				Doc: iceberg.Optional[string]{Valid: true, Val: "the age"},
			}).
			DeleteColumn([]string{"name"}).
			Apply()
		require.NoError(t, err)
		require.NotNil(t, newSchema)

		_, ok := newSchema.FindFieldByName("name")
		assert.False(t, ok, "name column should be deleted")

		ageField, ok := newSchema.FindFieldByName("age")
		require.True(t, ok, "age column should remain")
		assert.Equal(t, "the age", ageField.Doc, "unrelated update should still apply")
	})
}

func TestAddColumnUnderDeletedParent(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "address", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "city", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: 4, Name: "geo", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 5, Name: "lat", Type: iceberg.PrimitiveTypes.Float64},
			)},
		)},
		iceberg.NestedField{ID: 6, Name: "points", Type: iceberg.NewListType(7, iceberg.NewStructType(
			iceberg.NestedField{ID: 8, Name: "x", Type: iceberg.PrimitiveTypes.Int32},
		), false)},
		iceberg.NestedField{ID: 9, Name: "props", Type: iceberg.NewMapType(10, iceberg.PrimitiveTypes.String, 11, iceberg.NewStructType(
			iceberg.NestedField{ID: 12, Name: "color", Type: iceberg.PrimitiveTypes.String},
		), false)},
	)
	meta, err := NewMetadata(schema, nil, UnsortedSortOrder, "", nil)
	require.NoError(t, err)

	tests := []struct {
		name    string
		build   func(*UpdateSchema) *UpdateSchema
		wantErr string
	}{
		{"struct parent", func(u *UpdateSchema) *UpdateSchema {
			return u.DeleteColumn([]string{"address"}).AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil)
		}, "cannot add to a column that will be deleted: address"},
		{"grandparent", func(u *UpdateSchema) *UpdateSchema {
			return u.DeleteColumn([]string{"address"}).AddColumn([]string{"address", "geo", "lon"}, iceberg.PrimitiveTypes.Float64, "", false, nil)
		}, "cannot add to a column that will be deleted: address"},
		{"list element", func(u *UpdateSchema) *UpdateSchema {
			return u.DeleteColumn([]string{"points"}).AddColumn([]string{"points", "y"}, iceberg.PrimitiveTypes.Int32, "", false, nil)
		}, "cannot add to a column that will be deleted: points"},
		{"map value", func(u *UpdateSchema) *UpdateSchema {
			return u.DeleteColumn([]string{"props"}).AddColumn([]string{"props", "size"}, iceberg.PrimitiveTypes.Int32, "", false, nil)
		}, "cannot add to a column that will be deleted: props"},
		{"union by name", func(u *UpdateSchema) *UpdateSchema {
			return u.DeleteColumn([]string{"address"}).UnionByNameWith(iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "address", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 2, Name: "country", Type: iceberg.PrimitiveTypes.String},
				)},
			))
		}, "cannot add to a column that will be deleted: address"},
		{"add then delete", func(u *UpdateSchema) *UpdateSchema {
			return u.AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).DeleteColumn([]string{"address"})
		}, "field that has additions cannot be deleted: address"},
		{"add and move then delete grandparent", func(u *UpdateSchema) *UpdateSchema {
			return u.AddColumn([]string{"address", "geo", "lon"}, iceberg.PrimitiveTypes.Float64, "", false, nil).
				MoveFirst([]string{"address", "geo", "lon"}).
				DeleteColumn([]string{"address"})
		}, "field that has additions cannot be deleted: address"},
		{"add then delete grandparent", func(u *UpdateSchema) *UpdateSchema {
			return u.AddColumn([]string{"address", "geo", "lon"}, iceberg.PrimitiveTypes.Float64, "", false, nil).
				DeleteColumn([]string{"address"})
		}, "field that has additions cannot be deleted: address"},
		{"add in list then delete list", func(u *UpdateSchema) *UpdateSchema {
			return u.AddColumn([]string{"points", "y"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
				DeleteColumn([]string{"points"})
		}, "field that has additions cannot be deleted: points"},
		{"add in map value then delete map", func(u *UpdateSchema) *UpdateSchema {
			return u.AddColumn([]string{"props", "size"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
				DeleteColumn([]string{"props"})
		}, "field that has additions cannot be deleted: props"},
		{"add then delete grandparent then move", func(u *UpdateSchema) *UpdateSchema {
			return u.AddColumn([]string{"address", "geo", "lon"}, iceberg.PrimitiveTypes.Float64, "", false, nil).
				DeleteColumn([]string{"address"}).
				MoveFirst([]string{"address", "geo", "lon"})
		}, "field that has additions cannot be deleted: address"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			txn := New([]string{"t"}, meta, "", nil, nil).NewTransaction()
			_, err := tt.build(NewUpdateSchema(txn, true, false)).Apply()
			require.ErrorContains(t, err, tt.wantErr)
		})
	}

	t.Run("move existing column then delete parent", func(t *testing.T) {
		txn := New([]string{"t"}, meta, "", nil, nil).NewTransaction()
		s, err := NewUpdateSchema(txn, true, false).
			MoveFirst([]string{"address", "geo"}).
			DeleteColumn([]string{"address"}).
			Apply()
		require.NoError(t, err)
		_, ok := s.FindFieldByName("address")
		assert.False(t, ok)
	})

	t.Run("sibling deleted", func(t *testing.T) {
		txn := New([]string{"t"}, meta, "", nil, nil).NewTransaction()
		s, err := NewUpdateSchema(txn, true, false).
			DeleteColumn([]string{"address", "city"}).
			AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
			Apply()
		require.NoError(t, err)
		_, ok := s.FindFieldByName("address.country")
		assert.True(t, ok)
		_, ok = s.FindFieldByName("address.city")
		assert.False(t, ok)
	})
}

func TestUpdateColumn(t *testing.T) {
	t.Run("test update column type", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"age"}, ColumnUpdate{
			FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int64},
		}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		ageField, ok := newSchema.FindFieldByName("age")
		assert.True(t, ok)
		assert.Equal(t, iceberg.PrimitiveTypes.Int64, ageField.Type)
	})

	t.Run("test update column required", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"name"}, ColumnUpdate{
			Required: iceberg.Optional[bool]{Valid: true, Val: true},
		}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		nameField, ok := newSchema.FindFieldByName("name")
		assert.True(t, ok)
		assert.True(t, nameField.Required)
	})

	t.Run("test update column doc", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"age"}, ColumnUpdate{
			Doc: iceberg.Optional[string]{Valid: true, Val: "User's age in years"},
		}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		ageField, ok := newSchema.FindFieldByName("age")
		assert.True(t, ok)
		assert.Equal(t, "User's age in years", ageField.Doc)
	})

	t.Run("test write default on v2 table returns compatibility error", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"age"}, ColumnUpdate{
			WriteDefault: iceberg.Optional[iceberg.Literal]{
				Valid: true,
				Val:   iceberg.NewLiteral(int32(7)),
			},
		}).Commit()
		require.ErrorContains(t, err, "invalid write default")
		require.ErrorContains(t, err, "non-null default (7)")
	})

	t.Run("test valid write default is applied", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"age"}, ColumnUpdate{
			WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(int32(7))},
		}).Apply()
		require.NoError(t, err)

		ageField, ok := newSchema.FindFieldByName("age")
		require.True(t, ok)
		assert.Equal(t, int32(7), ageField.WriteDefault)
	})

	t.Run("test mistyped write default is rejected", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"age"}, ColumnUpdate{
			WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral("not-an-int")},
		}).Apply()
		require.ErrorContains(t, err, "invalid write-default for age")
	})

	t.Run("test write default validated against updated type", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		// Promote age to Int64 in the same update;
		// the write-default must match the promoted type, so an int32 literal is rejected.
		_, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"age"}, ColumnUpdate{
			FieldType:    iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int64},
			WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(int32(7))},
		}).Apply()
		require.ErrorContains(t, err, "invalid write-default for age")

		// A default matching the promoted type is accepted.
		txn = table.NewTransaction()
		newSchema, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"age"}, ColumnUpdate{
			FieldType:    iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int64},
			WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(int64(7))},
		}).Apply()
		require.NoError(t, err)
		ageField, ok := newSchema.FindFieldByName("age")
		require.True(t, ok)
		assert.Equal(t, int64(7), ageField.WriteDefault)
	})

	t.Run("test write default on non-primitive column is rejected", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"address"}, ColumnUpdate{
			WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(int32(7))},
		}).Apply()
		require.ErrorContains(t, err, "invalid write-default for address")
	})

	t.Run("test clearing write default on optional column is allowed", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"age"}, ColumnUpdate{
			WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: nil},
		}).Apply()
		require.NoError(t, err)

		ageField, ok := newSchema.FindFieldByName("age")
		require.True(t, ok)
		assert.Nil(t, ageField.WriteDefault)
	})

	t.Run("test update non-existent column", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).UpdateColumn([]string{"non_existent"}, ColumnUpdate{
			Doc: iceberg.Optional[string]{Valid: true, Val: "test"},
		}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "field not found")
	})
}

func TestRenameColumn(t *testing.T) {
	t.Run("test rename top level column", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).RenameColumn([]string{"name"}, "full_name").Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		_, ok := newSchema.FindFieldByName("name")
		assert.False(t, ok)

		field, ok := newSchema.FindFieldByName("full_name")
		assert.True(t, ok)
		assert.Equal(t, iceberg.PrimitiveTypes.String, field.Type)
	})

	t.Run("test rename nested column", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).RenameColumn([]string{"address", "city"}, "city_name").Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		addressField, ok := newSchema.FindFieldByName("address")
		assert.True(t, ok)

		structType, ok := addressField.Type.(iceberg.StructType)
		assert.True(t, ok)

		fieldNames := make([]string, len(structType.Fields()))
		for i, field := range structType.Fields() {
			fieldNames[i] = field.Name
		}
		assert.Contains(t, fieldNames, "city_name")
		assert.NotContains(t, fieldNames, "city")
	})

	t.Run("test rename to existing name", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).RenameColumn([]string{"name"}, "age").Apply()
		assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		assert.Contains(t, err.Error(), "cannot rename column, name already exists: age")
	})
}

func TestMoveColumn(t *testing.T) {
	t.Run("test move column to first", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).MoveFirst([]string{"age"}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		fields := newSchema.Fields()
		assert.Equal(t, "age", fields[0].Name)
		assert.Equal(t, "id", fields[1].Name)
	})

	t.Run("test move column before", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).MoveBefore([]string{"age"}, []string{"name"}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		fields := newSchema.Fields()
		fieldNames := make([]string, len(fields))
		for i, field := range fields {
			fieldNames[i] = field.Name
		}

		ageIndex := -1
		nameIndex := -1
		for i, name := range fieldNames {
			if name == "age" {
				ageIndex = i
			}
			if name == "name" {
				nameIndex = i
			}
		}

		assert.True(t, ageIndex < nameIndex, "age should come before name")
	})

	t.Run("test move column after", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).MoveAfter([]string{"name"}, []string{"age"}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		fields := newSchema.Fields()
		fieldNames := make([]string, len(fields))
		for i, field := range fields {
			fieldNames[i] = field.Name
		}

		ageIndex := -1
		nameIndex := -1
		for i, name := range fieldNames {
			if name == "age" {
				ageIndex = i
			}
			if name == "name" {
				nameIndex = i
			}
		}

		assert.True(t, nameIndex > ageIndex, "name should come after age")
	})

	t.Run("test move non-existent column", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).MoveFirst([]string{"non_existent"}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "field not found")
	})

	t.Run("move added nested column", func(t *testing.T) {
		addressFieldNames := func(t *testing.T, sc *iceberg.Schema) []string {
			t.Helper()
			address, ok := sc.FindFieldByName("address")
			require.True(t, ok)
			fields := address.Type.(iceberg.StructType).Fields()
			names := make([]string, len(fields))
			for i, f := range fields {
				names[i] = f.Name
			}

			return names
		}

		tests := []struct {
			name   string
			update func(*UpdateSchema) *UpdateSchema
			want   []string
		}{
			{
				name: "first",
				update: func(u *UpdateSchema) *UpdateSchema {
					return u.AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
						MoveFirst([]string{"address", "country"})
				},
				want: []string{"country", "city", "zip"},
			},
			{
				name: "before existing sibling",
				update: func(u *UpdateSchema) *UpdateSchema {
					return u.AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
						MoveBefore([]string{"address", "country"}, []string{"address", "zip"})
				},
				want: []string{"city", "country", "zip"},
			},
			{
				name: "after another added column",
				update: func(u *UpdateSchema) *UpdateSchema {
					return u.AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
						AddColumn([]string{"address", "state"}, iceberg.PrimitiveTypes.String, "", false, nil).
						MoveAfter([]string{"address", "country"}, []string{"address", "state"})
				},
				want: []string{"city", "zip", "state", "country"},
			},
			{
				name: "union by name",
				update: func(u *UpdateSchema) *UpdateSchema {
					return u.UnionByNameWith(iceberg.NewSchema(0,
						iceberg.NestedField{ID: 1, Name: "address", Type: iceberg.NewStructType(
							iceberg.NestedField{ID: 2, Name: "country", Type: iceberg.PrimitiveTypes.String},
						)},
					)).MoveFirst([]string{"address", "country"})
				},
				want: []string{"country", "city", "zip"},
			},
			{
				name: "existing column after added column",
				update: func(u *UpdateSchema) *UpdateSchema {
					return u.AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
						MoveAfter([]string{"address", "city"}, []string{"address", "country"})
				},
				want: []string{"zip", "country", "city"},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tbl := New([]string{"id"}, testMetadata, "", nil, nil)
				newSchema, err := tt.update(NewUpdateSchema(tbl.NewTransaction(), true, true)).Apply()
				require.NoError(t, err)
				assert.Equal(t, tt.want, addressFieldNames(t, newSchema))
			})
		}
	})

	t.Run("move added column in nested types", func(t *testing.T) {
		nested := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "outer", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "inner", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "a", Type: iceberg.PrimitiveTypes.String},
				)},
			)},
			iceberg.NestedField{ID: 4, Name: "points", Type: iceberg.NewListType(5, iceberg.NewStructType(
				iceberg.NestedField{ID: 6, Name: "x", Type: iceberg.PrimitiveTypes.String},
			), false)},
			iceberg.NestedField{ID: 7, Name: "attrs", Type: iceberg.NewMapType(8, iceberg.PrimitiveTypes.String, 9, iceberg.NewStructType(
				iceberg.NestedField{ID: 10, Name: "k", Type: iceberg.PrimitiveTypes.String},
			), false)},
		)
		meta, err := NewMetadata(nested, nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		tests := []struct {
			name   string
			update func(*UpdateSchema) *UpdateSchema
			parent string
			want   []string
		}{
			{
				name: "list",
				update: func(u *UpdateSchema) *UpdateSchema {
					return u.AddColumn([]string{"points", "element", "y"}, iceberg.PrimitiveTypes.String, "", false, nil).
						MoveFirst([]string{"points", "element", "y"})
				},
				parent: "points.element",
				want:   []string{"y", "x"},
			},
			{
				name: "map",
				update: func(u *UpdateSchema) *UpdateSchema {
					return u.AddColumn([]string{"attrs", "value", "v"}, iceberg.PrimitiveTypes.String, "", false, nil).
						MoveFirst([]string{"attrs", "value", "v"})
				},
				parent: "attrs.value",
				want:   []string{"v", "k"},
			},
			{
				name: "union by name on a list",
				update: func(u *UpdateSchema) *UpdateSchema {
					return u.UnionByNameWith(iceberg.NewSchema(0,
						iceberg.NestedField{ID: 1, Name: "points", Type: iceberg.NewListType(2, iceberg.NewStructType(
							iceberg.NestedField{ID: 3, Name: "y", Type: iceberg.PrimitiveTypes.String},
						), false)},
					)).MoveFirst([]string{"points", "element", "y"})
				},
				parent: "points.element",
				want:   []string{"y", "x"},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tbl := New([]string{"id"}, meta, "", nil, nil)
				newSchema, err := tt.update(NewUpdateSchema(tbl.NewTransaction(), true, true)).Apply()
				require.NoError(t, err)
				parent, ok := newSchema.FindFieldByName(tt.parent)
				require.True(t, ok)
				var names []string
				for _, f := range parent.Type.(iceberg.StructType).Fields() {
					names = append(names, f.Name)
				}
				assert.Equal(t, tt.want, names)
			})
		}
	})

	t.Run("move added nested column beside top-level column fails", func(t *testing.T) {
		tbl := New([]string{"id"}, testMetadata, "", nil, nil)
		_, err := NewUpdateSchema(tbl.NewTransaction(), true, true).
			AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
			MoveAfter([]string{"address", "country"}, []string{"id"}).
			Apply()
		require.ErrorContains(t, err, "relative to field is not a child of the parent: id")
	})
}

func TestMoveRelativeToDeletedColumnRejected(t *testing.T) {
	tests := []struct {
		name    string
		build   func(*UpdateSchema) *UpdateSchema
		wantErr string
	}{
		{
			name: "delete then move before",
			build: func(update *UpdateSchema) *UpdateSchema {
				return update.DeleteColumn([]string{"name"}).MoveBefore([]string{"age"}, []string{"name"})
			},
			wantErr: "has been deleted",
		},
		{
			name: "move before then delete",
			build: func(update *UpdateSchema) *UpdateSchema {
				return update.MoveBefore([]string{"age"}, []string{"name"}).DeleteColumn([]string{"name"})
			},
			wantErr: "cannot be deleted",
		},
		{
			name: "delete then move after",
			build: func(update *UpdateSchema) *UpdateSchema {
				return update.DeleteColumn([]string{"name"}).MoveAfter([]string{"age"}, []string{"name"})
			},
			wantErr: "has been deleted",
		},
		{
			name: "move after then delete",
			build: func(update *UpdateSchema) *UpdateSchema {
				return update.MoveAfter([]string{"age"}, []string{"name"}).DeleteColumn([]string{"name"})
			},
			wantErr: "cannot be deleted",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := New([]string{"id"}, testMetadata, "", nil, nil)
			_, err := tt.build(NewUpdateSchema(tbl.NewTransaction(), true, true)).Apply()
			require.ErrorContains(t, err, tt.wantErr)
			require.ErrorContains(t, err, "name")
		})
	}

	t.Run("move then delete source", func(t *testing.T) {
		tbl := New([]string{"id"}, testMetadata, "", nil, nil)
		_, err := NewUpdateSchema(tbl.NewTransaction(), true, true).
			MoveBefore([]string{"age"}, []string{"name"}).
			DeleteColumn([]string{"age"}).
			Apply()
		require.ErrorContains(t, err, "cannot move field 3: field not found")
	})

	t.Run("delete with unrelated move", func(t *testing.T) {
		tbl := New([]string{"id"}, testMetadata, "", nil, nil)
		updated, err := NewUpdateSchema(tbl.NewTransaction(), true, true).
			DeleteColumn([]string{"name"}).
			MoveBefore([]string{"age"}, []string{"id"}).
			Apply()
		require.NoError(t, err)
		fields := updated.Fields()
		names := make([]string, len(fields))
		for i, field := range fields {
			names[i] = field.Name
		}
		require.Equal(t, []string{"age", "id", "address", "tags", "properties"}, names)
	})

	t.Run("nested move target cannot be deleted", func(t *testing.T) {
		tbl := New([]string{"id"}, testMetadata, "", nil, nil)
		_, err := NewUpdateSchema(tbl.NewTransaction(), true, true).
			MoveBefore([]string{"address", "zip"}, []string{"address", "city"}).
			DeleteColumn([]string{"address", "city"}).
			Apply()
		require.ErrorContains(t, err, "cannot be deleted: address.city")
	})
}

func TestChainedOperations(t *testing.T) {
	t.Run("test multiple operations in chain", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).
			AddColumn([]string{"email"}, iceberg.PrimitiveTypes.String, "Email address", false, nil).
			RenameColumn([]string{"name"}, "full_name").
			UpdateColumn([]string{"age"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Valid: true, Val: true},
			}).
			MoveFirst([]string{"email"}).
			DeleteColumn([]string{"tags"}).
			Apply()

		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		fields := newSchema.Fields()
		assert.Len(t, fields, 6)

		assert.Equal(t, "email", fields[0].Name)

		_, ok := newSchema.FindFieldByName("name")
		assert.False(t, ok)
		_, ok = newSchema.FindFieldByName("full_name")
		assert.True(t, ok)

		ageField, ok := newSchema.FindFieldByName("age")
		assert.True(t, ok)
		assert.True(t, ageField.Required)

		_, ok = newSchema.FindFieldByName("tags")
		assert.False(t, ok)
	})
}

func TestSetIdentifierField(t *testing.T) {
	t.Run("test set identifier field with single top-level field", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		// Test that SetIdentifierField returns the same UpdateSchema instance
		updateSchema := NewUpdateSchema(txn, true, true)
		updatedSchema := updateSchema.SetIdentifierField([][]string{{"id"}})
		assert.Equal(t, updateSchema, updatedSchema) // Should return the same instance

		newSchema, err := updatedSchema.Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		// Check that the schema has identifier field IDs set
		assert.Len(t, newSchema.IdentifierFieldIDs(), 1)
		if len(newSchema.IdentifierFieldIDs()) > 0 {
			assert.Equal(t, 1, newSchema.IdentifierFieldIDs()[0]) // id field has ID 1
		}
	})

	t.Run("test set identifier field with multiple fields", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).SetIdentifierField([][]string{{"id"}, {"name"}}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		// Check that the schema has identifier field IDs set
		assert.Len(t, newSchema.IdentifierFieldIDs(), 2)
		assert.Contains(t, newSchema.IdentifierFieldIDs(), 1) // id field
		assert.Contains(t, newSchema.IdentifierFieldIDs(), 2) // name field
	})

	t.Run("test set identifier field with case sensitive matching", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).SetIdentifierField([][]string{{"ID"}}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "identifier field not found: ID")
	})

	t.Run("test set identifier field with case insensitive matching", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, false, true).SetIdentifierField([][]string{{"ID"}}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		// Check that the schema has identifier field IDs set
		assert.Len(t, newSchema.IdentifierFieldIDs(), 1)
		assert.Equal(t, 1, newSchema.IdentifierFieldIDs()[0]) // id field (case insensitive match)
	})

	t.Run("test set identifier field with non-existent field", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).SetIdentifierField([][]string{{"non_existent"}}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "identifier field not found: non_existent")
	})

	t.Run("test set identifier field with empty paths", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).SetIdentifierField([][]string{}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		// Check that the schema has no identifier field IDs
		assert.Len(t, newSchema.IdentifierFieldIDs(), 0)
	})

	t.Run("test set identifier field chained with other operations", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).
			AddColumn([]string{"email"}, iceberg.PrimitiveTypes.String, "", false, nil).
			SetIdentifierField([][]string{{"id"}, {"email"}}).
			Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		// Check that the schema has identifier field IDs set
		assert.Len(t, newSchema.IdentifierFieldIDs(), 2)
		assert.Contains(t, newSchema.IdentifierFieldIDs(), 1)  // id field
		assert.Contains(t, newSchema.IdentifierFieldIDs(), 12) // email field (newly added)
	})

	t.Run("test set identifier field with duplicate field paths", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).SetIdentifierField([][]string{{"id"}, {"id"}}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		// Check that the schema has identifier field IDs set (duplicates should be deduplicated)
		assert.Len(t, newSchema.IdentifierFieldIDs(), 1)
		assert.Equal(t, 1, newSchema.IdentifierFieldIDs()[0]) // id field
	})

	t.Run("test set identifier field replaces existing identifier fields", func(t *testing.T) {
		// Create a schema with existing identifier fields
		schemaWithIdentifiers := iceberg.NewSchemaWithIdentifiers(1, []int{1}, // id is initially an identifier
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
			iceberg.NestedField{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false, Doc: ""},
		)
		metadata, _ := NewMetadata(schemaWithIdentifiers, nil, UnsortedSortOrder, "", nil)
		table := New([]string{"id"}, metadata, "", nil, nil)
		txn := table.NewTransaction()

		// Set identifier fields to name instead of id
		newSchema, err := NewUpdateSchema(txn, true, true).SetIdentifierField([][]string{{"name"}}).Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		// Check that only name is now an identifier field
		assert.Len(t, newSchema.IdentifierFieldIDs(), 1)
		assert.Equal(t, 2, newSchema.IdentifierFieldIDs()[0]) // name field has ID 2
	})

	t.Run("test set identifier field multiple times", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		// Set identifier fields multiple times - last one should win
		newSchema, err := NewUpdateSchema(txn, true, true).
			SetIdentifierField([][]string{{"id"}}).
			SetIdentifierField([][]string{{"name"}}).
			Apply()
		assert.NoError(t, err)
		assert.NotNil(t, newSchema)

		// Check that only the last SetIdentifierField call is applied
		assert.Len(t, newSchema.IdentifierFieldIDs(), 1)
		assert.Equal(t, 2, newSchema.IdentifierFieldIDs()[0]) // name field has ID 2
	})

	t.Run("test rename then set identifier to old name fails", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).
			RenameColumn([]string{"id"}, "new_id").
			SetIdentifierField([][]string{{"id"}}).
			Apply()
		require.Error(t, err)
		require.ErrorContains(t, err, "identifier field not found: id")
	})

	t.Run("test set identifier then rename tracks the new name", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		newSchema, err := NewUpdateSchema(txn, true, true).
			SetIdentifierField([][]string{{"id"}}).
			RenameColumn([]string{"id"}, "new_id").
			Apply()
		require.NoError(t, err)
		require.NotNil(t, newSchema)

		require.Len(t, newSchema.IdentifierFieldIDs(), 1)
		// Renamed field keeps ID 1
		assert.Equal(t, 1, newSchema.IdentifierFieldIDs()[0])
		field, ok := newSchema.FindColumnName(1)
		require.True(t, ok)
		assert.Equal(t, "new_id", field)
	})

	t.Run("test delete then set identifier to deleted name fails", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).
			DeleteColumn([]string{"name"}).
			SetIdentifierField([][]string{{"name"}}).
			Apply()
		require.Error(t, err)
		require.ErrorContains(t, err, "cannot delete identifier field name")
	})
}

func TestDeleteDefaultPartitionSourceColumn(t *testing.T) {
	ageSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1000, Name: "age", Transform: iceberg.IdentityTransform{},
	})
	newTxn := func(t *testing.T, formatVersion string) *Transaction {
		meta, err := NewMetadata(originalSchema, &ageSpec, UnsortedSortOrder, "",
			iceberg.Properties{PropertyFormatVersion: formatVersion})
		require.NoError(t, err)

		return New([]string{"id"}, meta, "", nil, nil).NewTransaction()
	}

	t.Run("source of default spec", func(t *testing.T) {
		txn := newTxn(t, "2")
		require.NoError(t, txn.UpdateSchema(true, false).DeleteColumn([]string{"age"}).Commit())

		_, err := txn.StagedTable()
		require.ErrorIs(t, err, ErrInvalidMetadata)
		assert.ErrorContains(t, err, "cannot find source column for partition field: 1000: age: identity(3)")
	})

	t.Run("source of historical spec only", func(t *testing.T) {
		txn := newTxn(t, "2")
		require.NoError(t, txn.UpdateSpec(true).RemoveField("age").Commit())
		require.NoError(t, txn.UpdateSchema(true, false).DeleteColumn([]string{"age"}).Commit())

		staged, err := txn.StagedTable()
		require.NoError(t, err)
		_, ok := staged.Schema().FindFieldByName("age")
		assert.False(t, ok)
	})

	t.Run("source of v1 void field", func(t *testing.T) {
		txn := newTxn(t, "1")
		require.NoError(t, txn.UpdateSpec(true).RemoveField("age").Commit())
		require.NoError(t, txn.UpdateSchema(true, false).DeleteColumn([]string{"age"}).Commit())

		staged, err := txn.StagedTable()
		require.NoError(t, err)
		spec := staged.Spec()
		field := spec.Field(0)
		assert.Equal(t, iceberg.VoidTransform{}, field.Transform)
		assert.Equal(t, 3, field.FirstSourceID())

		// The spec can still change after the source column is gone.
		txn = staged.NewTransaction()
		require.NoError(t, txn.UpdateSpec(true).AddIdentity("name").Commit())
		_, err = txn.StagedTable()
		require.NoError(t, err)
	})

	for _, formatVersion := range []string{"1", "2"} {
		t.Run("table written before the check v"+formatVersion, func(t *testing.T) {
			meta, err := NewMetadata(originalSchema, &ageSpec, UnsortedSortOrder, "mem://default/table",
				iceberg.Properties{PropertyFormatVersion: formatVersion})
			require.NoError(t, err)

			// Older versions accepted the drop and wrote a current schema without
			// age, while the default spec still used it.
			fields := slices.DeleteFunc(originalSchema.Fields(), func(f iceberg.NestedField) bool { return f.ID == 3 })
			data, err := json.Marshal(meta)
			require.NoError(t, err)
			var raw map[string]any
			require.NoError(t, json.Unmarshal(data, &raw))
			raw["schemas"] = append(raw["schemas"].([]any), iceberg.NewSchema(2, fields...))
			raw["current-schema-id"] = 2
			data, err = json.Marshal(raw)
			require.NoError(t, err)
			meta, err = ParseMetadataBytes(data)
			require.NoError(t, err)
			tbl := New([]string{"id"}, meta, "", nil, nil)

			_, err = tbl.NewTransaction().Scan()
			require.NoError(t, err)

			txn := tbl.NewTransaction()
			require.NoError(t, txn.SetProperties(iceberg.Properties{"key": "value"}))
			_, err = txn.StagedTable()
			require.NoError(t, err)

			txn = tbl.NewTransaction()
			require.NoError(t, txn.UpdateSpec(true).RemoveField("age").Commit())
			staged, err := txn.StagedTable()
			require.NoError(t, err)
			if formatVersion == "1" {
				// v1 keeps the removed field as void with its old source ID.
				spec := staged.Spec()
				field := spec.Field(0)
				assert.Equal(t, iceberg.VoidTransform{}, field.Transform)
				assert.Equal(t, 3, field.FirstSourceID())
			} else {
				assert.True(t, staged.Spec().IsUnpartitioned())
			}

			// After the repair, the schema can change again.
			txn = staged.NewTransaction()
			require.NoError(t, txn.UpdateSchema(true, false).
				AddColumn([]string{"extra"}, iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())
			_, err = txn.StagedTable()
			require.NoError(t, err)
		})
	}
}

func TestColumnNamedLikePartitionField(t *testing.T) {
	bucketSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1000, Name: "age_bucket", Transform: iceberg.BucketTransform{NumBuckets: 4},
	})
	newTxn := func(t *testing.T) *Transaction {
		meta, err := NewMetadata(originalSchema, &bucketSpec, UnsortedSortOrder, "",
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)

		return New([]string{"id"}, meta, "", nil, nil).NewTransaction()
	}

	t.Run("add column", func(t *testing.T) {
		txn := newTxn(t)
		require.NoError(t, txn.UpdateSchema(true, false).
			AddColumn([]string{"age_bucket"}, iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())

		_, err := txn.StagedTable()
		require.ErrorIs(t, err, ErrInvalidMetadata)
		assert.ErrorContains(t, err, "partition field 1000: age_bucket: bucket[4](3) has the same name as schema column 12")
	})

	t.Run("rename column", func(t *testing.T) {
		txn := newTxn(t)
		require.NoError(t, txn.UpdateSchema(true, false).RenameColumn([]string{"name"}, "age_bucket").Commit())

		_, err := txn.StagedTable()
		require.ErrorIs(t, err, ErrInvalidMetadata)
		assert.ErrorContains(t, err, "has the same name as schema column 2")
	})

	t.Run("field of historical spec", func(t *testing.T) {
		txn := newTxn(t)
		require.NoError(t, txn.UpdateSpec(true).RemoveField("age_bucket").Commit())
		require.NoError(t, txn.UpdateSchema(true, false).
			AddColumn([]string{"age_bucket"}, iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())

		_, err := txn.StagedTable()
		require.ErrorIs(t, err, ErrInvalidMetadata)
		assert.ErrorContains(t, err, "partition spec 0 is not compatible with current schema")
	})

	t.Run("source of historical spec dropped", func(t *testing.T) {
		txn := newTxn(t)
		require.NoError(t, txn.UpdateSpec(true).RemoveField("age_bucket").Commit())
		require.NoError(t, txn.UpdateSchema(true, false).DeleteColumn([]string{"age"}).Commit())
		require.NoError(t, txn.UpdateSchema(true, false).
			AddColumn([]string{"age_bucket"}, iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())

		_, err := txn.StagedTable()
		require.NoError(t, err)
	})

	t.Run("table written before the check", func(t *testing.T) {
		meta, err := NewMetadata(originalSchema, &bucketSpec, UnsortedSortOrder, "mem://default/table",
			iceberg.Properties{PropertyFormatVersion: "2"})
		require.NoError(t, err)

		// Older versions accepted a column named like the partition field.
		fields := append(originalSchema.Fields(),
			iceberg.NestedField{ID: 12, Name: "age_bucket", Type: iceberg.PrimitiveTypes.Int32})
		data, err := json.Marshal(meta)
		require.NoError(t, err)
		var raw map[string]any
		require.NoError(t, json.Unmarshal(data, &raw))
		raw["schemas"] = append(raw["schemas"].([]any), iceberg.NewSchema(2, fields...))
		raw["current-schema-id"] = 2
		raw["last-column-id"] = 12
		data, err = json.Marshal(raw)
		require.NoError(t, err)
		meta, err = ParseMetadataBytes(data)
		require.NoError(t, err)
		tbl := New([]string{"id"}, meta, "", nil, nil)

		txn := tbl.NewTransaction()
		require.NoError(t, txn.SetProperties(iceberg.Properties{"key": "value"}))
		_, err = txn.StagedTable()
		require.NoError(t, err)

		txn = tbl.NewTransaction()
		require.NoError(t, txn.UpdateSchema(true, false).
			AddColumn([]string{"extra"}, iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())
		_, err = txn.StagedTable()
		require.ErrorIs(t, err, ErrInvalidMetadata)

		// Renaming the column fixes the table.
		txn = tbl.NewTransaction()
		require.NoError(t, txn.UpdateSchema(true, false).RenameColumn([]string{"age_bucket"}, "age_bucket_col").Commit())
		staged, err := txn.StagedTable()
		require.NoError(t, err)

		txn = staged.NewTransaction()
		require.NoError(t, txn.UpdateSchema(true, false).
			AddColumn([]string{"extra"}, iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())
		_, err = txn.StagedTable()
		require.NoError(t, err)
	})
}

func TestDeleteIdentifierColumn(t *testing.T) {
	schemaWithIdentifiers := iceberg.NewSchemaWithIdentifiers(1, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32},
	)
	metadata, err := NewMetadata(schemaWithIdentifiers, nil, UnsortedSortOrder, "", nil)
	require.NoError(t, err)
	newTxn := func() *Transaction {
		return New([]string{"id"}, metadata, "", nil, nil).NewTransaction()
	}

	t.Run("deleting an identifier column fails", func(t *testing.T) {
		_, err := NewUpdateSchema(newTxn(), true, true).
			DeleteColumn([]string{"id"}).
			Apply()
		require.ErrorContains(t, err, "cannot delete identifier field id")
	})

	t.Run("deleting an identifier column with different case fails", func(t *testing.T) {
		_, err := NewUpdateSchema(newTxn(), false, true).
			DeleteColumn([]string{"ID"}).
			Apply()
		require.ErrorContains(t, err, "cannot delete identifier field id")
	})

	t.Run("delete then add a column with the same name fails", func(t *testing.T) {
		_, err := NewUpdateSchema(newTxn(), true, true).
			DeleteColumn([]string{"id"}).
			AddColumn([]string{"id"}, iceberg.PrimitiveTypes.Int64, "", false, nil).
			Apply()
		require.ErrorContains(t, err, "cannot delete identifier field id")
	})

	t.Run("delete then rename the identifier onto the deleted name fails", func(t *testing.T) {
		_, err := NewUpdateSchema(newTxn(), true, true).
			DeleteColumn([]string{"name"}).
			RenameColumn([]string{"id"}, "name").
			Apply()
		require.ErrorContains(t, err, "cannot delete identifier field name")
	})

	t.Run("deleting a struct with a nested identifier field fails", func(t *testing.T) {
		nested := iceberg.NewSchemaWithIdentifiers(1, []int{3},
			iceberg.NestedField{ID: 1, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: true},
			iceberg.NestedField{ID: 2, Name: "key", Required: true, Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 3, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			)},
		)
		nestedMeta, err := NewMetadata(nested, nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)
		txn := New([]string{"id"}, nestedMeta, "", nil, nil).NewTransaction()

		_, err = NewUpdateSchema(txn, true, true).
			DeleteColumn([]string{"key"}).
			Apply()
		require.ErrorContains(t, err, "cannot delete field key as it will delete nested identifier field key.id")
	})

	t.Run("delete then clear identifier fields", func(t *testing.T) {
		newSchema, err := NewUpdateSchema(newTxn(), true, true).
			DeleteColumn([]string{"id"}).
			SetIdentifierField([][]string{}).
			Apply()
		require.NoError(t, err)
		assert.Empty(t, newSchema.IdentifierFieldIDs())
		_, found := newSchema.FindFieldByName("id")
		assert.False(t, found)
	})

	t.Run("replace identifier fields then delete", func(t *testing.T) {
		newSchema, err := NewUpdateSchema(newTxn(), true, true).
			SetIdentifierField([][]string{{"name"}}).
			DeleteColumn([]string{"id"}).
			Apply()
		require.NoError(t, err)
		assert.Equal(t, []int{2}, newSchema.IdentifierFieldIDs())
	})
}

func TestSetIdentifierFieldDeterministicOrder(t *testing.T) {
	t.Run("apply returns identifier field ids in sorted order", func(t *testing.T) {
		const iterations = 50

		var first *iceberg.Schema
		for range iterations {
			table := New([]string{"id"}, testMetadata, "", nil, nil)
			txn := table.NewTransaction()

			newSchema, err := NewUpdateSchema(txn, true, true).
				SetIdentifierField([][]string{{"age"}, {"id"}, {"name"}}).
				Apply()
			require.NoError(t, err)
			require.NotNil(t, newSchema)

			assert.Equal(t, []int{1, 2, 3}, newSchema.IdentifierFieldIDs())

			// Every independently-produced schema must compare equal, which is
			// exactly the invariant the ordering bug breaks.
			if first == nil {
				first = newSchema
			} else {
				assert.True(t, first.Equals(newSchema),
					"schemas produced by separate Apply() calls must be equal")
			}
		}
	})
}

func TestErrorHandling(t *testing.T) {
	t.Run("test incompatible changes without allowIncompatibleChanges", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, false).UpdateColumn([]string{"name"}, ColumnUpdate{
			Required: iceberg.Optional[bool]{Valid: true, Val: true},
		}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot change column nullability from optional to required")
	})

	t.Run("test update geography CRS and edge algorithm without allowIncompatibleChanges", func(t *testing.T) {
		currentGeog, err := iceberg.GeographyTypeOf("srid:4269", "karney")
		assert.NoError(t, err)
		targetGeog, err := iceberg.GeographyTypeOf("srid:4326", "spherical")
		assert.NoError(t, err)

		geoSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			iceberg.NestedField{ID: 2, Name: "geog", Type: currentGeog, Required: false},
		)
		geoMeta, err := NewMetadata(geoSchema, nil, UnsortedSortOrder, "", iceberg.Properties{
			PropertyFormatVersion: "3",
		})
		assert.NoError(t, err)

		table := New([]string{"geo"}, geoMeta, "", nil, nil)
		txn := table.NewTransaction()

		_, err = NewUpdateSchema(txn, true, false).UpdateColumn([]string{"geog"}, ColumnUpdate{
			FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: targetGeog},
		}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot promote geography(srid:4269, karney) to geography(srid:4326)")
	})

	t.Run("test add required field without default value", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, false).AddColumn([]string{"required_field"}, iceberg.PrimitiveTypes.String, "", true, nil).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "required field required_field has no default value")
	})

	t.Run("test add field with incompatible default value", func(t *testing.T) {
		table := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()

		_, err := NewUpdateSchema(txn, true, true).AddColumn([]string{"age_field"}, iceberg.PrimitiveTypes.String, "", false, iceberg.Int32Literal(25)).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "default value type mismatch")
	})
}

func TestBuildUpdates(t *testing.T) {
	t.Run("test BuildUpdates sets correct schema ID when existing schema found", func(t *testing.T) {
		previousSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
		)

		currentSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
			iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: ""},
		)

		metadata, _ := NewMetadata(previousSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, "", nil)
		metadataBuilder, _ := MetadataBuilderFromBase(metadata, "")
		_ = metadataBuilder.AddSchema(currentSchema)
		_ = metadataBuilder.SetCurrentSchemaID(1)
		metadata, _ = metadataBuilder.Build()

		table := New([]string{"table"}, metadata, "", nil, nil)
		txn := table.NewTransaction()
		updateSchema := txn.UpdateSchema(true, false).DeleteColumn([]string{"name"})

		updates, requirements, err := updateSchema.BuildUpdates()
		assert.NoError(t, err)
		assert.NotNil(t, requirements)
		assert.Len(t, requirements, 1)
		assert.IsType(t, &assertCurrentSchemaId{}, requirements[0])
		assert.Equal(t, 1, requirements[0].(*assertCurrentSchemaId).CurrentSchemaID)
		assert.NotNil(t, updates)
		assert.Len(t, updates, 1)
		assert.IsType(t, &setCurrentSchemaUpdate{}, updates[0])
		assert.Equal(t, 0, updates[0].(*setCurrentSchemaUpdate).SchemaID)
	})

	t.Run("test BuildUpdates asserts last-assigned-field-id when adding a schema", func(t *testing.T) {
		table := New([]string{"table"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()
		updateSchema := txn.UpdateSchema(true, false).
			AddColumn([]string{"new_col"}, iceberg.PrimitiveTypes.String, "", false, nil)

		updates, requirements, err := updateSchema.BuildUpdates()
		require.NoError(t, err)
		require.Len(t, requirements, 2)
		assert.IsType(t, &assertCurrentSchemaId{}, requirements[0])
		require.IsType(t, &assertLastAssignedFieldId{}, requirements[1])
		assert.Equal(t, testMetadata.LastColumnID(),
			requirements[1].(*assertLastAssignedFieldId).LastAssignedFieldID)
		require.Len(t, updates, 2)
		assert.IsType(t, &addSchemaUpdate{}, updates[0])
		assert.IsType(t, &setCurrentSchemaUpdate{}, updates[1])
	})

	t.Run("test chained schema updates assert last-assigned-field-id once", func(t *testing.T) {
		table := New([]string{"table"}, testMetadata, "", nil, nil)
		txn := table.NewTransaction()
		for _, name := range []string{"first", "second"} {
			require.NoError(t, txn.UpdateSchema(true, false).
				AddColumn([]string{name}, iceberg.PrimitiveTypes.String, "", false, nil).
				Commit())
		}

		var fieldIDReqs []*assertLastAssignedFieldId
		for _, r := range txn.reqs {
			if req, ok := r.(*assertLastAssignedFieldId); ok {
				fieldIDReqs = append(fieldIDReqs, req)
			}
		}
		require.Len(t, fieldIDReqs, 1)
		assert.Equal(t, testMetadata.LastColumnID(), fieldIDReqs[0].LastAssignedFieldID)
	})
}

func TestBuildUpdatesSelectsAddedSchemaAfterConcurrentRegistration(t *testing.T) {
	for _, tc := range []struct {
		name        string
		otherFields []string
	}{
		{name: "different schema", otherFields: []string{"a", "b"}},
		// Passes only on catalogs that keep the reused schema as last added, like MetadataBuilder.
		// Java catalogs reject SetCurrentSchema(-1) here.
		{name: "equivalent schema", otherFields: []string{"a", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32}
			b := iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int32}
			c := iceberg.NestedField{ID: 3, Name: "c", Type: iceberg.PrimitiveTypes.Int32}
			base, err := NewMetadata(iceberg.NewSchema(0, a, b, c), iceberg.UnpartitionedSpec, UnsortedSortOrder, "", nil)
			require.NoError(t, err)

			tbl := New([]string{"table"}, base, "", nil, nil)
			updates, requirements, err := tbl.NewTransaction().UpdateSchema(true, false).
				DeleteColumn([]string{"b"}).BuildUpdates()
			require.NoError(t, err)
			require.Len(t, updates, 2)
			require.Equal(t, -1, updates[1].(*setCurrentSchemaUpdate).SchemaID)

			otherFields := make([]iceberg.NestedField, 0, len(tc.otherFields))
			for _, name := range tc.otherFields {
				field, ok := base.CurrentSchema().FindFieldByName(name)
				require.True(t, ok)
				otherFields = append(otherFields, field)
			}
			builder, err := MetadataBuilderFromBase(base, "")
			require.NoError(t, err)
			require.NoError(t, builder.AddSchema(iceberg.NewSchema(1, otherFields...)))
			concurrent, err := builder.Build()
			require.NoError(t, err)
			require.Equal(t, base.CurrentSchema().ID, concurrent.CurrentSchema().ID)
			require.NoError(t, AssertLastAssignedFieldID(base.LastColumnID()).Validate(concurrent))
			for _, requirement := range requirements {
				require.NoError(t, requirement.Validate(concurrent))
			}

			builder, err = MetadataBuilderFromBase(concurrent, "")
			require.NoError(t, err)
			for _, update := range updates {
				require.NoError(t, update.Apply(builder))
			}
			committed, err := builder.Build()
			require.NoError(t, err)
			require.Equal(t, []iceberg.NestedField{a, c}, committed.CurrentSchema().Fields())
		})
	}
}

// TestAddColumnMonotonicFieldIDs exercises the case where the table's
// last-column-id is greater than the current schema's highest field id — for
// example because a previous schema was added that introduced higher ids, or
// because the highest-id columns were later dropped. The Iceberg spec requires
// new field ids to be allocated above last-column-id (never to be reused), so
// AddColumn must seed its id counter from metadata.LastColumnID() rather than
// the current schema's HighestFieldID().
func TestAddColumnMonotonicFieldIDs(t *testing.T) {
	// Start from originalSchema (field ids 1..11, schema id 1).
	baseMeta, err := NewMetadata(originalSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, "", nil)
	assert.NoError(t, err)

	// Add a second schema that introduces higher field ids. This bumps the
	// metadata's last-column-id to 13 while the current schema is still the
	// original (highest field id 11).
	expanded := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 12, Name: "extra_a", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 13, Name: "extra_b", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	builder, err := MetadataBuilderFromBase(baseMeta, "")
	assert.NoError(t, err)
	assert.NoError(t, builder.AddSchema(expanded))

	meta, err := builder.Build()
	assert.NoError(t, err)

	assert.Equal(t, 11, meta.CurrentSchema().HighestFieldID(),
		"precondition: current schema should still be the original with highest id 11")
	assert.Equal(t, 13, meta.LastColumnID(),
		"precondition: last-column-id should have been bumped by the expanded schema")

	tbl := New([]string{"id"}, meta, "", nil, nil)
	txn := tbl.NewTransaction()

	newSchema, err := NewUpdateSchema(txn, true, true).
		AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.String, "", false, nil).
		Apply()
	assert.NoError(t, err)
	assert.NotNil(t, newSchema)

	fresh, ok := newSchema.FindFieldByName("fresh")
	assert.True(t, ok, "new field should be present in the resulting schema")
	assert.Equal(t, 14, fresh.ID,
		"new field id must be allocated above metadata.LastColumnID() (13), not reused from the current schema's highest id (11)")
}

func TestApplyChangesListElementOptionalityUpdates(t *testing.T) {
	newListSchema := func(elementRequired bool, elementType iceberg.Type) *iceberg.Schema {
		return iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			iceberg.NestedField{ID: 2, Name: "tags", Type: iceberg.NewListType(3, elementType, elementRequired), Required: false},
		)
	}

	t.Run("required -> optional is applied", func(t *testing.T) {
		meta, err := NewMetadata(newListSchema(true, iceberg.PrimitiveTypes.String), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"tags", "element"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Val: false, Valid: true},
			}).Apply()
		assert.NoError(t, err)

		tags, ok := newSchema.FindFieldByName("tags")
		require.True(t, ok, "tags field must be present in the applied schema")
		listType, ok := tags.Type.(iceberg.ListType)
		require.True(t, ok, "tags must remain a ListType after apply")
		assert.False(t, listType.ElementRequired(),
			"list element optionality update must be reflected in the applied schema")
	})

	t.Run("optional -> required is applied with allowIncompatibleChanges", func(t *testing.T) {
		meta, err := NewMetadata(newListSchema(false, iceberg.PrimitiveTypes.String), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, true).
			UpdateColumn([]string{"tags", "element"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Val: true, Valid: true},
			}).Apply()
		assert.NoError(t, err)

		tags, ok := newSchema.FindFieldByName("tags")
		require.True(t, ok, "tags field must be present in the applied schema")
		listType, ok := tags.Type.(iceberg.ListType)
		require.True(t, ok, "tags must remain a ListType after apply")
		assert.True(t, listType.ElementRequired(),
			"list element optionality update must be reflected in the applied schema")
	})

	t.Run("optional -> required is rejected without allowIncompatibleChanges", func(t *testing.T) {
		meta, err := NewMetadata(newListSchema(false, iceberg.PrimitiveTypes.String), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		_, err = NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"tags", "element"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Val: true, Valid: true},
			}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot change column nullability from optional to required")
	})

	t.Run("optionality change composes with type promotion", func(t *testing.T) {
		meta, err := NewMetadata(newListSchema(true, iceberg.PrimitiveTypes.Int32), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"tags", "element"}, ColumnUpdate{
				FieldType: iceberg.Optional[iceberg.Type]{Val: iceberg.PrimitiveTypes.Int64, Valid: true},
				Required:  iceberg.Optional[bool]{Val: false, Valid: true},
			}).Apply()
		assert.NoError(t, err)

		tags, ok := newSchema.FindFieldByName("tags")
		require.True(t, ok, "tags field must be present in the applied schema")
		listType, ok := tags.Type.(iceberg.ListType)
		require.True(t, ok, "tags must remain a ListType after apply")
		assert.True(t, iceberg.PrimitiveTypes.Int64.Equals(listType.Element()),
			"type promotion must still be applied alongside optionality change")
		assert.False(t, listType.ElementRequired(),
			"optionality change must be applied alongside type promotion")
	})

	t.Run("type promotion alone preserves original ElementRequired", func(t *testing.T) {
		meta, err := NewMetadata(newListSchema(true, iceberg.PrimitiveTypes.Int32), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"tags", "element"}, ColumnUpdate{
				FieldType: iceberg.Optional[iceberg.Type]{Val: iceberg.PrimitiveTypes.Int64, Valid: true},
			}).Apply()
		assert.NoError(t, err)

		tags, ok := newSchema.FindFieldByName("tags")
		require.True(t, ok, "tags field must be present in the applied schema")
		listType, ok := tags.Type.(iceberg.ListType)
		require.True(t, ok, "tags must remain a ListType after apply")
		assert.True(t, listType.ElementRequired(),
			"ElementRequired must be preserved from the original schema when no Required update is registered")
	})

	t.Run("doc-only update preserves original ElementRequired", func(t *testing.T) {
		meta, err := NewMetadata(newListSchema(true, iceberg.PrimitiveTypes.String), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"tags", "element"}, ColumnUpdate{
				Doc: iceberg.Optional[string]{Val: "element doc", Valid: true},
			}).Apply()
		assert.NoError(t, err)

		tags, ok := newSchema.FindFieldByName("tags")
		require.True(t, ok, "tags field must be present in the applied schema")
		listType, ok := tags.Type.(iceberg.ListType)
		require.True(t, ok, "tags must remain a ListType after apply")
		assert.True(t, listType.ElementRequired(),
			"ElementRequired must be preserved when the registered update leaves Required unset")
	})
}

func TestApplyChangesMapValueOptionalityUpdates(t *testing.T) {
	newMapSchema := func(valueRequired bool, valueType iceberg.Type) *iceberg.Schema {
		return iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			iceberg.NestedField{ID: 2, Name: "properties", Type: iceberg.NewMapType(3, iceberg.PrimitiveTypes.String, 4, valueType, valueRequired), Required: false},
		)
	}

	t.Run("required -> optional is applied", func(t *testing.T) {
		meta, err := NewMetadata(newMapSchema(true, iceberg.PrimitiveTypes.String), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"properties", "value"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Val: false, Valid: true},
			}).Apply()
		assert.NoError(t, err)

		props, ok := newSchema.FindFieldByName("properties")
		require.True(t, ok, "properties field must be present in the applied schema")
		mapType, ok := props.Type.(iceberg.MapType)
		require.True(t, ok, "properties must remain a MapType after apply")
		assert.False(t, mapType.ValueRequired(),
			"map value optionality update must be reflected in the applied schema")
	})

	t.Run("optional -> required is applied with allowIncompatibleChanges", func(t *testing.T) {
		meta, err := NewMetadata(newMapSchema(false, iceberg.PrimitiveTypes.String), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, true).
			UpdateColumn([]string{"properties", "value"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Val: true, Valid: true},
			}).Apply()
		assert.NoError(t, err)

		props, ok := newSchema.FindFieldByName("properties")
		require.True(t, ok, "properties field must be present in the applied schema")
		mapType, ok := props.Type.(iceberg.MapType)
		require.True(t, ok, "properties must remain a MapType after apply")
		assert.True(t, mapType.ValueRequired(),
			"map value optionality update must be reflected in the applied schema")
	})

	t.Run("optional -> required is rejected without allowIncompatibleChanges", func(t *testing.T) {
		meta, err := NewMetadata(newMapSchema(false, iceberg.PrimitiveTypes.String), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		_, err = NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"properties", "value"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Val: true, Valid: true},
			}).Apply()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot change column nullability from optional to required")
	})

	t.Run("optionality change composes with type promotion", func(t *testing.T) {
		meta, err := NewMetadata(newMapSchema(true, iceberg.PrimitiveTypes.Int32), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"properties", "value"}, ColumnUpdate{
				FieldType: iceberg.Optional[iceberg.Type]{Val: iceberg.PrimitiveTypes.Int64, Valid: true},
				Required:  iceberg.Optional[bool]{Val: false, Valid: true},
			}).Apply()
		assert.NoError(t, err)

		props, ok := newSchema.FindFieldByName("properties")
		require.True(t, ok, "properties field must be present in the applied schema")
		mapType, ok := props.Type.(iceberg.MapType)
		require.True(t, ok, "properties must remain a MapType after apply")
		assert.True(t, iceberg.PrimitiveTypes.Int64.Equals(mapType.ValueType()),
			"type promotion must still be applied alongside optionality change")
		assert.False(t, mapType.ValueRequired(),
			"optionality change must be applied alongside type promotion")
	})

	t.Run("type promotion alone preserves original ValueRequired", func(t *testing.T) {
		meta, err := NewMetadata(newMapSchema(true, iceberg.PrimitiveTypes.Int32), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"properties", "value"}, ColumnUpdate{
				FieldType: iceberg.Optional[iceberg.Type]{Val: iceberg.PrimitiveTypes.Int64, Valid: true},
			}).Apply()
		assert.NoError(t, err)

		props, ok := newSchema.FindFieldByName("properties")
		require.True(t, ok, "properties field must be present in the applied schema")
		mapType, ok := props.Type.(iceberg.MapType)
		require.True(t, ok, "properties must remain a MapType after apply")
		assert.True(t, mapType.ValueRequired(),
			"ValueRequired must be preserved from the original schema when no Required update is registered")
	})

	t.Run("doc-only update preserves original ValueRequired", func(t *testing.T) {
		meta, err := NewMetadata(newMapSchema(true, iceberg.PrimitiveTypes.String), nil, UnsortedSortOrder, "", nil)
		require.NoError(t, err)

		table := New([]string{"id"}, meta, "", nil, nil)
		newSchema, err := NewUpdateSchema(table.NewTransaction(), true, false).
			UpdateColumn([]string{"properties", "value"}, ColumnUpdate{
				Doc: iceberg.Optional[string]{Val: "value doc", Valid: true},
			}).Apply()
		assert.NoError(t, err)

		props, ok := newSchema.FindFieldByName("properties")
		require.True(t, ok, "properties field must be present in the applied schema")
		mapType, ok := props.Type.(iceberg.MapType)
		require.True(t, ok, "properties must remain a MapType after apply")
		assert.True(t, mapType.ValueRequired(),
			"ValueRequired must be preserved when the registered update leaves Required unset")
	})
}

// TestAddColumnAfterDropHighestID is a regression test for #942.
// It reproduces the exact scenario from the original bug: a column is added
// (bumping last-column-id) then dropped (lowering the current schema's
// HighestFieldID back down). A subsequent AddColumn must allocate an id above
// last-column-id, not above HighestFieldID. Reverting #936 (i.e. seeding from
// HighestFieldID instead of LastColumnID) causes the new column to reuse a
// previously assigned id, which violates the Iceberg spec's monotonic id
// invariant.
func TestAddColumnAfterDropHighestID(t *testing.T) {
	// originalSchema has field ids 1..11.
	baseMeta, err := NewMetadata(originalSchema, iceberg.UnpartitionedSpec, UnsortedSortOrder, "", nil)
	assert.NoError(t, err)
	assert.Equal(t, 11, baseMeta.LastColumnID())

	// Step 1: Add a column via UpdateSchema. This allocates id 12 and bumps
	// last-column-id to 12.
	tbl := New([]string{"id"}, baseMeta, "", nil, nil)
	txn := tbl.NewTransaction()

	withExtra, err := NewUpdateSchema(txn, true, true).
		AddColumn([]string{"temp_col"}, iceberg.PrimitiveTypes.String, "", false, nil).
		Apply()
	assert.NoError(t, err)

	tempCol, ok := withExtra.FindFieldByName("temp_col")
	assert.True(t, ok)
	assert.Equal(t, 12, tempCol.ID, "added column should get id 12")

	// Persist the expanded schema into metadata so last-column-id is 12.
	builder1, err := MetadataBuilderFromBase(baseMeta, "")
	assert.NoError(t, err)
	assert.NoError(t, builder1.AddSchema(withExtra))
	assert.NoError(t, builder1.SetCurrentSchemaID(-1))

	afterAdd, err := builder1.Build()
	assert.NoError(t, err)
	assert.Equal(t, 12, afterAdd.LastColumnID())
	assert.Equal(t, 12, afterAdd.CurrentSchema().HighestFieldID())

	// Step 2: Drop the highest-id column. The new current schema's
	// HighestFieldID drops back to 11 while last-column-id stays at 12.
	tbl2 := New([]string{"id"}, afterAdd, "", nil, nil)
	txn2 := tbl2.NewTransaction()

	afterDrop, err := NewUpdateSchema(txn2, true, true).
		DeleteColumn([]string{"temp_col"}).
		Apply()
	assert.NoError(t, err)

	_, found := afterDrop.FindFieldByName("temp_col")
	assert.False(t, found, "temp_col should be gone after drop")

	builder2, err := MetadataBuilderFromBase(afterAdd, "")
	assert.NoError(t, err)
	assert.NoError(t, builder2.AddSchema(afterDrop))
	assert.NoError(t, builder2.SetCurrentSchemaID(-1))

	afterDropMeta, err := builder2.Build()
	assert.NoError(t, err)

	assert.Equal(t, 11, afterDropMeta.CurrentSchema().HighestFieldID(),
		"precondition: current schema's highest id should be 11 after dropping id-12 column")
	assert.Equal(t, 12, afterDropMeta.LastColumnID(),
		"precondition: last-column-id must still be 12 — ids are never reclaimed")

	// Verify schema history still contains the dropped temp_col with id 12.
	// A partial fix that strips dropped fields from historical schemas could
	// still pass the id-monotonicity check above but break interop with
	// Java/PyIceberg/Glue which expect historical schemas to be intact.
	var foundInHistory bool
	for _, s := range afterDropMeta.Schemas() {
		if col, ok := s.FindFieldByID(12); ok {
			assert.Equal(t, "temp_col", col.Name,
				"historical schema must retain temp_col at id 12")
			foundInHistory = true

			break
		}
	}
	assert.True(t, foundInHistory,
		"dropped column (id 12) must still appear in at least one historical schema")

	// Step 3: Add a new column. Its id must be 13 (last-column-id + 1), not
	// 12 (HighestFieldID + 1). Using HighestFieldID would re-assign id 12,
	// colliding with the dropped column still referenced by historical schemas.
	tbl3 := New([]string{"id"}, afterDropMeta, "", nil, nil)
	txn3 := tbl3.NewTransaction()

	finalSchema, err := NewUpdateSchema(txn3, true, true).
		AddColumn([]string{"new_col"}, iceberg.PrimitiveTypes.Int64, "", false, nil).
		Apply()
	assert.NoError(t, err)
	assert.NotNil(t, finalSchema)

	newCol, ok := finalSchema.FindFieldByName("new_col")
	assert.True(t, ok, "new_col should be present in the final schema")
	assert.Equal(t, 13, newCol.ID,
		"new column id must be last-column-id+1 (13), not HighestFieldID+1 (12) — "+
			"reusing 12 would collide with the dropped column still in historical schemas")
}

func unionTxn(t *testing.T, schema *iceberg.Schema) *Transaction {
	t.Helper()
	meta, err := NewMetadata(schema, nil, UnsortedSortOrder, "", nil)
	require.NoError(t, err)

	return New([]string{"tbl"}, meta, "", nil, nil).NewTransaction()
}

func TestUnionByNameAddTopLevelColumns(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 3, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	name, ok := applied.FindFieldByName("name")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.String, name.Type)
	assert.False(t, name.Required)

	age, ok := applied.FindFieldByName("age")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.Int32, age.Type)
}

func TestUnionByNameAddedColumnsAreOptional(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	data, ok := applied.FindFieldByName("data")
	require.True(t, ok)
	assert.False(t, data.Required)
}

func TestUnionByNameAddNestedStructField(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "address", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false},
		), Required: false},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "address", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false},
			iceberg.NestedField{ID: 4, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false},
		), Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	zip, ok := applied.FindFieldByName("address.zip")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.String, zip.Type)

	_, ok = applied.FindFieldByName("address.city")
	assert.True(t, ok)
}

func TestUnionByNamePromoteType(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	amount, ok := applied.FindFieldByName("amount")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.Int64, amount.Type)
}

func TestUnionByNamePromoteFloatToDouble(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.PrimitiveTypes.Float32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.PrimitiveTypes.Float64, Required: true},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	amount, ok := applied.FindFieldByName("amount")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.Float64, amount.Type)
}

func TestUnionByNamePromoteDecimalPrecision(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.MustDecimalTypeOf(9, 2), Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.MustDecimalTypeOf(18, 2), Required: true},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	amount, ok := applied.FindFieldByName("amount")
	require.True(t, ok)
	assert.Equal(t, iceberg.MustDecimalTypeOf(18, 2), amount.Type)
}

func TestUnionByNameIgnoreNarrowingType(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	amount, ok := applied.FindFieldByName("amount")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.Int64, amount.Type)
}

// An invalid (non-promotable) map value type change must error.
func TestUnionByNameInvalidMapValueTypeChange(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.PrimitiveTypes.String, false), Required: false},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.PrimitiveTypes.Int64, false), Required: false},
	)

	_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.Error(t, err, "map value string -> long is not a valid promotion")
}

func TestUnionByNamePromoteListElement(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "vals", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Int32, false), Required: false},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "vals", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Int64, false), Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	elem, ok := applied.FindFieldByName("vals.element")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.Int64, elem.Type)
}

func TestUnionByNameMakeColumnOptional(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	id, ok := applied.FindFieldByName("id")
	require.True(t, ok)
	assert.False(t, id.Required)
}

func TestUnionByNameUpdateDoc(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: "identifier"},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	id, ok := applied.FindFieldByName("id")
	require.True(t, ok)
	assert.Equal(t, "identifier", id.Doc)
}

func TestUnionByNameUpdateWriteDefaultOnly(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{
			ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
			InitialDefault: int32(34), WriteDefault: int32(35),
		},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	id, ok := applied.FindFieldByName("id")
	require.True(t, ok)
	assert.Equal(t, int32(35), id.WriteDefault)
	assert.Nil(t, id.InitialDefault)
}

func TestUnionByNameCaseSensitivity(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "ID", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)

	t.Run("case sensitive adds a new column", func(t *testing.T) {
		applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
		require.NoError(t, err)

		_, ok := applied.FindFieldByName("id")
		require.True(t, ok)
		_, ok = applied.FindFieldByName("ID")
		require.True(t, ok)
	})

	t.Run("case insensitive matches the existing column", func(t *testing.T) {
		applied, err := NewUpdateSchema(unionTxn(t, current), false, false).UnionByNameWith(incoming).Apply()
		require.NoError(t, err)

		assert.Len(t, applied.Fields(), 1)
		id, ok := applied.FindFieldByName("id")
		require.True(t, ok)
		assert.False(t, id.Required)
	})
}

func TestUnionByNameIdenticalSchemaIsNoop(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(current).Apply()
	require.NoError(t, err)
	assert.Equal(t, current.AsStruct(), applied.AsStruct())
}

// Variant is not a primitive and has no nested children, so,
// it must be recognized as an equal-type no-op.
func TestUnionByNameUnchangedVariantIsNoop(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.VariantType{}, Required: false},
	)
	meta, err := NewMetadata(current, iceberg.UnpartitionedSpec, UnsortedSortOrder, "",
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	txn := New([]string{"tbl"}, meta, "", nil, nil).NewTransaction()

	applied, err := NewUpdateSchema(txn, true, false).UnionByNameWith(current).Apply()
	require.NoError(t, err)
	assert.Equal(t, current.AsStruct(), applied.AsStruct())
}

func TestUnionByNameNilSchema(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(nil).Apply()
	assert.Error(t, err)
}

func TestUnionByNameRejectsMapKeyChange(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.Int32, 3, iceberg.PrimitiveTypes.String, false), Required: false},
	)

	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.Int64, 3, iceberg.PrimitiveTypes.String, false), Required: false},
	)

	_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.Error(t, err, "widening map key promotion int -> long must be rejected")
}

func TestUnionByNameIgnoresNarrowingMapKey(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.Int64, 3, iceberg.PrimitiveTypes.String, false), Required: false},
	)

	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.Int32, 3, iceberg.PrimitiveTypes.String, false), Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	key, ok := applied.FindFieldByName("m.key")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.Int64, key.Type)
}

func TestUnionByNamePromoteMapValue(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.PrimitiveTypes.Int32, false), Required: false},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.PrimitiveTypes.Int64, false), Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	value, ok := applied.FindFieldByName("m.value")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.Int64, value.Type)
}

func TestUnionByNameAddNewNestedStructWithChildren(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "address", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false},
			iceberg.NestedField{ID: 4, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false},
		), Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	address, ok := applied.FindFieldByName("address")
	require.True(t, ok)
	assert.False(t, address.Required, "added struct must be optional")

	city, ok := applied.FindFieldByName("address.city")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.String, city.Type)

	zip, ok := applied.FindFieldByName("address.zip")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.String, zip.Type)
}

func TestUnionByNameAddFieldToListOfStruct(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "events", Type: iceberg.NewListType(2, iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: false},
		), false), Required: false},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "events", Type: iceberg.NewListType(2, iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			iceberg.NestedField{ID: 4, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
		), false), Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	name, ok := applied.FindFieldByName("events.element.name")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.String, name.Type)

	_, ok = applied.FindFieldByName("events.element.id")
	require.True(t, ok)
}

func TestUnionByNameAddFieldToMapValueStruct(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.NewStructType(
			iceberg.NestedField{ID: 4, Name: "a", Type: iceberg.PrimitiveTypes.Int32, Required: false},
		), false), Required: false},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.NewStructType(
			iceberg.NestedField{ID: 4, Name: "a", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			iceberg.NestedField{ID: 5, Name: "b", Type: iceberg.PrimitiveTypes.String, Required: false},
		), false), Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	b, ok := applied.FindFieldByName("m.value.b")
	require.True(t, ok)
	assert.Equal(t, iceberg.PrimitiveTypes.String, b.Type)

	_, ok = applied.FindFieldByName("m.value.a")
	require.True(t, ok)
}

func TestUnionByNameEmptyDocDoesNotClearExisting(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: "original"},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true, Doc: ""},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	id, ok := applied.FindFieldByName("id")
	require.True(t, ok)
	assert.Equal(t, "original", id.Doc)
}

func TestUnionByNameAddedColumnPreservesInitialDefault(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{
			ID: 2, Name: "count", Type: iceberg.PrimitiveTypes.Int32,
			Required: false, InitialDefault: int32(42), WriteDefault: int32(42),
		},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	count, ok := applied.FindFieldByName("count")
	require.True(t, ok)
	assert.Equal(t, int32(42), count.InitialDefault)
	assert.Equal(t, int32(42), count.WriteDefault)
}

func TestAddColumnStoresBinaryDefaultAsHex(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).
		AddColumn([]string{"payload"}, iceberg.PrimitiveTypes.Binary, "", false, iceberg.NewLiteral([]byte{0x0a, 0xff})).
		Apply()
	require.NoError(t, err)

	payload, ok := applied.FindFieldByName("payload")
	require.True(t, ok)
	assert.Equal(t, "0aff", payload.InitialDefault)
	assert.Equal(t, "0aff", payload.WriteDefault)

	data, err := json.Marshal(applied)
	require.NoError(t, err)
	var decoded iceberg.Schema
	require.NoError(t, json.Unmarshal(data, &decoded))
	assert.True(t, applied.Equals(&decoded))
}

// Struct, list and map columns can have a write default ({} for a struct, a JSON
// array or object otherwise). Those defaults are Go maps and slices, which ==
// cannot compare, so they must not break evolving any other column.
func TestUpdateSchemaWithNestedTypeWriteDefault(t *testing.T) {
	newTxn := func(t *testing.T, field string) *Transaction {
		t.Helper()

		var current iceberg.Schema
		require.NoError(t, json.Unmarshal([]byte(`{"type":"struct","schema-id":0,"fields":[`+
			`{"id":1,"name":"id","required":true,"type":"long"},`+field+`]}`), &current))

		meta, err := NewMetadata(&current, iceberg.UnpartitionedSpec, UnsortedSortOrder, "",
			iceberg.Properties{PropertyFormatVersion: "3"})
		require.NoError(t, err)

		return New([]string{"tbl"}, meta, "", nil, nil).NewTransaction()
	}

	tests := []struct {
		name           string
		field          string
		writeDefault   any
		initialDefault any
	}{
		{
			name: "struct",
			field: `{"id":2,"name":"point","required":false,"initial-default":{},"write-default":{},` +
				`"type":{"type":"struct","fields":[{"id":3,"name":"x","required":false,"type":"int"}]}}`,
			writeDefault:   map[string]any{},
			initialDefault: map[string]any{},
		},
		{
			name: "list",
			field: `{"id":2,"name":"tags","required":false,"write-default":[],` +
				`"type":{"type":"list","element-id":3,"element":"string","element-required":false}}`,
			writeDefault: []any{},
		},
		{
			name: "map",
			field: `{"id":2,"name":"attrs","required":false,"write-default":{"keys":[],"values":[]},` +
				`"type":{"type":"map","key-id":3,"key":"string","value-id":4,"value":"string","value-required":false}}`,
			writeDefault: map[string]any{"keys": []any{}, "values": []any{}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			txn := newTxn(t, tt.field)

			require.NoError(t, txn.UpdateSchema(true, false).
				AddColumn([]string{"name"}, iceberg.PrimitiveTypes.String, "", false, nil).
				RenameColumn([]string{"id"}, "row_id").
				Commit())

			applied := txn.meta.CurrentSchema()
			_, ok := applied.FindFieldByName("name")
			assert.True(t, ok)
			_, ok = applied.FindFieldByName("row_id")
			assert.True(t, ok)
			field, ok := applied.FindFieldByID(2)
			require.True(t, ok)
			assert.Equal(t, tt.writeDefault, field.WriteDefault)
		})

		// Renaming the nested column itself rebuilds the field, which must keep
		// both of its defaults.
		t.Run(tt.name+" renamed", func(t *testing.T) {
			txn := newTxn(t, tt.field)

			before, ok := txn.meta.CurrentSchema().FindFieldByID(2)
			require.True(t, ok)

			require.NoError(t, txn.UpdateSchema(true, false).
				RenameColumn([]string{before.Name}, "renamed").
				Commit())

			field, ok := txn.meta.CurrentSchema().FindFieldByID(2)
			require.True(t, ok)
			assert.Equal(t, "renamed", field.Name)
			assert.Equal(t, tt.writeDefault, field.WriteDefault)
			assert.Equal(t, tt.initialDefault, field.InitialDefault)
		})
	}
}

// A binary write default read from metadata and the same default built in
// process must compare equal, so union-by-name does not rewrite it.
func TestUnionByNameKeepsUnchangedBinaryWriteDefault(t *testing.T) {
	var current iceberg.Schema
	require.NoError(t, json.Unmarshal([]byte(`{"type":"struct","schema-id":1,"fields":[`+
		`{"id":1,"name":"payload","type":"binary","required":false,"initial-default":"0aff","write-default":"0aff"}]}`), &current))
	incoming := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "payload", Type: iceberg.PrimitiveTypes.Binary,
		InitialDefault: []byte{0x0a, 0xff}, WriteDefault: []byte{0x0a, 0xff},
	})

	meta, err := NewMetadata(&current, iceberg.UnpartitionedSpec, UnsortedSortOrder, "",
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	txn := New([]string{"tbl"}, meta, "", nil, nil).NewTransaction()

	applied, err := NewUpdateSchema(txn, true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)
	assert.Equal(t, current.AsStruct(), applied.AsStruct())
}

// Per issue 2839, equivalent temporal defaults written with different offsets
// or fractional precision must compare equal after normalization, so
// UnionByNameWith and UpdateColumn report no schema change when nothing changed.
func TestUnionByNameKeepsUnchangedTemporalWriteDefault(t *testing.T) {
	var current iceberg.Schema
	require.NoError(t, json.Unmarshal([]byte(`{"type":"struct","schema-id":1,"fields":[`+
		`{"id":1,"name":"ts_tz","type":"timestamptz","required":false,"initial-default":"2017-11-16T23:31:08.123456+01:00","write-default":"2017-11-16T23:31:08.123456+01:00"},`+
		`{"id":2,"name":"ts_tz_ns","type":"timestamptz_ns","required":false,"initial-default":"2017-11-16T22:31:08.1Z","write-default":"2017-11-16T22:31:08.1Z"},`+
		`{"id":3,"name":"ts","type":"timestamp","required":false,"write-default":"2017-11-16T22:31:08"},`+
		`{"id":4,"name":"tm","type":"time","required":false,"write-default":"22:31:08.1"}]}`), &current))

	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{
			ID: 1, Name: "ts_tz", Type: iceberg.PrimitiveTypes.TimestampTz,
			InitialDefault: iceberg.Timestamp(1510871468123456),
			WriteDefault:   "2017-11-16T22:31:08.123456Z",
		},
		iceberg.NestedField{
			ID: 2, Name: "ts_tz_ns", Type: iceberg.PrimitiveTypes.TimestampTzNs,
			InitialDefault: iceberg.TimestampNano(1510871468100000000),
			WriteDefault:   iceberg.TimestampNano(1510871468100000000),
		},
		iceberg.NestedField{
			ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp,
			WriteDefault: "2017-11-16T22:31:08.000000",
		},
		iceberg.NestedField{
			ID: 4, Name: "tm", Type: iceberg.PrimitiveTypes.Time,
			WriteDefault: "22:31:08.100000",
		},
	)

	meta, err := NewMetadata(&current, iceberg.UnpartitionedSpec, UnsortedSortOrder, "",
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	tbl := New([]string{"tbl"}, meta, "", nil, nil)

	upd := NewUpdateSchema(tbl.NewTransaction(), true, false).UnionByNameWith(incoming)
	updates, _, err := upd.BuildUpdates()
	require.NoError(t, err)
	assert.Empty(t, updates, "equivalent temporal defaults must not produce a schema update")

	applied, err := upd.Apply()
	require.NoError(t, err)
	assert.Equal(t, current.AsStruct(), applied.AsStruct())

	// UpdateColumn with the same instant in a different offset spelling is also a no-op.
	colUpd := NewUpdateSchema(tbl.NewTransaction(), true, false).UpdateColumn([]string{"ts_tz"}, ColumnUpdate{
		WriteDefault: iceberg.Optional[iceberg.Literal]{
			Valid: true,
			Val:   iceberg.StringLiteral("2017-11-16T22:31:08.123456Z"),
		},
	})
	updates, _, err = colUpd.BuildUpdates()
	require.NoError(t, err)
	assert.Empty(t, updates, "UpdateColumn to equivalent offset spelling must not produce a schema update")
}

// Per issue 2839 and Iceberg Java's DateTimeUtil (which writes years after 9999
// as "+10000-01-01"), a table whose historical schema carries a Java-formatted
// extended-year temporal string default must keep serializing cleanly when
// metadata is committed, even after that column is dropped.
func TestMetadataPreservesJavaExtendedYearTemporalDefaultAfterDrop(t *testing.T) {
	var initial iceberg.Schema
	require.NoError(t, json.Unmarshal([]byte(`{"type":"struct","schema-id":0,"fields":[`+
		`{"id":1,"name":"id","type":"int","required":true},`+
		`{"id":2,"name":"far_future","type":"date","required":false,"initial-default":"+10000-01-01","write-default":"+10000-01-01"}]}`), &initial))

	meta, err := NewMetadata(&initial, iceberg.UnpartitionedSpec, UnsortedSortOrder, "s3://bucket/tbl",
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	txn := New([]string{"tbl"}, meta, "", nil, nil).NewTransaction()

	require.NoError(t, txn.UpdateSchema(true, false).DeleteColumn([]string{"far_future"}).Commit())

	built, err := txn.meta.Build()
	require.NoError(t, err)

	raw, err := json.Marshal(built)
	require.NoError(t, err)

	reloaded, err := ParseMetadataBytes(raw)
	require.NoError(t, err)
	require.Len(t, reloaded.Schemas(), 2)
	historicalField, ok := reloaded.Schemas()[0].FindFieldByID(2)
	require.True(t, ok)
	assert.Equal(t, "+10000-01-01", historicalField.InitialDefault)
	assert.Equal(t, "+10000-01-01", historicalField.WriteDefault)
	_, ok = reloaded.CurrentSchema().FindFieldByID(2)
	assert.False(t, ok)
}

func TestUnionByNameRejectsInvalidAddedColumnDefault(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	incomingInitial := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{
			ID: 2, Name: "count", Type: iceberg.PrimitiveTypes.Int32,
			Required: false, InitialDefault: "not-an-int",
		},
	)
	_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incomingInitial).Apply()
	require.ErrorContains(t, err, "invalid initial-default for count")

	incomingWrite := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{
			ID: 2, Name: "when", Type: iceberg.PrimitiveTypes.Date,
			Required: false, WriteDefault: "not-a-date",
		},
	)
	_, err = NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incomingWrite).Apply()
	require.ErrorContains(t, err, "invalid write-default for when")
}

func TestUnionByNameRejectsInvalidWriteDefaultUpdate(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{
			ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
			WriteDefault: "not-an-int",
		},
	)

	_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.ErrorContains(t, err, "invalid write-default for id")
}

func TestUnionByNameRejectsInvalidNestedAddedColumnDefault(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	incomingStruct := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "addr", Required: false, Type: iceberg.NewStructType(
			iceberg.NestedField{
				ID: 3, Name: "zip", Type: iceberg.PrimitiveTypes.Int32,
				Required: false, InitialDefault: "not-an-int",
			},
		)},
	)
	_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incomingStruct).Apply()
	require.ErrorContains(t, err, "invalid initial-default for zip")

	incomingMap := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "events", Required: false, Type: iceberg.NewMapType(3, iceberg.PrimitiveTypes.String, 4, iceberg.NewStructType(
			iceberg.NestedField{
				ID: 5, Name: "when", Type: iceberg.PrimitiveTypes.Date,
				Required: false, WriteDefault: "not-a-date",
			},
		), false)},
	)
	_, err = NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incomingMap).Apply()
	require.ErrorContains(t, err, "invalid write-default for when")

	incomingMapKey := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "lookup", Required: false, Type: iceberg.NewMapType(3, iceberg.NewStructType(
			iceberg.NestedField{
				ID: 4, Name: "code", Type: iceberg.PrimitiveTypes.Int32,
				Required: false, InitialDefault: "not-an-int",
			},
		), 5, iceberg.PrimitiveTypes.String, false)},
	)
	_, err = NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incomingMapKey).Apply()
	require.ErrorContains(t, err, "invalid initial-default for code")
}

func TestUnionByNameRejectsMistypedNativeDefault(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{
			ID: 2, Name: "count", Type: iceberg.PrimitiveTypes.Int32,
			Required: false, InitialDefault: int64(5),
		},
	)

	_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.ErrorContains(t, err, "invalid initial-default for count")
}

// Timestamp literals carry no zone, so a timestamptz or timestamptz_ns default
// is given as a timestamp literal. Every schema update path must accept it.
func TestTimestampTzDefaults(t *testing.T) {
	ts := iceberg.Timestamp(1510871468123456)
	tsNs := iceberg.TimestampNano(1510871468123456789)
	// Temporal defaults are stored as ISO-8601 strings, as in the JSON metadata.
	tsStr := "2017-11-16T22:31:08.123456+00:00"
	tsNsStr := "2017-11-16T22:31:08.123456789+00:00"
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "updated", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 3, Name: "updated_ns", Type: iceberg.PrimitiveTypes.TimestampTzNs},
	)
	meta, err := NewMetadata(current, nil, UnsortedSortOrder, "",
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	tbl := New([]string{"tbl"}, meta, "", nil, nil)

	t.Run("AddColumn", func(t *testing.T) {
		applied, err := NewUpdateSchema(tbl.NewTransaction(), true, false).
			AddColumn([]string{"created"}, iceberg.PrimitiveTypes.TimestampTz, "", true, iceberg.NewLiteral(ts)).
			AddColumn([]string{"created_ns"}, iceberg.PrimitiveTypes.TimestampTzNs, "", true, iceberg.NewLiteral(tsNs)).
			Apply()
		require.NoError(t, err)

		created, ok := applied.FindFieldByName("created")
		require.True(t, ok)
		assert.Equal(t, tsStr, created.InitialDefault)
		assert.Equal(t, tsStr, created.WriteDefault)
		createdNs, ok := applied.FindFieldByName("created_ns")
		require.True(t, ok)
		assert.Equal(t, tsNsStr, createdNs.InitialDefault)
		assert.Equal(t, tsNsStr, createdNs.WriteDefault)
	})

	t.Run("UpdateColumn", func(t *testing.T) {
		applied, err := NewUpdateSchema(tbl.NewTransaction(), true, false).
			UpdateColumn([]string{"updated"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(ts)},
			}).
			UpdateColumn([]string{"updated_ns"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(tsNs)},
			}).
			Apply()
		require.NoError(t, err)

		updated, ok := applied.FindFieldByName("updated")
		require.True(t, ok)
		assert.Equal(t, tsStr, updated.WriteDefault)
		updatedNs, ok := applied.FindFieldByName("updated_ns")
		require.True(t, ok)
		assert.Equal(t, tsNsStr, updatedNs.WriteDefault)
	})

	t.Run("UnionByName", func(t *testing.T) {
		incoming := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			iceberg.NestedField{ID: 2, Name: "updated", Type: iceberg.PrimitiveTypes.TimestampTz, WriteDefault: ts},
			iceberg.NestedField{ID: 3, Name: "updated_ns", Type: iceberg.PrimitiveTypes.TimestampTzNs, WriteDefault: tsNs},
			iceberg.NestedField{
				ID: 4, Name: "created", Type: iceberg.PrimitiveTypes.TimestampTz,
				InitialDefault: ts, WriteDefault: ts,
			},
		)

		applied, err := NewUpdateSchema(tbl.NewTransaction(), true, false).UnionByNameWith(incoming).Apply()
		require.NoError(t, err)

		updated, ok := applied.FindFieldByName("updated")
		require.True(t, ok)
		assert.Equal(t, tsStr, updated.WriteDefault)
		updatedNs, ok := applied.FindFieldByName("updated_ns")
		require.True(t, ok)
		assert.Equal(t, tsNsStr, updatedNs.WriteDefault)
		created, ok := applied.FindFieldByName("created")
		require.True(t, ok)
		assert.Equal(t, tsStr, created.InitialDefault)
	})

	t.Run("rejects a timestamp_ns literal for a timestamptz column", func(t *testing.T) {
		_, err := NewUpdateSchema(tbl.NewTransaction(), true, false).
			AddColumn([]string{"created"}, iceberg.PrimitiveTypes.TimestampTz, "", false, iceberg.NewLiteral(tsNs)).
			Apply()
		require.ErrorContains(t, err, "default value type mismatch")
	})

	t.Run("rejects a timestamp literal for a timestamptz_ns column", func(t *testing.T) {
		_, err := NewUpdateSchema(tbl.NewTransaction(), true, false).
			AddColumn([]string{"created_ns"}, iceberg.PrimitiveTypes.TimestampTzNs, "", false, iceberg.NewLiteral(ts)).
			Apply()
		require.ErrorContains(t, err, "default value type mismatch")
	})

	t.Run("UpdateColumn rejects a timestamp_ns literal for a timestamptz column", func(t *testing.T) {
		_, err := NewUpdateSchema(tbl.NewTransaction(), true, false).
			UpdateColumn([]string{"updated"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(tsNs)},
			}).
			Apply()
		require.ErrorContains(t, err, "value of type timestamp_ns does not match column type timestamptz")
	})

	t.Run("UpdateColumn rejects a timestamp literal for a timestamptz_ns column", func(t *testing.T) {
		_, err := NewUpdateSchema(tbl.NewTransaction(), true, false).
			UpdateColumn([]string{"updated_ns"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(ts)},
			}).
			Apply()
		require.ErrorContains(t, err, "value of type timestamp does not match column type timestamptz_ns")
	})
}

func TestUnionByNamePromoteDecimalKeepsWiderWriteDefault(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "amount", Type: iceberg.MustDecimalTypeOf(9, 2), Required: true},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{
			ID: 1, Name: "amount", Type: iceberg.MustDecimalTypeOf(18, 2), Required: true,
			WriteDefault: "123456789.12",
		},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	require.NoError(t, err)

	amount, ok := applied.FindFieldByName("amount")
	require.True(t, ok)
	assert.Equal(t, iceberg.MustDecimalTypeOf(18, 2), amount.Type)
	assert.Equal(t, "123456789.12", amount.WriteDefault)
}

func TestUnionByNameAddedComplexColumnDefault(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	structType := func() iceberg.StructType {
		return iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false, InitialDefault: "00000"},
		)
	}

	valid := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{
			ID: 2, Name: "addr", Required: false, Type: structType(),
			InitialDefault: map[string]any{},
		},
	)
	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(valid).Apply()
	require.NoError(t, err)
	addr, ok := applied.FindFieldByName("addr")
	require.True(t, ok)
	assert.Equal(t, map[string]any{}, addr.InitialDefault)
	zip, ok := applied.FindFieldByName("addr.zip")
	require.True(t, ok)
	assert.Equal(t, "00000", zip.InitialDefault)

	invalid := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{
			ID: 2, Name: "addr", Required: false, Type: structType(),
			InitialDefault: "not-json",
		},
	)
	_, err = NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(invalid).Apply()
	require.ErrorContains(t, err, "must have null or empty JSON object initial-default")

	populated := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{
			ID: 2, Name: "addr", Required: false, Type: structType(),
			InitialDefault: map[string]any{"zip": "00000"},
		},
	)
	_, err = NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(populated).Apply()
	require.ErrorContains(t, err, "must have null or empty JSON object initial-default")
}

func TestUnionByNameCannotExtendStructAddedByPriorOp(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	extend := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "addr", Required: false, Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "zip", Type: iceberg.PrimitiveTypes.String, Required: false},
		)},
	)

	_, err := NewUpdateSchema(unionTxn(t, current), true, true).
		AddColumn([]string{"addr"}, iceberg.NewStructType(
			iceberg.NestedField{ID: 5, Name: "city", Type: iceberg.PrimitiveTypes.String, Required: false},
		), "", false, nil).
		UnionByNameWith(extend).
		Apply()
	require.ErrorContains(t, err, "cannot add column, name already exists: addr")
}

func TestUnionByNameMirroredSchemas(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 9, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 8, Name: "inner", Type: iceberg.PrimitiveTypes.String, Required: false},
		), Required: false},
		iceberg.NestedField{ID: 5, Name: "a", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 4, Name: "b", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	mirrored := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "inner", Type: iceberg.PrimitiveTypes.String, Required: false},
		), Required: false},
		iceberg.NestedField{ID: 3, Name: "a", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 4, Name: "b", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	txn := unionTxn(t, current)
	baseline := txn.meta.CurrentSchema().AsStruct()

	applied, err := NewUpdateSchema(txn, true, false).UnionByNameWith(mirrored).Apply()
	require.NoError(t, err)
	assert.Equal(t, baseline, applied.AsStruct(),
		"union operates by name; differing incoming field IDs must not cause changes")
}

func TestUnionByNameInvalidListElementTypeChange(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "vals", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.String, false), Required: false},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "vals", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Int64, false), Required: false},
	)

	_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
	assert.Error(t, err, "list<string> -> list<long> is not a valid promotion")
}

// Cross-kind changes must be rejected outright
func TestUnionByNameRejectsCrossKindChanges(t *testing.T) {
	cases := []struct {
		name        string
		existing    iceberg.NestedField
		incoming    iceberg.NestedField
		errContains string
	}{
		{
			name:        "list -> map",
			existing:    iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Int32, false), Required: false},
			incoming:    iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.PrimitiveTypes.Int32, false), Required: false},
			errContains: "cannot change column type",
		},
		{
			name: "struct -> list",
			existing: iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			), Required: false},
			incoming:    iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Int32, false), Required: false},
			errContains: "cannot change column type",
		},
		{
			name:     "map -> struct",
			existing: iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.PrimitiveTypes.Int32, false), Required: false},
			incoming: iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			), Required: false},
			errContains: "cannot change column type",
		},
		{
			name:     "primitive -> struct",
			existing: iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			incoming: iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			), Required: false},
			errContains: "cannot change column type",
		},
		{
			name: "struct -> primitive",
			existing: iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			), Required: false},
			incoming:    iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			errContains: "cannot change column type",
		},
		{
			name:        "list -> primitive",
			existing:    iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.String, false), Required: false},
			incoming:    iceberg.NestedField{ID: 1, Name: "c", Type: iceberg.PrimitiveTypes.String, Required: false},
			errContains: "cannot change column type",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			current := iceberg.NewSchema(1, tc.existing)
			incoming := iceberg.NewSchema(1, tc.incoming)

			_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.errContains)
		})
	}
}

func TestUnionByNameRejectsInvalidPromotions(t *testing.T) {
	cases := []struct {
		name     string
		existing iceberg.Type
		incoming iceberg.Type
	}{
		{"string -> binary", iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Binary},
		{"binary -> string", iceberg.PrimitiveTypes.Binary, iceberg.PrimitiveTypes.String},
		{"fixed[16] -> uuid", iceberg.MustFixedTypeOf(16), iceberg.PrimitiveTypes.UUID},
		{"decimal scale widening", iceberg.MustDecimalTypeOf(10, 1), iceberg.MustDecimalTypeOf(10, 2)},
		{"string -> int", iceberg.PrimitiveTypes.String, iceberg.PrimitiveTypes.Int32},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			current := iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "c", Type: tc.existing, Required: false},
			)
			incoming := iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "c", Type: tc.incoming, Required: false},
			)

			_, err := NewUpdateSchema(unionTxn(t, current), true, false).UnionByNameWith(incoming).Apply()
			require.Error(t, err)
			assert.Contains(t, err.Error(), "cannot change column type")
		})
	}
}

// Two sequential UnionByNameWith calls on the same UpdateSchema must both
// take effect when they contribute disjoint additions.
func TestUnionByNameSequentialCalls(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	first := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	// Note: second schema intentionally omits "name" so we don't retry an add
	// that is already staged.
	second := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: false},
	)

	applied, err := NewUpdateSchema(unionTxn(t, current), true, false).
		UnionByNameWith(first).
		UnionByNameWith(second).
		Apply()
	require.NoError(t, err)

	_, ok := applied.FindFieldByName("name")
	require.True(t, ok, "field added by first union must survive the second call")
	_, ok = applied.FindFieldByName("age")
	require.True(t, ok, "field added by second union must be present")
}

// A second UnionByNameWith that re-adds a field already staged by the first
// must error rather than silently double-add.
func TestUnionByNameRejectsOverlappingAdds(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	overlap := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	_, err := NewUpdateSchema(unionTxn(t, current), true, false).
		UnionByNameWith(overlap).
		UnionByNameWith(overlap).
		Apply()
	require.Error(t, err, "re-adding a field already pending must be rejected")
	assert.Contains(t, err.Error(), "name")
}

func TestRenameColumnDoesNotMutatePath(t *testing.T) {
	tbl := New([]string{"id"}, testMetadata, "", nil, nil)

	path := []string{"address", "city"}
	sc, err := NewUpdateSchema(tbl.NewTransaction(), true, false).
		RenameColumn(path, "town").
		UpdateColumn(path, ColumnUpdate{Doc: iceberg.Optional[string]{Valid: true, Val: "the town"}}).
		Apply()
	require.NoError(t, err)
	assert.Equal(t, []string{"address", "city"}, path)

	f, ok := sc.FindFieldByName("address.town")
	require.True(t, ok)
	assert.Equal(t, "the town", f.Doc)
}

func newNameMappingTestTable(t *testing.T, mapping string) (*Table, string) {
	t.Helper()

	dir := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
	)
	props := iceberg.Properties{}
	if mapping != "" {
		props[DefaultNameMappingKey] = mapping
	}
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir, props)
	require.NoError(t, err)

	tbl := New(Identifier{"default", "name_mapping"}, meta, dir+"/metadata/00000.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		&countingCatalog{metadata: meta},
	)

	return tbl, dir
}

func mappedNames(mapping iceberg.NameMapping, id int) []string {
	var names []string
	var visit func([]iceberg.MappedField)
	visit = func(fields []iceberg.MappedField) {
		for _, field := range fields {
			if field.FieldID != nil && *field.FieldID == id {
				names = append(names, field.Names...)
			}
			visit(field.Fields)
		}
	}
	visit(mapping)

	return names
}

// A schema update must keep the table's name mapping in step with the schema,
// as Java's SchemaUpdate and PyIceberg's UpdateSchema do, or files without
// field IDs cannot be read for added or renamed columns.
func TestUpdateSchemaUpdatesTableNameMapping(t *testing.T) {
	ctx := context.Background()
	tbl, _ := newNameMappingTestTable(t,
		`[{"field-id":1,"names":["id"]},{"field-id":2,"names":["data"]}]`)

	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpdateSchema(true, false).
		AddColumn([]string{"category"}, iceberg.PrimitiveTypes.String, "", false, nil).
		RenameColumn([]string{"data"}, "payload").
		Commit())
	tbl, err := txn.Commit(ctx)
	require.NoError(t, err)

	mapping := tbl.Metadata().NameMapping()
	require.NotNil(t, mapping)
	assert.Equal(t, []string{"id"}, mappedNames(mapping, 1))
	assert.Equal(t, []string{"data", "payload"}, mappedNames(mapping, 2))
	assert.Equal(t, []string{"category"}, mappedNames(mapping, 3))
}

// Without a name mapping property the update must not add one.
func TestUpdateSchemaWithoutNameMappingLeavesPropertyUnset(t *testing.T) {
	ctx := context.Background()
	tbl, _ := newNameMappingTestTable(t, "")

	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpdateSchema(true, false).
		AddColumn([]string{"category"}, iceberg.PrimitiveTypes.String, "", false, nil).
		Commit())
	tbl, err := txn.Commit(ctx)
	require.NoError(t, err)

	assert.NotContains(t, tbl.Metadata().Properties(), DefaultNameMappingKey)
}

// A mapping with no named entries is valid. A rename or delete must write it
// back as [] rather than null, which scans and add-files reject.
func TestUpdateSchemaKeepsEmptyNameMappingValid(t *testing.T) {
	rename := func(u *UpdateSchema) *UpdateSchema { return u.RenameColumn([]string{"data"}, "payload") }
	deleteData := func(u *UpdateSchema) *UpdateSchema { return u.DeleteColumn([]string{"data"}) }

	tests := []struct {
		name    string
		mapping string
		update  func(*UpdateSchema) *UpdateSchema
	}{
		{"empty mapping rename", `[]`, rename},
		{"empty mapping delete", `[]`, deleteData},
		{"empty names rename", `[{"field-id":1,"names":[]}]`, rename},
		{"empty names delete", `[{"field-id":1,"names":[]},{"field-id":2,"names":[]}]`, deleteData},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl, _ := newNameMappingTestTable(t, tt.mapping)

			txn := tbl.NewTransaction()
			require.NoError(t, tt.update(txn.UpdateSchema(true, false)).Commit())
			tbl, err := txn.Commit(context.Background())
			require.NoError(t, err)

			props := tbl.Metadata().Properties()
			assert.JSONEq(t, `[]`, props[DefaultNameMappingKey])
			require.NoError(t, validateNameMappingProperty(props, tbl.Metadata().NameMapping()))
		})
	}
}

// End to end: AddDataFilesByPath sets the name mapping, a column is added, and
// a later file without field IDs that carries the new column is added. Adding
// that file must succeed and the scan must read the new column from it.
func TestAddFilesAfterAddColumnReadsNewColumnByName(t *testing.T) {
	ctx := context.Background()
	tbl, dir := newNameMappingTestTable(t, "")
	fs := iceio.LocalFS{}

	writeParquet := func(path string, fields []arrow.Field, cols ...arrow.Array) {
		sc := arrow.NewSchema(fields, nil)
		rec := array.NewRecordBatch(sc, cols, int64(cols[0].Len()))
		defer rec.Release()
		arrTbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
		defer arrTbl.Release()

		fo, err := fs.Create(ctx, path)
		require.NoError(t, err)
		require.NoError(t, pqarrow.WriteTable(arrTbl, fo, arrTbl.NumRows(), nil, pqarrow.DefaultWriterProps()))
	}
	int32s := func(vals ...int32) arrow.Array {
		b := array.NewInt32Builder(memory.DefaultAllocator)
		defer b.Release()
		b.AppendValues(vals, nil)

		return b.NewArray()
	}
	strs := func(vals ...string) arrow.Array {
		b := array.NewStringBuilder(memory.DefaultAllocator)
		defer b.Release()
		b.AppendValues(vals, nil)

		return b.NewArray()
	}

	idField := arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int32}
	dataField := arrow.Field{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true}
	categoryField := arrow.Field{Name: "category", Type: arrow.BinaryTypes.String, Nullable: true}

	first := dir + "/data/first.parquet"
	writeParquet(first, []arrow.Field{idField, dataField}, int32s(1), strs("a"))
	txn := tbl.NewTransaction()
	require.NoError(t, txn.AddDataFilesByPath(ctx, []string{first}, nil, false))
	tbl, err := txn.Commit(ctx)
	require.NoError(t, err)
	require.Contains(t, tbl.Metadata().Properties(), DefaultNameMappingKey)

	txn = tbl.NewTransaction()
	require.NoError(t, txn.UpdateSchema(true, false).
		AddColumn([]string{"category"}, iceberg.PrimitiveTypes.String, "", false, nil).
		Commit())
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	second := dir + "/data/second.parquet"
	writeParquet(second, []arrow.Field{idField, dataField, categoryField}, int32s(2), strs("b"), strs("books"))
	txn = tbl.NewTransaction()
	require.NoError(t, txn.AddDataFilesByPath(ctx, []string{second}, nil, false))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	result, err := tbl.Scan(WithRowFilter(iceberg.EqualTo(iceberg.Reference("id"), int32(2)))).ToArrowTable(ctx)
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 1, result.NumRows())
	category := result.Column(result.Schema().FieldIndices("category")[0]).Data().Chunk(0).(*array.String)
	require.False(t, category.IsNull(0), "category was read as null")
	assert.Equal(t, "books", category.Value(0))
}

// A decimal default added by AddColumn must survive the metadata JSON round
// trip, so files written before the column existed still read the default
// after the table is reloaded.
func TestAddColumnDecimalDefaultSurvivesMetadataRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	tbl := New(Identifier{"default", "decimal_default"}, meta, dir+"/metadata/00000.json", fsF,
		&countingCatalog{metadata: meta})

	// A file written before the price column exists.
	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	ids := array.NewInt32Builder(memory.DefaultAllocator)
	defer ids.Release()
	ids.AppendValues([]int32{1}, nil)
	idArr := ids.NewArray()
	defer idArr.Release()
	rec := array.NewRecordBatch(arrSchema, []arrow.Array{idArr}, 1)
	defer rec.Release()
	arrTbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer arrTbl.Release()
	path := dir + "/data/before.parquet"
	fo, err := iceio.LocalFS{}.Create(ctx, path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(arrTbl, fo, arrTbl.NumRows(), nil, pqarrow.DefaultWriterProps()))

	txn := tbl.NewTransaction()
	require.NoError(t, txn.AddDataFilesByPath(ctx, []string{path}, nil, false))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	decimalType := iceberg.MustDecimalTypeOf(9, 2)
	price, err := iceberg.NewLiteral("14.20").To(decimalType)
	require.NoError(t, err)
	txn = tbl.NewTransaction()
	require.NoError(t, txn.UpdateSchema(true, false).
		AddColumn([]string{"price"}, decimalType, "", false, price).
		Commit())
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	// Reload the table from its metadata JSON, as a catalog would.
	metaJSON, err := json.Marshal(tbl.Metadata())
	require.NoError(t, err)
	reloaded, err := ParseMetadataBytes(metaJSON)
	require.NoError(t, err)
	field, ok := reloaded.CurrentSchema().FindFieldByName("price")
	require.True(t, ok)
	assert.Equal(t, "14.20", field.InitialDefault)
	assert.Equal(t, "14.20", field.WriteDefault)

	tbl = New(Identifier{"default", "decimal_default"}, reloaded, dir+"/metadata/00002.json", fsF,
		&countingCatalog{metadata: reloaded})
	result, err := tbl.Scan().ToArrowTable(ctx)
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 1, result.NumRows())
	prices := result.Column(result.Schema().FieldIndices("price")[0]).Data().Chunk(0).(*array.Decimal128)
	require.False(t, prices.IsNull(0))
	assert.Equal(t, "14.20", prices.Value(0).ToString(2))
}

func TestUpdateSchemaAddColumnRequiredNonPrimitive(t *testing.T) {
	newV3Table := func(t *testing.T) *Table {
		t.Helper()
		meta, err := NewMetadata(originalSchema, nil, UnsortedSortOrder, "", iceberg.Properties{
			PropertyFormatVersion: "3",
		})
		require.NoError(t, err)

		return New([]string{"id"}, meta, "", nil, nil)
	}

	requiredCases := []struct {
		name      string
		path      []string
		fieldType iceberg.Type
	}{
		{
			name:      "top-level required list",
			path:      []string{"labels"},
			fieldType: iceberg.NewListType(0, iceberg.PrimitiveTypes.String, false),
		},
		{
			name:      "top-level required map",
			path:      []string{"attrs"},
			fieldType: iceberg.NewMapType(0, iceberg.PrimitiveTypes.String, 0, iceberg.PrimitiveTypes.String, false),
		},
		{
			name: "top-level required struct",
			path: []string{"profile"},
			fieldType: iceberg.NewStructType(
				iceberg.NestedField{Name: "bio", Type: iceberg.PrimitiveTypes.String, Required: false},
			),
		},
		{
			name: "nested required struct",
			path: []string{"address", "meta"},
			fieldType: iceberg.NewStructType(
				iceberg.NestedField{Name: "code", Type: iceberg.PrimitiveTypes.String, Required: false},
			),
		},
		{
			name:      "nested required list",
			path:      []string{"address", "aliases"},
			fieldType: iceberg.NewListType(0, iceberg.PrimitiveTypes.String, false),
		},
		{
			name:      "top-level required variant",
			path:      []string{"payload"},
			fieldType: iceberg.VariantType{},
		},
		{
			name:      "top-level required primitive control",
			path:      []string{"score"},
			fieldType: iceberg.PrimitiveTypes.Int64,
		},
	}

	for _, tc := range requiredCases {
		t.Run("rejects "+tc.name+" without allowIncompatibleChanges", func(t *testing.T) {
			tbl := newV3Table(t)
			wantErr := "required field " + strings.Join(tc.path, ".") + " has no default value"

			_, err := NewUpdateSchema(tbl.NewTransaction(), true, false).
				AddColumn(tc.path, tc.fieldType, "", true, nil).
				Apply()
			require.Error(t, err)
			assert.ErrorContains(t, err, wantErr)

			err = NewUpdateSchema(tbl.NewTransaction(), true, false).
				AddColumn(tc.path, tc.fieldType, "", true, nil).
				Commit()
			require.Error(t, err)
			assert.ErrorContains(t, err, wantErr)
		})

		t.Run("allows "+tc.name+" with allowIncompatibleChanges", func(t *testing.T) {
			tbl := newV3Table(t)
			txn := tbl.NewTransaction()

			applied, err := NewUpdateSchema(txn, true, true).
				AddColumn(tc.path, tc.fieldType, "", true, nil).
				Apply()
			require.NoError(t, err)

			fullName := strings.Join(tc.path, ".")
			field, ok := applied.FindFieldByName(fullName)
			require.True(t, ok)
			assert.True(t, field.Required)

			require.NoError(t, NewUpdateSchema(txn, true, true).
				AddColumn(tc.path, tc.fieldType, "", true, nil).
				Commit())

			committedField, ok := txn.meta.CurrentSchema().FindFieldByName(fullName)
			require.True(t, ok)
			assert.True(t, committedField.Required)
		})
	}

	t.Run("allows optional struct with required child field without allowIncompatibleChanges", func(t *testing.T) {
		tbl := newV3Table(t)
		txn := tbl.NewTransaction()

		err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"profile"}, iceberg.NewStructType(
				iceberg.NestedField{Name: "uid", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			), "", false, nil).
			Commit()
		require.NoError(t, err)

		profile, ok := txn.meta.CurrentSchema().FindFieldByName("profile")
		require.True(t, ok)
		assert.False(t, profile.Required)

		uid, ok := txn.meta.CurrentSchema().FindFieldByName("profile.uid")
		require.True(t, ok)
		assert.True(t, uid.Required)
	})
}

func TestUpdateSchemaAddColumnVariant(t *testing.T) {
	newV3Table := func(t *testing.T, props iceberg.Properties) *Table {
		t.Helper()
		p := iceberg.Properties{PropertyFormatVersion: "3"}
		maps.Copy(p, props)
		meta, err := NewMetadata(originalSchema, nil, UnsortedSortOrder, "s3://bucket/table", p)
		require.NoError(t, err)

		return New([]string{"id"}, meta, "", nil, nil)
	}

	t.Run("adds optional top-level and nested variant columns in v3", func(t *testing.T) {
		nameMappingJSON, err := json.Marshal(originalSchema.NameMapping())
		require.NoError(t, err)

		tbl := newV3Table(t, iceberg.Properties{
			DefaultNameMappingKey: string(nameMappingJSON),
		})
		txn := tbl.NewTransaction()

		err = NewUpdateSchema(txn, true, false).
			AddColumn([]string{"payload"}, iceberg.VariantType{}, "top-level variant", false, nil).
			AddColumn([]string{"address", "extra"}, iceberg.VariantType{}, "nested variant", false, nil).
			Commit()
		require.NoError(t, err)

		meta, err := txn.meta.Build()
		require.NoError(t, err)

		payload, ok := meta.CurrentSchema().FindFieldByName("payload")
		require.True(t, ok)
		assert.Equal(t, 12, payload.ID)
		assert.Equal(t, iceberg.VariantType{}, payload.Type)
		assert.False(t, payload.Required)
		assert.Equal(t, "top-level variant", payload.Doc)

		extra, ok := meta.CurrentSchema().FindFieldByName("address.extra")
		require.True(t, ok)
		assert.Equal(t, 13, extra.ID)
		assert.Equal(t, iceberg.VariantType{}, extra.Type)
		assert.False(t, extra.Required)
		assert.Equal(t, "nested variant", extra.Doc)

		nm := meta.NameMapping()
		require.NotNil(t, nm)
		var foundPayload bool
		for _, mf := range nm {
			if mf.ID() == payload.ID {
				foundPayload = true
				assert.Equal(t, []string{"payload"}, mf.Names)
			}
		}
		assert.True(t, foundPayload)

		raw, err := json.Marshal(meta)
		require.NoError(t, err)
		roundTripped, err := ParseMetadataBytes(raw)
		require.NoError(t, err)

		rtPayload, ok := roundTripped.CurrentSchema().FindFieldByName("payload")
		require.True(t, ok)
		assert.Equal(t, iceberg.VariantType{}, rtPayload.Type)

		rtExtra, ok := roundTripped.CurrentSchema().FindFieldByName("address.extra")
		require.True(t, ok)
		assert.Equal(t, iceberg.VariantType{}, rtExtra.Type)
	})

	t.Run("rejects non-null default for variant column", func(t *testing.T) {
		var vb variant.Builder
		require.NoError(t, vb.Append("hello"))
		val, err := vb.Build()
		require.NoError(t, err)

		for _, tc := range []struct {
			name string
			lit  iceberg.Literal
		}{
			{"variant literal", iceberg.VariantLiteral(val)},
			{"string literal", iceberg.StringLiteral("hello")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tbl := newV3Table(t, nil)
				_, err := NewUpdateSchema(tbl.NewTransaction(), true, true).
					AddColumn([]string{"payload"}, iceberg.VariantType{}, "", false, tc.lit).
					Apply()
				require.Error(t, err)
				assert.ErrorContains(t, err, "default values are not supported for variant")
			})
		}
	})

	t.Run("rejects variant column on v2 table at commit", func(t *testing.T) {
		tbl := New([]string{"id"}, testMetadata, "", nil, nil)
		txn := tbl.NewTransaction()

		err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"payload"}, iceberg.VariantType{}, "", false, nil).
			Commit()
		require.Error(t, err)
		assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		assert.ErrorContains(t, err, "is not supported until v3")
	})
}

// Date and timestamp defaults added by AddColumn must survive the metadata
// JSON round trip. They are written as the spec's ISO-8601 strings, which
// Java requires, and must still be read, and filtered on, after a reload.
func TestAddColumnTemporalDefaultsSurviveMetadataRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	tbl := New(Identifier{"default", "temporal_default"}, meta, dir+"/metadata/00000.json", fsF,
		&countingCatalog{metadata: meta})

	// A file written before the date and timestamp columns exist.
	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	ids := array.NewInt32Builder(memory.DefaultAllocator)
	defer ids.Release()
	ids.AppendValues([]int32{1}, nil)
	idArr := ids.NewArray()
	defer idArr.Release()
	rec := array.NewRecordBatch(arrSchema, []arrow.Array{idArr}, 1)
	defer rec.Release()
	arrTbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
	defer arrTbl.Release()
	path := dir + "/data/before.parquet"
	fo, err := iceio.LocalFS{}.Create(ctx, path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(arrTbl, fo, arrTbl.NumRows(), nil, pqarrow.DefaultWriterProps()))

	txn := tbl.NewTransaction()
	require.NoError(t, txn.AddDataFilesByPath(ctx, []string{path}, nil, false))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	day, err := iceberg.NewLiteral("2017-11-16").To(iceberg.PrimitiveTypes.Date)
	require.NoError(t, err)
	ts, err := iceberg.NewLiteral("2017-11-16T22:31:08.123456").To(iceberg.PrimitiveTypes.Timestamp)
	require.NoError(t, err)
	txn = tbl.NewTransaction()
	require.NoError(t, txn.UpdateSchema(true, false).
		AddColumn([]string{"day"}, iceberg.PrimitiveTypes.Date, "", false, day).
		AddColumn([]string{"ts"}, iceberg.PrimitiveTypes.Timestamp, "", false, ts).
		Commit())
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	// Reload the table from its metadata JSON, as a catalog would.
	metaJSON, err := json.Marshal(tbl.Metadata())
	require.NoError(t, err)
	reloaded, err := ParseMetadataBytes(metaJSON)
	require.NoError(t, err)
	assert.True(t, tbl.Schema().Equals(reloaded.CurrentSchema()),
		"schema before the round trip: %v, after: %v", tbl.Schema().Fields(), reloaded.CurrentSchema().Fields())
	dayField, ok := reloaded.CurrentSchema().FindFieldByName("day")
	require.True(t, ok)
	assert.Equal(t, "2017-11-16", dayField.InitialDefault)
	assert.Equal(t, "2017-11-16", dayField.WriteDefault)
	tsField, ok := reloaded.CurrentSchema().FindFieldByName("ts")
	require.True(t, ok)
	assert.Equal(t, "2017-11-16T22:31:08.123456", tsField.InitialDefault)
	assert.Equal(t, "2017-11-16T22:31:08.123456", tsField.WriteDefault)

	tbl = New(Identifier{"default", "temporal_default"}, reloaded, dir+"/metadata/00002.json", fsF,
		&countingCatalog{metadata: reloaded})
	result, err := tbl.Scan(WithRowFilter(iceberg.EqualTo(iceberg.Reference("day"), day.(iceberg.DateLiteral).Value()))).
		ToArrowTable(ctx)
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 1, result.NumRows())
	days := result.Column(result.Schema().FieldIndices("day")[0]).Data().Chunk(0).(*array.Date32)
	assert.Equal(t, arrow.Date32(day.(iceberg.DateLiteral).Value()), days.Value(0))
	stamps := result.Column(result.Schema().FieldIndices("ts")[0]).Data().Chunk(0).(*array.Timestamp)
	assert.Equal(t, arrow.Timestamp(ts.(iceberg.TimestampLiteral).Value()), stamps.Value(0))
}

func TestExpandedDateDefaultsAfterSchemaEvolution(t *testing.T) {
	ctx := context.Background()
	dir := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, dir,
		iceberg.Properties{PropertyFormatVersion: "3"})
	require.NoError(t, err)
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	tbl := New(Identifier{"default", "expanded_date"}, meta, dir+"/metadata/00000.json", fsF,
		&countingCatalog{metadata: meta})

	writeRows := func(path string, ids []int32, future, past []arrow.Date32) {
		fields := []arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}
		idBuilder := array.NewInt32Builder(memory.DefaultAllocator)
		defer idBuilder.Release()
		idBuilder.AppendValues(ids, nil)
		columns := []arrow.Array{idBuilder.NewArray()}
		defer columns[0].Release()
		if future != nil {
			for i, values := range [][]arrow.Date32{future, past} {
				name := []string{"future", "past"}[i]
				fields = append(fields, arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Date32, Nullable: true})
				builder := array.NewDate32Builder(memory.DefaultAllocator)
				builder.AppendValues(values, nil)
				col := builder.NewArray()
				builder.Release()
				defer col.Release()
				columns = append(columns, col)
			}
		}
		arrSchema := arrow.NewSchema(fields, nil)
		rec := array.NewRecordBatch(arrSchema, columns, int64(len(ids)))
		defer rec.Release()
		arrTbl := array.NewTableFromRecords(arrSchema, []arrow.RecordBatch{rec})
		defer arrTbl.Release()
		fo, err := iceio.LocalFS{}.Create(ctx, path)
		require.NoError(t, err)
		require.NoError(t, pqarrow.WriteTable(arrTbl, fo, arrTbl.NumRows(), nil, pqarrow.DefaultWriterProps()))
	}

	oldPath := dir + "/data/old.parquet"
	writeRows(oldPath, []int32{1, 2}, nil, nil)
	txn := tbl.NewTransaction()
	require.NoError(t, txn.AddDataFilesByPath(ctx, []string{oldPath}, nil, false))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	txn = tbl.NewTransaction()
	require.NoError(t, txn.UpdateSchema(true, false).
		AddColumn([]string{"future"}, iceberg.PrimitiveTypes.Date, "", false, iceberg.DateLiteral(2932897)).
		AddColumn([]string{"past"}, iceberg.PrimitiveTypes.Date, "", false, iceberg.DateLiteral(-719893)).Commit())
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	newPath := dir + "/data/new.parquet"
	writeRows(newPath, []int32{3, 4}, []arrow.Date32{2932897, 0}, []arrow.Date32{0, -719893})
	txn = tbl.NewTransaction()
	require.NoError(t, txn.AddDataFilesByPath(ctx, []string{newPath}, nil, false))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	raw, err := json.Marshal(tbl.Metadata())
	require.NoError(t, err)
	reloaded, err := ParseMetadataBytes(raw)
	require.NoError(t, err)
	tbl = New(Identifier{"default", "expanded_date"}, reloaded, dir+"/metadata/00003.json", fsF,
		&countingCatalog{metadata: reloaded})

	for _, tt := range []struct {
		field, value string
		ids          []int32
	}{
		{"future", "+10000-01-01", []int32{1, 2, 3}},
		{"past", "-0001-01-01", []int32{1, 2, 4}},
	} {
		t.Run(tt.field, func(t *testing.T) {
			result, err := tbl.Scan(WithRowFilter(iceberg.EqualTo(iceberg.Reference(tt.field), tt.value))).ToArrowTable(ctx)
			require.NoError(t, err)
			defer result.Release()
			var ids []int32
			for _, chunk := range result.Column(result.Schema().FieldIndices("id")[0]).Data().Chunks() {
				id := chunk.(*array.Int32)
				for i := range id.Len() {
					ids = append(ids, id.Value(i))
				}
			}
			slices.Sort(ids)
			require.Equal(t, tt.ids, ids)
			for _, chunk := range result.Column(result.Schema().FieldIndices(tt.field)[0]).Data().Chunks() {
				for i := range chunk.Len() {
					value := chunk.(*array.Date32).Value(i)
					if tt.field == "future" {
						require.Equal(t, arrow.Date32(2932897), value)
					} else {
						require.Equal(t, arrow.Date32(-719893), value)
					}
				}
			}
		})
	}
}
