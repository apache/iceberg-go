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
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
