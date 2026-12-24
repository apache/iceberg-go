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
	"slices"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type nonComparableTransform struct {
	iceberg.IdentityTransform
	// values makes this transform non-comparable, which would have panicked with ==.
	values []int
}

func (t nonComparableTransform) Equals(other iceberg.Transform) bool {
	o, ok := other.(nonComparableTransform)

	return ok && slices.Equal(t.values, o.values)
}

func TestPartitionSpec(t *testing.T) {
	assert.Equal(t, 999, iceberg.UnpartitionedSpec.LastAssignedFieldID())

	bucket := iceberg.BucketTransform{NumBuckets: 4}
	idField1 := iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1001, Name: "id", Transform: bucket,
	}
	spec1 := iceberg.NewPartitionSpec(idField1)

	assert.Zero(t, spec1.ID())
	assert.Equal(t, 1, spec1.NumFields())
	assert.True(t, idField1.Equals(spec1.Field(0)))
	assert.NotEqual(t, idField1, spec1)
	assert.False(t, spec1.IsUnpartitioned())
	assert.True(t, spec1.CompatibleWith(&spec1))
	assert.True(t, spec1.Equals(spec1))
	assert.Equal(t, 1001, spec1.LastAssignedFieldID())
	assert.Equal(t, "[\n\t1001: id: bucket[4](3)\n]", spec1.String())

	// only differs by PartitionField FieldID
	idField2 := iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1002, Name: "id", Transform: bucket,
	}
	spec2 := iceberg.NewPartitionSpec(idField2)

	assert.False(t, spec1.Equals(spec2))
	assert.True(t, spec1.CompatibleWith(&spec2))
	assert.True(t, idField1.Equals(spec1.FieldsBySourceID(3)[0]))
	assert.Empty(t, spec1.FieldsBySourceID(1925))

	spec3 := iceberg.NewPartitionSpec(idField1, idField2)
	assert.False(t, spec1.CompatibleWith(&spec3))
	assert.Equal(t, 1002, spec3.LastAssignedFieldID())
}

func TestPartitionSpecFieldGettersReturnCopies(t *testing.T) {
	transform := &iceberg.BucketTransform{NumBuckets: 16}
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1, 2}, FieldID: 1000, Name: "multi", Transform: transform,
	})
	transform.NumBuckets = 32

	field := spec.Field(0)
	field.SourceIDs[0] = 99
	field.Transform.(*iceberg.BucketTransform).NumBuckets = 64

	for _, iterField := range spec.Fields() {
		iterField.SourceIDs[0] = 98
		iterField.Transform.(*iceberg.BucketTransform).NumBuckets = 128
	}

	bySource := spec.FieldsBySourceID(1)
	bySource[0].SourceIDs[0] = 97
	bySource[0].Transform.(*iceberg.BucketTransform).NumBuckets = 256

	assert.Equal(t, []int{1, 2}, spec.Field(0).SourceIDs)
	assert.Equal(t, 16, spec.Field(0).Transform.(*iceberg.BucketTransform).NumBuckets)
	assert.Len(t, spec.FieldsBySourceID(1), 1)
	assert.Nil(t, spec.FieldsBySourceID(99))
}

func TestNewPartitionSpecIDCopiesFields(t *testing.T) {
	sourceIDs := []int{1}
	fields := make([]iceberg.PartitionField, 1)
	fields[0] = iceberg.PartitionField{
		SourceIDs: sourceIDs,
		FieldID:   1000,
		Name:      "id",
		Transform: iceberg.IdentityTransform{},
	}

	spec := iceberg.NewPartitionSpecID(7, fields...)

	fields[0].FieldID = 2000
	fields[0].Name = "updated"
	fields[0].SourceIDs[0] = 2

	restored := spec.Field(0)
	assert.Equal(t, 1000, restored.FieldID)
	assert.Equal(t, "id", restored.Name)
	assert.Equal(t, []int{1}, restored.SourceIDs)
}

func TestPartitionSpecCompatibleWithUsesTransformEquals(t *testing.T) {
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1001, Name: "id",
		Transform: nonComparableTransform{values: []int{1, 2}},
	})
	sameTransformSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1002, Name: "id",
		Transform: nonComparableTransform{values: []int{1, 2}},
	})
	differentTransformSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1003, Name: "id",
		Transform: nonComparableTransform{values: []int{2, 3}},
	})

	require.NotPanics(t, func() {
		assert.True(t, spec.CompatibleWith(&sameTransformSpec))
		assert.False(t, spec.CompatibleWith(&differentTransformSpec))
	})

	tests := []struct {
		name       string
		left       iceberg.Transform
		right      iceberg.Transform
		compatible bool
	}{
		{
			name:       "identical bucket transforms are compatible",
			left:       iceberg.BucketTransform{NumBuckets: 16},
			right:      iceberg.BucketTransform{NumBuckets: 16},
			compatible: true,
		},
		{
			name:       "different bucket transforms are incompatible",
			left:       iceberg.BucketTransform{NumBuckets: 16},
			right:      iceberg.BucketTransform{NumBuckets: 32},
			compatible: false,
		},
		{
			name:       "identical truncate transforms are compatible",
			left:       iceberg.TruncateTransform{Width: 4},
			right:      iceberg.TruncateTransform{Width: 4},
			compatible: true,
		},
		{
			name:       "different truncate transforms are incompatible",
			left:       iceberg.TruncateTransform{Width: 4},
			right:      iceberg.TruncateTransform{Width: 8},
			compatible: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			left := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{1}, FieldID: 1001, Name: "id", Transform: tt.left,
			})
			right := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{1}, FieldID: 1002, Name: "id", Transform: tt.right,
			})

			assert.Equal(t, tt.compatible, left.CompatibleWith(&right))
		})
	}
}

func TestPartitionSpecRejectsInvalidBucketTransform(t *testing.T) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:   1,
		Name: "id",
		Type: iceberg.PrimitiveTypes.Int32,
	})

	_, err := iceberg.NewPartitionSpecOpts(
		iceberg.AddPartitionFieldBySourceID(1, "id_bucket", iceberg.BucketTransform{NumBuckets: 0}, schema, nil),
	)

	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "numBuckets > 0")
}

func TestPartitionSpecRejectsVariantSource(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "v", Type: iceberg.VariantType{}},
	)

	_, err := iceberg.NewPartitionSpecOpts(
		iceberg.AddPartitionFieldBySourceID(1, "v_p", iceberg.IdentityTransform{}, schema, nil),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "cannot partition by")
}

func TestPartitionSpecRejectsNegativeSpecID(t *testing.T) {
	_, err := iceberg.NewPartitionSpecOpts(iceberg.WithSpecID(-1))

	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
	require.ErrorContains(t, err, "spec id must be non-negative: -1")
}

func TestPartitionSpecRejectsInvalidTruncateTransform(t *testing.T) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:   1,
		Name: "id",
		Type: iceberg.PrimitiveTypes.Int32,
	})

	_, err := iceberg.NewPartitionSpecOpts(
		iceberg.AddPartitionFieldBySourceID(1, "id_truncate", iceberg.TruncateTransform{Width: 0}, schema, nil),
	)

	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "width > 0")
}

func TestPartitionSpec_MarshalTextRejectsInvalidBucketTransform(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1},
			FieldID:   1000,
			Name:      "bad_bucket",
			Transform: iceberg.BucketTransform{NumBuckets: 0},
		},
	)

	_, err := json.Marshal(spec)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "numBuckets > 0")
}

func TestPartitionSpec_MarshalTextRejectsInvalidTruncateTransform(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1},
			FieldID:   1000,
			Name:      "bad_truncate",
			Transform: iceberg.TruncateTransform{Width: 0},
		},
	)

	_, err := json.Marshal(spec)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "width > 0")
}

// A v3 table may use a partition transform this implementation doesn't know.
// Readers must load it and preserve it on write, ignoring it when filtering.
func TestPartitionFieldUnknownTransformRoundTrip(t *testing.T) {
	jsonData := `
	{
		"source-id": 1,
		"field-id": 1000,
		"transform": "custom_transform[42]",
		"name": "id_custom"
	}`
	var field iceberg.PartitionField
	err := json.Unmarshal([]byte(jsonData), &field)
	require.NoError(t, err)

	_, ok := field.Transform.(iceberg.UnknownTransform)
	require.True(t, ok, "unknown transform should parse to UnknownTransform")
	assert.Equal(t, "custom_transform[42]", field.Transform.String())

	data, err := json.Marshal(field)
	require.NoError(t, err)
	assert.JSONEq(t, jsonData, string(data))
}

// Building a spec tolerates unknown transforms, matching Java's PartitionSpec
// builder. Rejection happens later, only when evolving such a spec.
func TestPartitionSpecAcceptsUnknownTransform(t *testing.T) {
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:   1,
		Name: "id",
		Type: iceberg.PrimitiveTypes.Int32,
	})

	unknown, err := iceberg.ParseTransform("custom_transform[42]")
	require.NoError(t, err)

	spec, err := iceberg.NewPartitionSpecOpts(
		iceberg.AddPartitionFieldBySourceID(1, "id_custom", unknown, schema, nil),
	)
	require.NoError(t, err)

	_, ok := spec.Field(0).Transform.(iceberg.UnknownTransform)
	assert.True(t, ok)
}

func TestUnpartitionedWithVoidField(t *testing.T) {
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1001, Name: "void", Transform: iceberg.VoidTransform{},
	})

	assert.True(t, spec.IsUnpartitioned())

	pointerSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1001, Name: "void", Transform: &iceberg.VoidTransform{},
	})

	assert.True(t, pointerSpec.IsUnpartitioned())

	spec2 := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1001, Name: "void", Transform: iceberg.VoidTransform{},
	}, iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1002, Name: "bucket", Transform: iceberg.BucketTransform{NumBuckets: 2},
	})

	assert.False(t, spec2.IsUnpartitioned())
}

func TestSerializeUnpartitionedSpec(t *testing.T) {
	data, err := json.Marshal(iceberg.UnpartitionedSpec)
	require.NoError(t, err)

	assert.JSONEq(t, `{"spec-id": 0, "fields": []}`, string(data))
	assert.True(t, iceberg.UnpartitionedSpec.IsUnpartitioned())
}

func TestSerializePartitionSpec(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.TruncateTransform{Width: 19}, Name: "str_truncate",
		},
		iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001,
			Transform: iceberg.BucketTransform{NumBuckets: 25}, Name: "int_bucket",
		},
	)

	data, err := json.Marshal(spec)
	require.NoError(t, err)

	assert.JSONEq(t, `{
		"spec-id": 3,
		"fields": [
			{
				"source-id": 1,
				"field-id": 1000,
				"transform": "truncate[19]",
				"name": "str_truncate"
			},
			{
				"source-id": 2,
				"field-id": 1001,
				"transform": "bucket[25]",
				"name": "int_bucket"
			}
		]
	}`, string(data))

	var outspec iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal(data, &outspec))

	assert.True(t, spec.Equals(outspec))
}

func TestDeserializePartitionSpecRequiresTopLevelFields(t *testing.T) {
	t.Run("missing spec id defaults to initial id", func(t *testing.T) {
		spec := iceberg.NewPartitionSpecID(7)
		require.NoError(t, json.Unmarshal([]byte(`{"fields": []}`), &spec))
		assert.Equal(t, iceberg.InitialPartitionSpecID, spec.ID())
		assert.Zero(t, spec.NumFields())
	})

	for _, tt := range []struct {
		name string
		data string
	}{
		{name: "null spec id", data: `{"spec-id": null, "fields": []}`},
		{name: "missing fields", data: `{"spec-id": 3}`},
		{name: "null fields", data: `{"spec-id": 3, "fields": null}`},
		{name: "non-array fields", data: `{"spec-id": 3, "fields": {}}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := iceberg.NewPartitionSpecID(7)
			err := json.Unmarshal([]byte(tt.data), &spec)
			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
			assert.Equal(t, 7, spec.ID())
			assert.Zero(t, spec.NumFields())
		})
	}
}

func TestDeserializePartitionSpecWrapsMalformedJSON(t *testing.T) {
	for _, data := range []string{`[]`, `{"fields": [1]}`} {
		t.Run(data, func(t *testing.T) {
			var spec iceberg.PartitionSpec
			err := json.Unmarshal([]byte(data), &spec)
			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
		})
	}
}

func TestDeserializePartitionSpecWithoutFieldIDs(t *testing.T) {
	data := []byte(`{
		"spec-id": 3,
		"fields": [
			{"source-id": 1, "transform": "identity", "name": "id"},
			{"source-id": 2, "transform": "bucket[16]", "name": "data_bucket"}
		]
	}`)

	var spec iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal(data, &spec))
	require.Equal(t, 1000, spec.Field(0).FieldID)
	require.Equal(t, 1001, spec.Field(1).FieldID)
}

func TestDeserializePartitionSpecWithPartiallyMissingFieldIDs(t *testing.T) {
	data := []byte(`{
		"spec-id": 3,
		"fields": [
			{"source-id": 1, "field-id": 1000, "transform": "identity", "name": "id"},
			{"source-id": 2, "transform": "bucket[16]", "name": "data_bucket"}
		]
	}`)

	var spec iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal(data, &spec))
	require.Equal(t, 1000, spec.Field(0).FieldID)
	require.Equal(t, 1001, spec.Field(1).FieldID)
}

func TestDeserializePartitionSpecAssignsAfterExistingFieldIDs(t *testing.T) {
	data := []byte(`{
		"spec-id": 3,
		"fields": [
			{"source-id": 1, "transform": "identity", "name": "id"},
			{"source-id": 2, "field-id": 1001, "transform": "bucket[16]", "name": "data_bucket"}
		]
	}`)

	var spec iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal(data, &spec))
	require.Equal(t, 1002, spec.Field(0).FieldID)
	require.Equal(t, 1001, spec.Field(1).FieldID)
}

func TestDeserializePartitionSpecWithNullFieldID(t *testing.T) {
	data := []byte(`{
		"spec-id": 3,
		"fields": [
			{"source-id": 1, "field-id": null, "transform": "identity", "name": "id"}
		]
	}`)

	var spec iceberg.PartitionSpec
	err := json.Unmarshal(data, &spec)
	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
	require.ErrorContains(t, err, "partition field ID cannot be null")
}

func TestPartitionType(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.TruncateTransform{Width: 19}, Name: "str_truncate",
		},
		iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001,
			Transform: iceberg.BucketTransform{NumBuckets: 25}, Name: "int_bucket",
		},
		iceberg.PartitionField{
			SourceIDs: []int{3}, FieldID: 1002,
			Transform: iceberg.IdentityTransform{}, Name: "bool_identity",
		},
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1003,
			Transform: iceberg.VoidTransform{}, Name: "str_void",
		},
	)

	expected := iceberg.NewStructType(
		iceberg.NestedField{ID: 1000, Name: "str_truncate", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 1001, Name: "int_bucket", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 1002, Name: "bool_identity", Type: iceberg.PrimitiveTypes.Bool},
		iceberg.NestedField{ID: 1003, Name: "str_void", Type: iceberg.PrimitiveTypes.String},
	)
	actual := spec.PartitionType(tableSchemaSimple)
	assert.Truef(t, expected.Equals(actual), "expected: %s, got: %s", expected, actual)

	droppedSourceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 2, Name: "int", Type: iceberg.PrimitiveTypes.Int32},
	)
	expectedWithDroppedSources := iceberg.NewStructType(
		iceberg.NestedField{ID: 1000, Name: "str_truncate", Type: iceberg.UnknownType{}},
		iceberg.NestedField{ID: 1001, Name: "int_bucket", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 1002, Name: "bool_identity", Type: iceberg.UnknownType{}},
		iceberg.NestedField{ID: 1003, Name: "str_void", Type: iceberg.UnknownType{}},
	)
	actual = spec.PartitionType(droppedSourceSchema)
	assert.Truef(t, expectedWithDroppedSources.Equals(actual),
		"expected: %s, got: %s", expectedWithDroppedSources, actual)
}

func TestPartitionTypePreservesFieldOrderAndResultTypes(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "record", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "nested", Type: iceberg.Int64Type{}, Required: true},
		)},
		iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.TimestampTzNsType{}, Required: true},
		iceberg.NestedField{ID: 4, Name: "amount", Type: iceberg.MustDecimalTypeOf(12, 2)},
	)
	unknown, err := iceberg.ParseTransform("custom_transform[42]")
	require.NoError(t, err)

	fields := []iceberg.PartitionField{
		{SourceIDs: []int{2}, FieldID: 1007, Name: "nested", Transform: iceberg.IdentityTransform{}},
		{SourceIDs: []int{3}, FieldID: 1001, Name: "ts", Transform: iceberg.IdentityTransform{}},
		{SourceIDs: []int{4}, FieldID: 1006, Name: "amount", Transform: iceberg.TruncateTransform{Width: 10}},
		{SourceIDs: []int{99}, FieldID: 1002, Name: "missing_bucket", Transform: iceberg.BucketTransform{NumBuckets: 16}},
		{SourceIDs: []int{99}, FieldID: 1005, Name: "missing_day", Transform: iceberg.DayTransform{}},
		{SourceIDs: []int{99}, FieldID: 1003, Name: "missing_identity", Transform: iceberg.IdentityTransform{}},
		{SourceIDs: []int{0}, FieldID: 1004, Name: "void", Transform: iceberg.VoidTransform{}},
		{SourceIDs: []int{99}, FieldID: 1000, Name: "custom", Transform: unknown},
	}
	spec := iceberg.NewPartitionSpec(fields...)

	want := []iceberg.NestedField{
		{ID: 1007, Name: "nested", Type: iceberg.Int64Type{}},
		{ID: 1001, Name: "ts", Type: iceberg.TimestampTzNsType{}},
		{ID: 1006, Name: "amount", Type: iceberg.MustDecimalTypeOf(12, 2)},
		{ID: 1002, Name: "missing_bucket", Type: iceberg.Int32Type{}},
		{ID: 1005, Name: "missing_day", Type: iceberg.DateType{}},
		{ID: 1003, Name: "missing_identity", Type: iceberg.UnknownType{}},
		{ID: 1004, Name: "void", Type: iceberg.UnknownType{}},
		{ID: 1000, Name: "custom", Type: iceberg.StringType{}},
	}
	require.Equal(t, want, spec.PartitionType(schema).Fields())

	for i, field := range fields {
		require.True(t, field.Equals(spec.Field(i)))
	}
}

func TestPartitionTypeResolvesEachSchema(t *testing.T) {
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "value", Transform: iceberg.IdentityTransform{},
	})
	schemas := []*iceberg.Schema{
		iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "value", Type: iceberg.StringType{}}),
		iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "value", Type: iceberg.Int64Type{}}),
		iceberg.NewSchema(0),
	}
	types := []iceberg.Type{iceberg.StringType{}, iceberg.Int64Type{}, iceberg.UnknownType{}}
	for range 2 {
		for i, schema := range schemas {
			require.Equal(t, []iceberg.NestedField{
				{ID: 1000, Name: "value", Type: types[i]},
			}, spec.PartitionType(schema).Fields())
		}
	}
}

func TestPartitionTypeUnpartitioned(t *testing.T) {
	for _, spec := range []iceberg.PartitionSpec{{}, iceberg.NewPartitionSpec()} {
		partitionType := spec.PartitionType(nil)
		require.NotNil(t, partitionType)
		require.NotNil(t, partitionType.Fields())
		require.Empty(t, partitionType.Fields())
	}
}

type partitionRecord []any

func (p partitionRecord) Size() int            { return len(p) }
func (p partitionRecord) Get(pos int) any      { return p[pos] }
func (p partitionRecord) Set(pos int, val any) { p[pos] = val }

func TestPartitionToPathExpandedDates(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "future", Type: iceberg.PrimitiveTypes.Date},
		iceberg.NestedField{ID: 2, Name: "past", Type: iceberg.PrimitiveTypes.Date},
	)
	spec := iceberg.NewPartitionSpecID(0,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "future"},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Transform: iceberg.DayTransform{}, Name: "past"},
	)
	require.Equal(t, "future=%2B10000-01-01/past=-0001-01-01",
		spec.PartitionToPath(partitionRecord{iceberg.Date(2932897), int32(-719893)}, schema))
}

func TestPartitionSpecToPath(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "str", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "other_str", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "int", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.TruncateTransform{Width: 19}, Name: "my#str%bucket",
		},
		iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001,
			Transform: iceberg.IdentityTransform{}, Name: "other str+bucket",
		},
		iceberg.PartitionField{
			SourceIDs: []int{3}, FieldID: 1002,
			Transform: iceberg.BucketTransform{NumBuckets: 25}, Name: "my!int:bucket",
		})

	record := partitionRecord{"my+str", "( )", int32(10)}
	// both partition field names and values should be URL encoded, with spaces
	// mapping to plus signs, to match Java behavior:
	// https://github.com/apache/iceberg/blob/ca3db931b0f024f0412084751ac85dd4ef2da7e7/api/src/main/java/org/apache/iceberg/PartitionSpec.java#L198-L204
	assert.Equal(t, "my%23str%25bucket=my%2Bstr/other+str%2Bbucket=%28+%29/my%21int%3Abucket=10",
		spec.PartitionToPath(record, schema))
}

func TestPartitionSpecToPathWithDroppedLeadingSourceColumn(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool},
	)

	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.IdentityTransform{}, Name: "foo",
		},
		iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001,
			Transform: iceberg.IdentityTransform{}, Name: "bar",
		},
		iceberg.PartitionField{
			SourceIDs: []int{3}, FieldID: 1002,
			Transform: iceberg.IdentityTransform{}, Name: "baz",
		},
	)

	record := partitionRecord{nil, int32(7), true}
	assert.Equal(t, "foo=null/bar=7/baz=true", spec.PartitionToPath(record, schema))
}

// An unknown transform renders the partition value, so two different values
// must not collapse to the same path -- that path string is the writer key.
func TestPartitionSpecToPathUnknownTransform(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	unknown, err := iceberg.ParseTransform("custom_transform[42]")
	require.NoError(t, err)

	spec := iceberg.NewPartitionSpecID(3, iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Transform: unknown, Name: "custom",
	})

	assert.Equal(t, "custom=1", spec.PartitionToPath(partitionRecord{int32(1)}, schema))
	assert.Equal(t, "custom=2", spec.PartitionToPath(partitionRecord{int32(2)}, schema))
	assert.Equal(t, "custom=null", spec.PartitionToPath(partitionRecord{nil}, schema))
}

func TestGetPartitionFieldName(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "str", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "int", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp})

	tests := []struct {
		field        iceberg.PartitionField
		expectedName string
	}{
		{
			field:        iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "foo"},
			expectedName: "foo",
		},
		{
			field:        iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: ""},
			expectedName: "str",
		},
		{
			field:        iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Transform: iceberg.BucketTransform{NumBuckets: 7}, Name: ""},
			expectedName: "int_bucket_7",
		},
		{
			field:        iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1002, Transform: iceberg.TruncateTransform{Width: 19}, Name: ""},
			expectedName: "int_trunc_19",
		},
		{
			field:        iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1003, Transform: iceberg.VoidTransform{}, Name: ""},
			expectedName: "ts_null",
		},
		{
			field:        iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1004, Transform: iceberg.YearTransform{}, Name: ""},
			expectedName: "ts_year",
		},
		{
			field:        iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1004, Transform: iceberg.MonthTransform{}, Name: ""},
			expectedName: "ts_month",
		},
		{
			field:        iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1004, Transform: iceberg.DayTransform{}, Name: ""},
			expectedName: "ts_day",
		},
		{
			field:        iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1004, Transform: iceberg.HourTransform{}, Name: ""},
			expectedName: "ts_hour",
		},
	}

	for _, test := range tests {
		t.Run(test.field.Transform.String(), func(t *testing.T) {
			name, err := iceberg.GeneratePartitionFieldName(schema, test.field)
			assert.NoError(t, err)
			assert.Equal(t, test.expectedName, name)
		})
	}
}

// Generating a name would embed the transform's brackets, so an unknown
// transform needs an explicit one.
func TestGetPartitionFieldNameUnknownTransform(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	unknown, err := iceberg.ParseTransform("custom_transform[42]")
	require.NoError(t, err)

	_, err = iceberg.GeneratePartitionFieldName(schema,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Transform: unknown})
	require.ErrorIs(t, err, iceberg.ErrInvalidTransform)

	name, err := iceberg.GeneratePartitionFieldName(schema,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Transform: unknown, Name: "custom"})
	require.NoError(t, err)
	assert.Equal(t, "custom", name)
}

func TestPartitionFieldUnmarshalJSON(t *testing.T) {
	t.Run("unmarshal with source-id", func(t *testing.T) {
		jsonData := `
		{
			"source-id": 1,
			"field-id": 1000,
			"transform": "truncate[19]",
			"name": "str_truncate"
		}`
		var field iceberg.PartitionField
		err := json.Unmarshal([]byte(jsonData), &field)
		require.NoError(t, err)
		assert.Equal(t, 1, field.FirstSourceID())
		assert.Equal(t, 1000, field.FieldID)
		assert.Equal(t, "str_truncate", field.Name)
		assert.Equal(t, iceberg.TruncateTransform{Width: 19}, field.Transform)
	})

	t.Run("unmarshal with source-ids", func(t *testing.T) {
		jsonData := `
		{
			"source-ids": [2],
			"field-id": 1001,
			"transform": "bucket[25]",
			"name": "int_bucket"
		}`
		var field iceberg.PartitionField
		err := json.Unmarshal([]byte(jsonData), &field)
		require.NoError(t, err)
		assert.Equal(t, 2, field.FirstSourceID())
		assert.Equal(t, 1001, field.FieldID)
		assert.Equal(t, "int_bucket", field.Name)
		assert.Equal(t, iceberg.BucketTransform{NumBuckets: 25}, field.Transform)

		data, err := json.Marshal(field)
		require.NoError(t, err)
		assert.Contains(t, string(data), `"source-id":2`)
		assert.NotContains(t, string(data), `"source-ids"`)
	})

	t.Run("unmarshal with multiple source-ids for unknown transform", func(t *testing.T) {
		jsonData := `
		{
			"source-ids": [2, 3],
			"field-id": 1001,
			"transform": "custom",
			"name": "multi_arg"
		}`
		var field iceberg.PartitionField
		err := json.Unmarshal([]byte(jsonData), &field)
		require.NoError(t, err)
		assert.Equal(t, 2, field.FirstSourceID(), "FirstSourceID should return the first element")
		assert.Equal(t, []int{2, 3}, field.SourceIDs, "SourceIDs should contain all elements")
		assert.Equal(t, 1001, field.FieldID)
		assert.Equal(t, "multi_arg", field.Name)
		assert.Equal(t, "custom", field.Transform.String())
	})

	t.Run("marshal multi-arg round-trip", func(t *testing.T) {
		var field iceberg.PartitionField
		jsonData := `{"source-ids":[2,3],"field-id":1001,"name":"multi_arg","transform":"custom"}`
		require.NoError(t, json.Unmarshal([]byte(jsonData), &field))

		data, err := json.Marshal(field)
		require.NoError(t, err)
		assert.Contains(t, string(data), `"source-ids"`)
		assert.NotContains(t, string(data), `"source-id"`)

		var decoded iceberg.PartitionField
		err = json.Unmarshal(data, &decoded)
		require.NoError(t, err)
		assert.Equal(t, 2, decoded.FirstSourceID())
		assert.Equal(t, []int{2, 3}, decoded.SourceIDs)
	})

	t.Run("marshal single-arg uses source-id", func(t *testing.T) {
		field := iceberg.PartitionField{
			SourceIDs: []int{1},
			FieldID:   1000,
			Name:      "single_arg",
			Transform: iceberg.IdentityTransform{},
		}
		data, err := json.Marshal(field)
		require.NoError(t, err)
		assert.Contains(t, string(data), `"source-id"`)
		assert.NotContains(t, string(data), `"source-ids"`)
	})

	t.Run("unmarshal with both source-id and source-ids", func(t *testing.T) {
		jsonData := `
		{
			"source-id": 1,
			"source-ids": [2],
			"field-id": 1002,
			"transform": "identity",
			"name": "identity"
		}`
		var field iceberg.PartitionField
		err := json.Unmarshal([]byte(jsonData), &field)
		require.Error(t, err)
		require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
		assert.ErrorContains(t, err, "partition field cannot contain both source-id and source-ids")
	})

	t.Run("unmarshal rejects empty source-ids", func(t *testing.T) {
		var field iceberg.PartitionField
		err := json.Unmarshal([]byte(`{
			"source-ids": [],
			"field-id": 1002,
			"transform": "identity",
			"name": "identity"
		}`), &field)
		require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
		assert.ErrorContains(t, err, "source-ids cannot be empty")
	})

	t.Run("unmarshal rejects non-object JSON", func(t *testing.T) {
		var field iceberg.PartitionField
		require.Error(t, json.Unmarshal([]byte(`[1, 2]`), &field))
	})

	t.Run("unmarshal source-less void tombstone", func(t *testing.T) {
		jsonData := `
		{
			"field-id": 1003,
			"transform": "void",
			"name": "void"
		}`
		var field iceberg.PartitionField
		require.NoError(t, json.Unmarshal([]byte(jsonData), &field))
		assert.Equal(t, 0, field.FirstSourceID())
		assert.Equal(t, []int{0}, field.SourceIDs)
	})

	t.Run("unmarshal void with source id", func(t *testing.T) {
		var field iceberg.PartitionField
		require.NoError(t, json.Unmarshal([]byte(`{
			"source-id": 1, "field-id": 1003, "transform": "void", "name": "void"
		}`), &field))
		assert.Equal(t, 1, field.FirstSourceID())
	})
}

func TestUnboundPartitionSpecJSONRejectsMultipleSourcesForBuiltInTransforms(t *testing.T) {
	tests := []struct {
		name      string
		transform string
		value     iceberg.Transform
		pointer   iceberg.Transform
	}{
		{name: "identity", transform: "identity", value: iceberg.IdentityTransform{}, pointer: &iceberg.IdentityTransform{}},
		{name: "void", transform: "void", value: iceberg.VoidTransform{}, pointer: &iceberg.VoidTransform{}},
		{name: "bucket", transform: "bucket[16]", value: iceberg.BucketTransform{NumBuckets: 16}, pointer: &iceberg.BucketTransform{NumBuckets: 16}},
		{name: "truncate", transform: "truncate[4]", value: iceberg.TruncateTransform{Width: 4}, pointer: &iceberg.TruncateTransform{Width: 4}},
		{name: "year", transform: "year", value: iceberg.YearTransform{}, pointer: &iceberg.YearTransform{}},
		{name: "month", transform: "month", value: iceberg.MonthTransform{}, pointer: &iceberg.MonthTransform{}},
		{name: "day", transform: "day", value: iceberg.DayTransform{}, pointer: &iceberg.DayTransform{}},
		{name: "hour", transform: "hour", value: iceberg.HourTransform{}, pointer: &iceberg.HourTransform{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			jsonData := fmt.Sprintf(`{"source-ids":[1,2],"field-id":1000,"name":"part","transform":%q}`, tt.transform)
			var decodedField iceberg.PartitionField
			err := json.Unmarshal([]byte(jsonData), &decodedField)
			require.NoError(t, err, "bound fields remain readable for metadata compatibility")
			assert.Equal(t, []int{1, 2}, decodedField.SourceIDs)
			encodedField, err := json.Marshal(decodedField)
			require.NoError(t, err, "bound fields remain writable for metadata compatibility")
			assert.Contains(t, string(encodedField), `"source-ids":[1,2]`)

			fieldJSON := `{"spec-id":1,"fields":[` + jsonData + `]}`
			var decoded iceberg.UnboundPartitionSpec
			err = json.Unmarshal([]byte(fieldJSON), &decoded)
			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
			assert.ErrorContains(t, err, "requires exactly one source ID, got 2")

			field := iceberg.PartitionField{
				SourceIDs: []int{1, 2},
				FieldID:   1000,
				Name:      "part",
				Transform: tt.value,
			}
			for _, transform := range []iceberg.Transform{tt.value, tt.pointer} {
				field.Transform = transform
				_, err = json.Marshal(iceberg.UnboundPartitionSpec{
					PartitionSpec: iceberg.NewPartitionSpecID(1, field),
				})
				require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
				assert.ErrorContains(t, err, "requires exactly one source ID, got 2")
			}
		})
	}
}

func TestUnboundPartitionSpecJSONAcceptsSingleSourceIDsForBuiltInTransform(t *testing.T) {
	data := []byte(`{"spec-id":1,"fields":[{"source-ids":[1],"field-id":1000,"name":"part","transform":"bucket[16]"}]}`)

	var spec iceberg.UnboundPartitionSpec
	require.NoError(t, json.Unmarshal(data, &spec))
	assert.Equal(t, []int{1}, spec.Field(0).SourceIDs)

	encoded, err := json.Marshal(spec)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"source-id":1`)
	assert.NotContains(t, string(encoded), `"source-ids"`)
}

func TestUnboundPartitionSpecMarshalRequiresSourceIDs(t *testing.T) {
	unknown, err := iceberg.ParseTransform("custom_transform")
	require.NoError(t, err)
	for _, transform := range []iceberg.Transform{iceberg.IdentityTransform{}, unknown} {
		t.Run(transform.String(), func(t *testing.T) {
			spec := iceberg.UnboundPartitionSpec{
				PartitionSpec: iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
					FieldID: 1000, Name: "part", Transform: transform,
				}),
			}
			_, err := json.Marshal(spec)
			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
		})
	}

	// A decoded historical void field uses the zero sentinel for its absent
	// source. Keep that distinct from a new field with an empty source list.
	var spec iceberg.UnboundPartitionSpec
	data := []byte(`{"spec-id":1,"fields":[{"field-id":1000,"name":"removed","transform":"void"}]}`)
	require.NoError(t, json.Unmarshal(data, &spec))
	encoded, err := json.Marshal(spec)
	require.NoError(t, err)
	assert.JSONEq(t, string(data), string(encoded))
}

func TestUnboundPartitionSpecJSONRoundTripsMultiSourceUnknownTransform(t *testing.T) {
	data := []byte(`{"spec-id":1,"fields":[{"source-ids":[1,2],"field-id":1000,"name":"combined","transform":"custom_two_arg"}]}`)

	var spec iceberg.UnboundPartitionSpec
	require.NoError(t, json.Unmarshal(data, &spec))
	assert.Equal(t, []int{1, 2}, spec.Field(0).SourceIDs)

	encoded, err := json.Marshal(spec)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"source-ids":[1,2]`)
}

func TestPartitionSpecJSONRoundTripsMultipleSourcesForBuiltInTransform(t *testing.T) {
	fieldJSON := `{"source-ids":[1,2],"field-id":1000,"name":"part","transform":"bucket[16]"}`
	specJSON := `{"spec-id":1,"fields":[` + fieldJSON + `]}`

	var decoded iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal([]byte(specJSON), &decoded))
	assert.Equal(t, []int{1, 2}, decoded.Field(0).SourceIDs)

	encoded, err := json.Marshal(decoded)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"source-ids":[1,2]`)

	var roundTripped iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal(encoded, &roundTripped))
	assert.True(t, decoded.Equals(roundTripped))

	spec := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
		SourceIDs: []int{1, 2},
		FieldID:   1000,
		Name:      "part",
		Transform: iceberg.BucketTransform{NumBuckets: 16},
	})
	_, err = json.Marshal(spec)
	require.NoError(t, err, "ordinary spec serialization must preserve historical metadata")
}

func TestPartitionSpecJSONRoundTripsMultiSourceUnknownTransform(t *testing.T) {
	transform, err := iceberg.ParseTransform("custom_three_arg")
	require.NoError(t, err)

	spec := iceberg.NewPartitionSpecID(2, iceberg.PartitionField{
		SourceIDs: []int{1, 2, 3},
		FieldID:   1000,
		Name:      "combined",
		Transform: transform,
	})

	data, err := json.Marshal(spec)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"source-ids":[1,2,3]`)

	var decoded iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal(data, &decoded))
	assert.True(t, spec.Equals(decoded))
	assert.Equal(t, []int{1, 2, 3}, decoded.Field(0).SourceIDs)
}

func TestPartitionFieldUnmarshalPreservesJSONFieldPresence(t *testing.T) {
	tests := []struct {
		name    string
		data    string
		wantErr error
		message string
	}{
		{
			name:    "null source-id is present",
			data:    `{"source-id":null,"field-id":1000,"transform":"identity","name":"part"}`,
			wantErr: iceberg.ErrInvalidPartitionSpec,
			message: "partition source ID must be positive: 0",
		},
		{
			name:    "null source-ids is present",
			data:    `{"source-ids":null,"field-id":1000,"transform":"identity","name":"part"}`,
			wantErr: iceberg.ErrInvalidPartitionSpec,
			message: "partition source-ids cannot be empty",
		},
		{
			name:    "both null source fields are present",
			data:    `{"source-id":null,"source-ids":null,"field-id":1000,"transform":"identity","name":"part"}`,
			wantErr: iceberg.ErrInvalidPartitionSpec,
			message: "partition field cannot contain both source-id and source-ids",
		},
		{
			name:    "null transform is present",
			data:    `{"source-id":1,"field-id":1000,"transform":null,"name":"part"}`,
			wantErr: iceberg.ErrInvalidTransform,
			message: "partition field requires a transform",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var field iceberg.PartitionField
			err := json.Unmarshal([]byte(tt.data), &field)
			require.ErrorIs(t, err, tt.wantErr)
			assert.ErrorContains(t, err, tt.message)
		})
	}
}

func TestPartitionFieldUnmarshalPreservesValidationPrecedence(t *testing.T) {
	tests := []struct {
		name    string
		data    string
		wantErr error
		message string
	}{
		{
			name:    "mixed-case source ID is not recognized",
			data:    `{"Source-Id":1,"field-id":1000,"transform":"identity","name":"part"}`,
			wantErr: iceberg.ErrInvalidPartitionSpec,
			message: "partition field requires source-id or source-ids",
		},
		{
			name:    "mixed-case transform is not recognized",
			data:    `{"source-id":1,"field-id":1000,"TRANSFORM":"identity","name":"part"}`,
			wantErr: iceberg.ErrInvalidTransform,
			message: "partition field requires a transform",
		},
		{
			name:    "both source fields precede an invalid field ID",
			data:    `{"source-id":1,"source-ids":[2],"field-id":"x","transform":"identity","name":"part"}`,
			wantErr: iceberg.ErrInvalidPartitionSpec,
			message: "partition field cannot contain both source-id and source-ids",
		},
		{
			name:    "missing transform precedes an invalid field ID",
			data:    `{"source-id":1,"field-id":"x","transform":null,"name":"part"}`,
			wantErr: iceberg.ErrInvalidTransform,
			message: "partition field requires a transform",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var field iceberg.PartitionField
			err := json.Unmarshal([]byte(tt.data), &field)
			require.ErrorIs(t, err, tt.wantErr)
			assert.ErrorContains(t, err, tt.message)
		})
	}
}

func TestPartitionFieldUnmarshalIncludesJSONFieldInTypeErrors(t *testing.T) {
	tests := []struct {
		name  string
		data  string
		field string
	}{
		{
			name:  "source ID",
			data:  `{"source-id":"x","field-id":1000,"transform":"identity","name":"part"}`,
			field: "source-id",
		},
		{
			name:  "source IDs",
			data:  `{"source-ids":["x"],"field-id":1000,"transform":"identity","name":"part"}`,
			field: "source-ids",
		},
		{
			name:  "transform",
			data:  `{"source-id":1,"field-id":1000,"transform":1,"name":"part"}`,
			field: "transform",
		},
		{
			name:  "field ID",
			data:  `{"source-id":1,"field-id":"x","transform":"identity","name":"part"}`,
			field: "field-id",
		},
		{
			name:  "name",
			data:  `{"source-id":1,"field-id":1000,"transform":"identity","name":1}`,
			field: "name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var field iceberg.PartitionField
			err := json.Unmarshal([]byte(tt.data), &field)
			require.Error(t, err)
			assert.ErrorContains(t, err, "."+tt.field)
		})
	}
}

func TestPartitionFieldUnmarshalPreservesStateOnError(t *testing.T) {
	for _, test := range []struct {
		name string
		data string
	}{
		{
			name: "invalid transform",
			data: `{"source-id":1,"field-id":1000,"transform":"bucket[0]","name":"new"}`,
		},
		{
			name: "non-positive source ID",
			data: `{"source-id":0,"field-id":1000,"transform":"identity","name":"new"}`,
		},
		{
			name: "missing source ID",
			data: `{"field-id":1000,"transform":"identity","name":"new"}`,
		},
		{
			name: "empty name",
			data: `{"source-id":1,"field-id":1000,"transform":"identity","name":""}`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			initial := iceberg.PartitionField{
				SourceIDs: []int{7},
				FieldID:   1007,
				Name:      "old",
				Transform: iceberg.IdentityTransform{},
			}
			field := initial
			field.SourceIDs = slices.Clone(initial.SourceIDs)
			require.Error(t, json.Unmarshal([]byte(test.data), &field))
			assert.Equal(t, initial, field)
		})
	}
}

func TestPartitionFieldUnmarshalReplacesStateOnSuccess(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(0, iceberg.PartitionField{
		SourceIDs: []int{1, 2},
		FieldID:   1000,
		Name:      "old field",
		Transform: iceberg.IdentityTransform{},
	})
	field := spec.Field(0)

	require.NoError(t, json.Unmarshal([]byte(`{
		"source-id": 2,
		"field-id": 1001,
		"transform": "identity",
		"name": "new field"
	}`), &field))

	assert.Equal(t, []int{2}, field.SourceIDs)
	assert.Equal(t, 1001, field.FieldID)
	assert.Equal(t, "new field", field.Name)
	assert.Equal(t, iceberg.IdentityTransform{}, field.Transform)
	assert.Equal(t, "new+field", field.EscapedName())
}

func TestPartitionSpecUnmarshalRejectsInvalidStructure(t *testing.T) {
	tests := []struct {
		name    string
		data    string
		message string
	}{
		{
			name:    "negative spec ID",
			data:    `{"spec-id":-1,"fields":[]}`,
			message: "spec ID must be non-negative",
		},
		{
			name:    "zero source ID",
			data:    `{"spec-id":0,"fields":[{"source-id":0,"field-id":1000,"name":"part","transform":"identity"}]}`,
			message: "source ID must be positive",
		},
		{
			name:    "zero source ID on void transform",
			data:    `{"spec-id":0,"fields":[{"source-id":0,"field-id":1000,"name":"part","transform":"void"}]}`,
			message: "source ID must be positive",
		},
		{
			name:    "negative source ID",
			data:    `{"spec-id":0,"fields":[{"source-id":-1,"field-id":1000,"name":"part","transform":"identity"}]}`,
			message: "source ID must be positive",
		},
		{
			name:    "empty source IDs",
			data:    `{"spec-id":0,"fields":[{"source-ids":[],"field-id":1000,"name":"part","transform":"identity"}]}`,
			message: "source-ids cannot be empty",
		},
		{
			name:    "empty name",
			data:    `{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"","transform":"identity"}]}`,
			message: "partition name cannot be empty",
		},
		{
			name:    "duplicate names",
			data:    `{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"part","transform":"identity"},{"source-id":2,"field-id":1001,"name":"part","transform":"identity"}]}`,
			message: "duplicate partition name",
		},
		{
			name:    "duplicate field IDs",
			data:    `{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"first","transform":"identity"},{"source-id":2,"field-id":1000,"name":"second","transform":"identity"}]}`,
			message: "duplicate field ID provided",
		},
		{
			name:    "redundant fields",
			data:    `{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"first","transform":"identity"},{"source-id":1,"field-id":1001,"name":"second","transform":"identity"}]}`,
			message: "redundant partition field",
		},
		{
			name:    "invalid bucket count",
			data:    `{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"part","transform":"bucket[0]"}]}`,
			message: "invalid transform syntax",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var spec iceberg.PartitionSpec
			err := json.Unmarshal([]byte(tt.data), &spec)
			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
			assert.ErrorContains(t, err, tt.message)
		})
	}
}

func TestPartitionSpecUnmarshalAllowsRepeatedVoidTransforms(t *testing.T) {
	data := `{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"first","transform":"void"},{"source-id":1,"field-id":1001,"name":"second","transform":"void"}]}`

	var spec iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal([]byte(data), &spec))
	assert.Equal(t, 2, spec.NumFields())
}

// A spec in a create-table request carries the client's placeholder source IDs,
// which start at 0. Spark numbers the root struct's fields by ordinal, so
// partitioning by the first column sends source-id 0.
func TestUnboundPartitionSpecUnmarshalAcceptsZeroSourceID(t *testing.T) {
	data := `{"spec-id":0,"fields":[{"source-id":0,"field-id":1000,"name":"my_ints","transform":"identity"}]}`

	var spec iceberg.UnboundPartitionSpec
	require.NoError(t, json.Unmarshal([]byte(data), &spec))
	assert.Equal(t, 0, spec.Field(0).FirstSourceID())

	roundTripped, err := json.Marshal(spec)
	require.NoError(t, err)
	assert.JSONEq(t, data, string(roundTripped))
}

// Partition fields with different transforms may share one source column, so
// placeholders repeat: this is what Spark posts for
// PARTITIONED BY (ints, bucket(16, ints)).
func TestUnboundPartitionSpecUnmarshalAcceptsRepeatedZeroSourceID(t *testing.T) {
	data := `{"spec-id":0,"fields":[
		{"source-id":0,"field-id":1000,"name":"ints","transform":"identity"},
		{"source-id":0,"field-id":1001,"name":"ints_bucket","transform":"bucket[16]"}
	]}`

	var spec iceberg.UnboundPartitionSpec
	require.NoError(t, json.Unmarshal([]byte(data), &spec))
	require.Equal(t, 2, spec.NumFields())
	assert.Equal(t, 0, spec.Field(0).FirstSourceID())
	assert.Equal(t, 0, spec.Field(1).FirstSourceID())
}

func TestUnboundPartitionSpecUnmarshalRejectsInvalidStructure(t *testing.T) {
	for _, tt := range []struct {
		name    string
		data    string
		message string
	}{
		{
			name:    "negative source ID",
			data:    `{"spec-id":0,"fields":[{"source-id":-1,"field-id":1000,"name":"part","transform":"identity"}]}`,
			message: "source ID must be non-negative",
		},
		{
			name:    "negative spec ID",
			data:    `{"spec-id":-1,"fields":[]}`,
			message: "spec ID must be non-negative",
		},
		{
			name:    "redundant fields",
			data:    `{"spec-id":0,"fields":[{"source-id":0,"field-id":1000,"name":"first","transform":"identity"},{"source-id":0,"field-id":1001,"name":"second","transform":"identity"}]}`,
			message: "redundant partition field",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var spec iceberg.UnboundPartitionSpec
			err := json.Unmarshal([]byte(tt.data), &spec)
			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
			assert.ErrorContains(t, err, tt.message)
		})
	}
}

// Mirrors Java's checkAndAddPartitionName: a partition name that is also a
// schema column must be sourced from that column.
func TestPartitionNameMatchingSchemaColumn(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "ints", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "strings", Type: iceberg.PrimitiveTypes.String},
	)

	for _, tt := range []struct {
		name       string
		sourceID   int
		targetName string
		transform  iceberg.Transform
		wantErr    string
	}{
		{
			name:     "identity named after its own column",
			sourceID: 1, targetName: "ints", transform: iceberg.IdentityTransform{},
		},
		{
			// The usual derived name collides with nothing in the schema.
			name:     "derived name does not collide",
			sourceID: 1, targetName: "ints_bucket", transform: iceberg.BucketTransform{NumBuckets: 16},
		},
		{
			name:     "named after a different column",
			sourceID: 1, targetName: "strings", transform: iceberg.IdentityTransform{},
			wantErr: "partition name strings matches schema column with field ID 2, but the field is sourced from 1",
		},
		{
			name:     "non-identity named after a different column",
			sourceID: 2, targetName: "ints", transform: iceberg.TruncateTransform{Width: 4},
			wantErr: "partition name ints matches schema column with field ID 1, but the field is sourced from 2",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := iceberg.NewPartitionSpecOpts(
				iceberg.AddPartitionFieldBySourceID(tt.sourceID, tt.targetName, tt.transform, schema, nil),
			)
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}
			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// Placeholders are field IDs of the schema the client sent, so they bind
// against that schema and only that schema.
func TestUnboundPartitionSpecBindToSchema(t *testing.T) {
	// What Spark posts for CREATE TABLE t (ints INT, floats DOUBLE):
	// columns numbered from zero, partitioned by the second one.
	requestSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 0, Name: "ints", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 1, Name: "floats", Type: iceberg.PrimitiveTypes.Float64},
	)

	var spec iceberg.UnboundPartitionSpec
	require.NoError(t, json.Unmarshal([]byte(
		`{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"floats","transform":"identity"}]}`,
	), &spec))

	bound, err := spec.BindToSchema(requestSchema, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, bound.NumFields())
	source, ok := requestSchema.FindFieldByID(bound.Field(0).FirstSourceID())
	require.True(t, ok)
	assert.Equal(t, "floats", source.Name)

	// AssignFreshSchemaIDs numbers from 1 while the placeholders start at 0, so
	// binding against the reassigned schema resolves source-id 1 to "ints" and
	// shifts the partition field one column left. The name check catches it
	// rather than letting the spec through pointing at the wrong column.
	freshSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "ints", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "floats", Type: iceberg.PrimitiveTypes.Float64},
	)
	_, err = spec.BindToSchema(freshSchema, nil, nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
	assert.ErrorContains(t, err, "partition name floats matches schema column with field ID 2, but the field is sourced from 1")
}

func TestBindToSchemaPreservesMultipleSourceIDs(t *testing.T) {
	transform, err := iceberg.ParseTransform("custom_two_arg")
	require.NoError(t, err)
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 11, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 22, Name: "right", Type: iceberg.PrimitiveTypes.Int64},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{22, 11}, FieldID: 1000, Name: "combined", Transform: transform,
	})

	bound, err := spec.BindToSchema(schema, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int{22, 11}, bound.Field(0).SourceIDs)
	require.Equal(t, 1000, bound.Field(0).FieldID)
}

func TestAddPartitionFieldBySourceIDs(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 11, Name: "left", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 22, Name: "right", Type: iceberg.PrimitiveTypes.Int64},
	)
	transform, err := iceberg.ParseTransform("custom_two_arg")
	require.NoError(t, err)
	sourceIDs := []int{22, 11}
	option := iceberg.AddPartitionFieldBySourceIDs(sourceIDs, "combined", transform, schema, nil)
	sourceIDs[0] = 11

	spec, err := iceberg.NewPartitionSpecOpts(option)
	require.NoError(t, err)
	require.Equal(t, []int{22, 11}, spec.Field(0).SourceIDs)

	encoded, err := json.Marshal(spec)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"source-ids":[22,11]`)
	require.NotContains(t, string(encoded), `"source-id":`)
}

// NewPartitionSpecOpts used to accept a redundant field and emit a spec that
// UnmarshalJSON then rejected, so the builder could write table metadata this
// library could not read back.
func TestNewPartitionSpecOptsRejectsRedundantField(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	tests := []struct {
		name      string
		transform iceberg.Transform
	}{
		{name: "identity", transform: iceberg.IdentityTransform{}},
		{name: "bucket", transform: iceberg.BucketTransform{NumBuckets: 16}},
		{name: "truncate", transform: iceberg.TruncateTransform{Width: 4}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := iceberg.NewPartitionSpecOpts(
				iceberg.WithSpecID(1),
				iceberg.AddPartitionFieldByName("s", "first", tt.transform, schema, nil),
				iceberg.AddPartitionFieldByName("s", "second", tt.transform, schema, nil),
			)

			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
			assert.ErrorContains(t, err, "redundant partition field")
		})
	}
}

// The builder and UnmarshalJSON must agree on what a redundant field is, so
// anything the builder produces survives a metadata round trip.
func TestNewPartitionSpecOptsOutputRoundTrips(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	)

	spec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldByName("s", "s_bucket", iceberg.BucketTransform{NumBuckets: 16}, schema, nil),
		iceberg.AddPartitionFieldByName("s", "s_trunc", iceberg.TruncateTransform{Width: 4}, schema, nil),
		iceberg.AddPartitionFieldByName("ts", "ts_year", iceberg.YearTransform{}, schema, nil),
	)
	require.NoError(t, err)

	data, err := json.Marshal(spec)
	require.NoError(t, err)

	var back iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal(data, &back))

	// Compare field content, not just the count: a round trip that reordered
	// the fields or dropped a transform parameter would keep the count.
	require.Equal(t, spec.NumFields(), back.NumFields())
	for i := range spec.NumFields() {
		want, got := spec.Field(i), back.Field(i)
		assert.Equal(t, want.Name, got.Name)
		assert.Equal(t, want.SourceIDs, got.SourceIDs)
		assert.True(t, want.Transform.Equals(got.Transform),
			"field %s transform: want %s, got %s", want.Name, want.Transform, got.Transform)
	}
}

// Differing parameters make two transforms distinct even though they share a
// transform family, so both may partition the same source column.
func TestNewPartitionSpecOptsAllowsDistinctTransformsOnSameSource(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	spec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldByName("s", "s_b16", iceberg.BucketTransform{NumBuckets: 16}, schema, nil),
		iceberg.AddPartitionFieldByName("s", "s_b32", iceberg.BucketTransform{NumBuckets: 32}, schema, nil),
	)

	require.NoError(t, err)
	assert.Equal(t, 2, spec.NumFields())
}

func TestNewPartitionSpecOptsRejectsRedundantTimeTransforms(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	)

	tests := []struct {
		name  string
		first iceberg.Transform
		last  iceberg.Transform
	}{
		{name: "year_month", first: iceberg.YearTransform{}, last: iceberg.MonthTransform{}},
		{name: "year_day", first: iceberg.YearTransform{}, last: iceberg.DayTransform{}},
		{name: "year_hour", first: iceberg.YearTransform{}, last: iceberg.HourTransform{}},
		{name: "month_day", first: iceberg.MonthTransform{}, last: iceberg.DayTransform{}},
		{name: "month_hour", first: iceberg.MonthTransform{}, last: iceberg.HourTransform{}},
		{name: "day_hour", first: iceberg.DayTransform{}, last: iceberg.HourTransform{}},
		// order must not matter
		{name: "hour_day", first: iceberg.HourTransform{}, last: iceberg.DayTransform{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := iceberg.NewPartitionSpecOpts(
				iceberg.WithSpecID(1),
				iceberg.AddPartitionFieldByName("ts", "first", tt.first, schema, nil),
				iceberg.AddPartitionFieldByName("ts", "second", tt.last, schema, nil),
			)

			require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
			assert.ErrorContains(t, err, "redundant partition field")
			// Both offending fields must be named, or a wide spec leaves the
			// caller nothing to act on.
			assert.ErrorContains(t, err,
				fmt.Sprintf("second (%s) conflicts with first (%s)", tt.last, tt.first))
		})
	}
}

func TestNewPartitionSpecOptsAllowsTimeTransformsOnDistinctSources(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "ts1", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
		iceberg.NestedField{ID: 2, Name: "ts2", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	)

	spec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldByName("ts1", "ts1_day", iceberg.DayTransform{}, schema, nil),
		iceberg.AddPartitionFieldByName("ts2", "ts2_hour", iceberg.HourTransform{}, schema, nil),
	)

	require.NoError(t, err)
	assert.Equal(t, 2, spec.NumFields())
}

// void is the tombstone for a dropped partition field, so a spec that dropped
// several fields on one column carries several voids. BindToSchema replays such
// a spec through the builder, which must not reject it.
func TestBindToSchemaAllowsRepeatedVoidTransforms(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	data := `{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"first","transform":"void"},{"source-id":1,"field-id":1001,"name":"second","transform":"void"}]}`
	var spec iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal([]byte(data), &spec))

	bound, err := spec.BindToSchema(schema, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, 2, bound.NumFields())
}

func TestBindToSchemaPreservesSourceLessVoidTombstone(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	data := `{"spec-id":0,"fields":[{"field-id":1000,"name":"old_partition","transform":"void"}]}`
	var spec iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal([]byte(data), &spec))

	newSpecID := 2
	bound, err := spec.BindToSchema(schema, nil, &newSpecID)
	require.NoError(t, err)
	assert.Equal(t, newSpecID, bound.ID())
	require.Equal(t, 1, bound.NumFields())
	assert.Equal(t, []int{0}, bound.Field(0).SourceIDs)
	assert.Equal(t, 1000, bound.Field(0).FieldID)
	assert.Equal(t, "old_partition", bound.Field(0).Name)
	assert.Equal(t, iceberg.VoidTransform{}, bound.Field(0).Transform)

	roundTripped, err := json.Marshal(bound)
	require.NoError(t, err)
	assert.NotContains(t, string(roundTripped), `"source-id"`)

	var decoded iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal(roundTripped, &decoded))
	assert.True(t, bound.Equals(decoded))
}

// v1 keeps a removed partition field as void with its old source ID, and the
// source column may be dropped later. Java keeps such a field, so BindToSchema
// keeps it too.
func TestBindToSchemaPreservesVoidWithDroppedSource(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "old_partition", Transform: iceberg.VoidTransform{}},
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "s", Transform: iceberg.IdentityTransform{}},
	)
	bound, err := spec.BindToSchema(schema, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 2, bound.NumFields())
	assert.Equal(t, []int{2}, bound.Field(0).SourceIDs)
	assert.Equal(t, 1000, bound.Field(0).FieldID)
	assert.Equal(t, iceberg.VoidTransform{}, bound.Field(0).Transform)

	// A field that is not void still needs its source column.
	spec = iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "old_partition", Transform: iceberg.IdentityTransform{}},
	)
	_, err = spec.BindToSchema(schema, nil, nil)
	require.ErrorContains(t, err, "cannot find source column with id: 2 in schema")
}

// Redundancy is keyed on Transform.Equals rather than the rendered transform
// name, so a transform whose String() is not injective cannot collide with a
// distinct one. nonComparableTransform embeds IdentityTransform, so every
// transform here renders as "identity" and only Equals separates them.
func TestNewPartitionSpecOptsRedundancyUsesTransformEquals(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	same := nonComparableTransform{values: []int{1, 2}}
	other := nonComparableTransform{values: []int{2, 3}}
	require.Equal(t, same.String(), other.String(),
		"the test is only meaningful while both transforms render identically")

	_, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldByName("s", "first", same, schema, nil),
		iceberg.AddPartitionFieldByName("s", "second", same, schema, nil),
	)
	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
	assert.ErrorContains(t, err, "redundant partition field")

	spec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldByName("s", "first", same, schema, nil),
		iceberg.AddPartitionFieldByName("s", "second", other, schema, nil),
	)
	require.NoError(t, err)
	assert.Equal(t, 2, spec.NumFields())
}

// BindToSchema uses the replay rule, which still rejects two fields applying the
// same transform to one column. The spec is built with NewPartitionSpecID
// because that constructor does not validate, the only way to get a redundant
// spec into BindToSchema at all.
func TestBindToSchemaRejectsRedundantField(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	redundant := iceberg.NewPartitionSpecID(1,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "first",
			Transform: iceberg.IdentityTransform{},
		},
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1001, Name: "second",
			Transform: iceberg.IdentityTransform{},
		},
	)

	_, err := redundant.BindToSchema(schema, nil, nil)
	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
	assert.ErrorContains(t, err, "redundant partition field")
}

// A nil transform reaches the redundancy comparison once two fields share a
// source column, so it has to be rejected rather than dereferenced.
func TestNewPartitionSpecOptsRejectsNilTransform(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	require.NotPanics(t, func() {
		_, err := iceberg.NewPartitionSpecOpts(
			iceberg.WithSpecID(1),
			iceberg.AddPartitionFieldByName("s", "first", nil, schema, nil),
			iceberg.AddPartitionFieldByName("s", "second", nil, schema, nil),
		)
		require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
		assert.ErrorContains(t, err, "has no transform")
	})
}

// Multi-argument transforms carry several source IDs, and redundancy is keyed on
// the whole list, so neighbouring lists must not be conflated.
func TestValidatePartitionFieldsMultiSourceRedundancy(t *testing.T) {
	multiArgumentTransform, err := iceberg.ParseTransform("custom")
	require.NoError(t, err)

	redundant := iceberg.NewPartitionSpecID(1,
		iceberg.PartitionField{
			SourceIDs: []int{1, 2}, FieldID: 1000, Name: "first",
			Transform: multiArgumentTransform,
		},
		iceberg.PartitionField{
			SourceIDs: []int{1, 2}, FieldID: 1001, Name: "second",
			Transform: multiArgumentTransform,
		},
	)
	data, err := json.Marshal(redundant)
	require.NoError(t, err)

	var back iceberg.PartitionSpec
	err = json.Unmarshal(data, &back)
	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
	assert.ErrorContains(t, err, "redundant partition field")

	// [1 2] and [1 23] must stay distinct rather than colliding on a shared prefix.
	distinct := iceberg.NewPartitionSpecID(1,
		iceberg.PartitionField{
			SourceIDs: []int{1, 2}, FieldID: 1000, Name: "first",
			Transform: multiArgumentTransform,
		},
		iceberg.PartitionField{
			SourceIDs: []int{1, 23}, FieldID: 1001, Name: "second",
			Transform: multiArgumentTransform,
		},
	)
	data, err = json.Marshal(distinct)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &back))
	assert.Equal(t, 2, back.NumFields())
}

func TestUnmarshalPartitionSpecAllowsTimeGranularityOverlap(t *testing.T) {
	data := `{"spec-id":0,"fields":[` +
		`{"source-id":1,"field-id":1000,"name":"ts_day","transform":"day"},` +
		`{"source-id":1,"field-id":1001,"name":"ts_hour","transform":"hour"}]}`

	var spec iceberg.PartitionSpec
	require.NoError(t, json.Unmarshal([]byte(data), &spec))
	require.Equal(t, 2, spec.NumFields())
	assert.Equal(t, iceberg.DayTransform{}, spec.Field(0).Transform)
	assert.Equal(t, iceberg.HourTransform{}, spec.Field(1).Transform)

	duplicate := `{"spec-id":0,"fields":[` +
		`{"source-id":1,"field-id":1000,"name":"first","transform":"day"},` +
		`{"source-id":1,"field-id":1001,"name":"second","transform":"day"}]}`
	err := json.Unmarshal([]byte(duplicate), &spec)
	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
	assert.ErrorContains(t, err, "redundant partition field")
}

func TestBindToSchemaAllowsTimeGranularityOverlap(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	)

	overlapping := iceberg.NewPartitionSpecID(1,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "ts_day",
			Transform: iceberg.DayTransform{},
		},
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1001, Name: "ts_hour",
			Transform: iceberg.HourTransform{},
		},
	)

	bound, err := overlapping.BindToSchema(schema, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, 2, bound.NumFields())
}

// A row flips if a non-time transform grows the TimeTransform method set, or a
// time transform loses it.
func TestNewPartitionSpecOptsTimeTransformMembership(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	)
	// The zero value is rejected as nameless and name is unexported, so
	// ParseTransform is the only source of a spec-legal UnknownTransform.
	unknown, err := iceberg.ParseTransform("custom_transform")
	require.NoError(t, err)
	require.IsType(t, iceberg.UnknownTransform{}, unknown)

	tests := []struct {
		name             string
		trans            iceberg.Transform
		wantRedundant    bool
		wantIncompatible bool
	}{
		{name: "year", trans: iceberg.YearTransform{}, wantRedundant: true},
		{name: "month", trans: iceberg.MonthTransform{}, wantRedundant: true},
		{name: "day", trans: iceberg.DayTransform{}, wantRedundant: true},
		{name: "hour", trans: iceberg.HourTransform{}, wantRedundant: true},
		{name: "identity", trans: iceberg.IdentityTransform{}, wantRedundant: false},
		{name: "bucket", trans: iceberg.BucketTransform{NumBuckets: 16}, wantRedundant: false},
		{name: "truncate", trans: iceberg.TruncateTransform{Width: 4}, wantIncompatible: true},
		{name: "unknown", trans: unknown, wantRedundant: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, isTime := tt.trans.(iceberg.TimeTransform)
			assert.Equal(t, tt.wantRedundant, isTime)
			spec, err := iceberg.NewPartitionSpecOpts(
				iceberg.WithSpecID(1),
				iceberg.AddPartitionFieldByName("ts", "ts_day", iceberg.DayTransform{}, schema, nil),
				iceberg.AddPartitionFieldByName("ts", "ts_other", tt.trans, schema, nil),
			)

			if tt.wantIncompatible {
				require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
				assert.ErrorContains(t, err, "invalid source type")

				return
			}

			if tt.wantRedundant {
				require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
				assert.ErrorContains(t, err, "redundant partition field")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, 2, spec.NumFields())
			assert.Equal(t, tt.trans, spec.Field(1).Transform)
		})
	}
}

func TestPartitionFieldFirstSourceID(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sourceIDs []int
		want      int
	}{
		{name: "empty", sourceIDs: nil, want: 0},
		{name: "single", sourceIDs: []int{7}, want: 7},
		{name: "multiple", sourceIDs: []int{7, 9}, want: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := iceberg.PartitionField{SourceIDs: tc.sourceIDs}
			assert.Equal(t, tc.want, field.FirstSourceID())
		})
	}
}
