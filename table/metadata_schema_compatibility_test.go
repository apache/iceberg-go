// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewMetadata_DuplicateValues(t *testing.T) {
	names := []string{"foo", "bar", "foo"}

	fields := make([]iceberg.NestedField, len(names))
	for i, name := range names {
		fields[i] = iceberg.NestedField{
			ID:   i + 1,
			Name: name,
			Type: iceberg.PrimitiveTypes.String,
		}
	}
	icebergSchema := iceberg.NewSchema(1, fields...)

	_, err := NewMetadata(
		icebergSchema,
		&iceberg.PartitionSpec{},
		UnsortedSortOrder,
		"",
		iceberg.Properties{},
	)

	require.Error(t, err)
	assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.Contains(t, err.Error(), "multiple fields for name foo")
}

func TestUnknownTypeValidatorRetainsErrorBehavior(t *testing.T) {
	validator := &unknownTypeValidator{}
	tests := []struct {
		name     string
		validate func() error
		want     string
	}{
		{
			name: "struct field requires optional unknown",
			validate: func() error {
				return validator.Field(iceberg.NestedField{
					ID: 1, Name: "field", Type: iceberg.UnknownType{}, Required: true,
				}, nil)
			},
			want: "unknown type field 'field' (id: 1) must be optional, but was marked as required",
		},
		{
			name: "list element requires optional unknown",
			validate: func() error {
				return validator.List(iceberg.NewListType(2, iceberg.UnknownType{}, true), nil)
			},
			want: "unknown type field 'element' (id: 2) must be optional, but was marked required",
		},
		{
			name: "map key requires optional unknown",
			validate: func() error {
				return validator.Map(iceberg.NewMapType(3, iceberg.UnknownType{}, 4, iceberg.StringType{}, false), nil, nil)
			},
			want: "unknown type field 'key' (id: 3) must be optional, but was marked required",
		},
		{
			name: "map value requires optional unknown",
			validate: func() error {
				return validator.Map(iceberg.NewMapType(3, iceberg.StringType{}, 4, iceberg.UnknownType{}, true), nil, nil)
			},
			want: "unknown type field 'value' (id: 4) must be optional, but was marked required",
		},
		{
			name: "unknown initial default is rejected",
			validate: func() error {
				return validator.Field(iceberg.NestedField{
					ID: 5, Name: "field", Type: iceberg.UnknownType{}, InitialDefault: "wrong",
				}, nil)
			},
			want: "unknown type field 'field' (id: 5) must have null initial-default, but got: wrong",
		},
		{
			name: "unknown write default is rejected",
			validate: func() error {
				return validator.Field(iceberg.NestedField{
					ID: 5, Name: "field", Type: iceberg.UnknownType{}, WriteDefault: "wrong",
				}, nil)
			},
			want: "unknown type field 'field' (id: 5) must have null write-default, but got: wrong",
		},
		{
			name: "variant initial default is rejected",
			validate: func() error {
				return validator.Field(iceberg.NestedField{
					ID: 5, Name: "field", Type: iceberg.VariantType{}, InitialDefault: "wrong",
				}, nil)
			},
			want: "variant type field 'field' (id: 5) must have null initial-default, but got: wrong",
		},
		{
			name: "variant write default is rejected",
			validate: func() error {
				return validator.Field(iceberg.NestedField{
					ID: 5, Name: "field", Type: iceberg.VariantType{}, WriteDefault: "wrong",
				}, nil)
			},
			want: "variant type field 'field' (id: 5) must have null write-default, but got: wrong",
		},
		{
			name: "required variant is allowed",
			validate: func() error {
				return validator.Field(iceberg.NestedField{
					ID: 5, Name: "field", Type: iceberg.VariantType{}, Required: true,
				}, nil)
			},
		},
		{
			name: "regular types retain non-null defaults",
			validate: func() error {
				return validator.Field(iceberg.NestedField{
					ID: 5, Name: "field", Type: iceberg.StringType{},
					InitialDefault: "initial", WriteDefault: "written",
				}, nil)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.validate()
			if tt.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
				require.ErrorContains(t, err, tt.want)
			}
		})
	}
}

func TestUnknownTypeValidatorPreservesChildErrorPriority(t *testing.T) {
	validator := &unknownTypeValidator{}
	childErr := iceberg.ErrInvalidSchema
	require.ErrorIs(t, validator.Field(iceberg.NestedField{
		ID: 1, Name: "field", Type: iceberg.UnknownType{}, Required: true,
	}, childErr), childErr)
	require.ErrorIs(t, validator.List(iceberg.NewListType(2, iceberg.UnknownType{}, true), childErr), childErr)

	mapType := iceberg.NewMapType(3, iceberg.UnknownType{}, 4, iceberg.UnknownType{}, true)
	require.ErrorIs(t, validator.Map(mapType, childErr, nil), childErr)
	require.ErrorIs(t, validator.Map(mapType, nil, childErr), childErr)
}

func TestUnknownPointerSchemaCompatibility(t *testing.T) {
	unknown := &iceberg.UnknownType{}
	tests := []struct {
		name    string
		field   iceberg.NestedField
		version int
		want    string
	}{
		{
			name:    "required field",
			field:   iceberg.NestedField{ID: 1, Name: "field", Type: unknown, Required: true},
			version: 3,
			want:    "must be optional",
		},
		{
			name:    "required list element",
			field:   iceberg.NestedField{ID: 1, Name: "field", Type: iceberg.NewListType(2, unknown, true)},
			version: 3,
			want:    "must be optional",
		},
		{
			name:    "map key",
			field:   iceberg.NestedField{ID: 1, Name: "field", Type: iceberg.NewMapType(2, unknown, 3, iceberg.StringType{}, false)},
			version: 3,
			want:    "must be optional",
		},
		{
			name:    "required map value",
			field:   iceberg.NestedField{ID: 1, Name: "field", Type: iceberg.NewMapType(2, iceberg.StringType{}, 3, unknown, true)},
			version: 3,
			want:    "must be optional",
		},
		{
			name:    "initial default",
			field:   iceberg.NestedField{ID: 1, Name: "field", Type: unknown, InitialDefault: "wrong"},
			version: 3,
			want:    "must have null initial-default",
		},
		{
			name:    "write default",
			field:   iceberg.NestedField{ID: 1, Name: "field", Type: unknown, WriteDefault: "wrong"},
			version: 3,
			want:    "must have null write-default",
		},
		{
			name:    "v2",
			field:   iceberg.NestedField{ID: 1, Name: "field", Type: unknown},
			version: 2,
			want:    "not supported until v3",
		},
		{
			name:    "optional v3",
			field:   iceberg.NestedField{ID: 1, Name: "field", Type: unknown},
			version: 3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkSchemaCompatibility(iceberg.NewSchema(0, tt.field), tt.version)
			if tt.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.want)
			}
		})
	}
}

func TestNewMetadataTimestampDefaultOffsets(t *testing.T) {
	for _, tt := range []struct {
		typ            iceberg.Type
		valid, invalid string
	}{
		{iceberg.TimestampType{}, "2017-11-16T22:31:08.123456", "2017-11-16T22:31:08.123456+00:00"},
		{iceberg.TimestampTzType{}, "2017-11-16T23:31:08+01:00", "2017-11-16T22:31:08"},
		{iceberg.TimestampNsType{}, "2017-11-16T22:31:08.123456789", "2017-11-16T22:31:08.123456789Z"},
		{iceberg.TimestampTzNsType{}, "2017-11-16T22:31:08.123456789Z", "2017-11-16T22:31:08.123456789"},
	} {
		t.Run(tt.typ.String(), func(t *testing.T) {
			create := func(initial, write string) error {
				sc := iceberg.NewSchema(0, iceberg.NestedField{
					ID: 1, Name: "created_at", Type: tt.typ, InitialDefault: initial, WriteDefault: write,
				})
				_, err := NewMetadata(sc, iceberg.UnpartitionedSpec, UnsortedSortOrder, "s3://bucket/tbl",
					iceberg.Properties{PropertyFormatVersion: "3"})

				return err
			}

			require.NoError(t, create(tt.valid, tt.valid))
			err := create(tt.invalid, tt.valid)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, "initial-default for created_at")
			err = create(tt.valid, tt.invalid)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, "write-default for created_at")
		})
	}
}

func TestAddSchemaTimestampDefaultOffsets(t *testing.T) {
	builder, err := NewMetadataBuilder(3)
	require.NoError(t, err)
	schema := func(typ iceberg.Type, value string) *iceberg.Schema {
		return iceberg.NewSchema(0, iceberg.NestedField{
			ID: 1, Name: "event", Type: iceberg.NewStructType(iceberg.NestedField{
				ID: 2, Name: "at", Type: typ, WriteDefault: value,
			}),
		})
	}

	err = builder.AddSchema(schema(iceberg.TimestampTzType{}, "2017-11-16T22:31:08"))
	require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	require.ErrorContains(t, err, "write-default for event.at")
	require.NoError(t, builder.AddSchema(schema(iceberg.TimestampTzType{}, "+10000-01-01T00:00:00+00:00")))
	require.NoError(t, builder.AddSchema(schema(iceberg.TimestampType{}, "+10000-01-01T00:00:00")))
}

func TestV3TypePointerSchemaCompatibility(t *testing.T) {
	types := []struct {
		name         string
		value        iceberg.Type
		pointer      iceberg.Type
		nullDefaults bool
	}{
		{"timestamp_ns", iceberg.TimestampNsType{}, &iceberg.TimestampNsType{}, false},
		{"timestamptz_ns", iceberg.TimestampTzNsType{}, &iceberg.TimestampTzNsType{}, false},
		{"unknown", iceberg.UnknownType{}, &iceberg.UnknownType{}, true},
		{"variant", iceberg.VariantType{}, &iceberg.VariantType{}, true},
		{"geometry", iceberg.GeometryType{}, &iceberg.GeometryType{}, true},
		{"geography", iceberg.GeographyType{}, &iceberg.GeographyType{}, true},
	}
	for _, typ := range types {
		for _, form := range []struct {
			name string
			typ  iceberg.Type
		}{{"value", typ.value}, {"pointer", typ.pointer}} {
			t.Run(typ.name+"/"+form.name, func(t *testing.T) {
				require.Equal(t, 3, minFormatVersionForType(form.typ))
				field := iceberg.NestedField{ID: 1, Name: "field", Type: form.typ}
				schema := iceberg.NewSchema(0, field)
				for _, version := range []int{1, 2} {
					err := checkSchemaCompatibility(schema, version)
					require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
					require.ErrorContains(t, err, "not supported until v3")
				}
				require.NoError(t, checkSchemaCompatibility(schema, 3))
				if typ.nullDefaults {
					for _, defaultField := range []string{"initial", "write"} {
						invalid := field
						if defaultField == "initial" {
							invalid.InitialDefault = false
						} else {
							invalid.WriteDefault = false
						}
						err := checkSchemaCompatibility(iceberg.NewSchema(0, invalid), 3)
						require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
						if typ.name == "geometry" || typ.name == "geography" {
							require.ErrorContains(t, err, "invalid "+defaultField+" default")
						} else {
							require.ErrorContains(t, err, defaultField+"-default")
						}
					}
				}
			})
		}
	}
}

func TestVariantPointerInNestedSchema(t *testing.T) {
	variant := &iceberg.VariantType{}
	field := iceberg.NestedField{ID: 1, Name: "items", Type: iceberg.NewListType(2, variant, false)}
	schema := iceberg.NewSchema(0, field)
	require.NoError(t, checkSchemaCompatibility(schema, 3))
	err := checkSchemaCompatibility(schema, 2)
	require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	require.ErrorContains(t, err, "not supported until v3")
}

func TestWriteDefaultExpressionNeedsV4(t *testing.T) {
	field := iceberg.NestedField{
		ID: 1, Name: "label", Type: iceberg.PrimitiveTypes.String,
		WriteDefault: map[string]any{"type": "apply", "function": "uuid", "arguments": []any{}},
	}
	schema := iceberg.NewSchema(0, field)
	require.NoError(t, checkSchemaCompatibility(schema, 4))

	err := checkSchemaCompatibility(schema, 3)
	require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	var incompatible ErrIncompatibleSchema
	require.ErrorAs(t, err, &incompatible)
	require.Len(t, incompatible.fields, 1)
	require.NotNil(t, incompatible.fields[0].InvalidDefault)
	assert.Equal(t, 4, incompatible.fields[0].InvalidDefault.MinFormatVersion)
	assert.ErrorContains(t, err, "not supported until v4")
}

func TestValidateComplexDefaultRetainsShapeRules(t *testing.T) {
	tests := []struct {
		name    string
		typ     iceberg.Type
		initial any
		write   any
		want    string
	}{
		{
			name: "struct initial default must be object",
			typ:  iceberg.NewStructType(), initial: "wrong",
			want: "struct type field 'field' (id: 5) must have null or empty JSON object initial-default, but got: wrong",
		},
		{
			name: "struct write default must be object",
			typ:  iceberg.NewStructType(), write: "wrong",
			want: "struct type field 'field' (id: 5) must have null or empty JSON object write-default, but got: wrong",
		},
		{
			name: "list initial default must be array",
			typ:  iceberg.NewListType(0, nil, false), initial: "wrong",
			want: "list type field 'field' (id: 5) must have null or JSON array initial-default, but got: wrong",
		},
		{
			name: "list write default must be array",
			typ:  iceberg.NewListType(0, nil, false), write: "wrong",
			want: "list type field 'field' (id: 5) must have null or JSON array write-default, but got: wrong",
		},
		{
			name: "map initial default must be object",
			typ:  iceberg.NewMapType(0, nil, 0, nil, false), initial: "wrong",
			want: "map type field 'field' (id: 5) must have null or JSON object initial-default, but got: wrong",
		},
		{
			name: "map write default must be object",
			typ:  iceberg.NewMapType(0, nil, 0, nil, false), write: "wrong",
			want: "map type field 'field' (id: 5) must have null or JSON object write-default, but got: wrong",
		},
		{
			name: "initial default error takes priority",
			typ:  iceberg.NewListType(0, nil, false), initial: "initial", write: "write",
			want: "list type field 'field' (id: 5) must have null or JSON array initial-default, but got: initial",
		},
		{
			name:    "struct accepts empty object defaults",
			typ:     iceberg.NewStructType(),
			initial: map[string]any{}, write: map[string]any{},
		},
		{
			name: "struct initial default cannot contain fields",
			typ:  iceberg.NewStructType(), initial: map[string]any{"x": 1},
			want: "struct type field 'field' (id: 5) must have null or empty JSON object initial-default, but got: map[x:1]",
		},
		{
			name: "struct write default cannot contain fields",
			typ:  iceberg.NewStructType(), write: map[string]any{"x": 1},
			want: "struct type field 'field' (id: 5) must have null or empty JSON object write-default, but got: map[x:1]",
		},
		{
			name:    "list accepts array defaults",
			typ:     iceberg.NewListType(0, nil, false),
			initial: []any{"a"}, write: []any(nil),
		},
		{
			name:    "map accepts object defaults",
			typ:     iceberg.NewMapType(0, nil, 0, nil, false),
			initial: map[string]any{"a": 1}, write: map[string]any{"b": 2},
		},
		{
			name: "primitive defaults unchanged",
			typ:  iceberg.StringType{}, initial: "initial", write: "write",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field := iceberg.NestedField{
				ID: 5, Name: "field", Type: tt.typ,
				InitialDefault: tt.initial, WriteDefault: tt.write,
			}
			err := validateComplexDefault(field)
			if tt.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
				require.ErrorContains(t, err, tt.want)
			}
		})
	}
}

func TestCheckSchemaCompatibilityRejectsPopulatedStructDefaults(t *testing.T) {
	pointType := iceberg.NewStructType(iceberg.NestedField{
		ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32,
	})
	for _, tt := range []struct {
		name    string
		initial any
		write   any
	}{
		{name: "initial", initial: map[string]any{"x": 1}},
		{name: "write", write: map[string]any{"x": 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "point", Type: pointType,
				InitialDefault: tt.initial, WriteDefault: tt.write,
			})
			err := checkSchemaCompatibility(schema, 3)
			require.ErrorContains(t, err, "must have null or empty JSON object "+tt.name+"-default")
		})
	}
}
