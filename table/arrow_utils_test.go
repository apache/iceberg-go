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

package table_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/geoarrow/geoarrow-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fieldIDMeta(id string) arrow.Metadata {
	return arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: id})
}

func TestArrowToIceberg(t *testing.T) {
	tests := []struct {
		dt         arrow.DataType
		ice        iceberg.Type
		reciprocal bool
		err        string
	}{
		{&arrow.FixedSizeBinaryType{ByteWidth: 0}, iceberg.MustFixedTypeOf(0), true, ""},
		{&arrow.FixedSizeBinaryType{ByteWidth: 23}, iceberg.MustFixedTypeOf(23), true, ""},
		{&arrow.Decimal32Type{Precision: 8, Scale: 2}, iceberg.MustDecimalTypeOf(8, 2), false, ""},
		{&arrow.Decimal32Type{Precision: 8, Scale: 9}, nil, false, "invalid scale 9: must be less than or equal to precision 8"},
		{&arrow.Decimal64Type{Precision: 15, Scale: 14}, iceberg.MustDecimalTypeOf(15, 14), false, ""},
		{&arrow.Decimal128Type{Precision: 26, Scale: 20}, iceberg.MustDecimalTypeOf(26, 20), true, ""},
		{&arrow.Decimal256Type{Precision: 8, Scale: 9}, nil, false, "unsupported arrow type for conversion - decimal256(8, 9)"},
		{arrow.FixedWidthTypes.Boolean, iceberg.PrimitiveTypes.Bool, true, ""},
		{arrow.Null, iceberg.PrimitiveTypes.Unknown, true, ""},
		{arrow.PrimitiveTypes.Int8, iceberg.PrimitiveTypes.Int32, false, ""},
		{arrow.PrimitiveTypes.Uint8, iceberg.PrimitiveTypes.Int32, false, ""},
		{arrow.PrimitiveTypes.Int16, iceberg.PrimitiveTypes.Int32, false, ""},
		{arrow.PrimitiveTypes.Uint16, iceberg.PrimitiveTypes.Int32, false, ""},
		{arrow.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int32, true, ""},
		{arrow.PrimitiveTypes.Uint32, iceberg.PrimitiveTypes.Int32, false, ""},
		{arrow.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.Int64, true, ""},
		{arrow.PrimitiveTypes.Uint64, iceberg.PrimitiveTypes.Int64, false, ""},
		{arrow.FixedWidthTypes.Float16, iceberg.PrimitiveTypes.Float32, false, ""},
		{arrow.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float32, true, ""},
		{arrow.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Float64, true, ""},
		{arrow.FixedWidthTypes.Date32, iceberg.PrimitiveTypes.Date, true, ""},
		{arrow.FixedWidthTypes.Date64, nil, false, "unsupported arrow type for conversion - date64"},
		{arrow.FixedWidthTypes.Time32s, nil, false, "unsupported arrow type for conversion - time32[s]"},
		{arrow.FixedWidthTypes.Time32ms, nil, false, "unsupported arrow type for conversion - time32[ms]"},
		{arrow.FixedWidthTypes.Time64us, iceberg.PrimitiveTypes.Time, true, ""},
		{arrow.FixedWidthTypes.Time64ns, nil, false, "unsupported arrow type for conversion - time64[ns]"},
		{arrow.FixedWidthTypes.Timestamp_s, iceberg.PrimitiveTypes.TimestampTz, false, ""},
		{arrow.FixedWidthTypes.Timestamp_ms, iceberg.PrimitiveTypes.TimestampTz, false, ""},
		{arrow.FixedWidthTypes.Timestamp_us, iceberg.PrimitiveTypes.TimestampTz, true, ""},
		{arrow.FixedWidthTypes.Timestamp_ns, iceberg.PrimitiveTypes.TimestampTzNs, true, ""},
		{&arrow.TimestampType{Unit: arrow.Second}, iceberg.PrimitiveTypes.Timestamp, false, ""},
		{&arrow.TimestampType{Unit: arrow.Millisecond}, iceberg.PrimitiveTypes.Timestamp, false, ""},
		{&arrow.TimestampType{Unit: arrow.Microsecond}, iceberg.PrimitiveTypes.Timestamp, true, ""},
		{&arrow.TimestampType{Unit: arrow.Nanosecond}, iceberg.PrimitiveTypes.TimestampNs, true, ""},
		{&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "US/Pacific"}, nil, false, "unsupported arrow type for conversion - timestamp[us, tz=US/Pacific]"},
		{&arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "US/Pacific"}, nil, false, "unsupported arrow type for conversion - timestamp[ns, tz=US/Pacific]"},
		{arrow.BinaryTypes.String, iceberg.PrimitiveTypes.String, true, ""},
		{arrow.BinaryTypes.LargeString, iceberg.PrimitiveTypes.String, false, ""},
		{arrow.BinaryTypes.StringView, nil, false, "unsupported arrow type for conversion - string_view"},
		{arrow.BinaryTypes.Binary, iceberg.PrimitiveTypes.Binary, true, ""},
		{arrow.BinaryTypes.LargeBinary, iceberg.PrimitiveTypes.Binary, false, ""},
		{arrow.BinaryTypes.BinaryView, nil, false, "unsupported arrow type for conversion - binary_view"},
		{extensions.NewUUIDType(), iceberg.PrimitiveTypes.UUID, true, ""},
		{extensions.NewDefaultVariantType(), iceberg.VariantType{}, true, ""},
		{arrow.StructOf(arrow.Field{
			Name:     "foo",
			Type:     arrow.BinaryTypes.String,
			Nullable: true,
			Metadata: arrow.MetadataFrom(map[string]string{
				table.ArrowParquetFieldIDKey: "1", table.ArrowFieldDocKey: "foo doc",
			}),
		}, arrow.Field{
			Name:     "bar",
			Type:     arrow.PrimitiveTypes.Int32,
			Metadata: fieldIDMeta("2"),
		}, arrow.Field{
			Name:     "baz",
			Type:     arrow.FixedWidthTypes.Boolean,
			Nullable: true,
			Metadata: fieldIDMeta("3"),
		}), iceberg.NewStructType(
			iceberg.NestedField{ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String, Required: false, Doc: "foo doc"},
			iceberg.NestedField{ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			iceberg.NestedField{ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool, Required: false},
		), true, ""},
		{arrow.ListOfField(arrow.Field{
			Name:     "element",
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: false,
			Metadata: fieldIDMeta("1"),
		}), iceberg.NewListType(1, iceberg.PrimitiveTypes.Int32, true), true, ""},
		{arrow.LargeListOfField(arrow.Field{
			Name:     "element",
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: false,
			Metadata: fieldIDMeta("1"),
		}), iceberg.NewListType(1, iceberg.PrimitiveTypes.Int32, true), false, ""},
		{arrow.FixedSizeListOfField(1, arrow.Field{
			Name:     "element",
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: false,
			Metadata: fieldIDMeta("1"),
		}), iceberg.NewListType(1, iceberg.PrimitiveTypes.Int32, true), false, ""},
		{
			arrow.MapOfWithMetadata(arrow.PrimitiveTypes.Int32,
				fieldIDMeta("1"),
				arrow.BinaryTypes.String, fieldIDMeta("2")),
			iceberg.NewMapType(1, iceberg.PrimitiveTypes.Int32, 2, iceberg.PrimitiveTypes.String, false), true, "",
		},
		{&arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int32,
			ValueType: arrow.BinaryTypes.String,
		}, iceberg.PrimitiveTypes.String, false, ""},
		{&arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int32,
			ValueType: arrow.PrimitiveTypes.Int32,
		}, iceberg.PrimitiveTypes.Int32, false, ""},
		{&arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int64,
			ValueType: arrow.PrimitiveTypes.Float64,
		}, iceberg.PrimitiveTypes.Float64, false, ""},
		{arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String), iceberg.PrimitiveTypes.String, false, ""},
		{arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Float64), iceberg.PrimitiveTypes.Float64, false, ""},
		{arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int16), iceberg.PrimitiveTypes.Int32, false, ""},
	}

	for _, tt := range tests {
		t.Run(tt.dt.String(), func(t *testing.T) {
			out, err := table.ArrowTypeToIceberg(tt.dt, false)
			if tt.err == "" {
				require.NoError(t, err)
				assert.True(t, out.Equals(tt.ice), out.String(), tt.ice.String())
			} else {
				assert.ErrorContains(t, err, tt.err)
			}

			if tt.reciprocal {
				result, err := table.TypeToArrowType(tt.ice, true, false)
				require.NoError(t, err)
				assert.True(t, arrow.TypeEqual(tt.dt, result), tt.dt.String(), result.String())
			}
		})
	}
}

func TestArrowSchemaToIceberg(t *testing.T) {
	tests := []struct {
		name     string
		sc       *arrow.Schema
		expected string
		err      string
	}{
		{"simple", arrow.NewSchema([]arrow.Field{
			{
				Name: "foo", Nullable: true, Type: arrow.BinaryTypes.String,
				Metadata: fieldIDMeta("1"),
			},
			{
				Name: "bar", Nullable: false, Type: arrow.PrimitiveTypes.Int32,
				Metadata: fieldIDMeta("2"),
			},
			{
				Name: "baz", Nullable: true, Type: arrow.FixedWidthTypes.Boolean,
				Metadata: fieldIDMeta("3"),
			},
		}, nil), `table {
	1: foo: optional string
	2: bar: required int
	3: baz: optional boolean
}`, ""},
		{"nested", arrow.NewSchema([]arrow.Field{
			{
				Name: "qux", Nullable: false, Metadata: fieldIDMeta("4"),
				Type: arrow.ListOfField(arrow.Field{
					Name:     "element",
					Type:     arrow.BinaryTypes.String,
					Metadata: fieldIDMeta("5"),
				}),
			},
			{
				Name: "quux", Nullable: false, Metadata: fieldIDMeta("6"),
				Type: arrow.MapOfWithMetadata(arrow.BinaryTypes.String, fieldIDMeta("7"),
					arrow.MapOfWithMetadata(arrow.BinaryTypes.String, fieldIDMeta("9"),
						arrow.PrimitiveTypes.Int32, fieldIDMeta("10")), fieldIDMeta("8")),
			},
			{
				Name: "location", Nullable: false, Metadata: fieldIDMeta("11"),
				Type: arrow.ListOfField(
					arrow.Field{
						Name: "element", Metadata: fieldIDMeta("12"),
						Type: arrow.StructOf(
							arrow.Field{
								Name: "latitude", Nullable: true,
								Type: arrow.PrimitiveTypes.Float32, Metadata: fieldIDMeta("13"),
							},
							arrow.Field{
								Name: "longitude", Nullable: true,
								Type: arrow.PrimitiveTypes.Float32, Metadata: fieldIDMeta("14"),
							},
						),
					}),
			},
			{
				Name: "person", Nullable: true, Metadata: fieldIDMeta("15"),
				Type: arrow.StructOf(
					arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: fieldIDMeta("16")},
					arrow.Field{Name: "age", Type: arrow.PrimitiveTypes.Int32, Metadata: fieldIDMeta("17")},
				),
			},
		}, nil), `table {
	4: qux: required list<string>
	6: quux: required map<string, map<string, int>>
	11: location: required list<struct<13: latitude: optional float, 14: longitude: optional float>>
	15: person: optional struct<16: name: optional string, 17: age: required int>
}`, ""},
		{"missing ids", arrow.NewSchema([]arrow.Field{
			{Name: "foo", Type: arrow.BinaryTypes.String, Nullable: false},
		}, nil), "", "arrow schema does not have field-ids and no name mapping provided"},
		{"missing ids partial", arrow.NewSchema([]arrow.Field{
			{Name: "foo", Type: arrow.BinaryTypes.String, Metadata: fieldIDMeta("1")},
			{Name: "bar", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		}, nil), "", "arrow schema does not have field-ids and no name mapping provided"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := table.ArrowSchemaToIceberg(tt.sc, true, nil)
			if tt.err == "" {
				require.NoError(t, err)
				assert.Equal(t, tt.expected, out.String())
			} else {
				assert.ErrorContains(t, err, tt.err)
			}
		})
	}
}

var (
	icebergSchemaNested = iceberg.NewSchema(0,
		iceberg.NestedField{
			ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String, Required: true,
		},
		iceberg.NestedField{
			ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true,
		},
		iceberg.NestedField{
			ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool, Required: false,
		},
		iceberg.NestedField{
			ID: 4, Name: "qux", Required: true, Type: iceberg.NewListType(5, iceberg.PrimitiveTypes.String, false),
		},
		iceberg.NestedField{
			ID: 6, Name: "quux",
			Type:     iceberg.NewMapType(7, iceberg.PrimitiveTypes.String, 8, iceberg.NewMapType(9, iceberg.PrimitiveTypes.String, 10, iceberg.PrimitiveTypes.Int32, false), false),
			Required: true,
		},
		iceberg.NestedField{
			ID: 11, Name: "location", Type: iceberg.NewListType(12, iceberg.NewStructType(
				iceberg.NestedField{ID: 13, Name: "latitude", Type: iceberg.PrimitiveTypes.Float32, Required: true},
				iceberg.NestedField{ID: 14, Name: "longitude", Type: iceberg.PrimitiveTypes.Float32, Required: true},
			), false),
			Required: true,
		},
		iceberg.NestedField{
			ID:   15,
			Name: "person",
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 16, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
				iceberg.NestedField{ID: 17, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: true},
			),
			Required: false,
		},
	)

	icebergSchemaSimple = iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool},
	)
)

func TestArrowSchemaRoundTripConversion(t *testing.T) {
	schemas := []*iceberg.Schema{
		icebergSchemaSimple,
		icebergSchemaNested,
	}

	for _, tt := range schemas {
		sc, err := table.SchemaToArrowSchema(tt, nil, true, false)
		require.NoError(t, err)

		ice, err := table.ArrowSchemaToIceberg(sc, false, nil)
		require.NoError(t, err)

		assert.True(t, tt.Equals(ice), tt.String(), ice.String())
	}
}

func TestVariantArrowConversion(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.VariantType{}},
	)

	t.Run("round trip with field ids", func(t *testing.T) {
		arrowSc, err := table.SchemaToArrowSchema(sc, nil, true, false)
		require.NoError(t, err)

		assert.Equal(t, 2, arrowSc.NumFields())

		dataField := arrowSc.Field(1)
		ext, ok := dataField.Type.(arrow.ExtensionType)
		require.True(t, ok, "expected extension type, got %T", dataField.Type)
		assert.Equal(t, extensions.VariantExtensionName, ext.ExtensionName())

		ice, err := table.ArrowSchemaToIceberg(arrowSc, false, nil)
		require.NoError(t, err)
		assert.True(t, ice.Field(1).Type.Equals(iceberg.VariantType{}))
		assert.True(t, ice.Field(0).Type.Equals(iceberg.PrimitiveTypes.Timestamp))
	})

	t.Run("large binary storage", func(t *testing.T) {
		arrowSc, err := table.SchemaToArrowSchema(sc, nil, true, true)
		require.NoError(t, err)

		dataField := arrowSc.Field(1)
		ext, ok := dataField.Type.(arrow.ExtensionType)
		require.True(t, ok)

		st, ok := ext.StorageType().(*arrow.StructType)
		require.True(t, ok, "expected struct storage type, got %T", ext.StorageType())
		assert.Equal(t, "metadata", st.Field(0).Name)
		assert.Equal(t, "value", st.Field(1).Name)
		assert.Equal(t, arrow.BinaryTypes.LargeBinary, st.Field(0).Type)
		assert.Equal(t, arrow.BinaryTypes.LargeBinary, st.Field(1).Type)
	})

	t.Run("multiple variant columns", func(t *testing.T) {
		multiSc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "v1", Type: iceberg.VariantType{}},
			iceberg.NestedField{ID: 3, Name: "v2", Type: iceberg.VariantType{}},
		)

		arrowSc, err := table.SchemaToArrowSchema(multiSc, nil, true, false)
		require.NoError(t, err)
		assert.Equal(t, 3, arrowSc.NumFields())

		for _, idx := range []int{1, 2} {
			ext, ok := arrowSc.Field(idx).Type.(arrow.ExtensionType)
			require.True(t, ok, "field %d should be extension type", idx)
			assert.Equal(t, extensions.VariantExtensionName, ext.ExtensionName())
		}

		ice, err := table.ArrowSchemaToIceberg(arrowSc, false, nil)
		require.NoError(t, err)
		assert.True(t, ice.Field(1).Type.Equals(iceberg.VariantType{}))
		assert.True(t, ice.Field(2).Type.Equals(iceberg.VariantType{}))
	})
}

func assertGeoArrowWKB(t *testing.T, dt arrow.DataType, storage arrow.DataType, want geoarrow.Metadata) {
	t.Helper()

	wkb, ok := dt.(*geoarrow.WKBType)
	require.True(t, ok, "expected *geoarrow.WKBType, got %T", dt)
	assert.Equal(t, "geoarrow.wkb", wkb.ExtensionName())
	assert.True(t, arrow.TypeEqual(storage, wkb.StorageType()))
	assert.Equal(t, want.CRS, wkb.Metadata().CRS)
	assert.Equal(t, want.Edges, wkb.Metadata().Edges)
}

func assertGeoArrowWKBMetadataJSON(t *testing.T, dt arrow.DataType, storage arrow.DataType, wantJSON string) {
	t.Helper()

	wkb, ok := dt.(*geoarrow.WKBType)
	require.True(t, ok, "expected *geoarrow.WKBType, got %T", dt)
	assert.Equal(t, "geoarrow.wkb", wkb.ExtensionName())
	assert.True(t, arrow.TypeEqual(storage, wkb.StorageType()))

	var want map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(wantJSON), &want))

	meta := wkb.Metadata()

	if wantCRS, ok := want["crs"]; ok {
		assert.JSONEq(t, string(wantCRS), string(meta.CRS), "crs mismatch")
	} else {
		assert.Empty(t, meta.CRS, "expected omitted crs")
	}

	if wantEdges, ok := want["edges"]; ok {
		var edges string
		require.NoError(t, json.Unmarshal(wantEdges, &edges))
		assert.Equal(t, geoarrow.EdgeInterpolation(edges), meta.Edges, "edges mismatch")
	} else {
		assert.Empty(t, meta.Edges, "expected omitted edges")
	}
}

func jsonCRS(s string) json.RawMessage {
	raw, _ := json.Marshal(s)

	return raw
}

func TestIcebergGeoTypesToArrowSchema(t *testing.T) {
	geomSRID, err := iceberg.GeometryTypeOf("srid:4326")
	require.NoError(t, err)
	geogKarney, err := iceberg.GeographyTypeOf("srid:4269", "karney")
	require.NoError(t, err)
	geomSRID0, err := iceberg.GeometryTypeOf("srid:0")
	require.NoError(t, err)
	geomEPSG4267, err := iceberg.GeometryTypeOf("EPSG:4267")
	require.NoError(t, err)
	geogSpherical, err := iceberg.GeographyTypeOf("OGC:CRS84", "spherical")
	require.NoError(t, err)
	geogKarneyDefaultCRS, err := iceberg.GeographyTypeOf("OGC:CRS84", "karney")
	require.NoError(t, err)
	geogVincenty, err := iceberg.GeographyTypeOf("OGC:CRS84", "vincenty")
	require.NoError(t, err)
	geogAndoyer, err := iceberg.GeographyTypeOf("OGC:CRS84", "andoyer")
	require.NoError(t, err)
	geogThomas, err := iceberg.GeographyTypeOf("OGC:CRS84", "thomas")
	require.NoError(t, err)
	geogSRID0, err := iceberg.GeographyTypeOf("srid:0", "spherical")
	require.NoError(t, err)
	geogEPSG4267, err := iceberg.GeographyTypeOf("EPSG:4267", "spherical")
	require.NoError(t, err)
	geomCustomCRS, err := iceberg.GeometryTypeOf("my-custom-crs")
	require.NoError(t, err)
	defaultGeometry, err := iceberg.GeometryTypeOf("OGC:CRS84")
	require.NoError(t, err)
	geomEPSG3857, err := iceberg.GeometryTypeOf("EPSG:3857")
	require.NoError(t, err)
	geogEPSG4267Karney, err := iceberg.GeographyTypeOf("EPSG:4267", "karney")
	require.NoError(t, err)

	typeCases := []struct {
		name             string
		ice              iceberg.Type
		geoarrowMetaJSON string
	}{
		// Note that these tests below are based on arrow-rs tests (https://github.com/apache/arrow-rs/pull/10065)
		// Geometry with default CRS (defaults to OGC:CRS84 per Parquet spec)
		{
			name:             "geometry_default_crs",
			ice:              iceberg.GeometryType{},
			geoarrowMetaJSON: `{"crs":"OGC:CRS84"}`,
		},
		// Geometry with custom CRSes (authority:code and partial projjson)
		{
			name:             "geometry_epsg_4267",
			ice:              geomEPSG4267,
			geoarrowMetaJSON: `{"crs":"EPSG:4267"}`,
		},
		{
			name:             "geometry_custom_string_crs",
			ice:              geomCustomCRS,
			geoarrowMetaJSON: `{"crs":"my-custom-crs"}`,
		},
		// Geography with default CRS (default OGC:CRS84, spherical edges)
		{
			name:             "geography_default_crs",
			ice:              iceberg.GeographyType{},
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"spherical"}`,
		},
		// Geography with explicit edges
		{
			name:             "geography_explicit_spherical",
			ice:              geogSpherical,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"spherical"}`,
		},
		{
			name:             "geography_karney",
			ice:              geogKarneyDefaultCRS,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"karney"}`,
		},
		{
			name:             "geography_vincenty",
			ice:              geogVincenty,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"vincenty"}`,
		},
		{
			name:             "geography_andoyer",
			ice:              geogAndoyer,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"andoyer"}`,
		},
		{
			name:             "geography_thomas",
			ice:              geogThomas,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"thomas"}`,
		},
		// Geography with custom CRSes (authority:code and partial projjson)
		{
			name:             "geography_epsg_4267",
			ice:              geogEPSG4267,
			geoarrowMetaJSON: `{"crs":"EPSG:4267","edges":"spherical"}`,
		},
		// Happy path SRID
		{
			name:             "geometry_srid_4326",
			ice:              geomSRID,
			geoarrowMetaJSON: `{"crs":"4326", "crs_type":"srid"}`,
		},
		// srid:0 means an unknown CRS, which must be written explicitly: an omitted
		// CRS means OGC:CRS84 per the Parquet geospatial spec.
		{
			name:             "geometry_srid_0",
			ice:              geomSRID0,
			geoarrowMetaJSON: `{"crs":"0","crs_type":"srid"}`,
		},
		{
			name:             "geography_srid_0",
			ice:              geogSRID0,
			geoarrowMetaJSON: `{"crs":"0","crs_type":"srid","edges":"spherical"}`,
		},
	}

	// The following tests focus on edge cases and pinning specific behavior for read case
	readOnlyCases := []struct {
		name             string
		ice              iceberg.Type
		geoarrowMetaJSON string
	}{
		{
			// Pin that a present crs_type without CRS still follows the default CRS.
			name:             "geometry_no_crs_with_crs_type",
			ice:              defaultGeometry,
			geoarrowMetaJSON: `{"crs_type":"authority_code"}`,
		},
		{
			name:             "case_insensitive_default_geometry",
			ice:              defaultGeometry,
			geoarrowMetaJSON: `{"crs":"OgC:cRs84"}`,
		},
		{
			name:             "case_insensitive_default_geometry_epsg_4326",
			ice:              defaultGeometry,
			geoarrowMetaJSON: `{"crs":"EpSg:4326"}`,
		},
		{
			name:             "geometry_epsg_4326",
			ice:              defaultGeometry,
			geoarrowMetaJSON: `{"crs":"epsg:4326"}`,
		},
		{
			// EPSG:4326 is canonicalized before crs_type validation, so a mismatched type still maps to the default CRS.
			name:             "geometry_epsg_4326_incorrect_type",
			ice:              defaultGeometry,
			geoarrowMetaJSON: `{"crs":"EPSG:4326","crs_type":"projjson"}`,
		},
		{
			name:             "geometry_epsg_4326_wkt2_type",
			ice:              defaultGeometry,
			geoarrowMetaJSON: `{"crs":"EPSG:4326","crs_type":"wkt2:2019"}`,
		},

		// Translated from arrow-rs geo logical type read tests (https://github.com/apache/arrow-rs/pull/10065)
		// An omitted CRS means the default CRS, so this is plain GEOMETRY
		{
			name:             "geometry_no_crs",
			ice:              defaultGeometry,
			geoarrowMetaJSON: `{}`,
		},
		// Geometry with string CRS
		{
			name:             "geometry_epsg_4267_from_crs",
			ice:              geomEPSG4267,
			geoarrowMetaJSON: `{"crs":"EPSG:4267"}`,
		},
		// Geometry with PROJJSON CRS
		{
			name:             "geometry_projjson_epsg_3857",
			ice:              geomEPSG3857,
			geoarrowMetaJSON: `{"crs":{"id":{"authority":"EPSG","code":3857}}}`,
		},
		// Geometry with lon/lat CRSes (canonically removed because lon/lat is the
		// default Iceberg CRS)
		{
			name:             "geometry_ogc_crs84_canonical",
			ice:              iceberg.GeometryType{},
			geoarrowMetaJSON: `{"crs":"OGC:CRS84"}`,
		},
		{
			name:             "geometry_epsg_4326_canonical",
			ice:              iceberg.GeometryType{},
			geoarrowMetaJSON: `{"crs":"EPSG:4326"}`,
		},
		{
			name:             "geometry_projjson_epsg_4326_canonical",
			ice:              iceberg.GeometryType{},
			geoarrowMetaJSON: `{"crs":{"id":{"authority":"EPSG","code":4326}}}`,
		},
		{
			name:             "geometry_projjson_epsg_4326_string_code_canonical",
			ice:              iceberg.GeometryType{},
			geoarrowMetaJSON: `{"crs":{"id":{"authority":"EPSG","code":"4326"}}}`,
		},
		{
			name:             "geometry_projjson_ogc_crs84_canonical",
			ice:              iceberg.GeometryType{},
			geoarrowMetaJSON: `{"crs":{"id":{"authority":"OGC","code":"CRS84"}}}`,
		},
		// An explicit srid CRS is preserved; only an absent CRS means the default
		{
			name:             "geometry_explicit_srid_0",
			ice:              geomSRID0,
			geoarrowMetaJSON: `{"crs":"0","crs_type":"srid"}`,
		},
		// A writer that stores the srid already prefixed keeps a single prefix
		{
			name:             "geometry_prefixed_srid_0",
			ice:              geomSRID0,
			geoarrowMetaJSON: `{"crs":"srid:0","crs_type":"srid"}`,
		},
		// Geography with no CRS, spherical edges: both are the Iceberg defaults
		{
			name:             "geography_no_crs_spherical",
			ice:              iceberg.GeographyType{},
			geoarrowMetaJSON: `{"edges":"spherical"}`,
		},
		// Geography with no CRS keeps its explicit edge algorithm
		{
			name:             "geography_no_crs_karney",
			ice:              geogKarneyDefaultCRS,
			geoarrowMetaJSON: `{"edges":"karney"}`,
		},
		// Geography with OGC:CRS84 and spherical edges
		{
			name:             "geography_ogc_crs84_spherical_canonical",
			ice:              iceberg.GeographyType{},
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"spherical"}`,
		},
		// Geography with different edge algorithms
		{
			name:             "geography_ogc_crs84_karney",
			ice:              geogKarneyDefaultCRS,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"karney"}`,
		},
		{
			name:             "geography_ogc_crs84_vincenty",
			ice:              geogVincenty,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"vincenty"}`,
		},
		{
			name:             "geography_ogc_crs84_andoyer",
			ice:              geogAndoyer,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"andoyer"}`,
		},
		{
			name:             "geography_ogc_crs84_thomas",
			ice:              geogThomas,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","edges":"thomas"}`,
		},
		// Geography with custom CRS and edges
		{
			name:             "geography_epsg_4267_karney",
			ice:              geogEPSG4267Karney,
			geoarrowMetaJSON: `{"crs":"EPSG:4267","edges":"karney"}`,
		},
		// Geography with PROJJSON CRS
		{
			name:             "geography_projjson_epsg_4267_spherical",
			ice:              geogEPSG4267,
			geoarrowMetaJSON: `{"crs":{"id":{"authority":"EPSG","code":4267}},"edges":"spherical"}`,
		},
	}

	for _, tt := range typeCases {
		t.Run("iceberg_to_arrow/"+tt.name, func(t *testing.T) {
			result, err := table.TypeToArrowType(tt.ice, true, false)
			require.NoError(t, err)
			assertGeoArrowWKBMetadataJSON(t, result, arrow.BinaryTypes.Binary, tt.geoarrowMetaJSON)
		})
	}

	for _, tt := range typeCases {
		t.Run("iceberg_to_arrow_round_trip/"+tt.name, func(t *testing.T) {
			arrowType, err := table.TypeToArrowType(tt.ice, true, false)
			require.NoError(t, err)

			iceType, err := table.ArrowTypeToIceberg(arrowType, false)
			require.NoError(t, err)
			assert.True(t, tt.ice.Equals(iceType), "expected %s, got %s", tt.ice, iceType)
		})
	}

	for _, tt := range append(typeCases, readOnlyCases...) {
		t.Run("arrow_to_iceberg/"+tt.name, func(t *testing.T) {
			arrowType, err := geoarrow.NewWKBType().Deserialize(arrow.BinaryTypes.Binary, tt.geoarrowMetaJSON)
			require.NoError(t, err)

			iceType, err := table.ArrowTypeToIceberg(arrowType, false)
			require.NoError(t, err)
			assert.True(t, tt.ice.Equals(iceType), "expected %s, got %s", tt.ice, iceType)
		})
	}

	t.Run("type/geometry_vs_geography_edge_differentiation", func(t *testing.T) {
		geomResult, err := table.TypeToArrowType(iceberg.GeometryType{}, true, false)
		require.NoError(t, err)
		geogResult, err := table.TypeToArrowType(iceberg.GeographyType{}, true, false)
		require.NoError(t, err)

		geomWKB, ok := geomResult.(*geoarrow.WKBType)
		require.True(t, ok)
		geogWKB, ok := geogResult.(*geoarrow.WKBType)
		require.True(t, ok)

		assert.Equal(t, geoarrow.EdgePlanar, geomWKB.Metadata().Edges)
		assert.Equal(t, geoarrow.EdgeSpherical, geogWKB.Metadata().Edges)
	})

	t.Run("large_binary_storage", func(t *testing.T) {
		result, err := table.TypeToArrowType(iceberg.GeometryType{}, true, true)
		require.NoError(t, err)
		assertGeoArrowWKB(t, result, arrow.BinaryTypes.LargeBinary, geoarrow.Metadata{CRS: jsonCRS("OGC:CRS84")})
	})

	t.Run("epsg_4326_behavior", func(t *testing.T) {
		geom, err := iceberg.GeometryTypeOf("EPSG:4326")
		require.NoError(t, err)

		geomResult, err := table.TypeToArrowType(geom, true, false)
		require.NoError(t, err)

		geomWKB, ok := geomResult.(*geoarrow.WKBType)
		assert.True(t, ok)

		meta := geomWKB.Metadata()
		assert.Equal(t, jsonCRS("OGC:CRS84"), meta.CRS)
		assert.Equal(t, geoarrow.EdgePlanar, meta.Edges)
		assert.Equal(t, geoarrow.CRSTypeAuthorityCode, meta.CRSType)

		roundTripGeom, err := table.ArrowTypeToIceberg(geomWKB, false)
		require.NoError(t, err)

		g, ok := roundTripGeom.(iceberg.GeometryType)
		require.True(t, ok)

		assert.Equal(t, "OGC:CRS84", g.CRS())
		assert.Equal(t, defaultGeometry, g)
	})

	t.Run("geoarrow_wkb_without_edges_reads_as_geometry", func(t *testing.T) {
		arrowType, err := geoarrow.NewWKBType().Deserialize(arrow.BinaryTypes.Binary, `{"crs":"OGC:CRS84"}`)
		require.NoError(t, err)

		iceType, err := table.ArrowTypeToIceberg(arrowType, false)
		require.NoError(t, err)

		geom, ok := iceType.(iceberg.GeometryType)
		require.True(t, ok, "expected geometry, got %T", iceType)
		assert.Equal(t, "OGC:CRS84", geom.CRS())
	})

	t.Run("projjson_error_behavior", func(t *testing.T) {
		const projjson = `{"type":"GeographicCRS","name":"Custom WGS 84"}`
		geom, err := iceberg.GeometryTypeOf("projjson:my-custom-crs")
		require.NoError(t, err)

		_, err = table.TypeToArrowType(geom, true, false)
		require.Error(t, err)
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		require.ErrorContains(t, err, "could not be resolved from table properties")

		geomArrow, err := table.TypeToArrowTypeWithOptions(geom, table.ArrowSchemaOptions{
			IncludeFieldIDs: true,
			TableProperties: iceberg.Properties{"my-custom-crs": projjson},
		})
		require.NoError(t, err)
		geomWKB, ok := geomArrow.(*geoarrow.WKBType)
		require.True(t, ok)
		assert.Equal(t, geoarrow.CRSTypePROJJSON, geomWKB.Metadata().CRSType)
		assert.JSONEq(t, projjson, string(geomWKB.Metadata().CRS))

		// Geography goes through VisitGeography; assert the projjson rejection
		// surfaces symmetrically through the visitor recover.
		geog, err := iceberg.GeographyTypeOf("projjson:my-custom-crs", "spherical")
		require.NoError(t, err)

		_, err = table.TypeToArrowType(geog, true, false)
		require.Error(t, err)
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		require.ErrorContains(t, err, "could not be resolved from table properties")

		stringArrowType, err := geoarrow.NewWKBType().Deserialize(arrow.BinaryTypes.Binary,
			`{"crs_type":"projjson","crs":"EPSG:3857"}`)
		require.NoError(t, err)

		_, err = table.ArrowTypeToIceberg(stringArrowType, false)
		require.Error(t, err)
		require.ErrorContains(t, err, "CRS type projjson not supported for string CRS")

		arrowType, err := geoarrow.NewWKBType().Deserialize(arrow.BinaryTypes.Binary,
			`{"crs_type":"projjson","crs":{"id":{"authority":"OGC", "code":"CRS84"}}}`)
		require.NoError(t, err)

		_, err = table.ArrowTypeToIceberg(arrowType, false)
		require.Error(t, err)
		require.ErrorContains(t, err, "projjson metadata requires table schema and properties")

		tableSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "geom", Type: geom, Required: false},
		)
		arrowSchema := arrow.NewSchema([]arrow.Field{{
			Name:     "geom",
			Type:     arrowType,
			Nullable: true,
			Metadata: arrow.NewMetadata([]string{table.ArrowParquetFieldIDKey}, []string{"1"}),
		}}, nil)

		g, err := table.ArrowSchemaToIcebergWithOptions(arrowSchema, table.ArrowToIcebergOptions{
			TableSchema:     tableSchema,
			TableProperties: iceberg.Properties{"my-custom-crs": `{"id":{"authority":"OGC", "code":"CRS84"}}`},
		})
		require.NoError(t, err)
		assert.True(t, tableSchema.Equals(g), "expected %s, got %s", tableSchema, g)

		t.Run("table_property_json_mismatch", func(t *testing.T) {
			mismatched, err := table.ArrowSchemaToIcebergWithOptions(arrowSchema, table.ArrowToIcebergOptions{
				TableSchema:     tableSchema,
				TableProperties: iceberg.Properties{"my-custom-crs": `{"id":{"authority":"EPSG", "code":3857}}`},
			})
			require.Error(t, err)
			require.Nil(t, mismatched)
			require.ErrorContains(t, err, "does not match table property")
		})

		t.Run("missing_field_id", func(t *testing.T) {
			noIDSchema := arrow.NewSchema([]arrow.Field{{
				Name:     "geom",
				Type:     arrowType,
				Nullable: true,
			}}, nil)

			noID, err := table.ArrowSchemaToIcebergWithOptions(noIDSchema, table.ArrowToIcebergOptions{
				NameMapping:     tableSchema.NameMapping(),
				TableSchema:     tableSchema,
				TableProperties: iceberg.Properties{"my-custom-crs": `{"id":{"authority":"OGC", "code":"CRS84"}}`},
			})
			require.Error(t, err)
			require.Nil(t, noID)
			require.ErrorContains(t, err, "requires field IDs")
		})
	})

	t.Run("wkt2:2019_error_behavior", func(t *testing.T) {
		arrowType, err := geoarrow.NewWKBType().Deserialize(arrow.BinaryTypes.Binary,
			`{"crs_type":"wkt2:2019","crs":"GEOGCRS[\"WGS 84\",DATUM[\"World Geodetic System 1984\",ELLIPSOID[\"WGS 84\",6378137,298.257223563]],CS[ellipsoidal,2],AXIS[\"geodetic latitude (Lat)\",north],AXIS[\"geodetic longitude (Lon)\",east],ID[\"EPSG\",4326]]"}`)
		require.NoError(t, err)

		_, err = table.ArrowTypeToIceberg(arrowType, false)
		require.Error(t, err)
		require.ErrorContains(t, err, "CRS type wkt2:2019 not supported")

		arrowTypeWithoutCRSType, err := geoarrow.NewWKBType().Deserialize(arrow.BinaryTypes.Binary,
			`{"crs":"GEOGCRS[\"WGS 84\",DATUM[\"World Geodetic System 1984\",ELLIPSOID[\"WGS 84\",6378137,298.257223563]],CS[ellipsoidal,2],AXIS[\"geodetic latitude (Lat)\",north],AXIS[\"geodetic longitude (Lon)\",east],ID[\"EPSG\",4326]]"}`)
		require.NoError(t, err)

		_, err = table.ArrowTypeToIceberg(arrowTypeWithoutCRSType, false)
		require.Error(t, err)
		require.ErrorContains(t, err, "CRS type wkt2:2019 not supported")
	})

	t.Run("schema", func(t *testing.T) {
		iceSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "point", Type: iceberg.GeometryType{}, Required: false},
			iceberg.NestedField{ID: 2, Name: "loc", Type: geomSRID, Required: true},
			iceberg.NestedField{ID: 3, Name: "area", Type: iceberg.GeographyType{}, Required: false},
			iceberg.NestedField{ID: 4, Name: "region", Type: geogKarney, Required: false},
			iceberg.NestedField{
				ID:       5,
				Name:     "locations",
				Type:     iceberg.NewListType(6, geomSRID, true),
				Required: true,
			},
		)

		arrowSc, err := table.SchemaToArrowSchema(iceSchema, nil, true, false)
		require.NoError(t, err)
		require.Equal(t, 5, arrowSc.NumFields())

		wantFields := []struct {
			name     string
			nullable bool
			fieldID  string
			wantMeta geoarrow.Metadata
		}{
			{"point", true, "1", geoarrow.Metadata{CRS: jsonCRS("OGC:CRS84")}},
			{"loc", false, "2", geoarrow.Metadata{CRS: jsonCRS("4326"), CRSType: geoarrow.CRSTypeSRID}},
			{"area", true, "3", geoarrow.Metadata{CRS: jsonCRS("OGC:CRS84"), Edges: geoarrow.EdgeSpherical}},
			{"region", true, "4", geoarrow.Metadata{CRS: jsonCRS("4269"), CRSType: geoarrow.CRSTypeSRID, Edges: geoarrow.EdgeKarney}},
		}

		for i, want := range wantFields {
			field := arrowSc.Field(i)
			assert.Equal(t, want.name, field.Name)
			assert.Equal(t, want.nullable, field.Nullable)
			fieldID, ok := field.Metadata.GetValue(table.ArrowParquetFieldIDKey)
			require.True(t, ok)
			assert.Equal(t, want.fieldID, fieldID)
			assertGeoArrowWKB(t, field.Type, arrow.BinaryTypes.Binary, want.wantMeta)
		}

		listField := arrowSc.Field(4)
		assert.Equal(t, "locations", listField.Name)
		assert.False(t, listField.Nullable)
		listFieldID, ok := listField.Metadata.GetValue(table.ArrowParquetFieldIDKey)
		require.True(t, ok)
		assert.Equal(t, "5", listFieldID)
		listType, ok := listField.Type.(*arrow.ListType)
		require.True(t, ok, "expected list type, got %T", listField.Type)

		elemField := listType.ElemField()
		assert.Equal(t, "element", elemField.Name)
		assert.False(t, elemField.Nullable)
		elemFieldID, ok := elemField.Metadata.GetValue(table.ArrowParquetFieldIDKey)
		require.True(t, ok)
		assert.Equal(t, "6", elemFieldID)
		assertGeoArrowWKB(t, elemField.Type, arrow.BinaryTypes.Binary, geoarrow.Metadata{
			CRS:     jsonCRS("4326"),
			CRSType: geoarrow.CRSTypeSRID,
		})
	})
}

func TestVariantArrayBuilderLargeValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bldr := extensions.NewVariantBuilder(mem, extensions.NewDefaultVariantType())
	defer bldr.Release()

	mkVariant := func(v any) variant.Value {
		var b variant.Builder
		require.NoError(t, b.Append(v))
		val, err := b.Build()
		require.NoError(t, err)

		return val
	}

	const arrayLen = 300
	elems := make([]any, arrayLen)
	for i := range elems {
		elems[i] = int64(i)
	}
	bldr.Append(mkVariant(elems))

	const objFields = 40
	obj := make(map[string]any, objFields)
	for i := range objFields {
		obj["k"+strconv.Itoa(i)] = int64(i)
	}
	bldr.Append(mkVariant(obj))

	arr := bldr.NewArray()
	defer arr.Release()

	varr, ok := arr.(*extensions.VariantArray)
	require.True(t, ok)
	require.Equal(t, 2, varr.Len())

	v0, err := varr.Value(0)
	require.NoError(t, err)
	require.NotEmpty(t, v0.Bytes())

	v1, err := varr.Value(1)
	require.NoError(t, err)
	require.NotEmpty(t, v1.Bytes())
}

func TestVariantProjectionExclusion(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.VariantType{}},
	)

	projected, err := iceberg.PruneColumns(sc, map[int]iceberg.Void{1: {}}, false)
	require.NoError(t, err)
	assert.Equal(t, 1, projected.NumFields())
	assert.Equal(t, "id", projected.Field(0).Name)

	arrowSc, err := table.SchemaToArrowSchema(projected, nil, true, false)
	require.NoError(t, err)
	assert.Equal(t, 1, arrowSc.NumFields())
	assert.Equal(t, "id", arrowSc.Field(0).Name)
}

// Imported columns without Iceberg field IDs are legal in a name mapping.
// Schema conversion must keep their unknown ID rather than failing.
func TestArrowSchemaWithOptionalNameMappingIDs(t *testing.T) {
	source := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "external", Type: arrow.BinaryTypes.String},
	}, nil)
	mapping := iceberg.NameMapping{
		{FieldID: new(7), Names: []string{"id"}},
		{Names: []string{"external"}},
	}

	result, err := table.ArrowSchemaToIceberg(source, false, mapping)
	require.NoError(t, err)
	require.Equal(t, 7, result.Field(0).ID)
	require.Equal(t, -1, result.Field(1).ID)
}

func TestArrowSchemaWithNameMapping(t *testing.T) {
	schemaWithoutIDs := arrow.NewSchema([]arrow.Field{
		{Name: "foo", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "bar", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "baz", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
	}, nil)

	schemaNestedWithoutIDs := arrow.NewSchema([]arrow.Field{
		{Name: "foo", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "bar", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "baz", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "qux", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: false},
		{Name: "quux", Type: arrow.MapOf(arrow.BinaryTypes.String,
			arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)), Nullable: false},
		{Name: "location", Type: arrow.ListOf(arrow.StructOf(
			arrow.Field{Name: "latitude", Type: arrow.PrimitiveTypes.Float32, Nullable: false},
			arrow.Field{Name: "longitude", Type: arrow.PrimitiveTypes.Float32, Nullable: false},
		)), Nullable: false},
		{Name: "person", Type: arrow.StructOf(
			arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
			arrow.Field{Name: "age", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		), Nullable: true},
	}, nil)

	tests := []struct {
		name     string
		schema   *arrow.Schema
		mapping  iceberg.NameMapping
		expected *iceberg.Schema
		err      string
	}{
		{"simple", schemaWithoutIDs, iceberg.NameMapping{
			{FieldID: new(1), Names: []string{"foo"}},
			{FieldID: new(2), Names: []string{"bar"}},
			{FieldID: new(3), Names: []string{"baz"}},
		}, icebergSchemaSimple, ""},
		{"field missing", schemaWithoutIDs, iceberg.NameMapping{
			{FieldID: new(1), Names: []string{"foo"}},
		}, nil, "field missing from name mapping: bar"},
		{"nested schema", schemaNestedWithoutIDs, iceberg.NameMapping{
			{FieldID: new(1), Names: []string{"foo"}},
			{FieldID: new(2), Names: []string{"bar"}},
			{FieldID: new(3), Names: []string{"baz"}},
			{
				FieldID: new(4), Names: []string{"qux"},
				Fields: []iceberg.MappedField{{FieldID: new(5), Names: []string{"element"}}},
			},
			{FieldID: new(6), Names: []string{"quux"}, Fields: []iceberg.MappedField{
				{FieldID: new(7), Names: []string{"key"}},
				{FieldID: new(8), Names: []string{"value"}, Fields: []iceberg.MappedField{
					{FieldID: new(9), Names: []string{"key"}},
					{FieldID: new(10), Names: []string{"value"}},
				}},
			}},
			{FieldID: new(11), Names: []string{"location"}, Fields: []iceberg.MappedField{
				{FieldID: new(12), Names: []string{"element"}, Fields: []iceberg.MappedField{
					{FieldID: new(13), Names: []string{"latitude"}},
					{FieldID: new(14), Names: []string{"longitude"}},
				}},
			}},
			{FieldID: new(15), Names: []string{"person"}, Fields: []iceberg.MappedField{
				{FieldID: new(16), Names: []string{"name"}},
				{FieldID: new(17), Names: []string{"age"}},
			}},
		}, icebergSchemaNested, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := table.ArrowSchemaToIceberg(tt.schema, false, tt.mapping)
			if tt.err != "" {
				assert.ErrorContains(t, err, tt.err)
			} else {
				require.NoError(t, err)
				assert.True(t, tt.expected.Equals(out), out.String(), tt.expected.String())
			}
		})
	}
}

var (
	ArrowSchemaWithAllTimestampPrec = arrow.NewSchema([]arrow.Field{
		{Name: "timestamp_s", Type: &arrow.TimestampType{Unit: arrow.Second}, Nullable: true},
		{Name: "timestamptz_s", Type: arrow.FixedWidthTypes.Timestamp_s, Nullable: true},
		{Name: "timestamp_ms", Type: &arrow.TimestampType{Unit: arrow.Millisecond}, Nullable: true},
		{Name: "timestamptz_ms", Type: arrow.FixedWidthTypes.Timestamp_ms, Nullable: true},
		{Name: "timestamp_us", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
		{Name: "timestamptz_us", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "timestamp_ns", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: true},
		{Name: "timestamptz_ns", Type: arrow.FixedWidthTypes.Timestamp_ns, Nullable: true},
		{Name: "timestamptz_us_etc_utc", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "Etc/UTC"}, Nullable: true},
		{Name: "timestamptz_ns_z", Type: &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "+00:00"}, Nullable: true},
		{Name: "timestamptz_s_0000", Type: &arrow.TimestampType{Unit: arrow.Second, TimeZone: "+00:00"}, Nullable: true},
	}, nil)

	ArrowSchemaWithAllMicrosecondsTimestampPrec = arrow.NewSchema([]arrow.Field{
		{Name: "timestamp_s", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
		{Name: "timestamptz_s", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "timestamp_ms", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
		{Name: "timestamptz_ms", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "timestamp_us", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
		{Name: "timestamptz_us", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "timestamp_ns", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
		{Name: "timestamptz_ns", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "timestamptz_us_etc_utc", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
		{Name: "timestamptz_ns_z", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
		{Name: "timestamptz_s_0000", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
	}, nil)

	TableSchemaWithAllMicrosecondsTimestampPrec = iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "timestamp_s", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 2, Name: "timestamptz_s", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 3, Name: "timestamp_ms", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 4, Name: "timestamptz_ms", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 5, Name: "timestamp_us", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 6, Name: "timestamptz_us", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 7, Name: "timestamp_ns", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 8, Name: "timestamptz_ns", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 9, Name: "timestamptz_us_etc_utc", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 10, Name: "timestamptz_ns_z", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 11, Name: "timestamptz_s_0000", Type: iceberg.PrimitiveTypes.TimestampTz},
	)
)

func ArrowRecordWithAllTimestampPrec(mem memory.Allocator) arrow.RecordBatch {
	batch, _, err := array.RecordFromJSON(mem, ArrowSchemaWithAllTimestampPrec,
		strings.NewReader(`[
		{
			"timestamp_s": "2023-01-01T19:25:00",
			"timestamptz_s": "2023-01-01T19:25:00Z",
			"timestamp_ms": "2023-01-01T19:25:00.123",
			"timestamptz_ms": "2023-01-01T19:25:00.123Z",
			"timestamp_us": "2023-01-01T19:25:00.123456",
			"timestamptz_us": "2023-01-01T19:25:00.123456Z",
			"timestamp_ns": "2024-07-11T03:30:00.123456789",
			"timestamptz_ns": "2023-01-01T19:25:00.123456789Z",
			"timestamptz_us_etc_utc": "2023-01-01T19:25:00.123456Z",
			"timestamptz_ns_z": "2024-07-11T03:30:00.123456789Z",
			"timestamptz_s_0000": "2023-01-01T19:25:00Z"
		}, {}, {
			"timestamp_s": "2023-03-01T19:25:00",
			"timestamptz_s": "2023-03-01T19:25:00Z",
			"timestamp_ms": "2023-03-01T19:25:00.123",
			"timestamptz_ms": "2023-03-01T19:25:00.123Z",
			"timestamp_us": "2023-03-01T19:25:00.123456",
			"timestamptz_us": "2023-03-01T19:25:00.123456Z",
			"timestamp_ns": "2024-07-11T03:30:00.987654321",
			"timestamptz_ns": "2023-03-01T19:25:00.987654321Z",
			"timestamptz_us_etc_utc": "2023-03-01T19:25:00.123456Z",
			"timestamptz_ns_z": "2024-07-11T03:30:00.987654321Z",
			"timestamptz_s_0000": "2023-03-01T19:25:00Z"
		}
	]`))
	if err != nil {
		panic(err)
	}

	return batch
}

func TestToRequestedSchemaTimestamps(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	batch := ArrowRecordWithAllTimestampPrec(mem)
	defer batch.Release()

	requestedSchema := TableSchemaWithAllMicrosecondsTimestampPrec
	fileSchema := requestedSchema

	converted, err := table.ToRequestedSchema(ctx, requestedSchema, fileSchema, batch, table.SchemaOptions{DowncastTimestamp: true})
	require.NoError(t, err)
	defer converted.Release()

	assert.True(t, converted.Schema().Equal(ArrowSchemaWithAllMicrosecondsTimestampPrec), "expected: %s\ngot: %s",
		ArrowSchemaWithAllMicrosecondsTimestampPrec, converted.Schema())

	for i, col := range batch.Columns() {
		convertedCol := converted.Column(i)
		if arrow.TypeEqual(col.DataType(), convertedCol.DataType()) {
			assert.True(t, array.Equal(col, convertedCol), "expected: %s\ngot: %s", col, convertedCol)
		} else {
			expected, err := compute.CastArray(context.Background(), col, compute.UnsafeCastOptions(convertedCol.DataType()))
			require.NoError(t, err)
			assert.True(t, array.Equal(expected, convertedCol), "expected: %s\ngot: %s", expected, convertedCol)
			expected.Release()
		}
	}
}

func TestToRequestedSchemaTimestampDowncastFloorsNegativeNanoseconds(t *testing.T) {
	tests := []struct {
		name         string
		sourceArrow  *arrow.TimestampType
		sourceType   iceberg.Type
		requested    iceberg.Type
		expectedType *arrow.TimestampType
	}{
		{
			name:         "timestamp",
			sourceArrow:  &arrow.TimestampType{Unit: arrow.Nanosecond},
			sourceType:   iceberg.PrimitiveTypes.TimestampNs,
			requested:    iceberg.PrimitiveTypes.Timestamp,
			expectedType: &arrow.TimestampType{Unit: arrow.Microsecond},
		},
		{
			name:         "timestamptz",
			sourceArrow:  &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"},
			sourceType:   iceberg.PrimitiveTypes.TimestampTzNs,
			requested:    iceberg.PrimitiveTypes.TimestampTz,
			expectedType: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: tt.sourceArrow, Nullable: true}}, nil)
			bldr := array.NewRecordBuilder(mem, arrowSchema)
			defer bldr.Release()
			bldr.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(-1_500))

			rec := bldr.NewRecordBatch()
			defer rec.Release()

			requested := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "ts", Type: tt.requested, Required: false},
			)
			fileSchema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "ts", Type: tt.sourceType, Required: false},
			)

			converted, err := table.ToRequestedSchema(ctx, requested, fileSchema, rec, table.SchemaOptions{
				DowncastTimestamp: true,
			})
			require.NoError(t, err)
			defer converted.Release()

			col := converted.Column(0).(*array.Timestamp)
			require.True(t, arrow.TypeEqual(tt.expectedType, col.DataType()))
			assert.Equal(t, arrow.Timestamp(-2), col.Value(0))
		})
	}
}

func TestToRequestedSchema(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{
			Name: "nested", Type: arrow.ListOfField(arrow.Field{
				Name: "element", Type: arrow.PrimitiveTypes.Int32, Nullable: false,
				Metadata: arrow.NewMetadata([]string{table.ArrowParquetFieldIDKey}, []string{"2"}),
			}),
			Metadata: arrow.NewMetadata([]string{table.ArrowParquetFieldIDKey}, []string{"1"}),
		},
	}, nil)

	bldr := array.NewRecordBuilder(mem, schema)
	defer bldr.Release()

	const data = `{"nested": [1, 2, 3]}
				  {"nested": [4, 5, 6]}`

	s := bufio.NewScanner(strings.NewReader(data))
	require.True(t, s.Scan())
	require.NoError(t, bldr.UnmarshalJSON(s.Bytes()))

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	icesc, err := table.ArrowSchemaToIceberg(schema, false, nil)
	require.NoError(t, err)

	rec2, err := table.ToRequestedSchema(context.Background(), icesc, icesc, rec, table.SchemaOptions{DowncastTimestamp: true, IncludeFieldIDs: true})
	require.NoError(t, err)
	defer rec2.Release()

	assert.True(t, array.RecordEqual(rec, rec2))
}

// TestToRequestedSchemaListLargeTypeCoercion guards against the writer
// rejecting compacted batches: the projected list variant must follow
// UseLargeTypes, not the offset width the reader happened to hand back.
func TestToRequestedSchemaListLargeTypeCoercion(t *testing.T) {
	elem := arrow.Field{
		Name: "element", Type: arrow.PrimitiveTypes.Int32, Nullable: false,
		Metadata: arrow.NewMetadata([]string{table.ArrowParquetFieldIDKey}, []string{"2"}),
	}

	build := func(t *testing.T, listType arrow.DataType) (arrow.RecordBatch, *iceberg.Schema) {
		t.Helper()
		schema := arrow.NewSchema([]arrow.Field{{
			Name: "nested", Type: listType,
			Metadata: arrow.NewMetadata([]string{table.ArrowParquetFieldIDKey}, []string{"1"}),
		}}, nil)
		bldr := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer bldr.Release()
		require.NoError(t, bldr.UnmarshalJSON([]byte(`{"nested": [1, 2, 3]}`)))
		rec := bldr.NewRecordBatch()
		icesc, err := table.ArrowSchemaToIceberg(schema, false, nil)
		require.NoError(t, err)

		return rec, icesc
	}

	t.Run("large_list downcast to list", func(t *testing.T) {
		rec, icesc := build(t, arrow.LargeListOfField(elem))
		defer rec.Release()

		out, err := table.ToRequestedSchema(context.Background(), icesc, icesc, rec, table.SchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)
		defer out.Release()
		assert.Equal(t, arrow.LIST, out.Column(0).DataType().ID())
	})

	t.Run("list upcast to large_list", func(t *testing.T) {
		rec, icesc := build(t, arrow.ListOfField(elem))
		defer rec.Release()

		out, err := table.ToRequestedSchema(context.Background(), icesc, icesc, rec, table.SchemaOptions{IncludeFieldIDs: true, UseLargeTypes: true})
		require.NoError(t, err)
		defer out.Release()
		assert.Equal(t, arrow.LARGE_LIST, out.Column(0).DataType().ID())
	})
}

// Widening the element requires rebuilding the list view type without changing
// its offset width. Slicing also checks that projection preserves the array offset.
func TestToRequestedSchemaListView(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	rows := []struct {
		name   string
		viewOf func(arrow.Field) arrow.DataType
	}{
		{"list_view", func(f arrow.Field) arrow.DataType { return arrow.ListViewOfField(f) }},
		{"large_list_view", func(f arrow.Field) arrow.DataType { return arrow.LargeListViewOfField(f) }},
	}

	const data = `[{"nested": [9]}, {"nested": null}, {"nested": []}, {"nested": [1, 2]}]`

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			elem := arrow.Field{Name: "element", Type: arrow.PrimitiveTypes.Int32, Nullable: false, Metadata: fieldIDMeta("2")}
			arrowSchema := arrow.NewSchema([]arrow.Field{{
				Name: "nested", Type: row.viewOf(elem), Nullable: true, Metadata: fieldIDMeta("1"),
			}}, nil)

			rec, _, err := array.RecordFromJSON(mem, arrowSchema, strings.NewReader(data))
			require.NoError(t, err)
			defer rec.Release()

			sliced := rec.NewSlice(1, 4)
			defer sliced.Release()

			fileSchema := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "nested", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Int32, true), Required: false,
			})
			requested := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "nested", Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Int64, true), Required: false,
			})

			out, err := table.ToRequestedSchema(compute.WithAllocator(ctx, mem), requested, fileSchema, sliced, table.SchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)
			defer out.Release()

			got := out.Column(0)
			require.NoError(t, array.ValidateFull(got))

			wantType := row.viewOf(arrow.Field{Name: "element", Type: arrow.PrimitiveTypes.Int64, Nullable: false, Metadata: fieldIDMeta("2")})
			want, _, err := array.FromJSON(mem, wantType, strings.NewReader(`[null, [], [1, 2]]`))
			require.NoError(t, err)
			defer want.Release()

			assert.True(t, array.Equal(want, got), "want %s, got %s", want, got)
		})
	}
}

func TestToRequestedSchemaListOfStructNoLeak(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	elemStruct := arrow.StructOf(
		arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: false, Metadata: fieldIDMeta("2")},
	)
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "nested", Type: arrow.ListOfField(arrow.Field{
			Name: "element", Type: elemStruct, Nullable: false, Metadata: fieldIDMeta("3"),
		}), Nullable: false, Metadata: fieldIDMeta("1")},
	}, nil)

	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	lb := bldr.Field(0).(*array.ListBuilder)
	sb := lb.ValueBuilder().(*array.StructBuilder)
	lb.Append(true)
	sb.Append(true)
	sb.FieldBuilder(0).(*array.Int32Builder).Append(42)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	icesc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "nested", Type: iceberg.NewListType(3, iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		), true), Required: false},
	)

	converted, err := table.ToRequestedSchema(ctx, icesc, icesc, rec, table.SchemaOptions{})
	require.NoError(t, err)
	defer converted.Release()

	list := converted.Column(0).(*array.List)
	require.Equal(t, 1, list.Len())
	elems := list.ListValues().(*array.Struct)
	require.Equal(t, 1, elems.Len())
	assert.Equal(t, int32(42), elems.Field(0).(*array.Int32).Value(0))
}

func TestToRequestedSchemaMapStructValueNoLeak(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	valStruct := arrow.StructOf(
		arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: false, Metadata: fieldIDMeta("3")},
	)
	mapType := arrow.MapOfWithMetadata(arrow.BinaryTypes.String, fieldIDMeta("2"), valStruct, fieldIDMeta("4"))
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "m", Type: mapType, Nullable: false, Metadata: fieldIDMeta("1")},
	}, nil)

	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	mb := bldr.Field(0).(*array.MapBuilder)
	kb := mb.KeyBuilder().(*array.StringBuilder)
	vb := mb.ItemBuilder().(*array.StructBuilder)
	mb.Append(true)
	kb.Append("k")
	vb.Append(true)
	vb.FieldBuilder(0).(*array.Int32Builder).Append(7)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	icesc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 4, iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "x", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		), true), Required: false},
	)

	converted, err := table.ToRequestedSchema(ctx, icesc, icesc, rec, table.SchemaOptions{})
	require.NoError(t, err)
	defer converted.Release()

	m := converted.Column(0).(*array.Map)
	require.Equal(t, 1, m.Keys().Len())
	assert.Equal(t, "k", m.Keys().(*array.String).Value(0))
	vals := m.Items().(*array.Struct)
	require.Equal(t, 1, vals.Len())
	assert.Equal(t, int32(7), vals.Field(0).(*array.Int32).Value(0))
}

func TestToRequestedSchemaMapStructKeyNoLeak(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	keyStruct := arrow.StructOf(
		arrow.Field{Name: "k", Type: arrow.BinaryTypes.String, Nullable: false, Metadata: fieldIDMeta("3")},
	)
	mapType := arrow.MapOfWithMetadata(keyStruct, fieldIDMeta("2"), arrow.PrimitiveTypes.Int32, fieldIDMeta("4"))
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "m", Type: mapType, Nullable: false, Metadata: fieldIDMeta("1")},
	}, nil)

	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	mb := bldr.Field(0).(*array.MapBuilder)
	kb := mb.KeyBuilder().(*array.StructBuilder)
	vb := mb.ItemBuilder().(*array.Int32Builder)
	mb.Append(true)
	kb.Append(true)
	kb.FieldBuilder(0).(*array.StringBuilder).Append("k")
	vb.Append(7)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	icesc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "k", Type: iceberg.PrimitiveTypes.String, Required: true},
		), 4, iceberg.PrimitiveTypes.Int32, true), Required: false},
	)

	converted, err := table.ToRequestedSchema(ctx, icesc, icesc, rec, table.SchemaOptions{})
	require.NoError(t, err)
	defer converted.Release()

	m := converted.Column(0).(*array.Map)
	keys := m.Keys().(*array.Struct)
	require.Equal(t, 1, keys.Len())
	assert.Equal(t, "k", keys.Field(0).(*array.String).Value(0))
	vals := m.Items().(*array.Int32)
	require.Equal(t, 1, vals.Len())
	assert.Equal(t, int32(7), vals.Value(0))
}

func TestToRequestedSchemaListOfListNoLeak(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	innerList := arrow.ListOfField(arrow.Field{
		Name: "element", Type: arrow.PrimitiveTypes.Int32, Nullable: false, Metadata: fieldIDMeta("3"),
	})
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "nested", Type: arrow.ListOfField(arrow.Field{
			Name: "element", Type: innerList, Nullable: false, Metadata: fieldIDMeta("2"),
		}), Nullable: false, Metadata: fieldIDMeta("1")},
	}, nil)

	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	outerLb := bldr.Field(0).(*array.ListBuilder)
	innerLb := outerLb.ValueBuilder().(*array.ListBuilder)
	ib := innerLb.ValueBuilder().(*array.Int32Builder)
	outerLb.Append(true)
	innerLb.Append(true)
	ib.Append(9)

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	icesc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "nested", Type: iceberg.NewListType(2, iceberg.NewListType(3, iceberg.PrimitiveTypes.Int32, true), true), Required: false},
	)

	converted, err := table.ToRequestedSchema(ctx, icesc, icesc, rec, table.SchemaOptions{})
	require.NoError(t, err)
	defer converted.Release()

	outer := converted.Column(0).(*array.List)
	require.Equal(t, 1, outer.Len())
	inner := outer.ListValues().(*array.List)
	require.Equal(t, 1, inner.Len())
	assert.Equal(t, int32(9), inner.ListValues().(*array.Int32).Value(0))
}

func TestToRequestedSchemaWriteDefaults(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	requestedIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "event_date", Type: iceberg.PrimitiveTypes.Date, Required: false, WriteDefault: iceberg.Date(1234)},
	)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "id",
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: false,
			Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
		},
	}, nil)
	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	result, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{UseWriteDefault: true})
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 2, result.NumCols())
	dateCol := result.Column(1)
	require.Equal(t, arrow.DATE32, dateCol.DataType().ID(), "expected date32 column, got %s", dateCol.DataType())
	require.Equal(t, 3, dateCol.Len())
	dateArr := dateCol.(*array.Date32)
	for i := range dateArr.Len() {
		assert.Equal(t, arrow.Date32(1234), dateArr.Value(i), "row %d should have write-default value", i)
	}
}

func TestToRequestedSchemaRequiredFieldWithWriteDefault(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	// Required field with write-default: should be filled with the default value
	requestedIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "category", Type: iceberg.PrimitiveTypes.Int64, Required: true, WriteDefault: int64(42)},
	)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "id",
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: false,
			Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
		},
	}, nil)
	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	result, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{UseWriteDefault: true})
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 2, result.NumCols())
	catCol := result.Column(1)
	require.Equal(t, arrow.INT64, catCol.DataType().ID())
	require.Equal(t, 3, catCol.Len())
	int64Arr := catCol.(*array.Int64)
	for i := range int64Arr.Len() {
		assert.Equal(t, int64(42), int64Arr.Value(i), "row %d should have write-default value", i)
	}
}

func TestToRequestedSchemaRequiredFieldMissingNoDefault(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	// Required field without write-default: should return error
	requestedIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "category", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "id",
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: false,
			Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
		},
	}, nil)
	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	_, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{UseWriteDefault: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "required field is missing and has no default value")
}

func TestToRequestedSchemaRequiredFieldWithInitialDefault(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	// Required field with initial-default: should be filled on read path (useWriteDefault=false)
	requestedIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "category", Type: iceberg.PrimitiveTypes.Int64, Required: true, InitialDefault: int64(99)},
	)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "id",
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: false,
			Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
		},
	}, nil)
	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	result, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{UseWriteDefault: false})
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 2, result.NumCols())
	catCol := result.Column(1)
	require.Equal(t, arrow.INT64, catCol.DataType().ID())
	require.Equal(t, 3, catCol.Len())
	int64Arr := catCol.(*array.Int64)
	for i := range int64Arr.Len() {
		assert.Equal(t, int64(99), int64Arr.Value(i), "row %d should have initial-default value", i)
	}
}

func TestToRequestedSchemaWriteDefaultsTypes(t *testing.T) {
	ctx := context.Background()

	buildBaseRecord := func(mem memory.Allocator) arrow.RecordBatch {
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{
				Name:     "id",
				Type:     arrow.PrimitiveTypes.Int32,
				Nullable: false,
				Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
			},
		}, nil)
		bldr := array.NewRecordBuilder(mem, arrowSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)

		return bldr.NewRecordBatch()
	}

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	tests := []struct {
		name  string
		field iceberg.NestedField
		check func(t *testing.T, col arrow.Array)
	}{
		{
			name: "time write-default",
			field: iceberg.NestedField{
				ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Time,
				Required: false, WriteDefault: iceberg.Time(5000000),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIME64, col.DataType().ID())
				timeArr := col.(*array.Time64)
				for i := range timeArr.Len() {
					assert.Equal(t, arrow.Time64(5000000), timeArr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "timestamp write-default",
			field: iceberg.NestedField{
				ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp,
				Required: false, WriteDefault: iceberg.Timestamp(1700000000000000),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				tsArr := col.(*array.Timestamp)
				for i := range tsArr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000), tsArr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "uuid write-default",
			field: iceberg.NestedField{
				ID: 2, Name: "uid", Type: iceberg.UUIDType{},
				Required: false, WriteDefault: uuid.MustParse("f79c3e09-677c-4bbd-a479-512f87f77acf"),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.EXTENSION, col.DataType().ID())
				uuidArr := col.(*extensions.UUIDArray)
				expected := uuid.MustParse("f79c3e09-677c-4bbd-a479-512f87f77acf")
				for i := range uuidArr.Len() {
					assert.Equal(t, expected, uuid.UUID(uuidArr.Value(i)), "row %d", i)
				}
			},
		},
		{
			name: "decimal write-default",
			field: iceberg.NestedField{
				ID: 2, Name: "price", Type: iceberg.MustDecimalTypeOf(10, 2),
				Required: false, WriteDefault: iceberg.Decimal{Val: decimal128.New(0, 12345), Scale: 2},
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DECIMAL128, col.DataType().ID())
				decArr := col.(*array.Decimal128)
				for i := range decArr.Len() {
					assert.Equal(t, decimal128.New(0, 12345), decArr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "bool write-default",
			field: iceberg.NestedField{
				ID: 2, Name: "flag", Type: iceberg.PrimitiveTypes.Bool,
				Required: false, WriteDefault: true,
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.BOOL, col.DataType().ID())
				boolArr := col.(*array.Boolean)
				for i := range boolArr.Len() {
					assert.True(t, boolArr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "string write-default",
			field: iceberg.NestedField{
				ID: 2, Name: "label", Type: iceberg.PrimitiveTypes.String,
				Required: false, WriteDefault: "hello",
			},
			check: func(t *testing.T, col arrow.Array) {
				strArr := col.(*array.String)
				for i := range strArr.Len() {
					assert.Equal(t, "hello", strArr.Value(i), "row %d", i)
				}
			},
		},
		{
			// initial-default is set but must be ignored on the write path
			name: "ignores initial-default when write-default is set",
			field: iceberg.NestedField{
				ID: 2, Name: "dt", Type: iceberg.PrimitiveTypes.Date,
				Required: false, InitialDefault: iceberg.Date(100), WriteDefault: iceberg.Date(999),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(999), arr.Value(i), "row %d: should use write-default (999), not initial-default (100)", i)
				}
			},
		},
		{
			// json.Number is produced when metadata is decoded via json.Decoder.UseNumber()
			name: "date write-default as json.Number",
			field: iceberg.NestedField{
				ID: 2, Name: "dt", Type: iceberg.PrimitiveTypes.Date,
				Required: false, WriteDefault: json.Number("1234"),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(1234), arr.Value(i), "row %d", i)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			requestedIceSchema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
				tt.field,
			)

			rec := buildBaseRecord(mem)
			defer rec.Release()

			result, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{UseWriteDefault: true})
			require.NoError(t, err)
			defer result.Release()

			require.EqualValues(t, 2, result.NumCols())
			tt.check(t, result.Column(1))
		})
	}
}

// TestToRequestedSchemaInitialDefaults is the read-path equivalent of
// TestToRequestedSchemaWriteDefaults: a missing column is filled using
// InitialDefault (useWriteDefault=false).
func TestToRequestedSchemaInitialDefaults(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	requestedIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "event_date", Type: iceberg.PrimitiveTypes.Date, Required: false, InitialDefault: iceberg.Date(1234)},
	)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "id",
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: false,
			Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
		},
	}, nil)
	bldr := array.NewRecordBuilder(mem, arrowSchema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	result, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{})
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 2, result.NumCols())
	dateCol := result.Column(1)
	require.Equal(t, arrow.DATE32, dateCol.DataType().ID(), "expected date32 column, got %s", dateCol.DataType())
	require.Equal(t, 3, dateCol.Len())
	dateArr := dateCol.(*array.Date32)
	for i := range dateArr.Len() {
		assert.Equal(t, arrow.Date32(1234), dateArr.Value(i), "row %d should have initial-default value", i)
	}
}

// TestToRequestedSchemaInitialDefaultTypes is the read-path equivalent of
// TestToRequestedSchemaWriteDefaultsTypes: covers all Iceberg types using
// programmatically constructed NestedFields with InitialDefault set.
func TestToRequestedSchemaInitialDefaultTypes(t *testing.T) {
	ctx := context.Background()

	buildBaseRecord := func(mem memory.Allocator) arrow.RecordBatch {
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{
				Name:     "id",
				Type:     arrow.PrimitiveTypes.Int32,
				Nullable: false,
				Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
			},
		}, nil)
		bldr := array.NewRecordBuilder(mem, arrowSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)

		return bldr.NewRecordBatch()
	}

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	tests := []struct {
		name  string
		field iceberg.NestedField
		check func(t *testing.T, col arrow.Array)
	}{
		{
			name: "date initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "dt", Type: iceberg.PrimitiveTypes.Date,
				Required: false, InitialDefault: iceberg.Date(1234),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(1234), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "time initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Time,
				Required: false, InitialDefault: iceberg.Time(5000000),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIME64, col.DataType().ID())
				arr := col.(*array.Time64)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Time64(5000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "timestamp initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp,
				Required: false, InitialDefault: iceberg.Timestamp(1700000000000000),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "uuid initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "uid", Type: iceberg.UUIDType{},
				Required: false, InitialDefault: uuid.MustParse("f79c3e09-677c-4bbd-a479-512f87f77acf"),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.EXTENSION, col.DataType().ID())
				arr := col.(*extensions.UUIDArray)
				expected := uuid.MustParse("f79c3e09-677c-4bbd-a479-512f87f77acf")
				for i := range arr.Len() {
					assert.Equal(t, expected, uuid.UUID(arr.Value(i)), "row %d", i)
				}
			},
		},
		{
			name: "decimal initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "price", Type: iceberg.MustDecimalTypeOf(10, 2),
				Required: false, InitialDefault: iceberg.Decimal{Val: decimal128.New(0, 12345), Scale: 2},
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DECIMAL128, col.DataType().ID())
				arr := col.(*array.Decimal128)
				for i := range arr.Len() {
					assert.Equal(t, decimal128.New(0, 12345), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "bool initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "flag", Type: iceberg.PrimitiveTypes.Bool,
				Required: false, InitialDefault: true,
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.BOOL, col.DataType().ID())
				arr := col.(*array.Boolean)
				for i := range arr.Len() {
					assert.True(t, arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "string initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "label", Type: iceberg.PrimitiveTypes.String,
				Required: false, InitialDefault: "hello",
			},
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.String)
				for i := range arr.Len() {
					assert.Equal(t, "hello", arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "binary initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.Binary,
				Required: false, InitialDefault: []byte("hello"),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.BINARY, col.DataType().ID())
				arr := col.(*array.Binary)
				for i := range arr.Len() {
					assert.Equal(t, []byte("hello"), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "int32 initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "n", Type: iceberg.PrimitiveTypes.Int32,
				Required: false, InitialDefault: int32(42),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.INT32, col.DataType().ID())
				arr := col.(*array.Int32)
				for i := range arr.Len() {
					assert.Equal(t, int32(42), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name: "int64 initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "n", Type: iceberg.PrimitiveTypes.Int64,
				Required: false, InitialDefault: int64(9999),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.INT64, col.DataType().ID())
				arr := col.(*array.Int64)
				for i := range arr.Len() {
					assert.Equal(t, int64(9999), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			// write-default is set but must be ignored on the read path
			name: "ignores write-default when initial-default is set",
			field: iceberg.NestedField{
				ID: 2, Name: "dt", Type: iceberg.PrimitiveTypes.Date,
				Required: false, InitialDefault: iceberg.Date(100), WriteDefault: iceberg.Date(999),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(100), arr.Value(i), "row %d: should use initial-default (100), not write-default (999)", i)
				}
			},
		},
		{
			// json.Number is produced when metadata is decoded via json.Decoder.UseNumber()
			name: "date initial-default as json.Number",
			field: iceberg.NestedField{
				ID: 2, Name: "dt", Type: iceberg.PrimitiveTypes.Date,
				Required: false, InitialDefault: json.Number("1234"),
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(1234), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			// no default set at all — column must be null
			name: "falls back to null when no initial-default",
			field: iceberg.NestedField{
				ID: 2, Name: "dt", Type: iceberg.PrimitiveTypes.Date,
				Required: false,
			},
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				for i := range col.Len() {
					assert.True(t, col.IsNull(i), "row %d should be null", i)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			requestedIceSchema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
				tt.field,
			)

			rec := buildBaseRecord(mem)
			defer rec.Release()

			result, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{})
			require.NoError(t, err)
			defer result.Release()

			require.EqualValues(t, 2, result.NumCols())
			tt.check(t, result.Column(1))
		})
	}
}

// TestToRequestedSchemaInitialDefaultJSONRoundTrip is the read-path equivalent
// of TestToRequestedSchemaWriteDefaultJSONRoundTrip. It unmarshals NestedFields
// from JSON (as they arrive from a REST catalog or metadata file) and verifies
// that initial-default values are projected correctly with useWriteDefault=false.
func TestToRequestedSchemaInitialDefaultJSONRoundTrip(t *testing.T) {
	ctx := context.Background()

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	buildBaseRecord := func(mem memory.Allocator) arrow.RecordBatch {
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{
				Name:     "id",
				Type:     arrow.PrimitiveTypes.Int32,
				Nullable: false,
				Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
			},
		}, nil)
		bldr := array.NewRecordBuilder(mem, arrowSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)

		return bldr.NewRecordBatch()
	}

	unmarshalField := func(t *testing.T, fieldJSON string) iceberg.NestedField {
		t.Helper()
		var field iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(fieldJSON), &field))

		return field
	}

	tests := []struct {
		name      string
		fieldJSON string
		check     func(t *testing.T, col arrow.Array)
	}{
		{
			name:      "date as float64",
			fieldJSON: `{"id":2,"name":"dt","type":"date","required":false,"initial-default":1234}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(1234), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "time as float64",
			fieldJSON: `{"id":2,"name":"t","type":"time","required":false,"initial-default":5000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIME64, col.DataType().ID())
				arr := col.(*array.Time64)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Time64(5000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamp as float64",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamp","required":false,"initial-default":1700000000000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamptz as float64",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamptz","required":false,"initial-default":1700000000000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamp_ns as float64",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamp_ns","required":false,"initial-default":1700000000000000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamptz_ns as float64",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamptz_ns","required":false,"initial-default":1700000000000000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		// The spec's JSON single-value form for temporal defaults, as written by
		// Java and other implementations.
		{
			name:      "date as ISO string",
			fieldJSON: `{"id":2,"name":"dt","type":"date","required":false,"initial-default":"1973-05-19"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(1234), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "time as ISO string",
			fieldJSON: `{"id":2,"name":"t","type":"time","required":false,"initial-default":"00:00:05"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Time64)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Time64(5000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamp as ISO string",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamp","required":false,"initial-default":"2023-11-14T22:13:20.000001"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000001), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamptz as ISO string",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamptz","required":false,"initial-default":"2023-11-14T22:13:20.000001+00:00"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000001), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamp_ns as ISO string",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamp_ns","required":false,"initial-default":"2023-11-14T22:13:20.000000001"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000001), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamptz_ns as ISO string",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamptz_ns","required":false,"initial-default":"2023-11-14T22:13:20.000000001+00:00"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000001), arr.Value(i), "row %d", i)
				}
			},
		},
		// Older iceberg-go versions wrote a number. One beyond float64's
		// 53-bit mantissa must still read exactly.
		{
			name:      "timestamp_ns as legacy number",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamp_ns","required":false,"initial-default":1510871468123456789}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1510871468123456789), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "uuid as string",
			fieldJSON: `{"id":2,"name":"uid","type":"uuid","required":false,"initial-default":"f79c3e09-677c-4bbd-a479-512f87f77acf"}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.EXTENSION, col.DataType().ID())
				arr := col.(*extensions.UUIDArray)
				expected := uuid.MustParse("f79c3e09-677c-4bbd-a479-512f87f77acf")
				for i := range arr.Len() {
					assert.Equal(t, expected, uuid.UUID(arr.Value(i)), "row %d", i)
				}
			},
		},
		{
			name:      "decimal as string",
			fieldJSON: `{"id":2,"name":"price","type":"decimal(10, 2)","required":false,"initial-default":"123.45"}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DECIMAL128, col.DataType().ID())
				arr := col.(*array.Decimal128)
				expected := decimal128.FromI64(12345)
				for i := range arr.Len() {
					assert.Equal(t, expected, arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "binary as hex string",
			fieldJSON: `{"id":2,"name":"data","type":"binary","required":false,"initial-default":"68656c6c6f"}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.BINARY, col.DataType().ID())
				arr := col.(*array.Binary)
				for i := range arr.Len() {
					assert.Equal(t, []byte("hello"), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "fixed as hex string",
			fieldJSON: `{"id":2,"name":"data","type":"fixed[5]","required":false,"initial-default":"68656c6c6f"}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.FIXED_SIZE_BINARY, col.DataType().ID())
				arr := col.(*array.FixedSizeBinary)
				for i := range arr.Len() {
					assert.Equal(t, []byte("hello"), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "binary as legacy base64 string",
			fieldJSON: `{"id":2,"name":"data","type":"binary","required":false,"initial-default":"aGVsbG8="}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Binary)
				for i := range arr.Len() {
					assert.Equal(t, []byte("hello"), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "fixed uses legacy base64 when hex width differs",
			fieldJSON: `{"id":2,"name":"data","type":"fixed[6]","required":false,"initial-default":"deadbeef"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.FixedSizeBinary)
				for i := range arr.Len() {
					assert.Equal(t, []byte{0x75, 0xe6, 0x9d, 0x6d, 0xe7, 0x9f}, arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "bool",
			fieldJSON: `{"id":2,"name":"flag","type":"boolean","required":false,"initial-default":true}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.BOOL, col.DataType().ID())
				arr := col.(*array.Boolean)
				for i := range arr.Len() {
					assert.True(t, arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "int as float64",
			fieldJSON: `{"id":2,"name":"n","type":"int","required":false,"initial-default":42}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.INT32, col.DataType().ID())
				arr := col.(*array.Int32)
				for i := range arr.Len() {
					assert.Equal(t, int32(42), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "long as float64",
			fieldJSON: `{"id":2,"name":"n","type":"long","required":false,"initial-default":42}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.INT64, col.DataType().ID())
				arr := col.(*array.Int64)
				for i := range arr.Len() {
					assert.Equal(t, int64(42), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "float as float64",
			fieldJSON: `{"id":2,"name":"n","type":"float","required":false,"initial-default":3.14}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.FLOAT32, col.DataType().ID())
				arr := col.(*array.Float32)
				for i := range arr.Len() {
					assert.InDelta(t, float32(3.14), arr.Value(i), 0.001, "row %d", i)
				}
			},
		},
		{
			name:      "double as float64",
			fieldJSON: `{"id":2,"name":"n","type":"double","required":false,"initial-default":3.14}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.FLOAT64, col.DataType().ID())
				arr := col.(*array.Float64)
				for i := range arr.Len() {
					assert.InDelta(t, float64(3.14), arr.Value(i), 0.0001, "row %d", i)
				}
			},
		},
		{
			name:      "string",
			fieldJSON: `{"id":2,"name":"s","type":"string","required":false,"initial-default":"hello"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.String)
				for i := range arr.Len() {
					assert.Equal(t, "hello", arr.Value(i), "row %d", i)
				}
			},
		},
		{
			// both defaults present — read path must use initial-default
			name:      "prefers initial-default over write-default on read path",
			fieldJSON: `{"id":2,"name":"dt","type":"date","required":false,"initial-default":100,"write-default":999}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(100), arr.Value(i), "row %d: should use initial-default (100), not write-default (999)", i)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			field := unmarshalField(t, tt.fieldJSON)

			requestedIceSchema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
				field,
			)

			rec := buildBaseRecord(mem)
			defer rec.Release()

			result, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{})
			require.NoError(t, err)
			defer result.Release()

			require.EqualValues(t, 2, result.NumCols())
			tt.check(t, result.Column(1))
		})
	}
}

func TestInitialDefaultFilterProjectionConsistency(t *testing.T) {
	var field iceberg.NestedField
	require.NoError(t, json.Unmarshal([]byte(
		`{"id":2,"name":"data","type":"binary","required":false,"initial-default":"000102ff"}`,
	), &field))

	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	requestedSchema := iceberg.NewSchema(1, fileSchema.Field(0), field)
	bound, err := iceberg.BindExpr(requestedSchema,
		iceberg.EqualTo(iceberg.Reference("data"), []byte{0, 1, 2, 0xff}), true)
	require.NoError(t, err)
	translated, err := iceberg.TranslateColumnNames(bound, fileSchema)
	require.NoError(t, err)
	require.True(t, translated.Equals(iceberg.AlwaysTrue{}), "matching default must retain the rows")

	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	arrowSchema := arrow.NewSchema([]arrow.Field{{
		Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false,
		Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
	}}, nil)
	builder := array.NewRecordBuilder(mem, arrowSchema)
	builder.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2}, nil)
	record := builder.NewRecordBatch()
	builder.Release()
	defer record.Release()

	projected, err := table.ToRequestedSchema(t.Context(), requestedSchema, fileSchema, record, table.SchemaOptions{})
	require.NoError(t, err)
	defer projected.Release()
	values := projected.Column(1).(*array.Binary)
	for i := range values.Len() {
		assert.Equal(t, []byte{0, 1, 2, 0xff}, values.Value(i), "row %d", i)
	}
}

// TestToRequestedSchemaWriteDefaultJSONRoundTrip verifies that write-default
// values arriving from a REST catalog or metadata file (where encoding/json
// decodes numbers as float64 and strings as string) are handled correctly
// without panicking. Each sub-test unmarshals a NestedField from a raw JSON
// snippet and projects it through ToRequestedSchema.
func TestToRequestedSchemaWriteDefaultJSONRoundTrip(t *testing.T) {
	ctx := context.Background()

	fileIceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)

	buildBaseRecord := func(mem memory.Allocator) arrow.RecordBatch {
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{
				Name:     "id",
				Type:     arrow.PrimitiveTypes.Int32,
				Nullable: false,
				Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "1"}),
			},
		}, nil)
		bldr := array.NewRecordBuilder(mem, arrowSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)

		return bldr.NewRecordBatch()
	}

	unmarshalField := func(t *testing.T, fieldJSON string) iceberg.NestedField {
		t.Helper()
		var field iceberg.NestedField
		require.NoError(t, json.Unmarshal([]byte(fieldJSON), &field))

		return field
	}

	tests := []struct {
		name      string
		fieldJSON string
		check     func(t *testing.T, col arrow.Array)
	}{
		{
			name:      "date as float64",
			fieldJSON: `{"id":2,"name":"dt","type":"date","required":false,"write-default":1234}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DATE32, col.DataType().ID())
				arr := col.(*array.Date32)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Date32(1234), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "time as float64",
			fieldJSON: `{"id":2,"name":"t","type":"time","required":false,"write-default":5000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIME64, col.DataType().ID())
				arr := col.(*array.Time64)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Time64(5000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamp as float64",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamp","required":false,"write-default":1700000000000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamptz as float64",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamptz","required":false,"write-default":1700000000000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamp_ns as float64",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamp_ns","required":false,"write-default":1700000000000000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "uuid as string",
			fieldJSON: `{"id":2,"name":"uid","type":"uuid","required":false,"write-default":"f79c3e09-677c-4bbd-a479-512f87f77acf"}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.EXTENSION, col.DataType().ID())
				arr := col.(*extensions.UUIDArray)
				expected := uuid.MustParse("f79c3e09-677c-4bbd-a479-512f87f77acf")
				for i := range arr.Len() {
					assert.Equal(t, expected, uuid.UUID(arr.Value(i)), "row %d", i)
				}
			},
		},
		{
			name:      "decimal as string",
			fieldJSON: `{"id":2,"name":"price","type":"decimal(10, 2)","required":false,"write-default":"123.45"}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.DECIMAL128, col.DataType().ID())
				arr := col.(*array.Decimal128)
				expected := decimal128.FromI64(12345)
				for i := range arr.Len() {
					assert.Equal(t, expected, arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "binary as hex string",
			fieldJSON: `{"id":2,"name":"data","type":"binary","required":false,"write-default":"68656c6c6f"}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.BINARY, col.DataType().ID())
				arr := col.(*array.Binary)
				for i := range arr.Len() {
					assert.Equal(t, []byte("hello"), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "fixed as hex string",
			fieldJSON: `{"id":2,"name":"data","type":"fixed[5]","required":false,"write-default":"68656c6c6f"}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.FIXED_SIZE_BINARY, col.DataType().ID())
				arr := col.(*array.FixedSizeBinary)
				for i := range arr.Len() {
					assert.Equal(t, []byte("hello"), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "binary as legacy base64 string",
			fieldJSON: `{"id":2,"name":"data","type":"binary","required":false,"write-default":"aGVsbG8="}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.Binary)
				for i := range arr.Len() {
					assert.Equal(t, []byte("hello"), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "timestamptz_ns as float64",
			fieldJSON: `{"id":2,"name":"ts","type":"timestamptz_ns","required":false,"write-default":1700000000000000000}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.TIMESTAMP, col.DataType().ID())
				arr := col.(*array.Timestamp)
				for i := range arr.Len() {
					assert.Equal(t, arrow.Timestamp(1700000000000000000), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "bool",
			fieldJSON: `{"id":2,"name":"flag","type":"boolean","required":false,"write-default":true}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.BOOL, col.DataType().ID())
				arr := col.(*array.Boolean)
				for i := range arr.Len() {
					assert.True(t, arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "int as float64",
			fieldJSON: `{"id":2,"name":"n","type":"int","required":false,"write-default":42}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.INT32, col.DataType().ID())
				arr := col.(*array.Int32)
				for i := range arr.Len() {
					assert.Equal(t, int32(42), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "long as float64",
			fieldJSON: `{"id":2,"name":"n","type":"long","required":false,"write-default":42}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.INT64, col.DataType().ID())
				arr := col.(*array.Int64)
				for i := range arr.Len() {
					assert.Equal(t, int64(42), arr.Value(i), "row %d", i)
				}
			},
		},
		{
			name:      "float as float64",
			fieldJSON: `{"id":2,"name":"n","type":"float","required":false,"write-default":3.14}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.FLOAT32, col.DataType().ID())
				arr := col.(*array.Float32)
				for i := range arr.Len() {
					assert.InDelta(t, float32(3.14), arr.Value(i), 0.001, "row %d", i)
				}
			},
		},
		{
			name:      "double as float64",
			fieldJSON: `{"id":2,"name":"n","type":"double","required":false,"write-default":3.14}`,
			check: func(t *testing.T, col arrow.Array) {
				require.Equal(t, arrow.FLOAT64, col.DataType().ID())
				arr := col.(*array.Float64)
				for i := range arr.Len() {
					assert.InDelta(t, float64(3.14), arr.Value(i), 0.0001, "row %d", i)
				}
			},
		},
		{
			name:      "string",
			fieldJSON: `{"id":2,"name":"s","type":"string","required":false,"write-default":"hello"}`,
			check: func(t *testing.T, col arrow.Array) {
				arr := col.(*array.String)
				for i := range arr.Len() {
					assert.Equal(t, "hello", arr.Value(i), "row %d", i)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			field := unmarshalField(t, tt.fieldJSON)

			requestedIceSchema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
				field,
			)

			rec := buildBaseRecord(mem)
			defer rec.Release()

			result, err := table.ToRequestedSchema(ctx, requestedIceSchema, fileIceSchema, rec, table.SchemaOptions{UseWriteDefault: true})
			require.NoError(t, err)
			defer result.Release()

			require.EqualValues(t, 2, result.NumCols())
			tt.check(t, result.Column(1))
		})
	}
}

func TestToRequestedSchemaMissingNestedFieldID(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	// Create an Arrow schema that lacks the nested list completely
	schemaWithoutMetadata := arrow.NewSchema([]arrow.Field{
		{
			Name: "other_field", Type: arrow.PrimitiveTypes.Int32,
		},
	}, nil)

	bldr := array.NewRecordBuilder(mem, schemaWithoutMetadata)
	defer bldr.Release()

	const data = `{"other_field": 1}
				  {"other_field": 2}`

	s := bufio.NewScanner(strings.NewReader(data))
	for s.Scan() {
		require.NoError(t, bldr.UnmarshalJSON(s.Bytes()))
	}

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	// The file schema lacks the nested_list
	fileIcesc := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 10, Name: "other_field", Type: iceberg.PrimitiveTypes.Int32, Required: false,
	})

	// The requested schema has the nested_list
	reqIcesc := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 10, Name: "other_field", Type: iceberg.PrimitiveTypes.Int32, Required: false,
	}, iceberg.NestedField{
		ID: 11, Name: "nested_list", Type: iceberg.NewListType(12, iceberg.PrimitiveTypes.String, false), Required: false,
	})

	rec2, err := table.ToRequestedSchema(context.Background(), reqIcesc, fileIcesc, rec, table.SchemaOptions{IncludeFieldIDs: true})
	require.NoError(t, err)
	defer rec2.Release()

	targetSchema := arrow.NewSchema([]arrow.Field{
		{
			Name: "other_field", Type: arrow.PrimitiveTypes.Int32, Nullable: true,
			Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "10"}),
		},
		{
			Name: "nested_list", Type: arrow.ListOfField(arrow.Field{
				Name: "element", Type: arrow.BinaryTypes.String, Nullable: true,
				Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "12"}),
			}),
			Metadata: arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: "11"}),
			Nullable: true,
		},
	}, nil)
	require.True(t, targetSchema.Equal(rec2.Schema()), "Schema is not perfectly equal")
}

// Some writers tag a non-PROJJSON CRS as an SRID, while the Iceberg schema
// resolves the same CRS as an authority code. Both describe the same WKB
// payload, so projection must not attempt a value cast.
func sridWKBType(t *testing.T, storage arrow.DataType, crs string, edges geoarrow.EdgeInterpolation) arrow.ExtensionType {
	t.Helper()

	meta := geoarrow.Metadata{
		CRS:     jsonCRS(crs),
		CRSType: geoarrow.CRSTypeSRID,
		Edges:   edges,
	}

	switch storage.ID() {
	case arrow.BINARY:
		return geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage(), geoarrow.WKBWithMetadata(meta))
	case arrow.LARGE_BINARY:
		return geoarrow.NewWKBType(geoarrow.WKBWithLargeBinaryStorage(), geoarrow.WKBWithMetadata(meta))
	default:
		t.Fatalf("unsupported WKB storage type %s", storage)

		return nil
	}
}

func newExtensionArrayOverBinary(t *testing.T, mem memory.Allocator, dt arrow.ExtensionType, values [][]byte) arrow.Array {
	t.Helper()

	bldr := array.NewBinaryBuilder(mem, dt.StorageType().(arrow.BinaryDataType))
	defer bldr.Release()

	for _, v := range values {
		if v == nil {
			bldr.AppendNull()

			continue
		}
		bldr.Append(v)
	}

	storage := bldr.NewArray()
	defer storage.Release()

	return array.NewExtensionArrayWithStorage(dt, storage)
}

func binaryValueAt(t *testing.T, arr arrow.Array, i int) []byte {
	t.Helper()

	switch a := arr.(type) {
	case *array.Binary:
		return a.Value(i)
	case *array.LargeBinary:
		return a.Value(i)
	default:
		t.Fatalf("expected binary-like array, got %T", arr)

		return nil
	}
}

func singleColumnRecord(field arrow.Field, arr arrow.Array) arrow.RecordBatch {
	sc := arrow.NewSchema([]arrow.Field{field}, nil)

	return array.NewRecordBatch(sc, []arrow.Array{arr}, int64(arr.Len()))
}

// wkbPointRows returns POINT(1 2), NULL and POINT(3 4) as little-endian WKB.
func wkbPointRows() [][]byte {
	return [][]byte{
		{
			0x01, 0x01, 0x00, 0x00, 0x00,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x3f,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40,
		},
		nil,
		{
			0x01, 0x01, 0x00, 0x00, 0x00,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x08, 0x40,
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x40,
		},
	}
}

func TestToRequestedSchemaGeoExtensionRewrap(t *testing.T) {
	values := wkbPointRows()

	geography, err := iceberg.GeographyTypeOf("OGC:CRS84", "spherical")
	require.NoError(t, err)

	tests := []struct {
		name          string
		icebergType   iceberg.Type
		sourceStorage arrow.DataType
		sourceEdges   geoarrow.EdgeInterpolation
		useLargeTypes bool
	}{
		{
			name:          "geometry_metadata_only",
			icebergType:   iceberg.GeometryType{},
			sourceStorage: arrow.BinaryTypes.Binary,
			sourceEdges:   geoarrow.EdgePlanar,
		},
		{
			name:          "geometry_storage_width_mismatch",
			icebergType:   iceberg.GeometryType{},
			sourceStorage: arrow.BinaryTypes.Binary,
			sourceEdges:   geoarrow.EdgePlanar,
			useLargeTypes: true,
		},
		{
			name:          "geography_spherical_metadata_only",
			icebergType:   geography,
			sourceStorage: arrow.BinaryTypes.Binary,
			sourceEdges:   geoarrow.EdgeSpherical,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			sourceType := sridWKBType(t, tt.sourceStorage, "OGC:CRS84", tt.sourceEdges)
			source := newExtensionArrayOverBinary(t, mem, sourceType, values)
			defer source.Release()

			rec := singleColumnRecord(arrow.Field{
				Name: "geom", Type: sourceType, Nullable: true, Metadata: fieldIDMeta("1"),
			}, source)
			defer rec.Release()

			sc := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "geom", Type: tt.icebergType, Required: false,
			})

			opts := table.SchemaOptions{IncludeFieldIDs: true, UseLargeTypes: tt.useLargeTypes}

			ctx := compute.WithAllocator(context.Background(), mem)
			out, err := table.ToRequestedSchema(ctx, sc, sc, rec, opts)
			require.NoError(t, err)
			defer out.Release()

			want, err := table.TypeToArrowTypeWithOptions(tt.icebergType, table.ArrowSchemaOptions{
				IncludeFieldIDs: opts.IncludeFieldIDs,
				UseLargeTypes:   opts.UseLargeTypes,
			})
			require.NoError(t, err)

			got, ok := out.Column(0).(array.ExtensionArray)
			require.True(t, ok, "expected extension array, got %T", out.Column(0))
			assert.True(t, arrow.TypeEqual(want, got.DataType()), "expected: %s\ngot: %s", want, got.DataType())

			gotStorage := got.Storage()
			require.Equal(t, len(values), gotStorage.Len())

			for i, v := range values {
				if v == nil {
					assert.True(t, gotStorage.IsNull(i), "row %d should be null", i)

					continue
				}
				require.False(t, gotStorage.IsNull(i), "row %d should not be null", i)
				assert.Equal(t, v, binaryValueAt(t, gotStorage, i))
			}

			if arrow.TypeEqual(tt.sourceStorage, got.DataType().(arrow.ExtensionType).StorageType()) {
				srcBufs := source.(array.ExtensionArray).Storage().Data().Buffers()
				gotBufs := gotStorage.Data().Buffers()
				require.Equal(t, len(srcBufs), len(gotBufs))

				for i := range srcBufs {
					assert.Same(t, srcBufs[i], gotBufs[i], "buffer %d should be shared", i)
				}
			}
		})
	}
}

func TestToRequestedSchemaMismatchedExtensionNameNotRewrapped(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	sourceType := extensions.NewUUIDType()
	bldr := array.NewExtensionBuilder(mem, sourceType)
	defer bldr.Release()
	bldr.AppendNull()

	source := bldr.NewArray()
	defer source.Release()

	rec := singleColumnRecord(arrow.Field{
		Name: "geom", Type: sourceType, Nullable: true, Metadata: fieldIDMeta("1"),
	}, source)
	defer rec.Release()

	sc := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "geom", Type: iceberg.GeometryType{}, Required: false,
	})

	ctx := compute.WithAllocator(context.Background(), mem)
	_, err := table.ToRequestedSchema(ctx, sc, sc, rec, table.SchemaOptions{IncludeFieldIDs: true})
	// The failure comes from Arrow's cast internals, whose message is not a
	// stable surface; what matters is that mismatched extension names are not
	// silently rewrapped.
	require.Error(t, err)
}

// absentCRSWKBType returns the geoarrow.wkb type a reader reconstructs for a
// column whose stored GeoArrow metadata carries no CRS. Omitted edges mean
// planar, so the geography cases must state their edge algorithm.
func absentCRSWKBType(edges geoarrow.EdgeInterpolation) arrow.ExtensionType {
	return geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage(),
		geoarrow.WKBWithMetadata(geoarrow.Metadata{Edges: edges}))
}

func TestArrowGeoAbsentCRSMetadataToIcebergDefaults(t *testing.T) {
	tests := []struct {
		name     string
		edges    geoarrow.EdgeInterpolation
		want     iceberg.Type
		wantType string
	}{
		{
			name:     "geometry_crs_omitted",
			want:     iceberg.GeometryType{},
			wantType: "geometry",
		},
		{
			name:     "geography_crs_omitted",
			edges:    geoarrow.EdgeSpherical,
			want:     iceberg.GeographyType{},
			wantType: "geography",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dt := absentCRSWKBType(tt.edges)

			sc, err := table.ArrowSchemaToIceberg(arrow.NewSchema([]arrow.Field{{
				Name: "geom", Type: dt, Nullable: true, Metadata: fieldIDMeta("1"),
			}}, nil), false, nil)
			require.NoError(t, err)

			field, ok := sc.FindFieldByID(1)
			require.True(t, ok)
			assert.Equal(t, tt.wantType, field.Type.String())
			assert.True(t, tt.want.Equals(field.Type), "expected %s, got %s", tt.want, field.Type)
		})
	}
}

func TestToRequestedSchemaGeoAbsentCRSProjection(t *testing.T) {
	values := wkbPointRows()

	tests := []struct {
		name        string
		edges       geoarrow.EdgeInterpolation
		icebergType iceberg.Type
	}{
		{
			name:        "geometry_crs_omitted",
			icebergType: iceberg.GeometryType{},
		},
		{
			name:        "geography_crs_omitted",
			edges:       geoarrow.EdgeSpherical,
			icebergType: iceberg.GeographyType{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			sourceType := absentCRSWKBType(tt.edges)
			source := newExtensionArrayOverBinary(t, mem, sourceType, values)
			defer source.Release()

			rec := singleColumnRecord(arrow.Field{
				Name: "geom", Type: sourceType, Nullable: true, Metadata: fieldIDMeta("1"),
			}, source)
			defer rec.Release()

			fileSchema, err := table.ArrowSchemaToIceberg(rec.Schema(), false, nil)
			require.NoError(t, err)

			requested := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "geom", Type: tt.icebergType, Required: false,
			})

			ctx := compute.WithAllocator(context.Background(), mem)
			out, err := table.ToRequestedSchema(ctx, requested, fileSchema, rec, table.SchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)
			defer out.Release()

			want, err := table.TypeToArrowType(tt.icebergType, true, false)
			require.NoError(t, err)

			got, ok := out.Column(0).(array.ExtensionArray)
			require.True(t, ok, "expected extension array, got %T", out.Column(0))
			assert.True(t, arrow.TypeEqual(want, got.DataType()), "expected: %s\ngot: %s", want, got.DataType())

			storage := got.Storage()
			require.Equal(t, len(values), storage.Len())

			for i, v := range values {
				if v == nil {
					assert.True(t, storage.IsNull(i), "row %d should be null", i)

					continue
				}
				require.False(t, storage.IsNull(i), "row %d should not be null", i)
				assert.Equal(t, v, binaryValueAt(t, storage, i))
			}
		})
	}
}

// roundTripWKBType returns the Arrow type a reader reconstructs for a column
// written from icebergType, i.e. what a table sees reading its own files.
func roundTripWKBType(t *testing.T, icebergType iceberg.Type) arrow.ExtensionType {
	t.Helper()

	written, err := table.TypeToArrowType(icebergType, true, false)
	require.NoError(t, err)

	wkb, ok := written.(*geoarrow.WKBType)
	require.True(t, ok, "expected geoarrow.wkb, got %T", written)

	dt, err := geoarrow.NewWKBType().Deserialize(wkb.StorageType(), wkb.Serialize())
	require.NoError(t, err)

	return dt
}

func TestToRequestedSchemaGeoSRID0Projection(t *testing.T) {
	values := wkbPointRows()

	geomSRID0, err := iceberg.GeometryTypeOf("srid:0")
	require.NoError(t, err)
	geogSRID0, err := iceberg.GeographyTypeOf("srid:0", "spherical")
	require.NoError(t, err)

	tests := []struct {
		name        string
		icebergType iceberg.Type
		wantType    string
	}{
		{
			name:        "geometry_srid_0",
			icebergType: geomSRID0,
			wantType:    "geometry(srid:0)",
		},
		{
			name:        "geography_srid_0",
			icebergType: geogSRID0,
			wantType:    "geography(srid:0)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			sourceType := roundTripWKBType(t, tt.icebergType)
			source := newExtensionArrayOverBinary(t, mem, sourceType, values)
			defer source.Release()

			rec := singleColumnRecord(arrow.Field{
				Name: "geom", Type: sourceType, Nullable: true, Metadata: fieldIDMeta("1"),
			}, source)
			defer rec.Release()

			fileSchema, err := table.ArrowSchemaToIceberg(rec.Schema(), false, nil)
			require.NoError(t, err)

			fileField, ok := fileSchema.FindFieldByID(1)
			require.True(t, ok)
			assert.Equal(t, tt.wantType, fileField.Type.String())

			requested := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "geom", Type: tt.icebergType, Required: false,
			})

			ctx := compute.WithAllocator(context.Background(), mem)
			out, err := table.ToRequestedSchema(ctx, requested, fileSchema, rec, table.SchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)
			defer out.Release()

			want, err := table.TypeToArrowType(tt.icebergType, true, false)
			require.NoError(t, err)

			got, ok := out.Column(0).(array.ExtensionArray)
			require.True(t, ok, "expected extension array, got %T", out.Column(0))
			assert.True(t, arrow.TypeEqual(want, got.DataType()), "expected: %s\ngot: %s", want, got.DataType())

			storage := got.Storage()
			require.Equal(t, len(values), storage.Len())

			for i, v := range values {
				if v == nil {
					assert.True(t, storage.IsNull(i), "row %d should be null", i)

					continue
				}
				require.False(t, storage.IsNull(i), "row %d should not be null", i)
				assert.Equal(t, v, binaryValueAt(t, storage, i))
			}
		})
	}
}

func TestToRequestedSchemaGeoMismatchedCRSFails(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	sourceType := geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage(), geoarrow.WKBWithMetadata(geoarrow.Metadata{
		CRS:     jsonCRS("EPSG:3857"),
		CRSType: geoarrow.CRSTypeAuthorityCode,
	}))
	source := newExtensionArrayOverBinary(t, mem, sourceType, wkbPointRows())
	defer source.Release()

	rec := singleColumnRecord(arrow.Field{
		Name: "geom", Type: sourceType, Nullable: true, Metadata: fieldIDMeta("1"),
	}, source)
	defer rec.Release()

	fileSchema, err := table.ArrowSchemaToIceberg(rec.Schema(), false, nil)
	require.NoError(t, err)

	fileField, ok := fileSchema.FindFieldByID(1)
	require.True(t, ok)
	require.Equal(t, "geometry(EPSG:3857)", fileField.Type.String())

	requested := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "geom", Type: iceberg.GeometryType{}, Required: false,
	})

	ctx := compute.WithAllocator(context.Background(), mem)
	_, err = table.ToRequestedSchema(ctx, requested, fileSchema, rec, table.SchemaOptions{IncludeFieldIDs: true})
	require.Error(t, err)
	assert.ErrorContains(t, err, "cannot promote geometry(EPSG:3857) to geometry")
}

// A file whose CRS is absent reads as the default CRS, so a table declaring
// srid:0 rejects it: CRS is not a promotable difference under the Iceberg spec.
func TestToRequestedSchemaGeoAbsentCRSAgainstSRID0SchemaFails(t *testing.T) {
	geomSRID0, err := iceberg.GeometryTypeOf("srid:0")
	require.NoError(t, err)
	geogSRID0, err := iceberg.GeographyTypeOf("srid:0", "spherical")
	require.NoError(t, err)

	tests := []struct {
		name        string
		edges       geoarrow.EdgeInterpolation
		icebergType iceberg.Type
		wantErr     string
	}{
		{
			name:        "geometry_crs_omitted",
			icebergType: geomSRID0,
			wantErr:     "cannot promote geometry to geometry(srid:0)",
		},
		{
			name:        "geography_crs_omitted",
			edges:       geoarrow.EdgeSpherical,
			icebergType: geogSRID0,
			wantErr:     "cannot promote geography to geography(srid:0)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			sourceType := absentCRSWKBType(tt.edges)
			source := newExtensionArrayOverBinary(t, mem, sourceType, wkbPointRows())
			defer source.Release()

			rec := singleColumnRecord(arrow.Field{
				Name: "geom", Type: sourceType, Nullable: true, Metadata: fieldIDMeta("1"),
			}, source)
			defer rec.Release()

			fileSchema, err := table.ArrowSchemaToIceberg(rec.Schema(), false, nil)
			require.NoError(t, err)

			requested := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "geom", Type: tt.icebergType, Required: false,
			})

			ctx := compute.WithAllocator(context.Background(), mem)
			_, err = table.ToRequestedSchema(ctx, requested, fileSchema, rec, table.SchemaOptions{IncludeFieldIDs: true})
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestGeoTypeParquetRoundTrip pins the CRS a geo column carries on the Parquet
// wire. geoarrow-go's WKB type maps to the Parquet GEOMETRY or GEOGRAPHY logical
// type, and the CRS also travels in the GeoArrow metadata of the stored Arrow
// schema.
// Per the Parquet spec, SRIDs are written as "srid:<id>" and the default
// OGC:CRS84 is omitted.
//
// Two cases differ from what Java writes and are pinned so a geoarrow-go bump
// can't change them silently: EPSG:4326 collapses to OGC:CRS84 (so no Parquet
// crs, and it reads back as the default CRS) where Java writes "EPSG:4326"
// verbatim, and a projjson:<property> reference is written as the inline
// PROJJSON document where Java writes the reference itself.
func TestGeoTypeParquetRoundTrip(t *testing.T) {
	geomSRID0, err := iceberg.GeometryTypeOf("srid:0")
	require.NoError(t, err)
	geogSRID0, err := iceberg.GeographyTypeOf("srid:0", "spherical")
	require.NoError(t, err)
	geomSRID, err := iceberg.GeometryTypeOf("srid:4326")
	require.NoError(t, err)
	geomEPSG3857, err := iceberg.GeometryTypeOf("EPSG:3857")
	require.NoError(t, err)
	geomEPSG4326, err := iceberg.GeometryTypeOf("EPSG:4326")
	require.NoError(t, err)
	geomPROJJSON, err := iceberg.GeometryTypeOf("projjson:geo.crs")
	require.NoError(t, err)

	const projjson = `{"type":"GeographicCRS","name":"Custom WGS 84"}`

	tests := []struct {
		name             string
		icebergType      iceberg.Type
		tableProps       iceberg.Properties
		geoarrowMetaJSON string
		parquetLogical   schema.LogicalType
		// readType is the type read back from the file; nil means icebergType.
		readType iceberg.Type
	}{
		{
			name:             "geometry_default_crs",
			icebergType:      iceberg.GeometryType{},
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","crs_type":"authority_code"}`,
			parquetLogical:   schema.GeometryLogicalType{},
		},
		{
			name:             "geometry_srid_0",
			icebergType:      geomSRID0,
			geoarrowMetaJSON: `{"crs":"0","crs_type":"srid"}`,
			parquetLogical:   schema.GeometryLogicalType{Crs: "srid:0"},
		},
		{
			name:             "geography_default",
			icebergType:      iceberg.GeographyType{},
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","crs_type":"authority_code","edges":"spherical"}`,
			parquetLogical:   schema.GeographyLogicalType{Algorithm: schema.GeographyEdgeSpherical},
		},
		{
			name:             "geography_srid_0",
			icebergType:      geogSRID0,
			geoarrowMetaJSON: `{"crs":"0","crs_type":"srid","edges":"spherical"}`,
			parquetLogical:   schema.GeographyLogicalType{Crs: "srid:0", Algorithm: schema.GeographyEdgeSpherical},
		},
		{
			name:             "geometry_srid_4326",
			icebergType:      geomSRID,
			geoarrowMetaJSON: `{"crs":"4326","crs_type":"srid"}`,
			parquetLogical:   schema.GeometryLogicalType{Crs: "srid:4326"},
		},
		{
			name:             "geometry_authority_code",
			icebergType:      geomEPSG3857,
			geoarrowMetaJSON: `{"crs":"EPSG:3857","crs_type":"authority_code"}`,
			parquetLogical:   schema.GeometryLogicalType{Crs: "EPSG:3857"},
		},
		{
			name:             "geometry_epsg_4326",
			icebergType:      geomEPSG4326,
			geoarrowMetaJSON: `{"crs":"OGC:CRS84","crs_type":"authority_code"}`,
			parquetLogical:   schema.GeometryLogicalType{},
			readType:         iceberg.GeometryType{},
		},
		{
			name:             "geometry_projjson",
			icebergType:      geomPROJJSON,
			tableProps:       iceberg.Properties{"geo.crs": projjson},
			geoarrowMetaJSON: `{"crs":` + projjson + `,"crs_type":"projjson"}`,
			parquetLogical:   schema.GeometryLogicalType{Crs: projjson},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewGoAllocator()

			dt, err := table.TypeToArrowTypeWithOptions(tt.icebergType, table.ArrowSchemaOptions{
				IncludeFieldIDs: true,
				TableProperties: tt.tableProps,
			})
			require.NoError(t, err)

			wkb, ok := dt.(*geoarrow.WKBType)
			require.True(t, ok, "expected geoarrow.wkb, got %T", dt)
			assert.JSONEq(t, tt.geoarrowMetaJSON, wkb.Serialize())

			source := newExtensionArrayOverBinary(t, mem, wkb, wkbPointRows())
			defer source.Release()

			rec := singleColumnRecord(arrow.Field{
				Name: "geom", Type: wkb, Nullable: true, Metadata: fieldIDMeta("1"),
			}, source)
			defer rec.Release()

			var buf bytes.Buffer
			writer, err := pqarrow.NewFileWriter(rec.Schema(), &buf,
				parquet.NewWriterProperties(parquet.WithAllocator(mem)),
				pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema()))
			require.NoError(t, err)
			require.NoError(t, writer.Write(rec))
			require.NoError(t, writer.Close())

			rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer rdr.Close()

			logical := rdr.MetaData().Schema.Column(0).LogicalType()
			assert.True(t, logical.Equals(tt.parquetLogical), "expected logical type %s, got %s", tt.parquetLogical, logical)

			arrRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, mem)
			require.NoError(t, err)

			readSchema, err := arrRdr.Schema()
			require.NoError(t, err)

			readIceberg, err := table.ArrowSchemaToIcebergWithOptions(readSchema, table.ArrowToIcebergOptions{
				TableSchema: iceberg.NewSchema(0, iceberg.NestedField{
					ID: 1, Name: "geom", Type: tt.icebergType, Required: false,
				}),
				TableProperties: tt.tableProps,
			})
			require.NoError(t, err)

			wantType := tt.readType
			if wantType == nil {
				wantType = tt.icebergType
			}
			field, ok := readIceberg.FindFieldByID(1)
			require.True(t, ok)
			assert.Equal(t, wantType.String(), field.Type.String())
			assert.True(t, wantType.Equals(field.Type), "expected %s, got %s", wantType, field.Type)
		})
	}
}

// TestGeoParquetReadWithoutStoredSchema reads a GEOMETRY file that has no
// stored ARROW:schema, as Java/Spark writers produce. geoarrow-go maps the
// Parquet GEOMETRY logical type to geoarrow.wkb on read, so the file projects
// onto a matching geometry column. A binary table column rejects it, both on
// read and in the FileToDataFile (AddDataFilesByPath) schema check: geo types are
// deliberately not promotable to or from binary (see iceberg.PromoteType and
// https://github.com/apache/iceberg-go/issues/2193), and the binary subtests
// assert that rejection.
func TestGeoParquetReadWithoutStoredSchema(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	geomType, err := iceberg.GeometryTypeOf("srid:4326")
	require.NoError(t, err)

	dt, err := table.TypeToArrowType(geomType, true, false)
	require.NoError(t, err)
	wkb, ok := dt.(*geoarrow.WKBType)
	require.True(t, ok, "expected geoarrow.wkb, got %T", dt)

	source := newExtensionArrayOverBinary(t, mem, wkb, wkbPointRows())
	defer source.Release()
	rec := singleColumnRecord(arrow.Field{
		Name: "geom", Type: wkb, Nullable: true, Metadata: fieldIDMeta("1"),
	}, source)
	defer rec.Release()

	// No pqarrow.WithStoreSchema: the reader must derive types from the
	// Parquet schema alone.
	path := filepath.Join(t.TempDir(), "geo-no-arrow-schema.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	writer, err := pqarrow.NewFileWriter(rec.Schema(), f,
		parquet.NewWriterProperties(parquet.WithAllocator(mem)),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())

	readFile := func(t *testing.T) arrow.RecordBatch {
		t.Helper()

		rdr, err := file.OpenParquetFile(path, false, file.WithReadProps(parquet.NewReaderProperties(mem)))
		require.NoError(t, err)
		defer rdr.Close()
		require.Nil(t, rdr.MetaData().KeyValueMetadata().FindValue("ARROW:schema"), "file must not carry a stored Arrow schema")

		arrRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, mem)
		require.NoError(t, err)
		tbl, err := arrRdr.ReadTable(context.Background())
		require.NoError(t, err)
		defer tbl.Release()

		trdr := array.NewTableReader(tbl, -1)
		defer trdr.Release()
		require.True(t, trdr.Next())
		out := trdr.RecordBatch()
		out.Retain()

		return out
	}

	t.Run("reads as geoarrow.wkb", func(t *testing.T) {
		got := readFile(t)
		defer got.Release()

		readType, ok := got.Schema().Field(0).Type.(*geoarrow.WKBType)
		require.True(t, ok, "expected geoarrow.wkb, got %s", got.Schema().Field(0).Type)

		fileSchema, err := table.ArrowSchemaToIceberg(got.Schema(), false, nil)
		require.NoError(t, err)
		field, ok := fileSchema.FindFieldByID(1)
		require.True(t, ok)
		assert.True(t, geomType.Equals(field.Type), "expected %s, got %s (%s)", geomType, field.Type, readType.Serialize())
	})

	t.Run("projects onto geometry column", func(t *testing.T) {
		got := readFile(t)
		defer got.Release()

		fileSchema, err := table.ArrowSchemaToIceberg(got.Schema(), false, nil)
		require.NoError(t, err)
		requested := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "geom", Type: geomType, Required: false})

		ctx := compute.WithAllocator(context.Background(), mem)
		projected, err := table.ToRequestedSchema(ctx, requested, fileSchema, got, table.SchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)
		defer projected.Release()

		require.EqualValues(t, 3, projected.NumRows())
		storage := projected.Column(0).(array.ExtensionArray).Storage()
		assert.Equal(t, wkbPointRows()[0], binaryValueAt(t, storage, 0))
		assert.True(t, storage.IsNull(1))
		assert.Equal(t, wkbPointRows()[2], binaryValueAt(t, storage, 2))
	})

	t.Run("binary column rejects it", func(t *testing.T) {
		got := readFile(t)
		defer got.Release()

		fileSchema, err := table.ArrowSchemaToIceberg(got.Schema(), false, nil)
		require.NoError(t, err)
		requested := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "geom", Type: iceberg.PrimitiveTypes.Binary, Required: false})

		ctx := compute.WithAllocator(context.Background(), mem)
		_, err = table.ToRequestedSchema(ctx, requested, fileSchema, got, table.SchemaOptions{IncludeFieldIDs: true})
		require.Error(t, err)
		assert.ErrorContains(t, err, "cannot promote geometry(srid:4326) to binary")
	})

	t.Run("AddDataFilesByPath schema check rejects binary column", func(t *testing.T) {
		binarySchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "geom", Type: iceberg.PrimitiveTypes.Binary, Required: false})
		_, err := table.FileToDataFile(context.Background(), iceio.LocalFS{}, path, binarySchema, *iceberg.UnpartitionedSpec, 0, nil)
		require.Error(t, err)
		assert.ErrorContains(t, err, "mismatch in fields")
		assert.ErrorContains(t, err, "geometry(srid:4326)")

		geomSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "geom", Type: geomType, Required: false})
		_, err = table.FileToDataFile(context.Background(), iceio.LocalFS{}, path, geomSchema, *iceberg.UnpartitionedSpec, 0, nil)
		require.NoError(t, err)
	})
}

func TestSchemaToArrowSchemaUseNarrowDecimals(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "d7", Type: iceberg.MustDecimalTypeOf(7, 4)},
		iceberg.NestedField{ID: 2, Name: "d9", Type: iceberg.MustDecimalTypeOf(9, 2)},
		iceberg.NestedField{ID: 3, Name: "d10", Type: iceberg.MustDecimalTypeOf(10, 2)},
		iceberg.NestedField{ID: 4, Name: "d15", Type: iceberg.MustDecimalTypeOf(15, 4)},
		iceberg.NestedField{ID: 5, Name: "d18", Type: iceberg.MustDecimalTypeOf(18, 6)},
		iceberg.NestedField{ID: 6, Name: "d19", Type: iceberg.MustDecimalTypeOf(19, 4)},
	)

	defaultSchema, err := table.SchemaToArrowSchemaWithOptions(sc, table.ArrowSchemaOptions{IncludeFieldIDs: true})
	require.NoError(t, err)
	for i := range defaultSchema.NumFields() {
		assert.Equal(t, arrow.DECIMAL128, defaultSchema.Field(i).Type.ID(), "default field %s", defaultSchema.Field(i).Name)
	}

	narrowSchema, err := table.SchemaToArrowSchemaWithOptions(sc, table.ArrowSchemaOptions{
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

	typ, err := table.TypeToArrowTypeWithOptions(iceberg.MustDecimalTypeOf(7, 4), table.ArrowSchemaOptions{UseNarrowDecimals: true})
	require.NoError(t, err)
	assert.Equal(t, &arrow.Decimal32Type{Precision: 7, Scale: 4}, typ)
}
