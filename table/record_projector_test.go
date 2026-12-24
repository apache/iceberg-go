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
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/geoarrow/geoarrow-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func assertRecordsIdentical(t *testing.T, expected, actual arrow.RecordBatch) {
	t.Helper()
	require.True(t, arrowSchemaEqual(expected.Schema(), actual.Schema()),
		"schema mismatch:\nexpected:\n%s\nactual:\n%s", expected.Schema(), actual.Schema())
	require.Equal(t, expected.NumRows(), actual.NumRows())
	require.Equal(t, expected.NumCols(), actual.NumCols())
	for i := range int(expected.NumCols()) {
		assert.Equal(t, expected.Column(i).Len(), actual.Column(i).Len(),
			"column %d (%s) len mismatch", i, expected.Schema().Field(i).Name)
		assert.True(t, arrowTypeExactEqual(expected.Column(i).DataType(), actual.Column(i).DataType()),
			"column %d (%s) DataType mismatch:\nexpected: %s\nactual:   %s",
			i, expected.Schema().Field(i).Name, expected.Column(i).DataType(), actual.Column(i).DataType())
		assert.True(t, array.Equal(expected.Column(i), actual.Column(i)),
			"column %d (%s) mismatch:\nexpected: %v\nactual:   %v",
			i, expected.Schema().Field(i).Name, expected.Column(i), actual.Column(i))
	}
}

func buildNestedTestSchema(t *testing.T) *iceberg.Schema {
	t.Helper()
	decType, err := iceberg.DecimalTypeOf(10, 2)
	require.NoError(t, err)

	return iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "event_time", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 3, Name: "local_time", Type: iceberg.PrimitiveTypes.Timestamp, Required: false},
		iceberg.NestedField{ID: 4, Name: "amount", Type: decType, Required: false},
		iceberg.NestedField{ID: 5, Name: "trace_id", Type: iceberg.PrimitiveTypes.UUID, Required: false},
		iceberg.NestedField{
			ID: 6, Name: "actor", Required: false,
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 7, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
				iceberg.NestedField{
					ID: 8, Name: "user", Required: false,
					Type: iceberg.NewStructType(
						iceberg.NestedField{ID: 9, Name: "uid", Type: iceberg.PrimitiveTypes.String, Required: true},
						iceberg.NestedField{ID: 10, Name: "score", Type: iceberg.PrimitiveTypes.Int32, Required: false},
					),
				},
			),
		},
		iceberg.NestedField{
			ID: 11, Name: "observables", Required: false,
			Type: iceberg.NewListType(12, iceberg.NewStructType(
				iceberg.NestedField{ID: 13, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: true},
				iceberg.NestedField{ID: 14, Name: "value", Type: iceberg.PrimitiveTypes.String, Required: false},
			), false),
		},
		iceberg.NestedField{
			ID: 15, Name: "labels", Required: false,
			Type: iceberg.NewMapType(16, iceberg.PrimitiveTypes.String, 17, iceberg.PrimitiveTypes.String, false),
		},
		iceberg.NestedField{ID: 18, Name: "raw_variant", Type: iceberg.VariantType{}, Required: false},
	)
}

func buildNestedInputBatch(t *testing.T, mem memory.Allocator, _ *iceberg.Schema) arrow.RecordBatch {
	t.Helper()

	// Build input Arrow schema WITHOUT PARQUET:field_id metadata, with relaxed
	// nullability on required fields, and with non-canonical "item" list child name.
	inSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "event_time", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
		{Name: "local_time", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
		{Name: "amount", Type: &arrow.Decimal128Type{Precision: 10, Scale: 2}, Nullable: true},
		{Name: "trace_id", Type: extensions.NewUUIDType(), Nullable: true},
		{
			Name: "actor", Nullable: true,
			Type: arrow.StructOf(
				arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
				arrow.Field{
					Name: "user", Nullable: true,
					Type: arrow.StructOf(
						arrow.Field{Name: "uid", Type: arrow.BinaryTypes.String, Nullable: true},
						arrow.Field{Name: "score", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
					),
				},
			),
		},
		{
			Name: "observables", Nullable: true,
			Type: arrow.ListOfField(arrow.Field{
				Name: "item", Nullable: true,
				Type: arrow.StructOf(
					arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
					arrow.Field{Name: "value", Type: arrow.BinaryTypes.String, Nullable: true},
				),
			}),
		},
		{
			Name: "labels", Nullable: true,
			Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String),
		},
		{Name: "raw_variant", Type: extensions.NewDefaultVariantType(), Nullable: true},
	}, nil)

	bldr := array.NewRecordBuilder(mem, inSchema)
	defer bldr.Release()

	// 4 rows so slicing tests have non-trivial offsets and nulls.
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{10, 20, 30, 40}, nil)
	bldr.Field(1).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1000, 2000, 3000, 4000}, nil)
	bldr.Field(2).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{500, 0, 1500, 2500}, []bool{true, false, true, true})
	bldr.Field(3).(*array.Decimal128Builder).AppendValues(
		[]decimal128.Num{decimal128.FromI64(1234), decimal128.FromI64(0), decimal128.FromI64(5678), decimal128.FromI64(9999)},
		[]bool{true, false, true, true})

	u1 := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	u2 := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	uuidBldr := bldr.Field(4).(*extensions.UUIDBuilder)
	uuidBldr.AppendBytes(u1)
	uuidBldr.AppendNull()
	uuidBldr.AppendBytes(u2)
	uuidBldr.AppendBytes(u1)

	actorBldr := bldr.Field(5).(*array.StructBuilder)
	actorNameBldr := actorBldr.FieldBuilder(0).(*array.StringBuilder)
	userBldr := actorBldr.FieldBuilder(1).(*array.StructBuilder)
	uidBldr := userBldr.FieldBuilder(0).(*array.StringBuilder)
	scoreBldr := userBldr.FieldBuilder(1).(*array.Int32Builder)

	// Row 0: non-null actor, non-null user
	actorBldr.Append(true)
	actorNameBldr.Append("alice")
	userBldr.Append(true)
	uidBldr.Append("u-1")
	scoreBldr.Append(42)

	// Row 1: null actor
	actorBldr.AppendNull()

	// Row 2: non-null actor, null user
	actorBldr.Append(true)
	actorNameBldr.Append("bob")
	userBldr.AppendNull()

	// Row 3: non-null actor, non-null user with null score
	actorBldr.Append(true)
	actorNameBldr.Append("carol")
	userBldr.Append(true)
	uidBldr.Append("u-3")
	scoreBldr.AppendNull()

	obsListBldr := bldr.Field(6).(*array.ListBuilder)
	obsElemBldr := obsListBldr.ValueBuilder().(*array.StructBuilder)
	obsNameBldr := obsElemBldr.FieldBuilder(0).(*array.StringBuilder)
	obsValBldr := obsElemBldr.FieldBuilder(1).(*array.StringBuilder)

	// Row 0: 2 elements
	obsListBldr.Append(true)
	obsElemBldr.Append(true)
	obsNameBldr.Append("ip")
	obsValBldr.Append("1.2.3.4")
	obsElemBldr.Append(true)
	obsNameBldr.Append("host")
	obsValBldr.AppendNull()

	// Row 1: null list
	obsListBldr.AppendNull()

	// Row 2: 1 element
	obsListBldr.Append(true)
	obsElemBldr.Append(true)
	obsNameBldr.Append("domain")
	obsValBldr.Append("example.com")

	// Row 3: empty list
	obsListBldr.Append(true)

	mapBldr := bldr.Field(7).(*array.MapBuilder)
	mapKeyBldr := mapBldr.KeyBuilder().(*array.StringBuilder)
	mapValBldr := mapBldr.ItemBuilder().(*array.StringBuilder)

	// Row 0
	mapBldr.Append(true)
	mapKeyBldr.Append("env")
	mapValBldr.Append("prod")
	// Row 1: null map
	mapBldr.AppendNull()
	// Row 2: 2 entries
	mapBldr.Append(true)
	mapKeyBldr.Append("k1")
	mapValBldr.Append("v1")
	mapKeyBldr.Append("k2")
	mapValBldr.AppendNull()
	// Row 3: empty map
	mapBldr.Append(true)

	varBldr := bldr.Field(8).(*extensions.VariantBuilder)
	var vb variant.Builder
	require.NoError(t, vb.Append(int64(1)))
	v0, err := vb.Build()
	require.NoError(t, err)
	v0 = v0.Clone()
	vb.Reset()
	require.NoError(t, vb.Append("hello"))
	v2, err := vb.Build()
	require.NoError(t, err)
	v2 = v2.Clone()

	varBldr.Append(v0)
	varBldr.AppendNull()
	varBldr.Append(v2)
	varBldr.Append(v0)

	return bldr.NewRecordBatch()
}

func TestRecordProjectorDifferentialNestedAndSliced(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	ctx := compute.WithAllocator(t.Context(), mem)
	sc := buildNestedTestSchema(t)
	opts := SchemaOptions{
		DowncastTimestamp: true,
		IncludeFieldIDs:   true,
		UseWriteDefault:   true,
	}
	targetArrowSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{
		IncludeFieldIDs: true,
	})
	require.NoError(t, err)

	batch := buildNestedInputBatch(t, mem, sc)
	defer batch.Release()

	projector := newRecordProjector(sc, sc, opts, targetArrowSchema)

	// Full batch: hits Tier 2 (relabel) and matches Tier 3 byte-for-byte.
	got, err := projector.project(ctx, batch)
	require.NoError(t, err)
	defer got.Release()
	assert.Equal(t, projectionRelabel, projector.tier)

	want, err := toRequestedSchema(ctx, sc, sc, batch, opts, nil)
	require.NoError(t, err)
	defer want.Release()

	assertRecordsIdentical(t, want, got)

	// Second call with the same schema hits pointer-equality cache.
	got2, err := projector.project(ctx, batch)
	require.NoError(t, err)
	defer got2.Release()
	assert.Equal(t, projectionRelabel, projector.tier)
	assertRecordsIdentical(t, want, got2)

	// Sliced batch with non-zero offset (includes null struct/list/map rows).
	sliced := batch.NewSlice(1, 4)
	defer sliced.Release()

	gotSlice, err := projector.project(ctx, sliced)
	require.NoError(t, err)
	defer gotSlice.Release()
	assert.Equal(t, projectionRelabel, projector.tier)

	wantSlice, err := toRequestedSchema(ctx, sc, sc, sliced, opts, nil)
	require.NoError(t, err)
	defer wantSlice.Release()

	assertRecordsIdentical(t, wantSlice, gotSlice)

	// Tier 1 (identity): batch already carrying targetArrowSchema.
	gotIdentity, err := projector.project(ctx, got)
	require.NoError(t, err)
	defer gotIdentity.Release()
	assert.Equal(t, projectionIdentity, projector.tier)
	assertRecordsIdentical(t, want, gotIdentity)
}

func TestRecordProjectorFixedSizeListRejectedFromTier2(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{
			ID: 1, Name: "vec", Required: false,
			Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.Float32, false),
		},
	)

	inType := arrow.FixedSizeListOfField(2, arrow.Field{Name: "item", Type: arrow.PrimitiveTypes.Float32, Nullable: true})
	tgtType := arrow.FixedSizeListOfField(2, arrow.Field{
		Name:     "element",
		Type:     arrow.PrimitiveTypes.Float32,
		Nullable: true,
		Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "2"}),
	})

	inSchema := arrow.NewSchema([]arrow.Field{{Name: "vec", Type: inType, Nullable: true}}, nil)
	targetSchema := arrow.NewSchema([]arrow.Field{{
		Name:     "vec",
		Type:     tgtType,
		Nullable: true,
		Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "1"}),
	}}, nil)

	projector := newRecordProjector(sc, sc, SchemaOptions{IncludeFieldIDs: true}, targetSchema)
	projector.classify(inSchema)
	assert.Equal(t, projectionFull, projector.tier)
}

type testLegacyVariantType struct {
	*extensions.VariantType
}

func (*testLegacyVariantType) ExtensionName() string {
	return extensions.LegacyVariantExtensionName
}

func TestRecordProjectorFallbackGuards(t *testing.T) {
	t.Run("swapped column order with same types", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		req := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		fileSc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(req, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{100, 200}, nil)
		bldr.Field(1).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(req, fileSc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()

		assert.Equal(t, projectionFull, p.tier)
		assert.Equal(t, []int64{1, 2}, got.Column(0).(*array.Int64).Int64Values())
		assert.Equal(t, []int64{100, 200}, got.Column(1).(*array.Int64).Int64Values())
	})

	t.Run("mismatched PARQUET:field_id on input column", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		inSchema := arrow.NewSchema([]arrow.Field{
			{
				Name:     "a",
				Type:     arrow.PrimitiveTypes.Int64,
				Nullable: false,
				Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "99"}),
			},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{7}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()

		assert.Equal(t, projectionFull, p.tier)
		assert.True(t, arrowSchemaEqual(targetSchema, got.Schema()))
	})

	t.Run("missing column requiring write default", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		req := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int64, Required: true, WriteDefault: int64(42)},
		)
		fileSc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		opts := SchemaOptions{IncludeFieldIDs: true, UseWriteDefault: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(req, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(req, fileSc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()

		assert.Equal(t, projectionFull, p.tier)
		assert.Equal(t, []int64{42, 42}, got.Column(1).(*array.Int64).Int64Values())
	})

	t.Run("extra column in input batch to be dropped", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		req := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		fileSc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "extra", Type: iceberg.PrimitiveTypes.String, Required: false},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(req, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "extra", Type: arrow.BinaryTypes.String, Nullable: true},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1}, nil)
		bldr.Field(1).(*array.StringBuilder).AppendValues([]string{"drop"}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(req, fileSc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()

		assert.Equal(t, projectionFull, p.tier)
		assert.Equal(t, int64(1), got.NumCols())
	})

	t.Run("type casts force Tier 3", func(t *testing.T) {
		cases := []struct {
			name      string
			reqType   iceberg.Type
			fileType  iceberg.Type
			inType    arrow.DataType
			opts      SchemaOptions
			buildData func(b array.Builder)
		}{
			{
				name:     "int32 to int64",
				reqType:  iceberg.PrimitiveTypes.Int64,
				fileType: iceberg.PrimitiveTypes.Int32,
				inType:   arrow.PrimitiveTypes.Int32,
				opts:     SchemaOptions{IncludeFieldIDs: true},
				buildData: func(b array.Builder) {
					b.(*array.Int32Builder).Append(5)
				},
			},
			{
				name:     "timestamp[ns] to timestamp[us]",
				reqType:  iceberg.PrimitiveTypes.Timestamp,
				fileType: iceberg.PrimitiveTypes.TimestampNs,
				inType:   &arrow.TimestampType{Unit: arrow.Nanosecond},
				opts:     SchemaOptions{IncludeFieldIDs: true, DowncastTimestamp: true},
				buildData: func(b array.Builder) {
					b.(*array.TimestampBuilder).Append(1234567)
				},
			},
			{
				name:     "string to large_string",
				reqType:  iceberg.PrimitiveTypes.String,
				fileType: iceberg.PrimitiveTypes.String,
				inType:   arrow.BinaryTypes.String,
				opts:     SchemaOptions{IncludeFieldIDs: true, UseLargeTypes: true},
				buildData: func(b array.Builder) {
					b.(*array.StringBuilder).Append("hello")
				},
			},
			{
				name:     "dictionary to string",
				reqType:  iceberg.PrimitiveTypes.String,
				fileType: iceberg.PrimitiveTypes.String,
				inType:   &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String},
				opts:     SchemaOptions{IncludeFieldIDs: true},
				buildData: func(b array.Builder) {
					b.(*array.BinaryDictionaryBuilder).AppendString("dictval")
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(t.Context(), mem)

				req := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: tc.reqType, Required: false})
				fileSc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: tc.fileType, Required: false})
				targetSchema, err := SchemaToArrowSchemaWithOptions(req, ArrowSchemaOptions{
					IncludeFieldIDs: tc.opts.IncludeFieldIDs,
					UseLargeTypes:   tc.opts.UseLargeTypes,
				})
				require.NoError(t, err)

				inSchema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: tc.inType, Nullable: true}}, nil)
				bldr := array.NewRecordBuilder(mem, inSchema)
				defer bldr.Release()
				tc.buildData(bldr.Field(0))
				batch := bldr.NewRecordBatch()
				defer batch.Release()

				p := newRecordProjector(req, fileSc, tc.opts, targetSchema)
				got, err := p.project(ctx, batch)
				require.NoError(t, err)
				defer got.Release()

				assert.Equal(t, projectionFull, p.tier)

				want, err := toRequestedSchema(ctx, req, fileSc, batch, tc.opts, nil)
				require.NoError(t, err)
				defer want.Release()

				assertRecordsIdentical(t, want, got)
			})
		}
	})

	t.Run("required nullability violation caught by checkRequiredNulls after Tier 2", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "req_id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "req_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 0}, []bool{true, false})
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()

		assert.Equal(t, projectionRelabel, p.tier)
		err = checkRequiredNulls(sc, got)
		require.Error(t, err)
		assert.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})

	t.Run("mid-stream schema transitions Tier2 -> Tier3 -> Tier2 -> Tier1", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		// Batch 1 (Tier 2): missing PARQUET:field_id
		sRelabel := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		}, nil)
		b1 := array.NewRecordBuilder(mem, sRelabel)
		defer b1.Release()
		b1.Field(0).(*array.Int64Builder).Append(1)
		b1.Field(1).(*array.StringBuilder).Append("one")
		rec1 := b1.NewRecordBatch()
		defer rec1.Release()

		// Batch 2 (Tier 3): large_string requires cast to string
		sFull := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "name", Type: arrow.BinaryTypes.LargeString, Nullable: true},
		}, nil)
		b2 := array.NewRecordBuilder(mem, sFull)
		defer b2.Release()
		b2.Field(0).(*array.Int64Builder).Append(2)
		b2.Field(1).(*array.LargeStringBuilder).Append("two")
		rec2 := b2.NewRecordBatch()
		defer rec2.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)

		out1, err := p.project(ctx, rec1)
		require.NoError(t, err)
		defer out1.Release()
		assert.Equal(t, projectionRelabel, p.tier)
		assert.True(t, arrowSchemaEqual(targetSchema, out1.Schema()))

		out2, err := p.project(ctx, rec2)
		require.NoError(t, err)
		defer out2.Release()
		assert.Equal(t, projectionFull, p.tier)
		assert.True(t, arrowSchemaEqual(targetSchema, out2.Schema()))

		out3, err := p.project(ctx, rec1)
		require.NoError(t, err)
		defer out3.Release()
		assert.Equal(t, projectionRelabel, p.tier)
		assert.True(t, arrowSchemaEqual(targetSchema, out3.Schema()))

		out4, err := p.project(ctx, out1)
		require.NoError(t, err)
		defer out4.Release()
		assert.Equal(t, projectionIdentity, p.tier)
		assert.True(t, arrowSchemaEqual(targetSchema, out4.Schema()))
	})

	t.Run("LargeList relabeling and sliced no leak", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{
				ID: 1, Name: "tags", Required: false,
				Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.String, false),
			},
		)
		opts := SchemaOptions{IncludeFieldIDs: true, UseLargeTypes: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{
			IncludeFieldIDs: true,
			UseLargeTypes:   true,
		})
		require.NoError(t, err)

		inSchema := arrow.NewSchema([]arrow.Field{
			{
				Name:     "tags",
				Type:     arrow.LargeListOfField(arrow.Field{Name: "item", Type: arrow.BinaryTypes.LargeString, Nullable: true}),
				Nullable: true,
			},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		lb := bldr.Field(0).(*array.LargeListBuilder)
		vb := lb.ValueBuilder().(*array.LargeStringBuilder)
		lb.Append(true)
		vb.Append("a")
		lb.AppendNull()
		lb.Append(true)
		vb.Append("b")
		vb.Append("c")
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)
		sliced := batch.NewSlice(1, 3)
		defer sliced.Release()

		got, err := p.project(ctx, sliced)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionRelabel, p.tier)

		want, err := toRequestedSchema(ctx, sc, sc, sliced, opts, nil)
		require.NoError(t, err)
		defer want.Release()

		assertRecordsIdentical(t, want, got)
	})

	t.Run("input top-level metadata stripped in Tier 2 matching Tier 3", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		meta := arrow.MetadataFrom(map[string]string{"custom": "val"})
		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}, &meta)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).Append(9)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionRelabel, p.tier)
		assert.False(t, got.Schema().HasMetadata())

		want, err := toRequestedSchema(ctx, sc, sc, batch, opts, nil)
		require.NoError(t, err)
		defer want.Release()
		assertRecordsIdentical(t, want, got)
	})

	t.Run("shredded variant forces Tier 3", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "v", Type: iceberg.VariantType{}, Required: false},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		shredType := extensions.NewShreddedVariantType(arrow.PrimitiveTypes.Int64)
		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "v", Type: shredType, Nullable: true},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		var vb variant.Builder
		require.NoError(t, vb.Append(int64(7)))
		val, err := vb.Build()
		require.NoError(t, err)
		bldr.Field(0).(*extensions.VariantBuilder).Append(val)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionFull, p.tier)

		want, err := toRequestedSchema(ctx, sc, sc, batch, opts, nil)
		require.NoError(t, err)
		defer want.Release()
		assertRecordsIdentical(t, want, got)
	})

	t.Run("oversized column trimmed in Tier 1 and Tier 2 matching Tier 3", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "req_id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{
				ID: 2, Name: "nested", Required: false,
				Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "x", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				),
			},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		// Column 0 has length 2 ([1, null]) while batch.NumRows() == 1.
		ib := array.NewInt64Builder(mem)
		defer ib.Release()
		ib.AppendValues([]int64{1, 0}, []bool{true, false})
		col0 := ib.NewArray()
		defer col0.Release()

		sb := array.NewStructBuilder(mem, arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64, Nullable: true}))
		defer sb.Release()
		sb.Append(true)
		sb.FieldBuilder(0).(*array.Int64Builder).Append(10)
		sb.Append(true)
		sb.FieldBuilder(0).(*array.Int64Builder).AppendNull()
		col1 := sb.NewArray()
		defer col1.Release()

		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "req_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "nested", Type: col1.DataType(), Nullable: true},
		}, nil)
		batch := array.NewRecordBatch(inSchema, []arrow.Array{col0, col1}, 1)
		defer batch.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionRelabel, p.tier)
		assert.NoError(t, checkRequiredNulls(sc, got))

		want, err := toRequestedSchema(ctx, sc, sc, batch, opts, nil)
		require.NoError(t, err)
		defer want.Release()
		assertRecordsIdentical(t, want, got)

		// Tier 1 identity path with oversized column must also trim to NumRows().
		sbTarget := array.NewStructBuilder(mem, targetSchema.Field(1).Type.(*arrow.StructType))
		defer sbTarget.Release()
		sbTarget.Append(true)
		sbTarget.FieldBuilder(0).(*array.Int64Builder).Append(10)
		sbTarget.Append(true)
		sbTarget.FieldBuilder(0).(*array.Int64Builder).AppendNull()
		col1Target := sbTarget.NewArray()
		defer col1Target.Release()

		idBatch := array.NewRecordBatch(targetSchema, []arrow.Array{col0, col1Target}, 1)
		defer idBatch.Release()

		gotID, err := p.project(ctx, idBatch)
		require.NoError(t, err)
		defer gotID.Release()
		assert.Equal(t, projectionIdentity, p.tier)
		assert.NoError(t, checkRequiredNulls(sc, gotID))
		assertRecordsIdentical(t, want, gotID)
	})

	t.Run("column DataType mismatch against batch.Schema falls back to Tier 3", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{
				ID: 1, Name: "items", Required: false,
				Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.String, false),
			},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		// Column array has "item" without PARQUET:field_id, while batch.Schema() claims targetSchema ("element" + field_id).
		lb := array.NewListBuilderWithField(mem, arrow.Field{Name: "item", Type: arrow.BinaryTypes.String, Nullable: true})
		defer lb.Release()
		lb.Append(true)
		lb.ValueBuilder().(*array.StringBuilder).Append("hello")
		col := lb.NewArray()
		defer col.Release()

		batch := array.NewRecordBatch(targetSchema, []arrow.Array{col}, 1)
		defer batch.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()

		want, err := toRequestedSchema(ctx, sc, sc, batch, opts, nil)
		require.NoError(t, err)
		defer want.Release()
		assertRecordsIdentical(t, want, got)
	})

	t.Run("variant with storage field metadata and legacy variant reject Tier 2", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "v", Type: iceberg.VariantType{}, Required: false},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		// Variant whose storage struct fields carry PARQUET:field_id metadata.
		metaStorage := arrow.StructOf(
			arrow.Field{
				Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false,
				Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "100"}),
			},
			arrow.Field{
				Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false,
				Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "101"}),
			},
		)
		metaVariantType, err := extensions.NewVariantType(metaStorage)
		require.NoError(t, err)

		inSchemaMeta := arrow.NewSchema([]arrow.Field{{Name: "v", Type: metaVariantType, Nullable: true}}, nil)
		bldr := array.NewRecordBuilder(mem, inSchemaMeta)
		defer bldr.Release()
		var vb variant.Builder
		require.NoError(t, vb.Append(int64(42)))
		val, err := vb.Build()
		require.NoError(t, err)
		bldr.Field(0).(*extensions.VariantBuilder).Append(val)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionFull, p.tier)

		// Legacy "parquet.variant" extension name must also reject Tier 2.
		legacyType := &testLegacyVariantType{VariantType: extensions.NewDefaultVariantType()}
		inSchemaLegacy := arrow.NewSchema([]arrow.Field{{Name: "v", Type: legacyType, Nullable: true}}, nil)
		pLegacy := newRecordProjector(sc, sc, opts, targetSchema)
		pLegacy.classify(inSchemaLegacy)
		assert.Equal(t, projectionFull, pLegacy.tier)
	})

	t.Run("swapped same-typed columns where inSchema equals targetArrowSchema forces Tier 3", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		req := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		fileSc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 2, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 1, Name: "b", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		opts := SchemaOptions{IncludeFieldIDs: false}
		targetSchema, err := SchemaToArrowSchemaWithOptions(req, ArrowSchemaOptions{IncludeFieldIDs: false})
		require.NoError(t, err)

		// Input Arrow schema is identical to targetSchema, but fileSchema swaps field IDs 1 and 2.
		bldr := array.NewRecordBuilder(mem, targetSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{100, 200}, nil)
		bldr.Field(1).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		p := newRecordProjector(req, fileSc, opts, targetSchema)
		got, err := p.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()

		assert.Equal(t, projectionFull, p.tier)

		want, err := toRequestedSchema(ctx, req, fileSc, batch, opts, nil)
		require.NoError(t, err)
		defer want.Release()
		assertRecordsIdentical(t, want, got)
		assert.Equal(t, []int64{1, 2}, got.Column(0).(*array.Int64).Int64Values())
		assert.Equal(t, []int64{100, 200}, got.Column(1).(*array.Int64).Int64Values())
	})

	t.Run("cache invalidates when distinct schema pointers differ only in nested list element name", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := iceberg.NewSchema(0,
			iceberg.NestedField{
				ID: 1, Name: "tags", Required: false,
				Type: iceberg.NewListType(2, iceberg.PrimitiveTypes.String, false),
			},
		)
		opts := SchemaOptions{IncludeFieldIDs: true}
		targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		elemSchema := arrow.NewSchema([]arrow.Field{{
			Name:     "tags",
			Type:     arrow.ListOfField(arrow.Field{Name: "element", Type: arrow.BinaryTypes.String, Nullable: true}),
			Nullable: true,
		}}, nil)
		itemSchema := arrow.NewSchema([]arrow.Field{{
			Name:     "tags",
			Type:     arrow.ListOfField(arrow.Field{Name: "item", Type: arrow.BinaryTypes.String, Nullable: true}),
			Nullable: true,
		}}, nil)

		// First classify targetSchema (Tier 1), then itemSchema with matching field_ids (must NOT reuse Tier 1!).
		itemWithIDSchema := arrow.NewSchema([]arrow.Field{{
			Name: "tags",
			Type: arrow.ListOfField(arrow.Field{
				Name:     "item",
				Type:     arrow.BinaryTypes.String,
				Nullable: true,
				Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "2"}),
			}),
			Nullable: true,
			Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: "1"}),
		}}, nil)

		makeBatch := func(schema *arrow.Schema) arrow.RecordBatch {
			rb := array.NewRecordBuilder(mem, schema)
			defer rb.Release()
			lb := rb.Field(0).(*array.ListBuilder)
			lb.Append(true)
			lb.ValueBuilder().(*array.StringBuilder).Append("v")

			return rb.NewRecordBatch()
		}

		bElem := makeBatch(elemSchema)
		defer bElem.Release()
		bItem := makeBatch(itemSchema)
		defer bItem.Release()
		bTarget := makeBatch(targetSchema)
		defer bTarget.Release()
		bItemWithID := makeBatch(itemWithIDSchema)
		defer bItemWithID.Release()

		p := newRecordProjector(sc, sc, opts, targetSchema)

		out1, err := p.project(ctx, bTarget)
		require.NoError(t, err)
		defer out1.Release()
		assert.Equal(t, projectionIdentity, p.tier)

		// itemWithIDSchema differs from targetSchema ONLY in List elem name ("item" vs "element").
		out2, err := p.project(ctx, bItemWithID)
		require.NoError(t, err)
		defer out2.Release()
		assert.Equal(t, projectionRelabel, p.tier)
		assert.Equal(t, "element", out2.Column(0).DataType().(*arrow.ListType).ElemField().Name)

		want2, err := toRequestedSchema(ctx, sc, sc, bItemWithID, opts, nil)
		require.NoError(t, err)
		defer want2.Release()
		assertRecordsIdentical(t, want2, out2)

		// Also verify elemSchema -> itemSchema transitions cleanly.
		out3, err := p.project(ctx, bElem)
		require.NoError(t, err)
		defer out3.Release()
		assert.Equal(t, projectionRelabel, p.tier)

		out4, err := p.project(ctx, bItem)
		require.NoError(t, err)
		defer out4.Release()
		assert.Equal(t, projectionRelabel, p.tier)
		assert.Equal(t, "element", out4.Column(0).DataType().(*arrow.ListType).ElemField().Name)

		itemSchemaCopy := arrow.NewSchema(itemSchema.Fields(), nil)
		require.NotSame(t, itemSchema, itemSchemaCopy)
		bItemCopy := makeBatch(itemSchemaCopy)
		defer bItemCopy.Release()

		prevNodes := p.relabelNodes
		out5, err := p.project(ctx, bItemCopy)
		require.NoError(t, err)
		defer out5.Release()
		assert.Equal(t, projectionRelabel, p.tier)
		assert.Same(t, itemSchemaCopy, p.lastInputSchema)
		assert.Same(t, &prevNodes[0], &p.relabelNodes[0])
	})

	t.Run("decimal mismatch, timestamptz alias, geoarrow, map KeysSorted, doc, renamed column", func(t *testing.T) {
		t.Run("decimal precision/scale mismatch forces Tier 3", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			decReq, err := iceberg.DecimalTypeOf(18, 2)
			require.NoError(t, err)
			decFile, err := iceberg.DecimalTypeOf(10, 2)
			require.NoError(t, err)

			req := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "d", Type: decReq, Required: false})
			fileSc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "d", Type: decFile, Required: false})
			opts := SchemaOptions{IncludeFieldIDs: true}
			targetSchema, err := SchemaToArrowSchemaWithOptions(req, ArrowSchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)

			inSchema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: &arrow.Decimal128Type{Precision: 10, Scale: 2}, Nullable: true}}, nil)
			rb := array.NewRecordBuilder(mem, inSchema)
			defer rb.Release()
			rb.Field(0).(*array.Decimal128Builder).Append(decimal128.FromI64(123))
			batch := rb.NewRecordBatch()
			defer batch.Release()

			p := newRecordProjector(req, fileSc, opts, targetSchema)
			got, err := p.project(ctx, batch)
			require.NoError(t, err)
			defer got.Release()
			assert.Equal(t, projectionFull, p.tier)

			want, err := toRequestedSchema(ctx, req, fileSc, batch, opts, nil)
			require.NoError(t, err)
			defer want.Release()
			assertRecordsIdentical(t, want, got)
		})

		t.Run("timestamptz alias +00:00 vs UTC forces Tier 3", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz, Required: false})
			opts := SchemaOptions{IncludeFieldIDs: true}
			targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)

			inSchema := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "+00:00"}, Nullable: true}}, nil)
			rb := array.NewRecordBuilder(mem, inSchema)
			defer rb.Release()
			rb.Field(0).(*array.TimestampBuilder).Append(1000)
			batch := rb.NewRecordBatch()
			defer batch.Release()

			p := newRecordProjector(sc, sc, opts, targetSchema)
			got, err := p.project(ctx, batch)
			require.NoError(t, err)
			defer got.Release()
			assert.Equal(t, projectionFull, p.tier)

			want, err := toRequestedSchema(ctx, sc, sc, batch, opts, nil)
			require.NoError(t, err)
			defer want.Release()
			assertRecordsIdentical(t, want, got)
		})

		t.Run("GeoArrow WKB matching hits Tier 2 and mismatched CRS/storage forces Tier 3", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			geomType, err := iceberg.GeometryTypeOf("OGC:CRS84")
			require.NoError(t, err)
			sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "geom", Type: geomType, Required: false})
			opts := SchemaOptions{IncludeFieldIDs: true}
			targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)

			// Matching WKB type (without field_id) hits Tier 2.
			matchingWKB := targetSchema.Field(0).Type
			inMatching := arrow.NewSchema([]arrow.Field{{Name: "geom", Type: matchingWKB, Nullable: true}}, nil)
			rb1 := array.NewRecordBuilder(mem, inMatching)
			defer rb1.Release()
			rb1.Field(0).AppendNull()
			batch1 := rb1.NewRecordBatch()
			defer batch1.Release()

			p := newRecordProjector(sc, sc, opts, targetSchema)
			got1, err := p.project(ctx, batch1)
			require.NoError(t, err)
			defer got1.Release()
			assert.Equal(t, projectionRelabel, p.tier)

			want1, err := toRequestedSchema(ctx, sc, sc, batch1, opts, nil)
			require.NoError(t, err)
			defer want1.Release()
			assertRecordsIdentical(t, want1, got1)

			// Mismatched storage (LargeBinary vs Binary) forces Tier 3.
			largeWKB := geoarrow.NewWKBType(geoarrow.WKBWithLargeBinaryStorage(), geoarrow.WKBWithMetadata(matchingWKB.(*geoarrow.WKBType).Metadata()))
			inLarge := arrow.NewSchema([]arrow.Field{{Name: "geom", Type: largeWKB, Nullable: true}}, nil)
			rb2 := array.NewRecordBuilder(mem, inLarge)
			defer rb2.Release()
			rb2.Field(0).AppendNull()
			batch2 := rb2.NewRecordBatch()
			defer batch2.Release()

			got2, err := p.project(ctx, batch2)
			require.NoError(t, err)
			defer got2.Release()
			assert.Equal(t, projectionFull, p.tier)

			want2, err := toRequestedSchema(ctx, sc, sc, batch2, opts, nil)
			require.NoError(t, err)
			defer want2.Release()
			assertRecordsIdentical(t, want2, got2)

			// Mismatched CRS metadata forces Tier 3.
			otherCRS := geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage(), geoarrow.WKBWithMetadata(geoarrow.Metadata{CRS: []byte(`"EPSG:3857"`)}))
			inOtherCRS := arrow.NewSchema([]arrow.Field{{Name: "geom", Type: otherCRS, Nullable: true}}, nil)
			pCRS := newRecordProjector(sc, sc, opts, targetSchema)
			pCRS.classify(inOtherCRS)
			assert.Equal(t, projectionFull, pCRS.tier)
		})

		t.Run("map with KeysSorted=true forces Tier 3", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			sc := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "m", Required: false,
				Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, 3, iceberg.PrimitiveTypes.String, false),
			})
			opts := SchemaOptions{IncludeFieldIDs: true}
			targetSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)

			sortedMap := arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)
			sortedMap.KeysSorted = true
			inSchema := arrow.NewSchema([]arrow.Field{{Name: "m", Type: sortedMap, Nullable: true}}, nil)
			rb := array.NewRecordBuilder(mem, inSchema)
			defer rb.Release()
			mb := rb.Field(0).(*array.MapBuilder)
			mb.Append(true)
			mb.KeyBuilder().(*array.StringBuilder).Append("a")
			mb.ItemBuilder().(*array.StringBuilder).Append("1")
			batch := rb.NewRecordBatch()
			defer batch.Release()

			p := newRecordProjector(sc, sc, opts, targetSchema)
			got, err := p.project(ctx, batch)
			require.NoError(t, err)
			defer got.Release()
			assert.Equal(t, projectionFull, p.tier)

			want, err := toRequestedSchema(ctx, sc, sc, batch, opts, nil)
			require.NoError(t, err)
			defer want.Release()
			assertRecordsIdentical(t, want, got)
		})

		t.Run("doc metadata preserved and renamed column relabeled in Tier 2", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			req := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "new_name", Type: iceberg.PrimitiveTypes.Int64, Required: true, Doc: "column docs"},
			)
			fileSc := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "old_name", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			)
			opts := SchemaOptions{IncludeFieldIDs: true}
			targetSchema, err := SchemaToArrowSchemaWithOptions(req, ArrowSchemaOptions{IncludeFieldIDs: true})
			require.NoError(t, err)

			inSchema := arrow.NewSchema([]arrow.Field{{Name: "old_name", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
			rb := array.NewRecordBuilder(mem, inSchema)
			defer rb.Release()
			rb.Field(0).(*array.Int64Builder).Append(99)
			batch := rb.NewRecordBatch()
			defer batch.Release()

			p := newRecordProjector(req, fileSc, opts, targetSchema)
			got, err := p.project(ctx, batch)
			require.NoError(t, err)
			defer got.Release()
			assert.Equal(t, projectionRelabel, p.tier)

			want, err := toRequestedSchema(ctx, req, fileSc, batch, opts, nil)
			require.NoError(t, err)
			defer want.Release()
			assertRecordsIdentical(t, want, got)
		})
	})
}

func buildOCSFBenchmarkSchema() *iceberg.Schema {
	nextID := 1
	allocID := func() int {
		id := nextID
		nextID++

		return id
	}

	fields := make([]iceberg.NestedField, 0, 69)
	// 50 top-level primitive columns
	for i := range 25 {
		fields = append(fields, iceberg.NestedField{
			ID: allocID(), Name: fmt.Sprintf("str_col_%02d", i),
			Type: iceberg.PrimitiveTypes.String, Required: false,
		})
	}
	for i := range 15 {
		fields = append(fields, iceberg.NestedField{
			ID: allocID(), Name: fmt.Sprintf("int_col_%02d", i),
			Type: iceberg.PrimitiveTypes.Int64, Required: i < 5,
		})
	}
	for i := range 10 {
		fields = append(fields, iceberg.NestedField{
			ID: allocID(), Name: fmt.Sprintf("ts_col_%02d", i),
			Type: iceberg.PrimitiveTypes.TimestampTz, Required: false,
		})
	}

	// 10 nested Struct columns (each with 4 fields)
	for i := range 10 {
		fields = append(fields, iceberg.NestedField{
			ID: allocID(), Name: fmt.Sprintf("struct_col_%02d", i), Required: false,
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: allocID(), Name: "uid", Type: iceberg.PrimitiveTypes.String, Required: false},
				iceberg.NestedField{ID: allocID(), Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
				iceberg.NestedField{ID: allocID(), Name: "type_id", Type: iceberg.PrimitiveTypes.Int32, Required: false},
				iceberg.NestedField{ID: allocID(), Name: "score", Type: iceberg.PrimitiveTypes.Float64, Required: false},
			),
		})
	}

	// 5 List<Struct> columns
	for i := range 5 {
		fields = append(fields, iceberg.NestedField{
			ID: allocID(), Name: fmt.Sprintf("list_struct_col_%02d", i), Required: false,
			Type: iceberg.NewListType(allocID(), iceberg.NewStructType(
				iceberg.NestedField{ID: allocID(), Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
				iceberg.NestedField{ID: allocID(), Name: "value", Type: iceberg.PrimitiveTypes.String, Required: false},
				iceberg.NestedField{ID: allocID(), Name: "type_id", Type: iceberg.PrimitiveTypes.Int32, Required: false},
			), false),
		})
	}

	// 4 Map<String, String> columns
	for i := range 4 {
		fields = append(fields, iceberg.NestedField{
			ID: allocID(), Name: fmt.Sprintf("map_col_%02d", i), Required: false,
			Type: iceberg.NewMapType(allocID(), iceberg.PrimitiveTypes.String, allocID(), iceberg.PrimitiveTypes.String, false),
		})
	}

	return iceberg.NewSchema(0, fields...)
}

func buildOCSFBenchmarkBatch(b *testing.B, mem memory.Allocator, sc *iceberg.Schema, numRows int) arrow.RecordBatch {
	b.Helper()

	inSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{IncludeFieldIDs: false})
	require.NoError(b, err)

	rb := array.NewRecordBuilder(mem, inSchema)
	defer rb.Release()

	for colIdx, f := range inSchema.Fields() {
		fb := rb.Field(colIdx)
		switch f.Type.ID() {
		case arrow.STRING:
			sb := fb.(*array.StringBuilder)
			for r := range numRows {
				sb.Append(strings.Repeat("x", (r%8)+1))
			}
		case arrow.INT64:
			ib := fb.(*array.Int64Builder)
			for r := range numRows {
				ib.Append(int64(r))
			}
		case arrow.TIMESTAMP:
			tb := fb.(*array.TimestampBuilder)
			for r := range numRows {
				tb.Append(arrow.Timestamp(1_700_000_000_000_000 + int64(r)))
			}
		case arrow.STRUCT:
			stb := fb.(*array.StructBuilder)
			f0 := stb.FieldBuilder(0).(*array.StringBuilder)
			f1 := stb.FieldBuilder(1).(*array.StringBuilder)
			f2 := stb.FieldBuilder(2).(*array.Int32Builder)
			f3 := stb.FieldBuilder(3).(*array.Float64Builder)
			for r := range numRows {
				stb.Append(true)
				f0.Append("uid")
				f1.Append("name")
				f2.Append(int32(r))
				f3.Append(float64(r))
			}
		case arrow.LIST:
			lb := fb.(*array.ListBuilder)
			stb := lb.ValueBuilder().(*array.StructBuilder)
			f0 := stb.FieldBuilder(0).(*array.StringBuilder)
			f1 := stb.FieldBuilder(1).(*array.StringBuilder)
			f2 := stb.FieldBuilder(2).(*array.Int32Builder)
			for r := range numRows {
				lb.Append(true)
				stb.Append(true)
				f0.Append("obs")
				f1.Append("val")
				f2.Append(int32(r))
			}
		case arrow.MAP:
			mb := fb.(*array.MapBuilder)
			kb := mb.KeyBuilder().(*array.StringBuilder)
			vb := mb.ItemBuilder().(*array.StringBuilder)
			for range numRows {
				mb.Append(true)
				kb.Append("k")
				vb.Append("v")
			}
		}
	}

	return rb.NewRecordBatch()
}

func BenchmarkRecordProjectorOCSF(b *testing.B) {
	mem := memory.DefaultAllocator
	sc := buildOCSFBenchmarkSchema()
	require.Equal(b, 69, sc.NumFields())

	opts := SchemaOptions{
		DowncastTimestamp: true,
		IncludeFieldIDs:   true,
		UseWriteDefault:   true,
	}
	targetArrowSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{
		IncludeFieldIDs: true,
	})
	require.NoError(b, err)

	batch := buildOCSFBenchmarkBatch(b, mem, sc, 1024)
	defer batch.Release()

	ctx := context.Background()

	b.Run("toRequestedSchema", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			out, err := toRequestedSchema(ctx, sc, sc, batch, opts, targetArrowSchema)
			if err != nil {
				b.Fatal(err)
			}
			out.Release()
		}
	})

	b.Run("recordProjector_Tier2", func(b *testing.B) {
		p := newRecordProjector(sc, sc, opts, targetArrowSchema)
		// Warm up schema classification once (matches steady-state stream behavior).
		warm, err := p.project(ctx, batch)
		require.NoError(b, err)
		require.Equal(b, projectionRelabel, p.tier)
		warm.Release()

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			out, err := p.project(ctx, batch)
			if err != nil {
				b.Fatal(err)
			}
			out.Release()
		}
	})
}
