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
	"path/filepath"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func projectionPrimitiveSchemas(t testing.TB) (*iceberg.Schema, *arrow.Schema, *arrow.Schema) {
	t.Helper()
	requested := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String, Doc: "city label"},
	)
	output, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{})
	require.NoError(t, err)

	fields := output.Fields()
	for i := range fields {
		fields[i].Metadata = arrow.NewMetadata(
			[]string{ArrowParquetFieldIDKey}, []string{strconv.Itoa(i + 1)})
	}
	meta := arrow.NewMetadata([]string{"parquet-source"}, []string{"source-metadata"})
	input := arrow.NewSchema(fields, &meta)

	return requested, input, output
}

func TestScanRecordProjectorFlatAndNestedZeroCopy(t *testing.T) {
	t.Run("flat relabel and identity", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		requested, inputSchema, outputSchema := projectionPrimitiveSchemas(t)
		builder := array.NewRecordBuilder(mem, inputSchema)
		defer builder.Release()

		builder.Field(0).(*array.Int64Builder).AppendValues([]int64{7, 8, 9}, nil)
		cities := builder.Field(1).(*array.StringBuilder)
		cities.Append("Berlin")
		cities.AppendNull()
		cities.Append("Vienna")
		batch := builder.NewRecordBatch()
		defer batch.Release()

		opts := SchemaOptions{DowncastTimestamp: true}
		projector := newRecordProjector(requested, requested, opts, outputSchema)

		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		require.Equal(t, projectionRelabel, projector.tier)

		expected, err := ToRequestedSchema(ctx, requested, requested, batch, opts)
		require.NoError(t, err)
		defer expected.Release()

		assertRecordsIdentical(t, expected, got)
		require.Same(t, batch.Column(0), got.Column(0), "input arrays must be reused")
		require.Same(t, batch.Column(1), got.Column(1), "input arrays must be reused")

		gotIdentity, err := projector.project(ctx, got)
		require.NoError(t, err)
		defer gotIdentity.Release()
		require.Equal(t, projectionIdentity, projector.tier)
		require.Same(t, got, gotIdentity, "identity tier must reuse the batch directly")
	})

	t.Run("flat oversized column relabel trims without leaking", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		requested, inputSchema, outputSchema := projectionPrimitiveSchemas(t)
		builder := array.NewRecordBuilder(mem, inputSchema)
		defer builder.Release()

		builder.Field(0).(*array.Int64Builder).AppendValues([]int64{10, 20, 30, 40}, nil)
		builder.Field(1).(*array.StringBuilder).AppendValues([]string{"a", "b", "c", "d"}, nil)
		full := builder.NewRecordBatch()
		defer full.Release()

		// Build a batch whose NumRows is shorter than its underlying column arrays.
		oversized := array.NewRecordBatch(inputSchema, full.Columns(), 2)
		defer oversized.Release()

		opts := SchemaOptions{DowncastTimestamp: true}
		projector := newRecordProjector(requested, requested, opts, outputSchema)

		got, err := projector.project(ctx, oversized)
		require.NoError(t, err)
		defer got.Release()
		require.Equal(t, projectionRelabel, projector.tier)
		require.Empty(t, projector.relabelNodes)

		expected, err := ToRequestedSchema(ctx, requested, requested, oversized, opts)
		require.NoError(t, err)
		defer expected.Release()

		assertRecordsIdentical(t, expected, got)
		assert.Equal(t, int64(2), got.NumRows())
		assert.Equal(t, 2, got.Column(0).Len())
		assert.Equal(t, 2, got.Column(1).Len())
	})

	t.Run("nested struct list map relabel and identity", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		sc := buildNestedTestSchema(t)
		opts := SchemaOptions{DowncastTimestamp: true}
		outputSchema, err := SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{})
		require.NoError(t, err)

		batch := buildNestedInputBatch(t, mem, sc)
		defer batch.Release()

		projector := newRecordProjector(sc, sc, opts, outputSchema)
		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		require.Equal(t, projectionRelabel, projector.tier)

		expected, err := ToRequestedSchema(ctx, sc, sc, batch, opts)
		require.NoError(t, err)
		defer expected.Release()

		assertRecordsIdentical(t, expected, got)

		gotIdentity, err := projector.project(ctx, got)
		require.NoError(t, err)
		defer gotIdentity.Release()
		require.Equal(t, projectionIdentity, projector.tier)
		require.Same(t, got, gotIdentity)
	})
}

func TestScanRecordProjectorRenames(t *testing.T) {
	t.Run("renamed Iceberg column matching file schema uses zero-copy relabel", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		requested := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
		)
		fileSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "previous_name", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
		)
		outputSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{})
		require.NoError(t, err)
		inputSchema, err := SchemaToArrowSchemaWithOptions(fileSchema, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		bldr := array.NewRecordBuilder(mem, inputSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		bldr.Field(1).(*array.StringBuilder).AppendValues([]string{"Rome", "Oslo"}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		opts := SchemaOptions{DowncastTimestamp: true}
		projector := newRecordProjector(requested, fileSchema, opts, outputSchema)

		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionRelabel, projector.tier)
		require.Same(t, batch.Column(0), got.Column(0))
		require.Same(t, batch.Column(1), got.Column(1))

		expected, err := ToRequestedSchema(ctx, requested, fileSchema, batch, opts)
		require.NoError(t, err)
		defer expected.Release()
		assertRecordsIdentical(t, expected, got)
	})

	t.Run("Arrow field name disagreeing with file schema falls back to full projection", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		requested, inputSchema, outputSchema := projectionPrimitiveSchemas(t)
		fields := inputSchema.Fields()
		fields[0].Name = "unexpected_name"
		mismatchedInput := arrow.NewSchema(fields, nil)

		bldr := array.NewRecordBuilder(mem, mismatchedInput)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1}, nil)
		bldr.Field(1).(*array.StringBuilder).AppendValues([]string{"Rome"}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		opts := SchemaOptions{DowncastTimestamp: true}
		projector := newRecordProjector(requested, requested, opts, outputSchema)

		got, err := projector.project(ctx, batch)
		require.Error(t, err)
		require.Nil(t, got)
		assert.Equal(t, projectionFull, projector.tier)
	})
}

func TestScanRecordProjectorPartitionConstants(t *testing.T) {
	t.Run("missing partition column falls back to full projection", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		requested := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: true},
		)
		fileSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		outputSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{})
		require.NoError(t, err)

		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		constants := map[int]any{2: "eu-west-1"}
		opts := SchemaOptions{DowncastTimestamp: true}
		projector := newRecordProjector(requested, fileSchema, opts, outputSchema)
		projector.partitionConstants = constants

		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionFull, projector.tier)

		expected, err := projectToRequestedSchema(ctx, requested, fileSchema, batch, opts, nil, constants)
		require.NoError(t, err)
		defer expected.Release()

		assertRecordsIdentical(t, expected, got)
		assert.Equal(t, "eu-west-1", got.Column(1).(*array.String).Value(0))
		assert.Equal(t, "eu-west-1", got.Column(1).(*array.String).Value(2))
	})

	t.Run("present partition column keeps file values on fast path", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		requested := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: true},
		)
		outputSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{})
		require.NoError(t, err)

		inSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		bldr.Field(1).(*array.StringBuilder).AppendValues([]string{"from-file-1", "from-file-2"}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		constants := map[int]any{2: "partition-fallback"}
		opts := SchemaOptions{DowncastTimestamp: true}
		projector := newRecordProjector(requested, requested, opts, outputSchema)
		projector.partitionConstants = constants

		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionRelabel, projector.tier)

		expected, err := projectToRequestedSchema(ctx, requested, requested, batch, opts, nil, constants)
		require.NoError(t, err)
		defer expected.Release()

		assertRecordsIdentical(t, expected, got)
		assert.Equal(t, "from-file-1", got.Column(1).(*array.String).Value(0))
		assert.Equal(t, "from-file-2", got.Column(1).(*array.String).Value(1))
	})
}

func TestScanRecordProjectorDowncastTimestamp(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fileType iceberg.Type
	}{
		{name: "int96_ns_under_us_schema", fileType: iceberg.PrimitiveTypes.Timestamp},
		{name: "timestamp_ns_schema_to_us", fileType: iceberg.PrimitiveTypes.TimestampNs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(t.Context(), mem)

			requested := iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: false},
			)
			fileSchema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "ts", Type: tc.fileType, Required: false},
			)
			outputSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{})
			require.NoError(t, err)

			inSchema := arrow.NewSchema([]arrow.Field{
				{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: true},
			}, nil)
			bldr := array.NewRecordBuilder(mem, inSchema)
			defer bldr.Release()
			bldr.Field(0).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1_000_999, -1}, nil)
			batch := bldr.NewRecordBatch()
			defer batch.Release()

			opts := SchemaOptions{DowncastTimestamp: true}
			projector := newRecordProjector(requested, fileSchema, opts, outputSchema)

			got, err := projector.project(ctx, batch)
			require.NoError(t, err)
			defer got.Release()
			assert.Equal(t, projectionFull, projector.tier)

			expected, err := ToRequestedSchema(ctx, requested, fileSchema, batch, opts)
			require.NoError(t, err)
			defer expected.Release()

			assertRecordsIdentical(t, expected, got)
			assert.Equal(t, []arrow.Timestamp{1000, -1}, got.Column(0).(*array.Timestamp).TimestampValues())
		})
	}

	t.Run("nested_int96_ns_under_us_falls_back_to_full", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		requested := iceberg.NewSchema(1,
			iceberg.NestedField{
				ID: 1, Name: "st",
				Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
				),
			},
			iceberg.NestedField{
				ID: 3, Name: "lst",
				Type: iceberg.NewListType(4, iceberg.PrimitiveTypes.Timestamp, false),
			},
			iceberg.NestedField{
				ID: 5, Name: "mp",
				Type: iceberg.NewMapType(6, iceberg.PrimitiveTypes.String, 7, iceberg.PrimitiveTypes.Timestamp, false),
			},
		)
		outputSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{})
		require.NoError(t, err)

		nsType := &arrow.TimestampType{Unit: arrow.Nanosecond}
		inSchema := arrow.NewSchema([]arrow.Field{
			{Name: "st", Nullable: true, Type: arrow.StructOf(arrow.Field{Name: "ts", Type: nsType, Nullable: true})},
			{Name: "lst", Nullable: true, Type: arrow.ListOfField(arrow.Field{Name: "element", Type: nsType, Nullable: true})},
			{Name: "mp", Nullable: true, Type: arrow.MapOf(arrow.BinaryTypes.String, nsType)},
		}, nil)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()

		stBldr := bldr.Field(0).(*array.StructBuilder)
		stBldr.Append(true)
		stBldr.FieldBuilder(0).(*array.TimestampBuilder).Append(1_000_999)

		lstBldr := bldr.Field(1).(*array.ListBuilder)
		lstBldr.Append(true)
		lstBldr.ValueBuilder().(*array.TimestampBuilder).Append(-1)

		mpBldr := bldr.Field(2).(*array.MapBuilder)
		mpBldr.Append(true)
		mpBldr.KeyBuilder().(*array.StringBuilder).Append("k")
		mpBldr.ItemBuilder().(*array.TimestampBuilder).Append(2_000_500)

		batch := bldr.NewRecordBatch()
		defer batch.Release()

		opts := SchemaOptions{DowncastTimestamp: true}
		projector := newRecordProjector(requested, requested, opts, outputSchema)

		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionFull, projector.tier)

		expected, err := ToRequestedSchema(ctx, requested, requested, batch, opts)
		require.NoError(t, err)
		defer expected.Release()
		assertRecordsIdentical(t, expected, got)
	})

	t.Run("declared_timestamp_ns_preserved_flat_and_nested", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		requested := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "ts_ns", Type: iceberg.PrimitiveTypes.TimestampNs},
			iceberg.NestedField{
				ID: 2, Name: "st",
				Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "inner_ns", Type: iceberg.PrimitiveTypes.TimestampNs},
				),
			},
		)
		outputSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{})
		require.NoError(t, err)
		inSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)

		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.TimestampBuilder).Append(1_000_999)
		stBldr := bldr.Field(1).(*array.StructBuilder)
		stBldr.Append(true)
		stBldr.FieldBuilder(0).(*array.TimestampBuilder).Append(2_000_777)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		opts := SchemaOptions{DowncastTimestamp: true}
		projector := newRecordProjector(requested, requested, opts, outputSchema)

		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionRelabel, projector.tier)
		require.Same(t, batch.Column(0), got.Column(0))
		assert.Equal(t, []arrow.Timestamp{1_000_999}, got.Column(0).(*array.Timestamp).TimestampValues())

		expected, err := ToRequestedSchema(ctx, requested, requested, batch, opts)
		require.NoError(t, err)
		defer expected.Release()
		assertRecordsIdentical(t, expected, got)
	})
}

func TestScanRecordProjectorDictionaryColumns(t *testing.T) {
	requested := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "tag", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	dictIDs := set[int]{2: {}}
	opts := SchemaOptions{
		DowncastTimestamp:  true,
		dictionaryFieldIDs: dictIDs,
	}
	outputSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{
		dictionaryFieldIDs: dictIDs,
	})
	require.NoError(t, err)

	t.Run("matching dictionary input uses zero-copy relabel", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		inSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{
			IncludeFieldIDs:    true,
			dictionaryFieldIDs: dictIDs,
		})
		require.NoError(t, err)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		require.NoError(t, bldr.Field(1).(*array.BinaryDictionaryBuilder).AppendString("alpha"))
		require.NoError(t, bldr.Field(1).(*array.BinaryDictionaryBuilder).AppendString("alpha"))
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		projector := newRecordProjector(requested, requested, opts, outputSchema)
		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionRelabel, projector.tier)
		require.Same(t, batch.Column(1), got.Column(1))

		expected, err := ToRequestedSchema(ctx, requested, requested, batch, opts)
		require.NoError(t, err)
		defer expected.Release()
		assertRecordsIdentical(t, expected, got)
	})

	t.Run("plain string input falls back to dictionary encode", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		inSchema, err := SchemaToArrowSchemaWithOptions(requested, ArrowSchemaOptions{IncludeFieldIDs: true})
		require.NoError(t, err)
		bldr := array.NewRecordBuilder(mem, inSchema)
		defer bldr.Release()
		bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
		bldr.Field(1).(*array.StringBuilder).AppendValues([]string{"alpha", "beta"}, nil)
		batch := bldr.NewRecordBatch()
		defer batch.Release()

		projector := newRecordProjector(requested, requested, opts, outputSchema)
		got, err := projector.project(ctx, batch)
		require.NoError(t, err)
		defer got.Release()
		assert.Equal(t, projectionFull, projector.tier)

		expected, err := ToRequestedSchema(ctx, requested, requested, batch, opts)
		require.NoError(t, err)
		defer expected.Release()
		assertRecordsIdentical(t, expected, got)
	})
}

func TestArrowScanReusesReturnedSchema(t *testing.T) {
	run := func(t *testing.T, schema *iceberg.Schema, rowsJSON string) {
		t.Helper()
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(t.Context(), mem)

		location := filepath.ToSlash(t.TempDir())
		meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, location, nil)
		require.NoError(t, err)
		cat := &countingCatalog{metadata: meta}
		tbl := New(Identifier{"db", "zero_copy_scan"}, meta, location+"/metadata/v1.metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)

		inSchema, err := SchemaToArrowSchemaWithOptions(schema, ArrowSchemaOptions{})
		require.NoError(t, err)
		data, err := array.TableFromJSON(mem, inSchema, []string{rowsJSON})
		require.NoError(t, err)
		defer data.Release()

		rdr := array.NewTableReader(data, -1)
		defer rdr.Release()
		tbl, err = tbl.Append(ctx, rdr, nil)
		require.NoError(t, err)

		gotSchema, records, err := tbl.Scan(WithArrowBatchSize(2)).ToArrowRecords(ctx)
		require.NoError(t, err)

		var gotBatches []arrow.RecordBatch
		defer func() {
			for _, rec := range gotBatches {
				rec.Release()
			}
		}()
		for rec, err := range records {
			require.NoError(t, err)
			gotBatches = append(gotBatches, rec)
			require.Same(t, gotSchema, rec.Schema(), "batch %d must reuse the returned schema", len(gotBatches)-1)
		}
		require.Greater(t, len(gotBatches), 1)

		gotTable := array.NewTableFromRecords(gotSchema, gotBatches)
		defer gotTable.Release()
		assert.True(t, array.TableEqual(data, gotTable))
	}

	t.Run("flat", func(t *testing.T) {
		schema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
		)
		run(t, schema, `[
			{"id": 1, "city": "Berlin"},
			{"id": 2, "city": null},
			{"id": 3, "city": "Vienna"},
			{"id": 4, "city": "Oslo"},
			{"id": 5, "city": "Rome"}
		]`)
	})

	t.Run("nested", func(t *testing.T) {
		schema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			iceberg.NestedField{
				ID: 2, Name: "actor", Required: false,
				Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "name", Type: iceberg.PrimitiveTypes.String},
					iceberg.NestedField{
						ID: 4, Name: "user", Required: false,
						Type: iceberg.NewStructType(
							iceberg.NestedField{ID: 5, Name: "uid", Type: iceberg.PrimitiveTypes.String, Required: true},
							iceberg.NestedField{ID: 6, Name: "score", Type: iceberg.PrimitiveTypes.Int32},
						),
					},
				),
			},
			iceberg.NestedField{
				ID: 7, Name: "tags", Required: false,
				Type: iceberg.NewListType(8, iceberg.NewStructType(
					iceberg.NestedField{ID: 9, Name: "key", Type: iceberg.PrimitiveTypes.String, Required: true},
					iceberg.NestedField{ID: 10, Name: "val", Type: iceberg.PrimitiveTypes.String},
				), false),
			},
			iceberg.NestedField{
				ID: 11, Name: "labels", Required: false,
				Type: iceberg.NewMapType(12, iceberg.PrimitiveTypes.String, 13, iceberg.PrimitiveTypes.String, false),
			},
		)
		run(t, schema, `[
			{"id": 1, "actor": {"name": "alice", "user": {"uid": "u-1", "score": 42}}, "tags": [{"key": "ip", "val": "1.2.3.4"}, {"key": "host", "val": null}], "labels": [{"key": "env", "value": "prod"}]},
			{"id": 2, "actor": null, "tags": null, "labels": null},
			{"id": 3, "actor": {"name": "bob", "user": null}, "tags": [{"key": "domain", "val": "example.com"}], "labels": [{"key": "k1", "value": "v1"}, {"key": "k2", "value": null}]},
			{"id": 4, "actor": {"name": "carol", "user": {"uid": "u-3", "score": null}}, "tags": [], "labels": []}
		]`)
	})
}

func BenchmarkFlatPrimitiveProjection(b *testing.B) {
	for _, width := range []int{4, 32} {
		b.Run(fmt.Sprintf("fields=%d", width), func(b *testing.B) {
			fields := make([]iceberg.NestedField, width)
			for i := range fields {
				fields[i] = iceberg.NestedField{
					ID: i + 1, Name: fmt.Sprintf("field_%d", i), Type: iceberg.PrimitiveTypes.Int64,
				}
			}
			requested := iceberg.NewSchema(1, fields...)
			output, err := SchemaToArrowSchema(requested, nil, false, false)
			if err != nil {
				b.Fatal(err)
			}
			inputFields := output.Fields()
			for i := range inputFields {
				inputFields[i].Metadata = arrow.NewMetadata(
					[]string{ArrowParquetFieldIDKey}, []string{strconv.Itoa(i + 1)})
			}
			builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(inputFields, nil))
			defer builder.Release()
			values := make([]int64, 1024)
			for i := range values {
				values[i] = int64(i)
			}
			for i := range inputFields {
				builder.Field(i).(*array.Int64Builder).AppendValues(values, nil)
			}
			batch := builder.NewRecordBatch()
			defer batch.Release()
			opts := SchemaOptions{DowncastTimestamp: true}
			projector := newRecordProjector(requested, requested, opts, output)

			b.Run("schema_visitor", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					out, err := ToRequestedSchema(context.Background(), requested, requested, batch, opts)
					if err != nil {
						b.Fatal(err)
					}
					out.Release()
				}
			})
			b.Run("zero_copy", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					out, err := projector.project(context.Background(), batch)
					if err != nil {
						b.Fatal(err)
					}
					out.Release()
				}
			})
		})
	}
}
