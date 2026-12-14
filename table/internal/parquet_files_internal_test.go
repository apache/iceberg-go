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

package internal

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/geoarrow/geoarrow-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type failingWriteFileWriter struct {
	writeErr error
	abortErr error

	abortCalled bool
	closeCalled bool
}

func (w *failingWriteFileWriter) Write(arrow.RecordBatch) error {
	return w.writeErr
}

func (*failingWriteFileWriter) BytesWritten() int64 {
	return 0
}

func (w *failingWriteFileWriter) Close() (iceberg.DataFile, error) {
	w.closeCalled = true

	return nil, nil
}

func (w *failingWriteFileWriter) Abort() error {
	w.abortCalled = true

	return w.abortErr
}

func TestWriteDataFileBatchesAbortsOnWriteError(t *testing.T) {
	tests := []struct {
		name     string
		abortErr error
	}{
		{name: "abort succeeds"},
		{name: "abort fails", abortErr: errors.New("abort failed")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			writeErr := errors.New("write failed")
			writer := &failingWriteFileWriter{
				writeErr: writeErr,
				abortErr: tt.abortErr,
			}

			// The fake writer ignores the batch, so nil keeps this focused on cleanup.
			df, err := writeDataFileBatches(writer, []arrow.RecordBatch{nil})
			require.Nil(t, df)
			require.Error(t, err)

			assert.True(t, errors.Is(err, writeErr))
			if tt.abortErr != nil {
				assert.True(t, errors.Is(err, tt.abortErr))
			} else {
				assert.True(t, err == writeErr, "abort success should return the raw write error")
			}
			assert.True(t, writer.abortCalled)
			assert.False(t, writer.closeCalled)
		})
	}
}

// TestWriteRejectsMismatchedGeoBatch drives the public Write method with a
// batch that doesn't match the geo columns collected from the writer's Arrow
// schema, pinning accumulateGeoBounds's error returns against a regression
// back to silently skipping
func TestWriteRejectsMismatchedGeoBatch(t *testing.T) {
	mem := memory.DefaultAllocator

	typeDef := geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage())
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "geom", Type: typeDef, Nullable: true},
	}, nil)
	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "geom", Type: iceberg.GeometryType{}, Required: false},
	)
	format := parquetFormat{}

	newWriter := func(t *testing.T) FileWriter {
		t.Helper()

		writer, err := format.NewFileWriter(context.Background(), iceio.NewMemFS(), nil, WriteFileInfo{
			FileSchema: fileSchema,
			Spec:       *iceberg.UnpartitionedSpec,
			FileName:   "mismatched-geo.parquet",
			WriteProps: format.GetWriteProperties(iceberg.Properties{}),
		}, arrowSchema)
		require.NoError(t, err)

		return writer
	}

	idField := arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int32}
	idBuilder := array.NewInt32Builder(mem)
	idBuilder.AppendValues([]int32{1, 2}, nil)
	idArr := idBuilder.NewArray()
	idBuilder.Release()
	defer idArr.Release()

	t.Run("column missing from batch", func(t *testing.T) {
		writer := newWriter(t)
		defer func() { require.NoError(t, writer.Abort()) }()

		sc := arrow.NewSchema([]arrow.Field{idField}, nil)
		batch := array.NewRecordBatch(sc, []arrow.Array{idArr}, int64(idArr.Len()))
		defer batch.Release()

		err := writer.Write(batch)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing from batch")
	})

	t.Run("column is not a WKB extension array", func(t *testing.T) {
		writer := newWriter(t)
		defer func() { require.NoError(t, writer.Abort()) }()

		geomBuilder := array.NewInt32Builder(mem)
		geomBuilder.AppendValues([]int32{10, 20}, nil)
		geomArr := geomBuilder.NewArray()
		geomBuilder.Release()
		defer geomArr.Release()

		sc := arrow.NewSchema([]arrow.Field{idField, {Name: "geom", Type: arrow.PrimitiveTypes.Int32}}, nil)
		batch := array.NewRecordBatch(sc, []arrow.Array{idArr, geomArr}, int64(idArr.Len()))
		defer batch.Release()

		err := writer.Write(batch)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "expected a WKB extension array")
	})

	t.Run("extension storage is not a WKB-compatible array", func(t *testing.T) {
		writer := newWriter(t)
		defer func() { require.NoError(t, writer.Abort()) }()

		// OpaqueType lets the test pick an arbitrary storage type (here Int32,
		// which has no Value(int) []byte method) without implementing a whole
		// fake extension type by hand. normalizeGeoBatch leaves it untouched
		// (it only rewrites *geoarrow.WKBType extensions), so it reaches
		// accumulateGeoBounds exactly as built here.
		opaqueType := extensions.NewOpaqueType(arrow.PrimitiveTypes.Int32, "fake-wkb", "test")
		storageBuilder := array.NewInt32Builder(mem)
		storageBuilder.AppendValues([]int32{1, 2}, nil)
		storage := storageBuilder.NewArray()
		storageBuilder.Release()
		defer storage.Release()

		geomArr := array.NewExtensionArrayWithStorage(opaqueType, storage)
		defer geomArr.Release()

		sc := arrow.NewSchema([]arrow.Field{idField, {Name: "geom", Type: opaqueType}}, nil)
		batch := array.NewRecordBatch(sc, []arrow.Array{idArr, geomArr}, int64(idArr.Len()))
		defer batch.Release()

		err := writer.Write(batch)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported WKB storage type")
	})

	t.Run("geo column has no bounds accumulator", func(t *testing.T) {
		writer := newWriter(t)
		defer func() { require.NoError(t, writer.Abort()) }()

		// geoAccs is built from the same geoCols today; drop the entry to
		// simulate the two drifting apart.
		pw, ok := writer.(*ParquetFileWriter)
		require.True(t, ok, "expected *ParquetFileWriter, got %T", writer)
		delete(pw.geoAccs, 2)

		storageBuilder := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		storageBuilder.AppendNull()
		storageBuilder.AppendNull()
		storage := storageBuilder.NewArray()
		storageBuilder.Release()
		defer storage.Release()

		geomArr := array.NewExtensionArrayWithStorage(typeDef, storage)
		defer geomArr.Release()

		batch := array.NewRecordBatch(arrowSchema, []arrow.Array{idArr, geomArr}, int64(idArr.Len()))
		defer batch.Release()

		err := writer.Write(batch)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no bounds accumulator")
	})
}

func TestAccumulateGeoValuesNested(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	wkbType := geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage())
	hex := func(s string) string { return geoarrow.WKBBytes(wkbOf(t, s)).String() }

	listOfStructs, _, err := array.FromJSON(mem,
		arrow.ListOf(arrow.StructOf(arrow.Field{Name: "g", Type: wkbType, Nullable: true})),
		strings.NewReader(`[
			[{"g": "`+hex("POINT (1 2)")+`"}, null, {"g": null}],
			[],
			null,
			[{"g": "`+hex("POINT (3 -4)")+`"}]
		]`))
	require.NoError(t, err)
	defer listOfStructs.Release()

	t.Run("list of structs", func(t *testing.T) {
		acc := newGeoBoundsAccumulator(false)
		require.NoError(t, accumulateGeoValues(acc, listOfStructs, []int{0}, 0, listOfStructs.Len()))

		// null struct, null leaf, empty list, null list
		assert.EqualValues(t, 4, acc.nulls)
		lower, upper := acc.Bounds()
		assert.Equal(t, []float64{1, -4}, decodeBound(t, lower))
		assert.Equal(t, []float64{3, 2}, decodeBound(t, upper))
	})

	t.Run("sliced list", func(t *testing.T) {
		sliced := array.NewSlice(listOfStructs, 1, 4)
		defer sliced.Release()

		acc := newGeoBoundsAccumulator(false)
		require.NoError(t, accumulateGeoValues(acc, sliced, []int{0}, 0, sliced.Len()))

		assert.EqualValues(t, 2, acc.nulls)
		lower, upper := acc.Bounds()
		assert.Equal(t, []float64{3, -4}, decodeBound(t, lower))
		assert.Equal(t, []float64{3, -4}, decodeBound(t, upper))
	})

	t.Run("value under a null parent is not decoded", func(t *testing.T) {
		storageBuilder := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		storageBuilder.Append(wkbOf(t, "POINT (1 2)"))
		storageBuilder.Append([]byte{0xff, 0xff})
		storage := storageBuilder.NewArray()
		storageBuilder.Release()
		defer storage.Release()

		geomArr := array.NewExtensionArrayWithStorage(wkbType, storage)
		defer geomArr.Release()

		structArr, err := array.NewStructArrayWithNulls([]arrow.Array{geomArr}, []string{"g"},
			memory.NewBufferBytes([]byte{0b01}), 1, 0)
		require.NoError(t, err)
		defer structArr.Release()

		acc := newGeoBoundsAccumulator(false)
		require.NoError(t, accumulateGeoValues(acc, structArr, []int{0}, 0, structArr.Len()))

		assert.EqualValues(t, 1, acc.nulls)
		lower, _ := acc.Bounds()
		assert.Equal(t, []float64{1, 2}, decodeBound(t, lower))
	})

	t.Run("array does not match path", func(t *testing.T) {
		acc := newGeoBoundsAccumulator(false)
		err := accumulateGeoValues(acc, listOfStructs, nil, 0, listOfStructs.Len())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not match the geo column path")
	})
}

func TestNewFileWriterCachesGeoNormalizationColumns(t *testing.T) {
	typeDef := geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage())
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "geom", Type: typeDef, Nullable: true},
	}, nil)
	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "geom", Type: iceberg.GeometryType{}, Required: false},
	)
	format := parquetFormat{}
	writer, err := format.NewFileWriter(context.Background(), iceio.NewMemFS(), nil, WriteFileInfo{
		FileSchema: fileSchema,
		Spec:       *iceberg.UnpartitionedSpec,
		FileName:   "geo-cache.parquet",
		WriteProps: format.GetWriteProperties(iceberg.Properties{}),
	}, arrowSchema)
	require.NoError(t, err)
	defer func() { require.NoError(t, writer.Abort()) }()

	parquetWriter, ok := writer.(*ParquetFileWriter)
	require.True(t, ok)
	require.Equal(t, []int{1}, parquetWriter.geoNormalizeCols)
}

func TestNewFileWriterUsesProvidedSchemaMetadata(t *testing.T) {
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
	}, nil)
	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	colMapping := map[string]int{"provided": 99}
	variantFieldIDs := map[int]struct{}{99: {}}
	format := parquetFormat{}
	writer, err := format.NewFileWriter(context.Background(), iceio.NewMemFS(), nil, WriteFileInfo{
		FileSchema:      fileSchema,
		Spec:            *iceberg.UnpartitionedSpec,
		FileName:        "provided-schema-metadata.parquet",
		ColMapping:      colMapping,
		VariantFieldIDs: variantFieldIDs,
		WriteProps:      format.GetWriteProperties(iceberg.Properties{}),
	}, arrowSchema)
	require.NoError(t, err)
	defer func() { require.NoError(t, writer.Abort()) }()

	parquetWriter, ok := writer.(*ParquetFileWriter)
	require.True(t, ok)
	assert.Equal(t, colMapping, parquetWriter.colMapping)
	assert.Equal(t, variantFieldIDs, parquetWriter.variantFieldIDs)
	assert.Equal(t, 99, parquetWriter.colMapping["provided"])
}

// getWriteProperties must enable the cost-based dictionary fallback for every leaf column
// (parquet-mr parity); arrow-go leaves it off for compressed columns, and Iceberg writes zstd.
func TestGetWritePropertiesEnablesDictCostFallback(t *testing.T) {
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "n", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	format := parquetFormat{}
	wp, err := getWriteProperties(format.GetWriteProperties(iceberg.Properties{}), arrowSchema, writeArrowProps(memory.DefaultAllocator))
	require.NoError(t, err)

	assert.True(t, wp.DictionaryCostFallbackEnabledFor("s"))
	assert.True(t, wp.DictionaryCostFallbackEnabledFor("n"))
}

// TestDictCostFallbackWalkMatchesToParquet locks the arrow-leaf walk to pqarrow.ToParquet's leaf paths (flat, nested, variant, decimal).
func TestDictCostFallbackWalkMatchesToParquet(t *testing.T) {
	variantType := extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "b", Type: arrow.BinaryTypes.String},
	))
	schemas := map[string]*arrow.Schema{
		"flat": arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "s", Type: arrow.BinaryTypes.String},
		}, nil),
		"nested": arrow.NewSchema([]arrow.Field{
			{Name: "w", Type: arrow.StructOf(
				arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64},
				arrow.Field{Name: "y", Type: arrow.StructOf(arrow.Field{Name: "z", Type: arrow.BinaryTypes.String})},
			)},
		}, nil),
		"variant": arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "payload", Type: variantType},
		}, nil),
		"decimal": arrow.NewSchema([]arrow.Field{
			{Name: "d", Type: &arrow.Decimal128Type{Precision: 10, Scale: 2}},
		}, nil),
		"dict": arrow.NewSchema([]arrow.Field{
			{Name: "c", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}},
		}, nil),
		"null": arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "z", Type: arrow.Null, Nullable: true},
		}, nil),
	}

	for name, sc := range schemas {
		t.Run(name, func(t *testing.T) {
			require.False(t, schemaHasListOrMap(sc), "walk path should apply")
			ps, err := pqarrow.ToParquet(sc, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
			require.NoError(t, err)

			walk, err := dictCostFallbackProps(sc, nil, writeArrowProps(memory.DefaultAllocator))
			require.NoError(t, err)
			wp := parquet.NewWriterProperties(walk...)

			require.Equal(t, ps.NumColumns(), len(walk), "leaf count differs from pqarrow")
			for i := range ps.NumColumns() {
				path := ps.Column(i).Path()
				require.Truef(t, wp.DictionaryCostFallbackEnabledFor(path), "walk missing leaf path %q", path)
			}
		})
	}
}

// TestDictCostFallbackListSchemaUsesToParquet exercises the list/map branch (dictCostFallbackViaParquet).
func TestDictCostFallbackListSchemaUsesToParquet(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String)},
	}, nil)
	require.True(t, schemaHasListOrMap(sc), "list schema must route to ToParquet")

	ps, err := pqarrow.ToParquet(sc, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	props, err := dictCostFallbackProps(sc, nil, writeArrowProps(memory.DefaultAllocator))
	require.NoError(t, err)
	wp := parquet.NewWriterProperties(props...)

	require.Equal(t, ps.NumColumns(), len(props))
	for i := range ps.NumColumns() {
		require.Truef(t, wp.DictionaryCostFallbackEnabledFor(ps.Column(i).Path()), "missing leaf path %q", ps.Column(i).Path())
	}
}

func TestDictCostFallbackWalkRunEndEncoded(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "r", Type: arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String)},
	}, nil)
	require.False(t, schemaHasListOrMap(sc), "rle-over-primitive must take the walk path")

	walk, err := dictCostFallbackProps(sc, nil, writeArrowProps(memory.DefaultAllocator))
	require.NoError(t, err)
	require.Len(t, walk, 1, "rle unwraps to a single encoded leaf")
	require.True(t, parquet.NewWriterProperties(walk...).DictionaryCostFallbackEnabledFor("r"))
}

func TestWrapPqArrowReaderGetRowGroupRecordsRestoresParallel(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	bldr := array.NewInt64Builder(mem)
	bldr.AppendValues([]int64{1, 2, 3}, nil)
	arr := bldr.NewArray()
	bldr.Release()
	defer arr.Release()

	rec := array.NewRecordBatch(sc, []arrow.Array{arr}, 3)
	defer rec.Release()
	tbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, 3, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps()))

	pqRdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	fr, err := pqarrow.NewFileReader(pqRdr, pqarrow.ArrowReadProperties{Parallel: true}, mem)
	require.NoError(t, err)
	w := wrapPqArrowReader{FileReader: fr, mem: mem}
	defer func() { require.NoError(t, w.Close()) }()

	ctx := context.Background()

	rr, err := w.GetRowGroupRecords(ctx, []int{0}, []int{0}, false)
	require.NoError(t, err)
	rr.Release()
	assert.True(t, w.Props.Parallel, "GetRowGroupRecords(..., false) must restore Props.Parallel on success")

	_, err = w.GetRowGroupRecords(ctx, []int{99}, []int{0}, false)
	require.Error(t, err)
	assert.True(t, w.Props.Parallel, "GetRowGroupRecords(..., false) must restore Props.Parallel on error")
}
