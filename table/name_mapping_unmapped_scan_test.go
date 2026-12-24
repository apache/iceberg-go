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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_test

import (
	"bytes"
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
	avro "github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

func TestScanWithIDLessNameMappingFields(t *testing.T) {
	ctx := t.Context()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	require.NoError(t, err)
	require.NoError(t, cat.CreateNamespace(ctx, catalog.ToIdentifier("db"), nil))

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "known", Type: iceberg.PrimitiveTypes.String, Required: true},
		), Required: true},
	)
	mapping := iceberg.NameMapping{
		{FieldID: new(1), Names: []string{"id"}},
		{FieldID: new(2), Names: []string{"payload"}, Fields: []iceberg.MappedField{
			{FieldID: new(3), Names: []string{"known"}},
			{Names: []string{"external_nested"}},
		}},
		{Names: []string{"external_top"}},
	}
	mappingJSON, err := json.Marshal(mapping)
	require.NoError(t, err)
	tbl, err := cat.CreateTable(ctx, catalog.ToIdentifier("db", "events"), schema,
		catalog.WithProperties(iceberg.Properties{
			table.DefaultNameMappingKey: string(mappingJSON),
		}))
	require.NoError(t, err)

	fileSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "payload", Type: arrow.StructOf(
			arrow.Field{Name: "known", Type: arrow.BinaryTypes.String, Nullable: false},
			arrow.Field{Name: "external_nested", Type: arrow.BinaryTypes.String, Nullable: true},
		), Nullable: false},
		{Name: "external_top", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, fileSchema, []string{
		`[{"id":1,"payload":{"known":"kept","external_nested":"nested"},"external_top":"top"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	filePath := tbl.Location() + "/data/idless.parquet"
	writer, err := (iceio.LocalFS{}).Create(ctx, filePath)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(data, writer, 1,
		parquet.NewWriterProperties(), pqarrow.DefaultWriterProps()))

	dataFileBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData, filePath, iceberg.ParquetFile,
		nil, nil, nil, 1, 1024,
	)
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFiles(ctx,
		[]iceberg.DataFile{dataFileBuilder.Build()}, nil, table.WithoutAutoNameMapping()))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	result, err := tbl.Scan().ToArrowTable(ctx)
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 1, result.NumRows())
	require.Equal(t, int64(1), result.Column(0).Data().Chunk(0).(*array.Int64).Value(0))
	payload := result.Column(1).Data().Chunk(0).(*array.Struct)
	require.Equal(t, "kept", payload.Field(0).(*array.String).Value(0))
}

// An imported ID-less file may have top-level and nested fields absent from
// the table mapping. Reading a later-added column must retain physical rows.
func TestScanWithUnmappedIDLessColumnsAndMissingProjection(t *testing.T) {
	ctx := t.Context()
	cat, err := hadoop.NewCatalog(ctx, "local", t.TempDir(), nil)
	require.NoError(t, err)
	require.NoError(t, cat.CreateNamespace(ctx, catalog.ToIdentifier("db"), nil))

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "known", Type: iceberg.PrimitiveTypes.String, Required: true},
		), Required: true},
	)
	mapping := iceberg.NameMapping{
		{FieldID: new(1), Names: []string{"id"}},
		{FieldID: new(2), Names: []string{"payload"}, Fields: []iceberg.MappedField{
			{FieldID: new(3), Names: []string{"known"}},
		}},
	}
	mappingJSON, err := json.Marshal(mapping)
	require.NoError(t, err)
	tbl, err := cat.CreateTable(ctx, catalog.ToIdentifier("db", "events"), schema,
		catalog.WithProperties(iceberg.Properties{
			table.DefaultNameMappingKey: string(mappingJSON),
		}))
	require.NoError(t, err)

	fileSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "payload", Type: arrow.StructOf(
			arrow.Field{Name: "known", Type: arrow.BinaryTypes.String, Nullable: false},
			arrow.Field{Name: "external_nested", Type: arrow.BinaryTypes.String, Nullable: true},
		), Nullable: false},
		{Name: "external_top", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, fileSchema, []string{
		`[{"id":1,"payload":{"known":"kept","external_nested":"nested"},"external_top":"top"}]`,
	})
	require.NoError(t, err)
	defer data.Release()

	filePath := tbl.Location() + "/data/idless.parquet"
	writer, err := (iceio.LocalFS{}).Create(ctx, filePath)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(data, writer, 1,
		parquet.NewWriterProperties(), pqarrow.DefaultWriterProps()))

	dataFileBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData, filePath, iceberg.ParquetFile,
		nil, nil, nil, 1, 1024,
	)
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFiles(ctx,
		[]iceberg.DataFile{dataFileBuilder.Build()}, nil, table.WithoutAutoNameMapping()))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	tx = tbl.NewTransaction()
	require.NoError(t, tx.UpdateSchema(true, false).
		AddColumn([]string{"z"}, iceberg.PrimitiveTypes.String, "", false, nil).Commit())
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	result, err := tbl.Scan(table.WithSelectedFields("z")).ToArrowTable(ctx)
	require.NoError(t, err)
	defer result.Release()

	require.EqualValues(t, 1, result.NumRows())
	require.EqualValues(t, 1, result.NumCols())
	require.Equal(t, "z", result.Schema().Field(0).Name)
	require.True(t, result.Column(0).Data().Chunk(0).IsNull(0))
}

// The nested-default fallback reads the full physical schema, which can
// contain fields that the ordinary pruned projection already ignored.
func TestScanAndDeleteNestedInitialDefaultWithUnmappedColumns(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		withIDs              bool
		onlyUnmappedChildren bool
	}{
		{name: "idless"},
		{name: "partial IDs", withIDs: true},
		{name: "idless, no mapped children", onlyUnmappedChildren: true},
		{name: "partial IDs, no mapped children", withIDs: true, onlyUnmappedChildren: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "known", Type: iceberg.PrimitiveTypes.String},
				)},
			)
			mapping := iceberg.NameMapping{
				{FieldID: new(1), Names: []string{"id"}},
				{FieldID: new(2), Names: []string{"payload"}, Fields: []iceberg.MappedField{
					{FieldID: new(3), Names: []string{"known"}},
				}},
			}
			props := nameMappingProperties(t, mapping)
			props[table.PropertyFormatVersion] = "3"
			props[table.WriteDeleteModeKey] = table.WriteModeMergeOnRead
			tbl := newEqDeleteReadTestTableWithSchema(t, schema, props)

			metadata := func(id string) arrow.Metadata {
				if !tc.withIDs {
					return arrow.Metadata{}
				}

				return arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: id})
			}
			nestedFields := []arrow.Field{
				{Name: "known", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: metadata("3")},
				{Name: "external_nested", Type: arrow.BinaryTypes.String, Nullable: true},
			}
			rows := `[{"external_top":2,"id":1,"payload":{"known":"kept","external_nested":"ignored"}},{"external_top":1,"id":2,"payload":null}]`
			if tc.onlyUnmappedChildren {
				// The mapped parent has no physical children that resolve, so its
				// newly added child must stay null.
				nestedFields = nestedFields[1:]
				rows = `[{"external_top":2,"id":1,"payload":{"external_nested":"ignored"}},{"external_top":1,"id":2,"payload":null}]`
			}
			fileSchema := arrow.NewSchema([]arrow.Field{
				{Name: "external_top", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
				{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("1")},
				{Name: "payload", Type: arrow.StructOf(nestedFields...), Nullable: true, Metadata: metadata("2")},
			}, nil)
			filePath := tbl.Location() + "/data/nested-default.parquet"
			writeParquetFile(t, filePath, fileSchema, rows)
			info, err := os.Stat(filePath)
			require.NoError(t, err)
			builder, err := iceberg.NewDataFileBuilder(
				*iceberg.UnpartitionedSpec, iceberg.EntryContentData, filePath, iceberg.ParquetFile,
				nil, nil, nil, 2, info.Size(),
			)
			require.NoError(t, err)
			builder.FirstRowID(tbl.Metadata().NextRowID())
			tx := tbl.NewTransaction()
			// Register the file without inspecting or repairing its partial IDs.
			require.NoError(t, tx.AddDataFiles(ctx,
				[]iceberg.DataFile{builder.Build()}, nil, table.WithoutAutoNameMapping()))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)

			tx = tbl.NewTransaction()
			require.NoError(t, tx.UpdateSchema(true, false).
				AddColumn([]string{"payload", "country"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("DE")).
				Commit())
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)

			filterIDs := func(filter iceberg.BooleanExpression) []int64 {
				t.Helper()
				result, err := tbl.Scan(table.WithRowFilter(filter), table.WithSelectedFields("id")).ToArrowTable(ctx)
				require.NoError(t, err)
				defer result.Release()
				ids := make([]int64, 0, int(result.NumRows()))
				for _, chunk := range result.Column(0).Data().Chunks() {
					values := chunk.(*array.Int64)
					for i := range values.Len() {
						ids = append(ids, values.Value(i))
					}
				}
				slices.Sort(ids)

				return ids
			}

			country := iceberg.Reference("payload.country")
			filter := iceberg.EqualTo(country, "DE")
			require.Equal(t, []int64{1}, filterIDs(filter))
			require.Equal(t, []int64{2}, filterIDs(iceberg.IsNull(country)))

			tbl, err = tbl.Delete(ctx, filter, nil)
			require.NoError(t, err)
			require.Equal(t, []int64{2}, filterIDs(iceberg.AlwaysTrue{}))
		})
	}
}

func TestDeleteNestedDefaultWithUnmappedParquetStruct(t *testing.T) {
	for _, withNameMapping := range []bool{true, false} {
		for _, deleteMode := range []string{table.WriteModeMergeOnRead, table.WriteModeCopyOnWrite} {
			name := "without name mapping, " + deleteMode
			if withNameMapping {
				name = "with name mapping, " + deleteMode
			}
			t.Run(name, func(t *testing.T) {
				ctx := t.Context()
				schema := iceberg.NewSchema(0,
					iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
					iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.NewStructType(
						iceberg.NestedField{ID: 3, Name: "known", Type: iceberg.PrimitiveTypes.String},
					)},
				)
				props := iceberg.Properties{
					table.PropertyFormatVersion: "3",
					table.WriteDeleteModeKey:    deleteMode,
				}
				if withNameMapping {
					props[table.DefaultNameMappingKey] = nameMappingProperties(t, iceberg.NameMapping{
						{FieldID: new(1), Names: []string{"id"}},
						{FieldID: new(2), Names: []string{"payload"}, Fields: []iceberg.MappedField{
							{FieldID: new(3), Names: []string{"known"}},
						}},
					})[table.DefaultNameMappingKey]
				}
				tbl := newEqDeleteReadTestTableWithSchema(t, schema, props)

				metadata := func(id string) arrow.Metadata {
					if withNameMapping {
						return arrow.Metadata{}
					}

					return arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: id})
				}
				fileSchema := arrow.NewSchema([]arrow.Field{
					{Name: "external_top", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
					{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true, Metadata: metadata("1")},
					{Name: "payload", Type: arrow.StructOf(
						arrow.Field{Name: "external_nested", Type: arrow.BinaryTypes.String, Nullable: true},
					), Nullable: true, Metadata: metadata("2")},
				}, nil)
				filePath := tbl.Location() + "/data/unmapped-struct.parquet"
				writeParquetFile(t, filePath, fileSchema,
					`[{"external_top":2,"id":1,"payload":{"external_nested":"x"}},{"external_top":1,"id":2,"payload":null}]`)
				info, err := os.Stat(filePath)
				require.NoError(t, err)
				builder, err := iceberg.NewDataFileBuilder(
					*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
					filePath, iceberg.ParquetFile, nil, nil, nil, 2, info.Size(),
				)
				require.NoError(t, err)
				builder.FirstRowID(tbl.Metadata().NextRowID())
				tx := tbl.NewTransaction()
				require.NoError(t, tx.AddDataFiles(ctx,
					[]iceberg.DataFile{builder.Build()}, nil, table.WithoutAutoNameMapping()))
				tbl, err = tx.Commit(ctx)
				require.NoError(t, err)

				tx = tbl.NewTransaction()
				require.NoError(t, tx.UpdateSchema(true, false).
					AddColumn([]string{"payload", "country"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("DE")).
					Commit())
				tbl, err = tx.Commit(ctx)
				require.NoError(t, err)

				country := iceberg.Reference("payload.country")
				for _, fields := range [][]string{{"payload.country"}, {"id", "payload.country"}} {
					countryResult, err := tbl.Scan(table.WithSelectedFields(fields...)).ToArrowTable(ctx)
					require.NoError(t, err)
					defer countryResult.Release()
					require.EqualValues(t, 2, countryResult.NumRows())
					payload := countryResult.Column(len(fields) - 1).Data().Chunk(0).(*array.Struct)
					require.True(t, payload.IsValid(0), fields)
					require.Equal(t, "DE", payload.Field(0).ValueStr(0), fields)
					require.True(t, payload.IsNull(1))
				}

				tbl, err = tbl.Delete(ctx, iceberg.EqualTo(country, "DE"), nil)
				require.NoError(t, err)

				result, err := tbl.Scan(table.WithSelectedFields("id")).ToArrowTable(ctx)
				require.NoError(t, err)
				defer result.Release()
				require.EqualValues(t, 1, result.NumRows())
				values := result.Column(0).Data().Chunk(0).(*array.Int64)
				require.EqualValues(t, 2, values.Value(0))
			})
		}
	}
}

// Unmapped leading Parquet columns must not change the column positions used
// to match equality delete keys. A nested initial-default filter forces a full
// physical read, which retains otherwise pruned columns in the reader batch.
func TestParquetUnmappedLeadingColumnEqualityDeleteKeepsIDs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		withIDs bool
	}{
		{name: "idless"},
		{name: "partial IDs", withIDs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "known", Type: iceberg.PrimitiveTypes.String},
				)},
			)
			mapping := iceberg.NameMapping{
				{FieldID: new(1), Names: []string{"id"}},
				{FieldID: new(2), Names: []string{"payload"}, Fields: []iceberg.MappedField{
					{FieldID: new(3), Names: []string{"known"}},
				}},
			}
			props := nameMappingProperties(t, mapping)
			props[table.PropertyFormatVersion] = "3"
			tbl := newEqDeleteReadTestTableWithSchema(t, schema, props)

			metadata := func(id string) arrow.Metadata {
				if !tc.withIDs {
					return arrow.Metadata{}
				}

				return arrow.MetadataFrom(map[string]string{table.ArrowParquetFieldIDKey: id})
			}
			physical := arrow.NewSchema([]arrow.Field{
				{Name: "external_top", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
				{Name: "id", Type: arrow.PrimitiveTypes.Int64, Metadata: metadata("1")},
				{Name: "payload", Type: arrow.StructOf(
					arrow.Field{Name: "known", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: metadata("3")},
					arrow.Field{Name: "external_nested", Type: arrow.BinaryTypes.String},
				), Metadata: metadata("2")},
			}, nil)
			dataPath := tbl.Location() + "/data/unmapped-before-id.parquet"
			writeParquetFile(t, dataPath, physical,
				`[{"external_top":2,"id":1,"payload":{"known":"a","external_nested":"x"}},{"external_top":3,"id":2,"payload":{"known":"b","external_nested":"y"}},{"external_top":1,"id":3,"payload":{"known":"c","external_nested":"z"}}]`)
			dataInfo, err := os.Stat(dataPath)
			require.NoError(t, err)
			builder, err := iceberg.NewDataFileBuilder(
				*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
				dataPath, iceberg.ParquetFile, nil, nil, nil, 3, dataInfo.Size(),
			)
			require.NoError(t, err)
			builder.FirstRowID(tbl.Metadata().NextRowID())
			tx := tbl.NewTransaction()
			require.NoError(t, tx.AddDataFiles(ctx,
				[]iceberg.DataFile{builder.Build()}, nil, table.WithoutAutoNameMapping()))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)

			tx = tbl.NewTransaction()
			require.NoError(t, tx.UpdateSchema(true, false).
				AddColumn([]string{"payload", "country"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("DE")).
				Commit())
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)

			deleteSchema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			)
			deleteArrowSchema, err := table.SchemaToArrowSchema(deleteSchema, nil, true, false)
			require.NoError(t, err)
			deletePath := tbl.Location() + "/data/delete-id-2.parquet"
			writeParquetFile(t, deletePath, deleteArrowSchema, `[{"id":2}]`)
			deleteInfo, err := os.Stat(deletePath)
			require.NoError(t, err)
			deleteBuilder, err := iceberg.NewDataFileBuilder(
				*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
				deletePath, iceberg.ParquetFile, nil, nil, nil, 1, deleteInfo.Size(),
			)
			require.NoError(t, err)
			deleteBuilder.EqualityFieldIDs([]int{1})
			tx = tbl.NewTransaction()
			rowDelta := tx.NewRowDelta(nil)
			rowDelta.AddDeletes(deleteBuilder.Build())
			require.NoError(t, rowDelta.Commit(ctx))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)

			result, err := tbl.Scan(
				table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("payload.country"), "DE")),
				table.WithSelectedFields("id"),
			).ToArrowTable(ctx)
			require.NoError(t, err)
			defer result.Release()

			var ids []int64
			for _, chunk := range result.Column(0).Data().Chunks() {
				values := chunk.(*array.Int64)
				for i := range values.Len() {
					ids = append(ids, values.Value(i))
				}
			}
			slices.Sort(ids)
			// Without batch normalization, the delete matches external_top=2
			// and removes id=1 rather than the row with id=2.
			require.Equal(t, []int64{1, 3}, ids)
		})
	}
}

func TestMergeOnReadDeleteWithUnmappedLeadingAvroChild(t *testing.T) {
	ctx := t.Context()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 3, Name: "known", Type: iceberg.PrimitiveTypes.String},
		)},
	)
	tbl := newEqDeleteReadTestTableWithSchema(t, schema, iceberg.Properties{
		table.PropertyFormatVersion: "3",
		table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
	})
	sc, err := avro.Parse(`{"type":"record","name":"row","fields":[
		{"name":"id","type":"long","field-id":1},
		{"name":"payload","field-id":2,"type":{"type":"record","name":"payload","fields":[
			{"name":"external","type":"string"},
			{"name":"known","type":"string","field-id":3}
		]}}
	]}`)
	require.NoError(t, err)
	var buf bytes.Buffer
	writer, err := ocf.NewWriter(&buf, sc)
	require.NoError(t, err)
	for _, row := range []map[string]any{
		{"id": int64(1), "payload": map[string]any{"external": "drop", "known": "keep"}},
		{"id": int64(2), "payload": map[string]any{"external": "keep", "known": "drop"}},
	} {
		require.NoError(t, writer.Encode(row))
	}
	require.NoError(t, writer.Close())
	path := tbl.Location() + "/nested.avro"
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0o600))
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.AvroFile, nil, nil, nil, 2, int64(buf.Len()))
	require.NoError(t, err)
	builder.FirstRowID(tbl.Metadata().NextRowID())
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFiles(ctx, []iceberg.DataFile{builder.Build()}, nil, table.WithoutAutoNameMapping()))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	tbl, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("payload.known"), "drop"), nil)
	require.NoError(t, err)
	result, err := tbl.Scan(table.WithSelectedFields("id")).ToArrowTable(ctx)
	require.NoError(t, err)
	defer result.Release()
	require.EqualValues(t, 1, result.NumRows())
	require.EqualValues(t, 1, result.Column(0).Data().Chunk(0).(*array.Int64).Value(0))
}
