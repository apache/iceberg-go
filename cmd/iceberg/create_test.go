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

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockCatalogForCreate struct {
	mockCatalogForDrop

	createNamespaceCalled bool
	createNamespaceIdent  table.Identifier
	createNamespaceProps  iceberg.Properties
	createNamespaceErr    error
}

func (m *mockCatalogForCreate) Name() string { return "mock" }

func (m *mockCatalogForCreate) CatalogType() catalog.Type {
	return catalog.REST
}

func (m *mockCatalogForCreate) CreateNamespace(_ context.Context, namespace table.Identifier, props iceberg.Properties) error {
	m.createNamespaceCalled = true
	m.createNamespaceIdent = namespace
	m.createNamespaceProps = props

	return m.createNamespaceErr
}

func (m *mockCatalogForCreate) CreateTable(context.Context, table.Identifier, *iceberg.Schema, ...catalog.CreateTableOpt) (*table.Table, error) {
	panic("CreateTable must not be called")
}

func TestRunCreateNamespaceUsesCanonicalLowercaseProps(t *testing.T) {
	cat := &mockCatalogForCreate{}

	cmd := &CreateCmd{
		Namespace: &CreateNamespaceCmd{
			Identifier:  "db",
			Description: "Test Description",
			LocationURI: "s3://test-location",
		},
	}

	var out errCapture

	runCreate(context.Background(), &out, cat, cmd)

	assert.True(t, cat.createNamespaceCalled)
	assert.Equal(t, table.Identifier{"db"}, cat.createNamespaceIdent)
	assert.Equal(t, iceberg.Properties{
		"comment":  "Test Description",
		"location": "s3://test-location",
	}, cat.createNamespaceProps)
	assert.Equal(t, "Namespace db created successfully", out.lastText)
	assert.NoError(t, out.lastErr)
}

func TestSchemaFromParquetFileNonUTCTimestamp(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tsType := &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "America/New_York"}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "ts", Type: tsType, Nullable: false},
	}, nil)
	b := array.NewTimestampBuilder(mem, tsType)
	b.Append(1_704_110_400_000_000_000)
	col := b.NewArray()
	b.Release()
	defer col.Release()

	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{col}, 1)
	defer rec.Release()
	tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	path := filepath.Join(t.TempDir(), "non_utc_ts.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(
		tbl, f, tbl.NumRows(),
		parquet.NewWriterProperties(parquet.WithAllocator(mem)),
		pqarrow.NewArrowWriterProperties(
			pqarrow.WithAllocator(mem),
			pqarrow.WithCoerceTimestamps(arrow.Microsecond),
			pqarrow.WithStoreSchema(),
		),
	))

	iceSchema, err := schemaFromParquetFile(path)
	require.NoError(t, err)
	require.Equal(t, 1, iceSchema.NumFields())
	assert.Equal(t, iceberg.PrimitiveTypes.TimestampTz, iceSchema.Field(0).Type)
}
