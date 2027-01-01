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
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/pterm/pterm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockCatalogForCreate struct {
	mockCatalogForDrop

	createNamespaceCalled bool
	createNamespaceIdent  table.Identifier
	createNamespaceProps  iceberg.Properties
	createNamespaceErr    error

	createTableIdent  table.Identifier
	createTableSchema *iceberg.Schema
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

func (m *mockCatalogForCreate) CreateTable(_ context.Context, ident table.Identifier, schema *iceberg.Schema, _ ...catalog.CreateTableOpt) (*table.Table, error) {
	m.createTableIdent = ident
	m.createTableSchema = schema

	return nil, nil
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

func TestRunCreateTableInferSchemaOutput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	wr, err := pqarrow.NewFileWriter(arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
	}, nil), f, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, wr.Close()) // also closes the file

	run := func(t *testing.T, output Output) string {
		t.Helper()

		r, w, err := os.Pipe()
		require.NoError(t, err)
		defer r.Close()

		oldStdout := os.Stdout
		os.Stdout = w
		pterm.SetDefaultOutput(w)
		defer func() {
			w.Close()
			os.Stdout = oldStdout
			pterm.SetDefaultOutput(os.Stderr)
		}()

		cat := &mockCatalogForCreate{}
		runCreate(t.Context(), output, cat, &CreateCmd{
			Table: &CreateTableCmd{Identifier: "db.events", InferSchema: path},
		})
		require.NoError(t, w.Close())

		assert.Equal(t, table.Identifier{"db", "events"}, cat.createTableIdent)
		require.NotNil(t, cat.createTableSchema)
		_, ok := cat.createTableSchema.FindFieldByName("id")
		assert.True(t, ok)

		out, err := io.ReadAll(r)
		require.NoError(t, err)

		return string(out)
	}

	t.Run("json", func(t *testing.T) {
		// JSONEq fails if stdout holds more than one JSON value.
		assert.JSONEq(t, `{"data":"Table db.events created successfully"}`, run(t, jsonOutput{}))
	})

	t.Run("text", func(t *testing.T) {
		out := run(t, textOutput{})
		assert.Contains(t, out, "Inferred schema from "+path+":")
		assert.Contains(t, out, "1: id: required long")
		assert.Contains(t, out, "Table db.events created successfully")
	})
}
