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
	"iter"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/assert"
)

type mockCatalogForCreate struct {
	mockCatalogForDrop

	createNamespaceCalled bool
	createNamespaceIdent  table.Identifier
	createNamespaceProps  iceberg.Properties
	createNamespaceErr    error
}

type mockViewCatalogForCreate struct {
	*mockCatalogForCreate

	createViewCalled  bool
	createViewIdent   table.Identifier
	createViewVersion *view.Version
	createViewSchema  *iceberg.Schema
	createViewCfg     catalog.CreateViewCfg
}

func (m *mockViewCatalogForCreate) ListViews(
	context.Context, table.Identifier,
) iter.Seq2[table.Identifier, error] {
	return nil
}

func (m *mockViewCatalogForCreate) LoadView(
	context.Context, table.Identifier,
) (*view.View, error) {
	return nil, nil
}

func (m *mockViewCatalogForCreate) CreateView(
	_ context.Context,
	identifier table.Identifier,
	version *view.Version,
	schema *iceberg.Schema,
	opts ...catalog.CreateViewOpt,
) (*view.View, error) {
	m.createViewCalled = true
	m.createViewIdent = identifier
	m.createViewVersion = version
	m.createViewSchema = schema

	m.createViewCfg = catalog.NewCreateViewCfg()
	for _, opt := range opts {
		opt(&m.createViewCfg)
	}

	return nil, nil
}

func (m *mockViewCatalogForCreate) DropView(
	context.Context, table.Identifier,
) error {
	return nil
}

func (m *mockViewCatalogForCreate) CheckViewExists(
	context.Context, table.Identifier,
) (bool, error) {
	return false, nil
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

func TestRunCreateView(t *testing.T) {
	cat := &mockViewCatalogForCreate{
		mockCatalogForCreate: &mockCatalogForCreate{},
	}

	cmd := &CreateCmd{
		View: &CreateViewCmd{
			Identifier:       "prod.db.v",
			Schema:           `[{"id":1,"name":"id","required":false,"type":"int"}]`,
			SQL:              "SELECT id FROM prod.db.events",
			Dialect:          "spark",
			DefaultNamespace: "prod.db",
			Properties:       "owner=analytics",
			LocationURI:      "s3://warehouse/views/v",
			DefaultCatalog:   "analytics",
		},
	}

	var out errCapture

	exitCode := captureBranchTagExit(func() {
		runCreate(context.Background(), &out, cat, cmd)
	})

	if exitCode != 0 {
		t.Fatalf("runCreate exited with code %d: %v", exitCode, out.lastErr)
	}

	assert.True(t, cat.createViewCalled)
	assert.Equal(t, table.Identifier{"prod", "db", "v"}, cat.createViewIdent)

	assert.NotNil(t, cat.createViewSchema)
	assert.Equal(t, cat.createViewSchema.ID, cat.createViewVersion.SchemaID)

	assert.Equal(t, table.Identifier{"prod", "db"},
		cat.createViewVersion.DefaultNamespace)

	assert.Equal(t, "SELECT id FROM prod.db.events",
		cat.createViewVersion.Representations[0].SQL)
	assert.Equal(t, "spark",
		cat.createViewVersion.Representations[0].Dialect)

	assert.Equal(t, "s3://warehouse/views/v", cat.createViewCfg.Location)
	assert.Equal(t, iceberg.Properties{"owner": "analytics"},
		cat.createViewCfg.Properties)

	assert.Equal(t, "View prod.db.v created successfully", out.lastText)
	assert.Equal(t, "analytics", cat.createViewVersion.DefaultCatalog)
	assert.NoError(t, out.lastErr)
}
