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
	"iter"
	"os"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockCatalogForProperties struct {
	tbl     *table.Table
	nsProps iceberg.Properties

	// changes the command asked for
	tblUpdates []table.Update
	nsRemovals []string
	nsUpdates  iceberg.Properties
}

func (m *mockCatalogForProperties) LoadNamespaceProperties(ctx context.Context, namespace table.Identifier) (iceberg.Properties, error) {
	return m.nsProps, nil
}

func (m *mockCatalogForProperties) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	return m.tbl, nil
}

func (m *mockCatalogForProperties) Close() error { return nil }

func (m *mockCatalogForProperties) Name() string { return "mock" }

func (m *mockCatalogForProperties) CatalogType() catalog.Type {
	panic("CatalogType must not be called")
}

func (m *mockCatalogForProperties) CreateTable(context.Context, table.Identifier, *iceberg.Schema, ...catalog.CreateTableOpt) (*table.Table, error) {
	panic("CreateTable must not be called")
}

func (m *mockCatalogForProperties) CommitTable(_ context.Context, _ table.Identifier, _ []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	m.tblUpdates = append(m.tblUpdates, updates...)

	return m.tbl.Metadata(), "", nil
}

func (m *mockCatalogForProperties) ListTables(context.Context, table.Identifier) iter.Seq2[table.Identifier, error] {
	panic("ListTables must not be called")
}

func (m *mockCatalogForProperties) DropTable(context.Context, table.Identifier) error {
	panic("DropTable must not be called")
}

func (m *mockCatalogForProperties) PurgeTable(context.Context, table.Identifier) error {
	panic("PurgeTable must not be called")
}

func (m *mockCatalogForProperties) RenameTable(context.Context, table.Identifier, table.Identifier) (*table.Table, error) {
	panic("RenameTable must not be called")
}

func (m *mockCatalogForProperties) CheckTableExists(context.Context, table.Identifier) (bool, error) {
	panic("CheckTableExists must not be called")
}

func (m *mockCatalogForProperties) ListNamespaces(context.Context, table.Identifier) ([]table.Identifier, error) {
	panic("ListNamespaces must not be called")
}

func (m *mockCatalogForProperties) CreateNamespace(context.Context, table.Identifier, iceberg.Properties) error {
	panic("CreateNamespace must not be called")
}

func (m *mockCatalogForProperties) DropNamespace(context.Context, table.Identifier) error {
	panic("DropNamespace must not be called")
}

func (m *mockCatalogForProperties) CheckNamespaceExists(context.Context, table.Identifier) (bool, error) {
	panic("CheckNamespaceExists must not be called")
}

func (m *mockCatalogForProperties) UpdateNamespaceProperties(_ context.Context, _ table.Identifier, removals []string, updates iceberg.Properties) (catalog.PropertiesUpdateSummary, error) {
	m.nsRemovals, m.nsUpdates = removals, updates

	return catalog.PropertiesUpdateSummary{}, nil
}

func TestRunPropertiesGetNamespaceNotFound(t *testing.T) {
	cat := &mockCatalogForProperties{
		nsProps: iceberg.Properties{"location": "s3://bucket/db"},
	}

	cmd := &PropertiesCmd{
		Get: &PropsGetCmd{
			Type:       "namespace",
			Identifier: "db",
			PropName:   "nonexisten",
		},
	}

	var errOut errCapture
	exitCode := captureExit(func() {
		runProperties(context.Background(), &errOut, cat, cmd)
	})

	require.Error(t, errOut.lastErr)
	assert.Equal(t, 1, exitCode)
	assert.Equal(t, "could not find property nonexisten on namespace db", errOut.lastErr.Error())
}

func newPropertiesTable(t *testing.T) *table.Table {
	t.Helper()

	meta, err := table.ParseMetadataBytes([]byte(`{
              "format-version": 1,
              "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
              "location": "s3://bucket/test/location",
              "last-updated-ms": 1602638573590,
              "last-column-id": 1,
              "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}],
              "current-schema-id": 0,
              "partition-specs": [{"spec-id": 0, "fields": []}],
              "default-spec-id": 0,
              "last-partition-id": 999,
              "sort-orders": [{"order-id": 0, "fields": []}],
              "default-sort-order-id": 0
      }`))
	require.NoError(t, err)

	return table.New([]string{"db", "events"}, meta, "", nil, nil)
}

func TestRunPropertiesGetTableNotFound(t *testing.T) {
	cat := &mockCatalogForProperties{
		tbl: newPropertiesTable(t),
	}

	cmd := &PropertiesCmd{
		Get: &PropsGetCmd{
			Type:       "table",
			Identifier: "db",
			PropName:   "nonexisten",
		},
	}

	var errOut errCapture
	exitCode := captureExit(func() {
		runProperties(context.Background(), &errOut, cat, cmd)
	})

	require.Error(t, errOut.lastErr)
	assert.Equal(t, 1, exitCode)
	assert.Equal(t, "could not find property nonexisten on table db", errOut.lastErr.Error())
}

func TestRunPropertiesSetAndRemoveOutput(t *testing.T) {
	set := func(typ, ident string) *PropertiesCmd {
		return &PropertiesCmd{Set: &PropsSetCmd{Type: typ, Identifier: ident, PropName: "key", Value: "value"}}
	}
	remove := func(typ, ident string) *PropertiesCmd {
		return &PropertiesCmd{Remove: &PropsRemoveCmd{Type: typ, Identifier: ident, PropName: "key"}}
	}

	tests := []struct {
		name           string
		cmd            *PropertiesCmd
		wantText       string
		wantJSON       string
		wantTblUpdates []table.Update
		wantNsRemovals []string
		wantNsUpdates  iceberg.Properties
	}{
		{
			name:           "set on table",
			cmd:            set("table", "db.events"),
			wantText:       "Setting key=value on db.events\nUpdated key on db.events\n",
			wantJSON:       `{"data":"Updated key on db.events"}`,
			wantTblUpdates: []table.Update{table.NewSetPropertiesUpdate(iceberg.Properties{"key": "value"})},
		},
		{
			name:          "set on namespace",
			cmd:           set("namespace", "db"),
			wantText:      "Setting key=value on db\nUpdated key on db\n",
			wantJSON:      `{"data":"Updated key on db"}`,
			wantNsUpdates: iceberg.Properties{"key": "value"},
		},
		{
			name:           "remove on table",
			cmd:            remove("table", "db.events"),
			wantText:       "Removing key on db.events\nRemoved key from db.events\n",
			wantJSON:       `{"data":"Removed key from db.events"}`,
			wantTblUpdates: []table.Update{table.NewRemovePropertiesUpdate([]string{"key"})},
		},
		{
			name:           "remove on namespace",
			cmd:            remove("namespace", "db"),
			wantText:       "Removing key on db\nRemoved key from db\n",
			wantJSON:       `{"data":"Removed key from db"}`,
			wantNsRemovals: []string{"key"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := func(output Output) string {
				r, w, err := os.Pipe()
				require.NoError(t, err)
				oldStdout := os.Stdout
				os.Stdout = w
				defer func() { w.Close(); os.Stdout = oldStdout }()

				cat := &mockCatalogForProperties{tbl: newPropertiesTable(t)}
				runProperties(context.Background(), output, cat, tt.cmd)

				assert.Equal(t, tt.wantTblUpdates, cat.tblUpdates)
				assert.Equal(t, tt.wantNsRemovals, cat.nsRemovals)
				assert.Equal(t, tt.wantNsUpdates, cat.nsUpdates)

				w.Close()
				out, err := io.ReadAll(r)
				require.NoError(t, err)

				return string(out)
			}

			assert.Equal(t, tt.wantText, run(textOutput{}))
			// JSONEq fails when stdout holds more than one JSON value.
			assert.JSONEq(t, tt.wantJSON, run(jsonOutput{}))
		})
	}
}
