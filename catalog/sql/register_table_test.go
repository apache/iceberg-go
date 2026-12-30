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

package sql_test

import (
	"context"
	"net/url"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun/driver/sqliteshim"
)

func localFileURI(p string) string {
	slashed := filepath.ToSlash(p)
	if runtime.GOOS == "windows" {
		u := url.URL{Scheme: "file", Path: "/" + slashed}

		return u.String()
	}

	return "file://" + slashed
}

func newSQLiteCatalogForRegisterTests(t *testing.T) (*sqlcat.Catalog, string) {
	t.Helper()

	warehouse := t.TempDir()
	cat, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":             localFileURI(filepath.Join(warehouse, "sql-catalog.db")),
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: string(sqlcat.SQLite),
		"type":            "sql",
		"warehouse":       localFileURI(warehouse),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cat.Close()) })

	sqlCatalog, ok := cat.(*sqlcat.Catalog)
	require.True(t, ok)

	return sqlCatalog, warehouse
}

func TestRegisterTable(t *testing.T) {
	ctx := context.Background()
	cat, _ := newSQLiteCatalogForRegisterTests(t)
	registerable, ok := catalog.As[catalog.RegisterableCatalog](cat)
	require.True(t, ok, "SQL catalog should implement catalog.RegisterableCatalog")

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	t.Run("missing metadata fails without inserting row", func(t *testing.T) {
		ns := table.Identifier{"reg_missing_meta"}
		ident := table.Identifier{"reg_missing_meta", "tbl"}
		require.NoError(t, cat.CreateNamespace(ctx, ns, nil))

		missingLoc := localFileURI(filepath.Join(t.TempDir(), "does-not-exist.metadata.json"))
		_, err := registerable.RegisterTable(ctx, ident, missingLoc)
		require.Error(t, err)

		exists, err := cat.CheckTableExists(ctx, ident)
		require.NoError(t, err)
		assert.False(t, exists)
	})

	t.Run("missing namespace returns ErrNoSuchNamespace", func(t *testing.T) {
		ns := table.Identifier{"reg_src_ns"}
		ident := table.Identifier{"reg_src_ns", "tbl"}
		missing := table.Identifier{"reg_no_such_ns", "tbl"}
		require.NoError(t, cat.CreateNamespace(ctx, ns, nil))

		created, err := cat.CreateTable(ctx, ident, schema)
		require.NoError(t, err)

		_, err = registerable.RegisterTable(ctx, missing, created.MetadataLocation())
		assert.ErrorIs(t, err, catalog.ErrNoSuchNamespace)
	})

	t.Run("existing table returns ErrTableAlreadyExists", func(t *testing.T) {
		ns := table.Identifier{"reg_existing_tbl"}
		ident := table.Identifier{"reg_existing_tbl", "tbl"}
		require.NoError(t, cat.CreateNamespace(ctx, ns, nil))

		created, err := cat.CreateTable(ctx, ident, schema)
		require.NoError(t, err)

		_, err = registerable.RegisterTable(ctx, ident, created.MetadataLocation())
		assert.ErrorIs(t, err, catalog.ErrTableAlreadyExists)
	})

	t.Run("existing view returns ErrViewAlreadyExists", func(t *testing.T) {
		ns := table.Identifier{"reg_existing_view"}
		srcIdent := table.Identifier{"reg_existing_view", "src_tbl"}
		viewIdent := table.Identifier{"reg_existing_view", "my_view"}
		require.NoError(t, cat.CreateNamespace(ctx, ns, nil))

		created, err := cat.CreateTable(ctx, srcIdent, schema)
		require.NoError(t, err)

		version, err := view.NewVersionFromSQL(1, 0,
			view.Representation{SQL: "SELECT 1", Dialect: "spark"}, ns)
		require.NoError(t, err)

		_, err = cat.CreateView(ctx, viewIdent, version, schema)
		require.NoError(t, err)

		_, err = registerable.RegisterTable(ctx, viewIdent, created.MetadataLocation())
		assert.ErrorIs(t, err, catalog.ErrViewAlreadyExists)
	})

	t.Run("register dropped table preserves metadata", func(t *testing.T) {
		ns := table.Identifier{"reg_roundtrip"}
		ident := table.Identifier{"reg_roundtrip", "tbl"}
		require.NoError(t, cat.CreateNamespace(ctx, ns, nil))

		created, err := cat.CreateTable(ctx, ident, schema)
		require.NoError(t, err)
		metadataLoc := created.MetadataLocation()
		origUUID := created.Metadata().TableUUID()

		require.NoError(t, cat.DropTable(ctx, ident))

		registered, err := registerable.RegisterTable(ctx, ident, metadataLoc)
		require.NoError(t, err)
		assert.Equal(t, ident, registered.Identifier())
		assert.Equal(t, metadataLoc, registered.MetadataLocation())
		assert.Equal(t, origUUID, registered.Metadata().TableUUID())

		loaded, err := cat.LoadTable(ctx, ident)
		require.NoError(t, err)
		assert.Equal(t, metadataLoc, loaded.MetadataLocation())
		assert.Equal(t, origUUID, loaded.Metadata().TableUUID())
	})
}
