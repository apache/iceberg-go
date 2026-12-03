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
	"database/sql"
	"io/fs"
	"net/url"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun/driver/sqliteshim"
)

func TestSQLCatalogIORegistriesAreIsolated(t *testing.T) {
	const scheme = "sql-private-registry"
	globalFS := iceio.NewMemFS()
	iceio.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
		return globalFS, nil
	})
	t.Cleanup(func() { iceio.Unregister(scheme) })

	type catalogCase struct {
		cat *sqlcat.Catalog
		fs  *iceio.MemFS
	}
	cases := make([]catalogCase, 2)

	for i := range cases {
		fs := iceio.NewMemFS()
		registry := &iceio.Registry{}
		require.NoError(t, registry.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
			return fs, nil
		}))

		db, err := sql.Open(sqliteshim.ShimName, filepath.Join(t.TempDir(), "catalog.db"))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		cat, err := sqlcat.NewCatalog(t.Context(), "isolated", db, sqlcat.SQLite,
			iceberg.Properties{"warehouse": scheme + "://bucket/warehouse"},
			sqlcat.WithIORegistry(registry))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })
		cases[i] = catalogCase{cat: cat, fs: fs}
	}

	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	for i, tc := range cases {
		ident := []string{"db", "table_" + uuid.New().String()}
		require.NoError(t, tc.cat.CreateNamespace(t.Context(), []string{"db"}, nil))

		created, err := tc.cat.CreateTable(t.Context(), ident, schema)
		require.NoError(t, err)
		loaded, err := tc.cat.LoadTable(t.Context(), ident)
		require.NoError(t, err)

		for _, tbl := range []*table.Table{created, loaded} {
			got, err := tbl.FS(t.Context())
			require.NoError(t, err)
			require.Same(t, tc.fs, got)
		}

		metadataFile, err := tc.fs.Open(t.Context(), created.MetadataLocation())
		require.NoError(t, err)
		require.NoError(t, metadataFile.Close())
		_, err = cases[1-i].fs.Open(t.Context(), created.MetadataLocation())
		require.Error(t, err)

		defaultFS, err := iceio.LoadFS(t.Context(), nil, created.MetadataLocation())
		require.NoError(t, err)
		require.Same(t, globalFS, defaultFS)
		_, err = globalFS.Open(t.Context(), created.MetadataLocation())
		require.ErrorIs(t, err, fs.ErrNotExist)

		// CommitTable stages and writes new metadata, not just the initial create.
		_, updatedLocation, err := tc.cat.CommitTable(t.Context(), ident, nil,
			[]table.Update{table.NewSetPropertiesUpdate(iceberg.Properties{"updated": "true"})})
		require.NoError(t, err)
		require.NotEqual(t, created.MetadataLocation(), updatedLocation)
		newMetadata, err := tc.fs.Open(t.Context(), updatedLocation)
		require.NoError(t, err)
		require.NoError(t, newMetadata.Close())
		_, err = globalFS.Open(t.Context(), updatedLocation)
		require.ErrorIs(t, err, fs.ErrNotExist)
	}
}

func TestSQLCatalogMissingScopedSchemeDoesNotPublishTable(t *testing.T) {
	ctx := t.Context()
	warehouse := (&url.URL{Scheme: "file", Path: filepath.ToSlash(t.TempDir())}).String()
	db, err := sql.Open(sqliteshim.ShimName, filepath.Join(t.TempDir(), "catalog.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	registry := &iceio.Registry{}
	cat, err := sqlcat.NewCatalog(ctx, "isolated", db, sqlcat.SQLite,
		iceberg.Properties{"warehouse": warehouse}, sqlcat.WithIORegistry(registry))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cat.Close()) })
	require.NoError(t, cat.CreateNamespace(ctx, []string{"db"}, nil))

	ident := table.Identifier{"db", "tbl"}
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32})
	_, err = cat.CreateTable(ctx, ident, schema)
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound, "an empty registry must not use the global file scheme")
	exists, err := cat.CheckTableExists(ctx, ident)
	require.NoError(t, err)
	require.False(t, exists, "a failed metadata write must not publish a catalog entry")

	fs := iceio.NewMemFS()
	require.NoError(t, registry.Register("file", func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
		return fs, nil
	}))
	created, err := cat.CreateTable(ctx, ident, schema)
	require.NoError(t, err)
	metadata, err := fs.Open(ctx, created.MetadataLocation())
	require.NoError(t, err)
	require.NoError(t, metadata.Close())
}

func TestSQLViewUsesCatalogIOPropertiesWithIsolatedRegistry(t *testing.T) {
	const scheme = "sql-view-private-registry"
	registry := &iceio.Registry{}
	fs := iceio.NewMemFS()
	var seen map[string]string
	require.NoError(t, registry.Register(scheme, func(_ context.Context, _ *url.URL, props map[string]string) (iceio.IO, error) {
		seen = props

		return fs, nil
	}))

	db, err := sql.Open(sqliteshim.ShimName, filepath.Join(t.TempDir(), "views.db"))
	require.NoError(t, err)
	defer db.Close()

	cat, err := sqlcat.NewCatalog(t.Context(), "isolated", db, sqlcat.SQLite,
		iceberg.Properties{
			"warehouse":             scheme + "://bucket/warehouse",
			"storage-secret":        "catalog-only",
			sqlcat.SchemaVersionKey: sqlcat.SchemaVersionV1,
		},
		sqlcat.WithIORegistry(registry),
	)
	require.NoError(t, err)
	defer cat.Close()

	ident := []string{"db", "orders_view"}
	require.NoError(t, cat.CreateNamespace(t.Context(), []string{"db"}, nil))
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	version := &view.Version{Representations: []view.Representation{
		view.NewRepresentation(view.Representation{SQL: "SELECT 1", Dialect: "spark"}),
		view.NewRepresentation(view.Representation{SQL: "SELECT 1", Dialect: "trino"}),
	}}
	_, err = cat.CreateView(t.Context(), ident, version, schema,
		catalog.WithViewProperties(iceberg.Properties{"view-prop": "persisted"}))
	require.NoError(t, err)
	require.Equal(t, "catalog-only", seen["storage-secret"])

	loaded, err := cat.LoadView(t.Context(), ident)
	require.NoError(t, err)
	require.Equal(t, "persisted", loaded.Properties()["view-prop"])
	require.NotContains(t, loaded.Properties(), "storage-secret")
	require.Equal(t, version.Representations, loaded.Metadata().CurrentVersion().Representations)
	require.Equal(t, "isolated", loaded.Metadata().CurrentVersion().DefaultCatalog)
	require.Empty(t, version.DefaultCatalog, "catalog defaults must not modify the caller's version")
	updated, err := cat.UpdateView(t.Context(), ident, nil, []view.Update{
		view.NewSetPropertiesUpdate(iceberg.Properties{"updated": "true"}),
	})
	require.NoError(t, err)
	require.Equal(t, "true", updated.Properties()["updated"])
	require.Equal(t, "catalog-only", seen["storage-secret"], "view metadata updates must use the catalog registry")
	require.NoError(t, cat.DropView(t.Context(), ident))
}

type trackingRegistryFS struct {
	*iceio.MemFS
	removed []string
}

func (fs *trackingRegistryFS) Remove(ctx context.Context, path string) error {
	fs.removed = append(fs.removed, path)

	return fs.MemFS.Remove(ctx, path)
}

func TestSQLViewCollisionCleanupUsesViewIOProperties(t *testing.T) {
	const scheme = "sql-view-cleanup-registry"
	registry := &iceio.Registry{}
	fs := &trackingRegistryFS{MemFS: iceio.NewMemFS()}
	var seen []string
	require.NoError(t, registry.Register(scheme, func(_ context.Context, _ *url.URL, props map[string]string) (iceio.IO, error) {
		seen = append(seen, props["storage-token"])

		return fs, nil
	}))
	db, err := sql.Open(sqliteshim.ShimName, filepath.Join(t.TempDir(), "cleanup.db"))
	require.NoError(t, err)
	defer db.Close()
	cat, err := sqlcat.NewCatalog(t.Context(), "test", db, sqlcat.SQLite,
		iceberg.Properties{"warehouse": scheme + "://bucket/warehouse", "storage-token": "catalog", sqlcat.SchemaVersionKey: sqlcat.SchemaVersionV1},
		sqlcat.WithIORegistry(registry))
	require.NoError(t, err)
	defer cat.Close()
	require.NoError(t, cat.CreateNamespace(t.Context(), []string{"db"}, nil))
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})
	ident := []string{"db", "view"}
	version := &view.Version{Representations: []view.Representation{
		view.NewRepresentation(view.Representation{SQL: "SELECT 1", Dialect: "spark"}),
	}}
	props := catalog.WithViewProperties(iceberg.Properties{"storage-token": "view"})
	_, err = cat.CreateView(t.Context(), ident, version, schema, props)
	require.NoError(t, err)
	seen = nil
	_, err = cat.CreateView(t.Context(), ident, version, schema, props)
	require.Error(t, err)
	require.Equal(t, []string{"view", "view"}, seen)
	require.Len(t, fs.removed, 1)
	_, err = fs.Open(t.Context(), fs.removed[0])
	require.Error(t, err)
}
