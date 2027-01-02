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
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/internal"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	"github.com/apache/iceberg-go/internal/uuid"
	_ "github.com/apache/iceberg-go/io/gocloud"
	"github.com/apache/iceberg-go/metrics"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/uptrace/bun/driver/sqliteshim"
)

var tableSchemaNested = iceberg.NewSchemaWithIdentifiers(1,
	[]int{2},
	iceberg.NestedField{
		ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String, Required: false,
	},
	iceberg.NestedField{
		ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	},
	iceberg.NestedField{
		ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool, Required: false,
	},
	iceberg.NestedField{
		ID: 4, Name: "qux", Required: true, Type: iceberg.NewListType(5, iceberg.PrimitiveTypes.String, true),
	},
	iceberg.NestedField{
		ID: 6, Name: "quux",
		Type:     iceberg.NewMapType(7, iceberg.PrimitiveTypes.String, 8, iceberg.NewMapType(9, iceberg.PrimitiveTypes.String, 10, iceberg.PrimitiveTypes.Int32, true), true),
		Required: true,
	},
	iceberg.NestedField{
		ID: 11, Name: "location", Type: iceberg.NewListType(12, iceberg.NewStructType(
			iceberg.NestedField{ID: 13, Name: "latitude", Type: iceberg.PrimitiveTypes.Float32, Required: false},
			iceberg.NestedField{ID: 14, Name: "longitude", Type: iceberg.PrimitiveTypes.Float32, Required: false},
		), true),
		Required: true,
	},
	iceberg.NestedField{
		ID:   15,
		Name: "person",
		Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 16, Name: "name", Type: iceberg.PrimitiveTypes.String, Required: false},
			iceberg.NestedField{ID: 17, Name: "age", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		),
		Required: false,
	},
)

func TestCreateSQLCatalogNoDriverDialect(t *testing.T) {
	_, err := catalog.Load(context.Background(), "sql", iceberg.Properties{})
	assert.Error(t, err)

	_, err = catalog.Load(context.Background(), "sql", iceberg.Properties{sqlcat.DriverKey: "sqlite"})
	assert.Error(t, err)
}

func TestInvalidDialect(t *testing.T) {
	_, err := catalog.Load(context.Background(), "sql", iceberg.Properties{
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: "foobar",
		"type":            "sql",
	})
	assert.ErrorContains(t, err, `unsupported sql dialect: "foobar"`)
}

func TestNewCatalogInvalidDialect(t *testing.T) {
	sqldb, err := sql.Open(sqliteshim.ShimName, ":memory:")
	assert.NoError(t, err)
	defer sqldb.Close()

	_, err = sqlcat.NewCatalog(context.Background(), "default", sqldb, "foobar", nil)
	assert.ErrorContains(t, err, "unsupported sql dialect")
}

func TestNewCatalogCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for _, initTables := range []string{"true", "false"} {
		t.Run("init_catalog_tables="+initTables, func(t *testing.T) {
			sqldb, err := sql.Open(sqliteshim.ShimName, ":memory:")
			require.NoError(t, err)
			defer sqldb.Close()

			_, err = sqlcat.NewCatalog(ctx, "default", sqldb, sqlcat.SQLite, iceberg.Properties{
				"init_catalog_tables": initTables,
			})
			assert.ErrorIs(t, err, context.Canceled)
		})
	}

	_, err := catalog.Load(ctx, "sql", iceberg.Properties{
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: string(sqlcat.SQLite),
		"uri":             ":memory:",
		"type":            "sql",
	})
	assert.ErrorIs(t, err, context.Canceled)
}

func randomString(n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	var b strings.Builder
	b.Grow(n)
	for range n {
		b.WriteByte(letters[rand.IntN(len(letters))])
	}

	return b.String()
}

const randomLen = 20

func databaseName() string {
	return strings.ToLower("my-iceberg-db-" + randomString(randomLen))
}

func tableName() string {
	return strings.ToLower("my-iceberg-table-" + randomString(randomLen))
}

func hiearchicalNamespaceName() string {
	prefix := "my-iceberg-ns-"
	tag1 := randomString(randomLen)
	tag2 := randomString(randomLen)

	return strings.Join([]string{prefix + tag1, prefix + tag2}, ".")
}

type SqliteCatalogTestSuite struct {
	suite.Suite

	warehouse string
}

func (s *SqliteCatalogTestSuite) randomTableIdentifier() table.Identifier {
	dbname, tablename := databaseName(), tableName()
	s.Require().NoError(os.MkdirAll(filepath.Join(s.warehouse, dbname+".db", tablename, "metadata"), 0o755))

	return table.Identifier{dbname, tablename}
}

func (s *SqliteCatalogTestSuite) randomHierarchicalIdentifier() table.Identifier {
	hierarchicalNsName, tableName := hiearchicalNamespaceName(), tableName()
	s.Require().NoError(os.MkdirAll(filepath.Join(s.warehouse, hierarchicalNsName+".db", tableName, "metadata"), 0o755))

	return strings.Split(hierarchicalNsName+"."+tableName, ".")
}

func (s *SqliteCatalogTestSuite) SetupTest() {
	var err error
	s.warehouse, err = os.MkdirTemp(os.TempDir(), "test_sql_*")
	s.Require().NoError(err)
}

// catalogUri returns the file-backed SQLite DSN the whole suite shares, with a
// busy timeout on every pooled connection; mattn and modernc both read
// _busy_timeout. Catalog write transactions take the write lock before they
// read, so a contended writer waits up to the timeout.
func (s *SqliteCatalogTestSuite) catalogUri() string {
	return s.catalogURIWithBusyTimeout(5 * time.Second)
}

// catalogURIWithBusyTimeout returns the suite's DSN with another busy timeout.
func (s *SqliteCatalogTestSuite) catalogURIWithBusyTimeout(timeout time.Duration) string {
	return "file://" + filepath.Join(s.warehouse, "sql-catalog.db") +
		"?_busy_timeout=" + strconv.FormatInt(timeout.Milliseconds(), 10)
}

func (s *SqliteCatalogTestSuite) confirmNoTables(db *sql.DB) {
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table'")
	s.Require().NoError(err)
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var table string
		s.Require().NoError(rows.Scan(&table))
		tables = append(tables, table)
	}

	s.NotContains(tables, "iceberg_tables")
	s.NotContains(tables, "iceberg_namespace_properties")
}

func (s *SqliteCatalogTestSuite) confirmTablesExist(db *sql.DB) {
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table'")
	s.Require().NoError(err)
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var table string
		s.Require().NoError(rows.Scan(&table))
		tables = append(tables, table)
	}

	s.Contains(tables, "iceberg_tables")
	s.Contains(tables, "iceberg_namespace_properties")
}

func (s *SqliteCatalogTestSuite) loadCatalogForTableCreation() *sqlcat.Catalog {
	cat, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":                 s.catalogUri(),
		sqlcat.DriverKey:      sqliteshim.ShimName,
		sqlcat.DialectKey:     string(sqlcat.SQLite),
		"type":                "sql",
		"init_catalog_tables": "true",
	})
	s.Require().NoError(err)

	return cat.(*sqlcat.Catalog)
}

func (s *SqliteCatalogTestSuite) loadCatalogWithV1Migration() *sqlcat.Catalog {
	cat, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":                   s.catalogUri(),
		sqlcat.DriverKey:        sqliteshim.ShimName,
		sqlcat.DialectKey:       string(sqlcat.SQLite),
		"type":                  "sql",
		"init_catalog_tables":   "true",
		sqlcat.SchemaVersionKey: sqlcat.SchemaVersionV1,
	})
	s.Require().NoError(err)

	return cat.(*sqlcat.Catalog)
}

func (s *SqliteCatalogTestSuite) TearDownTest() {
	s.Require().NoError(os.RemoveAll(s.warehouse))
}

func (s *SqliteCatalogTestSuite) getDB() *sql.DB {
	sqldb, err := sql.Open(sqliteshim.ShimName, s.catalogUri())
	s.Require().NoError(err)

	return sqldb
}

func (s *SqliteCatalogTestSuite) getCatalogMemory() *sqlcat.Catalog {
	cat, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":             ":memory:",
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: string(sqlcat.SQLite),
		"type":            "sql",
		"warehouse":       "file://" + s.warehouse,
	})
	s.Require().NoError(err)

	return cat.(*sqlcat.Catalog)
}

func (s *SqliteCatalogTestSuite) getCatalogSqlite() *sqlcat.Catalog {
	cat, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":             s.catalogUri(),
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: string(sqlcat.SQLite),
		"type":            "sql",
		"warehouse":       "file://" + s.warehouse,
	})
	s.Require().NoError(err)

	return cat.(*sqlcat.Catalog)
}

func (s *SqliteCatalogTestSuite) TestSqlCatalogType() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}
	for _, cat := range catalogs {
		s.Equal(catalog.SQL, cat.CatalogType())
	}
}

func (s *SqliteCatalogTestSuite) TestCreationNoTablesExist() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)

	_ = s.loadCatalogForTableCreation()

	s.confirmTablesExist(sqldb)
}

func (s *SqliteCatalogTestSuite) TestCreationOneTableExists() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)

	_, err := sqldb.Exec(`CREATE TABLE "iceberg_tables" (
		"catalog_name" VARCHAR NOT NULL,
		"table_namespace" VARCHAR NOT NULL,
		"table_name" VARCHAR NOT NULL,
		"iceberg_type" VARCHAR NOT NULL DEFAULT 'TABLE',
		"metadata_location" VARCHAR,
		"previous_metadata_location" VARCHAR,
		PRIMARY KEY ("catalog_name", "table_namespace", "table_name"))`)
	s.Require().NoError(err)

	_ = s.loadCatalogForTableCreation()

	s.confirmTablesExist(sqldb)
}

func (s *SqliteCatalogTestSuite) TestCreationAllTablesExist() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)

	_, err := sqldb.Exec(`CREATE TABLE "iceberg_tables" (
		"catalog_name" VARCHAR NOT NULL,
		"table_namespace" VARCHAR NOT NULL,
		"table_name" VARCHAR NOT NULL,
		"iceberg_type" VARCHAR,
		"metadata_location" VARCHAR,
		"previous_metadata_location" VARCHAR,
		PRIMARY KEY ("catalog_name", "table_namespace", "table_name"))`)
	s.Require().NoError(err)

	_, err = sqldb.Exec(`CREATE TABLE "iceberg_namespace_properties" (
		"catalog_name" VARCHAR NOT NULL,
		"namespace" VARCHAR NOT NULL,
		"property_key" VARCHAR NOT NULL,
		"property_value" VARCHAR,
		PRIMARY KEY ("catalog_name", "namespace", "property_key"))`)
	s.Require().NoError(err)

	_ = s.loadCatalogForTableCreation()

	s.confirmTablesExist(sqldb)
}

func (s *SqliteCatalogTestSuite) TestV0SchemaFromIcebergIsMigrated() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)

	_, err := sqldb.Exec(`CREATE TABLE "iceberg_tables" (
		"catalog_name" VARCHAR NOT NULL,
		"table_namespace" VARCHAR NOT NULL,
		"table_name" VARCHAR NOT NULL,
		"metadata_location" VARCHAR,
		"previous_metadata_location" VARCHAR,
		PRIMARY KEY ("catalog_name", "table_namespace", "table_name"))`)
	s.Require().NoError(err)
	_, err = sqldb.Exec(`CREATE TABLE "iceberg_namespace_properties" (
		"catalog_name" VARCHAR NOT NULL,
		"namespace" VARCHAR NOT NULL,
		"property_key" VARCHAR NOT NULL,
		"property_value" VARCHAR,
		PRIMARY KEY ("catalog_name", "namespace", "property_key"))`)
	s.Require().NoError(err)

	const (
		catName = "default"
		nsName  = "test_v0_ns"
		tblName = "test_v0_tbl"
		metaLoc = "file:///does/not/matter/00000-v0.metadata.json"
	)
	_, err = sqldb.Exec(
		`INSERT INTO "iceberg_namespace_properties" `+
			`("catalog_name", "namespace", "property_key", "property_value") VALUES (?, ?, ?, ?)`,
		catName, nsName, "exists", "true")
	s.Require().NoError(err)
	_, err = sqldb.Exec(
		`INSERT INTO "iceberg_tables" `+
			`("catalog_name", "table_namespace", "table_name", "metadata_location") VALUES (?, ?, ?, ?)`,
		catName, nsName, tblName, metaLoc)
	s.Require().NoError(err)

	_ = s.loadCatalogWithV1Migration()

	columnPresent := func() bool {
		var present int
		qErr := sqldb.QueryRow(
			`SELECT 1 FROM pragma_table_info('iceberg_tables') WHERE name = 'iceberg_type'`,
		).Scan(&present)
		s.Require().NoError(qErr, "migration must add iceberg_type column")

		return present == 1
	}
	s.True(columnPresent(), "migration must add iceberg_type column")

	rowType := func() sql.NullString {
		var got sql.NullString
		qErr := sqldb.QueryRow(
			`SELECT iceberg_type FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?`,
			catName, nsName, tblName,
		).Scan(&got)
		s.Require().NoError(qErr)

		return got
	}
	s.False(rowType().Valid, "pre-V0 row should keep iceberg_type IS NULL after migration")

	// Re-opening with the same V1 opt-in must be idempotent: the column stays
	// present and the legacy row's iceberg_type is left NULL (not re-added or stamped).
	_ = s.loadCatalogWithV1Migration()
	s.True(columnPresent(), "column must remain present after a second open")
	s.False(rowType().Valid, "legacy row must remain NULL after a second open")
}

func (s *SqliteCatalogTestSuite) TestV0SchemaNotMigratedWithoutOptIn() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)

	_, err := sqldb.Exec(`CREATE TABLE "iceberg_tables" (
		"catalog_name" VARCHAR NOT NULL,
		"table_namespace" VARCHAR NOT NULL,
		"table_name" VARCHAR NOT NULL,
		"metadata_location" VARCHAR,
		"previous_metadata_location" VARCHAR,
		PRIMARY KEY ("catalog_name", "table_namespace", "table_name"))`)
	s.Require().NoError(err)
	_, err = sqldb.Exec(`CREATE TABLE "iceberg_namespace_properties" (
		"catalog_name" VARCHAR NOT NULL,
		"namespace" VARCHAR NOT NULL,
		"property_key" VARCHAR NOT NULL,
		"property_value" VARCHAR,
		PRIMARY KEY ("catalog_name", "namespace", "property_key"))`)
	s.Require().NoError(err)

	// Without jdbc.schema-version=V1, opening a legacy V0 catalog must NOT issue
	// the one-way ALTER; the column stays absent.
	_ = s.loadCatalogForTableCreation()

	var present int
	err = sqldb.QueryRow(
		`SELECT 1 FROM pragma_table_info('iceberg_tables') WHERE name = 'iceberg_type'`,
	).Scan(&present)
	s.ErrorIs(err, sql.ErrNoRows, "iceberg_type column must not be added without the V1 opt-in")
}

func (s *SqliteCatalogTestSuite) TestV0SchemaListAndDropAcceptNullIcebergType() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)

	_, err := sqldb.Exec(`CREATE TABLE "iceberg_tables" (
		"catalog_name" VARCHAR NOT NULL,
		"table_namespace" VARCHAR NOT NULL,
		"table_name" VARCHAR NOT NULL,
		"metadata_location" VARCHAR,
		"previous_metadata_location" VARCHAR,
		PRIMARY KEY ("catalog_name", "table_namespace", "table_name"))`)
	s.Require().NoError(err)
	_, err = sqldb.Exec(`CREATE TABLE "iceberg_namespace_properties" (
		"catalog_name" VARCHAR NOT NULL,
		"namespace" VARCHAR NOT NULL,
		"property_key" VARCHAR NOT NULL,
		"property_value" VARCHAR,
		PRIMARY KEY ("catalog_name", "namespace", "property_key"))`)
	s.Require().NoError(err)

	const (
		catName = "default"
		nsName  = "legacy_ns"
		tblName = "legacy_tbl"
		metaLoc = "file:///legacy/00000-v0.metadata.json"
	)
	_, err = sqldb.Exec(
		`INSERT INTO "iceberg_namespace_properties" `+
			`("catalog_name", "namespace", "property_key", "property_value") VALUES (?, ?, ?, ?)`,
		catName, nsName, "exists", "true")
	s.Require().NoError(err)
	_, err = sqldb.Exec(
		`INSERT INTO "iceberg_tables" `+
			`("catalog_name", "table_namespace", "table_name", "metadata_location") VALUES (?, ?, ?, ?)`,
		catName, nsName, tblName, metaLoc)
	s.Require().NoError(err)

	// Migrate to V1: this adds the iceberg_type column and leaves the legacy row
	// with iceberg_type IS NULL, which the read path must still tolerate.
	cat := s.loadCatalogWithV1Migration()
	ctx := context.Background()

	var listed []table.Identifier
	for ident, err := range cat.ListTables(ctx, table.Identifier{nsName}) {
		s.Require().NoError(err)
		listed = append(listed, ident)
	}
	s.Require().Len(listed, 1, "ListTables must return rows with iceberg_type IS NULL")
	s.Equal(tblName, listed[0][len(listed[0])-1])

	s.Require().NoError(cat.DropTable(ctx, table.Identifier{nsName, tblName}))

	var remaining int
	err = sqldb.QueryRow(
		`SELECT COUNT(*) FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?`,
		catName, nsName, tblName,
	).Scan(&remaining)
	s.Require().NoError(err)
	s.Equal(0, remaining, "DropTable must delete rows with iceberg_type IS NULL")
}

func (s *SqliteCatalogTestSuite) createLegacyV0Catalog(sqldb *sql.DB) {
	_, err := sqldb.Exec(`CREATE TABLE "iceberg_tables" (
		"catalog_name" VARCHAR NOT NULL,
		"table_namespace" VARCHAR NOT NULL,
		"table_name" VARCHAR NOT NULL,
		"metadata_location" VARCHAR,
		"previous_metadata_location" VARCHAR,
		PRIMARY KEY ("catalog_name", "table_namespace", "table_name"))`)
	s.Require().NoError(err)
	_, err = sqldb.Exec(`CREATE TABLE "iceberg_namespace_properties" (
		"catalog_name" VARCHAR NOT NULL,
		"namespace" VARCHAR NOT NULL,
		"property_key" VARCHAR NOT NULL,
		"property_value" VARCHAR,
		PRIMARY KEY ("catalog_name", "namespace", "property_key"))`)
	s.Require().NoError(err)
}

func (s *SqliteCatalogTestSuite) loadCatalogV0NoOptIn() *sqlcat.Catalog {
	cat, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":                 s.catalogUri(),
		sqlcat.DriverKey:      sqliteshim.ShimName,
		sqlcat.DialectKey:     string(sqlcat.SQLite),
		"type":                "sql",
		"warehouse":           "file://" + s.warehouse,
		"init_catalog_tables": "false",
	})
	s.Require().NoError(err)

	return cat.(*sqlcat.Catalog)
}

func (s *SqliteCatalogTestSuite) loadCatalogV0NoInitWithV1Optin() *sqlcat.Catalog {
	cat, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":                   s.catalogUri(),
		sqlcat.DriverKey:        sqliteshim.ShimName,
		sqlcat.DialectKey:       string(sqlcat.SQLite),
		"type":                  "sql",
		"warehouse":             "file://" + s.warehouse,
		"init_catalog_tables":   "false",
		sqlcat.SchemaVersionKey: sqlcat.SchemaVersionV1,
	})
	s.Require().NoError(err)

	return cat.(*sqlcat.Catalog)
}

func (s *SqliteCatalogTestSuite) icebergTypeColumnAbsent(sqldb *sql.DB) {
	var present int
	err := sqldb.QueryRow(
		`SELECT 1 FROM pragma_table_info('iceberg_tables') WHERE name = 'iceberg_type'`,
	).Scan(&present)
	s.ErrorIs(err, sql.ErrNoRows, "iceberg_type column must remain absent on a V0 catalog")
}

func (s *SqliteCatalogTestSuite) TestV0SchemaFullLifecycleWithoutOptIn() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)
	s.createLegacyV0Catalog(sqldb)

	cat := s.loadCatalogV0NoOptIn()
	ctx := context.Background()

	s.icebergTypeColumnAbsent(sqldb)

	tblID := s.randomTableIdentifier()
	ns := catalog.NamespaceFromIdent(tblID)
	s.Require().NoError(cat.CreateNamespace(ctx, ns, nil))

	created, err := cat.CreateTable(ctx, tblID, tableSchemaNested)
	s.Require().NoError(err, "CreateTable must work on a column-less V0 schema")
	s.Equal(tblID, created.Identifier())

	loaded, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err, "LoadTable must work on a column-less V0 schema")
	s.Equal(tblID, loaded.Identifier())

	var listed []table.Identifier
	for ident, iterErr := range cat.ListTables(ctx, ns) {
		s.Require().NoError(iterErr)
		listed = append(listed, ident)
	}
	s.Require().Len(listed, 1, "ListTables must work on a column-less V0 schema")
	s.Equal(tblID, listed[0])

	tx := loaded.NewTransaction()
	s.Require().NoError(tx.SetProperties(iceberg.Properties{"v0.commit.test": "ok"}))
	_, err = tx.Commit(ctx)
	s.Require().NoError(err, "CommitTable must work on a column-less V0 schema")

	toID := s.randomTableIdentifier()
	toNs := catalog.NamespaceFromIdent(toID)
	s.Require().NoError(cat.CreateNamespace(ctx, toNs, nil))

	renamed, err := cat.RenameTable(ctx, tblID, toID)
	s.Require().NoError(err, "RenameTable must work on a column-less V0 schema")
	s.Equal(toID, renamed.Identifier())

	s.Require().NoError(cat.DropTable(ctx, toID), "DropTable must work on a column-less V0 schema")
	_, err = cat.LoadTable(ctx, toID)
	s.ErrorIs(err, catalog.ErrNoSuchTable)

	s.icebergTypeColumnAbsent(sqldb)
}

func (s *SqliteCatalogTestSuite) TestV0SchemaViewOperationsUnsupported() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)
	s.createLegacyV0Catalog(sqldb)

	cat := s.loadCatalogV0NoOptIn()
	ctx := context.Background()

	nsName := databaseName()
	s.Require().NoError(cat.CreateNamespace(ctx, []string{nsName}, nil))

	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	viewID := []string{nsName, tableName()}

	err := createTestView(ctx, cat, viewID, schema, view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil)
	s.ErrorContains(err, "V0", "CreateView must be rejected on a V0 catalog")

	_, err = cat.LoadView(ctx, viewID)
	s.ErrorContains(err, "V0", "LoadView must be rejected on a V0 catalog")

	err = cat.DropView(ctx, viewID)
	s.ErrorContains(err, "V0", "DropView must be rejected on a V0 catalog")

	exists, err := cat.CheckViewExists(ctx, viewID)
	s.Require().NoError(err, "CheckViewExists must not error on a V0 catalog")
	s.False(exists, "a V0 catalog can hold no views")

	var listed []table.Identifier
	for ident, listErr := range cat.ListViews(ctx, []string{nsName}) {
		s.Require().NoError(listErr, "ListViews must return empty (not error) on a V0 catalog")
		listed = append(listed, ident)
	}
	s.Empty(listed, "a V0 catalog must list no views")

	s.icebergTypeColumnAbsent(sqldb)
}

func (s *SqliteCatalogTestSuite) TestV0InitDisabledDetectsV0AndMigratesWithOptIn() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)
	s.createLegacyV0Catalog(sqldb)

	_ = s.loadCatalogV0NoOptIn()
	s.icebergTypeColumnAbsent(sqldb)

	_ = s.loadCatalogV0NoInitWithV1Optin()

	var present int
	err := sqldb.QueryRow(
		`SELECT 1 FROM pragma_table_info('iceberg_tables') WHERE name = 'iceberg_type'`,
	).Scan(&present)
	s.Require().NoError(err, "jdbc.schema-version=V1 must migrate even when init_catalog_tables=false")
	s.Equal(1, present)
}

func (s *SqliteCatalogTestSuite) TestGenuineV0RowSurvivesMigrationForCommitAndRename() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)
	s.createLegacyV0Catalog(sqldb)
	ctx := context.Background()

	tblID := s.randomTableIdentifier()
	ns := catalog.NamespaceFromIdent(tblID)

	{
		v0 := s.loadCatalogV0NoOptIn()
		s.Require().NoError(v0.CreateNamespace(ctx, ns, nil))
		_, err := v0.CreateTable(ctx, tblID, tableSchemaNested)
		s.Require().NoError(err, "CreateTable must work on a column-less V0 schema")
	}
	s.icebergTypeColumnAbsent(sqldb)

	nsStr := strings.Join(ns, ".")
	rowType := func() sql.NullString {
		var got sql.NullString
		qErr := sqldb.QueryRow(
			`SELECT iceberg_type FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?`,
			"default", nsStr, catalog.ObjectNameFromIdent(tblID),
		).Scan(&got)
		s.Require().NoError(qErr)

		return got
	}

	cat := s.loadCatalogWithV1Migration()
	s.False(rowType().Valid, "the migrated legacy row must keep iceberg_type IS NULL")

	loaded, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err, "LoadTable must accept the post-migration NULL row")

	tx := loaded.NewTransaction()
	s.Require().NoError(tx.SetProperties(iceberg.Properties{"v0.migrated.commit": "ok"}))
	_, err = tx.Commit(ctx)
	s.Require().NoError(err, "CommitTable must accept the post-migration NULL row")

	healed := rowType()
	s.True(healed.Valid, "commit must heal the migrated NULL row to TABLE")
	s.Equal(sqlcat.TableType, healed.String)

	_, err = sqldb.Exec(
		`UPDATE iceberg_tables SET iceberg_type = NULL `+
			`WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?`,
		"default", nsStr, catalog.ObjectNameFromIdent(tblID),
	)
	s.Require().NoError(err)

	toID := s.randomTableIdentifier()
	toNs := catalog.NamespaceFromIdent(toID)
	s.Require().NoError(cat.CreateNamespace(ctx, toNs, nil))

	renamed, err := cat.RenameTable(ctx, tblID, toID)
	s.Require().NoError(err, "RenameTable must accept the post-migration NULL row")
	s.Equal(toID, renamed.Identifier())
}

func (s *SqliteCatalogTestSuite) TestV1TableOpsIgnoreViewRows() {
	sqldb := s.getDB()
	cat := s.getCatalogSqlite()
	ctx := context.Background()

	nsName := databaseName()
	s.Require().NoError(cat.CreateNamespace(ctx, []string{nsName}, nil))

	viewName := tableName()
	_, err := sqldb.Exec(
		`INSERT INTO iceberg_tables `+
			`(catalog_name, table_namespace, table_name, iceberg_type, metadata_location) `+
			`VALUES (?, ?, ?, ?, ?)`,
		cat.Name(), nsName, viewName, sqlcat.ViewType, "file:///view/metadata.json",
	)
	s.Require().NoError(err)

	viewID := table.Identifier{nsName, viewName}

	_, err = cat.LoadTable(ctx, viewID)
	s.ErrorIs(err, catalog.ErrNoSuchTable, "LoadTable must not return a VIEW row")

	err = cat.DropTable(ctx, viewID)
	s.ErrorIs(err, catalog.ErrNoSuchTable, "DropTable must not delete a VIEW row")

	toID := table.Identifier{nsName, tableName()}
	_, err = cat.RenameTable(ctx, viewID, toID)
	s.ErrorIs(err, catalog.ErrNoSuchTable, "RenameTable must not rename a VIEW row")

	var cnt int
	s.Require().NoError(sqldb.QueryRow(
		`SELECT COUNT(*) FROM iceberg_tables `+
			`WHERE catalog_name = ? AND table_namespace = ? AND table_name = ? AND iceberg_type = ?`,
		cat.Name(), nsName, viewName, sqlcat.ViewType,
	).Scan(&cnt))
	s.Equal(1, cnt, "table operations must leave the VIEW row intact")

	for ident, listErr := range cat.ListTables(ctx, []string{nsName}) {
		s.Require().NoError(listErr)
		s.NotEqual(viewName, ident[len(ident)-1], "ListTables must exclude VIEW rows")
	}
}

func (s *SqliteCatalogTestSuite) TestCatalogNameMatchesLoaderArg() {
	ctx := context.Background()

	sharedURI := s.catalogUri()
	props := iceberg.Properties{
		"uri":             sharedURI,
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: string(sqlcat.SQLite),
		"type":            "sql",
		"warehouse":       "file://" + s.warehouse,
	}

	const catalogName = "test_catalog"
	cat, err := catalog.Load(ctx, catalogName, props)
	s.Require().NoError(err)
	sqlCat, ok := cat.(*sqlcat.Catalog)
	s.Require().True(ok, "expected *sqlcat.Catalog")
	s.Equal(catalogName, sqlCat.Name(), "SQL catalog must surface the name passed to catalog.Load")

	ns := table.Identifier{"test"}
	s.Require().NoError(sqlCat.CreateNamespace(ctx, ns, iceberg.Properties{"created_by": "iceberg-go"}))

	got, err := sqlCat.ListNamespaces(ctx, table.Identifier{})
	s.Require().NoError(err)
	s.Len(got, 1, "the loader-named catalog should see exactly the namespace it just created")
	s.Contains(got, ns, "iceberg-go must list a namespace it just created under its own catalog name")

	otherCat, err := catalog.Load(ctx, "sql", props)
	s.Require().NoError(err)
	otherSQLCat, ok := otherCat.(*sqlcat.Catalog)
	s.Require().True(ok, "expected *sqlcat.Catalog")
	s.Equal("sql", otherSQLCat.Name())

	otherNS, err := otherSQLCat.ListNamespaces(ctx, table.Identifier{})
	s.Require().NoError(err)
	s.NotContains(otherNS, ns,
		"a catalog loaded under a different name must not see namespaces written under another catalog_name")
}

func (s *SqliteCatalogTestSuite) TestDropSQLTablesIdempotency() {
	sqldb := s.getDB()
	s.confirmNoTables(sqldb)

	cat := s.loadCatalogForTableCreation()
	s.confirmTablesExist(sqldb)

	s.NoError(cat.DropSQLTables(context.Background()))
	s.confirmNoTables(sqldb)
	s.NoError(cat.DropSQLTables(context.Background()))
}

func (s *SqliteCatalogTestSuite) TestCreateTablesIdempotency() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}

	ctx := context.Background()
	for _, cat := range catalogs {
		s.NoError(cat.CreateSQLTables(ctx))
		s.NoError(cat.CreateSQLTables(ctx))
	}
}

func (s *SqliteCatalogTestSuite) TestCreateTableNonExistingNamespace() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}

	ctx := context.Background()
	for _, cat := range catalogs {
		_, err := cat.CreateTable(ctx, table.Identifier{"default", "non_existing_namespace"}, tableSchemaNested)
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
	}
}

func (s *SqliteCatalogTestSuite) TestCreateTableDefaultSortOrder() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))
		tbl, err := tt.cat.CreateTable(context.Background(), tt.tblID, tableSchemaNested)
		s.Require().NoError(err)

		s.FileExists(strings.TrimPrefix(tbl.MetadataLocation(), "file://"))

		s.Equal(0, tbl.SortOrder().OrderID())
		s.NoError(tt.cat.DropTable(context.Background(), tt.tblID))
	}
}

func (s *SqliteCatalogTestSuite) TestMetricsReporterWiring() {
	ctx := context.Background()

	newCatMemory := func(extra iceberg.Properties) *sqlcat.Catalog {
		props := iceberg.Properties{
			"uri":             ":memory:",
			sqlcat.DriverKey:  sqliteshim.ShimName,
			sqlcat.DialectKey: string(sqlcat.SQLite),
			"type":            "sql",
			"warehouse":       "file://" + s.warehouse,
		}
		maps.Copy(props, extra)
		cat, err := catalog.Load(ctx, "default", props)
		s.Require().NoError(err)

		return cat.(*sqlcat.Catalog)
	}

	createTable := func(cat *sqlcat.Catalog) (*table.Table, table.Identifier) {
		tblID := s.randomTableIdentifier()
		s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))
		tbl, err := cat.CreateTable(ctx, tblID, tableSchemaNested)
		s.Require().NoError(err)

		return tbl, tblID
	}

	s.Run("configured reporter reaches created and loaded table", func() {
		cat := newCatMemory(iceberg.Properties{metrics.ReporterImplKey: "logging"})
		created, tblID := createTable(cat)
		s.IsType(&metrics.LoggingReporter{}, created.MetricsReporter())

		loaded, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		s.IsType(&metrics.LoggingReporter{}, loaded.MetricsReporter())

		// Scans inherit the table's reporter.
		s.IsType(&metrics.LoggingReporter{}, loaded.Scan().Reporter())
	})

	s.Run("default is the no-op reporter", func() {
		cat := newCatMemory(nil)
		created, _ := createTable(cat)
		s.IsType(metrics.NopReporter{}, created.MetricsReporter())
	})

	s.Run("unknown reporter name fails table load", func() {
		// Fully self-contained: provision a dedicated on-disk DB, create a
		// table with a well-configured catalog, then reopen the same DB with a
		// bad reporter name so the failure is isolated to LoadTable rather than
		// leaning on shared suite fixtures.
		dir, err := os.MkdirTemp(os.TempDir(), "test_sql_reporter_*")
		s.Require().NoError(err)
		s.T().Cleanup(func() { s.Require().NoError(os.RemoveAll(dir)) })

		uri := "file://" + filepath.Join(dir, "sql-catalog.db")
		warehouse := "file://" + dir
		baseProps := iceberg.Properties{
			"uri":             uri,
			sqlcat.DriverKey:  sqliteshim.ShimName,
			sqlcat.DialectKey: string(sqlcat.SQLite),
			"type":            "sql",
			"warehouse":       warehouse,
		}

		goodProps := maps.Clone(baseProps)
		goodProps["init_catalog_tables"] = "true"
		good, err := catalog.Load(ctx, "default", goodProps)
		s.Require().NoError(err)

		tblID := s.randomTableIdentifier()
		s.Require().NoError(good.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))
		_, err = good.CreateTable(ctx, tblID, tableSchemaNested)
		s.Require().NoError(err)

		badProps := maps.Clone(baseProps)
		badProps[metrics.ReporterImplKey] = "does-not-exist"
		bad, err := catalog.Load(ctx, "default", badProps)
		s.Require().NoError(err)

		_, err = bad.LoadTable(ctx, tblID)
		s.Require().Error(err)
	})

	s.Run("invalid reporter fails CreateTable before inserting the row", func() {
		cat := newCatMemory(iceberg.Properties{metrics.ReporterImplKey: "does-not-exist"})
		tblID := s.randomTableIdentifier()
		s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))

		_, err := cat.CreateTable(ctx, tblID, tableSchemaNested)
		s.Require().Error(err)

		// The row must not have been inserted, so the failure is a clean no-op
		// and the caller can retry rather than hit ErrTableAlreadyExists.
		exists, err := cat.CheckTableExists(ctx, tblID)
		s.Require().NoError(err)
		s.False(exists)
	})
}

func (s *SqliteCatalogTestSuite) TestCreateV1Table() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))
		tbl, err := tt.cat.CreateTable(context.Background(), tt.tblID, tableSchemaNested,
			catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: "1"}))
		s.Require().NoError(err)

		s.FileExists(strings.TrimPrefix(tbl.MetadataLocation(), "file://"))
		s.Equal(0, tbl.SortOrder().OrderID())
		s.Equal(1, tbl.Metadata().FormatVersion())
		s.True(tbl.Spec().Equals(*iceberg.UnpartitionedSpec))
		s.NoError(tt.cat.DropTable(context.Background(), tt.tblID))
	}
}

func (s *SqliteCatalogTestSuite) TestCreateTableCustomSortOrder() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))

		order, err := table.NewSortOrder(1, []table.SortField{
			{SourceIDs: []int{2}, Transform: iceberg.IdentityTransform{}, NullOrder: table.NullsFirst, Direction: table.SortASC},
		})
		s.Require().NoError(err)
		tbl, err := tt.cat.CreateTable(context.Background(), tt.tblID, tableSchemaNested,
			catalog.WithSortOrder(order))
		s.Require().NoError(err)

		s.FileExists(strings.TrimPrefix(tbl.MetadataLocation(), "file://"))
		s.Equal(1, tbl.SortOrder().OrderID())
		s.Equal(tbl.SortOrder().Len(), 1)

		for _, f := range tbl.SortOrder().Fields() {
			s.Equal(table.SortASC, f.Direction)
			s.Equal(table.NullsFirst, f.NullOrder)
			s.Equal("identity", f.Transform.String())

			break
		}

		s.NoError(tt.cat.DropTable(context.Background(), tt.tblID))
	}
}

func (s *SqliteCatalogTestSuite) TestCreateDuplicatedTable() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))
		_, err := tt.cat.CreateTable(context.Background(), tt.tblID, tableSchemaNested,
			catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: "1"}))
		s.Require().NoError(err)

		_, err = tt.cat.CreateTable(context.Background(), tt.tblID, tableSchemaNested)
		s.ErrorIs(err, catalog.ErrTableAlreadyExists)
	}
}

func (s *SqliteCatalogTestSuite) TestCreateTableWithGivenLocation() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		tblName := catalog.ObjectNameFromIdent(tt.tblID)

		location := fmt.Sprintf("file://%s/%s.db/%s-given",
			s.warehouse, tt.cat.Name(), tblName)

		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))
		tbl, err := tt.cat.CreateTable(context.Background(), tt.tblID, tableSchemaNested,
			catalog.WithLocation(location+"/"))
		s.Require().NoError(err)

		s.Equal(tt.tblID, tbl.Identifier())
		s.True(strings.HasPrefix(tbl.MetadataLocation(), "file://"+s.warehouse))
		s.FileExists(strings.TrimPrefix(tbl.MetadataLocation(), "file://"))
		s.Equal(location, tbl.Location())
		s.NoError(tt.cat.DropTable(context.Background(), tt.tblID))
	}
}

func (s *SqliteCatalogTestSuite) TestCreateTableWithoutNamespace() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}
	tblName := table.Identifier{tableName()}

	for _, cat := range catalogs {
		_, err := cat.CreateTable(context.Background(), tblName, tableSchemaNested)
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
	}
}

func (s *SqliteCatalogTestSuite) TestTableOperationsRejectEmptyIdentifiers() {
	ctx := context.Background()
	valid := table.Identifier{"db", "table"}

	for _, cat := range []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()} {
		for _, ident := range []table.Identifier{nil, {}, {"table"}} {
			_, err := cat.CreateTable(ctx, ident, tableSchemaNested)
			s.ErrorIs(err, catalog.ErrNoSuchNamespace)

			_, _, err = cat.CommitTable(ctx, ident, nil, nil)
			s.ErrorIs(err, catalog.ErrNoSuchTable)
			_, err = cat.LoadTable(ctx, ident)
			s.ErrorIs(err, catalog.ErrNoSuchTable)
			s.ErrorIs(cat.DropTable(ctx, ident), catalog.ErrNoSuchTable)
			s.ErrorIs(cat.PurgeTable(ctx, ident), catalog.ErrNoSuchTable)
			_, err = cat.RenameTable(ctx, ident, valid)
			s.ErrorIs(err, catalog.ErrNoSuchTable)
			_, err = cat.RenameTable(ctx, valid, ident)
			s.ErrorIs(err, catalog.ErrNoSuchTable)
			_, err = cat.CheckTableExists(ctx, ident)
			s.ErrorIs(err, catalog.ErrNoSuchTable)
		}
	}
}

func (s *SqliteCatalogTestSuite) TestListTables() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}
	tbl1, tbl2 := s.randomTableIdentifier(), s.randomHierarchicalIdentifier()

	for _, cat := range catalogs {
		ctx := context.Background()
		ns1, ns2 := catalog.NamespaceFromIdent(tbl1), catalog.NamespaceFromIdent(tbl2)
		s.Require().NoError(cat.CreateNamespace(ctx, ns1, nil))
		s.Require().NoError(cat.CreateNamespace(ctx, ns2, nil))

		_, err := cat.CreateTable(ctx, tbl1, tableSchemaNested)
		s.Require().NoError(err)
		_, err = cat.CreateTable(ctx, tbl2, tableSchemaNested)
		s.Require().NoError(err)

		var lastErr error
		tables := make([]table.Identifier, 0)
		iter := cat.ListTables(ctx, ns1)
		for tbl, err := range iter {
			tables = append(tables, tbl)
			if err != nil {
				lastErr = err
			}
		}

		s.Require().NoError(lastErr)
		s.Len(tables, 1)
		s.Equal(tbl1, tables[0])

		tables2 := make([]table.Identifier, 0)
		iter = cat.ListTables(ctx, ns2)
		for tbl, err := range iter {
			tables2 = append(tables2, tbl)
			if err != nil {
				lastErr = err
			}
		}
		s.Require().NoError(lastErr)
		s.Len(tables2, 1)
		s.Equal(tbl2, tables2[0])

		table3 := make([]table.Identifier, 0)
		iter = cat.ListTables(ctx, table.Identifier{"does_not_exist"})
		for tbl, err := range iter {
			table3 = append(table3, tbl)
			if err != nil {
				lastErr = err
			}
		}
		s.ErrorIs(lastErr, catalog.ErrNoSuchNamespace)
	}
}

func (s *SqliteCatalogTestSuite) TestListTablesMissingNamespace() {
	tests := []struct {
		cat       *sqlcat.Catalog
		namespace table.Identifier
	}{
		{s.getCatalogMemory(), table.Identifier{databaseName()}},
		{s.getCatalogSqlite(), strings.Split(hiearchicalNamespaceName(), ".")},
	}

	ctx := context.Background()
	for _, tt := range tests {
		_, err := tt.cat.ListNamespaces(ctx, tt.namespace)
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
	}
}

func (s *SqliteCatalogTestSuite) TestListNamespaces() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}
	tbl1, tbl2 := s.randomTableIdentifier(), s.randomHierarchicalIdentifier()

	for _, cat := range catalogs {
		ctx := context.Background()
		ns1, ns2 := catalog.NamespaceFromIdent(tbl1), catalog.NamespaceFromIdent(tbl2)
		s.Require().NoError(cat.CreateNamespace(ctx, ns1, nil))
		s.Require().NoError(cat.CreateNamespace(ctx, ns2, nil))

		// The root lists first levels only, so ns2 appears as its first level.
		nslist, err := cat.ListNamespaces(ctx, nil)
		s.Require().NoError(err)
		s.ElementsMatch([]table.Identifier{ns1, ns2[:1]}, nslist)

		ns, err := cat.ListNamespaces(ctx, ns1)
		s.Require().NoError(err)
		s.Empty(ns)

		ns, err = cat.ListNamespaces(ctx, ns2)
		s.Require().NoError(err)
		s.Empty(ns)

		_, err = cat.ListNamespaces(ctx, table.Identifier{"does_not_exist"})
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)

		// A parent created only through its child is listed, and exists for
		// every read, so the hierarchy can be walked from the root.
		implied := table.Identifier{databaseName()}
		impliedChild := append(slices.Clone(implied), "child")
		s.Require().NoError(cat.CreateNamespace(ctx, impliedChild, nil))

		nslist, err = cat.ListNamespaces(ctx, nil)
		s.Require().NoError(err)
		s.Contains(nslist, implied)
		ns, err = cat.ListNamespaces(ctx, implied)
		s.Require().NoError(err)
		s.Equal([]table.Identifier{impliedChild}, ns)
		ns, err = cat.ListNamespaces(ctx, impliedChild)
		s.Require().NoError(err)
		s.Empty(ns)

		exists, err := cat.CheckNamespaceExists(ctx, implied)
		s.Require().NoError(err)
		s.True(exists)
		exists, err = cat.CheckNamespaceExists(ctx, nil)
		s.Require().NoError(err)
		s.False(exists)
		props, err := cat.LoadNamespaceProperties(ctx, implied)
		s.Require().NoError(err)
		s.Empty(props)
		for _, err := range cat.ListTables(ctx, implied) {
			s.Require().NoError(err)
		}
		for _, err := range cat.ListViews(ctx, implied) {
			s.Require().NoError(err)
		}
		s.ErrorIs(cat.DropNamespace(ctx, implied), catalog.ErrNamespaceNotEmpty)

		// Creating the parent itself still succeeds.
		s.Require().NoError(cat.CreateNamespace(ctx, implied, nil))
		s.ErrorIs(cat.CreateNamespace(ctx, implied, nil), catalog.ErrNamespaceAlreadyExists)
	}
}

func (s *SqliteCatalogTestSuite) TestCreateInNamespaceWithOnlyChildren() {
	for _, cat := range []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()} {
		ctx := context.Background()
		schema := iceberg.NewSchema(1, iceberg.NestedField{
			ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
		})

		// Each operation gets its own namespace that has only a child and no
		// row of its own, so one operation's table row cannot satisfy another
		// operation's existence check.
		childrenOnly := func() table.Identifier {
			ns := table.Identifier{databaseName()}
			s.Require().NoError(cat.CreateNamespace(ctx, append(slices.Clone(ns), "child"), nil))

			exists, err := cat.CheckNamespaceExists(ctx, ns)
			s.Require().NoError(err)
			s.Require().True(exists)

			return ns
		}

		// CheckNamespaceExists is true, so tables and views can be created
		// there, and a table can be renamed into it.
		createNS := childrenOnly()
		_, err := cat.CreateTable(ctx, append(slices.Clone(createNS), tableName()), tableSchemaNested)
		s.Require().NoError(err)

		renameNS := childrenOnly()
		other := table.Identifier{databaseName()}
		s.Require().NoError(cat.CreateNamespace(ctx, other, nil))
		moved := append(slices.Clone(renameNS), tableName())
		_, err = cat.CreateTable(ctx, append(slices.Clone(other), tableName()), tableSchemaNested)
		s.Require().NoError(err)
		for id, err := range cat.ListTables(ctx, other) {
			s.Require().NoError(err)
			_, err = cat.RenameTable(ctx, id, moved)
			s.Require().NoError(err)
		}

		viewNS := childrenOnly()
		createdView := append(slices.Clone(viewNS), tableName())
		s.Require().NoError(createTestView(ctx, cat, createdView, schema,
			view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil))

		renameViewNS := childrenOnly()
		movedView := append(slices.Clone(renameViewNS), tableName())
		_, err = cat.RenameView(ctx, createdView, movedView)
		s.Require().NoError(err)

		commitNS := childrenOnly()
		_, _, err = cat.CommitTable(ctx, append(slices.Clone(commitNS), tableName()),
			[]table.Requirement{table.AssertCreate()}, []table.Update{
				table.NewSetLocationUpdate("file:///tmp/warehouse/" + strings.Join(commitNS, "/")),
			})
		s.Require().NoError(err)

		// A namespace with neither a row nor children still does not exist.
		missing := table.Identifier{databaseName()}
		_, err = cat.CreateTable(ctx, append(slices.Clone(missing), tableName()), tableSchemaNested)
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
		_, err = cat.RenameTable(ctx, moved, append(slices.Clone(missing), tableName()))
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
		s.ErrorIs(createTestView(ctx, cat, append(slices.Clone(missing), tableName()), schema,
			view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil), catalog.ErrNoSuchNamespace)
		_, err = cat.RenameView(ctx, movedView, append(slices.Clone(missing), tableName()))
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
		_, _, err = cat.CommitTable(ctx, append(slices.Clone(missing), tableName()),
			[]table.Requirement{table.AssertCreate()}, []table.Update{
				table.NewSetLocationUpdate("file:///tmp/warehouse/" + strings.Join(missing, "/")),
			})
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
	}
}

func (s *SqliteCatalogTestSuite) TestDropNamespaceWithChildOnlyInTableRow() {
	cat := s.getCatalogSqlite()
	ctx := context.Background()
	parent := table.Identifier{databaseName()}
	child := append(slices.Clone(parent), "child")
	s.Require().NoError(cat.CreateNamespace(ctx, parent, nil))
	s.Require().NoError(cat.CreateNamespace(ctx, child, nil))
	_, err := cat.CreateTable(ctx, append(slices.Clone(child), tableName()), tableSchemaNested)
	s.Require().NoError(err)

	// Leave the child only in iceberg_tables, as catalogs without
	// namespace property rows do.
	sqldb := s.getDB()
	defer sqldb.Close()
	_, err = sqldb.Exec(`DELETE FROM iceberg_namespace_properties WHERE catalog_name = ? AND namespace = ?`,
		cat.Name(), strings.Join(child, "."))
	s.Require().NoError(err)

	children, err := cat.ListNamespaces(ctx, parent)
	s.Require().NoError(err)
	s.Equal([]table.Identifier{child}, children)
	s.ErrorIs(cat.DropNamespace(ctx, parent), catalog.ErrNamespaceNotEmpty)
}

func (s *SqliteCatalogTestSuite) TestDropNamespaceWithDottedChild() {
	for _, cat := range []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()} {
		ctx := context.Background()
		parent := table.Identifier{databaseName()}
		// The dotted level forces the JSON-encoded storage key.
		child := append(slices.Clone(parent), "x.y")
		s.Require().NoError(cat.CreateNamespace(ctx, parent, nil))
		s.Require().NoError(cat.CreateNamespace(ctx, child, nil))

		children, err := cat.ListNamespaces(ctx, parent)
		s.Require().NoError(err)
		s.Equal([]table.Identifier{child}, children)
		s.ErrorIs(cat.DropNamespace(ctx, parent), catalog.ErrNamespaceNotEmpty)

		s.Require().NoError(cat.DropNamespace(ctx, child))
		s.Require().NoError(cat.DropNamespace(ctx, parent))
	}
}

func (s *SqliteCatalogTestSuite) TestNamespaceLevelsCompareCase() {
	for _, cat := range []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()} {
		ctx := context.Background()
		lower := table.Identifier{databaseName()}
		// SQLite's LIKE ignores ASCII case, so the query alone would treat
		// this as a child of lower.
		upperChild := table.Identifier{strings.ToUpper(lower[0]), "eu"}
		s.Require().NoError(cat.CreateNamespace(ctx, lower, nil))
		s.Require().NoError(cat.CreateNamespace(ctx, upperChild, nil))

		root, err := cat.ListNamespaces(ctx, nil)
		s.Require().NoError(err)
		s.ElementsMatch([]table.Identifier{lower, upperChild[:1]}, root)
		children, err := cat.ListNamespaces(ctx, lower)
		s.Require().NoError(err)
		s.Empty(children)
		s.ErrorIs(cat.DropNamespace(ctx, upperChild[:1]), catalog.ErrNamespaceNotEmpty)
		s.Require().NoError(cat.DropNamespace(ctx, lower))

		exists, err := cat.CheckNamespaceExists(ctx, lower)
		s.Require().NoError(err)
		s.False(exists)
		exists, err = cat.CheckNamespaceExists(ctx, upperChild[:1])
		s.Require().NoError(err)
		s.True(exists)
	}
}

func (s *SqliteCatalogTestSuite) TestNestedNamespaces() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}

	for _, cat := range catalogs {
		ctx := context.Background()
		parent := table.Identifier{databaseName()}
		child := append(slices.Clone(parent), "child")
		grandchild := append(slices.Clone(child), "grandchild")
		for _, ns := range []table.Identifier{parent, child, grandchild} {
			s.Require().NoError(cat.CreateNamespace(ctx, ns, nil))
		}

		root, err := cat.ListNamespaces(ctx, nil)
		s.Require().NoError(err)
		s.Equal([]table.Identifier{parent}, root)
		children, err := cat.ListNamespaces(ctx, parent)
		s.Require().NoError(err)
		s.Equal([]table.Identifier{child}, children)
		children, err = cat.ListNamespaces(ctx, child)
		s.Require().NoError(err)
		s.Equal([]table.Identifier{grandchild}, children)

		s.ErrorIs(cat.DropNamespace(ctx, parent), catalog.ErrNamespaceNotEmpty)
		s.ErrorIs(cat.DropNamespace(ctx, child), catalog.ErrNamespaceNotEmpty)
		for _, ns := range []table.Identifier{grandchild, child, parent} {
			s.Require().NoError(cat.DropNamespace(ctx, ns))
		}
	}
}

func (s *SqliteCatalogTestSuite) TestDottedNamespaceComponentsRemainDistinct() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}
	tag := databaseName()

	for _, cat := range catalogs {
		ctx := context.Background()
		dotted := table.Identifier{"company_." + tag, "sales"}
		hierarchical := table.Identifier{"company_", tag, "sales"}
		dottedChild := append(slices.Clone(dotted), "regional")
		hierarchicalChild := append(slices.Clone(hierarchical), "regional")
		s.Require().NoError(cat.CreateNamespace(ctx, dotted, iceberg.Properties{"kind": "dotted"}))
		s.Require().NoError(cat.CreateNamespace(ctx, hierarchical, iceberg.Properties{"kind": "hierarchical"}))
		s.Require().NoError(cat.CreateNamespace(ctx, dottedChild, nil))
		s.Require().NoError(cat.CreateNamespace(ctx, hierarchicalChild, nil))

		// "company_.<tag>" is one level of dotted, but only a prefix of
		// hierarchical's first two levels, so the root lists both separately.
		namespaces, err := cat.ListNamespaces(ctx, nil)
		s.Require().NoError(err)
		s.Contains(namespaces, dotted[:1])
		s.Contains(namespaces, hierarchical[:1])
		s.NotContains(namespaces, dotted)
		s.NotContains(namespaces, hierarchical)

		dottedNamespaces, err := cat.ListNamespaces(ctx, dotted)
		s.Require().NoError(err)
		s.ElementsMatch([]table.Identifier{dottedChild}, dottedNamespaces)
		hierarchicalNamespaces, err := cat.ListNamespaces(ctx, hierarchical)
		s.Require().NoError(err)
		s.ElementsMatch([]table.Identifier{hierarchicalChild}, hierarchicalNamespaces)

		dottedProps, err := cat.LoadNamespaceProperties(ctx, dotted)
		s.Require().NoError(err)
		s.Equal("dotted", dottedProps["kind"])
		hierarchicalProps, err := cat.LoadNamespaceProperties(ctx, hierarchical)
		s.Require().NoError(err)
		s.Equal("hierarchical", hierarchicalProps["kind"])

		dottedTable := append(slices.Clone(dotted), "orders")
		hierarchicalTable := append(slices.Clone(hierarchical), "orders")
		dottedCreated, err := cat.CreateTable(ctx, dottedTable, tableSchemaNested)
		s.Require().NoError(err)
		hierarchicalCreated, err := cat.CreateTable(ctx, hierarchicalTable, tableSchemaNested)
		s.Require().NoError(err)
		s.NotEqual(dottedCreated.Location(), hierarchicalCreated.Location())
		s.NotEqual(dottedCreated.MetadataLocation(), hierarchicalCreated.MetadataLocation())

		var dottedTables []table.Identifier
		for ident, listErr := range cat.ListTables(ctx, dotted) {
			s.Require().NoError(listErr)
			dottedTables = append(dottedTables, ident)
		}
		s.Equal([]table.Identifier{dottedTable}, dottedTables)
		var hierarchicalTables []table.Identifier
		for ident, listErr := range cat.ListTables(ctx, hierarchical) {
			s.Require().NoError(listErr)
			hierarchicalTables = append(hierarchicalTables, ident)
		}
		s.Equal([]table.Identifier{hierarchicalTable}, hierarchicalTables)

		renamed := append(slices.Clone(hierarchical), "renamed_orders")
		loaded, err := cat.RenameTable(ctx, dottedTable, renamed)
		s.Require().NoError(err)
		s.Equal(renamed, loaded.Identifier())
		_, err = cat.LoadTable(ctx, dottedTable)
		s.ErrorIs(err, catalog.ErrNoSuchTable)
		_, err = cat.LoadTable(ctx, hierarchicalTable)
		s.Require().NoError(err)

		s.Require().NoError(cat.DropTable(ctx, renamed))
		s.Require().NoError(cat.DropTable(ctx, hierarchicalTable))
		s.Require().NoError(cat.DropNamespace(ctx, dottedChild))
		s.Require().NoError(cat.DropNamespace(ctx, hierarchicalChild))
		s.Require().NoError(cat.DropNamespace(ctx, dotted))
		s.Require().NoError(cat.DropNamespace(ctx, hierarchical))
	}
}

func (s *SqliteCatalogTestSuite) TestDottedNamespaceUsesOwnLocationProperties() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}

	for i, cat := range catalogs {
		ctx := context.Background()
		namespace := table.Identifier{"company." + databaseName(), "sales"}
		location := "file://" + filepath.Join(s.warehouse, fmt.Sprintf("dotted-location-%d", i))
		s.Require().NoError(cat.CreateNamespace(ctx, namespace, iceberg.Properties{"location": location}))

		tableIdent := append(slices.Clone(namespace), "orders")
		createdTable, err := cat.CreateTable(ctx, tableIdent, tableSchemaNested)
		s.Require().NoError(err)
		s.Equal(location+"/orders", createdTable.Location())

		viewIdent := append(slices.Clone(namespace), "orders_view")
		s.Require().NoError(createTestView(ctx, cat, viewIdent, tableSchemaNested, view.Representation{SQL: "SELECT * FROM orders", Dialect: "spark"}, nil))
		createdView, err := cat.LoadView(ctx, viewIdent)
		s.Require().NoError(err)
		s.Equal(location+"/orders_view", createdView.Location())

		s.Require().NoError(cat.DropView(ctx, viewIdent))
		s.Require().NoError(cat.DropTable(ctx, tableIdent))
		s.Require().NoError(cat.DropNamespace(ctx, namespace))
	}
}

func (s *SqliteCatalogTestSuite) TestLegacyNamespaceEncodingPrefixRemainsReadable() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	db := s.getDB()
	defer db.Close()

	legacyName := "__iceberg_namespace_v1__:legacy_" + databaseName()
	_, err := db.ExecContext(ctx,
		`INSERT INTO "iceberg_namespace_properties" `+
			`("catalog_name", "namespace", "property_key", "property_value") VALUES (?, ?, ?, ?)`,
		cat.Name(), legacyName, "owner", "legacy")
	s.Require().NoError(err)

	namespaces, err := cat.ListNamespaces(ctx, nil)
	s.Require().NoError(err)
	s.Contains(namespaces, table.Identifier{legacyName})

	legacyIdent := table.Identifier{legacyName}
	exists, err := cat.CheckNamespaceExists(ctx, legacyIdent)
	s.Require().NoError(err)
	s.True(exists)
	children, err := cat.ListNamespaces(ctx, legacyIdent)
	s.Require().NoError(err)
	s.Empty(children)
	props, err := cat.LoadNamespaceProperties(ctx, legacyIdent)
	s.Require().NoError(err)
	s.Equal("legacy", props["owner"])
	_, err = cat.UpdateNamespaceProperties(ctx, legacyIdent, nil, iceberg.Properties{"owner": "updated"})
	s.Require().NoError(err)
	props, err = cat.LoadNamespaceProperties(ctx, legacyIdent)
	s.Require().NoError(err)
	s.Equal("updated", props["owner"])

	tableIdent := append(slices.Clone(legacyIdent), "orders")
	created, err := cat.CreateTable(ctx, tableIdent, tableSchemaNested)
	s.Require().NoError(err)
	loaded, err := cat.LoadTable(ctx, tableIdent)
	s.Require().NoError(err)
	s.Equal(created.MetadataLocation(), loaded.MetadataLocation())

	s.Require().NoError(cat.DropTable(ctx, tableIdent))
	s.Require().NoError(cat.DropNamespace(ctx, legacyIdent))
}

func (s *SqliteCatalogTestSuite) TestListNamespacesEscapesLikeWildcards() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}
	tag := databaseName()

	for _, cat := range catalogs {
		ctx := context.Background()
		parent := table.Identifier{"sales%_!" + tag}
		child := append(slices.Clone(parent), "regional")
		// This namespace would match the unescaped SQL pattern for parent.
		decoy := table.Identifier{"salesZZX" + tag, "regional"}

		s.Require().NoError(cat.CreateNamespace(ctx, parent, nil))
		s.Require().NoError(cat.CreateNamespace(ctx, child, nil))
		s.Require().NoError(cat.CreateNamespace(ctx, decoy, nil))

		namespaces, err := cat.ListNamespaces(ctx, parent)
		s.Require().NoError(err)
		s.ElementsMatch([]table.Identifier{child}, namespaces)

		s.Require().NoError(cat.DropNamespace(ctx, child))
		s.Require().NoError(cat.DropNamespace(ctx, parent))
		s.Require().NoError(cat.DropNamespace(ctx, decoy))
	}
}

func (s *SqliteCatalogTestSuite) TestLoadTableFromSelfIdentifier() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))
		table, err := tt.cat.CreateTable(context.Background(), tt.tblID, tableSchemaNested)
		s.Require().NoError(err)

		intermediate, err := tt.cat.LoadTable(context.Background(), tt.tblID)
		s.Require().NoError(err)
		s.Equal(intermediate.Identifier(), table.Identifier())

		loaded, err := tt.cat.LoadTable(context.Background(), intermediate.Identifier())
		s.Require().NoError(err)

		s.Equal(table.Identifier(), loaded.Identifier())
		s.Equal(table.MetadataLocation(), loaded.MetadataLocation())
		s.True(table.Metadata().Equals(loaded.Metadata()))
	}
}

func (s *SqliteCatalogTestSuite) TestDropTable() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))
		table, err := tt.cat.CreateTable(context.Background(), tt.tblID, tableSchemaNested)
		s.Require().NoError(err)

		s.Equal(tt.tblID, table.Identifier())
		s.NoError(tt.cat.DropTable(context.Background(), tt.tblID))
		_, err = tt.cat.LoadTable(context.Background(), tt.tblID)
		s.ErrorIs(err, catalog.ErrNoSuchTable)

		_, err = tt.cat.LoadTable(context.Background(), table.Identifier())
		s.ErrorIs(err, catalog.ErrNoSuchTable)
	}
}

func (s *SqliteCatalogTestSuite) TestLoadTableNotExists() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}

	for _, cat := range catalogs {
		_, err := cat.LoadTable(context.Background(), s.randomTableIdentifier())
		s.ErrorIs(err, catalog.ErrNoSuchTable)
	}
}

func (s *SqliteCatalogTestSuite) TestLoadTableRowAbsent() {
	cat := s.loadCatalogForTableCreation()

	_, err := cat.LoadTable(context.Background(), table.Identifier{"default", "does_not_exist"})
	s.ErrorIs(err, catalog.ErrNoSuchTable)
}

func (s *SqliteCatalogTestSuite) TestLoadTableInvalidMetadata() {
	sqldb := s.getDB()
	cat := s.loadCatalogForTableCreation()

	_, err := sqldb.Exec(`INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name)
			VALUES ('default', 'default', 'invalid_metadata')`)
	s.Require().NoError(err)

	var metaLoc sql.NullString
	err = sqldb.QueryRow(
		`SELECT metadata_location FROM iceberg_tables ` +
			`WHERE catalog_name = 'default' AND table_namespace = 'default' AND table_name = 'invalid_metadata'`,
	).Scan(&metaLoc)
	s.Require().NoError(err, "the row must exist for this test to exercise the metadata-location branch")
	s.Require().False(metaLoc.Valid, "metadata_location must be NULL")

	_, err = cat.LoadTable(context.Background(), table.Identifier{"default", "invalid_metadata"})
	s.ErrorIs(err, catalog.ErrNoSuchTable)
}

func (s *SqliteCatalogTestSuite) TestDropTableNotExist() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}

	for _, cat := range catalogs {
		err := cat.DropTable(context.Background(), s.randomTableIdentifier())
		s.ErrorIs(err, catalog.ErrNoSuchTable)
	}
}

// stageStringRow stages one row for the string field "foo" on tx.
func (s *SqliteCatalogTestSuite) stageStringRow(ctx context.Context, tx *table.Transaction, value string) {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "foo", Type: arrow.BinaryTypes.String}}, nil)
	bldr := array.NewStringBuilder(memory.DefaultAllocator)
	defer bldr.Release()
	bldr.Append(value)
	arr := bldr.NewArray()
	defer arr.Release()
	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, 1)
	defer rec.Release()
	arrTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer arrTable.Release()

	s.Require().NoError(tx.AppendTable(ctx, arrTable, 1024, nil))
}

// appendStringRow commits one row to branch, creating the branch from
// main's head if it does not exist.
func (s *SqliteCatalogTestSuite) appendStringRow(ctx context.Context, tbl *table.Table, branch, value string) *table.Table {
	tx, err := tbl.NewTransactionOnBranch(branch)
	s.Require().NoError(err)
	s.stageStringRow(ctx, tx, value)
	out, err := tx.Commit(ctx)
	s.Require().NoError(err)

	return out
}

// createRetryingStringTable creates a single-column string table that
// retries conflicting commits numRetries times with millisecond waits,
// then appends one row per value.
func (s *SqliteCatalogTestSuite) createRetryingStringTable(ctx context.Context, cat *sqlcat.Catalog, numRetries string, values ...string) table.Identifier {
	return s.createStringTable(ctx, cat, iceberg.Properties{table.CommitNumRetriesKey: numRetries}, values...)
}

func (s *SqliteCatalogTestSuite) createStringTable(ctx context.Context, cat *sqlcat.Catalog, props iceberg.Properties, values ...string) table.Identifier {
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String, Required: true,
	})
	tblID := s.randomTableIdentifier()
	s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))

	all := iceberg.Properties{
		table.CommitMinRetryWaitMsKey: "1",
		table.CommitMaxRetryWaitMsKey: "2",
	}
	maps.Copy(all, props)
	tbl, err := cat.CreateTable(ctx, tblID, schema, catalog.WithProperties(all))
	s.Require().NoError(err)
	for _, v := range values {
		tbl = s.appendStringRow(ctx, tbl, table.MainBranch, v)
	}

	return tblID
}

// storedStringValues returns the "foo" values in the scan opts select.
func (s *SqliteCatalogTestSuite) storedStringValues(ctx context.Context, tbl *table.Table, opts ...table.ScanOption) []string {
	rows, err := tbl.Scan(opts...).ToArrowTable(ctx)
	s.Require().NoError(err)
	defer rows.Release()

	var values []string
	for i := range int(rows.NumCols()) {
		if rows.Schema().Field(i).Name != "foo" {
			continue
		}
		for _, chunk := range rows.Column(i).Data().Chunks() {
			for j := range chunk.Len() {
				values = append(values, chunk.ValueStr(j))
			}
		}
	}

	return values
}

func (s *SqliteCatalogTestSuite) TestStaleAppendRetriesRequirementFailure() {
	ctx := context.Background()
	tests := []struct {
		name       string
		numRetries string
	}{
		{"retries enabled", "2"},
		{"retries disabled", "0"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			cat := s.getCatalogSqlite()
			defer cat.Close()
			tblID := s.createRetryingStringTable(ctx, cat, tt.numRetries, "seed")

			peer, err := cat.LoadTable(ctx, tblID)
			s.Require().NoError(err)
			stale, err := cat.LoadTable(ctx, tblID)
			s.Require().NoError(err)

			s.appendStringRow(ctx, peer, table.MainBranch, "peer")

			tx := stale.NewTransaction()
			s.stageStringRow(ctx, tx, "stale")
			_, err = tx.Commit(ctx)
			if tt.numRetries == "0" {
				s.Require().ErrorIs(err, table.ErrCommitFailed)
				s.Require().NotErrorIs(err, table.ErrTransactionUnusable)
				s.Contains(err.Error(), "has changed")

				// The re-commit refreshes and rebases like the next retry.
				_, err = tx.Commit(ctx)
			}
			s.Require().NoError(err)

			current, err := cat.LoadTable(ctx, tblID)
			s.Require().NoError(err)
			s.Len(current.Metadata().Snapshots(), 3)
			s.ElementsMatch([]string{"seed", "peer", "stale"}, s.storedStringValues(ctx, current))
		})
	}
}

// A peer append on another branch takes the staged snapshot's sequence number
// or first-row-id.
func (s *SqliteCatalogTestSuite) TestStaleAppendRetriesAfterPeerOnAnotherBranch() {
	ctx := context.Background()
	tests := []struct {
		name          string
		formatVersion int
		numRetries    string
		// The v3 cases seed nothing, so the staged snapshot has no parent and
		// only the first-row-id check rejects it.
		seed     []string
		conflict string
	}{
		{"sequence number, retries enabled", 2, "2", []string{"seed"}, ""},
		{"sequence number, retries disabled", 2, "0", []string{"seed"}, "must be > than last sequence number"},
		{"first-row-id, retries enabled", 3, "2", nil, ""},
		{"first-row-id, retries disabled", 3, "0", nil, "first-row-id 0 is behind table next-row-id 1"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			cat := s.getCatalogSqlite()
			defer cat.Close()
			tblID := s.createRetryingStringTable(ctx, cat, tt.numRetries)
			tbl, err := cat.LoadTable(ctx, tblID)
			s.Require().NoError(err)
			upgrade := tbl.NewTransaction()
			s.Require().NoError(upgrade.UpgradeFormatVersion(tt.formatVersion))
			tbl, err = upgrade.Commit(ctx)
			s.Require().NoError(err)
			for _, v := range tt.seed {
				tbl = s.appendStringRow(ctx, tbl, table.MainBranch, v)
			}
			mainHead := tbl.Metadata().CurrentSnapshot()

			peer := s.appendStringRow(ctx, tbl, "other", "peer")
			peerHead := peer.Metadata().SnapshotByName("other").SnapshotID

			tx := tbl.NewTransaction()
			s.stageStringRow(ctx, tx, "stale")
			_, err = tx.Commit(ctx)
			if tt.numRetries == "0" {
				s.Require().ErrorIs(err, table.ErrCommitFailed)
				s.Require().NotErrorIs(err, table.ErrTransactionUnusable)
				s.Contains(err.Error(), tt.conflict)

				_, err = tx.Commit(ctx)
			}
			s.Require().NoError(err)

			current, err := cat.LoadTable(ctx, tblID)
			s.Require().NoError(err)
			s.ElementsMatch(append(slices.Clone(tt.seed), "stale"), s.storedStringValues(ctx, current))
			if mainHead == nil {
				s.Nil(current.Metadata().CurrentSnapshot().ParentSnapshotID)
			} else {
				s.Equal(mainHead.SnapshotID, *current.Metadata().CurrentSnapshot().ParentSnapshotID)
			}
			s.Equal(peerHead, current.Metadata().SnapshotByName("other").SnapshotID)
		})
	}
}

func (s *SqliteCatalogTestSuite) addStringColumn(ctx context.Context, tbl *table.Table, name string) *table.Transaction {
	tx := tbl.NewTransaction()
	s.Require().NoError(tx.UpdateSchema(true, false).
		AddColumn([]string{name}, iceberg.PrimitiveTypes.String, "", false, nil).
		Commit())

	return tx
}

func (s *SqliteCatalogTestSuite) TestStaleSchemaUpdateIsRefusedOnRecommit() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.createRetryingStringTable(ctx, cat, "0", "seed")

	stale, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	tx := s.addStringColumn(ctx, stale, "stale")

	peer, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	_, err = s.addStringColumn(ctx, peer, "peer").Commit(ctx)
	s.Require().NoError(err)
	peerMeta, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)

	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrCommitFailed)
	s.Require().NotErrorIs(err, table.ErrTransactionUnusable)

	// The re-commit's refresh shows the schema requirement can never hold,
	// so it stops before the catalog.
	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrTransactionUnusable)
	s.Require().ErrorIs(err, table.ErrCommitFailed)
	s.EqualError(err, "transaction cannot be committed again: requirement no longer holds after refresh: "+
		"Requirement failed: current schema id has changed: expected 0, found 1")

	current, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Equal(peerMeta.MetadataLocation(), current.MetadataLocation(), "nothing may be committed")
}

// The peer's add and drop leave the schema ID unchanged, so only
// last-assigned-field-id stops the stale writer from reusing field ID 2.
func (s *SqliteCatalogTestSuite) TestStaleSchemaUpdateDoesNotReuseDroppedFieldID() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.createStringTable(ctx, cat, nil)

	stale, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	tx := s.addStringColumn(ctx, stale, "x")

	peer, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	peer, err = s.addStringColumn(ctx, peer, "y").Commit(ctx)
	s.Require().NoError(err)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "foo", Type: arrow.BinaryTypes.String},
		{Name: "y", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema,
		strings.NewReader(`[{"foo": "seed", "y": "42"}]`))
	s.Require().NoError(err)
	defer rec.Release()
	arrTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
	defer arrTable.Release()
	appendTx := peer.NewTransaction()
	s.Require().NoError(appendTx.AppendTable(ctx, arrTable, 1024, nil))
	peer, err = appendTx.Commit(ctx)
	s.Require().NoError(err)

	dropTx := peer.NewTransaction()
	s.Require().NoError(dropTx.UpdateSchema(true, false).DeleteColumn([]string{"y"}).Commit())
	peer, err = dropTx.Commit(ctx)
	s.Require().NoError(err)
	s.Require().Equal(stale.Metadata().CurrentSchema().ID, peer.Metadata().CurrentSchema().ID)
	s.Require().Equal(2, peer.Metadata().LastColumnID())

	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrCommitFailed)

	current, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Require().Equal(peer.MetadataLocation(), current.MetadataLocation(), "nothing may be committed")
}

func (s *SqliteCatalogTestSuite) TestRejectedUpdateResumesThenEndsWhenReplayCannotApply() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.randomTableIdentifier()
	s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String, Required: true,
	})
	stale, err := cat.CreateTable(ctx, tblID, schema, catalog.WithProperties(iceberg.Properties{
		table.PropertyFormatVersion: "1",
	}))
	s.Require().NoError(err)

	tx := stale.NewTransaction()
	s.Require().NoError(tx.UpgradeFormatVersion(2))

	peer := stale.NewTransaction()
	s.Require().NoError(peer.UpgradeFormatVersion(3))
	peerTbl, err := peer.Commit(ctx)
	s.Require().NoError(err)

	// The catalog's metadata builder refuses to downgrade the peer's table.
	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrCommitRejected)
	s.Require().ErrorIs(err, iceberg.ErrInvalidArgument)
	s.Require().NotErrorIs(err, table.ErrTransactionUnusable)

	current, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Equal(peerTbl.MetadataLocation(), current.MetadataLocation(), "nothing may be committed")

	// The resume replays the upgrade against the peer's v3 table, where it
	// can never apply.
	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrTransactionUnusable)
	s.Require().ErrorIs(err, iceberg.ErrInvalidArgument)
	s.Require().NotErrorIs(err, table.ErrCommitFailed)

	current, err = cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Equal(peerTbl.MetadataLocation(), current.MetadataLocation(), "nothing may be committed")

	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrTransactionUnusable)
}

func (s *SqliteCatalogTestSuite) TestCatalogUpdateFailureAfterMetadataWriteEndsTransaction() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.randomTableIdentifier()
	s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))
	tbl, err := cat.CreateTable(ctx, tblID, tableSchemaNested)
	s.Require().NoError(err)

	sqlDB := s.getDB()
	defer sqlDB.Close()
	_, err = sqlDB.Exec(`
		CREATE TRIGGER fail_catalog_update
		BEFORE UPDATE ON iceberg_tables
		BEGIN
			SELECT RAISE(FAIL, 'forced update failure');
		END
	`)
	s.Require().NoError(err)

	tx := tbl.NewTransaction()
	s.Require().NoError(tx.SetProperties(iceberg.Properties{"key": "value"}))
	_, err = tx.Commit(ctx)
	s.Require().ErrorContains(err, "forced update failure")
	s.Require().NotErrorIs(err, table.ErrCommitRejected)
	s.Require().NotErrorIs(err, table.ErrCommitFailed)

	_, err = tx.Commit(ctx)
	s.Require().EqualError(err, "transaction has already been committed")
}

func (s *SqliteCatalogTestSuite) TestConflictClearedBeforeRecommitLands() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.createRetryingStringTable(ctx, cat, "0", "seed")

	stale, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	seedHead := stale.Metadata().CurrentSnapshot().SnapshotID
	tx := stale.NewTransaction()
	s.stageStringRow(ctx, tx, "writer")

	peer, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	peer = s.appendStringRow(ctx, peer, table.MainBranch, "peer")

	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrCommitFailed)
	s.Require().NotErrorIs(err, table.ErrTransactionUnusable)

	// The peer rolls main back, so the branch the writer read is current again.
	rollback := peer.NewTransaction()
	s.Require().NoError(rollback.RollbackToSnapshot(seedHead))
	_, err = rollback.Commit(ctx)
	s.Require().NoError(err)

	committed, err := tx.Commit(ctx)
	s.Require().NoError(err)
	s.Equal(seedHead, *committed.CurrentSnapshot().ParentSnapshotID)
	s.ElementsMatch([]string{"seed", "writer"}, s.storedStringValues(ctx, committed))
}

// A delete staged before a peer appended a matching row is rejected by
// the serializable validator on the re-commit, and every later attempt
// would be rejected the same way.
func (s *SqliteCatalogTestSuite) TestStaleDeleteRejectedByValidatorIsUnusable() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.createRetryingStringTable(ctx, cat, "0", "seed", "peer")

	stale, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	tx := stale.NewTransaction()
	s.Require().NoError(tx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("foo"), "peer"), nil))

	peer, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	peer = s.appendStringRow(ctx, peer, table.MainBranch, "peer")

	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrCommitFailed)
	s.Require().NotErrorIs(err, table.ErrTransactionUnusable)

	_, err = tx.Commit(ctx)
	s.Require().ErrorIs(err, table.ErrTransactionUnusable)
	s.Require().ErrorIs(err, table.ErrConflictingDataFiles)
	s.Require().ErrorIs(err, table.ErrCommitFailed)
	s.True(strings.HasPrefix(err.Error(), fmt.Sprintf("transaction cannot be committed again: validation conflict: "+
		"commit failed, refresh and try again: concurrent data files added: snapshot %d added data file ",
		peer.CurrentSnapshot().SnapshotID)), err.Error())
	s.True(strings.HasSuffix(err.Error(), " matching filter Equal(term=Reference(name='foo'), literal=peer)"), err.Error())

	current, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Equal(peer.MetadataLocation(), current.MetadataLocation(), "nothing may be committed")
}

func (s *SqliteCatalogTestSuite) retryWithNewTransactions(ctx context.Context, cat *sqlcat.Catalog, tblID table.Identifier,
	maxPasses int, stage func(pass int, tbl *table.Table) *table.Transaction,
) []error {
	var errs []error
	for pass := 1; pass <= maxPasses; pass++ {
		tbl, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		_, err = stage(pass, tbl).Commit(ctx)
		errs = append(errs, err)
		if !errors.Is(err, table.ErrCommitFailed) {
			break
		}
	}

	return errs
}

// A failure that matches ErrCommitFailed is one a new transaction built from
// a reloaded table may get past, and one that does not match ends the loop.
// Tables retry once, so the first pass refreshes and fails its terminal check.
func (s *SqliteCatalogTestSuite) TestRetryLoopOnCommitFailedWithNewTransactions() {
	ctx := context.Background()
	const maxPasses = 3

	s.Run("validator conflict lands on the next pass", func() {
		cat := s.getCatalogSqlite()
		defer cat.Close()
		tblID := s.createRetryingStringTable(ctx, cat, "1", "seed", "peer")

		errs := s.retryWithNewTransactions(ctx, cat, tblID, maxPasses, func(pass int, tbl *table.Table) *table.Transaction {
			tx := tbl.NewTransaction()
			s.Require().NoError(tx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("foo"), "peer"), nil))
			if pass == 1 {
				s.appendStringRow(ctx, tbl, table.MainBranch, "peer")
			}

			return tx
		})
		s.Require().Len(errs, 2)
		s.ErrorIs(errs[0], table.ErrTransactionUnusable)
		s.ErrorIs(errs[0], table.ErrConflictingDataFiles)
		s.NoError(errs[1])

		current, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		s.ElementsMatch([]string{"seed"}, s.storedStringValues(ctx, current))
	})

	s.Run("stale requirement lands on the next pass", func() {
		cat := s.getCatalogSqlite()
		defer cat.Close()
		tblID := s.createRetryingStringTable(ctx, cat, "1", "seed")

		errs := s.retryWithNewTransactions(ctx, cat, tblID, maxPasses, func(pass int, tbl *table.Table) *table.Transaction {
			tx := s.addStringColumn(ctx, tbl, "writer")
			if pass == 1 {
				_, err := s.addStringColumn(ctx, tbl, "peer").Commit(ctx)
				s.Require().NoError(err)
			}

			return tx
		})
		s.Require().Len(errs, 2)
		s.ErrorIs(errs[0], table.ErrTransactionUnusable)
		s.Contains(errs[0].Error(), "current schema id has changed")
		s.NoError(errs[1])

		current, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		for _, name := range []string{"peer", "writer"} {
			_, ok := current.Schema().FindFieldByName(name)
			s.Truef(ok, "column %s", name)
		}
	})

	s.Run("diverged base stops after one pass", func() {
		cat := s.getCatalogSqlite()
		defer cat.Close()
		tblID := s.createRetryingStringTable(ctx, cat, "1", "seed", "second")

		errs := s.retryWithNewTransactions(ctx, cat, tblID, maxPasses, func(pass int, tbl *table.Table) *table.Transaction {
			tx := tbl.NewTransaction()
			s.Require().NoError(tx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("foo"), "seed"), nil))
			if pass == 1 {
				parent := tbl.Metadata().CurrentSnapshot().ParentSnapshotID
				s.Require().NotNil(parent)
				rollback := tbl.NewTransaction()
				s.Require().NoError(rollback.RollbackToSnapshot(*parent))
				_, err := rollback.Commit(ctx)
				s.Require().NoError(err)
			}

			return tx
		})
		s.Require().Len(errs, 1, "a failure that does not match ErrCommitFailed must end the loop")
		s.ErrorIs(errs[0], table.ErrTransactionUnusable)
		s.ErrorIs(errs[0], table.ErrCommitDiverged)
		s.NotErrorIs(errs[0], table.ErrCommitFailed)

		current, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		s.ElementsMatch([]string{"seed"}, s.storedStringValues(ctx, current))
	})
}

// An ExpireSnapshots call with nothing to expire must not stop the
// transaction's append from rebasing onto a peer's append.
func (s *SqliteCatalogTestSuite) TestStaleAppendWithNoOpExpireRetriesAfterPeerAppend() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.createRetryingStringTable(ctx, cat, "2", "seed")

	stale, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	tx := stale.NewTransaction()
	s.stageStringRow(ctx, tx, "stale")
	s.Require().NoError(tx.ExpireSnapshots(ctx))

	peer, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	peer = s.appendStringRow(ctx, peer, table.MainBranch, "peer")
	peerHead := peer.Metadata().CurrentSnapshot().SnapshotID

	_, err = tx.Commit(ctx)
	s.Require().NoError(err)

	current, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Len(current.Metadata().Snapshots(), 3)
	parent := current.Metadata().CurrentSnapshot().ParentSnapshotID
	s.Require().NotNil(parent)
	s.Equal(peerHead, *parent)
}

// A rollback staged before a peer advanced the branch must not be
// replayed against the new head, which would drop the peer's append.
func (s *SqliteCatalogTestSuite) TestStaleRollbackFailsAfterPeerAppend() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.createRetryingStringTable(ctx, cat, "2", "seed", "second")

	stale, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	first := stale.Metadata().CurrentSnapshot().ParentSnapshotID
	s.Require().NotNil(first)

	peer, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	peer = s.appendStringRow(ctx, peer, table.MainBranch, "peer")
	peerHead := peer.Metadata().CurrentSnapshot().SnapshotID

	tx := stale.NewTransaction()
	s.Require().NoError(tx.RollbackToSnapshot(*first))
	_, err = tx.Commit(ctx)
	s.Require().Error(err)
	s.ErrorIs(err, table.ErrCommitFailed)

	current, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Equal(peerHead, current.Metadata().CurrentSnapshot().SnapshotID)
	s.Len(current.Metadata().Snapshots(), 3)
}

func (s *SqliteCatalogTestSuite) TestStaleExpireSnapshotsReplansAfterPeerRollback() {
	s.inBubble(func() {
		ctx := context.Background()
		cat := s.getCatalogSqlite()
		defer cat.Close()
		tblID := s.createStringTable(ctx, cat, bubbleTableProps, "s1", "s2", "s3", "s4")

		stale, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		ids := snapshotIDsBySequence(stale.Metadata())
		s.Require().Len(ids, 4)

		peer, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		peerTx := peer.NewTransaction()
		s.Require().NoError(peerTx.RollbackToSnapshot(ids[1]))
		_, err = peerTx.Commit(ctx)
		s.Require().NoError(err)
		time.Sleep(time.Millisecond)

		tx := stale.NewTransaction()
		s.Require().NoError(tx.ExpireSnapshots(ctx, table.WithRetainLast(3), table.WithOlderThan(0), table.WithPostCommit(false)))
		_, err = tx.Commit(ctx)
		s.Require().NoError(err)

		current, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		s.Equal(ids[1], current.Metadata().CurrentSnapshot().SnapshotID)
		s.Equal(ids[:2], snapshotIDsBySequence(current.Metadata()))
		s.ElementsMatch([]string{"s1", "s2"}, s.storedStringValues(ctx, current))
	})
}

// A rollback of a branch the transaction staged must not be replayed
// against a branch a peer created meanwhile, which would point the
// peer's branch back at main and drop its append.
func (s *SqliteCatalogTestSuite) TestStaleRollbackOfStagedBranchFailsAfterPeerCreatesIt() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	defer cat.Close()
	tblID := s.createRetryingStringTable(ctx, cat, "2", "seed", "second")

	stale, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	mainHead := stale.Metadata().CurrentSnapshot().SnapshotID

	tx, err := stale.NewTransactionOnBranch("feature")
	s.Require().NoError(err)
	s.stageStringRow(ctx, tx, "stale")
	s.Require().NoError(tx.RollbackToSnapshot(mainHead))

	peer, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	peer = s.appendStringRow(ctx, peer, "feature", "peer")
	peerHead := peer.Metadata().SnapshotByName("feature").SnapshotID

	_, err = tx.Commit(ctx)
	s.Require().Error(err)
	s.ErrorIs(err, table.ErrCommitFailed)

	current, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Equal(peerHead, current.Metadata().SnapshotByName("feature").SnapshotID)
	s.Equal(mainHead, current.Metadata().CurrentSnapshot().SnapshotID)
	s.Len(current.Metadata().Snapshots(), 3)
}

func (s *SqliteCatalogTestSuite) TestStaleExpireWithStagedBranchReplansAfterPeerCreatesIt() {
	s.inBubble(func() {
		ctx := context.Background()
		cat := s.getCatalogSqlite()
		defer cat.Close()
		tblID := s.createStringTable(ctx, cat, bubbleTableProps, "seed", "second")

		stale, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		mainHead := stale.Metadata().CurrentSnapshot().SnapshotID

		peer, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		peer = s.appendStringRow(ctx, peer, "feature", "peer")
		peerHead := peer.Metadata().SnapshotByName("feature").SnapshotID
		time.Sleep(time.Millisecond)

		tx, err := stale.NewTransactionOnBranch("feature")
		s.Require().NoError(err)
		s.stageStringRow(ctx, tx, "stale")
		s.Require().NoError(tx.ExpireSnapshots(ctx, table.WithRetainLast(1), table.WithOlderThan(0), table.WithPostCommit(false)))
		_, err = tx.Commit(ctx)
		s.Require().NoError(err)

		current, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		feature := current.Metadata().SnapshotByName("feature")
		s.Require().NotNil(feature)
		s.Require().NotNil(feature.ParentSnapshotID)
		s.Equal(peerHead, *feature.ParentSnapshotID)
		s.Equal([]int64{mainHead, feature.SnapshotID}, snapshotIDsBySequence(current.Metadata()))
		s.ElementsMatch([]string{"seed", "second", "peer", "stale"},
			s.storedStringValues(ctx, current, table.WithSnapshotID(feature.SnapshotID)))
		s.ElementsMatch([]string{"seed", "second"}, s.storedStringValues(ctx, current))
	})
}

// A millisecond sleep makes earlier snapshots older than the expiry cutoff.
// Use bubbleTableProps for tables created inside the bubble.
func (s *SqliteCatalogTestSuite) inBubble(f func()) {
	outer := s.T()
	synctest.Test(outer, func(t *testing.T) {
		s.SetT(t)
		defer s.SetT(outer)
		f()
	})
}

// bubbleTableProps avoid zstd, whose shared decoder in arrow-go belongs to
// the first bubble that uses it.
var bubbleTableProps = iceberg.Properties{
	table.CommitNumRetriesKey:   "2",
	table.ParquetCompressionKey: "snappy",
}

func snapshotIDsBySequence(meta table.Metadata) []int64 {
	snaps := slices.SortedFunc(slices.Values(meta.Snapshots()), func(a, b table.Snapshot) int {
		return cmp.Compare(a.SequenceNumber, b.SequenceNumber)
	})
	ids := make([]int64, len(snaps))
	for i, snap := range snaps {
		ids[i] = snap.SnapshotID
	}

	return ids
}

func (s *SqliteCatalogTestSuite) TestStaleAppendAndExpireReplansAfterPeerRollback() {
	s.inBubble(func() {
		ctx := context.Background()
		cat := s.getCatalogSqlite()
		defer cat.Close()
		tblID := s.createStringTable(ctx, cat, bubbleTableProps, "s1", "s2", "s3", "s4")
		stale, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		ids := snapshotIDsBySequence(stale.Metadata())
		time.Sleep(time.Millisecond)

		tx := stale.NewTransaction()
		s.stageStringRow(ctx, tx, "a")
		s.Require().NoError(tx.ExpireSnapshots(ctx, table.WithRetainLast(3), table.WithOlderThan(0)))

		peer, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		peerTx := peer.NewTransaction()
		s.Require().NoError(peerTx.RollbackToSnapshot(ids[1]))
		_, err = peerTx.Commit(ctx)
		s.Require().NoError(err)

		_, err = tx.Commit(ctx)
		s.Require().NoError(err)

		current, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		got := snapshotIDsBySequence(current.Metadata())
		s.Require().Len(got, 3)
		s.Equal(ids[:2], got[:2])
		head := current.Metadata().CurrentSnapshot()
		s.Equal(got[2], head.SnapshotID)
		s.Require().NotNil(head.ParentSnapshotID)
		s.Equal(ids[1], *head.ParentSnapshotID)
		s.ElementsMatch([]string{"s1", "s2", "a"}, s.storedStringValues(ctx, current))
		s.ElementsMatch([]string{"s1", "s2"}, s.storedStringValues(ctx, current, table.WithSnapshotID(ids[1])))
		s.ElementsMatch([]string{"s1"}, s.storedStringValues(ctx, current, table.WithSnapshotID(ids[0])))
	})
}

func (s *SqliteCatalogTestSuite) TestStaleExpireSnapshotsKeepsBranchPeerCreated() {
	s.inBubble(func() {
		ctx := context.Background()
		cat := s.getCatalogSqlite()
		defer cat.Close()
		tblID := s.createStringTable(ctx, cat, bubbleTableProps, "s1", "s2", "s3")
		stale, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		ids := snapshotIDsBySequence(stale.Metadata())
		time.Sleep(time.Millisecond)

		tx := stale.NewTransaction()
		s.Require().NoError(tx.ExpireSnapshots(ctx, table.WithRetainLast(1), table.WithOlderThan(0)))

		// Creating an unread ref causes no conflict, so append to force a retry.
		_, _, err = cat.CommitTable(ctx, tblID, nil, []table.Update{
			table.NewSetSnapshotRefUpdate("keep", ids[0], table.BranchRef, 0, 0, 0),
		})
		s.Require().NoError(err)
		peer, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		peer = s.appendStringRow(ctx, peer, table.MainBranch, "p")
		p := peer.Metadata().CurrentSnapshot().SnapshotID

		_, err = tx.Commit(ctx)
		s.Require().NoError(err)

		current, err := cat.LoadTable(ctx, tblID)
		s.Require().NoError(err)
		s.Equal([]int64{ids[0], p}, snapshotIDsBySequence(current.Metadata()))
		keep := current.Metadata().SnapshotByName("keep")
		s.Require().NotNil(keep)
		s.Equal(ids[0], keep.SnapshotID)
		s.ElementsMatch([]string{"s1", "s2", "s3", "p"}, s.storedStringValues(ctx, current))
		s.ElementsMatch([]string{"s1"}, s.storedStringValues(ctx, current, table.WithSnapshotID(ids[0])))
	})
}

func (s *SqliteCatalogTestSuite) TestPurgeTable() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))

		schema := iceberg.NewSchema(1, iceberg.NestedField{
			ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String, Required: true,
		})
		tbl, err := tt.cat.CreateTable(context.Background(), tt.tblID, schema)
		s.Require().NoError(err)

		// Append data to create data files and manifest files
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "foo", Type: arrow.BinaryTypes.String},
		}, nil)

		bldr := array.NewStringBuilder(memory.DefaultAllocator)
		bldr.Append("bar")
		arr := bldr.NewArray()

		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, 1)
		arrTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})

		tx := tbl.NewTransaction()
		s.Require().NoError(tx.AppendTable(context.Background(), arrTable, 1024, nil))
		tbl, err = tx.Commit(context.Background())
		s.Require().NoError(err)

		arr.Release()
		bldr.Release()
		rec.Release()
		arrTable.Release()

		metaLoc := strings.TrimPrefix(tbl.MetadataLocation(), "file://")
		tableLoc := strings.TrimPrefix(tbl.Location(), "file://")
		s.FileExists(metaLoc)

		// Create a dummy statistics file at an external path outside the table Location()
		externalStatsPath := filepath.Join(s.warehouse, "external-path", "stats.puffin")
		s.Require().NoError(os.MkdirAll(filepath.Dir(externalStatsPath), 0o755))
		s.Require().NoError(os.WriteFile(externalStatsPath, []byte("dummy puffin data"), 0o644))
		s.FileExists(externalStatsPath)

		// Add this external statistics file to the table metadata JSON
		metaBytes, err := os.ReadFile(metaLoc)
		s.Require().NoError(err)
		var metaMap map[string]any
		s.Require().NoError(json.Unmarshal(metaBytes, &metaMap))
		metaMap["statistics"] = []any{
			map[string]any{
				"snapshot-id":               tbl.Metadata().CurrentSnapshot().SnapshotID,
				"statistics-path":           "file://" + externalStatsPath,
				"file-size-in-bytes":        17,
				"file-footer-size-in-bytes": 10,
				"blob-metadata":             []any{},
			},
		}
		newMetaBytes, err := json.Marshal(metaMap)
		s.Require().NoError(err)
		s.Require().NoError(os.WriteFile(metaLoc, newMetaBytes, 0o644))

		s.NoError(tt.cat.PurgeTable(context.Background(), tt.tblID))

		// The table catalog entry should be gone
		_, err = tt.cat.LoadTable(context.Background(), tt.tblID)
		s.ErrorIs(err, catalog.ErrNoSuchTable)

		// The external file must also be purged!
		_, statErr := os.Stat(externalStatsPath)
		s.True(os.IsNotExist(statErr), "expected external file to be deleted: %s", externalStatsPath)

		// The physical files should be completely removed.
		// Note: PurgeTableFiles relies on ListableIO and BulkRemovableIO which operate on files, not directories.
		// As a result, empty directories (like data/ and metadata/) may be left behind on local filesystems.
		// This is expected and acceptable since object stores (like S3) do not have true directories.
		walkErr := filepath.Walk(tableLoc, func(path string, info os.FileInfo, err error) error {
			if os.IsNotExist(err) {
				return nil
			}
			s.Require().NoError(err)
			s.True(info.IsDir(), "expected only empty directories to remain, found file: %s", path)

			return nil
		})
		s.Require().NoError(walkErr)
	}
}

func (s *SqliteCatalogTestSuite) TestPurgeTableRefusesRootManifest() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	tblID := s.randomTableIdentifier()
	s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))
	tbl, err := cat.CreateTable(ctx, tblID, tableSchemaNested)
	s.Require().NoError(err)

	metadata, err := os.ReadFile("../../table/testdata/TableMetadataV4RootManifest.json")
	s.Require().NoError(err)
	metadataPath := strings.TrimPrefix(tbl.MetadataLocation(), "file://")
	s.Require().NoError(os.WriteFile(metadataPath, metadata, 0o644))
	dataPath := filepath.Join(strings.TrimPrefix(tbl.Location(), "file://"), "data", "file.parquet")
	s.Require().NoError(os.MkdirAll(filepath.Dir(dataPath), 0o755))
	s.Require().NoError(os.WriteFile(dataPath, []byte("data"), 0o644))

	s.Require().ErrorIs(cat.PurgeTable(ctx, tblID), iceberg.ErrNotImplemented)

	_, err = cat.LoadTable(ctx, tblID)
	s.NoError(err, "the table must stay in the catalog")
	s.FileExists(metadataPath)
	s.FileExists(dataPath)
}

func (s *SqliteCatalogTestSuite) TestPurgeTableGCDisabled() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(context.Background(), ns, nil))

		schema := iceberg.NewSchema(1, iceberg.NestedField{
			ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String, Required: true,
		})
		tbl, err := tt.cat.CreateTable(context.Background(), tt.tblID, schema, catalog.WithProperties(iceberg.Properties{"gc.enabled": "false"}))
		s.Require().NoError(err)

		// Append data to create data files and manifest files
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "foo", Type: arrow.BinaryTypes.String},
		}, nil)

		bldr := array.NewStringBuilder(memory.DefaultAllocator)
		bldr.Append("bar")
		arr := bldr.NewArray()

		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, 1)
		arrTable := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})

		tx := tbl.NewTransaction()
		s.Require().NoError(tx.AppendTable(context.Background(), arrTable, 1024, nil))
		tbl, err = tx.Commit(context.Background())
		s.Require().NoError(err)

		arr.Release()
		bldr.Release()
		rec.Release()
		arrTable.Release()

		metaLoc := strings.TrimPrefix(tbl.MetadataLocation(), "file://")
		s.FileExists(metaLoc)

		s.NoError(tt.cat.PurgeTable(context.Background(), tt.tblID))

		// The table catalog entry should be gone
		_, err = tt.cat.LoadTable(context.Background(), tt.tblID)
		s.ErrorIs(err, catalog.ErrNoSuchTable)

		// With gc.enabled=false, metadata files are still deleted, but data files are skipped.
		s.NoFileExists(metaLoc)
	}
}

func (s *SqliteCatalogTestSuite) TestRenameTable() {
	tests := []struct {
		cat       *sqlcat.Catalog
		fromTable table.Identifier
		toTable   table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier(), s.randomHierarchicalIdentifier()},
	}

	ctx := context.Background()
	for _, tt := range tests {
		fromNs := catalog.NamespaceFromIdent(tt.fromTable)
		toNs := catalog.NamespaceFromIdent(tt.toTable)
		s.Require().NoError(tt.cat.CreateNamespace(ctx, fromNs, nil))
		s.Require().NoError(tt.cat.CreateNamespace(ctx, toNs, nil))

		table, err := tt.cat.CreateTable(context.Background(), tt.fromTable, tableSchemaNested)
		s.Require().NoError(err)
		s.Equal(tt.fromTable, table.Identifier())

		renamed, err := tt.cat.RenameTable(ctx, tt.fromTable, tt.toTable)
		s.Require().NoError(err)

		s.Equal(tt.toTable, renamed.Identifier())
		s.Equal(table.MetadataLocation(), renamed.MetadataLocation())

		_, err = tt.cat.LoadTable(ctx, tt.fromTable)
		s.ErrorIs(err, catalog.ErrNoSuchTable)
	}
}

func (s *SqliteCatalogTestSuite) TestRenameTableToExisting() {
	tests := []struct {
		cat       *sqlcat.Catalog
		fromTable table.Identifier
		toTable   table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier(), s.randomHierarchicalIdentifier()},
	}

	ctx := context.Background()
	for _, tt := range tests {
		fromNs := catalog.NamespaceFromIdent(tt.fromTable)
		toNs := catalog.NamespaceFromIdent(tt.toTable)
		s.Require().NoError(tt.cat.CreateNamespace(ctx, fromNs, nil))
		s.Require().NoError(tt.cat.CreateNamespace(ctx, toNs, nil))

		table, err := tt.cat.CreateTable(ctx, tt.fromTable, tableSchemaNested)
		s.Require().NoError(err)
		s.Equal(tt.fromTable, table.Identifier())

		table2, err := tt.cat.CreateTable(ctx, tt.toTable, tableSchemaNested)
		s.Require().NoError(err)
		s.Equal(tt.toTable, table2.Identifier())

		_, err = tt.cat.RenameTable(ctx, tt.fromTable, tt.toTable)
		s.ErrorIs(err, catalog.ErrTableAlreadyExists)
	}
}

func (s *SqliteCatalogTestSuite) TestRenameMissingTable() {
	tests := []struct {
		cat       *sqlcat.Catalog
		fromTable table.Identifier
		toTable   table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier(), s.randomHierarchicalIdentifier()},
	}

	ctx := context.Background()
	for _, tt := range tests {
		toNs := catalog.NamespaceFromIdent(tt.toTable)
		s.Require().NoError(tt.cat.CreateNamespace(ctx, toNs, nil))

		_, err := tt.cat.RenameTable(ctx, tt.fromTable, tt.toTable)
		s.ErrorIs(err, catalog.ErrNoSuchTable)
	}
}

func (s *SqliteCatalogTestSuite) TestRenameToMissingNamespace() {
	tests := []struct {
		cat       *sqlcat.Catalog
		fromTable table.Identifier
		toTable   table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier(), s.randomHierarchicalIdentifier()},
	}

	ctx := context.Background()
	for _, tt := range tests {
		fromNs := catalog.NamespaceFromIdent(tt.fromTable)
		s.Require().NoError(tt.cat.CreateNamespace(ctx, fromNs, nil))

		table, err := tt.cat.CreateTable(ctx, tt.fromTable, tableSchemaNested)
		s.Require().NoError(err)
		s.Equal(tt.fromTable, table.Identifier())

		_, err = tt.cat.RenameTable(ctx, tt.fromTable, tt.toTable)
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
	}
}

func (s *SqliteCatalogTestSuite) TestCreateDuplicateNamespace() {
	tests := []struct {
		cat       *sqlcat.Catalog
		namespace table.Identifier
	}{
		{s.getCatalogMemory(), table.Identifier{databaseName()}},
		{s.getCatalogSqlite(), strings.Split(hiearchicalNamespaceName(), ".")},
	}

	ctx := context.Background()
	for _, tt := range tests {
		s.Require().NoError(tt.cat.CreateNamespace(ctx, tt.namespace, nil))
		err := tt.cat.CreateNamespace(ctx, tt.namespace, nil)
		s.ErrorIs(err, catalog.ErrNamespaceAlreadyExists)
	}
}

func (s *SqliteCatalogTestSuite) TestCreateNamespaceRejectsEmptyIdentifier() {
	ctx := context.Background()
	for _, cat := range []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()} {
		for _, namespace := range []table.Identifier{nil, {}} {
			err := cat.CreateNamespace(ctx, namespace, nil)
			s.ErrorIs(err, catalog.ErrNoSuchNamespace)
		}
	}
}

func (s *SqliteCatalogTestSuite) TestCreateNamespaceSharingPrefix() {
	tests := []struct {
		cat       *sqlcat.Catalog
		namespace table.Identifier
	}{
		{s.getCatalogMemory(), table.Identifier{databaseName()}},
		{s.getCatalogSqlite(), strings.Split(hiearchicalNamespaceName(), ".")},
	}

	ctx := context.Background()
	for _, tt := range tests {
		s.Require().NoError(tt.cat.CreateNamespace(ctx, append(tt.namespace, "_1"), nil))
		s.Require().NoError(tt.cat.CreateNamespace(ctx, tt.namespace, nil))
		tt.namespace[len(tt.namespace)-1] = tt.namespace[len(tt.namespace)-1] + "_1"
		s.Require().NoError(tt.cat.CreateNamespace(ctx, tt.namespace, nil))
	}
}

func (s *SqliteCatalogTestSuite) TestCreateaNamespaceWithCommentAndLocation() {
	tests := []struct {
		cat       *sqlcat.Catalog
		namespace table.Identifier
	}{
		{s.getCatalogMemory(), table.Identifier{databaseName()}},
		{s.getCatalogSqlite(), strings.Split(hiearchicalNamespaceName(), ".")},
	}

	ctx := context.Background()
	for _, tt := range tests {
		testLocation := "/test/location"
		testProps := iceberg.Properties{
			"comment":  "this is a test description",
			"location": testLocation,
		}

		s.Require().NoError(tt.cat.CreateNamespace(ctx, tt.namespace, testProps))
		loadedList, err := tt.cat.ListNamespaces(ctx, nil)
		s.Require().NoError(err)
		s.Equal([]table.Identifier{tt.namespace[:1]}, loadedList)

		props, err := tt.cat.LoadNamespaceProperties(ctx, tt.namespace)
		s.Require().NoError(err)

		s.Equal(testProps["comment"], props["comment"])
		s.Equal(testProps["location"], props["location"])
	}
}

func (s *SqliteCatalogTestSuite) TestDropNamespace() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	ctx := context.Background()
	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(ctx, ns, nil))

		nslist, err := tt.cat.ListNamespaces(ctx, nil)
		s.Require().NoError(err)
		s.Equal([]table.Identifier{ns[:1]}, nslist)

		_, err = tt.cat.CreateTable(ctx, tt.tblID, tableSchemaNested)
		s.Require().NoError(err)

		err = tt.cat.DropNamespace(ctx, ns)
		s.ErrorIs(err, catalog.ErrNamespaceNotEmpty)

		s.Require().NoError(tt.cat.DropTable(ctx, tt.tblID))
		s.Require().NoError(tt.cat.DropNamespace(ctx, ns))

		nslist, err = tt.cat.ListNamespaces(ctx, nil)
		s.Require().NoError(err)
		s.Empty(nslist)
	}
}

func (s *SqliteCatalogTestSuite) TestDropNamespaceRejectsViewOnlyNamespace() {
	cat := s.getCatalogSqlite()
	ctx := context.Background()
	namespace := table.Identifier{databaseName()}
	viewID := append(slices.Clone(namespace), tableName())
	viewSQL := "SELECT 1"
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})

	s.Require().NoError(cat.CreateNamespace(ctx, namespace, nil))
	s.Require().NoError(createTestView(ctx, cat, viewID, schema, view.Representation{SQL: viewSQL, Dialect: "spark"}, nil))

	err := cat.DropNamespace(ctx, namespace)
	s.ErrorIs(err, catalog.ErrNamespaceNotEmpty)
	s.ErrorContains(err, "catalog objects exist")

	exists, err := cat.CheckNamespaceExists(ctx, namespace)
	s.Require().NoError(err)
	s.True(exists)
	exists, err = cat.CheckViewExists(ctx, viewID)
	s.Require().NoError(err)
	s.True(exists)
}

func (s *SqliteCatalogTestSuite) TestDropNamespaceNotExist() {
	tests := []struct {
		cat       *sqlcat.Catalog
		namespace table.Identifier
	}{
		{s.getCatalogMemory(), table.Identifier{databaseName()}},
		{s.getCatalogSqlite(), strings.Split(hiearchicalNamespaceName(), ".")},
	}

	ctx := context.Background()
	for _, tt := range tests {
		err := tt.cat.DropNamespace(ctx, tt.namespace)
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
	}
}

func (s *SqliteCatalogTestSuite) TestLoadEmptyNamespaceProperties() {
	tests := []struct {
		cat       *sqlcat.Catalog
		namespace table.Identifier
	}{
		{s.getCatalogMemory(), table.Identifier{databaseName()}},
		{s.getCatalogSqlite(), strings.Split(hiearchicalNamespaceName(), ".")},
	}

	ctx := context.Background()
	for _, tt := range tests {
		s.Require().NoError(tt.cat.CreateNamespace(ctx, tt.namespace, nil))
		props, err := tt.cat.LoadNamespaceProperties(ctx, tt.namespace)
		s.Require().NoError(err)
		s.Empty(props)
	}
}

func (s *SqliteCatalogTestSuite) TestCreateNamespaceConcurrent() {
	// Two callers creating the same namespace: exactly one succeeds and the other
	// gets ErrNamespaceAlreadyExists, not the driver's duplicate-key error.
	const writers = 8

	// The shared catalogUri() DSN carries a busy timeout, so the writers queue
	// on the sqlite lock instead of failing with SQLITE_BUSY, which is a
	// different contention problem to this one.
	loaded, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":             s.catalogUri(),
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: string(sqlcat.SQLite),
		"type":            "sql",
		"warehouse":       "file://" + s.warehouse,
	})
	s.Require().NoError(err)

	cat := loaded.(*sqlcat.Catalog)
	ctx := context.Background()
	namespace := table.Identifier{databaseName()}

	start := make(chan struct{})
	errs := make(chan error, writers)

	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			<-start
			errs <- cat.CreateNamespace(ctx, namespace, nil)
		})
	}
	close(start)
	wg.Wait()
	close(errs)

	created, alreadyExists := 0, 0
	var unexpected []error
	for err := range errs {
		switch {
		case err == nil:
			created++
		case errors.Is(err, catalog.ErrNamespaceAlreadyExists):
			alreadyExists++
		default:
			unexpected = append(unexpected, err)
		}
	}

	s.Empty(unexpected, "want nil or ErrNamespaceAlreadyExists")
	s.Equal(1, created)
	s.Equal(writers-1, alreadyExists)
}

// insertFailure selects how the emulated namespace insert fails.
type insertFailure int

const (
	// failUnique: insert trips the unique constraint and the namespace exists on
	// the re-check -- the raced create-if-absent that the fix must recover.
	failUnique insertFailure = iota
	// failUnrelated: insert fails for an unrelated reason and the namespace does
	// not exist -- the original error must survive, not become "already exists".
	failUnrelated
	// insertSucceeds: the insert commits, exercising the savepoint happy path
	// (SAVEPOINT -> insert -> RELEASE SAVEPOINT) on the Postgres branch.
	insertSucceeds
)

var (
	errEmulatedUnique    = errors.New("UNIQUE constraint failed: iceberg_namespace_properties.catalog_name, iceberg_namespace_properties.namespace, iceberg_namespace_properties.property_key")
	errEmulatedUnrelated = errors.New("disk I/O error")
	errEmulatedAborted   = errors.New("current transaction is aborted, commands ignored until end of transaction block")
)

// pgAbortDriver emulates Postgres for the create race: after the namespace
// insert fails it refuses statements until a ROLLBACK TO SAVEPOINT clears it.
type pgAbortDriver struct {
	base            driver.Driver
	mode            insertFailure
	insertAttempted atomic.Bool
	aborted         atomic.Bool
}

func (d *pgAbortDriver) Open(dsn string) (driver.Conn, error) {
	conn, err := d.base.Open(dsn)
	if err != nil {
		return nil, err
	}

	return &pgAbortConn{Conn: conn, drv: d}, nil
}

type pgAbortConn struct {
	driver.Conn
	drv *pgAbortDriver
}

// These match bun's emitted SQL: an "INSERT"/"EXISTS" statement naming the
// namespace table, and its "ROLLBACK TO SAVEPOINT" prefix.
func isNamespaceInsert(query string) bool {
	return strings.HasPrefix(strings.ToUpper(strings.TrimSpace(query)), "INSERT") &&
		strings.Contains(query, "iceberg_namespace_properties")
}

func isNamespaceExistsProbe(query string) bool {
	return strings.Contains(strings.ToUpper(query), "EXISTS") &&
		strings.Contains(query, "iceberg_namespace_properties")
}

func isRollbackToSavepoint(query string) bool {
	return strings.HasPrefix(strings.ToUpper(strings.TrimSpace(query)), "ROLLBACK TO SAVEPOINT")
}

func (c *pgAbortConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}

	if c.drv.aborted.Load() {
		if isRollbackToSavepoint(query) {
			c.drv.aborted.Store(false)

			return execer.ExecContext(ctx, query, args)
		}

		return nil, errEmulatedAborted
	}

	if isNamespaceInsert(query) {
		c.drv.insertAttempted.Store(true)
		switch c.drv.mode {
		case insertSucceeds:
			return execer.ExecContext(ctx, query, args)
		case failUnrelated:
			c.drv.aborted.Store(true)

			return nil, errEmulatedUnrelated
		default:
			c.drv.aborted.Store(true)

			return nil, errEmulatedUnique
		}
	}

	return execer.ExecContext(ctx, query, args)
}

func (c *pgAbortConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}

	if c.drv.aborted.Load() {
		return nil, errEmulatedAborted
	}

	// Postgres probes information_schema for schema-version detection; sqlite has
	// no such view, so answer as the V1 table this suite creates (column present).
	if strings.Contains(query, "information_schema") {
		return &boolRows{val: true}, nil
	}

	// The namespace exists on the re-check only in the unique-violation case: a
	// concurrent winner committed the row. An unrelated failure leaves it absent.
	// In the success case the insert is real, so let the probe read true persistence.
	if isNamespaceExistsProbe(query) {
		if c.drv.mode == insertSucceeds {
			return queryer.QueryContext(ctx, query, args)
		}

		return &boolRows{val: c.drv.insertAttempted.Load() && c.drv.mode == failUnique}, nil
	}

	return queryer.QueryContext(ctx, query, args)
}

func (c *pgAbortConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	beginTx, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return nil, driver.ErrBadConn
	}

	return beginTx.BeginTx(ctx, opts)
}

func (c *pgAbortConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	prepCtx, ok := c.Conn.(driver.ConnPrepareContext)
	if !ok {
		return nil, driver.ErrBadConn
	}

	return prepCtx.PrepareContext(ctx, query)
}

// boolRows is a single-row, single-column result carrying a SQL EXISTS answer.
type boolRows struct {
	val  bool
	done bool
}

func (r *boolRows) Columns() []string { return []string{"exists"} }
func (r *boolRows) Close() error      { return nil }
func (r *boolRows) Next(dest []driver.Value) error {
	// bun's Exists() scans SELECT EXISTS via QueryRowContext.Scan(&bool), so it
	// keys on the value: emit one 0/1 row, not an empty result (that is ErrNoRows).
	if r.done {
		return io.EOF
	}
	r.done = true
	if r.val {
		dest[0] = int64(1)
	} else {
		dest[0] = int64(0)
	}

	return nil
}

func (s *SqliteCatalogTestSuite) newAbortCatalog(mode insertFailure) (*sqlcat.Catalog, *pgAbortDriver) {
	base, err := sql.Open(sqliteshim.ShimName, ":memory:")
	s.Require().NoError(err)
	s.Require().NoError(base.Close())

	// drvName derives from databaseName() (unique per call); sql.Register panics
	// on a duplicate name, so this must not become a fixed string.
	drvName := "sqlite-pgabort-" + databaseName()
	drv := &pgAbortDriver{base: base.Driver(), mode: mode}
	sql.Register(drvName, drv)

	sqldb, err := sql.Open(drvName, s.catalogUri())
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = sqldb.Close() })
	// Single connection so the driver's abort state spans the pre-check and the
	// transaction that follows it.
	sqldb.SetMaxOpenConns(1)

	// Postgres dialect so the savepoint-backed recovery path runs; the driver
	// above emulates Postgres aborting the tx over an sqlite base.
	cat, err := sqlcat.NewCatalog(context.Background(), "default", sqldb, sqlcat.Postgres, iceberg.Properties{"warehouse": "file://" + s.warehouse})
	s.Require().NoError(err)

	return cat, drv
}

// dupInsertDriver emulates a dialect that rolls back only the failing statement
// (SQLite): the namespace insert trips a unique violation without poisoning the
// tx, so the re-check runs on the same tx and recovers the sentinel.
type dupInsertDriver struct {
	base            driver.Driver
	insertAttempted atomic.Bool
}

func (d *dupInsertDriver) Open(dsn string) (driver.Conn, error) {
	conn, err := d.base.Open(dsn)
	if err != nil {
		return nil, err
	}

	return &dupInsertConn{Conn: conn, drv: d}, nil
}

type dupInsertConn struct {
	driver.Conn
	drv *dupInsertDriver
}

func (c *dupInsertConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	if isNamespaceInsert(query) {
		c.drv.insertAttempted.Store(true)

		return nil, errEmulatedUnique
	}

	return execer.ExecContext(ctx, query, args)
}

func (c *dupInsertConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	// After the insert, the namespace exists on the re-check; before it, absent.
	if isNamespaceExistsProbe(query) {
		return &boolRows{val: c.drv.insertAttempted.Load()}, nil
	}

	return queryer.QueryContext(ctx, query, args)
}

func (c *dupInsertConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	beginTx, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return nil, driver.ErrBadConn
	}

	return beginTx.BeginTx(ctx, opts)
}

func (c *dupInsertConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	prepCtx, ok := c.Conn.(driver.ConnPrepareContext)
	if !ok {
		return nil, driver.ErrBadConn
	}

	return prepCtx.PrepareContext(ctx, query)
}

func (s *SqliteCatalogTestSuite) newDupCatalog() (*sqlcat.Catalog, *dupInsertDriver) {
	base, err := sql.Open(sqliteshim.ShimName, ":memory:")
	s.Require().NoError(err)
	s.Require().NoError(base.Close())

	drvName := "sqlite-dupinsert-" + databaseName()
	drv := &dupInsertDriver{base: base.Driver()}
	sql.Register(drvName, drv)

	sqldb, err := sql.Open(drvName, s.catalogUri())
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = sqldb.Close() })
	sqldb.SetMaxOpenConns(1)

	// SQLite dialect so the non-Postgres recovery branch (plain insert + re-check)
	// runs; the driver rolls back only the failing statement, so no savepoint.
	cat, err := sqlcat.NewCatalog(context.Background(), "default", sqldb, sqlcat.SQLite, iceberg.Properties{"warehouse": "file://" + s.warehouse})
	s.Require().NoError(err)

	return cat, drv
}

// Pins the non-Postgres branch: on SQLite a lost insert race recovers the
// sentinel via the re-check without a savepoint.
func (s *SqliteCatalogTestSuite) TestCreateNamespaceLosesInsertRaceSQLite() {
	namespace := table.Identifier{databaseName()}
	cat, drv := s.newDupCatalog()

	err := cat.CreateNamespace(context.Background(), namespace, nil)
	s.ErrorIs(err, catalog.ErrNamespaceAlreadyExists)
	s.Contains(err.Error(), namespace[0])
	s.True(drv.insertAttempted.Load(), "the emulated insert must have run")
}

// Exercises the Postgres savepoint happy path: SAVEPOINT -> insert -> RELEASE.
func (s *SqliteCatalogTestSuite) TestCreateNamespaceSucceedsThroughSavepoint() {
	namespace := table.Identifier{databaseName()}
	cat, drv := s.newAbortCatalog(insertSucceeds)

	ctx := context.Background()
	err := cat.CreateNamespace(ctx, namespace, nil)
	s.Require().NoError(err)
	s.True(drv.insertAttempted.Load(), "the emulated insert must have run")

	// The row must survive RELEASE SAVEPOINT; a ROLLBACK there would persist none.
	exists, err := cat.CheckNamespaceExists(ctx, namespace)
	s.Require().NoError(err)
	s.True(exists, "the namespace must persist through the savepoint commit")
}

// Emulates Postgres aborting the transaction: only passes if the savepoint let
// the re-check recover the sentinel, which SQLite alone cannot show.
func (s *SqliteCatalogTestSuite) TestCreateNamespaceLosesInsertRace() {
	namespace := table.Identifier{databaseName()}
	cat, drv := s.newAbortCatalog(failUnique)

	err := cat.CreateNamespace(context.Background(), namespace, nil)
	s.ErrorIs(err, catalog.ErrNamespaceAlreadyExists)
	s.Contains(err.Error(), namespace[0])
	s.True(drv.insertAttempted.Load(), "the emulated insert must have run")
}

// An unrelated insert failure on an absent namespace must surface its own
// error, not a misleading ErrNamespaceAlreadyExists.
func (s *SqliteCatalogTestSuite) TestCreateNamespaceInsertFailureSurfacesOriginalError() {
	namespace := table.Identifier{databaseName()}
	cat, drv := s.newAbortCatalog(failUnrelated)

	err := cat.CreateNamespace(context.Background(), namespace, nil)
	s.Error(err)
	s.NotErrorIs(err, catalog.ErrNamespaceAlreadyExists)
	s.Contains(err.Error(), "disk I/O error")
	s.True(drv.insertAttempted.Load(), "the emulated insert must have run")
}

func (s *SqliteCatalogTestSuite) TestCreateNamespaceRejectsReservedProperty() {
	tests := []struct {
		cat       *sqlcat.Catalog
		namespace table.Identifier
	}{
		{s.getCatalogMemory(), table.Identifier{databaseName()}},
		{s.getCatalogSqlite(), strings.Split(hiearchicalNamespaceName(), ".")},
	}

	ctx := context.Background()
	for _, tt := range tests {
		err := tt.cat.CreateNamespace(ctx, tt.namespace, iceberg.Properties{"exists": "false"})
		s.ErrorIs(err, iceberg.ErrInvalidArgument)
		s.ErrorContains(err, "cannot create namespace with reserved namespace property")
		s.ErrorContains(err, `"exists"`)

		_, err = tt.cat.UpdateNamespaceProperties(ctx, tt.namespace, []string{"exists"}, nil)
		s.ErrorIs(err, iceberg.ErrInvalidArgument)

		_, err = tt.cat.UpdateNamespaceProperties(ctx, tt.namespace, nil, iceberg.Properties{"exists": "false"})
		s.ErrorIs(err, iceberg.ErrInvalidArgument)

		exists, err := tt.cat.CheckNamespaceExists(ctx, tt.namespace)
		s.Require().NoError(err)
		s.False(exists)
	}
}

func (s *SqliteCatalogTestSuite) TestNamespacePropertiesCannotUpdateSentinel() {
	tests := []struct {
		name          string
		cat           *sqlcat.Catalog
		namespace     table.Identifier
		createProps   iceberg.Properties
		expectedProps iceberg.Properties
	}{
		{
			name:          "memory with user props",
			cat:           s.getCatalogMemory(),
			namespace:     table.Identifier{databaseName()},
			createProps:   iceberg.Properties{"comment": "baseline"},
			expectedProps: iceberg.Properties{"comment": "baseline"},
		},
		{
			name:          "memory sentinel only",
			cat:           s.getCatalogMemory(),
			namespace:     table.Identifier{databaseName()},
			createProps:   nil,
			expectedProps: nil,
		},
		{
			name:          "sqlite with user props",
			cat:           s.getCatalogSqlite(),
			namespace:     strings.Split(hiearchicalNamespaceName(), "."),
			createProps:   iceberg.Properties{"comment": "baseline"},
			expectedProps: iceberg.Properties{"comment": "baseline"},
		},
		{
			name:          "sqlite sentinel only",
			cat:           s.getCatalogSqlite(),
			namespace:     strings.Split(hiearchicalNamespaceName(), "."),
			createProps:   nil,
			expectedProps: nil,
		},
	}

	ctx := context.Background()
	for _, tt := range tests {
		s.Run(tt.name, func() {
			s.Require().NoError(tt.cat.CreateNamespace(ctx, tt.namespace, tt.createProps))

			_, err := tt.cat.UpdateNamespaceProperties(ctx, tt.namespace, []string{"exists"}, nil)
			s.ErrorIs(err, iceberg.ErrInvalidArgument)
			s.ErrorContains(err, "cannot remove reserved namespace property")
			s.ErrorContains(err, `"exists"`)

			_, err = tt.cat.UpdateNamespaceProperties(ctx, tt.namespace, nil, iceberg.Properties{"exists": "false"})
			s.ErrorIs(err, iceberg.ErrInvalidArgument)
			s.ErrorContains(err, "cannot update reserved namespace property")

			props, err := tt.cat.LoadNamespaceProperties(ctx, tt.namespace)
			s.Require().NoError(err)
			if len(tt.expectedProps) == 0 {
				s.Empty(props)
			} else {
				s.Equal(tt.expectedProps, props)
			}

			exists, err := tt.cat.CheckNamespaceExists(ctx, tt.namespace)
			s.Require().NoError(err)
			s.True(exists)
		})
	}
}

func (s *SqliteCatalogTestSuite) TestLoadNamespacePropertiesNonExisting() {
	catalogs := []*sqlcat.Catalog{s.getCatalogMemory(), s.getCatalogSqlite()}

	for _, cat := range catalogs {
		_, err := cat.LoadNamespaceProperties(context.Background(), table.Identifier{"does_not_exist"})
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)
	}
}

func (s *SqliteCatalogTestSuite) TestUpdateNamespaceProperties() {
	tests := []struct {
		cat       *sqlcat.Catalog
		namespace table.Identifier
	}{
		{s.getCatalogMemory(), table.Identifier{databaseName()}},
		{s.getCatalogSqlite(), strings.Split(hiearchicalNamespaceName(), ".")},
	}

	ctx := context.Background()
	for _, tt := range tests {
		warehouseLocation := "/test/location"
		testProps := iceberg.Properties{
			"comment":        "this is a test description",
			"location":       warehouseLocation,
			"test_property1": "1",
			"test_property2": "2",
			"test_property3": "3",
		}

		removals := []string{"test_property1", "test_property2", "test_property3", "should_not_be_removed"}
		updates := iceberg.Properties{
			"test_property4": "4",
			"test_property5": "5",
			"comment":        "updated test description",
		}

		s.Require().NoError(tt.cat.CreateNamespace(ctx, tt.namespace, testProps))
		updateReport, err := tt.cat.UpdateNamespaceProperties(ctx, tt.namespace, removals, updates)
		s.Require().NoError(err)

		for k := range maps.Keys(updates) {
			s.Contains(updateReport.Updated, k)
		}

		for _, k := range removals {
			if k == "should_not_be_removed" {
				s.Contains(updateReport.Missing, k)
			} else {
				s.Contains(updateReport.Removed, k)
			}
		}

		props, err := tt.cat.LoadNamespaceProperties(ctx, tt.namespace)
		s.Require().NoError(err)
		s.Equal(iceberg.Properties{
			"comment":        "updated test description",
			"location":       warehouseLocation,
			"test_property4": "4",
			"test_property5": "5",
		}, props)
	}
}

func (s *SqliteCatalogTestSuite) TestCommitTable() {
	tests := []struct {
		cat   *sqlcat.Catalog
		tblID table.Identifier
	}{
		{s.getCatalogMemory(), s.randomTableIdentifier()},
		{s.getCatalogSqlite(), s.randomHierarchicalIdentifier()},
	}

	arrSchema, err := table.SchemaToArrowSchema(tableSchemaNested, nil, false, false)
	s.Require().NoError(err)

	table, err := array.TableFromJSON(memory.DefaultAllocator, arrSchema,
		[]string{`[
		{
			"foo": "foo_string",
			"bar": 123,
			"baz": true,
			"qux": ["a", "b", "c"],
			"quux": [{"key": "gopher", "value": [
				{"key": "golang", "value": "1337"}]}],
			"location": [{"latitude": 37.7749, "longitude": -122.4194}],
			"person": {"name": "gopher", "age": 10}
		}
	]`})
	s.Require().NoError(err)
	defer table.Release()

	pqfile := filepath.Join(s.warehouse, "test_commit_table_data", "test.parquet")
	s.Require().NoError(os.MkdirAll(filepath.Dir(pqfile), 0o777))
	f, err := os.Create(pqfile)
	s.Require().NoError(err)

	s.Require().NoError(pqarrow.WriteTable(table, f, table.NumRows(),
		nil, pqarrow.DefaultWriterProps()))

	ctx := context.Background()
	for _, tt := range tests {
		ns := catalog.NamespaceFromIdent(tt.tblID)
		s.Require().NoError(tt.cat.CreateNamespace(ctx, ns, nil))

		tbl, err := tt.cat.CreateTable(ctx, tt.tblID, tableSchemaNested)
		s.Require().NoError(err)
		originalMetadataLocation := tbl.MetadataLocation()
		originalLastUpdated := tbl.Metadata().LastUpdatedMillis()

		s.EqualValues(0, internal.ParseMetadataVersion(tbl.MetadataLocation()))
		s.EqualValues(0, tbl.Metadata().CurrentSchema().ID)

		tx := tbl.NewTransaction()
		s.Require().NoError(tx.AddDataFilesByPath(ctx, []string{pqfile}, nil, false))
		updated, err := tx.Commit(ctx)
		s.Require().NoError(err)

		s.EqualValues(1, internal.ParseMetadataVersion(updated.MetadataLocation()))
		s.Greater(updated.Metadata().LastUpdatedMillis(), originalLastUpdated)
		logs := slices.Collect(updated.Metadata().PreviousFiles())
		s.Len(logs, 1)
		s.Equal(originalMetadataLocation, logs[0].MetadataFile)
		s.Equal(originalLastUpdated, logs[0].TimestampMs)
	}
}

func (s *SqliteCatalogTestSuite) TestCommitTableRejectsDuplicateFieldIDs() {
	// A schema with two fields at ID 0 would be written and then fail to load,
	// so the commit must fail and leave the table unchanged.
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	tblID := s.randomTableIdentifier()
	s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))

	tbl, err := cat.CreateTable(ctx, tblID, tableSchemaNested)
	s.Require().NoError(err)

	dup := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 0, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 0, Name: "b", Type: iceberg.PrimitiveTypes.String})
	_, _, err = cat.CommitTable(ctx, tblID, nil, []table.Update{table.NewAddSchemaUpdate(dup)})
	s.Require().ErrorIs(err, iceberg.ErrInvalidSchema)
	s.ErrorContains(err, "multiple fields for id 0: a and b")

	loaded, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Equal(tbl.MetadataLocation(), loaded.MetadataLocation())
	s.Len(loaded.Metadata().Schemas(), 1)
}

func (s *SqliteCatalogTestSuite) TestRequiredUnknownPointerDoesNotCommit() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	tblID := s.randomTableIdentifier()
	s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))

	valid := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true})
	invalid := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
		iceberg.NestedField{ID: 2, Name: "future", Type: &iceberg.UnknownType{}, Required: true},
	)
	opts := catalog.WithProperties(iceberg.Properties{"format-version": "3"})
	_, err := cat.CreateTable(ctx, tblID, invalid, opts)
	s.Require().ErrorIs(err, iceberg.ErrInvalidSchema)
	s.Require().ErrorContains(err, "must be optional")
	exists, err := cat.CheckTableExists(ctx, tblID)
	s.Require().NoError(err)
	s.False(exists)

	tbl, err := cat.CreateTable(ctx, tblID, valid, opts)
	s.Require().NoError(err)
	txn := tbl.NewTransaction()
	err = txn.UpdateSchema(true, true).AddColumn([]string{"future"}, &iceberg.UnknownType{}, "", true, nil).Commit()
	s.Require().ErrorIs(err, iceberg.ErrInvalidSchema)
	s.Require().ErrorContains(err, "must be optional")
	loaded, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Equal(tbl.MetadataLocation(), loaded.MetadataLocation())
}

func (s *SqliteCatalogTestSuite) TestV3TypePointersDoNotCommitToV2() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	opts := catalog.WithProperties(iceberg.Properties{"format-version": "2"})
	for _, tt := range []struct {
		name string
		typ  iceberg.Type
	}{
		{"timestamp_ns", &iceberg.TimestampNsType{}},
		{"timestamptz_ns", &iceberg.TimestampTzNsType{}},
		{"unknown", &iceberg.UnknownType{}},
		{"variant", &iceberg.VariantType{}},
		{"geometry", &iceberg.GeometryType{}},
		{"geography", &iceberg.GeographyType{}},
	} {
		s.Run(tt.name, func() {
			ident := s.randomTableIdentifier()
			s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(ident), nil))
			id := iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true}
			invalid := iceberg.NewSchema(0, id, iceberg.NestedField{ID: 2, Name: "future", Type: tt.typ})
			_, err := cat.CreateTable(ctx, ident, invalid, opts)
			s.Require().ErrorIs(err, iceberg.ErrInvalidSchema)
			s.Require().ErrorContains(err, "not supported until v3")
			exists, err := cat.CheckTableExists(ctx, ident)
			s.Require().NoError(err)
			s.False(exists)

			tbl, err := cat.CreateTable(ctx, ident, iceberg.NewSchema(0, id), opts)
			s.Require().NoError(err)
			txn := tbl.NewTransaction()
			err = txn.UpdateSchema(true, true).AddColumn([]string{"future"}, tt.typ, "", false, nil).Commit()
			s.Require().ErrorIs(err, iceberg.ErrInvalidSchema)
			s.Require().ErrorContains(err, "not supported until v3")
			loaded, err := cat.LoadTable(ctx, ident)
			s.Require().NoError(err)
			s.Equal(tbl.MetadataLocation(), loaded.MetadataLocation())
		})
	}
}

func (s *SqliteCatalogTestSuite) TestCommitTableWithStatisticsUpdate() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	tblID := s.randomTableIdentifier()

	s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))
	tbl, err := cat.CreateTable(ctx, tblID, tableSchemaNested)
	s.Require().NoError(err)

	_, metadataLocation, err := cat.CommitTable(ctx, tblID, nil, []table.Update{
		table.NewSetStatisticsUpdate(table.StatisticsFile{
			SnapshotID:     1,
			StatisticsPath: "file:///tmp/stats.puffin",
			BlobMetadata:   []table.BlobMetadata{},
		}),
		table.NewSetPartitionStatisticsUpdate(table.PartitionStatisticsFile{
			SnapshotID:     1,
			StatisticsPath: "file:///tmp/partition-stats.parquet",
		}),
	})
	s.Require().NoError(err)

	s.NotEqual(tbl.MetadataLocation(), metadataLocation)
	s.FileExists(strings.TrimPrefix(metadataLocation, "file://"))

	loaded, err := cat.LoadTable(ctx, tblID)
	s.Require().NoError(err)
	s.Len(slices.Collect(loaded.Metadata().Statistics()), 1)
	s.Len(slices.Collect(loaded.Metadata().PartitionStatistics()), 1)
}

func (s *SqliteCatalogTestSuite) TestCommitTableValidatesRequirementsForMissingTable() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()

	snapshotID := int64(1)
	tests := []struct {
		name string
		req  table.Requirement
	}{
		{"table UUID", table.AssertTableUUID(uuid.New())},
		{"current schema ID", table.AssertCurrentSchemaID(0)},
		{"ref snapshot ID", table.AssertRefSnapshotID(table.MainBranch, &snapshotID)},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			tblID := s.randomTableIdentifier()
			s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))
			location := "file://" + filepath.Join(s.warehouse, "requirement-check", tblID[1])

			_, _, err := cat.CommitTable(ctx, tblID, []table.Requirement{tt.req}, []table.Update{
				table.NewSetLocationUpdate(location),
			})
			s.Require().Error(err)
			s.Contains(err.Error(), "current table metadata does not exist")
		})
	}

	tblID := s.randomTableIdentifier()
	s.Require().NoError(cat.CreateNamespace(ctx, catalog.NamespaceFromIdent(tblID), nil))
	_, _, err := cat.CommitTable(ctx, tblID, []table.Requirement{table.AssertCreate()}, []table.Update{
		table.NewSetLocationUpdate("file://" + filepath.Join(s.warehouse, "create-via-commit", tblID[1])),
	})
	s.Require().NoError(err)
}

func (s *SqliteCatalogTestSuite) TestCreateView() {
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(context.Background()))

	nsName := databaseName()
	viewName := tableName()
	s.Require().NoError(db.CreateNamespace(context.Background(), []string{nsName}, nil))
	nestedNamespace := table.Identifier{nsName, "child"}
	s.Require().NoError(db.CreateNamespace(context.Background(), nestedNamespace, nil))

	viewSQL := "SELECT * FROM test_table"
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	s.Require().NoError(createTestView(context.Background(), db, []string{nsName, viewName}, schema, view.Representation{SQL: viewSQL, Dialect: "spark"}, nil))
	s.Require().NoError(createTestView(context.Background(), db, append(nestedNamespace, viewName), schema, view.Representation{SQL: viewSQL, Dialect: "spark"}, nil))

	exists, err := db.CheckViewExists(context.Background(), []string{nsName, viewName})
	s.Require().NoError(err)
	s.True(exists)

	foundNested := false
	for identifier, err := range db.ListViews(context.Background(), nestedNamespace) {
		s.Require().NoError(err)
		s.Equal(append(nestedNamespace, viewName), identifier)
		foundNested = true
	}
	s.True(foundNested)
}

func (s *SqliteCatalogTestSuite) TestCreateViewRejectsDuplicateFieldIDs() {
	// A view schema with two fields at ID 0 would be written and then fail to
	// load, so CreateView must fail and not create the view.
	ctx := context.Background()
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(ctx))

	nsName := databaseName()
	viewID := table.Identifier{nsName, tableName()}
	s.Require().NoError(db.CreateNamespace(ctx, []string{nsName}, nil))

	dup := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 0, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 0, Name: "b", Type: iceberg.PrimitiveTypes.String})
	err := createTestView(ctx, db, viewID, dup, view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil)
	s.Require().ErrorIs(err, iceberg.ErrInvalidSchema)
	s.ErrorContains(err, "multiple fields for id 0: a and b")

	exists, err := db.CheckViewExists(ctx, viewID)
	s.Require().NoError(err)
	s.False(exists)
}

func TestViewOperationsRejectInvalidIdentifiers(t *testing.T) {
	invalid := []struct {
		name       string
		identifier table.Identifier
	}{
		{name: "nil", identifier: nil},
		{name: "empty", identifier: table.Identifier{}},
		{name: "missing namespace", identifier: table.Identifier{"view"}},
		{name: "empty name", identifier: table.Identifier{"ns", ""}},
		{name: "dot name", identifier: table.Identifier{"ns", "."}},
		{name: "parent name", identifier: table.Identifier{"ns", ".."}},
		{name: "path separator", identifier: table.Identifier{"ns", "nested/view"}},
		{name: "control character", identifier: table.Identifier{"ns", "view\nname"}},
	}

	loaded, err := catalog.Load(context.Background(), "default", iceberg.Properties{
		"uri":                   ":memory:",
		sqlcat.DriverKey:        sqliteshim.ShimName,
		sqlcat.DialectKey:       string(sqlcat.SQLite),
		sqlcat.SchemaVersionKey: sqlcat.SchemaVersionV1,
		"type":                  "sql",
	})
	require.NoError(t, err)
	cat := loaded.(*sqlcat.Catalog)
	require.NoError(t, cat.CreateSQLTables(context.Background()))
	for _, err := range cat.ListViews(context.Background(), nil) {
		require.NoError(t, err, "ListViews with a nil namespace must not reject the root namespace")
	}

	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			err := createTestView(context.Background(), cat, test.identifier, nil, view.Representation{SQL: "", Dialect: "spark"}, nil)
			assert.ErrorIs(t, err, catalog.ErrNoSuchView)

			_, err = cat.CheckViewExists(context.Background(), test.identifier)
			assert.ErrorIs(t, err, catalog.ErrNoSuchView)

			_, err = cat.LoadView(context.Background(), test.identifier)
			assert.ErrorIs(t, err, catalog.ErrNoSuchView)
		})
	}

	t.Run("list views rejects missing namespace", func(t *testing.T) {
		yielded := false
		var gotErr error
		for _, err := range cat.ListViews(context.Background(), table.Identifier{".."}) {
			yielded = true
			gotErr = err

			break
		}

		require.True(t, yielded)
		require.ErrorIs(t, gotErr, catalog.ErrNoSuchNamespace)
	})
}

func (s *SqliteCatalogTestSuite) TestCreateTableConflictsWithView() {
	ctx := context.Background()
	db := s.getCatalogSqlite()
	identifier := s.randomTableIdentifier()
	s.Require().NoError(db.CreateNamespace(ctx, catalog.NamespaceFromIdent(identifier), nil))
	s.Require().NoError(createTestView(ctx, db, identifier, tableSchemaNested, view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil))

	metadataDir := filepath.Join(s.warehouse, identifier[0]+".db", identifier[1], "metadata")
	before, err := os.ReadDir(metadataDir)
	s.Require().NoError(err)

	_, err = db.CreateTable(ctx, identifier, tableSchemaNested)
	s.ErrorIs(err, catalog.ErrViewAlreadyExists)

	after, err := os.ReadDir(metadataDir)
	s.Require().NoError(err)
	s.Len(after, len(before))
}

func (s *SqliteCatalogTestSuite) TestCreateViewConflictsWithTable() {
	ctx := context.Background()
	db := s.getCatalogSqlite()
	identifier := s.randomTableIdentifier()
	s.Require().NoError(db.CreateNamespace(ctx, catalog.NamespaceFromIdent(identifier), nil))
	_, err := db.CreateTable(ctx, identifier, tableSchemaNested)
	s.Require().NoError(err)

	metadataDir := filepath.Join(s.warehouse, identifier[0]+".db", identifier[1], "metadata")
	before, err := os.ReadDir(metadataDir)
	s.Require().NoError(err)

	err = createTestView(ctx, db, identifier, tableSchemaNested, view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil)
	s.ErrorIs(err, catalog.ErrTableAlreadyExists)

	after, err := os.ReadDir(metadataDir)
	s.Require().NoError(err)
	s.Len(after, len(before))
}

func (s *SqliteCatalogTestSuite) TestConcurrentTableViewCollisionReturnsCatalogSentinel() {
	ctx := context.Background()
	sqlDB := s.getDB()
	_, err := sqlDB.Exec("PRAGMA journal_mode=WAL")
	s.Require().NoError(err)
	s.Require().NoError(sqlDB.Close())

	db := s.getCatalogSqlite()
	identifier := s.randomTableIdentifier()
	s.Require().NoError(db.CreateNamespace(ctx, catalog.NamespaceFromIdent(identifier), nil))

	type createResult struct {
		objectType string
		err        error
	}
	start := make(chan struct{})
	results := make(chan createResult, 2)
	go func() {
		<-start
		_, err := db.CreateTable(ctx, identifier, tableSchemaNested)
		results <- createResult{objectType: sqlcat.TableType, err: err}
	}()
	go func() {
		<-start
		err := createTestView(ctx, db, identifier, tableSchemaNested, view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil)
		results <- createResult{objectType: sqlcat.ViewType, err: err}
	}()
	close(start)

	first, second := <-results, <-results
	s.Require().NotEqual(first.err == nil, second.err == nil,
		"expected exactly one concurrent create to succeed; table/view results: %v / %v", first.err, second.err)
	if first.err != nil {
		first, second = second, first
	}
	s.Require().NoError(first.err)
	if first.objectType == sqlcat.TableType {
		s.ErrorIs(second.err, catalog.ErrTableAlreadyExists)
	} else {
		s.ErrorIs(second.err, catalog.ErrViewAlreadyExists)
	}
}

// TestConcurrentTableViewCollisionUnderLockContention pins the lock-retry budget in
// retrySerializableWriteTx. SQLite serializes writers and reports a lock conflict on
// upgrade immediately, without consulting the busy handler, so the losing create only
// observes the catalog-level collision once the winner commits. Holding the write lock
// for longer than the retry budget used to surface SQLITE_BUSY to the caller instead of
// ErrTableAlreadyExists/ErrViewAlreadyExists.
func (s *SqliteCatalogTestSuite) TestConcurrentTableViewCollisionUnderLockContention() {
	// Longer than the former 30ms budget. Attempts fire at 0/10/30/70/150/310ms,
	// so a 50ms hold is contended through attempt 3 (70ms) and leaves attempts 4
	// and 5 for the loser to observe the committed winner; the hold would have to
	// drift past 150ms before the collision could land on the last attempt.
	const holdWriteLockFor = 50 * time.Millisecond

	ctx := context.Background()
	sqlDB := s.getDB()
	_, err := sqlDB.Exec("PRAGMA journal_mode=WAL")
	s.Require().NoError(err)
	_, err = sqlDB.Exec("CREATE TABLE IF NOT EXISTS lock_holder(x)")
	s.Require().NoError(err)
	s.Require().NoError(sqlDB.Close())

	db := s.getCatalogSqlite()
	identifier := s.randomTableIdentifier()
	s.Require().NoError(db.CreateNamespace(ctx, catalog.NamespaceFromIdent(identifier), nil))

	// Hold the database-wide write lock so both creates begin while contended.
	holder := s.getDB()
	tx, err := holder.BeginTx(ctx, nil)
	s.Require().NoError(err)
	_, err = tx.ExecContext(ctx, "INSERT INTO lock_holder VALUES (1)")
	s.Require().NoError(err)

	released := make(chan struct{})
	time.AfterFunc(holdWriteLockFor, func() {
		_ = tx.Rollback()
		_ = holder.Close()
		close(released)
	})

	type createResult struct {
		objectType string
		err        error
	}
	start := make(chan struct{})
	results := make(chan createResult, 2)
	go func() {
		<-start
		_, err := db.CreateTable(ctx, identifier, tableSchemaNested)
		results <- createResult{objectType: sqlcat.TableType, err: err}
	}()
	go func() {
		<-start
		err := createTestView(ctx, db, identifier, tableSchemaNested, view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil)
		results <- createResult{objectType: sqlcat.ViewType, err: err}
	}()
	close(start)

	first, second := <-results, <-results
	<-released

	s.Require().NotEqual(first.err == nil, second.err == nil,
		"expected exactly one concurrent create to succeed; table/view results: %v / %v", first.err, second.err)
	if first.err != nil {
		first, second = second, first
	}
	s.Require().NoError(first.err)
	if first.objectType == sqlcat.TableType {
		s.ErrorIs(second.err, catalog.ErrTableAlreadyExists)
	} else {
		s.ErrorIs(second.err, catalog.ErrViewAlreadyExists)
	}
}

// TestCreateWaitsOnBusyTimeoutWhileWriteLockHeld pins that SQLite write transactions
// queue on the DSN's busy_timeout. A write transaction that reads before it writes
// cannot wait for the write lock: SQLite skips the busy handler for that upgrade and
// returns SQLITE_BUSY at once. The lock is held for longer than the whole lock-retry
// budget in retrySerializableWriteTx, so only a create that waits on busy_timeout can
// succeed.
func (s *SqliteCatalogTestSuite) TestCreateWaitsOnBusyTimeoutWhileWriteLockHeld() {
	const holdWriteLockFor = 500 * time.Millisecond

	tests := []struct {
		name   string
		create func(context.Context, *sqlcat.Catalog, table.Identifier) error
	}{
		{
			name: "table",
			create: func(ctx context.Context, cat *sqlcat.Catalog, identifier table.Identifier) error {
				_, err := cat.CreateTable(ctx, identifier, tableSchemaNested)

				return err
			},
		},
		{
			name: "view",
			create: func(ctx context.Context, cat *sqlcat.Catalog, identifier table.Identifier) error {
				return createTestView(ctx, cat, identifier, tableSchemaNested, view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil)
			},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			ctx := context.Background()
			sqlDB := s.getDB()
			_, err := sqlDB.Exec("PRAGMA journal_mode=WAL")
			s.Require().NoError(err)
			_, err = sqlDB.Exec("CREATE TABLE IF NOT EXISTS lock_holder(x)")
			s.Require().NoError(err)
			s.Require().NoError(sqlDB.Close())

			cat, err := catalog.Load(ctx, "default", iceberg.Properties{
				"uri":             s.catalogURIWithBusyTimeout(5 * time.Second),
				sqlcat.DriverKey:  sqliteshim.ShimName,
				sqlcat.DialectKey: string(sqlcat.SQLite),
				"type":            "sql",
				"warehouse":       "file://" + s.warehouse,
			})
			s.Require().NoError(err)
			db := cat.(*sqlcat.Catalog)
			identifier := s.randomTableIdentifier()
			s.Require().NoError(db.CreateNamespace(ctx, catalog.NamespaceFromIdent(identifier), nil))

			holder := s.getDB()
			tx, err := holder.BeginTx(ctx, nil)
			s.Require().NoError(err)
			_, err = tx.ExecContext(ctx, "INSERT INTO lock_holder VALUES (1)")
			s.Require().NoError(err)

			released := make(chan struct{})
			time.AfterFunc(holdWriteLockFor, func() {
				_ = tx.Rollback()
				_ = holder.Close()
				close(released)
			})

			s.Require().NoError(tt.create(ctx, db, identifier))
			<-released
		})
	}
}

// TestCreateFailsAfterOneBusyTimeoutWhileWriteLockHeld pins that a write lock SQLite
// did not grant within busy_timeout is returned, not retried: retrying would wait
// busy_timeout once per attempt in retrySerializableWriteTx.
func (s *SqliteCatalogTestSuite) TestCreateFailsAfterOneBusyTimeoutWhileWriteLockHeld() {
	const busyTimeout = 500 * time.Millisecond

	ctx := context.Background()
	sqlDB := s.getDB()
	_, err := sqlDB.Exec("PRAGMA journal_mode=WAL")
	s.Require().NoError(err)
	_, err = sqlDB.Exec("CREATE TABLE IF NOT EXISTS lock_holder(x)")
	s.Require().NoError(err)
	s.Require().NoError(sqlDB.Close())

	cat, err := catalog.Load(ctx, "default", iceberg.Properties{
		"uri":             s.catalogURIWithBusyTimeout(busyTimeout),
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: string(sqlcat.SQLite),
		"type":            "sql",
		"warehouse":       "file://" + s.warehouse,
	})
	s.Require().NoError(err)
	db := cat.(*sqlcat.Catalog)
	identifier := s.randomTableIdentifier()
	s.Require().NoError(db.CreateNamespace(ctx, catalog.NamespaceFromIdent(identifier), nil))

	holder := s.getDB()
	defer holder.Close()
	tx, err := holder.BeginTx(ctx, nil)
	s.Require().NoError(err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, "INSERT INTO lock_holder VALUES (1)")
	s.Require().NoError(err)

	start := time.Now()
	_, err = db.CreateTable(ctx, identifier, tableSchemaNested)
	elapsed := time.Since(start)

	s.Require().ErrorContains(err, "within busy_timeout")
	// One wait is busy_timeout; a retried one would be six of them plus backoff.
	s.Less(elapsed, 3*busyTimeout, "create waited %v", elapsed)
}

func (s *SqliteCatalogTestSuite) TestCreateRemovesMetadataIfCatalogInsertFails() {
	ctx := context.Background()
	db := s.getCatalogSqlite()

	sqlDB := s.getDB()
	defer sqlDB.Close()
	_, err := sqlDB.Exec(`
		CREATE TRIGGER fail_catalog_insert
		BEFORE INSERT ON iceberg_tables
		BEGIN
			SELECT RAISE(FAIL, 'forced insert failure');
		END
	`)
	s.Require().NoError(err)

	tests := []struct {
		name   string
		create func(table.Identifier) error
	}{
		{
			name: "table",
			create: func(identifier table.Identifier) error {
				_, err := db.CreateTable(ctx, identifier, tableSchemaNested)

				return err
			},
		},
		{
			name: "view",
			create: func(identifier table.Identifier) error {
				return createTestView(ctx, db, identifier, tableSchemaNested, view.Representation{SQL: "SELECT 1", Dialect: "spark"}, nil)
			},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			identifier := s.randomTableIdentifier()
			s.Require().NoError(db.CreateNamespace(ctx, catalog.NamespaceFromIdent(identifier), nil))
			s.Require().Error(tt.create(identifier))

			metadataDir := filepath.Join(s.warehouse, identifier[0]+".db", identifier[1], "metadata")
			entries, err := os.ReadDir(metadataDir)
			s.Require().NoError(err)
			s.Empty(entries)
		})
	}
}

func (s *SqliteCatalogTestSuite) TestDropView() {
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(context.Background()))

	nsName := databaseName()
	viewName := tableName()
	s.Require().NoError(db.CreateNamespace(context.Background(), []string{nsName}, nil))

	viewSQL := "SELECT * FROM test_table"
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	s.Require().NoError(createTestView(context.Background(), db, []string{nsName, viewName}, schema, view.Representation{SQL: viewSQL, Dialect: "spark"}, nil))

	exists, err := db.CheckViewExists(context.Background(), []string{nsName, viewName})
	s.Require().NoError(err)
	s.True(exists)

	s.Require().NoError(db.DropView(context.Background(), []string{nsName, viewName}))

	exists, err = db.CheckViewExists(context.Background(), []string{nsName, viewName})
	s.Require().NoError(err)
	s.False(exists)

	err = db.DropView(context.Background(), []string{nsName, "nonexistent"})
	s.Error(err)
	s.ErrorIs(err, catalog.ErrNoSuchView)
}

func (s *SqliteCatalogTestSuite) TestDropViewRemovesLegacyInvalidView() {
	ctx := context.Background()
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(ctx))

	nsName := databaseName()
	viewName := "nested/view"
	s.Require().NoError(db.CreateNamespace(ctx, []string{nsName}, nil))

	sqldb := s.getDB()
	defer sqldb.Close()

	_, err := sqldb.ExecContext(ctx,
		`INSERT INTO iceberg_tables `+
			`(catalog_name, table_namespace, table_name, iceberg_type) VALUES (?, ?, ?, ?)`,
		db.Name(), nsName, viewName, sqlcat.ViewType,
	)
	s.Require().NoError(err)

	s.Require().NoError(db.DropView(ctx, table.Identifier{nsName, viewName}))

	var count int
	s.Require().NoError(sqldb.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM iceberg_tables `+
			`WHERE catalog_name = ? AND table_namespace = ? AND table_name = ? AND iceberg_type = ?`,
		db.Name(), nsName, viewName, sqlcat.ViewType,
	).Scan(&count))
	s.Zero(count)
}

func (s *SqliteCatalogTestSuite) TestDropViewWithDuplicateFieldIDs() {
	// Older releases could write a view whose schema has two fields at ID 0.
	// Such a view no longer loads, but DropView must still remove it, so it
	// can be recreated.
	ctx := context.Background()
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(ctx))

	nsName := databaseName()
	viewID := table.Identifier{nsName, tableName()}
	s.Require().NoError(db.CreateNamespace(ctx, []string{nsName}, nil))

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.String})
	version := &view.Version{Representations: []view.Representation{
		view.NewRepresentation(view.Representation{SQL: "SELECT 1", Dialect: "spark"}),
	}}
	created, err := db.CreateView(ctx, viewID, version, sc)
	s.Require().NoError(err)

	// Rewrite the metadata file so both fields have ID 0.
	path := strings.TrimPrefix(created.MetadataLocation(), "file://")
	data, err := os.ReadFile(path)
	s.Require().NoError(err)
	bad := strings.Replace(string(data), `"id":1,"name":"a"`, `"id":0,"name":"a"`, 1)
	bad = strings.Replace(bad, `"id":2,"name":"b"`, `"id":0,"name":"b"`, 1)
	s.Require().NotEqual(string(data), bad)
	s.Require().NoError(os.WriteFile(path, []byte(bad), 0o644))

	_, err = db.LoadView(ctx, viewID)
	s.Require().ErrorIs(err, iceberg.ErrInvalidSchema)

	s.Require().NoError(db.DropView(ctx, viewID))
	exists, err := db.CheckViewExists(ctx, viewID)
	s.Require().NoError(err)
	s.False(exists)
}

func (s *SqliteCatalogTestSuite) TestDropViewWithInvalidMetadataLocation() {
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(context.Background()))

	nsName := databaseName()
	viewName := tableName()
	s.Require().NoError(db.CreateNamespace(context.Background(), []string{nsName}, nil))

	viewSQL := "SELECT * FROM test_table"
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	s.Require().NoError(createTestView(context.Background(), db, []string{nsName, viewName}, schema, view.Representation{SQL: viewSQL, Dialect: "spark"}, nil))

	// Manually update the metadata location to a URL with an unsupported scheme
	// This will cause io.LoadFS to fail with "IO for file '...' not implemented"
	sqldb := s.getDB()
	defer sqldb.Close()

	_, err := sqldb.Exec(
		"UPDATE iceberg_tables SET metadata_location = ? WHERE table_namespace = ? AND table_name = ?",
		"unsupported-scheme://bucket/metadata.json",
		nsName,
		viewName,
	)
	s.Require().NoError(err)

	// DropView should return an error when io.LoadFS fails
	err = db.DropView(context.Background(), []string{nsName, viewName})
	s.Error(err, "DropView should return an error when LoadFS fails for invalid metadata location")
}

func (s *SqliteCatalogTestSuite) TestCheckViewExists() {
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(context.Background()))

	nsName := databaseName()
	viewName := tableName()
	s.Require().NoError(db.CreateNamespace(context.Background(), []string{nsName}, nil))

	exists, err := db.CheckViewExists(context.Background(), []string{nsName, viewName})
	s.Require().NoError(err)
	s.False(exists)

	viewSQL := "SELECT * FROM test_table"
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	s.Require().NoError(createTestView(context.Background(), db, []string{nsName, viewName}, schema, view.Representation{SQL: viewSQL, Dialect: "spark"}, nil))

	exists, err = db.CheckViewExists(context.Background(), []string{nsName, viewName})
	s.Require().NoError(err)
	s.True(exists)
}

func (s *SqliteCatalogTestSuite) TestListViews() {
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(context.Background()))

	nsName := databaseName()
	s.Require().NoError(db.CreateNamespace(context.Background(), []string{nsName}, nil))

	viewNames := []string{tableName(), tableName(), tableName()}
	for _, viewName := range viewNames {
		viewSQL := "SELECT * FROM test_table"
		schema := iceberg.NewSchema(1, iceberg.NestedField{
			ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
		})
		s.Require().NoError(createTestView(context.Background(), db, []string{nsName, viewName}, schema, view.Representation{SQL: viewSQL, Dialect: "spark"}, nil))
	}

	var foundViews []table.Identifier
	viewsIter := db.ListViews(context.Background(), []string{nsName})
	for view, err := range viewsIter {
		s.Require().NoError(err)
		foundViews = append(foundViews, view)
	}

	s.Require().Len(foundViews, len(viewNames))
	for _, view := range foundViews {
		s.Equal(nsName, view[0])
		s.Contains(viewNames, view[1])
	}

	viewsIter = db.ListViews(context.Background(), []string{"nonexistent"})
	yielded := false
	for _, err := range viewsIter {
		yielded = true
		s.Error(err)
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)

		break
	}
	s.Require().True(yielded)

	viewsIter = db.ListViews(context.Background(), []string{".."})
	yielded = false
	for _, err := range viewsIter {
		yielded = true
		s.ErrorIs(err, catalog.ErrNoSuchNamespace)

		break
	}
	s.Require().True(yielded)
}

func (s *SqliteCatalogTestSuite) TestLoadView() {
	db := s.getCatalogSqlite()
	s.Require().NoError(db.CreateSQLTables(context.Background()))

	nsName := databaseName()
	viewName := tableName()
	s.Require().NoError(db.CreateNamespace(context.Background(), []string{nsName}, nil))

	viewSQL := "SELECT * FROM test_table"
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	props := iceberg.Properties{
		"comment": "Test view",
		"owner":   "test-user",
	}
	s.Require().NoError(createTestView(context.Background(), db, []string{nsName, viewName}, schema, view.Representation{SQL: viewSQL, Dialect: "spark"}, props))

	viewInfo, err := db.LoadView(context.Background(), []string{nsName, viewName})
	s.Require().NoError(err)

	s.Equal(1, viewInfo.Metadata().FormatVersion())
	s.Contains(viewInfo.Properties(), "comment")
	s.Equal("Test view", viewInfo.Properties()["comment"])

	_, err = db.LoadView(context.Background(), []string{nsName, "nonexistent"})
	s.Error(err)
	s.ErrorIs(err, catalog.ErrNoSuchView)
}

func TestSqlCatalog(t *testing.T) {
	suite.Run(t, new(SqliteCatalogTestSuite))
}

func createTestView(ctx context.Context, cat *sqlcat.Catalog, identifier table.Identifier, schema *iceberg.Schema, representation view.Representation, props iceberg.Properties) error {
	version := &view.Version{Representations: []view.Representation{view.NewRepresentation(representation)}}
	_, err := cat.CreateView(ctx, identifier, version, schema, catalog.WithViewProperties(props))

	return err
}

func (s *SqliteCatalogTestSuite) TestViewCatalogVersionAndOptions() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	id := table.Identifier{databaseName(), "view"}
	s.Require().NoError(cat.CreateNamespace(ctx, id[:1], nil))
	version, err := view.NewVersion(7, 1, []view.Representation{
		view.NewRepresentation(view.Representation{SQL: "SELECT 1", Dialect: "spark"}),
		view.NewRepresentation(view.Representation{SQL: "SELECT 2", Dialect: "trino"}),
	}, table.Identifier{"other"}, view.WithDefaultViewCatalog("prod"), view.WithVersionSummary(view.VersionSummary{"engine-version": "1"}), view.WithTimestampMS(123456))
	s.Require().NoError(err)
	location := "file://" + filepath.Join(s.warehouse, "custom-view")
	props := iceberg.Properties{"comment": "hello"}
	var views catalog.ViewCatalog = cat
	created, err := views.CreateView(ctx, id, version, tableSchemaNested, catalog.WithViewLocation(location+"/"), catalog.WithViewProperties(props))
	s.Require().NoError(err)
	s.Equal(location, created.Location())
	s.Equal(id, created.Identifier())
	loaded, err := views.LoadView(ctx, id)
	s.Require().NoError(err)
	s.Equal(created.MetadataLocation(), loaded.MetadataLocation())
	s.Equal(props, loaded.Properties())
	got := loaded.CurrentVersion()
	s.Equal(version.Representations, got.Representations)
	s.Equal(version.DefaultNamespace, got.DefaultNamespace)
	s.Equal(version.DefaultCatalog, got.DefaultCatalog)
	s.Equal(version.Summary, got.Summary)
	s.Equal(version.TimestampMS, got.TimestampMS)
	s.Equal(int64(7), version.VersionID)
	s.Equal(int64(view.InitialVersionID), got.VersionID)
	_, err = views.CreateView(ctx, table.Identifier{id[0], "nil_version"}, nil, tableSchemaNested)
	s.ErrorIs(err, view.ErrInvalidViewMetadata)
}

func (s *SqliteCatalogTestSuite) TestCreateViewDefaultsCatalogWithoutMutatingVersion() {
	ctx := context.Background()
	cat := s.getCatalogSqlite()
	identifier := table.Identifier{databaseName(), "view"}
	s.Require().NoError(cat.CreateNamespace(ctx, identifier[:1], nil))

	version := &view.Version{
		Representations: []view.Representation{
			view.NewRepresentation(view.Representation{SQL: "SELECT 1", Dialect: "spark"}),
		},
	}
	created, err := cat.CreateView(ctx, identifier, version, tableSchemaNested)
	s.Require().NoError(err)
	s.Equal(cat.Name(), created.CurrentVersion().DefaultCatalog)
	s.Empty(version.DefaultCatalog)

	loaded, err := cat.LoadView(ctx, identifier)
	s.Require().NoError(err)
	s.Equal(cat.Name(), loaded.CurrentVersion().DefaultCatalog)
}
