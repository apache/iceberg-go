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

package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/internal"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/metrics"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/maintenance"
	"github.com/apache/iceberg-go/view"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect"
	"github.com/uptrace/bun/dialect/feature"
	"github.com/uptrace/bun/dialect/mssqldialect"
	"github.com/uptrace/bun/dialect/mysqldialect"
	"github.com/uptrace/bun/dialect/oracledialect"
	"github.com/uptrace/bun/dialect/pgdialect"
	"github.com/uptrace/bun/dialect/sqlitedialect"
	"github.com/uptrace/bun/extra/bundebug"
	"github.com/uptrace/bun/schema"
)

type SupportedDialect string

const (
	Postgres SupportedDialect = "postgres"
	MySQL    SupportedDialect = "mysql"
	SQLite   SupportedDialect = "sqlite"
	MSSQL    SupportedDialect = "mssql"
	Oracle   SupportedDialect = "oracle"
)

const encodedNamespacePrefix = "__iceberg_namespace_v1__:"

func namespaceToString(namespace table.Identifier) string {
	legacy := strings.Join(namespace, ".")
	if !strings.Contains(legacy, encodedNamespacePrefix) && !slices.ContainsFunc(namespace, func(part string) bool {
		return strings.Contains(part, ".")
	}) {
		return legacy
	}

	encoded, err := json.Marshal(namespace)
	if err != nil {
		panic(err) // table.Identifier contains only strings
	}

	return encodedNamespacePrefix + string(encoded)
}

func namespaceFromString(namespace string) (table.Identifier, error) {
	if !strings.HasPrefix(namespace, encodedNamespacePrefix) {
		return strings.Split(namespace, "."), nil
	}

	var ident table.Identifier
	if err := json.Unmarshal([]byte(strings.TrimPrefix(namespace, encodedNamespacePrefix)), &ident); err != nil ||
		len(ident) == 0 || namespaceToString(ident) != namespace {
		// Before encoded namespaces existed, the prefix was valid ordinary
		// namespace text. Only canonical, non-empty encodings claim the marker.
		return strings.Split(namespace, "."), nil
	}

	return ident, nil
}

func namespaceStorageKeys(namespace table.Identifier) []string {
	primary := namespaceToString(namespace)
	legacy := strings.Join(namespace, ".")
	if primary == legacy || slices.ContainsFunc(namespace, func(part string) bool {
		return strings.Contains(part, ".")
	}) {
		return []string{primary}
	}

	// Only marker collisions get a legacy fallback. Dotted components must
	// never fall back because their legacy key belongs to a different namespace.
	return []string{primary, legacy}
}

func namespaceDescendantPrefixes(namespace table.Identifier) []string {
	legacy := strings.Join(namespace, ".")
	prefixes := make([]string, 0, 2)
	if !slices.ContainsFunc(namespace, func(part string) bool { return strings.Contains(part, ".") }) {
		prefixes = append(prefixes, legacy+".")
	}

	encoded, err := json.Marshal(namespace)
	if err != nil {
		panic(err) // table.Identifier contains only strings
	}
	prefixes = append(prefixes, encodedNamespacePrefix+string(encoded[:len(encoded)-1])+",")

	return prefixes
}

func namespaceLikePrefix(prefix string) string {
	return strings.NewReplacer("!", "!!", "%", "!%", "_", "!_").Replace(prefix) + "%"
}

func whereNamespaceDescendant(query *bun.SelectQuery, column string, namespace table.Identifier) *bun.SelectQuery {
	return query.WhereGroup(" AND ", func(query *bun.SelectQuery) *bun.SelectQuery {
		for _, prefix := range namespaceDescendantPrefixes(namespace) {
			query = query.WhereOr("? LIKE ? ESCAPE '!'", bun.Ident(column), namespaceLikePrefix(prefix))
		}

		return query
	})
}

const (
	DialectKey           = "sql.dialect"
	DriverKey            = "sql.driver"
	initCatalogTablesKey = "init_catalog_tables"

	// SchemaVersionKey opts in to migrating a legacy V0 catalog (one that lacks
	// the iceberg_type column) up to the V1 schema.
	//
	// When set to SchemaVersionV1 the catalog issues the one-way ALTER TABLE
	// that adds the iceberg_type column; otherwise it stays on V0 and emits
	// column-free queries that never reference iceberg_type.
	SchemaVersionKey = "jdbc.schema-version"
)

const (
	SchemaVersionV1 = "V1"
)

// schemaVer tracks which physical layout of the iceberg_tables table the catalog is operating against.
//
// schemaV1 has the iceberg_type column. schemaV0 is the legacy JDBC default that lacks the column entirely.
// Queries against a V0 catalog must never reference iceberg_type.
//
// The zero value is schemaV0
type schemaVer int

const (
	schemaV0 schemaVer = iota
	schemaV1
)

var v0WarnOnce sync.Once

var errViewsUnsupportedOnV0 = fmt.Errorf(
	"views are not supported on a legacy V0 catalog schema (no iceberg_type column); "+
		"migrate to V1 by setting %q=%q", SchemaVersionKey, SchemaVersionV1)

const (
	TableType = "TABLE"
	ViewType  = "VIEW"
)

func init() {
	catalog.MustRegister("sql", catalog.IORegistryRegistrarFunc(func(ctx context.Context, name string, p iceberg.Properties, registry *io.Registry) (c catalog.Catalog, err error) {
		driver, ok := p[DriverKey]
		if !ok {
			return nil, errors.New("must provide driver to pass to sql.Open")
		}

		dialect := strings.ToLower(p[DialectKey])
		if dialect == "" {
			return nil, errors.New("must provide sql dialect to use")
		}

		uri := strings.TrimPrefix(p.Get("uri", ""), "sql://")
		sqldb, err := sql.Open(driver, uri)
		if err != nil {
			return nil, err
		}

		// Here, name is the loader-supplied catalog name and is persisted as the
		// catalog_name partition key on every row in the iceberg_tables and iceberg_namespace_properties.
		cat, err := NewCatalog(ctx, name, sqldb, SupportedDialect(dialect), p, WithIORegistry(registry))
		if err != nil {
			_ = sqldb.Close()

			return nil, err
		}

		// This registrar opened sqldb itself, so nobody else holds the handle;
		// Close must release its connection pool. NewCatalog leaves ownsDB false
		// for caller-supplied handles, which stay owned by the caller.
		cat.ownsDB = true

		return cat, nil
	}))
}

var (
	_ catalog.Catalog              = (*Catalog)(nil)
	_ catalog.ViewCatalog          = (*Catalog)(nil)
	_ catalog.RenamableViewCatalog = (*Catalog)(nil)
)

const namespaceExistsProperty = "exists"

var (
	minimalNamespaceProps = iceberg.Properties{namespaceExistsProperty: "true"}

	dialects  = map[SupportedDialect]schema.Dialect{}
	dialectMx sync.Mutex
)

func isReservedNamespaceProperty(key string) bool {
	return key == namespaceExistsProperty
}

func createDialect(d SupportedDialect) (schema.Dialect, error) {
	switch d {
	case Postgres:
		return pgdialect.New(), nil
	case MySQL:
		return mysqldialect.New(), nil
	case SQLite:
		return sqlitedialect.New(), nil
	case MSSQL:
		return mssqldialect.New(), nil
	case Oracle:
		return oracledialect.New(), nil
	default:
		return nil, fmt.Errorf("unsupported sql dialect: %q", d)
	}
}

func getDialect(d SupportedDialect) (schema.Dialect, error) {
	dialectMx.Lock()
	defer dialectMx.Unlock()
	ret, ok := dialects[d]
	if !ok {
		var err error
		ret, err = createDialect(d)
		if err != nil {
			return nil, err
		}
		dialects[d] = ret
	}

	return ret, nil
}

type sqlIcebergTable struct {
	bun.BaseModel `bun:"table:iceberg_tables"`

	CatalogName              string         `bun:",pk"`
	TableNamespace           string         `bun:",pk"`
	TableName                string         `bun:",pk"`
	IcebergType              sql.NullString // TableType, ViewType, or NULL for legacy V0 rows
	MetadataLocation         sql.NullString
	PreviousMetadataLocation sql.NullString
}

type sqlIcebergNamespaceProps struct {
	bun.BaseModel `bun:"table:iceberg_namespace_properties"`

	CatalogName   string `bun:",pk"`
	Namespace     string `bun:",pk"`
	PropertyKey   string `bun:",pk"`
	PropertyValue sql.NullString
}

func withReadTx[R any](ctx context.Context, db *bun.DB, fn func(context.Context, bun.Tx) (R, error)) (result R, err error) {
	err = db.RunInTx(ctx, &sql.TxOptions{ReadOnly: true}, func(ctx context.Context, tx bun.Tx) error {
		result, err = fn(ctx, tx)

		return err
	})

	return result, err
}

func withWriteTx(ctx context.Context, db *bun.DB, fn func(context.Context, bun.Tx) error) error {
	return runWriteTx(ctx, db, &sql.TxOptions{Isolation: sql.LevelDefault}, fn)
}

// runWriteTx runs fn in a write transaction. On SQLite it runs on a dedicated pooled
// connection whose busy_timeout it caps to ctx's deadline for the transaction and then
// restores, and it takes the write lock before fn reads anything.
func runWriteTx(ctx context.Context, db *bun.DB, opts *sql.TxOptions, fn func(context.Context, bun.Tx) error) error {
	if db.Dialect().Name() != dialect.SQLite {
		return db.RunInTx(ctx, opts, fn)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	capped, restore, err := capSQLiteBusyTimeout(ctx, conn)
	if err != nil {
		return err
	}
	defer restore()

	return conn.RunInTx(ctx, opts, func(ctx context.Context, tx bun.Tx) error {
		if err := lockSQLiteForWrite(ctx, tx, capped); err != nil {
			return err
		}

		return fn(ctx, tx)
	})
}

// lockSQLiteForWrite takes SQLite's write lock as the transaction's first statement.
//
// database/sql begins SQLite transactions as DEFERRED, so a write transaction that
// reads first holds a read snapshot when its first write asks for the write lock.
// SQLite does not consult the busy handler for that upgrade: it returns SQLITE_BUSY
// at once, whatever busy_timeout the connection sets. A write that matches no rows,
// issued before any read, requests the lock from no transaction, which is the one case
// where SQLite waits on the busy handler. Writers then queue on busy_timeout instead of
// failing fast, and the reads that follow see the latest committed state.
//
// The statement takes the lock even when the transaction goes on to return a sentinel
// without writing, such as an identifier that already exists, so those paths wait for
// a concurrent writer too.
//
// capped reports that busy_timeout was lowered to ctx's deadline, so a lock timeout
// means the deadline ended the wait even if ctx has not yet noticed: busy_timeout is
// whole milliseconds and can run out just before the deadline does.
func lockSQLiteForWrite(ctx context.Context, tx bun.Tx, capped bool) error {
	// The statement writes no rows; issuing it takes the write lock.
	_, err := tx.NewUpdate().Model((*sqlIcebergTable)(nil)).
		Set("catalog_name = catalog_name").Where("0").Exec(ctx)

	return classifySQLiteLockError(ctx, err, capped, func() int64 {
		// Read only now, so an uncontended transaction does not pay for it. A
		// failed read counts as no busy_timeout, which keeps the error retryable.
		var busyTimeout int64
		_ = tx.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout)

		return busyTimeout
	})
}

// classifySQLiteLockError turns the lock statement's error into what the
// transaction should do. busyTimeout returns the connection's busy_timeout in
// milliseconds and is called only for a lock SQLite may have waited on.
func classifySQLiteLockError(ctx context.Context, err error, capped bool, busyTimeout func() int64) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil, capped && isSQLiteBusyError(err):
		// mattn reports a lock timeout here even when ctx's deadline ended the
		// wait; keep the context error so callers can match it.
		cause := context.Cause(ctx)
		if cause == nil {
			cause = context.DeadlineExceeded
		}

		return fmt.Errorf("failed to acquire sqlite write lock: %w", errors.Join(cause, err))
	case isSQLiteReadOnlyError(err):
		// Nothing can be written, so there is no lock to take and no upgrade to
		// protect. Carry on without it: reads still return the catalog sentinels,
		// such as an identifier that already exists, and a real write fails with
		// the driver's own read-only error.
		return nil
	case isSQLiteBusyError(err) && busyTimeout() > 0:
		return &sqliteLockWaitError{err: err}
	default:
		// This includes a shared-cache table lock, which SQLite reports at once
		// without consulting the busy handler; isRetryableSerializableError
		// retries it.
		return fmt.Errorf("failed to acquire sqlite write lock: %w", err)
	}
}

// capSQLiteBusyTimeout lowers conn's busy_timeout to the time remaining when ctx
// has a deadline that comes sooner, and reports whether it did. Neither driver
// interrupts the busy handler when ctx ends, so without the cap a deadline would
// wait out the full busy_timeout. A cancellation without a deadline still does.
// restore puts the connection's own busy_timeout back, or discards the connection
// if it cannot, since the pragma would otherwise outlive this call in the pool.
func capSQLiteBusyTimeout(ctx context.Context, conn bun.Conn) (bool, func(), error) {
	noRestore := func() {}
	deadline, ok := ctx.Deadline()
	if !ok {
		return false, noRestore, nil
	}

	var busyTimeout int64
	if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
		return false, noRestore, fmt.Errorf("failed to read sqlite busy_timeout: %w", err)
	}
	if busyTimeout <= 0 {
		return false, noRestore, nil
	}
	remaining := time.Until(deadline).Milliseconds()
	if remaining <= 0 {
		return false, noRestore, fmt.Errorf("failed to acquire sqlite write lock: %w", context.DeadlineExceeded)
	}
	if remaining >= busyTimeout {
		return false, noRestore, nil
	}

	if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", remaining)); err != nil {
		return false, noRestore, fmt.Errorf("failed to cap sqlite busy_timeout: %w", err)
	}
	restore := func() {
		query := fmt.Sprintf("PRAGMA busy_timeout = %d", busyTimeout)
		if _, err := conn.ExecContext(context.WithoutCancel(ctx), query); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}

	return true, restore, nil
}

// sqliteshim selects different SQLite drivers by build target; their typed error
// APIs are incompatible, but both expose the stable messages matched below.

// isSQLiteLockError reports a lock conflict of either kind.
func isSQLiteLockError(err error) bool {
	return isSQLiteBusyError(err) || strings.Contains(err.Error(), "database table is locked")
}

// isSQLiteBusyError reports SQLITE_BUSY, the lock another connection holds on the
// database file and the only one the busy handler waits on. SQLITE_LOCKED, a
// shared-cache table lock ("database table is locked"), is not one.
func isSQLiteBusyError(err error) bool {
	return strings.Contains(err.Error(), "database is locked")
}

// isSQLiteReadOnlyError reports SQLITE_READONLY: a read-only file, a mode=ro
// DSN or PRAGMA query_only.
func isSQLiteReadOnlyError(err error) bool {
	return strings.Contains(err.Error(), "readonly database")
}

// sqliteLockWaitError reports a write lock SQLite did not grant within the
// connection's busy_timeout. SQLite has already waited, so retrySerializableWriteTx
// returns it as is: retrying would multiply busy_timeout by the attempt count.
type sqliteLockWaitError struct{ err error }

func (e *sqliteLockWaitError) Error() string {
	return "failed to acquire sqlite write lock within busy_timeout: " + e.err.Error()
}

func (e *sqliteLockWaitError) Unwrap() error { return e.err }

const (
	// The retry budget has to outlast a competing writer's transaction, not just a
	// scheduling hiccup. On SQLite it applies only when the connection's busy_timeout
	// is 0, as with modernc's default: lockSQLiteForWrite then fails at once on a held
	// lock, and a losing CreateTable/CreateView observes the catalog-level conflict it
	// should report only once the winner commits. With a busy_timeout, including
	// mattn's 5000ms default, SQLite waits on the lock itself and a timeout is not
	// retried. At 3 attempts the budget was 30ms,
	// which a loaded machine exceeds, surfacing SQLITE_BUSY instead of
	// ErrTableAlreadyExists/ErrViewAlreadyExists.
	//
	// Attempts fire at 0/10/30/70/150/310ms (delay doubles per attempt), so the
	// worst case is ~310ms of waiting, and nothing when there is no contention.
	// The same budget gates retrySerializableWriteTx for every dialect that
	// isRetryableSerializableError recognises (Postgres 40001/40P01, MySQL
	// 1205/1213, ...), so changing either constant changes their worst case too.
	serializableWriteMaxAttempts = 6
	serializableWriteRetryDelay  = 10 * time.Millisecond
)

func withSerializableWriteTx(ctx context.Context, db *bun.DB, fn func(context.Context, bun.Tx) error) error {
	return retrySerializableWriteTx(ctx, func() error {
		return runWriteTx(ctx, db, &sql.TxOptions{Isolation: sql.LevelSerializable}, fn)
	})
}

func retrySerializableWriteTx(ctx context.Context, run func() error) error {
	var err error
	for attempt := range serializableWriteMaxAttempts {
		err = run()
		if err == nil || !isRetryableSerializableError(err) {
			return err
		}
		if attempt == serializableWriteMaxAttempts-1 {
			break
		}
		delay := serializableWriteRetryDelay << attempt
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()

			return context.Cause(ctx)
		case <-timer.C:
		}
	}

	return err
}

func isRetryableSerializableError(err error) bool {
	if _, ok := errors.AsType[*sqliteLockWaitError](err); ok {
		return false
	}

	var stateErr interface{ SQLState() string }
	if errors.As(err, &stateErr) {
		switch stateErr.SQLState() {
		case "40001", "40P01":
			return true
		}
	}

	if mysqlErr, ok := errors.AsType[*mysql.MySQLError](err); ok {
		switch mysqlErr.Number {
		case 1205, 1213: // lock wait timeout, deadlock
			return true
		}
	}

	msg := err.Error()

	return isSQLiteLockError(err) ||
		strings.Contains(msg, "ORA-08177") ||
		strings.Contains(msg, "ORA-00060")
}

var (
	_ catalog.Catalog             = (*Catalog)(nil)
	_ catalog.RegisterableCatalog = (*Catalog)(nil)
)

type Catalog struct {
	db            *bun.DB
	name          string
	props         iceberg.Properties
	schemaVersion schemaVer
	// reporter builds and caches the catalog's metrics reporter once, so it is
	// constructed per-catalog rather than per table load. Released by Close.
	reporter metrics.CachedReporter
	// ownsDB reports whether this catalog opened its own *sql.DB (the registrar
	// path) and must therefore close it in Close. It stays false for handles
	// supplied to NewCatalog, which remain owned by the caller.
	ownsDB bool

	ioRegistry *io.Registry
}

// isV0 reports whether the catalog is operating against a legacy V0 schema that
// lacks the iceberg_type column. Callers use this to emit column-free queries.
func (c *Catalog) isV0() bool { return c.schemaVersion == schemaV0 }

// NewCatalog creates a new sql-based catalog using the provided sql.DB handle to perform any queries.
//
// The dialect parameter determines the SQL dialect to use for query generation and must be one of the
// supported dialects, i.e. one of the exported SupportedDialect values. The separation here allows for
// the use of different drivers/databases provided they support the chosen sql dialect (e.g. if a particular
// database supports the MySQL dialect, then the database can still be used with this catalog even though
// it's not explicitly implemented).
//
// If the "init_catalog_tables" property is set to "true", then creating the catalog will also attempt to
// to verify whether the necessary tables (iceberg_tables and iceberg_namespace_properties) exist, creating
// them if they do not already exist. The table creation and schema version queries run on ctx.
//
// The environment variable ICEBERG_SQL_DEBUG can be set to automatically log the sql queries to the terminal:
// - ICEBERG_SQL_DEBUG=1 logs only failed queries
// - ICEBERG_SQL_DEBUG=2 logs all queries
//
// All interactions with the db are performed within transactions to ensure atomicity and transactional isolation
// of catalog changes.
//
// SQLite callers that allow concurrent writers should configure WAL and a busy timeout in the driver DSN so the
// settings apply to every pooled connection, for example "?_busy_timeout=5000", which both drivers sqliteshim
// selects accept. Write transactions take SQLite's write lock before they read, so concurrent writers queue for up
// to the busy timeout, or until the context's deadline if that is sooner, instead of failing with SQLITE_BUSY.
// The driver's default applies when the DSN sets none: mattn waits 5000ms, while modernc does not wait, so
// CreateTable, CreateView and the other operations that retry on a lock conflict give up after about 310ms and the
// rest fail at once. NewCatalog does not mutate connection settings on the caller-owned db.
//
// WithIORegistry selects a catalog-scoped FileIO registry. The default is the
// global registry.
func NewCatalog(ctx context.Context, name string, db *sql.DB, dialect SupportedDialect, props iceberg.Properties, opts ...Option) (*Catalog, error) {
	d, err := getDialect(dialect)
	if err != nil {
		return nil, err
	}

	var config catalogOptions
	for _, opt := range opts {
		opt(&config)
	}
	cat := &Catalog{db: bun.NewDB(db, d), name: name, props: props, ioRegistry: config.ioRegistry}

	cat.db = cat.db.WithQueryHook(bundebug.NewQueryHook(
		bundebug.WithEnabled(false),
		// ICEBERG_SQL_DEBUG=1 logs only failed queries
		// ICEBERG_SQL_DEBUG=2 log all queries
		bundebug.FromEnv("ICEBERG_SQL_DEBUG")))

	if cat.props.GetBool(initCatalogTablesKey, true) {
		if err := cat.CreateSQLTables(ctx); err != nil {
			return nil, err
		}
	}

	if err := cat.initSchemaVersion(ctx); err != nil {
		return nil, err
	}

	return cat, nil
}

func (c *Catalog) Name() string { return c.name }

func (c *Catalog) CatalogType() catalog.Type {
	return catalog.SQL
}

// Close releases the catalog's metrics reporter. When the catalog opened its own
// database handle (the registry [catalog.Load] path), Close also closes that
// handle's connection pool; a handle supplied to [NewCatalog] stays owned by the
// caller and is left open. Close is required by [catalog.Catalog].
func (c *Catalog) Close() error {
	err := c.reporter.Close()
	if c.ownsDB {
		if dbErr := c.db.Close(); dbErr != nil {
			if err == nil {
				err = dbErr
			} else {
				err = errors.Join(err, dbErr)
			}
		}
	}

	return err
}

func (c *Catalog) CreateSQLTables(ctx context.Context) error {
	_, err := c.db.NewCreateTable().Model((*sqlIcebergTable)(nil)).
		IfNotExists().Exec(ctx)
	if err != nil {
		return err
	}

	_, err = c.db.NewCreateTable().Model((*sqlIcebergNamespaceProps)(nil)).
		IfNotExists().Exec(ctx)

	return err
}

func (c *Catalog) DropSQLTables(ctx context.Context) error {
	_, err := c.db.NewDropTable().Model((*sqlIcebergTable)(nil)).
		IfExists().Exec(ctx)
	if err != nil {
		return err
	}

	_, err = c.db.NewDropTable().Model((*sqlIcebergNamespaceProps)(nil)).
		IfExists().Exec(ctx)

	return err
}

func (c *Catalog) initSchemaVersion(ctx context.Context) error {
	hasCol, err := c.icebergTypeColumnExists(ctx)
	if err != nil {
		return fmt.Errorf("detecting catalog schema version: %w", err)
	}
	if hasCol {
		c.schemaVersion = schemaV1

		return nil
	}

	tableExists, err := c.icebergTablesExists(ctx)
	if err != nil {
		return fmt.Errorf("detecting catalog schema version: %w", err)
	}
	if !tableExists {
		c.schemaVersion = schemaV1

		return nil
	}

	// legacy V0 table: only migrate when explicitly opted in.
	//
	// The comparison is intentionally case-insensitive: matching Java's JdbcCatalog
	if !strings.EqualFold(c.props.Get(SchemaVersionKey, ""), SchemaVersionV1) {
		v0WarnOnce.Do(func() {
			log.Printf("WARNING: iceberg_tables is on the legacy V0 schema (no iceberg_type column); "+
				"set %q=%q to migrate to V1. Operating in V0-compatible mode (column-free queries).",
				SchemaVersionKey, SchemaVersionV1)
		})
		c.schemaVersion = schemaV0

		return nil
	}

	return c.migrateV0ToV1(ctx)
}

func (c *Catalog) migrateV0ToV1(ctx context.Context) error {
	ddl, err := addIcebergTypeColumnDDL(c.db.Dialect().Name())
	if err != nil {
		return err
	}

	if _, err := c.db.ExecContext(ctx, ddl); err != nil {
		has, reprobeErr := c.icebergTypeColumnExists(ctx)
		if has {
			c.schemaVersion = schemaV1

			return nil
		}
		if reprobeErr != nil {
			return fmt.Errorf("migration of V0 schema failed: %w (re-probe also failed: %v)", err, reprobeErr)
		}

		return fmt.Errorf("migration of V0 schema failed: %w", err)
	}

	c.schemaVersion = schemaV1

	return nil
}

func addIcebergTypeColumnDDL(name dialect.Name) (string, error) {
	switch name {
	case dialect.PG, dialect.SQLite:
		return "ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR", nil
	case dialect.MySQL:
		return "ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(255)", nil
	case dialect.MSSQL:
		return "ALTER TABLE iceberg_tables ADD iceberg_type VARCHAR(255)", nil
	case dialect.Oracle:
		return "ALTER TABLE iceberg_tables ADD (iceberg_type VARCHAR2(255))", nil
	default:
		return "", fmt.Errorf("unsupported dialect for V0 migration: %s", name)
	}
}

func icebergTypeColumnExistsQuery(name dialect.Name) (string, error) {
	switch name {
	case dialect.PG:
		return `SELECT 1 FROM information_schema.columns
		         WHERE table_schema = current_schema()
		           AND table_name = 'iceberg_tables'
		           AND column_name = 'iceberg_type' LIMIT 1`, nil
	case dialect.MySQL:
		return `SELECT 1 FROM information_schema.columns
		         WHERE table_schema = DATABASE()
		           AND table_name = 'iceberg_tables'
		           AND column_name = 'iceberg_type' LIMIT 1`, nil
	case dialect.MSSQL:
		return `SELECT TOP 1 1 FROM information_schema.columns
		         WHERE table_schema = SCHEMA_NAME()
		           AND table_name = 'iceberg_tables'
		           AND column_name = 'iceberg_type'`, nil
	case dialect.SQLite:
		return `SELECT 1 FROM pragma_table_info('iceberg_tables')
		         WHERE name = 'iceberg_type' LIMIT 1`, nil
	case dialect.Oracle:
		return `SELECT 1 FROM user_tab_columns
		         WHERE UPPER(table_name) = 'ICEBERG_TABLES'
		           AND UPPER(column_name) = 'ICEBERG_TYPE'
		           AND ROWNUM = 1`, nil
	default:
		return "", fmt.Errorf("unsupported dialect for V0 migration: %s", name)
	}
}

func icebergTablesExistsQuery(name dialect.Name) (string, error) {
	switch name {
	case dialect.PG:
		return `SELECT 1 FROM information_schema.tables
		         WHERE table_schema = current_schema()
		           AND table_name = 'iceberg_tables' LIMIT 1`, nil
	case dialect.MySQL:
		return `SELECT 1 FROM information_schema.tables
		         WHERE table_schema = DATABASE()
		           AND table_name = 'iceberg_tables' LIMIT 1`, nil
	case dialect.MSSQL:
		return `SELECT TOP 1 1 FROM information_schema.tables
		         WHERE table_schema = SCHEMA_NAME()
		           AND table_name = 'iceberg_tables'`, nil
	case dialect.SQLite:
		return `SELECT 1 FROM sqlite_master
		         WHERE type = 'table' AND name = 'iceberg_tables' LIMIT 1`, nil
	case dialect.Oracle:
		return `SELECT 1 FROM user_tables
		         WHERE UPPER(table_name) = 'ICEBERG_TABLES' AND ROWNUM = 1`, nil
	default:
		return "", fmt.Errorf("unsupported dialect for V0 migration: %s", name)
	}
}

func (c *Catalog) icebergTypeColumnExists(ctx context.Context) (bool, error) {
	query, err := icebergTypeColumnExistsQuery(c.db.Dialect().Name())
	if err != nil {
		return false, err
	}

	return c.probeExists(ctx, query, "probing for iceberg_type column")
}

func (c *Catalog) icebergTablesExists(ctx context.Context) (bool, error) {
	query, err := icebergTablesExistsQuery(c.db.Dialect().Name())
	if err != nil {
		return false, err
	}

	return c.probeExists(ctx, query, "probing for iceberg_tables table")
}

func (c *Catalog) probeExists(ctx context.Context, query, what string) (bool, error) {
	return withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (bool, error) {
		var exists int
		if err := tx.QueryRowContext(ctx, query).Scan(&exists); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return false, nil
			}

			return false, fmt.Errorf("%s: %w", what, err)
		}

		return true, nil
	})
}

func (c *Catalog) namespaceExists(ctx context.Context, ns string) (bool, error) {
	return withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (bool, error) {
		return c.namespaceExistsInTx(ctx, tx, ns)
	})
}

func (c *Catalog) namespaceExistsInTx(ctx context.Context, tx bun.Tx, ns string) (bool, error) {
	// ColumnExpr("1") keeps the existence probe from selecting iceberg_type,
	// which would not exist on a V0 schema.
	exists, err := tx.NewSelect().Model((*sqlIcebergTable)(nil)).
		ColumnExpr("1").
		Where("catalog_name = ?", c.name).
		Where("table_namespace = ?", ns).
		Limit(1).Exists(ctx)
	if err != nil {
		return false, err
	}
	if exists {
		return true, nil
	}

	return tx.NewSelect().Model((*sqlIcebergNamespaceProps)(nil)).
		ColumnExpr("1").
		Where("catalog_name = ?", c.name).Where("namespace = ?", ns).
		Limit(1).Exists(ctx)
}

func (c *Catalog) resolveNamespaceKey(ctx context.Context, namespace table.Identifier) (string, bool, error) {
	keys := namespaceStorageKeys(namespace)
	for _, key := range keys {
		exists, err := c.namespaceExists(ctx, key)
		if err != nil {
			return "", false, err
		}
		if exists {
			return key, true, nil
		}
	}

	return keys[0], false, nil
}

func (c *Catalog) resolveNamespaceKeyInTx(ctx context.Context, tx bun.Tx, namespace table.Identifier) (string, bool, error) {
	keys := namespaceStorageKeys(namespace)
	for _, key := range keys {
		exists, err := c.namespaceExistsInTx(ctx, tx, key)
		if err != nil {
			return "", false, err
		}
		if exists {
			return key, true, nil
		}
	}

	return keys[0], false, nil
}

func (c *Catalog) namespaceKey(ctx context.Context, namespace table.Identifier) (string, error) {
	keys := namespaceStorageKeys(namespace)
	if len(keys) == 1 {
		return keys[0], nil
	}

	for _, key := range keys {
		exists, err := c.namespaceExists(ctx, key)
		if err != nil {
			return "", err
		}
		if exists {
			return key, nil
		}
	}

	return keys[0], nil
}

func checkValidNamespace(ident table.Identifier) error {
	if len(ident) < 1 {
		return fmt.Errorf("%w: empty namespace identifier", catalog.ErrNoSuchNamespace)
	}

	return nil
}

func removeUncommittedMetadata(ctx context.Context, metadataLocation string, loadFS table.FSysF) error {
	// This runs after a failed commit, which may have failed because ctx was
	// canceled, so neither the load nor the removal inherits that cancellation.
	cleanupCtx := context.WithoutCancel(ctx)
	fs, err := loadFS(cleanupCtx)
	if err != nil {
		return fmt.Errorf("failed to load filesystem while removing uncommitted metadata %s: %w", metadataLocation, err)
	}

	if err := fs.Remove(cleanupCtx, metadataLocation); err != nil {
		return fmt.Errorf("failed to remove uncommitted metadata %s: %w", metadataLocation, err)
	}

	return nil
}

func (c *Catalog) checkIdentifierAvailable(
	ctx context.Context, tx bun.Tx, namespace, name string, identifier table.Identifier,
) error {
	entry := &sqlIcebergTable{
		CatalogName:    c.name,
		TableNamespace: namespace,
		TableName:      name,
	}
	query := tx.NewSelect().Model(entry).WherePK()
	if c.isV0() {
		query = query.ExcludeColumn("iceberg_type")
	}

	err := query.Scan(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("error checking identifier availability: %w", err)
	}

	identifierName := strings.Join(identifier, ".")
	if !c.isV0() && entry.IcebergType.Valid && entry.IcebergType.String == ViewType {
		return fmt.Errorf("%w: %s", catalog.ErrViewAlreadyExists, identifierName)
	}

	return fmt.Errorf("%w: %s", catalog.ErrTableAlreadyExists, identifierName)
}

func (c *Catalog) checkIdentifierAvailableInCatalog(
	ctx context.Context, namespace, name string, identifier table.Identifier,
) error {
	return c.db.RunInTx(ctx, &sql.TxOptions{ReadOnly: true}, func(ctx context.Context, tx bun.Tx) error {
		return c.checkIdentifierAvailable(ctx, tx, namespace, name, identifier)
	})
}

func (c *Catalog) CreateTable(ctx context.Context, ident table.Identifier, sc *iceberg.Schema, opts ...catalog.CreateTableOpt) (*table.Table, error) {
	// Resolve the reporter before any mutation: this method ends in LoadTable,
	// which is where the reporter is otherwise first built, so a bad
	// metrics-reporter-impl would only surface after the row was inserted —
	// turning a successful create into a reported failure whose retry hits
	// ErrTableAlreadyExists. CachedReporter caches this for that LoadTable.
	if _, err := c.reporter.Get(c.props); err != nil {
		return nil, fmt.Errorf("failed to initialize metrics reporter: %w", err)
	}

	nsIdent := catalog.NamespaceFromIdent(ident)
	tblIdent := catalog.ObjectNameFromIdent(ident)
	ns, exists, err := c.resolveListableNamespaceKey(ctx, nsIdent)
	if err != nil {
		return nil, err
	}

	if !exists {
		return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, ns)
	}

	staged, err := internal.CreateStagedTableWithNamespaceKey(
		ctx, c.props, c.LoadNamespaceProperties, ident, ns, sc, c.ioRegistry, opts...)
	if err != nil {
		return nil, err
	}

	if err := internal.WriteMetadata(ctx, staged.Table); err != nil {
		return nil, err
	}

	err = withSerializableWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		exists, err := c.listableNamespaceExistsInTx(ctx, tx, nsIdent, ns)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, ns)
		}

		if err := c.checkIdentifierAvailable(ctx, tx, ns, tblIdent, ident); err != nil {
			return err
		}

		ins := tx.NewInsert().Model(&sqlIcebergTable{
			CatalogName:      c.name,
			TableNamespace:   ns,
			TableName:        tblIdent,
			MetadataLocation: sql.NullString{String: staged.MetadataLocation(), Valid: true},
			IcebergType:      sql.NullString{String: TableType, Valid: true},
		})
		if c.isV0() {
			ins = ins.ExcludeColumn("iceberg_type")
		}
		if _, err := ins.Exec(ctx); err != nil {
			return fmt.Errorf("failed to create table: %w", err)
		}

		return nil
	})
	if err != nil {
		if !errors.Is(err, catalog.ErrTableAlreadyExists) && !errors.Is(err, catalog.ErrViewAlreadyExists) {
			if collisionErr := c.checkIdentifierAvailableInCatalog(ctx, ns, tblIdent, ident); errors.Is(collisionErr, catalog.ErrTableAlreadyExists) ||
				errors.Is(collisionErr, catalog.ErrViewAlreadyExists) {
				err = collisionErr
			}
		}
		if cleanupErr := removeUncommittedMetadata(ctx, staged.MetadataLocation(), staged.FS); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}

		return nil, err
	}

	return c.LoadTable(ctx, ident)
}

// RegisterTable registers an existing Iceberg table in the SQL catalog using
// the provided metadata file location without writing or removing metadata.
func (c *Catalog) RegisterTable(ctx context.Context, identifier table.Identifier, metadataLocation string) (*table.Table, error) {
	if err := catalog.ValidateTableIdentifier(identifier); err != nil {
		return nil, err
	}

	// Resolve the reporter before any mutation: this method ends in LoadTable,
	// so a bad metrics-reporter-impl should fail before inserting the row.
	reporter, err := c.reporter.Get(c.props)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize metrics reporter: %w", err)
	}

	nsIdent := catalog.NamespaceFromIdent(identifier)
	tblIdent := catalog.ObjectNameFromIdent(identifier)
	ns, exists, err := c.resolveListableNamespaceKey(ctx, nsIdent)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, ns)
	}

	if err := c.checkIdentifierAvailableInCatalog(ctx, ns, tblIdent, identifier); err != nil {
		return nil, err
	}

	if _, err := table.NewFromLocation(
		ctx,
		identifier,
		metadataLocation,
		internal.LoadFSFuncWithRegistry(c.ioRegistry, c.props, metadataLocation),
		c,
		table.WithMetricsReporter(reporter),
		table.WithScanPlanningIOProperties(c.props),
	); err != nil {
		return nil, fmt.Errorf("failed to read table metadata from %s: %w", metadataLocation, err)
	}

	err = withSerializableWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		exists, err := c.listableNamespaceExistsInTx(ctx, tx, nsIdent, ns)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, ns)
		}

		if err := c.checkIdentifierAvailable(ctx, tx, ns, tblIdent, identifier); err != nil {
			return err
		}

		ins := tx.NewInsert().Model(&sqlIcebergTable{
			CatalogName:      c.name,
			TableNamespace:   ns,
			TableName:        tblIdent,
			MetadataLocation: sql.NullString{String: metadataLocation, Valid: true},
			IcebergType:      sql.NullString{String: TableType, Valid: true},
		})
		if c.isV0() {
			ins = ins.ExcludeColumn("iceberg_type")
		}
		if _, err := ins.Exec(ctx); err != nil {
			return fmt.Errorf("failed to register table: %w", err)
		}

		return nil
	})
	if err != nil {
		if !errors.Is(err, catalog.ErrTableAlreadyExists) && !errors.Is(err, catalog.ErrViewAlreadyExists) {
			if collisionErr := c.checkIdentifierAvailableInCatalog(ctx, ns, tblIdent, identifier); errors.Is(collisionErr, catalog.ErrTableAlreadyExists) ||
				errors.Is(collisionErr, catalog.ErrViewAlreadyExists) {
				err = collisionErr
			}
		}

		return nil, err
	}

	return c.LoadTable(ctx, identifier)
}

func (c *Catalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	if err := catalog.ValidateTableIdentifier(ident); err != nil {
		return nil, "", err
	}

	ns := catalog.NamespaceFromIdent(ident)
	tblName := catalog.ObjectNameFromIdent(ident)
	nsKey, err := c.namespaceKey(ctx, ns)
	if err != nil {
		return nil, "", err
	}

	current, err := c.LoadTable(ctx, ident)
	if err != nil && !errors.Is(err, catalog.ErrNoSuchTable) {
		return nil, "", err
	}

	staged, err := internal.UpdateAndStageTable(ctx, c.props, current, ident, reqs, updates, c, c.ioRegistry)
	if err != nil {
		return nil, "", err
	}

	if current != nil && staged.Metadata().Equals(current.Metadata()) {
		// no changes, do nothing
		return current.Metadata(), current.MetadataLocation(), nil
	}

	if err := internal.WriteMetadata(ctx, staged.Table); err != nil {
		return nil, "", err
	}

	commitTx := withWriteTx
	if current == nil {
		commitTx = withSerializableWriteTx
	}
	err = commitTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		if current != nil {
			// On V1, the model-driven UPDATE emits every non-PK field, writing
			// iceberg_type=TABLE; this also heals legacy NULLs on commit, and the
			// predicate treats NULL and TABLE identically. On V0 the column does
			// not exist, so it is excluded from both the SET list and the WHERE.
			upd := tx.NewUpdate().Model(&sqlIcebergTable{
				CatalogName:              c.name,
				TableNamespace:           nsKey,
				TableName:                tblName,
				IcebergType:              sql.NullString{String: TableType, Valid: true},
				MetadataLocation:         sql.NullString{Valid: true, String: staged.MetadataLocation()},
				PreviousMetadataLocation: sql.NullString{Valid: true, String: current.MetadataLocation()},
			}).WherePK().Where("metadata_location = ?", current.MetadataLocation())
			if c.isV0() {
				upd = upd.ExcludeColumn("iceberg_type")
			} else {
				upd = upd.Where("(iceberg_type = ? OR iceberg_type IS NULL)", TableType)
			}
			res, err := upd.Exec(ctx)
			if err != nil {
				return fmt.Errorf("error updating table information: %w", err)
			}

			n, err := res.RowsAffected()
			if err != nil {
				return fmt.Errorf("error updating table information: %w", err)
			}

			if n == 0 {
				// Wrap with table.ErrCommitFailed so the retry loop in
				// Table.doCommit treats this as a retryable conflict
				// (matches catalog/rest's HTTP 409 mapping).
				return fmt.Errorf("%w: table %s.%s metadata-location moved underneath us",
					table.ErrCommitFailed, strings.Join(ns, "."), tblName)
			}

			return nil
		}

		exists, err := c.listableNamespaceExistsInTx(ctx, tx, ns, nsKey)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, nsKey)
		}

		ins := tx.NewInsert().Model(&sqlIcebergTable{
			CatalogName:      c.name,
			TableNamespace:   nsKey,
			TableName:        tblName,
			IcebergType:      sql.NullString{String: TableType, Valid: true},
			MetadataLocation: sql.NullString{Valid: true, String: staged.MetadataLocation()},
		})
		if c.isV0() {
			ins = ins.ExcludeColumn("iceberg_type")
		}
		if _, err := ins.Exec(ctx); err != nil {
			return fmt.Errorf("failed to create table: %w", err)
		}

		return nil
	})
	if err != nil {
		return nil, "", err
	}

	return staged.Metadata(), staged.MetadataLocation(), nil
}

func (c *Catalog) LoadTable(ctx context.Context, identifier table.Identifier) (*table.Table, error) {
	if err := catalog.ValidateTableIdentifier(identifier); err != nil {
		return nil, err
	}

	ns := catalog.NamespaceFromIdent(identifier)
	tbl := catalog.ObjectNameFromIdent(identifier)
	nsKey, err := c.namespaceKey(ctx, ns)
	if err != nil {
		return nil, err
	}

	result, err := withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (*sqlIcebergTable, error) {
		t := new(sqlIcebergTable)
		sel := tx.NewSelect().Model(t).
			Where("catalog_name = ?", c.name).
			Where("table_namespace = ?", nsKey).
			Where("table_name = ?", tbl)
		if c.isV0() {
			sel = sel.ExcludeColumn("iceberg_type")
		} else {
			sel = sel.Where("(iceberg_type = ? OR iceberg_type IS NULL)", TableType)
		}
		err := sel.Scan(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchTable, identifier)
		}

		if err != nil {
			return nil, fmt.Errorf("error encountered loading table %s: %w", identifier, err)
		}

		return t, nil
	})
	if err != nil {
		return nil, err
	}

	if !result.MetadataLocation.Valid {
		return nil, fmt.Errorf("%w: %s, metadata location is missing", catalog.ErrNoSuchTable, identifier)
	}

	reporter, err := c.reporter.Get(c.props)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize metrics reporter: %w", err)
	}

	return table.NewFromLocation(
		ctx,
		identifier,
		result.MetadataLocation.String,
		internal.LoadFSFuncWithRegistry(c.ioRegistry, c.props, result.MetadataLocation.String),
		c,
		table.WithMetricsReporter(reporter),
		table.WithScanPlanningIOProperties(c.props),
	)
}

func (c *Catalog) DropTable(ctx context.Context, identifier table.Identifier) error {
	if err := catalog.ValidateTableIdentifier(identifier); err != nil {
		return err
	}

	ns, err := c.namespaceKey(ctx, catalog.NamespaceFromIdent(identifier))
	if err != nil {
		return err
	}
	tbl := catalog.ObjectNameFromIdent(identifier)

	return withWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		del := tx.NewDelete().Model(&sqlIcebergTable{
			CatalogName:    c.name,
			TableNamespace: ns,
			TableName:      tbl,
		}).WherePK()
		if !c.isV0() {
			del = del.Where("(iceberg_type = ? OR iceberg_type IS NULL)", TableType)
		}
		res, err := del.Exec(ctx)
		if err != nil {
			return fmt.Errorf("failed to delete table entry: %w", err)
		}

		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("error encountered when deleting table entry: %w", err)
		}

		if n == 0 {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchTable, identifier)
		}

		return nil
	})
}

func (c *Catalog) PurgeTable(ctx context.Context, identifier table.Identifier) error {
	if err := catalog.ValidateTableIdentifier(identifier); err != nil {
		return err
	}

	tbl, err := c.LoadTable(ctx, identifier)
	if err != nil {
		return err
	}

	// Drop the table entry from the catalog first
	err = c.DropTable(ctx, identifier)
	if err != nil {
		return err
	}

	// Physically delete all table files on storage best-effort
	if purgeErr := maintenance.PurgeFiles(ctx, tbl); purgeErr != nil {
		log.Printf("WARNING: dropped table %s but failed to purge files: %v", identifier, purgeErr)
	}

	return nil
}

func (c *Catalog) RenameTable(ctx context.Context, from, to table.Identifier) (*table.Table, error) {
	if err := catalog.ValidateTableIdentifier(from); err != nil {
		return nil, err
	}
	if err := catalog.ValidateTableIdentifier(to); err != nil {
		return nil, err
	}

	fromNs, err := c.namespaceKey(ctx, catalog.NamespaceFromIdent(from))
	if err != nil {
		return nil, err
	}
	fromTbl := catalog.ObjectNameFromIdent(from)

	toNs, exists, err := c.resolveListableNamespaceKey(ctx, catalog.NamespaceFromIdent(to))
	if err != nil {
		return nil, err
	}
	toTbl := catalog.ObjectNameFromIdent(to)

	if !exists {
		return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, toNs)
	}

	err = withSerializableWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		sourceExistsQuery := tx.NewSelect().Model(&sqlIcebergTable{
			CatalogName:    c.name,
			TableNamespace: fromNs,
			TableName:      fromTbl,
		}).ColumnExpr("1").WherePK()
		if !c.isV0() {
			sourceExistsQuery = sourceExistsQuery.Where("(iceberg_type = ? OR iceberg_type IS NULL)", TableType)
		}
		sourceExists, err := sourceExistsQuery.Exists(ctx)
		if err != nil {
			return fmt.Errorf("error encountered checking existence of table '%s': %w", from, err)
		}
		if !sourceExists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchTable, from)
		}

		sourceNamespaceExists, err := c.namespaceExistsInTx(ctx, tx, fromNs)
		if err != nil {
			return err
		}
		if !sourceNamespaceExists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, fromNs)
		}

		destinationNamespaceExists, err := c.listableNamespaceExistsInTx(ctx, tx, catalog.NamespaceFromIdent(to), toNs)
		if err != nil {
			return err
		}
		if !destinationNamespaceExists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, toNs)
		}

		exists, err := tx.NewSelect().Model(&sqlIcebergTable{
			CatalogName:    c.name,
			TableNamespace: toNs,
			TableName:      toTbl,
		}).ColumnExpr("1").WherePK().Exists(ctx)
		if err != nil {
			return fmt.Errorf("error encountered checking existence of table '%s': %w", to, err)
		}

		if exists {
			return catalog.ErrTableAlreadyExists
		}

		// Only table_namespace/table_name are updated via Set, so iceberg_type is
		// never written; on V1 we still scope the row with the type predicate.
		upd := tx.NewUpdate().Model(&sqlIcebergTable{
			CatalogName:    c.name,
			TableNamespace: fromNs,
			TableName:      fromTbl,
		}).WherePK().
			Set("table_namespace = ?", toNs).
			Set("table_name = ?", toTbl)
		if !c.isV0() {
			upd = upd.Where("(iceberg_type = ? OR iceberg_type IS NULL)", TableType)
		}
		res, err := upd.Exec(ctx)
		if err != nil {
			return fmt.Errorf("error renaming table from '%s' to %s': %w", from, to, err)
		}

		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("error renaming table from '%s' to %s': %w", from, to, err)
		}

		if n == 0 {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchTable, from)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return c.LoadTable(ctx, to)
}

// CheckTableExists reports whether the identifier has a table row in the
// catalog. It does not validate that the referenced metadata file is readable.
func (c *Catalog) CheckTableExists(ctx context.Context, identifier table.Identifier) (bool, error) {
	if err := catalog.ValidateTableIdentifier(identifier); err != nil {
		return false, err
	}

	ns, err := c.namespaceKey(ctx, catalog.NamespaceFromIdent(identifier))
	if err != nil {
		return false, err
	}
	tableName := catalog.ObjectNameFromIdent(identifier)

	return withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (bool, error) {
		query := tx.NewSelect().Model(&sqlIcebergTable{
			CatalogName:    c.name,
			TableNamespace: ns,
			TableName:      tableName,
		}).WherePK()
		if c.isV0() {
			query = query.ExcludeColumn("iceberg_type")
		} else {
			query = query.Where("(iceberg_type = ? OR iceberg_type IS NULL)", TableType)
		}

		exists, err := query.Exists(ctx)
		if err != nil {
			return false, fmt.Errorf("error checking table existence: %w", err)
		}

		return exists, nil
	})
}

func (c *Catalog) CreateNamespace(ctx context.Context, namespace table.Identifier, props iceberg.Properties) error {
	if err := checkValidNamespace(namespace); err != nil {
		return err
	}

	for key := range props {
		if isReservedNamespaceProperty(key) {
			return fmt.Errorf("%w: cannot create namespace with reserved namespace property %q", iceberg.ErrInvalidArgument, key)
		}
	}

	_, exists, err := c.resolveNamespaceKey(ctx, namespace)
	if err != nil {
		return err
	}

	if exists {
		return fmt.Errorf("%w: %s", catalog.ErrNamespaceAlreadyExists, strings.Join(namespace, "."))
	}

	if len(props) == 0 {
		props = minimalNamespaceProps
	}

	nsToCreate := namespaceToString(namespace)

	return withWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		toInsert := make([]sqlIcebergNamespaceProps, 0, len(props))
		for k, v := range props {
			toInsert = append(toInsert, sqlIcebergNamespaceProps{
				CatalogName:   c.name,
				Namespace:     nsToCreate,
				PropertyKey:   k,
				PropertyValue: sql.NullString{String: v, Valid: true},
			})
		}

		// A concurrent writer may have won the race; return the sentinel in the same
		// form as the pre-check above. This must stay the first read on the outer tx
		// so MySQL's REPEATABLE READ snapshot lands after the winner committed.
		recheck := func(insertErr error) error {
			_, exists, checkErr := c.resolveNamespaceKeyInTx(ctx, tx, namespace)
			if checkErr == nil && exists {
				return fmt.Errorf("%w: %s", catalog.ErrNamespaceAlreadyExists, strings.Join(namespace, "."))
			}
			if checkErr != nil {
				return fmt.Errorf("error inserting namespace properties for namespace '%s': %w", namespace, errors.Join(insertErr, checkErr))
			}

			return fmt.Errorf("error inserting namespace properties for namespace '%s': %w", namespace, insertErr)
		}

		// Postgres aborts the whole tx on a failed insert, so only it needs the
		// savepoint for the re-check; SQLite/MySQL don't, and Oracle can't RELEASE it.
		if tx.Dialect().Name() == dialect.PG {
			sp, err := tx.BeginTx(ctx, nil)
			if err != nil {
				return fmt.Errorf("error creating savepoint for namespace '%s': %w", namespace, err)
			}

			if _, err = sp.NewInsert().Model(&toInsert).Exec(ctx); err != nil {
				if rbErr := sp.Rollback(); rbErr != nil {
					return fmt.Errorf("error inserting namespace properties for namespace '%s': %w", namespace, errors.Join(err, rbErr))
				}

				return recheck(err)
			}

			if err = sp.Commit(); err != nil {
				return fmt.Errorf("error releasing savepoint for namespace '%s': %w", namespace, err)
			}

			return nil
		}

		if _, err := tx.NewInsert().Model(&toInsert).Exec(ctx); err != nil {
			return recheck(err)
		}

		return nil
	})
}

func (c *Catalog) DropNamespace(ctx context.Context, namespace table.Identifier) error {
	if err := checkValidNamespace(namespace); err != nil {
		return err
	}

	return withSerializableWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		nsToDelete, exists, err := c.resolveNamespaceKeyInTx(ctx, tx, namespace)
		if err != nil {
			return err
		}

		hasChildren, err := c.hasChildNamespaceInTx(ctx, tx, namespace)
		if err != nil {
			return fmt.Errorf("error checking namespace '%s' for child namespaces: %w", nsToDelete, err)
		}
		if hasChildren {
			return fmt.Errorf("%w: child namespaces exist in namespace %s", catalog.ErrNamespaceNotEmpty, nsToDelete)
		}
		if !exists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, nsToDelete)
		}

		objectsExist, err := tx.NewSelect().Model((*sqlIcebergTable)(nil)).
			ColumnExpr("1").
			Where("catalog_name = ?", c.name).
			Where("table_namespace = ?", nsToDelete).
			Limit(1).Exists(ctx)
		if err != nil {
			return fmt.Errorf("error checking namespace '%s' for catalog objects: %w", nsToDelete, err)
		}
		if objectsExist {
			return fmt.Errorf("%w: catalog objects exist in namespace %s", catalog.ErrNamespaceNotEmpty, nsToDelete)
		}

		_, err = tx.NewDelete().Model((*sqlIcebergNamespaceProps)(nil)).
			Where("catalog_name = ?", c.name).
			Where("namespace = ?", nsToDelete).Exec(ctx)
		if err != nil {
			return fmt.Errorf("error deleting namespace '%s': %w", nsToDelete, err)
		}

		return nil
	})
}

func (c *Catalog) LoadNamespaceProperties(ctx context.Context, namespace table.Identifier) (iceberg.Properties, error) {
	if err := checkValidNamespace(namespace); err != nil {
		return nil, err
	}

	nsToLoad, exists, err := c.resolveListableNamespaceKey(ctx, namespace)
	if err != nil {
		return nil, err
	}

	if !exists {
		return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, nsToLoad)
	}

	return withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (iceberg.Properties, error) {
		var props []sqlIcebergNamespaceProps
		err := tx.NewSelect().Model(&props).
			Where("catalog_name = ?", c.name).
			Where("namespace = ?", nsToLoad).Scan(ctx)
		if err != nil {
			return nil, fmt.Errorf("error loading namespace properties for '%s': %w", namespace, err)
		}

		result := make(iceberg.Properties)
		for _, p := range props {
			if isReservedNamespaceProperty(p.PropertyKey) {
				continue
			}
			result[p.PropertyKey] = p.PropertyValue.String
		}

		return result, nil
	})
}

func validateNamespacePropertyUpdates(removals []string, updates iceberg.Properties) error {
	for key := range updates {
		if isReservedNamespaceProperty(key) {
			return fmt.Errorf("%w: cannot update reserved namespace property %q", iceberg.ErrInvalidArgument, key)
		}
	}

	for _, key := range removals {
		if isReservedNamespaceProperty(key) {
			// Removing the marker would make a namespace without user properties disappear.
			return fmt.Errorf("%w: cannot remove reserved namespace property %q", iceberg.ErrInvalidArgument, key)
		}
	}

	return nil
}

func (c *Catalog) ListNamespaces(ctx context.Context, parent table.Identifier) ([]table.Identifier, error) {
	return withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) ([]table.Identifier, error) {
		children, err := c.childNamespacesInTx(ctx, tx, parent)
		if err != nil {
			return nil, fmt.Errorf("error listing namespaces for '%s': %w", parent, err)
		}
		if len(parent) == 0 || len(children) > 0 {
			return children, nil
		}

		_, exists, err := c.resolveNamespaceKeyInTx(ctx, tx, parent)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, strings.Join(parent, "."))
		}

		return children, nil
	})
}

// childNamespacesInTx returns the namespaces one level below parent, or the
// distinct first levels when parent is empty, as Java's JdbcCatalog does.
// A namespace counts if it has properties of its own or holds a table or view
// anywhere below it.
func (c *Catalog) childNamespacesInTx(ctx context.Context, tx bun.Tx, parent table.Identifier) ([]table.Identifier, error) {
	ret := make([]table.Identifier, 0)
	seen := make(map[string]struct{})
	err := c.walkNamespacesBelowInTx(ctx, tx, parent, " UNION ", func(child table.Identifier) bool {
		key := namespaceToString(child)
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			ret = append(ret, child)
		}

		return true
	})
	if err != nil {
		return nil, err
	}

	return ret, nil
}

// hasChildNamespaceInTx reports whether childNamespacesInTx would return
// anything, and stops reading at the first row that says so.
func (c *Catalog) hasChildNamespaceInTx(ctx context.Context, tx bun.Tx, parent table.Identifier) (bool, error) {
	found := false
	// UNION ALL lets the database hand over the first row without
	// deduplicating the rest.
	err := c.walkNamespacesBelowInTx(ctx, tx, parent, " UNION ALL ", func(table.Identifier) bool {
		found = true

		return false
	})

	return found, err
}

// walkNamespacesBelowInTx calls yield with the direct child of parent that
// each stored namespace below parent belongs to, repeats included, until
// yield returns false. LIKE ignores case on some databases, so the levels are
// compared exactly here and not in the query.
func (c *Catalog) walkNamespacesBelowInTx(ctx context.Context, tx bun.Tx, parent table.Identifier, union string, yield func(table.Identifier) bool) error {
	tableQuery := tx.NewSelect().Model((*sqlIcebergTable)(nil)).
		Column("table_namespace").Where("catalog_name = ?", c.name)
	nsQuery := tx.NewSelect().Model((*sqlIcebergNamespaceProps)(nil)).
		Column("namespace").Where("catalog_name = ?", c.name)
	if len(parent) > 0 {
		tableQuery = whereNamespaceDescendant(tableQuery, "table_namespace", parent)
		nsQuery = whereNamespaceDescendant(nsQuery, "namespace", parent)
	}

	rows, err := tx.QueryContext(ctx, tableQuery.String()+union+nsQuery.String())
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return err
		}
		ident, err := namespaceFromString(n)
		if err != nil {
			return err
		}
		if len(ident) <= len(parent) || !slices.Equal(ident[:len(parent)], parent) {
			continue
		}
		if !yield(ident[:len(parent)+1]) {
			return nil
		}
	}

	return rows.Err()
}

// resolveListableNamespaceKey is resolveNamespaceKey for read operations and
// for creating tables and views in a namespace or renaming them into it, where
// a namespace also exists while it has child namespaces, even without a row of
// its own. CreateNamespace
// and UpdateNamespaceProperties keep the exact check, so CreateNamespace is
// how such a namespace gets a row.
func (c *Catalog) resolveListableNamespaceKey(ctx context.Context, namespace table.Identifier) (string, bool, error) {
	key, exists, err := c.resolveNamespaceKey(ctx, namespace)
	if err != nil || exists || len(namespace) == 0 {
		return key, exists, err
	}

	hasChildren, err := withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (bool, error) {
		return c.hasChildNamespaceInTx(ctx, tx, namespace)
	})
	if err != nil {
		return "", false, err
	}

	return key, hasChildren, nil
}

// listableNamespaceExistsInTx is the in-transaction counterpart of
// resolveListableNamespaceKey for a storage key it already resolved.
func (c *Catalog) listableNamespaceExistsInTx(ctx context.Context, tx bun.Tx, namespace table.Identifier, key string) (bool, error) {
	exists, err := c.namespaceExistsInTx(ctx, tx, key)
	if err != nil || exists || len(namespace) == 0 {
		return exists, err
	}

	return c.hasChildNamespaceInTx(ctx, tx, namespace)
}

func (c *Catalog) UpdateNamespaceProperties(ctx context.Context, namespace table.Identifier, removals []string, updates iceberg.Properties) (catalog.PropertiesUpdateSummary, error) {
	var summary catalog.PropertiesUpdateSummary
	if err := checkValidNamespace(namespace); err != nil {
		return summary, err
	}
	if err := validateNamespacePropertyUpdates(removals, updates); err != nil {
		return summary, err
	}

	err := withSerializableWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		nsToUpdate, exists, err := c.resolveNamespaceKeyInTx(ctx, tx, namespace)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, nsToUpdate)
		}

		var storedProps []sqlIcebergNamespaceProps
		err = tx.NewSelect().Model(&storedProps).
			Where("catalog_name = ?", c.name).
			Where("namespace = ?", nsToUpdate).Scan(ctx)
		if err != nil {
			return fmt.Errorf("error loading namespace properties for '%s': %w", nsToUpdate, err)
		}

		currentProps := make(iceberg.Properties, len(storedProps))
		for _, prop := range storedProps {
			currentProps[prop.PropertyKey] = prop.PropertyValue.String
		}

		_, nextSummary, err := internal.GetUpdatedPropsAndUpdateSummary(currentProps, removals, updates)
		if err != nil {
			return err
		}

		var m *sqlIcebergNamespaceProps
		if len(removals) > 0 {
			_, err := tx.NewDelete().Model(m).
				Where("catalog_name = ?", c.name).
				Where("namespace = ?", nsToUpdate).
				Where("property_key in (?)", bun.List(removals)).Exec(ctx)
			if err != nil {
				return fmt.Errorf("error deleting properties for '%s': %w", nsToUpdate, err)
			}
		}

		if len(updates) > 0 {
			props := make([]sqlIcebergNamespaceProps, 0, len(updates))
			for k, v := range updates {
				props = append(props, sqlIcebergNamespaceProps{
					CatalogName:   c.name,
					Namespace:     nsToUpdate,
					PropertyKey:   k,
					PropertyValue: sql.NullString{String: v, Valid: true},
				})
			}

			q := tx.NewInsert().Model(&props)
			switch {
			case c.db.HasFeature(feature.InsertOnConflict):
				q = q.On("CONFLICT (catalog_name, namespace, property_key) DO UPDATE").
					Set("property_value = EXCLUDED.property_value")
			case c.db.HasFeature(feature.InsertOnDuplicateKey):
				q = q.On("DUPLICATE KEY UPDATE")
			default:
				_, err := tx.NewDelete().Model(m).
					Where("catalog_name = ?", c.name).
					Where("namespace = ?", nsToUpdate).
					Where("property_key in (?)", bun.List(slices.Collect(maps.Keys(updates)))).
					Exec(ctx)
				if err != nil {
					return fmt.Errorf("error deleting properties for '%s': %w", nsToUpdate, err)
				}
			}

			_, err := q.Exec(ctx)
			if err != nil {
				return fmt.Errorf("error updating namespace properties for '%s': %w", nsToUpdate, err)
			}
		}

		summary = nextSummary

		return nil
	})

	return summary, err
}

func (c *Catalog) CheckNamespaceExists(ctx context.Context, namespace table.Identifier) (bool, error) {
	_, exists, err := c.resolveListableNamespaceKey(ctx, namespace)

	return exists, err
}

// CreateView creates a new view in the catalog.
func (c *Catalog) CreateView(ctx context.Context, identifier table.Identifier, version *view.Version, schema *iceberg.Schema, opts ...catalog.CreateViewOpt) (*view.View, error) {
	if c.isV0() {
		return nil, errViewsUnsupportedOnV0
	}

	if err := catalog.ValidateViewIdentifier(identifier); err != nil {
		return nil, err
	}

	nsIdent := catalog.NamespaceFromIdent(identifier)
	viewIdent := catalog.ObjectNameFromIdent(identifier)
	ns, exists, err := c.resolveListableNamespaceKey(ctx, nsIdent)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, ns)
	}

	cfg := catalog.NewCreateViewCfg()
	for _, opt := range opts {
		opt(&cfg)
	}

	loc, err := internal.ResolveTableLocationWithNamespace(
		ctx, cfg.Location, nsIdent, ns, viewIdent, c.props, c.LoadNamespaceProperties)
	if err != nil {
		return nil, err
	}

	ioProps := maps.Clone(c.props)
	if ioProps == nil {
		ioProps = make(iceberg.Properties)
	}
	maps.Copy(ioProps, cfg.Properties)

	if version != nil && version.DefaultCatalog == "" {
		version = version.Clone()
		version.DefaultCatalog = c.name
	}

	createdView, err := view.CreateViewFromVersion(ctx, identifier, schema, version, loc, ioProps, cfg.Properties, view.WithIORegistry(c.ioRegistry))
	if err != nil {
		return nil, err
	}
	metadataLocation := createdView.MetadataLocation()

	err = withSerializableWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		exists, err := c.listableNamespaceExistsInTx(ctx, tx, nsIdent, ns)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, ns)
		}

		if err := c.checkIdentifierAvailable(ctx, tx, ns, viewIdent, identifier); err != nil {
			return err
		}

		_, err = tx.NewInsert().Model(&sqlIcebergTable{
			CatalogName:      c.name,
			TableNamespace:   ns,
			TableName:        viewIdent,
			IcebergType:      sql.NullString{String: ViewType, Valid: true},
			MetadataLocation: sql.NullString{String: metadataLocation, Valid: true},
		}).Exec(ctx)
		if err != nil {
			return fmt.Errorf("failed to create view: %w", err)
		}

		return nil
	})
	if err != nil {
		if !errors.Is(err, catalog.ErrTableAlreadyExists) && !errors.Is(err, catalog.ErrViewAlreadyExists) {
			if collisionErr := c.checkIdentifierAvailableInCatalog(ctx, ns, viewIdent, identifier); errors.Is(collisionErr, catalog.ErrTableAlreadyExists) ||
				errors.Is(collisionErr, catalog.ErrViewAlreadyExists) {
				err = collisionErr
			}
		}
		loadFS := internal.LoadFSFuncWithRegistry(c.ioRegistry, ioProps, metadataLocation)
		if cleanupErr := removeUncommittedMetadata(ctx, metadataLocation, loadFS); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}
	}

	if err != nil {
		return nil, err
	}

	return createdView, nil
}

// DropView deletes a view from the catalog.
func (c *Catalog) DropView(ctx context.Context, identifier table.Identifier) error {
	if c.isV0() {
		return errViewsUnsupportedOnV0
	}

	ns, err := c.namespaceKey(ctx, catalog.NamespaceFromIdent(identifier))
	if err != nil {
		return err
	}
	viewName := catalog.ObjectNameFromIdent(identifier)

	metadataLocation := ""
	view, err := withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (*sqlIcebergTable, error) {
		v := new(sqlIcebergTable)
		err := tx.NewSelect().Model(v).
			Where("catalog_name = ?", c.name).
			Where("table_namespace = ?", ns).
			Where("table_name = ?", viewName).
			Where("iceberg_type = ?", ViewType).
			Scan(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchView, identifier)
		}
		if err != nil {
			return nil, fmt.Errorf("error encountered loading view %s: %w", identifier, err)
		}

		return v, nil
	})
	if err != nil {
		return err
	}

	if view.MetadataLocation.Valid {
		metadataLocation = view.MetadataLocation.String
	}

	err = withWriteTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) error {
		res, err := tx.NewDelete().Model(&sqlIcebergTable{
			CatalogName:    c.name,
			TableNamespace: ns,
			TableName:      viewName,
		}).WherePK().Where("iceberg_type = ?", ViewType).Exec(ctx)
		if err != nil {
			return fmt.Errorf("failed to delete view entry: %w", err)
		}

		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("error encountered when deleting view entry: %w", err)
		}

		if n == 0 {
			return fmt.Errorf("%w: %s", catalog.ErrNoSuchView, identifier)
		}

		return nil
	})
	if err != nil {
		return err
	}

	if metadataLocation != "" {
		fs, err := internal.LoadFSWithRegistry(ctx, c.ioRegistry, c.props, metadataLocation)
		if err != nil {
			return err
		}

		_ = fs.Remove(ctx, metadataLocation)
	}

	return nil
}

// CheckViewExists returns true if a view exists in the catalog.
func (c *Catalog) CheckViewExists(ctx context.Context, identifier table.Identifier) (bool, error) {
	if c.isV0() {
		return false, nil
	}

	if err := catalog.ValidateViewIdentifier(identifier); err != nil {
		return false, err
	}

	ns, err := c.namespaceKey(ctx, catalog.NamespaceFromIdent(identifier))
	if err != nil {
		return false, err
	}
	viewName := catalog.ObjectNameFromIdent(identifier)

	return withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (bool, error) {
		exists, err := tx.NewSelect().Model(&sqlIcebergTable{
			CatalogName:    c.name,
			TableNamespace: ns,
			TableName:      viewName,
		}).WherePK().Where("iceberg_type = ?", ViewType).Exists(ctx)
		if err != nil {
			return false, fmt.Errorf("error checking view existence: %w", err)
		}

		return exists, nil
	})
}

// LoadView loads a view from the catalog.
func (c *Catalog) LoadView(ctx context.Context, identifier table.Identifier) (*view.View, error) {
	if c.isV0() {
		return nil, errViewsUnsupportedOnV0
	}

	if err := catalog.ValidateViewIdentifier(identifier); err != nil {
		return nil, err
	}

	ns, err := c.namespaceKey(ctx, catalog.NamespaceFromIdent(identifier))
	if err != nil {
		return nil, err
	}
	viewName := catalog.ObjectNameFromIdent(identifier)

	v, err := withReadTx(ctx, c.db, func(ctx context.Context, tx bun.Tx) (*sqlIcebergTable, error) {
		v := new(sqlIcebergTable)
		err := tx.NewSelect().Model(v).
			Where("catalog_name = ?", c.name).
			Where("table_namespace = ?", ns).
			Where("table_name = ?", viewName).
			Where("iceberg_type = ?", ViewType).
			Scan(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchView, identifier)
		}
		if err != nil {
			return nil, fmt.Errorf("error encountered loading view %s: %w", identifier, err)
		}

		return v, nil
	})
	if err != nil {
		return nil, err
	}

	if !v.MetadataLocation.Valid {
		return nil, fmt.Errorf("%w: %s, metadata location is missing", catalog.ErrNoSuchView, identifier)
	}

	loadedView, err := view.NewFromLocation(ctx, identifier, v.MetadataLocation.String, internal.LoadFSFuncWithRegistry(c.ioRegistry, c.props, v.MetadataLocation.String))
	if err != nil {
		return nil, err
	}

	return loadedView, nil
}
