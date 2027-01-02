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

// Package catalog provides an interface for Catalog implementations along with
// a registry for registering catalog implementations.
//
// Subpackages of this package provide some default implementations for select
// catalog types which will register themselves if imported. For instance,
// adding the following import:
//
//	import _ "github.com/apache/iceberg-go/catalog/rest"
//
// Will register the REST catalog implementation.
package catalog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"
	"unicode"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
)

type Type string

const (
	REST     Type = "rest"
	Hive     Type = "hive"
	Glue     Type = "glue"
	DynamoDB Type = "dynamodb"
	SQL      Type = "sql"
	Hadoop   Type = "hadoop"
)

var (
	// ErrNoSuchTable is returned when a table does not exist in the catalog.
	ErrNoSuchTable            = errors.New("table does not exist")
	ErrNoSuchNamespace        = errors.New("namespace does not exist")
	ErrInvalidIdentifier      = errors.New("identifier is invalid")
	ErrNamespaceAlreadyExists = errors.New("namespace already exists")
	ErrTableAlreadyExists     = errors.New("table already exists")
	ErrCatalogNotFound        = errors.New("catalog type not registered")
	ErrNamespaceNotEmpty      = errors.New("namespace is not empty")
	ErrNoSuchView             = errors.New("view does not exist")
	ErrViewAlreadyExists      = errors.New("view already exists")
	ErrNoSuchFunction         = errors.New("function does not exist")
	ErrEmptyCommitList        = errors.New("commit list must not be empty")
	ErrMissingIdentifier      = errors.New("every table commit must have a valid identifier")
)

type PropertiesUpdateSummary struct {
	Removed []string `json:"removed"`
	Updated []string `json:"updated"`
	Missing []string `json:"missing"`
}

// commonCreateCfg represents common configuration to create table and view operations
type commonCreateCfg struct {
	Location   string
	Properties iceberg.Properties
}

// CreateTableCfg represents the configuration used for CreateTable operations
type CreateTableCfg struct {
	commonCreateCfg
	PartitionSpec *iceberg.PartitionSpec
	SortOrder     table.SortOrder
	// StagedUpdates holds additional table.Update operations that cause
	// the REST catalog to use a two-phase staged creation. Phase 1
	// sends a minimal create with stage-create=true; phase 2 commits
	// with an assert-create requirement and all updates atomically.
	// Non-REST catalogs ignore this field.
	StagedUpdates []table.Update
}

func NewCreateTableCfg() CreateTableCfg {
	return CreateTableCfg{
		commonCreateCfg: commonCreateCfg{},
		PartitionSpec:   nil,
		SortOrder:       table.UnsortedSortOrder,
	}
}

// CreateViewCfg represents the configuration used for CreateView operations
type CreateViewCfg struct {
	commonCreateCfg
}

func NewCreateViewCfg() CreateViewCfg {
	return CreateViewCfg{
		commonCreateCfg{
			Properties: iceberg.Properties{},
		},
	}
}

// TableCatalog contains the table operations supported by every catalog.
// Callers that only manage tables can depend on this narrower interface.
type TableCatalog interface {
	PurgeableCatalog

	// CreateTable creates a new iceberg table in the catalog using the provided identifier
	// and schema. Options can be used to optionally provide location, partition spec, sort order,
	// and custom properties.
	CreateTable(ctx context.Context, identifier table.Identifier, schema *iceberg.Schema, opts ...CreateTableOpt) (*table.Table, error)
	// CommitTable commits the table metadata and updates to the catalog, returning the new metadata
	CommitTable(ctx context.Context, identifier table.Identifier, requirements []table.Requirement, updates []table.Update) (table.Metadata, string, error)
	// ListTables returns a list of table identifiers in the catalog, with the returned
	// identifiers containing the information required to load the table via that catalog.
	ListTables(ctx context.Context, namespace table.Identifier) iter.Seq2[table.Identifier, error]
	// LoadTable loads a table from the catalog and returns a Table with the metadata.
	LoadTable(ctx context.Context, identifier table.Identifier) (*table.Table, error)
	// DropTable tells the catalog to drop the table entirely.
	DropTable(ctx context.Context, identifier table.Identifier) error
	// RenameTable tells the catalog to rename a given table by the identifiers
	// provided, and then loads and returns the destination table
	RenameTable(ctx context.Context, from, to table.Identifier) (*table.Table, error)
	// CheckTableExists reports whether the table exists.
	CheckTableExists(ctx context.Context, identifier table.Identifier) (bool, error)
}

// NamespaceCatalog contains the namespace operations supported by every
// catalog. All built-in catalogs implement these operations.
type NamespaceCatalog interface {
	// ListNamespaces returns the namespaces one level below parent, or the
	// top-level namespaces when parent is empty.
	ListNamespaces(ctx context.Context, parent table.Identifier) ([]table.Identifier, error)
	// CreateNamespace tells the catalog to create a new namespace with the given properties
	CreateNamespace(ctx context.Context, namespace table.Identifier, props iceberg.Properties) error
	// DropNamespace drops an empty namespace. It returns ErrNamespaceNotEmpty
	// while the namespace holds tables, views, or child namespaces.
	DropNamespace(ctx context.Context, namespace table.Identifier) error
	// CheckNamespaceExists returns if the namespace exists
	CheckNamespaceExists(ctx context.Context, namespace table.Identifier) (bool, error)
	// LoadNamespaceProperties returns the current properties in the catalog for
	// a given namespace
	LoadNamespaceProperties(ctx context.Context, namespace table.Identifier) (iceberg.Properties, error)
	// UpdateNamespaceProperties allows removing, adding, and/or updating properties of a namespace
	UpdateNamespaceProperties(ctx context.Context, namespace table.Identifier,
		removals []string, updates iceberg.Properties) (PropertiesUpdateSummary, error)
}

// Catalog combines universal table and namespace operations with catalog
// identity and resource lifecycle. Implementations must release catalog-owned
// resources in Close. Ownership of constructor-supplied dependencies depends
// on the implementation. Using a catalog after Close is unsupported; repeated
// Close calls have implementation-specific behavior.
//
// After v1, add new capabilities as optional interfaces, never as methods
// on Catalog, to avoid breaking third-party catalog implementations.
type Catalog interface {
	io.Closer

	// Name returns the catalog's configured logical name. Glue and Hive
	// catalogs built without WithName return "glue" and "hive".
	Name() string

	// CatalogType returns the type of the catalog.
	CatalogType() Type

	TableCatalog
	NamespaceCatalog
}

// As finds the first catalog in the wrapping chain that implements T.
// Catalog decorators can expose a wrapped catalog with Unwrap() Catalog.
// The outermost catalog is checked first, allowing decorators to intercept
// optional operations. Unwrap may return nil to end the chain, and the
// chain must terminate without cycles.
func As[T any](cat Catalog) (T, bool) {
	for cat != nil {
		if capability, ok := any(cat).(T); ok {
			return capability, true
		}

		wrapper, ok := cat.(interface{ Unwrap() Catalog })
		if !ok {
			break
		}
		cat = wrapper.Unwrap()
	}

	var zero T

	return zero, false
}

// ViewCatalog is an optional capability for standard view operations.
// Use As to discover support on a Catalog, including through decorators.
// RenameView and UpdateView may be discovered separately through
// RenamableViewCatalog and UpdatableViewCatalog. RegisterView is not part of
// this interface.
type ViewCatalog interface {
	// ListViews lists view identifiers in a namespace.
	ListViews(ctx context.Context, namespace table.Identifier) iter.Seq2[table.Identifier, error]
	// LoadView loads a view by its identifier.
	LoadView(ctx context.Context, identifier table.Identifier) (*view.View, error)
	// CreateView creates a view using the given version and schema.
	CreateView(ctx context.Context, identifier table.Identifier, version *view.Version, schema *iceberg.Schema, opts ...CreateViewOpt) (*view.View, error)
	// DropView removes an existing view.
	DropView(ctx context.Context, identifier table.Identifier) error
	// CheckViewExists reports whether the view exists.
	CheckViewExists(ctx context.Context, identifier table.Identifier) (bool, error)
}

// UpdatableViewCatalog is an optional capability for updating existing views.
// Discover support with As.
type UpdatableViewCatalog interface {
	// UpdateView applies requirements and updates and returns the updated view.
	UpdateView(ctx context.Context, ident table.Identifier, requirements []view.Requirement, updates []view.Update) (*view.View, error)
}

// RenamableViewCatalog is an optional capability for renaming existing views.
// REST, SQL and Hive catalogs implement it; discover support with As.
// Renaming a view to itself is backend-specific: the SQL catalog returns the
// view, while Hive rejects it with ErrViewAlreadyExists, as Java's HiveCatalog does.
type RenamableViewCatalog interface {
	// RenameView changes a view's identifier and returns the renamed view.
	RenameView(ctx context.Context, from, to table.Identifier) (*view.View, error)
}

// TransactionalCatalog is an optional interface implemented by catalogs
// that support atomic multi-table commits. Callers should check for this
// capability via [As]:
//
//	if tc, ok := catalog.As[catalog.TransactionalCatalog](cat); ok {
//	    err := tc.CommitTransaction(ctx, commits)
//	}
//
// The endpoint is all-or-nothing: either all table changes are applied
// atomically, or none are. On success the method returns nil; the caller
// must LoadTable individually to obtain updated metadata because the
// server returns 204 No Content.
type TransactionalCatalog interface {
	CommitTransaction(ctx context.Context, commits []table.TableCommit) error
}

// RegisterableCatalog is an optional interface for catalogs that can register
// an existing table from its metadata file. Registration adds a catalog entry
// without creating a new table or rewriting its data.
//
// REST, Hive, and Glue catalogs implement this interface. Callers should
// check for registration support with [As]:
//
//	if registerable, ok := catalog.As[catalog.RegisterableCatalog](cat); ok {
//		tbl, err := registerable.RegisterTable(ctx, ident, metadataLocation)
//	}
//
// Backend support for registration does not guarantee that a given request
// will succeed (for example, if the table already exists).
type RegisterableCatalog interface {
	RegisterTable(ctx context.Context, identifier table.Identifier, metadataLocation string) (*table.Table, error)
}

// PurgeableCatalog is the small table purge interface embedded by Catalog.
// Every Catalog must support PurgeTable, which removes the catalog entry and
// performs best-effort physical file deletion.
//
// For REST catalogs the purge is delegated server-side. For client-side
// catalogs (SQL, Glue, Hive, Hadoop) the table is first dropped from
// the catalog, then all files under the table's [table.Metadata.Location]
// root, plus any referenced files written outside the root (e.g. via
// write.data.path or write.metadata.path table properties), are physically deleted.
//
// File physical deletion is performed on a best-effort basis. If gc.enabled is
// set to false on the table metadata, physical deletion is skipped entirely.
// Any file-deletion, directory walk, or listing errors encountered are logged
// as warnings, and the operation succeeds (returns nil) so that the catalog drop
// remains the single source of truth.
//
// Client-side catalogs return [iceberg.ErrNotImplemented] and leave the table
// unchanged if it has a v4 snapshot with a root manifest, because iceberg-go
// cannot list that snapshot's files yet.
type PurgeableCatalog interface {
	PurgeTable(ctx context.Context, identifier table.Identifier) error
}

// RefreshableCredentialCatalog is an optional interface implemented by catalogs that
// support temporarily-vended credentials. Temporarily-vended credentials scope object
// storage access to just files allowed by the user making a related request to the
// catalog. Callers should check for this capability via [As]:
//
//	if rc, ok := catalog.As[catalog.RefreshableCredentialCatalog](cat); ok {
//	    refreshed, err := rc.RefreshTableCredentials(ctx, tbl)
//	    if err == nil {
//	        tbl = refreshed
//	    }
//	}
//
// Passing the type assertion does not guarantee that credentials can be vended.
// An implementation may still return an error, for example when the catalog
// service does not support vending credentials (the REST catalog returns
// rest.ErrEndpointNotSupported if the server does not advertise the credentials
// endpoint) or no longer knows the table ([ErrNoSuchTable]). On error the
// returned table is nil, and callers should keep using the original table.
type RefreshableCredentialCatalog interface {
	// RefreshTableCredentials loads temporarily-vended credentials for a previously
	// loaded table, and returns a new/modified table instance with up-to-date credentials
	// if the catalog is using temporarily-vended credentials for this table.
	// In this case, the instance should be able to refresh its own credentials internally
	// making it useful for use as a long-lived instance. For tables that do
	// not have catalog-vended storage credentials, the table can be returned with no
	// modifications.
	//
	// The main use-case for this method is to be able to make externally-created table
	// instances compatible with catalog-based credential refreshes.
	RefreshTableCredentials(ctx context.Context, tbl *table.Table) (*table.Table, error)
}

func ToIdentifier(ident ...string) table.Identifier {
	if len(ident) == 1 {
		if ident[0] == "" {
			return nil
		}

		return table.Identifier(strings.Split(ident[0], "."))
	}

	return table.Identifier(ident)
}

// ObjectNameFromIdent returns the name of a catalog object (a table, view,
// or function), which is the last element of its identifier.
func ObjectNameFromIdent(ident table.Identifier) string {
	if len(ident) == 0 {
		return ""
	}

	return ident[len(ident)-1]
}

func NamespaceFromIdent(ident table.Identifier) table.Identifier {
	if len(ident) == 0 {
		return nil
	}

	return ident[:len(ident)-1]
}

func validateIdentifier(ident table.Identifier, notFoundErr error) error {
	if len(ident) < 2 {
		return fmt.Errorf("%w: missing namespace or invalid identifier %v",
			notFoundErr, strings.Join(ident, "."))
	}

	for _, part := range ident {
		if part == "" || part == "." || part == ".." || strings.Contains(part, "/") {
			return fmt.Errorf("%w: invalid identifier component %q in %v",
				notFoundErr, part, strings.Join(ident, "."))
		}

		for _, r := range part {
			if unicode.IsControl(r) {
				return fmt.Errorf("%w: invalid control character in identifier component %q in %v",
					notFoundErr, part, strings.Join(ident, "."))
			}
		}
	}

	return nil
}

// ValidateNamespaceIdentifier checks that an identifier contains at least one
// namespace level and no null characters. Other namespace component rules are
// intentionally left to the catalog implementation so existing namespaces
// remain readable across clients.
func ValidateNamespaceIdentifier(ident table.Identifier) error {
	if len(ident) == 0 {
		return fmt.Errorf("%w: empty namespace identifier", ErrNoSuchNamespace)
	}

	for _, part := range ident {
		if strings.ContainsRune(part, '\x00') {
			return fmt.Errorf("%w: invalid null character in namespace identifier component %q in %v",
				ErrNoSuchNamespace, part, strings.Join(ident, "."))
		}
	}

	return nil
}

// ValidateTableIdentifier checks that an identifier contains at least one valid namespace level and a table name.
func ValidateTableIdentifier(ident table.Identifier) error {
	return validateIdentifier(ident, ErrNoSuchTable)
}

// ValidateViewIdentifier checks that an identifier contains at least one valid namespace level and a view name.
func ValidateViewIdentifier(ident table.Identifier) error {
	return validateIdentifier(ident, ErrNoSuchView)
}

// ValidateFunctionIdentifier checks that an identifier contains at least one valid namespace level and a function name.
func ValidateFunctionIdentifier(ident table.Identifier) error {
	return validateIdentifier(ident, ErrNoSuchFunction)
}

type CreateTableOpt func(*CreateTableCfg)

func WithLocation(location string) CreateTableOpt {
	return func(cfg *CreateTableCfg) {
		cfg.Location = strings.TrimRight(location, "/")
	}
}

func WithPartitionSpec(spec *iceberg.PartitionSpec) CreateTableOpt {
	return func(cfg *CreateTableCfg) {
		cfg.PartitionSpec = spec
	}
}

func WithSortOrder(order table.SortOrder) CreateTableOpt {
	return func(cfg *CreateTableCfg) {
		cfg.SortOrder = order
	}
}

func WithProperties(props iceberg.Properties) CreateTableOpt {
	return func(cfg *CreateTableCfg) {
		cfg.Properties = props
	}
}

// WithStagedUpdates provides additional table.Update operations that
// cause the REST catalog to use two-phase staged creation. This is
// useful for atomically creating a table with a custom UUID, initial
// snapshots, or snapshot references. Use constructors from the table
// package (e.g. table.NewAssignUUIDUpdate, table.NewAddSnapshotUpdate,
// table.NewSetSnapshotRefUpdate).
func WithStagedUpdates(updates ...table.Update) CreateTableOpt {
	return func(cfg *CreateTableCfg) {
		cfg.StagedUpdates = append(cfg.StagedUpdates, updates...)
	}
}

type CreateViewOpt func(*CreateViewCfg)

func WithViewLocation(location string) CreateViewOpt {
	return func(cfg *CreateViewCfg) {
		cfg.Location = strings.TrimRight(location, "/")
	}
}

func WithViewProperties(config iceberg.Properties) CreateViewOpt {
	return func(cfg *CreateViewCfg) {
		cfg.Properties = config
	}
}
