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

package glue

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log"
	"maps"
	"net"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/awsconfig"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/internal"
	internalaws "github.com/apache/iceberg-go/internal/awsconfig"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/metrics"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/maintenance"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	// Use the same conventions as in the pyiceberg project.
	// See: https://github.com/apache/iceberg-python/blob/main/pyiceberg/catalog/__init__.py#L82-L96
	glueTypeIceberg = "ICEBERG"
	glueTableType   = "EXTERNAL_TABLE"

	// property keys
	PropsKeyLocation          = "location"
	PropsKeyDescription       = "comment"
	legacyPropsKeyDescription = "Description"

	// glue table parameter keys
	tableParamTableType                = "table_type"
	tableParamMetadataLocation         = "metadata_location"
	tableParamPreviousMetadataLocation = "previous_metadata_location"
	tableParamRenameToken              = "iceberg.go.rename-token"
	glueTypeIcebergRenaming            = "ICEBERG_RENAMING"

	// glueParamFormat marks the minimal entry that makes S3 Tables allocate
	// storage; s3TablesConnectionType tags a database federated to S3 Tables.
	glueParamFormat        = "format"
	s3TablesConnectionType = "aws:s3tables"

	// The ID of the Glue Data Catalog where the tables reside. If none is provided, Glue
	// automatically uses the caller's AWS account ID by default.
	// See: https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-catalog-databases.html
	CatalogIDKey = "glue.id"

	// Skip archiving old table versions on commits. Recommended for high-frequency
	// streaming workloads to avoid hitting Glue's archive limits.
	SkipArchive        = "glue.skip-archive"
	SkipArchiveDefault = true

	AccessKeyID     = "glue.access-key-id"
	SecretAccessKey = "glue.secret-access-key"
	SessionToken    = "glue.session-token"
	Region          = "glue.region"
	Endpoint        = "glue.endpoint"
	MaxRetries      = "glue.max-retries"
	RetryMode       = "glue.retry-mode"

	icebergFieldIDKey       = "iceberg.field.id"
	icebergFieldOptionalKey = "iceberg.field.optional"
	icebergFieldCurrentKey  = "iceberg.field.current"
	renameCleanupTimeout    = 5 * time.Second
)

// ErrCommitStateUnknown is returned when CommitTable cannot determine whether
// an ambiguous Glue write landed.
var ErrCommitStateUnknown = errors.New("commit state unknown")

var (
	_ catalog.Catalog             = (*Catalog)(nil)
	_ catalog.RegisterableCatalog = (*Catalog)(nil)
)

func init() {
	catalog.MustRegister("glue", catalog.IORegistryRegistrarFunc(func(ctx context.Context, name string, props iceberg.Properties, registry *io.Registry) (catalog.Catalog, error) {
		awsConfig, err := toAwsConfig(ctx, props)
		if err != nil {
			return nil, err
		}

		return NewCatalog(WithName(name), WithAWSConfig(awsConfig), WithAWSProperties(AWSProperties(props)), WithIORegistry(registry))
	}))
}

func toAwsConfig(ctx context.Context, p iceberg.Properties) (aws.Config, error) {
	opts := make([]func(*config.LoadOptions) error, 0)

	for k, v := range p {
		switch k {
		case Region:
			opts = append(opts, config.WithRegion(v))
		case Endpoint:
			opts = append(opts, config.WithBaseEndpoint(v))
		case MaxRetries:
			maxRetry, err := strconv.Atoi(v)
			if err != nil {
				return aws.Config{}, err
			}
			opts = append(opts, config.WithRetryMaxAttempts(maxRetry))
		case RetryMode:
			m, err := aws.ParseRetryMode(v)
			if err != nil {
				return aws.Config{}, err
			}
			opts = append(opts, config.WithRetryMode(m))
		}
	}

	key, secret, token := p[AccessKeyID], p[SecretAccessKey], p[SessionToken]
	if err := internalaws.ValidateStaticCredentials(AccessKeyID, SecretAccessKey, SessionToken, key, secret, token); err != nil {
		return aws.Config{}, err
	}
	if key != "" {
		opts = append(opts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(key, secret, token)))
	}

	return config.LoadDefaultConfig(ctx, opts...)
}

type glueAPI interface {
	CreateTable(ctx context.Context, params *glue.CreateTableInput, optFns ...func(*glue.Options)) (*glue.CreateTableOutput, error)
	GetTable(ctx context.Context, params *glue.GetTableInput, optFns ...func(*glue.Options)) (*glue.GetTableOutput, error)
	GetTables(ctx context.Context, params *glue.GetTablesInput, optFns ...func(*glue.Options)) (*glue.GetTablesOutput, error)
	DeleteTable(ctx context.Context, params *glue.DeleteTableInput, optFns ...func(*glue.Options)) (*glue.DeleteTableOutput, error)
	UpdateTable(ctx context.Context, params *glue.UpdateTableInput, optFns ...func(*glue.Options)) (*glue.UpdateTableOutput, error)
	GetDatabase(ctx context.Context, params *glue.GetDatabaseInput, optFns ...func(*glue.Options)) (*glue.GetDatabaseOutput, error)
	GetDatabases(ctx context.Context, params *glue.GetDatabasesInput, optFns ...func(*glue.Options)) (*glue.GetDatabasesOutput, error)
	CreateDatabase(ctx context.Context, params *glue.CreateDatabaseInput, optFns ...func(*glue.Options)) (*glue.CreateDatabaseOutput, error)
	DeleteDatabase(ctx context.Context, params *glue.DeleteDatabaseInput, optFns ...func(*glue.Options)) (*glue.DeleteDatabaseOutput, error)
	UpdateDatabase(ctx context.Context, params *glue.UpdateDatabaseInput, optFns ...func(*glue.Options)) (*glue.UpdateDatabaseOutput, error)
}

var _ catalog.Catalog = (*Catalog)(nil)

type Catalog struct {
	name      string
	glueSvc   glueAPI
	catalogId *string
	awsCfg    *aws.Config
	props     iceberg.Properties
	// reporter builds and caches the catalog's metrics reporter once, so it is
	// constructed per-catalog rather than per table load. Released by Close.
	reporter metrics.CachedReporter

	ioRegistry *io.Registry
}

// NewCatalog creates a new instance of glue.Catalog with the given options.
// To override the AWS config below is an example:
//
// import awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
//
// client := awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
//     t.IdleConnTimeout     = 90 * time.Second
//     ...other transport options...
// })
// awsCfg.HTTPClient = client
// catalog, err := glue.NewCatalog(glue.WithAWSConfig(awsCfg))

func NewCatalog(opts ...Option) (*Catalog, error) {
	glueOps := &options{name: string(catalog.Glue)}

	for _, o := range opts {
		o(glueOps)
	}

	if glueOps.awsProperties == nil {
		glueOps.awsProperties = AWSProperties{}
	}

	var catalogId *string
	if val, ok := glueOps.awsProperties[CatalogIDKey]; ok {
		catalogId = &val
	} else {
		catalogId = nil
	}

	var sdkCfg aws.Config
	if glueOps.awsConfig != nil {
		sdkCfg = *glueOps.awsConfig
	}

	cat := &Catalog{
		name:       glueOps.name,
		glueSvc:    glue.NewFromConfig(sdkCfg),
		catalogId:  catalogId,
		awsCfg:     glueOps.awsConfig,
		props:      iceberg.Properties(glueOps.awsProperties),
		ioRegistry: glueOps.ioRegistry,
	}

	// Resolve the metrics reporter once, up front. CachedReporter caches the
	// first result, so building it here means a bad metrics-reporter-impl fails
	// construction — rather than surfacing later as a spurious CreateTable error
	// (after the Glue entry is written, via the trailing convertGlueToIceberg) or
	// as a cached error that wedges every later table op on this catalog.
	if _, err := cat.reporter.Get(cat.props); err != nil {
		return nil, fmt.Errorf("failed to initialize metrics reporter: %w", err)
	}

	return cat, nil
}

// ListTables returns a list of Iceberg tables in the given Glue database.
//
// The namespace should just contain the Glue database name.
func (c *Catalog) ListTables(ctx context.Context, namespace table.Identifier) iter.Seq2[table.Identifier, error] {
	return func(yield func(table.Identifier, error) bool) {
		database, err := identifierToGlueDatabase(namespace)
		if err != nil {
			yield(table.Identifier{}, err)

			return
		}

		paginator := glue.NewGetTablesPaginator(c.glueSvc, &glue.GetTablesInput{
			CatalogId:    c.catalogId,
			DatabaseName: aws.String(database),
		})

		for paginator.HasMorePages() {
			page, err := paginator.NextPage(ctx)
			if err != nil {
				yield(table.Identifier{}, fmt.Errorf("failed to list tables in namespace %s: %w", database, err))

				return
			}

			icebergTables := filterTableListByType(database, page.TableList, glueTypeIceberg)
			for _, tbl := range icebergTables {
				if !yield(tbl, nil) {
					return
				}
			}
		}
	}
}

// LoadTable loads a table from the catalog table details.
//
// The identifier should contain the Glue database name, then Glue table name.
func (c *Catalog) LoadTable(ctx context.Context, identifier table.Identifier) (*table.Table, error) {
	database, tableName, err := identifierToGlueTable(identifier)
	if err != nil {
		return nil, err
	}

	glueTable, err := c.getTable(ctx, database, tableName)
	if err != nil {
		return nil, err
	}

	return c.convertGlueToIceberg(ctx, glueTable)
}

func (c *Catalog) Name() string { return c.name }

func (c *Catalog) CatalogType() catalog.Type {
	return catalog.Glue
}

// Close releases the catalog's metrics reporter. The Glue catalog does not own
// the lifetime of the AWS clients it was configured with, so only the reporter
// is released. Close is required by [catalog.Catalog].
func (c *Catalog) Close() error { return c.reporter.Close() }

// CreateTable creates a new Iceberg table in the Glue catalog.
// This function will create the metadata file in S3 using the catalog and table properties,
// to determine the bucket and key for the metadata location.
func (c *Catalog) CreateTable(ctx context.Context, identifier table.Identifier, schema *iceberg.Schema, opts ...catalog.CreateTableOpt) (*table.Table, error) {
	// A missing namespace is reported before touching Glue, matching the contract
	// callers rely on (an identifier without a database is not a missing table).
	if len(identifier) < 2 {
		return nil, fmt.Errorf("%w: missing namespace or invalid identifier %v", catalog.ErrNoSuchNamespace, identifier)
	}

	database, tableName, err := identifierToGlueTable(identifier)
	if err != nil {
		return nil, err
	}

	// Resolve federation up front so default, explicit-location and `warehouse`
	// creates all route correctly; a missing DB or AccessDenied is non-federated.
	db, err := c.lookupDatabase(ctx, database)
	if err != nil {
		return nil, err
	}

	if db != nil && isS3TablesFederatedDatabase(db) {
		var cfg catalog.CreateTableCfg
		for _, opt := range opts {
			opt(&cfg)
		}

		// S3 Tables assigns storage itself, so reject an explicit location (as pyiceberg does).
		if cfg.Location != "" {
			return nil, fmt.Errorf("cannot specify a location for table %s.%s: S3 Tables manages storage automatically", database, tableName)
		}

		return c.createS3TablesTable(ctx, database, tableName, identifier, schema, opts...)
	}

	// The reporter is resolved once at construction (see NewCatalog), so a bad
	// metrics-reporter-impl already failed there — no per-op guard is needed
	// before mutating the catalog, and the trailing LoadTable reuses the cached
	// reporter.
	staged, err := internal.CreateStagedTable(ctx, c.props, c.namespacePropsFn(db), identifier, schema, c.ioRegistry, opts...)
	if err != nil {
		return nil, err
	}

	// Use the catalog's AWS config, not the ambient chain, for the metadata write.
	ctx = c.withAWSConfig(ctx)
	if err := internal.WriteMetadata(ctx, staged.Table); err != nil {
		return nil, err
	}

	_, err = c.glueSvc.CreateTable(ctx, &glue.CreateTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(database),
		TableInput:   constructTableInput(tableName, staged.Table, nil),
	})
	if err != nil {
		if isAlreadyExistsException(err) {
			return nil, fmt.Errorf("failed to create table %s.%s: %w", database, tableName, catalog.ErrTableAlreadyExists)
		}

		return nil, fmt.Errorf("failed to create table %s.%s: %w", database, tableName, err)
	}

	return c.LoadTable(ctx, identifier)
}

// lookupDatabase returns (nil, nil) for a missing database or AccessDenied so
// create paths proceed as non-federated; other errors are returned.
func (c *Catalog) lookupDatabase(ctx context.Context, database string) (*types.Database, error) {
	db, err := c.getDatabase(ctx, database)
	if err != nil {
		var apiErr smithy.APIError
		if errors.Is(err, catalog.ErrNoSuchNamespace) ||
			(errors.As(err, &apiErr) && apiErr.ErrorCode() == "AccessDeniedException") {
			return nil, nil
		}

		return nil, err
	}

	return db, nil
}

// namespacePropsFn reuses an already-fetched database to avoid a second
// GetDatabase, falling back to a fresh lookup when it is nil.
func (c *Catalog) namespacePropsFn(db *types.Database) internal.GetNamespacePropsFn {
	return func(ctx context.Context, namespace table.Identifier) (iceberg.Properties, error) {
		if db != nil {
			return namespacePropsFromDatabase(db), nil
		}

		return c.LoadNamespaceProperties(ctx, namespace)
	}
}

func isS3TablesFederatedDatabase(db *types.Database) bool {
	return db.FederatedDatabase != nil &&
		strings.EqualFold(aws.ToString(db.FederatedDatabase.ConnectionType), s3TablesConnectionType)
}

func isS3TablesFederatedTable(tbl *types.Table) bool {
	return tbl.FederatedTable != nil &&
		strings.EqualFold(aws.ToString(tbl.FederatedTable.ConnectionType), s3TablesConnectionType)
}

// isS3TablesIcebergEntry also accepts the minimal format=ICEBERG entry, so
// DropTable can clean up after a failed create.
func isS3TablesIcebergEntry(tbl *types.Table) bool {
	if !isS3TablesFederatedTable(tbl) {
		return false
	}
	tableType := tbl.Parameters[tableParamTableType]

	return strings.EqualFold(tableType, glueTypeIceberg) ||
		tableType == glueTypeIcebergRenaming ||
		strings.EqualFold(tbl.Parameters[glueParamFormat], glueTypeIceberg)
}

// createS3TablesTable allocates storage with a minimal entry, then repoints it at
// the written metadata; on commit failure the minimal entry is rolled back.
func (c *Catalog) createS3TablesTable(ctx context.Context, database, tableName string, identifier table.Identifier, schema *iceberg.Schema, opts ...catalog.CreateTableOpt) (*table.Table, error) {
	_, err := c.glueSvc.CreateTable(ctx, &glue.CreateTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(database),
		TableInput: &types.TableInput{
			Name:       aws.String(tableName),
			Parameters: map[string]string{glueParamFormat: glueTypeIceberg},
		},
	})
	if err != nil {
		if isAlreadyExistsException(err) {
			return nil, fmt.Errorf("failed to create table %s.%s: %w", database, tableName, catalog.ErrTableAlreadyExists)
		}

		return nil, fmt.Errorf("failed to allocate S3 Tables storage for %s.%s: %w", database, tableName, err)
	}

	if err := c.commitS3TablesTable(ctx, database, tableName, identifier, schema, opts...); err != nil {
		// Roll back with a detached context so a cancelled create still removes
		// the minimal entry (S3 Tables enforces per-account table limits).
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), renameCleanupTimeout)
		defer cancel()
		if _, delErr := c.glueSvc.DeleteTable(cleanupCtx, &glue.DeleteTableInput{
			CatalogId:    c.catalogId,
			DatabaseName: aws.String(database),
			Name:         aws.String(tableName),
		}); delErr != nil {
			return nil, errors.Join(err, fmt.Errorf("failed to clean up allocated table %s.%s: %w", database, tableName, delErr))
		}

		return nil, err
	}

	// The table is committed; load it outside the rollback scope so a transient
	// read failure does not delete an already-created table.
	return c.LoadTable(ctx, identifier)
}

// commitS3TablesTable writes metadata to the service-assigned location and repoints
// the Glue entry; the caller reloads, so a read failure never triggers rollback.
func (c *Catalog) commitS3TablesTable(ctx context.Context, database, tableName string, identifier table.Identifier, schema *iceberg.Schema, opts ...catalog.CreateTableOpt) error {
	// Use the catalog's AWS config for WriteMetadata and the staged.FS cleanup below.
	ctx = c.withAWSConfig(ctx)

	allocated, err := c.glueSvc.GetTable(ctx, &glue.GetTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(database),
		Name:         aws.String(tableName),
	})
	if err != nil {
		return fmt.Errorf("failed to load allocated S3 Tables table %s.%s: %w", database, tableName, err)
	}
	if allocated == nil || allocated.Table == nil || allocated.Table.StorageDescriptor == nil {
		return fmt.Errorf("S3 Tables did not return a storage descriptor for %s.%s", database, tableName)
	}
	managedLocation := aws.ToString(allocated.Table.StorageDescriptor.Location)
	if managedLocation == "" {
		return fmt.Errorf("S3 Tables did not assign a storage location for %s.%s", database, tableName)
	}
	if allocated.Table.VersionId == nil {
		return fmt.Errorf("cannot commit table %s.%s: because Glue table version id is missing", database, tableName)
	}

	// Copy rather than append onto the caller's opts, whose backing array may
	// have spare capacity we would otherwise clobber.
	stagedOpts := make([]catalog.CreateTableOpt, len(opts), len(opts)+1)
	copy(stagedOpts, opts)
	stagedOpts = append(stagedOpts, catalog.WithLocation(managedLocation))

	staged, err := internal.CreateStagedTable(ctx, c.props, c.LoadNamespaceProperties, identifier, schema, c.ioRegistry, stagedOpts...)
	if err != nil {
		return err
	}

	if err := internal.WriteMetadata(ctx, staged.Table); err != nil {
		return err
	}

	// S3 Tables ignores TableType on this repoint (verified live) and keeps its own
	// service type on read, which getRawTable tolerates.
	_, err = c.glueSvc.UpdateTable(ctx, &glue.UpdateTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(database),
		TableInput:   constructTableInput(tableName, staged.Table, allocated.Table),
		VersionId:    allocated.Table.VersionId,
		SkipArchive:  aws.Bool(c.props.GetBool(SkipArchive, SkipArchiveDefault)),
	})
	if err != nil {
		// Best-effort: drop the metadata object we just wrote; for S3 Tables the
		// managed location may be unreachable, so leave any remainder to the service.
		// The commit may have failed on ctx's cancellation, so do not inherit it.
		cleanupCtx := context.WithoutCancel(ctx)
		if fs, fsErr := staged.FS(cleanupCtx); fsErr == nil {
			_ = fs.Remove(cleanupCtx, staged.MetadataLocation())
		}

		return fmt.Errorf("failed to commit S3 Tables table %s.%s: %w", database, tableName, err)
	}

	return nil
}

// RegisterTable registers a new table using existing metadata.
func (c *Catalog) RegisterTable(ctx context.Context, identifier table.Identifier, metadataLocation string) (*table.Table, error) {
	database, tableName, err := identifierToGlueTable(identifier)
	if err != nil {
		return nil, err
	}

	// Read the metadata file. The reporter is intentionally not wired here: the
	// tail c.LoadTable(...) re-resolves it through convertGlueToIceberg, and the
	// table built below is discarded after constructTableInput.
	tbl, err := table.NewFromLocation(
		c.withAWSConfig(ctx),
		[]string{tableName},
		metadataLocation,
		c.fileSystem(metadataLocation),
		c,
		table.WithScanPlanningIOProperties(c.props),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to read table metadata from %s: %w", metadataLocation, err)
	}

	_, err = c.glueSvc.CreateTable(ctx, &glue.CreateTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(database),
		TableInput:   constructTableInput(tableName, tbl, nil),
	})
	if err != nil {
		if isAlreadyExistsException(err) {
			return nil, fmt.Errorf("failed to register table %s.%s: %w", database, tableName, catalog.ErrTableAlreadyExists)
		}

		return nil, fmt.Errorf("failed to register table %s.%s: %w", database, tableName, err)
	}

	return c.LoadTable(ctx, identifier)
}

func (c *Catalog) CommitTable(ctx context.Context, identifier table.Identifier, requirements []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	// Load current table
	database, tableName, err := identifierToGlueTable(identifier)
	if err != nil {
		return nil, "", err
	}

	currentGlueTable, err := c.getTable(ctx, database, tableName)
	if err != nil && !errors.Is(err, catalog.ErrNoSuchTable) {
		return nil, "", err
	}

	var current *table.Table
	if currentGlueTable != nil {
		current, err = c.convertGlueToIceberg(ctx, currentGlueTable)
		if err != nil {
			return nil, "", err
		}
	}

	// Create a staging table with the updates applied
	staged, err := internal.UpdateAndStageTable(ctx, c.props, current, identifier, requirements, updates, c, c.ioRegistry)
	if err != nil {
		return nil, "", err
	}
	if current != nil && staged.Metadata().Equals(current.Metadata()) {
		return current.Metadata(), current.MetadataLocation(), nil
	}
	// Use the catalog's AWS config, not the ambient chain, for the metadata write.
	ctx = c.withAWSConfig(ctx)
	if err := internal.WriteMetadata(ctx, staged.Table); err != nil {
		return nil, "", err
	}

	var ambiguous atomic.Bool
	if current != nil {
		if currentGlueTable.VersionId == nil {
			return nil, "", fmt.Errorf("cannot commit table %s.%s: because Glue table version id is missing", database, tableName)
		}
		_, err = c.glueSvc.UpdateTable(ctx, &glue.UpdateTableInput{
			CatalogId:    c.catalogId,
			DatabaseName: aws.String(database),
			TableInput:   constructTableInput(tableName, staged.Table, currentGlueTable),
			// use `VersionId` to implement optimistic locking
			VersionId:   currentGlueTable.VersionId,
			SkipArchive: aws.Bool(c.props.GetBool(SkipArchive, SkipArchiveDefault)),
		}, trackAmbiguousCommit(&ambiguous))
	} else {
		_, err = c.glueSvc.CreateTable(ctx, &glue.CreateTableInput{
			CatalogId:    c.catalogId,
			DatabaseName: aws.String(database),
			TableInput:   constructTableInput(tableName, staged.Table, nil),
		}, trackAmbiguousCommit(&ambiguous))
	}
	if err != nil {
		if ambiguous.Load() {
			return c.confirmAmbiguousCommit(ctx, database, tableName, staged.Table, err)
		}
		// Glue's optimistic locking surfaces a VersionId mismatch as
		// ConcurrentModificationException; wrap with table.ErrCommitFailed so
		// Table.doCommit retries the conflict.
		if current != nil && isConcurrentModificationException(err) {
			return nil, "", fmt.Errorf("%w: %w", table.ErrCommitFailed, err)
		}
		if current == nil && isAlreadyExistsException(err) {
			return nil, "", fmt.Errorf("failed to create table %s.%s: %w", database, tableName, catalog.ErrTableAlreadyExists)
		}

		return nil, "", err
	}

	return staged.Metadata(), staged.MetadataLocation(), nil
}

// trackAmbiguousCommit observes each HTTP attempt inside the AWS SDK retry loop
// after protocol error deserialization. An attempt is ambiguous if it fails
// after connecting (or with a non-dial transport error), receives a non-4xx
// status, fails body deserialization on a 4xx response, or returns HTTP 400
// OperationTimeoutException.
func trackAmbiguousCommit(ambiguous *atomic.Bool) func(*glue.Options) {
	return glue.WithAPIOptions(func(stack *middleware.Stack) error {
		return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc(
			"IcebergGlueCommitAttemptTracker",
			func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (
				middleware.DeserializeOutput, middleware.Metadata, error,
			) {
				var connected atomic.Bool
				traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
					GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
				})
				out, md, err := next.HandleDeserialize(traceCtx, in)
				resp, _ := out.RawResponse.(*smithyhttp.Response)
				if isAmbiguousCommitAttempt(resp, err, connected.Load()) {
					ambiguous.Store(true)
				}

				return out, md, err
			},
		), middleware.Before)
	})
}

func isAmbiguousCommitAttempt(resp *smithyhttp.Response, err error, connected bool) bool {
	if resp == nil || resp.Response == nil || resp.StatusCode == 0 {
		if !connected {
			if opErr, ok := errors.AsType[*net.OpError](err); ok && (opErr.Op == "dial" || opErr.Op == "proxyconnect") {
				return false
			}
		}

		return true
	}
	if resp.StatusCode >= http.StatusBadRequest && resp.StatusCode < http.StatusInternalServerError {
		if _, ok := errors.AsType[*smithy.DeserializationError](err); ok {
			return true
		}

		return isOperationTimeoutException(err)
	}

	return true
}

func isOperationTimeoutException(err error) bool {
	if _, ok := errors.AsType[*types.OperationTimeoutException](err); ok {
		return true
	}
	apiErr, ok := errors.AsType[smithy.APIError](err)

	return ok && apiErr.ErrorCode() == "OperationTimeoutException"
}

func (c *Catalog) confirmAmbiguousCommit(ctx context.Context, database, tableName string, staged *table.Table, commitErr error) (table.Metadata, string, error) {
	landed, checkErr := c.isCommitLanded(ctx, database, tableName, staged.MetadataLocation())
	if checkErr != nil {
		// Format with %v so neither commitErr nor checkErr can expose
		// table.ErrCommitFailed or table.ErrCommitRejected to Table.doCommit.
		return nil, "", fmt.Errorf("%w for table %s.%s after ambiguous failure (%v): failed to confirm commit status: %v",
			ErrCommitStateUnknown, database, tableName, commitErr, checkErr)
	}
	if landed {
		return staged.Metadata(), staged.MetadataLocation(), nil
	}

	return nil, "", fmt.Errorf("%w for table %s.%s after ambiguous failure: %v",
		ErrCommitStateUnknown, database, tableName, commitErr)
}

func (c *Catalog) isCommitLanded(ctx context.Context, database, tableName, metadataLocation string) (bool, error) {
	glueTable, err := c.getTable(ctx, database, tableName)
	if err != nil {
		if errors.Is(err, catalog.ErrNoSuchTable) {
			return false, nil
		}

		return false, err
	}
	if glueTable.Parameters[tableParamMetadataLocation] == metadataLocation ||
		glueTable.Parameters[tableParamPreviousMetadataLocation] == metadataLocation {
		return true, nil
	}

	reloaded, err := c.convertGlueToIceberg(ctx, glueTable)
	if err != nil {
		return false, err
	}
	for entry := range reloaded.Metadata().PreviousFiles() {
		if entry.MetadataFile == metadataLocation {
			return true, nil
		}
	}

	return false, nil
}

// DropTable deletes an Iceberg table from the Glue catalog.
func (c *Catalog) DropTable(ctx context.Context, identifier table.Identifier) error {
	database, tableName, err := identifierToGlueTable(identifier)
	if err != nil {
		return err
	}

	// Use the raw lookup so an explicit drop can recover a source left claimed
	// by a rename process that terminated before delete or rollback.
	glueTable, err := c.getRawTable(ctx, database, tableName)
	if err != nil {
		return err
	}
	tableType := glueTable.Parameters[tableParamTableType]
	isIceberg := strings.EqualFold(tableType, glueTypeIceberg) || tableType == glueTypeIcebergRenaming
	// Also allow a minimal federated S3 Tables entry (format=ICEBERG, no
	// table_type) so a failed create can be cleaned up through DropTable.
	if !isIceberg && !isS3TablesIcebergEntry(glueTable) {
		return fmt.Errorf("table %s.%s is not an iceberg table", database, tableName)
	}

	params := &glue.DeleteTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(database),
		Name:         aws.String(tableName),
	}
	_, err = c.glueSvc.DeleteTable(ctx, params)
	if err != nil {
		return fmt.Errorf("failed to drop table %s.%s: %w", database, tableName, err)
	}

	return nil
}

func (c *Catalog) PurgeTable(ctx context.Context, identifier table.Identifier) error {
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

// RenameTable renames an Iceberg table in the Glue catalog.
func (c *Catalog) RenameTable(ctx context.Context, from, to table.Identifier) (*table.Table, error) {
	fromDatabase, fromTable, err := identifierToGlueTable(from)
	if err != nil {
		return nil, err
	}

	toDatabase, toTable, err := identifierToGlueTable(to)
	if err != nil {
		return nil, err
	}

	exists, err := c.CheckNamespaceExists(ctx, DatabaseIdentifier(toDatabase))
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("%w: %s", catalog.ErrNoSuchNamespace, to)
	}

	// Fetch the existing Glue table to copy the metadata into the new table.
	fromGlueTable, err := c.getTable(ctx, fromDatabase, fromTable)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch the table %s.%s: %w", fromDatabase, fromTable, err)
	}
	// Copy-then-delete could leave the destination pointing at storage S3 Tables
	// reclaims when the source is dropped.
	if isS3TablesFederatedTable(fromGlueTable) {
		return nil, fmt.Errorf("cannot rename table %s.%s: renaming is not supported for S3 Tables managed tables", fromDatabase, fromTable)
	}
	if aws.ToString(fromGlueTable.VersionId) == "" {
		return nil, fmt.Errorf("failed to rename the table %s.%s: Glue table version id is missing", fromDatabase, fromTable)
	}

	// Create the new table.
	_, err = c.glueSvc.CreateTable(ctx, &glue.CreateTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(toDatabase),
		TableInput:   glueTableInput(toTable, fromGlueTable),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the table %s.%s: %w", toDatabase, toTable, err)
	}

	// Claim the source with a conditional update before issuing Glue's
	// unconditional delete. Changing table_type makes new Iceberg writers refuse
	// the source, while VersionId rejects writers that loaded the previous version.
	renameToken := fmt.Sprintf("%s.%s@%s", toDatabase, toTable, aws.ToString(fromGlueTable.VersionId))
	claimInput := glueTableInput(fromTable, fromGlueTable)
	claimInput.Parameters[tableParamTableType] = glueTypeIcebergRenaming
	claimInput.Parameters[tableParamRenameToken] = renameToken
	_, err = c.glueSvc.UpdateTable(ctx, &glue.UpdateTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(fromDatabase),
		TableInput:   claimInput,
		VersionId:    fromGlueTable.VersionId,
		SkipArchive:  aws.Bool(c.props.GetBool(SkipArchive, SkipArchiveDefault)),
	})
	if err != nil {
		if isConcurrentModificationException(err) {
			err = fmt.Errorf("%w: source table changed during rename: %w", table.ErrCommitFailed, err)

			return nil, errors.Join(err, c.rollbackRenameDestination(ctx, toDatabase, toTable))
		}
		err = fmt.Errorf("failed to claim the table %s.%s for rename: %w", fromDatabase, fromTable, err)

		return nil, errors.Join(err, c.recoverAmbiguousRenameClaim(
			ctx, fromDatabase, fromTable, fromGlueTable, renameToken, toDatabase, toTable,
		))
	}

	// Drop the old table.
	_, err = c.glueSvc.DeleteTable(ctx, &glue.DeleteTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(fromDatabase),
		Name:         aws.String(fromTable),
	})
	if err != nil {
		deleteErr := fmt.Errorf("failed to delete the source table %s.%s after claiming it for rename: %w", fromDatabase, fromTable, err)
		rollbackErr := c.rollbackClaimedRename(ctx, fromDatabase, fromTable, fromGlueTable, renameToken, toDatabase, toTable)

		return nil, errors.Join(deleteErr, rollbackErr)
	}

	return c.LoadTable(ctx, to)
}

func (c *Catalog) rollbackRenameDestination(ctx context.Context, database, tableName string) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), renameCleanupTimeout)
	defer cancel()

	return c.deleteRenameDestination(cleanupCtx, database, tableName)
}

func (c *Catalog) deleteRenameDestination(ctx context.Context, database, tableName string) error {
	_, err := c.glueSvc.DeleteTable(ctx, &glue.DeleteTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(database),
		Name:         aws.String(tableName),
	})
	if err != nil {
		return fmt.Errorf("failed to roll back rename destination %s.%s: %w", database, tableName, err)
	}

	return nil
}

func (c *Catalog) recoverAmbiguousRenameClaim(ctx context.Context, fromDatabase, fromTable string, original *types.Table, renameToken, toDatabase, toTable string) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), renameCleanupTimeout)
	defer cancel()

	current, err := c.getRawTable(cleanupCtx, fromDatabase, fromTable)
	if err != nil {
		return fmt.Errorf("could not determine whether source table %s.%s was claimed; rename destination retained: %w", fromDatabase, fromTable, err)
	}

	if current.Parameters[tableParamTableType] == glueTypeIcebergRenaming &&
		current.Parameters[tableParamRenameToken] == renameToken {
		return c.restoreClaimedRename(cleanupCtx, fromDatabase, fromTable, original, current, toDatabase, toTable)
	}
	if strings.EqualFold(current.Parameters[tableParamTableType], glueTypeIceberg) {
		return c.deleteRenameDestination(cleanupCtx, toDatabase, toTable)
	}

	return fmt.Errorf("could not determine whether source table %s.%s was claimed because its state changed; rename destination retained", fromDatabase, fromTable)
}

func (c *Catalog) rollbackClaimedRename(ctx context.Context, fromDatabase, fromTable string, original *types.Table, renameToken, toDatabase, toTable string) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), renameCleanupTimeout)
	defer cancel()

	current, err := c.getRawTable(cleanupCtx, fromDatabase, fromTable)
	if err != nil {
		return fmt.Errorf("failed to reload claimed source table %s.%s for rollback: %w", fromDatabase, fromTable, err)
	}
	if current.Parameters[tableParamTableType] != glueTypeIcebergRenaming || current.Parameters[tableParamRenameToken] != renameToken {
		return fmt.Errorf("cannot restore source table %s.%s: rename claim changed", fromDatabase, fromTable)
	}

	return c.restoreClaimedRename(cleanupCtx, fromDatabase, fromTable, original, current, toDatabase, toTable)
}

func (c *Catalog) restoreClaimedRename(ctx context.Context, fromDatabase, fromTable string, original, current *types.Table, toDatabase, toTable string) error {
	if aws.ToString(current.VersionId) == "" {
		return fmt.Errorf("cannot restore source table %s.%s: claimed Glue table version id is missing", fromDatabase, fromTable)
	}

	_, err := c.glueSvc.UpdateTable(ctx, &glue.UpdateTableInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(fromDatabase),
		TableInput:   glueTableInput(fromTable, original),
		VersionId:    current.VersionId,
		SkipArchive:  aws.Bool(c.props.GetBool(SkipArchive, SkipArchiveDefault)),
	})
	if err != nil {
		return fmt.Errorf("failed to restore source table %s.%s after rename failure: %w", fromDatabase, fromTable, err)
	}

	if err := c.deleteRenameDestination(ctx, toDatabase, toTable); err != nil {
		return fmt.Errorf("restored source table but failed to roll back rename destination %s.%s: %w", toDatabase, toTable, err)
	}

	return nil
}

// CheckTableExists returns if an Iceberg table exists in the Glue catalog.
func (c *Catalog) CheckTableExists(ctx context.Context, identifier table.Identifier) (bool, error) {
	database, tableName, err := identifierToGlueTable(identifier)
	if err != nil {
		return false, err
	}

	_, err = c.getTable(ctx, database, tableName)
	if err != nil {
		if errors.Is(err, catalog.ErrNoSuchTable) {
			return false, nil
		}

		return false, err
	}

	return true, nil
}

// CreateNamespace creates a new Iceberg namespace in the Glue catalog.
func (c *Catalog) CreateNamespace(ctx context.Context, namespace table.Identifier, props iceberg.Properties) error {
	database, err := identifierToGlueDatabase(namespace)
	if err != nil {
		return err
	}

	_, err = c.glueSvc.CreateDatabase(ctx, &glue.CreateDatabaseInput{
		CatalogId:     c.catalogId,
		DatabaseInput: constructDatabaseInput(database, props),
	})
	if err != nil {
		if isAlreadyExistsException(err) {
			return fmt.Errorf("failed to create database %s: %w", database, catalog.ErrNamespaceAlreadyExists)
		}

		return fmt.Errorf("failed to create database %s: %w", database, err)
	}

	return nil
}

func (c *Catalog) CheckNamespaceExists(ctx context.Context, namespace table.Identifier) (bool, error) {
	databaseName, err := identifierToGlueDatabase(namespace)
	if err != nil {
		return false, err
	}

	_, err = c.getDatabase(ctx, databaseName)
	if err != nil {
		if errors.Is(err, catalog.ErrNoSuchNamespace) {
			return false, nil
		}

		return false, err
	}

	return true, nil
}

// DropNamespace deletes an Iceberg namespace from the Glue catalog.
func (c *Catalog) DropNamespace(ctx context.Context, namespace table.Identifier) error {
	databaseName, err := identifierToGlueDatabase(namespace)
	if err != nil {
		return err
	}

	// Check if the database exists and is an iceberg database.
	_, err = c.getDatabase(ctx, databaseName)
	if err != nil {
		return err
	}

	// Glue has no conditional database delete, so a concurrent table creation can still race this check.
	tables, err := c.glueSvc.GetTables(ctx, &glue.GetTablesInput{
		CatalogId:    c.catalogId,
		DatabaseName: aws.String(databaseName),
		MaxResults:   aws.Int32(1),
	})
	if err != nil {
		return fmt.Errorf("failed to list tables in namespace %s: %w", databaseName, err)
	}
	if len(tables.TableList) > 0 {
		tableType := "non-Iceberg"
		if strings.EqualFold(tables.TableList[0].Parameters[tableParamTableType], glueTypeIceberg) {
			tableType = "Iceberg"
		}

		return fmt.Errorf("%w: cannot drop namespace %s because it still contains %s tables",
			catalog.ErrNamespaceNotEmpty, databaseName, tableType)
	}

	params := &glue.DeleteDatabaseInput{CatalogId: c.catalogId, Name: aws.String(databaseName)}
	_, err = c.glueSvc.DeleteDatabase(ctx, params)
	if err != nil {
		return fmt.Errorf("failed to drop namespace %s: %w", databaseName, err)
	}

	return nil
}

// LoadNamespaceProperties loads the properties of an Iceberg namespace from the Glue catalog.
func (c *Catalog) LoadNamespaceProperties(ctx context.Context, namespace table.Identifier) (iceberg.Properties, error) {
	databaseName, err := identifierToGlueDatabase(namespace)
	if err != nil {
		return nil, err
	}

	database, err := c.getDatabase(ctx, databaseName)
	if err != nil {
		return nil, err
	}

	return namespacePropsFromDatabase(database), nil
}

// namespacePropsFromDatabase converts a Glue database into namespace properties,
// normalizing the description key and surfacing the database location.
func namespacePropsFromDatabase(database *types.Database) iceberg.Properties {
	props := make(map[string]string)
	if database.Parameters != nil {
		maps.Copy(props, database.Parameters)
	}
	if description, ok := props[legacyPropsKeyDescription]; ok {
		delete(props, legacyPropsKeyDescription)
		if _, hasComment := props[PropsKeyDescription]; !hasComment {
			props[PropsKeyDescription] = description
		}
	}
	if database.Description != nil {
		props[PropsKeyDescription] = aws.ToString(database.Description)
	}
	if database.LocationUri != nil {
		props[PropsKeyLocation] = aws.ToString(database.LocationUri)
	}

	return props
}

// UpdateNamespaceProperties updates the properties of an Iceberg namespace in the Glue catalog.
// The removals list contains the keys to remove, and the updates map contains the keys and values to update.
func (c *Catalog) UpdateNamespaceProperties(ctx context.Context, namespace table.Identifier,
	removals []string, updates iceberg.Properties,
) (catalog.PropertiesUpdateSummary, error) {
	currentProps, err := c.LoadNamespaceProperties(ctx, namespace)
	if err != nil {
		return catalog.PropertiesUpdateSummary{}, err
	}

	updatedProperties, propertiesUpdateSummary, err := internal.GetUpdatedPropsAndUpdateSummary(currentProps, removals, updates)
	if err != nil {
		return catalog.PropertiesUpdateSummary{}, err
	}

	databaseName, _ := identifierToGlueDatabase(namespace)

	_, err = c.glueSvc.UpdateDatabase(ctx, &glue.UpdateDatabaseInput{
		CatalogId:     c.catalogId,
		Name:          aws.String(databaseName),
		DatabaseInput: constructDatabaseInput(databaseName, updatedProperties),
	})
	if err != nil {
		return catalog.PropertiesUpdateSummary{}, fmt.Errorf("failed to update namespace properties %s: %w", databaseName, err)
	}

	return propertiesUpdateSummary, nil
}

// ListNamespaces returns a list of Iceberg namespaces from the given Glue catalog.
func (c *Catalog) ListNamespaces(ctx context.Context, parent table.Identifier) ([]table.Identifier, error) {
	params := &glue.GetDatabasesInput{
		CatalogId: c.catalogId,
	}

	if len(parent) > 0 {
		return nil, errors.New("hierarchical namespace is not supported")
	}

	var icebergNamespaces []table.Identifier

	paginator := glue.NewGetDatabasesPaginator(c.glueSvc, params)
	for paginator.HasMorePages() {
		rsp, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to list databases: %w", err)
		}

		for _, database := range rsp.DatabaseList {
			icebergNamespaces = append(icebergNamespaces, DatabaseIdentifier(aws.ToString(database.Name)))
		}
	}

	return icebergNamespaces, nil
}

// GetTable loads a table from the Glue Catalog using the given database and table name.
func (c *Catalog) getTable(ctx context.Context, database, tableName string) (*types.Table, error) {
	tbl, err := c.getRawTable(ctx, database, tableName)
	if err != nil {
		return nil, err
	}

	tableType := tbl.Parameters[tableParamTableType]
	if tableType == glueTypeIcebergRenaming {
		return nil, fmt.Errorf("%w: table %s.%s is being renamed", table.ErrCommitFailed, database, tableName)
	}
	if !strings.EqualFold(tableType, glueTypeIceberg) {
		return nil, fmt.Errorf("table %s.%s is not an iceberg table", database, tableName)
	}

	return tbl, nil
}

func (c *Catalog) getRawTable(ctx context.Context, database, tableName string) (*types.Table, error) {
	tblRes, err := c.glueSvc.GetTable(ctx,
		&glue.GetTableInput{
			CatalogId:    c.catalogId,
			DatabaseName: aws.String(database),
			Name:         aws.String(tableName),
		},
	)
	if err != nil {
		if _, ok := errors.AsType[*types.EntityNotFoundException](err); ok {
			return nil, fmt.Errorf("failed to get table %s.%s: %w", database, tableName, catalog.ErrNoSuchTable)
		}

		return nil, fmt.Errorf("failed to get table %s.%s: %w", database, tableName, err)
	}
	if tblRes == nil || tblRes.Table == nil {
		return nil, fmt.Errorf("failed to get table %s.%s: missing Glue table response", database, tableName)
	}

	// S3 Tables entries carry a service TableType (e.g. "customer"); accept those
	// only when federated and marked Iceberg, not for every database.
	isExternalTable := aws.ToString(tblRes.Table.TableType) == glueTableType
	if !isExternalTable && !isS3TablesIcebergEntry(tblRes.Table) {
		return nil, fmt.Errorf("table %s.%s is not an EXTERNAL_TABLE", database, tableName)
	}

	return tblRes.Table, nil
}

func (c *Catalog) convertGlueToIceberg(ctx context.Context, glueTable *types.Table) (*table.Table, error) {
	if glueTable == nil {
		return nil, errors.New("missing table")
	}

	if glueTable.Name == nil {
		return nil, errors.New("missing table name")
	}

	tableName := aws.ToString(glueTable.Name)

	if glueTable.DatabaseName == nil {
		return nil, fmt.Errorf("missing database name for table %s", tableName)
	}
	database := aws.ToString(glueTable.DatabaseName)

	if len(glueTable.Parameters) == 0 {
		return nil, fmt.Errorf("missing parameters for table %s", tableName)
	}

	// Keep this case-insensitive check consistent with getTable and filterTableListByType.
	if !strings.EqualFold(glueTable.Parameters[tableParamTableType], glueTypeIceberg) {
		if glueTable.Parameters[tableParamTableType] == glueTypeIcebergRenaming {
			return nil, fmt.Errorf("%w: table %s.%s is being renamed", table.ErrCommitFailed, database, tableName)
		}

		return nil, fmt.Errorf("table %s.%s is not an iceberg table", database, tableName)
	}

	metadataLocation, ok := glueTable.Parameters[tableParamMetadataLocation]
	if !ok {
		return nil, fmt.Errorf("missing metadata location for table %s", tableName)
	}

	reporter, err := c.reporter.Get(c.props)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize metrics reporter: %w", err)
	}

	icebergTable, err := table.NewFromLocation(
		c.withAWSConfig(ctx),
		TableIdentifier(database, tableName),
		metadataLocation,
		c.fileSystem(metadataLocation),
		c,
		table.WithMetricsReporter(reporter),
		table.WithScanPlanningIOProperties(c.props),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create iceberg table from location %s: %w", metadataLocation, err)
	}

	return icebergTable, nil
}

func (c *Catalog) withAWSConfig(ctx context.Context) context.Context {
	if c.awsCfg == nil {
		return ctx
	}

	return awsconfig.NewContext(ctx, c.awsCfg)
}

func (c *Catalog) fileSystem(location string) table.FSysF {
	loadFS := internal.LoadFSFuncWithRegistry(c.ioRegistry, c.props, location)

	return func(ctx context.Context) (io.IO, error) {
		return loadFS(c.withAWSConfig(ctx))
	}
}

// GetDatabase loads a database from the Glue Catalog using the given database name.
func (c *Catalog) getDatabase(ctx context.Context, databaseName string) (*types.Database, error) {
	database, err := c.glueSvc.GetDatabase(ctx, &glue.GetDatabaseInput{CatalogId: c.catalogId, Name: aws.String(databaseName)})
	if err != nil {
		if _, ok := errors.AsType[*types.EntityNotFoundException](err); ok {
			return nil, fmt.Errorf("failed to get namespace %s: %w", databaseName, catalog.ErrNoSuchNamespace)
		}

		return nil, fmt.Errorf("failed to get namespace %s: %w", databaseName, err)
	}

	return database.Database, nil
}

func identifierToGlueTable(identifier table.Identifier) (string, string, error) {
	if err := catalog.ValidateTableIdentifier(identifier); err != nil {
		return "", "", err
	}
	if len(identifier) != 2 {
		return "", "", fmt.Errorf("%w: expected [database, table], got %v", catalog.ErrNoSuchTable, identifier)
	}

	return identifier[0], identifier[1], nil
}

func identifierToGlueDatabase(identifier table.Identifier) (string, error) {
	if len(identifier) != 1 {
		return "", fmt.Errorf("invalid identifier, missing database name: %v", identifier)
	}

	return identifier[0], nil
}

// TableIdentifier returns a glue table identifier for an Iceberg table in the format [database, table].
func TableIdentifier(database string, tableName string) table.Identifier {
	return []string{database, tableName}
}

// DatabaseIdentifier returns a database identifier for a Glue database in the format [database].
func DatabaseIdentifier(database string) table.Identifier {
	return []string{database}
}

func filterTableListByType(database string, tableList []types.Table, tableType string) []table.Identifier {
	var filtered []table.Identifier
	for _, tbl := range tableList {
		if !strings.EqualFold(tbl.Parameters[tableParamTableType], tableType) {
			continue
		}
		filtered = append(filtered, TableIdentifier(database, aws.ToString(tbl.Name)))
	}

	return filtered
}

func constructParameters(staged *table.Table, previousGlueTable *types.Table) map[string]string {
	parameters := make(map[string]string)
	if previousGlueTable != nil {
		maps.Copy(parameters, previousGlueTable.Parameters)
	}

	maps.Copy(parameters, staged.Properties())
	delete(parameters, tableParamPreviousMetadataLocation)
	delete(parameters, PropsKeyDescription)
	delete(parameters, legacyPropsKeyDescription)

	if previousGlueTable != nil {
		if previousMetadataLocation, ok := previousGlueTable.Parameters[tableParamMetadataLocation]; ok {
			parameters[tableParamPreviousMetadataLocation] = previousMetadataLocation
		}
	}
	parameters[tableParamTableType] = glueTypeIceberg
	parameters[tableParamMetadataLocation] = staged.MetadataLocation()

	return parameters
}

func constructTableInput(tableName string, staged *table.Table, previousGlueTable *types.Table) *types.TableInput {
	var existingColumns []types.Column
	if previousGlueTable != nil && previousGlueTable.StorageDescriptor != nil {
		existingColumns = previousGlueTable.StorageDescriptor.Columns
	}

	tableInput := &types.TableInput{
		Name:       aws.String(tableName),
		TableType:  aws.String(glueTableType),
		Parameters: constructParameters(staged, previousGlueTable),
		StorageDescriptor: &types.StorageDescriptor{
			Location: aws.String(staged.Location()),
			Columns:  schemasToGlueColumns(staged.Metadata(), existingColumns),
		},
	}

	if comment, ok := descriptionProperty(staged.Properties()); ok {
		tableInput.Description = aws.String(comment)
	}

	return tableInput
}

func glueTableInput(tableName string, tbl *types.Table) *types.TableInput {
	parameters := maps.Clone(tbl.Parameters)
	if parameters == nil {
		parameters = make(map[string]string)
	}

	return &types.TableInput{
		Name:              aws.String(tableName),
		Description:       tbl.Description,
		LastAccessTime:    tbl.LastAccessTime,
		LastAnalyzedTime:  tbl.LastAnalyzedTime,
		Owner:             tbl.Owner,
		Parameters:        parameters,
		PartitionKeys:     tbl.PartitionKeys,
		Retention:         tbl.Retention,
		StorageDescriptor: tbl.StorageDescriptor,
		TableType:         tbl.TableType,
		TargetTable:       tbl.TargetTable,
		ViewExpandedText:  tbl.ViewExpandedText,
		ViewOriginalText:  tbl.ViewOriginalText,
	}
}

func constructDatabaseInput(database string, props iceberg.Properties) *types.DatabaseInput {
	databaseInput := &types.DatabaseInput{
		Name: aws.String(database),
	}

	if description, ok := descriptionProperty(props); ok {
		databaseInput.Description = aws.String(description)
	}

	parameters := map[string]string{}
	for k, v := range props {
		switch k {
		case PropsKeyDescription, legacyPropsKeyDescription:
		case PropsKeyLocation:
			databaseInput.LocationUri = aws.String(v)
		default:
			parameters[k] = v
		}
	}

	databaseInput.Parameters = parameters

	return databaseInput
}

func descriptionProperty(props iceberg.Properties) (string, bool) {
	if description, ok := props[PropsKeyDescription]; ok {
		return description, true
	}

	description, ok := props[legacyPropsKeyDescription]

	return description, ok
}

// isConcurrentModificationException reports whether err is or wraps
// Glue's optimistic-locking conflict signal. The SDK type has no
// Is(error) bool, so errors.Is would do interface-value equality
// against a fresh empty struct and never match — errors.As with a
// throwaway target is the idiomatic type-only check, and we cannot
// add an Is method to a type from another package.
func isConcurrentModificationException(err error) bool {
	return errors.As(err, new(*types.ConcurrentModificationException))
}

// isAlreadyExistsException reports whether err is or wraps Glue's
// AlreadyExistsException. The SDK type has no Is method, so errors.As is used
// for a type-only check.
func isAlreadyExistsException(err error) bool {
	return errors.As(err, new(*types.AlreadyExistsException))
}
