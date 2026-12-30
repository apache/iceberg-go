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
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/alexflint/go-arg"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	dynamocat "github.com/apache/iceberg-go/catalog/dynamodb"
	"github.com/apache/iceberg-go/catalog/glue"
	"github.com/apache/iceberg-go/catalog/hadoop"
	"github.com/apache/iceberg-go/catalog/hive"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/view"

	// Register the Google auth manager so rest.auth.type=google resolves from
	// the CLI. golang.org/x/oauth2/google is already linked via io/gocloud/gcs.
	_ "github.com/apache/iceberg-go/catalog/rest/googleauth"

	// Register the AWS SigV4 signer backend so the --sigv4 / signing-region /
	// signing-name flags work. catalog/rest itself no longer links the AWS SDK;
	// the CLI already pulls it in via catalog/glue, so this adds no new weight.
	_ "github.com/apache/iceberg-go/catalog/rest/sigv4"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	"github.com/apache/iceberg-go/config"
	_ "github.com/apache/iceberg-go/io/gocloud"
	"github.com/apache/iceberg-go/table"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	// The default CLI binary only compiles in sqliteshim. Other database/sql
	// drivers (postgres, mysql, mssql, oracle) require a custom build.
	_ "github.com/uptrace/bun/driver/sqliteshim"
)

// Subcommand structs

type ListCmd struct {
	Parent   string `arg:"positional" help:"catalog parent namespace"`
	PageSize int    `arg:"--page-size" help:"page size for paginated list requests (REST catalog only); 0 uses the catalog default"`
	Views    bool   `arg:"--views" help:"list views instead of tables"`
}

type DescribeCmd struct {
	Identifier string `arg:"positional,required" help:"fully qualified identifier, or 'namespace', 'table' or 'view' followed by an identifier"`
	Target     string `arg:"positional" help:"fully qualified namespace, table or view"`
}

type SchemaCmd struct {
	TableID      string `arg:"positional,required" help:"full path to a table"`
	ShowDefaults bool   `arg:"--show-defaults" help:"show initial-default and write-default values"`
}

type SpecCmd struct {
	TableID string `arg:"positional,required" help:"full path to a table"`
}

type UuidCmd struct {
	TableID string `arg:"positional,required" help:"full path to a table"`
}

type LocationCmd struct {
	TableID string `arg:"positional,required" help:"full path to a table"`
}

type FilesCmd struct {
	TableID          string `arg:"positional,required" help:"full path to a table"`
	History          bool   `arg:"--history" help:"show all snapshots"`
	ScanPlanningMode string `arg:"--scan-planning-mode" help:"local walks the manifests; remote or auto lists a scan plan's files (default: follow the catalog's scan-planning-mode)"`
}

type RenameCmd struct {
	From string `arg:"positional,required" help:"source table identifier"`
	To   string `arg:"positional,required" help:"destination table identifier"`
}

// Create subcommands

type CreateNamespaceCmd struct {
	Identifier  string `arg:"positional,required" help:"fully qualified namespace"`
	Description string `arg:"--description" help:"description for the namespace"`
	LocationURI string `arg:"--location-uri" help:"location URI for the namespace"`
}

type CreateTableCmd struct {
	Identifier    string `arg:"positional,required" help:"fully qualified table"`
	Schema        string `arg:"--schema" help:"table schema in JSON"`
	InferSchema   string `arg:"--infer-schema" help:"infer schema from a local data file (parquet)"`
	Properties    string `arg:"--properties" help:"table properties as key=value pairs"`
	PartitionSpec string `arg:"--partition-spec" help:"partition spec as comma-separated field names"`
	SortOrder     string `arg:"--sort-order" help:"sort order as field:direction[:null-order]"`
	LocationURI   string `arg:"--location-uri" help:"location URI for the table"`
}

type CreateViewCmd struct {
	Identifier       string `arg:"positional,required" help:"fully qualified view identifier"`
	Schema           string `arg:"--schema,required" help:"view schema in JSON"`
	SQL              string `arg:"--sql,required" help:"SQL query defining the view"`
	Dialect          string `arg:"--dialect,required" help:"SQL dialect of the view definition"`
	DefaultNamespace string `arg:"--default-namespace" help:"default namespace for the view"`
	Properties       string `arg:"--properties" help:"view properties as key=value pairs"`
	LocationURI      string `arg:"--location-uri" help:"location URI for the view"`
	DefaultCatalog   string `arg:"--default-catalog" help:"default catalog for resolving references in the view SQL"`
}

type CreateCmd struct {
	Namespace *CreateNamespaceCmd `arg:"subcommand:namespace" help:"create a namespace"`
	Table     *CreateTableCmd     `arg:"subcommand:table" help:"create a table"`
	View      *CreateViewCmd      `arg:"subcommand:view" help:"create a view"`
}

// Drop subcommands

type DropNamespaceCmd struct {
	Identifier string `arg:"positional,required" help:"fully qualified namespace"`
}

type DropTableCmd struct {
	Identifier string `arg:"positional,required" help:"fully qualified table"`
	Purge      bool   `arg:"--purge" help:"physically delete all table files"`
}

type DropViewCmd struct {
	Identifier string `arg:"positional,required" help:"fully qualified view identifier"`
}

type DropCmd struct {
	Namespace *DropNamespaceCmd `arg:"subcommand:namespace" help:"drop a namespace"`
	Table     *DropTableCmd     `arg:"subcommand:table" help:"drop a table"`
	View      *DropViewCmd      `arg:"subcommand:view" help:"drop a view"`
}

// Properties subcommands

type PropsGetCmd struct {
	Type       string `arg:"positional,required" help:"'namespace' or 'table'"`
	Identifier string `arg:"positional,required" help:"fully qualified identifier"`
	PropName   string `arg:"positional" help:"property name (omit to list all)"`
}

type PropsSetCmd struct {
	Type       string `arg:"positional,required" help:"'namespace' or 'table'"`
	Identifier string `arg:"positional,required" help:"fully qualified identifier"`
	PropName   string `arg:"positional,required" help:"property name"`
	Value      string `arg:"positional,required" help:"property value"`
}

type PropsRemoveCmd struct {
	Type       string `arg:"positional,required" help:"'namespace' or 'table'"`
	Identifier string `arg:"positional,required" help:"fully qualified identifier"`
	PropName   string `arg:"positional,required" help:"property name"`
}

type PropertiesCmd struct {
	Get    *PropsGetCmd    `arg:"subcommand:get" help:"get properties"`
	Set    *PropsSetCmd    `arg:"subcommand:set" help:"set a property"`
	Remove *PropsRemoveCmd `arg:"subcommand:remove" help:"remove a property"`
}

// Compact subcommands

type CompactAnalyzeCmd struct {
	TableID        string `arg:"positional,required" help:"full path to a table"`
	TargetFileSize int64  `arg:"--target-file-size" default:"0" help:"target output file size in bytes"`
	RewriteAll     bool   `arg:"--rewrite-all" help:"select every file regardless of size, deletes or minimum group size"`
	MaxGroupSize   int64  `arg:"--max-group-size" default:"0" help:"maximum input bytes per group (default: the target file size)"`
}

type CompactRunCmd struct {
	TableID                     string `arg:"positional,required" help:"full path to a table"`
	TargetFileSize              int64  `arg:"--target-file-size" default:"0" help:"target output file size in bytes"`
	PartialProgress             bool   `arg:"--partial-progress" help:"stage each group as a separate snapshot"`
	PreserveDeadEqualityDeletes bool   `arg:"--preserve-dead-equality-deletes" help:"keep equality-delete files that are provably dead after the rewrite (default: drop them — recommended for sustained CDC workloads)"`
	Sort                        bool   `arg:"--sort" help:"sort each group by the table's default sort order instead of bin-packing it"`
	RewriteAll                  bool   `arg:"--rewrite-all" help:"select every file regardless of size, deletes or minimum group size"`
	MaxGroupSize                int64  `arg:"--max-group-size" default:"0" help:"maximum input bytes per group (default: the target file size); with --sort, raise it so a group covers a partition, within memory"`
}

type CompactCmd struct {
	Analyze *CompactAnalyzeCmd `arg:"subcommand:analyze" help:"analyze compaction plan"`
	Run     *CompactRunCmd     `arg:"subcommand:run" help:"run bin-pack or sort compaction"`
}

type RewriteManifestsCmd struct {
	TableID            string `arg:"positional,required" help:"full path to a table"`
	TargetManifestSize int64  `arg:"--target-manifest-size" default:"0" help:"target manifest size in bytes (default: table property)"`
	SpecID             int    `arg:"--spec-id" default:"-1" help:"only rewrite manifests of this partition spec id"`
}

// Top-level args

type Args struct {
	List             *ListCmd             `arg:"subcommand:list" help:"list tables, views or namespaces"`
	Describe         *DescribeCmd         `arg:"subcommand:describe" help:"describe a namespace, table or view"`
	Schema           *SchemaCmd           `arg:"subcommand:schema" help:"get the schema of a table"`
	Spec             *SpecCmd             `arg:"subcommand:spec" help:"return the partition spec of a table"`
	Uuid             *UuidCmd             `arg:"subcommand:uuid" help:"return the UUID of a table"`
	Location         *LocationCmd         `arg:"subcommand:location" help:"return the location of a table"`
	Create           *CreateCmd           `arg:"subcommand:create" help:"create a namespace, table or view"`
	Drop             *DropCmd             `arg:"subcommand:drop" help:"drop a namespace, table or view"`
	Files            *FilesCmd            `arg:"subcommand:files" help:"list all files of a table"`
	Rename           *RenameCmd           `arg:"subcommand:rename" help:"rename a table"`
	Properties       *PropertiesCmd       `arg:"subcommand:properties" help:"manage properties on tables/namespaces"`
	Compact          *CompactCmd          `arg:"subcommand:compact" help:"analyze or run bin-pack or sort compaction"`
	RewriteManifests *RewriteManifestsCmd `arg:"subcommand:rewrite-manifests" help:"rewrite (compact) table manifests"`
	Info             *InfoCmd             `arg:"subcommand:info" help:"show single-screen table summary"`
	Snapshots        *SnapshotsCmd        `arg:"subcommand:snapshots" help:"list table snapshots"`
	Refs             *RefsCmd             `arg:"subcommand:refs" help:"list snapshot refs"`
	PartStats        *PartitionStatsCmd   `arg:"subcommand:partition-stats" help:"list partition statistics files"`
	ComputeStats     *ComputeStatsCmd     `arg:"subcommand:compute-stats" help:"compute and write NDV statistics for a snapshot"`
	Branch           *BranchCmd           `arg:"subcommand:branch" help:"manage table branches"`
	Tag              *TagCmd              `arg:"subcommand:tag" help:"manage table tags"`
	ExpireSnaps      *ExpireSnapshotsCmd  `arg:"subcommand:expire-snapshots" help:"expire old snapshots"`
	CleanOrphans     *CleanOrphanFilesCmd `arg:"subcommand:clean-orphan-files" help:"remove orphan files"`
	DanglingDeletes  *DanglingDeletesCmd  `arg:"subcommand:remove-dangling-deletes" help:"remove delete files that apply to no data file"`
	Upgrade          *UpgradeCmd          `arg:"subcommand:upgrade" help:"upgrade table format version"`
	Rollback         *RollbackCmd         `arg:"subcommand:rollback" help:"roll back to a previous snapshot"`

	Catalog         string   `arg:"--catalog" default:"rest" help:"catalog type (rest, glue, hive, hadoop, sql, dynamodb)"`
	CatalogName     string   `arg:"--catalog-name" default:"default" help:"catalog name from config"`
	URI             string   `arg:"--uri" help:"catalog URI"`
	Output          string   `arg:"--output" default:"text" help:"output type (json/text)"`
	Credential      string   `arg:"--credential" help:"credentials for the catalog"`
	Token           string   `arg:"--token" help:"OAuth token (skip OAuth flow)"`
	Warehouse       string   `arg:"--warehouse" help:"warehouse to use"`
	CatalogProperty []string `arg:"--catalog-property,separate" help:"additional catalog property as key=value (repeatable, REST catalogs only)"`
	Scope           string   `arg:"--scope" default:"catalog" help:"OAuth scope"`
	Config          string   `arg:"--config" help:"path to configuration file"`
	AWSProfile      string   `arg:"--aws-profile" help:"AWS profile to use (Glue/DynamoDB catalogs)"`
	SQLDriver       string   `arg:"--sql-driver" help:"database/sql driver name (SQL catalog; default binary includes sqliteshim only)"`
	SQLDialect      string   `arg:"--sql-dialect" help:"SQL dialect (SQL catalog; default binary includes sqlite via sqliteshim; other dialects need a custom build with their drivers)"`

	DynamoDBTableName string `arg:"--dynamodb-table-name" help:"DynamoDB backing table name (default iceberg)"`

	CatalogProps map[string]string `arg:"-"`

	RestOptions *config.RestOptions `arg:"-"`
}

func (Args) Description() string {
	return "Apache Iceberg CLI"
}

func (Args) Version() string {
	return "iceberg " + iceberg.Version()
}

func main() {
	ctx := context.Background()

	var args Args
	parser := arg.MustParse(&args)

	if parser.Subcommand() == nil {
		parser.WriteHelp(os.Stderr)
		osExit(1)
	}

	// Determine which flags were explicitly supplied on the command line so
	// that mergeConf can apply file-config values only for flags that were
	// not explicitly provided (i.e. still at their default).
	explicitFlags := make(map[string]bool)
	for _, a := range os.Args[1:] {
		if after, ok := strings.CutPrefix(a, "--"); ok {
			name, _, _ := strings.Cut(after, "=")
			explicitFlags[name] = true
		}
	}

	if err := applyConfigFile(&args, explicitFlags); err != nil {
		log.Printf("configuration error: %v", err)
		osExit(1)
	}

	// Validate nested subcommands before catalog init.
	switch {
	case args.Create != nil && args.Create.Namespace == nil && args.Create.Table == nil && args.Create.View == nil:
		_ = parser.WriteHelpForSubcommand(os.Stderr, "create")
		osExit(1)
	case args.Drop != nil && args.Drop.Namespace == nil && args.Drop.Table == nil && args.Drop.View == nil:
		_ = parser.WriteHelpForSubcommand(os.Stderr, "drop")
		osExit(1)
	case args.Properties != nil && args.Properties.Get == nil && args.Properties.Set == nil && args.Properties.Remove == nil:
		_ = parser.WriteHelpForSubcommand(os.Stderr, "properties")
		osExit(1)
	case args.Compact != nil && args.Compact.Analyze == nil && args.Compact.Run == nil:
		_ = parser.WriteHelpForSubcommand(os.Stderr, "compact")
		osExit(1)
	case args.Branch != nil && args.Branch.Create == nil && args.Branch.Delete == nil && args.Branch.FastForward == nil && args.Branch.Replace == nil:
		_ = parser.WriteHelpForSubcommand(os.Stderr, "branch")
		osExit(1)
	case args.Tag != nil && args.Tag.Create == nil && args.Tag.Delete == nil:
		_ = parser.WriteHelpForSubcommand(os.Stderr, "tag")
		osExit(1)
	}

	var output Output
	switch strings.ToLower(args.Output) {
	case "text":
		output = textOutput{}
	case "json":
		output = jsonOutput{}
	default:
		logFatalf("unsupported output value %q (supported values: json, text)", args.Output)
	}

	// Validate the rollback selector before catalog init so invalid flags fail
	// fast with a clear message instead of a catalog connection error.
	if args.Rollback != nil {
		if err := validateRollbackSelector(args.Rollback); err != nil {
			output.Error(err)
			osExit(1)
		}
	}

	cat := initCatalog(ctx, args, explicitFlags)
	// Route command exits through a closer so os.Exit cannot skip cleanup.
	defer closeCatalogBeforeExit(cat, func(err error) {
		log.Printf("failed to close catalog: %v", err)
	})()

	switch {
	case args.List != nil:
		list(ctx, output, cat, args.List.Parent, args.List.PageSize, args.List.Views)
	case args.Describe != nil:
		runDescribe(ctx, output, cat, args.Describe)
	case args.Schema != nil:
		tbl := loadTable(ctx, output, cat, args.Schema.TableID)
		if args.Schema.ShowDefaults {
			runSchemaWithDefaults(output, tbl.Schema())
		} else {
			output.Schema(tbl.Schema())
		}
	case args.Spec != nil:
		tbl := loadTable(ctx, output, cat, args.Spec.TableID)
		output.Spec(tbl.Spec())
	case args.Location != nil:
		tbl := loadTable(ctx, output, cat, args.Location.TableID)
		output.Text(tbl.Location())
	case args.Uuid != nil:
		tbl := loadTable(ctx, output, cat, args.Uuid.TableID)
		output.Uuid(tbl.Metadata().TableUUID())
	case args.Create != nil:
		runCreate(ctx, output, cat, args.Create)
	case args.Drop != nil:
		runDrop(ctx, output, cat, args.Drop)
	case args.Files != nil:
		runFiles(ctx, output, cat, args.Files)
	case args.Rename != nil:
		runRename(ctx, output, cat, args.Rename)
	case args.Properties != nil:
		runProperties(ctx, output, cat, args.Properties)
	case args.Compact != nil:
		runCompact(ctx, output, cat, args.Compact)
	case args.RewriteManifests != nil:
		runRewriteManifests(ctx, output, cat, args.RewriteManifests)
	case args.Info != nil:
		tbl := loadTable(ctx, output, cat, args.Info.TableID)
		output.Info(tbl)
	case args.Snapshots != nil:
		runSnapshots(ctx, output, cat, args.Snapshots)
	case args.Refs != nil:
		runRefs(ctx, output, cat, args.Refs)
	case args.PartStats != nil:
		runPartitionStats(ctx, output, cat, args.PartStats)
	case args.ComputeStats != nil:
		runComputeStats(ctx, output, cat, args.ComputeStats)
	case args.Branch != nil:
		runBranch(ctx, output, cat, args.Branch)
	case args.Tag != nil:
		runTag(ctx, output, cat, args.Tag)
	case args.ExpireSnaps != nil:
		runExpireSnapshots(ctx, output, cat, args.ExpireSnaps)
	case args.CleanOrphans != nil:
		runCleanOrphanFiles(ctx, output, cat, args.CleanOrphans)
	case args.DanglingDeletes != nil:
		runRemoveDanglingDeletes(ctx, output, cat, args.DanglingDeletes)
	case args.Upgrade != nil:
		runUpgrade(ctx, output, cat, args.Upgrade)
	case args.Rollback != nil:
		runRollback(ctx, output, cat, args.Rollback)
	}
}

func initCatalog(ctx context.Context, args Args, explicitFlags map[string]bool) catalog.Catalog {
	var (
		cat catalog.Catalog
		err error
	)

	props, err := catalogProperties(args)
	if err != nil {
		logFatal(err)
	}

	catalogType := catalog.Type(strings.ToLower(args.Catalog))
	if len(props) > 0 && catalogType != catalog.REST {
		logFatalf("catalog properties are only supported for REST catalogs (catalog type %q)", args.Catalog)
	}
	if catalogType == catalog.REST && args.URI != "" {
		if _, ok := props["uri"]; ok {
			props["uri"] = args.URI
		}
	}

	switch catalogType {
	case catalog.REST:
		opts := []rest.Option{}
		if len(args.Token) > 0 {
			opts = append(opts, rest.WithOAuthToken(args.Token))
		} else if len(args.Credential) > 0 {
			opts = append(opts, rest.WithCredential(args.Credential))
		}

		if len(args.Warehouse) > 0 {
			opts = append(opts, rest.WithWarehouseLocation(args.Warehouse))
		}

		if len(props) > 0 {
			opts = append(opts, rest.WithAdditionalProps(props))
		}

		if len(args.Scope) > 0 && (explicitFlags["scope"] || props["scope"] == "") {
			opts = append(opts, rest.WithScope(args.Scope))
		}

		if args.RestOptions != nil {
			if args.RestOptions.SigV4Enabled {
				opts = append(opts, rest.WithSigV4())
			}

			if args.RestOptions.SigningName != "" || args.RestOptions.SigningRegion != "" {
				opts = append(opts, rest.WithSigV4RegionSvc(args.RestOptions.SigningRegion, args.RestOptions.SigningName))
			}
		}

		if cat, err = rest.NewCatalog(ctx, "rest", args.URI, opts...); err != nil {
			logFatal(err)
		}
	case catalog.Glue:
		var awsLoadOpts []func(*awsconfig.LoadOptions) error
		if args.AWSProfile != "" {
			awsLoadOpts = append(awsLoadOpts, awsconfig.WithSharedConfigProfile(args.AWSProfile))
		}

		awscfg, err := awsconfig.LoadDefaultConfig(ctx, awsLoadOpts...)
		if err != nil {
			logFatal(err)
		}

		opts := []glue.Option{
			glue.WithAWSConfig(awscfg),
		}
		if cat, err = glue.NewCatalog(opts...); err != nil {
			logFatal(err)
		}
	case catalog.DynamoDB:
		var loadOptions []func(*awsconfig.LoadOptions) error
		if args.AWSProfile != "" {
			loadOptions = append(loadOptions, awsconfig.WithSharedConfigProfile(args.AWSProfile))
		}
		cfg, loadErr := awsconfig.LoadDefaultConfig(ctx, loadOptions...)
		if loadErr != nil {
			logFatal(loadErr)
		}
		props := iceberg.Properties{"warehouse": args.Warehouse}
		if args.URI != "" {
			props[dynamocat.EndpointKey] = args.URI
		}
		if args.DynamoDBTableName != "" {
			props[dynamocat.TableNameKey] = args.DynamoDBTableName
		}
		cat, err = dynamocat.NewCatalog(ctx, args.CatalogName, cfg, props)
		if err != nil {
			logFatal(err)
		}
	case catalog.Hive:
		props := iceberg.Properties{
			hive.URI: args.URI,
		}
		if len(args.Warehouse) > 0 {
			props[hive.Warehouse] = args.Warehouse
		}

		if cat, err = hive.NewCatalog(ctx, props); err != nil {
			logFatal(err)
		}
	case catalog.Hadoop:
		if cat, err = hadoop.NewCatalog(ctx, "hadoop", args.Warehouse, iceberg.Properties{
			"warehouse": args.Warehouse,
		}); err != nil {
			logFatal(err)
		}
	case catalog.SQL:
		// Always set uri/warehouse/credential keys (even when empty) so
		// catalog.Load does not fill them from EnvConfig for a differently typed
		// catalog of the same name. mergeConf populates these from the config
		// file before initCatalog runs when the flags were omitted.
		props := iceberg.Properties{
			"type":       string(catalog.SQL),
			"uri":        args.URI,
			"warehouse":  args.Warehouse,
			"credential": args.Credential,
		}
		if len(args.SQLDriver) > 0 {
			props[sqlcat.DriverKey] = args.SQLDriver
		}
		if len(args.SQLDialect) > 0 {
			props[sqlcat.DialectKey] = args.SQLDialect
		}

		if cat, err = catalog.Load(ctx, args.CatalogName, props); err != nil {
			logFatal(err)
		}
	default:
		logFatal("unrecognized catalog type")
	}

	return cat
}

func getViewCatalog(cat catalog.Catalog) (catalog.ViewCatalog, error) {
	views, ok := catalog.As[catalog.ViewCatalog](cat)
	if !ok {
		return nil, fmt.Errorf(
			"catalog type %q does not support view operations",
			cat.CatalogType(),
		)
	}

	return views, nil
}

func runDescribe(ctx context.Context, output Output, cat catalog.Catalog, cmd *DescribeCmd) {
	// Support:
	//   iceberg describe namespace my.ns
	//   iceberg describe table my.ns.table
	//   iceberg describe view my.ns.my_view
	entityType := "any"
	ident := cmd.Identifier

	switch cmd.Identifier {
	case "namespace":
		entityType = "ns"
		ident = cmd.Target

		if ident == "" {
			logFatal("missing IDENTIFIER for describe namespace")
		}
	case "table":
		entityType = "tbl"
		ident = cmd.Target

		if ident == "" {
			logFatal("missing IDENTIFIER for describe table")
		}
	case "view":
		entityType = "view"
		ident = cmd.Target

		if ident == "" {
			logFatal("missing IDENTIFIER for describe view")
		}
	}

	if entityType == "view" {
		views, err := getViewCatalog(cat)
		if err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		vw, err := views.LoadView(ctx, catalog.ToIdentifier(ident))
		if err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		output.DescribeView(vw)

		return
	}

	describe(ctx, output, cat, ident, entityType)
}

func runCreate(ctx context.Context, output Output, cat catalog.Catalog, cmd *CreateCmd) {
	switch {
	case cmd.Namespace != nil:
		ns := cmd.Namespace
		props := iceberg.Properties{}
		if ns.Description != "" {
			props["comment"] = ns.Description
		}

		if ns.LocationURI != "" {
			props["location"] = ns.LocationURI
		}

		err := cat.CreateNamespace(ctx, catalog.ToIdentifier(ns.Identifier), props)
		if err != nil {
			output.Error(err)
			osExit(1)
		}

		output.Text("Namespace " + ns.Identifier + " created successfully")
	case cmd.View != nil:
		vw := cmd.View

		views, err := getViewCatalog(cat)
		if err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		schema, err := iceberg.NewSchemaFromJSONFields(0, vw.Schema)
		if err != nil {
			output.Error(fmt.Errorf("failed to parse view schema: %w", err))
			osExit(1)

			return
		}

		var opts []catalog.CreateViewOpt

		if vw.LocationURI != "" {
			opts = append(opts, catalog.WithViewLocation(vw.LocationURI))
		}

		if vw.Properties != "" {
			props, err := parseProperties(vw.Properties)
			if err != nil {
				output.Error(fmt.Errorf("failed to parse properties: %w", err))
				osExit(1)

				return
			}

			opts = append(opts, catalog.WithViewProperties(props))
		}

		var versionOpts []view.VersionOpt

		if vw.DefaultCatalog != "" {
			versionOpts = append(versionOpts, view.WithDefaultViewCatalog(vw.DefaultCatalog))
		}

		version, err := view.NewVersionFromSQL(
			view.InitialVersionID,
			schema.ID,
			view.Representation{
				SQL:     vw.SQL,
				Dialect: vw.Dialect,
			},
			catalog.ToIdentifier(vw.DefaultNamespace),
			versionOpts...,
		)
		if err != nil {
			output.Error(fmt.Errorf("failed to create view version: %w", err))
			osExit(1)

			return
		}

		_, err = views.CreateView(
			ctx,
			catalog.ToIdentifier(vw.Identifier),
			version,
			schema,
			opts...,
		)
		if err != nil {
			output.Error(fmt.Errorf("failed to create view: %w", err))
			osExit(1)

			return
		}

		output.Text("View " + vw.Identifier + " created successfully")

	case cmd.Table != nil:
		tbl := cmd.Table
		if tbl.Schema != "" && tbl.InferSchema != "" {
			output.Error(errors.New("--schema and --infer-schema are mutually exclusive"))
			osExit(1)
		}

		var schema *iceberg.Schema

		switch {
		case tbl.Schema != "":
			var err error

			schema, err = iceberg.NewSchemaFromJSONFields(0, tbl.Schema)
			if err != nil {
				output.Error(err)
				osExit(1)
			}
		case tbl.InferSchema != "":
			var err error

			schema, err = schemaFromFile(tbl.InferSchema)
			if err != nil {
				output.Error(err)
				osExit(1)
			}

			output.Text("Inferred schema from " + tbl.InferSchema + ":")
			output.Schema(schema)
		default:
			output.Error(errors.New("missing --schema or --infer-schema for table creation"))
			osExit(1)
		}

		var opts []catalog.CreateTableOpt
		if tbl.LocationURI != "" {
			opts = append(opts, catalog.WithLocation(tbl.LocationURI))
		}

		if tbl.Properties != "" {
			props, err := parseProperties(tbl.Properties)
			if err != nil {
				output.Error(fmt.Errorf("failed to parse properties: %w", err))
				osExit(1)
			}

			opts = append(opts, catalog.WithProperties(props))
		}

		if tbl.PartitionSpec != "" {
			spec, err := parsePartitionSpec(tbl.PartitionSpec, schema)
			if err != nil {
				output.Error(fmt.Errorf("failed to parse partition spec: %w", err))
				osExit(1)
			}

			opts = append(opts, catalog.WithPartitionSpec(spec))
		}

		if tbl.SortOrder != "" {
			sortOrder, err := parseSortOrder(tbl.SortOrder, schema)
			if err != nil {
				output.Error(fmt.Errorf("failed to parse sort order: %w", err))
				osExit(1)
			}

			opts = append(opts, catalog.WithSortOrder(sortOrder))
		}

		ident := catalog.ToIdentifier(tbl.Identifier)
		_, err := cat.CreateTable(ctx, ident, schema, opts...)
		if err != nil {
			output.Error(fmt.Errorf("failed to create table: %w", err))
			osExit(1)
		}

		output.Text("Table " + tbl.Identifier + " created successfully")
	}
}

func runDrop(ctx context.Context, output Output, cat catalog.Catalog, cmd *DropCmd) {
	switch {
	case cmd.Namespace != nil:
		err := cat.DropNamespace(ctx, catalog.ToIdentifier(cmd.Namespace.Identifier))
		if err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		output.Text("Namespace " + cmd.Namespace.Identifier + " dropped successfully")
	case cmd.Table != nil:
		ident := catalog.ToIdentifier(cmd.Table.Identifier)

		if cmd.Table.Purge {
			if err := cat.PurgeTable(ctx, ident); err != nil {
				output.Error(err)
				osExit(1)

				return
			}

			output.Text("Table " + cmd.Table.Identifier + " purged successfully")

			return
		}

		if err := cat.DropTable(ctx, ident); err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		output.Text("Table " + cmd.Table.Identifier + " dropped successfully")
	case cmd.View != nil:
		views, err := getViewCatalog(cat)
		if err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		ident := catalog.ToIdentifier(cmd.View.Identifier)

		if err := views.DropView(ctx, ident); err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		output.Text("View " + cmd.View.Identifier + " dropped successfully")
	}
}

func runRename(ctx context.Context, output Output, cat catalog.Catalog, cmd *RenameCmd) {
	_, err := cat.RenameTable(ctx,
		catalog.ToIdentifier(cmd.From), catalog.ToIdentifier(cmd.To))
	if err != nil {
		output.Error(err)
		osExit(1)
	}

	output.Text("Renamed table from " + cmd.From + " to " + cmd.To)
}

func validateEntityType(t string) {
	if t != "namespace" && t != "table" {
		logFatalf("expected 'namespace' or 'table', got %q", t)
	}
}

func runProperties(ctx context.Context, output Output, cat catalog.Catalog, cmd *PropertiesCmd) {
	switch {
	case cmd.Get != nil:
		get := cmd.Get
		validateEntityType(get.Type)

		isNs := get.Type == "namespace"
		ident := catalog.ToIdentifier(get.Identifier)

		var props iceberg.Properties
		if isNs {
			var err error

			props, err = cat.LoadNamespaceProperties(ctx, ident)
			if err != nil {
				output.Error(err)
				osExit(1)
			}
		} else {
			tbl := loadTable(ctx, output, cat, get.Identifier)
			props = tbl.Metadata().Properties()
		}

		if get.PropName == "" {
			output.DescribeProperties(props)

			return
		}

		if val, ok := props[get.PropName]; ok {
			output.Text(val)
		} else {
			output.Error(fmt.Errorf("could not find property %s on %s %s", get.PropName, get.Type, get.Identifier))
			osExit(1)
		}
	case cmd.Set != nil:
		set := cmd.Set
		validateEntityType(set.Type)

		isNs := set.Type == "namespace"
		ident := catalog.ToIdentifier(set.Identifier)

		output.Text("Setting " + set.PropName + "=" + set.Value + " on " + set.Identifier)
		if isNs {
			_, err := cat.UpdateNamespaceProperties(ctx, ident,
				nil, iceberg.Properties{set.PropName: set.Value})
			if err != nil {
				output.Error(err)
				osExit(1)
			}
		} else {
			tbl := loadTable(ctx, output, cat, set.Identifier)
			_, _, err := cat.CommitTable(ctx, tbl.Identifier(), nil,
				[]table.Update{table.NewSetPropertiesUpdate(iceberg.Properties{set.PropName: set.Value})})
			if err != nil {
				output.Error(err)
				osExit(1)
			}
		}

		output.Text("Updated " + set.PropName + " on " + set.Identifier)
	case cmd.Remove != nil:
		rm := cmd.Remove
		validateEntityType(rm.Type)

		isNs := rm.Type == "namespace"
		ident := catalog.ToIdentifier(rm.Identifier)

		output.Text("Removing " + rm.PropName + " on " + rm.Identifier)
		if isNs {
			_, err := cat.UpdateNamespaceProperties(ctx, ident,
				[]string{rm.PropName}, nil)
			if err != nil {
				output.Error(err)
				osExit(1)
			}
		} else {
			tbl := loadTable(ctx, output, cat, rm.Identifier)
			_, _, err := cat.CommitTable(ctx, tbl.Identifier(), nil,
				[]table.Update{table.NewRemovePropertiesUpdate([]string{rm.PropName})})
			if err != nil {
				output.Error(err)
				osExit(1)
			}
		}

		output.Text("Removed " + rm.PropName + " from " + rm.Identifier)
	}
}

func runCompact(ctx context.Context, output Output, cat catalog.Catalog, cmd *CompactCmd) {
	switch {
	case cmd.Analyze != nil:
		compact(ctx, output, cat, compactConfig{
			tableID:        cmd.Analyze.TableID,
			targetFileSize: cmd.Analyze.TargetFileSize,
			analyzeOnly:    true,
			rewriteAll:     cmd.Analyze.RewriteAll,
			maxGroupSize:   cmd.Analyze.MaxGroupSize,
		})
	case cmd.Run != nil:
		compact(ctx, output, cat, compactConfig{
			tableID:                     cmd.Run.TableID,
			targetFileSize:              cmd.Run.TargetFileSize,
			partialProgress:             cmd.Run.PartialProgress,
			preserveDeadEqualityDeletes: cmd.Run.PreserveDeadEqualityDeletes,
			sort:                        cmd.Run.Sort,
			rewriteAll:                  cmd.Run.RewriteAll,
			maxGroupSize:                cmd.Run.MaxGroupSize,
		})
	}
}

func list(ctx context.Context, output Output, cat catalog.Catalog, parent string, pageSize int, views bool) {
	prnt := catalog.ToIdentifier(parent)

	if pageSize < 0 {
		output.Error(fmt.Errorf("--page-size must be non-negative, got %d", pageSize))
		osExit(1)

		return
	}

	if pageSize > 0 {
		if rc, ok := cat.(*rest.Catalog); ok {
			ctx = rc.SetPageSize(ctx, pageSize)
		}
	}

	if views {
		if parent == "" {
			output.Error(errors.New("a namespace is required when listing views"))
			osExit(1)

			return
		}

		viewCatalog, err := getViewCatalog(cat)
		if err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		var ids []table.Identifier
		for id, err := range viewCatalog.ListViews(ctx, prnt) {
			if err != nil {
				output.Error(err)
				osExit(1)

				return
			}

			ids = append(ids, id)
		}

		output.Identifiers(ids)

		return
	}

	var ids []table.Identifier

	if parent != "" {
		iter := cat.ListTables(ctx, prnt)
		for id, err := range iter {
			if err != nil {
				output.Error(err)
				osExit(1)

				return
			}

			ids = append(ids, id)
		}
	}

	if len(ids) == 0 {
		ns, err := cat.ListNamespaces(ctx, prnt)
		if err != nil {
			output.Error(err)
			osExit(1)

			return
		}

		ids = ns
	}

	output.Identifiers(ids)
}

func describe(ctx context.Context, output Output, cat catalog.Catalog, id string, entityType string) {
	ident := catalog.ToIdentifier(id)

	isNS, isTbl := false, false
	if (entityType == "any" || entityType == "ns") && len(ident) > 0 {
		nsprops, err := cat.LoadNamespaceProperties(ctx, ident)
		if err != nil {
			if errors.Is(err, catalog.ErrNoSuchNamespace) {
				if entityType != "any" || len(ident) == 1 {
					output.Error(err)
					osExit(1)
				}
			} else {
				output.Error(err)
				osExit(1)
			}
		} else {
			isNS = true
			output.DescribeProperties(nsprops)
		}
	}

	if (entityType == "any" || entityType == "tbl") && len(ident) > 1 {
		tbl, err := cat.LoadTable(ctx, ident)
		if err != nil {
			if !errors.Is(err, catalog.ErrNoSuchTable) || entityType != "any" {
				output.Error(err)
				osExit(1)
			}
		} else {
			isTbl = true
			output.DescribeTable(tbl)
		}
	}

	if !isNS && !isTbl && entityType == "any" && len(ident) > 1 {
		if views, ok := catalog.As[catalog.ViewCatalog](cat); ok {
			v, err := views.LoadView(ctx, ident)
			if err == nil {
				output.DescribeView(v)

				return
			}

			if !errors.Is(err, catalog.ErrNoSuchView) {
				output.Error(err)
				osExit(1)

				return
			}
		}
	}

	if !isNS && !isTbl {
		// Only reachable for "any" with a multi-part identifier, so the
		// table lookup is the last one that failed.
		output.Error(fmt.Errorf("%w: no table or namespace named %s",
			catalog.ErrNoSuchTable, strings.Join(ident, ".")))
		osExit(1)
	}
}

func loadTable(ctx context.Context, output Output, cat catalog.Catalog, id string) *table.Table {
	return loadTableUsing(ctx, output, cat.LoadTable, id)
}

func loadTableUsing(ctx context.Context, output Output, load func(context.Context, table.Identifier) (*table.Table, error), id string) *table.Table {
	tbl, err := load(ctx, catalog.ToIdentifier(id))
	if err != nil {
		output.Error(err)
		osExit(1)
	}

	return tbl
}

// resolveCatalogName returns the catalog name to pass to ParseConfig.
// When --catalog-name was given explicitly it wins; otherwise "" is returned
// so ParseConfig can fall back through default-catalog -> "default".
func resolveCatalogName(explicitFlags map[string]bool, flagValue string) string {
	if explicitFlags["catalog-name"] {
		return flagValue
	}

	return ""
}

func applyConfigFile(args *Args, explicitFlags map[string]bool) error {
	configData, err := config.LoadConfig(args.Config)
	if err != nil {
		return err
	}

	catalogName := resolveCatalogName(explicitFlags, args.CatalogName)
	fileCfg, err := config.ParseConfig(configData, catalogName)
	if err != nil {
		return fmt.Errorf("parse config file %s: %w", resolvedConfigPath(args.Config), err)
	}
	if fileCfg != nil {
		mergeConf(fileCfg, args, explicitFlags)

		return nil
	}
	if len(configData) == 0 {
		return nil
	}
	if args.Config != "" || explicitFlags["catalog-name"] {
		if catalogName == "" {
			catalogName = "default"
		}

		return fmt.Errorf("catalog %q not found in config file %s", catalogName, resolvedConfigPath(args.Config))
	}

	log.Printf("warning: catalog %q not found in config file", args.CatalogName)

	return nil
}

func resolvedConfigPath(configPath string) string {
	if configPath == "" {
		homeDir, _ := os.UserHomeDir()
		configPath = filepath.Join(homeDir, ".iceberg-go.yaml")
	}

	path, _ := filepath.Abs(configPath)

	return path
}

// mergeConf applies values from the file config into args for any option
// that was not explicitly provided on the command line. explicitFlags is a set
// of flag names (without the "--" prefix) that appeared in os.Args so that
// CLI-provided values always take precedence over the file config.
func mergeConf(fileConf *config.CatalogConfig, args *Args, explicitFlags map[string]bool) {
	if !explicitFlags["catalog"] && len(fileConf.CatalogType) > 0 {
		args.Catalog = fileConf.CatalogType
	}

	if !explicitFlags["uri"] && len(fileConf.URI) > 0 {
		args.URI = fileConf.URI
	}

	if !explicitFlags["output"] && len(fileConf.Output) > 0 {
		args.Output = fileConf.Output
	}

	if !explicitFlags["credential"] && len(fileConf.Credential) > 0 {
		args.Credential = fileConf.Credential
	}

	if !explicitFlags["warehouse"] && len(fileConf.Warehouse) > 0 {
		args.Warehouse = fileConf.Warehouse
	}

	if !explicitFlags["aws-profile"] && len(fileConf.AWSProfile) > 0 {
		args.AWSProfile = fileConf.AWSProfile
	}

	if !explicitFlags["sql-driver"] && len(fileConf.SQLDriver) > 0 {
		args.SQLDriver = fileConf.SQLDriver
	}

	if !explicitFlags["sql-dialect"] && len(fileConf.SQLDialect) > 0 {
		args.SQLDialect = fileConf.SQLDialect
	}

	fileCatalogType := fileConf.CatalogType
	if fileCatalogType == "" {
		fileCatalogType = string(catalog.REST)
	}
	if fileConf.Properties != nil && len(*fileConf.Properties) > 0 &&
		(!explicitFlags["catalog"] || strings.EqualFold(args.Catalog, fileCatalogType)) {
		if args.CatalogProps == nil {
			args.CatalogProps = make(map[string]string, len(*fileConf.Properties))
		}
		maps.Copy(args.CatalogProps, *fileConf.Properties)
	}

	if fileConf.RestOptions != nil {
		args.RestOptions = fileConf.RestOptions
	}
}

func catalogProperties(args Args) (iceberg.Properties, error) {
	props := iceberg.Properties{}
	maps.Copy(props, args.CatalogProps)

	for _, raw := range args.CatalogProperty {
		key, value, err := parseCatalogProperty(raw)
		if err != nil {
			return nil, err
		}
		props[key] = value
	}

	return props, nil
}

func parseCatalogProperty(prop string) (string, string, error) {
	parts := strings.SplitN(strings.TrimSpace(prop), "=", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("invalid catalog property: %s (expected key=value)", prop)
	}

	key := strings.TrimSpace(parts[0])
	value := strings.TrimSpace(parts[1])
	if key == "" {
		return "", "", fmt.Errorf("catalog property key cannot be empty in: %s", prop)
	}

	return key, value, nil
}

func schemaFromFile(path string) (*iceberg.Schema, error) {
	ext := strings.ToLower(filepath.Ext(path))

	switch ext {
	case ".parquet", ".parq":
		return schemaFromParquetFile(path)
	default:
		return nil, fmt.Errorf("unsupported file format %s for %s: only .parquet and .parq files are supported", ext, path)
	}
}

func schemaFromParquetFile(path string) (*iceberg.Schema, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}

	pqReader, err := file.NewParquetReader(f)
	if err != nil {
		f.Close()

		return nil, fmt.Errorf("failed to read parquet file: %w", err)
	}
	defer pqReader.Close() // also closes underlying file

	arrowReader, err := pqarrow.NewFileReader(pqReader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return nil, fmt.Errorf("failed to read parquet schema: %w", err)
	}

	arrowSchema, err := arrowReader.Schema()
	if err != nil {
		return nil, fmt.Errorf("failed to get arrow schema: %w", err)
	}

	// Prefer existing field IDs from the Parquet file (written by Iceberg-aware
	// tools like Spark or PyIceberg). Fall back to fresh sequential IDs only
	// when the error is specifically about missing field IDs.
	schema, err := table.ArrowSchemaToIceberg(arrowSchema, true, nil)
	if err != nil {
		if errors.Is(err, iceberg.ErrInvalidSchema) && strings.Contains(err.Error(), "field-id") {
			return table.ArrowSchemaToIcebergWithFreshIDs(arrowSchema, true)
		}

		return nil, fmt.Errorf("failed to convert parquet schema to iceberg: %w", err)
	}

	return schema, nil
}
