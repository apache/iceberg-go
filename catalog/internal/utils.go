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

package internal

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceinternal "github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/klauspost/compress/zstd"
)

func WriteTableMetadata(ctx context.Context, metadata table.Metadata, fs icebergio.WriteFileIO, loc string, compression string) (err error) {
	switch compression {
	case table.MetadataCompressionCodecNone, table.MetadataCompressionCodecGzip, table.MetadataCompressionCodecZstd:
		// supported codecs
	default:
		return fmt.Errorf("unsupported write metadata compression codec: %s", compression)
	}

	out, err := fs.Create(ctx, loc)
	if err != nil {
		return err
	}
	defer iceinternal.CheckedClose(out, &err)

	var writer io.Writer = out
	switch compression {
	case table.MetadataCompressionCodecGzip:
		gzw := gzip.NewWriter(out)
		writer = gzw
		defer iceinternal.CheckedClose(gzw, &err)
	case table.MetadataCompressionCodecZstd:
		enc, zErr := zstd.NewWriter(out)
		if zErr != nil {
			return zErr
		}
		writer = enc
		defer iceinternal.CheckedClose(enc, &err)
	}

	err = json.NewEncoder(writer).Encode(metadata)

	return
}

func WriteMetadata(ctx context.Context, tbl *table.Table) error {
	fs, err := tbl.FS(ctx)
	if err != nil {
		return err
	}

	wfs, ok := fs.(icebergio.WriteFileIO)
	if !ok {
		return errors.New("filesystem IO does not support writing")
	}

	compression := tbl.Properties().Get(table.MetadataCompressionKey, table.MetadataCompressionDefault)

	return WriteTableMetadata(ctx, tbl.Metadata(), wfs, tbl.MetadataLocation(), compression)
}

func UpdateTableMetadata(base table.Metadata, updates []table.Update, metadataLoc string) (table.Metadata, error) {
	return table.UpdateTableMetadata(base, updates, metadataLoc)
}

// CreateStagedTable stages table metadata using a catalog-scoped FileIO registry.
// A nil registry selects the process-wide default.
func CreateStagedTable(
	ctx context.Context, catprops iceberg.Properties, nspropsFn GetNamespacePropsFn,
	ident table.Identifier, sc *iceberg.Schema, registry *icebergio.Registry,
	opts ...catalog.CreateTableOpt,
) (table.StagedTable, error) {
	return createStagedTable(ctx, catprops, nspropsFn, ident, "", sc, registry, opts...)
}

// CreateStagedTableWithNamespaceKey creates a staged table using namespaceKey
// in its default warehouse location while retaining ident's namespace
// components for namespace property lookup.
func CreateStagedTableWithNamespaceKey(
	ctx context.Context,
	catprops iceberg.Properties,
	nspropsFn GetNamespacePropsFn,
	ident table.Identifier,
	namespaceKey string,
	sc *iceberg.Schema,
	registry *icebergio.Registry,
	opts ...catalog.CreateTableOpt,
) (table.StagedTable, error) {
	return createStagedTable(ctx, catprops, nspropsFn, ident, namespaceKey, sc, registry, opts...)
}

func createStagedTable(
	ctx context.Context,
	catprops iceberg.Properties,
	nspropsFn GetNamespacePropsFn,
	ident table.Identifier,
	namespaceKey string,
	sc *iceberg.Schema,
	registry *icebergio.Registry,
	opts ...catalog.CreateTableOpt,
) (table.StagedTable, error) {
	if len(ident) < 2 {
		return table.StagedTable{}, fmt.Errorf("%w: missing namespace or invalid identifier %v", catalog.ErrNoSuchNamespace, ident)
	}
	if err := catalog.ValidateTableIdentifier(ident); err != nil {
		return table.StagedTable{}, err
	}

	var cfg catalog.CreateTableCfg
	for _, opt := range opts {
		opt(&cfg)
	}

	dbIdent := catalog.NamespaceFromIdent(ident)
	tblname := catalog.ObjectNameFromIdent(ident)
	if namespaceKey == "" {
		namespaceKey = strings.Join(dbIdent, ".")
	}

	loc, err := ResolveTableLocationWithNamespace(
		ctx, cfg.Location, dbIdent, namespaceKey, tblname, catprops, nspropsFn)
	if err != nil {
		return table.StagedTable{}, err
	}

	provider, err := table.LoadLocationProvider(loc, cfg.Properties)
	if err != nil {
		return table.StagedTable{}, err
	}

	metadataLoc, err := provider.NewTableMetadataFileLocation(0)
	if err != nil {
		return table.StagedTable{}, err
	}

	metadata, err := table.NewMetadata(sc, cfg.PartitionSpec, cfg.SortOrder, loc, cfg.Properties)
	if err != nil {
		return table.StagedTable{}, err
	}

	ioProps := maps.Clone(catprops)
	if ioProps == nil {
		ioProps = iceberg.Properties{}
	}
	maps.Copy(ioProps, cfg.Properties)

	return table.StagedTable{
		Table: table.New(
			ident,
			metadata,
			metadataLoc,
			LoadFSFuncWithRegistry(registry, ioProps, metadataLoc),
			nil,
		),
	}, nil
}

type GetNamespacePropsFn func(context.Context, table.Identifier) (iceberg.Properties, error)

func ResolveTableLocation(
	ctx context.Context,
	loc, dbname, tablename string,
	catprops iceberg.Properties,
	nsprops GetNamespacePropsFn,
) (string, error) {
	return ResolveTableLocationWithNamespace(
		ctx, loc, strings.Split(dbname, "."), dbname, tablename, catprops, nsprops)
}

// ResolveTableLocationWithNamespace keeps namespace property lookup component-aware
// while allowing catalogs to provide a distinct key for the default warehouse path.
func ResolveTableLocationWithNamespace(
	ctx context.Context,
	loc string,
	namespace table.Identifier,
	namespaceKey, tablename string,
	catprops iceberg.Properties,
	nsprops GetNamespacePropsFn,
) (string, error) {
	if len(loc) == 0 {
		dbprops, err := nsprops(ctx, namespace)
		if err != nil {
			return "", err
		}

		return getDefaultWarehouseLocation(namespaceKey, tablename, dbprops, catprops)
	}

	return strings.TrimSuffix(loc, "/"), nil
}

func getDefaultWarehouseLocation(namespaceKey, tablename string, nsprops, catprops iceberg.Properties) (string, error) {
	if dblocation := nsprops.Get("location", ""); dblocation != "" {
		return url.JoinPath(dblocation, tablename)
	}

	if warehousepath := catprops.Get("warehouse", ""); warehousepath != "" {
		return url.JoinPath(warehousepath, namespaceKey+".db", tablename)
	}

	return "", errors.New("no default path set, please specify a location when creating a table")
}

// (\d+)            -> version number
// -                -> separator
// ([\w-]{36})      -> UUID (36 characters, including hyphens)
// (?:\.\w+)?       -> optional codec name
// \.metadata\.json -> file extension at the end of the filename
var (
	tableMetadataFileNameRegex       = regexp.MustCompile(`^(\d+)-([\w-]{36})(?:\.\w+)?\.metadata\.json$`)
	legacyTableMetadataFileNameRegex = regexp.MustCompile(`^v(\d+)(?:\.gz)?\.metadata\.json$`)
)

func ParseMetadataVersion(location string) int {
	if strings.HasSuffix(location, "/") {
		return -1
	}

	fileName := path.Base(location)
	matches := tableMetadataFileNameRegex.FindStringSubmatch(fileName)

	if len(matches) == 3 {
		if _, err := uuid.Parse(matches[2]); err != nil {
			return -1
		}
	} else {
		matches = legacyTableMetadataFileNameRegex.FindStringSubmatch(fileName)
		if len(matches) != 2 {
			return -1
		}
	}

	v, err := strconv.Atoi(matches[1])
	if err != nil {
		return -1
	}

	return v
}

// ValidateRequirements checks commit requirements against the table's current
// metadata, which is nil when the table does not exist. A failed requirement
// on a missing table is reported as catalog.ErrNoSuchTable. Any other failure
// is returned as the requirement reported it, which matches
// table.ErrCommitFailed when a concurrent writer changed the table, so the
// commit retry loop can refresh and replay, as it does for a REST 409.
func ValidateRequirements(ident table.Identifier, current table.Metadata, reqs []table.Requirement) error {
	for _, r := range reqs {
		if err := r.Validate(current); err != nil {
			if current == nil {
				return fmt.Errorf("%w: %s: %w", catalog.ErrNoSuchTable, strings.Join(ident, "."), err)
			}

			return err
		}
	}

	return nil
}

// RejectUnlessConflict wraps non-conflict errors with table.ErrCommitRejected.
// Use it only before the catalog has written anything.
func RejectUnlessConflict(err error) error {
	if err == nil || errors.Is(err, table.ErrCommitFailed) {
		return err
	}

	return fmt.Errorf("%w: %w", table.ErrCommitRejected, err)
}

// CheckPurgeSupported returns [iceberg.ErrNotImplemented] if the table has a v4
// snapshot with a root manifest. Its files cannot be listed yet, so a purge would
// leave files behind with no metadata pointing to them. Call it before dropping
// the table.
func CheckPurgeSupported(ctx context.Context, tbl *table.Table) error {
	for _, snapshot := range tbl.Metadata().Snapshots() {
		// Only a root-manifest snapshot has neither of these. Skipping the others
		// means Manifests reads no files here, so it needs no filesystem.
		if snapshot.ManifestList != "" || snapshot.ManifestLocations != nil {
			continue
		}
		if _, err := snapshot.Manifests(ctx, nil); err != nil {
			return fmt.Errorf("cannot purge table %s: %w", strings.Join(tbl.Identifier(), "."), err)
		}
	}

	return nil
}

// UpdateAndStageTable applies updates to the current table without writing
// anything. Every error it returns matches table.ErrCommitRejected unless it
// matches table.ErrCommitFailed. A nil registry uses the default FileIO registry.
func UpdateAndStageTable(ctx context.Context, catprops iceberg.Properties, current *table.Table, ident table.Identifier, reqs []table.Requirement, updates []table.Update, cat table.CatalogIO, registry *icebergio.Registry) (_ *table.StagedTable, err error) {
	defer func() { err = RejectUnlessConflict(err) }()

	var (
		baseMeta        table.Metadata
		currentMetadata table.Metadata
		metadataLoc     string
	)

	if current != nil {
		currentMetadata = current.Metadata()
		baseMeta = currentMetadata
		metadataLoc = current.MetadataLocation()
	} else {
		baseMeta, err = table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, "", nil)
		if err != nil {
			return nil, err
		}
	}
	newVersion := 0
	if current != nil {
		metadataVersion := ParseMetadataVersion(metadataLoc)
		if metadataVersion < 0 {
			return nil, fmt.Errorf("invalid metadata location: %s", metadataLoc)
		}
		newVersion = metadataVersion + 1
	}
	if err := ValidateRequirements(ident, currentMetadata, reqs); err != nil {
		return nil, err
	}

	updated, err := UpdateTableMetadata(baseMeta, updates, metadataLoc)
	if err != nil {
		return nil, err
	}

	provider, err := table.LoadLocationProvider(updated.Location(), updated.Properties())
	if err != nil {
		return nil, err
	}

	newLocation, err := provider.NewTableMetadataFileLocation(newVersion)
	if err != nil {
		return nil, err
	}

	ioProps := maps.Clone(catprops)
	if ioProps == nil {
		ioProps = iceberg.Properties{}
	}
	maps.Copy(ioProps, updated.Properties())

	return &table.StagedTable{
		Table: table.New(
			ident,
			updated,
			newLocation,
			LoadFSFuncWithRegistry(registry, ioProps, newLocation),
			cat,
		),
	}, nil
}

func checkForOverlap(removals []string, updates iceberg.Properties) error {
	overlap := []string{}
	for _, key := range removals {
		if _, ok := updates[key]; ok {
			overlap = append(overlap, key)
		}
	}
	if len(overlap) > 0 {
		return fmt.Errorf("conflict between removals and updates for keys: %v", overlap)
	}

	return nil
}

// GetUpdatedPropsAndUpdateSummary applies removals and updates to currentProps
// and returns the updated properties alongside a summary of the changes. It is
// shared by the catalog backend implementations.
func GetUpdatedPropsAndUpdateSummary(currentProps iceberg.Properties, removals []string, updates iceberg.Properties) (iceberg.Properties, catalog.PropertiesUpdateSummary, error) {
	if err := checkForOverlap(removals, updates); err != nil {
		return nil, catalog.PropertiesUpdateSummary{}, err
	}
	var (
		updatedProps = maps.Clone(currentProps)
		removed      = make([]string, 0, len(removals))
		updated      = make([]string, 0, len(updates))
	)

	if updatedProps == nil && len(updates) > 0 {
		updatedProps = make(iceberg.Properties, len(updates))
	}

	for _, key := range removals {
		if _, exists := updatedProps[key]; exists {
			delete(updatedProps, key)
			removed = append(removed, key)
		}
	}

	for key, value := range updates {
		if previous, exists := updatedProps[key]; !exists || previous != value {
			updated = append(updated, key)
			updatedProps[key] = value
		}
	}

	summary := catalog.PropertiesUpdateSummary{
		Removed: removed,
		Updated: updated,
		Missing: iceinternal.Difference(removals, removed),
	}

	return updatedProps, summary, nil
}
