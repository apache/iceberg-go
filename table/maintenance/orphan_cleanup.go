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

// Package maintenance provides table maintenance operations, such as orphan
// file cleanup, that operate on a loaded [table.Table]. The operations are
// free functions that take the table as their first argument, for example:
//
//	result, err := maintenance.DeleteOrphanFiles(ctx, tbl, maintenance.WithCleanupFilesOlderThan(72*time.Hour))
package maintenance

import (
	"context"
	"errors"
	"fmt"
	stdfs "io/fs"
	"log/slog"
	"maps"
	"net/url"
	"os"
	pathpkg "path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go"
	iceberginternal "github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/fileuri"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"golang.org/x/sync/errgroup"
)

// PrefixMismatchMode defines how to handle cases where candidate files have different
// URI schemes or authorities compared to table location during orphan cleanup.
// This is useful when files may be referenced using different but equivalent schemes
// (e.g., s3:// vs s3a:// vs s3n://) or when cleaning up files across different locations.
type PrefixMismatchMode int

const (
	// PrefixMismatchError causes cleanup to fail with an error when candidate files
	// have URI schemes/authorities that don't match the table location and are not
	// covered by configured equivalences. This is the safest default behavior.
	PrefixMismatchError PrefixMismatchMode = iota // default

	// PrefixMismatchIgnore skips candidate files that have mismatched URI schemes/authorities
	// without treating it as an error. Files are silently ignored and not considered for deletion.
	PrefixMismatchIgnore

	// PrefixMismatchDelete treats candidate files with mismatched URI schemes/authorities
	// as orphans and includes them for deletion. Use with caution as this may delete
	// files from unexpected locations.
	PrefixMismatchDelete
)

func (p PrefixMismatchMode) String() string {
	switch p {
	case PrefixMismatchError:
		return "ERROR"
	case PrefixMismatchIgnore:
		return "IGNORE"
	case PrefixMismatchDelete:
		return "DELETE"
	default:
		return "UNKNOWN"
	}
}

// OrphanCleanupConfig holds configuration for orphan file cleanup operations.
type orphanCleanupConfig struct {
	location                   string
	olderThan                  time.Duration
	dryRun                     bool
	deleteFunc                 func(context.Context, string) error
	maxConcurrency             int
	prefixMismatchMode         PrefixMismatchMode
	equalSchemes               map[string]string
	equalAuthorities           map[string]string
	reconcileConcurrentCommits bool
	executingPlan              bool
	invalidPlanOption          error
	validationErr              error
}

const defaultPurgeMaxConcurrency = 32

// OrphanCleanupOption configures an orphan-cleanup run. Options are passed to
// DeleteOrphanFiles, PlanOrphanFiles, and ExecuteOrphanCleanup.
type OrphanCleanupOption func(*orphanCleanupConfig)

// WithCleanupLocation sets the location to scan for orphan files. Defaults to
// the table location. Write it in the same form as the table location: a URI
// such as s3://bucket/path, an absolute path, or a relative path. Planning
// rejects another form with iceberg.ErrInvalidArgument. Scheme and authority
// are not compared by this check.
func WithCleanupLocation(location string) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		rejectPlanOption(cfg, "WithCleanupLocation")
		cfg.location = location
	}
}

// WithCleanupFilesOlderThan only considers files last modified before now minus
// duration. The duration must be non-negative and defaults to 72 hours. Keep
// it longer than the longest expected write so cleanup does not delete files
// from commits that are still in flight.
func WithCleanupFilesOlderThan(duration time.Duration) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		rejectPlanOption(cfg, "WithCleanupFilesOlderThan")
		cfg.olderThan = duration
		if duration < 0 && cfg.validationErr == nil {
			cfg.validationErr = errors.New("orphan cleanup age must be non-negative")
		}
	}
}

// WithCleanupDryRun reports which files would be deleted without deleting them.
// Defaults to false.
func WithCleanupDryRun(enabled bool) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		cfg.dryRun = enabled
	}
}

// WithCleanupDeleteFunc sets a custom delete function. If not provided, the table's FileIO
// delete method will be used.
func WithCleanupDeleteFunc(deleteFunc func(context.Context, string) error) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		cfg.deleteFunc = deleteFunc
	}
}

// WithCleanupMaxConcurrency sets the maximum number of goroutines for parallel deletion.
// Defaults to a reasonable number based on the system. Only used when deleteFunc is nil or when
// the FileIO doesn't support bulk operations.
func WithCleanupMaxConcurrency(maxWorkers int) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		if maxWorkers > 0 {
			cfg.maxConcurrency = maxWorkers
		}
	}
}

// WithPrefixMismatchMode sets how to handle situations when metadata references files
// that match listed files except for authority/scheme differences.
func WithPrefixMismatchMode(mode PrefixMismatchMode) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		rejectPlanOption(cfg, "WithPrefixMismatchMode")
		cfg.prefixMismatchMode = mode
	}
}

// WithEqualSchemes specifies schemes that should be considered equivalent.
// For example, map["s3,s3a,s3n"] = "s3" treats all S3 scheme variants as equivalent.
// The key can be a comma-separated list of schemes that map to the value scheme.
func WithEqualSchemes(schemes map[string]string) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		rejectPlanOption(cfg, "WithEqualSchemes")
		if cfg.equalSchemes == nil {
			cfg.equalSchemes = make(map[string]string)
		}
		maps.Copy(cfg.equalSchemes, schemes)
	}
}

// WithEqualAuthorities specifies authorities that should be considered equivalent.
// For example, map["endpoint1.s3.amazonaws.com,endpoint2.s3.amazonaws.com"] = "s3.amazonaws.com"
// treats different S3 endpoints as equivalent. The key can be a comma-separated list.
func WithEqualAuthorities(authorities map[string]string) OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		rejectPlanOption(cfg, "WithEqualAuthorities")
		if cfg.equalAuthorities == nil {
			cfg.equalAuthorities = make(map[string]string)
		}
		maps.Copy(cfg.equalAuthorities, authorities)
	}
}

// WithReconcileConcurrentCommits enables reconciling an orphan cleanup plan
// against metadata, statistics, and snapshots committed after planning instead
// of returning ErrStaleOrphanCleanupPlan. It applies to DeleteOrphanFiles and
// ExecuteOrphanCleanup and has no effect on PlanOrphanFiles or dry runs. When
// enabled and the refreshed table's metadata changes with the same non-zero
// TableUUID, same table location and properties, gc.enabled=true, and complete
// snapshot history, cleanup inspects only newly committed metadata,
// statistics, and snapshots and deletes only the remaining unreferenced orphans.
func WithReconcileConcurrentCommits() OrphanCleanupOption {
	return func(cfg *orphanCleanupConfig) {
		cfg.reconcileConcurrentCommits = true
	}
}

// flattenURIEquivalences expands comma-separated URI equivalence groups into
// direct lookups. This intentionally differs from Java's flattenMap (lines
// 392-403), which uses input iteration order for conflicts. Go map iteration is
// unordered, so groups are processed in sorted order and the lexicographically
// last overlapping group wins. Exact mappings are overlaid afterward so they
// retain precedence over groups.
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L392-L403
func flattenURIEquivalences(equivalences map[string]string) map[string]string {
	if len(equivalences) == 0 {
		return nil
	}

	groups := make([]string, 0, len(equivalences))
	for group := range equivalences {
		groups = append(groups, group)
	}
	slices.Sort(groups)

	flattened := make(map[string]string, len(equivalences))
	for _, group := range groups {
		if !strings.Contains(group, ",") {
			continue
		}

		for value := range strings.SplitSeq(group, ",") {
			flattened[strings.TrimSpace(value)] = equivalences[group]
		}
	}

	for _, group := range groups {
		// Group declarations are configuration syntax, not URI lookup keys.
		if strings.Contains(group, ",") {
			continue
		}
		flattened[group] = equivalences[group]
	}

	return flattened
}

// OrphanCleanupResult reports the files found and deleted by orphan cleanup.
type OrphanCleanupResult struct {
	// OrphanFiles includes the path and size of each identified orphan.
	OrphanFiles  []OrphanFile
	DeletedFiles []string
	// TotalSizeBytes is the combined size of orphan files only, not all scanned files.
	TotalSizeBytes int64
}

type OrphanFile struct {
	Path      string
	SizeBytes int64
}

type knownSnapshotSource struct {
	manifestList string
	manifests    []string
}

func snapshotSourceFor(snap table.Snapshot) knownSnapshotSource {
	if snap.ManifestList != "" {
		return knownSnapshotSource{manifestList: snap.ManifestList}
	}

	return knownSnapshotSource{
		manifests: slices.Clone(snap.ManifestLocations),
	}
}

func (s knownSnapshotSource) equal(other knownSnapshotSource) bool {
	return s.manifestList == other.manifestList &&
		(s.manifests == nil) == (other.manifests == nil) &&
		slices.Equal(s.manifests, other.manifests)
}

type storageRoutingIdentity struct {
	baseFP  [32]byte
	ioFP    [32]byte
	hasIOFP bool
}

// OrphanCleanupPlan contains the exact orphan files identified during one scan.
// The file list is private so callers can only obtain copies, keeping the plan
// stable between confirmation and execution.
type OrphanCleanupPlan struct {
	orphanFileLocations   []string
	orphanFiles           []OrphanFile
	totalSizeBytes        int64
	cutoff                time.Time
	tableUUID             uuid.UUID
	plannedMetadata       table.Metadata
	metadataLocation      string
	tableLocation         string
	storageRouting        storageRoutingIdentity
	knownSnapshots        map[int64]knownSnapshotSource
	knownManifestPaths    map[string]struct{}
	nonReconcilableRef    string
	hasNonReconcilableRef bool
	prefixMismatchMode    PrefixMismatchMode
	equalSchemes          map[string]string
	equalAuthorities      map[string]string
}

// ErrStaleOrphanCleanupPlan marks a plan that cannot be safely executed against
// the current table. Execution refreshes a copy of the table, so callers must
// refresh or reload their table before planning again after this error.
var ErrStaleOrphanCleanupPlan = errors.New("orphan cleanup plan is stale")

// Files returns a copy of the files in the cleanup plan.
func (p OrphanCleanupPlan) Files() []string {
	return slices.Clone(p.orphanFileLocations)
}

// OrphanFiles returns copies of the path and size entries in the cleanup plan.
func (p OrphanCleanupPlan) OrphanFiles() []OrphanFile {
	return slices.Clone(p.orphanFiles)
}

// TotalSizeBytes returns the combined size of files in the cleanup plan.
func (p OrphanCleanupPlan) TotalSizeBytes() int64 {
	return p.totalSizeBytes
}

// Cutoff returns the age cutoff used to create the cleanup plan. It is
// informational only; executing a plan does not re-evaluate file ages.
func (p OrphanCleanupPlan) Cutoff() time.Time {
	return p.cutoff
}

func (p OrphanCleanupPlan) result() OrphanCleanupResult {
	return OrphanCleanupResult{
		OrphanFiles:    p.OrphanFiles(),
		TotalSizeBytes: p.totalSizeBytes,
	}
}

func newOrphanCleanupConfig(opts ...OrphanCleanupOption) *orphanCleanupConfig {
	return newOrphanCleanupConfigWithMode(false, opts...)
}

func newExecutionOrphanCleanupConfig(opts ...OrphanCleanupOption) *orphanCleanupConfig {
	return newOrphanCleanupConfigWithMode(true, opts...)
}

func newOrphanCleanupConfigWithMode(executingPlan bool, opts ...OrphanCleanupOption) *orphanCleanupConfig {
	cfg := &orphanCleanupConfig{
		location:           "",             // empty means use the table location
		olderThan:          72 * time.Hour, // 3 days ago
		dryRun:             false,
		deleteFunc:         nil,
		maxConcurrency:     runtime.GOMAXPROCS(0), // default to number of CPUs
		prefixMismatchMode: PrefixMismatchError,   // default to safest mode
		equalSchemes:       nil,                   // no scheme equivalence by default
		equalAuthorities:   nil,                   // no authority equivalence by default
		executingPlan:      executingPlan,
	}

	for _, opt := range opts {
		opt(cfg)
	}

	cfg.equalSchemes = flattenURIEquivalences(cfg.equalSchemes)
	cfg.equalAuthorities = flattenURIEquivalences(cfg.equalAuthorities)

	return cfg
}

func rejectPlanOption(cfg *orphanCleanupConfig, name string) {
	if cfg.executingPlan && cfg.invalidPlanOption == nil {
		cfg.invalidPlanOption = fmt.Errorf("%s is only valid while planning orphan cleanup", name)
	}
}

// DeleteOrphanFiles identifies files under a table location that are no longer
// referenced by table metadata and deletes them unless dry-run is enabled.
//
// The table filesystem must implement io.ListableIO so orphan cleanup can
// fully enumerate candidate files before deciding what is safe to delete.
// A non-dry run requires a catalog-backed table. It refreshes a copy of tbl
// before planning and refreshes again to verify that the plan still matches
// the table before deleting files. By default, any metadata change after
// planning returns ErrStaleOrphanCleanupPlan; pass
// WithReconcileConcurrentCommits to reconcile against newly committed metadata,
// statistics, and snapshots and delete only the remaining unreferenced orphans.
// Use an age threshold longer than the longest expected write (default 72 hours)
// to protect writes that commit after the second refresh.
// Dry runs plan from the supplied table metadata.
// Orphan cleanup, including dry runs, is rejected when garbage collection is disabled via gc.enabled.
// It also rejects REST refs-only snapshot history, which can omit still-live files.
// Configure the REST catalog with snapshot-loading-mode=all and reload the
// table, or load it with [table.FullSnapshotHistoryLoader]'s
// LoadTableWithFullSnapshotHistory. Refresh keeps such a load complete, so
// cleanup works even when a server override forces refs mode.
func DeleteOrphanFiles(ctx context.Context, tbl *table.Table, opts ...OrphanCleanupOption) (OrphanCleanupResult, error) {
	cfg := newOrphanCleanupConfig(opts...)
	if cfg.validationErr != nil {
		return OrphanCleanupResult{}, cfg.validationErr
	}
	if err := validateOrphanCleanupTable(tbl); err != nil {
		return OrphanCleanupResult{}, err
	}

	if !cfg.dryRun {
		refreshed, err := refreshOrphanCleanupTable(ctx, tbl)
		if err != nil {
			return OrphanCleanupResult{}, err
		}
		tbl = refreshed
	}

	plan, err := planOrphanFiles(ctx, tbl, cfg)
	if err != nil {
		return OrphanCleanupResult{}, err
	}
	if cfg.dryRun {
		return plan.result(), nil
	}

	return executeOrphanCleanupPlan(ctx, tbl, plan, cfg)
}

// PlanOrphanFiles identifies orphan files without deleting anything. The
// returned plan can be shown to a user and passed to ExecuteOrphanCleanup to
// delete exactly that set. Like DeleteOrphanFiles, it requires GC enabled and
// complete snapshot history; REST refs-only loads fail with table.ErrInvalidOperation.
func PlanOrphanFiles(ctx context.Context, tbl *table.Table, opts ...OrphanCleanupOption) (OrphanCleanupPlan, error) {
	cfg := newOrphanCleanupConfig(opts...)
	if cfg.validationErr != nil {
		return OrphanCleanupPlan{}, cfg.validationErr
	}
	if err := validateOrphanCleanupTable(tbl); err != nil {
		return OrphanCleanupPlan{}, err
	}

	return planOrphanFiles(ctx, tbl, cfg)
}

// ExecuteOrphanCleanup deletes the files in plan if the table metadata has not
// changed since planning, or reconciles plan against newly committed metadata,
// statistics, and snapshots when WithReconcileConcurrentCommits is enabled.
// Execution requires a catalog-backed table so it can refresh metadata and
// reject plans that are already stale. This check does not coordinate with
// commits that happen after the refresh; use an age threshold longer than the
// longest expected write (the default is 72 hours).
// If this returns ErrStaleOrphanCleanupPlan, tbl is unchanged; refresh or
// reload it before planning again.
// Orphan cleanup is rejected when garbage collection is disabled via gc.enabled.
// When REST loaded only snapshot refs, it returns table.ErrInvalidOperation.
func ExecuteOrphanCleanup(ctx context.Context, tbl *table.Table, plan OrphanCleanupPlan, opts ...OrphanCleanupOption) (OrphanCleanupResult, error) {
	cfg := newExecutionOrphanCleanupConfig(opts...)
	if cfg.validationErr != nil {
		return OrphanCleanupResult{}, cfg.validationErr
	}
	if cfg.invalidPlanOption != nil {
		return OrphanCleanupResult{}, cfg.invalidPlanOption
	}
	if err := validateOrphanCleanupTable(tbl); err != nil {
		return OrphanCleanupResult{}, err
	}
	if cfg.dryRun {
		return plan.result(), nil
	}

	return executeOrphanCleanupPlan(ctx, tbl, plan, cfg)
}

func executeOrphanCleanupPlan(ctx context.Context, tbl *table.Table, plan OrphanCleanupPlan, cfg *orphanCleanupConfig) (OrphanCleanupResult, error) {
	if len(plan.orphanFileLocations) == 0 {
		return plan.result(), nil
	}

	refreshed, err := refreshOrphanCleanupTable(ctx, tbl)
	if err != nil {
		return OrphanCleanupResult{}, err
	}
	if plan.metadataLocation == "" {
		return OrphanCleanupResult{}, fmt.Errorf("%w: plan has no metadata location", ErrStaleOrphanCleanupPlan)
	}
	if refreshed.MetadataLocation() == "" {
		return OrphanCleanupResult{}, fmt.Errorf("%w: refreshed table has no metadata location", ErrStaleOrphanCleanupPlan)
	}
	if currentUUID := refreshed.Metadata().TableUUID(); currentUUID != plan.tableUUID {
		return OrphanCleanupResult{}, fmt.Errorf("%w: table UUID changed from %q to %q",
			ErrStaleOrphanCleanupPlan, plan.tableUUID, currentUUID)
	}

	locationChanged := refreshed.MetadataLocation() != plan.metadataLocation
	metadataChanged := locationChanged || plan.plannedMetadata == nil || !plan.plannedMetadata.Equals(refreshed.Metadata())
	if metadataChanged {
		if !cfg.reconcileConcurrentCommits {
			if locationChanged {
				return OrphanCleanupResult{}, fmt.Errorf("%w: metadata location changed from %q to %q",
					ErrStaleOrphanCleanupPlan, plan.metadataLocation, refreshed.MetadataLocation())
			}
			if plan.tableUUID == (uuid.UUID{}) {
				return OrphanCleanupResult{}, fmt.Errorf("%w: table metadata changed without a UUID", ErrStaleOrphanCleanupPlan)
			}

			return OrphanCleanupResult{}, fmt.Errorf("%w: table metadata changed at %q",
				ErrStaleOrphanCleanupPlan, plan.metadataLocation)
		}
		if plan.tableUUID == (uuid.UUID{}) {
			return OrphanCleanupResult{}, fmt.Errorf("%w: cannot reconcile concurrent commits for table without a UUID", ErrStaleOrphanCleanupPlan)
		}
		if refreshed.Metadata().Location() != plan.tableLocation {
			return OrphanCleanupResult{}, fmt.Errorf("%w: table location changed from %q to %q",
				ErrStaleOrphanCleanupPlan, plan.tableLocation, refreshed.Metadata().Location())
		}
		if plan.hasNonReconcilableRef {
			return OrphanCleanupResult{}, fmt.Errorf(
				"%w: cannot reconcile relative referenced path %q against table location %q",
				ErrStaleOrphanCleanupPlan, plan.nonReconcilableRef, plan.tableLocation,
			)
		}
		tableRequiresURL := tableRequiresURLRef(plan.tableLocation)
		for _, f := range plan.orphanFiles {
			if !isReconcilablePath(tableRequiresURL, f.Path) {
				return OrphanCleanupResult{}, fmt.Errorf(
					"%w: cannot reconcile candidate path %q against table location %q",
					ErrStaleOrphanCleanupPlan, f.Path, plan.tableLocation,
				)
			}
		}
	}

	if plan.storageRouting != initialStorageRoutingIdentity(refreshed) {
		return OrphanCleanupResult{}, fmt.Errorf("%w: storage routing configuration changed after planning", ErrStaleOrphanCleanupPlan)
	}

	fs, ioFP, hasIOFP, err := refreshed.FSWithStorageRoutingFingerprint(ctx)
	if err != nil {
		return OrphanCleanupResult{}, fmt.Errorf("failed to get filesystem: %w", err)
	}
	if plan.storageRouting != storageRoutingIdentityFor(refreshed, ioFP, hasIOFP) {
		return OrphanCleanupResult{}, fmt.Errorf("%w: storage routing configuration changed after planning", ErrStaleOrphanCleanupPlan)
	}

	if metadataChanged {
		plan, err = reconcileOrphanCleanupPlan(ctx, refreshed, fs, plan, cfg)
		if err != nil {
			return OrphanCleanupResult{}, err
		}
	}

	return executeOrphanCleanup(ctx, fs, plan, cfg)
}

func isWindowsDeviceNamespace(norm string) bool {
	return norm == "//?" || strings.HasPrefix(norm, "//?/") ||
		norm == "//." || strings.HasPrefix(norm, "//./")
}

func isAbsoluteLocalPathForOS(p string, isWindows bool) bool {
	if !isWindows {
		return strings.HasPrefix(p, "/") && !strings.Contains(p, "\\")
	}
	norm := strings.ReplaceAll(p, "\\", "/")
	if isWindowsDeviceNamespace(norm) {
		return false
	}
	vol, _, rooted := splitPortableVolume(norm)

	return vol != "" && rooted
}

func isAbsoluteOrphanPathForOS(p string, isWindows bool) bool {
	if fileuri.HasWindowsDrivePrefix(p) {
		return isAbsoluteLocalPathForOS(p, isWindows)
	}
	if strings.HasPrefix(strings.ToLower(p), "file:") {
		fileURI, err := fileuri.Parse(p)
		if err != nil {
			return false
		}
		if fileURI.Host() != "" && !strings.EqualFold(fileURI.Host(), "localhost") {
			if fileuri.IsWindowsDriveHost(fileURI.Host()) {
				return isAbsoluteLocalPathForOS(fileURI.LocalPath(true), true)
			}

			return isAbsoluteLocalPathForOS("//"+fileURI.Host()+fileURI.LocalPath(false), true)
		}

		return isAbsoluteLocalPathForOS(fileURI.LocalPath(isWindows), isWindows)
	}
	if _, ok := splitURLPath(p); ok {
		return true
	}

	return isAbsoluteLocalPathForOS(p, isWindows)
}

func tableRequiresURLRef(tableLocation string) bool {
	if fileuri.HasWindowsDrivePrefix(tableLocation) {
		return false
	}
	parts, ok := splitURLPath(tableLocation)

	return ok && !strings.EqualFold(parts.scheme, "file")
}

func isReconcilablePath(tableRequiresURL bool, p string) bool {
	if tableRequiresURL && !strings.HasPrefix(strings.ToLower(p), "file://") {
		if fileuri.HasWindowsDrivePrefix(p) {
			return false
		}
		_, ok := splitURLPath(p)

		return ok
	}

	return isAbsoluteOrphanPathForOS(p, runtime.GOOS == "windows")
}

func storageRoutingIdentityFor(tbl *table.Table, ioFP [32]byte, hasIOFP bool) storageRoutingIdentity {
	return storageRoutingIdentity{
		baseFP: iceberginternal.StorageRoutingFingerprint(
			tbl.MetadataLocation(),
			tbl.Metadata().Properties(),
			tbl.SavedConfig(),
		),
		ioFP:    ioFP,
		hasIOFP: hasIOFP,
	}
}

func initialStorageRoutingIdentity(tbl *table.Table) storageRoutingIdentity {
	ioFP, hasIOFP := tbl.StorageRoutingFingerprint()

	return storageRoutingIdentityFor(tbl, ioFP, hasIOFP)
}

func firstNonReconcilableRef(tableLocation string, referenced map[string]bool) (string, bool) {
	tableRequiresURL := tableRequiresURLRef(tableLocation)
	var (
		badPath string
		found   bool
	)
	for refPath := range referenced {
		if !isReconcilablePath(tableRequiresURL, refPath) && (!found || refPath < badPath) {
			badPath = refPath
			found = true
		}
	}

	return badPath, found
}

func reconcileOrphanCleanupPlan(
	ctx context.Context,
	refreshed *table.Table,
	fs io.IO,
	plan OrphanCleanupPlan,
	cfg *orphanCleanupConfig,
) (OrphanCleanupPlan, error) {
	collected, err := collectReferencedFiles(
		ctx, refreshed, fs, cfg.maxConcurrency, true,
		plan.knownSnapshots, plan.knownManifestPaths, true,
	)
	if err != nil {
		if errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, table.ErrInvalidOperation) ||
			errors.Is(err, ErrStaleOrphanCleanupPlan) {
			return OrphanCleanupPlan{}, err
		}

		return OrphanCleanupPlan{}, fmt.Errorf("%w: %w", ErrStaleOrphanCleanupPlan, err)
	}

	if badRef, ok := firstNonReconcilableRef(plan.tableLocation, collected.referenced); ok {
		return OrphanCleanupPlan{}, fmt.Errorf(
			"%w: cannot reconcile relative referenced path %q against table location %q",
			ErrStaleOrphanCleanupPlan, badRef, plan.tableLocation,
		)
	}

	matchCfg := &orphanCleanupConfig{
		prefixMismatchMode: plan.prefixMismatchMode,
		equalSchemes:       plan.equalSchemes,
		equalAuthorities:   plan.equalAuthorities,
	}

	return findOrphanFiles(plan.orphanFiles, collected.referenced, matchCfg)
}

func refreshOrphanCleanupTable(ctx context.Context, tbl *table.Table) (*table.Table, error) {
	refreshed := *tbl
	if err := refreshed.Refresh(ctx); err != nil {
		return nil, fmt.Errorf("failed to refresh table before orphan cleanup: %w", err)
	}
	if err := validateOrphanCleanupTable(&refreshed); err != nil {
		return nil, err
	}

	return &refreshed, nil
}

func validateOrphanCleanupTable(tbl *table.Table) error {
	if !table.IsGCEnabled(tbl.Properties()) {
		return errors.New("cannot delete orphan files: GC is disabled (deleting files may corrupt other tables)")
	}
	// Refs-only responses can omit still-live historical snapshots, making
	// their data appear unreferenced.
	if tbl.SnapshotHistoryLimitedToRefs() {
		return fmt.Errorf("%w: table snapshot history is incomplete under REST snapshot-loading-mode=refs; configure the catalog with snapshot-loading-mode=all and reload the table", table.ErrInvalidOperation)
	}

	return nil
}

type referencedFileIndex struct {
	normalized map[string]struct{}
	byPath     map[string][]string
}

func planOrphanFiles(ctx context.Context, tbl *table.Table, cfg *orphanCleanupConfig) (OrphanCleanupPlan, error) {
	fs, ioFP, hasIOFP, err := tbl.FSWithStorageRoutingFingerprint(ctx)
	if err != nil {
		return OrphanCleanupPlan{}, fmt.Errorf("failed to get filesystem: %w", err)
	}
	storageRouting := storageRoutingIdentityFor(tbl, ioFP, hasIOFP)

	scanLocation := cfg.location
	if scanLocation == "" {
		scanLocation = tbl.Metadata().Location()
	} else if err := checkCleanupLocationForm(scanLocation, tbl.Metadata().Location()); err != nil {
		return OrphanCleanupPlan{}, err
	}

	// Run the S3 walk and referenced-file collection concurrently.
	// Each goroutine owns its variable exclusively — no shared writes.
	var collected referencedFilesResult
	var scannedFiles []OrphanFile
	cutoff := time.Now().Add(-cfg.olderThan)

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var err error
		collected, err = collectReferencedFiles(gctx, tbl, fs, cfg.maxConcurrency, true, nil, nil, true)

		return err
	})

	g.Go(func() error {
		return walkDirectory(gctx, fs, scanLocation, func(path string, info stdfs.FileInfo) error {
			if gctx.Err() != nil {
				return gctx.Err()
			}
			if info.IsDir() || !info.ModTime().Before(cutoff) {
				return nil
			}
			scannedFiles = append(scannedFiles, OrphanFile{Path: path, SizeBytes: info.Size()})

			return nil
		})
	})

	if err = g.Wait(); err != nil {
		return OrphanCleanupPlan{}, err
	}

	// Most listed paths already match their metadata references exactly.
	// Avoid normalizing the entire reference set unless a raw lookup misses.
	plan, err := findOrphanFiles(scannedFiles, collected.referenced, cfg)
	if err != nil {
		return OrphanCleanupPlan{}, err
	}
	plan.cutoff = cutoff
	plan.tableUUID = tbl.Metadata().TableUUID()
	plan.plannedMetadata = tbl.Metadata()
	plan.metadataLocation = tbl.MetadataLocation()
	plan.tableLocation = tbl.Metadata().Location()
	plan.storageRouting = storageRouting
	plan.knownSnapshots = collected.snapshots
	plan.knownManifestPaths = collected.manifestPaths
	if len(plan.orphanFiles) > 0 {
		plan.nonReconcilableRef, plan.hasNonReconcilableRef = firstNonReconcilableRef(plan.tableLocation, collected.referenced)
	}
	plan.prefixMismatchMode = cfg.prefixMismatchMode
	plan.equalSchemes = cfg.equalSchemes
	plan.equalAuthorities = cfg.equalAuthorities

	return plan, nil
}

// checkCleanupLocationForm rejects a cleanup location written in another form
// than the table location. A walk returns paths in its root's form, which never
// match references in another form, so every live file would look orphaned.
// Java accepts a relative local path only because Hadoop qualifies listed paths.
func checkCleanupLocationForm(cleanupLocation, tableLocation string) error {
	cleanupForm, err := locationForm(cleanupLocation)
	if err != nil {
		return fmt.Errorf("%w: cleanup location: %w", iceberg.ErrInvalidArgument, err)
	}
	tableForm, err := locationForm(tableLocation)
	if err != nil {
		return fmt.Errorf("table location: %w", err)
	}
	if cleanupForm != tableForm {
		return fmt.Errorf("%w: cleanup location %q is %s, but table location %q is %s",
			iceberg.ErrInvalidArgument, cleanupLocation, cleanupForm, tableLocation, tableForm)
	}

	return nil
}

// locationForm reports whether location is a URI, an absolute path or a
// relative path. A file: URI counts as the path it names, because LocalFS
// lists it as plain paths.
func locationForm(location string) (string, error) {
	localPath := location
	if strings.HasPrefix(strings.ToLower(location), "file:") {
		fileURI, err := fileuri.Parse(location)
		if err != nil {
			return "", err
		}
		localPath = fileURI.LocalPathForOS()
	} else if _, ok := splitURLPath(location); ok {
		return "a URI", nil
	}
	if filepath.IsAbs(localPath) {
		return "an absolute path", nil
	}

	return "a relative path", nil
}

// findOrphanFiles defers building the URI alias index until it is needed.
// Exact matches do not need URI parsing or prefix-mismatch handling.
func findOrphanFiles(
	scannedFiles []OrphanFile, referencedFiles map[string]bool, cfg *orphanCleanupConfig,
) (OrphanCleanupPlan, error) {
	plan := OrphanCleanupPlan{orphanFiles: make([]OrphanFile, 0)}
	var referencedIndex referencedFileIndex
	indexBuilt := false

	for _, f := range scannedFiles {
		if _, referenced := referencedFiles[f.Path]; referenced {
			continue
		}

		if !indexBuilt {
			referencedIndex = newReferencedFileIndex(referencedFiles, cfg)
			indexBuilt = true
		}

		isOrphan, err := isFileOrphan(f.Path, referencedFiles, referencedIndex, cfg)
		if err != nil {
			return OrphanCleanupPlan{}, fmt.Errorf("failed to identify orphan %s: %w", f.Path, err)
		}
		if !isOrphan {
			continue
		}

		plan.orphanFileLocations = append(plan.orphanFileLocations, f.Path)
		plan.orphanFiles = append(plan.orphanFiles, f)
		plan.totalSizeBytes += f.SizeBytes
	}

	return plan, nil
}

func executeOrphanCleanup(ctx context.Context, fs io.IO, plan OrphanCleanupPlan, cfg *orphanCleanupConfig) (OrphanCleanupResult, error) {
	orphanFiles := plan.Files()
	deletedFiles, err := deleteFiles(ctx, fs, orphanFiles, cfg)
	if err != nil {
		return OrphanCleanupResult{}, fmt.Errorf("failed to delete orphan files: %w", err)
	}

	return OrphanCleanupResult{
		OrphanFiles:    plan.OrphanFiles(),
		DeletedFiles:   deletedFiles,
		TotalSizeBytes: plan.totalSizeBytes,
	}, nil
}

type referencedFilesResult struct {
	referenced    map[string]bool
	snapshots     map[int64]knownSnapshotSource
	manifestPaths map[string]struct{}
}

// getReferencedFiles collects all files referenced by table metadata: previous metadata
// files, statistics and partition-statistics paths (Puffin, etc.), and all paths reachable
// from current snapshots (manifest lists, manifests, data files).
//
// The collection uses a two-pass approach: first it reads every snapshot's manifest list
// (small files) to discover the set of unique manifest file paths, then it reads each
// unique manifest's entries in parallel. Manifests are immutable and shared across
// snapshots via copy-on-write, so deduplicating avoids redundant I/O that would
// otherwise grow as O(snapshots × manifests-per-snapshot).
//
// If the table has snapshots, fs must not be nil, otherwise an error is returned.
// Paths retain their original spelling so consumers can derive every applicable
// comparison identity before normalization discards information. The bool value
// distinguishes data files (true) from metadata files (false), which is used by
// PurgeFiles to respect gc.enabled.
func getReferencedFiles(ctx context.Context, tbl *table.Table, fs io.IO, maxConcurrency int, discardDeleted bool) (map[string]bool, error) {
	res, err := collectReferencedFiles(ctx, tbl, fs, maxConcurrency, discardDeleted, nil, nil, false)
	if err != nil {
		return nil, err
	}

	return res.referenced, nil
}

func collectReferencedFiles(
	ctx context.Context,
	tbl *table.Table,
	fs io.IO,
	maxConcurrency int,
	discardDeleted bool,
	knownSnapshots map[int64]knownSnapshotSource,
	knownManifestPaths map[string]struct{},
	failOnMissingManifestSource bool,
) (referencedFilesResult, error) {
	res := referencedFilesResult{
		referenced:    make(map[string]bool),
		manifestPaths: make(map[string]struct{}),
	}
	metadata := tbl.Metadata()

	for entry := range metadata.PreviousFiles() {
		res.referenced[entry.MetadataFile] = false
	}
	res.referenced[tbl.MetadataLocation()] = false

	// Add version hint file (for Hadoop-style tables)
	// Following Java's ReachableFileUtil.versionHintLocation() logic:
	versionHintPath, err := versionHintLocation(metadata.Location())
	if err != nil {
		return referencedFilesResult{}, fmt.Errorf("failed to build version hint path: %w", err)
	}
	res.referenced[versionHintPath] = false

	for sf := range metadata.Statistics() {
		// Guard against malformed metadata; statistics-path is required per spec.
		if sf.StatisticsPath != "" {
			res.referenced[sf.StatisticsPath] = false
		}
	}
	for psf := range metadata.PartitionStatistics() {
		// Guard against malformed metadata; statistics-path is required per spec.
		if psf.StatisticsPath != "" {
			res.referenced[psf.StatisticsPath] = false
		}
	}

	allSnapshots := metadata.Snapshots()
	res.snapshots = make(map[int64]knownSnapshotSource, len(allSnapshots))
	var snapshots []table.Snapshot
	for _, snap := range allSnapshots {
		if failOnMissingManifestSource && snap.ManifestList == "" && snap.ManifestLocations == nil {
			return referencedFilesResult{}, fmt.Errorf(
				"%w: snapshot %d has neither manifest list nor manifests",
				table.ErrInvalidOperation, snap.SnapshotID,
			)
		}
		src := snapshotSourceFor(snap)
		res.snapshots[snap.SnapshotID] = src
		if knownSrc, ok := knownSnapshots[snap.SnapshotID]; ok && knownSrc.equal(src) {
			continue
		}
		snapshots = append(snapshots, snap)
	}
	var (
		missingID  int64
		hasMissing bool
	)
	for id := range knownSnapshots {
		if _, ok := res.snapshots[id]; !ok && (!hasMissing || id < missingID) {
			missingID = id
			hasMissing = true
		}
	}
	if hasMissing {
		return referencedFilesResult{}, fmt.Errorf(
			"%w: snapshot %d was removed after planning",
			ErrStaleOrphanCleanupPlan, missingID,
		)
	}
	if len(snapshots) == 0 {
		return res, nil
	}
	if fs == nil {
		return referencedFilesResult{}, errors.New("fs cannot be nil when table has snapshots")
	}

	// Pass 1: Read manifest lists (lightweight) to collect unique manifests.
	// Each snapshot writes only to its own result slot, so the reads can run in
	// parallel without locking or changing the order used for deduplication.
	manifestLists := make([][]iceberg.ManifestFile, len(snapshots))
	listGroup, listCtx := errgroup.WithContext(ctx)
	listGroup.SetLimit(max(1, min(maxConcurrency, len(snapshots))))
	for i := range snapshots {
		listGroup.Go(func() error {
			if err := listCtx.Err(); err != nil {
				return err
			}

			manifestFiles, err := snapshots[i].Manifests(listCtx, fs)
			if err != nil {
				return fmt.Errorf("failed to read manifests for snapshot %d: %w", snapshots[i].SnapshotID, err)
			}
			if err := listCtx.Err(); err != nil {
				return err
			}

			manifestLists[i] = manifestFiles

			return nil
		})
	}
	if err := listGroup.Wait(); err != nil {
		return referencedFilesResult{}, err
	}

	uniqueManifests := make(map[string]iceberg.ManifestFile)
	for i, snapshot := range snapshots {
		if snapshot.ManifestList != "" {
			res.referenced[snapshot.ManifestList] = false
		}

		for _, manifest := range manifestLists[i] {
			path := manifest.FilePath()
			res.referenced[path] = false
			res.manifestPaths[path] = struct{}{}
			if _, known := knownManifestPaths[path]; known {
				continue
			}
			if _, ok := uniqueManifests[path]; !ok {
				uniqueManifests[path] = manifest
			}
		}
	}

	if len(uniqueManifests) == 0 {
		return res, nil
	}

	// Pass 2: Read entries from each unique manifest in parallel.
	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(min(maxConcurrency, len(uniqueManifests)), 1))
	for _, m := range uniqueManifests {
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}

			batch := referencePathBatch{referenced: res.referenced, mu: &mu}
			// discardDeleted=true: skip DELETED-status entries when
			// computing the reachable file set. A DELETED entry is
			// not live in this snapshot and should not pin the file
			// against orphan cleanup once the snapshot that
			// originally held it live has been expired.
			// This matches iceberg-java and pyiceberg behavior.
			for entry, err := range m.Entries(gctx, fs, discardDeleted) {
				if err != nil {
					return fmt.Errorf("manifest %s: %w", m.FilePath(), err)
				}
				if gctx.Err() != nil {
					return gctx.Err()
				}
				// All files tracked within a manifest (data files, equality deletes, position deletes)
				// are considered "data files" for the purposes of gc.enabled.
				batch.add(entry.DataFile().FilePath())
				if ref := iceberginternal.BorrowedDataFileReferencedDataFile(entry.DataFile()); ref != nil && *ref != "" {
					// This is a deletion vector entry referencing a data file.
					// Its FilePath() is the deletion vector (.dv) file itself (added above).
					// We must also mark the referenced data file as referenced.
					batch.add(*ref)
				}
			}
			if err := gctx.Err(); err != nil {
				return err
			}

			batch.flush()

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return referencedFilesResult{}, fmt.Errorf("failed to read manifest entries: %w", err)
	}

	return res, nil
}

// Bound the temporary path buffer for each concurrently read manifest.
const referencePathBatchSize = 512

type referencePathBatch struct {
	paths      []string
	referenced map[string]bool
	mu         *sync.Mutex
}

func (b *referencePathBatch) add(path string) {
	b.paths = append(b.paths, path)
	if len(b.paths) == referencePathBatchSize {
		b.flush()
	}
}

func (b *referencePathBatch) flush() {
	if len(b.paths) == 0 {
		return
	}
	b.mu.Lock()
	for _, path := range b.paths {
		b.referenced[path] = true
	}
	b.mu.Unlock()
	clear(b.paths)
	b.paths = b.paths[:0]
}

func walkDirectory(ctx context.Context, fsys io.IO, root string, fn func(path string, info stdfs.FileInfo) error) error {
	if listable, ok := fsys.(io.ListableIO); ok {
		return listable.WalkDir(ctx, root, func(path string, d stdfs.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if d.IsDir() {
				return nil
			}

			info, err := d.Info()
			if err != nil {
				return err
			}

			return fn(path, info)
		})
	}

	return fmt.Errorf("filesystem %T does not implement io.ListableIO", fsys)
}

func isFileOrphan(
	file string,
	referencedFiles map[string]bool,
	referencedIndex referencedFileIndex,
	cfg *orphanCleanupConfig,
) (bool, error) {
	// Any presence in referencedFiles means referenced. Its bool value
	// distinguishes data and metadata, not membership.
	if _, ok := referencedFiles[file]; ok {
		return false, nil
	}

	normalizedFiles := normalizedFilePathAliases(file, cfg)
	normalizedFile := normalizedFiles[0]
	if _, ok := referencedFiles[normalizedFile]; ok {
		return false, nil
	}

	for _, candidate := range normalizedFiles {
		if _, exists := referencedIndex.normalized[candidate]; exists {
			return false, nil
		}
	}

	references := referencedIndex.byPath[filePathKey(normalizedFile)]
	if len(references) == 0 {
		return true, nil
	}

	for _, referencedPath := range references {
		decision, err := checkPrefixMismatch(referencedPath, file, cfg)
		if err != nil {
			return false, err
		}
		if decision == prefixMatch {
			// Matching prefixes with different normalized URLs are distinct
			// object keys, for example key%2Fpart and key/part.
			continue
		}
		if decision == prefixMismatchKeep {
			return false, nil
		}
	}

	return true, nil
}

func newReferencedFileIndex(referencedFiles map[string]bool, cfg *orphanCleanupConfig) referencedFileIndex {
	index := referencedFileIndex{
		normalized: make(map[string]struct{}, len(referencedFiles)*2),
		byPath:     make(map[string][]string, len(referencedFiles)),
	}
	for referencedPath := range referencedFiles {
		normalizedPaths := normalizedFilePathAliases(referencedPath, cfg)
		for _, normalizedPath := range normalizedPaths {
			index.normalized[normalizedPath] = struct{}{}
		}
		index.normalized[referencedPath] = struct{}{}
		pathKey := filePathKey(normalizedPaths[0])
		index.byPath[pathKey] = append(index.byPath[pathKey], referencedPath)
	}
	for pathKey := range index.byPath {
		slices.Sort(index.byPath[pathKey])
	}

	return index
}

func deleteFiles(ctx context.Context, fs io.IO, orphanFiles []string, cfg *orphanCleanupConfig) ([]string, error) {
	if len(orphanFiles) == 0 {
		return nil, nil
	}

	// Use bulk delete when available and no custom deleteFunc is set.
	if cfg.deleteFunc == nil {
		if bulk, ok := fs.(io.BulkRemovableIO); ok {
			return bulk.DeleteFiles(ctx, orphanFiles)
		}
	}

	if cfg.maxConcurrency <= 1 {
		return deleteFilesSequential(ctx, fs, orphanFiles, cfg)
	}

	deleteFunc := fs.Remove
	if cfg.deleteFunc != nil {
		deleteFunc = cfg.deleteFunc
	}

	return deleteFilesParallel(
		ctx,
		orphanFiles,
		cfg.maxConcurrency,
		deleteFunc,
		func(file string, err error) error {
			return fmt.Errorf("failed to delete orphan file %s: %w", file, err)
		},
	)
}

func deleteFilesSequential(ctx context.Context, fs io.IO, orphanFiles []string, cfg *orphanCleanupConfig) ([]string, error) {
	var deletedFiles []string

	deleteFunc := fs.Remove
	if cfg.deleteFunc != nil {
		deleteFunc = cfg.deleteFunc
	}

	var (
		result          error
		cancellationErr error
	)
	for _, file := range orphanFiles {
		if err := ctx.Err(); err != nil {
			cancellationErr = err

			break
		}
		if err := deleteFunc(ctx, file); err != nil {
			result = errors.Join(result, fmt.Errorf("failed to delete orphan file %s: %w", file, err))

			continue
		}
		deletedFiles = append(deletedFiles, file)
	}

	return deletedFiles, errors.Join(result, cancellationErr)
}

// If wrapError returns nil for a failed deletion, the original error is retained.
func deleteFilesParallel(
	ctx context.Context,
	files []string,
	maxConcurrency int,
	deleteFunc func(context.Context, string) error,
	wrapError func(string, error) error,
) ([]string, error) {
	workers := min(max(maxConcurrency, 1), len(files))
	jobs := make(chan int)
	deleted := make([]bool, len(files))
	deleteErrors := make([]error, len(files))

	var cancellationErr error
	var cancellationOnce sync.Once
	recordCancellation := func(err error) {
		cancellationOnce.Do(func() {
			cancellationErr = err
		})
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					recordCancellation(ctx.Err())

					return
				case index, ok := <-jobs:
					if !ok {
						return
					}
					// Both cases can be ready after cancellation, so check the context
					// again before starting the deletion.
					if err := ctx.Err(); err != nil {
						recordCancellation(err)

						return
					}

					if err := deleteFunc(ctx, files[index]); err != nil {
						wrappedErr := wrapError(files[index], err)
						if wrappedErr == nil {
							// Keep failed deletions observable if the wrapper suppresses the error.
							wrappedErr = err
						}
						deleteErrors[index] = wrappedErr
					} else {
						deleted[index] = true
					}
				}
			}
		}()
	}

send:
	for index := range files {
		select {
		case jobs <- index:
		case <-ctx.Done():
			recordCancellation(ctx.Err())

			break send
		}
	}
	close(jobs)
	wg.Wait()

	deletedFiles := make([]string, 0, len(files))
	var allErrors []error
	for index, file := range files {
		if deleted[index] {
			deletedFiles = append(deletedFiles, file)
		}
		if deleteErrors[index] != nil {
			allErrors = append(allErrors, deleteErrors[index])
		}
	}
	if cancellationErr != nil {
		allErrors = append(allErrors, cancellationErr)
	}

	return deletedFiles, errors.Join(allErrors...)
}

// normalizeFilePath normalizes file paths for comparison by handling different
// path representations that might refer to the same file, with support for
// scheme/authority equivalence as specified in the configuration.
//
// This implementation is based on Apache Iceberg's Java DeleteOrphanFiles action:
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L1
//
// The normalization logic specifically follows the ToFileURI.toFileURI() method (lines 542-548):
// - Line 545: scheme = equalSchemes.getOrDefault(uri.getScheme(), uri.getScheme())
// - Line 546: authority = equalAuthorities.getOrDefault(uri.getAuthority(), uri.getAuthority())
//
// See also: https://iceberg.apache.org/docs/latest/maintenance/#remove-orphan-files
//
// Path normalization is essential for orphan cleanup because:
//  1. Files may be referenced using different but equivalent URI schemes (e.g., s3:// vs s3a:// vs s3n://)
//  2. Different authorities/endpoints may refer to the same storage (e.g., region-specific S3 endpoints)
//  3. Path separators and casing may vary across different systems and configurations
//  4. Without normalization, semantically identical paths would be treated as different,
//     leading to false positives in orphan detection
//
// normalizeFilePath normalizes a file path for comparison, handling schemes, authorities, and separators.
// It also aligns file:// URIs and bare local file system paths so they normalize to the same format.
func normalizeFilePath(path string) string {
	return normalizeFilePathWithConfig(path, nil)
}

func normalizeFilePathWithConfig(path string, cfg *orphanCleanupConfig) string {
	normalizedSeparators := strings.ReplaceAll(path, "\\", "/")
	// Native Windows volumes take precedence over URI parsing, matching LocalFS.
	// A path such as C://warehouse is drive-shaped even though it contains ://.
	if fileuri.HasWindowsDrivePrefix(normalizedSeparators) {
		return normalizeNonURLPath(path)
	}

	if strings.HasPrefix(strings.ToLower(path), "file:") {
		if fileURI, err := fileuri.Parse(path); err == nil {
			host := strings.ToLower(fileURI.Host())
			if host == "" || host == "localhost" {
				return normalizeNonURLPath(fileURI.LocalPathForOS())
			}
			if fileuri.IsWindowsDriveHost(fileURI.Host()) {
				return normalizeNonURLPath(fileURI.LocalPath(true))
			}
			// Remote authority – keep it as //host/path
			return normalizeNonURLPath("//" + fileURI.Host() + fileURI.LocalPath(false))
		}
	}

	// Handle URL-based paths (s3://, gs://, etc.)
	if strings.Contains(path, "://") {
		return normalizeURLPath(path, cfg)
	}

	return normalizeNonURLPath(path)
}

func normalizedFilePathAliases(path string, cfg *orphanCleanupConfig) []string {
	normalized := normalizeFilePathWithConfig(path, cfg)
	aliases := []string{normalized}
	appendAlias := func(alias string) {
		if !slices.Contains(aliases, alias) {
			aliases = append(aliases, alias)
		}
	}

	appendWindowsAliases := func(windowsPath string, collapseUNC bool) {
		appendAlias(windowsPath)
		appendAlias(strings.ToLower(windowsPath))
		if collapseUNC {
			collapsed := pathpkg.Clean(windowsPath)
			appendAlias(collapsed)
			appendAlias(strings.ToLower(collapsed))
		}
	}

	// Local file URIs use the same host interpretation as LocalFS. A portable
	// Windows interpretation is retained only as a conservative comparison
	// alias when it differs from the native path.
	if strings.HasPrefix(strings.ToLower(path), "file:") {
		if fileURI, err := fileuri.Parse(path); err == nil {
			host := strings.ToLower(fileURI.Host())
			if host == "" || host == "localhost" {
				localPath := fileURI.LocalPathForOS()
				if runtime.GOOS != "windows" && isForwardSlashUNCPath(localPath) {
					aliases = []string{pathpkg.Clean(localPath)}
					appendWindowsAliases(normalizeNonURLPath(localPath), true)
				}
				appendWindowsAliases(normalizeNonURLPath(fileURI.LocalPath(true)), false)

				return aliases
			}
		}
	}

	// A path originally written as //server/share is ambiguous on non-Windows:
	// derive its POSIX and UNC identities independently before either cleaner
	// can discard dot segments or separator evidence. filepath.WalkDir may also
	// collapse the UNC identity's leading // for child paths.
	if runtime.GOOS != "windows" && isForwardSlashUNCPath(path) {
		posixPath := pathpkg.Clean(path)
		aliases = []string{posixPath}
		appendWindowsAliases(normalizeNonURLPath(path), true)

		return aliases
	}

	if isWindowsLocalPath(normalized) {
		appendWindowsAliases(normalized, false)
	}

	return aliases
}

func isForwardSlashUNCPath(path string) bool {
	if strings.Contains(path, `\`) {
		return false
	}

	volume, _, rooted := splitPortableVolume(path)

	return rooted && strings.HasPrefix(volume, "//")
}

func versionHintLocation(tableLocation string) (string, error) {
	if strings.HasPrefix(strings.ToLower(tableLocation), "file:") {
		fileURI, err := fileuri.Parse(tableLocation)
		if err != nil {
			return "", err
		}

		return fileURI.JoinPath("metadata", "version-hint.text"), nil
	}

	if strings.Contains(tableLocation, "://") {
		if _, ok := splitURLPath(tableLocation); !ok {
			return "", fmt.Errorf("invalid table location: %s", tableLocation)
		}

		// Remote object keys are opaque. Append the suffix without URL or path
		// joining, which would escape characters or clean duplicate slashes and
		// dot segments that may be meaningful parts of the key.
		separator := "/"
		if strings.HasSuffix(tableLocation, separator) {
			separator = ""
		}

		return tableLocation + separator + "metadata/version-hint.text", nil
	}

	return filepath.Join(tableLocation, "metadata", "version-hint.text"), nil
}

// normalizeURLPath normalizes URL-based file paths with scheme/authority equivalence.
//
// This function handles the complexities of cloud storage URIs where the same file
// can be referenced using different but semantically equivalent schemes and authorities.
//
// Examples of equivalent schemes (configured via equalSchemes):
//   - s3://bucket/path, s3a://bucket/path, s3n://bucket/path (all refer to S3)
//   - abfs://container@account.dfs.core.windows.net/path, abfss://container@account.dfs.core.windows.net/path (Azure)
//
// Examples of equivalent authorities (configured via equalAuthorities):
//   - s3://mybucket.s3.us-west-2.amazonaws.com/path vs s3://s3.us-west-2.amazonaws.com/mybucket/path
//   - Different regional endpoints that serve the same data
//
// Based on Apache Iceberg Java's DeleteOrphanFilesSparkAction.toFileURI() normalization (lines 542-548).
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L1
func normalizeURLPath(path string, cfg *orphanCleanupConfig) string {
	parts, ok := splitURLPath(path)
	if !ok {
		return normalizeNonURLPath(path)
	}

	var equalSchemes map[string]string
	var equalAuthorities map[string]string
	if cfg != nil {
		equalSchemes = cfg.equalSchemes
		equalAuthorities = cfg.equalAuthorities
	}

	normalizedScheme := applySchemeEquivalence(parts.scheme, equalSchemes)
	normalizedAuthority := applyAuthorityEquivalence(parts.rawAuthority, equalAuthorities)

	// Object-store paths are opaque keys. Keep their spelling exactly as
	// supplied: escaped separators, duplicate slashes, dot segments, queries,
	// and fragments can all be meaningful parts of a key. Only the explicitly
	// configured scheme and authority equivalences are normalized here.
	//
	// This intentionally differs from iceberg-java's Hadoop Path-based
	// normalization, which resolves dot segments. The Go object-store FileIO
	// preserves raw keys, so resolving them here would conflate distinct files.
	return normalizedScheme + "://" + normalizedAuthority + parts.rawSuffix
}

type urlPathParts struct {
	scheme       string
	rawAuthority string
	rawSuffix    string
}

// splitURLPath parses only a URL's scheme and authority. The remaining suffix
// is returned unchanged because object-store FileIO implementations treat it as
// an opaque object key, including invalid URL escapes such as %zz.
func splitURLPath(path string) (urlPathParts, bool) {
	schemeEnd := strings.Index(path, "://")
	if schemeEnd <= 0 {
		return urlPathParts{}, false
	}

	remainder := path[schemeEnd+3:]
	authorityEnd := strings.IndexAny(remainder, "/?#")
	if authorityEnd < 0 {
		authorityEnd = len(remainder)
	}
	rawAuthority := remainder[:authorityEnd]

	parsedPrefix, err := url.Parse(path[:schemeEnd+3+authorityEnd])
	if err != nil || parsedPrefix.Scheme == "" || !strings.EqualFold(parsedPrefix.Scheme, path[:schemeEnd]) {
		return urlPathParts{}, false
	}

	return urlPathParts{
		scheme:       parsedPrefix.Scheme,
		rawAuthority: rawAuthority,
		rawSuffix:    remainder[authorityEnd:],
	}, true
}

// normalizeNonURLPath provides basic path normalization for non-URL paths.
//
// Handles file system paths by:
// 1. Converting Windows-style backslashes to forward slashes for consistency
// 2. Applying slash-based path cleaning to resolve "..", ".", and redundant separators
//
// This ensures that paths like "dir/./file", "dir//file", and "dir\file" (on Windows)
// all normalize to "dir/file" for consistent comparison.
func normalizeNonURLPath(path string) string {
	normalized := strings.ReplaceAll(path, "\\", "/")
	volume, remainder, rooted := splitPortableVolume(normalized)
	if volume == "" {
		return normalizeWindowsLocalPathCase(pathpkg.Clean(normalized))
	}
	if remainder == "" {
		if rooted && isWindowsDriveVolume(volume) {
			return normalizeWindowsLocalPathCase(volume + "/")
		}

		return normalizeWindowsLocalPathCase(volume)
	}

	if rooted {
		cleaned := pathpkg.Clean("/" + remainder)
		cleaned = strings.TrimPrefix(cleaned, "/")
		if cleaned == "" {
			if isWindowsDriveVolume(volume) {
				return normalizeWindowsLocalPathCase(volume + "/")
			}

			return normalizeWindowsLocalPathCase(volume)
		}

		return normalizeWindowsLocalPathCase(volume + "/" + cleaned)
	}

	return normalizeWindowsLocalPathCase(volume + pathpkg.Clean(remainder))
}

func normalizeWindowsLocalPathCase(path string) string {
	if !isWindowsLocalPath(path) {
		return path
	}

	// A slash-normalized UNC path can also name a case-sensitive POSIX path.
	// Keep its exact spelling on non-Windows hosts; comparison aliases provide
	// conservative Windows case folding without losing the POSIX identity.
	volume, _, rooted := splitPortableVolume(path)
	if runtime.GOOS != "windows" && rooted && strings.HasPrefix(volume, "//") {
		return path
	}

	return strings.ToLower(path)
}

func isWindowsLocalPath(path string) bool {
	if len(path) >= 2 && isDriveLetter(path[0]) && path[1] == ':' {
		return true
	}

	volume, _, rooted := splitPortableVolume(path)

	return rooted && strings.HasPrefix(volume, "//")
}

func splitPortableVolume(path string) (volume, remainder string, rooted bool) {
	if len(path) >= 2 && isDriveLetter(path[0]) && path[1] == ':' {
		if len(path) >= 3 && path[2] == '/' {
			return path[:2], path[3:], true
		}

		return path[:2], path[2:], false
	}

	if !strings.HasPrefix(path, "//") {
		return "", path, false
	}

	unc := strings.TrimPrefix(path, "//")
	serverEnd := strings.IndexByte(unc, '/')
	if serverEnd <= 0 || serverEnd+1 >= len(unc) {
		return "", path, false
	}

	shareStart := serverEnd + 1
	shareEnd := strings.IndexByte(unc[shareStart:], '/')
	if shareEnd < 0 {
		return "//" + unc, "", true
	}
	if shareEnd == 0 {
		return "", path, false
	}

	shareEnd += shareStart

	return "//" + unc[:shareEnd], unc[shareEnd+1:], true
}

func isDriveLetter(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isWindowsDriveVolume(volume string) bool {
	return len(volume) == 2 && isDriveLetter(volume[0]) && volume[1] == ':'
}

// filePathKey returns the path component used to compare listed files with
// references before applying scheme and authority mismatch policy.
func filePathKey(file string) string {
	// Local file URIs use decoded path semantics. Handle them separately so
	// remote object-store suffixes can retain their raw spelling below.
	if strings.HasPrefix(strings.ToLower(file), "file:") {
		if _, err := fileuri.Parse(file); err == nil {
			return normalizeFilePath(file)
		}
	}

	if strings.Contains(file, "://") {
		if parts, ok := splitURLPath(file); ok {
			// Prefix-mismatch policy applies only when the object key itself is
			// identical. Keep the raw suffix so escaped separators, duplicate
			// slashes, and dot segments remain distinct object keys.
			return parts.rawSuffix
		}
	}

	return normalizeNonURLPath(file)
}

// applySchemeEquivalence maps schemes to their equivalent canonical form.
//
// Common equivalences include:
//   - S3: s3://, s3a://, s3n:// → s3://
//   - Azure: abfs://, abfss:// → abfs://
//   - HDFS: hdfs://, hdfs+webhdfs:// → hdfs://
//
// Based on Apache Iceberg Java's flattenMap() (lines 392-403) and EQUAL_SCHEMES_DEFAULT (line 102).
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L1
func applySchemeEquivalence(scheme string, equalSchemes map[string]string) string {
	if canonical, exists := equalSchemes[scheme]; exists {
		return canonical
	}

	return scheme
}

// applyAuthorityEquivalence maps authorities to their equivalent canonical form.
//
// Different cloud storage endpoints and authorities may serve the same logical storage,
// but appear different in URIs. This function normalizes these equivalent authorities
// to enable proper file matching during orphan cleanup.
//
// Common authority equivalences include:
//   - Regional S3 endpoints: s3.us-west-2.amazonaws.com, s3-us-west-2.amazonaws.com
//   - S3 path vs virtual-hosted style: bucket.s3.amazonaws.com vs s3.amazonaws.com/bucket
//   - Azure storage endpoints: account.dfs.core.windows.net, account.blob.core.windows.net
//   - Custom endpoints: minio.company.com, s3.company.local
//
// Based on Apache Iceberg Java's equalAuthorities logic (lines 546, 161-165, 392-403).
// https://github.com/apache/iceberg/blob/07c088fce9c54369864dcb6da16006e78206048b/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java#L1
func applyAuthorityEquivalence(authority string, equalAuthorities map[string]string) string {
	if canonical, exists := equalAuthorities[authority]; exists {
		return canonical
	}

	// ADLS authorities use container@host. Preserve the container while still
	// allowing endpoint-only equivalence mappings to normalize the host.
	if userInfoEnd := strings.LastIndexByte(authority, '@'); userInfoEnd >= 0 {
		host := authority[userInfoEnd+1:]
		normalizedHost := applyAuthorityEquivalence(host, equalAuthorities)
		if normalizedHost != host {
			return authority[:userInfoEnd+1] + normalizedHost
		}
	}

	return authority
}

type prefixMismatchDecision int

const (
	prefixMatch prefixMismatchDecision = iota
	prefixMismatchKeep
	prefixMismatchDeleteCandidate
)

// checkPrefixMismatch decides how to handle prefix mismatches between referenced files and filesystem files.
func checkPrefixMismatch(referencedPath, filesystemPath string, cfg *orphanCleanupConfig) (prefixMismatchDecision, error) {
	refScheme, refAuth, refOK := pathPrefix(referencedPath)
	fsScheme, fsAuth, fsOK := pathPrefix(filesystemPath)
	if !refOK || !fsOK {
		return prefixMismatchKeep, nil
	}

	refScheme = applySchemeEquivalence(refScheme, cfg.equalSchemes)
	fsScheme = applySchemeEquivalence(fsScheme, cfg.equalSchemes)
	refAuth = applyAuthorityEquivalence(refAuth, cfg.equalAuthorities)
	fsAuth = applyAuthorityEquivalence(fsAuth, cfg.equalAuthorities)

	// Check for mismatches
	schemeMismatch := refScheme != fsScheme
	authMismatch := refAuth != fsAuth

	if !schemeMismatch && !authMismatch {
		return prefixMatch, nil
	}

	switch cfg.prefixMismatchMode {
	case PrefixMismatchError:
		return prefixMismatchKeep, fmt.Errorf("prefix mismatch detected: referenced=%s (scheme=%s, auth=%s) vs filesystem=%s (scheme=%s, auth=%s)",
			referencedPath, refScheme, refAuth, filesystemPath, fsScheme, fsAuth)
	case PrefixMismatchIgnore:
		return prefixMismatchKeep, nil
	case PrefixMismatchDelete:
		return prefixMismatchDeleteCandidate, nil
	default:
		return prefixMismatchKeep, fmt.Errorf("unknown prefix mismatch mode: %d", cfg.prefixMismatchMode)
	}
}

func pathPrefix(path string) (scheme, authority string, ok bool) {
	if strings.Contains(path, "://") {
		parts, ok := splitURLPath(path)
		if !ok {
			return "", "", false
		}

		return parts.scheme, parts.rawAuthority, true
	}

	parsed, err := url.Parse(path)
	if err != nil {
		return "", "", false
	}

	return parsed.Scheme, parsed.Host, true
}

// PurgeFiles physically deletes all files under the table's warehouse location
// and any referenced files written outside the location root (e.g., via write.data.path
// or write.metadata.path properties).
//
// It operates on a best-effort basis. Errors from individual file deletions are
// collected and returned together as a joined error. If files cannot be deleted
// (e.g. due to permission errors or missing paths), the errors are logged but
// the overall catalog drop operation should typically proceed so the catalog
// does not get out of sync with storage. Non-bulk deletion invokes Remove
// concurrently and is bounded to defaultPurgeMaxConcurrency operations because
// it is typically I/O-bound.
//
// Unlike orphan cleanup, purge is allowed with REST refs-only snapshot history:
// the catalog entry may already be gone, so a full reload is impossible. A
// location walk removes files under the table root when GC is enabled; paths
// outside that root omitted by refs-only metadata may remain for later cleanup.
func PurgeFiles(ctx context.Context, tbl *table.Table) error {
	gcEnabled := table.IsGCEnabled(tbl.Properties())

	fs, err := tbl.FS(ctx)
	if err != nil {
		return fmt.Errorf("failed to load filesystem for table purge: %w", err)
	}

	var errs []error
	fileSet := make(map[string]string)
	location := tbl.Metadata().Location()

	// 1. Walk the table location directory tree to capture all local files
	// Only walk the directory if gc.enabled=true to prevent accidental deletion
	// of unreferenced branched data files.
	if gcEnabled {
		if listable, ok := fs.(io.ListableIO); ok {
			walkErr := listable.WalkDir(ctx, location, func(path string, d stdfs.DirEntry, err error) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err != nil {
					if os.IsNotExist(err) || errors.Is(err, stdfs.ErrNotExist) {
						return nil
					}

					return err
				}
				if !d.IsDir() {
					fileSet[normalizedFilePathAliases(path, nil)[0]] = path
				}

				return nil
			})
			if err := ctx.Err(); err != nil {
				return err
			}
			if walkErr != nil && !os.IsNotExist(walkErr) && !errors.Is(walkErr, stdfs.ErrNotExist) {
				errs = append(errs, fmt.Errorf("failed walking directory %s: %w", location, walkErr))
			}
		}
	}

	// 2. Union in manifest-referenced and metadata files (which might be outside the table location)
	referencedFiles, refErr := getReferencedFiles(ctx, tbl, fs, runtime.GOMAXPROCS(0), false)
	if refErr != nil {
		return fmt.Errorf("failed to get referenced files: %w", refErr)
	}

	for path, isData := range referencedFiles {
		if !gcEnabled && isData {
			slog.WarnContext(ctx, "purge: skipping data file, gc.enabled=false", "path", path)

			continue
		}

		norm := normalizedFilePathAliases(path, nil)[0]
		if _, ok := fileSet[norm]; !ok {
			fileSet[norm] = path
		}
	}

	// Convert to slice and sort for deterministic behavior
	files := make([]string, 0, len(fileSet))
	for _, orig := range fileSet {
		files = append(files, orig)
	}
	slices.Sort(files)

	if len(files) > 0 {
		if bulk, ok := fs.(io.BulkRemovableIO); ok {
			_, bulkErr := bulk.DeleteFiles(ctx, files)
			if bulkErr != nil {
				errs = append(errs, fmt.Errorf("bulk deletion failed: %w", bulkErr))
			}
		} else {
			_, removeErr := deleteFilesParallel(
				ctx,
				files,
				defaultPurgeMaxConcurrency,
				func(ctx context.Context, file string) error {
					if err := fs.Remove(ctx, file); err != nil && !os.IsNotExist(err) {
						return err
					}

					return nil
				},
				func(file string, err error) error {
					return fmt.Errorf("failed to remove %s: %w", file, err)
				},
			)
			if removeErr != nil {
				errs = append(errs, removeErr)
			}
		}
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	return nil
}
