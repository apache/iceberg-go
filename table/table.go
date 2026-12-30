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

package table

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"maps"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/metrics"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"golang.org/x/sync/errgroup"
)

// ErrCommitFailed means a concurrent change caused the failure. A new
// transaction built from a reloaded table may succeed. Catalogs return it
// when a commit loses to a concurrent modification (e.g. HTTP 409 Conflict
// from the REST catalog, or a commit requirement that no longer holds), and
// catalog implementations should wrap it so callers can detect conflicts
// with errors.Is(err, table.ErrCommitFailed). Calling Transaction.Commit
// again retries the conflict unless the error also matches
// ErrTransactionUnusable.
//
// After refresh, these failures match ErrCommitFailed: a stale requirement,
// a validator conflict, a deleted commit branch, or a replanned expiry that
// changes whether a non-main commit branch is removed.
//
// These failures do not: a commit branch that became a tag, a replaced table,
// a diverged base snapshot, files to rewrite that a concurrent commit removed,
// disabled GC for snapshot expiry, or a staged update that cannot apply after
// refresh without a conflict reported by the metadata builder.
// An ErrCommitFailed retry loop stops on these failures. ErrDataFilesMissing,
// returned on any attempt when a delete references data files that are
// missing, does not match either.
var ErrCommitFailed = errors.New("commit failed, refresh and try again")

// ErrCommitRejected means the catalog rejected a commit without writing
// anything. It is the Go equivalent of Java's CleanableFailure.
// Unlike Java, the REST catalog treats every 400 commit response as a
// rejection, including one with error type IllegalArgumentException, since the
// server rejected the request either way.
//
// Transaction.Commit does not retry it. A later Commit refreshes and tries
// again, returning ErrTransactionUnusable if a staged update cannot apply
// to the refreshed table.
// Staged files are retained. Files created during retries are deleted unless
// the transaction can reuse them. Errors that also match ErrCommitFailed
// are treated as conflicts.
var ErrCommitRejected = errors.New("commit rejected")

// ErrTransactionUnusable means this transaction can't be committed again,
// because after a refresh the commit fails a check that every later attempt
// would fail too. An error can match both ErrTransactionUnusable and
// ErrCommitFailed, in which case a new transaction built from a reloaded
// table may still succeed. The checks are a requirement the retry loop does
// not rebase (a pinned ref, the schema, partition spec or sort order, or a
// non-replayable commit whose branch has moved), a validator conflict with a
// concurrent commit, a diverged base snapshot, files to rewrite that a
// concurrent commit removed, a commit branch that became a tag or was
// deleted, a replaced table, or a staged update that cannot apply after
// refresh. With snapshot expiry, they also include disabled GC and replanning
// that changes whether a commit branch other than main is removed. Only the
// commit branch's head assertion is rebased. A staged update that cannot
// apply keeps the builder's error as its cause. Transaction.Commit also
// returns it, on any attempt, when a delete references data files that are
// missing (ErrDataFilesMissing), or when a RowDelta, AddDataFiles or
// AddDataFilesByPath retry detects a duplicate live data file path
// (ErrDuplicateDataFiles).
var ErrTransactionUnusable = errors.New("transaction cannot be committed again")

// ErrWriteIORequired is returned by write paths when the table's file system
// does not implement io.WriteFileIO. Commit retries also fail fast on this
// condition because manifest-list rebuilds need write access; skipping that
// rebuild can reintroduce stale-parent data loss. Callers should use
// errors.Is(err, ErrWriteIORequired) to detect the precise condition, or
// errors.Is(err, iceberg.ErrNotImplemented) for compatibility with older
// WriteRecords behavior.
var ErrWriteIORequired = fmt.Errorf("%w: file system does not implement WriteFileIO", iceberg.ErrNotImplemented)

const allManifestsMaxWorkers = 16

func allManifestsWorkerCount(snapshotCount int) int {
	return max(1, min(snapshotCount, allManifestsMaxWorkers))
}

// requireWriteFileIO should run immediately after resolving the table FS and
// before mutating transaction state such as automatic name mapping.
func requireWriteFileIO(fs icebergio.IO) (icebergio.WriteFileIO, error) {
	wfs, ok := fs.(icebergio.WriteFileIO)
	if !ok {
		return nil, ErrWriteIORequired
	}

	return wfs, nil
}

// ErrSnapshotNotFound is returned (wrapped) by metadata lookups when a
// snapshot ID does not exist in the table's snapshot list. Tests pin meaning
// via errors.Is(err, ErrSnapshotNotFound).
var ErrSnapshotNotFound = errors.New("snapshot not found")

type FSysF func(ctx context.Context) (icebergio.IO, error)

type Identifier = []string

type CatalogIO interface {
	LoadTable(context.Context, Identifier) (*Table, error)
	CommitTable(context.Context, Identifier, []Requirement, []Update) (Metadata, string, error)
}

// FullSnapshotHistoryLoader is an optional catalog capability for operations
// that need the complete snapshot history of a table.
type FullSnapshotHistoryLoader interface {
	LoadTableWithFullSnapshotHistory(context.Context, Identifier) (*Table, error)
}

type Table struct {
	identifier           Identifier
	metadata             Metadata
	metadataLocation     string
	cat                  CatalogIO
	fsF                  FSysF
	manifestCache        *snapshotManifestCache
	manifestContentCache *manifestContentCache
	planner              ScanPlanner
	// scanPlanningIOProps are the table-scoped FileIO properties supplied by a
	// catalog load response. They are separate from metadata properties because
	// REST catalogs can return FileIO configuration in the response's config
	// block.
	scanPlanningIOProps iceberg.Properties
	// scanPlanningDirective is the raw `scan-planning-mode` value from the
	// catalog load response's config block; hasScanPlanningDirective records
	// whether the key was present.
	scanPlanningDirective        string
	hasScanPlanningDirective     bool
	savedConfig                  iceberg.Properties
	storageRoutingFingerprint    [32]byte
	hasStorageRoutingFingerprint bool
	fsWithRoutingFP              func(context.Context) (icebergio.IO, [32]byte, error)
	snapshotHistoryRefsOnly      bool
	reporter                     metrics.Reporter
	// reporterSet records whether a caller injected a reporter via
	// WithMetricsReporter. It distinguishes an explicit reporter (including an
	// explicit NopReporter opt-out) from the construction-time default, so
	// Refresh knows whether it may overwrite reporter with the catalog default.
	reporterSet bool
	// labels is transient catalog enrichment from the load response; nil when
	// the catalog returned none. It is excluded from Equals.
	labels *iceberg.Labels
	// snapshotHistoryFull records a load known to include every snapshot, so
	// Refresh keeps it complete. Both history flags are false when unknown.
	snapshotHistoryFull bool
}

// loadFullSnapshotHistory loads the transaction's existing metadata revision.
// Loading a newer revision could change the parent of already staged work.
func (base *Table) loadFullSnapshotHistory(ctx context.Context, incomplete, revisionChanged error) (*Table, error) {
	loader, ok := base.cat.(FullSnapshotHistoryLoader)
	if !ok {
		return nil, fmt.Errorf("%w: %w", ErrInvalidOperation, incomplete)
	}
	full, err := loader.LoadTableWithFullSnapshotHistory(ctx, slices.Clone(base.identifier))
	if err != nil {
		return nil, fmt.Errorf("%w: load full snapshot history: %w", ErrInvalidOperation, err)
	}
	if full.snapshotHistoryRefsOnly {
		return nil, fmt.Errorf("%w: %w", ErrInvalidOperation, incomplete)
	}
	if err := validateTableUUID(base.identifier, base.metadata.TableUUID(), full.metadata.TableUUID()); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidOperation, err)
	}
	if base.metadataLocation == "" || full.metadataLocation == "" {
		return nil, fmt.Errorf("%w: missing metadata location for full snapshot history", ErrInvalidOperation)
	}
	if base.metadataLocation != full.metadataLocation {
		return nil, fmt.Errorf("%w: could not load full snapshot history for the transaction's metadata revision; reload the table and start a new transaction",
			revisionChanged)
	}
	loaded := base.withMetadata(full.metadata, base.metadataLocation)
	loaded.snapshotHistoryRefsOnly = false

	return loaded, nil
}

func (t Table) Equals(other Table) bool {
	return slices.Equal(t.identifier, other.identifier) &&
		t.metadataLocation == other.metadataLocation &&
		t.metadata.Equals(other.metadata)
}

func (t Table) Identifier() Identifier                       { return slices.Clone(t.identifier) }
func (t Table) Metadata() Metadata                           { return t.metadata }
func (t Table) MetadataLocation() string                     { return t.metadataLocation }
func (t Table) FS(ctx context.Context) (icebergio.IO, error) { return t.fsF(ctx) }
func (t Table) Schema() *iceberg.Schema                      { return t.metadata.CurrentSchema() }
func (t Table) Spec() iceberg.PartitionSpec                  { return t.metadata.PartitionSpec() }
func (t Table) SortOrder() SortOrder                         { return t.metadata.SortOrder() }
func (t Table) Properties() iceberg.Properties               { return t.metadata.Properties() }
func (t Table) SavedConfig() iceberg.Properties              { return maps.Clone(t.savedConfig) }

// StorageRoutingFingerprint returns the opaque SHA-256 storage-routing digest
// associated with the table's initial FileIO configuration when supplied by the
// catalog.
func (t Table) StorageRoutingFingerprint() ([32]byte, bool) {
	return t.storageRoutingFingerprint, t.hasStorageRoutingFingerprint
}

// FSWithStorageRoutingFingerprint acquires the table's FileIO together with the
// opaque SHA-256 storage-routing digest of that exact FileIO instance.
func (t Table) FSWithStorageRoutingFingerprint(ctx context.Context) (icebergio.IO, [32]byte, bool, error) {
	if t.fsWithRoutingFP != nil {
		fs, fp, err := t.fsWithRoutingFP(ctx)
		if err != nil {
			return nil, [32]byte{}, false, err
		}

		return fs, fp, true, nil
	}

	fs, err := t.fsF(ctx)
	if err != nil {
		return nil, [32]byte{}, false, err
	}

	return fs, t.storageRoutingFingerprint, t.hasStorageRoutingFingerprint, nil
}

// Labels returns the catalog-provided labels from the load response, or nil if
// the catalog returned none. Labels are transient enrichment, not table state.
// The returned pointer aliases the table's labels and must be treated as
// read-only; mutating it affects the shared table value.
func (t Table) Labels() *iceberg.Labels { return t.labels }

// MetricsReporter returns the table's metrics reporter, never nil.
func (t Table) MetricsReporter() metrics.Reporter {
	if t.reporter == nil {
		return metrics.NopReporter{}
	}

	return t.reporter
}
func (t Table) NameMapping() iceberg.NameMapping     { return t.metadata.NameMapping() }
func (t Table) Location() string                     { return t.metadata.Location() }
func (t Table) CurrentSnapshot() *Snapshot           { return t.metadata.CurrentSnapshot() }
func (t Table) SnapshotByID(id int64) *Snapshot      { return t.metadata.SnapshotByID(id) }
func (t Table) SnapshotByName(name string) *Snapshot { return t.metadata.SnapshotByName(name) }

// SnapshotHistoryLimitedToRefs reports whether this table was loaded with only
// snapshots directly referenced by branches and tags, so older snapshots may be
// missing from its metadata.
func (t Table) SnapshotHistoryLimitedToRefs() bool { return t.snapshotHistoryRefsOnly }

func (t Table) Schemas() map[int]*iceberg.Schema {
	m := make(map[int]*iceberg.Schema)
	for _, s := range t.metadata.Schemas() {
		m[s.ID] = s
	}

	return m
}

func (t Table) LocationProvider() (LocationProvider, error) {
	return LoadLocationProvider(t.metadata.Location(), t.metadata.Properties())
}

func (t Table) NewTransaction() *Transaction {
	txn, err := t.NewTransactionOnBranch(MainBranch)
	if err != nil {
		return t.newBrokenTransaction(MainBranch, err)
	}

	return txn
}

func (t Table) newBrokenTransaction(branch string, err error) *Transaction {
	return &Transaction{
		tbl:     &t,
		initErr: err,
		branch:  branch,
		reqs:    []Requirement{},
	}
}

// NewTransactionOnBranch creates a transaction that commits to the named
// branch. Initialization failures and attempts to target a tag are returned
// immediately instead of being stored in a broken transaction.
// A missing branch is allowed; its absence is checked at commit time. Unless
// the transaction first sets it, for example with ReplaceBranchFromRef, the
// first write starts it from main's head and is checked against concurrent
// main commits, as on main.
// Use [NewTransaction] to target the default "main" branch.
func (t Table) NewTransactionOnBranch(branch string) (*Transaction, error) {
	for name, ref := range t.metadata.Refs() {
		if name != branch {
			continue
		}
		if ref.Type != BranchRef {
			return nil, fmt.Errorf("%w: ref %q is a %s; tags cannot be transaction targets",
				iceberg.ErrInvalidArgument, branch, ref.Type)
		}

		break
	}

	meta, err := MetadataBuilderFromBase(t.metadata, t.metadataLocation)
	if err != nil {
		return nil, err
	}

	return &Transaction{
		tbl:     &t,
		meta:    meta,
		branch:  branch,
		reqs:    []Requirement{},
		initErr: nil,
	}, nil
}

func (t *Table) Refresh(ctx context.Context) error {
	if t.cat == nil {
		return fmt.Errorf("%w: table is not associated with a catalog", ErrInvalidOperation)
	}

	// Keep a full snapshot history load full; a refs-only reload could omit
	// snapshots that callers such as orphan cleanup rely on.
	load := t.cat.LoadTable
	if loader, ok := t.cat.(FullSnapshotHistoryLoader); ok && t.snapshotHistoryFull {
		load = loader.LoadTableWithFullSnapshotHistory
	}
	fresh, err := load(ctx, slices.Clone(t.identifier))
	if err != nil {
		return err
	}
	if t.metadata != nil && fresh.metadata != nil {
		if err := validateTableUUID(t.identifier, t.metadata.TableUUID(), fresh.metadata.TableUUID()); err != nil {
			return err
		}
	}

	t.metadata = fresh.metadata
	t.fsF = fresh.fsF
	t.metadataLocation = fresh.metadataLocation
	t.manifestCache = newSnapshotManifestCacheForMetadata(fresh.metadata)
	t.manifestContentCache = reuseManifestContentCache(t.manifestContentCache, fresh.manifestContentCache)
	t.planner = fresh.planner
	t.scanPlanningIOProps = maps.Clone(fresh.scanPlanningIOProps)
	t.scanPlanningDirective = fresh.scanPlanningDirective
	t.hasScanPlanningDirective = fresh.hasScanPlanningDirective
	t.labels = fresh.labels
	t.savedConfig = maps.Clone(fresh.savedConfig)
	t.storageRoutingFingerprint = fresh.storageRoutingFingerprint
	t.hasStorageRoutingFingerprint = fresh.hasStorageRoutingFingerprint
	t.fsWithRoutingFP = fresh.fsWithRoutingFP
	t.snapshotHistoryRefsOnly = fresh.snapshotHistoryRefsOnly
	t.snapshotHistoryFull = fresh.snapshotHistoryFull
	// Only inherit the catalog-derived reporter when the caller hasn't set one
	// of their own. Refresh runs inside commit retry loops, so unconditionally
	// copying fresh.reporter would silently revert a WithMetricsReporter-injected
	// reporter to the catalog default mid-operation. reporterSet distinguishes an
	// explicit reporter — including an explicit NopReporter opt-out — from the
	// construction-time default.
	if !t.reporterSet {
		t.reporter = fresh.reporter
	}

	return nil
}

func validateTableUUID(identifier Identifier, expected, actual uuid.UUID) error {
	if expected == (uuid.UUID{}) || actual == (uuid.UUID{}) || expected == actual {
		return nil
	}

	return fmt.Errorf("%w: table %s UUID changed during refresh or commit: expected %s, got %s; load a new table handle",
		ErrInvalidMetadata, strings.Join(identifier, "."), expected, actual)
}

// AppendTable is a shortcut for NewTransaction().AppendTable() and then committing the transaction
func (t Table) AppendTable(ctx context.Context, tbl arrow.Table, batchSize int64, snapshotProps iceberg.Properties) (*Table, error) {
	txn := t.NewTransaction()
	if err := txn.AppendTable(ctx, tbl, batchSize, snapshotProps); err != nil {
		return nil, err
	}

	return txn.Commit(ctx)
}

// Append is a shortcut for NewTransaction().Append() and then committing the transaction
func (t Table) Append(ctx context.Context, rdr array.RecordReader, snapshotProps iceberg.Properties) (*Table, error) {
	txn := t.NewTransaction()
	if err := txn.Append(ctx, rdr, snapshotProps); err != nil {
		return nil, err
	}

	return txn.Commit(ctx)
}

// OverwriteTable is a shortcut for NewTransaction().OverwriteTable() and then committing the transaction.
//
// An optional filter (see WithOverwriteFilter) determines which existing data to delete or rewrite:
//   - If filter is nil or AlwaysTrue, all existing data files are deleted and replaced with new data.
//   - If a filter is provided, it acts as a row-level predicate on existing data:
//   - Files where all rows match the filter (strict match) are completely deleted
//   - Files where some rows match and others don't (partial match) are rewritten to keep only non-matching rows
//   - Files where no rows match the filter are kept unchanged
//
// The filter uses both inclusive and strict metrics evaluators on file statistics to classify files:
//   - Inclusive evaluator identifies candidate files that may contain matching rows
//   - Strict evaluator determines if all rows in a file must match the filter
//   - Files that pass inclusive but not strict evaluation are rewritten with filtered data if any of their rows match the filter
//
// New data from the provided table is written to the table regardless of the filter.
//
// On a v3 table, every data file the overwrite removes or rewrites takes its deletion vector with it.
// A commit that removes a deletion vector is not replayed: if another writer commits first,
// it fails with ErrCommitFailed instead of refreshing and retrying.
// Reload the table and run the overwrite again.
//
// The batchSize parameter refers to the batch size for reading the input data, not the batch size for writes.
// The concurrency parameter controls the level of parallelism for manifest processing and file rewriting and
// can be overridden using the WithOverwriteConcurrency option. Defaults to runtime.GOMAXPROCS(0).
func (t Table) OverwriteTable(ctx context.Context, tbl arrow.Table, batchSize int64, snapshotProps iceberg.Properties, opts ...OverwriteOption) (*Table, error) {
	txn := t.NewTransaction()
	if err := txn.OverwriteTable(ctx, tbl, batchSize, snapshotProps, opts...); err != nil {
		return nil, err
	}

	return txn.Commit(ctx)
}

// Overwrite is a shortcut for NewTransaction().Overwrite() and then committing the transaction.
//
// An optional filter (see WithOverwriteFilter) determines which existing data to delete or rewrite:
//   - If filter is nil or AlwaysTrue, all existing data files are deleted and replaced with new data.
//   - If a filter is provided, it acts as a row-level predicate on existing data:
//   - Files where all rows match the filter (strict match) are completely deleted
//   - Files where some rows match and others don't (partial match) are rewritten to keep only non-matching rows
//   - Files where no rows match the filter are kept unchanged
//
// The filter uses both inclusive and strict metrics evaluators on file statistics to classify files:
//   - Inclusive evaluator identifies candidate files that may contain matching rows
//   - Strict evaluator determines if all rows in a file must match the filter
//   - Files that pass inclusive but not strict evaluation are rewritten with filtered data if any of their rows match the filter
//
// New data from the provided RecordReader is written to the table regardless of the filter.
//
// On a v3 table, every data file the overwrite removes or rewrites takes its deletion vector with it.
// A commit that removes a deletion vector is not replayed: if another writer commits first,
// it fails with ErrCommitFailed instead of refreshing and retrying.
// Reload the table and run the overwrite again.
//
// The concurrency parameter controls the level of parallelism for manifest processing and file rewriting and
// can be overridden using the WithOverwriteConcurrency option. Defaults to runtime.GOMAXPROCS(0).
func (t Table) Overwrite(ctx context.Context, rdr array.RecordReader, snapshotProps iceberg.Properties, opts ...OverwriteOption) (*Table, error) {
	txn := t.NewTransaction()
	if err := txn.Overwrite(ctx, rdr, snapshotProps, opts...); err != nil {
		return nil, err
	}

	return txn.Commit(ctx)
}

// Delete is a shortcut for NewTransaction().Delete() and then committing the transaction.
//
// The provided filter acts as a row-level predicate on existing data:
//   - Files where all rows match the filter (strict match) are completely deleted
//   - Files where some rows match and others don't (partial match) are rewritten to keep only non-matching rows
//   - Files where no rows match the filter are kept unchanged
//
// A row matches only if the filter is true for it. Rows where the filter evaluates to NULL, for example
// `age = 30` on a NULL age, do not match and are kept.
//
// The filter uses both inclusive and strict metrics evaluators on file statistics to classify files:
//   - Inclusive evaluator identifies candidate files that may contain matching rows
//   - Strict evaluator determines if all rows in a file must match the filter
//   - Files that pass inclusive but not strict evaluation are rewritten with filtered data if any of their rows match the filter
//
// On a v3 table, every data file the delete removes or rewrites takes its deletion vector with it.
// A merge-on-read delete replaces the existing deletion vector of a file it deletes rows from.
//
// A commit that removes a deletion vector, or that drops v2 position delete files because the first deletion
// vector of a file replaces them, is not replayed: if another writer commits first, it fails with ErrCommitFailed
// instead of refreshing and retrying. On a table upgraded from v2 the first delete after the upgrade can hit
// this, so reload the table and run the delete again.
//
// The concurrency parameter controls the level of parallelism for manifest processing and file rewriting and
// can be overridden using the WithOverwriteConcurrency option. Defaults to runtime.GOMAXPROCS(0).
func (t Table) Delete(ctx context.Context, filter iceberg.BooleanExpression, snapshotProps iceberg.Properties, opts ...DeleteOption) (*Table, error) {
	txn := t.NewTransaction()
	if err := txn.Delete(ctx, filter, snapshotProps, opts...); err != nil {
		return nil, err
	}

	return txn.Commit(ctx)
}

func (t Table) manifestSetWithFSF(
	ctx context.Context,
	snapshot Snapshot,
	fsF FSysF,
) (snapshotManifestSet, error) {
	return t.manifestCache.get(ctx, snapshot, func(loadCtx context.Context) (snapshotManifestSet, error) {
		return readSnapshotManifestSet(loadCtx, snapshot, fsF)
	})
}

// AllManifests returns the manifests referenced by the table's snapshots.
// Tables without snapshots return an empty sequence without resolving file IO.
func (t Table) AllManifests(ctx context.Context) iter.Seq2[iceberg.ManifestFile, error] {
	type list = tblutils.Enumerated[[]iceberg.ManifestFile]
	snapshots := t.metadata.Snapshots()
	n := len(snapshots)
	workCtx, cancel := context.WithCancel(ctx)
	jobs := make(chan int)
	// This buffer lets workers finish after an early consumer stop. The result
	// channel created below still retains all snapshot results, so this is not a
	// memory bound; all remote reads are bounded by allManifestsMaxWorkers.
	ch := make(chan list, allManifestsWorkerCount(n))
	workers := allManifestsWorkerCount(n)
	g, groupCtx := errgroup.WithContext(workCtx)
	manifestFS := sharedSnapshotManifestFSF(t.fsF)

	for range workers {
		g.Go(func() error {
			for {
				select {
				case <-groupCtx.Done():
					return groupCtx.Err()
				case i, ok := <-jobs:
					if !ok {
						return nil
					}

					manifestSet, err := t.manifestSetWithFSF(groupCtx, snapshots[i], manifestFS)
					if err != nil {
						return err
					}
					manifests := manifestSet.borrowAllManifests()

					select {
					case ch <- list{Index: i, Value: manifests, Last: i == n-1}:
					case <-groupCtx.Done():
						return groupCtx.Err()
					}
				}
			}
		})
	}

	go func() {
		defer close(jobs)
		for i := range snapshots {
			select {
			case jobs <- i:
			case <-groupCtx.Done():
				return
			}
		}
	}()

	errch := make(chan error, 1)
	go func() {
		defer close(errch)
		defer close(ch)
		if err := g.Wait(); err != nil {
			errch <- err
		}
	}()

	results := tblutils.MakeSequencedChan(uint(n), ch,
		func(left, right *list) bool {
			switch {
			case left.Index < 0:
				return true
			case right.Index < 0:
				return false
			default:
				return left.Index < right.Index
			}
		}, func(prev, next *list) bool {
			if prev.Index < 0 {
				return next.Index == 0
			}

			return next.Index == prev.Index+1
		}, list{Index: -1})

	return func(yield func(iceberg.ManifestFile, error) bool) {
		defer cancel()
		defer func() {
			// drain channels if we exited early
			go func() {
				for range results {
				}
				if errch != nil {
					for range errch {
					}
				}
			}()
		}()

		yieldAllManifests(results, errch, yield)
	}
}

func yieldAllManifests(
	results <-chan tblutils.Enumerated[[]iceberg.ManifestFile],
	errch <-chan error,
	yield func(iceberg.ManifestFile, error) bool,
) {
	for results != nil || errch != nil {
		select {
		case err, ok := <-errch:
			if !ok {
				errch = nil

				continue
			}
			if err != nil {
				yield(nil, err)

				return
			}
		case next, ok := <-results:
			if !ok {
				results = nil

				continue
			}
			for _, mf := range next.Value {
				if !yield(mf, nil) {
					return
				}
			}

			if next.Last {
				return
			}
		}
	}
}

// conflictValidatorFunc runs a single producer's client-side conflict
// check against a pre-built conflictContext. Validators return a wrapped
// ErrCommit* sentinel on retryable conflict, ErrCommitDiverged on
// terminal divergence, ErrDataFilesMissing when referenced data files
// are missing, or nil on success.
type conflictValidatorFunc func(cc *conflictContext) error

// commitOpts controls optional behavior of doCommit beyond the core
// updates/requirements loop. All fields are zero-valued by default and
// callers opt in via the commitOption functional options passed to
// doCommit.
type commitOpts struct {
	// branch is the ref the commit targets. When empty, pre-flight
	// conflict validation is skipped because no conflictContext can
	// be built. Direct doCommit callers (unit tests, low-level utils)
	// may leave this empty; Transaction.Commit always sets it.
	branch string

	// validators run before cat.CommitTable on every attempt of the
	// retry loop. On attempt 0 the writer's metadata and the catalog
	// state coincide, so the conflict context has no concurrent
	// snapshots and validators short-circuit; on retries they run
	// against the freshly refreshed catalog state (refresh-and-replay).
	validators []conflictValidatorFunc

	rewriteNeedsFullHistory bool

	// noReplay makes a CAS conflict terminal: doCommit returns the
	// ErrCommitFailed error instead of entering refresh-and-replay.
	// Set for commits carrying delete-file removals; see the flag site in
	// snapshotProducer.commitManifests for the rationale.
	noReplay bool

	// pinnedRefs names refs whose assertions guard the commit and must
	// not be rewritten to the fresh head between retries (see
	// Transaction.pinnedRefs).
	pinnedRefs map[string]struct{}

	// resumes counts earlier Commit calls of the same transaction that
	// failed without committing. A resumed commit refreshes and replays
	// before its first submission, as the next retry attempt would.
	resumes int

	replay *stagedReplay
}

type commitOption func(*commitOpts)

// withCommitBranch sets the target branch for the pre-flight
// conflict-validation walk. An empty branch is treated as the main
// branch — Transaction.branch is empty when the caller never picked
// one explicitly, and the implicit default is main.
func withCommitBranch(branch string) commitOption {
	if branch == "" {
		branch = MainBranch
	}

	return func(o *commitOpts) { o.branch = branch }
}

func withCommitValidators(vs ...conflictValidatorFunc) commitOption {
	return func(o *commitOpts) { o.validators = append(o.validators, vs...) }
}

func withCommitRewriteFullHistory(needed bool) commitOption {
	return func(o *commitOpts) { o.rewriteNeedsFullHistory = needed }
}

func withCommitNoReplay(noReplay bool) commitOption {
	return func(o *commitOpts) { o.noReplay = noReplay }
}

func withCommitPinnedRefs(refs map[string]struct{}) commitOption {
	return func(o *commitOpts) { o.pinnedRefs = refs }
}

func withCommitResume(resumes int) commitOption {
	return func(o *commitOpts) { o.resumes = resumes }
}

func withCommitReplay(replay *stagedReplay) commitOption {
	return func(o *commitOpts) { o.replay = replay }
}

func (t Table) doCommit(ctx context.Context, updates []Update, reqs []Requirement, opts ...commitOption) (*Table, error) {
	var co commitOpts
	for _, apply := range opts {
		apply(&co)
	}
	if co.replay == nil {
		co.replay = newStagedReplay(cmp.Or(co.branch, MainBranch), updates, nil)
	}

	cfg, err := readRetryConfig(t.metadata.Properties())
	if err != nil {
		return nil, err
	}

	// Bound total retry time with a derived context so both the wait loop
	// and the CommitTable call itself respect the deadline uniformly.
	retryCtx, cancel := context.WithTimeout(ctx, time.Duration(cfg.totalTimeoutMs)*time.Millisecond)
	defer cancel()

	fs, err := t.fsF(ctx)
	if err != nil {
		return nil, err
	}

	// Every real commit-path FS implements WriteFileIO. Failing here is
	// preferable to silently skipping the manifest-list rebuild inside the
	// retry loop — a skip reintroduces the original stale-parent data loss.
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return nil, fmt.Errorf("%w: manifest list rebuild requires write access", err)
	}

	var (
		newMeta           Metadata
		newLoc            string
		timer             *time.Timer
		orphanedManifests []string // manifest-list files orphaned by rebuilds
		commitDuration    time.Duration
	)

	// attemptsUsed initializes to 1: the emit block below is reached only via the
	// success break, which always runs at least one attempt. Deriving it from a
	// 0-based counter risks emitting 0 if a second success exit is ever added.
	var attemptsUsed int64 = 1

	// doCommit deletes only files it wrote that were not committed. The
	// staged updates' own files belong to the caller, which can commit them
	// again after a failure, so they are deleted only once the commit lands.
	// cleanupOrphans is false when CommitTable fails in an unknown state,
	// since the catalog may have accepted a snapshot that references them.
	cleanupOrphans := true
	committed := false
	staged := stagedManifestLists(updates)
	rebuiltLists := make(map[string]struct{}) // manifest lists this call's rebuilds wrote
	defer func() {
		if !cleanupOrphans {
			return
		}
		remove := slices.Collect(maps.Keys(rebuiltLists))
		if committed {
			remove = orphanedManifests
		}
		for _, u := range updates {
			su, ok := u.(*addSnapshotUpdate)
			if !ok || su.written == nil {
				continue
			}
			if committed {
				remove = append(remove, su.written.uncommitted(su.Snapshot.ManifestList)...)
			} else {
				remove = append(remove, su.written.discardRebuilt()...)
			}
		}
		if committed && len(remove) > 0 {
			referenced, err := committedFiles(ctx, wfs, updates)
			if err != nil {
				log.Printf("Warning: skipping cleanup of uncommitted files: %v", err)

				return
			}
			remove = slices.DeleteFunc(remove, func(path string) bool {
				_, ok := referenced[path]

				return ok
			})
		}
		// The commit may have failed because ctx was canceled; remove the
		// orphans without that cancellation so they are not left behind.
		cleanupCtx := context.WithoutCancel(ctx)
		for _, path := range remove {
			if removeErr := wfs.Remove(cleanupCtx, path); removeErr != nil {
				log.Printf("Warning: failed to delete uncommitted file %s: %v", path, removeErr)
			}
		}
	}()

	// current tracks the catalog state between retries. On attempt 0 it
	// equals t.metadata (so the conflict context's concurrent-snapshot
	// walk is empty and validators short-circuit). On subsequent
	// attempts it is the freshly-loaded post-conflict state.
	current, currentLoc := t.metadata, t.metadataLocation

	// numRetries counts retries; total attempts = 1 initial + numRetries.
	totalAttempts := cfg.numRetries + 1

	// A rebuilt manifest list is named after its attempt, so number this
	// call's attempts after every earlier call's. Every call reads the retry
	// config from the same base metadata, so totalAttempts is the same for
	// each of them.
	attemptBase := co.resumes * int(totalAttempts)

	// A non-replayable commit never rebases its branch, so it fails unless
	// the branch head is still the one it was built on. A branch created
	// from main was built on main's head, so assert that too: a resume would
	// otherwise rebuild the branch on main's new head. This is stricter than
	// Java, which asserts only the target ref and re-plans on retry.
	pinned := co.pinnedRefs
	if co.noReplay {
		pinned = maps.Clone(pinned)
		if pinned == nil {
			pinned = make(map[string]struct{}, 1)
		}
		pinned[co.branch] = struct{}{}
		if createsBranchFromMain(t.metadata, co.branch, updates) {
			var mainHead *int64
			if head := t.metadata.SnapshotByName(MainBranch); head != nil {
				mainHead = &head.SnapshotID
			}
			reqs = append(slices.Clone(reqs), AssertRefSnapshotID(MainBranch, mainHead))
		}
	}

	// commitStart brackets the commit loop itself (not FS resolution above or
	// metadata cleanup below) so TotalDuration times only the CommitTable
	// submission loop, matching Java's CommitReport.
	commitStart := time.Now()

	for attempt := range totalAttempts {
		// After a refresh, a rejection that does not depend on timing fails
		// the same way on every later attempt and every re-commit.
		refreshed := attempt != 0 || co.resumes > 0
		if attempt != 0 {
			wait := backoffDuration(attempt-1, cfg.minWaitMs, cfg.maxWaitMs)
			if timer == nil {
				timer = time.NewTimer(wait)
			} else {
				timer.Reset(wait)
			}
			select {
			case <-retryCtx.Done():
				timer.Stop()

				return nil, context.Cause(retryCtx)
			case <-timer.C:
			}
		}
		if refreshed {
			// Refresh-and-replay: reload the catalog's current state,
			// run the producers' validators against the fresh
			// (base=t.metadata, current=fresh) conflict context, and
			// rewrite any AssertRefSnapshotID requirements to target
			// the new branch head so re-submission is not rejected
			// just because a peer advanced the head with a
			// non-conflicting commit.
			load := t.cat.LoadTable
			needsHistory := co.replay.hasExpirationRecords() || (t.snapshotHistoryRefsOnly && co.rewriteNeedsFullHistory)
			if loader, ok := t.cat.(FullSnapshotHistoryLoader); ok && needsHistory {
				load = loader.LoadTableWithFullSnapshotHistory
			}
			fresh, refreshErr := load(retryCtx, slices.Clone(t.identifier))
			if refreshErr != nil {
				return nil, fmt.Errorf("refresh table for retry: %w", refreshErr)
			}
			if t.metadata != nil && fresh.metadata != nil {
				if err := validateTableUUID(t.identifier, t.metadata.TableUUID(), fresh.metadata.TableUUID()); err != nil {
					return nil, fmt.Errorf("%w: table was replaced: %w", ErrTransactionUnusable, err)
				}
			}
			if fresh.snapshotHistoryRefsOnly && co.replay.hasExpirationRecords() {
				return nil, fmt.Errorf("%w: %w", ErrTransactionUnusable, errSnapshotHistoryIncompleteForExpiration)
			}
			current, currentLoc = fresh.metadata, fresh.metadataLocation
			reqs = rewriteRefSnapshotRequirements(reqs, co.branch, current, pinned)

			if err := validateNonRebasedRequirements(reqs, co.branch, pinned, current); err != nil {
				if co.noReplay {
					return nil, fmt.Errorf("%w: requirement no longer holds after refresh (%s): %w",
						ErrTransactionUnusable, noReplayHint, err)
				}

				return nil, fmt.Errorf("%w: requirement no longer holds after refresh: %w", ErrTransactionUnusable, err)
			}
		}

		if err := validateBranchRequirement(reqs, co.branch, current); err != nil {
			if refreshed {
				return nil, fmt.Errorf("%w: commit branch is no longer a branch: %w", ErrTransactionUnusable, err)
			}

			return nil, err
		}

		if refreshed {
			// Rebuild snapshot manifest lists to inherit all files committed
			// by concurrent writers since the snapshot was originally built.
			// Without this, the new snapshot's manifest list would only
			// contain its own files and callers scanning the current snapshot
			// would miss every concurrent writer's data.
			// A resume always rebuilds on its first attempt, so the submitted
			// snapshot and the producers' state come from the same pass. A
			// producer that kept state from an earlier call could otherwise
			// submit an older snapshot whose manifests it now counts as
			// superseded and deletes on success.
			forceRebuild := co.resumes > 0 && attempt == 0 && !co.noReplay
			rebuiltUpdates, orphaned, rebuildErr := co.replay.replay(retryCtx, current, wfs, attemptBase+int(attempt), forceRebuild)
			// A failed rebuild still owns the lists it wrote before failing.
			for list := range stagedManifestLists(rebuiltUpdates) {
				if _, ok := staged[list]; !ok {
					rebuiltLists[list] = struct{}{}
				}
			}
			if rebuildErr != nil {
				if errors.Is(rebuildErr, ErrTransactionUnusable) {
					return nil, rebuildErr
				}
				// Replaced files missing from the branch head stay missing, so
				// every later attempt fails the same way.
				if errors.Is(rebuildErr, ErrCommitDiverged) {
					return nil, fmt.Errorf("%w: files to rewrite were removed: %w", ErrTransactionUnusable, rebuildErr)
				}

				return nil, fmt.Errorf("replay staged updates for retry attempt %d: %w", attempt, rebuildErr)
			}
			orphanedManifests = append(orphanedManifests, orphaned...)
			updates = rebuiltUpdates

			// Replay dropped every staged update, so nothing is left to commit.
			if len(updates) == 0 && len(co.replay.updates) > 0 {
				committed = true

				return t.withMetadata(current, currentLoc), nil
			}
		}

		// Pre-flight client-side conflict validation. Producers can
		// reject commits whose semantics are violated by concurrent
		// peers (partition-filter overlap, referenced-file removal)
		// even when the catalog-side AssertRefSnapshotID would accept
		// them. On attempt 0 base == current → no concurrent
		// snapshots → validators that inspect them short-circuit, but
		// validateDataFilesExist still reads the branch head. Real
		// divergence detection fires on attempts > 0 once `current` is the post-conflict state.
		//
		// A write that creates its branch from main is checked against main,
		// because replay rebuilds it on main's new head. Otherwise nothing can
		// conflict on a branch that does not exist yet, and newConflictContext
		// would return ErrCommitDiverged.
		validated := co.branch
		if createsBranchFromMain(current, co.branch, updates) {
			validated = MainBranch
		}
		if co.branch != "" && len(co.validators) > 0 && current.SnapshotByName(validated) != nil {
			// Most validators use case-sensitive name binding. Filtered
			// overwrite producers retain their own setting because Delete
			// and Overwrite allow case-insensitive binding.
			cc, ccErr := newConflictContext(ctx, t.metadata, current, validated, fs, true)
			if ccErr != nil {
				// ErrCommitDiverged — terminal, do not retry. The
				// sentinel deliberately does not wrap ErrCommitFailed.
				if errors.Is(ccErr, ErrCommitDiverged) {
					return nil, fmt.Errorf("%w: base diverged: %w", ErrTransactionUnusable, ccErr)
				}

				return nil, ccErr
			}
			for _, v := range co.validators {
				if vErr := v(cc); vErr != nil {
					// Conflicts and duplicate live paths end the transaction, as
					// do missing referenced data files. Other validator errors,
					// such as read failures, stay resumable.
					if errors.Is(vErr, ErrCommitFailed) {
						return nil, fmt.Errorf("%w: validation conflict: %w", ErrTransactionUnusable, vErr)
					}
					if errors.Is(vErr, ErrDataFilesMissing) || errors.Is(vErr, ErrDuplicateDataFiles) {
						return nil, fmt.Errorf("%w: validation failed: %w", ErrTransactionUnusable, vErr)
					}

					return nil, vErr
				}
			}
		}

		if retryCtx.Err() != nil {
			return nil, context.Cause(retryCtx)
		}

		// Keep replay assertions out of reqs so refresh does not treat them as
		// fixed staged requirements.
		submitReqs := append(slices.Clone(reqs), co.replay.requirements(current, reqs)...)

		newMeta, newLoc, err = t.cat.CommitTable(retryCtx, slices.Clone(t.identifier), submitReqs, updates)
		if err == nil {
			committed = true
			attemptsUsed = int64(attempt) + 1
			// Capture elapsed time at the commit boundary, before orphan
			// cleanup and deleteOldMetadata below (both can do I/O).
			commitDuration = time.Since(commitStart)

			break
		}

		// Only retry on retryable commit conflicts. Unknown-state errors
		// (5xx, gateway timeouts) must NOT be retried because the commit
		// may have actually succeeded — retrying could duplicate work.
		// Suppress orphan cleanup for the same reason: one of the orphaned
		// manifest-list files may actually be the snapshot the catalog accepted.
		// Rejected commits cannot reference these files, so cleanup is safe.
		if !errors.Is(err, ErrCommitFailed) {
			if errors.Is(err, ErrCommitRejected) {
				return nil, err
			}
			cleanupOrphans = false

			return nil, &commitStateUnknownError{err: err}
		}

		// Non-replayable commits fail on the first CAS conflict instead
		// of replaying (see commitOpts.noReplay). The annotation
		// distinguishes this abort from an exhausted retry budget while
		// preserving errors.Is(err, ErrCommitFailed).
		if co.noReplay {
			return nil, fmt.Errorf("%w (%s)", err, noReplayHint)
		}
	}

	if err != nil {
		return nil, err
	}

	deleteOldMetadata(fs, t.metadata, newMeta)

	// Emit a commit report on success. Prefer the just-committed branch head
	// over the table's current snapshot so commits to a non-default branch
	// report the snapshot they actually created.
	//
	// Mirrors the scan path: building the report is skipped for a no-op
	// reporter (the opt-in default), since a nop discards it and assembling one
	// would be pure overhead. A metadata-only commit produces no snapshot and
	// must be skipped too — its branch head is unchanged, so reporting it would
	// attribute a prior snapshot's metrics to this commit.
	if rep := t.MetricsReporter(); !metrics.IsNop(rep) && commitAddedSnapshot(updates) {
		committed := newMeta.CurrentSnapshot()
		if co.branch != "" {
			// A nil lookup means the branch head could not be resolved (e.g. a
			// fresh non-default branch); attributing CurrentSnapshot() would
			// carry the wrong snapshot, so skip emission entirely.
			committed = newMeta.SnapshotByName(co.branch)
		}
		if committed != nil {
			safeReport(ctx, rep,
				buildCommitReport(strings.Join(t.identifier, "."), committed, attemptsUsed, commitDuration))
		}
	}

	return t.withMetadata(newMeta, newLoc), nil
}

func (t Table) derivedTableOptions() []Option {
	opts := []Option{
		withReporterState(t.reporter, t.reporterSet),
		WithScanPlanningIOProperties(t.scanPlanningIOProps),
		WithScanPlanningDirective(t.scanPlanningDirective, t.hasScanPlanningDirective),
		WithLabels(t.labels),
		WithSavedConfig(t.savedConfig),
		WithSnapshotHistoryLimitedToRefsFrom(&t),
	}
	if t.hasStorageRoutingFingerprint || t.fsWithRoutingFP != nil {
		opts = append(opts, WithStorageRouting(t.storageRoutingFingerprint, t.fsWithRoutingFP))
	}

	return opts
}

func (t Table) withMetadata(meta Metadata, loc string) *Table {
	next := New(
		t.identifier,
		meta,
		loc,
		t.fsF,
		t.cat,
		t.derivedTableOptions()...,
	)
	next.manifestContentCache = reuseManifestContentCache(t.manifestContentCache, next.manifestContentCache)

	return next
}

// rewriteRefSnapshotRequirements returns a copy of reqs with every
// AssertRefSnapshotID targeting `branch` rewritten to point at the
// branch head on `fresh`. Other requirements pass through untouched.
//
// Producers register AssertRefSnapshotID at commit-build time with the
// committer's base snapshot id. After a peer advances the branch head
// with a non-conflicting commit, that assertion no longer matches the
// catalog. Without rewriting the retry would burn the budget on the
// same stale requirement; with it, validators get to decide if the
// commit is still safe to replay against the new head.
//
// Java's SnapshotProducer rewrites the same way between retries. If
// the branch is empty or the new head cannot be resolved (branch
// deleted underneath us), reqs is returned unchanged, and the commit
// branch check that follows rejects the commit.
//
// Assertions on refs in pinned guard the commit (an explicit
// Transaction.AssertRefSnapshotID, a rollback, CherryPickSnapshot, or a
// branch fast-forward/replacement) and are never rewritten: a ref that has
// changed must fail the commit, not be replayed against the new head.
func rewriteRefSnapshotRequirements(reqs []Requirement, branch string, fresh Metadata, pinned map[string]struct{}) []Requirement {
	if branch == "" || fresh == nil {
		return reqs
	}
	head := fresh.SnapshotByName(branch)
	if head == nil {
		return reqs
	}

	out := make([]Requirement, len(reqs))
	for i, r := range reqs {
		if a, ok := r.(*assertRefSnapshotID); ok && a.Ref == branch {
			if _, isPinned := pinned[a.Ref]; !isPinned {
				newID := head.SnapshotID
				if a.requireBranch {
					out[i] = assertBranchRefSnapshotID(branch, &newID)
				} else {
					out[i] = AssertRefSnapshotID(branch, &newID)
				}

				continue
			}
		}
		out[i] = r
	}

	return out
}

// validateNonRebasedRequirements checks the requirements a retry does not
// rebase. Only unpinned commit-branch assertions are rebased, so any other
// requirement that fails against refreshed metadata cannot succeed on retry.
func validateNonRebasedRequirements(reqs []Requirement, branch string, pinned map[string]struct{}, fresh Metadata) error {
	for _, r := range reqs {
		if a, ok := r.(*assertRefSnapshotID); ok && a.Ref == branch {
			if _, isPinned := pinned[a.Ref]; !isPinned {
				continue
			}
		}
		if err := r.Validate(fresh); err != nil {
			return err
		}
	}

	return nil
}

const noReplayHint = "commit carries snapshot-relative delete-file removals and cannot be replayed; reload the table and rebuild the removals"

// commitStateUnknownError marks a CommitTable failure after which the catalog
// may have accepted the commit. Every other doCommit failure committed
// nothing.
type commitStateUnknownError struct{ err error }

func (e *commitStateUnknownError) Error() string { return e.err.Error() }

func (e *commitStateUnknownError) Unwrap() error { return e.err }

// stagedManifestLists returns the manifest list of every snapshot updates add.
func stagedManifestLists(updates []Update) map[string]struct{} {
	lists := make(map[string]struct{})
	for _, u := range updates {
		if su, ok := u.(*addSnapshotUpdate); ok && su.Snapshot != nil {
			lists[su.Snapshot.ManifestList] = struct{}{}
		}
	}

	return lists
}

// committedFiles returns the manifest lists and manifests of every snapshot
// updates add.
func committedFiles(ctx context.Context, fs icebergio.IO, updates []Update) (map[string]struct{}, error) {
	files := make(map[string]struct{})
	for _, u := range updates {
		su, ok := u.(*addSnapshotUpdate)
		if !ok || su.Snapshot == nil {
			continue
		}
		files[su.Snapshot.ManifestList] = struct{}{}
		manifests, err := su.Snapshot.Manifests(ctx, fs)
		if err != nil {
			return nil, fmt.Errorf("read manifests of committed snapshot %d: %w", su.Snapshot.SnapshotID, err)
		}
		for _, m := range manifests {
			files[m.FilePath()] = struct{}{}
		}
	}

	return files, nil
}

func validateBranchRequirement(reqs []Requirement, branch string, meta Metadata) error {
	for _, req := range reqs {
		if ref, ok := req.(*assertRefSnapshotID); ok && ref.requireBranch && ref.Ref == branch {
			return ref.Validate(meta)
		}
	}

	return nil
}

// latestSnapshotForBranch returns the branch's head, falling back to main for a
// new branch. Resolve refs exactly as MetadataBuilder.currentSnapshotForRef
// does so partial rewrites collect dead position deletes from the snapshot
// that their producer uses as parent.
func latestSnapshotForBranch(meta Metadata, branch string) *Snapshot {
	if branch == "" || branch == MainBranch {
		return meta.CurrentSnapshot()
	}

	if s := meta.SnapshotByName(branch); s != nil {
		return s
	}

	return meta.CurrentSnapshot()
}

// createsBranchFromMain reports whether updates, applied to meta, add a
// snapshot on branch while branch is missing, counting the ref changes staged
// before it. MetadataBuilder.currentSnapshotForRef then parents that snapshot on main's head.
func createsBranchFromMain(meta Metadata, branch string, updates []Update) bool {
	if branch == "" || branch == MainBranch {
		return false
	}

	exists := meta.SnapshotByName(branch) != nil
	for _, u := range updates {
		switch u := u.(type) {
		case *addSnapshotUpdate:
			return !exists
		case *setSnapshotRefUpdate:
			if u.RefName == branch {
				exists = true
			}
		case *removeSnapshotRefUpdate:
			if u.RefName == branch {
				exists = false
			}
		}
	}

	return false
}

// stagedSnapshotStillValid reports whether a snapshot built on an earlier
// attempt would still be accepted by AddSnapshot against fresh. Both values it
// checks are table-wide, so a peer committing on ANOTHER branch invalidates them
// without moving this branch's head, which the caller's parent check misses.
// Resubmitting such a snapshot unchanged would fail every retry.
func stagedSnapshotStillValid(snap *Snapshot, fresh Metadata) bool {
	if snap == nil || fresh == nil {
		return true
	}

	if fresh.FormatVersion() >= 2 && snap.SequenceNumber <= fresh.LastSequenceNumber() {
		return false
	}

	if fresh.FormatVersion() >= 3 && (snap.FirstRowID == nil || *snap.FirstRowID < fresh.NextRowID()) {
		return false
	}

	return true
}

// Reuse requires an unchanged parent, no earlier rebuild in the chain, and
// valid table-wide values. This avoids an unnecessary S3 write.
func rebuildStagedSnapshot(ctx context.Context, su *addSnapshotUpdate, meta Metadata, head *Snapshot, fs icebergio.WriteFileIO, attempt int, chainRebuilt bool) (*addSnapshotUpdate, error) {
	if !chainRebuilt && head != nil && su.Snapshot.ParentSnapshotID != nil &&
		*su.Snapshot.ParentSnapshotID == head.SnapshotID &&
		stagedSnapshotStillValid(su.Snapshot, meta) {
		return su, nil
	}

	newSnap, err := su.rebuildManifestList(ctx, meta, head, fs, attempt)
	if err != nil {
		return nil, err
	}

	return &addSnapshotUpdate{
		baseUpdate:          su.baseUpdate,
		Snapshot:            newSnap,
		ownManifests:        su.ownManifests,
		rebuildManifestList: su.rebuildManifestList,
		written:             su.written,
	}, nil
}

const (
	maxRetryDurationMs = uint64(math.MaxInt64 / int64(time.Millisecond))
	maxRetryCount      = uint64(math.MaxUint32)
)

type retryConfig struct {
	numRetries     uint
	minWaitMs      uint64
	maxWaitMs      uint64
	totalTimeoutMs uint64
}

func readRetryConfig(props iceberg.Properties) (retryConfig, error) {
	numRetries := props.GetUInt64(CommitNumRetriesKey, CommitNumRetriesDefault)
	if numRetries >= uint64(^uint(0)) || numRetries > maxRetryCount {
		return retryConfig{}, fmt.Errorf(
			"invalid retry property %q=%d: retry count exceeds the maximum of %d",
			CommitNumRetriesKey, numRetries, maxRetryCount)
	}

	cfg := retryConfig{
		numRetries:     uint(numRetries),
		minWaitMs:      props.GetUInt64(CommitMinRetryWaitMsKey, CommitMinRetryWaitMsDefault),
		maxWaitMs:      props.GetUInt64(CommitMaxRetryWaitMsKey, CommitMaxRetryWaitMsDefault),
		totalTimeoutMs: props.GetUInt64(CommitTotalRetryTimeoutMsKey, CommitTotalRetryTimeoutMsDefault),
	}

	if cfg.minWaitMs == 0 {
		cfg.minWaitMs = CommitMinRetryWaitMsDefault
	}
	if cfg.maxWaitMs == 0 {
		cfg.maxWaitMs = CommitMaxRetryWaitMsDefault
	}
	if cfg.totalTimeoutMs == 0 {
		cfg.totalTimeoutMs = CommitTotalRetryTimeoutMsDefault
	}

	for _, property := range []struct {
		key   string
		value uint64
	}{
		{CommitMinRetryWaitMsKey, cfg.minWaitMs},
		{CommitMaxRetryWaitMsKey, cfg.maxWaitMs},
		{CommitTotalRetryTimeoutMsKey, cfg.totalTimeoutMs},
	} {
		key, value := property.key, property.value
		if value > maxRetryDurationMs {
			return retryConfig{}, fmt.Errorf(
				"invalid retry property %q=%d: exceeds maximum duration of %d milliseconds",
				key, value, maxRetryDurationMs)
		}
	}

	if cfg.minWaitMs > cfg.maxWaitMs {
		return retryConfig{}, fmt.Errorf(
			"invalid retry properties %q=%d and %q=%d: minimum wait exceeds maximum wait",
			CommitMinRetryWaitMsKey, cfg.minWaitMs,
			CommitMaxRetryWaitMsKey, cfg.maxWaitMs)
	}

	return cfg, nil
}

// backoffDuration computes wait time for the given 0-based retry attempt
// using exponential backoff (minMs << attempt) clamped to maxMs, with
// jitter in [minMs, ceiling] to avoid retry stampedes while keeping a
// non-zero floor between attempts. Java Iceberg uses a deterministic
// exponential backoff here; we add jitter to reduce stampede risk on
// concurrent Go writers. Backoff is client-local, so this does not
// affect cross-client interop.
//
// Inputs from readRetryConfig are validated. The defensive bounds below also
// keep direct callers from reaching an invalid random bound or duration.
func backoffDuration(attempt uint, minMs, maxMs uint64) time.Duration {
	if minMs == 0 {
		minMs = CommitMinRetryWaitMsDefault
	}
	if maxMs == 0 {
		maxMs = CommitMaxRetryWaitMsDefault
	}
	if minMs > maxRetryDurationMs {
		minMs = maxRetryDurationMs
	}
	if maxMs > maxRetryDurationMs {
		maxMs = maxRetryDurationMs
	}
	if minMs > maxMs {
		minMs = maxMs
	}
	// Cap the shift count so the exponential calculation stays within the
	// bounded duration range.
	if attempt > 62 {
		attempt = 62
	}

	var ceiling uint64
	if minMs > maxRetryDurationMs>>attempt {
		ceiling = maxMs
	} else {
		ceiling = min(minMs<<attempt, maxMs)
	}

	// Jitter in [minMs, ceiling]: keeps a non-zero floor so concurrent
	// writers don't all sample 0 and retry in lockstep.
	// Both conversions are safe because minMs and ceiling-minMs+1 are bounded
	// by maxRetryDurationMs, which fits in int64.
	//nolint:gosec // non-security randomness; bounded int64 conversions are safe
	wait := int64(minMs) + rand.Int64N(int64(ceiling-minMs+1))

	return time.Duration(wait) * time.Millisecond
}

// SnapshotAsOf returns the snapshot that was current at or before timestampMs,
// measured in milliseconds since the Unix epoch. It returns nil when no
// snapshot was current at or before that time.
func (t Table) SnapshotAsOf(timestampMs int64) *Snapshot {
	entry, ok := SnapshotLogEntryAsOf(t.metadata.SnapshotLogs(), timestampMs, true)
	if ok {
		return t.metadata.SnapshotByID(entry.SnapshotID)
	}

	return nil
}

func getFiles(it iter.Seq[MetadataLogEntry]) iter.Seq[string] {
	return func(yield func(string) bool) {
		next, stop := iter.Pull(it)
		defer stop()
		for {
			entry, ok := next()
			if !ok {
				return
			}
			if !yield(entry.MetadataFile) {
				return
			}
		}
	}
}

func deleteOldMetadata(fs icebergio.IO, baseMeta, newMeta Metadata) {
	deleteAfterCommit := newMeta.Properties().GetBool(MetadataDeleteAfterCommitEnabledKey,
		MetadataDeleteAfterCommitEnabledDefault)

	if deleteAfterCommit {
		removedPrevious := slices.Collect(getFiles(baseMeta.PreviousFiles()))
		currentMetadata := slices.Collect(getFiles(newMeta.PreviousFiles()))
		toRemove := internal.Difference(removedPrevious, currentMetadata)

		for _, file := range toRemove {
			// deleteOldMetadata is best-effort cleanup with no caller context.
			if err := fs.Remove(context.Background(), file); err != nil {
				// Log the error instead of raising it when deleting old metadata files, as an external entity like a compactor may have already deleted them
				log.Printf("Warning: Failed to delete old metadata file: %s error: %v", file, err)
			}
		}
	}
}

type ScanOption func(*Scan)

func noopOption(*Scan) {}

func WithSelectedFields(fields ...string) ScanOption {
	if len(fields) == 0 || slices.Contains(fields, "*") {
		return noopOption
	}

	return func(scan *Scan) {
		scan.selectedFields = slices.Clone(fields)
	}
}

func WithRowFilter(e iceberg.BooleanExpression) ScanOption {
	if e == nil || e.Equals(iceberg.AlwaysTrue{}) {
		return noopOption
	}

	return func(scan *Scan) {
		scan.rowFilter = e
	}
}

func WithSnapshotID(n int64) ScanOption {
	if n == 0 {
		return noopOption
	}

	return func(scan *Scan) {
		if scan.asOfTimestamp != nil {
			scan.selectorErr = fmt.Errorf("%w: cannot select snapshot ID %d when as-of timestamp %d is already selected",
				iceberg.ErrInvalidArgument, n, *scan.asOfTimestamp)

			return
		}
		scan.snapshotID = &n
		scan.asOfTimestamp = nil
		useSnapshotSchema := true
		scan.useSnapshotSchema = &useSnapshotSchema
	}
}

func WithSnapshotAsOf(timeStampMs int64) ScanOption {
	return func(scan *Scan) {
		if scan.snapshotID != nil {
			scan.selectorErr = fmt.Errorf("%w: cannot select as-of timestamp %d when snapshot ID %d is already selected",
				iceberg.ErrInvalidArgument, timeStampMs, *scan.snapshotID)

			return
		}
		scan.asOfTimestamp = &timeStampMs
		scan.snapshotID = nil
		useSnapshotSchema := true
		scan.useSnapshotSchema = &useSnapshotSchema
	}
}

func WithCaseSensitive(b bool) ScanOption {
	return func(scan *Scan) {
		scan.caseSensitive = b
	}
}

func WithLimit(n int64) ScanOption {
	if n < 0 {
		return noopOption
	}

	return func(scan *Scan) {
		scan.limit = n
	}
}

// WithMaxConcurrency sets the maximum concurrency for table scan and plan
// operations. When unset it defaults to runtime.GOMAXPROCS. Above one, a
// scan holds the decoded batches of up to n tasks at once while it returns
// them in task order; [Scan.ReadTasks] states the bound.
func WithMaxConcurrency(n int) ScanOption {
	if n <= 0 {
		return noopOption
	}

	return func(scan *Scan) {
		scan.concurrency = n
	}
}

// WithOptions sets scan options. Parquet reader properties in opts override
// table properties for this scan without changing saved metadata.
func WithOptions(opts iceberg.Properties) ScanOption {
	if opts == nil {
		return noopOption
	}

	return func(scan *Scan) {
		scan.options = maps.Clone(opts)
	}
}

// WithReporter overrides the metrics reporter for a single scan, taking
// precedence over the reporter inherited from the table. A nil reporter is
// ignored.
func WithReporter(r metrics.Reporter) ScanOption {
	if r == nil {
		return noopOption
	}

	return func(scan *Scan) {
		scan.reporter = r
	}
}

// WithRowLineage projects the row-lineage metadata columns (_row_id and
// _last_updated_sequence_number) so that row identity and per-row update
// sequence are preserved through rewrites and compactions. Requires a v3
// table — calling Scan.Projection on a v1/v2 table after applying this
// option returns an error.
func WithRowLineage() ScanOption {
	return func(scan *Scan) {
		scan.includeRowLineage = true
	}
}

// WithArrowBatchSize caps the number of rows decoded per Arrow record
// batch when reading data files, overriding the table's
// read.parquet.batch-size property for this scan. Smaller batches bound
// the memory a scan holds per decoded batch, which matters when the
// consumer buffers batches (e.g. a compaction's read+write pipeline).
// The cap is stored on the scan itself rather than in the options map,
// so it applies regardless of ordering relative to [WithOptions]. A
// non-positive value is ignored.
func WithArrowBatchSize(n int) ScanOption {
	if n <= 0 {
		return noopOption
	}

	return func(scan *Scan) {
		scan.arrowBatchSize = n
	}
}

// WithDictionaryColumns returns the named string and binary columns as Arrow
// dictionary arrays. Names may be dotted paths to nested fields. They are
// resolved when the scan reads, against the schema it reads with, honoring
// [WithCaseSensitive].
//
// Requested columns always have type dictionary<int32, utf8> or
// dictionary<int32, binary>, in the declared schema and in every batch, even
// with the arrow.use_large_types option or when a data file stores the column
// plain, as a large type, or as another dictionary type. Columns that are not
// requested keep their usual types.
//
// The dictionary can differ from one batch to the next, including within a
// file, so callers must not rely on dictionary identity across batches.
//
// Filtering on a requested column decodes the dictionary for each batch to
// evaluate the predicate, so a filtered scan may not be faster.
//
// Reading fails if a name does not exist or names a column of another type. A
// valid name that the scan does not project is ignored. Repeated calls replace
// the earlier list.
func WithDictionaryColumns(names ...string) ScanOption {
	return func(scan *Scan) {
		scan.dictionaryColumns = slices.Clone(names)
	}
}

// WithArrowBufferReuse lets [Scan.ReadTasks] and [Scan.ToArrowRecords] reuse
// released buffers when using Arrow's Go allocator. Each read can cache up to
// 8 MiB until iteration ends. Callers can retain record batches after iteration.
func WithArrowBufferReuse() ScanOption {
	return func(scan *Scan) {
		scan.reuseArrowBuffers = true
	}
}

func (t Table) Scan(opts ...ScanOption) *Scan {
	directive, directiveErr := t.ScanPlanningDirective()
	s := &Scan{
		identifier:           slices.Clone(t.identifier),
		metadata:             t.metadata,
		metadataLocation:     t.metadataLocation,
		ioF:                  t.fsF,
		manifestCache:        t.manifestCache,
		manifestContentCache: t.manifestContentCache,
		planner:              t.planner,
		scanPlanningIOProps:  maps.Clone(t.scanPlanningIOProps),
		directive:            directive,
		directiveErr:         directiveErr,
		planningMode:         ScanPlanningLocal,
		rowFilter:            iceberg.AlwaysTrue{},
		selectedFields:       []string{"*"},
		caseSensitive:        true,
		limit:                ScanNoLimit,
		concurrency:          runtime.GOMAXPROCS(0),
		reporter:             t.MetricsReporter(),
	}

	for _, opt := range opts {
		opt(s)
	}

	return s
}

// Option configures a [Table] at construction. Options are applied in order
// after the core fields are set.
type Option func(*Table)

// noopTableOption is the shared no-op [Option], returned when an option has
// nothing to apply (e.g. WithMetricsReporter(nil)). It mirrors noopOption on
// the ScanOption side.
func noopTableOption(*Table) {}

// WithMetricsReporter sets the metrics reporter for the table; scans created
// from the table inherit it. A nil reporter is ignored (the table keeps its
// default no-op reporter).
func WithMetricsReporter(r metrics.Reporter) Option {
	if r == nil {
		return noopTableOption
	}

	return func(t *Table) {
		t.reporter = r
		t.reporterSet = true
	}
}

// WithScanPlanningIOProperties supplies FileIO/catalog properties for
// manifest content caching and remote scan planning. These can include
// settings returned separately from table metadata by a REST catalog.
func WithScanPlanningIOProperties(props iceberg.Properties) Option {
	if props == nil {
		return noopTableOption
	}

	return func(t *Table) {
		t.scanPlanningIOProps = maps.Clone(props)
	}
}

// WithLabels attaches catalog-provided labels from a load response to the
// table. A nil value is ignored, leaving the table's labels nil.
func WithLabels(l *iceberg.Labels) Option {
	if l == nil {
		return noopTableOption
	}

	return func(t *Table) {
		t.labels = l
	}
}

// WithSnapshotHistoryLimitedToRefs records a partial REST snapshot load.
// When true, an incomplete ancestry walk cannot prove that an older snapshot
// or WAP ID was never published. When false, the load included all snapshots
// and Refresh keeps it that way through [FullSnapshotHistoryLoader] when the
// catalog supports it. This is load state, not a table property.
func WithSnapshotHistoryLimitedToRefs(refsOnly bool) Option {
	return func(t *Table) {
		t.snapshotHistoryRefsOnly = refsOnly
		t.snapshotHistoryFull = !refsOnly
	}
}

// WithSnapshotHistoryLimitedToRefsFrom preserves src's REST snapshot load mode
// when rebuilding a table without reloading metadata, such as after refreshing
// storage credentials. A nil source leaves the mode unchanged.
func WithSnapshotHistoryLimitedToRefsFrom(src *Table) Option {
	if src == nil {
		return noopTableOption
	}

	return func(t *Table) {
		t.snapshotHistoryRefsOnly = src.snapshotHistoryRefsOnly
		t.snapshotHistoryFull = src.snapshotHistoryFull
	}
}

// WithSavedConfig supplies a set of properties used to create a *Table
// instance. This saved config is exposed through table.SavedConfig() and
// can be used by callers to save properties along with a table instance, for
// reuse later if the table instance were to be cloned in a new call to
// table.New.
func WithSavedConfig(config iceberg.Properties) Option {
	if config == nil {
		return noopTableOption
	}

	return func(t *Table) {
		t.savedConfig = maps.Clone(config)
	}
}

// WithStorageRouting records an opaque SHA-256 digest of the table's initial
// resolved FileIO storage-routing properties and an optional atomic loader
// returning (IO, fingerprint) when credentials may renew dynamically.
func WithStorageRouting(fp [32]byte, loadFS func(context.Context) (icebergio.IO, [32]byte, error)) Option {
	return func(t *Table) {
		t.storageRoutingFingerprint = fp
		t.hasStorageRoutingFingerprint = true
		t.fsWithRoutingFP = loadFS
	}
}

// withReporterState copies both the reporter and the reporterSet flag verbatim.
// Unlike WithMetricsReporter it does not force reporterSet true, so a table
// riding the catalog default (reporterSet == false) stays defaulted across a
// New(...) rebuild instead of being frozen to its current reporter. Used by
// doCommit and StagedTable to carry reporter state without breaking the Refresh
// inheritance invariant — WithMetricsReporter cannot be used there because
// MetricsReporter() is never nil, so it would always mark the table caller-set.
func withReporterState(r metrics.Reporter, set bool) Option {
	return func(t *Table) {
		t.reporter = r
		t.reporterSet = set
	}
}

// New constructs a Table. If cat implements ScanPlanner — as rest.Catalog does
// for servers that support remote scan planning — it is wired as the table's
// planner so (*Scan).PlanFiles can delegate to it; catalogs that do not
// implement ScanPlanner leave planner nil and planning stays local. This is the
// concrete Catalog -> Table -> Scan wiring for #1178: the catalog already
// satisfies ScanPlanner, so no catalog accessor is needed.
func New(ident Identifier, meta Metadata, metadataLocation string, fsF FSysF, cat CatalogIO, opts ...Option) *Table {
	// A catalog that supports server-side scan planning implements ScanPlanner.
	var planner ScanPlanner
	if p, ok := cat.(ScanPlanner); ok {
		planner = p
	}

	t := &Table{
		identifier:       slices.Clone(ident),
		metadata:         meta,
		metadataLocation: metadataLocation,
		fsF:              fsF,
		manifestCache:    newSnapshotManifestCacheForMetadata(meta),
		cat:              cat,
		planner:          planner,
		reporter:         metrics.NopReporter{},
	}
	for _, opt := range opts {
		opt(t)
	}
	// FileIO/catalog settings are the default. Per-table saved settings
	// (including REST LoadTable overrides) take precedence when supplied.
	cacheConfig := t.savedConfig
	if len(t.scanPlanningIOProps) > 0 {
		cacheConfig = maps.Clone(t.scanPlanningIOProps)
		maps.Copy(cacheConfig, t.savedConfig)
	}
	t.manifestContentCache = newManifestContentCacheForConfig(cacheConfig)

	return t
}

func NewFromLocation(
	ctx context.Context,
	ident Identifier,
	metalocation string,
	fsysF FSysF,
	cat CatalogIO,
	opts ...Option,
) (_ *Table, err error) {
	var meta Metadata

	fsys, err := fsysF(ctx)
	if err != nil {
		return nil, err
	}
	if rf, ok := fsys.(icebergio.ReadFileIO); ok {
		data, err := rf.ReadFile(ctx, metalocation)
		if err != nil {
			return nil, err
		}

		if codec := internal.MetadataCompressionCodec(metalocation); codec != "" {
			rc, err := internal.NewMetadataDecompressor(bytes.NewReader(data), codec)
			if err != nil {
				return nil, err
			}
			defer rc.Close()

			data, err = io.ReadAll(rc)
			if err != nil {
				return nil, err
			}
		}

		if meta, err = ParseMetadataBytes(data); err != nil {
			return nil, err
		}
	} else {
		f, err := fsys.Open(ctx, metalocation)
		if err != nil {
			return nil, err
		}
		defer internal.CheckedClose(f, &err)

		var r io.Reader = f
		if codec := internal.MetadataCompressionCodec(metalocation); codec != "" {
			rc, err := internal.NewMetadataDecompressor(f, codec)
			if err != nil {
				return nil, err
			}
			defer rc.Close()

			r = rc
		}

		if meta, err = ParseMetadata(r); err != nil {
			return nil, err
		}
	}

	return New(ident, meta, metalocation, fsysF, cat, opts...), nil
}
