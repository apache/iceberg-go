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
	"context"
	"errors"
	"fmt"
	iofs "io/fs"
	"iter"
	"maps"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	iceberginternal "github.com/apache/iceberg-go/internal"
	iceio "github.com/apache/iceberg-go/io"
	tblutils "github.com/apache/iceberg-go/table/internal"
)

func compactionPlanningSnapshotID(groups []CompactionTaskGroup) (*int64, error) {
	var snapshots compactionPlanningSnapshots
	for _, group := range groups {
		for _, task := range group.Tasks {
			if err := snapshots.add(task.PlanningSnapshotID); err != nil {
				return nil, err
			}
		}
	}

	return snapshots.resolve(nil)
}

func compactionSourceFiles(groups []CompactionTaskGroup) ([]iceberg.DataFile, error) {
	var files []iceberg.DataFile
	for _, group := range groups {
		for _, task := range group.Tasks {
			if task.File == nil {
				return nil, fmt.Errorf("%w: compaction task has no data file", ErrInvalidOperation)
			}
			files = append(files, task.File)
		}
	}

	return files, nil
}

// rewriteConflictsSincePlanning records added deletes and removed data paths
// since planning. Each validation checks only the snapshots committed since
// the previous check, then applies accumulated changes to the current batch.
type rewriteConflictsSincePlanning struct {
	checkedSnapshotID *int64
	branch            string
	deletes           []addedDelete
	sourcePaths       map[string]struct{}
	removedPaths      map[string]int64
}

func (d *rewriteConflictsSincePlanning) validate(ctx context.Context, current *Table, fs iceio.IO, groups []CompactionTaskGroup) error {
	if err := d.advance(ctx, current, fs); err != nil {
		return err
	}
	if len(d.deletes) == 0 && len(d.removedPaths) == 0 {
		return nil
	}

	files, err := compactionSourceFiles(groups)
	if err != nil {
		return err
	}
	for _, file := range files {
		if snapshotID, ok := d.removedPaths[file.FilePath()]; ok {
			return rewriteSourceRemoved(snapshotID, file.FilePath())
		}
	}
	if len(d.deletes) == 0 {
		return nil
	}
	rewritten, err := newRewrittenFileSet(files)
	if err != nil {
		return err
	}
	for _, added := range d.deletes {
		if err := rewritten.conflict(added); err != nil {
			return err
		}
	}

	return nil
}

// advance records changes up to the branch head before checking a batch.
func (d *rewriteConflictsSincePlanning) advance(ctx context.Context, current *Table, fs iceio.IO) error {
	// The rewrite validator binds no filters, so case sensitivity is moot.
	head := latestSnapshotForBranch(current.metadata, d.branch)
	cc, err := newConflictContextAt(ctx, current.metadata, d.branch, head, d.checkedSnapshotID, fs, true)
	if errors.Is(err, ErrCommitDiverged) && current.snapshotHistoryRefsOnly && head != nil {
		full, loadErr := current.loadFullSnapshotHistory(ctx, errSnapshotHistoryIncompleteForRewrite, ErrCommitFailed)
		if loadErr != nil {
			return loadErr
		}
		cc, err = newConflictContextAt(ctx, full.metadata, d.branch, head, d.checkedSnapshotID, fs, true)
	}
	if err != nil {
		return err
	}
	deletes := d.deletes
	err = cc.forEachAddedEntry(iceberg.ManifestContentDeletes, func(snap Snapshot, e iceberg.ManifestEntry) error {
		added, err := newAddedDelete(snap, e.DataFile())
		if err != nil {
			return err
		}
		deletes = append(deletes, added)

		return nil
	})
	if err != nil {
		return err
	}
	if err := cc.forEachRemovedDataFile(func(snapshotID int64, path string) error {
		if _, ok := d.sourcePaths[path]; ok {
			if d.removedPaths == nil {
				d.removedPaths = make(map[string]int64)
			}
			d.removedPaths[path] = snapshotID
		}

		return nil
	}); err != nil {
		return err
	}
	d.checkedSnapshotID, d.deletes = &head.SnapshotID, deletes

	return nil
}

// RewriteResult summarizes a completed compaction.
type RewriteResult struct {
	// Table is the latest committed table when PartialProgress is enabled.
	// It is nil for an atomic rewrite until the caller commits the transaction.
	Table *Table

	// RewrittenGroups is the number of compaction groups committed.
	RewrittenGroups int

	// AddedDataFiles is the total number of new data files written.
	AddedDataFiles int

	// RemovedDataFiles is the total number of old data files replaced.
	RemovedDataFiles int

	// RemovedPositionDeleteFiles is the count of position delete files
	// removed because their referenced data file was rewritten or
	// because they were passed via
	// [RewriteDataFilesOptions.ExtraDeleteFilesToRemove].
	RemovedPositionDeleteFiles int

	// RemovedEqualityDeleteFiles is the count of equality delete files
	// removed via [RewriteDataFilesOptions.ExtraDeleteFilesToRemove].
	// The caller computes which eq-deletes are dead — typically via
	// [compaction.CollectDeadEqualityDeletesWithSpecs] — and passes the list in.
	RemovedEqualityDeleteFiles int

	// RemovedDeletionVectorFiles is the count of deletion vectors removed
	// because their referenced data file was rewritten.
	RemovedDeletionVectorFiles int

	// BytesBefore is the total size of input data files (from the compaction plan).
	BytesBefore int64

	// BytesAfter is the total size of output data files (measured from written files).
	BytesAfter int64

	// CompletedGroups contains the groups whose snapshots were committed in
	// partial-progress mode.
	CompletedGroups []CompactionGroupResult

	// FailedGroups contains groups whose batch failed with a commit conflict
	// or was rejected during validation against the planning snapshot.
	// A partial rewrite can return both completed and failed groups.
	FailedGroups []CompactionGroupFailure
}

// CompactionGroupFailure records a group that could not be committed during a
// partial-progress rewrite.
type CompactionGroupFailure struct {
	PartitionKey string
	Err          error
}

// RewriteDataFiles runs a compaction rewrite as a table-level action. Atomic
// rewrites are committed before this method returns. Partial-progress rewrites
// commit each group as they run and return the latest table through
// [RewriteResult.Table].
//
// Use [Transaction.RewriteDataFiles] when the rewrite must be staged alongside
// other updates in one transaction. Partial progress is terminal and should
// normally be invoked through this action so callers do not accidentally try
// to commit the parent transaction again.
func (t Table) RewriteDataFiles(ctx context.Context, groups []CompactionTaskGroup, opts RewriteDataFilesOptions) (*RewriteResult, error) {
	txn, err := t.NewTransactionOnBranch(MainBranch)
	if err != nil {
		return nil, err
	}

	result, err := txn.RewriteDataFiles(ctx, groups, opts)
	if err != nil || opts.PartialProgress {
		return result, err
	}

	committed, err := txn.Commit(ctx)
	if result != nil && err == nil {
		result.Table = committed
	}

	return result, err
}

// CompactionTaskGroup is a set of scan tasks in the same partition that
// should be compacted together. This bridges the compaction planner
// (table/compaction package) and the executor, avoiding a circular
// import between table and table/compaction.
//
// Use [compaction.Config.PlanCompaction] to produce groups, then convert
// [compaction.Group] → [CompactionTaskGroup] to call
// [Transaction.RewriteDataFiles] or [ExecuteCompactionGroup].
type CompactionTaskGroup struct {
	// PartitionKey is an opaque grouping key for display/logging.
	PartitionKey string

	// Tasks are the FileScanTasks to compact.
	Tasks []FileScanTask

	// TotalSizeBytes is the sum of data file sizes in this group.
	TotalSizeBytes int64
}

// CompactionGroupResult is the per-group output of a compaction
// worker: the new files written, the old files being replaced, and
// the position delete files safe to expunge in the rewrite snapshot.
//
// A distributed coordinator aggregates results from N workers and
// applies them to a [RewriteFiles] builder via [RewriteFiles.ApplyResult]
// to commit a single atomic snapshot. Each field is plain data.
// Callers serialize the
// contained DataFiles across process boundaries themselves; the
// typical pattern is to have the worker write a manifest containing
// the new files and ship the manifest path to the coordinator, which
// re-reads it.
type CompactionGroupResult struct {
	// PartitionKey mirrors [CompactionTaskGroup.PartitionKey] for
	// display/logging on the coordinator.
	PartitionKey string

	// PlanningSnapshotID records which snapshot supplied the worker's scan
	// tasks. Preserve it when transferring results to a coordinator.
	// Nil means the tasks did not carry a planning snapshot ID.
	PlanningSnapshotID *int64

	// OldDataFiles are the data files this group replaces.
	OldDataFiles []iceberg.DataFile

	// NewDataFiles are the consolidated outputs the worker wrote.
	NewDataFiles []iceberg.DataFile

	// SafePosDeletes are position-delete removal candidates from the group's
	// tasks. [RewriteFiles.Commit] checks them against surviving data files.
	SafePosDeletes []iceberg.DataFile

	// SafeDeletionVectors are deletion vectors attached to tasks in this
	// group, computed via [CollectSafeDeletionVectors]. [RewriteFiles.Commit]
	// checks that each reported vector targets a file in the rewrite.
	SafeDeletionVectors []iceberg.DataFile

	// BytesBefore is [CompactionTaskGroup.TotalSizeBytes] passed
	// through, recorded so the coordinator can roll up metrics
	// without re-reading the plan.
	BytesBefore int64

	// BytesAfter is the sum of [iceberg.DataFile.FileSizeBytes] across
	// NewDataFiles.
	BytesAfter int64

	// PreservedRowLineage reports that the worker handled v3 row lineage,
	// preserving existing values or allowing legacy rows to inherit new ones.
	// Preserve it when transferring results to a coordinator.
	PreservedRowLineage bool

	// SourceRowLineage records the effective lineage used to read each v3
	// source file, keyed by file path. Preserve it with the worker result.
	SourceRowLineage map[string]CompactionSourceRowLineage
}

// RewriteDataFilesOptions bundles the per-rewrite knobs for
// [Transaction.RewriteDataFiles].
type RewriteDataFilesOptions struct {
	// PartialProgress, when true, commits non-empty groups in durable catalog
	// batches. When false (the default), every group is staged in a single
	// atomic rewrite snapshot.
	//
	// Partial progress checks each batch for deletes committed since the
	// groups' planning snapshot, as recorded by [Scan.PlanFiles]. For manually
	// constructed tasks without a snapshot ID, plan from the transaction's
	// table so its starting snapshot is the correct validation boundary.
	PartialProgress bool

	// MaxCommits bounds the number of catalog snapshots produced in
	// partial-progress mode. Groups are batched so all groups are processed
	// while staying within this bound. Zero uses the default of 10. It has no
	// effect for atomic rewrites.
	MaxCommits int

	// MaxFailedCommits bounds failed batches in partial-progress mode: catalog
	// commit failures, and batches rejected because a delete file for one of
	// their data files was committed after the groups were planned. Zero (the
	// default) and negative values allow unlimited failures. Failures within
	// the bound are returned in RewriteResult.FailedGroups without making the
	// operation return an error. A catalog error while refreshing the table
	// after a failed batch, or a concurrent target-branch creation, deletion,
	// or branch-to-tag change detected during that refresh, stops the rewrite
	// and is returned regardless of this bound.
	MaxFailedCommits int

	// SnapshotProps are added to the rewrite snapshot's summary.
	// In partial-progress mode the same properties land on every batch
	// snapshot rather than being summed or split.
	SnapshotProps iceberg.Properties

	// ExtraDeleteFilesToRemove are delete files that are dead after
	// the rewrite and that the caller wants expunged in the same
	// snapshot. Honored only when PartialProgress is false.
	//
	// Use [compaction.CollectDeadEqualityDeletesWithSpecs] and
	// [compaction.CollectDeadPositionDeletes] to compute this list
	// from the current snapshot. If an extra also appears as a worker
	// candidate, the automatic check decides whether it can be removed.
	// Each removed file is counted once.
	ExtraDeleteFilesToRemove []iceberg.DataFile

	// GroupOptions are forwarded to every [ExecuteCompactionGroup]
	// call to tune the per-group read+write pipeline (target file
	// size, scan concurrency). See the With* helpers returning
	// [CompactionGroupOption].
	GroupOptions []CompactionGroupOption
}

// CompactionGroupOption configures a single [ExecuteCompactionGroup]
// call. Use the With* helpers to construct values.
type CompactionGroupOption func(*compactionGroupConfig)

type compactionGroupConfig struct {
	targetFileSize        int64
	scanConcurrency       int
	arrowBatchSize        int
	recordBatchBufferSize int
	parquetRowGroupLimit  int
	sortOrder             *SortOrder
	hilbert               *hilbertSpec
}

// WithCompactionTargetFileSize sets the size target for output files
// written by [ExecuteCompactionGroup]. Forwarded to [WriteRecords] as
// [WithTargetFileSize]. A non-positive value (including the zero
// default) means inherit the table's `write.target-file-size-bytes`
// property.
func WithCompactionTargetFileSize(size int64) CompactionGroupOption {
	if size <= 0 {
		return func(*compactionGroupConfig) {}
	}

	return func(c *compactionGroupConfig) {
		c.targetFileSize = size
	}
}

// WithCompactionScanConcurrency sets the scan concurrency used when
// reading the group's tasks. Forwarded to [Table.Scan] as
// [WithMaxConcurrency]. Zero (the default) means runtime.GOMAXPROCS.
// For bin-pack compaction on Parquet files with n > 1, the scan may run
// up to n workers across row groups even when the group has fewer than n
// tasks; otherwise it runs min(n, number of tasks) workers. The worker
// count multiplies the read-side term of the memory bound stated on
// [WithCompactionArrowBatchSize]. For bin-pack compaction, multiple
// workers interleave batches from different input files and Parquet row
// groups in completion order, which can widen compacted row-group
// min/max statistics and weaken pruning on naturally ordered inputs
// (such as time-ordered appends or writer-sorted files). Pass
// WithCompactionScanConcurrency(1) to preserve input order.
func WithCompactionScanConcurrency(n int) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		c.scanConcurrency = n
	}
}

// WithCompactionArrowBatchSize caps the number of rows decoded per
// Arrow record batch while reading the group's tasks, forwarded to the
// scan as [WithArrowBatchSize]. For unpartitioned and current-spec
// (clustered) bin-pack compaction groups, the record pipeline holds at
// most
//
//	(2 x workers + recordBatchBufferSize + 2) x n
//
// rows, independent of input file size, where workers is the scan's
// worker count (see [WithCompactionScanConcurrency]) and
// recordBatchBufferSize is the [WithCompactionRecordBatchBufferSize]
// value. Each scan worker holds at most one decoded batch in hand, the
// records channel buffers at most workers batches, and the clustered
// writer holds one batch while routing it, recordBatchBufferSize
// batches in its input channel and one batch while encoding. Prior-spec
// bin-pack groups use the fanout writer instead, which adds fanout
// worker queuing and a buffered rolling writer per active output
// partition. Sort and Hilbert strategies have their own memory bounds
// documented on [WithCompactionSortOrder] and
// [WithCompactionGeometryHilbertOrder]. Not covered: the Parquet
// reader's own buffers, including the raw batch it last returned, and
// delete-side memory, since positional deletes and deletion-vector
// bitmaps for the group's tasks are materialized up front and sized by
// delete volume, not by these knobs. A non-positive value keeps the
// table's read.parquet.batch-size property.
func WithCompactionArrowBatchSize(n int) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		if n > 0 {
			c.arrowBatchSize = n
		}
	}
}

// WithCompactionRecordBatchBufferSize sets the capacity, in record
// batches, of the write pipeline's per-writer input buffer, forwarded
// to [WriteRecords] as [WithRecordBatchBufferSize]. The default is 64
// batches. A non-positive value is ignored.
func WithCompactionRecordBatchBufferSize(n int) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		if n > 0 {
			c.recordBatchBufferSize = n
		}
	}
}

// WithCompactionParquetRowGroupLimit caps the rows per Parquet row
// group in the compacted output files, forwarded to [WriteRecords] as
// [WithParquetRowGroupLimit]. A non-positive value keeps the table's
// write.parquet.row-group-limit property.
func WithCompactionParquetRowGroupLimit(n int) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		if n > 0 {
			c.parquetRowGroupLimit = n
		}
	}
}

// WithCompactionSortOrder switches the group rewrite from bin-pack to
// sort: every row of the group is sorted by order before being written,
// so each output file holds a sorted, non-overlapping range of the group
// instead of one sorted run per record batch. Rows are split by the
// table's current partition spec first and each partition is sorted on
// its own.
//
// Each field sorts by its first source column, so a field whose
// transform does not preserve order (bucket, void) or that has several
// source columns only clusters rows by that column. Output files record
// order's id as sort_order_id when order is one of the table's sort
// orders (for example [Table.SortOrder]), every field is single-source,
// every field but the last is identity and the last preserves order;
// otherwise they record none.
//
// When every file of the group records order's id as its sort_order_id,
// every field of order is identity, every file was written under the
// table's current partition spec and no partition has more files than
// the scan concurrency ([WithCompactionScanConcurrency], GOMAXPROCS by
// default), the files of each partition are read as concurrent streams
// and merged. Memory then holds up to about five batches per file being
// merged rather than the whole group. A file whose rows turn out not to
// be sorted fails the group. Otherwise the whole group is held in memory
// decoded until its files are written; with the batches queued for the
// writer, that can reach about twice the group's decoded size.
//
// Rows are ordered only within a group, so files of different groups
// overlap on the sort key. Plan groups with
// [compaction.Config.MaxGroupSizeBytes] large enough to cover a
// partition, and small enough to fit in memory when its files are not
// already sorted.
// [WithCompactionArrowBatchSize] sets the rows per batch read and handed
// to the writer. An unsorted order is rejected by [ExecuteCompactionGroup].
func WithCompactionSortOrder(order SortOrder) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		c.sortOrder = &order
	}
}

type hilbertSpec struct {
	column string
	opts   []HilbertOption
}

// WithCompactionGeometryHilbertOrder switches the group rewrite from
// bin-pack to spatial clustering: the rows of the group are ordered by
// the Hilbert curve index of a top-level geometry or geography column,
// so rows close in space tend to share the same file and row group.
//
// This is not the multi-column hilbert(c1, c2) sort order of Java's
// rewrite_data_files procedure, which encodes primitive columns and
// does not accept geometry; it orders one geometry column by location.
//
// Each geometry is represented by the center of its planar XY bounding
// box and snapped to a grid of 2^bits cells per axis ([WithHilbertBits])
// over the extent of the data ([WithHilbertBounds] fixes the extent).
// Geometries are decoded as the writer's statistics decode them: ISO
// WKB and EWKB (with or without an SRID) are accepted, nested geometry
// collections are walked, and empty members are ignored. Rows with a
// null or empty geometry, or one made only of empty members, have no
// location and go last. Geography is accepted but ordered on planar
// x/y, with no antimeridian wrapping.
//
// Rows are split by the table's current partition spec first and each
// partition is ordered on its own. The whole group is held in memory
// decoded until its files are written, so plan groups with
// [compaction.Config.MaxGroupSizeBytes] large enough to cover a
// partition and small enough to fit in memory. Rows are ordered only
// within a group.
//
// Hilbert order is not an Iceberg sort order: output files record no
// sort_order_id. The option cannot be combined with
// [WithCompactionSortOrder]; [ExecuteCompactionGroup] rejects that, and
// a column that is not a geometry or geography column.
func WithCompactionGeometryHilbertOrder(column string, opts ...HilbertOption) CompactionGroupOption {
	return func(c *compactionGroupConfig) {
		c.hilbert = &hilbertSpec{column: column, opts: opts}
	}
}

// rewriteStrategy decides how a compaction group's rows are arranged
// before they are written: which rows are read in what order, and what
// the writer may assume about that order.
type rewriteStrategy interface {
	// records reads tasks with scan, deletes applied, and returns the
	// rows in the order they are to be written.
	records(ctx context.Context, scan *Scan, tasks []FileScanTask) (*arrow.Schema, iter.Seq2[arrow.RecordBatch, error], error)
	// writeOptions are added to the options the group is written with.
	writeOptions() []WriteRecordOption
}

// rewriteStrategy returns the strategy the options select: sort when a
// sort order is set, hilbert when a hilbert column is set, bin-pack
// otherwise.
func (c compactionGroupConfig) rewriteStrategy(tbl *Table) (rewriteStrategy, error) {
	if c.sortOrder == nil && c.hilbert == nil {
		return binPackStrategy{}, nil
	}
	if c.sortOrder != nil && c.hilbert != nil {
		return nil, fmt.Errorf("%w: compaction cannot combine a sort order with hilbert order", ErrInvalidOperation)
	}

	batchRows := int64(c.arrowBatchSize)
	if batchRows <= 0 {
		batchRows = int64(tbl.Properties().GetInt(tblutils.ParquetBatchSizeKey, tblutils.ParquetBatchSizeDefault))
	}

	if c.hilbert != nil {
		return newHilbertStrategy(tbl, c.hilbert.column, c.hilbert.opts, max(batchRows, 1))
	}

	return newSortStrategy(tbl, *c.sortOrder, max(batchRows, 1))
}

// binPackStrategy streams the group's rows in worker completion order
// without task-order buffering.
type binPackStrategy struct{}

func (binPackStrategy) records(ctx context.Context, scan *Scan, tasks []FileScanTask) (*arrow.Schema, iter.Seq2[arrow.RecordBatch, error], error) {
	return scan.readTasksUnordered(ctx, tasks)
}

func (binPackStrategy) writeOptions() []WriteRecordOption { return nil }

// RewriteDataFiles compacts the given groups by reading data with
// deletes applied, writing new consolidated files, and atomically
// replacing the old files. Position delete files that are fully
// applied (every referenced data file is in the rewrite set) are
// removed automatically.
//
// Cleanup beyond deletes attached to the rewrite tasks is the caller's
// responsibility: compute the dead sets with
// [compaction.CollectDeadEqualityDeletesWithSpecs] and
// [compaction.CollectDeadPositionDeletes] (against the same snapshot
// the rewrite is staged on) and pass them via
// [RewriteDataFilesOptions.ExtraDeleteFilesToRemove]. The executor
// only orchestrates the commit; it does not impose a cleanup policy.
// This split keeps the pure spec predicate in table/compaction and
// the unexported snapshot machinery in table.
//
// Use [compaction.Config.PlanCompaction] to produce the groups, then
// convert [compaction.Group] → [CompactionTaskGroup] and pass them
// here. Distributed coordinators stage worker results via
// [ExecuteCompactionGroup] and commit them via [Transaction.NewRewrite]
// + [RewriteFiles.ApplyResult] + [RewriteFiles.Commit] instead.
//
// Plan all groups from the same snapshot. Tasks from [Scan.PlanFiles] carry
// this ID so the rewrite can detect deletes committed before the transaction
// began. If supplying tasks without an ID, plan from the transaction's table.
func (t *Transaction) RewriteDataFiles(ctx context.Context, groups []CompactionTaskGroup, opts RewriteDataFilesOptions) (_ *RewriteResult, err error) {
	if opts.PartialProgress {
		return t.rewriteDataFilesPartial(ctx, groups, opts)
	}
	if len(groups) == 0 {
		if err := t.checkNotNil(); err != nil {
			return nil, err
		}
		t.mx.Lock()
		defer t.mx.Unlock()
		if _, err := t.txnMeta(); err != nil {
			return nil, err
		}

		return &RewriteResult{}, nil
	}

	_, planning, err := t.rewritePlanningTransaction()
	if err != nil {
		return nil, err
	}
	snapshotID, err := compactionPlanningSnapshotID(groups)
	if err != nil {
		return nil, err
	}
	snapshotID = planning.rewriteStartSnapshotID(snapshotID)
	checkedHead := planning.planningSnapshot(planning.meta)
	if snapshotID != nil {
		files, err := compactionSourceFiles(groups)
		if err != nil {
			return nil, err
		}
		if err := planning.validateRewriteFromSnapshot(ctx, checkedHead, snapshotID, files); err != nil {
			return nil, fmt.Errorf("validate compaction from planning snapshot: %w", err)
		}
	}

	staged, err := planning.StagedTable()
	if err != nil {
		return nil, err
	}
	if err := validateCompactionPlanLineage(ctx, staged.Table, t.branch, groups); err != nil {
		return nil, err
	}

	result := &RewriteResult{}
	rewrite := t.NewRewrite(opts.SnapshotProps)
	if checkedHead != nil {
		rewrite.validatedPlanHeadID = &checkedHead.SnapshotID
	}
	stagedDeleteFiles := make(map[string]struct{})
	var outputs []CompactionGroupResult
	defer func() {
		if err == nil || len(outputs) == 0 {
			return
		}
		fs, cleanupErr := staged.fsF(context.WithoutCancel(ctx))
		if cleanupErr == nil {
			cleanupErr = cleanupCompactionOutputs(fs, outputs)
		}
		if cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("clean up atomic rewrite outputs: %w", cleanupErr))
		}
	}()

	for _, group := range groups {
		if err := ctx.Err(); err != nil {
			return result, err
		}

		if len(group.Tasks) == 0 {
			continue
		}

		gr, err := executeCompactionGroup(ctx, staged.Table, t.branch, group, opts.GroupOptions...)
		if len(gr.NewDataFiles) > 0 {
			outputs = append(outputs, gr)
		}
		if err != nil {
			return result, err
		}

		if len(gr.OldDataFiles) == 0 && len(gr.NewDataFiles) == 0 {
			continue
		}

		rewrite.ApplyResult(gr)
		accumulateGroupMetrics(result, gr)
		for _, df := range gr.SafePosDeletes {
			stagedDeleteFiles[df.FilePath()] = struct{}{}
		}
		for _, df := range gr.SafeDeletionVectors {
			stagedDeleteFiles[df.FilePath()] = struct{}{}
		}
	}

	if result.RewrittenGroups == 0 {
		return result, nil
	}

	// Extra delete files may overlap what the groups already staged
	// (e.g. [compaction.CollectDeadPositionDeletes] output includes
	// deletes attached to rewritten tasks); ReplaceFiles rejects
	// duplicate removals, so stage each file once.
	for _, df := range opts.ExtraDeleteFilesToRemove {
		if _, ok := stagedDeleteFiles[df.FilePath()]; ok {
			continue
		}
		stagedDeleteFiles[df.FilePath()] = struct{}{}
		rewrite.DeleteFile(df)
		switch {
		case df.ContentType() == iceberg.EntryContentEqDeletes:
			result.RemovedEqualityDeleteFiles++
		case IsDeletionVector(df):
			result.RemovedDeletionVectorFiles++
		default:
			result.RemovedPositionDeleteFiles++
		}
	}

	if err := rewrite.Commit(ctx); err != nil {
		return result, fmt.Errorf("commit compaction: %w", err)
	}

	// Count only automatic delete-file removals that the coordinator kept.
	for _, df := range rewrite.autoDeleteFilesToRemove {
		if IsDeletionVector(df) {
			result.RemovedDeletionVectorFiles++
		} else {
			result.RemovedPositionDeleteFiles++
		}
	}

	return result, nil
}

// ExecuteCompactionGroup reads a compaction group's tasks (with
// deletes applied), writes consolidated output files via
// [WriteRecords], and collects delete-file removal candidates for the
// rewrite snapshot. It does not commit — the caller
// hands the result to a coordinator that uses [Transaction.NewRewrite]
// + [RewriteFiles.ApplyResult] + [RewriteFiles.Commit] to stage the
// atomic commit.
//
// Empty groups return a zero [CompactionGroupResult] without doing
// any I/O.
//
// Every task must represent one complete physical data file with no residual
// row filter. Compaction applies the attached deletes, then replaces each
// source file in full; partial ranges or residual filters would otherwise
// silently discard rows when the original task is replaced.
//
// On a v3 table, each task must carry its inherited data sequence number.
// Once the table has assigned row IDs, standalone workers also require the
// inherited first row ID. Use a local scan plan where the catalog allows it
// and preserve [CompactionGroupResult.SourceRowLineage] in worker results.
//
// In-process callers should prefer [Transaction.RewriteDataFiles],
// which drives this and the commit step in one call.
//
// Tunables are exposed via [CompactionGroupOption]. Bin-pack groups from
// older specs use the fanout writer to split rows by the current spec.
func ExecuteCompactionGroup(ctx context.Context, tbl *Table, group CompactionTaskGroup, opts ...CompactionGroupOption) (CompactionGroupResult, error) {
	return executeCompactionGroup(ctx, tbl, "", group, opts...)
}

func executeCompactionGroup(ctx context.Context, tbl *Table, branch string, group CompactionTaskGroup, opts ...CompactionGroupOption) (CompactionGroupResult, error) {
	if len(group.Tasks) == 0 {
		return CompactionGroupResult{PartitionKey: group.PartitionKey}, nil
	}

	seenFiles := make(map[string]struct{}, len(group.Tasks))
	var planningSnapshots compactionPlanningSnapshots
	for _, task := range group.Tasks {
		if task.File == nil {
			return CompactionGroupResult{}, fmt.Errorf("%w: compaction task has no data file", ErrInvalidOperation)
		}
		path := task.File.FilePath()
		if _, ok := seenFiles[path]; ok {
			return CompactionGroupResult{}, fmt.Errorf("%w: compaction group contains duplicate data file %q", ErrInvalidOperation, path)
		}
		seenFiles[path] = struct{}{}

		fileSize := task.File.FileSizeBytes()
		if task.Start != 0 || task.Length < 0 || (task.Length > 0 && task.Length != fileSize) {
			return CompactionGroupResult{}, fmt.Errorf("%w: compaction task for %q must cover the whole data file", ErrInvalidOperation, path)
		}
		if task.Residual != nil && !task.Residual.Equals(iceberg.AlwaysTrue{}) {
			return CompactionGroupResult{}, fmt.Errorf("%w: compaction task for %q has a residual row filter", ErrInvalidOperation, path)
		}
		if err := planningSnapshots.add(task.PlanningSnapshotID); err != nil {
			return CompactionGroupResult{}, err
		}
	}
	snapshotID, err := planningSnapshots.resolve(nil)
	if err != nil {
		return CompactionGroupResult{}, err
	}

	cfg := compactionGroupConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}

	strategy, err := cfg.rewriteStrategy(tbl)
	if err != nil {
		return CompactionGroupResult{}, fmt.Errorf("compaction group %q: %w", group.PartitionKey, err)
	}
	binPack, isBinPack := strategy.(binPackStrategy)
	if isBinPack {
		if err := binPack.validatePartition(group.Tasks); err != nil {
			return CompactionGroupResult{}, err
		}
	}

	var scanOpts []ScanOption
	if cfg.scanConcurrency > 0 {
		scanOpts = append(scanOpts, WithMaxConcurrency(cfg.scanConcurrency))
	}
	if cfg.arrowBatchSize > 0 {
		scanOpts = append(scanOpts, WithArrowBatchSize(cfg.arrowBatchSize))
	}

	if err := validateCompactionRowLineage(tbl.metadata, branch, group.Tasks); err != nil {
		return CompactionGroupResult{}, err
	}
	isV3 := tbl.metadata.FormatVersion() >= 3
	// Before the first v3 snapshot on a branch, both lineage columns are
	// null. Omit them so rewritten legacy rows inherit the output file's
	// first row ID and sequence number. Validation above rejects mixed groups.
	preserveLineage := isV3 && group.Tasks[0].FirstRowID != nil
	if preserveLineage {
		scanOpts = append(scanOpts, WithRowLineage())
	}

	arrowSchema, records, err := strategy.records(ctx, tbl.Scan(scanOpts...), group.Tasks)
	if err != nil {
		return CompactionGroupResult{}, fmt.Errorf("read tasks for compaction group %q: %w", group.PartitionKey, err)
	}

	// A prior spec's partition can split into several current partitions.
	// Sort and Hilbert cluster by the current spec before writing.
	var writeOpts []WriteRecordOption
	currentSpec := tbl.Spec()
	if !isBinPack || int(group.Tasks[0].File.SpecID()) == currentSpec.ID() {
		writeOpts = append(writeOpts, WithClusteredWrite())
	}
	if cfg.targetFileSize > 0 {
		writeOpts = append(writeOpts, WithTargetFileSize(cfg.targetFileSize))
	}
	if cfg.recordBatchBufferSize > 0 {
		writeOpts = append(writeOpts, WithRecordBatchBufferSize(cfg.recordBatchBufferSize))
	}
	if cfg.parquetRowGroupLimit > 0 {
		writeOpts = append(writeOpts, WithParquetRowGroupLimit(cfg.parquetRowGroupLimit))
	}
	if preserveLineage {
		// Rebuild the arrow schema from the projected iceberg schema so the
		// reserved row-lineage field IDs (_row_id, _last_updated_sequence_number)
		// are attached as Arrow field metadata. ArrowSchemaToIceberg prefers
		// embedded field IDs when present and otherwise falls back to the
		// table's name mapping — which doesn't (and cannot) contain the
		// reserved metadata column names, so the fallback path panics.
		projectedSchema := iceberg.SchemaWithRowLineage(tbl.Schema())
		arrowSchema, err = SchemaToArrowSchemaWithOptions(projectedSchema, ArrowSchemaOptions{
			IncludeFieldIDs: true,
			TableProperties: tbl.Metadata().Properties(),
		})
		if err != nil {
			return CompactionGroupResult{}, fmt.Errorf("build arrow schema for lineage write in group %q: %w", group.PartitionKey, err)
		}
		writeOpts = append(writeOpts, WithPreserveRowLineage(projectedSchema))
	}
	writeOpts = append(writeOpts, strategy.writeOptions()...)

	var (
		newFiles   []iceberg.DataFile
		bytesAfter int64
	)
	for df, err := range WriteRecords(ctx, tbl, arrowSchema, records, writeOpts...) {
		if err != nil {
			return CompactionGroupResult{
				PartitionKey: group.PartitionKey,
				NewDataFiles: newFiles,
				BytesAfter:   bytesAfter,
			}, fmt.Errorf("write compacted files for group %q: %w", group.PartitionKey, err)
		}
		newFiles = append(newFiles, df)
		bytesAfter += df.FileSizeBytes()
	}

	oldFiles := make([]iceberg.DataFile, 0, len(group.Tasks))
	var sourceLineage map[string]CompactionSourceRowLineage
	if isV3 {
		sourceLineage = make(map[string]CompactionSourceRowLineage, len(group.Tasks))
	}
	for _, task := range group.Tasks {
		oldFiles = append(oldFiles, task.File)
		if isV3 {
			lineage := CompactionSourceRowLineage{DataSequenceNumber: *task.DataSequenceNumber}
			if task.FirstRowID != nil {
				lineage.FirstRowID = new(*task.FirstRowID)
			}
			sourceLineage[task.File.FilePath()] = lineage
		}
	}

	return CompactionGroupResult{
		PartitionKey:        group.PartitionKey,
		PlanningSnapshotID:  snapshotID,
		OldDataFiles:        oldFiles,
		NewDataFiles:        newFiles,
		SafePosDeletes:      CollectSafePositionDeletes(group.Tasks),
		SafeDeletionVectors: CollectSafeDeletionVectors(group.Tasks),
		BytesBefore:         group.TotalSizeBytes,
		BytesAfter:          bytesAfter,
		PreservedRowLineage: isV3,
		SourceRowLineage:    sourceLineage,
	}, nil
}

// rewriteDataFilesPartial executes groups and commits them in durable batches.
// A batch is the atomic unit for both the MaxCommits bound and delete cleanup:
// classic position deletes are rechecked against the union of every old data
// file in the batch before they are removed. A later batch can fail without
// rolling back snapshots already committed for earlier batches. Each batch is
// also checked against every delete committed since the groups were planned,
// since an earlier batch's retry or post-conflict refresh can make those
// snapshots part of its base.
func (t *Transaction) rewriteDataFilesPartial(ctx context.Context, groups []CompactionTaskGroup, opts RewriteDataFilesOptions) (*RewriteResult, error) {
	if err := t.checkNotNil(); err != nil {
		return nil, err
	}
	t.mx.Lock()
	defer t.mx.Unlock()

	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}
	if err := t.checkUsable(); err != nil {
		return nil, err
	}
	result := &RewriteResult{Table: t.tbl}
	if len(meta.updates) > 0 || len(t.reqs) > 0 || len(t.validators) > 0 {
		return nil, fmt.Errorf("%w: partial progress requires a fresh transaction",
			ErrInvalidOperation)
	}
	maxCommits := opts.MaxCommits
	if maxCommits == 0 {
		maxCommits = 10
	}
	if maxCommits < 0 {
		return nil, fmt.Errorf("%w: MaxCommits must be non-negative", ErrInvalidOperation)
	}
	maxFailedCommits := opts.MaxFailedCommits
	if len(groups) == 0 {
		return result, nil
	}

	pendingGroups := make([]CompactionTaskGroup, 0, len(groups))
	for _, group := range groups {
		if len(group.Tasks) > 0 {
			pendingGroups = append(pendingGroups, group)
		}
	}
	if len(pendingGroups) == 0 {
		return result, nil
	}

	// Match Iceberg's action semantics: MaxCommits is a bound on snapshots,
	// not on the number of groups processed. Distribute all groups across at
	// most MaxCommits batches.
	groupsPerCommit := (len(pendingGroups)-1)/maxCommits + 1
	props := maps.Clone(opts.SnapshotProps)
	current := t.tbl
	hasTargetBranch := t.branch != "" && t.branch != MainBranch
	targetBranch := t.branch
	if targetBranch == "" {
		targetBranch = MainBranch
	}
	_, branchExists := snapshotRefByName(current.metadata, targetBranch)
	snapshotID, err := compactionPlanningSnapshotID(pendingGroups)
	if err != nil {
		return result, err
	}
	snapshotID = t.rewriteStartSnapshotID(snapshotID)
	plannedWithoutRowIDs := planningSnapshotLacksRowIDs(current.metadata, snapshotID, latestSnapshotForBranch(current.metadata, t.branch))
	sources, err := compactionSourceFiles(pendingGroups)
	if err != nil {
		return result, err
	}
	sincePlanning := rewriteConflictsSincePlanning{
		checkedSnapshotID: snapshotID,
		branch:            t.branch,
		sourcePaths:       rewriteSourcePaths(sources),
	}
	failedCommits := 0
	var assignedLineage map[string]CompactionSourceRowLineage

	for batchStart := 0; batchStart < len(pendingGroups); batchStart += groupsPerCommit {
		if err := ctx.Err(); err != nil {
			return result, err
		}

		batchNum := batchStart/groupsPerCommit + 1
		batchEnd := min(batchStart+groupsPerCommit, len(pendingGroups))
		batchGroups := pendingGroups[batchStart:batchEnd]
		batchResults := make([]CompactionGroupResult, 0, len(batchGroups))
		rewrittenPaths := make(map[string]struct{})
		rewrittenFiles := make([]iceberg.DataFile, 0)
		fs, err := current.fsF(ctx)
		if err != nil {
			return result, fmt.Errorf("open table IO for partial rewrite batch: %w", err)
		}

		// The batch's commit validator starts at the transaction base. Check
		// history before that point as well, including changes absorbed by an
		// earlier batch's retry.
		if err := sincePlanning.validate(ctx, current, fs, batchGroups); err != nil {
			if !errors.Is(err, ErrCommitFailed) {
				if _, ok := errors.AsType[*tableUUIDChangedError](err); ok {
					t.markUnusable()

					return result, fmt.Errorf("%w: table was replaced: %w", ErrTransactionUnusable, err)
				}
				if errors.Is(err, ErrTransactionUnusable) {
					t.markUnusable()
				}

				return result, fmt.Errorf("validate partial rewrite batch %d against its planning snapshot: %w", batchNum, err)
			}

			failedCommits++
			for _, group := range batchGroups {
				result.FailedGroups = append(result.FailedGroups, CompactionGroupFailure{
					PartitionKey: group.PartitionKey,
					Err:          err,
				})
			}
			if errors.Is(err, ErrTransactionUnusable) {
				t.markUnusable()

				return result, fmt.Errorf("validate partial rewrite batch %d against its planning snapshot: %w", batchNum, err)
			}

			overLimit := maxFailedCommits > 0 && failedCommits > maxFailedCommits
			needRefresh := hasTargetBranch || (!overLimit && batchEnd < len(pendingGroups))
			refreshed, err := t.resolveFailedPartialRewriteBatch(ctx, current, targetBranch, branchExists, batchNum, err, needRefresh, overLimit, false, "reject")
			if err != nil {
				return result, err
			}
			if batchEnd < len(pendingGroups) {
				previousParent := latestSnapshotForBranch(current.metadata, t.branch)
				current = refreshed
				plannedWithoutRowIDs = plannedWithoutRowIDs || planningSnapshotLacksRowIDs(current.metadata, snapshotID, previousParent)
				assignedLineage, err = refreshAssignedLineage(ctx, current, t.branch, plannedWithoutRowIDs, pendingGroups[batchEnd:], assignedLineage)
				if err != nil {
					return result, err
				}
			}

			continue
		}

		cleanupBatch := func(cause error, extras ...CompactionGroupResult) error {
			results := batchResults
			if len(extras) > 0 {
				results = make([]CompactionGroupResult, 0, len(batchResults)+len(extras))
				results = append(results, batchResults...)
				results = append(results, extras...)
			}
			if cleanupErr := cleanupCompactionOutputs(fs, results); cleanupErr != nil {
				return errors.Join(cause, fmt.Errorf("clean up partial rewrite batch outputs: %w", cleanupErr))
			}

			return cause
		}

		for _, group := range batchGroups {
			if err := ctx.Err(); err != nil {
				return result, cleanupBatch(err)
			}

			if assignedLineage != nil {
				group, err = refreshCompactionRowIDs(group, assignedLineage)
				if err != nil {
					return result, cleanupBatch(err)
				}
			}
			gr, err := executeCompactionGroup(ctx, current, t.branch, group, opts.GroupOptions...)
			if err != nil {
				return result, cleanupBatch(err, gr)
			}

			if len(gr.OldDataFiles) == 0 && len(gr.NewDataFiles) == 0 {
				continue
			}
			batchResults = append(batchResults, gr)
			for _, df := range gr.OldDataFiles {
				if _, ok := rewrittenPaths[df.FilePath()]; ok {
					continue
				}
				rewrittenPaths[df.FilePath()] = struct{}{}
				rewrittenFiles = append(rewrittenFiles, df)
			}
		}

		if len(batchResults) == 0 {
			continue
		}

		deadPositionDeletes, err := CollectDeadPositionDeletes(
			ctx, fs, latestSnapshotForBranch(current.Metadata(), t.branch), rewrittenPaths)
		if err != nil {
			return result, cleanupBatch(fmt.Errorf("collect dead position deletes for partial rewrite batch: %w", err))
		}

		// Deletion vectors are one-to-one with their referenced data file, so
		// task-level results are sufficient. Deduplicate by reference because
		// ReplaceFiles rejects multiple DVs for one data file.
		safeDVs := make([]iceberg.DataFile, 0)
		seenDVRefs := make(map[string]struct{})
		for _, gr := range batchResults {
			for _, dv := range gr.SafeDeletionVectors {
				ref := dv.ReferencedDataFile()
				if ref == nil {
					continue
				}
				if _, ok := seenDVRefs[*ref]; ok {
					continue
				}
				seenDVRefs[*ref] = struct{}{}
				safeDVs = append(safeDVs, dv)
			}
		}
		deletesToRemove := append(deadPositionDeletes, safeDVs...)

		groupTxn, err := current.NewTransactionOnBranch(t.branch)
		if err != nil {
			return result, cleanupBatch(fmt.Errorf("create transaction for partial rewrite batch: %w", err))
		}
		newDataFiles := make([]iceberg.DataFile, 0)
		oldDataFiles := make([]iceberg.DataFile, 0, len(rewrittenFiles))
		sourceLineage := make(map[string]CompactionSourceRowLineage)
		for _, gr := range batchResults {
			oldDataFiles = append(oldDataFiles, gr.OldDataFiles...)
			newDataFiles = append(newDataFiles, gr.NewDataFiles...)
			maps.Copy(sourceLineage, gr.SourceRowLineage)
		}
		if err := groupTxn.ReplaceFiles(ctx, oldDataFiles, newDataFiles, deletesToRemove,
			props, withRewriteSemantics(), withCompactionSourceRowLineage(sourceLineage)); err != nil {
			return result, cleanupBatch(fmt.Errorf("stage partial rewrite batch: %w", err))
		}

		next, err := groupTxn.Commit(ctx)
		if err != nil {
			if next != nil {
				// A non-nil table means the catalog commit succeeded even if a
				// post-commit hook returned an error. Keep the committed state and
				// stop before planning another batch from an error-bearing result.
				recordCommittedRewriteBatch(result, next, batchResults, deadPositionDeletes, safeDVs, &current, t)

				return result, err
			}

			// Only a conflict lets the loop move on to the next batch, since each
			// batch commits through its own transaction built on the current
			// table. Any other failure stops the rewrite. It may be of unknown
			// commit state, so continuing could apply later batches on stale state.
			if !errors.Is(err, ErrCommitFailed) {
				if errors.Is(err, ErrTransactionUnusable) {
					t.markUnusable()
				} else {
					t.committed = true
				}

				return result, err
			}

			failedCommits++
			for _, gr := range batchResults {
				result.FailedGroups = append(result.FailedGroups, CompactionGroupFailure{
					PartitionKey: gr.PartitionKey,
					Err:          err,
				})
			}
			if cleanupErr := cleanupCompactionOutputs(fs, batchResults); cleanupErr != nil {
				if errors.Is(err, ErrTransactionUnusable) {
					t.markUnusable()
				}

				return result, errors.Join(err, fmt.Errorf("clean up failed partial rewrite batch outputs: %w", cleanupErr))
			}

			overLimit := maxFailedCommits > 0 && failedCommits > maxFailedCommits
			var reqErr *requirementError
			terminalChildErr := errors.Is(err, ErrTransactionUnusable) && errors.As(err, &reqErr)
			needRefresh := hasTargetBranch || (!overLimit && !terminalChildErr && batchEnd < len(pendingGroups))
			refreshed, err := t.resolveFailedPartialRewriteBatch(ctx, current, targetBranch, branchExists, batchNum, err, needRefresh, overLimit, terminalChildErr, "commit")
			if err != nil {
				return result, err
			}
			if batchEnd < len(pendingGroups) {
				previousParent := latestSnapshotForBranch(current.metadata, t.branch)
				current = refreshed
				plannedWithoutRowIDs = plannedWithoutRowIDs || planningSnapshotLacksRowIDs(current.metadata, snapshotID, previousParent)
				assignedLineage, err = refreshAssignedLineage(ctx, current, t.branch, plannedWithoutRowIDs, pendingGroups[batchEnd:], assignedLineage)
				if err != nil {
					return result, err
				}
			}

			continue
		}

		previousParent := latestSnapshotForBranch(current.metadata, t.branch)
		recordCommittedRewriteBatch(result, next, batchResults, deadPositionDeletes, safeDVs, &current, t)
		branchExists = true
		plannedWithoutRowIDs = plannedWithoutRowIDs || planningSnapshotLacksRowIDs(current.metadata, snapshotID, previousParent)
		assignedLineage, err = refreshAssignedLineage(ctx, current, t.branch, plannedWithoutRowIDs, pendingGroups[batchEnd:], assignedLineage)
		if err != nil {
			return result, err
		}
	}

	return result, nil
}

func (t *Transaction) markUnusable() {
	if !t.committed {
		t.unusable = true
	}
}

func (t *Transaction) resolveFailedPartialRewriteBatch(
	ctx context.Context,
	current *Table,
	targetBranch string,
	branchExists bool,
	batchNum int,
	batchErr error,
	needRefresh bool,
	overLimit bool,
	terminalChildErr bool,
	limitAction string,
) (*Table, error) {
	var exitErr error
	if terminalChildErr {
		exitErr = batchErr
	} else if overLimit {
		exitErr = fmt.Errorf("%s partial rewrite batch %d: %w (maximum failed commits reached)",
			limitAction, batchNum, batchErr)
	}
	exitUnusable := terminalChildErr || (overLimit && errors.Is(batchErr, ErrTransactionUnusable))

	var refreshed *Table
	if needRefresh {
		var refreshErr error
		refreshed, refreshErr = refreshPartialRewriteBase(ctx, current, targetBranch, branchExists, batchNum)
		if refreshErr != nil {
			if errors.Is(refreshErr, ErrTransactionUnusable) {
				t.markUnusable()

				return nil, refreshErr
			}
			if exitErr != nil {
				if exitUnusable {
					t.markUnusable()
				}

				return nil, errors.Join(exitErr, refreshErr)
			}

			return nil, refreshErr
		}
	}
	if exitErr != nil {
		if exitUnusable {
			t.markUnusable()
		}

		return nil, exitErr
	}

	return refreshed, nil
}

func snapshotRefByName(meta Metadata, name string) (SnapshotRef, bool) {
	if meta == nil || name == "" {
		return SnapshotRef{}, false
	}
	for refName, ref := range meta.Refs() {
		if refName == name {
			return ref, true
		}
	}

	return SnapshotRef{}, false
}

func refreshPartialRewriteBase(ctx context.Context, current *Table, branch string, branchExists bool, batchNum int) (*Table, error) {
	refreshed := *current
	fullHistory := current.snapshotHistoryFull || current.snapshotHistoryRefsOnly
	if err := refreshed.refresh(ctx, fullHistory); err != nil {
		if _, ok := errors.AsType[*tableUUIDChangedError](err); ok {
			return nil, fmt.Errorf("%w: table was replaced: %w", ErrTransactionUnusable, err)
		}

		return nil, fmt.Errorf("refresh table after failed partial rewrite batch %d: %w",
			batchNum, err)
	}
	if branch != "" {
		ref, exists := snapshotRefByName(refreshed.metadata, branch)
		if exists && ref.Type != BranchRef {
			return nil, fmt.Errorf("%w: ref %q is a %s; tags cannot be transaction targets",
				ErrTransactionUnusable, branch, ref.Type)
		}
		if !branchExists && exists {
			return nil, fmt.Errorf("%w: %w: branch %q was created concurrently during partial rewrite",
				ErrTransactionUnusable, ErrCommitFailed, branch)
		}
		if branchExists && !exists {
			return nil, fmt.Errorf("%w: %w: branch %q was deleted concurrently during partial rewrite",
				ErrTransactionUnusable, ErrCommitFailed, branch)
		}
	}

	return &refreshed, nil
}

func planningSnapshotLacksRowIDs(meta Metadata, snapshotID *int64, fallbackParent *Snapshot) bool {
	if snapshotID != nil {
		if meta == nil {
			return false
		}
		snap := meta.SnapshotByID(*snapshotID)

		return snap != nil && snap.FirstRowID == nil
	}

	return fallbackParent != nil && fallbackParent.FirstRowID == nil
}

func refreshAssignedLineage(
	ctx context.Context,
	tbl *Table,
	branch string,
	plannedWithoutRowIDs bool,
	remainingGroups []CompactionTaskGroup,
	assigned map[string]CompactionSourceRowLineage,
) (map[string]CompactionSourceRowLineage, error) {
	if assigned != nil || len(remainingGroups) == 0 || !plannedWithoutRowIDs {
		return assigned, nil
	}
	newHead := latestSnapshotForBranch(tbl.metadata, branch)
	if newHead == nil || newHead.FirstRowID == nil {
		return nil, nil
	}
	paths := make(map[string]struct{})
	for _, group := range remainingGroups {
		for _, task := range group.Tasks {
			if task.File != nil && task.FirstRowID == nil {
				paths[task.File.FilePath()] = struct{}{}
			}
		}
	}
	if len(paths) == 0 {
		return nil, nil
	}
	fs, err := tbl.fsF(ctx)
	if err != nil {
		return nil, fmt.Errorf("open table IO to read assigned first row IDs: %w", err)
	}
	lineage, err := readCompactionSourceLineage(ctx, fs, newHead, paths)
	if err != nil {
		return nil, fmt.Errorf("read first row IDs assigned by compaction: %w", err)
	}

	return lineage, nil
}

func recordCommittedRewriteBatch(
	result *RewriteResult,
	next *Table,
	batchResults []CompactionGroupResult,
	deadPositionDeletes []iceberg.DataFile,
	safeDVs []iceberg.DataFile,
	current **Table,
	txn *Transaction,
) {
	*current = next
	txn.tbl = next
	txn.committed = true
	for _, gr := range batchResults {
		accumulateGroupMetrics(result, gr)
		result.CompletedGroups = append(result.CompletedGroups, gr)
	}
	result.RemovedPositionDeleteFiles += len(deadPositionDeletes)
	result.RemovedDeletionVectorFiles += len(safeDVs)
	result.Table = next
}

func cleanupCompactionOutputs(fs iceio.IO, batchResults []CompactionGroupResult) error {
	paths := make(map[string]struct{})
	for _, result := range batchResults {
		for _, file := range result.NewDataFiles {
			paths[file.FilePath()] = struct{}{}
		}
	}

	var cleanupErr error
	for path := range paths {
		if err := fs.Remove(context.Background(), path); err != nil && !errors.Is(err, iofs.ErrNotExist) {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("remove %s: %w", path, err))
		}
	}

	return cleanupErr
}

func accumulateGroupMetrics(r *RewriteResult, gr CompactionGroupResult) {
	r.RewrittenGroups++
	r.AddedDataFiles += len(gr.NewDataFiles)
	r.RemovedDataFiles += len(gr.OldDataFiles)
	r.BytesBefore += gr.BytesBefore
	r.BytesAfter += gr.BytesAfter
}

// rewriteValidator builds a conflictValidatorFunc that rejects the
// commit if a concurrent snapshot added delete files targeting any of
// the rewritten data files — by referenced-data-file path, by
// file_path bounds, by partition overlap for partition-scoped
// pos-deletes, or (conservatively) any eq-delete during the rewrite.
// Always runs — no isolation gating, because rewrite is a structural
// operation, not a user-facing isolation choice.
func rewriteValidator(rewrittenFiles []iceberg.DataFile) conflictValidatorFunc {
	return rewriteValidatorWithReferencedDataFiles(rewrittenFiles, nil)
}

// rewriteValidatorWithReferencedDataFiles extends rewrite validation to data
// files targeted by deletion vectors added by the rewrite. Existing targets
// must remain live, and no concurrent delete may be added for them before the
// rewrite commits; otherwise the rewrite could create a duplicate DV or leave
// a position delete surviving beside the new DV.
func rewriteValidatorWithReferencedDataFiles(
	rewrittenFiles []iceberg.DataFile,
	referencedDataFilePaths []string,
) conflictValidatorFunc {
	return func(cc *conflictContext) error {
		if cc == nil {
			return nil
		}
		if err := validateDataFilesExist(cc, referencedDataFilePaths); err != nil {
			return err
		}

		return validateRewriteConflicts(cc, rewrittenFiles)
	}
}

// CollectSafePositionDeletes returns position delete files from the
// tasks as removal candidates. A delete may still apply to other data files.
// [RewriteFiles.Commit] checks those candidates against the full rewrite set
// and the staged snapshot. Coordinators using a different commit path can call
// [compaction.CollectDeadPositionDeletes] against the same snapshot and the
// complete set of rewritten data files.
func CollectSafePositionDeletes(tasks []FileScanTask) []iceberg.DataFile {
	seen := make(map[string]bool)
	var safe []iceberg.DataFile

	for _, task := range tasks {
		for _, df := range task.DeleteFiles {
			if df.ContentType() != iceberg.EntryContentPosDeletes || IsDeletionVector(df) {
				continue
			}

			path := df.FilePath()
			if seen[path] {
				continue
			}
			seen[path] = true
			safe = append(safe, df)
		}
	}

	return safe
}

// CollectSafeDeletionVectors returns the vectors that reference their task's
// data file, deduplicated by the referenced path.
func CollectSafeDeletionVectors(tasks []FileScanTask) []iceberg.DataFile {
	seen := make(map[string]struct{})
	var safe []iceberg.DataFile

	for _, task := range tasks {
		if task.File == nil {
			continue
		}
		path := task.File.FilePath()
		for _, dv := range task.DeletionVectorFiles {
			if dv == nil || !IsDeletionVector(dv) {
				continue
			}
			ref := iceberginternal.BorrowedDataFileReferencedDataFile(dv)
			if ref == nil || *ref != path {
				continue
			}
			if _, ok := seen[*ref]; ok {
				continue
			}
			seen[*ref] = struct{}{}
			safe = append(safe, dv)
		}
	}

	return safe
}
