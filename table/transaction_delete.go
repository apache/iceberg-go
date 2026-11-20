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
	"encoding/json"
	"fmt"
	"iter"
	"maps"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute/exprs"
	"github.com/apache/iceberg-go"
	iceberginternal "github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table/dv"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"github.com/apache/iceberg-go/table/internal/substrait"
	"golang.org/x/sync/errgroup"
)

// bboxMutationFilterVisitor finds spatial predicates that are safe for file
// pruning but have no exact row-level evaluator in iceberg-go.
type bboxMutationFilterVisitor struct{}

func (bboxMutationFilterVisitor) VisitTrue() bool                { return false }
func (bboxMutationFilterVisitor) VisitFalse() bool               { return false }
func (bboxMutationFilterVisitor) VisitNot(child bool) bool       { return child }
func (bboxMutationFilterVisitor) VisitAnd(left, right bool) bool { return left || right }
func (bboxMutationFilterVisitor) VisitOr(left, right bool) bool  { return left || right }
func (bboxMutationFilterVisitor) VisitUnbound(pred iceberg.UnboundPredicate) bool {
	return isBBoxMutationPredicate(pred.Op())
}

func (bboxMutationFilterVisitor) VisitBound(pred iceberg.BoundPredicate) bool {
	return isBBoxMutationPredicate(pred.Op())
}

func isBBoxMutationPredicate(op iceberg.Operation) bool {
	return op == iceberg.OpBBoxIntersects || op == iceberg.OpBBoxNotIntersects
}

func rejectBBoxMutationFilter(filter iceberg.BooleanExpression) error {
	if filter == nil {
		return nil
	}
	hasBBox, err := iceberg.VisitExpr(filter, bboxMutationFilterVisitor{})
	if err != nil {
		return fmt.Errorf("check row mutation filter: %w", err)
	}
	if hasBBox {
		return fmt.Errorf("%w: bbox predicates are only supported for file pruning, not row-level deletes or overwrites", iceberg.ErrNotImplemented)
	}

	return nil
}

func (t *Transaction) performCopyOnWriteDeletion(ctx context.Context, operation Operation, snapshotProps iceberg.Properties, filter iceberg.BooleanExpression, caseSensitive bool, concurrency int) (*snapshotProducer, io.WriteFileIO, error) {
	if err := rejectBBoxMutationFilter(filter); err != nil {
		return nil, nil, err
	}

	meta, err := t.txnMeta()
	if err != nil {
		return nil, nil, err
	}
	fs, err := t.tbl.fsF(ctx)
	if err != nil {
		return nil, nil, err
	}
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return nil, nil, err
	}

	if _, exists := meta.props[DefaultNameMappingKey]; !exists {
		nameMapping := meta.CurrentSchema().NameMapping()
		mappingJson, err := json.Marshal(nameMapping)
		if err != nil {
			return nil, nil, err
		}
		err = t.SetProperties(iceberg.Properties{DefaultNameMappingKey: string(mappingJson)})
		if err != nil {
			return nil, nil, err
		}
	}

	commitUUID := uuid.New()
	updater := t.updateSnapshot(wfs, snapshotProps, operation).mergeOverwrite(&commitUUID, filter)
	updater.setOverwriteCaseSensitive(caseSensitive)
	updater.setManifestConcurrency(concurrency)

	filesToDelete, entriesToRewrite, err := t.classifyFilesForDeletions(ctx, fs, filter, caseSensitive, concurrency)
	if err != nil {
		return nil, nil, err
	}

	// SetProperties above may have staged a name mapping, which replaces t.meta, so re-read it.
	meta, err = t.txnMeta()
	if err != nil {
		return nil, nil, err
	}

	// Rewrites need the live deletes to drop rows already deleted, and every removed file must take its deletion vector with it.
	// DVs only exist from v3, so a v2 delete that only drops whole files skips the read.
	var (
		deletes   planningDeletes
		builtMeta Metadata
	)
	if len(entriesToRewrite) > 0 || (len(filesToDelete) > 0 && meta.formatVersion >= 3) {
		builtMeta, err = meta.Build()
		if err != nil {
			return nil, nil, fmt.Errorf("failed to build metadata: %w", err)
		}
		deletes, err = t.readPlanningDeletes(ctx, fs, builtMeta, filesToDelete, entriesToRewrite)
		if err != nil {
			return nil, nil, err
		}
	}

	for _, df := range filesToDelete {
		deletes.dvs.removeDataFile(updater, df)
	}

	var rewritten []iceberg.DataFile
	if len(entriesToRewrite) > 0 {
		rewritten, err = t.rewriteFilesWithFilter(ctx, fs, updater, builtMeta, deletes, entriesToRewrite, filter, caseSensitive, concurrency)
		if err != nil {
			return nil, nil, err
		}
	}

	// Reject the commit if a concurrent snapshot added deletes against any
	// data file this operation removes. The overwriteFiles producer only
	// checks added data files (and only under serializable isolation);
	// without this check a refresh-and-replay would swap the original file
	// for a rewrite built from the stale snapshot, dropping the concurrent
	// deletes and resurrecting their rows. Mirrors Java's copy-on-write
	// validateNoConflictingDeletes: no isolation gating. The check is
	// shared with RewriteDataFiles via rewriteValidator, so changes there
	// apply here too. A concurrent removal of one of these files is caught
	// earlier, by the retry rebuild's checkRemovedFiles (ErrCommitDiverged).
	removed := append(slices.Clip(filesToDelete), rewritten...)
	if len(removed) > 0 {
		t.addValidator(rewriteValidator(removed))
	}

	return updater, wfs, nil
}

func (t *Transaction) performMergeOnReadDeletion(ctx context.Context, snapshotProps iceberg.Properties, filter iceberg.BooleanExpression, caseSensitive bool, concurrency int) (*snapshotProducer, error) {
	if err := rejectBBoxMutationFilter(filter); err != nil {
		return nil, err
	}

	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}
	fs, err := t.tbl.fsF(ctx)
	if err != nil {
		return nil, err
	}
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return nil, err
	}

	if _, exists := meta.props[DefaultNameMappingKey]; !exists {
		nameMapping := meta.CurrentSchema().NameMapping()
		mappingJson, err := json.Marshal(nameMapping)
		if err != nil {
			return nil, err
		}
		err = t.SetProperties(iceberg.Properties{DefaultNameMappingKey: string(mappingJson)})
		if err != nil {
			return nil, err
		}
	}

	commitUUID := uuid.New()
	updater := t.updateSnapshot(wfs, snapshotProps, OpDelete).mergeOverwrite(&commitUUID, filter)
	updater.setOverwriteCaseSensitive(caseSensitive)
	updater.setManifestConcurrency(concurrency)

	filesToDelete, withPartialDeletions, err := t.classifyFilesForDeletions(ctx, fs, filter, caseSensitive, concurrency)
	if err != nil {
		return nil, err
	}

	// foldPositionDeletes is the first Parquet reader here, so apply the table's
	// reader properties (after rejecting invalid ones) before it runs.
	if len(withPartialDeletions) > 0 {
		parquetCfg, err := tblutils.ParseParquetReadConfig(meta.props)
		if err != nil {
			return nil, err
		}
		ctx = tblutils.WithParquetReadConfig(ctx, parquetCfg)
	}

	// On v3 every removed file takes its deletion vector with it, and a partially deleted file's vector is
	// merged into its replacement. A file's first vector also absorbs its v2 position deletes, which readers
	// stop applying once the file has a vector. DVs only exist from v3, so v2 skips the read.
	var (
		dvs    liveDeletionVectors
		folded foldedPositionDeletes
	)
	if meta.formatVersion >= 3 && (len(filesToDelete) > 0 || len(withPartialDeletions) > 0) {
		classified, err := t.classifyLiveDeletes(ctx, fs)
		if err != nil {
			return nil, err
		}
		if dvs, err = buildDVIndex(classified.dvEntries); err != nil {
			return nil, err
		}
		folded, err = foldPositionDeletes(ctx, fs, withPartialDeletions, classified.positionalDeleteEntries, dvs)
		if err != nil {
			return nil, err
		}
	}

	for _, df := range filesToDelete {
		dvs.removeDataFile(updater, df)
	}

	if len(withPartialDeletions) > 0 {
		partialFiles := make([]iceberg.DataFile, 0, len(withPartialDeletions))
		for _, entry := range withPartialDeletions {
			partialFiles = append(partialFiles, entry.DataFile())
		}
		referenced, err := t.writePositionDeletesForFiles(ctx, fs, updater, dvs, folded, partialFiles, filter, caseSensitive, concurrency, commitUUID)
		if err != nil {
			return nil, err
		}

		// Verify the data files these position deletes target still exist on
		// the branch head at commit time. The overwriteFiles producer only
		// validates partition-filter overlap; without this check a concurrent
		// commit that removed a referenced data file would silently orphan the
		// deletes (they would apply to rewritten data or dangle). Mirrors
		// RowDelta: collect referenced data-file paths, leave out the ones
		// staged earlier in the transaction, and run validateDataFilesExist
		// unconditionally (no isolation gating).
		referenced, err = t.headDataFiles(ctx, fs, referenced, nil)
		if err != nil {
			return nil, err
		}
		if len(referenced) > 0 {
			// A first v3 deletion vector is otherwise replayable. If a
			// concurrent writer adds a DV for the same file, replaying ours
			// would leave two live vectors and make the table unreadable.
			dvTargets := make(map[string]struct{}, len(referenced))
			if meta.formatVersion >= 3 {
				for _, ref := range referenced {
					dvTargets[ref] = struct{}{}
				}
			}
			t.addValidator(func(cc *conflictContext) error {
				if err := validateDataFilesExist(cc, referenced); err != nil {
					return err
				}

				return validateNoConcurrentDVs(cc, dvTargets, "reload the table and retry the delete")
			})
		}
	}

	return updater, nil
}

type DeleteOption func(deleteOp *deleteOperation)

type deleteOperation struct {
	caseSensitive bool
	concurrency   int
}

// WithDeleteConcurrency overwrites the default concurrency for delete operations.
// Default: runtime.GOMAXPROCS(0)
func WithDeleteConcurrency(concurrency int) DeleteOption {
	return func(op *deleteOperation) {
		if concurrency <= 0 {
			op.concurrency = runtime.GOMAXPROCS(0)

			return
		}
		op.concurrency = concurrency
	}
}

// WithDeleteCaseInsensitive changes the binding of the filter to be case insensitive instead of the
// Default: case sensitive
// Note that the sensitivity only applies to the field name and not the evaluation of the literals on string fields.
func WithDeleteCaseInsensitive() DeleteOption {
	return func(deleteOp *deleteOperation) {
		deleteOp.caseSensitive = false
	}
}

// Delete deletes records matching the provided filter.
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
func (t *Transaction) Delete(ctx context.Context, filter iceberg.BooleanExpression, snapshotProps iceberg.Properties, opts ...DeleteOption) (err error) {
	meta, err := t.txnMeta()
	if err != nil {
		return err
	}
	deleteOp := deleteOperation{
		concurrency:   runtime.GOMAXPROCS(0),
		caseSensitive: true,
	}
	for _, apply := range opts {
		apply(&deleteOp)
	}

	var updater *snapshotProducer
	writeDeleteMode := WriteDeleteModeDefault
	// Only copy on write is supported on v1 so we ignore any override to the write delete mode unless the version is
	// 2 and up
	if meta.formatVersion > 1 {
		writeDeleteMode = meta.props.Get(WriteDeleteModeKey, WriteDeleteModeDefault)
	}
	switch writeDeleteMode {
	case WriteModeCopyOnWrite:
		updater, _, err = t.performCopyOnWriteDeletion(ctx, OpDelete, snapshotProps, filter, deleteOp.caseSensitive, deleteOp.concurrency)
		if err != nil {
			return err
		}
	case WriteModeMergeOnRead:
		updater, err = t.performMergeOnReadDeletion(ctx, snapshotProps, filter, deleteOp.caseSensitive, deleteOp.concurrency)
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported write mode: '%s'", writeDeleteMode)
	}

	updates, reqs, err := updater.commit(ctx)
	if err != nil {
		return err
	}

	return t.apply(updates, reqs)
}

// classifyFilesForDeletions classifies existing data files based on the provided filter.
// Returns files to delete completely, the manifest entries of files that partially match, and any error.
// Partial matches stay entries because their sequence numbers decide which deletes apply and seed row-lineage synthesis.
func (t *Transaction) classifyFilesForDeletions(ctx context.Context, fs io.IO, filter iceberg.BooleanExpression, caseSensitive bool, concurrency int) (filesToDelete []iceberg.DataFile, filesWithPartialDeletions []iceberg.ManifestEntry, err error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, nil, err
	}

	s := t.planningSnapshot(meta)
	if s == nil {
		return nil, nil, nil
	}

	if filter == nil || filter.Equals(iceberg.AlwaysTrue{}) {
		for df, err := range s.dataFiles(ctx, fs, nil) {
			if err != nil {
				return nil, nil, err
			}
			if df.ContentType() == iceberg.EntryContentData {
				filesToDelete = append(filesToDelete, df)
			}
		}

		return filesToDelete, nil, nil
	}

	return t.classifyFilesForFilteredDeletions(ctx, fs, filter, caseSensitive, concurrency)
}

type fileClassificationTask struct {
	meta             Metadata
	partitionFilters *keyDefaultMapErr[int, iceberg.BooleanExpression]
	caseSensitive    bool
	rowFilter        iceberg.BooleanExpression
}

func newFileClassificationTask(meta Metadata, rowFilter iceberg.BooleanExpression, caseSensitive bool) *fileClassificationTask {
	classificationTask := &fileClassificationTask{
		meta:          meta,
		caseSensitive: caseSensitive,
		rowFilter:     rowFilter,
	}
	classificationTask.partitionFilters = newKeyDefaultMapWrapErr(classificationTask.buildPartitionProjection)

	return classificationTask
}

func (t *fileClassificationTask) buildManifestEvaluator(specID int) (func(iceberg.ManifestFile) (bool, error), error) {
	return buildManifestEvaluator(specID, t.meta, t.meta.CurrentSchema(), t.partitionFilters, t.caseSensitive)
}

func (t *fileClassificationTask) buildPartitionProjection(specID int) (iceberg.BooleanExpression, error) {
	return buildPartitionProjection(specID, t.meta, t.meta.CurrentSchema(), t.rowFilter, t.caseSensitive)
}

// classifyFilesForFilteredDeletions classifies files for filtered overwrite operations.
// Returns files to delete completely, the manifest entries of files that partially match, and any error.
func (t *Transaction) classifyFilesForFilteredDeletions(ctx context.Context, fs io.IO, filter iceberg.BooleanExpression, caseSensitive bool, concurrency int) (filesToDelete []iceberg.DataFile, filesWithPartialDeletes []iceberg.ManifestEntry, err error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, nil, err
	}

	schema := meta.CurrentSchema()
	builtMeta, err := meta.Build()
	if err != nil {
		return nil, nil, err
	}

	inclusiveEvaluator, err := newInclusiveMetricsEvaluator(schema, filter, caseSensitive, false)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create inclusive metrics evaluator: %w", err)
	}

	// A file is deleted as a whole only if the filter is true for all of its
	// rows. The strict evaluator treats predicates as two-valued, so NotEqual
	// and NotIn would also count rows where the filter is NULL. Evaluate the
	// negation of the rows the rewrite keeps instead, so that both paths agree.
	notTrue, err := isNotTrueExpr(filter)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build negated filter: %w", err)
	}

	strictEvaluator, err := newStrictMetricsEvaluator(schema, iceberg.NewNot(notTrue), caseSensitive, false)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create strict metrics evaluator: %w", err)
	}

	classificationTask := newFileClassificationTask(builtMeta, filter, caseSensitive)
	manifestEvaluators := newKeyDefaultMapWrapErr(classificationTask.buildManifestEvaluator)

	s := t.planningSnapshot(meta)
	var manifests []iceberg.ManifestFile
	if s != nil {
		manifests, err = s.Manifests(ctx, fs)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get manifests: %w", err)
		}
	}

	var mu sync.Mutex

	g, _ := errgroup.WithContext(ctx)
	g.SetLimit(min(concurrency, len(manifests)))

	for _, manifest := range manifests {
		g.Go(func() error {
			manifestEval, err := manifestEvaluators.Get(int(manifest.PartitionSpecID()))
			if err != nil {
				return fmt.Errorf("failed to build manifest evaluator for spec %d: %w", manifest.PartitionSpecID(), err)
			}
			match, err := manifestEval(manifest)
			if err != nil {
				return fmt.Errorf("failed to evaluate manifest %s: %w", manifest.FilePath(), err)
			}
			if !match {
				return nil
			}

			localDelete := make([]iceberg.DataFile, 0)
			localRewrite := make([]iceberg.ManifestEntry, 0)

			for entry, err := range manifest.Entries(ctx, fs, false) {
				if err != nil {
					return fmt.Errorf("failed to fetch manifest entries: %w", err)
				}
				if entry.Status() == iceberg.EntryStatusDELETED {
					continue
				}

				df := entry.DataFile()
				if df.ContentType() != iceberg.EntryContentData {
					continue
				}

				inclusive, err := inclusiveEvaluator(df)
				if err != nil {
					return fmt.Errorf("failed to evaluate data file %s with inclusive evaluator: %w", df.FilePath(), err)
				}

				if !inclusive {
					continue
				}

				strict, err := strictEvaluator(df)
				if err != nil {
					return fmt.Errorf("failed to evaluate data file %s with strict evaluator: %w", df.FilePath(), err)
				}

				if strict {
					localDelete = append(localDelete, df)
				} else {
					localRewrite = append(localRewrite, entry)
				}
			}

			if len(localDelete) > 0 || len(localRewrite) > 0 {
				mu.Lock()
				filesToDelete = append(filesToDelete, localDelete...)
				filesWithPartialDeletes = append(filesWithPartialDeletes, localRewrite...)
				mu.Unlock()
			}

			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, nil, err
	}

	return filesToDelete, filesWithPartialDeletes, nil
}

// maps a data file path to the live deletion vector that references it.
type liveDeletionVectors map[string]iceberg.ManifestEntry

// removeDataFile removes df and, as the spec requires, the deletion vector that references it.
//
// Removing a deletion vector makes the commit non-replayable (see snapshotProducer.commitManifests).
// Position and equality delete files are left alone, since they can still apply to other files.
func (dvs liveDeletionVectors) removeDataFile(updater *snapshotProducer, df iceberg.DataFile) {
	updater.deleteDataFile(df)
	if dv, ok := dvs[df.FilePath()]; ok {
		updater.removeDeletionVector(dv.DataFile())
	}
}

// planningDeletes indexes the live delete files of the planning snapshot the same way scan planning indexes them.
type planningDeletes struct {
	positional *positionalDeleteIndex
	dvs        liveDeletionVectors
	equality   *equalityDeleteIndex
}

// classifyLiveDeletes reads every live delete file of the planning snapshot and sorts it by kind.
//
// Known limitation (#2160): every live delete manifest of the snapshot is read on each call, with
// no partition pruning, so a narrow merge-on-read delete on a delete-heavy table pays for all of
// them. Copy-on-write prunes them instead; see readPlanningDeletes.
func (t *Transaction) classifyLiveDeletes(ctx context.Context, fs io.IO) (classifiedManifestEntries, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return classifiedManifestEntries{}, err
	}

	var liveDeletes []iceberg.ManifestEntry
	if s := t.planningSnapshot(meta); s != nil {
		// Skip DELETED entries: a replaced DV stays behind as one, and merging it
		// into a new DV would bring back deleted rows. See #1372.
		for entry, err := range s.entries(ctx, fs, iceberg.ManifestContentDeletes, true) {
			if err != nil {
				return classifiedManifestEntries{}, fmt.Errorf("failed to read delete manifests: %w", err)
			}
			liveDeletes = append(liveDeletes, entry)
		}
	}

	return classifyManifestEntries(liveDeletes)
}

// readPlanningDeletes reads and indexes the live delete files of the planning snapshot that can apply to the
// files a copy-on-write removes or rewrites. Copy-on-write uses it because a rewrite must apply every kind of
// delete to the rows it keeps, and a removed file must take its deletion vector with it.
//
// Delete manifests are not pruned by the row filter: with filter id=2 the rewrite keeps id=1,
// so a delete on id=1 must still be applied. They are pruned by the affected files instead; see liveDeletesForFiles.
func (t *Transaction) readPlanningDeletes(ctx context.Context, fs io.IO, builtMeta Metadata, removed []iceberg.DataFile, rewritten []iceberg.ManifestEntry) (planningDeletes, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return planningDeletes{}, err
	}

	var liveDeletes []iceberg.ManifestEntry
	if s := t.planningSnapshot(meta); s != nil {
		files := slices.Clip(removed)
		// A removed file's sequence number is not known here, so only prune by sequence number when every file is rewritten.
		var minSeq int64
		if len(removed) == 0 && len(rewritten) > 0 {
			minSeq = math.MaxInt64
		}
		for _, entry := range rewritten {
			files = append(files, entry.DataFile())
			minSeq = min(minSeq, entry.DataSequenceNumber())
		}
		if liveDeletes, err = liveDeletesForFiles(ctx, fs, s, builtMeta, files, minSeq); err != nil {
			return planningDeletes{}, err
		}
	}

	classified, err := classifyManifestEntries(liveDeletes)
	if err != nil {
		return planningDeletes{}, err
	}
	positional, err := buildPositionalDeleteIndex(classified.positionalDeleteEntries)
	if err != nil {
		return planningDeletes{}, err
	}
	dvs, err := buildDVIndex(classified.dvEntries)
	if err != nil {
		return planningDeletes{}, err
	}
	equality, err := buildEqualityDeleteIndex(classified.equalityDeleteEntries, builtMeta, meta.CurrentSchema())
	if err != nil {
		return planningDeletes{}, err
	}

	return planningDeletes{positional: positional, dvs: dvs, equality: equality}, nil
}

// liveDeletesForFiles returns the live entries of the delete manifests of snap that can hold a delete for one
// of files. A delete file applies to a data file only when both have the same spec and partition, or the delete
// file's spec is unpartitioned (spec "Scan Planning"), so a manifest is skipped when its spec is partitioned and
// its partition summaries rule out every affected partition of that spec. Every entry of a manifest has a
// sequence number at most the manifest's, and no delete applies to a data file with a higher sequence number,
// so a manifest older than minSeq is skipped too. Entries are not filtered: the delete indexes match them to
// data files.
func liveDeletesForFiles(ctx context.Context, fs io.IO, snap *Snapshot, meta Metadata, files []iceberg.DataFile, minSeq int64) ([]iceberg.ManifestEntry, error) {
	partitionsBySpec := make(map[int][]map[int]any)
	for _, f := range files {
		specID := int(f.SpecID())
		partitionsBySpec[specID] = append(partitionsBySpec[specID], dataFilePartition(f))
	}

	manifests, err := snap.Manifests(ctx, fs)
	if err != nil {
		return nil, fmt.Errorf("failed to read delete manifests: %w", err)
	}

	evaluators := make(map[int]func(iceberg.ManifestFile) (bool, error))
	var liveDeletes []iceberg.ManifestEntry
	for _, m := range manifests {
		// A manifest with neither added nor existing files holds only DELETED entries, which are skipped below.
		if m.ManifestContent() != iceberg.ManifestContentDeletes || m.SequenceNumber() < minSeq ||
			(!m.HasAddedFiles() && !m.HasExistingFiles()) {
			continue
		}

		specID := int(m.PartitionSpecID())
		spec := meta.PartitionSpecByID(specID)
		if spec != nil && !spec.IsUnpartitioned() {
			partitions, ok := partitionsBySpec[specID]
			if !ok {
				continue
			}
			eval, ok := evaluators[specID]
			if !ok {
				eval = deleteManifestEvaluator(*spec, meta.CurrentSchema(), partitions)
				evaluators[specID] = eval
			}
			if mightMatch, err := eval(m); err == nil && !mightMatch {
				continue
			}
		}

		// Skip DELETED entries: a replaced DV stays behind as one, and merging it
		// into a new DV would bring back deleted rows. See #1372.
		for entry, err := range m.Entries(ctx, fs, true) {
			if err != nil {
				return nil, fmt.Errorf("failed to read delete manifests: %w", err)
			}
			liveDeletes = append(liveDeletes, entry)
		}
	}

	return liveDeletes, nil
}

// deleteManifestEvaluator returns a manifest evaluator over the partition summaries of spec that matches the given
// partition tuples. It keeps every manifest when the tuples can't be turned into a filter, or when there are more
// than inPredicateLimit distinct tuples, since a manifest's summaries rarely rule out that many partitions.
func deleteManifestEvaluator(spec iceberg.PartitionSpec, schema *iceberg.Schema, partitions []map[int]any) func(iceberg.ManifestFile) (bool, error) {
	keepAll := func(iceberg.ManifestFile) (bool, error) { return rowsMightMatch, nil }

	filter, err := partitionTuplesFilter(spec, partitions)
	if err != nil {
		return keepAll
	}
	eval, err := newManifestEvaluator(spec, schema, filter, true)
	if err != nil {
		return keepAll
	}

	return eval
}

// partitionTuplesFilter returns a filter on the partition fields of spec that matches exactly the given
// partition tuples, or AlwaysTrue when there are more than inPredicateLimit distinct tuples.
func partitionTuplesFilter(spec iceberg.PartitionSpec, partitions []map[int]any) (iceberg.BooleanExpression, error) {
	var filter iceberg.BooleanExpression = iceberg.AlwaysFalse{}
	seen := make(map[string]struct{}, len(partitions))
	for _, partition := range partitions {
		tuple, err := tblutils.AppendPartitionTuple(nil, partition)
		if err != nil {
			return nil, err
		}
		key := string(tuple)
		if _, dup := seen[key]; dup {
			continue
		}
		if len(seen) == inPredicateLimit {
			return iceberg.AlwaysTrue{}, nil
		}
		seen[key] = struct{}{}

		var clause iceberg.BooleanExpression = iceberg.AlwaysTrue{}
		for _, field := range spec.Fields() {
			value, ok := partition[field.FieldID]
			if !ok {
				return nil, fmt.Errorf("%w: partition field %q (field id %d) is missing from partition tuple",
					iceberg.ErrInvalidArgument, field.Name, field.FieldID)
			}
			ref := iceberg.Reference(field.Name)
			if value == nil {
				clause = iceberg.NewAnd(clause, iceberg.IsNull(ref))

				continue
			}
			lit, err := tblutils.LiteralForPartitionValue(value)
			if err != nil {
				return nil, err
			}
			switch v := lit.Any().(type) {
			case float32:
				if math.IsNaN(float64(v)) {
					clause = iceberg.NewAnd(clause, iceberg.IsNaN(ref))

					continue
				}
			case float64:
				if math.IsNaN(v) {
					clause = iceberg.NewAnd(clause, iceberg.IsNaN(ref))

					continue
				}
			}
			clause = iceberg.NewAnd(clause, iceberg.LiteralPredicate(iceberg.OpEQ, ref, lit))
		}
		filter = iceberg.NewOr(filter, clause)
	}

	return filter, nil
}

// readLiveDeletionVectors returns the live deletion vectors of the planning snapshot. ReplaceDataFiles,
// ReplaceDataFilesByPath and dynamic partition overwrite use it because they only remove deletion vectors
// together with their data files, so it skips building the position and equality delete indexes and neither
// pays for them nor fails on them.
func (t *Transaction) readLiveDeletionVectors(ctx context.Context, fs io.IO) (liveDeletionVectors, error) {
	classified, err := t.classifyLiveDeletes(ctx, fs)
	if err != nil {
		return nil, err
	}

	return buildDVIndex(classified.dvEntries)
}

// PreviousDeletesLoader returns a loader for dv.NewDVWriterWithPreviousDeletes that supplies the deletes
// each data file already has in this transaction's planning snapshot. Create it on the transaction that
// commits the RowDelta.
//
// A data file with a deletion vector gets that vector, which the new one replaces. A data file without one gets
// the positions of the v2 position delete files that apply to it, since readers stop applying those once the
// file has a deletion vector. The position delete files themselves are not returned for removal: RowDelta can
// only remove deletion vectors, and leaving them is safe because readers ignore them for this file from now on.
func (t *Transaction) PreviousDeletesLoader(ctx context.Context) (dv.PreviousDeletesLoader, error) {
	fs, err := t.tbl.fsF(ctx)
	if err != nil {
		return nil, err
	}
	classified, err := t.classifyLiveDeletes(ctx, fs)
	if err != nil {
		return nil, err
	}
	dvs, err := buildDVIndex(classified.dvEntries)
	if err != nil {
		return nil, err
	}

	// Position deletes apply by sequence number and partition, so they are matched against the data file's
	// manifest entry. Tables without position deletes skip reading the data manifests.
	var (
		positional  *positionalDeleteIndex
		dataEntries map[string]iceberg.ManifestEntry
	)
	if len(classified.positionalDeleteEntries) > 0 {
		if positional, err = buildPositionalDeleteIndex(classified.positionalDeleteEntries); err != nil {
			return nil, err
		}
		if dataEntries, err = t.liveDataEntriesByPath(ctx, fs); err != nil {
			return nil, err
		}
	}

	return func(ctx context.Context, path string) (*dv.RoaringPositionBitmap, []iceberg.DataFile, error) {
		if entry, ok := dvs[path]; ok {
			bitmap, err := dv.ReadDV(ctx, fs, entry.DataFile())
			if err != nil {
				return nil, nil, fmt.Errorf("read deletion vector: %w", err)
			}

			return bitmap, []iceberg.DataFile{entry.DataFile()}, nil
		}

		dataEntry, ok := dataEntries[path]
		if !ok {
			return nil, nil, nil
		}
		folded, err := foldIndexedPositionDeletes(ctx, fs, []iceberg.ManifestEntry{dataEntry}, positional, dvs)
		if err != nil {
			return nil, nil, fmt.Errorf("read position deletes: %w", err)
		}

		return folded.seeds[path], nil, nil
	}, nil
}

// liveDataEntriesByPath maps each live data file of the planning snapshot to its manifest entry.
func (t *Transaction) liveDataEntriesByPath(ctx context.Context, fs io.IO) (map[string]iceberg.ManifestEntry, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}

	entries := make(map[string]iceberg.ManifestEntry)
	if s := t.planningSnapshot(meta); s != nil {
		for entry, err := range s.entries(ctx, fs, iceberg.ManifestContentData, true) {
			if err != nil {
				return nil, fmt.Errorf("failed to read data manifests: %w", err)
			}
			entries[entry.DataFile().FilePath()] = entry
		}
	}

	return entries, nil
}

// rewriteFilesWithFilter rewrites data files by preserving only rows that do NOT match the filter.
// Rows already removed by a delete are dropped too, since those deletes stop applying once the file is replaced.
// A file whose metrics only suggest a match but that holds no live row matching the filter is kept as it is.
// It returns the data files it replaced.
// The filter binding and substrait conversion are computed once here and reused across every file.
func (t *Transaction) rewriteFilesWithFilter(ctx context.Context, fs io.IO, updater *snapshotProducer, builtMeta Metadata, deletes planningDeletes, entries []iceberg.ManifestEntry, filter iceberg.BooleanExpression, caseSensitive bool, concurrency int) ([]iceberg.DataFile, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}

	complementFilter, err := isNotTrueExpr(filter)
	if err != nil {
		return nil, fmt.Errorf("failed to build complement filter: %w", err)
	}

	// Bind + convert the complement filter once for the whole rewrite. The
	// per-batch filter function is reused across every record batch from
	// every file in this rewrite — substrait conversion in particular is
	// non-trivial so doing it inside the iterator loop wastes work.
	postFilter, err := prepareProjectedBatchFilter(complementFilter, meta.CurrentSchema(), meta.CurrentSchema(), caseSensitive)
	if err != nil {
		return nil, err
	}

	dropCheck, err := newRewriteDropCheck(fs, builtMeta, meta, complementFilter, caseSensitive, concurrency)
	if err != nil {
		return nil, err
	}

	var rewritten []iceberg.DataFile
	for _, entry := range entries {
		task, err := fileScanTaskForDataEntry(entry, deletes.positional, deletes.dvs, deletes.equality)
		if err != nil {
			return nil, err
		}

		// The classifier only knows the filter might match from the file's metrics.
		// Rewriting a file that would lose no row would copy it unchanged.
		drops, err := dropCheck.dropsRows(ctx, task)
		if err != nil {
			return nil, fmt.Errorf("failed to check file %s for matching rows: %w", task.File.FilePath(), err)
		}
		if !drops {
			continue
		}

		// Use a separate UUID for rewrite operations to avoid filename collisions with new data files
		rewriteUUID := uuid.New()
		args := rewriteSingleFileArgs{
			fs:            fs,
			builtMeta:     builtMeta,
			task:          task,
			filter:        complementFilter,
			postFilter:    postFilter,
			caseSensitive: caseSensitive,
			commitUUID:    rewriteUUID,
			concurrency:   concurrency,
		}
		rewrittenFiles, err := t.rewriteSingleFile(ctx, args)
		if err != nil {
			return nil, fmt.Errorf("failed to rewrite file %s: %w", task.File.FilePath(), err)
		}

		deletes.dvs.removeDataFile(updater, task.File)
		rewritten = append(rewritten, task.File)
		for _, rewrittenFile := range rewrittenFiles {
			updater.appendDataFile(rewrittenFile)
		}
	}

	return rewritten, nil
}

// rewriteDropCheck tells whether rewriting a file would drop any of its rows.
// It evaluates the filter the way [Transaction.rewriteSingleFile] does for that file, so both agree on the rows that go.
// To keep the check cheap, it reads only the columns that the filter uses,
// and it skips every row group whose statistics show that none of its rows would be dropped.
type rewriteDropCheck struct {
	fs            io.IO
	builtMeta     Metadata
	formatVersion int
	schema        *iceberg.Schema
	caseSensitive bool
	concurrency   int
	// postFilter takes a batch of rows read from the file and returns only the rows that the rewrite keeps.
	// The check applies it after the scan, in the same way that a rewrite preserving row lineage filters its rows.
	postFilter func(context.Context, arrow.RecordBatch) (arrow.RecordBatch, error)
	// dropFilter matches exactly the rows that the rewrite removes.
	// It is the opposite of the filter that picks the rows to keep.
	dropFilter     iceberg.BooleanExpression
	dropProjection *iceberg.Schema
}

func newRewriteDropCheck(fs io.IO, builtMeta Metadata, meta *MetadataBuilder, complementFilter iceberg.BooleanExpression, caseSensitive bool, concurrency int) (*rewriteDropCheck, error) {
	schema := meta.CurrentSchema()
	// The survivor filter is never NULL for a row, so its negation selects exactly the rows it rejects.
	dropFilter, err := iceberg.BindExpr(schema, iceberg.NewNot(complementFilter), caseSensitive)
	if err != nil {
		return nil, fmt.Errorf("failed to bind drop filter: %w", err)
	}

	filterIDs, err := iceberg.ExtractFieldIDs(dropFilter)
	if err != nil {
		return nil, err
	}
	selected := make(map[int]iceberg.Void, len(filterIDs))
	for _, id := range filterIDs {
		selected[id] = iceberg.Void{}
	}
	dropProjection, err := iceberg.PruneColumns(schema, selected, false)
	if err != nil {
		return nil, err
	}
	dropProjection, err = readWholeColumnsForNestedDefaults(schema, dropProjection, filterIDs)
	if err != nil {
		return nil, err
	}

	// A filter that uses no column is always true or always false.
	// dropsRows answers such a filter without reading the file, so postFilter is not needed.
	var postFilter func(context.Context, arrow.RecordBatch) (arrow.RecordBatch, error)
	if len(filterIDs) > 0 {
		// PruneColumns returns a schema without the indexes that binding needs,
		// so build a new copy of it before preparing postFilter.
		dropProjection = iceberg.NewSchemaWithIdentifiers(dropProjection.ID, dropProjection.IdentifierFieldIDs(), dropProjection.Fields()...)
		postFilter, err = prepareProjectedBatchFilter(complementFilter, schema, dropProjection, caseSensitive)
		if err != nil {
			return nil, err
		}
	}

	return &rewriteDropCheck{
		fs:             fs,
		builtMeta:      builtMeta,
		formatVersion:  meta.formatVersion,
		schema:         schema,
		caseSensitive:  caseSensitive,
		concurrency:    concurrency,
		postFilter:     postFilter,
		dropFilter:     dropFilter,
		dropProjection: dropProjection,
	}, nil
}

// readWholeColumnsForNestedDefaults puts back the whole top-level column for each nested filter field that has an initial default.
//
// Such a field may be missing from an old file. Then its value is the default in rows where its parent struct is not null,
// and null in rows where the parent is null. The reader learns which parents are null only from the struct fields that the file has.
// If the projection keeps only the missing field, the reader sees no field of the parent and reads every parent as null.
// Reading the whole top-level column keeps the fields that the file has, so the default is applied to the right rows.
// Other nested filter fields still read only their own column.
func readWholeColumnsForNestedDefaults(schema, projection *iceberg.Schema, filterIDs []int) (*iceberg.Schema, error) {
	var parents map[int]int
	wholeColumns := make(map[int]iceberg.Void)
	for _, id := range filterIDs {
		field, ok := schema.FindFieldByID(id)
		if !ok || field.InitialDefault == nil {
			continue
		}
		if parents == nil {
			var err error
			if parents, err = iceberg.IndexParents(schema); err != nil {
				return nil, err
			}
		}
		top, nested := id, false
		for parent, ok := parents[top]; ok; parent, ok = parents[top] {
			top, nested = parent, true
		}
		if nested {
			wholeColumns[top] = iceberg.Void{}
		}
	}
	if len(wholeColumns) == 0 {
		return projection, nil
	}

	fields := slices.Clone(projection.Fields())
	for i, field := range fields {
		if _, ok := wholeColumns[field.ID]; ok {
			fields[i], _ = schema.FindFieldByID(field.ID)
		}
	}

	return iceberg.NewSchemaWithIdentifiers(projection.ID, projection.IdentifierFieldIDs(), fields...), nil
}

// dropsRows reports whether rewriting task's file would drop any row that its deletes leave live.
func (c *rewriteDropCheck) dropsRows(ctx context.Context, task FileScanTask) (bool, error) {
	switch {
	case c.dropFilter.Equals(iceberg.AlwaysFalse{}):
		return false, nil
	case c.dropFilter.Equals(iceberg.AlwaysTrue{}):
		// The filter references no column, so there is nothing to read; rewrite as before.
		return true, nil
	}

	if preservesRowLineage(c.formatVersion, task.File) {
		return c.postFilterDropsRows(ctx, task)
	}

	scanner := &arrowScan{
		metadata:        c.builtMeta,
		fs:              c.fs,
		scanSchema:      c.schema,
		projectedSchema: c.dropProjection,
		boundRowFilter:  c.dropFilter,
		caseSensitive:   c.caseSensitive,
		rowLimit:        1,
		concurrency:     c.concurrency,
	}

	_, records, err := scanner.GetRecords(ctx, []FileScanTask{task})
	if err != nil {
		return false, err
	}
	for rec, err := range records {
		if err != nil {
			return false, err
		}
		found := rec.NumRows() > 0
		rec.Release()
		if found {
			return true, nil
		}
	}

	return false, nil
}

// postFilterDropsRows reads the filter columns projected to the table schema, as a rewrite that preserves row lineage does,
// so type promotion and initial defaults apply before the survivor filter.
// It skips every row group whose statistics show that none of its rows would be dropped,
// because such a row group cannot change the answer.
func (c *rewriteDropCheck) postFilterDropsRows(ctx context.Context, task FileScanTask) (bool, error) {
	scanner := &arrowScan{
		metadata:        c.builtMeta,
		fs:              c.fs,
		scanSchema:      c.schema,
		projectedSchema: c.dropProjection,
		boundRowFilter:  iceberg.AlwaysTrue{},
		rowGroupFilter:  c.dropFilter,
		caseSensitive:   c.caseSensitive,
		rowLimit:        -1,
		concurrency:     c.concurrency,
	}

	_, records, err := scanner.GetRecords(ctx, []FileScanTask{task})
	if err != nil {
		return false, err
	}
	for rec, err := range records {
		if err != nil {
			return false, err
		}
		read := rec.NumRows()
		// postFilter releases rec.
		kept, err := c.postFilter(ctx, rec)
		if err != nil {
			return false, err
		}
		dropped := kept.NumRows() < read
		kept.Release()
		if dropped {
			return true, nil
		}
	}

	return false, nil
}

// prepareProjectedBatchFilter prepares filter to run on record batches that hold only the columns in projection.
//
// It binds filter to the full table schema first, and only then points the filter at the columns in projection.
// Binding straight to projection can fail. For example, if id is a required column, "id IS NULL" turns into
// false during binding, so id is not in projection, but the original filter still mentions id.
//
// The rewrite and the check for rows to drop both call this function, so they keep and drop the same rows.
func prepareProjectedBatchFilter(filter iceberg.BooleanExpression, schema, projection *iceberg.Schema, caseSensitive bool) (func(context.Context, arrow.RecordBatch) (arrow.RecordBatch, error), error) {
	bound, err := iceberg.BindExpr(schema, filter, caseSensitive)
	if err != nil {
		return nil, fmt.Errorf("failed to bind filter: %w", err)
	}
	projected, err := iceberg.TranslateColumnNames(bound, projection)
	if err != nil {
		return nil, err
	}

	return prepareBatchFilter(projected, projection, caseSensitive)
}

// preservesRowLineage reports whether a rewrite of df keeps the row lineage of its rows.
// Such a rewrite evaluates the filter after the scan, since _row_id synthesis depends on each row's original position.
func preservesRowLineage(formatVersion int, df iceberg.DataFile) bool {
	_, firstRowID, _, _, _ := iceberginternal.BorrowedDataFilePointers(df)

	return formatVersion >= 3 && firstRowID != nil
}

// isNotTrueExpr returns an expression that holds exactly for the rows where
// filter is not true, i.e. where it is false or NULL. Plain NOT(filter) is not
// enough: under three-valued logic `v = 5` is NULL when v is NULL, and so is
// NOT(v = 5), so a copy-on-write rewrite would drop rows that never matched.
//
// The result contains no NOT. A negated ordering comparison gets an is_nan
// branch, as RewriteNotExpr adds one, since NaN fails both x < 5 and x >= 5.
func isNotTrueExpr(filter iceberg.BooleanExpression) (iceberg.BooleanExpression, error) {
	res, err := iceberg.VisitExpr(filter, isNotTrueVisitor{})
	if err != nil {
		return nil, err
	}

	return res.notTrue, nil
}

// truthExprs holds two never-NULL expressions for a sub-expression e:
// notTrue holds iff e is false or NULL, notFalse holds iff e is true or NULL.
type truthExprs struct {
	notTrue, notFalse iceberg.BooleanExpression
}

type isNotTrueVisitor struct{}

func (isNotTrueVisitor) VisitTrue() truthExprs {
	return truthExprs{notTrue: iceberg.AlwaysFalse{}, notFalse: iceberg.AlwaysTrue{}}
}

func (isNotTrueVisitor) VisitFalse() truthExprs {
	return truthExprs{notTrue: iceberg.AlwaysTrue{}, notFalse: iceberg.AlwaysFalse{}}
}

func (isNotTrueVisitor) VisitNot(child truthExprs) truthExprs {
	return truthExprs{notTrue: child.notFalse, notFalse: child.notTrue}
}

func (isNotTrueVisitor) VisitAnd(left, right truthExprs) truthExprs {
	return truthExprs{
		notTrue:  iceberg.NewOr(left.notTrue, right.notTrue),
		notFalse: iceberg.NewAnd(left.notFalse, right.notFalse),
	}
}

func (isNotTrueVisitor) VisitOr(left, right truthExprs) truthExprs {
	return truthExprs{
		notTrue:  iceberg.NewAnd(left.notTrue, right.notTrue),
		notFalse: iceberg.NewOr(left.notFalse, right.notFalse),
	}
}

func (isNotTrueVisitor) VisitUnbound(pred iceberg.UnboundPredicate) truthExprs {
	negated := pred.Negate()
	switch pred.Op() {
	case iceberg.OpIsNull, iceberg.OpNotNull, iceberg.OpNotNan:
		// never evaluates to NULL
		return truthExprs{notTrue: negated, notFalse: pred}
	case iceberg.OpIsNan:
		// is_nan(NULL) is false, so NULL rows survive. The guard also covers
		// files written before the column existed, where NotNaN on the missing
		// column translates to AlwaysFalse.
		return truthExprs{notTrue: iceberg.NewOr(negated, iceberg.IsNull(pred.Term())), notFalse: pred}
	case iceberg.OpLT, iceberg.OpLTEQ, iceberg.OpGT, iceberg.OpGTEQ:
		// NaN fails both x < 5 and x >= 5. IsNaN binds to AlwaysFalse for
		// non-floating-point terms.
		negated = iceberg.NewOr(negated, iceberg.IsNaN(pred.Term()))
	}

	// Any other predicate is NULL when its term is NULL, In and NotIn
	// included, as the row filter evaluates them.
	isNull := iceberg.IsNull(pred.Term())

	return truthExprs{
		notTrue:  iceberg.NewOr(negated, isNull),
		notFalse: iceberg.NewOr(pred, isNull),
	}
}

func (isNotTrueVisitor) VisitBound(pred iceberg.BoundPredicate) truthExprs {
	panic(fmt.Errorf("%w: found already bound predicate: %s", iceberg.ErrInvalidArgument, pred))
}

// rewriteSingleFileArgs bundles the parameters for [Transaction.rewriteSingleFile]
// — there are several same-typed fields (two filter values, plus a UUID and an
// int) so positional ordering offers no compile-time order protection.
type rewriteSingleFileArgs struct {
	fs io.IO
	// builtMeta is the transaction's metadata, built once for the whole rewrite.
	builtMeta Metadata
	// task is the source file as planned by [fileScanTaskForDataEntry].
	// Its deletes must be applied, and its sequence number seeds _last_updated_sequence_number
	// for rows whose value is null in the file.
	task FileScanTask
	// filter is the per-row complement (rows that survive the rewrite).
	filter iceberg.BooleanExpression
	// postFilter is the pre-bound, pre-substrait-converted version of
	// filter. When preserveRowLineage applies it is the only place the
	// filter is evaluated; the scanner's row filter is bypassed so
	// _row_id positions stay correct.
	postFilter    func(context.Context, arrow.RecordBatch) (arrow.RecordBatch, error)
	caseSensitive bool
	commitUUID    uuid.UUID
	concurrency   int
}

// rewriteSingleFile reads a single data file, applies the filter, and writes
// new files with filtered data. See [rewriteSingleFileArgs] for parameter
// semantics.
func (t *Transaction) rewriteSingleFile(ctx context.Context, args rewriteSingleFileArgs) ([]iceberg.DataFile, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}

	// Preserve row lineage for v3 tables: include _row_id and
	// _last_updated_sequence_number in the scan projection so they are read
	// from the source file (or synthesized from file metadata when null) and
	// written explicitly into the output Parquet. The Iceberg v3 spec says
	// _last_updated_sequence_number on a data file row is the sequence
	// number of the snapshot that last *logically* updated the row — for a
	// pure CoW rewrite the surviving rows are unchanged, so they must keep
	// their original value rather than inheriting the new commit's seq.
	//
	// When preserving lineage, the row filter must NOT be applied inside the
	// scanner because _row_id synthesis depends on original file position. The
	// filter is applied post-synthesis in the record iterator instead.
	//
	// Keep the real filter available to Parquet row-group pruning while the
	// scanner's row filter stays AlwaysTrue. Pruning happens before rows are
	// materialized, so _row_id synthesis still sees the original positions of
	// every surviving row group and the post-synthesis filter remains correct.
	preserveRowLineage := preservesRowLineage(meta.formatVersion, args.task.File)
	projectedSchema := meta.CurrentSchema()
	var factoryOpts []writerFactoryOption
	var rowGroupFilter iceberg.BooleanExpression
	if preserveRowLineage {
		rowGroupFilter, err = iceberg.BindExpr(meta.CurrentSchema(), args.filter, args.caseSensitive)
		if err != nil {
			return nil, fmt.Errorf("failed to bind row-group filter: %w", err)
		}

		projectedSchema = iceberg.SchemaWithRowLineage(projectedSchema)
		factoryOpts = append(factoryOpts, withFactoryFileSchema(projectedSchema))
	}

	// When preserving row lineage, the bound scan-time filter is replaced
	// with AlwaysTrue and the rebound version inside prepareBatchFilter is
	// the one actually applied. Skip the wasted BindExpr in that case.
	scanFilter := iceberg.BooleanExpression(iceberg.AlwaysTrue{})
	if !preserveRowLineage {
		boundFilter, err := iceberg.BindExpr(meta.CurrentSchema(), args.filter, args.caseSensitive)
		if err != nil {
			return nil, fmt.Errorf("failed to bind filter: %w", err)
		}
		scanFilter = boundFilter
	}

	scanner := &arrowScan{
		metadata:        args.builtMeta,
		fs:              args.fs,
		scanSchema:      meta.CurrentSchema(),
		projectedSchema: projectedSchema,
		boundRowFilter:  scanFilter,
		rowGroupFilter:  rowGroupFilter,
		caseSensitive:   args.caseSensitive,
		rowLimit:        -1, // No limit
		concurrency:     args.concurrency,
	}

	arrowSchema, recordIter, err := scanner.GetRecords(ctx, []FileScanTask{args.task})
	if err != nil {
		return nil, fmt.Errorf("failed to get records from original file: %w", err)
	}

	// When preserving row lineage, use an Arrow schema with field IDs so that
	// recordsToDataFiles can resolve _row_id via field ID rather than the name
	// mapping (which doesn't include metadata columns).
	if preserveRowLineage {
		arrowSchema, err = SchemaToArrowSchemaWithOptions(projectedSchema, ArrowSchemaOptions{
			IncludeFieldIDs: true,
			TableProperties: args.builtMeta.Properties(),
		})
		if err != nil {
			return nil, fmt.Errorf("failed to build arrow schema with field IDs: %w", err)
		}
	}

	// Wrap the iterator to release records after consumption.
	// When preserving row lineage, also apply the (pre-bound) filter here
	// post-synthesis so _row_id positions stay correct.
	releaseIter := func(yield func(arrow.RecordBatch, error) bool) {
		for rec, err := range recordIter {
			if err != nil {
				yield(nil, err)

				return
			}

			if preserveRowLineage {
				rec, err = args.postFilter(ctx, rec)
				if err != nil {
					yield(nil, err)

					return
				}
				if rec.NumRows() == 0 {
					rec.Release()

					continue
				}
			}

			if !yield(rec, nil) {
				rec.Release()

				return
			}
			rec.Release()
		}
	}

	wfs, err := requireWriteFileIO(args.fs)
	if err != nil {
		return nil, err
	}

	var result []iceberg.DataFile
	itr := recordsToDataFiles(ctx, meta.loc, meta, recordWritingArgs{
		sc:          arrowSchema,
		itr:         releaseIter,
		fs:          wfs,
		writeUUID:   &args.commitUUID,
		factoryOpts: factoryOpts,
	})

	for df, err := range itr {
		if err != nil {
			return nil, err
		}
		result = append(result, df)
	}

	return result, nil
}

// positionDeleteWriterRecords releases each scan-owned batch after the writer
// consumes it. The v2 feeder completes before the caller reads observed paths.
func positionDeleteWriterRecords(records iter.Seq2[arrow.RecordBatch, error], observe func(arrow.RecordBatch) error) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for batch, err := range records {
			if err == nil && observe != nil {
				err = observe(batch)
			}
			if err != nil {
				if batch != nil {
					batch.Release()
				}
				yield(nil, err)

				return
			}
			more := yield(batch, nil)
			batch.Release()
			if !more {
				return
			}
		}
	}
}

func collectPositionDeletePaths(ctx context.Context, batch arrow.RecordBatch, seen map[string]struct{}, paths []string) ([]string, error) {
	column := batch.Column(0)
	values, err := tblutils.FilePathValues(column)
	if err != nil {
		return nil, err
	}
	for i := range values.Len() {
		if i%positionalDeleteCancellationCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		path, err := positionDeletePathAt(values, column, i)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[path]; !ok {
			path = strings.Clone(path)
			seen[path] = struct{}{}
			paths = append(paths, path)
		}
	}

	return paths, nil
}

func positionDeletePathAt(values arrow.TypedArray[string], column arrow.Array, i int) (string, error) {
	if !isNullPositionDeletePath(values, column, i) {
		if path := values.Value(i); path != "" {
			return path, nil
		}
	}

	return "", fmt.Errorf("%w: empty file_path in position delete", iceberg.ErrInvalidSchema)
}

func isNullPositionDeletePath(values arrow.TypedArray[string], column arrow.Array, i int) bool {
	if values.IsNull(i) {
		return true
	}
	if dict, ok := column.(*array.Dictionary); ok {
		return dict.Dictionary().IsNull(dict.GetValueIndex(i))
	}

	return false
}

// writePositionDeletesForFiles writes position-delete files for the rows in
// files that match filter, appends them to updater, and returns the distinct
// data-file paths those deletes reference, including paths in v2 delete files
// that cover more than one data file.
func (t *Transaction) writePositionDeletesForFiles(ctx context.Context, fs io.IO, updater *snapshotProducer, dvs liveDeletionVectors, folded foldedPositionDeletes, files []iceberg.DataFile, filter iceberg.BooleanExpression, caseSensitive bool, concurrency int, commitUUID uuid.UUID) ([]string, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}

	partitionContextByFilePath := make(map[string]partitionContext, len(files))
	for _, df := range files {
		partitionContextByFilePath[df.FilePath()] = partitionContext{partitionData: df.Partition(), specID: df.SpecID()}
	}

	// Read existing DVs before starting the record scan so a failed Puffin
	// read cannot strand scan workers or their Arrow buffers.
	existingDeletes := make(map[string]*dv.RoaringPositionBitmap, min(len(dvs), len(files)))
	for _, df := range files {
		path := df.FilePath()
		entry, ok := dvs[path]
		if !ok {
			continue
		}
		bitmap, err := dv.ReadDV(ctx, fs, entry.DataFile())
		if err != nil {
			return nil, fmt.Errorf("failed to read existing deletion vector for %s: %w", path, err)
		}
		existingDeletes[path] = bitmap
	}
	posDeleteRecIter, oldPositionDeletes, err := t.makePositionDeleteRecordsForFilter(ctx, fs, files, filter, caseSensitive, concurrency)
	if err != nil {
		return nil, err
	}
	// An upgraded table may still have v2 position deletes that need to be
	// carried into the first DV. The writer uses a seed only after finding
	// at least one position that it does not already cover.
	for path, bitmap := range oldPositionDeletes.bitmaps {
		if existing := existingDeletes[path]; existing != nil {
			existing.Or(bitmap)
		} else {
			existingDeletes[path] = bitmap
		}
	}

	// A v2 output can cover multiple files and omit referenced_data_file.
	// Collect its paths as the writer consumes the records.
	var streamedPathOrder []string
	var observe func(arrow.RecordBatch) error
	if meta.formatVersion < 3 {
		seenPaths := make(map[string]struct{})
		observe = func(batch arrow.RecordBatch) error {
			var err error
			streamedPathOrder, err = collectPositionDeletePaths(ctx, batch, seenPaths, streamedPathOrder)

			return err
		}
	}

	// V3 tables store deletes as deletion vectors, and the spec allows at most
	// one DV per data file. A data file being partially deleted may already
	// carry a DV from an earlier delete; those existing positions are folded
	// into the new DV (the incremental deletes) and the superseded DVs are
	// removed. Without this a second delete on the same file would write a
	// second live DV, corrupting the table (buildDVIndex rejects it).
	// dvs is empty on v2.
	// A v2 table upgraded to v3 may still have position deletes. Seed
	// those positions too: once a DV applies, readers ignore old position
	// deletes for that data file. The writer only uses a seed after finding
	// at least one position not already covered by it.
	existingDVs := make(map[string]iceberg.DataFile)
	existingDeletes := make(map[string]*dv.RoaringPositionBitmap, len(oldPositionDeletes.bitmaps)+len(dvs))
	maps.Copy(existingDeletes, oldPositionDeletes.bitmaps)
	for _, df := range files {
		entry, ok := dvs[df.FilePath()]
		if !ok {
			continue
		}
		bitmap, err := dv.ReadDV(ctx, fs, entry.DataFile())
		if err != nil {
			return nil, fmt.Errorf("failed to read existing deletion vector for %s: %w", df.FilePath(), err)
		}
		if oldPositions, ok := existingDeletes[df.FilePath()]; ok {
			bitmap.Or(oldPositions)
		}
		existingDVs[df.FilePath()] = entry.DataFile()
		existingDeletes[df.FilePath()] = bitmap
	}
	// A file without a DV starts from the positions its v2 position deletes removed. maps.Copy overwrites,
	// so this relies on foldPositionDeletes skipping files that already have a DV: their bitmap above is the
	// live one, and a seed from a shared v2 delete file would bring back rows that DV deleted.
	maps.Copy(existingDVBitmaps, folded.seeds)

	posDeleteFiles := positionDeleteRecordsToDataFiles(ctx, meta.loc, meta, partitionContextByFilePath, recordWritingArgs{
		sc:              PositionalDeleteArrowSchema,
		itr:             positionDeleteWriterRecords(posDeleteRecIter, observe),
		writeUUID:       &commitUUID,
		fs:              fs,
		existingDeletes: existingDeletes,
	})

	var referenced []string
	seen := make(map[string]struct{})
	for f, err := range posDeleteFiles {
		if err != nil {
			return nil, err
		}
		updater.appendDeleteFile(f)
		if ref := iceberginternal.BorrowedDataFileReferencedDataFile(f); ref != nil && *ref != "" {
			if _, ok := seen[*ref]; !ok {
				seen[*ref] = struct{}{}
				referenced = append(referenced, *ref)
			}
		}
	}
	if meta.formatVersion < 3 {
		for _, ref := range streamedPathOrder {
			if _, ok := seen[ref]; !ok {
				seen[ref] = struct{}{}
				referenced = append(referenced, ref)
			}
		}
	} else {
		supersedeDeletesForWrittenDVs(updater, seen, oldPositionDeletes, dvs)
	}

	return referenced, nil
}

// supersedeDeletesForWrittenDVs removes old deletes only for data files that
// received a replacement DV. File-scoped legacy deletes are folded into the
// new bitmap; shared position-delete files must remain live because another
// data file can still need them.
func supersedeDeletesForWrittenDVs(updater *snapshotProducer, replacedPaths map[string]struct{}, oldPositionDeletes *legacyPositionDeletes, oldDVs liveDeletionVectors) {
	for dataFilePath := range replacedPaths {
		for _, deleteFile := range oldPositionDeletes.fileScoped[dataFilePath] {
			updater.removeDeleteFile(deleteFile)
		}
		if entry, ok := oldDVs[dataFilePath]; ok {
			updater.removeDeletionVector(entry.DataFile())
		}
	}
	for _, f := range folded.drop {
		updater.removeDeleteFile(f)
	}

	return referenced, nil
}

// foldedPositionDeletes is what a v3 delete takes over from v2 position delete files.
type foldedPositionDeletes struct {
	// seeds maps a data file without a deletion vector to the positions its position delete files removed.
	seeds map[string]*dv.RoaringPositionBitmap
	// drop lists the file-scoped position delete files whose positions moved into a seed.
	drop []iceberg.DataFile
}

// foldPositionDeletes collects the v2 position deletes of every file in partial that has no deletion vector yet.
//
// Like Java's BaseDVFileWriter, only file-scoped delete files (one target data file) are dropped. A
// partition-scoped file can cover other data files, so it stays: readers ignore it for files with a vector
// and still apply it to the rest. Dropping is safe because every seeded file gets a vector written.
func foldPositionDeletes(ctx context.Context, fs io.IO, partial []iceberg.ManifestEntry, positional []iceberg.ManifestEntry, dvs liveDeletionVectors) (foldedPositionDeletes, error) {
	var folded foldedPositionDeletes
	if len(partial) == 0 || len(positional) == 0 {
		return folded, nil
	}
	idx, err := buildPositionalDeleteIndex(positional)
	if err != nil {
		return folded, err
	}

	return foldIndexedPositionDeletes(ctx, fs, partial, idx, dvs)
}

// foldIndexedPositionDeletes is foldPositionDeletes for an already built position delete index.
func foldIndexedPositionDeletes(ctx context.Context, fs io.IO, partial []iceberg.ManifestEntry, idx *positionalDeleteIndex, dvs liveDeletionVectors) (foldedPositionDeletes, error) {
	var folded foldedPositionDeletes

	// Gather each delete file's targets first, so a large partition-scoped file loads only the folded positions.
	folded.seeds = make(map[string]*dv.RoaringPositionBitmap)
	targets := make(map[string]map[string]struct{}) // delete file path -> target paths
	matches := make(map[string][]iceberg.DataFile)  // target path -> its delete files
	for _, entry := range partial {
		path := entry.DataFile().FilePath()
		if _, ok := dvs[path]; ok {
			continue
		}
		matched, err := idx.forDataFile(entry)
		if err != nil {
			return folded, err
		}
		matches[path] = matched
		for _, del := range matched {
			if targets[del.FilePath()] == nil {
				targets[del.FilePath()] = make(map[string]struct{})
			}
			targets[del.FilePath()][path] = struct{}{}
		}
	}

	read := make(map[string]map[string]*dv.RoaringPositionBitmap) // delete file path -> target path -> positions
	for _, entry := range partial {
		path := entry.DataFile().FilePath()
		for _, del := range matches[path] {
			bitmaps, ok := read[del.FilePath()]
			if !ok {
				var err error
				if bitmaps, err = readPositionDeleteBitmapsForPaths(ctx, fs, del, targets[del.FilePath()]); err != nil {
					return folded, fmt.Errorf("failed to read position deletes from %s: %w", del.FilePath(), err)
				}
				read[del.FilePath()] = bitmaps
			}
			bitmap, ok := bitmaps[path]
			if !ok {
				continue
			}
			if folded.seeds[path] == nil {
				folded.seeds[path] = dv.NewRoaringPositionBitmap()
			}
			folded.seeds[path].Or(bitmap)
			if referencedDataFilePath(del) == path {
				folded.drop = append(folded.drop, del)
			}
		}
	}

	return folded, nil
}

func (t *Transaction) makePositionDeleteRecordsForFilter(ctx context.Context, fs io.IO, files []iceberg.DataFile, filter iceberg.BooleanExpression, caseSensitive bool, concurrency int) (seq2 iter.Seq2[arrow.RecordBatch, error], err error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, nil, err
	}

	parquetCfg, err := tblutils.ParseParquetReadConfig(meta.props)
	if err != nil {
		return nil, err
	}
	ctx = tblutils.WithParquetReadConfig(ctx, parquetCfg)

	// Rows that existing position deletes already removed must not be deleted
	// again, so each task carries its file's position delete files from scan
	// planning, which matches them by sequence number, partition and path. The
	// scan is pinned to the snapshot files came from, so a branch transaction
	// doesn't apply main's deletes.
	scanOpts := []ScanOption{WithRowFilter(filter), WithCaseSensitive(caseSensitive)}
	if snap := t.planningSnapshot(meta); snap != nil {
		scanOpts = append(scanOpts, WithSnapshotID(snap.SnapshotID))
	}
	scan, err := t.Scan(scanOpts...)
	if err != nil {
		return nil, nil, err
	}
	// The snapshot selects files on the target branch. The mutation predicate
	// uses the current schema, which can have columns newer than that snapshot.
	scan.useSnapshotSchema = new(false)
	planned, err := scan.PlanFiles(ctx)
	if err != nil {
		return nil, nil, err
	}
	existingDeletes := make(map[string][]iceberg.DataFile, len(planned))
	for _, task := range planned {
		existingDeletes[task.File.FilePath()] = task.DeleteFiles
	}

	tasks := make([]FileScanTask, 0, len(files))
	for _, f := range files {
		tasks = append(tasks, FileScanTask{
			File:        f,
			DeleteFiles: existingDeletes[f.FilePath()],
			Start:       0,
			Length:      f.FileSizeBytes(),
		})
	}
	if meta.formatVersion == 2 {
		// Position delete files must be ordered by file path, then row position.
		slices.SortFunc(tasks, func(a, b FileScanTask) int {
			return strings.Compare(a.File.FilePath(), b.File.FilePath())
		})
	}

	boundFilter, err := iceberg.BindExpr(meta.CurrentSchema(), filter, caseSensitive)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to bind filter: %w", err)
	}

	builtMeta, err := meta.Build()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build metadata: %w", err)
	}

	filterIDs, err := iceberg.ExtractFieldIDs(boundFilter)
	if err != nil {
		return nil, nil, err
	}
	selected := make(map[int]iceberg.Void, len(filterIDs))
	for _, id := range filterIDs {
		selected[id] = iceberg.Void{}
	}
	projection, err := iceberg.PruneColumns(meta.CurrentSchema(), selected, false)
	if err != nil {
		return nil, nil, err
	}

	scanner := &arrowScan{
		metadata:        builtMeta,
		fs:              fs,
		scanSchema:      meta.CurrentSchema(),
		projectedSchema: projection,
		boundRowFilter:  boundFilter,
		caseSensitive:   caseSensitive,
		rowLimit:        -1, // No limit
		concurrency:     concurrency,
	}
	invariants, err := scanner.scanInvariants(builtMeta.Properties())
	if err != nil {
		return nil, nil, err
	}

	return func(yield func(arrow.RecordBatch, error) bool) {
		deletesPerFile, err := readAllDeleteFiles(ctx, fs, tasks, concurrency)
		if err != nil {
			// readAllDeleteFiles can return a partially-populated map alongside
			// the error if some goroutines completed before the failure.
			releasePerFilePosDeletes(deletesPerFile)
			yield(nil, err)

			return
		}

		extSet := substrait.NewExtensionSet()

		scanCtx, cancel := context.WithCancelCause(exprs.WithExtensionIDSet(ctx, extSet))
		taskChan := make(chan tblutils.Enumerated[FileScanTask], len(tasks))

		numWorkers := min(concurrency, len(tasks))
		records := make(chan enumeratedRecord, numWorkers)

		var wg sync.WaitGroup
		wg.Add(numWorkers)
		for range numWorkers {
			go func() {
				defer wg.Done()
				sink := newRecordSink(records)
				for {
					if err := sink.reserve(scanCtx); err != nil {
						return
					}
					select {
					case <-scanCtx.Done():
						return
					case task, ok := <-taskChan:
						if !ok {
							return
						}

						if err := scanner.producePosDeletesFromTask(scanCtx, task, deletesPerFile[task.Value.File.FilePath()], sink, invariants); err != nil {
							cancel(err)

							return
						}
					}
				}
			}()
		}

		go func() {
			for i, t := range tasks {
				taskChan <- tblutils.Enumerated[FileScanTask]{
					Value: t, Index: i, Last: i == len(tasks)-1,
				}
			}
			close(taskChan)

			wg.Wait()
			close(records)
		}()

		createIterator(scanCtx, uint(numWorkers), records, deletesPerFile, cancel, scanner.rowLimit)(yield)
	}, nil
}
