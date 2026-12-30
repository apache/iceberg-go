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
	"maps"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
)

// RowDelta encodes a set of row-level changes to a table: new data files
// (inserts) and delete files (equality or position deletes). A delta
// that replaces a data file's deletion vector can remove the superseded
// DV via [RowDelta.RemoveDeletes]. All changes are committed atomically
// in a single snapshot.
//
// The operation type of the produced snapshot is determined automatically:
//   - Data files only → OpAppend
//   - Delete files only → OpDelete
//   - Both data and delete files → OpOverwrite
//
// This matches the semantics of Java's BaseRowDelta. It is the primary
// API for CDC/streaming workloads where INSERTs, UPDATEs, and DELETEs
// must be committed together.
//
// Client-side conflict validation runs before the commit is sent to
// the catalog:
//   - Position deletes: referenced data files must still be reachable
//     from the current branch head (validateDataFilesExist), unless
//     this delta or an operation staged before it in the transaction adds them.
//   - Data additions: on retries, reject paths added by concurrent snapshots
//     that are still live. A later concurrent deletion resolves the path.
//   - Equality deletes under write.delete.isolation-level=serializable
//     (the default): concurrent data files in the same partition(s) as
//     the equality deletes are rejected. For partitioned tables an
//     OR-of-equalities filter is built from the eq-delete files'
//     partition tuples and routed through validateAddedDataFilesMatchingFilter
//     (spec-evolution safe, manifest-summary pruning, type-aware evaluation).
//     For unpartitioned tables the check is conservative (AlwaysTrue —
//     any concurrent append is a conflict). Opt out by setting
//     write.delete.isolation-level=snapshot.
//
// The pre-flight runs before cat.CommitTable on every commit attempt.
// On the first attempt the writer's view and the catalog state are the
// same, so there are no concurrent snapshots to inspect and the checks
// against them short-circuit, while the position-delete check still
// reads the branch head; on retries doCommit refreshes the catalog state
// and the checks run against the freshly loaded branch head.
//
// Usage:
//
//	rd := tx.NewRowDelta(snapshotProps)
//	rd.AddRows(dataFile1, dataFile2)
//	rd.AddDeletes(equalityDeleteFile1)
//	err := rd.Commit(ctx)
type RowDelta struct {
	txn         *Transaction
	dataFiles   []iceberg.DataFile
	delFiles    []iceberg.DataFile
	removedDels []iceberg.DataFile
	props       iceberg.Properties
	committed   bool
}

// NewRowDelta creates a new RowDelta for committing row-level changes
// within this transaction. The provided properties are included in the
// snapshot summary.
func (t *Transaction) NewRowDelta(snapshotProps iceberg.Properties) *RowDelta {
	return &RowDelta{
		txn:   t,
		props: maps.Clone(snapshotProps),
	}
}

// AddRows adds data files containing new rows (inserts) to this RowDelta.
func (rd *RowDelta) AddRows(files ...iceberg.DataFile) *RowDelta {
	rd.dataFiles = append(rd.dataFiles, files...)

	return rd
}

// AddDeletes adds delete files (equality or position) to this RowDelta.
// Equality delete files must have ContentType == EntryContentEqDeletes
// and non-empty EqualityFieldIDs referencing valid schema columns.
// Position delete files must have ContentType == EntryContentPosDeletes.
// DVs are rejected by Commit unless the table is v3 or later.
func (rd *RowDelta) AddDeletes(files ...iceberg.DataFile) *RowDelta {
	rd.delFiles = append(rd.delFiles, files...)

	return rd
}

// RemoveDeletes marks superseded deletion vectors as removed in the
// snapshot produced by this RowDelta, mirroring Java's
// RowDelta#removeDeletes.
//
// The v3 spec allows at most one live deletion vector per data file: a
// writer adding a DV for a data file that already carries one must
// write a DV containing all of the previous DV's positions and remove
// the previous DV in the same snapshot. RemoveDeletes is the removal
// half of that contract; Commit validates that every removed DV's
// referenced data file gets a replacement DV among the files passed to
// AddDeletes, so the delta cannot silently resurrect deleted rows.
//
// Only deletion vectors (Puffin position deletes with a referenced
// data file) can be removed here. Expunging fully-applied position or
// equality delete files belongs to the rewrite path
// ([Transaction.ReplaceFiles] / [RewriteFiles]), which owns the
// data-file replacement validation that makes such removals safe.
//
// Removal identity is (file path, referenced data file): a multi-blob
// Puffin file may carry deletion vectors for several data files under
// one path, and removing one of its entries leaves the others live.
// When exactly one live entry carries the removed file's path, it is
// selected regardless of the caller copy's (possibly stale) reference;
// when several live entries share the path, the removed file's
// ReferencedDataFile selects which entry to remove, and Commit rejects
// the removal as ambiguous if it does not identify exactly one.
//
// Removal resolution is snapshot-relative, so a commit carrying
// removals is never replayed on an optimistic-concurrency conflict: if
// a concurrent writer advances the branch first, Commit's transaction
// fails with ErrCommitFailed instead of retrying, and the caller must
// reload the table and rebuild the delta against the fresh snapshot.
func (rd *RowDelta) RemoveDeletes(files ...iceberg.DataFile) *RowDelta {
	rd.removedDels = append(rd.removedDels, files...)

	return rd
}

// Commit validates and commits all accumulated row-level changes as a
// single atomic snapshot. Returns an error if there are no files to
// commit, if any file has an unexpected content type, if a removed
// deletion vector lacks a replacement or is not referenced by the
// current snapshot, if the delta would leave two live deletion vectors
// on one data file (a replacement added while the superseded live DV is not
// removed, or two added replacements for one data file), if an added data
// file path is repeated in this delta or remains live after a concurrent
// snapshot adds it during retry (ErrDuplicateDataFiles), if a position delete
// references a data file that an earlier transaction operation removed
// (ErrDataFilesMissing), or if the table format version does not support
// delete files.
// Deletes require v2 or later, DVs require v3 or later.
//
// The spec says writers need not check uniqueness at commit time, but duplicate
// live entries leave snapshot behavior undefined. Java's BaseRowDelta keeps the
// first file with the same spec ID and path; this implementation returns an
// error.
//
// With removals present the staged commit is non-replayable: an
// optimistic-concurrency conflict fails the transaction's Commit with
// ErrCommitFailed rather than refreshing and retrying (see
// RemoveDeletes).
//
// Commit is single-shot: any second call returns an error wrapping
// ErrInvalidOperation, whether or not the first call succeeded, and
// stages nothing. Reusing the builder would otherwise stage every file
// it holds a second time and register its conflict validator again.
func (rd *RowDelta) Commit(ctx context.Context) error {
	if rd.committed {
		return fmt.Errorf("%w: RowDelta.Commit already called on this builder", ErrInvalidOperation)
	}
	rd.committed = true

	base, planning, err := rd.txn.planningTransaction()
	if err != nil {
		return err
	}
	meta := planning.meta

	// A removal-only delta deliberately passes this guard: it fails
	// later in validateRemovedDeletes with the replacement-required
	// error, which tells the caller what is actually missing.
	if len(rd.dataFiles) == 0 && len(rd.delFiles) == 0 && len(rd.removedDels) == 0 {
		return errors.New("row delta must have at least one data file or delete file")
	}

	// Delete files require format version >= 2.
	if len(rd.delFiles) > 0 && meta.formatVersion < 2 {
		return fmt.Errorf("delete files require table format version >= 2, got v%d",
			meta.formatVersion)
	}

	// Deletion vectors — the only removable delete files — exist only
	// in format version >= 3.
	if len(rd.removedDels) > 0 && meta.formatVersion < 3 {
		return fmt.Errorf("removing deletion vectors requires table format version >= 3, got v%d",
			meta.formatVersion)
	}

	seenDataFilePaths := make(map[string]struct{}, len(rd.dataFiles))
	for _, f := range rd.dataFiles {
		if f.ContentType() != iceberg.EntryContentData {
			return fmt.Errorf("expected data file, got content type %s: %s",
				f.ContentType(), f.FilePath())
		}
		path := f.FilePath()
		if _, exists := seenDataFilePaths[path]; exists {
			return fmt.Errorf("%w: RowDelta adds %q more than once", ErrDuplicateDataFiles, path)
		}
		seenDataFilePaths[path] = struct{}{}
	}

	schema := meta.CurrentSchema()
	for _, f := range rd.delFiles {
		ct := f.ContentType()
		if ct != iceberg.EntryContentPosDeletes && ct != iceberg.EntryContentEqDeletes {
			return fmt.Errorf("expected delete file, got content type %s: %s",
				ct, f.FilePath())
		}

		if IsDeletionVector(f) {
			if err := validateDeletionVectorToAdd(f, meta.formatVersion, "row delta"); err != nil {
				return err
			}
		} else if ct == iceberg.EntryContentPosDeletes && meta.formatVersion >= 3 {
			return fmt.Errorf("position delete file %s must be a deletion vector for v%d table for row delta",
				f.FilePath(), meta.formatVersion)
		}

		// Equality delete files must declare which columns form the delete key,
		// and those columns must exist in the current schema.
		if ct == iceberg.EntryContentEqDeletes {
			eqIDs := f.EqualityFieldIDs()
			if len(eqIDs) == 0 {
				return fmt.Errorf("equality delete file must have non-empty EqualityFieldIDs: %s",
					f.FilePath())
			}

			if _, err := validateEqualityFieldIDs(schema, eqIDs); err != nil {
				return fmt.Errorf("invalid equality delete file %s: %w", f.FilePath(), err)
			}
		}
	}

	// A data file may carry at most one live deletion vector, so a single row
	// delta may add at most one DV per referenced data file. This must be
	// checked on every path: on the fast-append path no removals are present,
	// so validateRemovedDeletes (which also enforces it) never runs, and two
	// DVs added for a data file with no live DV yet would otherwise commit two
	// live DVs and make scans reject the table.
	if err := rd.validateAddedDeletionVectors(); err != nil {
		return err
	}

	fs, err := planning.tbl.fsF(ctx)
	if err != nil {
		return err
	}

	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return err
	}

	if err := rd.validateDeletesMatchAddedDataFiles(); err != nil {
		return err
	}

	referenced, err := planning.headDataFiles(ctx, fs, rd.referencedDataFiles(), rd.dataFiles)
	if err != nil {
		return err
	}

	op := rd.Operation()

	// Find live DVs that would be superseded by added DVs, regardless of
	// whether removals are present. If any such live DVs exist and are not
	// being removed, the commit must fail.
	replacedLive, err := rd.findReplacedLiveDVs(ctx, fs, planning, meta)
	if err != nil {
		return err
	}

	// Validate that any live DV whose referenced data file is being
	// superseded by an added DV is explicitly removed in this delta.
	if len(replacedLive) > 0 && len(rd.removedDels) == 0 {
		// No removals were registered, but there are live DVs that would
		// be superseded. Return an error with the same message format as
		// validateRemovedDeletes to guide the caller.
		live := replacedLive[0]
		ref := explicitReferencedDataFile(live)

		return fmt.Errorf("cannot add a replacement deletion vector for data file %s: live deletion vector %s is not removed by this row delta; the superseded entry must be removed in the same snapshot",
			ref, live.FilePath())
	}

	var producer *snapshotProducer
	if len(rd.removedDels) > 0 {
		// Resolve the removed files against the current snapshot's
		// delete manifests so both validation and the produced DELETED
		// entries work from the manifest's own DataFile (correct
		// content type, referenced data file, spec ID, partition, and
		// sequence numbers) rather than the caller's copy, which may
		// carry stale or forged metadata. replacedLive collects the
		// live DVs whose referenced data file this delta adds a
		// replacement for; validateRemovedDeletes checks each is
		// actually removed.
		resolvedRemovals, err := rd.resolveRemovedDeletes(ctx, fs, planning, meta)
		if err != nil {
			return err
		}

		if err := rd.validateRemovedDeletes(resolvedRemovals, replacedLive); err != nil {
			return err
		}

		// The overwrite producer knows how to drop the removed entries
		// from inherited delete manifests and to record them with
		// status DELETED in the produced snapshot. Its default
		// conflict validator (any concurrent append conflicts under
		// serializable isolation) implements overwrite semantics, not
		// row-delta semantics; RowDelta registers its own validator
		// below, so suppress the default the same way rewrites do.
		producer = newOverwriteFilesProducer(op, planning, wfs, nil, rd.props)
		producer.setSkipDefaultValidator(true)

		for _, live := range resolvedRemovals {
			producer.removeDeletionVector(live)
		}
	} else {
		producer = newFastAppendFilesProducer(op, planning, wfs, nil, rd.props)
	}

	for _, f := range rd.dataFiles {
		producer.appendDataFile(f)
	}

	for _, f := range rd.delFiles {
		producer.appendDeleteFile(f)
	}

	updates, reqs, err := producer.commit(ctx)
	if err != nil {
		return err
	}

	// Register RowDelta's pre-commit conflict validator. The underlying
	// producer contributes no conflict check of its own — fast-append's
	// validator is a no-op, and the overwrite producer's default is
	// suppressed above; RowDelta semantics (pos-delete references,
	// eq-delete predicate) require a dedicated check that
	// snapshot_producers does not know about.
	// Capture the staged file lists. Builder methods append to those lists,
	// and a later call must not change what this validator checks.
	staged := *rd
	planning.addValidator(func(cc *conflictContext) error {
		return staged.validate(cc, referenced)
	})

	return rd.txn.publishSnapshot(ctx, base, planning, updates, reqs)
}

// referencedDataFiles returns the distinct data files that this delta's
// position deletes target, named in referenced_data_file or in equal
// file_path bounds (see referencedDataFilePath). A position delete that
// covers several data files names its targets only in its file_path
// column, which is not read here, so those targets go unchecked.
func (rd *RowDelta) referencedDataFiles() []string {
	var referenced []string
	seen := make(map[string]struct{})
	for _, f := range rd.delFiles {
		if f.ContentType() != iceberg.EntryContentPosDeletes {
			continue
		}
		ref := referencedDataFilePath(f)
		if ref == "" {
			continue
		}
		if _, ok := seen[ref]; !ok {
			seen[ref] = struct{}{}
			referenced = append(referenced, ref)
		}
	}

	return referenced
}

// pathRefKey is the removal identity of a delete-manifest entry: its
// file path plus the data file its deletion vector references (""
// for delete files that record none).
type pathRefKey struct{ path, ref string }

// explicitReferencedDataFile returns df's referenced_data_file field,
// or "" when unset. Unlike referencedDataFilePath it does not fall back
// to file_path column bounds: it is used for removal identity, where a
// bounds-derived guess must not stand in for the recorded reference.
func explicitReferencedDataFile(df iceberg.DataFile) string {
	if ref := df.ReferencedDataFile(); ref != nil {
		return *ref
	}

	return ""
}

// validateRemovedDeletes enforces the DV-supersession contract against
// the RESOLVED live entries returned by resolveRemovedDeletes. The
// caller's copies are deliberately not consulted: a stale or forged
// DataFile with a real path but a wrong referenced_data_file must not
// be able to pair a removal with an unrelated replacement.
//
//   - at most one added DV may reference a given data file; two
//     replacements for one data file would commit two live DVs, which
//     the v3 spec forbids and scan planning rejects.
//   - every removed entry must be a deletion vector (a Puffin
//     pos-delete file with referenced_data_file set); other delete
//     files are removed through the rewrite path, which validates them
//     differently.
//   - every removed DV's referenced data file — as recorded by the
//     live manifest entry — must get a replacement DV among the added
//     delete files. The v3 spec requires the superseding DV to be
//     committed in the same snapshot as the removal; without a
//     replacement the delta would resurrect the rows the removed DV
//     was hiding. The replacement must contain the removed DV's
//     positions — that is the writer's responsibility, as in Java;
//     only the metadata pairing is validated here.
//   - conversely, every live DV whose referenced data file gets a
//     replacement in this delta (replacedLive) must be among the
//     removals — otherwise the commit would leave both the old and the
//     new DV live on one data file.
func (rd *RowDelta) validateRemovedDeletes(resolved, replacedLive []iceberg.DataFile) error {
	// Duplicate added DVs (two references to one data file) are already
	// rejected unconditionally by validateAddedDeletionVectors before this
	// runs; here the set only pairs removals with their replacements.
	addedDVs := make(map[string]struct{}, len(rd.delFiles))
	for _, f := range rd.delFiles {
		if ref := explicitReferencedDataFile(f); IsDeletionVector(f) && ref != "" {
			addedDVs[ref] = struct{}{}
		}
	}

	removedKeys := make(map[pathRefKey]struct{}, len(resolved))
	for _, live := range resolved {
		ref := explicitReferencedDataFile(live)
		if !IsDeletionVector(live) {
			return fmt.Errorf("only deletion vectors can be removed by a row delta, got %s file with content type %s: %s",
				live.FileFormat(), live.ContentType(), live.FilePath())
		}
		if ref == "" {
			return fmt.Errorf("cannot remove %s: the live deletion vector entry does not record a referenced data file",
				live.FilePath())
		}

		if _, ok := addedDVs[ref]; !ok {
			return fmt.Errorf("cannot remove deletion vector %s: no replacement deletion vector for data file %s in this row delta",
				live.FilePath(), ref)
		}
		removedKeys[pathRefKey{path: live.FilePath(), ref: ref}] = struct{}{}
	}

	for _, live := range replacedLive {
		key := pathRefKey{path: live.FilePath(), ref: explicitReferencedDataFile(live)}
		if _, ok := removedKeys[key]; !ok {
			return fmt.Errorf("cannot add a replacement deletion vector for data file %s: live deletion vector %s is not removed by this row delta; the superseded entry must be removed in the same snapshot",
				key.ref, key.path)
		}
	}

	return nil
}

// validateAddedDeletionVectors rejects a row delta that adds more than one
// deletion vector referencing the same data file. Two live DVs on one data
// file violate the v3 spec and make scan planning reject the table. It runs on
// every commit path; validateRemovedDeletes enforces the same rule but only
// runs when removals are present, so the fast-append path relies on this.
func (rd *RowDelta) validateAddedDeletionVectors() error {
	addedDVs := make(map[string]struct{}, len(rd.delFiles))
	for _, f := range rd.delFiles {
		if ref := explicitReferencedDataFile(f); IsDeletionVector(f) && ref != "" {
			if _, ok := addedDVs[ref]; ok {
				return fmt.Errorf("multiple added deletion vectors reference data file %s; at most one live deletion vector may exist per data file",
					ref)
			}
			addedDVs[ref] = struct{}{}
		}
	}

	return nil
}

// deletesByDataFile groups this delta's position deletes that target a
// single data file, a deletion vector or a v2 position delete that names it
// in referenced_data_file or in equal file_path bounds, by that file's path.
func (rd *RowDelta) deletesByDataFile() map[string][]iceberg.DataFile {
	byRef := make(map[string][]iceberg.DataFile)
	for _, f := range rd.delFiles {
		if f.ContentType() != iceberg.EntryContentPosDeletes {
			continue
		}
		if ref := referencedDataFilePath(f); ref != "" {
			byRef[ref] = append(byRef[ref], f)
		}
	}

	return byRef
}

// validateDeletesMatchAddedDataFiles rejects a position delete scoped to a
// data file added in the same delta when their partition spec or partition
// differ. Deletes for data files already on the branch head are checked by
// validateDataFilesExist when the transaction commits.
func (rd *RowDelta) validateDeletesMatchAddedDataFiles() error {
	byRef := rd.deletesByDataFile()
	if len(byRef) == 0 {
		return nil
	}
	for _, df := range rd.dataFiles {
		if err := validateDeletesMatchDataFile(df, byRef[df.FilePath()]); err != nil {
			return err
		}
	}

	return nil
}

// validateDeletesMatchDataFile rejects a delete in dels, each scoped to
// data, whose partition spec or partition differs from data's. The spec
// requires them to match. Scans match deletion vectors by path alone, so a
// mismatched DV would otherwise commit and be applied, and a mismatched v2
// position delete would commit a table whose scans fail.
func validateDeletesMatchDataFile(data iceberg.DataFile, dels []iceberg.DataFile) error {
	if len(dels) == 0 {
		return nil
	}
	dataKey, err := canonicalPartitionKey(data.SpecID(), dataFilePartition(data))
	if err != nil {
		return fmt.Errorf("building partition key for data file %s: %w", data.FilePath(), err)
	}
	for _, del := range dels {
		if del.SpecID() != data.SpecID() {
			return fmt.Errorf("%w: delete file %s uses partition spec %d, but its referenced data file %s uses partition spec %d; write the delete file with the data file's spec",
				ErrInvalidOperation, del.FilePath(), del.SpecID(), data.FilePath(), data.SpecID())
		}
		delKey, err := canonicalPartitionKey(del.SpecID(), dataFilePartition(del))
		if err != nil {
			return fmt.Errorf("building partition key for delete file %s: %w", del.FilePath(), err)
		}
		if delKey != dataKey {
			return fmt.Errorf("%w: delete file %s partition does not match its referenced data file %s",
				ErrInvalidOperation, del.FilePath(), data.FilePath())
		}
	}

	return nil
}

// findReplacedLiveDVs walks the current snapshot's delete manifests and
// collects all live deletion vectors whose referenced data file this delta
// adds a replacement for. This is used to enforce the v3 spec invariant
// that at most one live DV can exist per data file: if any such live DVs
// are found and they are not being explicitly removed, the commit must fail.
func (rd *RowDelta) findReplacedLiveDVs(ctx context.Context, fs iceio.IO, txn *Transaction, meta *MetadataBuilder) ([]iceberg.DataFile, error) {
	snap := txn.planningSnapshot(meta)
	if snap == nil {
		// No existing snapshot means no live DVs to worry about.
		return nil, nil
	}

	addedRefs := make(map[string]struct{}, len(rd.delFiles))
	for _, f := range rd.delFiles {
		if ref := explicitReferencedDataFile(f); IsDeletionVector(f) && ref != "" {
			addedRefs[ref] = struct{}{}
		}
	}

	// If no added DVs, there's nothing to replace.
	if len(addedRefs) == 0 {
		return nil, nil
	}

	var replacedLive []iceberg.DataFile
	for entry, err := range snap.entries(ctx, fs, iceberg.ManifestContentDeletes, true) {
		if err != nil {
			return nil, err
		}
		df := entry.DataFile()
		if ref := explicitReferencedDataFile(df); IsDeletionVector(df) && ref != "" {
			if _, ok := addedRefs[ref]; ok {
				replacedLive = append(replacedLive, df)
			}
		}
	}

	return replacedLive, nil
}

// resolveRemovedDeletes walks the current snapshot's delete manifests
// and resolves each removed file to its live manifest entry, returned
// in the order the removals were registered.
//
// Removal identity is (file path, referenced data file), not path
// alone: a multi-blob Puffin file legally carries deletion vectors for
// several data files under one path, one manifest entry each, and
// removing one blob's entry must not drop its siblings. When a single
// live entry carries the path, the caller's copy resolves to it
// regardless of its (possibly stale) metadata; when several live
// entries share the path, the caller's referenced data file selects
// among them and the removal is rejected as ambiguous if it does not
// identify exactly one. Blob offset and size are not part of the
// identity: the spec allows at most one live DV per data file, so
// (path, referenced data file) is unique among live entries, and every
// record this commit produces is built from the live entry's own
// DataFile, so stale caller-side offsets cannot corrupt the removal.
//
// A removed file that does not resolve to a live delete entry is an
// error: the producer would otherwise silently skip the removal and
// the commit would strand two live DVs on one data file. When the file
// is live on the snapshot the transaction started from, the error says
// an operation staged earlier in the transaction removed it. Two
// removals resolving to live entries that reference the same data file
// are also an error — the producer keys DV removals by referenced data
// file, so letting both through would silently drop one, and two live
// DVs on one data file is a spec violation to surface, not paper over.
// For the same reason a removal whose referenced data file matches
// more than one live entry at the path is rejected: the producer would
// tombstone every matching entry while the snapshot summary counts
// only one removal.
func (rd *RowDelta) resolveRemovedDeletes(ctx context.Context, fs iceio.IO, txn *Transaction, meta *MetadataBuilder) (resolved []iceberg.DataFile, _ error) {
	snap := txn.planningSnapshot(meta)
	if snap == nil {
		return nil, errors.New("cannot remove delete files from a table without an existing snapshot")
	}

	want := make(map[string]struct{}, len(rd.removedDels))
	for _, f := range rd.removedDels {
		want[f.FilePath()] = struct{}{}
	}

	liveByPath := make(map[string][]iceberg.DataFile, len(rd.removedDels))
	for entry, err := range snap.entries(ctx, fs, iceberg.ManifestContentDeletes, true) {
		if err != nil {
			return nil, err
		}
		df := entry.DataFile()
		if _, ok := want[df.FilePath()]; ok {
			liveByPath[df.FilePath()] = append(liveByPath[df.FilePath()], df)
		}
	}

	seenKeys := make(map[pathRefKey]struct{}, len(rd.removedDels))
	seenRefs := make(map[string]string, len(rd.removedDels)) // live ref → live path
	resolved = make([]iceberg.DataFile, len(rd.removedDels))
	for i, f := range rd.removedDels {
		candidates := liveByPath[f.FilePath()]

		var live iceberg.DataFile
		switch {
		case len(candidates) == 0:
			removed, err := rd.removedEarlierInTransaction(ctx, fs, txn, snap, f.FilePath())
			if err != nil {
				return nil, err
			}
			if removed {
				return nil, fmt.Errorf("%w: cannot remove delete file %s: an operation staged earlier in this transaction already removed it",
					ErrInvalidOperation, f.FilePath())
			}

			return nil, fmt.Errorf("cannot remove delete files that do not belong to the table: %s", f.FilePath())
		case len(candidates) == 1:
			live = candidates[0]
		default:
			ref := explicitReferencedDataFile(f)
			if ref == "" {
				return nil, fmt.Errorf("ambiguous removal: %d live delete entries share path %s; the removed file must declare a referenced data file to identify one",
					len(candidates), f.FilePath())
			}
			matches := 0
			for _, c := range candidates {
				if explicitReferencedDataFile(c) == ref {
					if live == nil {
						live = c
					}
					matches++
				}
			}
			switch {
			case matches == 0:
				return nil, fmt.Errorf("cannot remove delete file %s: no live delete entry references data file %s",
					f.FilePath(), ref)
			case matches > 1:
				return nil, fmt.Errorf("found %d live delete entries at %s referencing data file %s; the table has duplicate live deletion vectors for one data file",
					matches, f.FilePath(), ref)
			}
		}

		liveRef := explicitReferencedDataFile(live)
		key := pathRefKey{path: live.FilePath(), ref: liveRef}
		if _, ok := seenKeys[key]; ok {
			return nil, fmt.Errorf("removed delete files must be unique: %s (referenced data file %q)",
				live.FilePath(), liveRef)
		}
		seenKeys[key] = struct{}{}
		// The producer keys DV removals by referenced data file, so two
		// distinct live entries sharing a ref (a spec violation: two
		// live DVs on one data file) would silently collapse to one
		// removal. Surface the corruption instead. Non-DV entries (ref
		// "") are rejected by validateRemovedDeletes with a clearer
		// error, so they are exempt here.
		if liveRef != "" {
			if prevPath, ok := seenRefs[liveRef]; ok {
				return nil, fmt.Errorf("removed delete files %s and %s both reference data file %q; the table has two live deletion vectors for one data file",
					prevPath, live.FilePath(), liveRef)
			}
			seenRefs[liveRef] = live.FilePath()
		}
		resolved[i] = live
	}

	return resolved, nil
}

// removedEarlierInTransaction reports whether path is a live delete
// entry on the snapshot the transaction started from.
// resolveRemovedDeletes calls it only for a removal with no live entry
// at that path on staged, the snapshot this delta plans against, so
// true means a change staged earlier in the transaction left the file
// no longer live. A delete file that was not live on the start
// snapshot, such as one added and then removed earlier in the same
// transaction, reports false, and the removal keeps the "do not belong
// to the table" error. The start snapshot is resolved with
// planningSnapshot, as staged is, so for a branch that did not exist
// when the transaction started it is the main branch head. Because it
// runs only after a removal has failed, a RowDelta.Commit that
// succeeds never pays for this scan.
func (rd *RowDelta) removedEarlierInTransaction(ctx context.Context, fs iceio.IO, txn *Transaction, staged *Snapshot, path string) (bool, error) {
	startMeta, err := MetadataBuilderFromBase(txn.tbl.metadata, txn.tbl.metadataLocation)
	if err != nil {
		return false, err
	}
	start := txn.planningSnapshot(startMeta)
	if start == nil || start.SnapshotID == staged.SnapshotID {
		return false, nil
	}

	for entry, err := range start.entries(ctx, fs, iceberg.ManifestContentDeletes, true) {
		if err != nil {
			return false, err
		}
		if entry.DataFile().FilePath() == path {
			return true, nil
		}
	}

	return false, nil
}

// validate is the client-side conflict check for a RowDelta commit. It
// runs on every commit attempt: on attempt 0 cc's base and current
// state coincide (nothing concurrent to check), and on retries cc
// reflects the freshly refreshed branch state. The relevant checks are:
//
//   - A data path this RowDelta adds must not have been concurrently added
//     and remain live. A later concurrent deletion resolves the path without
//     reporting a conflict.
//
//   - Every data file in referenced, the position-delete targets that
//     Commit did not find among the transaction's staged files
//     (Transaction.headDataFiles), must still be reachable from the
//     branch head. A concurrent compaction or overwrite that rewrote a
//     referenced file would orphan this pos-delete and produce incorrect
//     results — reject.
//     Always runs, no isolation gating.
//
//   - When any equality-delete is included and isolation is
//     SERIALIZABLE, reject the commit if a concurrent snapshot added
//     conflicting data files. For unpartitioned tables the check is
//     conservative (AlwaysTrue — any concurrent append is a conflict).
//     For partitioned tables, an OR-of-equalities filter is built from
//     the eq-delete files' partition tuples and routed through
//     validateAddedDataFilesMatchingFilter, which performs per-spec
//     projection (spec-evolution safe), manifest-summary pruning, and
//     type-aware partition evaluation — so only concurrent data files
//     in the same partitions as the equality deletes are rejected.
//
// Data-only RowDelta commits skip the delete-related checks above. The
// concurrent duplicate-path check still applies on retry.
func (rd *RowDelta) validate(cc *conflictContext, referenced []string) error {
	meta, err := rd.txn.txnMeta()
	if err != nil {
		return err
	}

	level, err := readIsolationLevel(meta.props,
		WriteDeleteIsolationLevelKey, WriteDeleteIsolationLevelDefault)
	if err != nil {
		return err
	}

	var eqDeleteFiles []iceberg.DataFile
	for _, f := range rd.delFiles {
		if f.ContentType() == iceberg.EntryContentEqDeletes {
			eqDeleteFiles = append(eqDeleteFiles, f)
		}
	}

	if cc == nil {
		return nil
	}
	if err := rd.validateNoConcurrentDuplicateDataPaths(cc); err != nil {
		return err
	}

	// Enforce the v3 single-live-DV invariant against concurrently committed
	// snapshots. findReplacedLiveDVs caught DVs already live in the base at
	// Commit time; this catches a concurrent writer that added the first DV
	// for the same data file after our base, visible once the branch is
	// refreshed on retry.
	if err := rd.validateNoConcurrentReplacedDVs(cc); err != nil {
		return err
	}

	if len(referenced) > 0 {
		if err := validateDataFilesExistMatchingDeletes(cc, referenced, rd.deletesByDataFile()); err != nil {
			return err
		}
	}

	if len(eqDeleteFiles) > 0 {
		// Route through the existing validateNoConflictingDataFiles path,
		// which calls validateAddedDataFilesMatchingFilter internally.
		// For unpartitioned tables, use AlwaysTrue conservatively — an
		// equality delete can affect any row. For partitioned tables,
		// build an OR-of-equalities filter from the eq-delete files'
		// partition tuples so that concurrent appends to different
		// partitions are not falsely rejected.
		currentSpec, specErr := meta.CurrentSpec()
		if specErr != nil {
			return fmt.Errorf("reading current partition spec: %w", specErr)
		}

		var conflictErr error
		if currentSpec == nil || currentSpec.NumFields() == 0 {
			conflictErr = validateNoConflictingDataFiles(cc, iceberg.AlwaysTrue{}, level)
		} else {
			conflictErr = validateNoConflictingDataFilesInPartitions(cc, eqDeleteFiles, level)
		}
		if conflictErr != nil {
			return conflictErr
		}
	}

	return nil
}

// validateNoConcurrentDuplicateDataPaths rejects data paths this RowDelta adds
// when a concurrent snapshot added the same path and it remains live on the
// refreshed branch head. Snapshots and their changed manifest entries are
// examined newest first, so a later concurrent deletion resolves the path
// without reporting a conflict. This avoids scanning data files inherited from
// the transaction's base snapshot.
func (rd *RowDelta) validateNoConcurrentDuplicateDataPaths(cc *conflictContext) error {
	if len(rd.dataFiles) == 0 || len(cc.concurrent) == 0 {
		return nil
	}

	unresolved := make(map[string]struct{}, len(rd.dataFiles))
	for _, f := range rd.dataFiles {
		unresolved[f.FilePath()] = struct{}{}
	}

	for _, snap := range cc.concurrent {
		if len(unresolved) == 0 {
			break
		}

		// Resolve each candidate path against the newest snapshot that changed
		// it. Prefer ADDED if a malformed snapshot contains both statuses for
		// the same path, failing closed on an ambiguous live-file state.
		changes := make(map[string]iceberg.ManifestEntryStatus)
		if err := cc.forEachChangedEntryInSnapshot(snap, iceberg.ManifestContentData,
			func(_ Snapshot, entry iceberg.ManifestEntry) error {
				path := entry.DataFile().FilePath()
				if _, ok := unresolved[path]; !ok {
					return nil
				}

				switch entry.Status() {
				case iceberg.EntryStatusADDED:
					changes[path] = iceberg.EntryStatusADDED
				case iceberg.EntryStatusDELETED:
					if _, added := changes[path]; !added {
						changes[path] = iceberg.EntryStatusDELETED
					}
				}

				return nil
			}); err != nil {
			return err
		}

		for path, status := range changes {
			delete(unresolved, path)
			if status == iceberg.EntryStatusADDED {
				return fmt.Errorf("%w: snapshot %d added data file %q already added by RowDelta",
					ErrDuplicateDataFiles, snap.SnapshotID, path)
			}
		}
	}

	return nil
}

// validateNoConcurrentReplacedDVs enforces the v3 single-live-DV invariant on
// commit retries. findReplacedLiveDVs (run once at Commit time) rejects DVs
// already live in the base snapshot, but two writers can each add the FIRST DV
// for the same data file: both pass that scan against their shared base, and an
// add-only row delta is replayable. On retry cc carries the concurrently
// committed snapshots, so a concurrent writer that added a DV for a data file
// this delta also adds a DV for would strand two live DVs on one data file —
// reject. A removal-carrying delta is non-replayable (see RemoveDeletes), so a
// retry never has removals to reconcile against the concurrent DV here.
// A conflict is reported as an error wrapping ErrConflictingDeleteFiles, and
// so ErrCommitFailed, which makes Transaction.Commit fail with
// ErrTransactionUnusable. To resolve it, build a new row delta from the
// reloaded table that adds a DV holding both DVs' positions and removes the
// concurrent DV with RemoveDeletes. Errors reading the concurrent snapshots'
// manifests do not wrap ErrConflictingDeleteFiles.
func (rd *RowDelta) validateNoConcurrentReplacedDVs(cc *conflictContext) error {
	addedRefs := make(map[string]struct{}, len(rd.delFiles))
	for _, f := range rd.delFiles {
		if ref := explicitReferencedDataFile(f); IsDeletionVector(f) && ref != "" {
			addedRefs[ref] = struct{}{}
		}
	}

	return validateNoConcurrentDVs(cc, addedRefs,
		"reload the table and rewrite the DV to supersede the concurrent one, removing the superseded DV in the same row delta")
}

// Operation returns the snapshot operation type that will be used when
// this RowDelta is committed:
//   - data only → OpAppend
//   - deletes only → OpDelete
//   - both → OpOverwrite
func (rd *RowDelta) Operation() Operation {
	hasData := len(rd.dataFiles) > 0
	hasDeletes := len(rd.delFiles) > 0

	switch {
	case hasData && hasDeletes:
		return OpOverwrite
	case hasDeletes:
		return OpDelete
	default:
		return OpAppend
	}
}
