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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute/exprs"
	"github.com/apache/iceberg-go"
	iceberginternal "github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table/internal/substrait"
)

type snapshotUpdate struct {
	txn           *Transaction
	io            io.WriteFileIO
	snapshotProps iceberg.Properties
	operation     Operation
}

func (s snapshotUpdate) fastAppend() *snapshotProducer {
	return newFastAppendFilesProducer(OpAppend, s.txn, s.io, nil, s.snapshotProps)
}

// mergeOverwrite builds an overwrite producer. filter is the
// row-level predicate the caller declared (typically the same one
// used to plan the deletion); pass nil for a full-table overwrite.
// validate() reads it to decide between filter-bounded and full
// checks.
func (s snapshotUpdate) mergeOverwrite(commitUUID *uuid.UUID, filter iceberg.BooleanExpression) *snapshotProducer {
	op := s.operation
	if s.operation == OpOverwrite && s.txn.planningSnapshot(s.txn.meta) == nil {
		op = OpAppend
	}
	prod := newOverwriteFilesProducer(op, s.txn, s.io, commitUUID, s.snapshotProps)
	prod.setOverwriteFilter(filter)

	return prod
}

func (s snapshotUpdate) mergeAppend() *snapshotProducer {
	return newMergeAppendFilesProducer(OpAppend, s.txn, s.io, nil, s.snapshotProps)
}

type Transaction struct {
	tbl     *Table
	meta    *MetadataBuilder
	branch  string
	initErr error

	reqs []Requirement

	// validators collects per-producer conflict checks registered
	// during this transaction's lifetime. doCommit runs them against
	// the current catalog state before sending CommitTable so
	// producers can reject commits whose semantics are violated by
	// concurrent peers (partition-filter overlap, referenced-file
	// removal). Fast/merge-append producers do not register a
	// validator (they are safe under any isolation).
	validators []conflictValidatorFunc

	rewriteNeedsFullHistory bool

	// noReplay marks the commit as non-replayable: on a CAS conflict
	// doCommit fails instead of refreshing and replaying. Set by
	// snapshot producers whose staged snapshot carries delete-file removals;
	// see the flag site in commitManifests.
	noReplay bool

	// pinnedRefs names refs whose AssertRefSnapshotID requirement guards
	// the commit. These include refs from AssertRefSnapshotID,
	// RollbackToSnapshot, CherryPickSnapshot, FastForwardBranch,
	// ReplaceBranchFromRef, ReplaceBranch, RenameBranch, CreateTag,
	// ReplaceTag, and RemoveTag. A promotion or tag targeting a staged
	// snapshot also pins the commit branch (and main when newly forked).
	// On retry, these assertions are not rewritten, so a changed ref fails
	// the commit. ExpireSnapshots instead replans against refreshed metadata.
	pinnedRefs map[string]struct{}

	expirations []expirationRecord

	// isPlanning marks a private planningTransaction copy; checkedRefs records
	// ref names asserted during planning so publishPlanning only records refs
	// checked by the current operation in t.expirations[i].laterCheckedRefs.
	isPlanning  bool
	checkedRefs []string

	mx        sync.Mutex
	committed bool

	unusable bool

	// failedCommits counts Commit calls that failed without committing. The
	// next Commit resumes from a refresh, as the next retry attempt would.
	failedCommits int
}

// The caller must hold t.mx.
func (t *Transaction) checkUsable() error {
	if t.unusable {
		return fmt.Errorf("%w: a previous commit failed, build a new transaction",
			ErrTransactionUnusable)
	}
	if t.committed {
		return errors.New("transaction has already been committed")
	}

	return nil
}

func (t *Transaction) ensureInitialized() error {
	if t == nil {
		return fmt.Errorf("%w: transaction is nil", ErrInvalidMetadata)
	}
	if t.initErr != nil {
		return t.initErr
	}
	if t.meta == nil {
		return fmt.Errorf("%w: transaction metadata builder is not initialized", ErrInvalidMetadata)
	}

	return nil
}

// txnMeta returns the transaction's metadata builder after verifying the
// transaction is initialized. Entry points that need the builder should obtain
// it here so the nil-transaction / deferred-init / nil-builder checks are
// applied consistently in one place, rather than each caller having to remember
// to call ensureInitialized before touching t.meta.
func (t *Transaction) txnMeta() (*MetadataBuilder, error) {
	if err := t.ensureInitialized(); err != nil {
		return nil, err
	}

	return t.meta, nil
}

// checkNotNil rejects a nil transaction before any lock is taken. The
// mutex-guarded entry points that return an error (Commit, TableCommit, apply)
// must call this before t.mx.Lock(), which would panic on a nil receiver.
// txnMeta covers the same case, but only after the lock is already held.
func (t *Transaction) checkNotNil() error {
	if t == nil {
		return fmt.Errorf("%w: transaction is nil", ErrInvalidMetadata)
	}

	return nil
}

// planningTransaction returns the base metadata builder and a private
// transaction to plan a write against. ExpireSnapshots replaces t.tbl and
// t.meta under t.mx, so both are copied together under one hold of the lock:
// the private transaction gets the current table and a clone of the staged
// metadata, with its own lock. Callers publish updates staged on the private
// transaction with publishPlanning.
func (t *Transaction) planningTransaction() (*MetadataBuilder, *Transaction, error) {
	if err := t.checkNotNil(); err != nil {
		return nil, nil, err
	}
	t.mx.Lock()
	defer t.mx.Unlock()

	meta, err := t.txnMeta()
	if err != nil {
		return nil, nil, err
	}
	if err := t.checkUsable(); err != nil {
		return nil, nil, err
	}

	return meta, &Transaction{
		tbl:        t.tbl,
		meta:       meta.clone(),
		branch:     t.branch,
		reqs:       slices.Clone(t.reqs),
		isPlanning: true,
	}, nil
}

var errStalePlanning = errors.New("stale planning transaction")

// publishPlanning merges updates, requirements, validators and replay state
// staged on a private planning transaction into t under t.mx, then applies the
// producer's updates atomically.
func (t *Transaction) publishPlanning(base *MetadataBuilder, planning *Transaction, updates []Update, reqs []Requirement) error {
	return t.publishPlanningInternal(base, planning, updates, reqs, false)
}

// publishPlanningIfUnchanged publishes planning only if t.meta has not changed
// since planning began, returning errStalePlanning otherwise.
func (t *Transaction) publishPlanningIfUnchanged(base *MetadataBuilder, planning *Transaction, updates []Update, reqs []Requirement) error {
	return t.publishPlanningInternal(base, planning, updates, reqs, true)
}

func (t *Transaction) publishPlanningInternal(base *MetadataBuilder, planning *Transaction, updates []Update, reqs []Requirement, requireUnchangedBase bool) error {
	if err := t.checkNotNil(); err != nil {
		return err
	}
	checkedRefs := appendCheckedRefNames(slices.Clone(planning.checkedRefs), reqs)
	reqs = append(slices.Clone(planning.reqs), reqs...)

	t.mx.Lock()
	defer t.mx.Unlock()
	if err := t.checkUsable(); err != nil {
		return err
	}
	if requireUnchangedBase && t.meta != base {
		return errStalePlanning
	}

	updates = slices.Concat(planning.meta.updates[len(base.updates):], updates)
	if err := t.applyLockedWithCheckedRefs(updates, reqs, checkedRefs); err != nil {
		return err
	}
	t.validators = append(t.validators, planning.validators...)
	t.rewriteNeedsFullHistory = t.rewriteNeedsFullHistory || planning.rewriteNeedsFullHistory
	if len(planning.pinnedRefs) > 0 {
		if t.pinnedRefs == nil {
			t.pinnedRefs = make(map[string]struct{}, len(planning.pinnedRefs))
		}
		for ref := range planning.pinnedRefs {
			t.pinnedRefs[ref] = struct{}{}
		}
	}
	t.noReplay = t.noReplay || planning.noReplay

	return nil
}

// planAndPublishRefOp plans an in-memory ref operation on a private planning
// copy and publishes it only if t.meta has not changed since planning began,
// retrying against the fresh state on concurrent mutations.
func (t *Transaction) planAndPublishRefOp(fn func(planning *Transaction) error) error {
	for {
		base, planning, err := t.planningTransaction()
		if err != nil {
			return err
		}
		if err := fn(planning); err != nil {
			return err
		}
		err = t.publishPlanningIfUnchanged(base, planning, nil, nil)
		if errors.Is(err, errStalePlanning) {
			continue
		}

		return err
	}
}

func (t *Transaction) apply(updates []Update, reqs []Requirement) error {
	if err := t.checkNotNil(); err != nil {
		return err
	}
	t.mx.Lock()
	defer t.mx.Unlock()

	return t.applyLocked(updates, reqs)
}

// The caller must hold t.mx.
func (t *Transaction) applyLocked(updates []Update, reqs []Requirement) error {
	return t.applyLockedWithCheckedRefs(updates, reqs, appendCheckedRefNames(nil, reqs))
}

// The caller must hold t.mx.
func (t *Transaction) applyLockedWithCheckedRefs(updates []Update, reqs []Requirement, checkedRefs []string) error {
	meta, err := t.txnMeta()
	if err != nil {
		return err
	}

	if err := t.checkUsable(); err != nil {
		return err
	}

	var stagedMeta *MetadataBuilder

	// Only new requirement validation needs the immutable metadata view.
	// Updates can be applied directly to the staged builder, and duplicate
	// requirements only need conflict checks.
	var current Metadata

	// Deduplicate requirements by semantic key, rejecting pairs that
	// share a key but cannot both hold (see checkRequirementConflict).
	// New assert-ref-snapshot-id requirements validate against base
	// metadata (t.tbl.metadata) so staged ref mutations such as
	// ExpireSnapshots do not reject valid base-state assertions; other
	// new requirements validate against staged metadata. Deduplicated
	// twins only check for conflicts (and optional ref-type upgrades).
	stagedReqs := t.reqs
	if len(reqs) > 0 {
		existing := make(map[string]int, len(t.reqs))
		for i, r := range t.reqs {
			key, err := requirementSemanticKey(r)
			if err != nil {
				return err
			}

			existing[key] = i
		}

		copiedReqs := false
		copyReqs := func() {
			if !copiedReqs {
				stagedReqs = make([]Requirement, len(t.reqs), len(t.reqs)+len(reqs))
				copy(stagedReqs, t.reqs)
				copiedReqs = true
			}
		}
		for _, r := range reqs {
			key, err := requirementSemanticKey(r)
			if err != nil {
				return err
			}

			if idx, ok := existing[key]; ok {
				prev := stagedReqs[idx]
				if err := checkRequirementConflict(prev, r); err != nil {
					return err
				}
				if shouldUpgradeRefRequirement(prev, r) {
					if t.tbl != nil && t.tbl.metadata != nil {
						if err := r.Validate(t.tbl.metadata); err != nil {
							return err
						}
					}
					copyReqs()
					stagedReqs[idx] = r
				}

				continue
			}
			if _, isRefReq := r.(*assertRefSnapshotID); isRefReq && t.tbl != nil && t.tbl.metadata != nil {
				if err := r.Validate(t.tbl.metadata); err != nil {
					return err
				}
			} else {
				if stagedMeta == nil {
					stagedMeta = meta.clone()
					if stagedMeta == nil {
						return errors.New("cannot apply updates to nil metadata")
					}
				}
				if current == nil {
					built, err := stagedMeta.Build()
					if err != nil {
						return err
					}
					current = built
				}
				if err := r.Validate(current); err != nil {
					return err
				}
			}
			copyReqs()
			existing[key] = len(stagedReqs)
			stagedReqs = append(stagedReqs, r)
		}
	}
	if stagedMeta == nil {
		if len(updates) == 0 {
			t.reqs = stagedReqs
			t.recordCheckedRefsLocked(checkedRefs)

			return nil
		}
		stagedMeta = meta.clone()
		if stagedMeta == nil {
			return errors.New("cannot apply updates to nil metadata")
		}
	}

	prevUpdates, prevLastUpdated := len(stagedMeta.updates), stagedMeta.lastUpdatedMS
	for _, u := range updates {
		if err := u.Apply(stagedMeta); err != nil {
			return err
		}
	}

	// u.Apply will add updates to t.meta.updates if they are not no-ops
	// and actually perform changes. So let's check if we actually had any
	// changes added and thus need to update the lastupdated value.
	if prevUpdates < len(stagedMeta.updates) {
		if prevLastUpdated == stagedMeta.lastUpdatedMS {
			stagedMeta.lastUpdatedMS = time.Now().UnixMilli()
		}
	}

	t.reqs = stagedReqs
	t.meta = stagedMeta
	t.recordCheckedRefsLocked(checkedRefs)

	return nil
}

func appendCheckedRefNames(dst []string, reqs []Requirement) []string {
	for _, r := range reqs {
		if a, ok := r.(*assertRefSnapshotID); ok && !slices.Contains(dst, a.Ref) {
			dst = append(dst, a.Ref)
		}
	}

	return dst
}

func (t *Transaction) recordCheckedRefsLocked(refs []string) {
	if len(refs) == 0 {
		return
	}
	if t.isPlanning {
		for _, name := range refs {
			if !slices.Contains(t.checkedRefs, name) {
				t.checkedRefs = append(t.checkedRefs, name)
			}
		}
	}
	if len(t.expirations) == 0 {
		return
	}
	for _, name := range refs {
		for i := range t.expirations {
			if !slices.Contains(t.expirations[i].laterCheckedRefs, name) {
				t.expirations[i].laterCheckedRefs = append(t.expirations[i].laterCheckedRefs, name)
			}
		}
	}
}

// requirementSemanticKey computes the dedupe key for a requirement.
//
// For most requirement types the key is the canonical JSON marshaling, which
// keeps semantically distinct requirements (e.g. assertions on different refs)
// from collapsing into one another.
//
// assert-ref-snapshot-id is special-cased to key by requirement type + ref name
// only, deliberately ignoring the asserted snapshot id and expected ref type.
// Repeated base-state assertions for the same ref collapse to one (rejecting
// conflicting snapshot IDs or ref types in checkRequirementConflict and
// upgrading untyped assertions to typed ones), while assertions for different
// refs survive dedupe.
func requirementSemanticKey(r Requirement) (string, error) {
	if ref, ok := r.(*assertRefSnapshotID); ok {
		return fmt.Sprintf("%s\x00%s", reqAssertRefSnapshotID, ref.Ref), nil
	}

	data, err := json.Marshal(r)
	if err != nil {
		return "", fmt.Errorf("marshal requirement %q: %w", r.GetType(), err)
	}

	return string(data), nil
}

// checkRequirementConflict reports whether two requirements sharing a
// semantic key can be collapsed into one. Identical ref assertions dedupe
// to the first; two assert-ref-snapshot-id for the same ref requiring
// different snapshot ids can never both hold, so keeping either one
// would silently drop a check the caller registered — reject instead.
func checkRequirementConflict(prev, next Requirement) error {
	a, aok := prev.(*assertRefSnapshotID)
	b, bok := next.(*assertRefSnapshotID)
	if !aok || !bok {
		return nil
	}

	if (a.SnapshotID == nil) != (b.SnapshotID == nil) ||
		(a.SnapshotID != nil && *a.SnapshotID != *b.SnapshotID) {
		return fmt.Errorf("conflicting snapshot-id assertions for ref %q: %s vs %s",
			a.Ref, formatSnapshotID(a.SnapshotID), formatSnapshotID(b.SnapshotID))
	}
	if a.expectedType != "" && b.expectedType != "" && a.expectedType != b.expectedType {
		return fmt.Errorf("conflicting ref type assertions for ref %q", a.Ref)
	}

	return nil
}

func shouldUpgradeRefRequirement(prev, next Requirement) bool {
	a, aok := prev.(*assertRefSnapshotID)
	b, bok := next.(*assertRefSnapshotID)

	return aok && bok && a.expectedType == "" && b.expectedType != ""
}

// formatSnapshotID renders a required snapshot id for error messages; a
// nil id asserts the ref's absence.
func formatSnapshotID(id *int64) string {
	if id == nil {
		return "<ref absent>"
	}

	return strconv.FormatInt(*id, 10)
}

// baseRefLocked returns the SnapshotRef recorded for name in the transaction's
// base table metadata. The caller must hold t.mx or own a private planning copy.
func (t *Transaction) baseRefLocked(name string) (SnapshotRef, bool) {
	if t == nil || t.tbl == nil || t.tbl.metadata == nil {
		return SnapshotRef{}, false
	}
	for refName, ref := range t.tbl.metadata.Refs() {
		if refName == name {
			return ref, true
		}
	}

	return SnapshotRef{}, false
}

func (t *Transaction) baseRef(name string) (SnapshotRef, bool) {
	if t == nil {
		return SnapshotRef{}, false
	}
	t.mx.Lock()
	defer t.mx.Unlock()

	return t.baseRefLocked(name)
}

// baseRefSnapshotID returns the snapshot id the transaction's BASE
// table metadata records for branch, or nil when the branch does not
// exist on the base. Ref requirements must be built from this state —
// the catalog state the writer actually read, as in Java's
// UpdateRequirements — rather than the staged builder's refs, which
// move past it as producer commits stage intermediate snapshots the
// catalog has never seen.
func (t *Transaction) baseRefSnapshotID(branch string) *int64 {
	ref, ok := t.baseRef(branch)
	if !ok {
		return nil
	}
	id := ref.SnapshotID

	return &id
}

func (t *Transaction) assertBaseRefSnapshotID(name string) Requirement {
	ref, ok := t.baseRef(name)
	if !ok {
		return AssertRefSnapshotID(name, nil)
	}
	id := ref.SnapshotID

	return assertRefTypeSnapshotID(name, &id, ref.Type)
}

// planningSnapshot must resolve the same head createSnapshotProducer parents on,
// or an operation plans against files the new snapshot does not inherit.
func (t *Transaction) planningSnapshot(meta *MetadataBuilder) *Snapshot {
	return meta.currentSnapshotForRef(t.branch)
}

// checkRewriteParentLocked verifies that the rewrite still has the parent it
// inspected. The caller holds t.mx.
func (t *Transaction) checkRewriteParentLocked(expected *Snapshot) error {
	if err := t.checkUsable(); err != nil {
		return err
	}
	head := t.planningSnapshot(t.meta)
	if head == nil || head.SnapshotID != expected.SnapshotID {
		return fmt.Errorf("%w: transaction head changed while staging the rewrite; replan from the target branch", ErrCommitFailed)
	}

	return nil
}

// rewritePlanningTransaction takes a private copy for the manifest producer
// and records the staging state against which its output can be applied.
func (t *Transaction) rewritePlanningTransaction() (*MetadataBuilder, *Transaction, error) {
	return t.planningTransaction()
}

// Property edits append to the staged updates without changing the schema,
// sequence numbers, or snapshot refs used to write manifests. Keep the
// original name mapping and destinations, since the rewrite depends on them.
func rewriteMetadataCompatible(base, current *MetadataBuilder) bool {
	if base == current {
		return true
	}
	if len(current.updates) < len(base.updates) {
		return false
	}
	for _, update := range current.updates[len(base.updates):] {
		switch update.(type) {
		case *setPropertiesUpdate, *removePropertiesUpdate:
		default:
			return false
		}
	}
	for _, key := range [...]string{
		DefaultNameMappingKey, WriteDataPathKey, WriteMetadataPathKey,
		ObjectStoreEnabledKey, WriteObjectStorePartitionedPathsKey,
	} {
		before, had := base.props[key]
		after, has := current.props[key]
		if before != after || had != has {
			return false
		}
	}

	return true
}

// rewriteStartSnapshotID uses the transaction's base for plans without provenance.
func (t *Transaction) rewriteStartSnapshotID(planned *int64) *int64 {
	if planned != nil {
		return planned
	}
	if base := latestSnapshotForBranch(t.tbl.metadata, t.branch); base != nil {
		return &base.SnapshotID
	}

	return nil
}

// commitRewrite writes manifests against the private planning transaction and
// publishes its updates and conflict checks together if staging is still valid.
func (t *Transaction) commitRewrite(ctx context.Context, base *MetadataBuilder, parent *Snapshot, updater *snapshotProducer, rewritesData bool, validator conflictValidatorFunc) (err error) {
	planning := updater.txn

	updates, reqs, pins, err := planning.prepareRewriteCommit(ctx, updater, rewritesData)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			cleanupCtx := context.WithoutCancel(ctx)
			for path := range updater.written.staged {
				if removeErr := updater.io.Remove(cleanupCtx, path); removeErr != nil {
					err = errors.Join(err, fmt.Errorf("remove unstaged rewrite manifest %s: %w", path, removeErr))
				}
			}
			if removeErr := updater.io.Remove(cleanupCtx, updater.written.stagedList); removeErr != nil {
				err = errors.Join(err, fmt.Errorf("remove unstaged rewrite manifest list: %w", removeErr))
			}
		}
	}()

	t.mx.Lock()
	defer t.mx.Unlock()
	if err := t.checkRewriteParentLocked(parent); err != nil {
		return err
	}
	if t.tbl != planning.tbl || !rewriteMetadataCompatible(base, t.meta) {
		return fmt.Errorf("%w: transaction metadata changed while staging the rewrite; replan the replacement", ErrCommitFailed)
	}

	checkedRefs := appendCheckedRefNames(slices.Clone(planning.checkedRefs), reqs)
	reqs = append(slices.Clone(planning.reqs), reqs...)
	updates = slices.Concat(planning.meta.updates[len(base.updates):], updates)
	if err := t.applyLockedWithCheckedRefs(updates, reqs, checkedRefs); err != nil {
		return err
	}
	t.recordPinnedRefsLocked(pins)
	for ref := range planning.pinnedRefs {
		t.recordPinnedRefsLocked([]string{ref})
	}
	t.validators = append(t.validators, planning.validators...)
	t.rewriteNeedsFullHistory = t.rewriteNeedsFullHistory || planning.rewriteNeedsFullHistory
	if validator != nil {
		t.validators = append(t.validators, validator)
		t.rewriteNeedsFullHistory = true
	}
	t.noReplay = t.noReplay || planning.noReplay

	return nil
}

// prepareRewriteCommit adds the parent requirement when a new branch inherits main.
func (t *Transaction) prepareRewriteCommit(ctx context.Context, updater *snapshotProducer, rewritesData bool) ([]Update, []Requirement, []string, error) {
	updates, reqs, err := updater.commit(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if !rewritesData || t.branch == "" || t.branch == MainBranch || t.baseRefSnapshotID(t.branch) != nil ||
		!t.rewriteNeedsMainRequirement() {
		return updates, reqs, nil, nil
	}

	reqs = append(reqs, AssertRefSnapshotID(MainBranch, t.baseRefSnapshotID(MainBranch)))

	return updates, reqs, []string{t.branch, MainBranch}, nil
}

// A new branch inherits main when a snapshot is staged before its ref is set.
// An explicit ref assignment tells replay where to start the branch.
func (t *Transaction) rewriteNeedsMainRequirement() bool {
	var branchExists bool
	for _, update := range t.meta.updates {
		switch u := update.(type) {
		case *addSnapshotUpdate:
			if !branchExists {
				return true
			}
		case *setSnapshotRefUpdate:
			if u.RefName == t.branch {
				branchExists = true
			}
		case *removeSnapshotRefUpdate:
			if u.RefName == t.branch {
				branchExists = false
			}
		}
	}

	return !branchExists
}

// transactionRequirements returns the requirements a commit on branch must carry.
// The result is always a fresh allocation, never aliasing reqs, so callers may append to it
// while holding the transaction lock.
func transactionRequirements(reqs []Requirement, branch string, base Metadata) []Requirement {
	if branch == "" {
		branch = MainBranch
	}

	out := slices.Clone(reqs)
	for i, req := range out {
		if ref, ok := req.(*assertRefSnapshotID); ok && ref.Ref == branch {
			if ref.expectedType == BranchRef {
				return out
			}

			out[i] = assertBranchRefSnapshotID(branch, ref.SnapshotID)

			return out
		}
	}

	var snapshotID *int64
	for name, ref := range base.Refs() {
		if name == branch {
			id := ref.SnapshotID
			snapshotID = &id

			break
		}
	}

	return append(out, assertBranchRefSnapshotID(branch, snapshotID))
}

// addValidator appends a conflict validator under t.mx. Producers
// that register validators from outside doCommit (RowDelta, RewriteFiles)
// must use this helper rather than mutating t.validators directly —
// the RewriteFiles type doc endorses fanout builders against a single
// transaction, so the append races with Transaction.Commit's
// validator read under t.mx.
func (t *Transaction) addValidator(v conflictValidatorFunc) {
	t.mx.Lock()
	defer t.mx.Unlock()
	t.validators = append(t.validators, v)
}

func (t *Transaction) appendSnapshotProducer(meta *MetadataBuilder, wfs io.WriteFileIO, props iceberg.Properties) *snapshotProducer {
	manifestMerge := meta.props.GetBool(ManifestMergeEnabledKey, ManifestMergeEnabledDefault)
	updateSnapshot := t.updateSnapshot(wfs, props, OpAppend)
	if manifestMerge {
		return updateSnapshot.mergeAppend()
	}

	return updateSnapshot.fastAppend()
}

func (t *Transaction) updateSnapshot(wfs io.WriteFileIO, props iceberg.Properties, operation Operation) snapshotUpdate {
	return snapshotUpdate{
		txn:           t,
		io:            wfs,
		snapshotProps: props,
		operation:     operation,
	}
}

func (t *Transaction) SetProperties(props iceberg.Properties) error {
	if len(props) > 0 {
		return t.apply([]Update{NewSetPropertiesUpdate(props)}, nil)
	}
	if err := t.checkNotNil(); err != nil {
		return err
	}
	t.mx.Lock()
	defer t.mx.Unlock()
	_, err := t.txnMeta()

	return err
}

// AssertRefSnapshotID records a requirement that the given branch is
// unchanged from the transaction's base table metadata — the catalog
// state this transaction read: the branch must still reference the
// same snapshot id, or still not exist when the base has none. An
// empty branch means the transaction's target branch (main unless the
// transaction was created with NewTransactionOnBranch).
//
// It provides optimistic concurrency for metadata-only commits, such
// as SetProperties used for exactly-once bookkeeping. Commit normally
// retries against the fresh branch head; with this requirement it
// instead fails with ErrCommitFailed if any snapshot was committed to
// the branch after the transaction's read. Snapshot producers
// targeting the branch in the same transaction fail the same way
// rather than retry.
//
// The requirement is submitted together with the transaction's
// updates; a transaction with no updates never contacts the catalog,
// so the requirement alone does not force a commit.
func (t *Transaction) AssertRefSnapshotID(branch string) error {
	_, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	if branch == "" {
		branch = t.branch
	}
	if branch == "" {
		branch = MainBranch
	}

	id := planning.baseRefSnapshotID(branch)

	return t.applyPinned(nil, []Requirement{AssertRefSnapshotID(branch, id)}, []string{branch})
}

// applyPinned applies updates and reqs and pins refs, so doCommit fails
// the commit when a pinned ref has moved instead of rewriting its
// assertion to the fresh head. Updates and pins are published under one
// hold of t.mx, so a concurrent Commit sees both or neither, and a failed
// apply publishes no pins.
func (t *Transaction) applyPinned(updates []Update, reqs []Requirement, refs []string) error {
	if err := t.checkNotNil(); err != nil {
		return err
	}
	t.mx.Lock()
	defer t.mx.Unlock()

	if err := t.applyLocked(updates, reqs); err != nil {
		return err
	}
	t.recordPinnedRefsLocked(refs)

	return nil
}

func (t *Transaction) recordPinnedRefsLocked(refs []string) {
	if len(refs) == 0 {
		return
	}
	if t.pinnedRefs == nil {
		t.pinnedRefs = make(map[string]struct{}, len(refs))
	}
	for _, ref := range refs {
		t.pinnedRefs[ref] = struct{}{}
	}
}

// AssertDefaultShape registers requirements pinning the table's default
// partition spec ID and default sort order ID at their values in the
// transaction's base metadata, so a concurrent change to either fails
// this commit instead of interleaving silently — the shape analogue of
// AssertRefSnapshotID's explicit branch fence. It gives commits that
// stage no shape change of their own (for example a properties-only
// revision marker) the same serialization against concurrent spec or
// sort-order evolutions that Java UpdateRequirements.forUpdateTable
// registers for SetDefaultPartitionSpec / SetDefaultSortOrder, and that
// UpdateSpec and ReplaceSortOrder already register for shape-changing
// commits; when both are present they pin the same base values and
// deduplicate.
//
// Register the fence BEFORE staging spec or sort-order changes:
// requirements are validated against the staged metadata at
// registration time, so a fence registered after the transaction moved
// a default fails immediately. Unlike ref assertions the fence is never
// rewritten by the retry loop's refresh-and-replay, and a transaction
// with no updates never contacts the catalog, so the fence alone does
// not force a commit.
func (t *Transaction) AssertDefaultShape() error {
	_, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	meta := planning.tbl.Metadata()

	return t.apply(nil, []Requirement{
		AssertDefaultSpecID(meta.DefaultPartitionSpec()),
		AssertDefaultSortOrderID(meta.DefaultSortOrder()),
	})
}

// RemoveProperties removes the given property keys from the table. Keys that
// are not currently set are ignored.
func (t *Transaction) RemoveProperties(keys []string) error {
	if _, _, err := t.planningTransaction(); err != nil {
		return err
	}
	if len(keys) > 0 {
		return t.apply([]Update{NewRemovePropertiesUpdate(keys)}, nil)
	}

	return nil
}

// UpgradeFormatVersion upgrades the table to the given format version. Downgrading
// is not allowed. If the table is already at the given version, this is a no-op.
func (t *Transaction) UpgradeFormatVersion(version int) error {
	if _, _, err := t.planningTransaction(); err != nil {
		return err
	}

	return t.apply([]Update{NewUpgradeFormatVersionUpdate(version)}, nil)
}

func (t *Transaction) RollbackToSnapshot(snapshotID int64) error {
	_, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	meta := planning.meta

	branch := t.branch
	if branch == "" {
		branch = MainBranch
	}

	// Resolve the head from the target branch's OWN ref. This deliberately does
	// not reuse a resolver that falls back to main's head for an unknown ref:
	// rolling back a branch that does not exist would then rewind
	// main instead. An absent ref must fail here, never fall back.
	ref, ok := meta.refs[branch]
	if !ok {
		return fmt.Errorf("%w: cannot rollback: branch %q does not exist",
			iceberg.ErrInvalidArgument, branch)
	}

	if ref.Type != BranchRef {
		return fmt.Errorf("%w: cannot rollback: ref %q is a %s, not a branch",
			iceberg.ErrInvalidArgument, branch, ref.Type)
	}

	// Present but invalid is not the same as absent: metadata validation
	// (checkRefsExist) rejects dangling refs on load, so reaching this means
	// in-flight builder state is inconsistent. Fail closed and name the ref
	// rather than reporting the branch as empty.
	// Delibertely not wrapped in iceberg.ErrInvalidArgument:
	// table state is invalid; not caller input
	cs, err := meta.SnapshotByID(ref.SnapshotID)
	if err != nil {
		return fmt.Errorf("cannot rollback: branch %q references unknown snapshot %d: %w",
			branch, ref.SnapshotID, err)
	}

	lookup := func(id int64) *Snapshot {
		s, _ := meta.SnapshotByID(id)

		return s
	}

	if !IsAncestorOf(cs.SnapshotID, snapshotID, lookup) {
		return fmt.Errorf("%w: snapshot %d is not an ancestor of branch %q head snapshot %d",
			iceberg.ErrInvalidArgument, snapshotID, branch, cs.SnapshotID)
	}

	update := meta.NewRetainingSnapshotRefUpdate(branch, snapshotID, BranchRef)

	// Assert and pin the base branch head so a concurrent head move fails
	// the commit instead of the rollback clobbering it. A branch staged by
	// this transaction (absent on the base) already carries an absence
	// assertion, and the pin keeps a retry from rebasing it onto a branch a
	// peer created.
	var reqs []Requirement
	if id := planning.baseRefSnapshotID(branch); id != nil {
		reqs = append(reqs, AssertRefSnapshotID(branch, id))
	}

	return t.applyPinned([]Update{update}, reqs, []string{branch})
}

func (t *Transaction) UpdateSpec(caseSensitive bool) *UpdateSpec {
	return NewUpdateSpec(t, caseSensitive)
}

// ReplaceSortOrder stages order as the table's new default sort order,
// the analogue of Java's Table.replaceSortOrder() / BaseReplaceSortOrder.
// An equivalent historical order is reused without adding it again.
// Otherwise the metadata builder assigns a fresh ID, so order's ID is
// ignored. The commit is fenced by AssertDefaultSortOrderID, matching
// UpdateRequirements.forUpdateTable on SetDefaultSortOrder. Replacing
// the default with a field-identical order is a no-op.
func (t *Transaction) ReplaceSortOrder(order SortOrder) error {
	_, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	meta := planning.meta
	if cur, err := meta.GetSortOrderByID(meta.defaultSortOrderID); err == nil && sameSortFields(*cur, order) {
		return nil
	}

	reqs := []Requirement{AssertDefaultSortOrderID(planning.tbl.Metadata().DefaultSortOrder())}
	orderID := meta.reuseOrCreateNewSortOrderID(&order)
	if previous, err := meta.GetSortOrderByID(orderID); err == nil {
		if err := order.CheckCompatibility(meta.CurrentSchema()); err != nil {
			return err
		}

		// Reuse a concrete ID: -1 could refer to a different order added
		// earlier in this transaction.
		return t.apply([]Update{NewSetDefaultSortOrderUpdate(previous.OrderID())}, reqs)
	}

	return t.apply([]Update{NewAddSortOrderUpdate(&order), NewSetDefaultSortOrderUpdate(-1)}, reqs)
}

func sameSortFields(a, b SortOrder) bool {
	if a.Len() != b.Len() {
		return false
	}
	for i := range a.Len() {
		if !a.Field(i).Equals(b.Field(i)) {
			return false
		}
	}

	return true
}

// UpdateSchema creates a new UpdateSchema instance for managing schema changes
// within this transaction.
//
// Parameters:
//   - caseSensitive: If true, field name lookups are case-sensitive; if false,
//     field names are matched case-insensitively.
//   - allowIncompatibleChanges: If true, allows schema changes that would normally
//     be rejected for being incompatible (e.g., adding required fields without
//     default values, changing field types in non-promotable ways, or changing
//     column nullability from optional to required).
//   - opts: Optional configuration functions to customize the UpdateSchema behavior.
//
// Returns an UpdateSchema instance that can be used to build and apply schema changes.
func (t *Transaction) UpdateSchema(caseSensitive bool, allowIncompatibleChanges bool, opts ...UpdateSchemaOption) *UpdateSchema {
	return NewUpdateSchema(t, caseSensitive, allowIncompatibleChanges, opts...)
}

type expireSnapshotsCfg struct {
	minSnapshotsToKeep *int
	maxSnapshotAgeMs   *int64
	postCommit         bool
	validationErr      error
}

// Keep calls that staged no updates so retries can replan them.
type expirationRecord struct {
	cfg   expireSnapshotsCfg
	nowMs int64

	// pos and count refer to the original staged updates, not a retry's plan.
	pos, count int

	walked []string

	laterCheckedRefs []string
}

type ExpireSnapshotsOpt func(*expireSnapshotsCfg)

// WithRetainLast sets the minimum number of snapshots to keep per branch,
// regardless of age. It overrides the MinSnapshotsToKeepKey table property for
// this call. Snapshots beyond this count become eligible for expiry only once
// they are also older than the configured age (see WithOlderThan).
func WithRetainLast(n int) ExpireSnapshotsOpt {
	return func(cfg *expireSnapshotsCfg) {
		cfg.minSnapshotsToKeep = &n
		if n < 1 && cfg.validationErr == nil {
			cfg.validationErr = errors.New("retain-last must be at least 1")
		}
	}
}

// WithOlderThan expires snapshots older than the given duration, measured from
// the current time. It overrides the MaxSnapshotAgeMsKey table property for this
// call. The most recent snapshots are still retained up to the count set by
// WithRetainLast. This option does not expire branches or tags based on their
// age; configure MaxRefAgeMsKey on the ref or table for that.
func WithOlderThan(t time.Duration) ExpireSnapshotsOpt {
	return func(cfg *expireSnapshotsCfg) {
		n := t.Milliseconds()
		cfg.maxSnapshotAgeMs = &n
		if t < 0 && cfg.validationErr == nil {
			cfg.validationErr = errors.New("snapshot age must be non-negative")
		}
	}
}

// WithPostCommit controls whether orphaned files (manifests, manifest lists,
// data files) are deleted immediately after expiring snapshots. Defaults to true.
// Set to false to defer file deletion to a separate maintenance job, avoiding
// conflicts with in-flight queries that may still reference those files.
func WithPostCommit(postCommit bool) ExpireSnapshotsOpt {
	return func(cfg *expireSnapshotsCfg) {
		cfg.postCommit = postCommit
	}
}

func getRetentionInt(props iceberg.Properties, standardKey, legacyKey string, defaultValue int) int {
	if _, ok := props[standardKey]; ok {
		return props.GetInt(standardKey, defaultValue)
	}

	return props.GetInt(legacyKey, defaultValue)
}

func getRetentionInt64(props iceberg.Properties, standardKey, legacyKey string, defaultValue int64) int64 {
	if _, ok := props[standardKey]; ok {
		return props.GetInt64(standardKey, defaultValue)
	}

	return props.GetInt64(legacyKey, defaultValue)
}

// ExpireSnapshots removes expired snapshots from the table metadata, staging
// the changes on the transaction. Call [Transaction.Commit] to persist them.
//
// A snapshot is retained when it is referenced by a branch or tag, or when it
// is needed to satisfy the retention rules. Retention is resolved per ref,
// with reference age falling back through the ref's max-ref-age-ms, the table's
// MaxRefAgeMsKey property, and the specification default. Snapshot age falls
// back through the ref's own settings, the options passed here, and finally the
// table's MinSnapshotsToKeepKey and MaxSnapshotAgeMsKey properties. The snapshot
// a retained ref points at is always kept, for every branch and tag, so expiry
// can never leave a ref referencing a snapshot that no longer exists.
//
// By default the now-unreferenced manifests, manifest lists, and data files are
// deleted once the commit lands; pass WithPostCommit(false) to defer that
// cleanup to a separate maintenance job and avoid racing in-flight readers.
//
//	txn := tbl.NewTransaction()
//	err := txn.ExpireSnapshots(ctx,
//		table.WithOlderThan(7*24*time.Hour),
//		table.WithRetainLast(10),
//	)
//	if err != nil {
//		// ...
//	}
//	newTbl, err := txn.Commit(ctx)
//
// After refresh, a retry or resumed commit replans the expiry at its original
// position, with this call's options and cutoff time. Replanning retains
// snapshots made reachable by concurrent commits, including rollback targets
// and new branch heads. It can expire snapshots that a concurrent append moved
// outside retention. On each attempt, an expiry that removes snapshots or
// refs requires the refs it read to be unchanged since loading or refreshing
// the table.
//
// Retries replan even if staging or an earlier attempt produced no expiry
// updates. If no updates remain, Commit returns the refreshed table without
// committing. A transaction containing only expiries with no updates makes no
// commit attempt and never refreshes or replans.
//
// Snapshot expiration requires complete history even when the plan is empty.
// On a refs-only REST table, expiration loads full history on demand for the
// transaction's metadata revision. Staging fails with ErrInvalidOperation
// if the catalog cannot supply that history or the table has advanced.
// Retries also request full history before replaying the expiration.
//
// The replay failures that make the transaction unusable are listed on
// ErrTransactionUnusable.
//
// The "iceberg expire-snapshots" CLI command wraps the same operation.
func (t *Transaction) ExpireSnapshots(ctx context.Context, opts ...ExpireSnapshotsOpt) error {
	var (
		cfg   = expireSnapshotsCfg{postCommit: true}
		nowMs = time.Now().UnixMilli()
	)

	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.validationErr != nil {
		return cfg.validationErr
	}
	if err := t.checkNotNil(); err != nil {
		return err
	}
	t.mx.Lock()
	defer t.mx.Unlock()

	meta, err := t.txnMeta()
	if err != nil {
		return err
	}
	if err := t.checkUsable(); err != nil {
		return err
	}
	if err := validateGCEnabledForSnapshotExpiration(meta.props); err != nil {
		return err
	}
	base := t.tbl
	if base.snapshotHistoryRefsOnly {
		base, meta, err = loadStagedSnapshotHistory(ctx, base, meta, errSnapshotHistoryIncompleteForExpiration, ErrInvalidOperation)
		if err != nil {
			return err
		}
	}

	updates, walked, err := planExpiration(meta, cfg, nowMs)
	if err != nil {
		return err
	}

	rec := expirationRecord{
		cfg:    cfg,
		nowMs:  nowMs,
		walked: walked,
	}
	rec.pos = len(meta.updates)
	original := t.meta
	t.meta = meta
	if err := t.applyLocked(updates, nil); err != nil {
		t.meta = original

		return err
	}
	t.tbl = base
	rec.count = len(t.meta.updates) - rec.pos
	t.expirations = append(t.expirations, rec)

	return nil
}

func removedRefs(updates []Update) []string {
	var refs []string
	for _, u := range updates {
		if r, ok := u.(*removeSnapshotRefUpdate); ok {
			refs = append(refs, r.RefName)
		}
	}

	return refs
}

func planExpiration(meta *MetadataBuilder, cfg expireSnapshotsCfg, nowMs int64) ([]Update, []string, error) {
	var (
		updates     []Update
		walked      = make([]string, 0, len(meta.refs))
		snapsToKeep = make(map[int64]struct{})
	)

	// Read table-level retention properties as the last-resort defaults,
	// mirroring the Java implementation. The unprefixed property names are
	// retained as compatibility fallbacks for tables created by older Go
	// versions.
	propMaxRefAgeMs := getRetentionInt64(
		meta.props, MaxRefAgeMsKey, legacyMaxRefAgeMsKey, MaxRefAgeMsDefault,
	)
	propMinSnapshotsToKeep := getRetentionInt(
		meta.props, MinSnapshotsToKeepKey, legacyMinSnapshotsToKeepKey, MinSnapshotsToKeepDefault,
	)
	propMaxSnapshotAgeMs := getRetentionInt64(
		meta.props, MaxSnapshotAgeMsKey, legacyMaxSnapshotAgeMsKey, MaxSnapshotAgeMsDefault,
	)
	defaultMaxSnapshotAgeMs := propMaxSnapshotAgeMs
	if cfg.maxSnapshotAgeMs != nil {
		defaultMaxSnapshotAgeMs = *cfg.maxSnapshotAgeMs
	}
	snapshots, err := meta.snapshotsForFullScan()
	if err != nil {
		return nil, nil, err
	}

	lookup := func(id int64) *Snapshot {
		s, _ := meta.SnapshotByID(id)

		return s
	}

	retainedRefs := make(map[string]SnapshotRef, len(meta.refs))
	for refName, ref := range meta.refs {
		walked = append(walked, refName)

		snap, err := meta.SnapshotByID(ref.SnapshotID)
		if err != nil {
			return nil, nil, err
		}

		maxRefAgeMs := cmp.Or(ref.MaxRefAgeMs, &propMaxRefAgeMs)

		refAge := nowMs - snap.TimestampMs
		if refAge > *maxRefAgeMs && refName != MainBranch {
			updates = append(updates, NewRemoveSnapshotRefUpdate(refName))

			continue
		}
		retainedRefs[refName] = ref

		// Retained regardless of age: the branch walk below can skip the head
		// when min-snapshots-to-keep is 0, and tags never run that walk.
		snapsToKeep[ref.SnapshotID] = struct{}{}

		if ref.Type != BranchRef {
			continue
		}

		var (
			minSnapshotsToKeep = cmp.Or(ref.MinSnapshotsToKeep, cfg.minSnapshotsToKeep, &propMinSnapshotsToKeep)
			maxSnapshotAgeMs   = cmp.Or(ref.MaxSnapshotAgeMs, cfg.maxSnapshotAgeMs, &propMaxSnapshotAgeMs)
		)

		for numSnapshots, snap := range AncestorsOf(ref.SnapshotID, lookup) {
			// Age against the single nowMs so this cutoff and the
			// unreferenced-snapshot cutoff below cannot disagree.
			snapAge := nowMs - snap.TimestampMs
			if (snapAge > *maxSnapshotAgeMs) && (numSnapshots >= *minSnapshotsToKeep) {
				break
			}

			snapsToKeep[snap.SnapshotID] = struct{}{}
		}
	}

	referencedSnapshots := make(map[int64]struct{})
	for _, ref := range retainedRefs {
		if ref.Type != BranchRef {
			referencedSnapshots[ref.SnapshotID] = struct{}{}

			continue
		}

		for _, snap := range AncestorsOf(ref.SnapshotID, lookup) {
			referencedSnapshots[snap.SnapshotID] = struct{}{}
		}
	}

	unreferencedSnapshotCutoff := nowMs - defaultMaxSnapshotAgeMs
	for _, snap := range snapshots {
		if _, referenced := referencedSnapshots[snap.SnapshotID]; referenced {
			continue
		}

		if snap.TimestampMs >= unreferencedSnapshotCutoff {
			snapsToKeep[snap.SnapshotID] = struct{}{}
		}
	}

	var snapsToDelete []int64

	for _, snap := range snapshots {
		if _, found := snapsToKeep[snap.SnapshotID]; !found {
			snapsToDelete = append(snapsToDelete, snap.SnapshotID)
		}
	}

	// Only add the update if there are actually snapshots to delete
	if len(snapsToDelete) > 0 {
		removal := NewRemoveSnapshotsUpdate(snapsToDelete, cfg.postCommit)
		if cfg.postCommit {
			removal.expired = captureExpired(snapsToDelete, lookup, slices.Values(meta.statisticsList), slices.Values(meta.partitionStatsList))
		}
		updates = append(updates, removal)
	}

	return updates, walked, nil
}

func (t *Transaction) AppendTable(ctx context.Context, tbl arrow.Table, batchSize int64, snapshotProps iceberg.Properties) error {
	if _, _, err := t.planningTransaction(); err != nil {
		return err
	}
	rdr := array.NewTableReader(tbl, batchSize)
	defer rdr.Release()

	return t.Append(ctx, rdr, snapshotProps)
}

func (t *Transaction) Append(ctx context.Context, rdr array.RecordReader, snapshotProps iceberg.Properties) error {
	base, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	meta := planning.meta
	fs, err := planning.tbl.fsF(ctx)
	if err != nil {
		return err
	}
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return err
	}
	appendFiles := planning.appendSnapshotProducer(meta, wfs, snapshotProps)
	itr := recordsToDataFiles(ctx, meta.loc, meta, recordWritingArgs{
		sc:        rdr.Schema(),
		itr:       array.IterFromReader(rdr),
		fs:        wfs,
		writeUUID: &appendFiles.commitUuid,
	})

	for df, err := range itr {
		if err != nil {
			return err
		}
		appendFiles.appendDataFile(df)
	}

	updates, reqs, err := appendFiles.commit(ctx)
	if err != nil {
		return err
	}

	return t.publishPlanning(base, planning, updates, reqs)
}

// ReplaceDataFilesByPath replaces data files identified by their storage paths.
// Unlike ReplaceDataFiles, it loads file metadata as needed.
//
// This stages an overwrite operation that may change logical table data.
// For pre-written, data-preserving files, use StageRewrittenDataFilesByPath.
//
// On v3 a removed data file's live deletion vector is removed with it.
func (t *Transaction) ReplaceDataFilesByPath(ctx context.Context, filesToDelete, filesToAdd []string, snapshotProps iceberg.Properties) error {
	base, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	meta := planning.meta
	if len(filesToDelete) == 0 {
		if len(filesToAdd) > 0 {
			return t.AddDataFilesByPath(ctx, filesToAdd, snapshotProps, false)
		}
	}

	var (
		setToDelete = make(map[string]struct{})
		setToAdd    = make(map[string]struct{})
	)

	for _, f := range filesToDelete {
		setToDelete[f] = struct{}{}
	}

	for _, f := range filesToAdd {
		setToAdd[f] = struct{}{}
	}

	if len(setToDelete) != len(filesToDelete) {
		return errors.New("delete file paths must be unique for ReplaceDataFilesByPath")
	}

	if len(setToAdd) != len(filesToAdd) {
		return errors.New("add file paths must be unique for ReplaceDataFilesByPath")
	}

	s := planning.planningSnapshot(meta)
	if s == nil {
		return fmt.Errorf("%w: cannot replace files in a table without an existing snapshot", ErrInvalidOperation)
	}

	fs, err := planning.tbl.fsF(ctx)
	if err != nil {
		return err
	}
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return err
	}

	markedForDeletion := make([]iceberg.DataFile, 0, len(setToDelete))
	for df, err := range s.dataFiles(ctx, fs, nil) {
		if err != nil {
			return err
		}

		if _, ok := setToDelete[df.FilePath()]; ok {
			markedForDeletion = append(markedForDeletion, df)
		}

		if _, ok := setToAdd[df.FilePath()]; ok {
			return fmt.Errorf("cannot add files that are already referenced by table, files: %s", df.FilePath())
		}
	}

	if len(markedForDeletion) != len(setToDelete) {
		return errors.New("cannot delete files that do not belong to the table")
	}

	// On v3 every removed file takes its deletion vector with it.
	// DVs only exist from v3, so v2 skips the read.
	var dvs liveDeletionVectors
	if meta.formatVersion >= 3 && len(markedForDeletion) > 0 {
		if dvs, err = planning.readLiveDeletionVectors(ctx, fs); err != nil {
			return err
		}
	}

	if len(filesToAdd) > 0 {
		if err := validateNameMappingProperty(meta.props, meta.NameMapping()); err != nil {
			return err
		}
	}
	if err := planning.ensureNameMapping(); err != nil {
		return err
	}

	commitUUID := uuid.New()
	updater := planning.updateSnapshot(wfs, snapshotProps, OpOverwrite).mergeOverwrite(&commitUUID, nil)
	if len(setToAdd) > 0 {
		checkedManifests, err := manifestPaths(ctx, fs, s)
		if err != nil {
			return err
		}
		updater.trackReplacementPaths(setToAdd, checkedManifests)
	}

	for _, df := range markedForDeletion {
		dvs.removeDataFile(updater, df)
	}

	// ensureNameMapping above may have staged a name mapping on the planning
	// copy, so use its current builder before parsing files.
	meta = planning.meta
	dataFiles, err := filesToDataFiles(ctx, fs, meta, filesToAdd, 1, nil)
	if err != nil {
		return err
	}
	for _, dataFile := range dataFiles {
		updater.appendDataFile(dataFile)
	}

	updates, reqs, err := updater.commit(ctx)
	if err != nil {
		return err
	}

	if len(filesToAdd) > 0 {
		// A replacement gets a newer data sequence number, so it would stop a
		// concurrent equality delete from applying to the old file's rows.
		planning.validators = append(planning.validators, rewriteValidator(markedForDeletion))
	}

	return t.publishPlanning(base, planning, updates, reqs)
}

type partitionValidationField struct {
	id   int
	name string
}

// partitionValidationPlan contains the metadata needed to validate
// a data file's partition tuple against one partition spec. The field slice
// preserves spec order for deterministic missing-field errors. The plan is
// immutable after construction and can be reused for concurrent validation.
type partitionValidationPlan struct {
	specID           int
	fields           []partitionValidationField
	expectedFieldIDs map[int]struct{}
}

func newPartitionValidationPlan(spec *iceberg.PartitionSpec) *partitionValidationPlan {
	plan := &partitionValidationPlan{
		specID:           spec.ID(),
		fields:           make([]partitionValidationField, 0, spec.NumFields()),
		expectedFieldIDs: make(map[int]struct{}, spec.NumFields()),
	}

	for _, field := range spec.Fields() {
		plan.expectedFieldIDs[field.FieldID] = struct{}{}
		plan.fields = append(plan.fields, partitionValidationField{
			id:   field.FieldID,
			name: field.Name,
		})
	}

	return plan
}

func (p *partitionValidationPlan) validate(df iceberg.DataFile) error {
	partitionData := dataFilePartition(df)

	for _, field := range p.fields {
		if _, ok := partitionData[field.id]; !ok {
			return fmt.Errorf("missing partition value for field id %d (%s)", field.id, field.name)
		}
	}

	if len(partitionData) == len(p.expectedFieldIDs) {
		return nil
	}

	for fieldID := range partitionData {
		if _, ok := p.expectedFieldIDs[fieldID]; !ok {
			return fmt.Errorf("unknown partition field id %d for spec id %d", fieldID, p.specID)
		}
	}

	return nil
}

// validateDataFilesToAdd performs metadata-only validation for caller-provided
// DataFiles and returns a set of paths that passed validation.
func (t *Transaction) validateDataFilesToAdd(dataFiles []iceberg.DataFile, operation string) (map[string]struct{}, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}

	currentSpec, err := meta.CurrentSpec()
	if err != nil {
		return nil, fmt.Errorf("could not get current partition spec: %w", err)
	}
	if currentSpec == nil {
		return nil, errors.New("could not get current partition spec: no current partition spec found")
	}
	// The spec forbids committing files against a spec with an unknown
	// transform, whoever computed the partition tuple.
	if err := checkNoUnknownTransform(currentSpec); err != nil {
		return nil, fmt.Errorf("%s: %w", operation, err)
	}

	// A data file may target any partition spec registered in the table
	// metadata, not just the default: its manifest is written with that
	// spec (see snapshotProducer.manifestProducer). Cache validation plans
	// since files typically share a handful of specs.
	validationPlansByID := make(map[int32]*partitionValidationPlan)

	setToAdd := make(map[string]struct{}, len(dataFiles))

	for i, df := range dataFiles {
		if df == nil {
			return nil, fmt.Errorf("nil data file at index %d for %s", i, operation)
		}

		path := df.FilePath()
		if path == "" {
			return nil, fmt.Errorf("data file path cannot be empty for %s", operation)
		}

		if _, ok := setToAdd[path]; ok {
			return nil, fmt.Errorf("add data file paths must be unique for %s", operation)
		}
		setToAdd[path] = struct{}{}

		if df.ContentType() != iceberg.EntryContentData {
			return nil, fmt.Errorf("adding files other than data files is not yet implemented: file %s has content type %s for %s", path, df.ContentType(), operation)
		}

		switch df.FileFormat() {
		case iceberg.ParquetFile, iceberg.OrcFile, iceberg.AvroFile:
		default:
			return nil, fmt.Errorf("data file %s has invalid file format %s for %s", path, df.FileFormat(), operation)
		}

		plan, ok := validationPlansByID[df.SpecID()]
		if !ok {
			spec, err := meta.GetSpecByID(int(df.SpecID()))
			if err != nil || spec == nil {
				return nil, fmt.Errorf("data file %s has unregistered partition spec id %d for %s",
					path, df.SpecID(), operation)
			}
			if err := checkNoUnknownTransform(spec); err != nil {
				return nil, fmt.Errorf("data file %s for %s: %w", path, operation, err)
			}
			plan = newPartitionValidationPlan(spec)
			validationPlansByID[df.SpecID()] = plan
		}

		if err := plan.validate(df); err != nil {
			return nil, fmt.Errorf("data file %s has invalid partition data for %s: %w", path, operation, err)
		}

	}

	return setToAdd, nil
}

type deletionVectorBlobKey struct {
	path   string
	offset int64
	length int64
}

type deleteFilesToAddSet struct {
	paths    map[string]struct{}
	dvPaths  map[string]struct{}
	dvBlobs  map[deletionVectorBlobKey]struct{}
	dvsByRef map[string]rewriteDeleteFileAddition
}

// validateDeletionVectorToAdd is safe on any DataFile and no-ops on non-DVs.
func validateDeletionVectorToAdd(df iceberg.DataFile, formatVersion int, operation string) error {
	if !IsDeletionVector(df) {
		return nil
	}
	path := df.FilePath()
	if formatVersion < 3 {
		return fmt.Errorf("deletion vector %s requires table format version >= 3 for %s", path, operation)
	}
	if ref := df.ReferencedDataFile(); ref == nil || *ref == "" {
		return fmt.Errorf("deletion vector %s is missing referenced_data_file for %s", path, operation)
	}
	offset := df.ContentOffset()
	if offset == nil {
		return fmt.Errorf("deletion vector %s is missing content_offset for %s", path, operation)
	}
	if *offset < 0 {
		return fmt.Errorf("deletion vector %s has invalid content_offset %d for %s", path, *offset, operation)
	}
	length := df.ContentSizeInBytes()
	if length == nil {
		return fmt.Errorf("deletion vector %s is missing content_size_in_bytes for %s", path, operation)
	}
	if *length <= 0 {
		return fmt.Errorf("deletion vector %s has invalid content_size_in_bytes %d for %s", path, *length, operation)
	}

	return nil
}

// validateDeleteFilesToAdd performs metadata-only validation for delete files
// supplied to a rewrite. Delete files may use an older partition spec, so the
// partition values are checked against the spec carried by each file rather
// than only against the table's current spec.
func (t *Transaction) validateDeleteFilesToAdd(deleteFiles []rewriteDeleteFileAddition, operation string) (*deleteFilesToAddSet, error) {
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}
	setToAdd := &deleteFilesToAddSet{
		paths: make(map[string]struct{}, len(deleteFiles)),
	}
	if len(deleteFiles) == 0 {
		return setToAdd, nil
	}
	if meta.formatVersion < 2 {
		return nil, fmt.Errorf("delete files require table format version >= 2, got v%d", meta.formatVersion)
	}
	validationPlansByID := make(map[int32]*partitionValidationPlan)

	for i, addition := range deleteFiles {
		df := addition.file
		if df == nil {
			return nil, fmt.Errorf("nil delete file at index %d for %s", i, operation)
		}
		if addition.dataSequenceNumber != nil && *addition.dataSequenceNumber < 0 {
			return nil, fmt.Errorf("delete file %s has invalid data sequence number %d for %s",
				df.FilePath(), *addition.dataSequenceNumber, operation)
		}
		path := df.FilePath()
		if path == "" {
			return nil, fmt.Errorf("delete file path cannot be empty for %s", operation)
		}
		_, pathAlreadyAdded := setToAdd.paths[path]
		setToAdd.paths[path] = struct{}{}

		switch df.ContentType() {
		case iceberg.EntryContentPosDeletes, iceberg.EntryContentEqDeletes:
		default:
			return nil, fmt.Errorf("adding non-delete file %s has content type %s for %s", path, df.ContentType(), operation)
		}

		plan, ok := validationPlansByID[df.SpecID()]
		if !ok {
			spec, err := meta.GetSpecByID(int(df.SpecID()))
			if err != nil {
				return nil, fmt.Errorf("delete file %s references unknown partition spec id %d for %s: %w", path, df.SpecID(), operation, err)
			}
			if spec == nil {
				return nil, fmt.Errorf("delete file %s references unknown partition spec id %d for %s", path, df.SpecID(), operation)
			}
			plan = newPartitionValidationPlan(spec)
			validationPlansByID[df.SpecID()] = plan
		}
		if err := plan.validate(df); err != nil {
			return nil, fmt.Errorf("delete file %s has invalid partition data for %s: %w", path, operation, err)
		}

		if df.ContentType() == iceberg.EntryContentEqDeletes {
			eqIDs := df.EqualityFieldIDs()
			if len(eqIDs) == 0 {
				return nil, fmt.Errorf("equality delete file must have non-empty EqualityFieldIDs: %s", path)
			}
			if err := validateRewriteEqualityFieldIDs(meta.schemaList, eqIDs); err != nil {
				return nil, fmt.Errorf("invalid equality delete file %s: %w", path, err)
			}
		}

		if !IsDeletionVector(df) {
			if meta.formatVersion >= 3 && df.ContentType() == iceberg.EntryContentPosDeletes {
				return nil, fmt.Errorf("position delete file %s must be a deletion vector for v%d table for %s",
					path, meta.formatVersion, operation)
			}
			if pathAlreadyAdded {
				if _, ok := setToAdd.dvPaths[path]; ok {
					return nil, fmt.Errorf("delete file path %s cannot identify both a deletion vector container and a regular delete file for %s",
						path, operation)
				}

				return nil, fmt.Errorf("add delete file paths must be unique for %s", operation)
			}

			continue
		}

		if err := validateDeletionVectorToAdd(df, meta.formatVersion, operation); err != nil {
			return nil, err
		}
		// non-nil: validateDeletionVectorToAdd checked all three.
		ref, offset, length := df.ReferencedDataFile(), df.ContentOffset(), df.ContentSizeInBytes()

		blob := deletionVectorBlobKey{path: path, offset: *offset, length: *length}
		if setToAdd.dvBlobs == nil {
			setToAdd.dvBlobs = make(map[deletionVectorBlobKey]struct{}, len(deleteFiles))
		}
		if _, ok := setToAdd.dvBlobs[blob]; ok {
			return nil, fmt.Errorf("deletion vector blob identity must be unique for %s: %s at offset %d with length %d",
				operation, path, *offset, *length)
		}
		if _, ok := setToAdd.dvsByRef[*ref]; ok {
			return nil, fmt.Errorf("deletion vectors to add must reference distinct data files for %s: %s",
				operation, *ref)
		}
		if pathAlreadyAdded {
			if _, ok := setToAdd.dvPaths[path]; !ok {
				return nil, fmt.Errorf("delete file path %s cannot identify both a deletion vector container and a regular delete file for %s",
					path, operation)
			}
		}
		if setToAdd.dvPaths == nil {
			setToAdd.dvPaths = make(map[string]struct{}, len(deleteFiles))
		}
		if setToAdd.dvsByRef == nil {
			setToAdd.dvsByRef = make(map[string]rewriteDeleteFileAddition, len(deleteFiles))
		}
		setToAdd.dvPaths[path] = struct{}{}
		setToAdd.dvBlobs[blob] = struct{}{}
		setToAdd.dvsByRef[*ref] = addition
	}

	return setToAdd, nil
}

// validateRewriteEqualityFieldIDs accepts fields retained only in schema
// history. Rewriting an existing equality delete must preserve its original
// key even after a key column has been dropped from the current schema.
func validateRewriteEqualityFieldIDs(schemas []*iceberg.Schema, fieldIDs []int) error {
	return validateEqualityKeyFields(schemas, fieldIDs)
}

type rewriteFileState struct {
	file               iceberg.DataFile
	dataSequenceNumber int64
}

// validateAddedDeletionVectorTargets guarantees that each new DV has the same
// partition as its target, applies to the target by sequence number, and cannot
// suppress a surviving position-delete file that may still apply. File-scoped
// deletes are matched by referenced_data_file or file_path bounds;
// partition-scoped deletes use the same spec/partition tuple fallback as scan
// and rewrite conflict planning.
func validateAddedDeletionVectorTargets(
	dvsByRef map[string]rewriteDeleteFileAddition,
	liveDataFiles map[string]rewriteFileState,
	survivingPositionDeletes []rewriteFileState,
	defaultDeleteSequenceNumber int64,
) error {
	for ref, addition := range dvsByRef {
		dataState, ok := liveDataFiles[ref]
		if !ok {
			return fmt.Errorf("%w: deletion vector references data file that will not exist in the rewritten snapshot: %s",
				ErrInvalidOperation, ref)
		}
		dataFile := dataState.file

		partitionKey, err := canonicalPartitionKey(dataFile.SpecID(), dataFilePartition(dataFile))
		if err != nil {
			return fmt.Errorf("building partition key for deletion vector target %s (spec %d): %w",
				ref, dataFile.SpecID(), err)
		}
		dvPartitionKey, err := canonicalPartitionKey(addition.file.SpecID(), dataFilePartition(addition.file))
		if err != nil {
			return fmt.Errorf("building partition key for deletion vector %s (spec %d): %w",
				addition.file.FilePath(), addition.file.SpecID(), err)
		}
		if dvPartitionKey != partitionKey {
			return fmt.Errorf("%w: deletion vector %s has partition spec or values that do not match referenced data file %s",
				ErrInvalidOperation, addition.file.FilePath(), ref)
		}

		dvSequenceNumber := defaultDeleteSequenceNumber
		if addition.dataSequenceNumber != nil {
			dvSequenceNumber = *addition.dataSequenceNumber
		}
		if dataState.dataSequenceNumber < 0 {
			return fmt.Errorf("%w: referenced data file %s has no data sequence number",
				ErrInvalidOperation, ref)
		}
		if dataState.dataSequenceNumber > dvSequenceNumber {
			return fmt.Errorf("%w: deletion vector %s with data sequence number %d does not apply to referenced data file %s with data sequence number %d",
				ErrInvalidOperation, addition.file.FilePath(), dvSequenceNumber, ref, dataState.dataSequenceNumber)
		}

		for _, deleteState := range survivingPositionDeletes {
			if deleteState.dataSequenceNumber >= 0 && dataState.dataSequenceNumber > deleteState.dataSequenceNumber {
				continue
			}
			deleteFile := deleteState.file
			if target := referencedDataFilePath(deleteFile); target != "" {
				if target == ref {
					return fmt.Errorf("%w: adding a deletion vector for %s requires replacing all applicable position-delete files; %s would survive",
						ErrInvalidOperation, ref, deleteFile.FilePath())
				}

				continue
			}

			deletePartitionKey, err := canonicalPartitionKey(deleteFile.SpecID(), dataFilePartition(deleteFile))
			if err != nil {
				return fmt.Errorf("building partition key for surviving position-delete file %s (spec %d): %w",
					deleteFile.FilePath(), deleteFile.SpecID(), err)
			}
			if deletePartitionKey == partitionKey {
				return fmt.Errorf("%w: adding a deletion vector for %s requires replacing all applicable position-delete files; partition-scoped file %s would survive",
					ErrInvalidOperation, ref, deleteFile.FilePath())
			}
		}
	}

	return nil
}

// WriteOption is an option for methods that operate on pre-built DataFile objects.
type WriteOption func(*dataFileCfg)

type dataFileCfg struct {
	skipAutoNameMapping          bool
	skipDuplicateCheck           bool
	skipReplacementPathTracking  bool
	rewriteSemantics             bool
	rewriteFromSnapshotID        *int64
	equalityDeleteToDVConversion bool
	dataSequenceNumber           *int64
	// Keep dataFileCfg comparable because it is part of WriteOption's signature.
	compactionSourceRowLineage *map[string]CompactionSourceRowLineage
}

func (cfg dataFileCfg) compactionLineage() map[string]CompactionSourceRowLineage {
	if cfg.compactionSourceRowLineage == nil {
		return nil
	}

	return *cfg.compactionSourceRowLineage
}

func withCompactionSourceRowLineage(lineage map[string]CompactionSourceRowLineage) WriteOption {
	return func(cfg *dataFileCfg) {
		cfg.compactionSourceRowLineage = &lineage
	}
}

// withRewriteSemantics marks an overwrite/replace operation as a
// rewrite (compaction) rather than a user-facing overwrite. The
// overwrite producer's default pre-commit conflict validator is
// suppressed in favor of the rewrite-specific validator built by
// [rewriteValidator] and queued onto the transaction's validator list.
//
// Unexported: the only safe way to flip this flag is via the
// [RewriteFiles] builder ([Transaction.NewRewrite]), which always
// pairs the suppression with the matching validator. Direct callers
// of [Transaction.ReplaceFiles] cannot bypass overwrite isolation.
func withRewriteSemantics() WriteOption {
	return func(cfg *dataFileCfg) {
		cfg.rewriteSemantics = true
	}
}

func withSkipReplacementPathTracking() WriteOption {
	return func(cfg *dataFileCfg) {
		cfg.skipReplacementPathTracking = true
	}
}

// withEqualityDeleteToDVConversion marks a rewrite that replaces equality
// deletes with file-scoped deletion vectors. The caller has resolved each
// equality delete against the data files in the pinned snapshot and merged any
// existing positional deletes into each new vector.
func withEqualityDeleteToDVConversion() WriteOption {
	return func(cfg *dataFileCfg) {
		cfg.equalityDeleteToDVConversion = true
	}
}

func withDataSequenceNumber(seq int64) WriteOption {
	return func(cfg *dataFileCfg) {
		seqCopy := seq
		cfg.dataSequenceNumber = &seqCopy
	}
}

// WithoutAutoNameMapping disables the automatic setting of the schema name
// mapping in table properties. By default, methods like [Transaction.AddDataFiles]
// and [Transaction.ReplaceDataFiles] will set the name mapping if
// one does not already exist. This option is useful when working with catalogs
// (such as Databricks Unity Catalog) that reject the name mapping property.
func WithoutAutoNameMapping() WriteOption {
	return func(cfg *dataFileCfg) {
		cfg.skipAutoNameMapping = true
	}
}

// WithoutDuplicateCheck disables the duplicate file path check against
// existing data files in the current snapshot. By default, [Transaction.AddDataFiles]
// scans all manifests to ensure no file being added already exists in the
// table. For tables with many manifests this scan can be expensive because
// each manifest must be read from storage. Use this option when the caller
// can guarantee that the files being added are not already in the table.
// It also disables the commit-time check against files that concurrent
// commits added.
func WithoutDuplicateCheck() WriteOption {
	return func(cfg *dataFileCfg) {
		cfg.skipDuplicateCheck = true
	}
}

// ensureNameMapping sets the schema name mapping in table properties if one
// does not already exist. This is extracted as a helper so it can be called
// from any method that accepts WriteOption.
func (t *Transaction) ensureNameMapping() error {
	meta, err := t.txnMeta()
	if err != nil {
		return err
	}

	if _, exists := meta.props[DefaultNameMappingKey]; !exists {
		nameMapping := meta.CurrentSchema().NameMapping()
		mappingJson, err := json.Marshal(nameMapping)
		if err != nil {
			return err
		}

		return t.SetProperties(iceberg.Properties{DefaultNameMappingKey: string(mappingJson)})
	}

	return nil
}

// AddDataFiles adds pre-built DataFiles to the table without scanning them from storage.
// This is useful for clients who have already constructed DataFile objects with metadata,
// avoiding the need to read files to extract schema and statistics.
//
// Unlike AddDataFilesByPath, this method does not read files from storage. It validates only metadata
// that can be checked without opening files (for example spec-id and partition field IDs).
//
// Each DataFile may target any partition spec registered in the table metadata,
// identified by its SpecID; files are grouped into one manifest per spec. This
// permits writers to continue producing data under a previous spec after a
// partition evolution, and rewrites that migrate files between specs.
// Unregistered spec ids are rejected.
//
// By default this method automatically sets the schema name mapping in table
// properties if one does not already exist. Pass [WithoutAutoNameMapping] to
// disable this behavior, for example when working with catalogs that reject
// the name mapping property.
//
// Unless [WithoutDuplicateCheck] is passed, it fails if a file path is already
// in the table, and the commit fails with ErrDuplicateDataFiles if a
// concurrent commit added one of the same paths first.
//
// Callers are responsible for ensuring each DataFile is valid and consistent with the table.
// Supplying incorrect DataFile metadata can produce an invalid snapshot and break reads.
// For v3 tables, new files inherit their first row IDs at commit time.
// Any FirstRowID supplied on an added file is ignored.
func (t *Transaction) AddDataFiles(ctx context.Context, dataFiles []iceberg.DataFile, snapshotProps iceberg.Properties, opts ...WriteOption) error {
	base, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	if len(dataFiles) == 0 {
		return nil
	}

	var cfg dataFileCfg
	for _, o := range opts {
		o(&cfg)
	}

	setToAdd, err := planning.validateDataFilesToAdd(dataFiles, "AddDataFiles")
	if err != nil {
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

	if !cfg.skipAutoNameMapping {
		if err := planning.ensureNameMapping(); err != nil {
			return err
		}
	}

	// ensureNameMapping above may have staged a name mapping on the planning
	// copy, so use its current builder before inspecting the snapshot and
	// creating the producer.
	meta := planning.meta

	var checkedManifests map[string]struct{}
	if !cfg.skipDuplicateCheck {
		if s := planning.planningSnapshot(meta); s != nil {
			referenced := make([]string, 0)
			for df, err := range s.dataFiles(ctx, fs, nil) {
				if err != nil {
					return err
				}

				if _, ok := setToAdd[df.FilePath()]; ok {
					referenced = append(referenced, df.FilePath())
				}
			}

			if len(referenced) > 0 {
				return fmt.Errorf("cannot add files that are already referenced by table, files: %v", referenced)
			}
			if checkedManifests, err = manifestPaths(ctx, fs, s); err != nil {
				return err
			}
		}
	}

	appendFiles := planning.appendSnapshotProducer(meta, wfs, snapshotProps)
	if !cfg.skipDuplicateCheck {
		appendFiles.trackReplacementPaths(setToAdd, checkedManifests)
	}
	for _, df := range dataFiles {
		appendFiles.appendDataFile(df)
	}

	updates, reqs, err := appendFiles.commit(ctx)
	if err != nil {
		return err
	}

	return t.publishPlanning(base, planning, updates, reqs)
}

// ReplaceDataFiles replaces files using pre-built DataFile objects.
// This avoids scanning files to extract schema and statistics - the caller provides
// DataFile objects directly with all required metadata.
//
// For the files to add, use iceberg.NewDataFileBuilder to construct DataFile objects
// with the appropriate metadata (path, record count, file size, partition values).
//
// This method does not open files. It validates only metadata that can be checked
// without reading file contents.
//
// By default this method automatically sets the schema name mapping in table
// properties if one does not already exist. Pass [WithoutAutoNameMapping] to
// disable this behavior, for example when working with catalogs that reject
// the name mapping property.
//
// Callers are responsible for ensuring each DataFile is valid and consistent with the table.
// Supplying incorrect DataFile metadata can produce an invalid snapshot and break reads.
//
// On v3 a removed data file's live deletion vector is removed with it.
//
// This is useful when:
//   - Files are written via a separate I/O path and metadata is already known
//   - Avoiding file scanning improves performance or reliability
//   - Working with storage systems where immediate file reads may be unreliable
func (t *Transaction) ReplaceDataFiles(ctx context.Context, filesToDelete, filesToAdd []iceberg.DataFile, snapshotProps iceberg.Properties, opts ...WriteOption) (err error) {
	base, planning, err := t.rewritePlanningTransaction()
	if err != nil {
		return err
	}
	if len(filesToDelete) == 0 {
		if len(filesToAdd) > 0 {
			return t.AddDataFiles(ctx, filesToAdd, snapshotProps, opts...)
		}

		if err := t.checkNotNil(); err != nil {
			return err
		}
		t.mx.Lock()
		defer t.mx.Unlock()
		_, err := t.txnMeta()

		return err
	}

	meta := planning.meta
	var cfg dataFileCfg
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.dataSequenceNumber != nil && *cfg.dataSequenceNumber > meta.nextSequenceNumber() {
		return fmt.Errorf("%w: data sequence number %d cannot be greater than new snapshot sequence number %d",
			ErrInvalidOperation, *cfg.dataSequenceNumber, meta.nextSequenceNumber())
	}

	setToAdd, err := planning.validateDataFilesToAdd(filesToAdd, "ReplaceDataFiles")
	if err != nil {
		return err
	}

	setToDelete := make(map[string]struct{}, len(filesToDelete))
	for i, df := range filesToDelete {
		if df == nil {
			return fmt.Errorf("nil data file at index %d for ReplaceDataFiles", i)
		}

		path := df.FilePath()
		if path == "" {
			return errors.New("delete data file paths must be non-empty for ReplaceDataFiles")
		}

		if _, ok := setToDelete[path]; ok {
			return errors.New("delete data file paths must be unique for ReplaceDataFiles")
		}
		setToDelete[path] = struct{}{}
	}

	s := planning.planningSnapshot(meta)
	if s == nil {
		return fmt.Errorf("%w: cannot replace files in a table without an existing snapshot", ErrInvalidOperation)
	}
	if err := planning.validateRewriteFromSnapshot(ctx, s, cfg.rewriteFromSnapshotID, filesToDelete); err != nil {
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

	markedForDeletion := make([]iceberg.DataFile, 0, len(setToDelete))
	for entry, err := range s.entries(ctx, fs, iceberg.ManifestContentData, true) {
		if err != nil {
			return err
		}

		df := entry.DataFile()
		if _, ok := setToDelete[df.FilePath()]; ok {
			if lineage, ok := cfg.compactionLineage()[df.FilePath()]; ok {
				if err := lineage.validate(entry); err != nil {
					return err
				}
			}
			markedForDeletion = append(markedForDeletion, df)
		}

		if _, ok := setToAdd[df.FilePath()]; ok {
			return fmt.Errorf("cannot add files that are already referenced by table, files: %s", df.FilePath())
		}
	}

	if len(markedForDeletion) != len(setToDelete) {
		return errors.New("cannot delete files that do not belong to the table")
	}

	// On v3 every removed file takes its deletion vector with it.
	// DVs only exist from v3, so v2 skips the read.
	var dvs liveDeletionVectors
	if meta.formatVersion >= 3 {
		if dvs, err = planning.readLiveDeletionVectors(ctx, fs); err != nil {
			return err
		}
	}

	if !cfg.skipAutoNameMapping {
		if err := planning.ensureNameMapping(); err != nil {
			return err
		}
	}

	op := OpOverwrite
	if cfg.rewriteSemantics {
		op = OpReplace
	}

	commitUUID := uuid.New()
	updater := planning.updateSnapshot(wfs, snapshotProps, op).mergeOverwrite(&commitUUID, nil)
	if !cfg.skipReplacementPathTracking && len(setToAdd) > 0 {
		checkedManifests, err := manifestPaths(ctx, fs, s)
		if err != nil {
			return err
		}
		updater.trackReplacementPaths(setToAdd, checkedManifests)
	}
	if cfg.rewriteSemantics {
		updater.setSkipDefaultValidator(true)
	}
	if cfg.dataSequenceNumber != nil {
		updater.setNewDataFilesDataSequenceNumber(*cfg.dataSequenceNumber)
	}

	for _, df := range markedForDeletion {
		dvs.removeDataFile(updater, df)
	}
	updater.compactionSourceRowLineage = cfg.compactionLineage()

	for _, df := range filesToAdd {
		updater.appendDataFile(df)
	}

	var validator conflictValidatorFunc
	if len(filesToAdd) > 0 || cfg.rewriteSemantics {
		// Replacing data files must preserve deletes committed after the
		// replacement was planned. This is independent of overwrite isolation:
		// a newer replacement file would otherwise stop an older equality
		// delete from applying.
		validator = rewriteValidator(markedForDeletion)
	}

	return t.commitRewrite(ctx, base, s, updater, cfg.rewriteSemantics, validator)
}

// ReplaceFiles atomically replaces data files and removes associated delete files
// in a single snapshot. This is the commit primitive for compaction: old data files
// are replaced with new (compacted) data files, and delete files that are fully
// applied are removed. On v3 a removed data file's live deletion vector is
// removed with it, whether or not it is in deleteFilesToRemove.
func (t *Transaction) ReplaceFiles(ctx context.Context, dataFilesToDelete, dataFilesToAdd, deleteFilesToRemove []iceberg.DataFile, snapshotProps iceberg.Properties, opts ...WriteOption) error {
	return t.replaceFiles(ctx, dataFilesToDelete, dataFilesToAdd, nil, deleteFilesToRemove, nil, nil, snapshotProps, opts...)
}

// deleteParent identifies the snapshot used to select automatic position-delete
// removals. Pass nil when there are no such removals.
func (t *Transaction) replaceFiles(
	ctx context.Context,
	dataFilesToDelete, dataFilesToAdd []iceberg.DataFile,
	deleteParent *Snapshot,
	deleteFilesToRemove, autoDeleteFilesToRemove []iceberg.DataFile,
	deleteFilesToAdd []rewriteDeleteFileAddition,
	snapshotProps iceberg.Properties,
	opts ...WriteOption,
) (err error) {
	base, planning, err := t.rewritePlanningTransaction()
	if err != nil {
		return err
	}
	meta := planning.meta
	var cfg dataFileCfg
	for _, o := range opts {
		o(&cfg)
	}

	nextSequenceNumber := meta.nextSequenceNumber()
	if cfg.dataSequenceNumber != nil && *cfg.dataSequenceNumber > nextSequenceNumber {
		return fmt.Errorf("%w: data sequence number %d cannot be greater than new snapshot sequence number %d",
			ErrInvalidOperation, *cfg.dataSequenceNumber, nextSequenceNumber)
	}

	// Delegate data-only replacements to the existing logic.
	if len(deleteFilesToRemove) == 0 && len(autoDeleteFilesToRemove) == 0 && len(deleteFilesToAdd) == 0 {
		return t.ReplaceDataFiles(ctx, dataFilesToDelete, dataFilesToAdd, snapshotProps, opts...)
	}
	if len(deleteFilesToAdd) > 0 && len(deleteFilesToRemove) == 0 {
		return fmt.Errorf("%w: adding delete files requires replacing at least one existing delete file",
			ErrInvalidOperation)
	}

	setToAdd, err := planning.validateDataFilesToAdd(dataFilesToAdd, "ReplaceFiles")
	if err != nil {
		return err
	}
	setDeleteFilesToAdd, err := planning.validateDeleteFilesToAdd(deleteFilesToAdd, "ReplaceFiles")
	if err != nil {
		return err
	}
	for path := range setDeleteFilesToAdd.paths {
		if _, ok := setToAdd[path]; ok {
			return fmt.Errorf("data and delete file paths must be unique for ReplaceFiles: %s", path)
		}
	}

	setToDelete := make(map[string]struct{}, len(dataFilesToDelete))
	for i, df := range dataFilesToDelete {
		if df == nil {
			return fmt.Errorf("nil data file at index %d for ReplaceFiles", i)
		}
		path := df.FilePath()
		if path == "" {
			return errors.New("delete data file paths must be non-empty for ReplaceFiles")
		}
		if _, ok := setToDelete[path]; ok {
			return errors.New("delete data file paths must be unique for ReplaceFiles")
		}
		setToDelete[path] = struct{}{}
	}

	setDeleteFilesToRemove := make(map[string]struct{}, len(deleteFilesToRemove))
	dvsToRemoveByRef := make(map[string]iceberg.DataFile, len(deleteFilesToRemove))
	for i, df := range deleteFilesToRemove {
		if df == nil {
			return fmt.Errorf("nil delete file at index %d for ReplaceFiles", i)
		}
		path := df.FilePath()
		if path == "" {
			return errors.New("delete file paths must be non-empty for ReplaceFiles")
		}
		if IsDeletionVector(df) {
			ref := iceberginternal.BorrowedDataFileReferencedDataFile(df)
			if ref == nil {
				return errors.New("deletion vector to remove is missing referenced_data_file for ReplaceFiles")
			}
			if _, ok := dvsToRemoveByRef[*ref]; ok {
				return errors.New("deletion vectors to remove must reference distinct data files for ReplaceFiles")
			}
			dvsToRemoveByRef[*ref] = df

			continue
		}
		if _, ok := setDeleteFilesToRemove[path]; ok {
			return errors.New("delete file paths must be unique for ReplaceFiles")
		}
		setDeleteFilesToRemove[path] = struct{}{}
	}
	autoSetDeleteFilesToRemove := make(map[string]struct{}, len(autoDeleteFilesToRemove))
	autoDVsToRemoveByRef := make(map[string]iceberg.DataFile, len(autoDeleteFilesToRemove))
	for i, df := range autoDeleteFilesToRemove {
		if df == nil {
			return fmt.Errorf("nil automatic delete file at index %d for ReplaceFiles", i)
		}
		path := df.FilePath()
		if path == "" {
			return errors.New("automatic delete file paths must be non-empty for ReplaceFiles")
		}
		if IsDeletionVector(df) {
			ref := df.ReferencedDataFile()
			if ref == nil {
				return errors.New("automatic deletion vector to remove is missing referenced_data_file for ReplaceFiles")
			}
			if _, ok := dvsToRemoveByRef[*ref]; ok {
				return errors.New("delete vectors to remove must reference distinct data files for ReplaceFiles")
			}
			if _, ok := autoDVsToRemoveByRef[*ref]; ok {
				return errors.New("automatic deletion vectors to remove must reference distinct data files for ReplaceFiles")
			}
			autoDVsToRemoveByRef[*ref] = df

			continue
		}
		if _, ok := setDeleteFilesToRemove[path]; ok {
			return errors.New("delete file paths must be unique for ReplaceFiles")
		}
		if _, ok := autoSetDeleteFilesToRemove[path]; ok {
			return errors.New("automatic delete file paths must be unique for ReplaceFiles")
		}
		autoSetDeleteFilesToRemove[path] = struct{}{}
	}

	s := planning.planningSnapshot(meta)
	if s == nil {
		return fmt.Errorf("%w: cannot replace files in a table without an existing snapshot", ErrInvalidOperation)
	}
	if err := planning.validateRewriteFromSnapshot(ctx, s, cfg.rewriteFromSnapshotID, dataFilesToDelete); err != nil {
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

	if deleteParent != nil && deleteParent.SnapshotID != s.SnapshotID {
		return fmt.Errorf("%w: transaction head changed while selecting automatic delete removals; replan from the target branch", ErrCommitFailed)
	}

	// Scan all entries (data + delete files) in a single pass to validate
	// that all files to delete/remove actually exist in the table.
	markedDataForDeletion := make([]iceberg.DataFile, 0, len(setToDelete))
	markedDeleteForRemoval := make([]iceberg.DataFile, 0, len(setDeleteFilesToRemove))
	markedAutoDeleteForRemoval := make([]iceberg.DataFile, 0, len(autoSetDeleteFilesToRemove))
	markedDVsForRemoval := make(map[string]iceberg.DataFile, len(dvsToRemoveByRef))
	danglingDVs := make(map[string]iceberg.DataFile)
	removedDeleteSequenceNumbers := make([]int64, 0, len(deleteFilesToRemove))
	removedDeleteContents := make(map[iceberg.ManifestEntryContent]struct{})
	liveDataFiles := make(map[string]rewriteFileState)
	survivingPositionDeletes := make([]rewriteFileState, 0)
	for entry, err := range s.entries(ctx, fs, -1, false) {
		if err != nil {
			return err
		}
		df := entry.DataFile()
		path := df.FilePath()
		isData := df.ContentType() == iceberg.EntryContentData
		// A DELETED entry is a file already removed from the table. It must not
		// count as found when removing files, but it still blocks re-adding its path.
		isLive := entry.Status() != iceberg.EntryStatusDELETED
		if isData && isLive {
			liveDataFiles[path] = rewriteFileState{file: df, dataSequenceNumber: entry.DataSequenceNumber()}
			if _, ok := setToDelete[path]; ok {
				if lineage, ok := cfg.compactionLineage()[path]; ok {
					if err := lineage.validate(entry); err != nil {
						return err
					}
				}
				markedDataForDeletion = append(markedDataForDeletion, df)
			}
		}
		if !isData && isLive {
			if _, ok := setDeleteFilesToRemove[path]; ok {
				markedDeleteForRemoval = append(markedDeleteForRemoval, df)
				if seq := entry.DataSequenceNumber(); seq >= 0 {
					removedDeleteSequenceNumbers = append(removedDeleteSequenceNumbers, seq)
					removedDeleteContents[df.ContentType()] = struct{}{}
				} else {
					return fmt.Errorf("delete file %s has no data sequence number in the current snapshot", path)
				}
			} else if _, ok := autoSetDeleteFilesToRemove[path]; ok {
				markedAutoDeleteForRemoval = append(markedAutoDeleteForRemoval, df)
			} else if ref := iceberginternal.BorrowedDataFileReferencedDataFile(df); IsDeletionVector(df) && ref != nil {
				// Match the DV's path too, not only its data file. Otherwise an old DV that
				// was already replaced would match the newer DV, which holds more deletes.
				if want, ok := dvsToRemoveByRef[*ref]; ok && want.FilePath() == path {
					markedDVsForRemoval[*ref] = df
					if seq := entry.DataSequenceNumber(); seq >= 0 {
						removedDeleteSequenceNumbers = append(removedDeleteSequenceNumbers, seq)
						removedDeleteContents[df.ContentType()] = struct{}{}
					} else {
						return fmt.Errorf("deletion vector %s has no data sequence number in the current snapshot", path)
					}
				} else if want, ok := autoDVsToRemoveByRef[*ref]; ok && want.FilePath() == path {
					markedDVsForRemoval[*ref] = df
				} else if _, ok := setToDelete[*ref]; ok {
					// The spec requires a removed data file to take its DV with it, named or not.
					// Like automatic removals, it does not set the sequence number of added delete files.
					danglingDVs[*ref] = df
				}
			}
		}
		if _, ok := setToAdd[path]; ok {
			return fmt.Errorf("cannot add files that are already referenced by table, files: %s", path)
		}
		if _, ok := setDeleteFilesToAdd.paths[path]; ok {
			if _, isDeletionVector := setDeleteFilesToAdd.dvPaths[path]; !isDeletionVector {
				return fmt.Errorf("cannot add files that are already referenced by table, files: %s", path)
			}
		}
		if _, ok := setDeleteFilesToAdd.dvPaths[path]; ok && isLive {
			if !IsDeletionVector(df) {
				return fmt.Errorf("cannot add deletion vector container path already referenced by a non-DV file: %s", path)
			}
			if offset, length := df.ContentOffset(), df.ContentSizeInBytes(); offset != nil && length != nil {
				blob := deletionVectorBlobKey{path: path, offset: *offset, length: *length}
				if _, duplicate := setDeleteFilesToAdd.dvBlobs[blob]; duplicate {
					return fmt.Errorf("cannot add deletion vector blob already referenced by table: %s at offset %d with length %d",
						path, *offset, *length)
				}
			}
		}

		if !isLive || isData {
			continue
		}
		if IsDeletionVector(df) {
			ref := df.ReferencedDataFile()
			if ref == nil {
				continue
			}
			if _, addingReplacement := setDeleteFilesToAdd.dvsByRef[*ref]; !addingReplacement {
				continue
			}
			if _, explicitlyRemoved := dvsToRemoveByRef[*ref]; explicitlyRemoved {
				continue
			}
			if _, automaticallyRemoved := autoDVsToRemoveByRef[*ref]; automaticallyRemoved {
				continue
			}

			return fmt.Errorf("%w: deletion vector for data file %s already exists and must be replaced",
				ErrInvalidOperation, *ref)
		}
		if df.ContentType() == iceberg.EntryContentPosDeletes {
			if _, removed := setDeleteFilesToRemove[path]; !removed {
				if _, automaticallyRemoved := autoSetDeleteFilesToRemove[path]; !automaticallyRemoved {
					survivingPositionDeletes = append(survivingPositionDeletes, rewriteFileState{
						file: df, dataSequenceNumber: entry.DataSequenceNumber(),
					})
				}
			}
		}
	}

	addedDataSequenceNumber := nextSequenceNumber
	if cfg.dataSequenceNumber != nil {
		addedDataSequenceNumber = *cfg.dataSequenceNumber
	}
	for _, df := range dataFilesToAdd {
		liveDataFiles[df.FilePath()] = rewriteFileState{
			file: df, dataSequenceNumber: addedDataSequenceNumber,
		}
	}
	for path := range setToDelete {
		delete(liveDataFiles, path)
	}
	if len(markedDataForDeletion) != len(setToDelete) {
		return errors.New("cannot delete data files that do not belong to the table")
	}
	if len(markedDeleteForRemoval) != len(setDeleteFilesToRemove) {
		return errors.New("cannot remove delete files that do not belong to the table")
	}
	if len(markedAutoDeleteForRemoval) != len(autoSetDeleteFilesToRemove) {
		return errors.New("cannot remove automatic delete files that do not belong to the table")
	}
	// markedDVsForRemoval has one slot per data file, so equal counts mean
	// every requested DV was found live in the table.
	if len(markedDVsForRemoval) != len(dvsToRemoveByRef)+len(autoDVsToRemoveByRef) {
		return errors.New("cannot remove deletion vectors that do not belong to the table")
	}

	deleteSequenceNumber := int64(-1)
	if len(deleteFilesToAdd) > 0 {
		if len(removedDeleteSequenceNumbers) == 0 {
			return fmt.Errorf("%w: added delete files must replace existing delete files",
				ErrInvalidOperation)
		}
		_, hasEqualityDeletes := removedDeleteContents[iceberg.EntryContentEqDeletes]
		conversion := cfg.equalityDeleteToDVConversion && hasEqualityDeletes
		if len(removedDeleteContents) != 1 && !conversion {
			return fmt.Errorf("%w: delete-file rewrites cannot combine position and equality delete files",
				ErrInvalidOperation)
		}

		maxSequenceNumber := removedDeleteSequenceNumbers[0]
		var sourceContent iceberg.ManifestEntryContent
		for content := range removedDeleteContents {
			sourceContent = content
		}
		for _, seq := range removedDeleteSequenceNumbers[1:] {
			maxSequenceNumber = max(maxSequenceNumber, seq)
		}
		deleteSequenceNumber = maxSequenceNumber
		removedDeleteSeqs := make(map[int64]struct{}, len(removedDeleteSequenceNumbers))
		for _, seq := range removedDeleteSequenceNumbers {
			removedDeleteSeqs[seq] = struct{}{}
		}
		if sourceContent == iceberg.EntryContentEqDeletes && len(removedDeleteSeqs) != 1 && !conversion {
			return fmt.Errorf("%w: equality delete files with different data sequence numbers cannot be merged",
				ErrInvalidOperation)
		}
		for _, addition := range deleteFilesToAdd {
			if conversion {
				continue
			}
			if addition.file.ContentType() != sourceContent {
				return fmt.Errorf("%w: cannot rewrite %s delete files as %s delete files",
					ErrInvalidOperation, sourceContent, addition.file.ContentType())
			}
			if addition.dataSequenceNumber != nil {
				if sourceContent == iceberg.EntryContentEqDeletes {
					if *addition.dataSequenceNumber != maxSequenceNumber {
						return fmt.Errorf("%w: equality delete file %s has data sequence number %d, expected %d",
							ErrInvalidOperation, addition.file.FilePath(), *addition.dataSequenceNumber, maxSequenceNumber)
					}
				} else if _, ok := removedDeleteSeqs[*addition.dataSequenceNumber]; !ok {
					return fmt.Errorf("%w: delete file %s has data sequence number %d, expected one of the replaced delete sequence numbers",
						ErrInvalidOperation, addition.file.FilePath(), *addition.dataSequenceNumber)
				}
			}
		}
	}
	// Every new DV must replace all applicable legacy position-delete files.
	// Leaving an applicable position-delete file live is not supported, even if
	// its positions were already merged into the new vector.
	if err := validateAddedDeletionVectorTargets(setDeleteFilesToAdd.dvsByRef, liveDataFiles,
		survivingPositionDeletes, deleteSequenceNumber); err != nil {
		return err
	}

	var rewriteValidationFiles []iceberg.DataFile
	var referencedDataFilePaths []string
	if cfg.rewriteSemantics && len(deleteFilesToAdd) > 0 {
		rewriteValidationFiles = slices.Clone(dataFilesToDelete)
		for ref := range setDeleteFilesToAdd.dvsByRef {
			if _, added := setToAdd[ref]; added {
				continue
			}

			state, ok := liveDataFiles[ref]
			if !ok {
				return fmt.Errorf("%w: deletion vector target %s is not live in the rewrite",
					ErrInvalidOperation, ref)
			}
			rewriteValidationFiles = append(rewriteValidationFiles, state.file)
			referencedDataFilePaths = append(referencedDataFilePaths, ref)
		}
		slices.Sort(referencedDataFilePaths)
		if referencedDataFilePaths, err = planning.headDataFiles(ctx, fs, referencedDataFilePaths, nil); err != nil {
			return err
		}
	}

	if !cfg.skipAutoNameMapping {
		if err := planning.ensureNameMapping(); err != nil {
			return err
		}
	}

	op := OpOverwrite
	if cfg.rewriteSemantics {
		op = OpReplace
	}

	commitUUID := uuid.New()
	updater := planning.updateSnapshot(wfs, snapshotProps, op).mergeOverwrite(&commitUUID, nil)
	if !cfg.skipReplacementPathTracking && len(setToAdd) > 0 {
		checkedManifests, err := manifestPaths(ctx, fs, s)
		if err != nil {
			return err
		}
		updater.trackReplacementPaths(setToAdd, checkedManifests)
	}
	if cfg.rewriteSemantics {
		updater.setSkipDefaultValidator(true)
	}
	if cfg.dataSequenceNumber != nil {
		updater.setNewDataFilesDataSequenceNumber(*cfg.dataSequenceNumber)
	}

	for _, df := range markedDataForDeletion {
		updater.deleteDataFile(df)
	}
	updater.compactionSourceRowLineage = cfg.compactionLineage()
	for _, df := range dataFilesToAdd {
		updater.appendDataFile(df)
	}
	for _, addition := range deleteFilesToAdd {
		sequenceNumber := deleteSequenceNumber
		if addition.dataSequenceNumber != nil {
			sequenceNumber = *addition.dataSequenceNumber
		}
		updater.appendDeleteFileWithDataSequenceNumber(addition.file, sequenceNumber)
	}
	for _, df := range markedDeleteForRemoval {
		updater.removeDeleteFile(df)
	}
	for _, df := range markedAutoDeleteForRemoval {
		updater.removeDeleteFile(df)
	}
	for _, df := range markedDVsForRemoval {
		updater.removeDeletionVector(df)
	}
	for _, df := range danglingDVs {
		updater.removeDeletionVector(df)
	}

	var validator conflictValidatorFunc
	if len(rewriteValidationFiles) > 0 {
		validator = rewriteValidatorWithReferencedDataFiles(rewriteValidationFiles, referencedDataFilePaths)
	} else if cfg.rewriteSemantics && len(markedDataForDeletion) > 0 {
		validator = rewriteValidator(markedDataForDeletion)
	}

	return t.commitRewrite(ctx, base, s, updater, cfg.rewriteSemantics && len(markedDataForDeletion) > 0, validator)
}

type AddDataFilesByPathOption func(addFilesOp *addFilesOperation)

type addFilesOperation struct {
	concurrency     int
	partitionValues *addFilesPartitionValues
}

type addFilesPartitionValues struct {
	byPath map[string]map[int]any
}

// WithAddDataFilesByPathConcurrency overrides the concurrency used by AddDataFilesByPath.
// Default: runtime.GOMAXPROCS(0)
func WithAddDataFilesByPathConcurrency(concurrency int) AddDataFilesByPathOption {
	return func(op *addFilesOperation) {
		if concurrency > 0 {
			op.concurrency = concurrency
		}
	}
}

// WithAddDataFilesByPathPartitionValues supplies the partition tuple for each
// existing data file, indexed first by file path and then by partition field ID.
// Bucket partitions cannot be inferred from Parquet min/max statistics, so the
// caller must provide all non-void partition fields for bucket specs. For other
// specs, unlisted fields are inferred when their transforms preserve order.
// Void fields are set to null.
// All supplied values must be correct for every row of their file.
func WithAddDataFilesByPathPartitionValues(values map[string]map[int]any) AddDataFilesByPathOption {
	partitionValues := make(map[string]map[int]any, len(values))
	for path, tuple := range values {
		partitionValues[path] = cloneFilePartitionTuple(tuple)
	}

	return func(op *addFilesOperation) {
		op.partitionValues = &addFilesPartitionValues{byPath: partitionValues}
	}
}

// AddDataFilesByPath adds data files at the provided paths to the table.
// Unlike AddDataFiles, it opens each file to read its schema and statistics.
// Use WithAddDataFilesByPathPartitionValues for partition transforms whose
// values cannot be inferred from column statistics (for example, bucket[N]).
//
// Unless ignoreDuplicates is set, it fails if a path is already in the table,
// and the commit fails with ErrDuplicateDataFiles if a concurrent commit
// added one of the same paths first.
func (t *Transaction) AddDataFilesByPath(ctx context.Context, filePaths []string, snapshotProps iceberg.Properties, ignoreDuplicates bool, opts ...AddDataFilesByPathOption) error {
	base, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	meta := planning.meta
	addFilesOp := addFilesOperation{
		concurrency: runtime.GOMAXPROCS(0),
	}
	for _, apply := range opts {
		apply(&addFilesOp)
	}

	set := make(map[string]struct{}, len(filePaths))
	for _, filePath := range filePaths {
		if _, ok := set[filePath]; ok {
			return errors.New("file paths must be unique for AddDataFilesByPath")
		}
		set[filePath] = struct{}{}
	}
	var partitionValues map[string]map[int]any
	if addFilesOp.partitionValues != nil {
		partitionValues = addFilesOp.partitionValues.byPath
	}
	for filePath := range partitionValues {
		if _, ok := set[filePath]; !ok {
			return fmt.Errorf("%w: partition values supplied for path %q not present in AddDataFilesByPath", iceberg.ErrInvalidArgument, filePath)
		}
	}

	fs, err := planning.tbl.fsF(ctx)
	if err != nil {
		return err
	}
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return err
	}

	var checkedManifests map[string]struct{}
	if !ignoreDuplicates {
		if s := planning.planningSnapshot(meta); s != nil {
			referenced := make([]string, 0)
			for df, err := range s.dataFiles(ctx, fs, nil) {
				if err != nil {
					return err
				}

				if _, ok := set[df.FilePath()]; ok {
					referenced = append(referenced, df.FilePath())
				}
			}
			if len(referenced) > 0 {
				return fmt.Errorf("cannot add files that are already referenced by table, files: %v", referenced)
			}
			if checkedManifests, err = manifestPaths(ctx, fs, s); err != nil {
				return err
			}
		}
	}

	if len(filePaths) > 0 {
		if err := validateNameMappingProperty(meta.props, meta.NameMapping()); err != nil {
			return err
		}
	}
	if err := planning.ensureNameMapping(); err != nil {
		return err
	}

	// ensureNameMapping above may have staged a name mapping on the planning
	// copy, so use its current builder before creating the producer or parsing
	// files.
	meta = planning.meta
	updater := planning.appendSnapshotProducer(meta, wfs, snapshotProps)
	if !ignoreDuplicates {
		updater.trackReplacementPaths(set, checkedManifests)
	}

	dataFiles, err := filesToDataFiles(ctx, fs, meta, filePaths, addFilesOp.concurrency, partitionValues)
	if err != nil {
		return err
	}
	for _, dataFile := range dataFiles {
		updater.appendDataFile(dataFile)
	}

	updates, reqs, err := updater.commit(ctx)
	if err != nil {
		return err
	}

	return t.publishPlanning(base, planning, updates, reqs)
}

// OverwriteTable overwrites the table data using an Arrow Table.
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
// can be overridden using the WithOverwriteConcurrency option.
// If concurrency <= 0, defaults to runtime.GOMAXPROCS(0).
func (t *Transaction) OverwriteTable(ctx context.Context, tbl arrow.Table, batchSize int64, snapshotProps iceberg.Properties, opts ...OverwriteOption) error {
	rdr := array.NewTableReader(tbl, batchSize)
	defer rdr.Release()

	return t.Overwrite(ctx, rdr, snapshotProps, opts...)
}

type overwriteOperation struct {
	concurrency   int
	filter        iceberg.BooleanExpression
	caseSensitive bool
}

// OverwriteOption applies options to overwrite operations
type OverwriteOption func(op *overwriteOperation)

// WithOverwriteConcurrency overwrites the default concurrency for overwrite operations.
// Default: runtime.GOMAXPROCS(0)
func WithOverwriteConcurrency(concurrency int) OverwriteOption {
	return func(op *overwriteOperation) {
		if concurrency <= 0 {
			op.concurrency = runtime.GOMAXPROCS(0)

			return
		}
		op.concurrency = concurrency
	}
}

// WithOverwriteFilter overwrites the default deletion filter on overwrite operations.
// Default: iceberg.AlwaysTrue
func WithOverwriteFilter(filter iceberg.BooleanExpression) OverwriteOption {
	return func(op *overwriteOperation) {
		op.filter = filter
	}
}

// WithOverwriteCaseInsensitive overwrites the default case sensitivity that applies on the binding of the filter.
// Default: case sensitive
// Note that the sensitivity only applies to the field name and not the evaluation of the literals on string fields.
func WithOverwriteCaseInsensitive() OverwriteOption {
	return func(op *overwriteOperation) {
		op.caseSensitive = false
	}
}

// Overwrite overwrites the table data using a RecordReader.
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
// can be overridden using the WithOverwriteConcurrency option.
// If concurrency <= 0, defaults to runtime.GOMAXPROCS(0).
func (t *Transaction) Overwrite(ctx context.Context, rdr array.RecordReader, snapshotProps iceberg.Properties, opts ...OverwriteOption) error {
	base, planning, err := t.planningTransaction()
	if err != nil {
		return err
	}
	overwrite := overwriteOperation{
		concurrency:   runtime.GOMAXPROCS(0),
		filter:        iceberg.AlwaysTrue{},
		caseSensitive: true,
	}
	for _, apply := range opts {
		apply(&overwrite)
	}

	updater, wfs, err := planning.performCopyOnWriteDeletion(ctx, OpOverwrite, snapshotProps, overwrite.filter, overwrite.caseSensitive, overwrite.concurrency)
	if err != nil {
		return err
	}

	// Use the planning builder: performCopyOnWriteDeletion may have staged a
	// name mapping there, and the records must be written against that current
	// builder.
	meta := planning.meta

	itr := recordsToDataFiles(ctx, meta.loc, meta, recordWritingArgs{
		sc:        rdr.Schema(),
		itr:       array.IterFromReader(rdr),
		fs:        wfs,
		writeUUID: &updater.commitUuid,
	})

	for df, err := range itr {
		if err != nil {
			return err
		}
		updater.appendDataFile(df)
	}

	// Diagnostic: warn when an overwrite writes fewer rows than it deletes.
	// This is not always a bug (the caller may intentionally reduce data),
	// but it surfaces silent row loss from broken RecordReader adapters
	// or iterator issues that would otherwise go unnoticed (#860).
	var addedRows, deletedRows int64
	for _, df := range updater.addedFiles {
		addedRows += df.Count()
	}
	for _, df := range updater.deletedFiles {
		deletedRows += df.Count()
	}
	if deletedRows > 0 && addedRows < deletedRows {
		slog.Warn("Overwrite produced fewer rows than deleted",
			"added_rows", addedRows,
			"deleted_rows", deletedRows,
			"delta", addedRows-deletedRows)
	}

	updates, reqs, err := updater.commit(ctx)
	if err != nil {
		return err
	}

	return t.publishPlanning(base, planning, updates, reqs)
}

func (t *Transaction) Scan(opts ...ScanOption) (*Scan, error) {
	if err := t.checkNotNil(); err != nil {
		return nil, err
	}
	// apply swaps t.meta and ExpireSnapshots swaps t.tbl under t.mx, so copy
	// the builder and read the table under the lock, then build the scan from
	// those.
	t.mx.Lock()
	tbl := t.tbl
	meta, err := t.txnMeta()
	if err == nil {
		meta = meta.clone()
	}
	t.mx.Unlock()
	if err != nil {
		return nil, err
	}
	updatedMeta, err := meta.Build()
	if err != nil {
		return nil, err
	}

	s := &Scan{
		identifier:           slices.Clone(tbl.identifier),
		metadata:             updatedMeta,
		metadataLocation:     tbl.metadataLocation,
		ioF:                  tbl.fsF,
		manifestCache:        newSnapshotManifestCacheForMetadata(updatedMeta),
		manifestContentCache: tbl.manifestContentCache,
		// Catalog planners can only see committed table state, not metadata
		// staged inside this transaction. Keep transaction scans local so auto
		// mode cannot silently return stale tasks. The catalog's
		// scan-planning-mode directive is not applied either: the server cannot
		// plan staged state, and committing a transaction reads the table's
		// manifests locally whatever the directive says.
		planner:        nil,
		planningMode:   ScanPlanningLocal,
		rowFilter:      iceberg.AlwaysTrue{},
		selectedFields: []string{"*"},
		caseSensitive:  true,
		limit:          ScanNoLimit,
		concurrency:    runtime.GOMAXPROCS(0),
		reporter:       tbl.MetricsReporter(),
	}

	for _, opt := range opts {
		opt(s)
	}
	if s.selectorErr != nil {
		return nil, s.selectorErr
	}

	return s, nil
}

func (t *Transaction) StagedTable() (*StagedTable, error) {
	if err := t.checkNotNil(); err != nil {
		return nil, err
	}
	// apply swaps t.meta and ExpireSnapshots swaps t.tbl under t.mx, so copy
	// the builder and read the table under the lock, then build the staged
	// view from those.
	t.mx.Lock()
	tbl := t.tbl
	meta, err := t.txnMeta()
	if err == nil {
		meta = meta.clone()
	}
	t.mx.Unlock()
	if err != nil {
		return nil, err
	}
	updatedMeta, err := meta.Build()
	if err != nil {
		return nil, err
	}

	return &StagedTable{
		Table: New(
			tbl.identifier,
			updatedMeta,
			updatedMeta.Location(),
			tbl.fsF,
			tbl.cat,
			withReporterState(tbl.reporter, tbl.reporterSet),
			WithScanPlanningIOProperties(tbl.scanPlanningIOProps),
			WithScanPlanningDirective(tbl.scanPlanningDirective, tbl.hasScanPlanningDirective),
			WithLabels(tbl.labels),
			WithSavedConfig(tbl.savedConfig),
			WithSnapshotHistoryLimitedToRefsFrom(tbl),
		),
	}, nil
}

// Commit persists the transaction's staged changes. Metadata validation may be
// deferred when applying an operation adds no new requirement to the transaction.
// The staged metadata is validated when a later transaction operation needs an
// immutable metadata view, or while the catalog applies the commit.
//
// After a failed commit, calling Commit again normally refreshes the table
// and replays the staged changes with a fresh retry budget. A cherry-pick
// fast-forward can resume through the same ordered replay path. The staged
// files are kept until a commit lands, so an abandoned transaction
// leaves them, and for a rewrite the manifests later attempts merged, for
// orphan file removal. TableCommit refuses a transaction whose commit failed,
// since it does not refresh.
func (t *Transaction) Commit(ctx context.Context) (*Table, error) {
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

	if len(meta.updates) > 0 {
		reqs := append(transactionRequirements(t.reqs, t.branch, t.tbl.metadata), AssertTableUUID(meta.uuid))
		replay := newStagedReplay(cmp.Or(t.branch, MainBranch), meta.updates, t.expirations)
		tbl, err := t.tbl.doCommit(ctx, meta.updates, reqs,
			withCommitBranch(t.branch),
			withCommitValidators(t.validators...),
			withCommitRewriteFullHistory(t.rewriteNeedsFullHistory),
			withCommitNoReplay(t.noReplay),
			withCommitPinnedRefs(t.pinnedRefs),
			withCommitResume(t.failedCommits),
			withCommitReplay(replay),
		)
		if err != nil {
			// A failure that committed nothing stays committable, and the next
			// Commit resumes from a refresh. See ErrTransactionUnusable for
			// when it is not. A failure of unknown commit state is terminal to
			// avoid a double-apply.
			var unknown *commitStateUnknownError
			switch {
			case errors.Is(err, ErrTransactionUnusable):
				t.unusable = true
			case errors.As(err, &unknown):
				t.committed = true
			default:
				t.failedCommits++
			}

			return tbl, err
		}

		// Mark committed after the catalog accepts but before PostCommit runs.
		// A PostCommit failure must not leave the transaction retriable;
		// otherwise a retry would re-run the catalog commit.
		t.committed = true

		landed := meta.updates
		if replay.ran {
			landed = replay.landed
		}
		var removals []*removeSnapshotsUpdate
		for _, u := range landed {
			if removal, ok := u.(*removeSnapshotsUpdate); ok {
				removals = append(removals, removal)

				continue
			}
			if perr := u.PostCommit(ctx, t.tbl, tbl); perr != nil {
				err = errors.Join(err, perr)
			}
		}
		if perr := deleteExpiredFiles(ctx, t.tbl, tbl, removals...); perr != nil {
			err = errors.Join(err, perr)
		}

		return tbl, err
	}

	t.committed = true

	return t.tbl, nil
}

func validateGCEnabledForSnapshotExpiration(props iceberg.Properties) error {
	if !IsGCEnabled(props) {
		return errors.New("cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)")
	}

	return nil
}

type StagedTable struct {
	*Table
}

func (s *StagedTable) Refresh(ctx context.Context) (*Table, error) {
	return nil, fmt.Errorf("%w: cannot refresh a staged table", ErrInvalidOperation)
}

func (s *StagedTable) Scan(opts ...ScanOption) *Scan {
	panic(fmt.Errorf("%w: cannot scan a staged table", ErrInvalidOperation))
}

// prepareBatchFilter binds the given Iceberg filter against schema and converts
// it to substrait once, returning a per-batch filter function that can be
// reused across every record batch. The setup work (BindExpr, ConvertExpr) is
// independent of the batch and is the most expensive part of filter-eval, so
// hoisting it out of the iterator loop is a measurable win on rewrites that
// produce many batches.
//
// The returned function takes a per-call ctx so allocator/deadline values from
// the call-site context propagate into compute (the extension-ID set is
// attached internally on each call rather than baked into a captured ctx).
//
// Ownership: the returned function takes ownership of the input batch — the
// AlwaysFalse fast-path and the bound-filter path both Release rec internally.
// Callers must not Release the input batch separately. The function returns a
// possibly-new batch with one reference owned by the caller; the caller is
// responsible for releasing it.
//
// The bound substrait filter is evaluated against the input record's column
// indices, so callers must pass the bound filter's schema verbatim — extra
// trailing columns (e.g. row-lineage metadata) are tolerated only because
// they live at indices past the filter's referenced fields.
func prepareBatchFilter(filter iceberg.BooleanExpression, schema *iceberg.Schema, caseSensitive bool) (func(context.Context, arrow.RecordBatch) (arrow.RecordBatch, error), error) {
	if filter == nil || filter.Equals(iceberg.AlwaysTrue{}) {
		return func(_ context.Context, rec arrow.RecordBatch) (arrow.RecordBatch, error) {
			return rec, nil
		}, nil
	}

	bound, err := iceberg.BindExpr(schema, filter, caseSensitive)
	if err != nil {
		return nil, fmt.Errorf("prepareBatchFilter: bind expression: %w", err)
	}

	if bound == nil {
		return func(_ context.Context, rec arrow.RecordBatch) (arrow.RecordBatch, error) {
			return rec, nil
		}, nil
	}

	if bound.Equals(iceberg.AlwaysFalse{}) {
		// Return a record with the same schema and zero rows. NewSlice(0, 0)
		// preserves the per-field arrays so downstream code that calls
		// rec.Column(i) does not panic on the empty result.
		return func(_ context.Context, rec arrow.RecordBatch) (arrow.RecordBatch, error) {
			defer rec.Release()

			return rec.NewSlice(0, 0), nil
		}, nil
	}

	extSet, substraitFilter, err := substrait.ConvertExpr(schema, bound)
	if err != nil {
		return nil, fmt.Errorf("prepareBatchFilter: convert expression: %w", err)
	}

	return func(ctx context.Context, rec arrow.RecordBatch) (arrow.RecordBatch, error) {
		// Attach a fresh extension-ID set to the call-site ctx so allocator
		// and deadline values flow through to compute, while the (immutable)
		// extSet computed during prepare is reused across every batch.
		ctx = exprs.WithExtensionIDSet(ctx, exprs.NewExtensionSetDefault(*extSet))

		return filterRecords(ctx, substraitFilter)(rec)
	}, nil
}
