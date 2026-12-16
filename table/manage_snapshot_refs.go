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
	"errors"
	"fmt"

	"github.com/apache/iceberg-go"
)

// FastForwardBranch advances target to the snapshot referenced by source.
// Source can be a branch or tag and is never changed. If target does not
// exist, it is created with default retention settings. If target exists,
// it must be a branch and its snapshot must be an ancestor of source's
// snapshot. The target keeps its retention settings.
//
// Both refs are pinned to their snapshot IDs in the transaction's base
// metadata. A concurrent change to either ID fails Commit. This also stops
// the normal retry of a co-staged append if a pinned ref moves. When the
// source names a snapshot staged in this transaction, the commit branch is
// pinned too, so retry cannot change the source snapshot's ancestry. No catalog's
// snapshot-ID requirement detects retention-only changes, and REST catalogs
// also cannot detect a ref type change with the same snapshot ID.
// Fast-forward needs the full ancestor chain. With a REST catalog configured
// with snapshot-loading-mode=refs, a valid fast-forward can be rejected;
// reload with snapshot-loading-mode=all before calling this method.
// For non-main targets, use Table.NewTransactionOnBranch(target) so an
// unrelated main head move does not conflict with the transaction's implicit
// commit-branch requirement.
// Calls after other ref changes in this transaction use the staged ref heads.
// A transaction without updates does not contact the catalog.
func (t *Transaction) FastForwardBranch(target, source string) error {
	return t.moveBranchToRef(target, source, true)
}

// ReplaceBranchFromRef moves target to the snapshot named by source without
// checking ancestry, matching Java's ManageSnapshots.replaceBranch(from, to).
// Source may be a branch or tag and is left unchanged. If target is absent,
// it is created as a branch with default retention; otherwise the target
// branch retains its existing retention settings.
// For non-main targets, use Table.NewTransactionOnBranch(target) to avoid
// requiring main to remain unchanged during the commit.
//
// Both ref heads are pinned to their base snapshot IDs, so concurrent head
// moves fail the commit and prevent the normal retry of a co-staged append.
// A source snapshot staged in this transaction also pins the commit branch,
// preventing retry from rebuilding that snapshot on a different lineage.
// No catalog's snapshot-ID requirement detects retention-only changes, and
// REST catalogs also cannot detect ref type changes with the same snapshot ID.
func (t *Transaction) ReplaceBranchFromRef(target, source string) error {
	return t.moveBranchToRef(target, source, false)
}

func (t *Transaction) moveBranchToRef(target, source string, fastForward bool) error {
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
	if target == "" || source == "" {
		return fmt.Errorf("%w: target and source ref names must not be empty", iceberg.ErrInvalidArgument)
	}

	sourceRef, ok := meta.refs[source]
	if !ok {
		return fmt.Errorf("%w: source ref %q does not exist", iceberg.ErrInvalidArgument, source)
	}

	targetRef, exists := meta.refs[target]
	if exists && targetRef.Type != BranchRef {
		return fmt.Errorf("%w: target ref %q is a %s, not a branch", iceberg.ErrInvalidArgument, target, targetRef.Type)
	}
	requirements := []Requirement{t.assertBaseRefTypeSnapshotID(target, BranchRef)}
	if source != target {
		requirements = append(requirements, AssertRefSnapshotID(source, t.baseRefSnapshotID(source)))
	}
	extraReqs, refsToPin := t.stagedSnapshotPins(sourceRef.SnapshotID, target, source)
	requirements = append(requirements, extraReqs...)
	if exists {
		if targetRef.SnapshotID == sourceRef.SnapshotID {
			// No metadata update is needed, but pin both refs so that a
			// staged metadata-only commit cannot miss a concurrent move.
			return t.applyPinnedLocked(nil, requirements, refsToPin)
		}
		lookup := func(id int64) *Snapshot {
			snap, _ := meta.SnapshotByID(id)

			return snap
		}
		if fastForward && !IsAncestorOf(sourceRef.SnapshotID, targetRef.SnapshotID, lookup) {
			return fmt.Errorf("%w: branch %q snapshot %d is not an ancestor of %q snapshot %d (REST snapshot-loading-mode=refs may omit ancestors; reload with snapshot-loading-mode=all)",
				iceberg.ErrInvalidArgument, target, targetRef.SnapshotID, source, sourceRef.SnapshotID)
		}
	}

	update := meta.NewRetainingSnapshotRefUpdate(target, sourceRef.SnapshotID, BranchRef)

	return t.applyPinnedLocked([]Update{update}, requirements, refsToPin)
}

// stagedSnapshotPins pins the commit branch when a ref operation targets a
// snapshot staged in this transaction, preventing retry from rebuilding that
// snapshot on a different lineage. When the commit branch was absent for that
// snapshot or an earlier staged ancestor (so replay forks from main), main is
// also asserted and pinned.
func (t *Transaction) stagedSnapshotPins(snapshotID int64, refs ...string) ([]Requirement, []string) {
	branch := cmp.Or(t.branch, MainBranch)
	hasBranch := branch == MainBranch || t.baseRefSnapshotID(branch) != nil
	forkedFromMain := false
	for _, staged := range t.meta.updates {
		switch u := staged.(type) {
		case *setSnapshotRefUpdate:
			if u.RefName == branch {
				hasBranch = true
			}
		case *removeSnapshotRefUpdate:
			if u.RefName == branch {
				hasBranch = false
			}
		case *addSnapshotUpdate:
			if branch != MainBranch && !hasBranch {
				forkedFromMain = true
			}
			if u.Snapshot != nil && u.Snapshot.SnapshotID == snapshotID {
				pins := append(refs, branch)
				if forkedFromMain {
					return []Requirement{
						AssertRefSnapshotID(MainBranch, t.baseRefSnapshotID(MainBranch)),
					}, append(pins, MainBranch)
				}

				return nil, pins
			}
		}
	}

	return nil, refs
}

// ReplaceBranch sets the named branch to an existing snapshot without an
// ancestry restriction. Unlike FastForwardBranch, this can move a branch
// backwards or onto a different lineage. The branch must already exist; its
// retention settings are preserved from the transaction's metadata.
// For non-main targets, use Table.NewTransactionOnBranch(name) to avoid
// requiring main to remain unchanged during the commit.
//
// Commit pins the target's snapshot ID, preventing the normal retry of a
// co-staged append when the branch moves. A snapshot staged in this transaction
// also pins the commit branch, preventing a retry from changing its ancestry.
// No catalog's snapshot-ID requirement detects retention-only changes, and REST
// catalogs also miss ref type changes with the same ID. A REST catalog using
// snapshot-loading-mode=refs may omit a requested historical snapshot; reload
// with snapshot-loading-mode=all.
func (t *Transaction) ReplaceBranch(name string, snapshotID int64) error {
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
	if name == "" {
		return fmt.Errorf("%w: branch name must not be empty", iceberg.ErrInvalidArgument)
	}
	existing, ok := meta.refs[name]
	if !ok {
		return fmt.Errorf("%w: branch %q does not exist", iceberg.ErrInvalidArgument, name)
	}
	if existing.Type != BranchRef {
		return fmt.Errorf("%w: ref %q is a %s, not a branch", iceberg.ErrInvalidArgument, name, existing.Type)
	}
	requirements := []Requirement{t.assertBaseRefTypeSnapshotID(name, BranchRef)}
	extraReqs, refsToPin := t.stagedSnapshotPins(snapshotID, name)
	requirements = append(requirements, extraReqs...)
	if existing.SnapshotID == snapshotID {
		// A no-op still fences a co-staged metadata update.
		return t.applyPinnedLocked(nil, requirements, refsToPin)
	}

	update := meta.NewRetainingSnapshotRefUpdate(name, snapshotID, BranchRef)

	err = t.applyPinnedLocked([]Update{update}, requirements, refsToPin)
	if errors.Is(err, ErrSnapshotNotFound) {
		return fmt.Errorf("cannot replace branch %q with snapshot %d (REST snapshot-loading-mode=refs may omit historical snapshots; reload with snapshot-loading-mode=all): %w",
			name, snapshotID, err)
	}

	return err
}

// TagOption configures optional settings on a tag created or replaced
// through a Transaction.
type TagOption func(*tagConfig) error

type tagConfig struct {
	maxRefAgeMs int64
}

// WithTagMaxRefAgeMs sets the maximum age in milliseconds for a tag.
// The value must be greater than 0.
func WithTagMaxRefAgeMs(maxRefAgeMs int64) TagOption {
	return func(cfg *tagConfig) error {
		if maxRefAgeMs <= 0 {
			return fmt.Errorf("%w: maxRefAgeMs %d, must be > 0", iceberg.ErrInvalidArgument, maxRefAgeMs)
		}
		cfg.maxRefAgeMs = maxRefAgeMs

		return nil
	}
}

func applyTagOptions(opts []TagOption) (tagConfig, error) {
	var cfg tagConfig
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return tagConfig{}, err
		}
	}

	return cfg, nil
}

func (t *Transaction) assertBaseRefTypeSnapshotID(name string, expected RefType) Requirement {
	if t.tbl != nil && t.tbl.metadata != nil {
		for refName, ref := range t.tbl.metadata.Refs() {
			if refName == name {
				id := ref.SnapshotID
				if ref.Type == expected {
					if expected == BranchRef {
						return assertBranchRefSnapshotID(name, &id)
					}

					return assertTagRefSnapshotID(name, &id)
				}

				return AssertRefSnapshotID(name, &id)
			}
		}
	}

	if expected == BranchRef {
		return assertBranchRefSnapshotID(name, nil)
	}

	return AssertRefSnapshotID(name, nil)
}

// CreateTag creates a new tag pointing to the given snapshot ID. The tag name
// must be non-empty, must not be "main" or the transaction's commit branch,
// and must not already exist as a branch or tag. Optional retention settings
// can be provided via TagOption values such as WithTagMaxRefAgeMs.
//
// Commit pins the tag's base state (absent, or its pre-transaction snapshot ID
// when removed by RemoveTag or renamed away earlier in this transaction), so a
// concurrent creation fails Commit and prevents retry of co-staged appends
// when the pinned ref changes. A snapshot staged in this transaction also pins
// the commit branch (and main when the commit branch is newly forked from
// main), preventing retry from rebuilding that snapshot on a different
// lineage. A REST catalog using snapshot-loading-mode=refs may omit a
// requested historical snapshot; reload with snapshot-loading-mode=all.
func (t *Transaction) CreateTag(name string, snapshotID int64, opts ...TagOption) error {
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
	if name == "" {
		return fmt.Errorf("%w: tag name must not be empty", iceberg.ErrInvalidArgument)
	}
	if name == MainBranch {
		return fmt.Errorf("%w: main snapshot ref must be a branch", iceberg.ErrInvalidArgument)
	}
	if t.branch != "" && name == t.branch {
		return fmt.Errorf("%w: cannot create tag %q matching transaction commit branch", iceberg.ErrInvalidArgument, name)
	}
	cfg, err := applyTagOptions(opts)
	if err != nil {
		return err
	}
	if _, exists := meta.refs[name]; exists {
		return fmt.Errorf("%w: ref %q already exists", iceberg.ErrInvalidArgument, name)
	}

	requirements := []Requirement{AssertRefSnapshotID(name, t.baseRefSnapshotID(name))}
	extraReqs, refsToPin := t.stagedSnapshotPins(snapshotID, name)
	requirements = append(requirements, extraReqs...)
	update := NewSetSnapshotRefUpdate(name, snapshotID, TagRef, cfg.maxRefAgeMs, 0, 0)

	err = t.applyPinnedLocked([]Update{update}, requirements, refsToPin)
	if errors.Is(err, ErrSnapshotNotFound) {
		return fmt.Errorf("cannot create tag %q for snapshot %d (REST snapshot-loading-mode=refs may omit historical snapshots; reload with snapshot-loading-mode=all): %w",
			name, snapshotID, err)
	}

	return err
}

// ReplaceTag updates an existing tag to point to the given snapshot ID. The tag
// must already exist and must not be a branch. Its max-ref-age-ms setting is
// preserved unless overridden with WithTagMaxRefAgeMs.
//
// Commit pins the tag's base snapshot ID, so a concurrent move or deletion
// fails Commit and prevents retry of co-staged appends when the tag changes.
// Catalogs that validate requirements locally also reject a concurrent
// conversion to a branch with the same snapshot ID. No catalog's snapshot-ID
// requirement detects retention-only changes, and REST catalogs also miss ref
// type changes with the same ID. A snapshot staged in this transaction also
// pins the commit branch (and main when newly forked from main), preventing
// retry from changing its ancestry. When the target snapshot ID and
// max-ref-age-ms already match, no update is staged, but the pin still fences
// co-staged metadata updates. A REST catalog using snapshot-loading-mode=refs
// may omit a requested historical snapshot; reload with
// snapshot-loading-mode=all.
func (t *Transaction) ReplaceTag(name string, snapshotID int64, opts ...TagOption) error {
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
	if name == "" {
		return fmt.Errorf("%w: tag name must not be empty", iceberg.ErrInvalidArgument)
	}
	cfg, err := applyTagOptions(opts)
	if err != nil {
		return err
	}
	existing, ok := meta.refs[name]
	if !ok {
		return fmt.Errorf("%w: tag %q does not exist", iceberg.ErrInvalidArgument, name)
	}
	if existing.Type != TagRef {
		return fmt.Errorf("%w: ref %q is a %s, not a tag", iceberg.ErrInvalidArgument, name, existing.Type)
	}

	var existingMaxRefAgeMs int64
	if existing.MaxRefAgeMs != nil {
		existingMaxRefAgeMs = *existing.MaxRefAgeMs
	}
	targetMaxRefAgeMs := existingMaxRefAgeMs
	if cfg.maxRefAgeMs > 0 {
		targetMaxRefAgeMs = cfg.maxRefAgeMs
	}

	requirements := []Requirement{t.assertBaseRefTypeSnapshotID(name, TagRef)}
	extraReqs, refsToPin := t.stagedSnapshotPins(snapshotID, name)
	requirements = append(requirements, extraReqs...)
	if existing.SnapshotID == snapshotID && existingMaxRefAgeMs == targetMaxRefAgeMs {
		return t.applyPinnedLocked(nil, requirements, refsToPin)
	}

	update := meta.NewRetainingSnapshotRefUpdate(name, snapshotID, TagRef)
	if cfg.maxRefAgeMs > 0 {
		update.MaxRefAgeMs = cfg.maxRefAgeMs
	}

	err = t.applyPinnedLocked([]Update{update}, requirements, refsToPin)
	if errors.Is(err, ErrSnapshotNotFound) {
		return fmt.Errorf("cannot replace tag %q with snapshot %d (REST snapshot-loading-mode=refs may omit historical snapshots; reload with snapshot-loading-mode=all): %w",
			name, snapshotID, err)
	}

	return err
}

// RemoveTag removes an existing tag from the table. The ref must exist and must
// be a tag, not a branch.
//
// Commit pins the tag's base snapshot ID, so a concurrent move or deletion
// fails Commit and prevents retry of co-staged appends when the tag changes.
// Catalogs that validate requirements locally also reject a concurrent
// conversion to a branch with the same snapshot ID. REST catalogs only compare
// snapshot IDs and cannot detect a ref type change with an unchanged ID.
func (t *Transaction) RemoveTag(name string) error {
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
	if name == "" {
		return fmt.Errorf("%w: tag name must not be empty", iceberg.ErrInvalidArgument)
	}
	existing, ok := meta.refs[name]
	if !ok {
		return fmt.Errorf("%w: tag %q does not exist", iceberg.ErrInvalidArgument, name)
	}
	if existing.Type != TagRef {
		return fmt.Errorf("%w: ref %q is a %s, not a tag", iceberg.ErrInvalidArgument, name, existing.Type)
	}

	requirements := []Requirement{t.assertBaseRefTypeSnapshotID(name, TagRef)}
	update := NewRemoveSnapshotRefUpdate(name)

	return t.applyPinnedLocked([]Update{update}, requirements, []string{name})
}
