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
	"slices"
)

// Preserve a distinct cause for both staging and retry failures so callers
// can match the public ErrInvalidOperation or ErrTransactionUnusable wrapper
// without relying on the human-readable REST configuration hint.
var errSnapshotHistoryIncompleteForExpiration = errors.New(
	"cannot expire snapshots: history may be incomplete under REST snapshot-loading-mode=refs; reload with snapshot-loading-mode=all",
)

// Load the same metadata revision with complete history, then rebuild the
// staged state over that base. Keep the original Table and builder intact
// until the expiration has been staged successfully.
func loadExpirationHistory(ctx context.Context, base *Table, staged *MetadataBuilder) (*Table, *MetadataBuilder, error) {
	loader, ok := base.cat.(FullSnapshotHistoryLoader)
	if !ok {
		return nil, nil, fmt.Errorf("%w: %w", ErrInvalidOperation, errSnapshotHistoryIncompleteForExpiration)
	}
	full, err := loader.LoadTableWithFullSnapshotHistory(ctx, slices.Clone(base.identifier))
	if err != nil {
		return nil, nil, fmt.Errorf("%w: load full snapshot history: %w", ErrInvalidOperation, err)
	}
	if full.snapshotHistoryRefsOnly {
		return nil, nil, fmt.Errorf("%w: %w", ErrInvalidOperation, errSnapshotHistoryIncompleteForExpiration)
	}
	if err := validateTableUUID(base.identifier, base.metadata.TableUUID(), full.metadata.TableUUID()); err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrInvalidOperation, err)
	}
	if base.metadataLocation == "" || base.metadataLocation != full.metadataLocation {
		return nil, nil, fmt.Errorf("%w: could not load full snapshot history for the transaction's metadata revision; reload the table and start a new transaction",
			ErrInvalidOperation)
	}

	meta, err := MetadataBuilderFromBase(full.metadata, base.metadataLocation)
	if err != nil {
		return nil, nil, err
	}
	for _, update := range staged.updates {
		if err := update.Apply(meta); err != nil {
			return nil, nil, fmt.Errorf("%w: apply staged %s with full snapshot history: %w", ErrInvalidOperation, update.Action(), err)
		}
	}
	// Keep the same staged operations and their timestamp. Rebuilding can
	// make an update redundant now that more of the base history is visible.
	meta.updates = slices.Clone(staged.updates)
	meta.lastUpdatedMS = staged.lastUpdatedMS
	base = base.withMetadata(full.metadata, base.metadataLocation)
	base.snapshotHistoryRefsOnly = false

	return base, meta, nil
}

func (r *stagedReplay) replan(b *MetadataBuilder, rec expirationRecord, remaining []expirationRecord) ([]Update, []string, error) {
	updates, walked, err := planExpiration(b, rec.cfg, rec.nowMs)
	if err != nil {
		return nil, nil, err
	}
	// A no-op expiry must not block other updates solely because GC is disabled.
	if len(updates) > 0 {
		if err := validateGCEnabledForSnapshotExpiration(b.props); err != nil {
			return nil, nil, fmt.Errorf("%w: %w", ErrTransactionUnusable, err)
		}
	}

	// Later updates depend on whether the staged plan removed the commit branch
	// or any ref mutated or checked after this expiration.
	origRemoved := removedRefs(r.updates[rec.pos : rec.pos+rec.count])
	replannedRemoved := removedRefs(updates)
	for _, ref := range r.laterDependentRefs(rec, remaining) {
		removes := slices.Contains(replannedRemoved, ref)
		if removes != slices.Contains(origRemoved, ref) {
			replanned, staged := "removes", "kept"
			if !removes {
				replanned, staged = "keeps", "removed"
			}
			kind := "ref"
			if ref == r.branch {
				kind = "commit branch"
			}

			return nil, nil, fmt.Errorf("%w: %w: replanned snapshot expiration %s %s %q, which the staged plan %s",
				ErrTransactionUnusable, ErrCommitFailed, replanned, kind, ref, staged)
		}
	}

	return updates, walked, nil
}

func (r *stagedReplay) laterDependentRefs(rec expirationRecord, remaining []expirationRecord) []string {
	refs := []string{r.branch}
	add := func(name string) {
		if name != "" && !slices.Contains(refs, name) {
			refs = append(refs, name)
		}
	}
	for i := rec.pos + rec.count; i < len(r.updates); {
		if len(remaining) > 0 && remaining[0].pos == i {
			i += remaining[0].count
			remaining = remaining[1:]

			continue
		}
		switch u := r.updates[i].(type) {
		case *setSnapshotRefUpdate:
			add(u.RefName)
		case *removeSnapshotRefUpdate:
			add(u.RefName)
		}
		i++
	}
	for _, name := range rec.laterCheckedRefs {
		add(name)
	}

	return refs
}

func (r *stagedReplay) requirements(base Metadata, reqs []Requirement) []Requirement {
	return expirationAssertions(base, r.branch, r.walkedRefs, reqs)
}

func stagedWalkedRefs(records []expirationRecord) []string {
	var refs []string
	for _, rec := range records {
		if rec.count > 0 {
			refs = append(refs, rec.walked...)
		}
	}

	return refs
}

// Use base ref IDs, not staged IDs. The commit branch already has an assertion
// that the transaction rebases.
func expirationAssertions(base Metadata, branch string, walkedRefs []string, reqs []Requirement) []Requirement {
	asserted := map[string]bool{branch: true}
	for _, r := range reqs {
		if a, ok := r.(*assertRefSnapshotID); ok {
			asserted[a.Ref] = true
		}
	}

	var names []string
	for _, name := range walkedRefs {
		if !asserted[name] {
			asserted[name] = true
			names = append(names, name)
		}
	}
	slices.Sort(names)

	out := make([]Requirement, len(names))
	for i, name := range names {
		out[i] = AssertRefSnapshotID(name, refSnapshotID(base, name))
	}

	return out
}
