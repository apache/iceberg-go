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
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanExpirationMatchesTwoPassReference(t *testing.T) {
	const nowMs int64 = 100
	for seed := range 2000 {
		rng := rand.New(rand.NewPCG(2938, uint64(seed)))
		meta := randomExpirationHistory(rng, nowMs)
		cfg := expireSnapshotsCfg{
			minSnapshotsToKeep: new(1 + rng.IntN(4)),
			maxSnapshotAgeMs:   new(rng.Int64N(20)),
			postCommit:         rng.IntN(2) == 0,
		}

		updates, walked, err := planExpiration(meta, cfg, nowMs)
		require.NoError(t, err, "seed %d", seed)
		require.ElementsMatch(t, slices.Collect(maps.Keys(meta.refs)), walked, "seed %d", seed)

		// Use the observed order so removal of multiple expired refs compares
		// consistently regardless of map iteration order.
		want := twoPassExpiration(meta, cfg, nowMs, walked)
		require.Equal(t, want, updates, "seed %d, ref order %v", seed, walked)
	}
}

func randomExpirationHistory(rng *rand.Rand, nowMs int64) *MetadataBuilder {
	n := 1 + rng.IntN(20)
	meta := &MetadataBuilder{
		snapshotList: make([]Snapshot, n),
		refs:         make(map[string]SnapshotRef),
	}
	for i := range meta.snapshotList {
		snap := &meta.snapshotList[i]
		snap.SnapshotID = int64(i + 1)
		snap.TimestampMs = nowMs - rng.Int64N(20)
		if i > 0 {
			// Usually fork from an earlier snapshot. Allow a wider range
			// to exercise cycles and missing parents (ID n+1).
			parent := 1 + rng.IntN(i)
			if rng.IntN(5) == 0 {
				parent = 1 + rng.IntN(n+1)
			}
			snap.ParentSnapshotID = new(int64(parent))
		}
	}
	rng.Shuffle(n, func(i, j int) {
		meta.snapshotList[i], meta.snapshotList[j] = meta.snapshotList[j], meta.snapshotList[i]
	})

	for i := range 1 + rng.IntN(6) {
		name := MainBranch
		if i > 0 {
			name = fmt.Sprintf("ref-%d", i)
		}
		ref := SnapshotRef{
			Type:        BranchRef,
			SnapshotID:  1 + rng.Int64N(int64(n)),
			MaxRefAgeMs: new(1 + rng.Int64N(20)),
		}
		if i > 0 && rng.IntN(3) == 0 {
			ref.Type = TagRef
		} else {
			if rng.IntN(2) == 0 {
				ref.MinSnapshotsToKeep = new(1 + rng.IntN(5))
			}
			if rng.IntN(2) == 0 {
				ref.MaxSnapshotAgeMs = new(1 + rng.Int64N(20))
			}
		}
		meta.refs[name] = ref
	}

	return meta
}

// twoPassExpiration uses the full ancestry of each retained branch. First
// apply its retention policy, then mark all reachable snapshots independently.
func twoPassExpiration(meta *MetadataBuilder, cfg expireSnapshotsCfg, nowMs int64, names []string) []Update {
	byID := make(map[int64]*Snapshot)
	for i := range meta.snapshotList {
		snap := &meta.snapshotList[i]
		byID[snap.SnapshotID] = snap
	}
	lookup := func(id int64) *Snapshot { return byID[id] }

	var updates []Update
	keep, reachable := make(map[int64]bool), make(map[int64]bool)
	for _, name := range names {
		ref := meta.refs[name]
		if name != MainBranch && nowMs-byID[ref.SnapshotID].TimestampMs > *ref.MaxRefAgeMs {
			updates = append(updates, NewRemoveSnapshotRefUpdate(name))

			continue
		}
		keep[ref.SnapshotID] = true
		if ref.Type == TagRef {
			continue
		}

		minKeep := *cmp.Or(ref.MinSnapshotsToKeep, cfg.minSnapshotsToKeep)
		cutoff := nowMs - *cmp.Or(ref.MaxSnapshotAgeMs, cfg.maxSnapshotAgeMs)
		history := AncestorsOf(ref.SnapshotID, lookup)
		for depth, snap := range history {
			if depth >= minKeep && snap.TimestampMs < cutoff {
				break
			}
			keep[snap.SnapshotID] = true
		}
		for _, snap := range history {
			reachable[snap.SnapshotID] = true
		}
	}

	var ids []int64
	unreferencedCutoff := nowMs - *cfg.maxSnapshotAgeMs
	for _, snap := range meta.snapshotList {
		if !keep[snap.SnapshotID] && (reachable[snap.SnapshotID] || snap.TimestampMs < unreferencedCutoff) {
			ids = append(ids, snap.SnapshotID)
		}
	}
	if len(ids) > 0 {
		removal := NewRemoveSnapshotsUpdate(ids, cfg.postCommit)
		if cfg.postCommit {
			removal.expired = make(map[int64]*expiredSnapshot, len(ids))
			for _, id := range ids {
				removal.expired[id] = &expiredSnapshot{Snapshot: *byID[id]}
			}
		}
		updates = append(updates, removal)
	}

	return updates
}
