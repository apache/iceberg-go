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
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type txOp = func(*Transaction) error

func localFSLoader(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }

func setRef(name string, snap int64, typ RefType) func(*MetadataBuilder) error {
	return func(b *MetadataBuilder) error { return b.SetSnapshotRef(name, snap, typ) }
}

func expireNoGC(t *testing.T, tx *Transaction) error {
	return tx.ExpireSnapshots(t.Context(), WithRetainLast(5), WithPostCommit(false))
}

func requireTagRef(t *testing.T, meta Metadata, name string, wantSnap int64, wantMaxAge *int64) {
	t.Helper()
	ref, ok := maps.Collect(meta.Refs())[name]
	require.True(t, ok, "expected ref %q", name)
	assert.Equal(t, TagRef, ref.Type)
	assert.Equal(t, wantSnap, ref.SnapshotID)
	assert.Equal(t, wantMaxAge, ref.MaxRefAgeMs)
}

func buildPeerMeta(t *testing.T, base Metadata, edit func(*MetadataBuilder) error) Metadata {
	t.Helper()
	b, err := MetadataBuilderFromBase(base, "")
	require.NoError(t, err)
	require.NoError(t, edit(b))
	m, err := b.Build()
	require.NoError(t, err)

	return m
}

type replacedFullHistoryCatalog struct {
	*refsOnlyReloadCatalog
	fullMeta  Metadata
	fullLoads int
}

func (c *replacedFullHistoryCatalog) LoadTableWithFullSnapshotHistory(_ context.Context, ident Identifier) (*Table, error) {
	c.fullLoads++

	return New(ident, c.fullMeta, "metadata.json", localFSLoader, c, WithSnapshotHistoryLimitedToRefs(false)), nil
}

type localRejectCatalog struct{ headTrackingCatalog }

func (c *localRejectCatalog) CommitTable(_ context.Context, _ Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	c.attempts.Add(1)
	for _, req := range reqs {
		if err := req.Validate(c.metadata); errors.Is(err, ErrCommitFailed) {
			return nil, "", err
		} else if err != nil {
			return nil, "", fmt.Errorf("%w: %w", ErrCommitRejected, err)
		}
	}
	meta, err := UpdateTableMetadata(c.metadata, updates, "")
	if err == nil {
		c.metadata = meta
	}

	return meta, "", err
}

func newExpiryFixture(t *testing.T, maxRefAge time.Duration) Metadata {
	t.Helper()
	nowMs := time.Now().UnixMilli()
	oldTs, freshTs := nowMs-(2*time.Hour).Milliseconds(), nowMs-time.Minute.Milliseconds()
	props, spec := iceberg.Properties{MaxRefAgeMsKey: strconv.FormatInt(maxRefAge.Milliseconds(), 10)}, iceberg.NewPartitionSpec()
	maps.Copy(props, assertRefRetryProps)
	b, err := NewMetadataBuilder(2)
	require.NoError(t, err)
	require.NoError(t, errors.Join(b.SetLoc("s3://test/expire-tag"), b.AddSchema(simpleSchema()), b.SetCurrentSchemaID(-1), b.AddPartitionSpec(&spec, true), b.SetDefaultSpecID(-1), b.AddSortOrder(&UnsortedSortOrder), b.SetDefaultSortOrderID(-1), b.SetProperties(props)))
	b.lastUpdatedMS = oldTs
	mk := func(id, seq, ts int64, p *int64) *Snapshot {
		return &Snapshot{SnapshotID: id, ParentSnapshotID: p, SequenceNumber: seq, TimestampMs: ts, ManifestList: fmt.Sprintf("s3://test/s%d.avro", id), Summary: &Summary{Operation: OpAppend}}
	}
	require.NoError(t, errors.Join(b.AddSnapshot(mk(100, 1, oldTs, nil)), b.SetSnapshotRef("dev", 100, BranchRef), b.AddSnapshot(mk(200, 2, freshTs, new(int64(100)))), b.SetSnapshotRef(MainBranch, 200, BranchRef), b.SetSnapshotRef("release", 100, TagRef), b.AddSnapshot(mk(300, 3, freshTs+1000, new(int64(200))))))
	out, err := b.Build()
	require.NoError(t, err)

	return out
}

func stageSnap(t *testing.T, base Metadata, tx *Transaction, branch string, id, parentID int64) {
	t.Helper()
	snap := &Snapshot{SnapshotID: id, ParentSnapshotID: &parentID, SequenceNumber: base.LastSequenceNumber() + (id - 1000), TimestampMs: base.LastUpdatedMillis() + (id-1000)*1000, ManifestList: fmt.Sprintf("staged-%d.avro", id), Summary: &Summary{Operation: OpAppend}}
	add := NewAddSnapshotUpdate(snap)
	add.rebuildManifestList = func(_ context.Context, fresh Metadata, head *Snapshot, _ iceio.WriteFileIO, _ int) (*Snapshot, error) {
		rebuilt := *snap
		rebuilt.ParentSnapshotID, rebuilt.SequenceNumber = &head.SnapshotID, fresh.LastSequenceNumber()+1

		return &rebuilt, nil
	}
	require.NoError(t, tx.apply([]Update{add, tx.meta.NewRetainingSnapshotRefUpdate(branch, snap.SnapshotID, BranchRef)}, []Requirement{AssertRefSnapshotID(branch, tx.baseRefSnapshotID(branch))}))
}

func TestTagCRUDWireMultiOpAndRetry(t *testing.T) {
	base, retryBase, join, relProp := manageSnapshotRefsFixture(t), manageSnapshotRefsRetryFixture(t), errors.Join, iceberg.Properties{"release": "v1"}
	withPlain, mainMoved := buildPeerMeta(t, base, setRef("plain", 300, TagRef)), buildPeerMeta(t, retryBase, setRef(MainBranch, 200, BranchRef))
	renameThenTag := func(tx *Transaction) error {
		return join(tx.RenameBranch("qa", "qa2"), tx.CreateTag("qa", 300), tx.ReplaceTag("qa", 200))
	}
	rmThenFF := func(tx *Transaction) error {
		return join(tx.RemoveTag("release"), tx.FastForwardBranch("release", "audit"), tx.RenameBranch("release", "published"))
	}
	for _, tc := range []struct {
		name, ref, wantUp, wantReq, wantBranch, wantMiss, wantProp string
		base, cur                                                  Metadata
		stage                                                      txOp
		wantSnap, branchSnap                                       int64
		wantAge                                                    *int64
		wantAtt                                                    int32
	}{
		{"create basic", "v1", `[{"action":"set-snapshot-ref","ref-name":"v1","type":"tag","snapshot-id":200}]`, `{"type":"assert-ref-snapshot-id","ref":"v1","snapshot-id":null}`, "", "", "", base, base, func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, 200, 0, nil, 1},
		{"create with age and nil opts", "v1", `[{"action":"set-snapshot-ref","ref-name":"v1","type":"tag","snapshot-id":200,"max-ref-age-ms":7000}]`, `{"type":"assert-ref-snapshot-id","ref":"v1","snapshot-id":null}`, "", "", "", base, base, func(tx *Transaction) error { return tx.CreateTag("v1", 200, nil, WithTagMaxRefAgeMs(7000), nil) }, 200, 0, new(int64(7000)), 1},
		{"replace preserves age", "release", `[{"action":"set-snapshot-ref","ref-name":"release","type":"tag","snapshot-id":200,"max-ref-age-ms":5000}]`, `{"type":"assert-ref-snapshot-id","ref":"release","snapshot-id":300}`, "", "", "", base, base, func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, 200, 0, new(int64(5000)), 1},
		{"replace preserves nil age", "plain", "", "", "", "", "", withPlain, withPlain, func(tx *Transaction) error { return tx.ReplaceTag("plain", 200) }, 200, 0, nil, 1},
		{"replace overrides age", "release", "", "", "", "", "", base, base, func(tx *Transaction) error { return tx.ReplaceTag("release", 200, WithTagMaxRefAgeMs(9000)) }, 200, 0, new(int64(9000)), 1},
		{"replace updates age on same snap", "release", "", "", "", "", "", base, base, func(tx *Transaction) error { return tx.ReplaceTag("release", 300, WithTagMaxRefAgeMs(9000)) }, 300, 0, new(int64(9000)), 1},
		{"replace sets age from nil on same snap", "plain", "", "", "", "", "", withPlain, withPlain, func(tx *Transaction) error { return tx.ReplaceTag("plain", 300, WithTagMaxRefAgeMs(4000)) }, 300, 0, new(int64(4000)), 1},
		{"replace no-op skips catalog", "release", "", "", "", "", "", base, base, func(tx *Transaction) error { return tx.ReplaceTag("release", 300) }, 300, 0, new(int64(5000)), 0},
		{"remove existing tag", "release", `[{"action":"remove-snapshot-ref","ref-name":"release"}]`, `{"type":"assert-ref-snapshot-id","ref":"release","snapshot-id":300}`, "", "release", "", base, base, func(tx *Transaction) error { return tx.RemoveTag("release") }, 0, 0, nil, 1},
		{"create tag and set properties", "v1", "", "", "", "", "v1", base, base, func(tx *Transaction) error { return join(tx.CreateTag("v1", 200), tx.SetProperties(relProp)) }, 200, 0, nil, 1},
		{"create then replace dedupes to nil base req", "v1", "", `{"type":"assert-ref-snapshot-id","ref":"v1","snapshot-id":null}`, "", "", "", base, base, func(tx *Transaction) error { return join(tx.CreateTag("v1", 100), tx.ReplaceTag("v1", 200)) }, 200, 0, nil, 1},
		{"create then remove", "", "", "", "", "v1", "", base, base, func(tx *Transaction) error { return join(tx.CreateTag("v1", 100), tx.RemoveTag("v1")) }, 0, 0, nil, 1},
		{"remove then recreate same tag name", "release", "", "", "", "", "", base, base, func(tx *Transaction) error { return join(tx.RemoveTag("release"), tx.CreateTag("release", 200)) }, 200, 0, nil, 1},
		{"rename branch then create and replace tag", "qa", "", "", "qa2", "", "", base, base, renameThenTag, 200, 100, nil, 1},
		{"remove tag then fast-forward then rename branch", "", "", "", "published", "release", "", base, base, rmThenFF, 0, 300, nil, 1},
		{"retry create after main move", "v1", "", "", "", "", "", retryBase, mainMoved, func(tx *Transaction) error { return tx.CreateTag("v1", 300) }, 300, 0, nil, 2},
		{"retry replace after main move", "release", "", "", "", "", "", retryBase, mainMoved, func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, 200, 0, new(int64(5000)), 2},
		{"retry remove after main move", "", "", "", "", "release", "", retryBase, mainMoved, func(tx *Transaction) error { return tx.RemoveTag("release") }, 0, 0, nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl, cat := newAssertRefTestTable(t, tc.base, tc.cur)
			tx := tbl.NewTransaction()
			require.NoError(t, tc.stage(tx))
			if tc.wantReq != "" {
				commit, err := tx.TableCommit()
				require.NoError(t, err)
				if tc.wantUp != "" {
					rawUp, _ := json.Marshal(commit.Updates)
					require.JSONEq(t, tc.wantUp, string(rawUp))
				}
				rawReq, _ := json.Marshal(soleRefRequirement(t, commit.Requirements, tc.ref))
				require.JSONEq(t, tc.wantReq, string(rawReq))
			}
			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tc.wantAtt, cat.attempts.Load())
			if tc.wantAtt == 2 {
				assert.Equal(t, int64(200), committed.CurrentSnapshot().SnapshotID)
			}
			refs := maps.Collect(committed.Metadata().Refs())
			if tc.wantMiss != "" {
				assert.NotContains(t, refs, tc.wantMiss)
			} else if tc.ref != "" {
				requireTagRef(t, committed.Metadata(), tc.ref, tc.wantSnap, tc.wantAge)
			}
			if tc.wantBranch != "" {
				assert.Equal(t, SnapshotRef{SnapshotID: tc.branchSnap, Type: BranchRef}, SnapshotRef{SnapshotID: refs[tc.wantBranch].SnapshotID, Type: refs[tc.wantBranch].Type})
			}
			if tc.wantProp != "" {
				assert.Equal(t, tc.wantProp, committed.Metadata().Properties()["release"])
			}
		})
	}
}

func TestTagValidationAndLifecycle(t *testing.T) {
	base := manageSnapshotRefsFixture(t)
	tbl, _ := newAssertRefTestTable(t, base, base)
	checkInvalid := func(op txOp) {
		tx := tbl.NewTransaction()
		require.ErrorIs(t, op(tx), iceberg.ErrInvalidArgument)
		assert.Empty(t, tx.meta.updates)
	}
	for _, n := range []string{"", MainBranch, "release", "qa"} {
		checkInvalid(func(tx *Transaction) error { return tx.CreateTag(n, 200) })
	}
	for _, n := range []string{"", "missing", "qa", MainBranch} {
		checkInvalid(func(tx *Transaction) error { return tx.ReplaceTag(n, 200) })
		checkInvalid(func(tx *Transaction) error { return tx.RemoveTag(n) })
	}
	for _, age := range []int64{0, -1} {
		checkInvalid(func(tx *Transaction) error { return tx.CreateTag("v1", 200, WithTagMaxRefAgeMs(age)) })
		checkInvalid(func(tx *Transaction) error { return tx.ReplaceTag("release", 200, WithTagMaxRefAgeMs(age)) })
	}

	keep := func(tx *Transaction) error { return tx.SetProperties(iceberg.Properties{"keep": "yes"}) }
	for _, tc := range []struct {
		name, branch, wantMsg string
		setup, badOp          txOp
		wantNotFound          bool
	}{
		{"unknown snapshot create", MainBranch, "snapshot-loading-mode=refs", keep, func(tx *Transaction) error { return tx.CreateTag("v1", 99999) }, true},
		{"unknown snapshot replace", MainBranch, "snapshot-loading-mode=refs", keep, func(tx *Transaction) error { return tx.ReplaceTag("release", 99999) }, true},
		{"commit branch absent", "v1", "", keep, func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, false},
		{"commit branch renamed away", "qa", "", func(tx *Transaction) error { return tx.RenameBranch("qa", "qa2") }, func(tx *Transaction) error { return tx.CreateTag("qa", 200) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t2, cat := newAssertRefTestTable(t, base, base)
			tx, err := t2.NewTransactionOnBranch(tc.branch)
			require.NoError(t, err)
			require.NoError(t, tc.setup(tx))
			err = tc.badOp(tx)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			assert.Equal(t, tc.wantNotFound, errors.Is(err, ErrSnapshotNotFound))
			assert.ErrorContains(t, err, tc.wantMsg)
			_, err = tx.Commit(t.Context())
			require.NoError(t, err)
			if tc.wantNotFound {
				assert.Equal(t, "yes", cat.metadata.Properties()["keep"])
			} else {
				assert.NotContains(t, maps.Collect(cat.metadata.Refs()), tc.branch)
			}
		})
	}

	checkAll := func(tx *Transaction, fn func(error)) {
		for _, err := range []error{tx.CreateTag("v1", 200), tx.ReplaceTag("release", 200), tx.RemoveTag("release")} {
			fn(err)
		}
	}
	var nilTx *Transaction
	checkAll(nilTx, func(err error) { require.ErrorIs(t, err, ErrInvalidMetadata) })
	for _, cur := range []Metadata{base, buildPeerMeta(t, base, setRef("release", 200, TagRef))} {
		t2, _ := newAssertRefTestTable(t, base, cur)
		tx := t2.NewTransaction()
		require.NoError(t, tx.RemoveTag("release"))
		_, err := tx.Commit(t.Context())
		assert.Equal(t, cur != base, errors.Is(err, ErrCommitFailed))
		if cur == base {
			checkAll(tx, func(err error) { assert.ErrorContains(t, err, "already been committed") })
		} else {
			checkAll(tx, func(err error) { require.ErrorIs(t, err, ErrTransactionUnusable) })
		}
	}

	for _, tc := range []struct {
		name         string
		a, b         txOp
		wantA, wantB SnapshotRef
	}{
		{"race CreateTag vs CreateTag", func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, func(tx *Transaction) error { return tx.CreateTag("v1", 300) }, SnapshotRef{SnapshotID: 200, Type: TagRef}, SnapshotRef{SnapshotID: 300, Type: TagRef}},
		{"race FastForwardBranch vs CreateTag", func(tx *Transaction) error { return tx.FastForwardBranch("v1", "audit") }, func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, SnapshotRef{SnapshotID: 300, Type: BranchRef}, SnapshotRef{SnapshotID: 200, Type: TagRef}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rtbl, cat := newAssertRefTestTable(t, base, base)
			tx := rtbl.NewTransaction()
			var wg sync.WaitGroup
			var e0, e1 error
			wg.Go(func() { e0 = tc.a(tx) })
			wg.Go(func() { e1 = tc.b(tx) })
			wg.Wait()
			require.True(t, (e0 == nil) != (e1 == nil), "expected exactly one winner, got %v, %v", e0, e1)
			require.ErrorIs(t, errors.Join(e0, e1), iceberg.ErrInvalidArgument)
			_, err := tx.Commit(t.Context())
			require.NoError(t, err)
			got, want := maps.Collect(cat.metadata.Refs())["v1"], tc.wantA
			if e1 == nil {
				want = tc.wantB
			}
			assert.Equal(t, want, SnapshotRef{SnapshotID: got.SnapshotID, Type: got.Type})
		})
	}

	for _, tc := range []struct {
		name, errMsg, wantTag string
		meta                  Metadata
		paused                func(*Transaction, TagOption) error
		winner                txOp
	}{
		{"deterministic CreateTag vs CreateTag", "", "v1", base, func(tx *Transaction, opt TagOption) error { return tx.CreateTag("v1", 200, opt) }, func(tx *Transaction) error { return tx.CreateTag("v1", 300) }},
		{"deterministic ReplaceTag vs ExpireSnapshots", "does not exist", "", newExpiryFixture(t, time.Hour), func(tx *Transaction, opt TagOption) error { return tx.ReplaceTag("release", 200, opt) }, func(tx *Transaction) error { return expireNoGC(t, tx) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rtbl, cat := newAssertRefTestTable(t, tc.meta, tc.meta)
			tx := rtbl.NewTransaction()
			entered, proceed, errCh := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			var once sync.Once
			pause := TagOption(func(*tagConfig) error {
				once.Do(func() { close(entered); <-proceed })

				return nil
			})
			go func() { errCh <- tc.paused(tx, pause) }()
			<-entered
			require.NoError(t, tc.winner(tx))
			close(proceed)
			err := <-errCh
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			assert.ErrorContains(t, err, tc.errMsg)
			_, err = tx.Commit(t.Context())
			require.NoError(t, err)
			if tc.wantTag != "" {
				requireTagRef(t, cat.metadata, tc.wantTag, 300, nil)
			} else {
				assert.NotContains(t, maps.Collect(cat.metadata.Refs()), "release")
			}
		})
	}
}

func TestTagConcurrencyConflicts(t *testing.T) {
	base, join, marker, rmRel := manageSnapshotRefsRetryFixture(t), errors.Join, iceberg.Properties{"marker": "staged"}, func(b *MetadataBuilder) error { return b.RemoveSnapshotRef("release") }
	noopReplace := func(tx *Transaction) error {
		return join(tx.SetProperties(marker), tx.ReplaceTag("release", 300, WithTagMaxRefAgeMs(5000)))
	}
	assertThenReplace := func(tx *Transaction) error {
		return join(tx.AssertRefSnapshotID("release"), tx.ReplaceTag("release", 200))
	}
	assertThenNoop := func(tx *Transaction) error {
		return join(tx.SetProperties(marker), tx.AssertRefSnapshotID("release"), tx.ReplaceTag("release", 300))
	}
	ffThenRemove := func(tx *Transaction) error {
		return join(tx.FastForwardBranch("qa", "release"), tx.RemoveTag("release"))
	}
	for _, tc := range []struct {
		name, wantMsg                    string
		stage                            txOp
		peer                             func(*MetadataBuilder) error
		local, reject, unusable, noSetUp bool
	}{
		{"create peer creation", "", func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, setRef("v1", 100, TagRef), false, false, false, false},
		{"replace peer move", "", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, setRef("release", 100, TagRef), false, false, false, false},
		{"replace peer delete", "", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, rmRel, false, false, false, false},
		{"replace no-op fences co-staged updates", "", noopReplace, setRef("release", 200, TagRef), false, false, false, true},
		{"remove peer move", "", func(tx *Transaction) error { return tx.RemoveTag("release") }, setRef("release", 100, TagRef), false, false, false, false},
		{"remove peer delete", "", func(tx *Transaction) error { return tx.RemoveTag("release") }, rmRel, false, false, false, false},
		{"replace tag->branch swap", "", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, setRef("release", 300, BranchRef), false, false, true, false},
		{"remove tag->branch swap", "", func(tx *Transaction) error { return tx.RemoveTag("release") }, setRef("release", 300, BranchRef), false, false, true, false},
		{"AssertRef then ReplaceTag upgrade", "", assertThenReplace, setRef("release", 300, BranchRef), false, false, true, false},
		{"AssertRef then no-op ReplaceTag upgrade", "", assertThenNoop, setRef("release", 300, BranchRef), false, false, true, false},
		{"FastForward then RemoveTag upgrade", "", ffThenRemove, setRef("release", 300, BranchRef), false, false, true, false},
		{"local replace tag->branch same snap", "expected tag", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, setRef("release", 300, BranchRef), true, true, false, false},
		{"local remove tag->branch same snap", "expected tag", func(tx *Transaction) error { return tx.RemoveTag("release") }, setRef("release", 300, BranchRef), true, true, false, false},
		{"local rename absent dest created as tag", "was created concurrently", func(tx *Transaction) error { return tx.RenameBranch("qa", "review") }, setRef("review", 300, TagRef), true, false, false, false},
		{"local replace tag->branch diff snap", "has changed", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, setRef("release", 100, BranchRef), true, false, false, false},
		{"local remove tag->branch diff snap", "has changed", func(tx *Transaction) error { return tx.RemoveTag("release") }, setRef("release", 100, BranchRef), true, false, false, false},
		{"local rename branch->tag diff snap", "has changed", func(tx *Transaction) error { return tx.RenameBranch("qa", "review") }, setRef("qa", 200, TagRef), true, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cur := buildPeerMeta(t, base, tc.peer)
			tbl, headCat := newAssertRefTestTable(t, base, cur)
			if tc.local {
				localCat := &localRejectCatalog{headTrackingCatalog: headTrackingCatalog{metadata: cur}}
				tbl, headCat = New(Identifier{"db", "local"}, base, "metadata.json", localFSLoader, localCat), &localCat.headTrackingCatalog
			}
			tx := tbl.NewTransaction()
			require.NoError(t, tc.stage(tx))
			if tc.noSetUp {
				commit, err := tx.TableCommit()
				require.NoError(t, err)
				for _, u := range commit.Updates {
					assert.NotEqual(t, UpdateSetSnapshotRef, u.Action())
				}
			}
			_, err := tx.Commit(t.Context())
			assert.Equal(t, int32(1), headCat.attempts.Load())
			assert.ErrorContains(t, err, tc.wantMsg)
			assert.NotContains(t, headCat.metadata.Properties(), "marker")
			assert.Equal(t, tc.reject, errors.Is(err, ErrCommitRejected))
			assert.Equal(t, !tc.unusable && !tc.reject, errors.Is(err, ErrCommitFailed))
			if tc.unusable {
				assert.Equal(t, TagRef, soleRefRequirement(t, tx.reqs, "release").expectedType)
				require.ErrorIs(t, err, ErrTransactionUnusable)
			} else if tc.local && !tc.reject {
				require.ErrorIs(t, err, ErrTransactionUnusable)
				assert.NotContains(t, err.Error(), "tags cannot be transaction targets")
			}
		})
	}
}

func TestTagHistoryReloadAndStagedPinning(t *testing.T) {
	base, main300 := manageSnapshotRefsRetryFixture(t), setRef(MainBranch, 300, BranchRef)
	refsBase := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.RemoveSnapshotRef("qa") })
	for _, tc := range []struct {
		name, tag, wantMsg string
		tblBase, cur       Metadata
		partialIDs         []int64
		limited, full      bool
		snap               int64
		wantAtt            int32
		wantFull           int
		wantErr, wantErr2  error
	}{
		{"historical snapshot falls back to full history", "v-historical", "", base, buildPeerMeta(t, base, main300), []int64{100, 300, 900}, false, true, 200, 2, 1, nil, nil},
		{"refs-only falls back when target leaves refs", "v-main", "", refsOnlySnapshotMetadata(t, refsBase, 100, 300, 900), buildPeerMeta(t, refsBase, main300), []int64{300, 900}, true, true, 100, 2, 1, nil, nil},
		{"refs-only skips full history when target remains in refs", "v-main", "", refsOnlySnapshotMetadata(t, base, 100, 300, 900), buildPeerMeta(t, base, main300), []int64{100, 300, 900}, true, true, 100, 2, 0, nil, nil},
		{"refs-only without full history loader fails unusable", "v-main", "", refsOnlySnapshotMetadata(t, refsBase, 100, 300, 900), buildPeerMeta(t, refsBase, main300), []int64{300, 900}, true, false, 100, 1, 0, ErrTransactionUnusable, ErrSnapshotNotFound},
		{"refs-only on replaced table fails without full history load", "v-main", "table was replaced", refsOnlySnapshotMetadata(t, base, 100, 300, 900), buildPeerMeta(t, manageSnapshotRefsRetryFixture(t), main300), []int64{300, 900}, true, true, 100, 1, 0, ErrTransactionUnusable, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refsCat := &refsOnlyReloadCatalog{reqValidatingCatalog: &reqValidatingCatalog{metadata: tc.cur}, partial: refsOnlySnapshotMetadata(t, tc.cur, tc.partialIDs...)}
			fullCat := &fullHistoryReloadCatalog{refsOnlyReloadCatalog: refsCat}
			cat := CatalogIO(refsCat)
			if tc.full {
				cat = fullCat
			}
			tx := New(Identifier{"db", "reload"}, tc.tblBase, "metadata.json", localFSLoader, cat, WithSnapshotHistoryLimitedToRefs(tc.limited)).NewTransaction()
			require.NoError(t, tx.CreateTag(tc.tag, tc.snap))
			committed, err := tx.Commit(t.Context())
			assert.Equal(t, tc.wantAtt, refsCat.attempts.Load())
			assert.Equal(t, 1, refsCat.loads)
			assert.Equal(t, tc.wantFull, fullCat.fullLoads)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				assert.Equal(t, tc.wantErr2 != nil, errors.Is(err, tc.wantErr2))
				assert.ErrorContains(t, err, tc.wantMsg)

				return
			}
			require.NoError(t, err)
			requireTagRef(t, committed.Metadata(), tc.tag, tc.snap, nil)
		})
	}

	t.Run("refs-only replaced between initial refresh and full-history fallback fails unusable", func(t *testing.T) {
		cur := buildPeerMeta(t, refsBase, main300)
		replaced := buildPeerMeta(t, manageSnapshotRefsRetryFixture(t), main300)
		refsCat := &refsOnlyReloadCatalog{
			reqValidatingCatalog: &reqValidatingCatalog{metadata: cur},
			partial:              refsOnlySnapshotMetadata(t, cur, 300, 900),
		}
		cat := &replacedFullHistoryCatalog{refsOnlyReloadCatalog: refsCat, fullMeta: replaced}
		tx := New(Identifier{"db", "reload-replaced"}, refsOnlySnapshotMetadata(t, refsBase, 100, 300, 900), "metadata.json", localFSLoader, cat, WithSnapshotHistoryLimitedToRefs(true)).NewTransaction()
		require.NoError(t, tx.CreateTag("v-main", 100))
		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrTransactionUnusable)
		assert.ErrorContains(t, err, "table was replaced")
		assert.Equal(t, int32(1), refsCat.attempts.Load())
		assert.Equal(t, 1, refsCat.loads)
		assert.Equal(t, 1, cat.fullLoads)
	})

	current := buildPeerMeta(t, base, setRef(MainBranch, 900, BranchRef))
	for _, tc := range []struct {
		name, branch string
		mode         int
		stage        txOp
	}{
		{"pin create on main", MainBranch, 0, func(tx *Transaction) error { return tx.CreateTag("v1", 1001) }},
		{"pin replace on main", MainBranch, 0, func(tx *Transaction) error { return tx.ReplaceTag("release", 1001) }},
		{"pin second of multiple staged snapshots", MainBranch, 1, func(tx *Transaction) error { return tx.CreateTag("v2", 1002) }},
		{"pin newly created non-main branch pins main", "dev", 0, func(tx *Transaction) error { return tx.CreateTag("v-dev", 1001) }},
		{"pin second snapshot on newly created non-main branch pins main", "dev", 1, func(tx *Transaction) error { return tx.CreateTag("v-dev2", 1002) }},
		{"pin rename newly created non-main branch pins main", "dev", 0, func(tx *Transaction) error { return tx.RenameBranch("dev", "dev2") }},
		{"pin rename-away refork pins main", "qa", 2, func(tx *Transaction) error { return tx.CreateTag("v-refork", 1002) }},
		{"rebased branch after fork does not pin main", "dev", 3, func(tx *Transaction) error { return tx.CreateTag("v-rebased", 1002) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl, cat := newAssertRefTestTable(t, base, current)
			tx, err := tbl.NewTransactionOnBranch(tc.branch)
			require.NoError(t, err)
			stageSnap(t, base, tx, tc.branch, 1001, 100)
			switch tc.mode {
			case 1:
				stageSnap(t, base, tx, tc.branch, 1002, 1001)
			case 2:
				require.NoError(t, tx.RenameBranch("qa", "qa2"))
				stageSnap(t, base, tx, "qa", 1002, 100)
			case 3:
				require.NoError(t, tx.ReplaceBranch("dev", 900))
				stageSnap(t, base, tx, "dev", 1002, 900)
			}
			require.NoError(t, tc.stage(tx))
			committed, err := tx.Commit(t.Context())
			assert.Equal(t, int32(1), cat.attempts.Load())
			if tc.mode == 3 {
				assert.NotContains(t, tx.pinnedRefs, MainBranch)
				require.NoError(t, err)
				assert.Equal(t, int64(900), committed.CurrentSnapshot().SnapshotID)
				requireTagRef(t, committed.Metadata(), "v-rebased", 1002, nil)

				return
			}
			require.ErrorIs(t, err, ErrTransactionUnusable)
			require.ErrorIs(t, err, ErrCommitFailed)
			assert.Equal(t, int64(900), cat.metadata.CurrentSnapshot().SnapshotID)
		})
	}
}

func TestTagWithExpireSnapshots(t *testing.T) {
	join, marker := errors.Join, iceberg.Properties{"marker": "staged"}
	withRet := func(base Metadata, d time.Duration) Metadata {
		return buildPeerMeta(t, base, func(b *MetadataBuilder) error {
			return join(b.SetProperties(iceberg.Properties{MaxRefAgeMsKey: strconv.FormatInt(d.Milliseconds(), 10)}), b.SetSnapshotRef(MainBranch, 300, BranchRef))
		})
	}
	base1h, base24h := newExpiryFixture(t, time.Hour), newExpiryFixture(t, 24*time.Hour)
	shortened := withRet(base24h, time.Hour)
	for _, tc := range []struct {
		name, wantTag, wantMiss, checkRef string
		base, cur                         Metadata
		preAssert, wantChecked, wantFail  bool
		wantAtt                           int32
		after                             txOp
	}{
		{"expire branch then create tag succeeds", "dev", "", "", base1h, base1h, false, false, false, 1, func(tx *Transaction) error { return tx.CreateTag("dev", 200) }},
		{"expire branch then create tag retries after main advance", "dev", "", "", base1h, buildPeerMeta(t, base1h, setRef(MainBranch, 300, BranchRef)), false, false, false, 2, func(tx *Transaction) error { return tx.CreateTag("dev", 200) }},
		{"expire branch then create tag fails when peer extends retention", "", "", "", base1h, withRet(base1h, 24*time.Hour), false, false, true, 1, func(tx *Transaction) error { return tx.CreateTag("dev", 200) }},
		{"expire keeping tag then replace tag", "", "", "", base24h, shortened, false, false, true, 1, func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }},
		{"expire keeping tag then no-op replace tag", "", "", "", base24h, shortened, false, false, true, 1, func(tx *Transaction) error { return join(tx.ReplaceTag("release", 100), tx.SetProperties(marker)) }},
		{"pre-expiry ref re-checked via no-op replace tag", "", "", "", base24h, shortened, true, true, true, 1, func(tx *Transaction) error { return join(tx.ReplaceTag("release", 100), tx.SetProperties(marker)) }},
		{"pre-expiry ref re-checked via AssertRefSnapshotID", "", "", "", base24h, shortened, true, true, true, 1, func(tx *Transaction) error { return join(tx.AssertRefSnapshotID("release"), tx.SetProperties(marker)) }},
		{"pre-expiry ref not marked by unrelated publishPlanning write", "v-other", "release", "v-other", base24h, shortened, true, false, false, 2, func(tx *Transaction) error { return tx.CreateTag("v-other", 200) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl, cat := newAssertRefTestTable(t, tc.base, tc.cur)
			tx := tbl.NewTransaction()
			if tc.preAssert {
				require.NoError(t, tx.AssertRefSnapshotID("release"))
			}
			require.NoError(t, join(expireNoGC(t, tx), tc.after(tx)))
			if tc.preAssert {
				require.Len(t, tx.expirations, 1)
				assert.Equal(t, tc.wantChecked, slices.Contains(tx.expirations[0].laterCheckedRefs, "release"))
			}
			committed, err := tx.Commit(t.Context())
			assert.Equal(t, tc.wantAtt, cat.attempts.Load())
			if tc.wantFail {
				require.ErrorIs(t, err, ErrTransactionUnusable)
				require.ErrorIs(t, err, ErrCommitFailed)
				assert.NotContains(t, cat.metadata.Properties(), "marker")
				if tc.base == base1h {
					dev := maps.Collect(cat.metadata.Refs())["dev"]
					assert.Equal(t, SnapshotRef{SnapshotID: 100, Type: BranchRef}, SnapshotRef{SnapshotID: dev.SnapshotID, Type: dev.Type})
				} else {
					requireTagRef(t, cat.metadata, "release", 100, nil)
				}

				return
			}
			require.NoError(t, err)
			requireTagRef(t, committed.Metadata(), tc.wantTag, 200, nil)
			if tc.wantAtt == 2 {
				assert.Equal(t, int64(300), committed.CurrentSnapshot().SnapshotID)
			}
			if tc.wantMiss != "" {
				assert.NotContains(t, maps.Collect(committed.Metadata().Refs()), tc.wantMiss)
				assert.Contains(t, tx.expirations[0].laterCheckedRefs, tc.checkRef)
			}
		})
	}

	swapBase := buildPeerMeta(t, base1h, setRef("other", 200, BranchRef))
	replaceBranch := func(tx *Transaction) error {
		return join(tx.FastForwardBranch("release", MainBranch), tx.ReplaceBranch("release", 300))
	}
	for _, tc := range []struct {
		name, ref          string
		baseType, peerType RefType
		stage              txOp
	}{
		{"expire recreate create tag type swap", "dev", BranchRef, TagRef, func(tx *Transaction) error { return tx.CreateTag("dev", 200) }},
		{"expire recreate replace branch type swap", "release", TagRef, BranchRef, replaceBranch},
		{"expire recreate rename branch type swap", "release", TagRef, BranchRef, func(tx *Transaction) error { return tx.RenameBranch("other", "release") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cat := &localRejectCatalog{headTrackingCatalog: headTrackingCatalog{metadata: buildPeerMeta(t, swapBase, setRef(tc.ref, 100, tc.peerType))}}
			tx := New(Identifier{"db", "expire-recreate"}, swapBase, "metadata.json", localFSLoader, cat).NewTransaction()
			require.NoError(t, join(expireNoGC(t, tx), tc.stage(tx)))
			commit, err := tx.TableCommit()
			require.NoError(t, err)
			req := soleRefRequirement(t, commit.Requirements, tc.ref)
			assert.Equal(t, tc.baseType, req.expectedType)
			rawReq, _ := json.Marshal(req)
			require.JSONEq(t, fmt.Sprintf(`{"type":"assert-ref-snapshot-id","ref":%q,"snapshot-id":100}`, tc.ref), string(rawReq))
			_, err = tx.Commit(t.Context())
			require.ErrorIs(t, err, ErrCommitRejected)
			require.NotErrorIs(t, err, ErrCommitFailed)
			assert.Equal(t, int32(1), cat.attempts.Load())
			ref := maps.Collect(cat.metadata.Refs())[tc.ref]
			assert.Equal(t, SnapshotRef{SnapshotID: 100, Type: tc.peerType}, SnapshotRef{SnapshotID: ref.SnapshotID, Type: ref.Type})
		})
	}

	t.Run("pre-expiry ref not marked by unrelated ReplaceDataFiles rewrite", func(t *testing.T) {
		loc := t.TempDir()
		mkFile := func(name string) iceberg.DataFile {
			b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, loc+"/data/"+name, iceberg.ParquetFile, nil, nil, nil, 1, 100)
			require.NoError(t, err)

			return b.Build()
		}
		f1, f2, fPeer := mkFile("f1.parquet"), mkFile("f2.parquet"), mkFile("peer.parquet")
		oldTs := time.Now().UnixMilli() - (2 * time.Hour).Milliseconds()
		props := iceberg.Properties{MaxRefAgeMsKey: strconv.FormatInt((24 * time.Hour).Milliseconds(), 10)}
		maps.Copy(props, assertRefRetryProps)
		spec := iceberg.NewPartitionSpec()
		mb, err := NewMetadataBuilder(2)
		require.NoError(t, err)
		require.NoError(t, join(
			mb.SetLoc(loc), mb.AddSchema(simpleSchema()), mb.SetCurrentSchemaID(-1),
			mb.AddPartitionSpec(&spec, true), mb.SetDefaultSpecID(-1),
			mb.AddSortOrder(&UnsortedSortOrder), mb.SetDefaultSortOrderID(-1), mb.SetProperties(props),
			mb.AddSnapshot(&Snapshot{SnapshotID: 100, SequenceNumber: 1, TimestampMs: oldTs, ManifestList: loc + "/s100.avro", Summary: &Summary{Operation: OpAppend}}),
			mb.SetSnapshotRef("release", 100, TagRef),
		))
		seed, err := mb.Build()
		require.NoError(t, err)

		tbl, cat := newAssertRefTestTable(t, seed, seed)
		seedTx := tbl.NewTransaction()
		require.NoError(t, seedTx.AddDataFiles(t.Context(), []iceberg.DataFile{f1}, nil))
		baseTbl, err := seedTx.Commit(t.Context())
		require.NoError(t, err)

		peerTx := baseTbl.NewTransaction()
		require.NoError(t, join(
			peerTx.AddDataFiles(t.Context(), []iceberg.DataFile{fPeer}, nil),
			peerTx.SetProperties(iceberg.Properties{MaxRefAgeMsKey: strconv.FormatInt(time.Hour.Milliseconds(), 10)}),
		))
		_, err = peerTx.Commit(t.Context())
		require.NoError(t, err)
		cat.attempts.Store(0)

		tx := baseTbl.NewTransaction()
		require.NoError(t, join(
			tx.AssertRefSnapshotID("release"),
			expireNoGC(t, tx),
			tx.ReplaceDataFiles(t.Context(), []iceberg.DataFile{f1}, []iceberg.DataFile{f2}, nil, withRewriteSemantics()),
		))
		require.Len(t, tx.expirations, 1)
		assert.NotContains(t, tx.expirations[0].laterCheckedRefs, "release")
		assert.Contains(t, tx.expirations[0].laterCheckedRefs, MainBranch)

		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(2), cat.attempts.Load())
		assert.NotContains(t, maps.Collect(committed.Metadata().Refs()), "release")
	})
}
