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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func lookupRef(meta Metadata, target string) (SnapshotRef, bool) {
	for name, ref := range meta.Refs() {
		if name == target {
			return ref, true
		}
	}

	return SnapshotRef{}, false
}

func requireTagRef(t *testing.T, meta Metadata, name string, wantSnap int64, wantMaxAge *int64) {
	t.Helper()
	ref, ok := lookupRef(meta, name)
	require.True(t, ok, "expected ref %q", name)
	assert.Equal(t, TagRef, ref.Type)
	assert.Equal(t, wantSnap, ref.SnapshotID)
	if wantMaxAge == nil {
		assert.Nil(t, ref.MaxRefAgeMs)
	} else {
		require.NotNil(t, ref.MaxRefAgeMs)
		assert.Equal(t, *wantMaxAge, *ref.MaxRefAgeMs)
	}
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

func commitTagTx(t *testing.T, base Metadata, stage func(*Transaction) error) *headTrackingCatalog {
	t.Helper()
	tbl, cat := newAssertRefTestTable(t, base, base)
	tx := tbl.NewTransaction()
	require.NoError(t, stage(tx))
	_, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return cat
}

type localRejectCatalog struct{ headTrackingCatalog }

func (c *localRejectCatalog) CommitTable(_ context.Context, _ Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	c.attempts.Add(1)
	for _, req := range reqs {
		if err := req.Validate(c.metadata); err != nil {
			if errors.Is(err, ErrCommitFailed) {
				return nil, "", err
			}

			return nil, "", fmt.Errorf("%w: %w", ErrCommitRejected, err)
		}
	}
	meta, err := UpdateTableMetadata(c.metadata, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.metadata = meta

	return meta, "", nil
}

type fullHistoryRetryCatalog struct {
	headTrackingCatalog
	refsOnlyMeta         Metadata
	fullLoads, refsLoads atomic.Int32
}

func (c *fullHistoryRetryCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	c.refsLoads.Add(1)
	tbl := New(ident, c.refsOnlyMeta, "", func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, c)
	tbl.snapshotHistoryRefsOnly = true

	return tbl, nil
}

func (c *fullHistoryRetryCatalog) LoadTableWithFullSnapshotHistory(_ context.Context, ident Identifier) (*Table, error) {
	c.fullLoads.Add(1)
	tbl := New(ident, c.metadata, "", func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, c)
	tbl.snapshotHistoryFull = true

	return tbl, nil
}

func TestTagCRUD(t *testing.T) {
	base := manageSnapshotRefsFixture(t)
	withPlain := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.SetSnapshotRef("plain", 300, TagRef) })

	for _, tc := range []struct {
		name     string
		base     Metadata
		stage    func(*Transaction) error
		ref      string
		wantSnap int64
		wantAge  *int64
		wantMiss bool
		wantAtt  int32
	}{
		{"create basic", base, func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, "v1", 200, nil, false, 1},
		{"create with age and nil opts", base, func(tx *Transaction) error { return tx.CreateTag("v1", 200, nil, WithTagMaxRefAgeMs(7000), nil) }, "v1", 200, new(int64(7000)), false, 1},
		{"replace preserves age", base, func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, "release", 200, new(int64(5000)), false, 1},
		{"replace preserves nil age", withPlain, func(tx *Transaction) error { return tx.ReplaceTag("plain", 200) }, "plain", 200, nil, false, 1},
		{"replace overrides age", base, func(tx *Transaction) error { return tx.ReplaceTag("release", 200, WithTagMaxRefAgeMs(9000)) }, "release", 200, new(int64(9000)), false, 1},
		{"replace updates age on same snap", base, func(tx *Transaction) error { return tx.ReplaceTag("release", 300, WithTagMaxRefAgeMs(9000)) }, "release", 300, new(int64(9000)), false, 1},
		{"replace sets age from nil on same snap", withPlain, func(tx *Transaction) error { return tx.ReplaceTag("plain", 300, WithTagMaxRefAgeMs(4000)) }, "plain", 300, new(int64(4000)), false, 1},
		{"replace no-op skips catalog", base, func(tx *Transaction) error { return tx.ReplaceTag("release", 300) }, "release", 300, new(int64(5000)), false, 0},
		{"remove existing tag", base, func(tx *Transaction) error { return tx.RemoveTag("release") }, "release", 0, nil, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cat := commitTagTx(t, tc.base, tc.stage)
			assert.Equal(t, tc.wantAtt, cat.attempts.Load())
			if tc.wantMiss {
				_, ok := lookupRef(cat.metadata, tc.ref)
				assert.False(t, ok)

				return
			}
			requireTagRef(t, cat.metadata, tc.ref, tc.wantSnap, tc.wantAge)
		})
	}

	t.Run("replace no-op fences co-staged updates without set-snapshot-ref", func(t *testing.T) {
		retryBase := manageSnapshotRefsRetryFixture(t)
		current := buildPeerMeta(t, retryBase, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 200, TagRef) })
		tbl, cat := newAssertRefTestTable(t, retryBase, current)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.SetProperties(iceberg.Properties{"tag-marker": "staged"}))
		require.NoError(t, tx.ReplaceTag("release", 300, WithTagMaxRefAgeMs(5000)))
		commit, err := tx.TableCommit()
		require.NoError(t, err)
		for _, u := range commit.Updates {
			assert.NotEqual(t, UpdateSetSnapshotRef, u.Action())
		}
		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		assert.Equal(t, int32(1), cat.attempts.Load())
		assert.NotContains(t, cat.metadata.Properties(), "tag-marker")
	})
}

func TestTagValidationAndLifecycle(t *testing.T) {
	base := manageSnapshotRefsFixture(t)
	tbl, _ := newAssertRefTestTable(t, base, base)

	t.Run("invalid arguments leave transaction clean", func(t *testing.T) {
		for _, op := range []func(*Transaction) error{
			func(tx *Transaction) error { return tx.CreateTag("", 200) },
			func(tx *Transaction) error { return tx.CreateTag(MainBranch, 200) },
			func(tx *Transaction) error { return tx.CreateTag("release", 200) },
			func(tx *Transaction) error { return tx.CreateTag("qa", 200) },
			func(tx *Transaction) error { return tx.CreateTag("v1", 200, WithTagMaxRefAgeMs(0)) },
			func(tx *Transaction) error { return tx.CreateTag("v1", 200, WithTagMaxRefAgeMs(-1)) },
			func(tx *Transaction) error { return tx.ReplaceTag("", 200) },
			func(tx *Transaction) error { return tx.ReplaceTag("missing", 200) },
			func(tx *Transaction) error { return tx.ReplaceTag("qa", 200) },
			func(tx *Transaction) error { return tx.ReplaceTag(MainBranch, 200) },
			func(tx *Transaction) error { return tx.ReplaceTag("release", 200, WithTagMaxRefAgeMs(0)) },
			func(tx *Transaction) error { return tx.ReplaceTag("release", 200, WithTagMaxRefAgeMs(-1)) },
			func(tx *Transaction) error { return tx.RemoveTag("") },
			func(tx *Transaction) error { return tx.RemoveTag("missing") },
			func(tx *Transaction) error { return tx.RemoveTag("qa") },
			func(tx *Transaction) error { return tx.RemoveTag(MainBranch) },
		} {
			tx := tbl.NewTransaction()
			require.ErrorIs(t, op(tx), iceberg.ErrInvalidArgument)
			assert.Empty(t, tx.meta.updates)
		}
	})

	t.Run("unknown snapshot wraps ErrSnapshotNotFound with refs hint and keeps prior updates", func(t *testing.T) {
		for _, op := range []func(*Transaction) error{
			func(tx *Transaction) error { return tx.CreateTag("v1", 99999) },
			func(tx *Transaction) error { return tx.ReplaceTag("release", 99999) },
		} {
			t2, cat := newAssertRefTestTable(t, base, base)
			tx := t2.NewTransaction()
			require.NoError(t, tx.SetProperties(iceberg.Properties{"keep": "yes"}))
			err := op(tx)
			require.ErrorIs(t, err, ErrSnapshotNotFound)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			assert.ErrorContains(t, err, "snapshot-loading-mode=refs")
			_, err = tx.Commit(t.Context())
			require.NoError(t, err)
			assert.Equal(t, "yes", cat.metadata.Properties()["keep"])
		}
	})

	t.Run("rejects tag matching commit branch absent or renamed away", func(t *testing.T) {
		for _, tc := range []struct {
			branch string
			setup  func(*Transaction) error
		}{
			{"v1", func(tx *Transaction) error { return tx.SetProperties(iceberg.Properties{"keep": "yes"}) }},
			{"qa", func(tx *Transaction) error { return tx.RenameBranch("qa", "qa2") }},
		} {
			t2, cat := newAssertRefTestTable(t, base, base)
			tx, err := t2.NewTransactionOnBranch(tc.branch)
			require.NoError(t, err)
			require.NoError(t, tc.setup(tx))
			require.ErrorIs(t, tx.CreateTag(tc.branch, 200), iceberg.ErrInvalidArgument)
			_, err = tx.Commit(t.Context())
			require.NoError(t, err)
			_, ok := lookupRef(cat.metadata, tc.branch)
			assert.False(t, ok)
		}
	})

	t.Run("nil committed and unusable transactions", func(t *testing.T) {
		var nilTx *Transaction
		for _, err := range []error{nilTx.CreateTag("v1", 200), nilTx.ReplaceTag("release", 200), nilTx.RemoveTag("release")} {
			require.ErrorIs(t, err, ErrInvalidMetadata)
		}

		committedTx := tbl.NewTransaction()
		require.NoError(t, committedTx.RemoveTag("release"))
		_, err := committedTx.Commit(t.Context())
		require.NoError(t, err)
		for _, err := range []error{committedTx.CreateTag("v1", 200), committedTx.ReplaceTag("release", 200), committedTx.RemoveTag("release")} {
			assert.ErrorContains(t, err, "already been committed")
		}

		current := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 200, TagRef) })
		uTbl, _ := newAssertRefTestTable(t, base, current)
		unusableTx := uTbl.NewTransaction()
		require.NoError(t, unusableTx.RemoveTag("release"))
		_, err = unusableTx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		for _, err := range []error{unusableTx.CreateTag("v1", 200), unusableTx.ReplaceTag("release", 200), unusableTx.RemoveTag("release")} {
			require.ErrorIs(t, err, ErrTransactionUnusable)
		}
	})

	t.Run("concurrent staging race", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			a, b func(*Transaction) error
		}{
			{"CreateTag vs CreateTag", func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, func(tx *Transaction) error { return tx.CreateTag("v1", 300) }},
			{"FastForwardBranch vs CreateTag", func(tx *Transaction) error { return tx.FastForwardBranch("v1", "audit") }, func(tx *Transaction) error { return tx.CreateTag("v1", 200) }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rtbl, cat := newAssertRefTestTable(t, base, base)
				tx := rtbl.NewTransaction()
				var wg sync.WaitGroup
				errs := make([]error, 2)
				wg.Add(2)
				go func() { defer wg.Done(); errs[0] = tc.a(tx) }()
				go func() { defer wg.Done(); errs[1] = tc.b(tx) }()
				wg.Wait()
				require.True(t, (errs[0] == nil) != (errs[1] == nil), "expected exactly one winner, got %v", errs)
				require.ErrorIs(t, errors.Join(errs...), iceberg.ErrInvalidArgument)
				_, err := tx.Commit(t.Context())
				require.NoError(t, err)
				_, ok := lookupRef(cat.metadata, "v1")
				require.True(t, ok)
			})
		}
	})
}

func TestTagMultiOpTransactions(t *testing.T) {
	base := manageSnapshotRefsFixture(t)
	requireBranchRef := func(t *testing.T, m Metadata, name string, snap int64) {
		t.Helper()
		ref, ok := lookupRef(m, name)
		require.True(t, ok)
		assert.Equal(t, BranchRef, ref.Type)
		assert.Equal(t, snap, ref.SnapshotID)
	}
	for _, tc := range []struct {
		name   string
		stage  func(*testing.T, *Transaction) error
		verify func(*testing.T, Metadata)
	}{
		{"create tag and set properties", func(_ *testing.T, tx *Transaction) error {
			return errors.Join(tx.CreateTag("v1", 200), tx.SetProperties(iceberg.Properties{"release": "v1"}))
		}, func(t *testing.T, m Metadata) {
			requireTagRef(t, m, "v1", 200, nil)
			assert.Equal(t, "v1", m.Properties()["release"])
		}},
		{"create then replace dedupes to nil base req", func(t *testing.T, tx *Transaction) error {
			require.NoError(t, errors.Join(tx.CreateTag("v1", 100), tx.ReplaceTag("v1", 200)))
			commit, err := tx.TableCommit()
			require.NoError(t, err)
			assert.Nil(t, soleRefRequirement(t, commit.Requirements, "v1").SnapshotID)

			return nil
		}, func(t *testing.T, m Metadata) { requireTagRef(t, m, "v1", 200, nil) }},
		{"create then remove", func(_ *testing.T, tx *Transaction) error {
			return errors.Join(tx.CreateTag("v1", 100), tx.RemoveTag("v1"))
		}, func(t *testing.T, m Metadata) { _, ok := lookupRef(m, "v1"); assert.False(t, ok) }},
		{"remove then recreate same tag name", func(_ *testing.T, tx *Transaction) error {
			return errors.Join(tx.RemoveTag("release"), tx.CreateTag("release", 200))
		}, func(t *testing.T, m Metadata) { requireTagRef(t, m, "release", 200, nil) }},
		{"rename branch then create and replace tag", func(_ *testing.T, tx *Transaction) error {
			return errors.Join(tx.RenameBranch("qa", "qa2"), tx.CreateTag("qa", 300), tx.ReplaceTag("qa", 200))
		}, func(t *testing.T, m Metadata) {
			requireTagRef(t, m, "qa", 200, nil)
			requireBranchRef(t, m, "qa2", 100)
		}},
		{"remove tag then fast-forward then rename branch", func(_ *testing.T, tx *Transaction) error {
			return errors.Join(tx.RemoveTag("release"), tx.FastForwardBranch("release", "audit"), tx.RenameBranch("release", "published"))
		}, func(t *testing.T, m Metadata) {
			_, ok := lookupRef(m, "release")
			assert.False(t, ok)
			requireBranchRef(t, m, "published", 300)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cat := commitTagTx(t, base, func(tx *Transaction) error { return tc.stage(t, tx) })
			tc.verify(t, cat.metadata)
		})
	}
}

func TestTagWireFormat(t *testing.T) {
	base := manageSnapshotRefsFixture(t)
	tbl, _ := newAssertRefTestTable(t, base, base)

	for _, tc := range []struct {
		name, ref, wantUpdates, wantReq string
		stage                           func(*Transaction) error
	}{
		{"create without age", "v1", `[{"action":"set-snapshot-ref","ref-name":"v1","type":"tag","snapshot-id":200}]`, `{"type":"assert-ref-snapshot-id","ref":"v1","snapshot-id":null}`, func(tx *Transaction) error { return tx.CreateTag("v1", 200) }},
		{"create with age", "v2", `[{"action":"set-snapshot-ref","ref-name":"v2","type":"tag","snapshot-id":200,"max-ref-age-ms":8000}]`, `{"type":"assert-ref-snapshot-id","ref":"v2","snapshot-id":null}`, func(tx *Transaction) error { return tx.CreateTag("v2", 200, WithTagMaxRefAgeMs(8000)) }},
		{"replace preserves age", "release", `[{"action":"set-snapshot-ref","ref-name":"release","type":"tag","snapshot-id":200,"max-ref-age-ms":5000}]`, `{"type":"assert-ref-snapshot-id","ref":"release","snapshot-id":300}`, func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }},
		{"remove tag", "release", `[{"action":"remove-snapshot-ref","ref-name":"release"}]`, `{"type":"assert-ref-snapshot-id","ref":"release","snapshot-id":300}`, func(tx *Transaction) error { return tx.RemoveTag("release") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := tbl.NewTransaction()
			require.NoError(t, tc.stage(tx))
			commit, err := tx.TableCommit()
			require.NoError(t, err)
			rawUpdates, err := json.Marshal(commit.Updates)
			require.NoError(t, err)
			require.JSONEq(t, tc.wantUpdates, string(rawUpdates))
			rawReq, err := json.Marshal(soleRefRequirement(t, commit.Requirements, tc.ref))
			require.NoError(t, err)
			require.JSONEq(t, tc.wantReq, string(rawReq))
		})
	}
}

func TestTagConcurrencyConflicts(t *testing.T) {
	base := manageSnapshotRefsRetryFixture(t)
	for _, tc := range []struct {
		name      string
		stage     func(*Transaction) error
		peer      func(*MetadataBuilder) error
		wantErr   error
		notCommit bool
		checkReq  bool
	}{
		{"create peer creation", func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("v1", 100, TagRef) }, ErrCommitFailed, false, false},
		{"replace peer move", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 100, TagRef) }, ErrCommitFailed, false, false},
		{"replace peer delete", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, func(b *MetadataBuilder) error { return b.RemoveSnapshotRef("release") }, ErrCommitFailed, false, false},
		{"remove peer move", func(tx *Transaction) error { return tx.RemoveTag("release") }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 100, TagRef) }, ErrCommitFailed, false, false},
		{"remove peer delete", func(tx *Transaction) error { return tx.RemoveTag("release") }, func(b *MetadataBuilder) error { return b.RemoveSnapshotRef("release") }, ErrCommitFailed, false, false},
		{"replace tag->branch swap", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable, true, true},
		{"remove tag->branch swap", func(tx *Transaction) error { return tx.RemoveTag("release") }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable, true, true},
		{"AssertRef then ReplaceTag upgrade", func(tx *Transaction) error {
			return errors.Join(tx.AssertRefSnapshotID("release"), tx.ReplaceTag("release", 200))
		}, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable, true, true},
		{"AssertRef then no-op ReplaceTag upgrade", func(tx *Transaction) error {
			return errors.Join(tx.SetProperties(iceberg.Properties{"marker": "staged"}), tx.AssertRefSnapshotID("release"), tx.ReplaceTag("release", 300))
		}, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable, true, true},
		{"FastForward then RemoveTag upgrade", func(tx *Transaction) error {
			return errors.Join(tx.FastForwardBranch("qa", "release"), tx.RemoveTag("release"))
		}, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := buildPeerMeta(t, base, tc.peer)
			tbl, cat := newAssertRefTestTable(t, base, current)
			tx := tbl.NewTransaction()
			require.NoError(t, tc.stage(tx))
			if tc.checkReq {
				assert.True(t, soleRefRequirement(t, tx.reqs, "release").requireTag)
			}
			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, tc.wantErr)
			if tc.notCommit {
				require.NotErrorIs(t, err, ErrCommitFailed)
			}
			assert.Equal(t, int32(1), cat.attempts.Load())
		})
	}

	t.Run("local catalog first-attempt type rejection returns ErrCommitRejected", func(t *testing.T) {
		current := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) })
		for _, stage := range []func(*Transaction) error{
			func(tx *Transaction) error { return tx.ReplaceTag("release", 200) },
			func(tx *Transaction) error { return tx.RemoveTag("release") },
		} {
			cat := &localRejectCatalog{headTrackingCatalog: headTrackingCatalog{metadata: current}}
			tbl := New(Identifier{"db", "local-reject"}, base, "metadata.json", func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
			tx := tbl.NewTransaction()
			require.NoError(t, stage(tx))
			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, ErrCommitRejected)
			require.NotErrorIs(t, err, ErrCommitFailed)
			assert.ErrorContains(t, err, "expected tag")
			assert.Equal(t, int32(1), cat.attempts.Load())
		}
	})
}

func TestTagRetriesAndStagedSnapshotPinning(t *testing.T) {
	base := manageSnapshotRefsRetryFixture(t)

	t.Run("unstaged snapshot retries after main move", func(t *testing.T) {
		current := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.SetSnapshotRef(MainBranch, 200, BranchRef) })
		for _, tc := range []struct {
			name  string
			stage func(*Transaction) error
			check func(*testing.T, Metadata)
		}{
			{"create", func(tx *Transaction) error { return tx.CreateTag("v1", 300) }, func(t *testing.T, m Metadata) { requireTagRef(t, m, "v1", 300, nil) }},
			{"replace", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, func(t *testing.T, m Metadata) { requireTagRef(t, m, "release", 200, new(int64(5000))) }},
			{"remove", func(tx *Transaction) error { return tx.RemoveTag("release") }, func(t *testing.T, m Metadata) { _, ok := lookupRef(m, "release"); assert.False(t, ok) }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tbl, cat := newAssertRefTestTable(t, base, current)
				tx := tbl.NewTransaction()
				require.NoError(t, tc.stage(tx))
				committed, err := tx.Commit(t.Context())
				require.NoError(t, err)
				assert.Equal(t, int32(2), cat.attempts.Load())
				assert.Equal(t, int64(200), committed.CurrentSnapshot().SnapshotID)
				tc.check(t, committed.Metadata())
			})
		}
	})

	t.Run("full snapshot history preserved on retry", func(t *testing.T) {
		fullCurrent := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.SetSnapshotRef(MainBranch, 300, BranchRef) })
		refsOnlyCurrent := buildPeerMeta(t, fullCurrent, func(b *MetadataBuilder) error { return b.RemoveSnapshots([]int64{200}, false) })
		cat := &fullHistoryRetryCatalog{headTrackingCatalog: headTrackingCatalog{metadata: fullCurrent}, refsOnlyMeta: refsOnlyCurrent}
		tbl := New(Identifier{"db", "full-history"}, base, "metadata.json", func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
		tbl.snapshotHistoryFull = true

		tx := tbl.NewTransaction()
		require.NoError(t, tx.CreateTag("v-historical", 200))
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(2), cat.attempts.Load())
		assert.Equal(t, int32(1), cat.fullLoads.Load())
		assert.Zero(t, cat.refsLoads.Load())
		requireTagRef(t, committed.Metadata(), "v-historical", 200, nil)
	})

	t.Run("staged snapshot pins commit branch and forked main", func(t *testing.T) {
		current := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.SetSnapshotRef(MainBranch, 900, BranchRef) })
		stageSnap := func(t *testing.T, tx *Transaction, branch string, id, parentID int64) {
			t.Helper()
			parent := parentID
			snap := &Snapshot{
				SnapshotID: id, ParentSnapshotID: &parent,
				SequenceNumber: base.LastSequenceNumber() + (id - 1000),
				TimestampMs:    base.LastUpdatedMillis() + (id-1000)*1000,
				ManifestList:   fmt.Sprintf("staged-%d.avro", id),
				Summary:        &Summary{Operation: OpAppend},
			}
			add := NewAddSnapshotUpdate(snap)
			add.rebuildManifestList = func(_ context.Context, fresh Metadata, head *Snapshot, _ iceio.WriteFileIO, _ int) (*Snapshot, error) {
				rebuilt := *snap
				headID := head.SnapshotID
				rebuilt.ParentSnapshotID = &headID
				rebuilt.SequenceNumber = fresh.LastSequenceNumber() + 1

				return &rebuilt, nil
			}
			require.NoError(t, tx.apply([]Update{add, tx.meta.NewRetainingSnapshotRefUpdate(branch, snap.SnapshotID, BranchRef)},
				[]Requirement{AssertRefSnapshotID(branch, tx.baseRefSnapshotID(branch))}))
		}

		for _, tc := range []struct {
			name, branch string
			setup        func(*testing.T, *Transaction)
			stage        func(*Transaction) error
		}{
			{"create on main", MainBranch, func(t *testing.T, tx *Transaction) { stageSnap(t, tx, MainBranch, 1001, 100) }, func(tx *Transaction) error { return tx.CreateTag("v1", 1001) }},
			{"replace on main", MainBranch, func(t *testing.T, tx *Transaction) { stageSnap(t, tx, MainBranch, 1001, 100) }, func(tx *Transaction) error { return tx.ReplaceTag("release", 1001) }},
			{"second of multiple staged snapshots", MainBranch, func(t *testing.T, tx *Transaction) {
				stageSnap(t, tx, MainBranch, 1001, 100)
				stageSnap(t, tx, MainBranch, 1002, 1001)
			}, func(tx *Transaction) error { return tx.CreateTag("v2", 1002) }},
			{"newly created non-main branch pins main", "dev", func(t *testing.T, tx *Transaction) { stageSnap(t, tx, "dev", 1001, 100) }, func(tx *Transaction) error { return tx.CreateTag("v-dev", 1001) }},
			{"rename-away refork pins main", "qa", func(t *testing.T, tx *Transaction) {
				stageSnap(t, tx, "qa", 1001, 100)
				require.NoError(t, tx.RenameBranch("qa", "qa2"))
				stageSnap(t, tx, "qa", 1002, 100)
			}, func(tx *Transaction) error { return tx.CreateTag("v-refork", 1002) }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tbl, cat := newAssertRefTestTable(t, base, current)
				tx := tbl.NewTransaction()
				if tc.branch != MainBranch {
					var err error
					tx, err = tbl.NewTransactionOnBranch(tc.branch)
					require.NoError(t, err)
				}
				tc.setup(t, tx)
				require.NoError(t, tc.stage(tx))
				_, err := tx.Commit(t.Context())
				require.ErrorIs(t, err, ErrTransactionUnusable)
				require.ErrorIs(t, err, ErrCommitFailed)
				assert.Equal(t, int32(1), cat.attempts.Load())
				assert.Equal(t, int64(900), cat.metadata.CurrentSnapshot().SnapshotID)
			})
		}
	})
}
