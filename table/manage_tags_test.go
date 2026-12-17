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
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
				assert.NotContains(t, maps.Collect(cat.metadata.Refs()), tc.ref)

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
			assert.NotContains(t, maps.Collect(cat.metadata.Refs()), tc.branch)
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
				require.Contains(t, maps.Collect(cat.metadata.Refs()), "v1")
			})
		}
	})
}

func TestTagMultiOpTransactions(t *testing.T) {
	base := manageSnapshotRefsFixture(t)
	requireBranchRef := func(t *testing.T, m Metadata, name string, snap int64) {
		t.Helper()
		ref, ok := maps.Collect(m.Refs())[name]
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
		}, func(t *testing.T, m Metadata) { assert.NotContains(t, maps.Collect(m.Refs()), "v1") }},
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
			assert.NotContains(t, maps.Collect(m.Refs()), "release")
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
		name    string
		stage   func(*Transaction) error
		peer    func(*MetadataBuilder) error
		wantErr error
	}{
		{"create peer creation", func(tx *Transaction) error { return tx.CreateTag("v1", 200) }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("v1", 100, TagRef) }, ErrCommitFailed},
		{"replace peer move", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 100, TagRef) }, ErrCommitFailed},
		{"replace peer delete", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, func(b *MetadataBuilder) error { return b.RemoveSnapshotRef("release") }, ErrCommitFailed},
		{"remove peer move", func(tx *Transaction) error { return tx.RemoveTag("release") }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 100, TagRef) }, ErrCommitFailed},
		{"remove peer delete", func(tx *Transaction) error { return tx.RemoveTag("release") }, func(b *MetadataBuilder) error { return b.RemoveSnapshotRef("release") }, ErrCommitFailed},
		{"replace tag->branch swap", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable},
		{"remove tag->branch swap", func(tx *Transaction) error { return tx.RemoveTag("release") }, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable},
		{"AssertRef then ReplaceTag upgrade", func(tx *Transaction) error {
			return errors.Join(tx.AssertRefSnapshotID("release"), tx.ReplaceTag("release", 200))
		}, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable},
		{"AssertRef then no-op ReplaceTag upgrade", func(tx *Transaction) error {
			return errors.Join(tx.SetProperties(iceberg.Properties{"marker": "staged"}), tx.AssertRefSnapshotID("release"), tx.ReplaceTag("release", 300))
		}, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable},
		{"FastForward then RemoveTag upgrade", func(tx *Transaction) error {
			return errors.Join(tx.FastForwardBranch("qa", "release"), tx.RemoveTag("release"))
		}, func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 300, BranchRef) }, ErrTransactionUnusable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := buildPeerMeta(t, base, tc.peer)
			tbl, cat := newAssertRefTestTable(t, base, current)
			tx := tbl.NewTransaction()
			require.NoError(t, tc.stage(tx))
			if errors.Is(tc.wantErr, ErrTransactionUnusable) {
				assert.Equal(t, TagRef, soleRefRequirement(t, tx.reqs, "release").expectedType)
			}
			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, tc.wantErr)
			if errors.Is(tc.wantErr, ErrTransactionUnusable) {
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

	t.Run("local catalog ref conflicts return ErrCommitFailed", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			peer    func(*MetadataBuilder) error
			stage   func(*Transaction) error
			wantMsg string
		}{
			{
				"rename branch absent destination created as tag",
				func(b *MetadataBuilder) error { return b.SetSnapshotRef("review", 300, TagRef) },
				func(tx *Transaction) error { return tx.RenameBranch("qa", "review") },
				"was created concurrently",
			},
			{
				"replace tag swapped to branch at different snapshot",
				func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 100, BranchRef) },
				func(tx *Transaction) error { return tx.ReplaceTag("release", 200) },
				"has changed",
			},
			{
				"remove tag swapped to branch at different snapshot",
				func(b *MetadataBuilder) error { return b.SetSnapshotRef("release", 100, BranchRef) },
				func(tx *Transaction) error { return tx.RemoveTag("release") },
				"has changed",
			},
			{
				"rename branch swapped to tag at different snapshot",
				func(b *MetadataBuilder) error { return b.SetSnapshotRef("qa", 200, TagRef) },
				func(tx *Transaction) error { return tx.RenameBranch("qa", "review") },
				"has changed",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				current := buildPeerMeta(t, base, tc.peer)
				cat := &localRejectCatalog{headTrackingCatalog: headTrackingCatalog{metadata: current}}
				tbl := New(Identifier{"db", "local-conflict"}, base, "metadata.json", func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
				tx := tbl.NewTransaction()
				require.NoError(t, tc.stage(tx))
				_, err := tx.Commit(t.Context())
				require.ErrorIs(t, err, ErrCommitFailed)
				require.ErrorIs(t, err, ErrTransactionUnusable)
				require.NotErrorIs(t, err, ErrCommitRejected)
				assert.ErrorContains(t, err, tc.wantMsg)
				assert.NotContains(t, err.Error(), "tags cannot be transaction targets")
				assert.Equal(t, int32(1), cat.attempts.Load())
			})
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
			{"remove", func(tx *Transaction) error { return tx.RemoveTag("release") }, func(t *testing.T, m Metadata) { assert.NotContains(t, maps.Collect(m.Refs()), "release") }},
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
		cat := &fullHistoryReloadCatalog{
			refsOnlyReloadCatalog: &refsOnlyReloadCatalog{
				reqValidatingCatalog: &reqValidatingCatalog{metadata: fullCurrent},
				partial:              refsOnlySnapshotMetadata(t, fullCurrent, 100, 300, 900),
			},
		}
		tbl := New(Identifier{"db", "full-history"}, base, "metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat,
			WithSnapshotHistoryLimitedToRefs(false))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.CreateTag("v-historical", 200))
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(2), cat.attempts.Load())
		assert.Equal(t, 1, cat.fullLoads)
		assert.Zero(t, cat.loads)
		requireTagRef(t, committed.Metadata(), "v-historical", 200, nil)
	})

	t.Run("refs-only retry falls back to full history when target snapshot leaves refs", func(t *testing.T) {
		refsBase := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.RemoveSnapshotRef("qa") })
		fullCurrent := buildPeerMeta(t, refsBase, func(b *MetadataBuilder) error { return b.SetSnapshotRef(MainBranch, 300, BranchRef) })
		partialCurrent := refsOnlySnapshotMetadata(t, fullCurrent, 300, 900)
		cat := &fullHistoryReloadCatalog{
			refsOnlyReloadCatalog: &refsOnlyReloadCatalog{
				reqValidatingCatalog: &reqValidatingCatalog{metadata: fullCurrent},
				partial:              partialCurrent,
			},
		}
		tbl := New(Identifier{"db", "refs-fallback"}, refsOnlySnapshotMetadata(t, refsBase, 100, 300, 900), "metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat,
			WithSnapshotHistoryLimitedToRefs(true))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.CreateTag("v-main", 100))
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(2), cat.attempts.Load())
		assert.Equal(t, 1, cat.loads)
		assert.Equal(t, 1, cat.fullLoads)
		requireTagRef(t, committed.Metadata(), "v-main", 100, nil)
	})

	t.Run("refs-only retry skips full history when target snapshot remains in refs", func(t *testing.T) {
		fullCurrent := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.SetSnapshotRef(MainBranch, 300, BranchRef) })
		partialCurrent := refsOnlySnapshotMetadata(t, fullCurrent, 100, 300, 900)
		cat := &fullHistoryReloadCatalog{
			refsOnlyReloadCatalog: &refsOnlyReloadCatalog{
				reqValidatingCatalog: &reqValidatingCatalog{metadata: fullCurrent},
				partial:              partialCurrent,
			},
		}
		tbl := New(Identifier{"db", "refs-kept"}, refsOnlySnapshotMetadata(t, base, 100, 300, 900), "metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat,
			WithSnapshotHistoryLimitedToRefs(true))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.CreateTag("v-main", 100))
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(2), cat.attempts.Load())
		assert.Equal(t, 1, cat.loads)
		assert.Zero(t, cat.fullLoads)
		requireTagRef(t, committed.Metadata(), "v-main", 100, nil)
	})

	t.Run("refs-only retry without full history loader fails unusable when target leaves refs", func(t *testing.T) {
		refsBase := buildPeerMeta(t, base, func(b *MetadataBuilder) error { return b.RemoveSnapshotRef("qa") })
		fullCurrent := buildPeerMeta(t, refsBase, func(b *MetadataBuilder) error { return b.SetSnapshotRef(MainBranch, 300, BranchRef) })
		cat := &refsOnlyReloadCatalog{
			reqValidatingCatalog: &reqValidatingCatalog{metadata: fullCurrent},
			partial:              refsOnlySnapshotMetadata(t, fullCurrent, 300, 900),
		}
		tbl := New(Identifier{"db", "refs-no-loader"}, refsOnlySnapshotMetadata(t, refsBase, 100, 300, 900), "metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat,
			WithSnapshotHistoryLimitedToRefs(true))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.CreateTag("v-main", 100))
		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrTransactionUnusable)
		require.ErrorIs(t, err, ErrSnapshotNotFound)
		assert.Equal(t, int32(1), cat.attempts.Load())
		assert.Equal(t, 1, cat.loads)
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

func TestTagOlderStagedSnapshotPreservesLastUpdatedMS(t *testing.T) {
	base := manageSnapshotRefsFixture(t)
	tbl, _ := newAssertRefTestTable(t, base, base)
	tx := tbl.NewTransaction()

	snapATs := base.LastUpdatedMillis() + 1000
	snapBTs := snapATs + 2*time.Minute.Milliseconds()
	stageAt := func(id, parentID, seq, ts int64) {
		t.Helper()
		parent := parentID
		snap := &Snapshot{
			SnapshotID: id, ParentSnapshotID: &parent,
			SequenceNumber: seq, TimestampMs: ts,
			ManifestList: fmt.Sprintf("staged-%d.avro", id),
			Summary:      &Summary{Operation: OpAppend},
		}
		require.NoError(t, tx.apply(
			[]Update{NewAddSnapshotUpdate(snap), tx.meta.NewRetainingSnapshotRefUpdate(MainBranch, id, BranchRef)},
			[]Requirement{AssertRefSnapshotID(MainBranch, tx.baseRefSnapshotID(MainBranch))},
		))
	}

	stageAt(1001, 100, base.LastSequenceNumber()+1, snapATs)
	stageAt(1002, 1001, base.LastSequenceNumber()+2, snapBTs)

	require.NoError(t, tx.CreateTag("v1", 1001))
	require.NoError(t, tx.ReplaceTag("v1", 1001, WithTagMaxRefAgeMs(5000)))

	staged, err := tx.StagedTable()
	require.NoError(t, err)
	assert.GreaterOrEqual(t, staged.Metadata().LastUpdatedMillis(), snapBTs)

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.GreaterOrEqual(t, committed.Metadata().LastUpdatedMillis(), snapBTs)
	requireTagRef(t, committed.Metadata(), "v1", 1001, new(int64(5000)))
}

func TestTagWithExpireSnapshots(t *testing.T) {
	newExpiryFixture := func(t *testing.T, defaultMaxRefAge time.Duration) Metadata {
		t.Helper()
		nowMs := time.Now().UnixMilli()
		oldTs := nowMs - (2 * time.Hour).Milliseconds()
		freshTs := nowMs - time.Minute.Milliseconds()
		spec := iceberg.NewPartitionSpec()
		props := iceberg.Properties{
			MaxRefAgeMsKey: strconv.FormatInt(defaultMaxRefAge.Milliseconds(), 10),
		}
		maps.Copy(props, assertRefRetryProps)

		b, err := NewMetadataBuilder(2)
		require.NoError(t, err)
		require.NoError(t, b.SetLoc("s3://test/expire-tag"))
		require.NoError(t, b.AddSchema(simpleSchema()))
		require.NoError(t, b.SetCurrentSchemaID(-1))
		require.NoError(t, b.AddPartitionSpec(&spec, true))
		require.NoError(t, b.SetDefaultSpecID(-1))
		require.NoError(t, b.AddSortOrder(&UnsortedSortOrder))
		require.NoError(t, b.SetDefaultSortOrderID(-1))
		require.NoError(t, b.SetProperties(props))
		b.lastUpdatedMS = oldTs
		require.NoError(t, b.AddSnapshot(&Snapshot{
			SnapshotID: 100, SequenceNumber: 1, TimestampMs: oldTs,
			ManifestList: "s3://test/s100.avro", Summary: &Summary{Operation: OpAppend},
		}))
		require.NoError(t, b.SetSnapshotRef("dev", 100, BranchRef))
		require.NoError(t, b.AddSnapshot(&Snapshot{
			SnapshotID: 200, ParentSnapshotID: new(int64(100)), SequenceNumber: 2, TimestampMs: freshTs,
			ManifestList: "s3://test/s200.avro", Summary: &Summary{Operation: OpAppend},
		}))
		require.NoError(t, b.SetSnapshotRef(MainBranch, 200, BranchRef))
		require.NoError(t, b.SetSnapshotRef("release", 100, TagRef))
		require.NoError(t, b.AddSnapshot(&Snapshot{
			SnapshotID: 300, ParentSnapshotID: new(int64(200)), SequenceNumber: 3, TimestampMs: freshTs + 1000,
			ManifestList: "s3://test/s300.avro", Summary: &Summary{Operation: OpAppend},
		}))
		out, err := b.Build()
		require.NoError(t, err)

		return out
	}

	t.Run("expire branch then create tag succeeds in one transaction", func(t *testing.T) {
		base := newExpiryFixture(t, time.Hour)
		tbl, cat := newAssertRefTestTable(t, base, base)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.ExpireSnapshots(t.Context(), WithRetainLast(5), WithPostCommit(false)))
		require.NoError(t, tx.CreateTag("dev", 200))

		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(1), cat.attempts.Load())
		requireTagRef(t, committed.Metadata(), "dev", 200, nil)
	})

	t.Run("expire branch then create tag retries when peer advances main without extending retention", func(t *testing.T) {
		base := newExpiryFixture(t, time.Hour)
		current := buildPeerMeta(t, base, func(b *MetadataBuilder) error {
			return b.SetSnapshotRef(MainBranch, 300, BranchRef)
		})
		tbl, cat := newAssertRefTestTable(t, base, current)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.ExpireSnapshots(t.Context(), WithRetainLast(5), WithPostCommit(false)))
		require.NoError(t, tx.CreateTag("dev", 200))

		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(2), cat.attempts.Load())
		assert.Equal(t, int64(300), committed.CurrentSnapshot().SnapshotID)
		requireTagRef(t, committed.Metadata(), "dev", 200, nil)
	})

	t.Run("expire branch then create tag fails safely on retry when peer extends retention", func(t *testing.T) {
		base := newExpiryFixture(t, time.Hour)
		current := buildPeerMeta(t, base, func(b *MetadataBuilder) error {
			if err := b.SetProperties(iceberg.Properties{
				MaxRefAgeMsKey: strconv.FormatInt((24 * time.Hour).Milliseconds(), 10),
			}); err != nil {
				return err
			}

			return b.SetSnapshotRef(MainBranch, 300, BranchRef)
		})
		tbl, cat := newAssertRefTestTable(t, base, current)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.ExpireSnapshots(t.Context(), WithRetainLast(5), WithPostCommit(false)))
		require.NoError(t, tx.CreateTag("dev", 200))

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrTransactionUnusable)
		require.ErrorIs(t, err, ErrCommitFailed)
		assert.Equal(t, int32(1), cat.attempts.Load())
		devRef, ok := maps.Collect(cat.metadata.Refs())["dev"]
		require.True(t, ok)
		assert.Equal(t, BranchRef, devRef.Type)
		assert.Equal(t, int64(100), devRef.SnapshotID)
	})

	t.Run("expire ref then recreate rejects peer type swap at same snapshot", func(t *testing.T) {
		base := buildPeerMeta(t, newExpiryFixture(t, time.Hour), func(b *MetadataBuilder) error {
			return b.SetSnapshotRef("other", 200, BranchRef)
		})
		for _, tc := range []struct {
			name     string
			ref      string
			baseType RefType
			peerType RefType
			stage    func(*Transaction) error
		}{
			{"create tag", "dev", BranchRef, TagRef, func(tx *Transaction) error {
				return tx.CreateTag("dev", 200)
			}},
			{"replace branch", "release", TagRef, BranchRef, func(tx *Transaction) error {
				return errors.Join(tx.FastForwardBranch("release", MainBranch), tx.ReplaceBranch("release", 300))
			}},
			{"rename branch", "release", TagRef, BranchRef, func(tx *Transaction) error {
				return tx.RenameBranch("other", "release")
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				current := buildPeerMeta(t, base, func(b *MetadataBuilder) error {
					return b.SetSnapshotRef(tc.ref, 100, tc.peerType)
				})
				cat := &localRejectCatalog{headTrackingCatalog: headTrackingCatalog{metadata: current}}
				tbl := New(Identifier{"db", "expire-recreate"}, base, "metadata.json",
					func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
				tx := tbl.NewTransaction()
				require.NoError(t, tx.ExpireSnapshots(t.Context(), WithRetainLast(5), WithPostCommit(false)))
				require.NoError(t, tc.stage(tx))

				commit, err := tx.TableCommit()
				require.NoError(t, err)
				req := soleRefRequirement(t, commit.Requirements, tc.ref)
				assert.Equal(t, tc.baseType, req.expectedType)
				rawReq, err := json.Marshal(req)
				require.NoError(t, err)
				require.JSONEq(t, fmt.Sprintf(`{"type":"assert-ref-snapshot-id","ref":%q,"snapshot-id":100}`, tc.ref), string(rawReq))

				_, err = tx.Commit(t.Context())
				require.ErrorIs(t, err, ErrCommitRejected)
				require.NotErrorIs(t, err, ErrCommitFailed)
				assert.Equal(t, int32(1), cat.attempts.Load())
				ref, ok := maps.Collect(cat.metadata.Refs())[tc.ref]
				require.True(t, ok)
				assert.Equal(t, tc.peerType, ref.Type)
				assert.Equal(t, int64(100), ref.SnapshotID)
			})
		}
	})

	for _, tc := range []struct {
		name  string
		stage func(*Transaction) error
	}{
		{"replace tag", func(tx *Transaction) error { return tx.ReplaceTag("release", 200) }},
		{"no-op replace tag", func(tx *Transaction) error {
			return errors.Join(tx.ReplaceTag("release", 100), tx.SetProperties(iceberg.Properties{"marker": "staged"}))
		}},
	} {
		t.Run("expire keeping tag then "+tc.name+" fails safely on retry when peer shortens retention", func(t *testing.T) {
			base := newExpiryFixture(t, 24*time.Hour)
			current := buildPeerMeta(t, base, func(b *MetadataBuilder) error {
				if err := b.SetProperties(iceberg.Properties{
					MaxRefAgeMsKey: strconv.FormatInt(time.Hour.Milliseconds(), 10),
				}); err != nil {
					return err
				}

				return b.SetSnapshotRef(MainBranch, 300, BranchRef)
			})
			tbl, cat := newAssertRefTestTable(t, base, current)
			tx := tbl.NewTransaction()
			require.NoError(t, tx.ExpireSnapshots(t.Context(), WithRetainLast(5), WithPostCommit(false)))
			require.NoError(t, tc.stage(tx))

			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, ErrTransactionUnusable)
			require.ErrorIs(t, err, ErrCommitFailed)
			assert.Equal(t, int32(1), cat.attempts.Load())
			requireTagRef(t, cat.metadata, "release", 100, nil)
			assert.NotContains(t, cat.metadata.Properties(), "marker")
		})
	}
}
