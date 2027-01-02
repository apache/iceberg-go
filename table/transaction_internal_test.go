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
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPrepareBatchFilterRejectsTransformedTerms(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "category", Type: iceberg.PrimitiveTypes.String},
	)
	term := iceberg.NewUnboundTransform(
		iceberg.TruncateTransform{Width: 3},
		iceberg.Reference("category"),
	)

	_, err := prepareBatchFilter(iceberg.EqualTo(term, "boo"), schema, true)
	require.Error(t, err)
	assert.ErrorIs(t, err, iceberg.ErrNotImplemented)
	assert.Contains(t, err.Error(), "transformed terms")
}

func TestTransactionApplyKeepsDistinctRequirementsOfSameType(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)

	mainSnapshotID := int64(10)
	featureSnapshotID := int64(20)

	err := txn.apply(nil, []Requirement{
		AssertRefSnapshotID(MainBranch, &mainSnapshotID),
		AssertRefSnapshotID("feature", &featureSnapshotID),
	})
	require.NoError(t, err)

	require.Len(t, txn.reqs, 2)
	requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, &mainSnapshotID)
	requireContainsRefSnapshotRequirement(t, txn.reqs, "feature", &featureSnapshotID)
}

func TestCurrentSnapshotForRefResolvesBranchHead(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)

	main := txn.meta.currentSnapshotForRef(MainBranch)
	require.NotNil(t, main)
	require.Equal(t, int64(10), main.SnapshotID)

	empty := txn.meta.currentSnapshotForRef("")
	require.NotNil(t, empty)
	require.Equal(t, int64(10), empty.SnapshotID, "empty ref must resolve like main")

	feature := txn.meta.currentSnapshotForRef("feature")
	require.NotNil(t, feature)
	require.Equal(t, int64(20), feature.SnapshotID, "feature branch must resolve to its own head (20), not main (10)")

	missing := txn.meta.currentSnapshotForRef("does-not-exist")
	require.NotNil(t, missing)
	require.Equal(t, int64(10), missing.SnapshotID, "a not-yet-created branch falls back to main's head")
}

func TestCreateSnapshotProducerParentsOnBranchHead(t *testing.T) {
	t.Run("feature branch parents on feature head", func(t *testing.T) {
		txn := newTransactionWithSnapshotRefs(t)
		txn.branch = "feature"
		sp := createSnapshotProducer(OpAppend, txn, nil, nil, nil)
		require.Equal(t, int64(20), sp.parentSnapshotID,
			"append on feature must layer on the feature head (20), not main head (10)")
	})

	t.Run("main branch still parents on main head", func(t *testing.T) {
		txn := newTransactionWithSnapshotRefs(t)
		txn.branch = ""
		sp := createSnapshotProducer(OpAppend, txn, nil, nil, nil)
		require.Equal(t, int64(10), sp.parentSnapshotID)
	})
}

func TestBranchWriteCommitsThroughCatalogPath(t *testing.T) {
	ctx := context.Background()
	spec := iceberg.NewPartitionSpec()
	ident := Identifier{"db", "tbl"}

	producers := []struct {
		name    string
		op      Operation
		newProd func(Operation, *Transaction, iceio.WriteFileIO, *uuid.UUID, iceberg.Properties) *snapshotProducer
	}{
		{"fast append", OpAppend, newFastAppendFilesProducer},
		{"merge append", OpAppend, newMergeAppendFilesProducer},
		{"overwrite", OpOverwrite, newOverwriteFilesProducer},
	}

	for _, tc := range producers {
		t.Run(tc.name, func(t *testing.T) {
			txn, memIO := createTestTransactionWithMemIO(t, spec)

			// 1. Create the "feature" branch on a fresh table. The branch does
			// not exist yet, so the snapshot has no parent and the requirement
			// asserts the branch is absent (nil).
			txn.branch = "feature"
			sp1 := newFastAppendFilesProducer(OpAppend, txn, memIO, nil, nil)
			sp1.appendDataFile(newTestDataFile(t, spec, "file://feature-1.parquet", nil))
			up1, rq1, err := sp1.commit(ctx)
			require.NoError(t, err)
			addSnap1, ok := up1[0].(*addSnapshotUpdate)
			require.True(t, ok)
			require.Nil(t, addSnap1.Snapshot.ParentSnapshotID, "first feature snapshot has no parent")
			requireContainsRefSnapshotRequirement(t, rq1, "feature", nil)
			featureHead := addSnap1.Snapshot.SnapshotID
			require.NoError(t, txn.apply(up1, rq1))
			meta1, err := txn.meta.Build()
			require.NoError(t, err)

			// 2. Advance main independently so feature and main diverge.
			tblMain := New(ident, meta1, "metadata.json", func(context.Context) (iceio.IO, error) { return memIO, nil }, nil)
			txnMain := tblMain.NewTransaction()
			spMain := newFastAppendFilesProducer(OpAppend, txnMain, memIO, nil, nil)
			spMain.appendDataFile(newTestDataFile(t, spec, "file://main-1.parquet", nil))
			upM, rqM, err := spMain.commit(ctx)
			require.NoError(t, err)
			addSnapM, ok := upM[0].(*addSnapshotUpdate)
			require.True(t, ok)
			mainHead := addSnapM.Snapshot.SnapshotID
			require.NoError(t, txnMain.apply(upM, rqM))
			divergedMeta, err := txnMain.meta.Build()
			require.NoError(t, err)
			require.NotEqual(t, featureHead, mainHead)

			// 3. Write to feature again with the producer under test and commit
			// through the public path. Staging mirrors what the high-level op
			// (Append/Overwrite/Delete) does internally; Commit runs doCommit ->
			// CommitTable where the branch requirement is validated.
			cat := &headTrackingCatalog{metadata: divergedMeta}
			tbl := New(ident, divergedMeta, "metadata.json", func(context.Context) (iceio.IO, error) { return memIO, nil }, cat)
			txnFeat, err := tbl.NewTransactionOnBranch("feature")
			require.NoError(t, err)

			spFeat := tc.newProd(tc.op, txnFeat, memIO, nil, nil)
			spFeat.appendDataFile(newTestDataFile(t, spec, "file://feature-2.parquet", nil))
			upF, rqF, err := spFeat.commit(ctx)
			require.NoError(t, err)
			require.NoError(t, txnFeat.apply(upF, rqF))

			committed, err := txnFeat.Commit(ctx)
			require.NoError(t, err, "%s: catalog must accept the branch commit; a main-head AssertRefSnapshotID would be rejected", tc.name)
			require.Equal(t, int32(1), cat.attempts.Load(), "no retry expected: the branch assertion matches on the first attempt")

			newFeatureHead := committed.Metadata().SnapshotByName("feature")
			require.NotNil(t, newFeatureHead)
			require.NotNil(t, newFeatureHead.ParentSnapshotID)
			require.Equal(t, featureHead, *newFeatureHead.ParentSnapshotID,
				"%s on feature must be parented on the feature head, not main", tc.name)
			require.NotEqual(t, mainHead, *newFeatureHead.ParentSnapshotID)

			// The feature commit must leave main untouched.
			mainRef := committed.Metadata().SnapshotByName(MainBranch)
			require.NotNil(t, mainRef)
			require.Equal(t, mainHead, mainRef.SnapshotID, "committing to feature must not move main")
		})
	}
}

func liveDataFilePathsForSnapshot(t *testing.T, snap *Snapshot, fs iceio.IO) []string {
	t.Helper()
	require.NotNil(t, snap)
	var paths []string
	for e, err := range snap.entries(t.Context(), fs, iceberg.ManifestContentData, true) {
		require.NoError(t, err)
		if e.DataFile().ContentType() == iceberg.EntryContentData {
			paths = append(paths, e.DataFile().FilePath())
		}
	}

	return paths
}

func TestBranchCreateForksFromMainHead(t *testing.T) {
	ctx := context.Background()
	spec := iceberg.NewPartitionSpec()
	ident := Identifier{"db", "tbl"}
	txn, memIO := createTestTransactionWithMemIO(t, spec)

	// main -> [main.parquet]
	spMain := newFastAppendFilesProducer(OpAppend, txn, memIO, nil, nil)
	spMain.appendDataFile(newTestDataFile(t, spec, "file://main.parquet", nil))
	upM, rqM, err := spMain.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txn.apply(upM, rqM))
	mainMeta, err := txn.meta.Build()
	require.NoError(t, err)
	mainHead := mainMeta.CurrentSnapshot().SnapshotID

	// First write to the new "feature" branch.
	cat := &headTrackingCatalog{metadata: mainMeta}
	tbl := New(ident, mainMeta, "metadata.json", func(context.Context) (iceio.IO, error) { return memIO, nil }, cat)
	txnFeat, err := tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)
	spFeat := newFastAppendFilesProducer(OpAppend, txnFeat, memIO, nil, nil)
	spFeat.appendDataFile(newTestDataFile(t, spec, "file://feature.parquet", nil))
	upF, rqF, err := spFeat.commit(ctx)
	require.NoError(t, err)

	// The new-branch requirement must assert absence (nil), while the parent must
	// be main's head — the two halves of the split that the fallback drives.
	requireContainsRefSnapshotRequirement(t, rqF, "feature", nil)
	addSnapF, ok := upF[0].(*addSnapshotUpdate)
	require.True(t, ok)
	require.NotNil(t, addSnapF.Snapshot.ParentSnapshotID)
	require.Equal(t, mainHead, *addSnapF.Snapshot.ParentSnapshotID,
		"first write to a new branch must fork from main's head")

	require.NoError(t, txnFeat.apply(upF, rqF))
	committed, err := txnFeat.Commit(ctx)
	require.NoError(t, err)

	require.ElementsMatch(t,
		[]string{"file://main.parquet", "file://feature.parquet"},
		liveDataFilePathsForSnapshot(t, committed.Metadata().SnapshotByName("feature"), memIO),
		"a new branch must inherit main's data files, plus its own")
}

func TestBranchCreateForksFromMainHeadAcrossRetry(t *testing.T) {
	ctx := context.Background()
	spec := iceberg.NewPartitionSpec()
	ident := Identifier{"db", "tbl"}
	txn, memIO := createTestTransactionWithMemIO(t, spec)

	spMain := newFastAppendFilesProducer(OpAppend, txn, memIO, nil, nil)
	spMain.appendDataFile(newTestDataFile(t, spec, "file://main.parquet", nil))
	upM, rqM, err := spMain.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txn.apply(upM, rqM))
	require.NoError(t, txn.SetProperties(iceberg.Properties{
		CommitNumRetriesKey:     "2",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	}))
	mainMeta, err := txn.meta.Build()
	require.NoError(t, err)
	mainHead := mainMeta.CurrentSnapshot().SnapshotID

	cat := &flakyCatalog{metadata: mainMeta, failUntilAttempt: 1, failWith: fmt.Errorf("REST: %w", ErrCommitFailed)}
	tbl := New(ident, mainMeta, "metadata.json", func(context.Context) (iceio.IO, error) { return memIO, nil }, cat)

	txnFeat, err := tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)
	spFeat := newFastAppendFilesProducer(OpAppend, txnFeat, memIO, nil, nil)
	spFeat.appendDataFile(newTestDataFile(t, spec, "file://feature.parquet", nil))
	upF, rqF, err := spFeat.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txnFeat.apply(upF, rqF))

	committed, err := txnFeat.Commit(ctx)
	require.NoError(t, err)
	require.Equal(t, int32(2), cat.attempts.Load(), "commit must fail once then succeed on retry (exercising the rebuild path)")

	feat := committed.Metadata().SnapshotByName("feature")
	require.NotNil(t, feat)
	require.NotNil(t, feat.ParentSnapshotID)
	require.Equal(t, mainHead, *feat.ParentSnapshotID, "retry must keep main's head as the new branch's parent")
	require.ElementsMatch(t,
		[]string{"file://main.parquet", "file://feature.parquet"},
		liveDataFilePathsForSnapshot(t, feat, memIO),
		"a new branch must inherit main's data even when the commit retries and rebuilds")
}

// If a peer advances the target branch, replay must use that branch's fresh
// head rather than main.
func TestBranchRetryParentsOnPeerAdvancedBranchHead(t *testing.T) {
	ctx := context.Background()
	spec := iceberg.NewPartitionSpec()
	ident := Identifier{"db", "tbl"}
	wfs, meta := newMemIOWithRetryMeta(t, spec)

	// Seed main -> S0.
	seedTbl := New(ident, meta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return wfs, nil }, nil)
	seedTxn := seedTbl.NewTransaction()
	seedSp := newFastAppendFilesProducer(OpAppend, seedTxn, wfs, nil, nil)
	seedSp.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/seed.parquet", nil))
	upS, rqS, err := seedSp.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, seedTxn.apply(upS, rqS))
	baseMeta, err := seedTxn.meta.Build()
	require.NoError(t, err)
	s0 := baseMeta.CurrentSnapshot().SnapshotID

	// Create a "feature" branch pointing at S0 (same head as main for now).
	fb, err := MetadataBuilderFromBase(baseMeta, "")
	require.NoError(t, err)
	require.NoError(t, fb.SetSnapshotRef("feature", s0, BranchRef))
	baseMeta, err = fb.Build()
	require.NoError(t, err)

	// A concurrent peer advances the FEATURE branch (not main) between attempts.
	cat := &progressingRebuildCatalog{
		metadata:  baseMeta,
		wfs:       wfs,
		location:  "mem://default/table-location",
		branch:    "feature",
		failTimes: 1, // 1 conflict (peer graft) + 1 success
	}
	tbl := New(ident, baseMeta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return wfs, nil }, cat)

	txnFeat, err := tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)
	spFeat := newFastAppendFilesProducer(OpAppend, txnFeat, wfs, nil, nil)
	spFeat.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/feature.parquet", nil))
	upF, rqF, err := spFeat.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txnFeat.apply(upF, rqF))

	_, err = txnFeat.Commit(ctx)
	require.NoError(t, err)
	require.Equal(t, int32(2), cat.commitTableCalls.Load(),
		"commit must fail once (peer advances feature) then succeed on retry")

	// graftPeer assigns the peer feature head id 9000 + peerCount(1) = 9001.
	const peerFeatureHead = int64(9_001)
	committed := cat.committedSnapshot
	require.NotNil(t, committed)
	require.NotNil(t, committed.ParentSnapshotID)
	require.Equal(t, peerFeatureHead, *committed.ParentSnapshotID,
		"retry must reparent onto the peer-advanced feature head, not main")
	require.NotEqual(t, s0, *committed.ParentSnapshotID,
		"a fallback to main's head would (wrongly) parent on S0")
}

// TestBranchCommitRejectsNameThatBecomesATagOnRetry covers the absent-branch to
// tag race. "feature" does not exist when the transaction is constructed, so
// the ref-type guard in NewTransactionOnBranch has nothing to reject
// and the commit carries an "assert this ref is absent" requirement
// (baseRefSnapshotID returns nil for a branch absent from the base). If a peer
// creates that name as a TAG before the retry, the replay must fail: without
// the check, commitManifests emits a BranchRef update that would advance the
// tag onto a new snapshot and strip its immutability.
func TestBranchCommitRejectsNameThatBecomesATagOnRetry(t *testing.T) {
	ctx := context.Background()
	spec := iceberg.NewPartitionSpec()
	ident := Identifier{"db", "tbl"}
	txn, memIO := createTestTransactionWithMemIO(t, spec)

	spMain := newFastAppendFilesProducer(OpAppend, txn, memIO, nil, nil)
	spMain.appendDataFile(newTestDataFile(t, spec, "file://main.parquet", nil))
	upM, rqM, err := spMain.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txn.apply(upM, rqM))
	require.NoError(t, txn.SetProperties(iceberg.Properties{
		CommitNumRetriesKey:     "2",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	}))
	mainMeta, err := txn.meta.Build()
	require.NoError(t, err)
	mainHead := mainMeta.CurrentSnapshot().SnapshotID

	// The peer's view: same table, "feature" created as a TAG.
	tagBuilder, err := MetadataBuilderFromBase(mainMeta, "")
	require.NoError(t, err)
	require.NoError(t, tagBuilder.SetSnapshotRef("feature", mainHead, TagRef))
	tagMeta, err := tagBuilder.Build()
	require.NoError(t, err)

	// The table's base is mainMeta (feature absent), while the catalog serves
	// the post-race tagMeta on refresh: attempt 0 fails with a retryable
	// conflict, and the retry reloads the tag before the replay runs.
	cat := &flakyCatalog{metadata: tagMeta, failUntilAttempt: 1, failWith: fmt.Errorf("REST: %w", ErrCommitFailed)}
	tbl := New(ident, mainMeta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return memIO, nil }, cat)

	txnFeat, err := tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err, "the name is still absent here, so construction cannot reject it")
	spFeat := newFastAppendFilesProducer(OpAppend, txnFeat, memIO, nil, nil)
	spFeat.appendDataFile(newTestDataFile(t, spec, "file://feature.parquet", nil))
	upF, rqF, err := spFeat.commit(ctx)
	require.NoError(t, err)
	requireContainsRefSnapshotRequirement(t, rqF, "feature", nil)
	require.NoError(t, txnFeat.apply(upF, rqF))

	_, err = txnFeat.Commit(ctx)
	require.ErrorContains(t, err, "tags cannot be transaction targets")
	require.Equal(t, int32(1), cat.attempts.Load(),
		"the replay must be rejected before a second CommitTable call")

	var featureRef SnapshotRef
	for name, ref := range tagMeta.Refs() {
		if name == "feature" {
			featureRef = ref
		}
	}
	require.Equal(t, TagRef, featureRef.Type, "the tag must not be converted into a branch")
	require.Equal(t, mainHead, featureRef.SnapshotID, "the tag must not advance")
}

// TestOverwriteOnBranchOnlyTableKeepsOverwriteSemantics pins the branch-aware
// lookup in mergeOverwrite. A table whose only writes went to a branch has a
// branch head but no main head, so the old currentSnapshot() lookup returned
// nil and silently downgraded an overwrite to an append: the branch's existing
// files were never marked deleted.
func TestOverwriteOnBranchOnlyTableKeepsOverwriteSemantics(t *testing.T) {
	ctx := context.Background()
	spec := iceberg.NewPartitionSpec()
	ident := Identifier{"db", "tbl"}
	txn, memIO := createTestTransactionWithMemIO(t, spec)

	// The first write on a fresh table goes to "feature": the branch gets a
	// head while main has none — the state that separates the two lookups.
	txn.branch = "feature"
	sp := newFastAppendFilesProducer(OpAppend, txn, memIO, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "file://feature-1.parquet", nil))
	up, rq, err := sp.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txn.apply(up, rq))
	branchOnlyMeta, err := txn.meta.Build()
	require.NoError(t, err)
	require.Nil(t, branchOnlyMeta.CurrentSnapshot(), "fixture must leave main empty")
	require.NotNil(t, branchOnlyMeta.SnapshotByName("feature"))

	t.Run("branch with a head overwrites", func(t *testing.T) {
		tbl := New(ident, branchOnlyMeta, "metadata.json",
			func(context.Context) (iceio.IO, error) { return memIO, nil }, nil)
		txnFeat, err := tbl.NewTransactionOnBranch("feature")
		require.NoError(t, err)

		prod := txnFeat.updateSnapshot(memIO, nil, OpOverwrite).mergeOverwrite(nil, nil)
		prod.appendDataFile(newTestDataFile(t, spec, "file://feature-2.parquet", nil))
		ups, _, err := prod.commit(ctx)
		require.NoError(t, err)
		add, ok := ups[0].(*addSnapshotUpdate)
		require.True(t, ok)
		require.NotNil(t, add.Snapshot.Summary)
		require.Equal(t, OpOverwrite, add.Snapshot.Summary.Operation,
			"the branch has files to overwrite, so the operation must stay an overwrite")
	})

	t.Run("branch with no head still degrades to append", func(t *testing.T) {
		emptyTxn, emptyIO := createTestTransactionWithMemIO(t, spec)
		emptyTxn.branch = "feature"

		prod := emptyTxn.updateSnapshot(emptyIO, nil, OpOverwrite).mergeOverwrite(nil, nil)
		prod.appendDataFile(newTestDataFile(t, spec, "file://feature-1.parquet", nil))
		ups, _, err := prod.commit(ctx)
		require.NoError(t, err)
		add, ok := ups[0].(*addSnapshotUpdate)
		require.True(t, ok)
		require.NotNil(t, add.Snapshot.Summary)
		require.Equal(t, OpAppend, add.Snapshot.Summary.Operation,
			"an overwrite with nothing to overwrite must still be recorded as an append")
	})
}

func TestPlanningSnapshotMatchesProducerParent(t *testing.T) {
	for _, branch := range []string{"", MainBranch, "feature", "does-not-exist"} {
		t.Run("branch="+branch, func(t *testing.T) {
			txn := newTransactionWithSnapshotRefs(t)
			txn.branch = branch

			planned := txn.planningSnapshot(txn.meta)
			require.NotNil(t, planned)
			require.Equal(t, planned.SnapshotID,
				createSnapshotProducer(OpAppend, txn, nil, nil, nil).parentSnapshotID,
				"planning must inspect the snapshot the write is parented on")
		})
	}
}

// TestBranchMultipleStagedSnapshotsChainOnRetry is the branch counterpart of
// OCCScenarioTestSuite.TestMultipleStagedSnapshotsChainOnRetry: it combines the
// two fixes. Two snapshots are staged on a not-yet-created branch (both fork
// from main's head) and a forced retry replays them. The replay must keep them
// chained A1 <- A2; rebuilding both against the same fresh head makes them
// siblings, and the branch ref then advances only to A2, dropping A1's file.
func TestBranchMultipleStagedSnapshotsChainOnRetry(t *testing.T) {
	ctx := context.Background()
	spec := iceberg.NewPartitionSpec()
	ident := Identifier{"db", "tbl"}
	txn, memIO := createTestTransactionWithMemIO(t, spec)

	spMain := newFastAppendFilesProducer(OpAppend, txn, memIO, nil, nil)
	spMain.appendDataFile(newTestDataFile(t, spec, "file://main.parquet", nil))
	upM, rqM, err := spMain.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txn.apply(upM, rqM))
	require.NoError(t, txn.SetProperties(iceberg.Properties{
		CommitNumRetriesKey:     "2",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	}))
	mainMeta, err := txn.meta.Build()
	require.NoError(t, err)
	mainHead := mainMeta.CurrentSnapshot().SnapshotID

	cat := &flakyCatalog{metadata: mainMeta, failUntilAttempt: 1, failWith: fmt.Errorf("REST: %w", ErrCommitFailed)}
	tbl := New(ident, mainMeta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return memIO, nil }, cat)

	txnFeat, err := tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)

	// A1 forks from main's head; A2 is staged on top of A1.
	sp1 := newFastAppendFilesProducer(OpAppend, txnFeat, memIO, nil, nil)
	sp1.appendDataFile(newTestDataFile(t, spec, "file://feature-1.parquet", nil))
	up1, rq1, err := sp1.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txnFeat.apply(up1, rq1))

	sp2 := newFastAppendFilesProducer(OpAppend, txnFeat, memIO, nil, nil)
	sp2.appendDataFile(newTestDataFile(t, spec, "file://feature-2.parquet", nil))
	up2, rq2, err := sp2.commit(ctx)
	require.NoError(t, err)
	require.NoError(t, txnFeat.apply(up2, rq2))

	committed, err := txnFeat.Commit(ctx)
	require.NoError(t, err,
		"both staged snapshots must survive the retry; siblings share a sequence number and AddSnapshot rejects the second")
	require.Equal(t, int32(2), cat.attempts.Load(), "commit must fail once then succeed on retry")

	head := committed.Metadata().SnapshotByName("feature")
	require.NotNil(t, head)
	require.NotNil(t, head.ParentSnapshotID, "the branch head (A2) must have a parent")
	a1 := committed.Metadata().SnapshotByID(*head.ParentSnapshotID)
	require.NotNil(t, a1, "A2's parent (A1) must stay reachable, not be orphaned by a sibling rebuild")
	require.NotNil(t, a1.ParentSnapshotID)
	require.Equal(t, mainHead, *a1.ParentSnapshotID, "A1 must fork from main's head")
	require.Greater(t, head.SequenceNumber, a1.SequenceNumber,
		"the chained snapshot must have a strictly greater sequence number")

	require.ElementsMatch(t,
		[]string{"file://main.parquet", "file://feature-1.parquet", "file://feature-2.parquet"},
		liveDataFilePathsForSnapshot(t, head, memIO),
		"the branch head must inherit main's file plus both staged files")
}

func TestExpireSnapshotsWithOlderThanDoesNotExpireSnapshotRefs(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)
	now := time.Now().UnixMilli()
	oldTimestamp := time.Now().Add(-8 * 24 * time.Hour).UnixMilli()

	txn.meta.snapshotList[0].TimestampMs = oldTimestamp
	txn.meta.snapshotList[1].TimestampMs = now
	require.NoError(t, txn.meta.SetSnapshotRef(MainBranch, 20, BranchRef))
	require.NoError(t, txn.meta.SetSnapshotRef("old-branch", 10, BranchRef))
	require.NoError(t, txn.meta.SetSnapshotRef("old-tag", 10, TagRef))
	txn.meta.lastUpdatedMS = now

	require.NoError(t, txn.ExpireSnapshots(t.Context(), WithOlderThan(7*24*time.Hour)))

	_, branchExists := txn.meta.refs["old-branch"]
	_, tagExists := txn.meta.refs["old-tag"]
	require.True(t, branchExists, "WithOlderThan must not expire a branch without max-ref-age-ms")
	require.True(t, tagExists, "WithOlderThan must not expire a tag without max-ref-age-ms")
}

func TestExpireSnapshotsRejectsRefsOnlySnapshotHistory(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)
	txn.tbl.snapshotHistoryRefsOnly = true

	err := txn.ExpireSnapshots(t.Context(),
		WithOlderThan(0),
		WithRetainLast(1),
		WithPostCommit(false),
	)
	require.ErrorIs(t, err, ErrInvalidOperation)
	require.ErrorIs(t, err, errSnapshotHistoryIncompleteForExpiration)
	require.ErrorContains(t, err, "snapshot-loading-mode=refs")
	require.ErrorContains(t, err, "snapshot-loading-mode=all")
}

func requireSingleSnapshotRemoval(t *testing.T, txn *Transaction) *removeSnapshotsUpdate {
	t.Helper()

	var removal *removeSnapshotsUpdate
	for _, update := range txn.meta.updates {
		if candidate, ok := update.(*removeSnapshotsUpdate); ok {
			require.Nil(t, removal, "expected a single remove-snapshots update")
			removal = candidate
		}
	}
	require.NotNil(t, removal, "expected a remove-snapshots update")

	return removal
}

func TestExpireSnapshotsMaterializesDeferredHistory(t *testing.T) {
	const historicalID = int64(3051729675574597004)

	meta, err := ParseMetadataBytesDeferredSnapshots(metadataWithUnreferencedSnapshot(t))
	require.NoError(t, err)
	state := commonMetadataOf(meta).deferredSnapshots
	require.NotNil(t, state)
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	txn := &Transaction{
		tbl:  &Table{metadata: meta},
		meta: builder,
		reqs: []Requirement{},
	}

	require.NoError(t, txn.ExpireSnapshots(t.Context(),
		WithOlderThan(0),
		WithRetainLast(1),
		WithPostCommit(false),
	))
	assert.True(t, state.isMaterialized(), "expiration must inspect complete deferred history")

	removal := requireSingleSnapshotRemoval(t, txn)
	assert.Contains(t, removal.SnapshotIDs, historicalID)
	assert.Nil(t, removal.expired, "disabled cleanup should only stage snapshot IDs")
}

func TestPlanExpirationUsesStagedSnapshotPositions(t *testing.T) {
	meta, err := ParseMetadataBytesDeferredSnapshots(metadataWithUnreferencedSnapshot(t))
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	current := meta.CurrentSnapshot()
	require.NotNil(t, current)
	require.NotNil(t, current.ParentSnapshotID)

	// Replacing the oldest snapshot with a new head leaves the history
	// length unchanged but moves the current snapshot to a different slot.
	require.NoError(t, builder.RemoveSnapshots([]int64{*current.ParentSnapshotID}, false))
	next := Snapshot{
		SnapshotID:       123,
		ParentSnapshotID: &current.SnapshotID,
		SequenceNumber:   meta.LastSequenceNumber() + 1,
		TimestampMs:      meta.LastUpdatedMillis() + 1,
		ManifestList:     "next.avro",
	}
	require.NoError(t, builder.AddSnapshot(&next))
	require.NoError(t, builder.SetSnapshotRef(MainBranch, next.SnapshotID, BranchRef))

	// A stale index can still yield a correct plan via the lookup fallback.
	snapshots, index, err := builder.snapshotsForFullScan()
	require.NoError(t, err)
	require.False(t, snapshotIndexNeedsRebuild(index, snapshots))
	require.Contains(t, index.positions, next.SnapshotID)
	for i, snap := range snapshots {
		require.Contains(t, index.positions, snap.SnapshotID)
		require.Equal(t, i, index.positions[snap.SnapshotID])
	}

	cfg := expireSnapshotsCfg{maxSnapshotAgeMs: new(int64(0)), postCommit: true}
	updates, _, err := planExpiration(builder, cfg, next.TimestampMs)
	require.NoError(t, err)
	require.Len(t, updates, 1)
	removal := updates[0].(*removeSnapshotsUpdate)
	require.Equal(t, []int64{current.SnapshotID}, removal.SnapshotIDs)
	require.Contains(t, removal.expired, current.SnapshotID)
	require.Equal(t, current.ManifestList, removal.expired[current.SnapshotID].ManifestList)
}

func TestExpireSnapshotsCleansUpSnapshotStagedInSameTransaction(t *testing.T) {
	ctx := context.Background()
	spec := iceberg.NewPartitionSpec()
	wfs, meta := newMemIOWithRetryMeta(t, spec)
	cat := &sequentialCatalog{metadata: meta}
	txn := newOCCTable(t, meta, wfs, cat).NewTransaction()

	// Snapshots are dated before the table's last update, so WithOlderThan(0)
	// selects s1 however quickly the test runs.
	stageAppend := func(path string, timestampMs int64) *Snapshot {
		sp := newFastAppendFilesProducer(OpAppend, txn, wfs, nil, nil)
		sp.appendDataFile(newTestDataFile(t, spec, path, nil))
		updates, reqs, err := sp.commit(ctx)
		require.NoError(t, err)
		snap := updates[0].(*addSnapshotUpdate).Snapshot
		snap.TimestampMs = timestampMs
		require.NoError(t, txn.apply(updates, reqs))

		return snap
	}
	s1 := stageAppend("mem://default/table-location/data/s1.parquet", meta.LastUpdatedMillis()-30_000)
	s2 := stageAppend("mem://default/table-location/data/s2.parquet", meta.LastUpdatedMillis()-20_000)

	require.NoError(t, txn.ExpireSnapshots(ctx, WithOlderThan(0), WithRetainLast(1)))
	removal := requireSingleSnapshotRemoval(t, txn)
	assert.NotNil(t, removal.expired[s1.SnapshotID], "default cleanup should capture the staged snapshot")

	before := slices.Collect(maps.Keys(wfs.files))
	committed, err := txn.Commit(ctx)
	require.NoError(t, err)

	assert.Nil(t, committed.Metadata().SnapshotByID(s1.SnapshotID))
	require.NotNil(t, committed.Metadata().SnapshotByID(s2.SnapshotID))

	var removed []string
	for _, path := range before {
		if _, ok := wfs.files[path]; !ok {
			removed = append(removed, path)
		}
	}
	// s2 still references s1's manifest.
	assert.Equal(t, []string{s1.ManifestList}, removed)
}

func TestExpireSnapshotsTwiceInTransactionDeletesSharedFilesOnce(t *testing.T) {
	const (
		list1     = "s3://bucket/meta/snap-1.avro"
		list2     = "s3://bucket/meta/snap-2.avro"
		list3     = "s3://bucket/meta/snap-3.avro"
		manifest1 = "s3://bucket/meta/manifest-1.avro"
		manifest2 = "s3://bucket/meta/manifest-2.avro"
		manifest3 = "s3://bucket/meta/manifest-3.avro"
		data1     = "s3://bucket/data/file-1.parquet"
		data2     = "s3://bucket/data/file-2.parquet"
		data3     = "s3://bucket/data/file-3.parquet"
	)

	// Snapshot 3 uses separate manifests to model an overwrite.
	tio := newTrackingCallsIO()
	m1 := writeManifest(t, tio.trackingIO, 1, 1, manifest1, data1)
	m2 := writeManifest(t, tio.trackingIO, 2, 2, manifest2, data2)
	m3 := writeManifest(t, tio.trackingIO, 3, 3, manifest3, data3)
	writeManifestList(t, tio.trackingIO, 1, list1, []iceberg.ManifestFile{m1})
	writeManifestList(t, tio.trackingIO, 2, list2, []iceberg.ManifestFile{m1, m2})
	writeManifestList(t, tio.trackingIO, 3, list3, []iceberg.ManifestFile{m3})
	for _, path := range []string{data1, data2, data3} {
		tio.files[path] = []byte("data")
	}

	txn := stageTwoExpirations(t, tio, list1, list2, list3)
	committed, err := txn.Commit(context.Background())
	require.NoError(t, err)
	require.Len(t, committed.Metadata().Snapshots(), 1)

	for _, path := range []string{list1, list2, manifest1, manifest2, data1, data2} {
		assert.NotContains(t, tio.files, path)
		assert.Equal(t, 1, tio.removeCount[path], "%s must be deleted exactly once", path)
	}
	for _, path := range []string{list3, manifest3, data3} {
		assert.Contains(t, tio.files, path)
	}
}

func TestExpireSnapshotsTwiceInTransactionDeletesNothingWhenCleanupFails(t *testing.T) {
	const (
		list1     = "s3://bucket/meta/snap-1.avro"
		list2     = "s3://bucket/meta/snap-2.avro"
		list3     = "s3://bucket/meta/snap-3.avro"
		manifest1 = "s3://bucket/meta/manifest-1.avro"
		manifest3 = "s3://bucket/meta/manifest-3.avro"
		data1     = "s3://bucket/data/file-1.parquet"
		data3     = "s3://bucket/data/file-3.parquet"
	)

	// Snapshot 2's manifest list is never written, so the second removal
	// cannot read it.
	tio := newTrackingCallsIO()
	m1 := writeManifest(t, tio.trackingIO, 1, 1, manifest1, data1)
	m3 := writeManifest(t, tio.trackingIO, 3, 3, manifest3, data3)
	writeManifestList(t, tio.trackingIO, 1, list1, []iceberg.ManifestFile{m1})
	writeManifestList(t, tio.trackingIO, 3, list3, []iceberg.ManifestFile{m3})
	for _, path := range []string{data1, data3} {
		tio.files[path] = []byte("data")
	}

	txn := stageTwoExpirations(t, tio, list1, list2, list3)
	committed, err := txn.Commit(context.Background())
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.NotNil(t, committed, "the catalog commit landed before cleanup failed")
	require.Len(t, committed.Metadata().Snapshots(), 1)

	assert.Empty(t, tio.removeCount)
}

func TestExpireSnapshotsWithAndWithoutCleanupInTransaction(t *testing.T) {
	const (
		list1     = "s3://bucket/meta/snap-1.avro"
		list2     = "s3://bucket/meta/snap-2.avro"
		list3     = "s3://bucket/meta/snap-3.avro"
		manifest1 = "s3://bucket/meta/manifest-1.avro"
		manifest2 = "s3://bucket/meta/manifest-2.avro"
		manifest3 = "s3://bucket/meta/manifest-3.avro"
		data1     = "s3://bucket/data/file-1.parquet"
		data2     = "s3://bucket/data/file-2.parquet"
		data3     = "s3://bucket/data/file-3.parquet"
	)

	tio := newTrackingIO()
	m1 := writeManifest(t, tio, 1, 1, manifest1, data1)
	m2 := writeManifest(t, tio, 2, 2, manifest2, data2)
	m3 := writeManifest(t, tio, 3, 3, manifest3, data3)
	writeManifestList(t, tio, 1, list1, []iceberg.ManifestFile{m1})
	writeManifestList(t, tio, 2, list2, []iceberg.ManifestFile{m1, m2})
	writeManifestList(t, tio, 3, list3, []iceberg.ManifestFile{m3})
	for _, path := range []string{data1, data2, data3} {
		tio.files[path] = []byte("data")
	}

	txn := newThreeSnapshotTxn(t, tio, list1, list2, list3)
	require.NoError(t, txn.ExpireSnapshots(t.Context(), WithOlderThan(0), WithRetainLast(2)))
	require.NoError(t, txn.ExpireSnapshots(t.Context(), WithOlderThan(0), WithRetainLast(1), WithPostCommit(false)))
	committed, err := txn.Commit(context.Background())
	require.NoError(t, err)
	require.Len(t, committed.Metadata().Snapshots(), 1)

	// Snapshot 2 shares manifest 1 with snapshot 1, whose expiry cleans up.
	assert.ElementsMatch(t,
		[]string{list2, manifest2, data2, list3, manifest3, data3},
		slices.Collect(maps.Keys(tio.files)))
}

func TestExpireSnapshotsCleansUpStatisticsStagedInSameTransaction(t *testing.T) {
	const (
		list1         = "s3://bucket/meta/snap-1.avro"
		list2         = "s3://bucket/meta/snap-2.avro"
		list3         = "s3://bucket/meta/snap-3.avro"
		statsPath     = "s3://bucket/stats/snap1.puffin"
		partStatsPath = "s3://bucket/stats/snap1-part.puffin"
	)

	tio := newTrackingIO()
	for i, list := range []string{list1, list2, list3} {
		writeManifestList(t, tio, int64(i+1), list, nil)
	}
	tio.files[statsPath] = []byte("puffin")
	tio.files[partStatsPath] = []byte("puffin")

	// The base table has no statistics, so only the transaction lists them.
	txn := newThreeSnapshotTxn(t, tio, list1, list2, list3)
	require.NoError(t, txn.apply([]Update{
		NewSetStatisticsUpdate(StatisticsFile{SnapshotID: 1, StatisticsPath: statsPath}),
		NewSetPartitionStatisticsUpdate(PartitionStatisticsFile{SnapshotID: 1, StatisticsPath: partStatsPath}),
	}, nil))
	require.NoError(t, txn.ExpireSnapshots(t.Context(), WithOlderThan(0), WithRetainLast(2)))
	committed, err := txn.Commit(context.Background())
	require.NoError(t, err)
	require.Nil(t, committed.Metadata().SnapshotByID(1))

	assert.ElementsMatch(t, []string{list2, list3}, slices.Collect(maps.Keys(tio.files)))
}

func stageTwoExpirations(t *testing.T, fio iceio.IO, list1, list2, list3 string) *Transaction {
	t.Helper()

	txn := newThreeSnapshotTxn(t, fio, list1, list2, list3)
	require.NoError(t, txn.ExpireSnapshots(t.Context(), WithOlderThan(0), WithRetainLast(2)))
	require.NoError(t, txn.ExpireSnapshots(t.Context(), WithOlderThan(0), WithRetainLast(1)))

	return txn
}

func newThreeSnapshotTxn(t *testing.T, fio iceio.IO, list1, list2, list3 string) *Transaction {
	t.Helper()

	base, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots: fmt.Sprintf(
			`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q},`+
				`{"snapshot-id":2,"parent-snapshot-id":1,"timestamp-ms":2000,"manifest-list":%q},`+
				`{"snapshot-id":3,"parent-snapshot-id":2,"timestamp-ms":3000,"manifest-list":%q}`,
			list1, list2, list3),
	}))
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(base, "")
	require.NoError(t, err)
	require.NoError(t, builder.SetSnapshotRef(MainBranch, 3, BranchRef))
	meta, err := builder.Build()
	require.NoError(t, err)

	cat := &sequentialCatalog{metadata: meta}

	return New(Identifier{"ns", "tbl"}, meta, "metadata.json", testFSF(fio), cat).NewTransaction()
}

func TestExpireSnapshotsUsesStandardRetentionPropertyNames(t *testing.T) {
	tests := []struct {
		name            string
		props           iceberg.Properties
		oldSnapshotKept bool
	}{
		{
			name: "standard properties",
			props: iceberg.Properties{
				MinSnapshotsToKeepKey: "1",
				MaxSnapshotAgeMsKey:   "0",
			},
		},
		{
			name: "legacy properties",
			props: iceberg.Properties{
				legacyMinSnapshotsToKeepKey: "1",
				legacyMaxSnapshotAgeMsKey:   "0",
			},
		},
		{
			name: "standard max age takes precedence",
			props: iceberg.Properties{
				MinSnapshotsToKeepKey:       "1",
				MaxSnapshotAgeMsKey:         "0",
				legacyMinSnapshotsToKeepKey: "1",
				legacyMaxSnapshotAgeMsKey:   "1000000000000000000",
			},
		},
		{
			name:            "standard minimum takes precedence",
			oldSnapshotKept: true,
			props: iceberg.Properties{
				MinSnapshotsToKeepKey:       "2",
				MaxSnapshotAgeMsKey:         "0",
				legacyMinSnapshotsToKeepKey: "1",
				legacyMaxSnapshotAgeMsKey:   "0",
			},
		},
		{
			name:            "malformed standard max age does not use legacy value",
			oldSnapshotKept: true,
			props: iceberg.Properties{
				MinSnapshotsToKeepKey:       "1",
				MaxSnapshotAgeMsKey:         "not-a-number",
				legacyMinSnapshotsToKeepKey: "1",
				legacyMaxSnapshotAgeMsKey:   "0",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			txn := newTransactionWithSnapshotRefs(t)
			txn.meta.props = tt.props
			txn.meta.snapshotList[0].TimestampMs = time.Now().Add(-time.Hour).UnixMilli()
			require.NoError(t, txn.meta.SetSnapshotRef(MainBranch, 20, BranchRef))

			require.NoError(t, txn.ExpireSnapshots(t.Context()))
			_, err := txn.meta.SnapshotByID(10)
			if tt.oldSnapshotKept {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestExpireSnapshotsUsesStandardRetentionDefaults(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)
	txn.meta.snapshotList[0].TimestampMs = time.Now().Add(-6 * 24 * time.Hour).UnixMilli()
	require.NoError(t, txn.meta.SetSnapshotRef(MainBranch, 20, BranchRef))

	require.NoError(t, txn.ExpireSnapshots(t.Context()))
	_, err := txn.meta.SnapshotByID(10)
	require.Error(t, err)
}

func TestExpireSnapshotsUsesStandardMaxRefAgeProperty(t *testing.T) {
	tests := []struct {
		name    string
		props   iceberg.Properties
		refKept bool
	}{
		{
			name: "standard property",
			props: iceberg.Properties{
				MaxRefAgeMsKey: "60000",
			},
		},
		{
			name: "legacy property",
			props: iceberg.Properties{
				legacyMaxRefAgeMsKey: "60000",
			},
		},
		{
			name:    "standard property takes precedence",
			refKept: true,
			props: iceberg.Properties{
				MaxRefAgeMsKey:       "1000000000000000000",
				legacyMaxRefAgeMsKey: "60000",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			txn := newTransactionWithSnapshotRefs(t)
			txn.meta.props = tt.props
			require.NoError(t, txn.meta.SetSnapshotRef(MainBranch, 20, BranchRef))
			require.NoError(t, txn.meta.SetSnapshotRef("old-branch", 10, BranchRef))
			txn.meta.snapshotList[0].TimestampMs = time.Now().Add(-time.Hour).UnixMilli()

			require.NoError(t, txn.ExpireSnapshots(t.Context()))
			_, refKept := txn.meta.refs["old-branch"]
			if tt.refKept {
				require.True(t, refKept)
			} else {
				require.False(t, refKept)
			}
		})
	}
}

func TestExpireSnapshotsRetainsYoungUnreferencedSnapshots(t *testing.T) {
	tests := []struct {
		name         string
		age          time.Duration
		snapshotKept bool
	}{
		{name: "younger than default age", age: time.Hour, snapshotKept: true},
		{name: "older than default age", age: 6 * 24 * time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			txn := newTransactionWithSnapshotRefs(t)
			now := time.Now().UnixMilli()
			require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
				SnapshotID:       30,
				ParentSnapshotID: new(int64(10)),
				SequenceNumber:   3,
				ManifestList:     "mem://default/table-location/metadata/manifest-30.avro",
				Summary:          &Summary{Operation: OpAppend},
				TimestampMs:      now,
			}))
			txn.meta.props = iceberg.Properties{MaxRefAgeMsKey: "60000"}
			require.NoError(t, txn.meta.SetSnapshotRef(MainBranch, 20, BranchRef))
			require.NoError(t, txn.meta.SetSnapshotRef("old-branch", 30, BranchRef))
			require.NoError(t, txn.meta.RemoveSnapshotRef("feature"))
			for i := range txn.meta.snapshotList {
				if txn.meta.snapshotList[i].SnapshotID == 30 {
					txn.meta.snapshotList[i].TimestampMs = time.Now().Add(-tt.age).UnixMilli()

					break
				}
			}

			require.NoError(t, txn.ExpireSnapshots(t.Context()))
			_, refKept := txn.meta.refs["old-branch"]
			require.False(t, refKept)
			_, snapshotErr := txn.meta.SnapshotByID(30)
			if tt.snapshotKept {
				require.NoError(t, snapshotErr)
			} else {
				require.Error(t, snapshotErr)
			}
		})
	}
}

// min-snapshots-to-keep=0 is only reachable through the table property:
// WithRetainLast and SnapshotRef.validate both reject values below 1.
func TestExpireSnapshotsRetainsRefHeads(t *testing.T) {
	tests := []struct {
		name         string
		refName      string
		refType      RefType
		minSnapshots string
	}{
		{name: "non-main branch with no minimum", refName: "feature", refType: BranchRef, minSnapshots: "0"},
		{name: "non-main branch with default minimum", refName: "feature", refType: BranchRef, minSnapshots: "1"},
		{name: "main branch with no minimum", refName: MainBranch, refType: BranchRef, minSnapshots: "0"},
		{name: "tag with no minimum", refName: "release", refType: TagRef, minSnapshots: "0"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			txn := newTransactionWithSnapshotRefs(t)
			require.NoError(t, txn.meta.SetSnapshotRef(tt.refName, 20, tt.refType))
			txn.meta.props = iceberg.Properties{
				MinSnapshotsToKeepKey: tt.minSnapshots,
				MaxSnapshotAgeMsKey:   "0",
			}
			expireSnapshotsSnapshot(t, txn, 20).TimestampMs = time.Now().Add(-8 * 24 * time.Hour).UnixMilli()

			require.NoError(t, txn.ExpireSnapshots(t.Context()))

			ref, refExists := txn.meta.refs[tt.refName]
			require.True(t, refExists, "ref %q must survive expiry", tt.refName)
			require.Equal(t, int64(20), ref.SnapshotID, "ref %q must still point at its head", tt.refName)
			require.Equal(t, tt.refType, ref.Type, "ref %q must keep its type", tt.refName)

			_, err := txn.meta.SnapshotByID(20)
			require.NoError(t, err, "head snapshot of ref %q must not be expired", tt.refName)
		})
	}
}

// Protecting a ref's head must not spill over into retaining that branch's expired ancestors.
func TestExpireSnapshotsRetainsOnlyRefHeadsWhenMinSnapshotsToKeepIsZero(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)
	old := time.Now().Add(-8 * 24 * time.Hour).UnixMilli()

	// Chain 30 -> 20 -> 10 with main on 10 and feature on 30 leaves 20 as an
	// interior ancestor held by no ref head.
	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:       30,
		ParentSnapshotID: new(int64(20)),
		SequenceNumber:   3,
		ManifestList:     "mem://default/table-location/metadata/manifest-30.avro",
		Summary:          &Summary{Operation: OpAppend},
		TimestampMs:      time.Now().UnixMilli(),
	}))
	require.NoError(t, txn.meta.SetSnapshotRef("feature", 30, BranchRef))
	txn.meta.props = iceberg.Properties{
		MinSnapshotsToKeepKey: "0",
		MaxSnapshotAgeMsKey:   "0",
	}
	for _, id := range []int64{10, 20, 30} {
		expireSnapshotsSnapshot(t, txn, id).TimestampMs = old
	}

	require.NoError(t, txn.ExpireSnapshots(t.Context()))

	_, err := txn.meta.SnapshotByID(30)
	require.NoError(t, err, "feature head must be retained")
	_, err = txn.meta.SnapshotByID(10)
	require.NoError(t, err, "main head must be retained")
	_, err = txn.meta.SnapshotByID(20)
	require.Error(t, err, "expired interior ancestor must not be retained by the head-retention fix")
}

func TestPlanExpirationSharedBranchHistory(t *testing.T) {
	// Both branches fork at 4. Whether main keeps 4 or just visits it,
	// feature must be able to walk past it and retain 3.
	for _, tc := range []struct {
		name    string
		mainAge int64
		minKeep int
		maxAge  int64
	}{
		{name: "retain by count", mainAge: 100, minKeep: 3, maxAge: 100},
		{name: "retain at age boundary", mainAge: 100, minKeep: 1, maxAge: 300},
		{name: "both retain fork point", mainAge: 200, minKeep: 3, maxAge: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := &MetadataBuilder{
				snapshotList: []Snapshot{
					{SnapshotID: 1, TimestampMs: 100},
					{SnapshotID: 2, TimestampMs: 200, ParentSnapshotID: new(int64(1))},
					{SnapshotID: 3, TimestampMs: 300, ParentSnapshotID: new(int64(2))},
					{SnapshotID: 4, TimestampMs: 400, ParentSnapshotID: new(int64(3))},
					{SnapshotID: 5, TimestampMs: 500, ParentSnapshotID: new(int64(4))},
					{SnapshotID: 6, TimestampMs: 600, ParentSnapshotID: new(int64(4))},
				},
				refs: map[string]SnapshotRef{
					MainBranch: {Type: BranchRef, SnapshotID: 5, MaxSnapshotAgeMs: &tc.mainAge},
					"feature":  {Type: BranchRef, SnapshotID: 6, MinSnapshotsToKeep: &tc.minKeep, MaxSnapshotAgeMs: &tc.maxAge},
				},
			}

			for _, order := range [][]string{{MainBranch, "feature"}, {"feature", MainBranch}} {
				updates, err := planExpirationForRefs(meta, expireSnapshotsCfg{}, 600, order)
				require.NoError(t, err)
				require.Len(t, updates, 1, "order %v", order)
				require.Equal(t, []int64{1, 2}, updates[0].(*removeSnapshotsUpdate).SnapshotIDs, "order %v", order)
			}
		})
	}
}

func TestPlanExpirationTagDoesNotMarkBranchAncestry(t *testing.T) {
	// Snapshot 2 is past main's cutoff, but its tag protects it. The walk
	// must still reach 1 and expire it even though clock skew gives it a
	// newer timestamp. Only the standalone tag's parent is unreferenced.
	meta := &MetadataBuilder{
		snapshotList: []Snapshot{
			{SnapshotID: 1, TimestampMs: 275},
			{SnapshotID: 2, TimestampMs: 200, ParentSnapshotID: new(int64(1))},
			{SnapshotID: 3, TimestampMs: 300, ParentSnapshotID: new(int64(2))},
			{SnapshotID: 4, TimestampMs: 100},
			{SnapshotID: 5, TimestampMs: 200, ParentSnapshotID: new(int64(4))},
		},
		refs: map[string]SnapshotRef{
			MainBranch:   {Type: BranchRef, SnapshotID: 3, MaxSnapshotAgeMs: new(int64(50))},
			"release":    {Type: TagRef, SnapshotID: 2},
			"standalone": {Type: TagRef, SnapshotID: 5},
		},
	}

	for _, order := range [][]string{{MainBranch, "release", "standalone"}, {"release", MainBranch, "standalone"}} {
		updates, err := planExpirationForRefs(meta, expireSnapshotsCfg{}, 300, order)
		require.NoError(t, err)
		require.Len(t, updates, 1, "order %v", order)
		require.Equal(t, []int64{1}, updates[0].(*removeSnapshotsUpdate).SnapshotIDs, "order %v", order)
	}
}

// Keep both snapshots young so only cycle detection can end the walk.
func TestExpireSnapshotsTerminatesOnParentCycle(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)
	expireSnapshotsSnapshot(t, txn, 10).ParentSnapshotID = new(int64(20))

	done := make(chan error, 1)
	go func() { done <- txn.ExpireSnapshots(t.Context()) }()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("ExpireSnapshots did not terminate on a snapshot parent cycle")
	}

	for _, id := range []int64{10, 20} {
		_, err := txn.meta.SnapshotByID(id)
		require.NoError(t, err, "snapshot %d is referenced by a ref and must be retained", id)
	}
}

// expireSnapshotsSnapshot returns the builder's own copy of a fixture snapshot
// so tests can set fields that AddSnapshot validates against.
func expireSnapshotsSnapshot(t *testing.T, txn *Transaction, snapshotID int64) *Snapshot {
	t.Helper()

	for i := range txn.meta.snapshotList {
		if txn.meta.snapshotList[i].SnapshotID == snapshotID {
			return &txn.meta.snapshotList[i]
		}
	}

	t.Fatalf("snapshot %d not found in test fixture", snapshotID)

	return nil
}

func TestExpireSnapshotsRejectsWhenGCDisabled(t *testing.T) {
	tests := []struct {
		name    string
		gcValue string
		opts    []ExpireSnapshotsOpt
	}{
		{name: "false with post-commit cleanup", gcValue: "false"},
		{name: "false without post-commit cleanup", gcValue: "false", opts: []ExpireSnapshotsOpt{WithPostCommit(false)}},
		{name: "one", gcValue: "1"},
		{name: "garbage", gcValue: "garbage"},
		{name: "false with trailing space", gcValue: "false "},
		{name: "true with trailing space", gcValue: "true "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			txn := newTransactionWithSnapshotRefs(t)
			txn.meta.props = iceberg.Properties{GCEnabledKey: tt.gcValue}

			err := txn.ExpireSnapshots(t.Context(), tt.opts...)
			require.ErrorContains(t, err, "GC is disabled")
			require.Empty(t, txn.reqs)
			_, err = txn.meta.SnapshotByID(10)
			require.NoError(t, err)
		})
	}
}

func TestIsGCEnabled(t *testing.T) {
	tests := []struct {
		name  string
		props iceberg.Properties
		want  bool
	}{
		{name: "missing", want: true},
		{name: "true", props: iceberg.Properties{GCEnabledKey: "true"}, want: true},
		{name: "mixed case true", props: iceberg.Properties{GCEnabledKey: "TrUe"}, want: true},
		{name: "false", props: iceberg.Properties{GCEnabledKey: "false"}},
		{name: "one", props: iceberg.Properties{GCEnabledKey: "1"}},
		{name: "garbage", props: iceberg.Properties{GCEnabledKey: "garbage"}},
		{name: "false with trailing space", props: iceberg.Properties{GCEnabledKey: "false "}},
		{name: "true with trailing space", props: iceberg.Properties{GCEnabledKey: "true "}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, IsGCEnabled(tt.props))
		})
	}
}

func TestTransactionApplyDedupesEquivalentRequirementsWithinAndAcrossCalls(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)

	mainSnapshotID := int64(10)
	first := AssertRefSnapshotID(MainBranch, &mainSnapshotID)
	second := AssertRefSnapshotID(MainBranch, &mainSnapshotID)

	err := txn.apply(nil, []Requirement{first, second})
	require.NoError(t, err)
	require.Len(t, txn.reqs, 1)
	requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, &mainSnapshotID)

	meta := txn.meta
	err = txn.apply(nil, []Requirement{AssertRefSnapshotID(MainBranch, &mainSnapshotID)})
	require.NoError(t, err)
	require.Same(t, meta, txn.meta)
	require.Len(t, txn.reqs, 1)
	requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, &mainSnapshotID)
}

func TestNewTransactionOnBranchReportsInitializationError(t *testing.T) {
	baseMeta, err := NewMetadata(simpleSchema(), iceberg.UnpartitionedSpec, UnsortedSortOrder, "table-location", nil)
	require.NoError(t, err, "new metadata")

	txn, err := New(Identifier{"db", "broken"}, brokenMetadata{
		Metadata: baseMeta,
	}, "metadata.json", func(context.Context) (iceio.IO, error) {
		return nil, nil
	}, nil).NewTransactionOnBranch(MainBranch)
	require.Error(t, err, "expected metadata builder initialization to fail")
	require.ErrorContains(t, err, "current schema is missing")
	require.ErrorIs(t, err, ErrInvalidMetadata)
	require.Nil(t, txn)
}

func TestNewTransactionOnBranchRejectsTags(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)
	require.NoError(t, txn.meta.SetSnapshotRef("release", 10, TagRef))

	meta, err := txn.meta.Build()
	require.NoError(t, err)
	tbl := New(Identifier{"db", "table"}, meta, "metadata.json", nil, nil)

	before := tbl.Metadata()
	transaction, err := tbl.NewTransactionOnBranch("release")
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.Nil(t, transaction)
	require.True(t, before.Equals(tbl.Metadata()))
}

func TestTransactionCommitRejectsSameIDTagRace(t *testing.T) {
	seed := newTransactionWithSnapshotRefs(t)
	baseMeta, err := seed.meta.Build()
	require.NoError(t, err)

	head := baseMeta.SnapshotByName(MainBranch)
	require.NotNil(t, head)
	tagBuilder, err := MetadataBuilderFromBase(baseMeta, "")
	require.NoError(t, err)
	tagCommon, err := tagBuilder.buildCommonMetadata()
	require.NoError(t, err)
	tagCommon.SnapshotRefs = cloneSnapshotRefs(tagCommon.SnapshotRefs)
	tagCommon.SnapshotRefs[MainBranch] = SnapshotRef{SnapshotID: head.SnapshotID, Type: TagRef}
	tagMeta := &metadataV2{
		LastSeqNum:     baseMeta.LastSequenceNumber(),
		commonMetadata: *tagCommon,
	}

	cat := &headTrackingCatalog{metadata: tagMeta}
	tbl := New(Identifier{"db", "tag-race"}, baseMeta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
	txn := tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(iceberg.Properties{"k": "v"}))

	_, err = txn.Commit(context.Background())
	require.Error(t, err)
	require.ErrorContains(t, err, "tags cannot be transaction targets")
	require.Equal(t, int32(1), cat.attempts.Load())
}

func TestNewTransactionOnBranchAllowsBranchesAndNewRefs(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t)
	meta, err := txn.meta.Build()
	require.NoError(t, err)
	tbl := New(Identifier{"db", "table"}, meta, "metadata.json", nil, nil)

	for _, branch := range []string{MainBranch, "feature", "new-branch"} {
		transaction, err := tbl.NewTransactionOnBranch(branch)
		require.NoError(t, err, branch)
		require.NotNil(t, transaction, branch)
	}
}

func TestNewTransactionStillDefersInitializationErrors(t *testing.T) {
	baseMeta, err := NewMetadata(simpleSchema(), iceberg.UnpartitionedSpec, UnsortedSortOrder, "table-location", nil)
	require.NoError(t, err, "new metadata")

	txn := New(Identifier{"db", "broken"}, brokenMetadata{
		Metadata: baseMeta,
	}, "metadata.json", func(context.Context) (iceio.IO, error) {
		return nil, nil
	}, nil).NewTransaction()

	t.Run("set properties returns init error", func(t *testing.T) {
		err := txn.SetProperties(iceberg.Properties{"k": "v"})
		require.ErrorContains(t, err, "current schema is missing")
	})

	t.Run("update schema no longer panics", func(t *testing.T) {
		var err error
		require.NotPanics(t, func() {
			err = txn.UpdateSchema(true, false).
				AddColumn([]string{"new_col"}, iceberg.PrimitiveTypes.String, "", false, nil).
				Commit()
		})
		require.ErrorContains(t, err, "current schema is missing")
	})

	t.Run("update spec returns init error", func(t *testing.T) {
		err := txn.UpdateSpec(true).AddIdentity("id").Commit()
		require.ErrorContains(t, err, "current schema is missing")
	})

	t.Run("table commit returns init error", func(t *testing.T) {
		_, err := txn.TableCommit()
		require.ErrorContains(t, err, "current schema is missing")
	})

	t.Run("write equality deletes returns init error", func(t *testing.T) {
		_, err := txn.WriteEqualityDeletes(context.Background(), []int{1}, nil)
		require.ErrorContains(t, err, "current schema is missing")
	})

	t.Run("commit returns init error", func(t *testing.T) {
		_, err := txn.Commit(context.Background())
		require.ErrorIs(t, err, ErrInvalidMetadata)
		require.ErrorContains(t, err, "current schema is missing")
	})

	t.Run("row delta commit returns init error", func(t *testing.T) {
		rowFile, dataErr := iceberg.NewDataFileBuilder(
			*iceberg.UnpartitionedSpec,
			iceberg.EntryContentData,
			"file://data.parquet",
			iceberg.ParquetFile,
			nil,
			nil,
			nil,
			10,
			10,
		)
		require.NoError(t, dataErr, "new data file builder")

		rd := txn.NewRowDelta(nil).AddRows(rowFile.Build())
		err := rd.Commit(context.Background())
		require.ErrorContains(t, err, "current schema is missing")
	})
}

func TestTransactionEnsureInitializedNilReceiver(t *testing.T) {
	var txn *Transaction

	err := txn.ensureInitialized()
	require.ErrorIs(t, err, ErrInvalidMetadata)
	require.ErrorContains(t, err, "transaction is nil")
}

func TestTransactionTxnMetaNilReceiver(t *testing.T) {
	var txn *Transaction

	meta, err := txn.txnMeta()
	require.Nil(t, meta)
	require.ErrorIs(t, err, ErrInvalidMetadata)
	require.ErrorContains(t, err, "transaction is nil")
}

// newBrokenTransaction builds a transaction whose deferred initialization fails
// ("current schema is missing") because the base metadata reports a nil current
// schema. It is non-nil and its mutex is usable, so it exercises the
// post-lock/deferred-error path distinctly from a nil receiver.
func newBrokenTransaction(t *testing.T) *Transaction {
	t.Helper()

	baseMeta, err := NewMetadata(simpleSchema(), iceberg.UnpartitionedSpec, UnsortedSortOrder, "table-location", nil)
	require.NoError(t, err, "new metadata")

	return New(Identifier{"db", "broken"}, brokenMetadata{Metadata: baseMeta}, "metadata.json",
		func(context.Context) (iceio.IO, error) { return nil, nil }, nil).NewTransaction()
}

// TestTransactionEntryPointsRejectNilAndBrokenTransaction asserts the public
// contract that issue #1431 targets: each exported entry point below must
// return an error (never panic) when the transaction is nil or failed to
// initialize. It covers both terminal commit paths (Commit, TableCommit), the
// metadata builders (UpdateSpec, UpdateSchema, RowDelta), and the compaction
// entry points (RewriteManifests, RewriteDataFiles) — not just the txnMeta
// accessor. OverwriteTable is exercised via Overwrite (it only wraps a reader
// around it); NewRewrite is exercised via ReplaceFiles.
func TestTransactionEntryPointsRejectNilAndBrokenTransaction(t *testing.T) {
	dfBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec,
		iceberg.EntryContentData,
		"file://data.parquet",
		iceberg.ParquetFile,
		nil,
		nil,
		nil,
		10,
		10,
	)
	require.NoError(t, err, "new data file builder")
	dataFile := dfBuilder.Build()

	ctx := context.Background()
	entryPoints := []struct {
		name string
		call func(txn *Transaction) error
	}{
		{"SetProperties", func(txn *Transaction) error { return txn.SetProperties(iceberg.Properties{"k": "v"}) }},
		{"UpgradeFormatVersion", func(txn *Transaction) error { return txn.UpgradeFormatVersion(2) }},
		{"RollbackToSnapshot", func(txn *Transaction) error { return txn.RollbackToSnapshot(1) }},
		{"ExpireSnapshots", func(txn *Transaction) error { return txn.ExpireSnapshots(ctx) }},
		{"AppendTable", func(txn *Transaction) error { return txn.AppendTable(ctx, nil, 0, nil) }},
		{"Append", func(txn *Transaction) error { return txn.Append(ctx, nil, nil) }},
		{"AddDataFiles", func(txn *Transaction) error { return txn.AddDataFiles(ctx, []iceberg.DataFile{dataFile}, nil) }},
		{"AddDataFilesByPath", func(txn *Transaction) error {
			return txn.AddDataFilesByPath(ctx, []string{"file://a.parquet"}, nil, false)
		}},
		{"ReplaceDataFilesByPath", func(txn *Transaction) error {
			return txn.ReplaceDataFilesByPath(ctx, []string{"a"}, []string{"b"}, nil)
		}},
		{"ReplaceDataFiles", func(txn *Transaction) error {
			return txn.ReplaceDataFiles(ctx, []iceberg.DataFile{dataFile}, nil, nil)
		}},
		{"ReplaceFiles", func(txn *Transaction) error {
			return txn.ReplaceFiles(ctx, []iceberg.DataFile{dataFile}, nil, []iceberg.DataFile{dataFile}, nil)
		}},
		{"Delete", func(txn *Transaction) error { return txn.Delete(ctx, iceberg.AlwaysTrue{}, nil) }},
		{"Overwrite", func(txn *Transaction) error { return txn.Overwrite(ctx, nil, nil) }},
		{"Scan", func(txn *Transaction) error {
			_, err := txn.Scan()

			return err
		}},
		{"StagedTable", func(txn *Transaction) error {
			_, err := txn.StagedTable()

			return err
		}},
		{"Commit", func(txn *Transaction) error {
			_, err := txn.Commit(ctx)

			return err
		}},
		{"TableCommit", func(txn *Transaction) error {
			_, err := txn.TableCommit()

			return err
		}},
		{"RewriteManifests", func(txn *Transaction) error {
			_, err := txn.RewriteManifests(ctx)

			return err
		}},
		{"RewriteDataFiles", func(txn *Transaction) error {
			// A non-empty task group forces the path that would otherwise
			// dereference t.tbl (panicking on a nil transaction).
			groups := []CompactionTaskGroup{{Tasks: []FileScanTask{{}}}}
			_, err := txn.RewriteDataFiles(ctx, groups, RewriteDataFilesOptions{})

			return err
		}},
		{"WriteEqualityDeletes", func(txn *Transaction) error {
			_, err := txn.WriteEqualityDeletes(ctx, []int{1}, nil)

			return err
		}},
		{"UpdateSpec", func(txn *Transaction) error { return txn.UpdateSpec(true).AddIdentity("id").Commit() }},
		{"UpdateSchema", func(txn *Transaction) error {
			return txn.UpdateSchema(true, false).
				AddColumn([]string{"new_col"}, iceberg.PrimitiveTypes.String, "", false, nil).
				Commit()
		}},
		{"RowDelta", func(txn *Transaction) error { return txn.NewRowDelta(nil).AddRows(dataFile).Commit(ctx) }},
	}

	t.Run("nil transaction", func(t *testing.T) {
		for _, ep := range entryPoints {
			t.Run(ep.name, func(t *testing.T) {
				var txn *Transaction
				var err error
				require.NotPanics(t, func() { err = ep.call(txn) })
				require.ErrorIs(t, err, ErrInvalidMetadata)
				require.ErrorContains(t, err, "transaction is nil")
			})
		}
	})

	t.Run("broken transaction", func(t *testing.T) {
		for _, ep := range entryPoints {
			t.Run(ep.name, func(t *testing.T) {
				txn := newBrokenTransaction(t)
				var err error
				require.NotPanics(t, func() { err = ep.call(txn) })
				require.ErrorContains(t, err, "current schema is missing")
			})
		}
	})
}

type brokenMetadata struct {
	Metadata
}

func (m brokenMetadata) CurrentSchema() *iceberg.Schema {
	return nil
}

func TestTransactionApplyKeepsMetadataUnchangedOnUpdateFailure(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
	baseMeta, err := txn.meta.Build()
	require.NoError(t, err)

	updates := []Update{
		NewUpgradeFormatVersionUpdate(baseMeta.FormatVersion() + 1),
		NewSetCurrentSchemaUpdate(9999),
	}

	err = txn.apply(updates, nil)
	require.Error(t, err)

	postMeta, err := txn.meta.Build()
	require.NoError(t, err)
	require.True(t, baseMeta.Equals(postMeta))
	require.Len(t, txn.reqs, 0)
}

func TestTransactionApplyKeepsRequirementsUnchangedOnUpdateFailure(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
	baseMeta, err := txn.meta.Build()
	require.NoError(t, err)

	// Stage a requirement with a successful apply so txn.reqs is non-empty
	// going into the failing call; this distinguishes a genuine rollback from
	// an implementation that simply never accumulates requirements.
	err = txn.apply(nil, []Requirement{AssertTableUUID(baseMeta.TableUUID())})
	require.NoError(t, err)
	require.Len(t, txn.reqs, 1)

	// The requirement passed to the failing call must itself validate, so the
	// rollback is driven by the update failure (not by requirement validation
	// bailing out early). Assert that here so a future fixture change surfaces
	// as a loud failure in the right place.
	require.NoError(t, AssertCurrentSchemaID(0).Validate(baseMeta))

	// A batch whose second update fails must leave both the staged metadata and
	// the requirement list at their pre-call state — not the one extra req this
	// call would add, and not an empty list.
	updates := []Update{
		NewUpgradeFormatVersionUpdate(baseMeta.FormatVersion() + 1),
		NewSetCurrentSchemaUpdate(9999),
	}
	err = txn.apply(updates, []Requirement{AssertCurrentSchemaID(0)})
	require.Error(t, err)

	require.Len(t, txn.reqs, 1)
	require.Equal(t, AssertTableUUID(baseMeta.TableUUID()), txn.reqs[0])
}

func TestTransactionApplyDefersMetadataBuildForNoopRequirements(t *testing.T) {
	t.Run("no requirements", func(t *testing.T) {
		txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
		txn.meta.defaultSpecID = 999

		require.NoError(t, txn.apply(nil, nil))
		_, err := txn.meta.Build()
		require.ErrorIs(t, err, ErrInvalidMetadata)
	})

	t.Run("duplicate requirement", func(t *testing.T) {
		txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
		requirement := AssertCurrentSchemaID(0)
		require.NoError(t, txn.apply(nil, []Requirement{requirement}))

		// A duplicate requirement only needs its conflict check. Make Build fail
		// after the first apply so this path cannot accidentally rebuild metadata.
		txn.meta.defaultSpecID = 999
		meta := txn.meta
		require.NoError(t, txn.apply(nil, []Requirement{requirement}))
		require.Same(t, meta, txn.meta)
		_, err := txn.meta.Build()
		require.ErrorIs(t, err, ErrInvalidMetadata)
	})
}

func TestTransactionStagedTableBuildsSinglePreviousMetadataLogEntryAfterNoRequirementApplies(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)

	for range 3 {
		require.NoError(t, txn.SetProperties(iceberg.Properties{"key": "value"}))
	}

	staged, err := txn.StagedTable()
	require.NoError(t, err)
	require.Len(t, slices.Collect(staged.Metadata().PreviousFiles()), 1)
}

func TestTransactionApplyBuildsMetadataForNewRequirement(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
	txn.meta.defaultSpecID = 999

	err := txn.apply(nil, []Requirement{AssertDefaultSpecID(0)})
	require.ErrorIs(t, err, ErrInvalidMetadata)
}

func TestTransactionApplyPreservesRequirementValidationErrorAfterDuplicate(t *testing.T) {
	const expected = "Requirement failed: current schema id has changed: expected 1, found 0"

	t.Run("new requirement", func(t *testing.T) {
		txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)

		err := txn.apply(nil, []Requirement{AssertCurrentSchemaID(1)})
		require.EqualError(t, err, expected)
	})

	t.Run("new requirement after duplicate", func(t *testing.T) {
		txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
		requirement := AssertCurrentSchemaID(0)
		require.NoError(t, txn.apply(nil, []Requirement{requirement}))

		err := txn.apply(nil, []Requirement{requirement, AssertCurrentSchemaID(1)})
		require.EqualError(t, err, expected)
	})
}

// TestTransactionApplyDedupesIdenticalSameRefAssertions covers repeated
// producer commits in one transaction: producers build their assertion from
// the BASE table's branch head, so a second commit re-asserts exactly the
// base state the first one required. The identical twin must collapse to a
// single requirement — and it
// must dedupe WITHOUT being re-validated against the staged metadata, which
// has intentionally moved past the base state it re-asserts.
func TestTransactionApplyDedupesIdenticalSameRefAssertions(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)

	// First append: main does not exist yet in the pre-transaction metadata.
	err := txn.apply(nil, []Requirement{AssertRefSnapshotID(MainBranch, nil)})
	require.NoError(t, err)
	require.Len(t, txn.reqs, 1)
	requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, nil)

	// Simulate the first append creating main -> 10 in the transaction builder.
	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:     10,
		SequenceNumber: 1,
		ManifestList:   "mem://default/table-location/metadata/manifest-10.avro",
		Summary:        &Summary{Operation: OpAppend},
		TimestampMs:    time.Now().UnixMilli(),
	}))
	require.NoError(t, txn.meta.SetSnapshotRef(MainBranch, 10, BranchRef))

	// Second append re-asserts the same base state (main absent). The staged
	// metadata now has main -> 10, so validating this twin would fail —
	// dedup must skip it instead of re-validating.
	err = txn.apply(nil, []Requirement{AssertRefSnapshotID(MainBranch, nil)})
	require.NoError(t, err)
	require.Len(t, txn.reqs, 1)
	requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, nil)
}

// TestTransactionApplyRejectsConflictingSameRefAssertions covers two
// assertions for the same ref requiring different snapshot ids (or an id vs
// absence): both can never hold against the catalog, so collapsing them
// would silently drop a check the caller registered. apply must fail with
// a named error and leave the accumulated requirements unchanged.
func TestTransactionApplyRejectsConflictingSameRefAssertions(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t) // main -> 10, feature -> 20

	base := int64(10)
	err := txn.apply(nil, []Requirement{AssertRefSnapshotID(MainBranch, &base)})
	require.NoError(t, err)
	require.Len(t, txn.reqs, 1)
	requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, &base)

	other := int64(30)
	err = txn.apply(nil, []Requirement{AssertRefSnapshotID(MainBranch, &other)})
	require.Error(t, err)
	require.Contains(t, err.Error(), "conflicting snapshot-id assertions")

	err = txn.apply(nil, []Requirement{AssertRefSnapshotID(MainBranch, nil)})
	require.Error(t, err, "required id vs required absence must also conflict")
	require.Contains(t, err.Error(), "conflicting snapshot-id assertions")

	require.Len(t, txn.reqs, 1)
	requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, &base)
}

// refAssertions returns the assert-ref-snapshot-id requirements the
// transaction has accumulated, in registration order.
func refAssertions(txn *Transaction) []*assertRefSnapshotID {
	var out []*assertRefSnapshotID
	for _, r := range txn.reqs {
		if a, ok := r.(*assertRefSnapshotID); ok {
			out = append(out, a)
		}
	}

	return out
}

// requireSingleBaseMainAssertion asserts the transaction holds exactly
// one ref assertion: main required to be absent, the base state of the
// fresh test table (not a staged intermediate snapshot, which the
// catalog has never seen).
func requireSingleBaseMainAssertion(t *testing.T, txn *Transaction, msg string) {
	t.Helper()

	asserts := refAssertions(txn)
	require.Len(t, asserts, 1, msg)
	require.Equal(t, MainBranch, asserts[0].Ref)
	require.Nil(t, asserts[0].SnapshotID, msg)
}

func addOneTestDataFile(t *testing.T, txn *Transaction, path string) {
	t.Helper()

	require.NoError(t, txn.AddDataFiles(t.Context(), []iceberg.DataFile{
		newTestDataFile(t, *iceberg.UnpartitionedSpec, path, nil),
	}, nil))
}

// TestTransactionSecondProducerCommitAssertsBaseHead runs two real producer
// commits (AddDataFiles) in one transaction on a new table. Each producer
// must assert the base table's branch head — absent here — rather than the
// staged metadata's current snapshot: the staged intermediate snapshot
// never exists on the catalog, and the conflict check would reject it as
// contradicting the first producer's base assertion.
func TestTransactionSecondProducerCommitAssertsBaseHead(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)

	addOneTestDataFile(t, txn, "mem://default/table-location/data/f1.parquet")
	addOneTestDataFile(t, txn, "mem://default/table-location/data/f2.parquet")

	requireSingleBaseMainAssertion(t, txn,
		"producer assertions must be built from the base branch head and collapse to one")
}

// TestTransactionExpireAfterProducerDoesNotConflict pins the interaction
// between a producer commit and ExpireSnapshots inside one transaction:
// expire's per-ref assertions are built from the base table's state, so a
// ref the producer just created must not produce a staged-head assertion
// that conflicts with the producer's own.
func TestTransactionExpireAfterProducerDoesNotConflict(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)

	addOneTestDataFile(t, txn, "mem://default/table-location/data/f1.parquet")
	require.NoError(t, txn.ExpireSnapshots(t.Context(), WithOlderThan(7*24*time.Hour)),
		"expire after a producer in the same transaction must not register a conflicting staged-head assertion")

	requireSingleBaseMainAssertion(t, txn,
		"only the producer's base-state assertion must remain for the branch it created")
}

// TestTransactionApplyKeepsRefAssertionsForDistinctRefs confirms that dedupe by
// ref name still lets assertions for different refs both survive, even when they
// assert the same snapshot id.
func TestTransactionApplyKeepsRefAssertionsForDistinctRefs(t *testing.T) {
	txn := newTransactionWithSnapshotRefs(t) // main -> 10, feature -> 20

	base := int64(10)
	err := txn.apply(nil, []Requirement{
		AssertRefSnapshotID(MainBranch, &base),
		AssertRefSnapshotID("feature", new(int64(20))),
	})
	require.NoError(t, err)
	require.Len(t, txn.reqs, 2)
	requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, &base)
	requireContainsRefSnapshotRequirement(t, txn.reqs, "feature", new(int64(20)))
}

// TestTransactionApplyDedupesIdenticalNonRefRequirements confirms that non-ref
// requirements keep the canonical JSON dedupe key: identical requirements
// collapse while distinct ones survive.
func TestTransactionApplyDedupesIdenticalNonRefRequirements(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)

	err := txn.apply(nil, []Requirement{
		AssertCurrentSchemaID(0),
		AssertCurrentSchemaID(0),
		AssertDefaultSpecID(0),
	})
	require.NoError(t, err)
	require.Len(t, txn.reqs, 2)

	var schemaAsserts, specAsserts int
	for _, r := range txn.reqs {
		switch r.GetType() {
		case reqAssertCurrentSchemaID:
			schemaAsserts++
		case reqAssertDefaultSpecID:
			specAsserts++
		}
	}
	require.Equal(t, 1, schemaAsserts)
	require.Equal(t, 1, specAsserts)
}

func TestRollbackToSnapshotPreservesRetention(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
	now := time.Now().UnixMilli()

	const (
		minKeep      = 5
		maxSnapAgeMs = int64(172800000) // 2 days
		maxRefAgeMs  = int64(604800000) // 7 days
	)

	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:     10,
		SequenceNumber: 1,
		ManifestList:   "mem://default/table-location/metadata/manifest-10.avro",
		Summary:        &Summary{Operation: OpAppend},
		TimestampMs:    now,
	}))
	require.NoError(t, txn.meta.SetSnapshotRef(
		MainBranch, 10, BranchRef,
		WithMinSnapshotsToKeep(minKeep),
		WithMaxSnapshotAgeMs(maxSnapAgeMs),
		WithMaxRefAgeMs(maxRefAgeMs),
	))

	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:       20,
		ParentSnapshotID: new(int64(10)),
		SequenceNumber:   2,
		ManifestList:     "mem://default/table-location/metadata/manifest-20.avro",
		Summary:          &Summary{Operation: OpAppend},
		TimestampMs:      now + 1,
	}))
	require.NoError(t, txn.meta.SetSnapshotRef(
		MainBranch, 20, BranchRef,
		WithMinSnapshotsToKeep(minKeep),
		WithMaxSnapshotAgeMs(maxSnapAgeMs),
		WithMaxRefAgeMs(maxRefAgeMs),
	))

	require.NoError(t, txn.RollbackToSnapshot(10))

	ref := txn.meta.refs[MainBranch]
	require.Equal(t, int64(10), ref.SnapshotID, "rollback should move main to the ancestor")
	require.NotNil(t, ref.MinSnapshotsToKeep, "min-snapshots-to-keep must survive rollback")
	require.Equal(t, minKeep, *ref.MinSnapshotsToKeep)
	require.NotNil(t, ref.MaxSnapshotAgeMs, "max-snapshot-age-ms must survive rollback")
	require.Equal(t, maxSnapAgeMs, *ref.MaxSnapshotAgeMs)
	require.NotNil(t, ref.MaxRefAgeMs, "max-ref-age-ms must survive rollback")
	require.Equal(t, maxRefAgeMs, *ref.MaxRefAgeMs)
}

func newTransactionWithSnapshotRefs(t *testing.T) *Transaction {
	t.Helper()

	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
	now := time.Now().UnixMilli()

	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:     10,
		SequenceNumber: 1,
		ManifestList:   "mem://default/table-location/metadata/manifest-10.avro",
		Summary:        &Summary{Operation: OpAppend},
		TimestampMs:    now,
	}))

	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:       20,
		ParentSnapshotID: new(int64(10)),
		SequenceNumber:   2,
		ManifestList:     "mem://default/table-location/metadata/manifest-20.avro",
		Summary:          &Summary{Operation: OpAppend},
		TimestampMs:      now + 1,
	}))

	require.NoError(t, txn.meta.SetSnapshotRef(MainBranch, 10, BranchRef))
	require.NoError(t, txn.meta.SetSnapshotRef("feature", 20, BranchRef))

	return txn
}

func requireContainsRefSnapshotRequirement(t *testing.T, requirements []Requirement, ref string, snapshotID *int64) {
	t.Helper()

	for _, requirement := range requirements {
		actual, ok := requirement.(*assertRefSnapshotID)
		if ok && actual.Ref == ref && transactionTestInt64PtrEqual(actual.SnapshotID, snapshotID) {
			return
		}
	}

	t.Fatalf("expected assertRefSnapshotID requirement for ref %q and snapshot id %v not found", ref, snapshotID)
}

func transactionTestInt64PtrEqual(left, right *int64) bool {
	if left == nil || right == nil {
		return left == right
	}

	return *left == *right
}

// Builds one canonical fixture shared by the branch-rollback tests.
// Snapshot graph (parent -> child):
//
//	10 -> 20 -> 30      (main's lineage; "feature" extends it to 30)
//	10 -> 40            ("diverged" forks at 10 and never sees 20)
//
// Refs: main -> 20 (branch), feature -> 30 (branch), diverged -> 40 (branch), v1 -> 10 (tag).
// The tag and the extra branches exist so every test can assert
// that a rollback leaves the refs it does not target completely alone.
func newRollbackBranchTable(t *testing.T) *Table {
	t.Helper()

	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
	now := time.Now().UnixMilli()

	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:     10,
		SequenceNumber: 1,
		ManifestList:   "mem://default/table-location/metadata/manifest-10.avro",
		Summary:        &Summary{Operation: OpAppend},
		TimestampMs:    now,
	}))
	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:       20,
		ParentSnapshotID: new(int64(10)),
		SequenceNumber:   2,
		ManifestList:     "mem://default/table-location/metadata/manifest-20.avro",
		Summary:          &Summary{Operation: OpAppend},
		TimestampMs:      now + 1,
	}))
	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:       30,
		ParentSnapshotID: new(int64(20)),
		SequenceNumber:   3,
		ManifestList:     "mem://default/table-location/metadata/manifest-30.avro",
		Summary:          &Summary{Operation: OpAppend},
		TimestampMs:      now + 2,
	}))
	require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
		SnapshotID:       40,
		ParentSnapshotID: new(int64(10)),
		SequenceNumber:   4,
		ManifestList:     "mem://default/table-location/metadata/manifest-40.avro",
		Summary:          &Summary{Operation: OpAppend},
		TimestampMs:      now + 3,
	}))

	require.NoError(t, txn.meta.SetSnapshotRef(MainBranch, 20, BranchRef))
	require.NoError(t, txn.meta.SetSnapshotRef("feature", 30, BranchRef))
	require.NoError(t, txn.meta.SetSnapshotRef("diverged", 40, BranchRef))
	require.NoError(t, txn.meta.SetSnapshotRef("v1", 10, TagRef))

	meta, err := txn.meta.Build()
	require.NoError(t, err)

	return New(Identifier{"db", "table"}, meta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, nil)
}

// requireUntouchedRollbackRefs asserts every ref other than except still holds its fixture snapshot id and ref type,
// so a rollback cannot quietly move a second ref.
func requireUntouchedRollbackRefs(t *testing.T, txn *Transaction, except string) {
	t.Helper()

	want := map[string]SnapshotRef{
		MainBranch: {SnapshotID: 20, Type: BranchRef},
		"feature":  {SnapshotID: 30, Type: BranchRef},
		"diverged": {SnapshotID: 40, Type: BranchRef},
		"v1":       {SnapshotID: 10, Type: TagRef},
	}
	for name, expected := range want {
		if name == except {
			continue
		}
		actual, ok := txn.meta.refs[name]
		require.True(t, ok, "ref %q must still exist after a rollback of %q", name, except)
		require.Equal(t, expected.SnapshotID, actual.SnapshotID,
			"rollback of %q must not move ref %q", except, name)
		require.Equal(t, expected.Type, actual.Type,
			"rollback of %q must not change the type of ref %q", except, name)
	}

	// main's head pointer is tracked separately from its ref, so pin it too.
	if except != MainBranch {
		require.NotNil(t, txn.meta.currentSnapshotID)
		require.Equal(t, int64(20), *txn.meta.currentSnapshotID,
			"rollback of %q must not move the table's current-snapshot pointer", except)
	}
}

// TestRollbackToSnapshotOnBranchDoesNotCorruptMain asserts a rollback on a branch transaction moves that branch
// and leaves main's ref and head pointer untouched.
func TestRollbackToSnapshotOnBranchDoesNotCorruptMain(t *testing.T) {
	tbl := newRollbackBranchTable(t)

	branchTxn, err := tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)

	require.NoError(t, branchTxn.RollbackToSnapshot(10))

	featureRef := branchTxn.meta.refs["feature"]
	require.Equal(t, int64(10), featureRef.SnapshotID, "rollback must move the targeted branch")
	require.Equal(t, BranchRef, featureRef.Type, "the rolled-back ref must stay a branch")
	requireUntouchedRollbackRefs(t, branchTxn, "feature")

	requireContainsRefSnapshotRequirement(t, branchTxn.reqs, "feature", new(int64(30)))
}

// TestRollbackToSnapshotValidatesAncestryAgainstTargetBranch rejects snapshot 20:
// it is main's head but absent from "diverged"'s lineage, so validating against main accepts it.
func TestRollbackToSnapshotValidatesAncestryAgainstTargetBranch(t *testing.T) {
	tbl := newRollbackBranchTable(t)

	branchTxn, err := tbl.NewTransactionOnBranch("diverged")
	require.NoError(t, err)

	err = branchTxn.RollbackToSnapshot(20)
	require.Error(t, err, "snapshot 20 is only on main's lineage, not diverged's")
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument,
		"every caller-input rejection must be matchable with errors.Is, not just the tag-type one")
	require.ErrorContains(t, err, "not an ancestor")
	require.ErrorContains(t, err, `"diverged"`,
		"the error must name the branch whose lineage rejected the snapshot")

	require.Equal(t, int64(40), branchTxn.meta.refs["diverged"].SnapshotID,
		"failed rollback must leave the branch untouched")
	requireUntouchedRollbackRefs(t, branchTxn, "")
	require.Empty(t, refAssertions(branchTxn), "a rejected rollback must stage no requirement")
}

// TestRollbackToSnapshotRejectsUnknownBranch pins the refusal to fall back to main:
// reusing the write-parent resolver here would rewind main for a missing branch.
func TestRollbackToSnapshotRejectsUnknownBranch(t *testing.T) {
	tbl := newRollbackBranchTable(t)

	branchTxn, err := tbl.NewTransactionOnBranch("ghost")
	require.NoError(t, err)

	err = branchTxn.RollbackToSnapshot(10)
	require.Error(t, err, "an unknown branch must fail rather than fall back to main")
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument,
		"every caller-input rejection must be matchable with errors.Is, not just the tag-type one")
	require.ErrorContains(t, err, `branch "ghost" does not exist`)

	require.NotContains(t, branchTxn.meta.refs, "ghost", "a failed rollback must not create the branch")
	requireUntouchedRollbackRefs(t, branchTxn, "")
	require.Empty(t, refAssertions(branchTxn), "a rejected rollback must stage no requirement")
}

// TestRollbackToSnapshotRejectsDanglingBranchRef separates "absent" from "present but invalid":
// a ref pointing at an unknown snapshot must fail loudly, not read as empty.
func TestRollbackToSnapshotRejectsDanglingBranchRef(t *testing.T) {
	tbl := newRollbackBranchTable(t)

	branchTxn, err := tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)
	branchTxn.meta.refs["feature"] = SnapshotRef{SnapshotID: 9999, Type: BranchRef}

	err = branchTxn.RollbackToSnapshot(10)
	require.Error(t, err)
	require.ErrorContains(t, err, `branch "feature" references unknown snapshot 9999`,
		"a dangling ref must be reported as inconsistent, not as a missing snapshot")
	require.ErrorIs(t, err, ErrSnapshotNotFound)
	require.NotErrorIs(t, err, iceberg.ErrInvalidArgument,
		"inconsistent table state is not a caller-input error and must stay distinguishable from one")
	require.Empty(t, refAssertions(branchTxn), "a rejected rollback must stage no requirement")
}

// TestRollbackToSnapshotRejectsTagRef guards the ref type at the operation:
// a tag must not be rewritten as a branch, dropping its retention.
func TestRollbackToSnapshotRejectsTagRef(t *testing.T) {
	tbl := newRollbackBranchTable(t)

	branchTxn, err := tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)
	branchTxn.meta.refs["feature"] = SnapshotRef{SnapshotID: 30, Type: TagRef}

	err = branchTxn.RollbackToSnapshot(10)
	require.Error(t, err, "a ref that is a tag must not be rolled back as a branch")
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, `ref "feature" is a tag, not a branch`)

	require.Equal(t, TagRef, branchTxn.meta.refs["feature"].Type,
		"the rejected ref must keep its tag type")
	require.Equal(t, int64(30), branchTxn.meta.refs["feature"].SnapshotID)
	require.Empty(t, refAssertions(branchTxn), "a rejected rollback must stage no requirement")
}

// TestRollbackToSnapshotOnMainIsUnchanged is the steady-state case:
// a default transaction still rolls main back, and still refuses when only a branch has a head.
func TestRollbackToSnapshotOnMainIsUnchanged(t *testing.T) {
	t.Run("rolls main back", func(t *testing.T) {
		tbl := newRollbackBranchTable(t)
		txn := tbl.NewTransaction()

		require.NoError(t, txn.RollbackToSnapshot(10))
		require.Equal(t, int64(10), txn.meta.refs[MainBranch].SnapshotID)
		require.Equal(t, BranchRef, txn.meta.refs[MainBranch].Type)
		require.NotNil(t, txn.meta.currentSnapshotID)
		require.Equal(t, int64(10), *txn.meta.currentSnapshotID,
			"rolling main back must also move the current-snapshot pointer")
		requireUntouchedRollbackRefs(t, txn, MainBranch)
		requireContainsRefSnapshotRequirement(t, txn.reqs, MainBranch, new(int64(20)))
	})

	t.Run("refuses when only a branch has a head", func(t *testing.T) {
		txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
		require.NoError(t, txn.meta.AddSnapshot(&Snapshot{
			SnapshotID:     10,
			SequenceNumber: 1,
			ManifestList:   "mem://default/table-location/metadata/manifest-10.avro",
			Summary:        &Summary{Operation: OpAppend},
			TimestampMs:    time.Now().UnixMilli(),
		}))
		require.NoError(t, txn.meta.SetSnapshotRef("feature", 10, BranchRef))

		err := txn.RollbackToSnapshot(10)
		require.Error(t, err, "main has no head, so a main transaction cannot roll back")
		require.Equal(t, int64(10), txn.meta.refs["feature"].SnapshotID,
			"a failed main rollback must not touch the branch that does have a head")
	})
}

// TestRollbackToSnapshotSharesOneBaseAssertionWithProducer covers an interaction branch scoping enables:
// both now assert one ref, so either order must keep the base head pinned.
func TestRollbackToSnapshotSharesOneBaseAssertionWithProducer(t *testing.T) {
	producerAssertion := func(txn *Transaction) error {
		return txn.apply(nil, []Requirement{
			AssertRefSnapshotID("feature", new(int64(30))),
		})
	}

	requireSingleBaseFeatureAssertion := func(t *testing.T, txn *Transaction) {
		t.Helper()

		asserts := refAssertions(txn)
		require.Len(t, asserts, 1, "the producer and rollback assertions must collapse to one")
		require.Equal(t, "feature", asserts[0].Ref)
		require.NotNil(t, asserts[0].SnapshotID)
		require.Equal(t, int64(30), *asserts[0].SnapshotID,
			"the surviving assertion must pin the base head, not the rolled-back id")
	}

	t.Run("producer then rollback", func(t *testing.T) {
		tbl := newRollbackBranchTable(t)
		txn, err := tbl.NewTransactionOnBranch("feature")
		require.NoError(t, err)

		require.NoError(t, producerAssertion(txn))
		require.NoError(t, txn.RollbackToSnapshot(10))

		require.Equal(t, int64(10), txn.meta.refs["feature"].SnapshotID)
		requireSingleBaseFeatureAssertion(t, txn)
	})

	t.Run("rollback then producer", func(t *testing.T) {
		tbl := newRollbackBranchTable(t)
		txn, err := tbl.NewTransactionOnBranch("feature")
		require.NoError(t, err)

		require.NoError(t, txn.RollbackToSnapshot(10))
		require.NoError(t, producerAssertion(txn))

		require.Equal(t, int64(10), txn.meta.refs["feature"].SnapshotID)
		requireSingleBaseFeatureAssertion(t, txn)
	})
}

// TestRollbackToSnapshotCommitRejectsBranchTurnedTag covers the type-changing race:
// a branch replaced by a same-id tag before commit must fail, since the id assertion alone still holds.
func TestRollbackToSnapshotCommitRejectsBranchTurnedTag(t *testing.T) {
	tbl := newRollbackBranchTable(t)
	baseMeta := tbl.Metadata()

	tagBuilder, err := MetadataBuilderFromBase(baseMeta, "")
	require.NoError(t, err)
	require.NoError(t, tagBuilder.RemoveSnapshotRef("feature"))
	require.NoError(t, tagBuilder.SetSnapshotRef("feature", 30, TagRef))
	tagMeta, err := tagBuilder.Build()
	require.NoError(t, err)

	cat := &headTrackingCatalog{metadata: tagMeta}
	raced := New(tbl.Identifier(), baseMeta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)

	txn, err := raced.NewTransactionOnBranch("feature")
	require.NoError(t, err)
	require.NoError(t, txn.RollbackToSnapshot(10))

	_, err = txn.Commit(t.Context())
	require.Error(t, err, "a branch replaced by a tag must fail the commit, not be rolled back")
	require.ErrorContains(t, err, "tags cannot be transaction targets")
	require.Equal(t, int32(1), cat.attempts.Load(), "a type conflict must not be retried")
}

type reqCapturingCatalog struct {
	metadata Metadata
	reqs     [][]Requirement
}

func (c *reqCapturingCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	return New(ident, c.metadata, "",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, c), nil
}

func (c *reqCapturingCatalog) CommitTable(_ context.Context, _ Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	c.reqs = append(c.reqs, reqs)
	meta, err := UpdateTableMetadata(c.metadata, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.metadata = meta

	return meta, "", nil
}

func refRequirements(t *testing.T, reqs []Requirement, ref string) []*assertRefSnapshotID {
	t.Helper()

	var out []*assertRefSnapshotID
	for _, r := range reqs {
		if r.GetType() != reqAssertRefSnapshotID {
			continue
		}
		req, ok := r.(*assertRefSnapshotID)
		require.True(t, ok, "requirement of type %s must be an *assertRefSnapshotID", r.GetType())
		if req.Ref == ref {
			out = append(out, req)
		}
	}

	return out
}

func soleRefRequirement(t *testing.T, reqs []Requirement, ref string) *assertRefSnapshotID {
	t.Helper()

	found := refRequirements(t, reqs, ref)
	require.Len(t, found, 1, "expected exactly one snapshot-id assertion for ref %q", ref)

	return found[0]
}

func metadataWithRef(t *testing.T, base Metadata, name string, refType RefType) Metadata {
	t.Helper()

	head := base.SnapshotByName(MainBranch)
	require.NotNil(t, head, "base must have a main branch head")

	builder, err := MetadataBuilderFromBase(base, "")
	require.NoError(t, err)
	require.NoError(t, builder.SetSnapshotRef(name, head.SnapshotID, refType))
	out, err := builder.Build()
	require.NoError(t, err)

	return out
}

func multiTableTestTable(t *testing.T, meta Metadata) *Table {
	t.Helper()

	return New(Identifier{"db", "multi-table"}, meta, "metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		&headTrackingCatalog{metadata: meta})
}

// Why: TableCommit copied the staged requirements verbatim, and metadata-only transactions
// stage no ref requirement of their own.
func TestTableCommitFencesTargetBranch(t *testing.T) {
	head := int64(100)

	t.Run("metadata-only transaction pins the base branch head", func(t *testing.T) {
		base := newConflictTestMetadata(t, &head)
		tx := multiTableTestTable(t, base).NewTransaction()
		require.NoError(t, tx.SetProperties(iceberg.Properties{"offsets": "42"}))

		tc, err := tx.TableCommit()
		require.NoError(t, err)

		req := soleRefRequirement(t, tc.Requirements, MainBranch)
		require.NotNil(t, req.SnapshotID)
		assert.Equal(t, head, *req.SnapshotID)
		assert.True(t, req.requireBranch, "the target ref must be asserted as a branch")

		assert.NoError(t, req.Validate(base))
		err = req.Validate(graftSnapshotOnto(t, base, MainBranch, 200))
		require.Error(t, err, "a concurrent snapshot on main must fail the assertion")
		assert.ErrorContains(t, err, "has changed")
	})

	t.Run("explicit ref assertion is kept without duplication", func(t *testing.T) {
		base := newConflictTestMetadata(t, &head)
		tx := multiTableTestTable(t, base).NewTransaction()
		require.NoError(t, tx.AssertRefSnapshotID(MainBranch))
		require.NoError(t, tx.SetProperties(iceberg.Properties{"offsets": "42"}))

		tc, err := tx.TableCommit()
		require.NoError(t, err)

		req := soleRefRequirement(t, tc.Requirements, MainBranch)
		require.NotNil(t, req.SnapshotID)
		assert.Equal(t, head, *req.SnapshotID)
	})

	t.Run("branch transaction pins only that branch", func(t *testing.T) {
		base := metadataWithRef(t, newConflictTestMetadata(t, &head), "audit", BranchRef)
		tx, err := multiTableTestTable(t, base).NewTransactionOnBranch("audit")
		require.NoError(t, err)
		require.NoError(t, tx.SetProperties(iceberg.Properties{"offsets": "42"}))

		tc, err := tx.TableCommit()
		require.NoError(t, err)

		req := soleRefRequirement(t, tc.Requirements, "audit")
		require.NotNil(t, req.SnapshotID)
		assert.Equal(t, head, *req.SnapshotID)
		assert.Empty(t, refRequirements(t, tc.Requirements, MainBranch),
			"a branch transaction must not fence main")
	})

	t.Run("absent target branch requires absence", func(t *testing.T) {
		base := newConflictTestMetadata(t, &head)
		tx, err := multiTableTestTable(t, base).NewTransactionOnBranch("audit")
		require.NoError(t, err)
		require.NoError(t, tx.SetProperties(iceberg.Properties{"offsets": "42"}))

		tc, err := tx.TableCommit()
		require.NoError(t, err)

		req := soleRefRequirement(t, tc.Requirements, "audit")
		assert.Nil(t, req.SnapshotID, "a branch absent on the base must be required to stay absent")

		assert.NoError(t, req.Validate(base))
		err = req.Validate(metadataWithRef(t, base, "audit", BranchRef))
		require.Error(t, err)
		assert.ErrorContains(t, err, "created concurrently")
	})

	// The branch-typed assertion is client-side only: requireBranch has no wire form, so a REST catalog
	// enforces snapshot-id equality alone.
	t.Run("target name created as a tag is rejected locally", func(t *testing.T) {
		base := newConflictTestMetadata(t, &head)
		tx, err := multiTableTestTable(t, base).NewTransactionOnBranch("audit")
		require.NoError(t, err)
		require.NoError(t, tx.SetProperties(iceberg.Properties{"offsets": "42"}))

		tc, err := tx.TableCommit()
		require.NoError(t, err)

		req := soleRefRequirement(t, tc.Requirements, "audit")
		err = req.Validate(metadataWithRef(t, base, "audit", TagRef))
		require.Error(t, err)
		assert.ErrorContains(t, err, "tags cannot be transaction targets")
	})

	t.Run("repeated calls are stable and leave the transaction unchanged", func(t *testing.T) {
		base := newConflictTestMetadata(t, &head)
		tx := multiTableTestTable(t, base).NewTransaction()
		require.NoError(t, tx.AssertRefSnapshotID(MainBranch))
		require.NoError(t, tx.SetProperties(iceberg.Properties{"offsets": "42"}))

		staged := soleRefRequirement(t, tx.reqs, MainBranch)
		require.False(t, staged.requireBranch,
			"the staged requirement starts untyped; the payload upgrade must not happen in place")

		first, err := tx.TableCommit()
		require.NoError(t, err)
		second, err := tx.TableCommit()
		require.NoError(t, err)

		assert.Equal(t, first.Requirements, second.Requirements)
		assert.Len(t, tx.reqs, 1)
		assert.False(t, staged.requireBranch,
			"building the payload must not mutate the transaction's own requirements")
	})
}

// Why: whole-list equality, so any future divergence between the two paths fails here
// rather than only when a ref requirement goes missing.
func TestTableCommitRequirementsMatchCommit(t *testing.T) {
	head := int64(100)

	for _, branch := range []string{MainBranch, "audit"} {
		t.Run(branch, func(t *testing.T) {
			base := metadataWithRef(t, newConflictTestMetadata(t, &head), "audit", BranchRef)

			cat := &reqCapturingCatalog{metadata: base}
			committed := New(Identifier{"db", "multi-table"}, base, "metadata.json",
				func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
			payload := multiTableTestTable(t, base)

			// The catalog advances its metadata on commit; both sides must still derive their requirements
			// from the same base.
			require.Equal(t, base, committed.Metadata())
			require.Equal(t, base, payload.Metadata())

			txCommit, err := committed.NewTransactionOnBranch(branch)
			require.NoError(t, err)
			require.NoError(t, txCommit.SetProperties(iceberg.Properties{"offsets": "42"}))
			_, err = txCommit.Commit(t.Context())
			require.NoError(t, err)
			require.Len(t, cat.reqs, 1)

			txPayload, err := payload.NewTransactionOnBranch(branch)
			require.NoError(t, err)
			require.NoError(t, txPayload.SetProperties(iceberg.Properties{"offsets": "42"}))
			tc, err := txPayload.TableCommit()
			require.NoError(t, err)

			assert.Equal(t, cat.reqs[0], tc.Requirements,
				"a multi-table payload must carry the same fencing as Commit")
		})
	}
}

// Why: a producer stages its own ref assertion, which must be reused rather than duplicated.
func TestTableCommitWithSnapshotProducerPinsBaseHead(t *testing.T) {
	tbl, _, _ := newProducerAssertRefTable(t)

	seed := tbl.NewTransaction()
	require.NoError(t, seed.AddDataFilesByPath(t.Context(), nil, nil, false))
	tbl, err := seed.Commit(t.Context())
	require.NoError(t, err)

	baseHead := tbl.CurrentSnapshot()
	require.NotNil(t, baseHead)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), nil, nil, false))

	tc, err := tx.TableCommit()
	require.NoError(t, err)

	req := soleRefRequirement(t, tc.Requirements, MainBranch)
	require.NotNil(t, req.SnapshotID)
	assert.Equal(t, baseHead.SnapshotID, *req.SnapshotID)
	assert.True(t, req.requireBranch, "the target ref must be asserted as a branch")

	staged, err := tx.StagedTable()
	require.NoError(t, err)
	stagedHead := staged.CurrentSnapshot()
	require.NotNil(t, stagedHead)
	assert.NotEqual(t, stagedHead.SnapshotID, *req.SnapshotID,
		"the assertion must not name a snapshot the catalog has never seen")
}

// Why: a transaction with nothing to commit enforces nothing on the single-table path either.
func TestTableCommitWithoutUpdatesStaysEmpty(t *testing.T) {
	head := int64(100)
	base := newConflictTestMetadata(t, &head)

	tx := multiTableTestTable(t, base).NewTransaction()
	require.NoError(t, tx.AssertRefSnapshotID(MainBranch))

	tc, err := tx.TableCommit()
	require.NoError(t, err)

	assert.Equal(t, []Requirement{}, tc.Requirements, "an empty payload must serialize as [], not null")
	assert.Equal(t, []Update{}, tc.Updates, "an empty payload must serialize as [], not null")
}

func TestTransactionApplyDuplicateRequirementWithUpdates(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure=%t", fail), func(t *testing.T) {
			txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)
			requirement := AssertCurrentSchemaID(0)
			require.NoError(t, txn.apply(nil, []Requirement{requirement}))
			before, err := txn.meta.Build()
			require.NoError(t, err)
			original := txn.meta
			updates := []Update{NewSetPropertiesUpdate(iceberg.Properties{"test-key": "test-value"})}
			if fail {
				updates = append(updates, NewSetCurrentSchemaUpdate(9999))
			}
			err = txn.apply(updates, []Requirement{requirement})
			require.Equal(t, []Requirement{requirement}, txn.reqs)
			after, buildErr := txn.meta.Build()
			require.NoError(t, buildErr)
			if fail {
				require.Error(t, err)
				require.Same(t, original, txn.meta)
				require.True(t, before.Equals(after))

				return
			}
			require.NoError(t, err)
			require.NotSame(t, original, txn.meta)
			require.Equal(t, "test-value", after.Properties()["test-key"])
			require.Empty(t, before.Properties()["test-key"])
		})
	}
}

// Why: StagedTable read the transaction's metadata builder without the
// transaction lock while apply swaps it, a data race under -race.
// Condition: StagedTable and SetProperties run concurrently on one transaction.
// Assertion: both succeed with no race reported, and the final staged view
// has every property.
func TestTransactionStagedTableConcurrentWithSetProperties(t *testing.T) {
	txn := createTestTransaction(t, iceio.LocalFS{}, *iceberg.UnpartitionedSpec)

	const n = 50
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range n {
			assert.NoError(t, txn.SetProperties(iceberg.Properties{fmt.Sprintf("k%d", i): "v"}))
		}
	})
	wg.Go(func() {
		for range n {
			_, err := txn.StagedTable()
			assert.NoError(t, err)
		}
	})
	wg.Wait()

	staged, err := txn.StagedTable()
	require.NoError(t, err)
	for i := range n {
		assert.Equal(t, "v", staged.Properties()[fmt.Sprintf("k%d", i)])
	}
}

// Why: ExpireSnapshots swaps t.tbl under the transaction lock, and StagedTable
// read t.tbl's fields after releasing it.
// Condition: StagedTable and ExpireSnapshots run concurrently on one transaction.
// Assertion: both succeed with no race reported.
func TestTransactionStagedTableConcurrentWithExpireSnapshots(t *testing.T) {
	txn := createTestTransaction(t, iceio.LocalFS{}, *iceberg.UnpartitionedSpec)

	const n = 3000
	var wg sync.WaitGroup
	wg.Go(func() {
		for range n {
			assert.NoError(t, txn.ExpireSnapshots(t.Context()))
		}
	})
	wg.Go(func() {
		for range n {
			_, err := txn.StagedTable()
			assert.NoError(t, err)
		}
	})
	wg.Wait()
}

// Why: Scan read the transaction's metadata builder without the transaction
// lock while apply swaps it, a data race under -race.
// Condition: Scan and SetProperties run concurrently on one transaction.
// Assertion: both succeed with no race reported, and the final scan sees
// every property.
func TestTransactionScanConcurrentWithSetProperties(t *testing.T) {
	txn := createTestTransaction(t, iceio.LocalFS{}, *iceberg.UnpartitionedSpec)

	const n = 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		for i := range n {
			assert.NoError(t, txn.SetProperties(iceberg.Properties{fmt.Sprintf("k%d", i): "v"}))
		}
	})
	wg.Go(func() {
		<-start
		for range n {
			_, err := txn.Scan()
			assert.NoError(t, err)
		}
	})
	close(start)
	wg.Wait()

	scan, err := txn.Scan()
	require.NoError(t, err)
	for i := range n {
		assert.Equal(t, "v", scan.metadata.Properties()[fmt.Sprintf("k%d", i)])
	}
}

// Why: ExpireSnapshots swaps t.tbl under the transaction lock, and Scan read
// t.tbl's fields without it.
// Condition: Scan and ExpireSnapshots run concurrently on one transaction.
// Assertion: both succeed with no race reported.
func TestTransactionScanConcurrentWithExpireSnapshots(t *testing.T) {
	txn := createTestTransaction(t, iceio.LocalFS{}, *iceberg.UnpartitionedSpec)

	const n = 3000
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		for range n {
			assert.NoError(t, txn.ExpireSnapshots(t.Context()))
		}
	})
	wg.Go(func() {
		<-start
		for range n {
			_, err := txn.Scan()
			assert.NoError(t, err)
		}
	})
	close(start)
	wg.Wait()
}

// Why: ExpireSnapshots swaps t.tbl and t.meta under the transaction lock, and
// the write paths read them (and stage on the transaction) without it.
// Condition: Append, SetLocation and ExpireSnapshots run concurrently on one
// transaction.
// Assertion: all succeed and no race is reported.
func TestTransactionWritePathsConcurrentWithExpireSnapshots(t *testing.T) {
	txn, _ := createTestTransactionWithMemIO(t, *iceberg.UnpartitionedSpec)

	arrowSchema, err := SchemaToArrowSchema(simpleSchema(), nil, false, false)
	require.NoError(t, err)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema,
		[]string{`[{"id":1}]`})
	require.NoError(t, err)
	defer data.Release()

	const n = 500
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		for range n {
			assert.NoError(t, txn.ExpireSnapshots(t.Context()))
		}
	})
	wg.Go(func() {
		<-start
		for range 20 {
			rdr := array.NewTableReader(data, -1)
			err := txn.Append(t.Context(), rdr, nil)
			rdr.Release()
			assert.NoError(t, err)
		}
	})
	wg.Go(func() {
		<-start
		for range n {
			assert.NoError(t, txn.SetLocation("mem://default/table-location"))
		}
	})
	close(start)
	wg.Wait()
}

// Why: with refs-only snapshot history, ExpireSnapshots loads full history and
// replaces t.tbl with a different table, which Scan must not read unlocked.
// Condition: Scan runs concurrently with the ExpireSnapshots call that swaps
// a refs-only t.tbl for its full-history reload.
// Assertion: both succeed with no race reported, and each transaction ends
// up on the full-history table.
func TestTransactionScanConcurrentWithRefsOnlyExpireSnapshots(t *testing.T) {
	meta, err := NewMetadata(simpleSchema(), iceberg.UnpartitionedSpec, UnsortedSortOrder, "table-location", nil)
	require.NoError(t, err)
	cat := &fullHistoryReloadCatalog{
		refsOnlyReloadCatalog: &refsOnlyReloadCatalog{reqValidatingCatalog: &reqValidatingCatalog{metadata: meta}},
		location:              "metadata.json",
	}

	// ExpireSnapshots swaps t.tbl only once per transaction, so race a fresh
	// transaction each round.
	const rounds = 200
	for range rounds {
		tbl := New(Identifier{"db", "tbl"}, meta, "metadata.json", func(context.Context) (iceio.IO, error) {
			return iceio.LocalFS{}, nil
		}, cat, WithSnapshotHistoryLimitedToRefs(true))
		txn := tbl.NewTransaction()
		refsOnly := txn.tbl

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			<-start
			assert.NoError(t, txn.ExpireSnapshots(t.Context()))
		})
		wg.Go(func() {
			<-start
			for range 20 {
				_, err := txn.Scan()
				assert.NoError(t, err)
			}
		})
		close(start)
		wg.Wait()

		require.NotSame(t, refsOnly, txn.tbl, "ExpireSnapshots must swap in the full-history table")
		require.False(t, txn.tbl.snapshotHistoryRefsOnly)
	}
	assert.Equal(t, rounds, cat.fullLoads)
}
