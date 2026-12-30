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

package table_test

// Delete-file removals are resolved against the snapshot the writer
// built on — removal identity is snapshot-relative. These tests pin
// that commits carrying such removals fail on the first CAS conflict
// (ErrCommitFailed, exactly one CommitTable attempt) instead of
// entering doCommit's refresh-and-replay, and that removal-free
// commits keep replaying.

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newNoReplayV3Table builds a v3 merge-on-read table with retries
// enabled against a requirement-enforcing catalog, so a stale
// AssertRefSnapshotID fails the first CommitTable attempt and would
// arm refresh-and-replay for replayable commits.
func newNoReplayV3Table(t *testing.T) (*table.Table, *concurrentTestCatalog) {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion:        "3",
			table.WriteDeleteModeKey:           table.WriteModeMergeOnRead,
			table.CommitNumRetriesKey:          "2",
			table.CommitMinRetryWaitMsKey:      "1",
			table.CommitMaxRetryWaitMsKey:      "2",
			table.CommitTotalRetryTimeoutMsKey: "1000",
		})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "no_replay_removals"}, meta, metaLoc, fsF, cat), cat
}

// Why: a v3 merge-on-read delete that supersedes an existing deletion
// vector commits a ref-keyed DV removal. If that commit entered
// refresh-and-replay after a CAS conflict, the peer's replacement DV
// would be inherited from the fresh base while the stale removal
// replays as a no-op — two live DVs on one data file, which the v3
// spec forbids ("at most one deletion vector per data file").
// Condition: a data file carries DV1; a peer supersedes DV1 with its
// own merged DV; a stale writer (still seeing DV1 live) then commits
// its own supersession with retries enabled.
// Assertion: the stale commit fails wrapping ErrCommitFailed after
// exactly one CommitTable attempt (no replay), the re-commit finds the
// branch moved and is refused before the catalog, and the table carries
// exactly one live DV — the peer's — so only the peer's deletes apply.
func TestMoRDeleteSupersedingDVFailsInsteadOfReplaying(t *testing.T) {
	ctx := context.Background()
	tbl, cat := newNoReplayV3Table(t)
	tbl = appendTenRows(t, tbl)

	// First delete writes DV1 against the single data file. No prior DV
	// exists, so this commit carries no removals and is replayable.
	tbl, err := tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(7)), nil)
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	dataFilePath := tasks[0].File.FilePath()
	require.Len(t, deleteEntriesReferencing(t, tbl, map[string]struct{}{dataFilePath: {}}), 1,
		"setup: exactly one live DV must reference the data file")

	// Stage the stale writer's supersession first, from the current
	// view: it folds DV1 into a merged DV and marks DV1 for removal.
	staleTxn := tbl.NewTransaction()
	require.NoError(t, staleTxn.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(3)), nil))

	// Peer supersedes DV1 from the same view and wins the race.
	staleHead := tbl.CurrentSnapshot().SnapshotID
	peer, err := tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
	require.NoError(t, err)

	attemptsBefore := cat.attempts.Load()
	_, err = staleTxn.Commit(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, table.ErrCommitFailed)
	assert.Equal(t, attemptsBefore+1, cat.attempts.Load(),
		"a commit carrying DV removals must fail on the first CAS conflict, not refresh-and-replay")

	assert.NotErrorIs(t, err, table.ErrTransactionUnusable)
	assert.Contains(t, err.Error(), "reload the table and rebuild the removals")

	attemptsBefore = cat.attempts.Load()
	_, err = staleTxn.Commit(ctx)
	require.ErrorIs(t, err, table.ErrTransactionUnusable)
	assert.EqualError(t, err, fmt.Sprintf("transaction cannot be committed again: requirement no longer holds after refresh "+
		"(commit carries snapshot-relative delete-file removals and cannot be replayed; reload the table and rebuild the removals): "+
		"requirement failed: branch \"main\" has changed: expected id %d, found %d", staleHead, peer.CurrentSnapshot().SnapshotID))
	assert.Equal(t, attemptsBefore, cat.attempts.Load(), "the re-commit must stop before the catalog")

	// The table is uncorrupted: exactly one live DV (the peer's merged
	// one) references the data file, and only the peer's deletes apply.
	committed, err := cat.LoadTable(ctx, table.Identifier{"db", "no_replay_removals"})
	require.NoError(t, err)
	assert.Len(t, deleteEntriesReferencing(t, committed, map[string]struct{}{dataFilePath: {}}), 1,
		"the data file must carry exactly one live DV: the peer's")
	assert.Equal(t, []int64{1, 3, 4, 5, 6, 8, 9, 10}, idsInTable(t, committed),
		"ids 2 and 7 are deleted by the peer's merged DV; the stale delete of id 3 must not have landed")
}

// Why: ReplaceFiles resolves deleteFilesToRemove against the snapshot
// the writer built on. If the commit entered refresh-and-replay, a
// peer's concurrently added delete file would be inherited against a
// data file the replay simultaneously removes: the peer's delete
// silently no-ops and its deleted row resurrects inside the compacted
// replacement. The pre-flight serializable validator does not catch
// this — it only inspects the peer's added data files.
// Condition: a compaction-style ReplaceFiles (replace the data file,
// remove its fully-applied position delete) races a peer that commits
// a new position delete against the same data file, with retries
// enabled.
// Assertion: exactly one CommitTable attempt, error wraps
// ErrCommitFailed, and the table still reflects only the peer's
// commit (both deletes live, no resurrected row).
func TestReplaceFilesWithRemovalsFailsInsteadOfReplaying(t *testing.T) {
	tbl, cat := newConcurrentRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc,
		`[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}, {"id": 3, "data": "gamma"}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	// Add a position delete for row 1 (id 2) so there is a delete file
	// for the compaction to remove.
	posDelPath := tbl.Location() + "/data/pos-del-001.parquet"
	writeParquetFile(t, posDelPath, table.PositionalDeleteArrowSchema,
		`[{"file_path": "`+dataPath+`", "pos": 1}]`)
	posDelBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		posDelPath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	require.NoError(t, err)
	tx2 := tbl.NewTransaction()
	rd := tx2.NewRowDelta(nil)
	rd.AddDeletes(posDelBuilder.Build())
	require.NoError(t, rd.Commit(t.Context()))
	tbl, err = tx2.Commit(t.Context())
	require.NoError(t, err)

	// Stage the stale compaction from the current view: replace the
	// data file with its compacted form and remove the applied delete.
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Len(t, tasks[0].DeleteFiles, 1)

	compactedPath := tbl.Location() + "/data/data-compacted.parquet"
	writeParquetFile(t, compactedPath, arrowSc,
		`[{"id": 1, "data": "alpha"}, {"id": 3, "data": "gamma"}]`)
	compactedBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		compactedPath, iceberg.ParquetFile, nil, nil, nil, 2, 512)
	require.NoError(t, err)

	staleTxn := tbl.NewTransaction()
	require.NoError(t, staleTxn.ReplaceFiles(t.Context(),
		[]iceberg.DataFile{tasks[0].File},
		[]iceberg.DataFile{compactedBuilder.Build()},
		tasks[0].DeleteFiles,
		nil,
	))

	// Peer commits a new position delete for row 0 (id 1) against the
	// same data file from the same view and wins the race. A delete
	// file is invisible to the serializable added-data-files validator,
	// so without the noReplay guard the stale compaction would replay:
	// it removes the data file the peer's delete references, silently
	// no-oping that delete and resurrecting id 1 in the compacted file.
	peerDelPath := tbl.Location() + "/data/pos-del-peer.parquet"
	writeParquetFile(t, peerDelPath, table.PositionalDeleteArrowSchema,
		`[{"file_path": "`+dataPath+`", "pos": 0}]`)
	peerDelBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		peerDelPath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	require.NoError(t, err)
	peerTxn := tbl.NewTransaction()
	peerRd := peerTxn.NewRowDelta(nil)
	peerRd.AddDeletes(peerDelBuilder.Build())
	require.NoError(t, peerRd.Commit(t.Context()))
	_, err = peerTxn.Commit(t.Context())
	require.NoError(t, err)

	attemptsBefore := cat.attempts.Load()
	_, err = staleTxn.Commit(t.Context())
	require.Error(t, err)
	assert.ErrorIs(t, err, table.ErrCommitFailed)
	assert.Equal(t, attemptsBefore+1, cat.attempts.Load(),
		"a ReplaceFiles carrying delete-file removals must fail on the first CAS conflict, not refresh-and-replay")

	// Only the peer's commit landed: both position deletes still apply
	// to the original data file and the compacted file is absent.
	committed, err := cat.LoadTable(t.Context(), table.Identifier{"db", "concurrent_rewrite"})
	require.NoError(t, err)
	assert.Equal(t, []int64{3}, idsInTable(t, committed),
		"the stale compaction must not have landed; ids 1 and 2 stay deleted by the live position deletes")
}

// A peer snapshot on another branch leaves main and every requirement
// unchanged but takes the staged snapshot's sequence number. The resume of a
// non-replayable compaction rebuilds onto the same pinned parent and lands.
func TestReplaceFilesWithRemovalsResumesAfterPeerOnAnotherBranch(t *testing.T) {
	tbl, _ := newConcurrentRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	dataPath := tbl.Location() + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc,
		`[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}, {"id": 3, "data": "gamma"}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	posDelPath := tbl.Location() + "/data/pos-del-001.parquet"
	writeParquetFile(t, posDelPath, table.PositionalDeleteArrowSchema,
		`[{"file_path": "`+dataPath+`", "pos": 1}]`)
	tx2 := tbl.NewTransaction()
	rd := tx2.NewRowDelta(nil)
	rd.AddDeletes(newPosDeleteFile(t, posDelPath))
	require.NoError(t, rd.Commit(t.Context()))
	tbl, err = tx2.Commit(t.Context())
	require.NoError(t, err)
	mainHead := tbl.CurrentSnapshot().SnapshotID

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	compactedPath := tbl.Location() + "/data/data-compacted.parquet"
	writeParquetFile(t, compactedPath, arrowSc, `[{"id": 1, "data": "alpha"}, {"id": 3, "data": "gamma"}]`)
	compacted, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		compactedPath, iceberg.ParquetFile, nil, nil, nil, 2, 512)
	require.NoError(t, err)
	staleTxn := tbl.NewTransaction()
	require.NoError(t, staleTxn.ReplaceFiles(t.Context(),
		[]iceberg.DataFile{tasks[0].File}, []iceberg.DataFile{compacted.Build()}, tasks[0].DeleteFiles, nil))

	peerPath := tbl.Location() + "/data/data-peer.parquet"
	writeParquetFile(t, peerPath, arrowSc, `[{"id": 9, "data": "peer"}]`)
	peerTxn, err := tbl.NewTransactionOnBranch("other")
	require.NoError(t, err)
	require.NoError(t, peerTxn.AddDataFilesByPath(t.Context(), []string{peerPath}, nil, false))
	_, err = peerTxn.Commit(t.Context())
	require.NoError(t, err)

	_, err = staleTxn.Commit(t.Context())
	require.ErrorIs(t, err, table.ErrCommitFailed)
	require.NotErrorIs(t, err, table.ErrTransactionUnusable)
	assert.Contains(t, err.Error(), "reload the table and rebuild the removals")

	committed, err := staleTxn.Commit(t.Context())
	require.NoError(t, err)
	head := committed.CurrentSnapshot()
	require.NotNil(t, head.ParentSnapshotID)
	assert.Equal(t, mainHead, *head.ParentSnapshotID, "the resume must keep the pinned parent")
	assert.Equal(t, []int64{1, 3}, idsInTable(t, committed))
	assert.Empty(t, deleteEntriesReferencing(t, committed, map[string]struct{}{dataPath: {}, compactedPath: {}}),
		"the compaction removed the only live delete")
	other := committed.Metadata().SnapshotByName("other")
	require.NotNil(t, other.ParentSnapshotID)
	assert.Equal(t, mainHead, *other.ParentSnapshotID, "the peer branch is untouched")
}

// A peer that removed a file this compaction replaces makes the resume's
// rebuild fail the same way on every later attempt, so the transaction
// must become unusable.
func TestReplaceFilesResumeAfterPeerRemovedInputIsUnusable(t *testing.T) {
	tbl, cat := newConcurrentRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	dataPath := tbl.Location() + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	require.NoError(t, tx.SetProperties(iceberg.Properties{table.CommitNumRetriesKey: "0"}))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	replacement := func(name string) iceberg.DataFile {
		path := tbl.Location() + "/data/" + name + ".parquet"
		writeParquetFile(t, path, arrowSc, `[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}]`)
		b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
			path, iceberg.ParquetFile, nil, nil, nil, 2, 512)
		require.NoError(t, err)

		return b.Build()
	}

	staleTxn := tbl.NewTransaction()
	require.NoError(t, staleTxn.ReplaceFiles(t.Context(),
		[]iceberg.DataFile{tasks[0].File}, []iceberg.DataFile{replacement("stale")}, nil, nil))

	peerTxn := tbl.NewTransaction()
	require.NoError(t, peerTxn.ReplaceFiles(t.Context(),
		[]iceberg.DataFile{tasks[0].File}, []iceberg.DataFile{replacement("peer")}, nil, nil))
	_, err = peerTxn.Commit(t.Context())
	require.NoError(t, err)

	_, err = staleTxn.Commit(t.Context())
	require.ErrorIs(t, err, table.ErrCommitFailed)
	require.NotErrorIs(t, err, table.ErrTransactionUnusable)

	attempts := cat.attempts.Load()
	_, err = staleTxn.Commit(t.Context())
	require.ErrorIs(t, err, table.ErrTransactionUnusable)
	require.ErrorIs(t, err, table.ErrCommitDiverged)
	require.NotErrorIs(t, err, table.ErrCommitFailed, "a caller retrying on ErrCommitFailed must stop")
	assert.EqualError(t, err, fmt.Sprintf("transaction cannot be committed again: files to rewrite were removed: "+
		"commit diverged: base snapshot is no longer on the branch: 1 data file(s) to rewrite are no longer on the branch head, e.g. [%q]", dataPath))
	assert.NotContains(t, err.Error(), "refresh and try again")
	assert.Equal(t, attempts, cat.attempts.Load(), "the resume must stop before the catalog")

	_, err = staleTxn.Commit(t.Context())
	require.ErrorIs(t, err, table.ErrTransactionUnusable)
	assert.Equal(t, attempts, cat.attempts.Load())
}

// Regression guard: the noReplay flag must not leak to commits that
// remove only data files. Those removals are path-keyed and the retry
// rebuild fails terminally when the path is gone from the fresh base,
// so refresh-and-replay stays sound (and enabled) for them.
// Condition: a data-only ReplaceFiles races a peer append, with
// retries enabled and snapshot isolation (so the peer's append is not
// itself a semantic conflict).
// Assertion: the commit succeeds on the second CommitTable attempt and
// the final table contains both writers' files.
func TestReplaceFilesDataOnlyStillReplays(t *testing.T) {
	tbl, cat := newConcurrentRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc,
		`[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	// Overwrites validate added data files under the default
	// serializable isolation; relax to snapshot so the peer's append is
	// not rejected as a semantic conflict and the replay itself is
	// exercised.
	require.NoError(t, tx.SetProperties(iceberg.Properties{
		table.WriteUpdateIsolationLevelKey: string(table.IsolationSnapshot),
	}))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)

	compactedPath := tbl.Location() + "/data/data-compacted.parquet"
	writeParquetFile(t, compactedPath, arrowSc,
		`[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}]`)
	compactedBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		compactedPath, iceberg.ParquetFile, nil, nil, nil, 2, 512)
	require.NoError(t, err)

	staleTxn := tbl.NewTransaction()
	require.NoError(t, staleTxn.ReplaceFiles(t.Context(),
		[]iceberg.DataFile{tasks[0].File},
		[]iceberg.DataFile{compactedBuilder.Build()},
		nil,
		nil,
	))

	// Peer appends from the same view and wins the race.
	peerPath := tbl.Location() + "/data/data-peer.parquet"
	writeParquetFile(t, peerPath, arrowSc, `[{"id": 100, "data": "peer"}]`)
	peerTxn := tbl.NewTransaction()
	require.NoError(t, peerTxn.AddDataFilesByPath(t.Context(), []string{peerPath}, nil, false))
	_, err = peerTxn.Commit(t.Context())
	require.NoError(t, err)

	attemptsBefore := cat.attempts.Load()
	committed, err := staleTxn.Commit(t.Context())
	require.NoError(t, err, "a removal-free replace must still refresh-and-replay to success")
	assert.Equal(t, attemptsBefore+2, cat.attempts.Load(),
		"expected exactly one conflict followed by one successful replay")
	assert.Equal(t, []int64{1, 2, 100}, idsInTable(t, committed),
		"the replay must inherit the peer's append alongside the compacted file")
}

// A copy-on-write delete that removes a deletion vector must fail on a concurrent append instead of retrying.
// Without a deletion vector, the same delete still retries and both writes land.
func TestCoWDeleteRemovingDVFailsInsteadOfReplaying(t *testing.T) {
	cases := []struct {
		name         string
		seededDVs    int
		wantAttempts int32
	}{
		{name: "file with a deletion vector fails on the first conflict", seededDVs: 1, wantAttempts: 1},
		{name: "file without a deletion vector still retries", seededDVs: 0, wantAttempts: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			tbl, cat := newNoReplayV3Table(t)
			tbl = appendTenRows(t, tbl)
			if tc.seededDVs > 0 {
				tbl = mergeOnReadDelete(t, tbl, 7)
			}
			require.Equal(t, tc.seededDVs, liveDVCount(t, tbl))

			tx := tbl.NewTransaction()
			require.NoError(t, tx.SetProperties(iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeCopyOnWrite}))
			tbl, err := tx.Commit(ctx)
			require.NoError(t, err)

			staleTxn := tbl.NewTransaction()
			require.NoError(t, staleTxn.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))

			appendRowsOnRef(t, tbl, table.MainBranch, 100)

			attemptsBefore := cat.attempts.Load()
			_, err = staleTxn.Commit(ctx)
			assert.Equal(t, attemptsBefore+tc.wantAttempts, cat.attempts.Load())

			committed, loadErr := cat.LoadTable(ctx, table.Identifier{"db", "no_replay_removals"})
			require.NoError(t, loadErr)
			if tc.seededDVs > 0 {
				require.Error(t, err)
				assert.ErrorIs(t, err, table.ErrCommitFailed)
				assert.Equal(t, []int64{1, 2, 3, 4, 5, 6, 8, 9, 10, 100}, idsInTable(t, committed),
					"only the peer's append landed; the stale delete of id 2 must not have")
			} else {
				require.NoError(t, err)
				assert.Equal(t, []int64{1, 3, 4, 5, 6, 7, 8, 9, 10, 100}, idsInTable(t, committed),
					"the delete replays over the peer's append, so both writers land")
			}
		})
	}
}

// A write to a missing branch is planned against main's head, so main is the
// snapshot its delete-file removals were resolved on. Such a commit must fail
// when main has moved, its resume must stop before the catalog, and it must
// still land when a peer only committed to another branch. A rollback of main
// causes no sequence number conflict, so only the main assertion catches it.
func TestNonReplayableCommitOnImplicitNewBranchPinsMain(t *testing.T) {
	const branch = "compaction"

	seedDataFile := func(t *testing.T) (*table.Table, *concurrentTestCatalog, string) {
		tbl, cat := newConcurrentRewriteTestTable(t)
		arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
		require.NoError(t, err)
		dataPath := tbl.Location() + "/data/data-001.parquet"
		writeParquetFile(t, dataPath, arrowSc,
			`[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}, {"id": 3, "data": "gamma"}]`)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)

		return tbl, cat, dataPath
	}
	commitPosDelete := func(t *testing.T, tbl *table.Table, dataPath string, pos int) *table.Table {
		path := fmt.Sprintf("%s/data/pos-del-%d.parquet", tbl.Location(), pos)
		writeParquetFile(t, path, table.PositionalDeleteArrowSchema,
			fmt.Sprintf(`[{"file_path": %q, "pos": %d}]`, dataPath, pos))
		tx := tbl.NewTransaction()
		rd := tx.NewRowDelta(nil)
		rd.AddDeletes(newPosDeleteFile(t, path))
		require.NoError(t, rd.Commit(t.Context()))
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)

		return tbl
	}
	compact := func(t *testing.T, tx *table.Transaction, tbl *table.Table, removeDeletes bool) {
		arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
		require.NoError(t, err)
		tasks, err := tbl.Scan().PlanFiles(t.Context())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		require.Len(t, tasks[0].DeleteFiles, 1)
		path := tbl.Location() + "/data/data-compacted.parquet"
		writeParquetFile(t, path, arrowSc, `[{"id": 1, "data": "alpha"}, {"id": 3, "data": "gamma"}]`)
		compacted, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
			path, iceberg.ParquetFile, nil, nil, nil, 2, 512)
		require.NoError(t, err)
		var deletes []iceberg.DataFile
		if removeDeletes {
			deletes = tasks[0].DeleteFiles
		}
		require.NoError(t, tx.ReplaceFiles(t.Context(), []iceberg.DataFile{tasks[0].File},
			[]iceberg.DataFile{compacted.Build()}, deletes, nil))
	}

	cases := []struct {
		name string
		// stage returns the uncommitted write to branch and a peer commit that moves main.
		stage   func(t *testing.T) (tbl *table.Table, cat *concurrentTestCatalog, tx *table.Transaction, moveMain func())
		wantIDs []int64
	}{
		{
			name: "ReplaceFiles removing a position delete",
			stage: func(t *testing.T) (*table.Table, *concurrentTestCatalog, *table.Transaction, func()) {
				tbl, cat, dataPath := seedDataFile(t)
				tbl = commitPosDelete(t, tbl, dataPath, 1)
				tx, err := tbl.NewTransactionOnBranch(branch)
				require.NoError(t, err)
				compact(t, tx, tbl, true)

				// The peer deletes id 3, which a rebased compaction would resurrect.
				return tbl, cat, tx, func() { commitPosDelete(t, tbl, dataPath, 2) }
			},
			wantIDs: []int64{1, 3},
		},
		{
			name: "RemoveDanglingDeleteFiles",
			stage: func(t *testing.T) (*table.Table, *concurrentTestCatalog, *table.Transaction, func()) {
				tbl, cat, dataPath := seedDataFile(t)
				tbl = commitPosDelete(t, tbl, dataPath, 1)
				compaction := tbl.NewTransaction()
				compact(t, compaction, tbl, false)
				tbl, err := compaction.Commit(t.Context())
				require.NoError(t, err)

				tx, err := tbl.NewTransactionOnBranch(branch)
				require.NoError(t, err)
				result, err := tx.RemoveDanglingDeleteFiles(t.Context())
				require.NoError(t, err)
				require.Equal(t, 1, result.RemovedDeleteFiles)

				return tbl, cat, tx, func() { appendRowsOnRef(t, tbl, table.MainBranch, 100) }
			},
			wantIDs: []int64{1, 3},
		},
		{
			name: "merge-on-read Delete superseding a deletion vector",
			stage: func(t *testing.T) (*table.Table, *concurrentTestCatalog, *table.Transaction, func()) {
				tbl, cat := newNoReplayV3Table(t)
				tbl = mergeOnReadDelete(t, appendTenRows(t, tbl), 7)
				tx, err := tbl.NewTransactionOnBranch(branch)
				require.NoError(t, err)
				require.NoError(t, tx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(3)), nil))

				return tbl, cat, tx, func() { appendRowsOnRef(t, tbl, table.MainBranch, 100) }
			},
			wantIDs: []int64{1, 2, 4, 5, 6, 8, 9, 10},
		},
	}

	for _, tc := range cases {
		for _, rollback := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/main moved/rollback=%t", tc.name, rollback), func(t *testing.T) {
				tbl, cat, tx, moveMain := tc.stage(t)
				if rollback {
					peer := tbl.NewTransaction()
					require.NoError(t, peer.RollbackToSnapshot(*tbl.CurrentSnapshot().ParentSnapshotID))
					_, err := peer.Commit(t.Context())
					require.NoError(t, err)
				} else {
					moveMain()
				}

				_, err := tx.Commit(t.Context())
				require.ErrorIs(t, err, table.ErrCommitFailed)
				require.NotErrorIs(t, err, table.ErrTransactionUnusable)

				attempts := cat.attempts.Load()
				_, err = tx.Commit(t.Context())
				require.ErrorIs(t, err, table.ErrTransactionUnusable)
				require.ErrorIs(t, err, table.ErrCommitFailed)
				assert.ErrorContains(t, err, `branch "main" has changed`)
				assert.Equal(t, attempts, cat.attempts.Load(), "the resume must stop before the catalog")

				committed, err := cat.LoadTable(t.Context(), tbl.Identifier())
				require.NoError(t, err)
				assert.Nil(t, committed.Metadata().SnapshotByName(branch))
			})
		}
		t.Run(tc.name+"/peer on another branch", func(t *testing.T) {
			tbl, _, tx, _ := tc.stage(t)
			mainHead := tbl.CurrentSnapshot().SnapshotID
			appendRowsOnRef(t, tbl, "other", 100)

			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.NotErrorIs(t, err, table.ErrTransactionUnusable)

			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)
			head := committed.Metadata().SnapshotByName(branch)
			require.NotNil(t, head)
			require.NotNil(t, head.ParentSnapshotID)
			assert.Equal(t, mainHead, *head.ParentSnapshotID, "the resume must keep main's pinned head as parent")
			assert.ElementsMatch(t, tc.wantIDs, idsOnRef(t, committed, branch))
		})
	}
}

// With main still empty, one transaction can write a deletion vector on a new
// branch and then supersede it. That commit must assert that main has no
// snapshot, so it fails once a peer makes main's first commit.
func TestNonReplayableCommitOnImplicitNewBranchPinsEmptyMain(t *testing.T) {
	const branch = "staging"

	stage := func(t *testing.T) (*table.Table, *concurrentTestCatalog, *table.Transaction) {
		tbl, cat := newNoReplayV3Table(t)
		tx, err := tbl.NewTransactionOnBranch(branch)
		require.NoError(t, err)
		rdr := idRecordReader(t, tbl, 1, 2, 3, 4)
		defer rdr.Release()
		require.NoError(t, tx.Append(t.Context(), rdr, nil))
		require.NoError(t, tx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil))
		require.NoError(t, tx.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(3)), nil))

		return tbl, cat, tx
	}

	t.Run("main created", func(t *testing.T) {
		tbl, cat, tx := stage(t)
		appendRowsOnRef(t, tbl, table.MainBranch, 100)

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, table.ErrCommitFailed)
		require.NotErrorIs(t, err, table.ErrTransactionUnusable)

		attempts := cat.attempts.Load()
		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		require.ErrorIs(t, err, table.ErrCommitFailed)
		assert.ErrorContains(t, err, `branch "main" was created concurrently`)
		assert.Equal(t, attempts, cat.attempts.Load(), "the resume must stop before the catalog")

		committed, err := cat.LoadTable(t.Context(), tbl.Identifier())
		require.NoError(t, err)
		assert.Nil(t, committed.Metadata().SnapshotByName(branch))
	})

	t.Run("main still empty", func(t *testing.T) {
		tbl, _, tx := stage(t)
		appendRowsOnRef(t, tbl, "other", 100)

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, table.ErrCommitFailed)
		require.NotErrorIs(t, err, table.ErrTransactionUnusable)

		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Nil(t, committed.CurrentSnapshot(), "main must stay empty")
		assert.Equal(t, []int64{1, 4}, idsOnRef(t, committed, branch))
	})
}
