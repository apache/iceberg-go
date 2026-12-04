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

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// idKeyArrowSchema builds the Arrow schema for an equality delete file
// keyed on the "id" column alone.
func idKeyArrowSchema(t *testing.T) *arrow.Schema {
	t.Helper()

	sc, err := table.SchemaToArrowSchema(
		iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true}),
		nil, true, false)
	require.NoError(t, err)

	return sc
}

// TestCommitEqualityDeletesUnpartitioned exercises the delete-only
// convenience API end to end on an unpartitioned table: append rows,
// commit equality deletes by key, then scan and confirm the keyed rows
// are gone and the snapshot summary reflects a single OpDelete.
func TestCommitEqualityDeletesUnpartitioned(t *testing.T) {
	tbl := newEqDeleteReadTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Metadata().CurrentSchema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[
		{"id": 1, "data": "alpha"},
		{"id": 2, "data": "beta"},
		{"id": 3, "data": "gamma"},
		{"id": 4, "data": "delta"},
		{"id": 5, "data": "epsilon"}
	]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	assertRowCount(t, tbl, 5)

	records, release := makeEqDeleteRecords(t, idKeyArrowSchema(t), `[{"id": 2}, {"id": 4}]`)
	defer release()

	tx2 := tbl.NewTransaction()
	require.NoError(t, tx2.CommitEqualityDeletes(t.Context(), []int{1}, records,
		iceberg.Properties{"cdc-source": "orders"}))
	tbl, err = tx2.Commit(t.Context())
	require.NoError(t, err)

	assertRowCount(t, tbl, 3)

	_, itr, err := tbl.Scan(table.WithSelectedFields("id")).ToArrowRecords(t.Context())
	require.NoError(t, err)

	var ids []int64
	for rec, err := range itr {
		require.NoError(t, err)
		col := rec.Column(0).(*array.Int64)
		for i := range col.Len() {
			ids = append(ids, col.Value(i))
		}
		rec.Release()
	}
	assert.Equal(t, []int64{1, 3, 5}, ids, "rows id=2 and id=4 must be deleted")

	snap := tbl.CurrentSnapshot()
	require.NotNil(t, snap)
	assert.Equal(t, table.OpDelete, snap.Summary.Operation)
	assert.Equal(t, "1", snap.Summary.Properties["added-equality-delete-files"])
	assert.Equal(t, "orders", snap.Summary.Properties["cdc-source"],
		"snapshot props passed to the convenience API must land in the summary")
}

// TestCommitEqualityDeletesPartitioned confirms the convenience API
// routes records to one delete file per partition and commits them as a
// single OpDelete snapshot, inheriting the partitioned fanout behavior of
// WriteEqualityDeletes.
func TestCommitEqualityDeletesPartitioned(t *testing.T) {
	tbl := newPartitionedEqDeleteTestTable(t)

	delSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "category", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	delArrowSc, err := table.SchemaToArrowSchema(delSchema, nil, true, false)
	require.NoError(t, err)

	records, release := makeEqDeleteRecords(t, delArrowSc,
		`[{"id": 10, "category": "books"}, {"id": 20, "category": "music"}, {"id": 30, "category": "books"}]`)
	defer release()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.CommitEqualityDeletes(t.Context(), []int{1}, records, nil))
	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := committed.CurrentSnapshot()
	require.NotNil(t, snap)
	assert.Equal(t, table.OpDelete, snap.Summary.Operation)
	assert.Equal(t, "2", snap.Summary.Properties["added-equality-delete-files"],
		"records spanning two partitions must yield two equality delete files")
}

// TestCommitEqualityDeletesRejectsNullsInRequiredKey checks that a null in a
// required key column fails the write for both writer paths. Written as 0, it
// would delete the row with id = 0 instead.
func TestCommitEqualityDeletesRejectsNullsInRequiredKey(t *testing.T) {
	partitionedSc, err := table.SchemaToArrowSchema(iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "category", Type: iceberg.PrimitiveTypes.String, Required: true},
	), nil, true, false)
	require.NoError(t, err)

	tests := []struct {
		name string
		tbl  func(*testing.T) *table.Table
		sc   *arrow.Schema
		rows string
	}{
		{"unpartitioned", newEqDeleteReadTestTable, idKeyArrowSchema(t), `[{"id": null}]`},
		{"partitioned", newPartitionedEqDeleteTestTable, partitionedSc, `[{"id": null, "category": "books"}]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			records, release := makeEqDeleteRecords(t, tt.sc, tt.rows)
			defer release()

			tx := tt.tbl(t).NewTransaction()
			err := tx.CommitEqualityDeletes(t.Context(), []int{1}, records, nil)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			assert.ErrorContains(t, err, "cannot write null values to required field id")
		})
	}
}

// TestCommitEqualityDeletesRejectsV1 proves the format-version gate is
// inherited from WriteEqualityDeletes without a second validation path.
func TestCommitEqualityDeletesRejectsV1(t *testing.T) {
	tbl := newEqDeleteTestTable(t, "1")

	records := func(yield func(arrow.RecordBatch, error) bool) {}

	tx := tbl.NewTransaction()
	err := tx.CommitEqualityDeletes(t.Context(), []int{1}, records, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "format version >= 2")
}

// TestCommitEqualityDeletesRejectsEmptyFieldIDs proves the empty-field-ID
// guard is inherited from WriteEqualityDeletes.
func TestCommitEqualityDeletesRejectsEmptyFieldIDs(t *testing.T) {
	tbl := newEqDeleteTestTable(t, "2")

	records := func(yield func(arrow.RecordBatch, error) bool) {}

	tx := tbl.NewTransaction()
	err := tx.CommitEqualityDeletes(t.Context(), nil, records, nil)
	require.ErrorIs(t, err, table.ErrEmptyEqualityFieldIDs)
}

// TestCommitEqualityDeletesEmptyRecordsIsNoOp confirms that an empty
// record stream produces no delete files and commits no snapshot, rather
// than surfacing RowDelta's "at least one file" error.
func TestCommitEqualityDeletesEmptyRecordsIsNoOp(t *testing.T) {
	tbl := newEqDeleteTestTable(t, "2")

	records := func(yield func(arrow.RecordBatch, error) bool) {}

	tx := tbl.NewTransaction()
	require.NoError(t, tx.CommitEqualityDeletes(t.Context(), []int{1}, records, nil))

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Nil(t, committed.CurrentSnapshot(),
		"empty delete stream must not produce a snapshot")
}

// TestCommitEqualityDeletesConcurrentAppendConflict pins the safety
// property that matters for continuous CDC writers: under the default
// serializable isolation, a concurrent append committed after the leader's
// base snapshot must make the convenience commit fail with a delete
// conflict, proving it inherits RowDelta's stale-snapshot conflict
// detection rather than committing optimistically.
func TestCommitEqualityDeletesConcurrentAppendConflict(t *testing.T) {
	tbl, cat := newConcurrentRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/seed.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[
		{"id": 1, "data": "a"},
		{"id": 2, "data": "b"},
		{"id": 3, "data": "c"}
	]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	// Leader captures its base before the peer commits.
	leaderTxn := tbl.NewTransaction()
	records, release := makeEqDeleteRecords(t, idKeyArrowSchema(t), `[{"id": 2}]`)
	defer release()
	require.NoError(t, leaderTxn.CommitEqualityDeletes(t.Context(), []int{1}, records, nil))

	// A concurrent writer appends new data and commits first, advancing
	// the catalog past the leader's base.
	peerPath := tbl.Location() + "/data/peer.parquet"
	writeParquetFile(t, peerPath, arrowSc, `[{"id": 4, "data": "d"}]`)
	peerTxn := tbl.NewTransaction()
	require.NoError(t, peerTxn.AddDataFilesByPath(t.Context(), []string{peerPath}, nil, false))
	_, err = peerTxn.Commit(t.Context())
	require.NoError(t, err)

	beforeLeader := cat.attempts.Load()
	_, err = leaderTxn.Commit(t.Context())
	require.Error(t, err)
	assert.ErrorIs(t, err, table.ErrConflictingDataFiles,
		"serializable isolation must reject an equality delete racing a concurrent append")
	assert.GreaterOrEqual(t, cat.attempts.Load()-beforeLeader, int32(1),
		"the stale-assertion attempt must reach the catalog before the validator rejects the refreshed context")
}

func TestRowDeltaConcurrentAppendWithNestedPartition(t *testing.T) {
	for _, tc := range []struct {
		name           string
		peerDeviceID   int64
		expectConflict bool
	}{
		{name: "matching nested partition", peerDeviceID: 7, expectConflict: true},
		{name: "different nested partition", peerDeviceID: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "device", Required: true, Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				)},
			)
			spec := iceberg.NewPartitionSpec(
				iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "root_id", Transform: iceberg.IdentityTransform{}},
				iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1001, Name: "device_id", Transform: iceberg.IdentityTransform{}},
			)
			tbl, cat := newDynamicOverwriteTableWithSchema(t, schema, spec, "2")
			rootID, ok := tbl.Schema().FindFieldByName("id")
			require.True(t, ok)
			deviceID, ok := tbl.Schema().FindFieldByName("device.id")
			require.True(t, ok)
			spec = tbl.Spec()
			require.Equal(t, rootID.ID, spec.Field(0).FirstSourceID())
			require.Equal(t, deviceID.ID, spec.Field(1).FirstSourceID())

			buildFile := func(name string, content iceberg.ManifestEntryContent, nestedID int64) iceberg.DataFile {
				t.Helper()
				builder, err := iceberg.NewDataFileBuilder(spec, content, tbl.Location()+"/data/"+name,
					iceberg.ParquetFile,
					map[int]any{spec.Field(0).FieldID: int64(9), spec.Field(1).FieldID: nestedID},
					nil, nil, 1, 128)
				require.NoError(t, err)
				if content == iceberg.EntryContentEqDeletes {
					builder.EqualityFieldIDs([]int{rootID.ID})
				}

				return builder.Build()
			}

			seed := tbl.NewTransaction()
			require.NoError(t, seed.AddDataFiles(t.Context(), []iceberg.DataFile{
				buildFile("seed.parquet", iceberg.EntryContentData, 7),
			}, nil))
			var err error
			tbl, err = seed.Commit(t.Context())
			require.NoError(t, err)

			leader := tbl.NewTransaction()
			require.NoError(t, leader.NewRowDelta(nil).
				AddDeletes(buildFile("delete.parquet", iceberg.EntryContentEqDeletes, 7)).Commit(t.Context()))

			peer := tbl.NewTransaction()
			require.NoError(t, peer.AddDataFiles(t.Context(), []iceberg.DataFile{
				buildFile("peer.parquet", iceberg.EntryContentData, tc.peerDeviceID),
			}, nil))
			_, err = peer.Commit(t.Context())
			require.NoError(t, err)

			attemptsBefore := cat.attempts.Load()
			_, err = leader.Commit(t.Context())
			if tc.expectConflict {
				require.ErrorIs(t, err, table.ErrConflictingDataFiles)
			} else {
				require.NoError(t, err)
			}
			assert.GreaterOrEqual(t, cat.attempts.Load()-attemptsBefore, int32(1),
				"the stale commit must reach the catalog before validation")
		})
	}
}

// TestCommitEqualityDeletesSnapshotIsolationAllowsConcurrentAppend is the
// companion to the conflict test: switching write.delete.isolation-level
// to snapshot must let the same concurrent-append scenario commit, proving
// the isolation knob is honored through the convenience API.
func TestCommitEqualityDeletesSnapshotIsolationAllowsConcurrentAppend(t *testing.T) {
	tbl, _ := newConcurrentRewriteTestTable(t)

	txProps := tbl.NewTransaction()
	require.NoError(t, txProps.SetProperties(iceberg.Properties{
		table.WriteDeleteIsolationLevelKey: string(table.IsolationSnapshot),
	}))
	tbl, err := txProps.Commit(t.Context())
	require.NoError(t, err)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/seed.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[
		{"id": 1, "data": "a"},
		{"id": 2, "data": "b"}
	]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	leaderTxn := tbl.NewTransaction()
	records, release := makeEqDeleteRecords(t, idKeyArrowSchema(t), `[{"id": 2}]`)
	defer release()
	require.NoError(t, leaderTxn.CommitEqualityDeletes(t.Context(), []int{1}, records, nil))

	peerPath := tbl.Location() + "/data/peer.parquet"
	writeParquetFile(t, peerPath, arrowSc, `[{"id": 3, "data": "c"}]`)
	peerTxn := tbl.NewTransaction()
	require.NoError(t, peerTxn.AddDataFilesByPath(t.Context(), []string{peerPath}, nil, false))
	_, err = peerTxn.Commit(t.Context())
	require.NoError(t, err)

	_, err = leaderTxn.Commit(t.Context())
	require.NoError(t, err,
		"snapshot isolation must permit an equality delete racing a concurrent append")
}
