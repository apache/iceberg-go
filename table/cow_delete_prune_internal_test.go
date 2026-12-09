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
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func morDelete(t *testing.T, tbl *Table, filter iceberg.BooleanExpression) *Table {
	t.Helper()

	txn := tbl.NewTransaction()
	require.NoError(t, txn.Delete(t.Context(), filter, nil))
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

func dataFilesByPartition(t *testing.T, tbl *Table) map[string]iceberg.ManifestEntry {
	t.Helper()

	files := make(map[string]iceberg.ManifestEntry)
	for entry, err := range tbl.CurrentSnapshot().entries(t.Context(), iceio.LocalFS{}, iceberg.ManifestContentData, true) {
		require.NoError(t, err)
		region, _ := entry.DataFile().Partition()[1000].(string)
		files[region] = entry
	}

	return files
}

func deletePartitions(t *testing.T, entries []iceberg.ManifestEntry) []string {
	t.Helper()

	regions := make([]string, 0, len(entries))
	for _, entry := range entries {
		region, _ := entry.DataFile().Partition()[1000].(string)
		regions = append(regions, region)
	}

	return regions
}

// A copy-on-write delete reads only the delete manifests whose partitions overlap the files it removes or rewrites (#2160).
// The table is v2: on v3 the second merge-on-read delete rewrites both deletion vectors into one manifest, which
// spans both partitions and so is always read.
func TestLiveDeletesForFilesPrunesDeleteManifests(t *testing.T) {
	region, id := iceberg.Reference("region"), iceberg.Reference("id")
	tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: "2", WriteDeleteModeKey: WriteModeMergeOnRead})
	tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "west"), iceberg.EqualTo(id, int64(3))))
	tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(2))))

	snap := tbl.CurrentSnapshot()
	manifests, err := snap.Manifests(t.Context(), iceio.LocalFS{})
	require.NoError(t, err)
	var deleteManifests []iceberg.ManifestFile
	for _, m := range manifests {
		if m.ManifestContent() == iceberg.ManifestContentDeletes {
			deleteManifests = append(deleteManifests, m)
		}
	}
	require.Len(t, deleteManifests, 2)

	files := dataFilesByPartition(t, tbl)
	east, west := files["east"].DataFile(), files["west"].DataFile()
	read := func(minSeq int64, files ...iceberg.DataFile) []string {
		entries, err := liveDeletesForFiles(t.Context(), iceio.LocalFS{}, snap, tbl.Metadata(), files, minSeq)
		require.NoError(t, err)

		return deletePartitions(t, entries)
	}

	require.Equal(t, []string{"east"}, read(0, east))
	require.Equal(t, []string{"west"}, read(0, west))
	require.ElementsMatch(t, []string{"east", "west"}, read(0, east, west))

	// Both deletes are older than a data file with a higher sequence number, so neither can apply to it.
	newest := max(deleteManifests[0].SequenceNumber(), deleteManifests[1].SequenceNumber())
	require.Empty(t, read(newest+1, east, west))
}

// A delete file whose spec is unpartitioned can apply to a data file in any partition, so it is always read.
func TestLiveDeletesForFilesReadsUnpartitionedDeleteManifests(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	tbl := identityPartitionTestTable(t, schema, *iceberg.UnpartitionedSpec,
		iceberg.Properties{PropertyFormatVersion: "2", WriteDeleteModeKey: WriteModeMergeOnRead})
	tbl = addIDOnlyFile(t, tbl, "unpartitioned", nil, `[{"id":1},{"id":2}]`)
	tbl = morDelete(t, tbl, iceberg.EqualTo(iceberg.Reference("id"), int64(2)))

	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpdateSpec(true).AddIdentity("region").Commit())
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)
	tbl = addIDOnlyFile(t, tbl, "west", map[int]any{1000: "west"}, `[{"id":3}]`)

	files := dataFilesByPartition(t, tbl)
	entries, err := liveDeletesForFiles(t.Context(), iceio.LocalFS{}, tbl.CurrentSnapshot(), tbl.Metadata(),
		[]iceberg.DataFile{files["west"].DataFile()}, 0)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, iceberg.EntryContentPosDeletes, entries[0].DataFile().ContentType())
}

// Pruning keeps the deletes of the rewritten partition: a copy-on-write rewrite of east still drops the row an
// earlier merge-on-read delete removed, while the delete in west keeps applying.
func TestCopyOnWriteDeleteAppliesDeletesOfRewrittenPartition(t *testing.T) {
	region, id := iceberg.Reference("region"), iceberg.Reference("id")
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: version, WriteDeleteModeKey: WriteModeMergeOnRead})
			tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "west"), iceberg.EqualTo(id, int64(3))))
			tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(2))))

			txn := tbl.NewTransaction()
			require.NoError(t, txn.SetProperties(iceberg.Properties{WriteDeleteModeKey: WriteModeCopyOnWrite}))
			require.NoError(t, txn.Delete(t.Context(), iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(1))), nil))
			tbl, err := txn.Commit(t.Context())
			require.NoError(t, err)

			require.Equal(t, []string{"1:west"}, scanIDAndColumn(t, tbl))
		})
	}
}

// A copy-on-write delete that drops a file whole on v3 removes that file's deletion vector with it, since a DV
// left behind would reference a removed file, and leaves the DV of the other partition alone.
func TestCopyOnWriteDeleteDropsDeletionVectorOfRemovedFile(t *testing.T) {
	region, id := iceberg.Reference("region"), iceberg.Reference("id")
	tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: "3", WriteDeleteModeKey: WriteModeMergeOnRead})
	tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "west"), iceberg.EqualTo(id, int64(3))))
	tbl = morDelete(t, tbl, iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(2))))
	files := dataFilesByPartition(t, tbl)
	eastPath, westPath := files["east"].DataFile().FilePath(), files["west"].DataFile().FilePath()

	txn := tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(iceberg.Properties{WriteDeleteModeKey: WriteModeCopyOnWrite}))
	require.NoError(t, txn.Delete(t.Context(), iceberg.EqualTo(region, "east"), nil))
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)

	var dvTargets []string
	for entry, err := range tbl.CurrentSnapshot().entries(t.Context(), iceio.LocalFS{}, iceberg.ManifestContentDeletes, true) {
		require.NoError(t, err)
		if IsDeletionVector(entry.DataFile()) {
			dvTargets = append(dvTargets, *entry.DataFile().ReferencedDataFile())
		}
	}
	require.NotContains(t, dvTargets, eastPath)
	require.Equal(t, []string{westPath}, dvTargets)
	require.Equal(t, []string{"1:west"}, scanIDAndColumn(t, tbl))
}
