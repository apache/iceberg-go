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
	"io/fs"
	"os"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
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

// A copy-on-write delete keeps only the deletes whose partitions overlap the files it removes or rewrites (#2160).
// The table is v2: on v3 the second merge-on-read delete rewrites both deletion vectors into one manifest, which
// spans both partitions and so is never ruled out.
func TestLiveDeletesForFilesPrunesDeletes(t *testing.T) {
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
		entries, err := liveDeletesForFiles(t.Context(), iceio.LocalFS{}, snap, tbl.Metadata(), files, minSeq, 2)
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

// The delete manifests are read in parallel, and one that can't be read still fails the read.
func TestLiveDeletesForFilesFailsOnUnreadableManifest(t *testing.T) {
	id := iceberg.Reference("id")
	tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: "2", WriteDeleteModeKey: WriteModeMergeOnRead})
	tbl = morDelete(t, tbl, iceberg.EqualTo(id, int64(2)))
	tbl = morDelete(t, tbl, iceberg.EqualTo(id, int64(3)))

	snap := tbl.CurrentSnapshot()
	manifests, err := snap.Manifests(t.Context(), iceio.LocalFS{})
	require.NoError(t, err)
	var deleteManifests []string
	for _, m := range manifests {
		if m.ManifestContent() == iceberg.ManifestContentDeletes {
			deleteManifests = append(deleteManifests, m.FilePath())
		}
	}
	require.Len(t, deleteManifests, 2)
	require.NoError(t, os.Remove(deleteManifests[0]))

	files := dataFilesByPartition(t, tbl)
	_, err = liveDeletesForFiles(t.Context(), iceio.LocalFS{}, snap, tbl.Metadata(),
		[]iceberg.DataFile{files["east"].DataFile(), files["west"].DataFile()}, 0, 2)
	require.ErrorIs(t, err, fs.ErrNotExist)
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
		[]iceberg.DataFile{files["west"].DataFile()}, 0, 2)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, iceberg.EntryContentPosDeletes, entries[0].DataFile().ContentType())
}

type deleteFileBuilder func(t *testing.T, spec iceberg.PartitionSpec, path string, partition map[int]any, target string) iceberg.DataFile

func newTestDeletionVectorForSpec(t *testing.T, spec iceberg.PartitionSpec, path string, partition map[int]any, target string) iceberg.DataFile {
	t.Helper()

	builder, err := iceberg.NewDataFileBuilder(
		spec, iceberg.EntryContentPosDeletes, path, iceberg.PuffinFile, partition, nil, nil, 1, 128)
	require.NoError(t, err)

	return builder.ReferencedDataFile(target).ContentOffset(4).ContentSizeInBytes(16).Build()
}

// misplacedDeletes are specs and partitions under which older versions could store a delete that names the east data
// file, whose own spec is 0 (#2521, #2639).
var misplacedDeletes = []struct {
	name      string
	specID    int
	partition map[int]any
}{
	{"other partition", 0, map[int]any{1000: "north"}},
	{"other spec", 1, map[int]any{1000: "east", 1001: nil}},
}

// regionTableWithMisplacedDelete stores two deletes under the given spec and partition: "named", which build makes for
// the east data file, and "partition-scoped", which applies by partition and so to no data file.
func regionTableWithMisplacedDelete(t *testing.T, version string, specID int, partition map[int]any, build deleteFileBuilder) *Table {
	t.Helper()

	tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: version})
	target := dataFilesByPartition(t, tbl)["east"].DataFile().FilePath()
	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpdateSpec(true).AddIdentity("id").Commit())
	tbl, err := txn.Commit(t.Context())
	require.NoError(t, err)

	spec := tbl.Metadata().PartitionSpecByID(specID)
	require.NotNil(t, spec)
	txn = tbl.NewTransaction()
	commitPosDeleteSkippingRowDelta(t, txn, iceio.LocalFS{}, build(t, *spec, "named", partition, target))
	commitPosDeleteSkippingRowDelta(t, txn, iceio.LocalFS{}, posDeletePartitionScopedFile(t, *spec, "partition-scoped", partition))
	tbl, err = txn.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

// A delete that names its data file applies by path, so it is kept for that file even when its own spec and partition
// rule the file out. A delete that applies by partition is not.
func TestLiveDeletesForFilesKeepsDeletesNamingFile(t *testing.T) {
	kinds := []struct {
		name    string
		version string
		build   deleteFileBuilder
	}{
		{"deletion vector", "3", newTestDeletionVectorForSpec},
		{"referenced data file", "2", newTestPosDeleteFileForSpec},
		{"file path bounds", "2", func(t *testing.T, spec iceberg.PartitionSpec, path string, partition map[int]any, target string) iceberg.DataFile {
			return posDeleteBoundsFile(t, spec, path, target, partition)
		}},
	}
	for _, kind := range kinds {
		for _, place := range misplacedDeletes {
			t.Run(kind.name+" in "+place.name, func(t *testing.T) {
				tbl := regionTableWithMisplacedDelete(t, kind.version, place.specID, place.partition, kind.build)
				files := dataFilesByPartition(t, tbl)
				read := func(region string) []string {
					entries, err := liveDeletesForFiles(t.Context(), iceio.LocalFS{}, tbl.CurrentSnapshot(), tbl.Metadata(),
						[]iceberg.DataFile{files[region].DataFile()}, 0, 2)
					require.NoError(t, err)
					paths := make([]string, 0, len(entries))
					for _, entry := range entries {
						paths = append(paths, entry.DataFile().FilePath())
					}

					return paths
				}

				assert.Equal(t, []string{"named"}, read("east"))
				assert.Empty(t, read("west"))
			})
		}
	}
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

// An equality delete applies by partition, not by file, so a copy-on-write rewrite of its partition keeps applying it.
func TestCopyOnWriteDeleteAppliesEqualityDeleteOfRewrittenPartition(t *testing.T) {
	region, id := iceberg.Reference("region"), iceberg.Reference("id")
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			tbl := regionTestTable(t, iceberg.Properties{PropertyFormatVersion: version})
			schema, err := SchemaToArrowSchema(tbl.Schema(), nil, true, false)
			require.NoError(t, err)
			deletes, err := array.TableFromJSON(memory.DefaultAllocator, schema, []string{`[{"id":2,"region":"east"}]`})
			require.NoError(t, err)
			defer deletes.Release()
			rdr := array.NewTableReader(deletes, -1)
			defer rdr.Release()

			txn := tbl.NewTransaction()
			require.NoError(t, txn.CommitEqualityDeletes(t.Context(), []int{1}, array.IterFromReader(rdr), nil))
			require.NoError(t, txn.Delete(t.Context(), iceberg.NewAnd(iceberg.EqualTo(region, "east"), iceberg.EqualTo(id, int64(1))), nil))
			tbl, err = txn.Commit(t.Context())
			require.NoError(t, err)

			require.Equal(t, []string{"1:west", "3:west"}, scanIDAndColumn(t, tbl))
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

// A scan rejects a v2 position delete stored under another spec or partition than the data file it names. A
// copy-on-write rewrite must reject it too, since skipping it would write the deleted rows back.
func TestCopyOnWriteDeleteRejectsMisplacedPositionDelete(t *testing.T) {
	for _, place := range misplacedDeletes {
		t.Run(place.name, func(t *testing.T) {
			tbl := regionTableWithMisplacedDelete(t, "2", place.specID, place.partition, newTestPosDeleteFileForSpec)

			err := tbl.NewTransaction().Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), int64(2)), nil)
			require.ErrorIs(t, err, ErrInvalidMetadata)
		})
	}
}

// A dropped data file takes its deletion vector with it even when the vector is stored under another spec or partition.
func TestCopyOnWriteDeleteDropsMisplacedDeletionVector(t *testing.T) {
	for _, place := range misplacedDeletes {
		t.Run(place.name, func(t *testing.T) {
			tbl := regionTableWithMisplacedDelete(t, "3", place.specID, place.partition, newTestDeletionVectorForSpec)

			txn := tbl.NewTransaction()
			require.NoError(t, txn.Delete(t.Context(), iceberg.AlwaysTrue{}, nil))
			tbl, err := txn.Commit(t.Context())
			require.NoError(t, err)

			var live []string
			for entry, err := range tbl.CurrentSnapshot().entries(t.Context(), iceio.LocalFS{}, iceberg.ManifestContentDeletes, true) {
				require.NoError(t, err)
				live = append(live, entry.DataFile().FilePath())
			}
			require.Equal(t, []string{"partition-scoped"}, live)
		})
	}
}
