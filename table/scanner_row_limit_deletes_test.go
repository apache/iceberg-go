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
	"bytes"
	"context"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seqDataManifest(path string, seq, minSeq, addedRows int64) iceberg.ManifestFile {
	return iceberg.NewManifestBuilder(2, path, 1, 0, 1).
		Content(iceberg.ManifestContentData).
		SequenceNumber(seq, minSeq).
		AddedRows(addedRows).
		ExistingRows(0).
		Build()
}

func seqDeleteManifest(path string, seq int64) iceberg.ManifestFile {
	return iceberg.NewManifestBuilder(2, path, 1, 0, 1).
		Content(iceberg.ManifestContentDeletes).
		SequenceNumber(seq, seq).
		AddedRows(1).
		ExistingRows(0).
		Build()
}

func TestLimitDataManifestsAboveDeletes(t *testing.T) {
	// The manifest list from the report in apache/iceberg-go#2756: appends at
	// sequence numbers 1, 3 and 4 with 16 rows each, and a position delete
	// committed at sequence number 2.
	appendsAfterDelete := []iceberg.ManifestFile{
		seqDataManifest("data-4", 4, 4, 16),
		seqDataManifest("data-3", 3, 3, 16),
		seqDataManifest("data-1", 1, 1, 16),
		seqDeleteManifest("delete-2", 2),
	}

	tests := []struct {
		name        string
		manifests   []iceberg.ManifestFile
		limit       int64
		wantPaths   []string
		wantLimited bool
	}{
		{
			name:        "first data manifest is newer than every delete",
			manifests:   appendsAfterDelete,
			limit:       10,
			wantPaths:   []string{"data-4"},
			wantLimited: true,
		},
		{
			name:        "cumulative newer data manifests reach limit",
			manifests:   appendsAfterDelete,
			limit:       24,
			wantPaths:   []string{"data-4", "data-3"},
			wantLimited: true,
		},
		{
			name:        "prefix reaches data older than a delete",
			manifests:   appendsAfterDelete,
			limit:       40,
			wantPaths:   []string{"data-4", "data-3", "data-1", "delete-2"},
			wantLimited: false,
		},
		{
			name: "every data manifest is needed but deletes still cannot apply",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, 16),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit:       32,
			wantPaths:   []string{"data-4", "data-3"},
			wantLimited: true,
		},
		{
			name: "delete manifest listed before data manifests",
			manifests: []iceberg.ManifestFile{
				seqDeleteManifest("delete-2", 2),
				seqDataManifest("data-4", 4, 4, 16),
				seqDataManifest("data-3", 3, 3, 16),
			},
			limit:       10,
			wantPaths:   []string{"data-4"},
			wantLimited: true,
		},
		{
			name: "position delete in the same commit as the data",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-2", 2, 2, 16),
				seqDataManifest("data-1", 1, 1, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit:       10,
			wantPaths:   []string{"data-2", "data-1", "delete-2"},
			wantLimited: false,
		},
		{
			name: "rewritten manifest carries data older than a delete",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-5", 5, 1, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit:       10,
			wantPaths:   []string{"data-5", "delete-2"},
			wantLimited: false,
		},
		{
			name: "newest delete manifest decides",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-5", 5, 5, 8),
				seqDataManifest("data-4", 4, 4, 8),
				seqDeleteManifest("delete-2", 2),
				seqDeleteManifest("delete-4", 4),
			},
			limit:       8,
			wantPaths:   []string{"data-5"},
			wantLimited: true,
		},
		{
			name: "newest delete manifest blocks a later data manifest",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-5", 5, 5, 8),
				seqDataManifest("data-4", 4, 4, 8),
				seqDeleteManifest("delete-2", 2),
				seqDeleteManifest("delete-4", 4),
			},
			limit: 12,
			wantPaths: []string{
				"data-5", "data-4", "delete-2", "delete-4",
			},
			wantLimited: false,
		},
		{
			name: "data manifests cannot reach limit",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, 5),
				seqDataManifest("data-3", 3, 3, 5),
				seqDeleteManifest("delete-2", 2),
			},
			limit:       20,
			wantPaths:   []string{"data-4", "data-3", "delete-2"},
			wantLimited: false,
		},
		{
			name: "unknown row count falls back",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, -1),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit:       10,
			wantPaths:   []string{"data-4", "data-3", "delete-2"},
			wantLimited: false,
		},
		{
			name: "unknown delete sequence number falls back",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, 16),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-unknown", -1),
			},
			limit:       10,
			wantPaths:   []string{"data-4", "data-3", "delete-unknown"},
			wantLimited: false,
		},
		{
			name: "unknown data sequence number falls back",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-unknown", -1, -1, 16),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit:       10,
			wantPaths:   []string{"data-unknown", "data-3", "delete-2"},
			wantLimited: false,
		},
		{
			name:        "zero limit does not narrow",
			manifests:   appendsAfterDelete,
			limit:       0,
			wantPaths:   []string{"data-4", "data-3", "data-1", "delete-2"},
			wantLimited: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, limited := limitDataManifestsAboveDeletes(tt.manifests, tt.limit)
			require.Equal(t, tt.wantLimited, limited)
			require.Len(t, got, len(tt.wantPaths))
			for i, path := range tt.wantPaths {
				assert.Equal(t, path, got[i].FilePath())
			}
		})
	}
}

// rowLimitDeleteFixture is a v2 table whose snapshot lists the given data and
// delete manifests, written to a tracking IO so tests can see which
// manifests planning opens.
type rowLimitDeleteFixture struct {
	fs               *trackingCallsIO
	tbl              *Table
	manifestListPath string
}

type fixtureDataManifest struct {
	name string
	seq  int64
	rows int64
}

type fixtureDeleteManifest struct {
	name       string
	seq        int64
	targetData string // position delete for this data file; empty for an equality delete on id
}

func newRowLimitDeleteFixture(
	t *testing.T,
	dataManifests []fixtureDataManifest,
	deleteManifests []fixtureDeleteManifest,
) *rowLimitDeleteFixture {
	t.Helper()

	fs := newTrackingCallsIO()
	schema := simpleSchema()
	spec := *iceberg.UnpartitionedSpec
	const tableLocation = "mem://row-limit-deletes"
	const snapshotID = int64(1)

	meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, tableLocation,
		iceberg.Properties{PropertyFormatVersion: "2"})
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	var lastSeq int64
	manifests := make([]iceberg.ManifestFile, 0, len(dataManifests)+len(deleteManifests))
	for _, m := range dataManifests {
		df, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
			tableLocation+"/data/"+m.name+".parquet", iceberg.ParquetFile,
			nil, nil, nil, m.rows, 1024)
		require.NoError(t, err)
		entry := iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, nil, df.Build()).
			DataSequenceNumber(m.seq).
			Build()
		manifests = append(manifests, writeFixtureManifest(t, fs, spec, schema, snapshotID,
			tableLocation+"/metadata/"+m.name+".avro", iceberg.ManifestContentData, m.seq, m.rows, entry))
		lastSeq = max(lastSeq, m.seq)
	}
	for _, m := range deleteManifests {
		content := iceberg.EntryContentPosDeletes
		if m.targetData == "" {
			content = iceberg.EntryContentEqDeletes
		}
		df, err := iceberg.NewDataFileBuilder(spec, content,
			tableLocation+"/data/"+m.name+".parquet", iceberg.ParquetFile,
			nil, nil, nil, 1, 512)
		require.NoError(t, err)
		if m.targetData == "" {
			df = df.EqualityFieldIDs([]int{1})
		} else {
			df = df.ReferencedDataFile(tableLocation + "/data/" + m.targetData + ".parquet")
		}
		deleteFile := df.Build()
		entry := iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, nil, deleteFile).
			DataSequenceNumber(m.seq).
			Build()
		manifests = append(manifests, writeFixtureManifest(t, fs, spec, schema, snapshotID,
			tableLocation+"/metadata/"+m.name+".avro", iceberg.ManifestContentDeletes, m.seq, 1, entry))
		lastSeq = max(lastSeq, m.seq)
	}

	manifestListPath := tableLocation + "/metadata/snap-1.avro"
	writeManifestList(t, fs.trackingIO, snapshotID, manifestListPath, manifests)

	schemaID := meta.CurrentSchema().ID
	require.NoError(t, builder.AddSnapshot(&Snapshot{
		SnapshotID:     snapshotID,
		SequenceNumber: lastSeq,
		TimestampMs:    meta.LastUpdatedMillis() + 1,
		ManifestList:   manifestListPath,
		Summary:        &Summary{Operation: OpAppend},
		SchemaID:       &schemaID,
	}))
	require.NoError(t, builder.SetSnapshotRef(MainBranch, snapshotID, BranchRef))
	built, err := builder.Build()
	require.NoError(t, err)

	return &rowLimitDeleteFixture{
		fs:               fs,
		tbl:              New(Identifier{"db", "row-limit-deletes"}, built, tableLocation+"/metadata/metadata.json", testFSF(fs), nil),
		manifestListPath: manifestListPath,
	}
}

func writeFixtureManifest(
	t *testing.T,
	fs *trackingCallsIO,
	spec iceberg.PartitionSpec,
	schema *iceberg.Schema,
	snapshotID int64,
	path string,
	content iceberg.ManifestContent,
	seq, rows int64,
	entry iceberg.ManifestEntry,
) iceberg.ManifestFile {
	t.Helper()

	var buf bytes.Buffer
	w, err := iceberg.NewManifestWriter(2, &buf, spec, schema, snapshotID,
		iceberg.WithManifestWriterContent(content))
	require.NoError(t, err)
	require.NoError(t, w.Add(entry))
	require.NoError(t, w.Close())
	require.NoError(t, fs.WriteFile(context.Background(), path, buf.Bytes()))

	return iceberg.NewManifestBuilder(2, path, int64(buf.Len()), int32(spec.ID()), snapshotID).
		Content(content).
		SequenceNumber(seq, seq).
		AddedFiles(1).
		AddedRows(rows).
		ExistingFiles(0).
		ExistingRows(0).
		Build()
}

func (f *rowLimitDeleteFixture) manifestPath(name string) string {
	return "mem://row-limit-deletes/metadata/" + name + ".avro"
}

func (f *rowLimitDeleteFixture) planWithLimit(t *testing.T, limit int64) []FileScanTask {
	t.Helper()

	f.fs.openCount = make(map[string]int)
	tasks, err := f.tbl.Scan(WithMaxConcurrency(1)).UseRowLimit(limit).PlanFiles(context.Background())
	require.NoError(t, err)

	return tasks
}

func taskDeleteCounts(tasks []FileScanTask) map[string]int {
	counts := make(map[string]int, len(tasks))
	for _, task := range tasks {
		counts[task.File.FilePath()] = len(task.DeleteFiles) + len(task.EqualityDeleteFiles) + len(task.DeletionVectorFiles)
	}

	return counts
}

func TestPlanFilesLocalRowLimitSkipsInapplicableDeleteManifests(t *testing.T) {
	// Appends at sequence numbers 4, 3 and 1, listed newest first, and a
	// position delete for the oldest file committed at sequence number 2.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-4", seq: 4, rows: 16},
			{name: "data-3", seq: 3, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{{name: "delete-2", seq: 2, targetData: "data-1"}},
	)
	data := func(name string) string { return "mem://row-limit-deletes/data/" + name + ".parquet" }

	t.Run("limit within the newest manifest", func(t *testing.T) {
		tasks := f.planWithLimit(t, 10)
		assert.Equal(t, map[string]int{data("data-4"): 0}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestListPath])
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-4")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-3")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("delete-2")])
	})

	t.Run("limit spans the two newer manifests", func(t *testing.T) {
		tasks := f.planWithLimit(t, 24)
		assert.Equal(t, map[string]int{data("data-4"): 0, data("data-3"): 0}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-4")])
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-3")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("delete-2")])
	})

	t.Run("limit needs data older than the delete", func(t *testing.T) {
		tasks := f.planWithLimit(t, 40)
		assert.Equal(t, map[string]int{
			data("data-4"): 0,
			data("data-3"): 0,
			data("data-1"): 1,
		}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("data-1")])
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("delete-2")])
	})
}

func TestPlanFilesLocalRowLimitKeepsSameCommitPositionDeletes(t *testing.T) {
	// A position delete committed with the data it removes shares that data's
	// sequence number and still applies, so planning must read it.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-2", seq: 2, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{{name: "delete-2", seq: 2, targetData: "data-2"}},
	)

	tasks := f.planWithLimit(t, 10)
	counts := taskDeleteCounts(tasks)
	assert.Equal(t, 1, counts["mem://row-limit-deletes/data/data-2.parquet"])
	assert.Equal(t, 1, f.fs.openCount[f.manifestPath("delete-2")])
}

func TestPlanFilesLocalRowLimitEqualityDeletes(t *testing.T) {
	data := func(name string) string { return "mem://row-limit-deletes/data/" + name + ".parquet" }

	t.Run("older equality delete is skipped", func(t *testing.T) {
		// An equality delete at sequence number 2 cannot apply to data
		// appended at 3, so the limited plan reads neither it nor data-1.
		f := newRowLimitDeleteFixture(t,
			[]fixtureDataManifest{
				{name: "data-3", seq: 3, rows: 16},
				{name: "data-1", seq: 1, rows: 16},
			},
			[]fixtureDeleteManifest{{name: "eq-delete-2", seq: 2}},
		)

		tasks := f.planWithLimit(t, 10)
		assert.Equal(t, map[string]int{data("data-3"): 0}, taskDeleteCounts(tasks))
		assert.Zero(t, f.fs.openCount[f.manifestPath("eq-delete-2")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
	})

	t.Run("same-commit equality delete keeps the full plan", func(t *testing.T) {
		// Committed with data-2, as an upsert writer does: it applies only to
		// the older data-1, but the strict comparison keeps it on the full
		// path, which attaches it to data-1 and not to data-2.
		f := newRowLimitDeleteFixture(t,
			[]fixtureDataManifest{
				{name: "data-2", seq: 2, rows: 16},
				{name: "data-1", seq: 1, rows: 16},
			},
			[]fixtureDeleteManifest{{name: "eq-delete-2", seq: 2}},
		)

		tasks := f.planWithLimit(t, 10)
		assert.Equal(t, map[string]int{data("data-2"): 0, data("data-1"): 1}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("eq-delete-2")])
	})
}
