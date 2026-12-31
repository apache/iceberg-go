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
	"fmt"
	"math"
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

func TestNewestManifestsForLimit(t *testing.T) {
	// The manifest list from the report in apache/iceberg-go#2756: appends at
	// sequence numbers 1, 3 and 4 with 16 rows each, and a position delete
	// committed at sequence number 2.
	appendsAfterDelete := []iceberg.ManifestFile{
		seqDataManifest("data-4", 4, 4, 16),
		seqDataManifest("data-3", 3, 3, 16),
		seqDataManifest("data-1", 1, 1, 16),
		seqDeleteManifest("delete-2", 2),
	}

	// A merge-on-read MERGE commits data and delete manifests at the same
	// sequence number.
	mergeStream := []iceberg.ManifestFile{
		seqDataManifest("data-3", 3, 3, 16),
		seqDataManifest("data-2", 2, 2, 16),
		seqDataManifest("data-1", 1, 1, 16),
		seqDeleteManifest("delete-3", 3),
		seqDeleteManifest("delete-2", 2),
	}

	tests := []struct {
		name      string
		manifests []iceberg.ManifestFile
		limit     int64
		want      []string // nil when the whole snapshot must be planned
	}{
		{name: "newest data is above every delete", manifests: appendsAfterDelete, limit: 10, want: []string{"data-4"}},
		{name: "two newest data manifests", manifests: appendsAfterDelete, limit: 24, want: []string{"data-4", "data-3"}},
		{name: "every manifest is needed", manifests: appendsAfterDelete, limit: 40},
		{
			name: "every data manifest is needed but deletes cannot apply",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, 16),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 32,
			want:  []string{"data-4", "data-3"},
		},
		{
			name: "list order does not matter",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-1", 1, 1, 16),
				seqDeleteManifest("delete-2", 2),
				seqDataManifest("data-3", 3, 3, 16),
				seqDataManifest("data-4", 4, 4, 16),
			},
			limit: 10,
			want:  []string{"data-4"},
		},
		{name: "same-commit delete is kept", manifests: mergeStream, limit: 10, want: []string{"data-3", "delete-3"}},
		{name: "deletes at the minimum are kept", manifests: mergeStream, limit: 20, want: []string{"data-3", "data-2", "delete-3", "delete-2"}},
		{
			name: "rewritten manifest with old data needs every delete",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-5", 5, 1, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 10,
		},
		{
			name: "manifest without live rows is skipped",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("emptied-4", 4, 4, 0),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 10,
			want:  []string{"data-3"},
		},
		{
			name: "data manifests cannot reach limit",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, 5),
				seqDataManifest("data-3", 3, 3, 5),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 20,
		},
		{
			name: "unknown row count",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, -1),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 10,
		},
		{
			name: "unknown delete sequence number",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-4", 4, 4, 16),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-unknown", -1),
			},
			limit: 10,
		},
		{
			name: "unknown data sequence number is reached last",
			manifests: []iceberg.ManifestFile{
				seqDataManifest("data-unknown", -1, -1, 16),
				seqDataManifest("data-3", 3, 3, 16),
				seqDeleteManifest("delete-2", 2),
			},
			limit: 20,
		},
		{name: "zero limit", manifests: appendsAfterDelete, limit: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := newestManifestsForLimit(tt.manifests, tt.limit)
			require.Equal(t, tt.want != nil, ok)
			if ok {
				assert.Equal(t, tt.want, manifestFilePaths(got))
			}
		})
	}

	t.Run("cap applies only when deletes can apply", func(t *testing.T) {
		const count = maxDataManifestsWithDeletes + 1
		manifests := []iceberg.ManifestFile{seqDeleteManifest("old", 1)}
		for i := range count {
			seq := int64(i + 2)
			manifests = append(manifests, seqDataManifest(fmt.Sprintf("data-%d", seq), seq, seq, 1))
		}

		got, ok := newestManifestsForLimit(manifests, count)
		require.True(t, ok)
		assert.Len(t, got, count)

		manifests = append(manifests, seqDeleteManifest("new", count+1))
		_, ok = newestManifestsForLimit(manifests, count)
		assert.False(t, ok)
		got, ok = newestManifestsForLimit(manifests, count-1)
		require.True(t, ok)
		assert.Len(t, got, count) // the data manifests and the delete manifest
	})
}

func manifestFilePaths(manifests []iceberg.ManifestFile) []string {
	paths := make([]string, len(manifests))
	for i, manifest := range manifests {
		paths[i] = manifest.FilePath()
	}

	return paths
}

// countedFile overrides the record count, which the builder would reject when
// it is negative.
type countedFile struct {
	iceberg.DataFile
	count int64
}

func (f countedFile) Count() int64 { return f.count }

func TestLiveRowsLowerBound(t *testing.T) {
	file := func(path string, content iceberg.ManifestEntryContent, format iceberg.FileFormat, rows int64) iceberg.DataFile {
		builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, content, path, format, nil, nil, nil, 1, 512)
		require.NoError(t, err)

		return countedFile{DataFile: builder.Build(), count: rows}
	}
	data := file("data.parquet", iceberg.EntryContentData, iceberg.ParquetFile, 10)
	position := func(rows int64) []iceberg.DataFile {
		return []iceberg.DataFile{file("pos.parquet", iceberg.EntryContentPosDeletes, iceberg.ParquetFile, rows)}
	}
	vector := func(rows int64) []iceberg.DataFile {
		return []iceberg.DataFile{file("dv.puffin", iceberg.EntryContentPosDeletes, iceberg.PuffinFile, rows)}
	}

	for _, tt := range []struct {
		name  string
		tasks []FileScanTask
		want  int64
	}{
		{"no tasks", nil, 0},
		{"no deletes", []FileScanTask{{File: data}}, 10},
		{"split file counts once", []FileScanTask{{File: data, Length: 256}, {File: data, Start: 256, Length: 256}}, 10},
		{"position delete", []FileScanTask{{File: data, DeleteFiles: position(3)}}, 7},
		{"deletion vector", []FileScanTask{{File: data, DeletionVectorFiles: vector(2)}}, 8},
		{"more deletes than rows", []FileScanTask{{File: data, DeleteFiles: position(50)}}, 0},
		{"zero position delete count", []FileScanTask{{File: data, DeleteFiles: position(0)}}, 0},
		{"negative position delete count", []FileScanTask{{File: data, DeleteFiles: position(-1)}}, 0},
		{"negative deletion vector count", []FileScanTask{{File: data, DeletionVectorFiles: vector(-1)}}, 0},
		{
			"equality delete",
			[]FileScanTask{{File: data, EqualityDeleteFiles: []iceberg.DataFile{
				file("eq.parquet", iceberg.EntryContentEqDeletes, iceberg.ParquetFile, 1),
			}}},
			0,
		},
		{
			"overflow",
			[]FileScanTask{
				{File: file("a.parquet", iceberg.EntryContentData, iceberg.ParquetFile, math.MaxInt64)},
				{File: data},
			},
			math.MaxInt64,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, liveRowsLowerBound(tt.tasks))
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
	rows       int64  // record count of the delete file; 0 means 1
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
		rows := max(m.rows, 1)
		content := iceberg.EntryContentPosDeletes
		if m.targetData == "" {
			content = iceberg.EntryContentEqDeletes
		}
		df, err := iceberg.NewDataFileBuilder(spec, content,
			tableLocation+"/data/"+m.name+".parquet", iceberg.ParquetFile,
			nil, nil, nil, rows, 512)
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
			tableLocation+"/metadata/"+m.name+".avro", iceberg.ManifestContentDeletes, m.seq, rows, entry))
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
	// sequence number and still applies, so planning must read and attach it.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-2", seq: 2, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{{name: "delete-2", seq: 2, targetData: "data-2"}},
	)

	tasks := f.planWithLimit(t, 10)
	assert.Equal(t, map[string]int{"mem://row-limit-deletes/data/data-2.parquet": 1}, taskDeleteCounts(tasks))
	assert.Equal(t, 1, f.fs.openCount[f.manifestPath("delete-2")])
	assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
}

func TestPlanFilesLocalRowLimitOnMergeStream(t *testing.T) {
	// Each commit after the first adds data and deletes rows of older data.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-3", seq: 3, rows: 16},
			{name: "data-2", seq: 2, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{
			{name: "delete-3", seq: 3, targetData: "data-2"},
			{name: "delete-2", seq: 2, targetData: "data-1"},
		},
	)
	data := func(name string) string { return "mem://row-limit-deletes/data/" + name + ".parquet" }

	tasks := f.planWithLimit(t, 10)
	assert.Equal(t, map[string]int{data("data-3"): 0}, taskDeleteCounts(tasks))
	require.NotNil(t, tasks[0].PlanningSnapshotID)
	assert.EqualValues(t, 1, *tasks[0].PlanningSnapshotID)
	assert.Equal(t, 1, f.fs.openCount[f.manifestPath("delete-3")])
	for _, name := range []string{"data-2", "data-1", "delete-2"} {
		assert.Zero(t, f.fs.openCount[f.manifestPath(name)], name)
	}

	tasks = f.planWithLimit(t, 20)
	assert.Equal(t, map[string]int{data("data-3"): 0, data("data-2"): 1}, taskDeleteCounts(tasks))
	assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])
}

func TestPlanFilesLocalRowLimitFallsBackWhenDeletesMayRemoveTooMuch(t *testing.T) {
	// The delete file may remove 10 of the 16 newest rows, so only 6 are certain.
	f := newRowLimitDeleteFixture(t,
		[]fixtureDataManifest{
			{name: "data-2", seq: 2, rows: 16},
			{name: "data-1", seq: 1, rows: 16},
		},
		[]fixtureDeleteManifest{{name: "delete-2", seq: 2, targetData: "data-2", rows: 10}},
	)
	data := func(name string) string { return "mem://row-limit-deletes/data/" + name + ".parquet" }

	tasks := f.planWithLimit(t, 6)
	assert.Equal(t, map[string]int{data("data-2"): 1}, taskDeleteCounts(tasks))
	assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])

	tasks = f.planWithLimit(t, 7)
	assert.Equal(t, map[string]int{data("data-2"): 1, data("data-1"): 0}, taskDeleteCounts(tasks))

	// The abandoned attempt must not count towards the scan report.
	scan := f.tbl.Scan().UseRowLimit(7)
	schema, err := scan.effectiveSchema()
	require.NoError(t, err)
	var acc scanMetricsAccumulator
	_, err = scan.planFilesLocal(t.Context(), &acc, schema, false)
	require.NoError(t, err)
	assert.EqualValues(t, 2, acc.resultDataFiles)
	assert.EqualValues(t, 1, acc.resultDeleteFiles)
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

	t.Run("same-commit equality delete is read but does not apply", func(t *testing.T) {
		// Committed with data-2, as an upsert writer does: it applies only to
		// the older data-1, so data-2 alone satisfies a small limit.
		f := newRowLimitDeleteFixture(t,
			[]fixtureDataManifest{
				{name: "data-2", seq: 2, rows: 16},
				{name: "data-1", seq: 1, rows: 16},
			},
			[]fixtureDeleteManifest{{name: "eq-delete-2", seq: 2}},
		)

		tasks := f.planWithLimit(t, 10)
		assert.Equal(t, map[string]int{data("data-2"): 0}, taskDeleteCounts(tasks))
		assert.Equal(t, 1, f.fs.openCount[f.manifestPath("eq-delete-2")])
		assert.Zero(t, f.fs.openCount[f.manifestPath("data-1")])

		tasks = f.planWithLimit(t, 20)
		assert.Equal(t, map[string]int{data("data-2"): 0, data("data-1"): 1}, taskDeleteCounts(tasks))
	})
}
