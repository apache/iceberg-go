// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testFSF(io iceio.IO) FSysF {
	return func(context.Context) (iceio.IO, error) { return io, nil }
}

// trackingCallsIO wraps trackingIO to count Open and Remove calls per path.
type trackingCallsIO struct {
	*trackingIO
	mu          sync.Mutex
	openCount   map[string]int
	removeCount map[string]int
}

func newTrackingCallsIO() *trackingCallsIO {
	return &trackingCallsIO{
		trackingIO:  newTrackingIO(),
		openCount:   make(map[string]int),
		removeCount: make(map[string]int),
	}
}

func (c *trackingCallsIO) Open(_ context.Context, name string) (iceio.File, error) {
	c.mu.Lock()
	c.openCount[name]++
	c.mu.Unlock()

	return c.trackingIO.Open(context.Background(), name)
}

func (c *trackingCallsIO) Remove(_ context.Context, name string) error {
	c.mu.Lock()
	c.removeCount[name]++
	c.mu.Unlock()

	return c.trackingIO.Remove(context.Background(), name)
}

type manifestEntrySpec struct {
	status iceberg.ManifestEntryStatus
	path   string
}

func writeManifestEntries(t testing.TB, tio *trackingIO, snapshotID, seqNum int64, manifestPath string, specs []manifestEntrySpec) iceberg.ManifestFile {
	t.Helper()

	dataSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	spec := iceberg.NewPartitionSpec()

	entries := make([]iceberg.ManifestEntry, 0, len(specs))
	var added, existing, deleted int32
	for _, s := range specs {
		df, err := iceberg.NewDataFileBuilder(
			spec, iceberg.EntryContentData, s.path, iceberg.ParquetFile,
			nil, nil, nil, 1, 1024,
		)
		require.NoError(t, err)
		entries = append(entries, iceberg.NewManifestEntryBuilder(s.status, &snapshotID, df.Build()).
			DataSequenceNumber(seqNum).
			Build())
		switch s.status {
		case iceberg.EntryStatusADDED:
			added++
		case iceberg.EntryStatusEXISTING:
			existing++
		case iceberg.EntryStatusDELETED:
			deleted++
		}
	}

	var buf bytes.Buffer
	_, err := iceberg.WriteManifest(manifestPath, &buf, 2, spec, dataSchema, snapshotID, entries)
	require.NoError(t, err)
	require.NoError(t, tio.WriteFile(context.Background(), manifestPath, buf.Bytes()))

	return iceberg.NewManifestBuilder(2, manifestPath, int64(buf.Len()), 0, snapshotID).
		SequenceNumber(seqNum, seqNum).
		AddedFiles(added).
		AddedRows(int64(added)).
		ExistingFiles(existing).
		ExistingRows(int64(existing)).
		DeletedFiles(deleted).
		DeletedRows(int64(deleted)).
		Build()
}

// writeManifest writes a v2 data manifest with a single ADDED
// entry pointing at dataPath into tio.files at manifestPath, and returns a
// ManifestFile descriptor with seqNum pre-assigned so the same descriptor
// can be referenced from multiple manifest lists.
func writeManifest(t testing.TB, tio *trackingIO, snapshotID, seqNum int64, manifestPath, dataPath string) iceberg.ManifestFile {
	t.Helper()

	return writeManifestEntries(t, tio, snapshotID, seqNum, manifestPath, []manifestEntrySpec{
		{status: iceberg.EntryStatusADDED, path: dataPath},
	})
}

// writeManifestList writes a v2 manifest list referencing the
// given manifests into tio.files at listPath.
func writeManifestList(t testing.TB, tio *trackingIO, snapshotID int64, listPath string, manifests []iceberg.ManifestFile) {
	t.Helper()

	var buf bytes.Buffer
	seqNum := int64(1)
	require.NoError(t, iceberg.WriteManifestList(2, &buf, snapshotID, nil, &seqNum, 0, manifests))
	require.NoError(t, tio.WriteFile(context.Background(), listPath, buf.Bytes()))
}

// metaJSONOpts configures the metadata document built by buildMetaJSON.
type metaJSONOpts struct {
	snapshots           string
	statistics          string
	partitionStatistics string
}

// buildMetaJSON returns the minimal v2 metadata document that ParseMetadataString will accept
func buildMetaJSON(o metaJSONOpts) string {
	return fmt.Sprintf(`{
	  "format-version": 2,
	  "table-uuid": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
	  "location": "s3://bucket/table",
	  "last-sequence-number": 0,
	  "last-updated-ms": 1000,
	  "last-column-id": 1,
	  "current-schema-id": 0,
	  "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
	  "default-spec-id": 0,
	  "partition-specs": [{"spec-id":0,"fields":[]}],
	  "last-partition-id": 0,
	  "default-sort-order-id": 0,
	  "sort-orders": [{"order-id":0,"fields":[]}],
	  "snapshots": [%s],
	  "statistics": [%s],
	  "partition-statistics": [%s]
	}`, o.snapshots, o.statistics, o.partitionStatistics)
}

func TestRemoveSnapshotsPostCommitSkipped(t *testing.T) {
	update := NewRemoveSnapshotsUpdate([]int64{1, 2, 3}, false)

	// PostCommit should return nil immediately when postCommit is false,
	// without accessing the table arguments (which are nil here)
	err := update.PostCommit(context.Background(), nil, nil)
	assert.NoError(t, err)
}

func TestRemoveSnapshotsPostCommitSkippedWhenGCDisabled(t *testing.T) {
	tests := []struct {
		name    string
		gcValue string
	}{
		{name: "false", gcValue: "false"},
		{name: "one", gcValue: "1"},
		{name: "garbage", gcValue: "garbage"},
		{name: "false with trailing space", gcValue: "false "},
		{name: "true with trailing space", gcValue: "true "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			preMeta := buildMetaJSON(metaJSONOpts{
				snapshots:  `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"}`,
				statistics: `{"snapshot-id":1,"statistics-path":"s3://bucket/stats/snap1.puffin","file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}`,
			})
			postMeta := buildMetaJSON(metaJSONOpts{})

			pre, err := ParseMetadataString(preMeta)
			require.NoError(t, err)
			post, err := ParseMetadataString(postMeta)
			require.NoError(t, err)

			postBuilder, err := MetadataBuilderFromBase(post, "")
			require.NoError(t, err)
			require.NoError(t, postBuilder.SetProperties(iceberg.Properties{GCEnabledKey: tt.gcValue}))
			post, err = postBuilder.Build()
			require.NoError(t, err)

			tio := newTrackingCallsIO()
			tio.files["s3://bucket/stats/snap1.puffin"] = []byte("puffin")
			fsF := testFSF(tio)
			preTable := New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil)
			postTable := New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil)

			update := NewRemoveSnapshotsUpdate([]int64{1}, true)
			require.NoError(t, update.PostCommit(context.Background(), preTable, postTable))
			require.Contains(t, tio.files, "s3://bucket/stats/snap1.puffin")
			require.Zero(t, tio.removeCount["s3://bucket/stats/snap1.puffin"])
		})
	}
}

func TestRemoveSnapshotsPostCommitDeletesStatisticsFiles(t *testing.T) {
	// preTable has snapshot 1 with associated statistics and partition statistics files.
	// postTable has no snapshots and no statistics (snapshot 1 has been expired).
	// PostCommit must delete the statistics paths that belonged to the expired snapshot.
	preMeta := buildMetaJSON(metaJSONOpts{
		snapshots:           `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"}`,
		statistics:          `{"snapshot-id":1,"statistics-path":"s3://bucket/stats/snap1.puffin","file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}`,
		partitionStatistics: `{"snapshot-id":1,"statistics-path":"s3://bucket/stats/snap1-part.puffin","file-size-in-bytes":50}`,
	})
	postMeta := buildMetaJSON(metaJSONOpts{})

	pre, err := ParseMetadataString(preMeta)
	require.NoError(t, err)
	post, err := ParseMetadataString(postMeta)
	require.NoError(t, err)

	tio := newTrackingIO()
	writeManifestList(t, tio, 1, "s3://bucket/meta/snap-1.avro", nil)
	tio.files["s3://bucket/stats/snap1.puffin"] = []byte("puffin")
	tio.files["s3://bucket/stats/snap1-part.puffin"] = []byte("puffin")

	fsF := testFSF(tio)
	preTable := New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil)
	postTable := New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil)

	update := NewRemoveSnapshotsUpdate([]int64{1}, true)
	err = update.PostCommit(context.Background(), preTable, postTable)
	require.NoError(t, err)

	assert.NotContains(t, tio.files, "s3://bucket/stats/snap1.puffin")
	assert.NotContains(t, tio.files, "s3://bucket/stats/snap1-part.puffin")
}

func TestRemoveSnapshotsPostCommitDeletesEveryStatisticsFileOfSnapshot(t *testing.T) {
	paths := []string{
		"s3://bucket/stats/snap1-a.puffin",
		"s3://bucket/stats/snap1-b.puffin",
		"s3://bucket/stats/snap1-part-a.puffin",
		"s3://bucket/stats/snap1-part-b.puffin",
	}
	stat := func(path string) string {
		return `{"snapshot-id":1,"statistics-path":"` + path + `","file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}`
	}
	partStat := func(path string) string {
		return `{"snapshot-id":1,"statistics-path":"` + path + `","file-size-in-bytes":50}`
	}
	pre, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots:           `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"}`,
		statistics:          stat(paths[0]) + "," + stat(paths[1]),
		partitionStatistics: partStat(paths[2]) + "," + partStat(paths[3]),
	}))
	require.NoError(t, err)
	post, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{}))
	require.NoError(t, err)

	tio := newTrackingIO()
	writeManifestList(t, tio, 1, "s3://bucket/meta/snap-1.avro", nil)
	for _, path := range paths {
		tio.files[path] = []byte("puffin")
	}

	fsF := testFSF(tio)
	preTable := New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil)
	postTable := New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil)

	update := NewRemoveSnapshotsUpdate([]int64{1}, true)
	require.NoError(t, update.PostCommit(context.Background(), preTable, postTable))

	for _, path := range paths {
		assert.NotContains(t, tio.files, path)
	}
}

func TestRemoveSnapshotsPostCommitPreservesStatisticsOfSurvivingSnapshots(t *testing.T) {
	// pre:  snapshots 1 and 2, statistics for both.
	// post: snapshot 1 expired, snapshot 2 kept with its statistics still present.
	// PostCommit must delete only snap1's statistics files; snap2's must survive.
	preMeta := buildMetaJSON(metaJSONOpts{
		snapshots: `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"},` +
			`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":"s3://bucket/meta/snap-2.avro"}`,
		statistics: `{"snapshot-id":1,"statistics-path":"s3://bucket/stats/snap1.puffin","file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]},` +
			`{"snapshot-id":2,"statistics-path":"s3://bucket/stats/snap2.puffin","file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}`,
		partitionStatistics: `{"snapshot-id":1,"statistics-path":"s3://bucket/stats/snap1-part.puffin","file-size-in-bytes":50},` +
			`{"snapshot-id":2,"statistics-path":"s3://bucket/stats/snap2-part.puffin","file-size-in-bytes":50}`,
	})
	postMeta := buildMetaJSON(metaJSONOpts{
		snapshots:           `{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":"s3://bucket/meta/snap-2.avro"}`,
		statistics:          `{"snapshot-id":2,"statistics-path":"s3://bucket/stats/snap2.puffin","file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}`,
		partitionStatistics: `{"snapshot-id":2,"statistics-path":"s3://bucket/stats/snap2-part.puffin","file-size-in-bytes":50}`,
	})

	pre, err := ParseMetadataString(preMeta)
	require.NoError(t, err)
	post, err := ParseMetadataString(postMeta)
	require.NoError(t, err)

	tio := newTrackingIO()
	writeManifestList(t, tio, 1, "s3://bucket/meta/snap-1.avro", nil)
	writeManifestList(t, tio, 2, "s3://bucket/meta/snap-2.avro", nil)
	tio.files["s3://bucket/stats/snap1.puffin"] = []byte("puffin")
	tio.files["s3://bucket/stats/snap1-part.puffin"] = []byte("puffin")
	tio.files["s3://bucket/stats/snap2.puffin"] = []byte("puffin")
	tio.files["s3://bucket/stats/snap2-part.puffin"] = []byte("puffin")

	fsF := testFSF(tio)
	preTable := New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil)
	postTable := New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil)

	update := NewRemoveSnapshotsUpdate([]int64{1}, true)
	err = update.PostCommit(context.Background(), preTable, postTable)
	require.NoError(t, err)

	// snap1's statistics must be deleted
	assert.NotContains(t, tio.files, "s3://bucket/stats/snap1.puffin")
	assert.NotContains(t, tio.files, "s3://bucket/stats/snap1-part.puffin")

	// snap2's statistics must survive
	assert.Contains(t, tio.files, "s3://bucket/stats/snap2.puffin")
	assert.Contains(t, tio.files, "s3://bucket/stats/snap2-part.puffin")
}

func TestRemoveSnapshotsPostCommitSharedManifestRetained(t *testing.T) {
	// Manifest M1 is referenced by both an expired snapshot (1) and a
	// retained snapshot (2), while M2 is retained-only. PostCommit must
	// keep M1, M2, and their data files, delete only snap1's manifest list,
	// and skip opening retained manifests when no data files are candidates.
	const (
		dataPath1     = "s3://bucket/data/file-1.parquet"
		dataPath2     = "s3://bucket/data/file-2.parquet"
		manifestPath1 = "s3://bucket/meta/manifest-shared.avro"
		manifestPath2 = "s3://bucket/meta/manifest-retained.avro"
		manifestList1 = "s3://bucket/meta/snap-1.avro"
		manifestList2 = "s3://bucket/meta/snap-2.avro"
	)

	tio := newTrackingCallsIO()
	m1 := writeManifest(t, tio.trackingIO, 1, 1, manifestPath1, dataPath1)
	m2 := writeManifest(t, tio.trackingIO, 2, 2, manifestPath2, dataPath2)
	writeManifestList(t, tio.trackingIO, 1, manifestList1, []iceberg.ManifestFile{m1})
	writeManifestList(t, tio.trackingIO, 2, manifestList2, []iceberg.ManifestFile{m1, m2})
	tio.files[dataPath1] = []byte("data")
	tio.files[dataPath2] = []byte("data")

	require.NoError(t, runRemoveSnapshotsPostCommit(t, context.Background(), tio,
		metaJSONOpts{
			snapshots: fmt.Sprintf(
				`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q},`+
					`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`,
				manifestList1, manifestList2),
		},
		metaJSONOpts{
			snapshots: fmt.Sprintf(`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`, manifestList2),
		},
		[]int64{1}))

	assert.NotContains(t, tio.files, manifestList1)
	assert.Contains(t, tio.files, manifestPath1)
	assert.Contains(t, tio.files, manifestPath2)
	assert.Contains(t, tio.files, dataPath1)
	assert.Contains(t, tio.files, dataPath2)
	assert.Contains(t, tio.files, manifestList2)
	assert.Zero(t, tio.openCount[manifestPath1])
	assert.Zero(t, tio.openCount[manifestPath2])
}

func TestRemoveSnapshotsPostCommitKeepsFilesOfSnapshotStillInPostTable(t *testing.T) {
	const (
		dataPath     = "s3://bucket/data/file-1.parquet"
		manifestPath = "s3://bucket/meta/manifest-1.avro"
		manifestList = "s3://bucket/meta/snap-1.avro"
	)

	tio := newTrackingIO()
	mf := writeManifest(t, tio, 1, 1, manifestPath, dataPath)
	writeManifestList(t, tio, 1, manifestList, []iceberg.ManifestFile{mf})
	tio.files[dataPath] = []byte("data")

	meta, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots: fmt.Sprintf(`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q}`, manifestList),
	}))
	require.NoError(t, err)
	tbl := New(Identifier{"ns", "tbl"}, meta, "metadata.json", testFSF(tio), nil)

	update := NewRemoveSnapshotsUpdate([]int64{1}, true)
	require.NoError(t, update.PostCommit(context.Background(), tbl, tbl))

	assert.Contains(t, tio.files, manifestList)
	assert.Contains(t, tio.files, manifestPath)
	assert.Contains(t, tio.files, dataPath)
}

func TestRemoveSnapshotsPostCommitKeepsStatisticsOfSnapshotStillInPostTable(t *testing.T) {
	// Omit statistics from postTable to verify that retaining the snapshot is sufficient.
	const (
		statsPath     = "s3://bucket/stats/snap1.puffin"
		partStatsPath = "s3://bucket/stats/snap1-part.puffin"
	)
	pre, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots:           `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"}`,
		statistics:          `{"snapshot-id":1,"statistics-path":"` + statsPath + `","file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}`,
		partitionStatistics: `{"snapshot-id":1,"statistics-path":"` + partStatsPath + `","file-size-in-bytes":50}`,
	}))
	require.NoError(t, err)
	post, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots: `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"}`,
	}))
	require.NoError(t, err)

	tio := newTrackingIO()
	writeManifestList(t, tio, 1, "s3://bucket/meta/snap-1.avro", nil)
	tio.files[statsPath] = []byte("puffin")
	tio.files[partStatsPath] = []byte("puffin")

	fsF := testFSF(tio)
	preTable := New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil)
	postTable := New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil)

	update := NewRemoveSnapshotsUpdate([]int64{1}, true)
	require.NoError(t, update.PostCommit(context.Background(), preTable, postTable))

	assert.Contains(t, tio.files, statsPath)
	assert.Contains(t, tio.files, partStatsPath)
}

func TestRemoveSnapshotsPostCommitSharedManifestExpiredOnce(t *testing.T) {
	// Manifest M is referenced by two expired snapshots (1 and 2) and no
	// retained snapshot. PostCommit must delete M and its data file, and
	// must open M exactly once across the two expired snapshots — the
	// dedup invariant the PR is built on. Open count on the shared
	// manifest is the perf signal: a regression that drops the dedup
	// would open it twice.
	const (
		dataPath      = "s3://bucket/data/file-1.parquet"
		manifestPath  = "s3://bucket/meta/manifest-shared.avro"
		manifestList1 = "s3://bucket/meta/snap-1.avro"
		manifestList2 = "s3://bucket/meta/snap-2.avro"
	)

	tio := newTrackingCallsIO()
	mf := writeManifest(t, tio.trackingIO, 1, 1, manifestPath, dataPath)
	writeManifestList(t, tio.trackingIO, 1, manifestList1, []iceberg.ManifestFile{mf})
	writeManifestList(t, tio.trackingIO, 2, manifestList2, []iceberg.ManifestFile{mf})
	tio.files[dataPath] = []byte("data")

	preMeta := buildMetaJSON(metaJSONOpts{
		snapshots: fmt.Sprintf(
			`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q},`+
				`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`,
			manifestList1, manifestList2),
	})
	postMeta := buildMetaJSON(metaJSONOpts{})

	pre, err := ParseMetadataString(preMeta)
	require.NoError(t, err)
	post, err := ParseMetadataString(postMeta)
	require.NoError(t, err)

	fsF := testFSF(tio)
	preTable := New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil)
	postTable := New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil)

	update := NewRemoveSnapshotsUpdate([]int64{1, 2}, true)
	err = update.PostCommit(context.Background(), preTable, postTable)
	require.NoError(t, err)

	// Both manifest lists, the shared manifest, and its data file must
	// all be deleted.
	assert.NotContains(t, tio.files, manifestList1)
	assert.NotContains(t, tio.files, manifestList2)
	assert.NotContains(t, tio.files, manifestPath)
	assert.NotContains(t, tio.files, dataPath)

	// The shared manifest must be opened exactly once: snap1's pass
	// records it in visitedManifests, snap2's pass must skip it.
	assert.Equal(t, 1, tio.openCount[manifestPath],
		"shared manifest must be read only once across expired snapshots")

	// Each file must be deleted exactly once.
	assert.Equal(t, 1, tio.removeCount[manifestPath],
		"shared manifest must be deleted exactly once")
	assert.Equal(t, 1, tio.removeCount[dataPath],
		"data file must be deleted exactly once")
}

type openHookIO struct {
	*trackingCallsIO
	onOpen   func(ctx context.Context, name string) error
	onRemove func(ctx context.Context, name string) error
}

func (h *openHookIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if h.onOpen != nil {
		if err := h.onOpen(ctx, name); err != nil {
			return nil, err
		}
	}

	return h.trackingCallsIO.Open(ctx, name)
}

func (h *openHookIO) Remove(ctx context.Context, name string) error {
	if h.onRemove != nil {
		if err := h.onRemove(ctx, name); err != nil {
			return err
		}
	}

	return h.trackingCallsIO.Remove(ctx, name)
}

func newTwoGoroutineGate() func(context.Context) error {
	var seen atomic.Int32
	var once sync.Once
	ready := make(chan struct{})

	return func(ctx context.Context) error {
		if seen.Add(1) >= 2 {
			once.Do(func() { close(ready) })

			return nil
		}
		select {
		case <-ready:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func runRemoveSnapshotsPostCommit(t testing.TB, ctx context.Context, fio iceio.IO, preOpts, postOpts metaJSONOpts, expiredIDs []int64) error {
	t.Helper()

	pre, err := ParseMetadataString(buildMetaJSON(preOpts))
	require.NoError(t, err)
	post, err := ParseMetadataString(buildMetaJSON(postOpts))
	require.NoError(t, err)

	fsF := testFSF(fio)
	update := NewRemoveSnapshotsUpdate(expiredIDs, true)

	return update.PostCommit(ctx,
		New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil),
		New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil))
}

func TestRemoveSnapshotsPostCommitParallelAndBounded(t *testing.T) {
	const (
		expiredCount  = 12
		retainedCount = 12
	)

	var inFlight, maxInFlight atomic.Int32
	gates := map[string]func(context.Context) error{
		"snap-":         newTwoGoroutineGate(),
		"exp-manifest-": newTwoGoroutineGate(),
		"ret-manifest-": newTwoGoroutineGate(),
	}
	obs := &openHookIO{
		trackingCallsIO: newTrackingCallsIO(),
		onOpen: func(ctx context.Context, name string) error {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			for prefix, arrive := range gates {
				if strings.Contains(name, prefix) {
					return arrive(ctx)
				}
			}

			return nil
		},
	}

	var preSnaps, postSnaps []string
	expiredIDs := make([]int64, 0, expiredCount)
	for i := 1; i <= expiredCount; i++ {
		id := int64(i)
		expiredIDs = append(expiredIDs, id)
		listPath := fmt.Sprintf("s3://bucket/meta/snap-exp-%d.avro", i)
		manPath := fmt.Sprintf("s3://bucket/meta/exp-manifest-%d.avro", i)
		dataPath := fmt.Sprintf("s3://bucket/data/exp-file-%d.parquet", i)
		mf := writeManifest(t, obs.trackingIO, id, id, manPath, dataPath)
		writeManifestList(t, obs.trackingIO, id, listPath, []iceberg.ManifestFile{mf})
		obs.files[dataPath] = []byte("data")
		preSnaps = append(preSnaps, fmt.Sprintf(`{"snapshot-id":%d,"timestamp-ms":%d,"manifest-list":%q}`, id, i*1000, listPath))
	}
	for i := 1; i <= retainedCount; i++ {
		id := int64(expiredCount + i)
		listPath := fmt.Sprintf("s3://bucket/meta/snap-ret-%d.avro", i)
		manPath := fmt.Sprintf("s3://bucket/meta/ret-manifest-%d.avro", i)
		dataPath := fmt.Sprintf("s3://bucket/data/ret-file-%d.parquet", i)
		mf := writeManifest(t, obs.trackingIO, id, id, manPath, dataPath)
		writeManifestList(t, obs.trackingIO, id, listPath, []iceberg.ManifestFile{mf})
		obs.files[dataPath] = []byte("data")
		snapJSON := fmt.Sprintf(`{"snapshot-id":%d,"timestamp-ms":%d,"manifest-list":%q}`, id, int(id)*1000, listPath)
		preSnaps = append(preSnaps, snapJSON)
		postSnaps = append(postSnaps, snapJSON)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, runRemoveSnapshotsPostCommit(t, ctx, obs,
		metaJSONOpts{snapshots: strings.Join(preSnaps, ",")},
		metaJSONOpts{snapshots: strings.Join(postSnaps, ",")},
		expiredIDs))

	assert.GreaterOrEqual(t, int(maxInFlight.Load()), 2)
	assert.LessOrEqual(t, int(maxInFlight.Load()), expireFilesConcurrency)
	for i := 1; i <= expiredCount; i++ {
		assert.NotContains(t, obs.files, fmt.Sprintf("s3://bucket/meta/snap-exp-%d.avro", i))
		assert.NotContains(t, obs.files, fmt.Sprintf("s3://bucket/meta/exp-manifest-%d.avro", i))
		assert.NotContains(t, obs.files, fmt.Sprintf("s3://bucket/data/exp-file-%d.parquet", i))
	}
	for i := 1; i <= retainedCount; i++ {
		assert.Contains(t, obs.files, fmt.Sprintf("s3://bucket/meta/snap-ret-%d.avro", i))
		assert.Contains(t, obs.files, fmt.Sprintf("s3://bucket/meta/ret-manifest-%d.avro", i))
		assert.Contains(t, obs.files, fmt.Sprintf("s3://bucket/data/ret-file-%d.parquet", i))
	}
}

func TestRemoveSnapshotsPostCommitEmptyManifestListSkipsRetainedManifests(t *testing.T) {
	const (
		list1   = "s3://bucket/meta/snap-1.avro"
		list2   = "s3://bucket/meta/snap-2.avro"
		manRet  = "s3://bucket/meta/manifest-ret.avro"
		dataRet = "s3://bucket/data/file-ret.parquet"
	)

	tio := newTrackingCallsIO()
	mRet := writeManifest(t, tio.trackingIO, 2, 2, manRet, dataRet)
	writeManifestList(t, tio.trackingIO, 1, list1, nil)
	writeManifestList(t, tio.trackingIO, 2, list2, []iceberg.ManifestFile{mRet})
	tio.files[dataRet] = []byte("data")

	require.NoError(t, runRemoveSnapshotsPostCommit(t, context.Background(), tio,
		metaJSONOpts{
			snapshots: fmt.Sprintf(
				`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q},`+
					`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`,
				list1, list2),
		},
		metaJSONOpts{
			snapshots: fmt.Sprintf(`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`, list2),
		},
		[]int64{1}))

	assert.NotContains(t, tio.files, list1)
	assert.Contains(t, tio.files, manRet)
	assert.Contains(t, tio.files, dataRet)
	assert.Zero(t, tio.openCount[manRet])
}

func TestRemoveSnapshotsPostCommitRetainedProtection(t *testing.T) {
	t.Run("existing deleted and zero-count retained manifests", func(t *testing.T) {
		const (
			list1         = "s3://bucket/meta/snap-1.avro"
			list2         = "s3://bucket/meta/snap-2.avro"
			manExpired    = "s3://bucket/meta/manifest-exp.avro"
			manRetMixed   = "s3://bucket/meta/manifest-ret-mixed.avro"
			manRetZeroCnt = "s3://bucket/meta/manifest-ret-zero-counts.avro"
			dataKept      = "s3://bucket/data/file-kept.parquet"
			dataZeroKept  = "s3://bucket/data/file-zero-count-kept.parquet"
			dataDelMixed  = "s3://bucket/data/file-del-mixed.parquet"
			dataRetLive   = "s3://bucket/data/file-ret-live.parquet"
		)

		tio := newTrackingCallsIO()
		mExp := writeManifestEntries(t, tio.trackingIO, 1, 1, manExpired, []manifestEntrySpec{
			{status: iceberg.EntryStatusADDED, path: dataKept},
			{status: iceberg.EntryStatusADDED, path: dataZeroKept},
			{status: iceberg.EntryStatusADDED, path: dataDelMixed},
		})
		mRetMixed := writeManifestEntries(t, tio.trackingIO, 2, 2, manRetMixed, []manifestEntrySpec{
			{status: iceberg.EntryStatusEXISTING, path: dataKept},
			{status: iceberg.EntryStatusDELETED, path: dataDelMixed},
			{status: iceberg.EntryStatusADDED, path: dataRetLive},
		})
		// Simulate an external writer (e.g. Athena) producing (0, 0, 0) file counts
		// on a manifest that still contains a live EXISTING entry.
		mRetZeroReal := writeManifestEntries(t, tio.trackingIO, 2, 2, manRetZeroCnt, []manifestEntrySpec{
			{status: iceberg.EntryStatusEXISTING, path: dataZeroKept},
		})
		mRetZero := iceberg.NewManifestBuilder(2, manRetZeroCnt, mRetZeroReal.Length(), 0, 2).
			SequenceNumber(2, 2).
			Build()

		writeManifestList(t, tio.trackingIO, 1, list1, []iceberg.ManifestFile{mExp})
		writeManifestList(t, tio.trackingIO, 2, list2, []iceberg.ManifestFile{mRetMixed, mRetZero})
		for _, p := range []string{dataKept, dataZeroKept, dataDelMixed, dataRetLive} {
			tio.files[p] = []byte("data")
		}

		require.NoError(t, runRemoveSnapshotsPostCommit(t, context.Background(), tio,
			metaJSONOpts{
				snapshots: fmt.Sprintf(
					`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q},`+
						`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`,
					list1, list2),
			},
			metaJSONOpts{
				snapshots: fmt.Sprintf(`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`, list2),
			},
			[]int64{1}))

		assert.Contains(t, tio.files, dataKept)
		assert.Contains(t, tio.files, dataZeroKept, "zero-count retained manifest must still be scanned")
		assert.Contains(t, tio.files, dataRetLive)
		assert.NotContains(t, tio.files, dataDelMixed)
		assert.NotContains(t, tio.files, manExpired)
		assert.NotContains(t, tio.files, list1)
	})

	t.Run("expired statistics puffin protected by v3 delete manifest DV", func(t *testing.T) {
		const (
			list1        = "s3://bucket/meta/snap-1.avro"
			list2        = "s3://bucket/meta/snap-2.avro"
			manRetDel    = "s3://bucket/meta/manifest-ret-dv.avro"
			dataLive     = "s3://bucket/data/file-live.parquet"
			sharedDVStat = "s3://bucket/stats/snap1-dv.puffin"
			expiredStat  = "s3://bucket/stats/snap1-only.puffin"
		)

		tio := newTrackingCallsIO()
		dataSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		)
		spec := iceberg.NewPartitionSpec()
		snapID := int64(2)
		seqNum := int64(2)

		dvBuilder, err := iceberg.NewDataFileBuilder(
			spec, iceberg.EntryContentPosDeletes, sharedDVStat, iceberg.PuffinFile,
			nil, nil, nil, 1, 100,
		)
		require.NoError(t, err)
		dvFile := dvBuilder.
			ReferencedDataFile(dataLive).
			ContentOffset(4).
			ContentSizeInBytes(64).
			Build()
		dvEntry := iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, &snapID, dvFile).
			DataSequenceNumber(seqNum).
			Build()

		var manBuf bytes.Buffer
		mw, err := iceberg.NewManifestWriter(3, &manBuf, spec, dataSchema, snapID,
			iceberg.WithManifestWriterContent(iceberg.ManifestContentDeletes))
		require.NoError(t, err)
		require.NoError(t, mw.Add(dvEntry))
		require.NoError(t, mw.Close())
		require.NoError(t, tio.WriteFile(context.Background(), manRetDel, manBuf.Bytes()))

		mRetDV := iceberg.NewManifestBuilder(3, manRetDel, int64(manBuf.Len()), 0, snapID).
			Content(iceberg.ManifestContentDeletes).
			SequenceNumber(seqNum, seqNum).
			AddedFiles(1).
			AddedRows(1).
			Build()

		// Snapshot 1 has an empty manifest list (zero expired data files in Pass 2),
		// so expired statistics paths are the sole candidates triggering Pass 3.
		var list1Buf, list2Buf bytes.Buffer
		seq1 := int64(1)
		require.NoError(t, iceberg.WriteManifestList(3, &list1Buf, 1, nil, &seq1, 0, nil))
		require.NoError(t, tio.WriteFile(context.Background(), list1, list1Buf.Bytes()))
		require.NoError(t, iceberg.WriteManifestList(3, &list2Buf, snapID, nil, &seqNum, 0, []iceberg.ManifestFile{mRetDV}))
		require.NoError(t, tio.WriteFile(context.Background(), list2, list2Buf.Bytes()))

		tio.files[sharedDVStat] = []byte("puffin-dv")
		tio.files[expiredStat] = []byte("puffin-stats")

		buildV3Meta := func(snaps, stats string) Metadata {
			raw := fmt.Sprintf(`{
				"format-version": 3,
				"table-uuid": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
				"location": "s3://bucket/table",
				"last-sequence-number": 2,
				"next-row-id": 0,
				"last-updated-ms": 2000,
				"last-column-id": 1,
				"current-schema-id": 0,
				"schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
				"default-spec-id": 0,
				"partition-specs": [{"spec-id":0,"fields":[]}],
				"last-partition-id": 0,
				"default-sort-order-id": 0,
				"sort-orders": [{"order-id":0,"fields":[]}],
				"snapshots": [%s],
				"statistics": [%s]
			}`, snaps, stats)
			meta, err := ParseMetadataString(raw)
			require.NoError(t, err)

			return meta
		}

		pre := buildV3Meta(
			fmt.Sprintf(
				`{"snapshot-id":1,"sequence-number":1,"timestamp-ms":1000,"manifest-list":%q,"first-row-id":0,"added-rows":0},`+
					`{"snapshot-id":2,"sequence-number":2,"timestamp-ms":2000,"manifest-list":%q,"first-row-id":0,"added-rows":0}`,
				list1, list2),
			fmt.Sprintf(
				`{"snapshot-id":1,"statistics-path":%q,"file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]},`+
					`{"snapshot-id":1,"statistics-path":%q,"file-size-in-bytes":100,"file-footer-size-in-bytes":10,"blob-metadata":[]}`,
				sharedDVStat, expiredStat),
		)
		post := buildV3Meta(
			fmt.Sprintf(`{"snapshot-id":2,"sequence-number":2,"timestamp-ms":2000,"manifest-list":%q,"first-row-id":0,"added-rows":0}`, list2),
			"",
		)

		fsF := testFSF(tio)
		update := NewRemoveSnapshotsUpdate([]int64{1}, true)
		require.NoError(t, update.PostCommit(context.Background(),
			New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil),
			New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil)))

		assert.Contains(t, tio.files, sharedDVStat, "expired Puffin statistics file referenced by a live v3 DV must survive")
		assert.NotContains(t, tio.files, expiredStat)
		assert.NotContains(t, tio.files, list1)
		assert.Equal(t, 1, tio.openCount[manRetDel], "retained delete manifest must be scanned when unretained statistics paths remain")
	})
}

func TestRemoveSnapshotsPostCommitPreCanceledContext(t *testing.T) {
	tio := newTrackingCallsIO()
	m1 := writeManifest(t, tio.trackingIO, 1, 1, "s3://bucket/meta/manifest-1.avro", "s3://bucket/data/file-1.parquet")
	writeManifestList(t, tio.trackingIO, 1, "s3://bucket/meta/snap-1.avro", []iceberg.ManifestFile{m1})
	tio.files["s3://bucket/data/file-1.parquet"] = []byte("data")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := runRemoveSnapshotsPostCommit(t, ctx, tio,
		metaJSONOpts{snapshots: `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"}`},
		metaJSONOpts{},
		[]int64{1})
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, tio.openCount)
	assert.Empty(t, tio.removeCount)
}

func TestRemoveSnapshotsPostCommitReadErrorCancelsAndDeletesNothing(t *testing.T) {
	tests := []struct {
		name        string
		missingPath string
		blockPath   string
	}{
		{
			name:        "manifest list error",
			missingPath: "s3://bucket/meta/snap-1.avro",
			blockPath:   "s3://bucket/meta/snap-2.avro",
		},
		{
			name:        "expired manifest error",
			missingPath: "s3://bucket/meta/manifest-exp-1.avro",
			blockPath:   "s3://bucket/meta/manifest-exp-2.avro",
		},
		{
			name:        "retained manifest error",
			missingPath: "s3://bucket/meta/manifest-ret-1.avro",
			blockPath:   "s3://bucket/meta/manifest-ret-2.avro",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			blockStarted := make(chan struct{})
			var startOnce sync.Once
			var blockedErr atomic.Value

			obs := &openHookIO{
				trackingCallsIO: newTrackingCallsIO(),
				onOpen: func(ctx context.Context, name string) error {
					switch name {
					case tt.blockPath:
						startOnce.Do(func() { close(blockStarted) })
						<-ctx.Done()
						blockedErr.Store(ctx.Err())

						return ctx.Err()
					case tt.missingPath:
						select {
						case <-blockStarted:
						case <-ctx.Done():
							return ctx.Err()
						}

						return fs.ErrNotExist
					}

					return nil
				},
			}

			mExp1 := writeManifest(t, obs.trackingIO, 1, 1, "s3://bucket/meta/manifest-exp-1.avro", "s3://bucket/data/exp-1.parquet")
			mExp2 := writeManifest(t, obs.trackingIO, 2, 2, "s3://bucket/meta/manifest-exp-2.avro", "s3://bucket/data/exp-2.parquet")
			mRet1 := writeManifest(t, obs.trackingIO, 3, 3, "s3://bucket/meta/manifest-ret-1.avro", "s3://bucket/data/ret-1.parquet")
			mRet2 := writeManifest(t, obs.trackingIO, 4, 4, "s3://bucket/meta/manifest-ret-2.avro", "s3://bucket/data/ret-2.parquet")
			writeManifestList(t, obs.trackingIO, 1, "s3://bucket/meta/snap-1.avro", []iceberg.ManifestFile{mExp1})
			writeManifestList(t, obs.trackingIO, 2, "s3://bucket/meta/snap-2.avro", []iceberg.ManifestFile{mExp2})
			writeManifestList(t, obs.trackingIO, 3, "s3://bucket/meta/snap-3.avro", []iceberg.ManifestFile{mRet1})
			writeManifestList(t, obs.trackingIO, 4, "s3://bucket/meta/snap-4.avro", []iceberg.ManifestFile{mRet2})
			for _, p := range []string{
				"s3://bucket/data/exp-1.parquet",
				"s3://bucket/data/exp-2.parquet",
				"s3://bucket/data/ret-1.parquet",
				"s3://bucket/data/ret-2.parquet",
			} {
				obs.files[p] = []byte("data")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			err := runRemoveSnapshotsPostCommit(t, ctx, obs,
				metaJSONOpts{
					snapshots: `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"},` +
						`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":"s3://bucket/meta/snap-2.avro"},` +
						`{"snapshot-id":3,"timestamp-ms":3000,"manifest-list":"s3://bucket/meta/snap-3.avro"},` +
						`{"snapshot-id":4,"timestamp-ms":4000,"manifest-list":"s3://bucket/meta/snap-4.avro"}`,
				},
				metaJSONOpts{
					snapshots: `{"snapshot-id":3,"timestamp-ms":3000,"manifest-list":"s3://bucket/meta/snap-3.avro"},` +
						`{"snapshot-id":4,"timestamp-ms":4000,"manifest-list":"s3://bucket/meta/snap-4.avro"}`,
				},
				[]int64{1, 2})
			require.ErrorIs(t, err, fs.ErrNotExist)
			require.NoError(t, ctx.Err(), "parent context must not have timed out")
			assert.Empty(t, obs.removeCount)
			gotErr, ok := blockedErr.Load().(error)
			require.True(t, ok, "in-flight sibling read should observe cancellation")
			assert.ErrorIs(t, gotErr, context.Canceled)
		})
	}
}

type bulkHookIO struct {
	*openHookIO
	onDeleteFiles func(ctx context.Context, paths []string) ([]string, error)
	bulkCalls     atomic.Int32
}

func (b *bulkHookIO) DeleteFiles(ctx context.Context, paths []string) ([]string, error) {
	b.bulkCalls.Add(1)
	if b.onDeleteFiles != nil {
		return b.onDeleteFiles(ctx, paths)
	}

	return paths, nil
}

func TestRemoveSnapshotsPostCommitDeleteCancellationAndBulkFallback(t *testing.T) {
	setupTwoSnapshots := func(t *testing.T, tio *trackingIO) (metaJSONOpts, metaJSONOpts) {
		t.Helper()
		m1 := writeManifest(t, tio, 1, 1, "s3://bucket/meta/manifest-1.avro", "s3://bucket/data/file-1.parquet")
		m2 := writeManifest(t, tio, 2, 2, "s3://bucket/meta/manifest-2.avro", "s3://bucket/data/file-2.parquet")
		writeManifestList(t, tio, 1, "s3://bucket/meta/snap-1.avro", []iceberg.ManifestFile{m1})
		writeManifestList(t, tio, 2, "s3://bucket/meta/snap-2.avro", []iceberg.ManifestFile{m2})
		tio.files["s3://bucket/data/file-1.parquet"] = []byte("data")
		tio.files["s3://bucket/data/file-2.parquet"] = []byte("data")

		return metaJSONOpts{
				snapshots: `{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":"s3://bucket/meta/snap-1.avro"},` +
					`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":"s3://bucket/meta/snap-2.avro"}`,
			},
			metaJSONOpts{
				snapshots: `{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":"s3://bucket/meta/snap-2.avro"}`,
			}
	}

	t.Run("pre-delete cancellation skips physical deletion", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		bio := &bulkHookIO{
			openHookIO: &openHookIO{
				trackingCallsIO: newTrackingCallsIO(),
				onOpen: func(_ context.Context, name string) error {
					if name == "s3://bucket/meta/manifest-2.avro" {
						cancel()
					}

					return nil
				},
			},
		}
		preOpts, postOpts := setupTwoSnapshots(t, bio.trackingIO)

		err := runRemoveSnapshotsPostCommit(t, ctx, bio, preOpts, postOpts, []int64{1})
		require.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, bio.bulkCalls.Load())
		assert.Empty(t, bio.removeCount)
	})

	t.Run("canceled bulk delete skips per-key fallback", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		bio := &bulkHookIO{
			openHookIO: &openHookIO{trackingCallsIO: newTrackingCallsIO()},
			onDeleteFiles: func(_ context.Context, _ []string) ([]string, error) {
				cancel()

				return nil, context.Canceled
			},
		}
		preOpts, postOpts := setupTwoSnapshots(t, bio.trackingIO)

		err := runRemoveSnapshotsPostCommit(t, ctx, bio, preOpts, postOpts, []int64{1})
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, int32(1), bio.bulkCalls.Load())
		assert.Empty(t, bio.removeCount)
	})

	t.Run("bulk delete error with all paths reported deleted is not discarded", func(t *testing.T) {
		sentinel := errors.New("bulk delete error")
		bio := &bulkHookIO{
			openHookIO: &openHookIO{trackingCallsIO: newTrackingCallsIO()},
			onDeleteFiles: func(_ context.Context, paths []string) ([]string, error) {
				return paths, sentinel
			},
		}
		preOpts, postOpts := setupTwoSnapshots(t, bio.trackingIO)

		err := runRemoveSnapshotsPostCommit(t, context.Background(), bio, preOpts, postOpts, []int64{1})
		require.ErrorIs(t, err, sentinel)
		assert.Equal(t, int32(1), bio.bulkCalls.Load())
		assert.Empty(t, bio.removeCount)
	})

	t.Run("bulk delete partial failure succeeds when fallback removes missed path", func(t *testing.T) {
		sentinel := errors.New("partial bulk failure")
		var bio *bulkHookIO
		bio = &bulkHookIO{
			openHookIO: &openHookIO{trackingCallsIO: newTrackingCallsIO()},
			onDeleteFiles: func(_ context.Context, paths []string) ([]string, error) {
				for _, p := range paths[:len(paths)-1] {
					delete(bio.files, p)
				}

				return paths[:len(paths)-1], sentinel
			},
		}
		preOpts, postOpts := setupTwoSnapshots(t, bio.trackingIO)

		require.NoError(t, runRemoveSnapshotsPostCommit(t, context.Background(), bio, preOpts, postOpts, []int64{1}))
		assert.Equal(t, int32(1), bio.bulkCalls.Load())
		assert.Len(t, bio.removeCount, 1)
	})

	t.Run("per-key remove loop stops promptly on cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var removes atomic.Int32
		obs := &openHookIO{
			trackingCallsIO: newTrackingCallsIO(),
			onRemove: func(_ context.Context, _ string) error {
				removes.Add(1)
				cancel()

				return nil
			},
		}
		preOpts, postOpts := setupTwoSnapshots(t, obs.trackingIO)

		err := runRemoveSnapshotsPostCommit(t, ctx, obs, preOpts, postOpts, []int64{1})
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, int32(1), removes.Load())
	})
}

func TestUnmarshalUpdates(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.TruncateTransform{Width: 19}, Name: "str_truncate",
		},
		iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001,
			Transform: iceberg.BucketTransform{NumBuckets: 25}, Name: "int_bucket",
		},
	)
	sortOrder, err := NewSortOrder(
		22,
		[]SortField{
			{SourceIDs: []int{19}, Transform: iceberg.IdentityTransform{}, NullOrder: NullsFirst, Direction: SortASC},
			{SourceIDs: []int{25}, Transform: iceberg.BucketTransform{NumBuckets: 4}, NullOrder: NullsLast, Direction: SortDESC},
			{SourceIDs: []int{22}, Transform: iceberg.VoidTransform{}, NullOrder: NullsFirst, Direction: SortASC},
		},
	)
	require.NoError(t, err)

	testCases := []struct {
		name        string
		data        []byte
		expected    Updates
		expectedErr bool
		errContains string
	}{
		{
			name: "should unmarshal a list of updates",
			data: []byte(`[
				{"action": "assign-uuid", "uuid": "550e8400-e29b-41d4-a716-446655440000"},
				{"action": "upgrade-format-version", "format-version": 2},
				{"action": "set-location", "location": "s3://bucket/new-location"},
				{"action": "set-properties", "updates": {"key1": "value1"}},
				{"action": "remove-properties", "removals": ["key2"]},
				{"action": "remove-schemas", "schema-ids": [1,2,3,4]},
				{"action": "remove-partition-specs", "spec-ids": [1,2,3]},
				{"action": "remove-snapshots", "snapshot-ids": [1,2]},
				{"action": "remove-snapshot-ref", "ref-name": "main"},
				{"action": "set-default-sort-order", "sort-order-id": 1},
				{"action": "set-default-spec", "spec-id": 1},
				{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 1}
			]`),
			expected: Updates{
				NewAssignUUIDUpdate(uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")),
				NewUpgradeFormatVersionUpdate(2),
				NewSetLocationUpdate("s3://bucket/new-location"),
				NewSetPropertiesUpdate(iceberg.Properties{"key1": "value1"}),
				NewRemovePropertiesUpdate([]string{"key2"}),
				NewRemoveSchemasUpdate([]int{1, 2, 3, 4}),
				NewRemoveSpecUpdate([]int{1, 2, 3}),
				NewRemoveSnapshotsUpdate([]int64{1, 2}, false),
				NewRemoveSnapshotRefUpdate("main"),
				NewSetDefaultSortOrderUpdate(1),
				NewSetDefaultSpecUpdate(1),
				NewSetSnapshotRefUpdate("main", 1, "branch", 0, 0, 0),
			},
			expectedErr: false,
		},
		{
			name: "should unmarshal a complex list of updates",
			data: []byte(`[
  {
    "action": "add-schema",
    "schema": {
      "type": "struct",
      "schema-id": 1,
      "fields": [
        {
          "id": 1,
          "name": "foo",
          "required": true,
          "type": "string"
        }
      ]
    },
    "last-column-id": 1
  },
  {
    "action": "add-spec",
    "spec": {
      "spec-id": 3,
      "fields": [
        {
          "source-id": 1,
          "field-id": 1000,
          "transform": "truncate[19]",
          "name": "str_truncate"
        },
        {
          "source-id": 2,
          "field-id": 1001,
          "transform": "bucket[25]",
          "name": "int_bucket"
        }
      ]
    }
  },
  {
    "action": "add-sort-order",
    "sort-order": {
      "order-id": 22,
      "fields": [
        {
          "source-id": 19,
          "transform": "identity",
          "direction": "asc",
          "null-order": "nulls-first"
        },
        {
          "source-id": 25,
          "transform": "bucket[4]",
          "direction": "desc",
          "null-order": "nulls-last"
        },
        {
          "source-id": 22,
          "transform": "void",
          "direction": "asc",
          "null-order": "nulls-first"
        }
      ]
    }
  },
  {
    "action": "set-current-schema",
    "schema-id": 1
  }
]`),
			expected: Updates{
				NewAddSchemaUpdate(iceberg.NewSchema(1,
					iceberg.NestedField{ID: 1, Name: "foo", Type: iceberg.StringType{}, Required: true},
				)),
				NewAddPartitionSpecUpdate(
					&spec, false),
				NewAddSortOrderUpdate(&sortOrder),
				NewSetCurrentSchemaUpdate(1),
			},
			expectedErr: false,
		},
		{
			name:        "should handle an empty list",
			data:        []byte(`[]`),
			expected:    nil,
			expectedErr: false,
		},
		{
			name:        "should error on unknown action",
			data:        []byte(`[{"action": "unknown-action"}]`),
			expected:    nil,
			expectedErr: true,
			errContains: "unknown update action: unknown-action",
		},
		{
			name:        "should error on invalid json value",
			data:        []byte(`[{"action": "assign-uuid", "uuid": "not-a-uuid"}]`),
			expected:    nil,
			expectedErr: true,
		},
		{
			name:        "should error on invalid json array syntax",
			data:        []byte(`[{"action": "set-location", "location": "loc1"},]`),
			expected:    nil,
			expectedErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var actual Updates
			err := json.Unmarshal(tc.data, &actual)

			if tc.expectedErr {
				assert.Error(t, err)
				if tc.errContains != "" {
					assert.Contains(t, err.Error(), tc.errContains)
				}
			} else {
				assert.NoError(t, err)
				require.Len(t, actual, len(tc.expected))
				for idx, expected := range tc.expected {
					switch expected.Action() {
					case UpdateAddSchema:
						expectedAddSchema := expected.(*addSchemaUpdate)
						actualAddSchema := actual[idx].(*addSchemaUpdate)
						assert.True(t, expectedAddSchema.Schema.Equals(actualAddSchema.Schema))
					case UpdateAddSpec:
						expectedAddPartitionSpec := expected.(*addPartitionSpecUpdate)
						actualAddPartitionSpec := actual[idx].(*addPartitionSpecUpdate)
						assert.True(t, expectedAddPartitionSpec.Spec.Equals(actualAddPartitionSpec.Spec.PartitionSpec))
						assert.Equal(t, expectedAddPartitionSpec.initial, actualAddPartitionSpec.initial)
					case UpdateAddSortOrder:
						expectedAddSortOrder := expected.(*addSortOrderUpdate)
						actualAddSortOrder := actual[idx].(*addSortOrderUpdate)
						assert.True(t, expectedAddSortOrder.SortOrder.Equals(actualAddSortOrder.SortOrder.SortOrder))
					default:
						assert.Equal(t, expected, actual[idx])
					}
				}
			}
		})
	}
}

func TestUnmarshalAddSpecWithoutIDUsesInitialSpecID(t *testing.T) {
	var updates Updates
	require.NoError(t, json.Unmarshal([]byte(`[{"action":"add-spec","spec":{"fields":[]}}]`), &updates))
	require.Len(t, updates, 1)
	update := updates[0].(*addPartitionSpecUpdate)
	require.NotNil(t, update.Spec)
	assert.Equal(t, iceberg.InitialPartitionSpecID, update.Spec.ID())
}

func TestUnmarshalUpdatesAcceptsLegacyPropertyFields(t *testing.T) {
	data := []byte(`[
		{"action":"set-properties","updated":{"key":"legacy"}},
		{"action":"remove-properties","removed":["key"]},
		{"action":"set-properties","updated":{}},
		{"action":"remove-properties","removed":[]},
		{"action":"set-properties","updated":{"key":"legacy"},"updates":{"key":"modern"}},
		{"action":"remove-properties","removed":["legacy"],"removals":["modern"]}
	]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	assert.Equal(t, Updates{
		NewSetPropertiesUpdate(iceberg.Properties{"key": "legacy"}),
		NewRemovePropertiesUpdate([]string{"key"}),
		NewSetPropertiesUpdate(iceberg.Properties{}),
		NewRemovePropertiesUpdate([]string{}),
		NewSetPropertiesUpdate(iceberg.Properties{"key": "modern"}),
		NewRemovePropertiesUpdate([]string{"modern"}),
	}, updates)

	encoded, err := json.Marshal(updates)
	require.NoError(t, err)
	assert.JSONEq(t, `[
		{"action":"set-properties","updates":{"key":"legacy"}},
		{"action":"remove-properties","removals":["key"]},
		{"action":"set-properties","updates":{}},
		{"action":"remove-properties","removals":[]},
		{"action":"set-properties","updates":{"key":"modern"}},
		{"action":"remove-properties","removals":["modern"]}
	]`, string(encoded))
}

func TestUnmarshalUpdatesRejectsNullLegacyPropertyFields(t *testing.T) {
	tests := []struct {
		name  string
		data  string
		field string
	}{
		{
			name:  "set-properties legacy field",
			data:  `{"action":"set-properties","updated":null}`,
			field: "updates",
		},
		{
			name:  "remove-properties legacy field",
			data:  `{"action":"remove-properties","removed":null}`,
			field: "removals",
		},
		{
			name:  "set-properties canonical field takes precedence",
			data:  `{"action":"set-properties","updated":{"key":"legacy"},"updates":null}`,
			field: "updates",
		},
		{
			name:  "remove-properties canonical field takes precedence",
			data:  `{"action":"remove-properties","removed":["legacy"],"removals":null}`,
			field: "removals",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var updates Updates
			err := json.Unmarshal([]byte("["+tt.data+"]"), &updates)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.field)
		})
	}
}

func TestUnmarshalUpdatesReplacesExistingSlice(t *testing.T) {
	var updates Updates
	require.NoError(t, json.Unmarshal([]byte(`[
		{"action": "set-location", "location": "s3://bucket/old-location"}
	]`), &updates))

	require.NoError(t, json.Unmarshal([]byte(`[
		{"action": "set-properties", "updates": {"key": "value"}}
	]`), &updates))
	require.Len(t, updates, 1)
	assert.Equal(t, UpdateSetProperties, updates[0].Action())

	previous := append(Updates(nil), updates...)
	err := json.Unmarshal([]byte(`[
		{"action": "set-location", "location": "s3://bucket/new-location"},
		{"action": "unknown-action"}
	]`), &updates)
	require.Error(t, err)
	assert.Equal(t, previous, updates)

	require.NoError(t, json.Unmarshal([]byte(`[]`), &updates))
	assert.Empty(t, updates)
}

func TestUnmarshalUpdatesRejectsMissingRequiredFields(t *testing.T) {
	tests := []struct {
		action string
		field  string
	}{
		{UpdateAssignUUID, "uuid"},
		{UpdateUpgradeFormatVersion, "format-version"},
		{UpdateAddSchema, "schema"},
		{UpdateSetCurrentSchema, "schema-id"},
		{UpdateAddSpec, "spec"},
		{UpdateSetDefaultSpec, "spec-id"},
		{UpdateAddSortOrder, "sort-order"},
		{UpdateSetDefaultSortOrder, "sort-order-id"},
		{UpdateAddSnapshot, "snapshot"},
		{UpdateSetSnapshotRef, "ref-name"},
		{UpdateSetSnapshotRef, "type"},
		{UpdateSetSnapshotRef, "snapshot-id"},
		{UpdateRemoveSnapshots, "snapshot-ids"},
		{UpdateRemoveSnapshotRef, "ref-name"},
		{UpdateSetLocation, "location"},
		{UpdateSetProperties, "updates"},
		{UpdateRemoveProperties, "removals"},
		{UpdateRemoveSpec, "spec-ids"},
		{UpdateRemoveSchemas, "schema-ids"},
		{UpdateSetStatistics, "statistics"},
		{UpdateRemoveStatistics, "snapshot-id"},
		{UpdateSetPartitionStatistics, "partition-statistics"},
		{UpdateRemovePartitionStatistics, "snapshot-id"},
		{UpdateAddEncryptionKey, "encryption-key"},
		{UpdateRemoveEncryptionKey, "key-id"},
	}

	for _, tt := range tests {
		t.Run(tt.action, func(t *testing.T) {
			var updates Updates
			data := fmt.Appendf(nil, `[{"action":%q}]`, tt.action)
			if tt.action == UpdateSetSnapshotRef {
				data = snapshotRefPayload(tt.field, false)
			}
			err := json.Unmarshal(data, &updates)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.field)
		})
	}
}

func snapshotRefPayload(omittedField string, nullField bool) []byte {
	fields := map[string]any{
		"action":      UpdateSetSnapshotRef,
		"ref-name":    "main",
		"type":        "branch",
		"snapshot-id": int64(1),
	}
	if nullField {
		fields[omittedField] = nil
	} else {
		delete(fields, omittedField)
	}

	data, err := json.Marshal([]map[string]any{fields})
	if err != nil {
		panic(err)
	}

	return data
}

func TestUnmarshalUpdatesRejectsNullRequiredPayload(t *testing.T) {
	tests := []struct {
		action string
		field  string
	}{
		{UpdateAssignUUID, "uuid"},
		{UpdateUpgradeFormatVersion, "format-version"},
		{UpdateAddSchema, "schema"},
		{UpdateSetCurrentSchema, "schema-id"},
		{UpdateAddSpec, "spec"},
		{UpdateSetDefaultSpec, "spec-id"},
		{UpdateAddSortOrder, "sort-order"},
		{UpdateSetDefaultSortOrder, "sort-order-id"},
		{UpdateAddSnapshot, "snapshot"},
		{UpdateSetSnapshotRef, "ref-name"},
		{UpdateSetSnapshotRef, "type"},
		{UpdateSetSnapshotRef, "snapshot-id"},
		{UpdateRemoveSnapshots, "snapshot-ids"},
		{UpdateRemoveSnapshotRef, "ref-name"},
		{UpdateSetLocation, "location"},
		{UpdateSetProperties, "updates"},
		{UpdateRemoveProperties, "removals"},
		{UpdateRemoveSpec, "spec-ids"},
		{UpdateRemoveSchemas, "schema-ids"},
		{UpdateSetStatistics, "statistics"},
		{UpdateRemoveStatistics, "snapshot-id"},
		{UpdateSetPartitionStatistics, "partition-statistics"},
		{UpdateRemovePartitionStatistics, "snapshot-id"},
		{UpdateAddEncryptionKey, "encryption-key"},
		{UpdateRemoveEncryptionKey, "key-id"},
	}

	for _, tt := range tests {
		t.Run(tt.action+"/"+tt.field, func(t *testing.T) {
			var updates Updates
			data := fmt.Appendf(nil, `[{"action":%q,%q:null}]`, tt.action, tt.field)
			if tt.action == UpdateSetSnapshotRef {
				data = snapshotRefPayload(tt.field, true)
			}
			err := json.Unmarshal(data, &updates)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.field)
		})
	}
}

func TestUnmarshalUpdatesRejectsMissingOrNullAction(t *testing.T) {
	for _, data := range []string{`{}`, `{"action":null}`} {
		t.Run(data, func(t *testing.T) {
			var updates Updates
			err := json.Unmarshal([]byte("["+data+"]"), &updates)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, "action")
		})
	}
}

func TestUnmarshalUpdatesUsesJSONActionFieldSemantics(t *testing.T) {
	tests := []struct {
		name           string
		data           string
		expectedAction string
		assert         func(*testing.T, Update)
	}{
		{
			name:           "accepts mixed-case action key",
			data:           `[{"Action":"set-location","location":"s3://bucket/table"}]`,
			expectedAction: UpdateSetLocation,
			assert: func(t *testing.T, update Update) {
				t.Helper()
				location, ok := update.(*setLocationUpdate)
				require.True(t, ok)
				assert.Equal(t, "s3://bucket/table", location.Location)
			},
		},
		{
			name:           "uses the last duplicate case-variant action key",
			data:           `[{"action":"set-location","ACTION":"assign-uuid","location":"s3://bucket/table","uuid":"550e8400-e29b-41d4-a716-446655440000"}]`,
			expectedAction: UpdateAssignUUID,
			assert: func(t *testing.T, update Update) {
				t.Helper()
				assignUUID, ok := update.(*assignUUIDUpdate)
				require.True(t, ok)
				assert.Equal(t, uuid.MustParse("550e8400-e29b-41d4-a716-446655440000"), assignUUID.UUID)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var updates Updates
			require.NoError(t, json.Unmarshal([]byte(tt.data), &updates))
			require.Len(t, updates, 1)
			assert.Equal(t, tt.expectedAction, updates[0].Action())
			tt.assert(t, updates[0])
		})
	}

	t.Run("rejects unknown action from duplicate case-variant key", func(t *testing.T) {
		var updates Updates
		err := json.Unmarshal([]byte(`[{"action":"set-location","ACTION":"unknown","location":"s3://bucket/table"}]`), &updates)
		require.ErrorContains(t, err, "unknown update action: unknown")
	})
}

func TestUnmarshalUpdatesPreservesDuplicateActionTypeError(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{
			name: "valid final action",
			data: `[{"action":123,"action":"set-properties","updated":{"k":"v"}}]`,
		},
		{
			name: "valid final action with missing required field",
			data: `[{"action":123,"action":"set-location"}]`,
		},
		{
			name: "unknown final action",
			data: `[{"action":123,"action":"unknown"}]`,
		},
		{
			name: "null final action",
			data: `[{"action":123,"action":null}]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var updates Updates
			var typeErr *json.UnmarshalTypeError
			err := json.Unmarshal([]byte(tt.data), &updates)

			require.ErrorAs(t, err, &typeErr)
		})
	}
}

func TestUnmarshalUpdatesAcceptsOptionalAndEmptyValues(t *testing.T) {
	data := []byte(`[
		{"action":"add-schema","schema":{"type":"struct","fields":[]}},
		{"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":1},
		{"action":"set-properties","updates":{}},
		{"action":"remove-properties","removals":[]},
		{"action":"remove-schemas","schema-ids":[]},
		{"action":"remove-partition-specs","spec-ids":[]},
		{"action":"remove-snapshots","snapshot-ids":[]}
	]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 7)
	assert.Equal(t, UpdateAddSchema, updates[0].Action())
	assert.Equal(t, UpdateSetSnapshotRef, updates[1].Action())
}

func TestUnmarshalUpdatesPreservesReceiverAfterRequiredFieldFailure(t *testing.T) {
	var updates Updates
	require.NoError(t, json.Unmarshal([]byte(`[
		{"action":"set-location","location":"s3://bucket/old-location"}
	]`), &updates))
	previous := append(Updates(nil), updates...)

	err := json.Unmarshal([]byte(`[
		{"action":"set-location"}
	]`), &updates)
	require.Error(t, err)
	assert.Equal(t, previous, updates)
}

// baseMetaJSON is a minimal valid V2 metadata document used by the Apply tests below.
const baseMetaJSON = `{
  "format-version": 2,
  "table-uuid": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
  "location": "s3://bucket/table",
  "last-sequence-number": 1,
  "last-updated-ms": 1000,
  "last-column-id": 1,
  "current-schema-id": 0,
  "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
  "default-spec-id": 0,
  "partition-specs": [{"spec-id":0,"fields":[]}],
  "last-partition-id": 0,
  "default-sort-order-id": 0,
  "sort-orders": [{"order-id":0,"fields":[]}],
  "snapshot-log": [],
  "metadata-log": []
}`

func buildFromBase(t *testing.T) *MetadataBuilder {
	t.Helper()
	meta, err := ParseMetadataString(baseMetaJSON)
	require.NoError(t, err)
	b, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	return b
}

func TestAssignUUIDUpdate_ApplyRejectsNilUUID(t *testing.T) {
	b := buildFromBase(t)
	originalUUID := b.uuid

	err := NewAssignUUIDUpdate(uuid.UUID{}).Apply(b)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.False(t, b.HasChanges())

	meta, err := b.Build()
	require.NoError(t, err)
	require.Equal(t, originalUUID, meta.TableUUID())
}

func TestSetStatisticsUpdate_Unmarshal(t *testing.T) {
	data := []byte(`[{
		"action": "set-statistics",
		"statistics": {
			"snapshot-id": 42,
			"statistics-path": "s3://bucket/stats.puffin",
			"file-size-in-bytes": 100,
			"file-footer-size-in-bytes": 10,
			"blob-metadata": [{"type":"apache-datasketches-theta-v1","snapshot-id":42,"sequence-number":1,"fields":[1]}]
		}
	}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	u, ok := updates[0].(*setStatisticsUpdate)
	require.True(t, ok)
	assert.Zero(t, u.SnapshotID)
	assert.Equal(t, "s3://bucket/stats.puffin", u.Statistics.StatisticsPath)
}

func TestSetStatisticsUpdate_Apply(t *testing.T) {
	b := buildFromBase(t)
	stats := StatisticsFile{
		SnapshotID:            1,
		StatisticsPath:        "s3://bucket/stats.puffin",
		FileSizeInBytes:       200,
		FileFooterSizeInBytes: 20,
		BlobMetadata:          []BlobMetadata{},
	}

	upd := NewSetStatisticsUpdate(stats)
	require.NoError(t, upd.Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	var found *StatisticsFile
	for s := range meta.Statistics() {
		sc := s
		found = &sc
	}
	require.NotNil(t, found)
	assert.Equal(t, stats.StatisticsPath, found.StatisticsPath)
}

func TestSetStatisticsUpdate_Apply_Replaces(t *testing.T) {
	// Applying set-statistics twice for the same snapshot ID should replace, not append.
	b := buildFromBase(t)
	first := StatisticsFile{SnapshotID: 5, StatisticsPath: "s3://first.puffin", FileSizeInBytes: 10, BlobMetadata: []BlobMetadata{}}
	second := StatisticsFile{SnapshotID: 5, StatisticsPath: "s3://second.puffin", FileSizeInBytes: 20, BlobMetadata: []BlobMetadata{}}

	require.NoError(t, NewSetStatisticsUpdate(first).Apply(b))
	require.NoError(t, NewSetStatisticsUpdate(second).Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	count := 0
	var got StatisticsFile
	for s := range meta.Statistics() {
		count++
		got = s
	}
	assert.Equal(t, 1, count)
	assert.Equal(t, "s3://second.puffin", got.StatisticsPath)
}

func TestRemoveStatisticsUpdate_Unmarshal(t *testing.T) {
	data := []byte(`[{"action":"remove-statistics","snapshot-id":7}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	u, ok := updates[0].(*removeStatisticsUpdate)
	require.True(t, ok)
	assert.Equal(t, int64(7), u.SnapshotID)
}

func TestRemoveStatisticsUpdate_Apply(t *testing.T) {
	b := buildFromBase(t)
	stats := StatisticsFile{SnapshotID: 3, StatisticsPath: "s3://bucket/stats.puffin", BlobMetadata: []BlobMetadata{}}
	require.NoError(t, NewSetStatisticsUpdate(stats).Apply(b))

	require.NoError(t, NewRemoveStatisticsUpdate(3).Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	count := 0
	for range meta.Statistics() {
		count++
	}
	assert.Equal(t, 0, count)
}

func TestRemoveStatisticsUpdate_Apply_NoOp(t *testing.T) {
	// Removing a statistics file that does not exist should not error.
	b := buildFromBase(t)
	require.NoError(t, NewRemoveStatisticsUpdate(999).Apply(b))
}

func TestSetPartitionStatisticsUpdate_Unmarshal(t *testing.T) {
	data := []byte(`[{
		"action": "set-partition-statistics",
		"partition-statistics": {
			"snapshot-id": 42,
			"statistics-path": "s3://bucket/partition-stats.parquet",
			"file-size-in-bytes": 100
		}
	}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	u, ok := updates[0].(*setPartitionStatisticsUpdate)
	require.True(t, ok)
	assert.Equal(t, int64(42), u.PartitionStatistics.SnapshotID)
	assert.Equal(t, "s3://bucket/partition-stats.parquet", u.PartitionStatistics.StatisticsPath)
}

func TestSetPartitionStatisticsUpdate_Apply(t *testing.T) {
	b := buildFromBase(t)
	stats := PartitionStatisticsFile{
		SnapshotID:      1,
		StatisticsPath:  "s3://bucket/partition-stats.parquet",
		FileSizeInBytes: 200,
	}

	upd := NewSetPartitionStatisticsUpdate(stats)
	require.NoError(t, upd.Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	var found *PartitionStatisticsFile
	for s := range meta.PartitionStatistics() {
		sc := s
		found = &sc
	}
	require.NotNil(t, found)
	assert.Equal(t, stats.StatisticsPath, found.StatisticsPath)
}

func TestSetPartitionStatisticsUpdate_Apply_Replaces(t *testing.T) {
	b := buildFromBase(t)
	first := PartitionStatisticsFile{SnapshotID: 5, StatisticsPath: "s3://first.parquet", FileSizeInBytes: 10}
	second := PartitionStatisticsFile{SnapshotID: 5, StatisticsPath: "s3://second.parquet", FileSizeInBytes: 20}

	require.NoError(t, NewSetPartitionStatisticsUpdate(first).Apply(b))
	require.NoError(t, NewSetPartitionStatisticsUpdate(second).Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	count := 0
	var got PartitionStatisticsFile
	for s := range meta.PartitionStatistics() {
		count++
		got = s
	}
	assert.Equal(t, 1, count)
	assert.Equal(t, "s3://second.parquet", got.StatisticsPath)
}

func TestRemovePartitionStatisticsUpdate_Unmarshal(t *testing.T) {
	data := []byte(`[{"action":"remove-partition-statistics","snapshot-id":7}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	u, ok := updates[0].(*removePartitionStatisticsUpdate)
	require.True(t, ok)
	assert.Equal(t, int64(7), u.SnapshotID)
}

func TestRemovePartitionStatisticsUpdate_Apply(t *testing.T) {
	b := buildFromBase(t)
	stats := PartitionStatisticsFile{SnapshotID: 3, StatisticsPath: "s3://bucket/partition-stats.parquet", FileSizeInBytes: 50}
	require.NoError(t, NewSetPartitionStatisticsUpdate(stats).Apply(b))

	require.NoError(t, NewRemovePartitionStatisticsUpdate(3).Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	count := 0
	for range meta.PartitionStatistics() {
		count++
	}
	assert.Equal(t, 0, count)
}

func TestRemovePartitionStatisticsUpdate_Apply_NoOp(t *testing.T) {
	// Removing a partition statistics file that does not exist should not error.
	b := buildFromBase(t)
	require.NoError(t, NewRemovePartitionStatisticsUpdate(999).Apply(b))
}

func TestAddEncryptionKeyUpdate_Unmarshal(t *testing.T) {
	data := []byte(`[{
		"action": "add-encryption-key",
		"encryption-key": {"key-id": "key-1", "encrypted-key-metadata": "c2VjcmV0"}
	}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	u, ok := updates[0].(*addEncryptionKeyUpdate)
	require.True(t, ok)
	assert.Equal(t, "key-1", u.EncryptionKey.KeyID)
	assert.Equal(t, "c2VjcmV0", u.EncryptionKey.EncryptedKeyMetadata)
}

// baseMetaV3JSON is a minimal valid V3 metadata document used by encryption key tests.
const baseMetaV3JSON = `{
  "format-version": 3,
  "table-uuid": "cccccccc-cccc-cccc-cccc-cccccccccccc",
  "location": "s3://bucket/table",
  "last-sequence-number": 1,
  "last-updated-ms": 1000,
  "last-column-id": 1,
  "current-schema-id": 0,
  "schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":true,"type":"long"}]}],
  "default-spec-id": 0,
  "partition-specs": [{"spec-id":0,"fields":[]}],
  "last-partition-id": 0,
  "default-sort-order-id": 0,
  "sort-orders": [{"order-id":0,"fields":[]}],
  "snapshot-log": [],
  "metadata-log": [],
  "next-row-id": 0
}`

func buildFromBaseV3(t *testing.T) *MetadataBuilder {
	t.Helper()
	meta, err := ParseMetadataString(baseMetaV3JSON)
	require.NoError(t, err)
	b, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	return b
}

func TestAddEncryptionKeyUpdate_Apply(t *testing.T) {
	b := buildFromBaseV3(t)
	key := EncryptionKey{KeyID: "my-key", EncryptedKeyMetadata: "dGVzdA=="}

	require.NoError(t, NewAddEncryptionKeyUpdate(key).Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	found := false
	for k := range meta.EncryptionKeys() {
		if k.KeyID == "my-key" {
			found = true
			assert.True(t, key.Equals(k))
		}
	}
	assert.True(t, found)
}

func TestAddEncryptionKeyUpdate_Apply_RejectsV2(t *testing.T) {
	b := buildFromBase(t) // V2 base
	key := EncryptionKey{KeyID: "my-key", EncryptedKeyMetadata: "dGVzdA=="}

	err := NewAddEncryptionKeyUpdate(key).Apply(b)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "format version 3")
}

func TestAddEncryptionKeyUpdate_Apply_RejectsMissingKeyID(t *testing.T) {
	b := buildFromBaseV3(t)
	key := EncryptionKey{KeyID: "", EncryptedKeyMetadata: "dGVzdA=="}

	err := NewAddEncryptionKeyUpdate(key).Apply(b)
	require.Error(t, err)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Contains(t, err.Error(), "key-id")
}

func TestAddEncryptionKeyUpdate_Apply_RejectsMissingEncryptedKeyMetadata(t *testing.T) {
	b := buildFromBaseV3(t)
	key := EncryptionKey{KeyID: "my-key", EncryptedKeyMetadata: ""}

	err := NewAddEncryptionKeyUpdate(key).Apply(b)
	require.Error(t, err)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Contains(t, err.Error(), "metadata")
}

func TestAddEncryptionKeyUpdate_Apply_RejectsWhitespaceOnlyEncryptedKeyMetadata(t *testing.T) {
	b := buildFromBaseV3(t)
	key := EncryptionKey{KeyID: "my-key", EncryptedKeyMetadata: "\n"}

	err := NewAddEncryptionKeyUpdate(key).Apply(b)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Contains(t, err.Error(), "metadata must be non-empty")
}

func TestMetadataBuilderAddEncryptionKeyRejectsMissingKeyID(t *testing.T) {
	b := buildFromBaseV3(t)
	err := b.AddEncryptionKey(EncryptionKey{EncryptedKeyMetadata: "dGVzdA=="})
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Contains(t, err.Error(), "key-id")
}

func TestAddEncryptionKeyUpdate_Apply_RejectsInvalidEncryptedKeyMetadata(t *testing.T) {
	b := buildFromBaseV3(t)
	key := EncryptionKey{KeyID: "my-key", EncryptedKeyMetadata: "not-base64"}

	err := NewAddEncryptionKeyUpdate(key).Apply(b)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Contains(t, err.Error(), "base64")
}

func TestAddEncryptionKeyUpdate_Apply_RejectsPaddedKeyID(t *testing.T) {
	b := buildFromBaseV3(t)
	key := EncryptionKey{KeyID: " my-key ", EncryptedKeyMetadata: "dGVzdA=="}

	err := NewAddEncryptionKeyUpdate(key).Apply(b)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Contains(t, err.Error(), "key-id")
}

func TestAddEncryptionKeyUpdate_UnmarshalMissingFields_ApplyRejects(t *testing.T) {
	data := []byte(`[{"action":"add-encryption-key","encryption-key":{"key-id":"my-key"}}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	err := updates[0].Apply(buildFromBaseV3(t))
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	assert.Contains(t, err.Error(), "metadata")
}

func TestRemoveEncryptionKeyUpdate_Unmarshal(t *testing.T) {
	data := []byte(`[{"action":"remove-encryption-key","key-id":"key-42"}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	u, ok := updates[0].(*removeEncryptionKeyUpdate)
	require.True(t, ok)
	assert.Equal(t, "key-42", u.KeyID)
}

func TestRemoveEncryptionKeyUpdate_Apply(t *testing.T) {
	b := buildFromBaseV3(t)
	key := EncryptionKey{KeyID: "key-to-remove", EncryptedKeyMetadata: "dGVzdA=="}
	require.NoError(t, NewAddEncryptionKeyUpdate(key).Apply(b))

	require.NoError(t, NewRemoveEncryptionKeyUpdate("key-to-remove").Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	for k := range meta.EncryptionKeys() {
		assert.NotEqual(t, "key-to-remove", k.KeyID)
	}
}

func TestRemoveEncryptionKeyUpdate_Apply_NoOp(t *testing.T) {
	// Removing a key that doesn't exist should not error.
	b := buildFromBase(t)
	require.NoError(t, NewRemoveEncryptionKeyUpdate("nonexistent").Apply(b))
}

func TestAddPartitionSpecUpdate_UnmarshalVoidTombstone(t *testing.T) {
	// A dropped partition field whose source column is gone is a void
	// transform over source ID 0; BindToSchema carries it across, so the
	// decoder must let it through.
	data := []byte(`[{"action":"add-spec","spec":{"spec-id":1,"fields":[{"source-id":0,"field-id":1000,"transform":"void","name":"x_bucket"}]}}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	b := buildFromBaseV3(t)
	require.NoError(t, updates[0].Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	spec := meta.PartitionSpecByID(1)
	require.NotNil(t, spec)
	require.Equal(t, 1, spec.NumFields())
	assert.Equal(t, "x_bucket", spec.Field(0).Name)
	assert.IsType(t, iceberg.VoidTransform{}, spec.Field(0).Transform)
}

func TestAddPartitionSpecUpdateUnmarshalRejectsMultipleSourcesForBuiltInTransform(t *testing.T) {
	data := []byte(`[{"action":"add-spec","spec":{"spec-id":1,"fields":[{"source-ids":[1,2],"field-id":1000,"transform":"bucket[16]","name":"id_bucket"}]}}]`)

	var updates Updates
	err := json.Unmarshal(data, &updates)
	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
	assert.ErrorContains(t, err, "requires exactly one source ID, got 2")

	spec := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
		SourceIDs: []int{1, 2},
		FieldID:   1000,
		Name:      "id_bucket",
		Transform: iceberg.BucketTransform{NumBuckets: 16},
	})
	_, err = json.Marshal(NewAddPartitionSpecUpdate(&spec, false))
	require.ErrorIs(t, err, iceberg.ErrInvalidPartitionSpec)
}

func TestAddPartitionSpecUpdate_UnmarshalUnresolvableSourceID(t *testing.T) {
	// A non-void source ID that the current schema cannot resolve is still
	// rejected, but by binding rather than by decoding.
	data := []byte(`[{"action":"add-spec","spec":{"spec-id":1,"fields":[{"source-id":0,"field-id":1000,"transform":"identity","name":"x"}]}}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	err := updates[0].Apply(buildFromBaseV3(t))
	// Pinned to BindToSchema's wording on purpose: the assertion below only
	// shows the decoder let the field through, not who rejected it.
	require.ErrorContains(t, err, "cannot find source column with id: 0 in schema")
	assert.NotContains(t, err.Error(), "must be positive")
}

func TestAddSortOrderUpdate_UnmarshalDefersBindingToApply(t *testing.T) {
	// Decoding accepts the order either way; Apply reports both the positivity
	// check and the schema lookup, which needs a schema only Apply knows. Source
	// ID 0 fails the first and never reaches the second, so 999 covers the
	// lookup: positive, and absent from baseMetaV3JSON.
	for _, tt := range []struct {
		name     string
		sourceID int
		message  string
	}{
		{name: "not positive", sourceID: 0, message: "source ID must be positive: 0"},
		{name: "unresolvable", sourceID: 999, message: "sort field with source id 999 not found in schema"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := fmt.Appendf(nil,
				`[{"action":"add-sort-order","sort-order":{"order-id":1,"fields":[{"source-id":%d,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}}]`,
				tt.sourceID,
			)

			var updates Updates
			require.NoError(t, json.Unmarshal(data, &updates))
			require.Len(t, updates, 1)

			err := updates[0].Apply(buildFromBaseV3(t))
			require.ErrorContains(t, err, "not compatible with current schema")
			assert.ErrorContains(t, err, tt.message)
		})
	}
}

func TestAddSortOrderUpdate_UnmarshalRoundTrip(t *testing.T) {
	// The decode no longer validates source IDs, so cover the resolvable case
	// end to end: field 1 is x in baseMetaV3JSON.
	data := []byte(`[{"action":"add-sort-order","sort-order":{"order-id":1,"fields":[{"source-id":1,"transform":"identity","direction":"desc","null-order":"nulls-last"}]}}]`)

	var updates Updates
	require.NoError(t, json.Unmarshal(data, &updates))
	require.Len(t, updates, 1)

	b := buildFromBaseV3(t)
	require.NoError(t, updates[0].Apply(b))

	meta, err := b.Build()
	require.NoError(t, err)

	var order SortOrder
	var found bool
	for _, o := range meta.SortOrders() {
		if o.OrderID() == 1 {
			order, found = o, true

			break
		}
	}
	require.True(t, found)
	require.Equal(t, 1, order.Len())

	field := order.Field(0)
	assert.Equal(t, []int{1}, field.SourceIDs)
	assert.Equal(t, SortDESC, field.Direction)
	assert.Equal(t, NullsLast, field.NullOrder)
	assert.IsType(t, iceberg.IdentityTransform{}, field.Transform)
}

func TestAddSpecAndSortOrderUpdates_ApplyRejectNilPayload(t *testing.T) {
	t.Run("add-spec", func(t *testing.T) {
		err := NewAddPartitionSpecUpdate(nil, true).Apply(buildFromBaseV3(t))
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})

	t.Run("add-sort-order", func(t *testing.T) {
		err := NewAddSortOrderUpdate(nil).Apply(buildFromBaseV3(t))
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	})
}
