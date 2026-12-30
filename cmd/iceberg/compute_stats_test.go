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

package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/pterm/pterm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var computeStatsIdent = table.Identifier{"db", "events"}

// computeStatsOutput records the result and error a command reports.
type computeStatsOutput struct {
	errCapture
	results []ComputeStatsResult
}

func (o *computeStatsOutput) ComputeStatsResult(result ComputeStatsResult) {
	o.results = append(o.results, result)
}

// newComputeStatsCatalog returns an in-memory catalog holding an empty
// LocalFS-backed table with columns id (long) and category (string).
func newComputeStatsCatalog(t *testing.T) *danglingDeletesCatalog {
	t.Helper()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "category", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		filepath.ToSlash(t.TempDir()), iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	return &danglingDeletesCatalog{meta: meta}
}

// appendComputeStatsRows appends rows ids lo..hi, with category cycling
// through three values, and returns the new snapshot's ID.
func appendComputeStatsRows(t *testing.T, cat *danglingDeletesCatalog, lo, hi int) int64 {
	t.Helper()
	ctx := t.Context()
	tbl, err := cat.LoadTable(ctx, computeStatsIdent)
	require.NoError(t, err)

	categories := []string{"north", "south", "east"}
	rows := make([]string, 0, hi-lo+1)
	for i := lo; i <= hi; i++ {
		rows = append(rows, fmt.Sprintf(`{"id": %d, "category": %q}`, i, categories[i%len(categories)]))
	}
	arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	require.NoError(t, err)
	arrTable, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema,
		[]string{"[" + strings.Join(rows, ",") + "]"})
	require.NoError(t, err)
	defer arrTable.Release()

	tbl, err = tbl.AppendTable(ctx, arrTable, arrTable.NumRows(), nil)
	require.NoError(t, err)

	return tbl.CurrentSnapshot().SnapshotID
}

// statsSnapshotIDs returns the snapshot IDs that have a registered
// statistics file.
func statsSnapshotIDs(cat *danglingDeletesCatalog) []int64 {
	var ids []int64
	for sf := range cat.meta.Statistics() {
		ids = append(ids, sf.SnapshotID)
	}

	return ids
}

// runComputeStatsCmd runs the command and returns its exit code, so a failure
// is reported by the test instead of exiting the test binary.
func runComputeStatsCmd(t *testing.T, out *computeStatsOutput, cat catalog.Catalog, cmd *ComputeStatsCmd) int {
	t.Helper()

	return captureExit(func() { runComputeStats(t.Context(), out, cat, cmd) })
}

func ndvByColumn(result ComputeStatsResult) map[string]int64 {
	out := make(map[string]int64, len(result.Columns))
	for _, e := range result.Columns {
		out[e.Column] = e.NDV
	}

	return out
}

func TestRunComputeStatsDefaultColumns(t *testing.T) {
	cat := newComputeStatsCatalog(t)
	snapID := appendComputeStatsRows(t, cat, 1, 100)
	cat.commits = 0

	var out computeStatsOutput
	require.Zero(t, runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{TableID: "db.events"}))
	require.NoError(t, out.lastErr)
	require.Len(t, out.results, 1)
	got := out.results[0]
	assert.Equal(t, "db.events", got.Table)
	assert.Equal(t, snapID, got.SnapshotID)
	assert.Equal(t, map[string]int64{"id": 100, "category": 3}, ndvByColumn(got))
	assert.Equal(t, []int64{snapID}, statsSnapshotIDs(cat))
	assert.Equal(t, 1, cat.commits)

	// The reported path is the file registered in the committed metadata,
	// and it exists on storage.
	for sf := range cat.meta.Statistics() {
		assert.Equal(t, sf.StatisticsPath, got.StatisticsPath)
	}
	_, err := os.Stat(got.StatisticsPath)
	require.NoError(t, err)
}

func TestRunComputeStatsSelectedColumn(t *testing.T) {
	cat := newComputeStatsCatalog(t)
	appendComputeStatsRows(t, cat, 1, 100)

	var out computeStatsOutput
	require.Zero(t, runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{
		TableID: "db.events",
		Columns: []string{"category"},
	}))
	require.NoError(t, out.lastErr)
	require.Len(t, out.results, 1)
	assert.Equal(t, []ComputeStatsEntry{{FieldID: 2, Column: "category", NDV: 3}}, out.results[0].Columns)
}

func TestRunComputeStatsExplicitSnapshot(t *testing.T) {
	cat := newComputeStatsCatalog(t)
	first := appendComputeStatsRows(t, cat, 1, 50)
	appendComputeStatsRows(t, cat, 51, 100)

	var out computeStatsOutput
	require.Zero(t, runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{TableID: "db.events", SnapshotID: &first}))
	require.NoError(t, out.lastErr)
	require.Len(t, out.results, 1)
	assert.Equal(t, first, out.results[0].SnapshotID)
	assert.Equal(t, int64(50), ndvByColumn(out.results[0])["id"])
	assert.Equal(t, []int64{first}, statsSnapshotIDs(cat))
}

// Column names come from the analyzed snapshot's schema, not the current one.
func TestRunComputeStatsUsesSnapshotSchema(t *testing.T) {
	cat := newComputeStatsCatalog(t)
	snapID := appendComputeStatsRows(t, cat, 1, 100)

	tbl, err := cat.LoadTable(t.Context(), computeStatsIdent)
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.UpdateSchema(true, false).RenameColumn([]string{"id"}, "user_id").Commit())
	_, err = tx.Commit(t.Context())
	require.NoError(t, err)

	var out computeStatsOutput
	require.Zero(t, runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{TableID: "db.events"}))
	require.NoError(t, out.lastErr)
	require.Len(t, out.results, 1)
	assert.Equal(t, snapID, out.results[0].SnapshotID)
	assert.Equal(t, map[string]int64{"id": 100, "category": 3}, ndvByColumn(out.results[0]))
}

// conflictOnceCatalog lands a concurrent append before failing the first
// commit, so the retry rebases onto a newer current snapshot.
type conflictOnceCatalog struct {
	*danglingDeletesCatalog
	t        *testing.T
	conflict bool
}

func (c *conflictOnceCatalog) LoadTable(_ context.Context, ident table.Identifier) (*table.Table, error) {
	tbl, err := c.danglingDeletesCatalog.LoadTable(context.Background(), ident)
	if err != nil {
		return nil, err
	}

	return table.New(ident, tbl.Metadata(), "", tbl.FS, c), nil
}

func (c *conflictOnceCatalog) CommitTable(ctx context.Context, ident table.Identifier,
	reqs []table.Requirement, updates []table.Update,
) (table.Metadata, string, error) {
	if !c.conflict {
		c.conflict = true
		appendComputeStatsRows(c.t, c.danglingDeletesCatalog, 101, 200)

		return nil, "", table.ErrCommitFailed
	}

	return c.danglingDeletesCatalog.CommitTable(ctx, ident, reqs, updates)
}

func TestRunComputeStatsReportsAnalyzedSnapshotAfterRetry(t *testing.T) {
	base := newComputeStatsCatalog(t)
	analyzed := appendComputeStatsRows(t, base, 1, 100)
	cat := &conflictOnceCatalog{danglingDeletesCatalog: base, t: t}

	var out computeStatsOutput
	require.Zero(t, runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{TableID: "db.events"}))
	require.NoError(t, out.lastErr)
	require.True(t, cat.conflict)
	require.NotEqual(t, analyzed, base.meta.CurrentSnapshot().SnapshotID, "concurrent append did not land")
	require.Len(t, out.results, 1)
	assert.Equal(t, analyzed, out.results[0].SnapshotID)
	assert.Equal(t, map[string]int64{"id": 100, "category": 3}, ndvByColumn(out.results[0]))
	assert.Equal(t, []int64{analyzed}, statsSnapshotIDs(base))
}

func TestRunComputeStatsNoSnapshot(t *testing.T) {
	cat := newComputeStatsCatalog(t)

	var out computeStatsOutput
	require.Zero(t, runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{TableID: "db.events"}))
	require.NoError(t, out.lastErr)
	assert.Empty(t, out.results)
	assert.Equal(t, "Table has no current snapshot; nothing to compute.", out.lastText)
	assert.Zero(t, cat.commits)
}

func TestRunComputeStatsRejectsInvalidColumns(t *testing.T) {
	for _, col := range []string{"missing", ""} {
		t.Run(col, func(t *testing.T) {
			cat := newComputeStatsCatalog(t)
			appendComputeStatsRows(t, cat, 1, 10)
			cat.commits = 0

			var out computeStatsOutput
			exitCode := runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{
				TableID: "db.events",
				Columns: []string{col},
			})

			assert.Equal(t, 1, exitCode)
			require.ErrorIs(t, out.lastErr, iceberg.ErrInvalidArgument)
			assert.ErrorContains(t, out.lastErr, "compute stats failed")
			assert.Empty(t, out.results)
			assert.Empty(t, statsSnapshotIDs(cat))
			assert.Zero(t, cat.commits)
		})
	}
}

func TestRunComputeStatsRejectsUnknownSnapshot(t *testing.T) {
	cat := newComputeStatsCatalog(t)
	appendComputeStatsRows(t, cat, 1, 10)
	cat.commits = 0
	missing := int64(42)

	var out computeStatsOutput
	exitCode := runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{TableID: "db.events", SnapshotID: &missing})

	assert.Equal(t, 1, exitCode)
	require.Error(t, out.lastErr)
	assert.Empty(t, out.results)
	assert.Zero(t, cat.commits)
}

const computeStatsTestMetadata = `{
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://bucket/test/location",
    "last-sequence-number": 2,
    "last-updated-ms": 1602638573590,
    "last-column-id": 2,
    "current-schema-id": 0,
    "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "x", "required": true, "type": "long"},
            {"id": 2, "name": "y", "required": true, "type": "string"}
        ]}
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "last-partition-id": 0,
    "default-sort-order-id": 0,
    "sort-orders": [{"order-id": 0, "fields": []}],
    "properties": {},
    "current-snapshot-id": 2000,
    "snapshots": [
        {"snapshot-id": 2000, "timestamp-ms": 1625100955770, "sequence-number": 2, "summary": {"operation": "append"}, "manifest-list": "s3://a/b/2.avro", "schema-id": 0}
    ],
    "snapshot-log": [],
    "metadata-log": [],
    "refs": {"main": {"snapshot-id": 2000, "type": "branch"}},
    "statistics": [
        {
            "snapshot-id": 2000,
            "statistics-path": "s3://bucket/stats/2000.stats",
            "file-size-in-bytes": 2048,
            "file-footer-size-in-bytes": 128,
            "blob-metadata": [%s]
        }
    ]
}`

const (
	blobX = `{"type": "apache-datasketches-theta-v1", "snapshot-id": 2000, "sequence-number": 2, "fields": [1], "properties": {"ndv": "100"}}`
	blobY = `{"type": "apache-datasketches-theta-v1", "snapshot-id": 2000, "sequence-number": 2, "fields": [2], "properties": {"ndv": "3"}}`
)

func computeStatsTestTable(t *testing.T, blobs ...string) *table.Table {
	t.Helper()
	meta, err := table.ParseMetadataBytes(fmt.Appendf(nil, computeStatsTestMetadata, strings.Join(blobs, ",")))
	require.NoError(t, err)

	return table.New([]string{"db", "events"}, meta, "", nil, nil)
}

func TestBuildComputeStatsResult(t *testing.T) {
	got, err := buildComputeStatsResult(computeStatsTestTable(t, blobX, blobY), 2000)
	require.NoError(t, err)

	assert.Equal(t, ComputeStatsResult{
		Table:          "db.events",
		SnapshotID:     2000,
		StatisticsPath: "s3://bucket/stats/2000.stats",
		Columns: []ComputeStatsEntry{
			{FieldID: 1, Column: "x", NDV: 100},
			{FieldID: 2, Column: "y", NDV: 3},
		},
	}, got)
}

func TestBuildComputeStatsResultRejectsMalformedBlobs(t *testing.T) {
	tests := []struct {
		name    string
		blob    string
		snapID  int64
		wantErr string
	}{
		{
			name:    "missing ndv",
			blob:    `{"type": "apache-datasketches-theta-v1", "snapshot-id": 2000, "sequence-number": 2, "fields": [1], "properties": {}}`,
			snapID:  2000,
			wantErr: `field 1 has invalid ndv ""`,
		},
		{
			name:    "non-numeric ndv",
			blob:    `{"type": "apache-datasketches-theta-v1", "snapshot-id": 2000, "sequence-number": 2, "fields": [1], "properties": {"ndv": "many"}}`,
			snapID:  2000,
			wantErr: `field 1 has invalid ndv "many"`,
		},
		{
			name:    "multi-field blob",
			blob:    `{"type": "apache-datasketches-theta-v1", "snapshot-id": 2000, "sequence-number": 2, "fields": [1, 2], "properties": {"ndv": "3"}}`,
			snapID:  2000,
			wantErr: "covers 2 fields, want 1",
		},
		{
			name:    "field not in schema",
			blob:    `{"type": "apache-datasketches-theta-v1", "snapshot-id": 2000, "sequence-number": 2, "fields": [9], "properties": {"ndv": "3"}}`,
			snapID:  2000,
			wantErr: "field 9 not in snapshot 2000 schema",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := buildComputeStatsResult(computeStatsTestTable(t, tt.blob), tt.snapID)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestBuildComputeStatsResultNoFileForSnapshot(t *testing.T) {
	tbl := computeStatsTestTable(t, blobX)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.RemoveStatistics(2000))
	staged, err := tx.StagedTable()
	require.NoError(t, err)

	_, err = buildComputeStatsResult(staged.Table, 2000)
	assert.ErrorContains(t, err, "no statistics file registered for snapshot 2000")
}

func TestTextOutputComputeStatsResult(t *testing.T) {
	var buf bytes.Buffer
	pterm.SetDefaultOutput(&buf)
	pterm.DisableColor()
	t.Cleanup(func() { pterm.SetDefaultOutput(os.Stdout); pterm.EnableColor() })

	result, err := buildComputeStatsResult(computeStatsTestTable(t, blobX, blobY), 2000)
	require.NoError(t, err)
	textOutput{}.ComputeStatsResult(result)

	output := buf.String()
	assert.Contains(t, output, "Wrote statistics file for snapshot 2000: s3://bucket/stats/2000.stats")
	assert.Contains(t, output, "COLUMN")
	assert.Contains(t, output, "FIELD ID")
	assert.Contains(t, output, "NDV")
	assert.Contains(t, output, "x")
	assert.Contains(t, output, "100")
}

func TestJSONOutputComputeStatsResult(t *testing.T) {
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = w
	defer func() { os.Stdout = oldStdout }()

	result, err := buildComputeStatsResult(computeStatsTestTable(t, blobX, blobY), 2000)
	require.NoError(t, err)
	jsonOutput{}.ComputeStatsResult(result)

	w.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(r)

	assert.JSONEq(t, `{
		"table": "db.events",
		"snapshot_id": 2000,
		"statistics_path": "s3://bucket/stats/2000.stats",
		"columns": [
			{"field_id": 1, "column": "x", "ndv": 100},
			{"field_id": 2, "column": "y", "ndv": 3}
		]
	}`, buf.String())
}

// WriteStatistics treats 0 as the current snapshot, so a non-positive
// --snapshot-id must be rejected before anything is committed.
func TestRunComputeStatsRejectsNonPositiveSnapshotID(t *testing.T) {
	for _, id := range []int64{0, -1} {
		t.Run(strconv.FormatInt(id, 10), func(t *testing.T) {
			cat := newComputeStatsCatalog(t)
			appendComputeStatsRows(t, cat, 1, 10)
			cat.commits = 0

			var out computeStatsOutput
			exitCode := runComputeStatsCmd(t, &out, cat, &ComputeStatsCmd{TableID: "db.events", SnapshotID: &id})

			assert.Equal(t, 1, exitCode)
			require.ErrorIs(t, out.lastErr, iceberg.ErrInvalidArgument)
			assert.ErrorContains(t, out.lastErr, "--snapshot-id must be positive")
			assert.Empty(t, out.results)
			assert.Empty(t, statsSnapshotIDs(cat))
			assert.Zero(t, cat.commits)
		})
	}
}

// A narrower --column run replaces the snapshot's statistics file rather than
// merging into it, as the --column help text says.
func TestRunComputeStatsReplacesPreviousStatistics(t *testing.T) {
	cat := newComputeStatsCatalog(t)
	appendComputeStatsRows(t, cat, 1, 100)

	var full, narrow computeStatsOutput
	require.Zero(t, runComputeStatsCmd(t, &full, cat, &ComputeStatsCmd{TableID: "db.events"}))
	require.Zero(t, runComputeStatsCmd(t, &narrow, cat, &ComputeStatsCmd{
		TableID: "db.events",
		Columns: []string{"category"},
	}))

	require.Len(t, narrow.results, 1)
	assert.Equal(t, map[string]int64{"category": 3}, ndvByColumn(narrow.results[0]))
	assert.NotEqual(t, full.results[0].StatisticsPath, narrow.results[0].StatisticsPath)

	var files []table.StatisticsFile
	for sf := range cat.meta.Statistics() {
		files = append(files, sf)
	}
	require.Len(t, files, 1)
	assert.Equal(t, narrow.results[0].StatisticsPath, files[0].StatisticsPath)
	require.Len(t, files[0].BlobMetadata, 1)
	assert.Equal(t, []int32{2}, files[0].BlobMetadata[0].Fields)
}

// The ParseInt cause is kept so syntax and range failures stay distinguishable.
func TestBuildComputeStatsResultKeepsNDVParseCause(t *testing.T) {
	tests := []struct {
		ndv  string
		want error
	}{
		{ndv: "many", want: strconv.ErrSyntax},
		{ndv: "99999999999999999999", want: strconv.ErrRange},
	}
	for _, tt := range tests {
		t.Run(tt.ndv, func(t *testing.T) {
			blob := fmt.Sprintf(`{"type": "apache-datasketches-theta-v1", "snapshot-id": 2000, "sequence-number": 2, "fields": [1], "properties": {"ndv": %q}}`, tt.ndv)
			_, err := buildComputeStatsResult(computeStatsTestTable(t, blob), 2000)
			require.ErrorIs(t, err, tt.want)
		})
	}
}
