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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/codec"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"
	"github.com/apache/iceberg-go/table/dv"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type partialProgressCatalog struct {
	metadata  table.Metadata
	failOn    int
	unknownOn int
	calls     int
	loadCalls int
	loadErr   error
}

func (c *partialProgressCatalog) LoadTable(_ context.Context, ident table.Identifier) (*table.Table, error) {
	c.loadCalls++
	if c.loadErr != nil {
		return nil, c.loadErr
	}

	return table.New(
		ident,
		c.metadata, c.metadata.Location()+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		c,
	), nil
}

func (c *partialProgressCatalog) CommitTable(_ context.Context, _ table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	c.calls++
	if c.failOn > 0 && c.calls == c.failOn {
		return nil, "", fmt.Errorf("%w: injected partial progress commit failure", table.ErrCommitFailed)
	}
	for _, req := range reqs {
		if err := req.Validate(c.metadata); err != nil {
			return nil, "", fmt.Errorf("%w: %w", table.ErrCommitFailed, err)
		}
	}

	meta, err := table.UpdateTableMetadata(c.metadata, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.metadata = meta
	if c.unknownOn > 0 && c.calls == c.unknownOn {
		return meta, "", errors.New("injected unknown commit state")
	}

	return meta, "", nil
}

func newPartialProgressTestTable(t *testing.T) (*table.Table, *partialProgressCatalog) {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	cat := &partialProgressCatalog{metadata: meta}
	tbl := table.New(
		table.Identifier{"db", "partial_progress_test"},
		meta, location+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		cat,
	)

	return tbl, cat
}

func newRewriteTestTable(t *testing.T) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	return table.New(
		table.Identifier{"db", "rewrite_test"},
		meta, location+"/metadata/v1.metadata.json",
		func(ctx context.Context) (iceio.IO, error) {
			return iceio.LocalFS{}, nil
		},
		&rowDeltaCatalog{metadata: meta},
	)
}

// toTaskGroups converts compaction.Plan groups to table.CompactionTaskGroup.
// This bridge is needed because table/ cannot import table/compaction/
// (circular dependency).
func toTaskGroups(groups []compaction.Group) []table.CompactionTaskGroup {
	out := make([]table.CompactionTaskGroup, len(groups))
	for i, g := range groups {
		out[i] = table.CompactionTaskGroup{
			PartitionKey:   g.PartitionKey,
			Tasks:          g.Tasks,
			TotalSizeBytes: g.TotalSizeBytes,
		}
	}

	return out
}

// runRewriteWithCleanup is the test-side orchestration: compute dead
// eq-deletes against the current snapshot, then invoke the executor.
// Mirrors what cmd/iceberg/compact.go does.
func runRewriteWithCleanup(t *testing.T, tbl *table.Table, groups []table.CompactionTaskGroup, partialProgress bool) (*table.RewriteResult, *table.Table) {
	t.Helper()

	tx := tbl.NewTransaction()

	rewriteOpts := table.RewriteDataFilesOptions{PartialProgress: partialProgress}
	if !partialProgress {
		snap := tbl.CurrentSnapshot()
		if snap != nil {
			rewrittenSet := make(map[string]struct{})
			for _, g := range groups {
				for _, task := range g.Tasks {
					rewrittenSet[task.File.FilePath()] = struct{}{}
				}
			}
			deadEqDeletes, err := compaction.CollectDeadEqualityDeletesWithSpecs(
				t.Context(), iceio.LocalFS{}, tbl.Metadata(), snap, rewrittenSet)
			require.NoError(t, err)
			rewriteOpts.ExtraDeleteFilesToRemove = deadEqDeletes
		}
	}

	result, err := tx.RewriteDataFiles(t.Context(), groups, rewriteOpts)
	require.NoError(t, err)
	if partialProgress {
		require.NotNil(t, result.Table)
		_, err := tx.Commit(t.Context())
		require.Error(t, err, "partial progress is terminal and must not make the parent Commit idempotent")

		return result, result.Table
	}

	out, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return result, out
}

var defaultTestCompactionCfg = compaction.Config{
	TargetFileSizeBytes: 10 * 1024 * 1024,
	MinFileSizeBytes:    5 * 1024 * 1024,
	MaxFileSizeBytes:    20 * 1024 * 1024,
	MinInputFiles:       2,
	DeleteFileThreshold: 5,
	PackingLookback:     compaction.DefaultPackingLookback,
}

func TestRewriteDataFiles_SmallFiles(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	// Write 5 small data files, one per commit.
	for i := range 5 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row-%d"}]`, i+1, i+1))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	assertRowCount(t, tbl, 5)

	// Plan compaction.
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 5)

	plan, err := defaultTestCompactionCfg.PlanCompaction(tasks)
	require.NoError(t, err)
	require.NotEmpty(t, plan.Groups)

	// Execute compaction.
	result, tbl := runRewriteWithCleanup(t, tbl, toTaskGroups(plan.Groups), false)

	// Verify: same rows, fewer files.
	assertRowCount(t, tbl, 5)
	assert.Equal(t, 5, result.RemovedDataFiles)
	assert.Equal(t, 1, result.AddedDataFiles)
	assert.Equal(t, 1, result.RewrittenGroups)
	assert.Greater(t, result.BytesBefore, int64(0))
	assert.Greater(t, result.BytesAfter, int64(0))

	// Verify new snapshot has fewer files.
	newTasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	assert.Len(t, newTasks, 1)
}

func TestRewriteDataFiles_WithPositionDeletes(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	// Write 3 data files with 2 rows each.
	for i := range 3 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc, fmt.Sprintf(
			`[{"id": %d, "data": "a"}, {"id": %d, "data": "b"}]`, i*2+1, i*2+2))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	assertRowCount(t, tbl, 6)

	// Add a position delete targeting the first data file.
	firstDataPath := tbl.Location() + "/data/file-0.parquet"
	posDelPath := tbl.Location() + "/data/pos-del-001.parquet"
	writeParquetFile(t, posDelPath, table.PositionalDeleteArrowSchema,
		fmt.Sprintf(`[{"file_path": "%s", "pos": 0}]`, firstDataPath))

	posDelBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		posDelPath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	require.NoError(t, err)

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddDeletes(posDelBuilder.Build())
	require.NoError(t, rd.Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	assertRowCount(t, tbl, 5) // one row deleted

	// Plan and execute compaction with low delete threshold.
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)

	cfg := defaultTestCompactionCfg
	cfg.DeleteFileThreshold = 1 // force compaction due to deletes

	plan, err := cfg.PlanCompaction(tasks)
	require.NoError(t, err)
	require.NotEmpty(t, plan.Groups)

	result, tbl := runRewriteWithCleanup(t, tbl, toTaskGroups(plan.Groups), false)

	// After compaction: delete is applied, 5 rows remain, delete file removed.
	assertRowCount(t, tbl, 5)
	assert.Greater(t, result.RemovedPositionDeleteFiles, 0)

	// Verify no delete files remain.
	newTasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	for _, task := range newTasks {
		assert.Empty(t, task.DeleteFiles, "no position deletes should remain after compaction")
	}
}

func TestRewriteDataFiles_EmptyPlan(t *testing.T) {
	tbl := newRewriteTestTable(t)

	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), nil, table.RewriteDataFilesOptions{})
	require.NoError(t, err)

	assert.Equal(t, 0, result.RewrittenGroups)
	assert.Equal(t, 0, result.AddedDataFiles)
	assert.Equal(t, 0, result.RemovedDataFiles)
	assert.Equal(t, int64(0), result.BytesBefore)

	partialTx := tbl.NewTransaction()
	partialResult, err := partialTx.RewriteDataFiles(t.Context(), nil,
		table.RewriteDataFilesOptions{PartialProgress: true})
	require.NoError(t, err)
	assert.Equal(t, tbl.Location(), partialResult.Table.Location())
}

// TestExecuteCompactionGroup_TargetFileSizeForwarded verifies that
// WithCompactionTargetFileSize reaches the underlying WriteRecords
// call: a tiny target size on a multi-row group must force the
// writer to emit more than one output file.
func TestExecuteCompactionGroup_TargetFileSizeForwarded(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 5 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row-%d"}]`, i+1, i+1))
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 5)

	// Build the group manually so option-forwarding is decoupled from
	// the planner's bin-packing / MinInputFiles knobs.
	scanTasks := make([]table.FileScanTask, len(tasks))
	var totalSize int64
	for i, st := range tasks {
		scanTasks[i] = st
		totalSize += st.File.FileSizeBytes()
	}
	group := table.CompactionTaskGroup{
		PartitionKey:   "single",
		Tasks:          scanTasks,
		TotalSizeBytes: totalSize,
	}

	withTiny, err := table.ExecuteCompactionGroup(t.Context(), tbl, group,
		table.WithCompactionTargetFileSize(1))
	require.NoError(t, err)
	assert.Greater(t, len(withTiny.NewDataFiles), 1,
		"WithCompactionTargetFileSize(1) must force the writer to roll over per row")

	withDefault, err := table.ExecuteCompactionGroup(t.Context(), tbl, group)
	require.NoError(t, err)
	assert.Len(t, withDefault.NewDataFiles, 1,
		"without the option, the same group consolidates into a single file")
}

// TestExecuteCompactionGroup_ParquetRowGroupLimitForwarded verifies
// that WithCompactionParquetRowGroupLimit reaches the underlying
// WriteRecords call: with the limit set, no output row group may
// exceed it, while the no-option baseline packs all rows into one.
// It doubles as the end-to-end pin for the option-forwarding block in
// ExecuteCompactionGroup (the row-group limit is the cheapest
// observable of the three forwarded tuning options).
func TestExecuteCompactionGroup_ParquetRowGroupLimitForwarded(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	var rows strings.Builder
	rows.WriteString("[")
	for i := range 100 {
		if i > 0 {
			rows.WriteString(",")
		}
		fmt.Fprintf(&rows, `{"id": %d, "data": "row-%d"}`, i+1, i+1)
	}
	rows.WriteString("]")

	dataPath := tbl.Location() + "/data/rg-limit.parquet"
	writeParquetFile(t, dataPath, arrowSc, rows.String())
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)

	group := table.CompactionTaskGroup{
		PartitionKey:   "single",
		Tasks:          []table.FileScanTask{tasks[0]},
		TotalSizeBytes: tasks[0].File.FileSizeBytes(),
	}

	withLimit, err := table.ExecuteCompactionGroup(t.Context(), tbl, group,
		table.WithCompactionParquetRowGroupLimit(10))
	require.NoError(t, err)
	require.Len(t, withLimit.NewDataFiles, 1)

	limited, err := file.OpenParquetFile(strings.TrimPrefix(withLimit.NewDataFiles[0].FilePath(), "file://"), false)
	require.NoError(t, err)
	defer limited.Close()
	assert.GreaterOrEqual(t, limited.NumRowGroups(), 10,
		"100 rows with a 10-row limit need at least 10 row groups")
	for rg := range limited.NumRowGroups() {
		assert.LessOrEqual(t, limited.RowGroup(rg).NumRows(), int64(10))
	}

	baseline, err := table.ExecuteCompactionGroup(t.Context(), tbl, group)
	require.NoError(t, err)
	require.Len(t, baseline.NewDataFiles, 1)

	unlimited, err := file.OpenParquetFile(strings.TrimPrefix(baseline.NewDataFiles[0].FilePath(), "file://"), false)
	require.NoError(t, err)
	defer unlimited.Close()
	assert.Equal(t, 1, unlimited.NumRowGroups(),
		"without the option, 100 rows fit in one row group")
}

// TestExecuteCompactionGroup_ScanConcurrencyForwarded is a smoke test
// confirming WithCompactionScanConcurrency is wired through without
// breaking the read path. We can't easily observe scan parallelism
// from the result, so the assertion is correctness equivalence with a
// no-option baseline: same group → same files in / out.
func TestExecuteCompactionGroup_ScanConcurrencyForwarded(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 3 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row-%d"}]`, i+1, i+1))
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)

	plan, err := defaultTestCompactionCfg.PlanCompaction(tasks)
	require.NoError(t, err)
	require.NotEmpty(t, plan.Groups)

	group := toTaskGroups(plan.Groups)[0]

	withOption, err := table.ExecuteCompactionGroup(t.Context(), tbl, group,
		table.WithCompactionScanConcurrency(1))
	require.NoError(t, err)

	baseline, err := table.ExecuteCompactionGroup(t.Context(), tbl, group)
	require.NoError(t, err)

	assert.Equal(t, len(baseline.OldDataFiles), len(withOption.OldDataFiles),
		"setting scan concurrency must not change the set of old files read")
	assert.Equal(t, len(baseline.NewDataFiles), len(withOption.NewDataFiles),
		"setting scan concurrency must not change the set of consolidated outputs")
}

// TestRewriteDataFiles_GroupOptionsForwarded verifies that
// RewriteDataFilesOptions.GroupOptions are piped through to every
// ExecuteCompactionGroup call.
func TestRewriteDataFiles_GroupOptionsForwarded(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 5 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row-%d"}]`, i+1, i+1))
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)

	plan, err := defaultTestCompactionCfg.PlanCompaction(tasks)
	require.NoError(t, err)

	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), toTaskGroups(plan.Groups), table.RewriteDataFilesOptions{
		GroupOptions: []table.CompactionGroupOption{
			table.WithCompactionTargetFileSize(1),
		},
	})
	require.NoError(t, err)

	assert.Greater(t, result.AddedDataFiles, 1,
		"GroupOptions must reach ExecuteCompactionGroup; tiny target size should split output")

	// Drive the commit through to catch regressions that break
	// ReplaceFiles under tiny-target rewrites — the in-process counter
	// above only proves the option reached the writer.
	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assertRowCount(t, committed, 5)
}

func TestRewriteDataFiles_EmptyGroupSkipped(t *testing.T) {
	tbl := newRewriteTestTable(t)

	groups := []table.CompactionTaskGroup{
		{PartitionKey: "empty", Tasks: nil, TotalSizeBytes: 0},
	}

	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{})
	require.NoError(t, err)

	assert.Equal(t, 0, result.RewrittenGroups)

	tx = tbl.NewTransaction()
	_, err = tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true,
		MaxCommits:      -1,
	})
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	assert.Contains(t, err.Error(), "MaxCommits")
}

func TestRewriteDataFiles_PartialProgress(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	// Write 6 small files.
	for i := range 6 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row"}]`, i+1))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)

	plan, err := defaultTestCompactionCfg.PlanCompaction(tasks)
	require.NoError(t, err)

	plannedGroups := toTaskGroups(plan.Groups)
	require.NotEmpty(t, plannedGroups)
	// Split the planned group so the test can distinguish one durable snapshot
	// per group from one snapshot containing all staged rewrites.
	first := plannedGroups[0]
	require.GreaterOrEqual(t, len(first.Tasks), 2)
	mid := len(first.Tasks) / 2
	groups := []table.CompactionTaskGroup{
		{PartitionKey: first.PartitionKey + "/a", Tasks: first.Tasks[:mid], TotalSizeBytes: first.TotalSizeBytes / 2},
		{PartitionKey: first.PartitionKey + "/b", Tasks: first.Tasks[mid:], TotalSizeBytes: first.TotalSizeBytes - first.TotalSizeBytes/2},
	}
	groups = append(groups, plannedGroups[1:]...)
	beforeSnapshots := len(tbl.Metadata().Snapshots())

	result, tbl := runRewriteWithCleanup(t, tbl, groups, true)

	assertRowCount(t, tbl, 6)
	assert.Greater(t, result.RewrittenGroups, 0)
	assert.Len(t, result.CompletedGroups, result.RewrittenGroups)
	assert.Same(t, tbl, result.Table)
	assert.Equal(t, 6, result.RemovedDataFiles)
	assert.Equal(t, beforeSnapshots+result.RewrittenGroups, len(tbl.Metadata().Snapshots()))
}

func TestRewriteDataFiles_PartialProgressMaxCommitsProcessesAllGroups(t *testing.T) {
	tbl := newRewriteTestTable(t)
	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 3 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/max-commit-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row"}]`, i+1))
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 3)
	groups := make([]table.CompactionTaskGroup, 0, len(tasks))
	for i, task := range tasks {
		groups = append(groups, table.CompactionTaskGroup{
			PartitionKey:   fmt.Sprintf("group-%d", i),
			Tasks:          []table.FileScanTask{task},
			TotalSizeBytes: task.File.FileSizeBytes(),
		})
	}

	beforeSnapshots := len(tbl.Metadata().Snapshots())
	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true,
		MaxCommits:      2,
	})
	require.NoError(t, err)

	assert.Equal(t, 3, result.RewrittenGroups,
		"MaxCommits limits durable snapshots, not the number of groups processed")
	assert.Len(t, result.CompletedGroups, 3)
	assert.Equal(t, beforeSnapshots+2, len(result.Table.Metadata().Snapshots()))
	assertRowCount(t, result.Table, 3)
}

func TestRewriteDataFiles_PartialProgressRejectsCommittedParentReuse(t *testing.T) {
	tbl, cat := newPartialProgressTestTable(t)
	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/reuse.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[{"id": 1, "data": "row"}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	groups := []table.CompactionTaskGroup{{
		PartitionKey:   "reuse",
		Tasks:          []table.FileScanTask{tasks[0]},
		TotalSizeBytes: tasks[0].File.FileSizeBytes(),
	}}

	tx = tbl.NewTransaction()
	_, err = tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true,
	})
	require.NoError(t, err)
	calls := cat.calls

	result, err := tx.RewriteDataFiles(t.Context(), nil, table.RewriteDataFilesOptions{
		PartialProgress: true,
	})
	require.ErrorContains(t, err, "transaction has already been committed")
	assert.Nil(t, result)
	assert.Equal(t, calls, cat.calls, "an empty reused parent must be rejected before another catalog commit")

	result, err = tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true,
	})
	require.ErrorContains(t, err, "transaction has already been committed")
	assert.Nil(t, result)
	assert.Equal(t, calls, cat.calls, "a reused parent must be rejected before another catalog commit")
}

func TestRewriteDataFiles_PartialProgressStopsOnUnknownCommitState(t *testing.T) {
	tbl, cat := newPartialProgressTestTable(t)
	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 2 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/unknown-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row"}, {"id": %d, "data": "row"}]`, i*2+1, i*2+2))
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	groups := []table.CompactionTaskGroup{
		{PartitionKey: "unknown-0", Tasks: []table.FileScanTask{tasks[0]}, TotalSizeBytes: tasks[0].File.FileSizeBytes()},
		{PartitionKey: "unknown-1", Tasks: []table.FileScanTask{tasks[1]}, TotalSizeBytes: tasks[1].File.FileSizeBytes()},
	}

	cat.unknownOn = cat.calls + 1
	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true,
		MaxCommits:      2,
	})
	require.ErrorContains(t, err, "unknown commit state")
	require.NotNil(t, result)
	assert.Zero(t, result.RewrittenGroups)
	assert.Equal(t, 1, len(cat.metadata.Snapshots())-len(tbl.Metadata().Snapshots()))
	assert.Equal(t, cat.unknownOn, cat.calls, "later groups must not be planned after an unknown commit")
	_, commitErr := tx.Commit(t.Context())
	assert.Error(t, commitErr, "the parent transaction must remain terminal after an unknown commit")
}

func TestRewriteDataFiles_PartialProgressRetainsSharedPositionDeleteAfterFailure(t *testing.T) {
	tbl, cat := newPartialProgressTestTable(t)
	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 2 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/shared-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc, fmt.Sprintf(
			`[{"id": %d, "data": "a"}, {"id": %d, "data": "b"}]`, i*2+1, i*2+2))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	// This partition-scoped position delete targets both data files. The first
	// partial batch must not remove it while the second data file is still live.
	posDelPath := tbl.Location() + "/data/shared-position-delete.parquet"
	writeParquetFile(t, posDelPath, table.PositionalDeleteArrowSchema, fmt.Sprintf(
		`[{"file_path": "%s", "pos": 0}, {"file_path": "%s", "pos": 0}]`,
		tbl.Location()+"/data/shared-0.parquet", tbl.Location()+"/data/shared-1.parquet"))
	posDelBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		posDelPath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(posDelBuilder.Build()).Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	assertRowCount(t, tbl, 2)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	groups := make([]table.CompactionTaskGroup, 0, len(tasks))
	for i, task := range tasks {
		groups = append(groups, table.CompactionTaskGroup{
			PartitionKey:   fmt.Sprintf("shared-group-%d", i),
			Tasks:          []table.FileScanTask{task},
			TotalSizeBytes: task.File.FileSizeBytes(),
		})
	}

	// The first batch commits; the second batch fails. One tolerated failure
	// must still return a successful result and leave its old data plus delete
	// file in the table.
	beforeFiles := parquetFiles(t, tbl.Location())
	cat.failOn = cat.calls + 2
	tx = tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress:  true,
		MaxCommits:       2,
		MaxFailedCommits: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, 1, result.RewrittenGroups)
	require.Len(t, result.CompletedGroups, 1)
	require.Len(t, result.FailedGroups, 1)
	assert.Equal(t, 1, len(result.Table.Metadata().Snapshots())-len(tbl.Metadata().Snapshots()))

	// The row deleted from the failed group's data file must remain hidden.
	// If the shared position delete were removed by the first batch, this would
	// be three rows instead of two.
	assertRowCount(t, result.Table, 2)
	newTasks, err := result.Table.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	var remainingPositionDeletes int
	for _, task := range newTasks {
		remainingPositionDeletes += len(task.DeleteFiles)
	}
	assert.Greater(t, remainingPositionDeletes, 0,
		"a shared position delete must remain while a referenced data file survives")

	expectedFiles := append([]string{}, beforeFiles...)
	for _, completed := range result.CompletedGroups {
		for _, file := range completed.NewDataFiles {
			expectedFiles = append(expectedFiles, file.FilePath())
		}
	}
	assert.ElementsMatch(t, expectedFiles, parquetFiles(t, tbl.Location()),
		"generated files from tolerated failed batches must be removed")
}

// TestRewriteDataFiles_PartialProgressRejectsDeleteAbsorbedByEarlierBatch
// lands a peer delete for a batch-2 data file just before batch 1 commits.
// Batch 1's retry rebases onto the peer snapshot without conflict, since the
// delete targets a file batch 1 does not rewrite. Batch 2's tasks were planned
// before the delete existed and its transaction starts from batch 1's table,
// so only a check back to the planning snapshot can stop it from rewriting the
// file without the delete and then dropping the delete as dead, which would
// bring the deleted row back. File-scoped position deletes and deletion
// vectors take different paths through newAddedDelete, so both are covered.
func TestRewriteDataFiles_PartialProgressRejectsDeleteAbsorbedByEarlierBatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind absorbedDeleteKind
	}{
		{name: "position delete", kind: absorbedPositionDelete},
		{name: "deletion vector", kind: absorbedDeletionVector},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl, cat, groups, deletePaths := newAbsorbedDeleteFixture(t, tc.kind, 2, 1)

			beforeFiles := parquetFiles(t, tbl.Location())
			tx := tbl.NewTransaction()
			result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      2,
			})
			require.NoError(t, err)
			require.Nil(t, cat.beforeCommit, "the peer commit must have landed during the rewrite")

			require.Len(t, result.CompletedGroups, 1)
			assert.Equal(t, "absorbed-group-0", result.CompletedGroups[0].PartitionKey)
			require.Len(t, result.FailedGroups, 1)
			assert.Equal(t, "absorbed-group-1", result.FailedGroups[0].PartitionKey)
			assert.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
			assert.Zero(t, result.RemovedPositionDeleteFiles)

			final, err := cat.LoadTable(t.Context(), tbl.Identifier())
			require.NoError(t, err)
			assertRowCount(t, final, 3)
			finalTasks, err := final.Scan().PlanFiles(t.Context())
			require.NoError(t, err)
			var liveDeletes []string
			for _, task := range finalTasks {
				for _, df := range task.DeleteFiles {
					liveDeletes = append(liveDeletes, df.FilePath())
				}
				for _, df := range task.DeletionVectorFiles {
					liveDeletes = append(liveDeletes, df.FilePath())
				}
			}
			assert.Equal(t, deletePaths, liveDeletes, "the peer's delete must stay live")

			// The rejected batch is detected before it writes anything.
			expectedFiles := beforeFiles
			if tc.kind == absorbedPositionDelete {
				expectedFiles = append(slices.Clone(deletePaths), beforeFiles...)
			}
			for _, file := range result.CompletedGroups[0].NewDataFiles {
				expectedFiles = append(expectedFiles, file.FilePath())
			}
			assert.ElementsMatch(t, expectedFiles, parquetFiles(t, tbl.Location()),
				"the rejected batch must not leave compacted outputs behind")
		})
	}
}

// TestRewriteDataFiles_PartialProgressRejectedBatchesCountTowardMaxFailedCommits
// rejects two batches through the planning-snapshot check and asserts that
// they count toward MaxFailedCommits like catalog commit failures do.
func TestRewriteDataFiles_PartialProgressRejectedBatchesCountTowardMaxFailedCommits(t *testing.T) {
	tbl, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3, 1, 2)

	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress:  true,
		MaxCommits:       3,
		MaxFailedCommits: 1,
	})
	require.Nil(t, cat.beforeCommit, "the peer commit must have landed during the rewrite")
	require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
	assert.ErrorContains(t, err, "maximum failed commits reached")
	require.Len(t, result.CompletedGroups, 1)
	assert.Equal(t, "absorbed-group-0", result.CompletedGroups[0].PartitionKey)
	require.Len(t, result.FailedGroups, 2)
}

func TestCompactionRejectsDeletesCommittedBeforeTransaction(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind absorbedDeleteKind
	}{
		{"position-delete", absorbedPositionDelete},
		{"deletion-vector", absorbedDeletionVector},
	} {
		for _, mode := range []string{"atomic", "partial", "distributed", "explicit", "replanned"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				ctx := t.Context()
				planned, cat, groups, _ := newAbsorbedDeleteFixture(t, tc.kind, 2, 0)
				commitDelete := cat.beforeCommit
				cat.beforeCommit = nil
				commitDelete()
				latest, err := cat.LoadTable(ctx, planned.Identifier())
				require.NoError(t, err)
				require.NotEqual(t, planned.CurrentSnapshot().SnapshotID, latest.CurrentSnapshot().SnapshotID)
				require.ElementsMatch(t, []int64{2, 3, 4}, scanIDs(t, latest))
				before := parquetFiles(t, latest.Location())

				switch mode {
				case "atomic":
					_, err := latest.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{})
					require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
					require.ElementsMatch(t, before, parquetFiles(t, latest.Location()))
				case "partial":
					result, err := latest.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{PartialProgress: true})
					require.NoError(t, err)
					require.Empty(t, result.CompletedGroups)
					require.Len(t, result.FailedGroups, 1)
					require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
					require.ElementsMatch(t, before, parquetFiles(t, latest.Location()))
				case "distributed", "explicit", "replanned":
					group := groups[0]
					switch mode {
					case "replanned":
						tasks, err := latest.Scan().PlanFiles(ctx)
						require.NoError(t, err)
						group.Tasks = tasks
						group.TotalSizeBytes += groups[1].TotalSizeBytes
					case "distributed":
						version := latest.Metadata().FormatVersion()
						encoded, err := codec.EncodeFileScanTask(group.Tasks[0], latest.Spec(), latest.Schema(), version)
						require.NoError(t, err)
						task, err := codec.DecodeFileScanTask(encoded, latest.Spec(), latest.Schema(), version)
						require.NoError(t, err)
						group.Tasks = []table.FileScanTask{task}
					}
					worker, err := table.ExecuteCompactionGroup(ctx, latest, group)
					require.NoError(t, err)
					wantID := planned.CurrentSnapshot().SnapshotID
					if mode == "replanned" {
						wantID = latest.CurrentSnapshot().SnapshotID
					}
					require.NotNil(t, worker.PlanningSnapshotID)
					require.Equal(t, wantID, *worker.PlanningSnapshotID)

					tx := latest.NewTransaction()
					rewrite := tx.NewRewrite(nil)
					if mode == "explicit" {
						worker.PlanningSnapshotID = nil
						rewrite.ValidateFromSnapshot(wantID)
					}
					err = rewrite.ApplyResult(worker).Commit(ctx)
					if mode == "replanned" {
						require.NoError(t, err)
						committed, err := tx.Commit(ctx)
						require.NoError(t, err)
						require.Equal(t, table.OpReplace, committed.CurrentSnapshot().Summary.Operation)
						require.ElementsMatch(t, []int64{2, 3, 4}, scanIDs(t, committed))

						return
					}
					require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
				}

				current, err := cat.LoadTable(ctx, latest.Identifier())
				require.NoError(t, err)
				require.Equal(t, latest.CurrentSnapshot().SnapshotID, current.CurrentSnapshot().SnapshotID)
				require.ElementsMatch(t, []int64{2, 3, 4}, scanIDs(t, current))
			})
		}
	}
}

func TestRewriteFilesRejectsDeleteAddedAfterPlanningWhileRemovingPlannedDelete(t *testing.T) {
	ctx := t.Context()
	tbl := appendRows(t, newRewriteTestTable(t), `[{"id":1},{"id":2}]`)
	tasks, err := tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)

	plannedDelete := writeRowDeltaPositionDelete(t, tbl.Location(), "planned-pos-delete.parquet",
		tasks[0].File.FilePath(), []int64{0})
	stage := tbl.NewTransaction()
	require.NoError(t, stage.NewRowDelta(nil).AddDeletes(plannedDelete).Commit(ctx))
	tbl, err = stage.Commit(ctx)
	require.NoError(t, err)

	tasks, err = tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Len(t, tasks[0].DeleteFiles, 1)
	require.NotNil(t, tasks[0].PlanningSnapshotID)
	planningSnapshotID := *tasks[0].PlanningSnapshotID

	worker, err := table.ExecuteCompactionGroup(ctx, tbl, table.CompactionTaskGroup{Tasks: tasks})
	require.NoError(t, err)
	require.Len(t, worker.SafePosDeletes, 1)
	require.Equal(t, []string{plannedDelete.FilePath()}, []string{worker.SafePosDeletes[0].FilePath()})

	concurrentDelete := writeRowDeltaPositionDelete(t, tbl.Location(), "concurrent-pos-delete.parquet",
		tasks[0].File.FilePath(), []int64{1})
	peer := tbl.NewTransaction()
	require.NoError(t, peer.NewRowDelta(nil).AddDeletes(concurrentDelete).Commit(ctx))
	latest, err := peer.Commit(ctx)
	require.NoError(t, err)

	metadataBefore := metadataFileCount(t, latest)
	rewrite := latest.NewTransaction().NewRewrite(nil).
		ValidateFromSnapshot(planningSnapshotID).
		ApplyResult(worker)
	err = rewrite.Commit(ctx)
	require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
	require.Equal(t, metadataBefore, metadataFileCount(t, latest),
		"a rejected rewrite must not write manifests")
}

func TestAtomicCompactionCanRewriteAfterUnrelatedAppend(t *testing.T) {
	ctx := t.Context()
	tbl, _ := newConcurrentRewriteTestTable(t)
	tbl = appendRows(t, tbl, `[{"id":1},{"id":2}]`)
	plannedSnapshotID := tbl.CurrentSnapshot().SnapshotID
	scan := tbl.Scan()
	t.Cleanup(func() { require.NoError(t, scan.Close()) })
	tasks, err := scan.PlanFiles(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, tasks)
	for _, task := range tasks {
		require.NotNil(t, task.PlanningSnapshotID)
		require.Equal(t, plannedSnapshotID, *task.PlanningSnapshotID)
	}

	tbl = appendRows(t, tbl, `[{"id":3}]`)
	require.NotEqual(t, plannedSnapshotID, tbl.CurrentSnapshot().SnapshotID)
	result, err := tbl.RewriteDataFiles(ctx, []table.CompactionTaskGroup{{Tasks: tasks}}, table.RewriteDataFilesOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, result.RewrittenGroups)
	require.ElementsMatch(t, []int64{1, 2, 3}, scanIDs(t, result.Table))
}

type compactionManifestWriteGate struct {
	trackingFS
	blocked chan string
	resume  chan struct{}
	once    sync.Once
}

func (f *compactionManifestWriteGate) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	if strings.HasPrefix(filepath.Base(name), "snap-") {
		block := false
		f.once.Do(func() {
			f.blocked <- name
			block = true
		})
		if block {
			select {
			case <-f.resume:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}

	return f.trackingFS.Create(ctx, name)
}

func TestCompactionRejectsStaleRewriteAfterWritingManifests(t *testing.T) {
	for _, tc := range []struct {
		name        string
		withDeletes bool
		propertyKey string
		compatible  bool
	}{
		{name: "data files"},
		{name: "data and delete files", withDeletes: true},
		{name: "manifest destination change", propertyKey: table.WriteMetadataPathKey},
		{name: "unrelated property change", propertyKey: "rewrite-test", compatible: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			tbl, cat := newConcurrentRewriteTestTable(t)
			tbl = appendRows(t, tbl, `[{"id":1},{"id":2}]`)
			want := []int64{1, 2, 3}
			if tc.withDeletes {
				stage := tbl.NewTransaction()
				require.NoError(t, stage.SetProperties(iceberg.Properties{
					table.WriteDeleteModeKey: table.WriteModeMergeOnRead,
				}))
				var err error
				tbl, err = stage.Commit(ctx)
				require.NoError(t, err)
				tbl = mergeOnReadDelete(t, tbl, 1)
				want = []int64{2, 3}
			}
			scan := tbl.Scan()
			defer scan.Close()
			tasks, err := scan.PlanFiles(ctx)
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			if tc.withDeletes {
				require.Len(t, tasks[0].DeleteFiles, 1)
			}
			worker, err := table.ExecuteCompactionGroup(ctx, tbl, table.CompactionTaskGroup{Tasks: tasks})
			require.NoError(t, err)
			if tc.withDeletes {
				require.Len(t, worker.SafePosDeletes, 1)
			}
			gate := &compactionManifestWriteGate{blocked: make(chan string, 1), resume: make(chan struct{})}
			resume := sync.OnceFunc(func() { close(gate.resume) })
			defer resume()
			wrapped := table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(),
				func(context.Context) (iceio.IO, error) { return gate, nil }, cat)
			txn := wrapped.NewTransaction()
			rewrite := txn.NewRewrite(nil).ApplyResult(worker)
			rewriteDone := make(chan error, 1)
			go func() { rewriteDone <- rewrite.Commit(ctx) }()

			var staleList string
			select {
			case staleList = <-gate.blocked:
			case err := <-rewriteDone:
				t.Fatalf("rewrite returned before writing its manifest list: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			staleManifests := gate.snapshotCreated()
			require.NotEmpty(t, staleManifests)

			updateDone := make(chan error, 1)
			wantErr := "transaction head changed"
			if tc.propertyKey != "" {
				want = []int64{1, 2}
				wantErr = "transaction metadata changed"
				go func() {
					updateDone <- txn.SetProperties(iceberg.Properties{tc.propertyKey: "updated"})
				}()
			} else {
				reader := rowsReader(t, tbl, `[{"id":3}]`)
				go func() {
					defer reader.Release()
					updateDone <- txn.Append(ctx, reader, nil)
				}()
			}
			select {
			case err := <-updateDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("transaction update could not stage while the rewrite was writing its manifest list")
			}

			resume()
			select {
			case err := <-rewriteDone:
				if tc.compatible {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, table.ErrCommitFailed)
					require.ErrorContains(t, err, wantErr)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if !tc.compatible {
				require.NoFileExists(t, staleList)
				for path := range staleManifests {
					require.NoFileExists(t, path)
				}
			}

			committed, err := txn.Commit(ctx)
			require.NoError(t, err)
			if tc.propertyKey != "" {
				require.Equal(t, "updated", committed.Properties()[tc.propertyKey])
				if !tc.compatible {
					require.Equal(t, tbl.CurrentSnapshot().SnapshotID, committed.CurrentSnapshot().SnapshotID)
				}
			}
			require.ElementsMatch(t, want, scanIDs(t, committed))
		})
	}
}

func TestCompactionRejectsMixedPlanningSnapshots(t *testing.T) {
	ctx := t.Context()
	tbl, _ := newConcurrentRewriteTestTable(t)
	tbl = appendRows(t, tbl, `[{"id":1}]`)
	scan := tbl.Scan()
	defer scan.Close()
	older, err := scan.PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, older, 1)

	tbl = appendRows(t, tbl, `[{"id":2}]`)
	newerScan := tbl.Scan(table.WithRowFilter(iceberg.EqualTo(iceberg.Reference("id"), int64(2))))
	defer newerScan.Close()
	newer, err := newerScan.PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, newer, 1)
	require.NotEqual(t, older[0].File.FilePath(), newer[0].File.FilePath())
	require.NotNil(t, older[0].PlanningSnapshotID)
	require.NotNil(t, newer[0].PlanningSnapshotID)
	require.NotEqual(t, *older[0].PlanningSnapshotID, *newer[0].PlanningSnapshotID)

	before := parquetFiles(t, tbl.Location())
	_, err = table.ExecuteCompactionGroup(ctx, tbl,
		table.CompactionTaskGroup{Tasks: []table.FileScanTask{older[0], newer[0]}})
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.ErrorContains(t, err, "mixes planning snapshots")

	_, err = tbl.RewriteDataFiles(ctx, []table.CompactionTaskGroup{{Tasks: older}, {Tasks: newer}},
		table.RewriteDataFilesOptions{})
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.ErrorContains(t, err, "mixes planning snapshots")
	require.ElementsMatch(t, before, parquetFiles(t, tbl.Location()))

	first, err := table.ExecuteCompactionGroup(ctx, tbl, table.CompactionTaskGroup{Tasks: older})
	require.NoError(t, err)
	second, err := table.ExecuteCompactionGroup(ctx, tbl, table.CompactionTaskGroup{Tasks: newer})
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	err = tx.NewRewrite(nil).ApplyResult(first).ApplyResult(second).Commit(ctx)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.ErrorContains(t, err, "mixes planning snapshots")

	err = tx.NewRewrite(nil).ValidateFromSnapshot(*newer[0].PlanningSnapshotID).ApplyResult(first).Commit(ctx)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.ErrorContains(t, err, "differs from validation snapshot")
}

type compactionSourceOpenHook struct {
	iceio.LocalFS
	path   string
	onOpen func()
}

func (f *compactionSourceOpenHook) Open(ctx context.Context, name string) (iceio.File, error) {
	if name == f.path && f.onOpen != nil {
		fn := f.onOpen
		f.onOpen = nil
		fn()
	}

	return f.LocalFS.Open(ctx, name)
}

func TestAtomicCompactionRejectsDeleteStagedWhileReading(t *testing.T) {
	ctx := t.Context()
	tbl, cat := newConcurrentRewriteTestTable(t)
	tbl = appendRows(t, tbl, `[{"id":1},{"id":2}]`)
	scan := tbl.Scan()
	defer scan.Close()
	tasks, err := scan.PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)

	path := tasks[0].File.FilePath()
	posDelPath := tbl.Location() + "/data/staged-pos-del.parquet"
	writeParquetFile(t, posDelPath, table.PositionalDeleteArrowSchema,
		fmt.Sprintf(`[{"file_path": "%s", "pos": 0}]`, path))
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		posDelPath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	require.NoError(t, err)
	bounds := map[int][]byte{iceberg.DeleteFilePathFieldID: []byte(path)}
	del := builder.LowerBoundValues(bounds).UpperBoundValues(bounds).Build()

	hook := &compactionSourceOpenHook{path: path}
	wrapped := table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(),
		func(context.Context) (iceio.IO, error) { return hook, nil }, cat)
	tx := wrapped.NewTransaction()
	var stageErr error
	var ran bool
	hook.onOpen = func() {
		ran = true
		stageErr = tx.NewRowDelta(nil).AddDeletes(del).Commit(ctx)
	}

	before := parquetFiles(t, tbl.Location())
	_, err = tx.RewriteDataFiles(ctx, []table.CompactionTaskGroup{{Tasks: tasks}}, table.RewriteDataFilesOptions{})
	require.True(t, ran, "stage the delete after early validation")
	require.NoError(t, stageErr)
	require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
	require.ElementsMatch(t, before, parquetFiles(t, tbl.Location()))
	committed, err := tx.Commit(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{2}, scanIDs(t, committed))
}

func TestCompactionRejectsStagedDeleteWithoutPlanningSnapshot(t *testing.T) {
	for _, mode := range []string{"atomic", "distributed"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			tbl, _ := newConcurrentRewriteTestTable(t)
			tbl = appendRows(t, tbl, `[{"id":1},{"id":2}]`)
			tasks, err := tbl.Scan().PlanFiles(ctx)
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			tasks[0].PlanningSnapshotID = nil
			group := table.CompactionTaskGroup{Tasks: tasks}

			tx := tbl.NewTransaction()
			del := writeRowDeltaPositionDelete(t, tbl.Location(), "staged", tasks[0].File.FilePath(), []int64{0})
			require.NoError(t, tx.NewRowDelta(nil).AddDeletes(del).Commit(ctx))

			if mode == "atomic" {
				_, err = tx.RewriteDataFiles(ctx, []table.CompactionTaskGroup{group}, table.RewriteDataFilesOptions{})
			} else {
				worker, workerErr := table.ExecuteCompactionGroup(ctx, tbl, group)
				require.NoError(t, workerErr)
				require.Nil(t, worker.PlanningSnapshotID)

				err = tx.NewRewrite(nil).ApplyResult(worker).Commit(ctx)
			}
			require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)

			committed, err := tx.Commit(ctx)
			require.NoError(t, err)
			require.Equal(t, []int64{2}, scanIDs(t, committed))
		})
	}
}

func TestCompactionRejectsReaddedSourcePath(t *testing.T) {
	for _, mode := range []string{"atomic", "partial", "distributed", "retry"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			tbl, cat := newConcurrentRewriteTestTable(t)
			tbl = appendRows(t, tbl, `[{"id":1},{"id":2}]`)
			tbl = appendEqualityDelete(t, tbl, []int{1}, `[{"id":1}]`)
			require.Equal(t, []int64{2}, scanIDs(t, tbl))
			tasks, err := tbl.Scan().PlanFiles(ctx)
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			require.Len(t, tasks[0].EqualityDeleteFiles, 1)
			path := tasks[0].File.FilePath()

			replaceSource := func() *table.Table {
				remove := tbl.NewTransaction()
				require.NoError(t, remove.NewRewrite(nil).DeleteFile(tasks[0].File).Commit(ctx))
				removed, err := remove.Commit(ctx)
				require.NoError(t, err)

				readd := removed.NewTransaction()
				require.NoError(t, readd.AddDataFilesByPath(ctx, []string{path}, nil, false))
				readded, err := readd.Commit(ctx)
				require.NoError(t, err)
				require.ElementsMatch(t, []int64{1, 2}, scanIDs(t, readded))

				return readded
			}

			group := table.CompactionTaskGroup{Tasks: tasks}
			var current *table.Table
			if mode == "retry" {
				cat.beforeCommit = func() { current = replaceSource() }
				_, err = tbl.RewriteDataFiles(ctx, []table.CompactionTaskGroup{group}, table.RewriteDataFilesOptions{})
				require.ErrorIs(t, err, table.ErrTransactionUnusable)
			} else {
				current = replaceSource()
				switch mode {
				case "atomic":
					_, err = current.RewriteDataFiles(ctx, []table.CompactionTaskGroup{group}, table.RewriteDataFilesOptions{})
				case "partial":
					result, partialErr := current.RewriteDataFiles(ctx, []table.CompactionTaskGroup{group},
						table.RewriteDataFilesOptions{PartialProgress: true})
					require.NoError(t, partialErr)
					require.Empty(t, result.CompletedGroups)
					require.Len(t, result.FailedGroups, 1)
					err = result.FailedGroups[0].Err
				case "distributed":
					worker, workerErr := table.ExecuteCompactionGroup(ctx, tbl, group)
					require.NoError(t, workerErr)
					err = current.NewTransaction().NewRewrite(nil).ApplyResult(worker).Commit(ctx)
				}
			}
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorContains(t, err, "rewrite source file removed")
			require.ErrorContains(t, err, path)

			latest, err := cat.LoadTable(ctx, tbl.Identifier())
			require.NoError(t, err)
			require.Equal(t, current.CurrentSnapshot().SnapshotID, latest.CurrentSnapshot().SnapshotID)
			require.ElementsMatch(t, []int64{1, 2}, scanIDs(t, latest))
		})
	}
}

func TestPartialCompactionCanCreateBranchFromPlanningSnapshot(t *testing.T) {
	planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
	cat.beforeCommit = nil

	tx, err := planned.NewTransactionOnBranch("compaction")
	require.NoError(t, err)
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true,
		MaxCommits:      2,
	})
	require.NoError(t, err)
	require.Len(t, result.CompletedGroups, 2)
	require.Empty(t, result.FailedGroups)
	require.Equal(t, table.OpReplace, result.Table.SnapshotByName("compaction").Summary.Operation)
	require.Equal(t, planned.CurrentSnapshot().SnapshotID, result.Table.CurrentSnapshot().SnapshotID)
	require.ElementsMatch(t, []int64{1, 2, 3, 4}, idsOnRef(t, result.Table, "compaction"))
}

func TestCompactionRejectsConcurrentChangeToNewBranchParent(t *testing.T) {
	planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0)
	const branch = "compaction"
	tx, err := planned.NewTransactionOnBranch(branch)
	require.NoError(t, err)
	_, err = tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{})
	require.NoError(t, err)
	_, err = tx.Commit(t.Context())
	require.ErrorIs(t, err, table.ErrTransactionUnusable)
	require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
	require.Nil(t, cat.beforeCommit)

	latest, err := cat.LoadTable(t.Context(), planned.Identifier())
	require.NoError(t, err)
	require.Nil(t, latest.SnapshotByName(branch))
	require.ElementsMatch(t, []int64{2, 3, 4}, scanIDs(t, latest))
}

func TestCompactionOnImplicitNewBranchRetriesOnMainAppend(t *testing.T) {
	t.Run("unrelated append on main succeeds", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
		const branch = "compaction"
		tx, err := planned.NewTransactionOnBranch(branch)
		require.NoError(t, err)
		_, err = tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{})
		require.NoError(t, err)

		var mainAfterAppend int64
		cat.beforeCommit = func() {
			updated := appendRows(t, planned, `[{"id": 5, "data": "c"}]`)
			mainAfterAppend = updated.CurrentSnapshot().SnapshotID
		}
		attemptsBefore := cat.attempts.Load()

		committed, err := tx.Commit(ctx)
		require.NoError(t, err)
		require.Equal(t, attemptsBefore+3, cat.attempts.Load()) // 1 peer append + 2 commit attempts
		require.Equal(t, mainAfterAppend, committed.CurrentSnapshot().SnapshotID)
		compSnap := committed.SnapshotByName(branch)
		require.NotNil(t, compSnap)
		require.NotNil(t, compSnap.ParentSnapshotID)
		require.Equal(t, mainAfterAppend, *compSnap.ParentSnapshotID)
		require.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, scanIDs(t, committed))
		require.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, idsOnRef(t, committed, branch))
	})

	t.Run("explicit AssertRefSnapshotID on main still rejects append", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
		const branch = "compaction"
		tx, err := planned.NewTransactionOnBranch(branch)
		require.NoError(t, err)
		require.NoError(t, tx.AssertRefSnapshotID(table.MainBranch))
		_, err = tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{})
		require.NoError(t, err)

		cat.beforeCommit = func() { appendRows(t, planned, `[{"id": 5, "data": "c"}]`) }
		_, err = tx.Commit(ctx)
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		require.ErrorIs(t, err, table.ErrCommitFailed)

		latest, err := cat.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		require.Nil(t, latest.SnapshotByName(branch))
	})

	t.Run("concurrent creation of target branch fails", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
		const branch = "compaction"
		tx, err := planned.NewTransactionOnBranch(branch)
		require.NoError(t, err)
		_, err = tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{})
		require.NoError(t, err)

		cat.beforeCommit = func() { appendRowsOnRef(t, planned, branch, 5) }
		_, err = tx.Commit(ctx)
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		require.ErrorIs(t, err, table.ErrCommitFailed)

		latest, err := cat.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		require.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, idsOnRef(t, latest, branch))
	})

	t.Run("main appends then deletes across retries rejects", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0)
		peerDelete := cat.beforeCommit
		const branch = "compaction"
		tx, err := planned.NewTransactionOnBranch(branch)
		require.NoError(t, err)
		_, err = tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{})
		require.NoError(t, err)

		cat.beforeCommit = func() {
			appendRows(t, planned, `[{"id": 5, "data": "c"}]`)
			cat.beforeCommit = peerDelete
		}

		_, err = tx.Commit(ctx)
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
		latest, err := cat.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		require.Nil(t, latest.SnapshotByName(branch))
		require.ElementsMatch(t, []int64{2, 3, 4, 5}, scanIDs(t, latest))
	})

	t.Run("co-staged branch promotions pin inherited main", func(t *testing.T) {
		for _, op := range []string{"fast-forward", "replace-from-ref"} {
			t.Run(op, func(t *testing.T) {
				ctx := t.Context()
				planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
				const branch = "compaction"
				tx, err := planned.NewTransactionOnBranch(branch)
				require.NoError(t, err)
				_, err = tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{})
				require.NoError(t, err)
				if op == "fast-forward" {
					require.NoError(t, tx.FastForwardBranch("qa", branch))
				} else {
					require.NoError(t, tx.ReplaceBranchFromRef("qa", branch))
				}

				cat.beforeCommit = func() { appendRows(t, planned, `[{"id": 5, "data": "c"}]`) }
				_, err = tx.Commit(ctx)
				require.ErrorIs(t, err, table.ErrTransactionUnusable)
				require.ErrorIs(t, err, table.ErrCommitFailed)

				latest, err := cat.LoadTable(ctx, planned.Identifier())
				require.NoError(t, err)
				require.Nil(t, latest.SnapshotByName(branch))
				require.Nil(t, latest.SnapshotByName("qa"))
			})
		}
	})

	t.Run("partial progress on implicit new branch retries main append and rejects peer branch creation", func(t *testing.T) {
		t.Run("unrelated append on main", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			const branch = "compaction"
			tx, err := planned.NewTransactionOnBranch(branch)
			require.NoError(t, err)

			cat.beforeCommit = func() { appendRows(t, planned, `[{"id": 5, "data": "c"}]`) }
			result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      2,
			})
			require.NoError(t, err)
			require.Empty(t, result.FailedGroups)
			require.Len(t, result.CompletedGroups, 2)
			require.ElementsMatch(t, []int64{1, 2, 3, 4, 5}, idsOnRef(t, result.Table, branch))
		})

		t.Run("peer creates branch during preflight failure", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil
			cat.advanceMetadataLocation = true
			latest := appendRows(t, planned, `[{"id": 5, "data": "c"}]`)
			latest = appendRows(t, latest, `[{"id": 6, "data": "d"}]`)

			catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
			limited, err := catalog.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)
			_ = appendRowsOnRef(t, latest, "compaction", 7)

			tx, err := limited.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      2,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorContains(t, err, "created concurrently")
			require.Len(t, result.FailedGroups, 1)
			require.Empty(t, result.CompletedGroups)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
		})

		t.Run("peer renames existing branch sharing main head during preflight failure", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil
			cat.advanceMetadataLocation = true
			latest := appendRows(t, planned, `[{"id": 5, "data": "c"}]`)
			latest = appendRows(t, latest, `[{"id": 6, "data": "d"}]`)

			createTx := latest.NewTransaction()
			require.NoError(t, createTx.ReplaceBranchFromRef("compaction", table.MainBranch))
			withBranch, err := createTx.Commit(ctx)
			require.NoError(t, err)

			catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
			limited, err := catalog.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)

			renameTx := withBranch.NewTransaction()
			require.NoError(t, renameTx.RenameBranch("compaction", "compaction-archived"))
			_, err = renameTx.Commit(ctx)
			require.NoError(t, err)

			tx, err := limited.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      2,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorContains(t, err, "deleted concurrently")
			require.Len(t, result.FailedGroups, 1)
			require.Empty(t, result.CompletedGroups)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)

			after, err := cat.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)
			require.Nil(t, after.SnapshotByName("compaction"))
			require.NotNil(t, after.SnapshotByName("compaction-archived"))
		})

		t.Run("peer replaces existing branch with tag during preflight failure", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil
			cat.advanceMetadataLocation = true
			latest := appendRows(t, planned, `[{"id": 5, "data": "c"}]`)
			latest = appendRows(t, latest, `[{"id": 6, "data": "d"}]`)

			createTx := latest.NewTransaction()
			require.NoError(t, createTx.ReplaceBranchFromRef("compaction", table.MainBranch))
			withBranch, err := createTx.Commit(ctx)
			require.NoError(t, err)

			catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
			limited, err := catalog.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)

			snapID := withBranch.CurrentSnapshot().SnapshotID
			_, _, err = cat.CommitTable(ctx, planned.Identifier(), nil, []table.Update{
				table.NewRemoveSnapshotRefUpdate("compaction"),
				table.NewSetSnapshotRefUpdate("compaction", snapID, table.TagRef, 0, 0, 0),
			})
			require.NoError(t, err)

			tx, err := limited.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      2,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.NotErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorContains(t, err, "tags cannot be transaction targets")
			require.Len(t, result.FailedGroups, 1)
			require.Empty(t, result.CompletedGroups)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
		})

		t.Run("peer creates branch on only batch preflight failure", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil
			cat.advanceMetadataLocation = true
			latest := appendRows(t, planned, `[{"id": 5, "data": "c"}]`)
			latest = appendRows(t, latest, `[{"id": 6, "data": "d"}]`)

			catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
			limited, err := catalog.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)
			_ = appendRowsOnRef(t, latest, "compaction", 7)

			tx, err := limited.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      1,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorContains(t, err, "created concurrently")
			require.Len(t, result.FailedGroups, 1)
			require.Empty(t, result.CompletedGroups)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
		})

		t.Run("peer creates branch on only batch commit failure", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = func() { appendRowsOnRef(t, planned, "compaction", 5) }

			tx, err := planned.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      1,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorContains(t, err, "created concurrently")
			require.Len(t, result.FailedGroups, 1)
			require.Empty(t, result.CompletedGroups)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
		})

		t.Run("peer deletes branch on final batch commit failure", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil

			createTx := planned.NewTransaction()
			require.NoError(t, createTx.ReplaceBranchFromRef("compaction", table.MainBranch))
			withBranch, err := createTx.Commit(ctx)
			require.NoError(t, err)

			// Let batch 1 commit, then delete the branch before batch 2 commits.
			cat.beforeCommit = func() {
				cat.beforeCommit = func() {
					_, _, removeErr := cat.CommitTable(ctx, planned.Identifier(), nil, []table.Update{
						table.NewRemoveSnapshotRefUpdate("compaction"),
					})
					require.NoError(t, removeErr)
				}
			}

			tx, err := withBranch.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      2,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorContains(t, err, "deleted concurrently")
			require.Len(t, result.CompletedGroups, 1)
			require.Len(t, result.FailedGroups, 1)
		})

		t.Run("ordinary group conflict on only batch stays nonfatal", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0)

			tx, err := planned.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      1,
			})
			require.NoError(t, err)
			require.Empty(t, result.CompletedGroups)
			require.Len(t, result.FailedGroups, 1)
			require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
			require.Nil(t, cat.beforeCommit)
		})

		t.Run("ordinary group conflict after batch 1 creates branch continues to batch 3", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
			targetPath := groups[1].Tasks[0].File.FilePath()

			cat.beforeCommit = func() {
				cat.beforeCommit = func() {
					peer, loadErr := cat.LoadTable(ctx, planned.Identifier())
					require.NoError(t, loadErr)
					peerTx, branchErr := peer.NewTransactionOnBranch("compaction")
					require.NoError(t, branchErr)

					deletePath := planned.Location() + "/data/branch-peer-delete-1.parquet"
					writeParquetFile(t, deletePath, table.PositionalDeleteArrowSchema,
						fmt.Sprintf(`[{"file_path": "%s", "pos": 0}]`, targetPath))
					builder, builderErr := iceberg.NewDataFileBuilder(
						*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
						deletePath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
					require.NoError(t, builderErr)
					bound := map[int][]byte{iceberg.DeleteFilePathFieldID: []byte(targetPath)}

					delta := peerTx.NewRowDelta(nil).AddDeletes(
						builder.LowerBoundValues(bound).UpperBoundValues(bound).Build(),
					)
					require.NoError(t, delta.Commit(ctx))
					_, commitErr := peerTx.Commit(ctx)
					require.NoError(t, commitErr)
				}
			}

			tx, err := planned.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      3,
			})
			require.NoError(t, err)
			require.Len(t, result.CompletedGroups, 2)
			require.Equal(t, "absorbed-group-0", result.CompletedGroups[0].PartitionKey)
			require.Equal(t, "absorbed-group-2", result.CompletedGroups[1].PartitionKey)
			require.Len(t, result.FailedGroups, 1)
			require.Equal(t, "absorbed-group-1", result.FailedGroups[0].PartitionKey)
			require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
			require.Nil(t, cat.beforeCommit)
		})

		t.Run("peer branch creation checked before max failed commits exit", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0)
			peerDelete := cat.beforeCommit
			cat.beforeCommit = func() {
				peerDelete()
				cat.beforeCommit = func() {
					latest, loadErr := cat.LoadTable(ctx, planned.Identifier())
					require.NoError(t, loadErr)
					appendRowsOnRef(t, latest, "compaction", 5)
				}
			}

			tx, err := planned.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
				PartialProgress:  true,
				MaxCommits:       2,
				MaxFailedCommits: 1,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorContains(t, err, "created concurrently")
			require.Empty(t, result.CompletedGroups)
			require.Len(t, result.FailedGroups, 2)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
		})

		t.Run("peer deletes then recreates branch during commit retry is not swallowed", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil

			createTx := planned.NewTransaction()
			require.NoError(t, createTx.ReplaceBranchFromRef("compaction", table.MainBranch))
			withBranch, err := createTx.Commit(ctx)
			require.NoError(t, err)
			snapID := withBranch.CurrentSnapshot().SnapshotID

			wrapper := &loadHookCatalog{concurrentTestCatalog: cat}
			tbl, err := wrapper.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)

			cat.beforeCommit = func() {
				_, _, removeErr := cat.CommitTable(ctx, planned.Identifier(), nil, []table.Update{
					table.NewRemoveSnapshotRefUpdate("compaction"),
				})
				require.NoError(t, removeErr)
				// Recreate the branch immediately after groupTxn.Commit's retry refresh observes deletion.
				wrapper.afterLoad = func() {
					_, _, recreateErr := cat.CommitTable(ctx, planned.Identifier(), nil, []table.Update{
						table.NewSetSnapshotRefUpdate("compaction", snapID, table.BranchRef, 0, 0, 0),
					})
					require.NoError(t, recreateErr)
				}
			}

			tx, err := tbl.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      1,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.ErrorIs(t, err, table.ErrCommitFailed)
			require.Empty(t, result.CompletedGroups)
			require.Len(t, result.FailedGroups, 1)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
		})

		t.Run("peer replaces branch with tag during commit marks parent unusable", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil

			createTx := planned.NewTransaction()
			require.NoError(t, createTx.ReplaceBranchFromRef("compaction", table.MainBranch))
			withBranch, err := createTx.Commit(ctx)
			require.NoError(t, err)
			snapID := withBranch.CurrentSnapshot().SnapshotID

			cat.beforeCommit = func() {
				_, _, tagErr := cat.CommitTable(ctx, planned.Identifier(), nil, []table.Update{
					table.NewRemoveSnapshotRefUpdate("compaction"),
					table.NewSetSnapshotRefUpdate("compaction", snapID, table.TagRef, 0, 0, 0),
				})
				require.NoError(t, tagErr)
			}

			tx, err := withBranch.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      1,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.Empty(t, result.CompletedGroups)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
		})

		t.Run("over-limit refresh error on target branch preserves batch conflict error", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0, 1)
			peerDelete := cat.beforeCommit
			cat.beforeCommit = nil
			peerDelete()

			wrapper := &loadHookCatalog{concurrentTestCatalog: cat}
			tbl, err := wrapper.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)
			refreshSentinel := errors.New("catalog unavailable")
			// Batch 1 preflight fails and refreshes (1st load); batch 2 preflight hits MaxFailedCommits and fails refresh (2nd load).
			wrapper.afterLoad = func() { wrapper.loadErr = refreshSentinel }

			tx, err := tbl.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
				PartialProgress:  true,
				MaxCommits:       2,
				MaxFailedCommits: 1,
			})
			require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
			require.ErrorContains(t, err, "maximum failed commits reached")
			require.ErrorIs(t, err, refreshSentinel)
			require.Empty(t, result.CompletedGroups)
			require.Len(t, result.FailedGroups, 2)
		})

		t.Run("transient refresh error after concurrent branch creation preserves unusable state", func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)

			wrapper := &loadHookCatalog{concurrentTestCatalog: cat}
			tbl, err := wrapper.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)
			refreshSentinel := errors.New("catalog unavailable")

			cat.beforeCommit = func() {
				appendRowsOnRef(t, planned, "compaction", 5)
				// Fail the parent refresh after groupTxn.Commit's retry refresh observes concurrent creation.
				wrapper.afterLoad = func() { wrapper.loadErr = refreshSentinel }
			}

			tx, err := tbl.NewTransactionOnBranch("compaction")
			require.NoError(t, err)
			result, err := tx.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{
				PartialProgress: true,
				MaxCommits:      1,
			})
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			require.ErrorIs(t, err, refreshSentinel)
			require.Empty(t, result.CompletedGroups)
			require.Len(t, result.FailedGroups, 1)

			_, commitErr := tx.Commit(ctx)
			require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
		})
	})

	t.Run("end-to-end noReplay compaction resume rejects main advance", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, _, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0)
		// Apply the position delete BEFORE planning so compaction absorbs and removes it (setting noReplay=true).
		peerDelete := cat.beforeCommit
		cat.beforeCommit = nil
		peerDelete()
		withDelete, err := cat.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		tasks, err := withDelete.Scan().PlanFiles(ctx)
		require.NoError(t, err)
		require.Len(t, tasks, 2)

		const branch = "compaction"
		tx, err := withDelete.NewTransactionOnBranch(branch)
		require.NoError(t, err)
		_, err = tx.RewriteDataFiles(ctx, []table.CompactionTaskGroup{{Tasks: tasks}}, table.RewriteDataFilesOptions{})
		require.NoError(t, err)

		cat.beforeCommit = func() { appendRows(t, withDelete, `[{"id": 5, "data": "c"}]`) }
		_, err = tx.Commit(ctx)
		require.ErrorIs(t, err, table.ErrCommitFailed)
		require.NotErrorIs(t, err, table.ErrTransactionUnusable)

		_, err = tx.Commit(ctx)
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		require.ErrorIs(t, err, table.ErrCommitFailed)
		latest, err := cat.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		require.Nil(t, latest.SnapshotByName(branch))
	})
}

func TestCompactionOnExplicitNewBranchAllowsMainAppend(t *testing.T) {
	ctx := t.Context()
	tbl, cat := newConcurrentRewriteTestTable(t)
	tbl = appendRows(t, tbl, `[{"id":1}]`)
	tbl = appendRowsOnRef(t, tbl, "source", 2, 3)

	scan, err := tbl.Scan().UseRef("source")
	require.NoError(t, err)
	defer scan.Close()
	tasks, err := scan.PlanFiles(ctx)
	require.NoError(t, err)

	tx, err := tbl.NewTransactionOnBranch("compacted")
	require.NoError(t, err)
	require.NoError(t, tx.ReplaceBranchFromRef("compacted", "source"))
	_, err = tx.RewriteDataFiles(ctx, []table.CompactionTaskGroup{{Tasks: tasks}}, table.RewriteDataFilesOptions{})
	require.NoError(t, err)

	cat.beforeCommit = func() { appendRows(t, tbl, `[{"id":4}]`) }
	committed, err := tx.Commit(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{1, 4}, scanIDs(t, committed))
	require.ElementsMatch(t, []int64{1, 2, 3}, idsOnRef(t, committed, "compacted"))
	require.Equal(t, committed.SnapshotByName("source").SnapshotID, *committed.SnapshotByName("compacted").ParentSnapshotID)
}

func TestRejectedCompactionDoesNotPinNewBranch(t *testing.T) {
	tbl, cat := newConcurrentRewriteTestTable(t)
	tbl = appendRows(t, tbl, `[{"id":1}]`)
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	tx, err := tbl.NewTransactionOnBranch("compaction")
	require.NoError(t, err)
	file := tasks[0].File
	err = tx.NewRewrite(nil).DeleteFile(file).AddFile(file).Commit(t.Context())
	require.ErrorContains(t, err, "already referenced by table")
	require.NoError(t, tx.SetProperties(iceberg.Properties{"test.property": "updated"}))
	cat.beforeCommit = func() {
		appendRows(t, tbl, `[{"id":2}]`)
	}
	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	require.Equal(t, "updated", committed.Properties()["test.property"])
	require.ElementsMatch(t, []int64{1, 2}, scanIDs(t, committed))
}

type loadHookCatalog struct {
	*concurrentTestCatalog
	loadErr   error
	afterLoad func()
}

func (c *loadHookCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	if c.loadErr != nil {
		err := c.loadErr
		c.loadErr = nil

		return nil, err
	}
	tbl, err := c.concurrentTestCatalog.LoadTable(ctx, ident)
	if err != nil {
		return nil, err
	}
	if c.afterLoad != nil {
		hook := c.afterLoad
		c.afterLoad = nil
		hook()
	}

	return table.New(ident, tbl.Metadata(), tbl.MetadataLocation(), c.fsF, c), nil
}

type compactionHistoryCatalog struct {
	*concurrentTestCatalog
	loads         int
	fullLoads     int
	fullLoadErr   error
	afterFullLoad func()
}

func (c *compactionHistoryCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	c.loads++
	full, err := c.concurrentTestCatalog.LoadTable(ctx, ident)
	if err != nil {
		return nil, err
	}
	var remove []int64
	for _, snap := range full.Metadata().Snapshots() {
		if snap.SnapshotID != full.CurrentSnapshot().SnapshotID {
			remove = append(remove, snap.SnapshotID)
		}
	}
	limited, err := table.UpdateTableMetadata(full.Metadata(), []table.Update{table.NewRemoveSnapshotsUpdate(remove, false)}, "")
	if err != nil {
		return nil, err
	}

	return table.New(ident, limited, full.MetadataLocation(), c.fsF, c, table.WithSnapshotHistoryLimitedToRefs(true)), nil
}

func (c *compactionHistoryCatalog) LoadTableWithFullSnapshotHistory(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	c.fullLoads++
	if c.fullLoadErr != nil {
		err := c.fullLoadErr
		c.fullLoadErr = nil

		return nil, err
	}
	tbl, err := c.concurrentTestCatalog.LoadTable(ctx, ident)
	if err == nil && c.afterFullLoad != nil {
		hook := c.afterFullLoad
		c.afterFullLoad = nil
		hook()
	}

	return tbl, err
}

func TestCompactionValidatesAgainstFullHistoryFromRefsOnlyTable(t *testing.T) {
	for _, mode := range []string{"atomic", "partial", "distributed"} {
		for _, withDelete := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/delete=%t", mode, withDelete), func(t *testing.T) {
				planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2, 0)
				peerDelete := cat.beforeCommit
				cat.beforeCommit = nil
				if withDelete {
					peerDelete()
				} else {
					appendRows(t, planned, `[{"id":7}]`)
				}
				latest, err := cat.LoadTable(t.Context(), planned.Identifier())
				require.NoError(t, err)
				appendRows(t, latest, `[{"id":8}]`)

				catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
				limited, err := catalog.LoadTable(t.Context(), planned.Identifier())
				require.NoError(t, err)
				require.Len(t, limited.Metadata().Snapshots(), 1)
				tx := limited.NewTransaction()
				switch mode {
				case "partial":
					result, err := tx.RewriteDataFiles(t.Context(), groups[:1],
						table.RewriteDataFilesOptions{PartialProgress: true})
					require.NoError(t, err)
					if withDelete {
						require.Len(t, result.FailedGroups, 1)
						require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrConflictingDeleteFiles)
					} else {
						require.Len(t, result.CompletedGroups, 1)
					}
				default:
					if mode == "distributed" {
						result, workerErr := table.ExecuteCompactionGroup(t.Context(), limited, groups[0])
						require.NoError(t, workerErr)
						err = tx.NewRewrite(nil).ApplyResult(result).Commit(t.Context())
					} else {
						_, err = tx.RewriteDataFiles(t.Context(), groups[:1], table.RewriteDataFilesOptions{})
					}
					if withDelete {
						require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
					} else {
						require.NoError(t, err)
						_, err = tx.Commit(t.Context())
						require.NoError(t, err)
					}
				}
				require.Equal(t, 1, catalog.fullLoads)
			})
		}
	}
}

func TestCompactionRetryLoadsFullHistoryFromRefsOnlyTable(t *testing.T) {
	planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
	cat.beforeCommit = func() {
		latest := appendRows(t, planned, `[{"id":5}]`)
		appendRows(t, latest, `[{"id":6}]`)
	}
	catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
	limited, err := catalog.LoadTable(t.Context(), planned.Identifier())
	require.NoError(t, err)
	result, err := limited.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, catalog.fullLoads)
	require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6}, scanIDs(t, result.Table))
}

func TestCopyOnWriteDeleteRetryUsesCatalogSnapshotMode(t *testing.T) {
	ctx := t.Context()
	tbl, cat := newConcurrentRewriteTestTable(t)
	tbl = appendRows(t, tbl, `[{"id":1},{"id":2}]`)
	catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
	limited, err := catalog.LoadTable(ctx, tbl.Identifier())
	require.NoError(t, err)
	tx := limited.NewTransaction()
	require.NoError(t, tx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil))
	appendRows(t, tbl, `[{"id":3}]`)
	attempts := cat.attempts.Load()

	committed, err := tx.Commit(ctx)
	require.NoError(t, err)
	require.Equal(t, attempts+2, cat.attempts.Load())
	require.Zero(t, catalog.fullLoads)
	require.ElementsMatch(t, []int64{2, 3}, scanIDs(t, committed))
}

func TestCompactionRetriesFromNewMetadataRevision(t *testing.T) {
	for _, mode := range []string{"atomic", "partial", "distributed"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
			cat.beforeCommit = nil
			cat.advanceMetadataLocation = true
			latest := appendRows(t, planned, `[{"id":5}]`)
			latest = appendRows(t, latest, `[{"id":6}]`)

			catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
			limited, err := catalog.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)
			require.Len(t, limited.Metadata().Snapshots(), 1)
			tx := limited.NewTransaction()
			peer := appendRows(t, latest, `[{"id":7}]`)
			require.NotEqual(t, limited.MetadataLocation(), peer.MetadataLocation())
			attempts := cat.attempts.Load()

			var rewriteErr error
			switch mode {
			case "partial":
				result, err := tx.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{PartialProgress: true})
				require.NoError(t, err)
				require.Empty(t, result.CompletedGroups)
				require.Len(t, result.FailedGroups, 1)
				rewriteErr = result.FailedGroups[0].Err
			case "distributed":
				result, err := table.ExecuteCompactionGroup(ctx, limited, groups[0])
				require.NoError(t, err)
				rewriteErr = tx.NewRewrite(nil).ApplyResult(result).Commit(ctx)
			default:
				_, rewriteErr = tx.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{})
			}
			require.ErrorIs(t, rewriteErr, table.ErrCommitFailed)
			require.NotErrorIs(t, rewriteErr, table.ErrInvalidOperation)
			require.ErrorContains(t, rewriteErr, "metadata revision")
			require.Equal(t, 1, catalog.fullLoads)
			require.Equal(t, attempts, cat.attempts.Load())

			refreshed, err := catalog.LoadTable(ctx, planned.Identifier())
			require.NoError(t, err)
			result, err := refreshed.RewriteDataFiles(ctx, groups[:1], table.RewriteDataFilesOptions{})
			require.NoError(t, err)
			require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6, 7}, scanIDs(t, result.Table))
		})
	}
}

func TestCompactionPartialProgressRefreshesAfterPreflightFailure(t *testing.T) {
	t.Run("unrelated peer append refreshes base for remaining batches", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		latest := appendRows(t, planned, `[{"id": 7, "data": "c"}]`)
		latest = appendRows(t, latest, `[{"id": 8, "data": "d"}]`)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		require.Len(t, limited.Metadata().Snapshots(), 1)
		_ = appendRows(t, latest, `[{"id": 9, "data": "e"}]`)

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.NoError(t, err)
		require.Len(t, result.FailedGroups, 1)
		require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrCommitFailed)
		require.ErrorContains(t, result.FailedGroups[0].Err, "metadata revision")
		require.Len(t, result.CompletedGroups, 2)
		require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}, scanIDs(t, result.Table))
	})

	t.Run("refresh preserves planning snapshot and rejects earlier delete", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3, 1)
		peerDelete := cat.beforeCommit
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		peerDelete()
		afterDelete, err := cat.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		latest := appendRows(t, afterDelete, `[{"id": 7, "data": "c"}]`)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		require.Len(t, limited.Metadata().Snapshots(), 1)
		_ = appendRows(t, latest, `[{"id": 8, "data": "d"}]`)

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.NoError(t, err)
		require.Len(t, result.FailedGroups, 2)
		require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrCommitFailed)
		require.ErrorContains(t, result.FailedGroups[0].Err, "metadata revision")
		require.ErrorIs(t, result.FailedGroups[1].Err, table.ErrConflictingDeleteFiles)
		require.Len(t, result.CompletedGroups, 1)
		require.ElementsMatch(t, []int64{1, 2, 4, 5, 6, 7, 8}, scanIDs(t, result.Table))
	})

	t.Run("busy catalog peer commit right after refresh still commits remaining batches", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		latest := appendRows(t, planned, `[{"id": 7, "data": "c"}]`)
		latest = appendRows(t, latest, `[{"id": 8, "data": "d"}]`)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		afterPeer := appendRows(t, latest, `[{"id": 9, "data": "e"}]`)
		loadsBefore := catalog.loads

		// After batch 1's failed preflight triggers refreshPartialRewriteBase (2nd fullLoad),
		// immediately commit another peer append so any 2-RPC LoadTable+LoadFull TOCTOU window fails.
		catalog.afterFullLoad = func() {
			catalog.afterFullLoad = func() {
				_ = appendRows(t, afterPeer, `[{"id": 10, "data": "f"}]`)
			}
		}

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.NoError(t, err)
		require.Len(t, result.FailedGroups, 1)
		require.Len(t, result.CompletedGroups, 2)
		require.Equal(t, loadsBefore, catalog.loads, "refs-only refresh must load full history directly without LoadTable")
		require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, scanIDs(t, result.Table))
	})

	t.Run("repeated refreshes retain full snapshot history across retries", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3, 1)
		peerDelete := cat.beforeCommit
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		peerDelete()
		afterDelete, err := cat.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		latest := appendRows(t, afterDelete, `[{"id": 7, "data": "c"}]`)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		afterPeer := appendRows(t, latest, `[{"id": 8, "data": "d"}]`)
		loadsBefore := catalog.loads

		// Force a commit retry on batch 3 after two full-history refreshes (batch 1
		// refs-only preflight failure + batch 2 conflicting-delete preflight failure).
		cat.beforeCommit = func() { _ = appendRows(t, afterPeer, `[{"id": 9, "data": "e"}]`) }

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.NoError(t, err)
		require.Len(t, result.FailedGroups, 2)
		require.ErrorIs(t, result.FailedGroups[1].Err, table.ErrConflictingDeleteFiles)
		require.Len(t, result.CompletedGroups, 1)
		require.Equal(t, loadsBefore, catalog.loads, "repeated refreshes and commit retries must stay on LoadTableWithFullSnapshotHistory")
		require.GreaterOrEqual(t, catalog.fullLoads, 4)
		require.ElementsMatch(t, []int64{1, 2, 4, 5, 6, 7, 8, 9}, scanIDs(t, result.Table))
	})

	t.Run("max failed commits stops without extra refresh", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3, 1)
		peerDelete := cat.beforeCommit
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		peerDelete()
		afterDelete, err := cat.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		latest := appendRows(t, afterDelete, `[{"id": 7, "data": "c"}]`)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		_ = appendRows(t, latest, `[{"id": 8, "data": "d"}]`)
		loadsBefore := catalog.loads

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress:  true,
			MaxCommits:       3,
			MaxFailedCommits: 1,
		})
		require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
		require.ErrorContains(t, err, "maximum failed commits reached")
		require.Len(t, result.FailedGroups, 2)
		require.Empty(t, result.CompletedGroups)
		require.Equal(t, loadsBefore, catalog.loads, "must not issue extra ordinary LoadTable after max failures")
		require.Equal(t, 2, catalog.fullLoads, "1 failed preflight load + 1 refresh load; none after hitting MaxFailedCommits")
	})

	t.Run("refresh error after preflight failure stops and preserves failed batch", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		latest := appendRows(t, planned, `[{"id": 7, "data": "c"}]`)
		latest = appendRows(t, latest, `[{"id": 8, "data": "d"}]`)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		_ = appendRows(t, latest, `[{"id": 9, "data": "e"}]`)

		refreshSentinel := errors.New("catalog unavailable")
		catalog.afterFullLoad = func() { catalog.fullLoadErr = refreshSentinel }

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.ErrorIs(t, err, refreshSentinel)
		require.Len(t, result.FailedGroups, 1)
		require.Empty(t, result.CompletedGroups)
	})

	t.Run("table UUID replacement during refresh marks parent unusable", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		latest := appendRows(t, planned, `[{"id": 7, "data": "c"}]`)
		latest = appendRows(t, latest, `[{"id": 8, "data": "d"}]`)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		_ = appendRows(t, latest, `[{"id": 9, "data": "e"}]`)

		catalog.afterFullLoad = func() {
			_, _, replaceErr := cat.CommitTable(ctx, planned.Identifier(), nil, []table.Update{
				table.NewAssignUUIDUpdate(uuid.New()),
			})
			require.NoError(t, replaceErr)
		}

		tx := limited.NewTransaction()
		result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		require.ErrorIs(t, err, table.ErrInvalidMetadata)
		require.NotErrorIs(t, err, table.ErrCommitFailed)
		require.Len(t, result.FailedGroups, 1)
		require.Empty(t, result.CompletedGroups)

		_, commitErr := tx.Commit(ctx)
		require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
	})

	t.Run("table UUID replacement during refs-only preflight marks parent unusable", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		latest := appendRows(t, planned, `[{"id": 7, "data": "c"}]`)
		_ = appendRows(t, latest, `[{"id": 8, "data": "d"}]`)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)

		_, _, err = cat.CommitTable(ctx, planned.Identifier(), nil, []table.Update{
			table.NewAssignUUIDUpdate(uuid.New()),
		})
		require.NoError(t, err)

		tx := limited.NewTransaction()
		result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		require.ErrorIs(t, err, table.ErrInvalidMetadata)
		require.NotErrorIs(t, err, table.ErrCommitFailed)
		require.Empty(t, result.FailedGroups)
		require.Empty(t, result.CompletedGroups)

		_, commitErr := tx.Commit(ctx)
		require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
	})

	t.Run("peer deletes main on batch commit failure with retries disabled stops and marks parent unusable", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
		cat.beforeCommit = nil

		cfgTx := planned.NewTransaction()
		require.NoError(t, cfgTx.SetProperties(iceberg.Properties{table.CommitNumRetriesKey: "0"}))
		noRetries, err := cfgTx.Commit(ctx)
		require.NoError(t, err)

		cat.beforeCommit = func() {
			_, _, removeErr := cat.CommitTable(ctx, planned.Identifier(), nil, []table.Update{
				table.NewRemoveSnapshotRefUpdate(table.MainBranch),
			})
			require.NoError(t, removeErr)
		}
		attemptsBefore := cat.attempts.Load()

		tx := noRetries.NewTransaction()
		result, err := tx.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      2,
		})
		require.ErrorIs(t, err, table.ErrTransactionUnusable)
		require.ErrorIs(t, err, table.ErrCommitFailed)
		require.ErrorContains(t, err, "deleted concurrently")
		require.Empty(t, result.CompletedGroups)
		require.Len(t, result.FailedGroups, 1)
		require.Equal(t, attemptsBefore+2, cat.attempts.Load(), "must stop before attempting batch 2")

		_, commitErr := tx.Commit(ctx)
		require.ErrorIs(t, commitErr, table.ErrTransactionUnusable)
	})

	t.Run("peer-assigned v3 row IDs across preflight refresh allow remaining batches", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		v2Latest := appendRows(t, planned, `[{"id": 7, "data": "c"}]`)
		v2Latest = appendRows(t, v2Latest, `[{"id": 8, "data": "d"}]`)
		upTx := v2Latest.NewTransaction()
		require.NoError(t, upTx.UpgradeFormatVersion(3))
		v3Ready, err := upTx.Commit(ctx)
		require.NoError(t, err)
		require.Nil(t, v3Ready.CurrentSnapshot().FirstRowID)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		peerV3 := appendRows(t, v3Ready, `[{"id": 9, "data": "e"}]`)
		require.NotNil(t, peerV3.CurrentSnapshot().FirstRowID)
		wantRowIDs := readRowIDsByID(t, ctx, peerV3)
		wantLastUpdatedSeq := readLineageColumnByID(t, ctx, peerV3, iceberg.LastUpdatedSequenceNumberColumnName)

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.NoError(t, err)
		require.Len(t, result.FailedGroups, 1)
		require.Len(t, result.CompletedGroups, 2)
		require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}, scanIDs(t, result.Table))
		require.Equal(t, wantRowIDs, readRowIDsByID(t, ctx, result.Table))
		require.Equal(t, wantLastUpdatedSeq, readLineageColumnByID(t, ctx, result.Table, iceberg.LastUpdatedSequenceNumberColumnName))
	})

	t.Run("v2-planned groups on initially v3 refs-only table preserve row lineage after preflight refresh", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		upTx := planned.NewTransaction()
		require.NoError(t, upTx.UpgradeFormatVersion(3))
		v3Ready, err := upTx.Commit(ctx)
		require.NoError(t, err)
		v3Assigned := appendRows(t, v3Ready, `[{"id": 7, "data": "c"}]`)
		v3Assigned = appendRows(t, v3Assigned, `[{"id": 8, "data": "d"}]`)
		require.NotNil(t, v3Assigned.CurrentSnapshot().FirstRowID)

		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		require.Len(t, limited.Metadata().Snapshots(), 1)
		require.NotNil(t, limited.CurrentSnapshot().FirstRowID)

		peerV3 := appendRows(t, v3Assigned, `[{"id": 9, "data": "e"}]`)
		require.NotNil(t, peerV3.CurrentSnapshot().FirstRowID)
		wantRowIDs := readRowIDsByID(t, ctx, peerV3)
		wantLastUpdatedSeq := readLineageColumnByID(t, ctx, peerV3, iceberg.LastUpdatedSequenceNumberColumnName)

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.NoError(t, err)
		require.Len(t, result.FailedGroups, 1)
		require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrCommitFailed)
		require.ErrorContains(t, result.FailedGroups[0].Err, "metadata revision")
		require.Len(t, result.CompletedGroups, 2)
		require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}, scanIDs(t, result.Table))
		require.Equal(t, wantRowIDs, readRowIDsByID(t, ctx, result.Table))
		require.Equal(t, wantLastUpdatedSeq, readLineageColumnByID(t, ctx, result.Table, iceberg.LastUpdatedSequenceNumberColumnName))
	})

	t.Run("v3-planned groups with missing task first row ID still fail after preflight refresh", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedDeletionVector, 3)
		cat.beforeCommit = nil
		cat.advanceMetadataLocation = true
		require.NotNil(t, planned.CurrentSnapshot().FirstRowID)
		for i := 1; i < len(groups); i++ {
			for j := range groups[i].Tasks {
				groups[i].Tasks[j].FirstRowID = nil
			}
		}

		latest := appendRows(t, planned, `[{"id": 7, "data": "c"}]`)
		latest = appendRows(t, latest, `[{"id": 8, "data": "d"}]`)
		catalog := &compactionHistoryCatalog{concurrentTestCatalog: cat}
		limited, err := catalog.LoadTable(ctx, planned.Identifier())
		require.NoError(t, err)
		require.Len(t, limited.Metadata().Snapshots(), 1)
		_ = appendRows(t, latest, `[{"id": 9, "data": "e"}]`)

		result, err := limited.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		require.ErrorContains(t, err, "first row ID")
		require.Len(t, result.FailedGroups, 1)
		require.Empty(t, result.CompletedGroups)
	})

	t.Run("peer-assigned v3 row IDs during batch commit allow remaining batches", func(t *testing.T) {
		ctx := t.Context()
		planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 3)
		cat.beforeCommit = nil
		upTx := planned.NewTransaction()
		require.NoError(t, upTx.UpgradeFormatVersion(3))
		v3Ready, err := upTx.Commit(ctx)
		require.NoError(t, err)
		require.Nil(t, v3Ready.CurrentSnapshot().FirstRowID)

		var wantRowIDs, wantLastUpdatedSeq map[int64]int64
		cat.beforeCommit = func() {
			peerV3 := appendRows(t, v3Ready, `[{"id": 7, "data": "c"}]`)
			require.NotNil(t, peerV3.CurrentSnapshot().FirstRowID)
			wantRowIDs = readRowIDsByID(t, ctx, peerV3)
			wantLastUpdatedSeq = readLineageColumnByID(t, ctx, peerV3, iceberg.LastUpdatedSequenceNumberColumnName)
		}

		result, err := v3Ready.RewriteDataFiles(ctx, groups, table.RewriteDataFilesOptions{
			PartialProgress: true,
			MaxCommits:      3,
		})
		require.NoError(t, err)
		require.Len(t, result.FailedGroups, 1)
		require.ErrorIs(t, result.FailedGroups[0].Err, table.ErrCommitFailed)
		require.ErrorContains(t, result.FailedGroups[0].Err, "assigned v3 row IDs")
		require.Len(t, result.CompletedGroups, 2)
		require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6, 7}, scanIDs(t, result.Table))
		require.Equal(t, wantRowIDs, readRowIDsByID(t, ctx, result.Table))
		require.Equal(t, wantLastUpdatedSeq, readLineageColumnByID(t, ctx, result.Table, iceberg.LastUpdatedSequenceNumberColumnName))
	})
}

func TestCompactionPlanningSnapshotOnTargetBranch(t *testing.T) {
	planned, cat, groups, _ := newAbsorbedDeleteFixture(t, absorbedPositionDelete, 2)
	cat.beforeCommit = nil
	branch := appendRowsOnRef(t, planned, "compaction", 5, 6)
	latest := appendRowsOnRef(t, branch, table.MainBranch, 7, 8)
	branchID := latest.SnapshotByName("compaction").SnapshotID

	tx, err := latest.NewTransactionOnBranch("compaction")
	require.NoError(t, err)
	_, err = tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{})
	require.NoError(t, err)
	compacted, err := tx.Commit(t.Context())
	require.NoError(t, err)
	snapshot := compacted.SnapshotByName("compaction")
	require.Equal(t, table.OpReplace, snapshot.Summary.Operation)
	require.Equal(t, &branchID, snapshot.ParentSnapshotID)
	require.Equal(t, []int64{1, 2, 3, 4, 5, 6}, idsOnRef(t, compacted, "compaction"))
	require.Equal(t, []int64{1, 2, 3, 4, 7, 8}, idsOnRef(t, compacted, table.MainBranch))

	// Main's head is a sibling of the target branch despite sharing the data file.
	scan := compacted.Scan()
	tasks, err := scan.PlanFiles(t.Context())
	require.NoError(t, err)
	tx, err = compacted.NewTransactionOnBranch("compaction")
	require.NoError(t, err)
	_, err = tx.RewriteDataFiles(t.Context(), []table.CompactionTaskGroup{{Tasks: tasks}}, table.RewriteDataFilesOptions{})
	require.ErrorIs(t, err, table.ErrCommitDiverged)
}

type absorbedDeleteKind int

const (
	absorbedPositionDelete absorbedDeleteKind = iota
	absorbedDeletionVector
)

// newAbsorbedDeleteFixture writes n two-row data files, each committed on its
// own, and returns one compaction group per file in path order. Before the
// rewrite's first catalog commit, a peer commits one delete of row 0 for each
// data file index in deleteTargets: a file-scoped position delete, or, on a v3
// table, a deletion vector. Index 0's batch commits first, so targets must be
// greater than 0 to be absorbed by an earlier batch. The returned paths are
// the peer's delete files.
func newAbsorbedDeleteFixture(t *testing.T, kind absorbedDeleteKind, n int, deleteTargets ...int) (*table.Table, *concurrentTestCatalog, []table.CompactionTaskGroup, []string) {
	t.Helper()
	version := 2
	if kind == absorbedDeletionVector {
		version = 3
	}
	tbl, cat := newConcurrentRewriteTestTableVersion(t, version)
	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	paths := make([]string, n)
	for i := range paths {
		paths[i] = tbl.Location() + fmt.Sprintf("/data/absorbed-%d.parquet", i)
		writeParquetFile(t, paths[i], arrowSc, fmt.Sprintf(
			`[{"id": %d, "data": "a"}, {"id": %d, "data": "b"}]`, i*2+1, i*2+2))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{paths[i]}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, n)
	taskByPath := make(map[string]table.FileScanTask, len(tasks))
	for _, task := range tasks {
		taskByPath[task.File.FilePath()] = task
	}
	groups := make([]table.CompactionTaskGroup, 0, n)
	for i, path := range paths {
		task := taskByPath[path]
		groups = append(groups, table.CompactionTaskGroup{
			PartitionKey:   fmt.Sprintf("absorbed-group-%d", i),
			Tasks:          []table.FileScanTask{task},
			TotalSizeBytes: task.File.FileSizeBytes(),
		})
	}

	deletePaths := make([]string, len(deleteTargets))
	for i, target := range deleteTargets {
		ext := "parquet"
		if kind == absorbedDeletionVector {
			ext = "puffin"
		}
		deletePaths[i] = tbl.Location() + fmt.Sprintf("/data/absorbed-peer-delete-%d.%s", target, ext)
	}
	cat.beforeCommit = func() {
		peer, err := cat.LoadTable(t.Context(), tbl.Identifier())
		require.NoError(t, err)
		peerTx := peer.NewTransaction()
		delta := peerTx.NewRowDelta(nil)
		for i, target := range deleteTargets {
			if kind == absorbedDeletionVector {
				// A DV names its data file in referenced_data_file, so the
				// earlier batch's validator ignores it.
				w := dv.NewDVWriter(iceio.LocalFS{}, unpartitionedSpecByID)
				require.NoError(t, w.Add(paths[target], []int64{0}, 0, nil))
				dvFiles, err := w.Flush(t.Context(), deletePaths[i])
				require.NoError(t, err)
				delta = delta.AddDeletes(dvFiles...)

				continue
			}

			// Equal file_path bounds make the delete file-scoped, so the
			// earlier batch's validator ignores it.
			writeParquetFile(t, deletePaths[i], table.PositionalDeleteArrowSchema,
				fmt.Sprintf(`[{"file_path": "%s", "pos": 0}]`, paths[target]))
			builder, err := iceberg.NewDataFileBuilder(
				*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
				deletePaths[i], iceberg.ParquetFile, nil, nil, nil, 1, 128)
			require.NoError(t, err)
			bound := map[int][]byte{iceberg.DeleteFilePathFieldID: []byte(paths[target])}
			delta = delta.AddDeletes(builder.LowerBoundValues(bound).UpperBoundValues(bound).Build())
		}
		require.NoError(t, delta.Commit(t.Context()))
		_, err = peerTx.Commit(t.Context())
		require.NoError(t, err)
	}

	return tbl, cat, groups, deletePaths
}

func TestRewriteDataFiles_PartialProgressCleansOutputsBeforeCommit(t *testing.T) {
	tbl, _ := newPartialProgressTestTable(t)
	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 2 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/precommit-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc, fmt.Sprintf(
			`[{"id": %d, "data": "row"}]`, i+1))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	groups := []table.CompactionTaskGroup{
		{PartitionKey: "precommit-0", Tasks: []table.FileScanTask{tasks[0]}, TotalSizeBytes: tasks[0].File.FileSizeBytes()},
		{PartitionKey: "precommit-1", Tasks: []table.FileScanTask{tasks[1]}, TotalSizeBytes: tasks[1].File.FileSizeBytes()},
	}

	// The first group writes an output before the second group fails while
	// reading its source. Both groups are in one batch, so the output from the
	// first group must be removed before the rewrite returns the read error.
	missingPath := tasks[1].File.FilePath()
	require.NoError(t, os.Remove(missingPath))
	expectedFiles := parquetFiles(t, tbl.Location())

	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true,
		MaxCommits:      1,
	})
	require.Error(t, err)
	require.NotNil(t, result)
	assert.Empty(t, result.CompletedGroups)
	assert.ElementsMatch(t, expectedFiles, parquetFiles(t, tbl.Location()),
		"outputs from groups written before a pre-commit failure must be removed")
}

func parquetFiles(t *testing.T, location string) []string {
	t.Helper()

	paths, err := filepath.Glob(filepath.Join(location, "data", "*.parquet"))
	require.NoError(t, err)

	return paths
}

func newPartialProgressPartitionedTable(t *testing.T) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "data",
	})
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	cat := &partialProgressCatalog{metadata: meta}

	return table.New(
		table.Identifier{"db", "partial_progress_branch_test"},
		meta, location+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		cat,
	)
}

func addPartitionedRowsOnRef(t *testing.T, tbl *table.Table, ref, name, partition string, ids ...int64) *table.Table {
	t.Helper()

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	rows := make([]string, len(ids))
	for i, id := range ids {
		rows[i] = fmt.Sprintf(`{"id": %d, "data": "%s"}`, id, partition)
	}
	dataPath := tbl.Location() + "/data/" + name + ".parquet"
	writeParquetFile(t, dataPath, arrowSc, "["+strings.Join(rows, ",")+"]")
	info, err := os.Stat(dataPath)
	require.NoError(t, err)

	txn, err := tbl.NewTransactionOnBranch(ref)
	require.NoError(t, err)
	builder, err := iceberg.NewDataFileBuilder(
		tbl.Spec(), iceberg.EntryContentData, dataPath, iceberg.ParquetFile,
		map[int]any{1000: partition}, nil, nil, int64(len(ids)), info.Size())
	require.NoError(t, err)
	require.NoError(t, txn.AddDataFiles(t.Context(), []iceberg.DataFile{builder.Build()}, nil))
	committed, err := txn.Commit(t.Context())
	require.NoError(t, err)

	return committed
}

func TestRewriteDataFiles_PartialProgressUsesTargetBranchSnapshot(t *testing.T) {
	const branch = "feature"
	tbl := newPartialProgressPartitionedTable(t)
	tbl = addPartitionedRowsOnRef(t, tbl, table.MainBranch, "main-0", "main", 1, 2)
	tbl = addPartitionedRowsOnRef(t, tbl, branch, "branch-0", "branch", 3, 4)
	tbl = addPartitionedRowsOnRef(t, tbl, table.MainBranch, "main-1", "main", 5, 6)
	tbl = addPartitionedRowsOnRef(t, tbl, branch, "branch-1", "branch", 7, 8)

	mainPaths, _ := liveFilesOnRef(t, tbl, table.MainBranch)
	branchPaths, _ := liveFilesOnRef(t, tbl, branch)
	mainPathSet := make(map[string]struct{}, len(mainPaths))
	for _, path := range mainPaths {
		mainPathSet[path] = struct{}{}
	}
	branchOnly := make([]string, 0, 2)
	for _, path := range branchPaths {
		if _, ok := mainPathSet[path]; !ok {
			branchOnly = append(branchOnly, path)
		}
	}
	require.Len(t, branchOnly, 2)

	posDelPath := tbl.Location() + "/data/branch-position-delete.parquet"
	writeParquetFile(t, posDelPath, table.PositionalDeleteArrowSchema, fmt.Sprintf(
		`[{"file_path": %q, "pos": 0}, {"file_path": %q, "pos": 0}]`,
		branchOnly[0], branchOnly[1]))
	info, err := os.Stat(posDelPath)
	require.NoError(t, err)
	delBuilder, err := iceberg.NewDataFileBuilder(
		tbl.Spec(), iceberg.EntryContentPosDeletes, posDelPath, iceberg.ParquetFile,
		map[int]any{1000: "branch"}, nil, nil, 2, info.Size())
	require.NoError(t, err)
	txn, err := tbl.NewTransactionOnBranch(branch)
	require.NoError(t, err)
	require.NoError(t, txn.NewRowDelta(nil).AddDeletes(delBuilder.Build()).Commit(t.Context()))
	tbl, err = txn.Commit(t.Context())
	require.NoError(t, err)

	scan := tbl.Scan()
	scan, err = scan.UseRef(branch)
	require.NoError(t, err)
	tasks, err := scan.PlanFiles(t.Context())
	require.NoError(t, err)
	var rewriteTask table.FileScanTask
	for _, task := range tasks {
		if task.File.FilePath() == branchOnly[0] {
			rewriteTask = task

			break
		}
	}
	require.NotNil(t, rewriteTask.File)

	txn, err = tbl.NewTransactionOnBranch(branch)
	require.NoError(t, err)
	result, err := txn.RewriteDataFiles(t.Context(), []table.CompactionTaskGroup{{
		PartitionKey:   "branch",
		Tasks:          []table.FileScanTask{rewriteTask},
		TotalSizeBytes: rewriteTask.File.FileSizeBytes(),
	}}, table.RewriteDataFilesOptions{PartialProgress: true})
	require.NoError(t, err)
	require.NotNil(t, result.Table)

	assert.Equal(t, []int64{1, 2, 4, 8}, idsOnRef(t, result.Table, branch),
		"a branch-only survivor must keep its partition-scoped delete after another branch file is rewritten")
	branchScan := result.Table.Scan()
	branchScan, err = branchScan.UseRef(branch)
	require.NoError(t, err)
	remainingTasks, err := branchScan.PlanFiles(t.Context())
	require.NoError(t, err)
	var remainingDeletes int
	for _, task := range remainingTasks {
		remainingDeletes += len(task.DeleteFiles)
	}
	assert.Greater(t, remainingDeletes, 0, "the branch position delete must remain live")
}

func TestRewriteDataFiles_ContextCancellation(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	// Write 3 files.
	for i := range 3 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row"}]`, i+1))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)

	plan, err := defaultTestCompactionCfg.PlanCompaction(tasks)
	require.NoError(t, err)
	require.NotEmpty(t, plan.Groups)

	// Cancel context before execution.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	tx := tbl.NewTransaction()
	_, err = tx.RewriteDataFiles(ctx, toTaskGroups(plan.Groups), table.RewriteDataFilesOptions{})
	require.Error(t, err)
}

// TestRewriteDataFiles_DeadEqualityDeletesDropped covers the common
// CDC case: every data file in the (sole) partition is being rewritten,
// so every equality delete in that partition is provably dead and must
// be expunged from the new snapshot's manifests.
func TestRewriteDataFiles_DeadEqualityDeletesDropped(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	// Write 3 data files with 2 rows each.
	for i := range 3 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc, fmt.Sprintf(
			`[{"id": %d, "data": "a"}, {"id": %d, "data": "b"}]`, i*2+1, i*2+2))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	assertRowCount(t, tbl, 6)

	// Add an equality delete that removes id=2.
	tbl = appendEqualityDelete(t, tbl, []int{1}, `[{"id": 2}]`)

	assertRowCount(t, tbl, 5) // id=2 deleted

	// Plan and execute compaction.
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)

	cfg := defaultTestCompactionCfg
	cfg.DeleteFileThreshold = 1

	plan, err := cfg.PlanCompaction(tasks)
	require.NoError(t, err)
	require.NotEmpty(t, plan.Groups)

	result, tbl := runRewriteWithCleanup(t, tbl, toTaskGroups(plan.Groups), false)

	// The eq-delete is dead after compaction — every preexisting data
	// file it could have applied to has been rewritten, so it must be
	// dropped from the new snapshot.
	assertRowCount(t, tbl, 5)
	assert.Equal(t, 1, result.RemovedEqualityDeleteFiles,
		"dead equality delete file should be removed by compaction")
	assert.Greater(t, result.RemovedDataFiles, 0)

	// The deleted row (id=2) must not reappear after compaction.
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

	assert.NotContains(t, ids, int64(2), "deleted row id=2 must not reappear after compaction")

	// New scan tasks must carry no eq-delete files.
	newTasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	for _, task := range newTasks {
		assert.Empty(t, task.EqualityDeleteFiles, "no equality deletes should remain after compaction")
	}
}

// TestRewriteDataFiles_PartialRewritePreservesEqDelete covers the case
// where compaction rewrites some but not all data files in a partition.
// An eq-delete whose seq is greater than a surviving (non-rewritten)
// data file's seq must be preserved — it still applies to that file.
//
// Layout: commits land in this order to engineer a survivor with
// seq < eq-delete.seq, then a high-seq file we'll rewrite alone.
//
//	commit 1: small-0.parquet      (data, will survive — low seq)
//	commit 2: small-1.parquet      (data, will survive — low seq)
//	commit 3: eq-delete (id=1)     (eq-delete; seq > both small files)
//	commit 4: preserve.parquet     (data, will be rewritten — high seq)
//
// The post-rewrite check: eq-delete must remain because small-0/1
// (which have lower seq) are still alive and applicable.
func TestRewriteDataFiles_PartialRewritePreservesEqDelete(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	// commit 1, 2: small data files.
	for i := range 2 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/small-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc, fmt.Sprintf(
			`[{"id": %d, "data": "a"}]`, i+1))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	// commit 3: eq-delete.
	tbl = appendEqualityDelete(t, tbl, []int{1}, `[{"id": 1}]`)

	// commit 4: preserve.parquet — the high-seq file we'll compact alone.
	preserveDataPath := tbl.Location() + "/data/preserve.parquet"
	writeParquetFile(t, preserveDataPath, arrowSc, `[{"id": 50, "data": "preserved"}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{preserveDataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(tasks), 3)

	// Defensive: verify the seq-num invariant the test relies on
	// (eq-delete.seq is greater than at least one small-* file's seq).
	// If this ever drifts, fail loudly with a useful message.
	eqDeleteSeq, smallMinSeq, preserveSeq := readKeySeqNums(t, tbl)
	require.Greater(t, eqDeleteSeq, smallMinSeq,
		"test setup expects eq-delete.seq > min(small-*.seq)")
	require.Greater(t, preserveSeq, eqDeleteSeq,
		"test setup expects preserve.seq > eq-delete.seq")
	var preserveTask table.FileScanTask
	for _, task := range tasks {
		if strings.HasSuffix(task.File.FilePath(), "/preserve.parquet") {
			preserveTask = task

			break
		}
	}
	require.NotEmpty(t, preserveTask.File.FilePath())

	// Build a single-task group manually (bypass the planner so we can
	// force a partial-partition rewrite).
	groups := []table.CompactionTaskGroup{
		{
			PartitionKey:   "force-partial",
			Tasks:          []table.FileScanTask{preserveTask},
			TotalSizeBytes: preserveTask.File.FileSizeBytes(),
		},
	}

	result, tbl := runRewriteWithCleanup(t, tbl, groups, false)

	// The eq-delete must still be present — it applies to the unrewritten
	// small-0 / small-1 files (seq 1 and 2), and eq-delete.seq=3 > 2.
	assert.Equal(t, 0, result.RemovedEqualityDeleteFiles,
		"eq-delete must be preserved when an unrewritten low-seq data file remains in its partition")

	// Sanity: the eq-delete is still attached to the surviving data
	// files in scan tasks.
	postTasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	hasEqDelete := false
	for _, task := range postTasks {
		if len(task.EqualityDeleteFiles) > 0 {
			hasEqDelete = true

			break
		}
	}
	assert.True(t, hasEqDelete, "at least one surviving data file should still see the eq-delete")
}

// TestRewriteDataFiles_PreserveDeadEqualityDeletesOptOut verifies that
// passing WithPreserveDeadEqualityDeletes(true) leaves dead
// eq-deletes in place (legacy / opt-out behavior).
func TestRewriteDataFiles_PreserveDeadEqualityDeletesOptOut(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 3 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc, fmt.Sprintf(
			`[{"id": %d, "data": "a"}]`, i+1))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tbl = appendEqualityDelete(t, tbl, []int{1}, `[{"id": 1}]`)

	// Snapshot the eq-delete file path BEFORE compaction so we can
	// confirm post-compaction that the manifest still references it.
	preTasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	preEqDeletePaths := collectEqDeletePaths(preTasks)
	require.Len(t, preEqDeletePaths, 1, "test setup expects a single eq-delete")

	cfg := defaultTestCompactionCfg
	cfg.DeleteFileThreshold = 1
	cfg.PreserveDeadEqualityDeletes = true // opt out of cleanup

	plan, err := cfg.PlanCompaction(preTasks)
	require.NoError(t, err)
	require.NotEmpty(t, plan.Groups)

	// Opt-out path: do NOT compute / pass dead eq-deletes. Mirrors the
	// CLI behavior when --preserve-dead-equality-deletes is set.
	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), toTaskGroups(plan.Groups),
		table.RewriteDataFilesOptions{PartialProgress: false})
	require.NoError(t, err)

	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	assert.Equal(t, 0, result.RemovedEqualityDeleteFiles,
		"opt-out: dead eq-deletes must be preserved")

	// The eq-delete file must still exist in the new snapshot's
	// manifests, even though it no longer matches the new high-seq
	// compacted files (so scan tasks will not list it).
	assert.True(t, snapshotContainsDeleteFile(t, tbl, preEqDeletePaths[0]),
		"opt-out: the eq-delete file %s must remain in the snapshot's manifests",
		preEqDeletePaths[0])
}

// snapshotContainsDeleteFile returns true if the table's current
// snapshot's delete manifests reference the given file path with a
// non-DELETED status.
func snapshotContainsDeleteFile(t *testing.T, tbl *table.Table, path string) bool {
	t.Helper()

	snap := tbl.CurrentSnapshot()
	require.NotNil(t, snap)

	fs := iceio.LocalFS{}
	manifests, err := snap.Manifests(t.Context(), fs)
	require.NoError(t, err)

	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for e, err := range m.Entries(t.Context(), fs, false) {
			require.NoError(t, err)
			if e.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			if e.DataFile().FilePath() == path {
				return true
			}
		}
	}

	return false
}

func collectEqDeletePaths(tasks []table.FileScanTask) []string {
	seen := make(map[string]struct{})
	out := make([]string, 0)
	for _, task := range tasks {
		for _, df := range task.EqualityDeleteFiles {
			if _, ok := seen[df.FilePath()]; ok {
				continue
			}
			seen[df.FilePath()] = struct{}{}
			out = append(out, df.FilePath())
		}
	}

	return out
}

// TestRewriteDataFiles_PartialProgressPreservesEqDeletes verifies that
// in partial-progress mode, eq-deletes are NOT dropped (the docstring
// caveat). This protects against a per-group commit dropping an
// eq-delete that is still alive for a later group's partition.
func TestRewriteDataFiles_PartialProgressPreservesEqDeletes(t *testing.T) {
	tbl := newRewriteTestTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	for i := range 3 {
		dataPath := tbl.Location() + fmt.Sprintf("/data/file-%d.parquet", i)
		writeParquetFile(t, dataPath, arrowSc, fmt.Sprintf(
			`[{"id": %d, "data": "a"}]`, i+1))

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	tbl = appendEqualityDelete(t, tbl, []int{1}, `[{"id": 1}]`)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)

	cfg := defaultTestCompactionCfg
	cfg.DeleteFileThreshold = 1
	plan, err := cfg.PlanCompaction(tasks)
	require.NoError(t, err)

	result, _ := runRewriteWithCleanup(t, tbl, toTaskGroups(plan.Groups), true)
	// runRewriteWithCleanup skips ExtraDeleteFilesToRemove for
	// partial-progress mode, mirroring the documented limitation:
	// per-group eq-delete cleanup is a follow-up.
	assert.Equal(t, 0, result.RemovedEqualityDeleteFiles,
		"partial-progress mode does not drop eq-deletes (yet)")
}

// readKeySeqNums walks the table's current snapshot manifests and
// returns the seq numbers of (a) the equality-delete file, (b) the
// minimum seq among files prefixed `/data/small-`, and (c) the seq
// of `/data/preserve.parquet`. Used to assert seq-num invariants
// without hardcoding values.
func readKeySeqNums(t *testing.T, tbl *table.Table) (eqDelete, smallMin, preserve int64) {
	t.Helper()

	snap := tbl.CurrentSnapshot()
	require.NotNil(t, snap)

	fs := iceio.LocalFS{}
	manifests, err := snap.Manifests(t.Context(), fs)
	require.NoError(t, err)

	smallMin = int64(1<<62 - 1)
	for _, m := range manifests {
		for e, err := range m.Entries(t.Context(), fs, false) {
			require.NoError(t, err)
			if e.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			path := e.DataFile().FilePath()
			seq := e.DataSequenceNumber()
			switch {
			case e.DataFile().ContentType() == iceberg.EntryContentEqDeletes:
				eqDelete = seq
			case strings.Contains(path, "/data/small-"):
				if seq < smallMin {
					smallMin = seq
				}
			case strings.HasSuffix(path, "/data/preserve.parquet"):
				preserve = seq
			}
		}
	}

	return eqDelete, smallMin, preserve
}

// appendEqualityDelete is a test helper that writes one equality
// delete file containing the given JSON records and commits it onto
// the table. equalityFieldIDs identifies the schema fields used for
// equality matching.
func appendEqualityDelete(t *testing.T, tbl *table.Table, equalityFieldIDs []int, recordsJSON string) *table.Table {
	t.Helper()

	delFields := make([]iceberg.NestedField, 0, len(equalityFieldIDs))
	for _, id := range equalityFieldIDs {
		f, ok := tbl.Schema().FindFieldByID(id)
		require.True(t, ok)
		delFields = append(delFields, f)
	}
	delSchema := iceberg.NewSchema(0, delFields...)
	delArrowSc, err := table.SchemaToArrowSchema(delSchema, nil, true, false)
	require.NoError(t, err)

	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, delArrowSc, strings.NewReader(recordsJSON))
	require.NoError(t, err)
	defer rec.Release()

	records := func(yield func(arrow.RecordBatch, error) bool) {
		yield(rec, nil)
	}

	tx := tbl.NewTransaction()
	deleteFiles, err := tx.WriteEqualityDeletes(t.Context(), equalityFieldIDs, records)
	require.NoError(t, err)

	rd := tx.NewRowDelta(nil)
	for _, df := range deleteFiles {
		rd.AddDeletes(df)
	}
	require.NoError(t, rd.Commit(t.Context()))
	out, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return out
}

func setupTwoGroupPartialProgressTable(t *testing.T) (*table.Table, *partialProgressCatalog, []table.CompactionTaskGroup) {
	t.Helper()

	tbl, cat := newPartialProgressTestTable(t)
	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	paths := make([]string, 2)
	for i := range 2 {
		paths[i] = tbl.Location() + fmt.Sprintf("/data/batch-%d.parquet", i)
		writeParquetFile(t, paths[i], arrowSc,
			fmt.Sprintf(`[{"id": %d, "data": "row"}, {"id": %d, "data": "row"}]`, i*2+1, i*2+2))
	}

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{
		table.CommitNumRetriesKey: "0",
	}))
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), paths, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	groups := []table.CompactionTaskGroup{
		{PartitionKey: "group-0", Tasks: []table.FileScanTask{tasks[0]}, TotalSizeBytes: tasks[0].File.FileSizeBytes()},
		{PartitionKey: "group-1", Tasks: []table.FileScanTask{tasks[1]}, TotalSizeBytes: tasks[1].File.FileSizeBytes()},
	}

	return tbl, cat, groups
}

func TestRewriteDataFiles_PartialProgressRefreshesAfterConflict(t *testing.T) {
	tbl, cat, groups := setupTwoGroupPartialProgressTable(t)

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	peerPath := tbl.Location() + "/data/peer.parquet"
	writeParquetFile(t, peerPath, arrowSc, `[{"id": 99, "data": "peer"}]`)

	peerTx := tbl.NewTransaction()
	require.NoError(t, peerTx.AddDataFilesByPath(t.Context(), []string{peerPath}, nil, false))
	peerTbl, err := peerTx.Commit(t.Context())
	require.NoError(t, err)
	peerSnapID := peerTbl.CurrentSnapshot().SnapshotID

	callsBefore := cat.calls
	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress:  true,
		MaxCommits:       2,
		MaxFailedCommits: 1,
	})
	require.NoError(t, err)
	require.Len(t, result.FailedGroups, 1)
	assert.Equal(t, "group-0", result.FailedGroups[0].PartitionKey)
	require.Len(t, result.CompletedGroups, 1)
	assert.Equal(t, "group-1", result.CompletedGroups[0].PartitionKey)
	assert.Equal(t, 1, cat.loadCalls, "must refresh once after batch 1 conflict before batch 2")
	assert.Equal(t, callsBefore+2, cat.calls, "batch 2 must commit cleanly on its first attempt")
	require.NotNil(t, result.Table.CurrentSnapshot().ParentSnapshotID)
	assert.Equal(t, peerSnapID, *result.Table.CurrentSnapshot().ParentSnapshotID,
		"batch 2 must build on the peer snapshot loaded by Refresh")
}

func TestRewriteDataFiles_PartialProgressStopsOnRefreshErrorAfterConflict(t *testing.T) {
	tbl, cat, groups := setupTwoGroupPartialProgressTable(t)
	origSnapID := tbl.CurrentSnapshot().SnapshotID

	callsBefore := cat.calls
	cat.failOn = callsBefore + 1
	refreshErr := errors.New("catalog unavailable")
	cat.loadErr = refreshErr

	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress:  true,
		MaxCommits:       2,
		MaxFailedCommits: 1,
	})
	require.ErrorIs(t, err, refreshErr)
	require.ErrorContains(t, err, "refresh table after failed partial rewrite batch 1")
	require.NotNil(t, result)
	assert.Equal(t, origSnapID, result.Table.CurrentSnapshot().SnapshotID)
	require.Len(t, result.FailedGroups, 1)
	assert.Equal(t, "group-0", result.FailedGroups[0].PartitionKey)
	assert.Empty(t, result.CompletedGroups)
	assert.Equal(t, 1, cat.loadCalls)
	assert.Equal(t, callsBefore+1, cat.calls, "must stop before executing batch 2 after refresh error")
}

func TestRewriteDataFiles_PartialProgressSkipsRefreshAfterFinalBatchConflict(t *testing.T) {
	tbl, cat, groups := setupTwoGroupPartialProgressTable(t)

	callsBefore := cat.calls
	cat.failOn = callsBefore + 2

	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress:  true,
		MaxCommits:       2,
		MaxFailedCommits: 1,
	})
	require.NoError(t, err)
	require.Len(t, result.CompletedGroups, 1)
	assert.Equal(t, "group-0", result.CompletedGroups[0].PartitionKey)
	require.Len(t, result.FailedGroups, 1)
	assert.Equal(t, "group-1", result.FailedGroups[0].PartitionKey)
	assert.Zero(t, cat.loadCalls, "must not refresh after the final batch fails")
}

func TestRewriteDataFiles_PartialProgressRefreshCatchesPeerDeleteForLaterBatch(t *testing.T) {
	tbl, cat, groups := setupTwoGroupPartialProgressTable(t)

	targetPath := groups[1].Tasks[0].File.FilePath()
	deletePath := tbl.Location() + "/data/peer-pos-delete.parquet"
	writeParquetFile(t, deletePath, table.PositionalDeleteArrowSchema,
		fmt.Sprintf(`[{"file_path": "%s", "pos": 0}]`, targetPath))
	builder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		deletePath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	require.NoError(t, err)
	bound := map[int][]byte{iceberg.DeleteFilePathFieldID: []byte(targetPath)}

	peerTx := tbl.NewTransaction()
	delta := peerTx.NewRowDelta(nil).AddDeletes(builder.LowerBoundValues(bound).UpperBoundValues(bound).Build())
	require.NoError(t, delta.Commit(t.Context()))
	_, err = peerTx.Commit(t.Context())
	require.NoError(t, err)

	beforeFiles := parquetFiles(t, tbl.Location())
	callsBefore := cat.calls

	tx := tbl.NewTransaction()
	result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{
		PartialProgress: true,
		MaxCommits:      2,
	})
	require.NoError(t, err)
	assert.Empty(t, result.CompletedGroups)
	require.Len(t, result.FailedGroups, 2)
	assert.Equal(t, "group-0", result.FailedGroups[0].PartitionKey)
	assert.ErrorIs(t, result.FailedGroups[0].Err, table.ErrCommitFailed)
	assert.Equal(t, "group-1", result.FailedGroups[1].PartitionKey)
	assert.ErrorIs(t, result.FailedGroups[1].Err, table.ErrConflictingDeleteFiles)
	assert.Equal(t, 1, cat.loadCalls, "must refresh once after batch 1 conflict")
	assert.Equal(t, callsBefore+1, cat.calls, "must not attempt a catalog commit for batch 2")
	assert.Equal(t, tbl.CurrentSnapshot().SnapshotID, result.Table.CurrentSnapshot().SnapshotID)
	assert.ElementsMatch(t, beforeFiles, parquetFiles(t, tbl.Location()),
		"batch 2 must be rejected before writing new output files")

	final, err := cat.LoadTable(t.Context(), tbl.Identifier())
	require.NoError(t, err)
	assertRowCount(t, final, 3)
}
