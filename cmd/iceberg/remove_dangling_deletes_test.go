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
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/pterm/pterm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// danglingDeletesCatalog applies commits to in-memory metadata after
// validating their requirements.
type danglingDeletesCatalog struct {
	catalog.Catalog
	meta    table.Metadata
	commits int
}

func (c *danglingDeletesCatalog) LoadTable(_ context.Context, ident table.Identifier) (*table.Table, error) {
	return table.New(ident, c.meta, "",
		func(context.Context) (icebergio.IO, error) { return icebergio.LocalFS{}, nil }, c), nil
}

func (c *danglingDeletesCatalog) CommitTable(_ context.Context, _ table.Identifier,
	reqs []table.Requirement, updates []table.Update,
) (table.Metadata, string, error) {
	for _, req := range reqs {
		if err := req.Validate(c.meta); err != nil {
			return nil, "", err
		}
	}
	meta, err := table.UpdateTableMetadata(c.meta, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.meta = meta
	c.commits++

	return meta, "", nil
}

type danglingDeletesOutput struct {
	Output
	results []RemoveDanglingDeletesResult
	errors  []error
}

func (o *danglingDeletesOutput) RemoveDanglingDeletesResult(result RemoveDanglingDeletesResult) {
	o.results = append(o.results, result)
}

func (o *danglingDeletesOutput) Error(err error) {
	o.errors = append(o.errors, err)
}

// newDanglingDeletesTable commits one data file with a live position delete
// and a position delete whose target data file does not exist.
func newDanglingDeletesTable(t *testing.T) (cat *danglingDeletesCatalog, data, live, dangling iceberg.DataFile) {
	t.Helper()
	ctx := t.Context()
	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	cat = &danglingDeletesCatalog{meta: meta}

	newFile := func(content iceberg.ManifestEntryContent, name, target string) iceberg.DataFile {
		b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, content,
			location+"/data/"+name, iceberg.ParquetFile, nil, nil, nil, 1, 128)
		require.NoError(t, err)
		if target != "" {
			b = b.ReferencedDataFile(target)
		}

		return b.Build()
	}
	data = newFile(iceberg.EntryContentData, "live.parquet", "")
	live = newFile(iceberg.EntryContentPosDeletes, "live-delete.parquet", data.FilePath())
	dangling = newFile(iceberg.EntryContentPosDeletes, "dangling-delete.parquet", location+"/data/missing.parquet")

	tbl, err := cat.LoadTable(ctx, table.Identifier{"db", "events"})
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddRows(data).AddDeletes(live, dangling).Commit(ctx))
	_, err = tx.Commit(ctx)
	require.NoError(t, err)
	cat.commits = 0

	return cat, data, live, dangling
}

func danglingPaths(t *testing.T, cat *danglingDeletesCatalog, branch string) []string {
	t.Helper()
	tbl, err := cat.LoadTable(t.Context(), table.Identifier{"db", "events"})
	require.NoError(t, err)
	tx, err := tbl.NewTransactionOnBranch(branch)
	require.NoError(t, err)
	files, err := tx.PlanDanglingDeleteFiles(t.Context())
	require.NoError(t, err)
	var paths []string
	for _, df := range files {
		paths = append(paths, df.FilePath())
	}

	return paths
}

func TestRunRemoveDanglingDeletesPreviewsPlanBeforeRemoval(t *testing.T) {
	cat, _, live, dangling := newDanglingDeletesTable(t)
	output := &danglingDeletesOutput{}

	runRemoveDanglingDeletes(t.Context(), output, cat, &DanglingDeletesCmd{TableID: "db.events", Yes: true})

	require.Empty(t, output.errors)
	require.Len(t, output.results, 2)
	preview := output.results[0]
	assert.True(t, preview.DryRun)
	assert.Equal(t, table.MainBranch, preview.Branch)
	require.Len(t, preview.DanglingDeleteFiles, 1)
	assert.Equal(t, dangling.FilePath(), preview.DanglingDeleteFiles[0].Path)

	removed := output.results[1]
	assert.False(t, removed.DryRun)
	assert.Equal(t, 1, removed.DanglingDeleteCount)
	assert.Equal(t, dangling.FilePath(), removed.DanglingDeleteFiles[0].Path)
	assert.Equal(t, 1, cat.commits)
	assert.Empty(t, danglingPaths(t, cat, table.MainBranch))
	tbl, err := cat.LoadTable(t.Context(), table.Identifier{"db", "events"})
	require.NoError(t, err)
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Len(t, tasks[0].DeleteFiles, 1)
	assert.Equal(t, live.FilePath(), tasks[0].DeleteFiles[0].FilePath(), "the live delete is kept")
}

func TestRunRemoveDanglingDeletesDryRunDoesNotCommit(t *testing.T) {
	cat, _, _, dangling := newDanglingDeletesTable(t)
	output := &danglingDeletesOutput{}

	runRemoveDanglingDeletes(t.Context(), output, cat, &DanglingDeletesCmd{TableID: "db.events", DryRun: true, Yes: true})

	require.Empty(t, output.errors)
	require.Len(t, output.results, 1)
	assert.True(t, output.results[0].DryRun)
	require.Len(t, output.results[0].DanglingDeleteFiles, 1)
	assert.Equal(t, dangling.FilePath(), output.results[0].DanglingDeleteFiles[0].Path)
	assert.Zero(t, cat.commits)
	assert.Equal(t, []string{dangling.FilePath()}, danglingPaths(t, cat, table.MainBranch))
}

func TestRunRemoveDanglingDeletesTargetsBranch(t *testing.T) {
	ctx := t.Context()
	cat, data, live, dangling := newDanglingDeletesTable(t)

	// Drop the live delete's target data file only on the branch.
	tbl, err := cat.LoadTable(ctx, table.Identifier{"db", "events"})
	require.NoError(t, err)
	tx, err := tbl.NewTransactionOnBranch("cleanup")
	require.NoError(t, err)
	rewrite := tx.NewRewrite(nil)
	rewrite.DeleteFile(data)
	require.NoError(t, rewrite.Commit(ctx))
	_, err = tx.Commit(ctx)
	require.NoError(t, err)
	cat.commits = 0

	output := &danglingDeletesOutput{}
	runRemoveDanglingDeletes(ctx, output, cat, &DanglingDeletesCmd{TableID: "db.events", Branch: "cleanup", Yes: true})

	require.Empty(t, output.errors)
	require.Len(t, output.results, 2)
	removed := output.results[1]
	assert.Equal(t, "cleanup", removed.Branch)
	var paths []string
	for _, f := range removed.DanglingDeleteFiles {
		paths = append(paths, f.Path)
	}
	assert.ElementsMatch(t, []string{live.FilePath(), dangling.FilePath()}, paths)
	assert.Equal(t, 1, cat.commits)
	assert.Empty(t, danglingPaths(t, cat, "cleanup"))
	assert.Equal(t, []string{dangling.FilePath()}, danglingPaths(t, cat, table.MainBranch), "main is untouched")
}

func TestRunRemoveDanglingDeletesRejectsMissingBranch(t *testing.T) {
	cat, _, _, _ := newDanglingDeletesTable(t)
	output := &danglingDeletesOutput{}

	exitCode := captureBranchTagExit(func() {
		runRemoveDanglingDeletes(t.Context(), output, cat, &DanglingDeletesCmd{TableID: "db.events", Branch: "nope", Yes: true})
	})

	require.Equal(t, 1, exitCode)
	require.Empty(t, output.results)
	require.Len(t, output.errors, 1)
	assert.ErrorContains(t, output.errors[0], `branch "nope" not found`)
	assert.Zero(t, cat.commits)
}

func TestTextOutputRemoveDanglingDeletesResultEmpty(t *testing.T) {
	var buf bytes.Buffer
	pterm.SetDefaultOutput(&buf)
	pterm.DisableColor()

	textOutput{}.RemoveDanglingDeletesResult(RemoveDanglingDeletesResult{Table: "db.tbl", Branch: "main"})

	assert.Contains(t, buf.String(), "No dangling delete files found.")
}

func TestTextOutputRemoveDanglingDeletesResultDryRun(t *testing.T) {
	var buf bytes.Buffer
	pterm.SetDefaultOutput(&buf)
	pterm.DisableColor()

	textOutput{}.RemoveDanglingDeletesResult(RemoveDanglingDeletesResult{
		DryRun:              true,
		Table:               "db.tbl",
		Branch:              "main",
		DanglingDeleteCount: 2,
		DanglingDeleteFiles: []DanglingDeleteFile{
			{Path: "s3://bucket/data/a-deletes.parquet", Content: "Positional_Deletes"},
			{Path: "s3://bucket/data/b.puffin", Content: "Deletion_Vector", ReferencedDataFile: "s3://bucket/data/b.parquet"},
		},
	})

	output := buf.String()
	assert.Contains(t, output, "[DRY RUN]")
	assert.Contains(t, output, "2 dangling delete files found on branch main")
	assert.Contains(t, output, "s3://bucket/data/a-deletes.parquet")
	assert.Contains(t, output, "Deletion_Vector")
}

func TestJSONOutputRemoveDanglingDeletesResult(t *testing.T) {
	oldStdout := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	defer func() { os.Stdout = oldStdout }()

	jsonOutput{}.RemoveDanglingDeletesResult(RemoveDanglingDeletesResult{
		DryRun:              true,
		Table:               "db.tbl",
		Branch:              "main",
		DanglingDeleteCount: 1,
		DanglingDeleteFiles: []DanglingDeleteFile{
			{Path: "s3://bucket/data/b.puffin", Content: "Deletion_Vector", ReferencedDataFile: "s3://bucket/data/b.parquet"},
		},
	})

	w.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(r)

	output := buf.String()
	assert.Contains(t, output, `"dry_run":true`)
	assert.Contains(t, output, `"table":"db.tbl"`)
	assert.Contains(t, output, `"branch":"main"`)
	assert.Contains(t, output, `"dangling_delete_count":1`)
	assert.Contains(t, output, `"path":"s3://bucket/data/b.puffin"`)
	assert.Contains(t, output, `"content":"Deletion_Vector"`)
	assert.Contains(t, output, `"referenced_data_file":"s3://bucket/data/b.parquet"`)
}
