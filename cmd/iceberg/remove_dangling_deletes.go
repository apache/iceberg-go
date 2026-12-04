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
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/pterm/pterm"
)

func runRemoveDanglingDeletes(ctx context.Context, output Output, cat catalog.Catalog, cmd *DanglingDeletesCmd) {
	tbl := loadTable(ctx, output, cat, cmd.TableID)

	branch := cmd.Branch
	if branch == "" {
		branch = table.MainBranch
	}
	// A transaction on a missing branch would fork it from main on commit.
	if branch != table.MainBranch && tbl.Metadata().SnapshotByName(branch) == nil {
		output.Error(fmt.Errorf("branch %q not found in %s", branch, tableIDString(tbl)))
		osExit(1)
	}

	tx, err := tbl.NewTransactionOnBranch(branch)
	if err != nil {
		output.Error(err)
		osExit(1)
	}

	planned, err := tx.PlanDanglingDeleteFiles(ctx)
	if err != nil {
		output.Error(fmt.Errorf("dangling delete scan failed: %w", err))
		osExit(1)
	}

	cliResult := buildRemoveDanglingDeletesResult(tbl, branch, planned, cmd.DryRun)

	if cmd.DryRun || len(planned) == 0 {
		output.RemoveDanglingDeletesResult(cliResult)

		return
	}

	// Text output shows the exact plan before confirmation. JSON output emits
	// only the final result so one invocation produces one JSON document.
	if _, isJSON := output.(jsonOutput); !isJSON {
		output.RemoveDanglingDeletesResult(buildRemoveDanglingDeletesResult(tbl, branch, planned, true))
	}

	prompt := fmt.Sprintf("Remove %d dangling delete file(s) from %s (branch %s)?",
		len(planned), tableIDString(tbl), branch)
	if err := confirmAction(prompt, cmd.Yes); err != nil {
		output.Error(err)
		osExit(1)
	}

	// RemoveDanglingDeleteFiles plans again on the same transaction state, so
	// it stages the files shown above. Refuse to commit if it does not.
	removed, err := tx.RemoveDanglingDeleteFiles(ctx)
	if err != nil {
		output.Error(fmt.Errorf("dangling delete removal failed: %w", err))
		osExit(1)
	}
	if removed.RemovedDeleteFiles != len(planned) {
		output.Error(fmt.Errorf("dangling delete removal staged %d file(s), planned %d",
			removed.RemovedDeleteFiles, len(planned)))
		osExit(1)
	}

	if _, err := tx.Commit(ctx); err != nil {
		output.Error(fmt.Errorf("commit failed: %w", err))
		osExit(1)
	}

	cliResult.DryRun = false
	output.RemoveDanglingDeletesResult(cliResult)
}

func buildRemoveDanglingDeletesResult(tbl *table.Table, branch string, files []iceberg.DataFile, dryRun bool) RemoveDanglingDeletesResult {
	entries := make([]DanglingDeleteFile, 0, len(files))
	for _, df := range files {
		entry := DanglingDeleteFile{
			Path:    df.FilePath(),
			Content: df.ContentType().String(),
		}
		if table.IsDeletionVector(df) {
			entry.Content = "Deletion_Vector"
			if ref := df.ReferencedDataFile(); ref != nil {
				entry.ReferencedDataFile = *ref
			}
		}
		entries = append(entries, entry)
	}

	return RemoveDanglingDeletesResult{
		DryRun:              dryRun,
		Table:               tableIDString(tbl),
		Branch:              branch,
		DanglingDeleteCount: len(entries),
		DanglingDeleteFiles: entries,
	}
}

func (t textOutput) RemoveDanglingDeletesResult(result RemoveDanglingDeletesResult) {
	if result.DanglingDeleteCount == 0 {
		pterm.Println("No dangling delete files found.")

		return
	}

	if result.DryRun {
		pterm.Printfln("[DRY RUN] %d dangling delete files found on branch %s:", result.DanglingDeleteCount, result.Branch)
	} else {
		pterm.Printfln("Removed %d dangling delete files from %s (branch %s).", result.DanglingDeleteCount, result.Table, result.Branch)
	}

	data := pterm.TableData{{"#", "CONTENT", "PATH"}}

	for i, f := range result.DanglingDeleteFiles {
		data = append(data, []string{
			strconv.Itoa(i + 1),
			f.Content,
			f.Path,
		})
	}

	pterm.DefaultTable.
		WithHasHeader(true).
		WithHeaderRowSeparator("-").
		WithData(data).Render()
}

func (j jsonOutput) RemoveDanglingDeletesResult(result RemoveDanglingDeletesResult) {
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		j.Error(err)
	}
}
