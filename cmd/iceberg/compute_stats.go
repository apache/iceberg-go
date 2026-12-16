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

// ComputeStatsEntry is one column's computed NDV statistic.
type ComputeStatsEntry struct {
	FieldID int32  `json:"field_id"`
	Column  string `json:"column"`
	NDV     int64  `json:"ndv"`
}

// ComputeStatsResult describes the statistics file written for a snapshot.
type ComputeStatsResult struct {
	Table          string              `json:"table"`
	SnapshotID     int64               `json:"snapshot_id"`
	StatisticsPath string              `json:"statistics_path"`
	Columns        []ComputeStatsEntry `json:"columns"`
}

func runComputeStats(ctx context.Context, output Output, cat catalog.Catalog, cmd *ComputeStatsCmd) {
	// WriteStatistics treats snapshot ID 0 as the current snapshot, so an
	// explicit 0 would commit statistics for a snapshot the user did not name.
	if cmd.SnapshotID != nil && *cmd.SnapshotID <= 0 {
		output.Error(fmt.Errorf("%w: --snapshot-id must be positive, got %d",
			iceberg.ErrInvalidArgument, *cmd.SnapshotID))
		osExit(1)
	}

	tbl := loadTable(ctx, output, cat, cmd.TableID)

	// Resolve the snapshot before committing. A commit retry rebases onto the
	// catalog's latest metadata, whose current snapshot may be newer than the
	// one analyzed.
	var snapshotID int64
	if cmd.SnapshotID != nil {
		snapshotID = *cmd.SnapshotID
	} else {
		snap := tbl.CurrentSnapshot()
		if snap == nil {
			output.Text("Table has no current snapshot; nothing to compute.")

			return
		}
		snapshotID = snap.SnapshotID
	}

	updated, err := tbl.WriteStatistics(ctx, snapshotID, cmd.Columns...)
	if err != nil {
		output.Error(fmt.Errorf("compute stats failed: %w", err))
		osExit(1)
	}

	result, err := buildComputeStatsResult(updated, snapshotID)
	if err != nil {
		output.Error(fmt.Errorf("compute stats failed: %w", err))
		osExit(1)
	}

	output.ComputeStatsResult(result)
}

// buildComputeStatsResult reads back the statistics file registered for
// snapshotID. Column names are resolved against the snapshot's schema, which
// is the schema the sketches were computed over.
func buildComputeStatsResult(tbl *table.Table, snapshotID int64) (ComputeStatsResult, error) {
	result := ComputeStatsResult{Table: tableIDString(tbl), SnapshotID: snapshotID}

	schema, err := tbl.Scan(table.WithSnapshotID(snapshotID)).Projection()
	if err != nil {
		return result, err
	}

	for sf := range tbl.Metadata().Statistics() {
		if sf.SnapshotID != snapshotID {
			continue
		}
		result.StatisticsPath = sf.StatisticsPath
		for _, bm := range sf.BlobMetadata {
			if len(bm.Fields) != 1 {
				return result, fmt.Errorf("statistics blob covers %d fields, want 1", len(bm.Fields))
			}
			fieldID := bm.Fields[0]
			ndv, err := strconv.ParseInt(bm.Properties["ndv"], 10, 64)
			if err != nil {
				return result, fmt.Errorf("statistics blob for field %d has invalid ndv %q: %w", fieldID, bm.Properties["ndv"], err)
			}
			column, ok := schema.FindColumnName(int(fieldID))
			if !ok {
				return result, fmt.Errorf("statistics blob field %d not in snapshot %d schema", fieldID, snapshotID)
			}
			result.Columns = append(result.Columns, ComputeStatsEntry{FieldID: fieldID, Column: column, NDV: ndv})
		}

		return result, nil
	}

	return result, fmt.Errorf("no statistics file registered for snapshot %d", snapshotID)
}

func (t textOutput) ComputeStatsResult(result ComputeStatsResult) {
	pterm.Printfln("Wrote statistics file for snapshot %d: %s", result.SnapshotID, result.StatisticsPath)

	data := pterm.TableData{{"COLUMN", "FIELD ID", "NDV"}}
	for _, e := range result.Columns {
		data = append(data, []string{
			e.Column,
			strconv.FormatInt(int64(e.FieldID), 10),
			strconv.FormatInt(e.NDV, 10),
		})
	}

	pterm.DefaultTable.
		WithHasHeader(true).
		WithHeaderRowSeparator("-").
		WithData(data).Render()
}

func (j jsonOutput) ComputeStatsResult(result ComputeStatsResult) {
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		j.Error(err)
	}
}
