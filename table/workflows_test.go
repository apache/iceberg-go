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
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

type workflowActionKind uint8

const (
	workflowActionAppend workflowActionKind = iota
	workflowActionDeleteID
	workflowActionDeleteFrom
	workflowActionOverwrite
	workflowActionOverwriteFrom
	workflowActionDynamicOverwrite
	workflowActionRollbackPrevious
	workflowActionExpireSnapshots
	workflowActionSetProperty
	workflowActionRenameID
)

type workflowAction struct {
	kind          workflowActionKind
	ref           string
	ids           []int64
	value         int64
	property      string
	propertyValue string
}

type workflowCheckpoint struct {
	snapshotID int64
	ids        []int64
}

func workflowAppend(ref string, ids ...int64) workflowAction {
	return workflowAction{kind: workflowActionAppend, ref: ref, ids: ids}
}

func workflowDeleteID(ref string, id int64) workflowAction {
	return workflowAction{kind: workflowActionDeleteID, ref: ref, value: id}
}

func workflowDeleteFrom(ref string, id int64) workflowAction {
	return workflowAction{kind: workflowActionDeleteFrom, ref: ref, value: id}
}

func workflowOverwrite(ref string, ids ...int64) workflowAction {
	return workflowAction{kind: workflowActionOverwrite, ref: ref, ids: ids}
}

func workflowOverwriteFrom(ref string, threshold int64, ids ...int64) workflowAction {
	return workflowAction{kind: workflowActionOverwriteFrom, ref: ref, value: threshold, ids: ids}
}

func workflowDynamicOverwrite(ref string, ids ...int64) workflowAction {
	return workflowAction{kind: workflowActionDynamicOverwrite, ref: ref, ids: ids}
}

func workflowRollbackPrevious(ref string) workflowAction {
	return workflowAction{kind: workflowActionRollbackPrevious, ref: ref}
}

func workflowExpireSnapshots() workflowAction {
	return workflowAction{kind: workflowActionExpireSnapshots, ref: table.MainBranch}
}

func workflowSetProperty(key, value string) workflowAction {
	return workflowAction{kind: workflowActionSetProperty, ref: table.MainBranch, property: key, propertyValue: value}
}

func workflowRenameID(ref string) workflowAction {
	return workflowAction{kind: workflowActionRenameID, ref: ref}
}

func TestIcebergWorkflows(t *testing.T) {
	workflows := []struct {
		name    string
		version string
		actions []workflowAction
	}{
		{name: "append batches", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend(table.MainBranch, 3, 4),
		}},
		{name: "delete one row", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2, 3), workflowDeleteID(table.MainBranch, 2),
		}},
		{name: "delete a missing row", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowDeleteID(table.MainBranch, 9),
		}},
		{name: "delete every matching duplicate", actions: []workflowAction{
			workflowAppend(table.MainBranch, 2, 2, 3), workflowDeleteID(table.MainBranch, 2),
		}},
		{name: "delete several values in sequence", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2, 3, 4, 5),
			workflowDeleteID(table.MainBranch, 2), workflowDeleteID(table.MainBranch, 4),
		}},
		{name: "delete all then rebuild", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowDeleteFrom(table.MainBranch, 0),
			workflowAppend(table.MainBranch, 4),
		}},
		{name: "full overwrite after append", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowOverwrite(table.MainBranch, 7, 8),
		}},
		{name: "filtered overwrite with no matching old rows", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowOverwriteFrom(table.MainBranch, 9, 9, 10),
		}},
		{name: "filtered overwrite replaces a suffix", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2, 3, 4), workflowOverwriteFrom(table.MainBranch, 3, 8, 9),
		}},
		{name: "filtered overwrite then delete", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2, 3, 4),
			workflowOverwriteFrom(table.MainBranch, 3, 8, 9), workflowDeleteID(table.MainBranch, 8),
		}},
		{name: "partition overwrite one partition", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2, 3), workflowDynamicOverwrite(table.MainBranch, 2, 4),
		}},
		{name: "partition overwrite repeated partition values", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 1, 2), workflowDynamicOverwrite(table.MainBranch, 1, 1, 2),
		}},
		{name: "partition overwrite adds a new partition", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowDynamicOverwrite(table.MainBranch, 7),
		}},
		{name: "partition overwrite followed by append", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowOverwrite(table.MainBranch, 3),
			workflowDynamicOverwrite(table.MainBranch, 3, 4), workflowAppend(table.MainBranch, 5),
		}},
		{name: "branch and main append independently", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowAppend(table.MainBranch, 4),
		}},
		{name: "branch delete leaves main unchanged", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowDeleteID("feature", 2),
		}},
		{name: "branch overwrite leaves main unchanged", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowOverwrite("feature", 9),
		}},
		{name: "main delete leaves branch unchanged", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowDeleteID(table.MainBranch, 1),
		}},
		{name: "branch partition overwrite", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowDynamicOverwrite("feature", 2, 4),
		}},
		{name: "divergent full overwrites", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowOverwrite(table.MainBranch, 8), workflowOverwrite("feature", 9),
		}},
		{name: "two branches keep independent heads", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1), workflowAppend("feature", 2),
			workflowAppend("release", 3), workflowAppend("feature", 4),
			workflowAppend(table.MainBranch, 5),
		}},
		{name: "rollback branch to prior snapshot", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1), workflowAppend("feature", 2),
			workflowAppend("feature", 3), workflowRollbackPrevious("feature"),
		}},
		{name: "rollback main to prior snapshot", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1), workflowAppend(table.MainBranch, 2),
			workflowRollbackPrevious(table.MainBranch),
		}},
		{name: "append after branch rollback", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1), workflowAppend("feature", 2),
			workflowAppend("feature", 3), workflowRollbackPrevious("feature"),
			workflowAppend("feature", 4),
		}},
		{name: "branch rollback after main delete", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowDeleteID(table.MainBranch, 1), workflowRollbackPrevious("feature"),
		}},
		{name: "main partition overwrite leaves branch unchanged", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowDynamicOverwrite(table.MainBranch, 2, 4),
		}},
		{name: "branch inherits main before partition overwrite", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowDynamicOverwrite("feature", 1, 3),
		}},
		{name: "expire history with live branch", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowAppend("feature", 3),
			workflowAppend(table.MainBranch, 4), workflowExpireSnapshots(),
		}},
		{name: "format v1 append delete and overwrite", version: "1", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2, 3), workflowDeleteID(table.MainBranch, 2),
			workflowOverwrite(table.MainBranch, 4, 5),
		}},
		{name: "properties schema rename and v3 partition writes", version: "3", actions: []workflowAction{
			workflowAppend(table.MainBranch, 1, 2), workflowSetProperty("workflow.marker", "v3"),
			workflowRenameID(table.MainBranch), workflowDynamicOverwrite(table.MainBranch, 1, 3),
			workflowAppend(table.MainBranch, 4),
		}},
	}

	require.Len(t, workflows, 30)
	for _, workflow := range workflows {
		t.Run(workflow.name, func(t *testing.T) {
			version := workflow.version
			if version == "" {
				version = "2"
			}
			tbl := newWorkflowTable(t, version)

			states := map[string][]int64{table.MainBranch: nil}
			history := map[string][]workflowCheckpoint{table.MainBranch: {}}
			for _, action := range workflow.actions {
				tbl = runWorkflowAction(t, tbl, action, states, history)
				for ref, want := range states {
					require.Equal(t, want, workflowIDsOnRef(t, tbl, ref), "rows differ on ref %q after %v", ref, action.kind)
				}
			}
		})
	}
}

func runWorkflowAction(
	t *testing.T,
	tbl *table.Table,
	action workflowAction,
	states map[string][]int64,
	history map[string][]workflowCheckpoint,
) *table.Table {
	t.Helper()

	ref := action.ref
	if ref == "" {
		ref = table.MainBranch
	}
	if _, exists := states[ref]; !exists {
		states[ref] = slices.Clone(states[table.MainBranch])
		history[ref] = nil
		if head := tbl.SnapshotByName(table.MainBranch); head != nil {
			history[ref] = append(history[ref], workflowCheckpoint{
				snapshotID: head.SnapshotID,
				ids:        slices.Clone(states[ref]),
			})
		}
	}

	before := tbl.SnapshotByName(ref)
	txn, err := tbl.NewTransactionOnBranch(ref)
	require.NoError(t, err)

	var rollbackID int64
	switch action.kind {
	case workflowActionAppend, workflowActionOverwrite, workflowActionOverwriteFrom, workflowActionDynamicOverwrite:
		rdr := workflowRecordReader(t, tbl, action.ids...)
		defer rdr.Release()
		switch action.kind {
		case workflowActionAppend:
			err = txn.Append(t.Context(), rdr, nil)
		case workflowActionOverwrite:
			err = txn.Overwrite(t.Context(), rdr, nil)
		case workflowActionOverwriteFrom:
			for _, id := range action.ids {
				require.GreaterOrEqual(t, id, action.value, "replacement rows must match the overwrite filter")
			}
			err = txn.Overwrite(t.Context(), rdr, nil,
				table.WithOverwriteFilter(iceberg.GreaterThanEqual(iceberg.Reference("id"), action.value)))
		case workflowActionDynamicOverwrite:
			err = txn.DynamicPartitionOverwrite(t.Context(), rdr, nil)
		}
	case workflowActionDeleteID:
		err = txn.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), action.value), nil)
	case workflowActionDeleteFrom:
		err = txn.Delete(t.Context(), iceberg.GreaterThanEqual(iceberg.Reference("id"), action.value), nil)
	case workflowActionRollbackPrevious:
		head := tbl.SnapshotByName(ref)
		require.NotNil(t, head, "cannot roll back a ref without a snapshot")
		require.NotNil(t, head.ParentSnapshotID, "workflow requires a prior snapshot")
		rollbackID = *head.ParentSnapshotID
		err = txn.RollbackToSnapshot(rollbackID)
	case workflowActionExpireSnapshots:
		err = txn.ExpireSnapshots(t.Context(), table.WithOlderThan(0), table.WithRetainLast(1), table.WithPostCommit(false))
	case workflowActionSetProperty:
		err = txn.SetProperties(map[string]string{action.property: action.propertyValue})
	case workflowActionRenameID:
		err = txn.UpdateSchema(true, false).RenameColumn([]string{"id"}, "key").Commit()
	default:
		t.Fatalf("unknown workflow action %d", action.kind)
	}
	require.NoError(t, err)

	updated, err := txn.Commit(t.Context())
	require.NoError(t, err)

	switch action.kind {
	case workflowActionAppend:
		states[ref] = sortedWorkflowIDs(append(slices.Clone(states[ref]), action.ids...))
	case workflowActionDeleteID:
		states[ref] = filterWorkflowIDs(states[ref], func(id int64) bool { return id != action.value })
	case workflowActionDeleteFrom:
		states[ref] = filterWorkflowIDs(states[ref], func(id int64) bool { return id < action.value })
	case workflowActionOverwrite:
		states[ref] = sortedWorkflowIDs(action.ids)
	case workflowActionOverwriteFrom:
		states[ref] = sortedWorkflowIDs(append(
			filterWorkflowIDs(states[ref], func(id int64) bool { return id < action.value }), action.ids...))
	case workflowActionDynamicOverwrite:
		replaced := make(map[int64]struct{}, len(action.ids))
		for _, id := range action.ids {
			replaced[id] = struct{}{}
		}
		states[ref] = sortedWorkflowIDs(append(filterWorkflowIDs(states[ref], func(id int64) bool {
			_, replace := replaced[id]

			return !replace
		}), action.ids...))
	case workflowActionRollbackPrevious:
		index := slices.IndexFunc(history[ref], func(checkpoint workflowCheckpoint) bool {
			return checkpoint.snapshotID == rollbackID
		})
		require.NotEqual(t, -1, index, "rollback target must have a model checkpoint")
		states[ref] = slices.Clone(history[ref][index].ids)
		history[ref] = history[ref][:index+1]
	case workflowActionExpireSnapshots, workflowActionSetProperty, workflowActionRenameID:
		// These change metadata without changing the rows visible from a ref.
	}

	if action.kind != workflowActionRollbackPrevious {
		after := updated.SnapshotByName(ref)
		if after != nil && (before == nil || after.SnapshotID != before.SnapshotID) {
			history[ref] = append(history[ref], workflowCheckpoint{
				snapshotID: after.SnapshotID,
				ids:        slices.Clone(states[ref]),
			})
		}
	}

	return updated
}

func filterWorkflowIDs(ids []int64, keep func(int64) bool) []int64 {
	filtered := make([]int64, 0, len(ids))
	for _, id := range ids {
		if keep(id) {
			filtered = append(filtered, id)
		}
	}

	return sortedWorkflowIDs(filtered)
}

func sortedWorkflowIDs(ids []int64) []int64 {
	if len(ids) == 0 {
		return nil
	}
	sorted := slices.Clone(ids)
	slices.Sort(sorted)

	return sorted
}

func workflowRecordReader(t *testing.T, tbl *table.Table, ids ...int64) array.RecordReader {
	t.Helper()

	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	fieldName := schema.Field(0).Name
	rows := make([]string, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, fmt.Sprintf(`{%q:%d}`, fieldName, id))
	}
	data, err := array.TableFromJSON(memory.DefaultAllocator, schema, []string{"[" + strings.Join(rows, ",") + "]"})
	require.NoError(t, err)
	t.Cleanup(data.Release)

	return array.NewTableReader(data, -1)
}

func workflowIDsOnRef(t *testing.T, tbl *table.Table, ref string) []int64 {
	t.Helper()

	scan, err := tbl.Scan().UseRef(ref)
	require.NoError(t, err)
	_, records, err := scan.ToArrowRecords(t.Context())
	require.NoError(t, err)

	var ids []int64
	for record, err := range records {
		require.NoError(t, err)
		column, ok := record.Column(0).(*array.Int64)
		require.True(t, ok, "first column must remain int64")
		ids = append(ids, column.Int64Values()...)
		record.Release()
	}

	return sortedWorkflowIDs(ids)
}

func newWorkflowTable(t *testing.T, formatVersion string) *table.Table {
	t.Helper()

	pathSegment := "100% complete#table?draft"
	partitionSegment := "partition:2026"
	if runtime.GOOS == "windows" {
		pathSegment = "100% complete#table-draft"
		partitionSegment = "partition-2026"
	}
	location := filepath.ToSlash(filepath.Join(t.TempDir(), pathSegment, partitionSegment))

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: iceberg.PartitionDataIDStart,
		Name: "id", Transform: iceberg.IdentityTransform{},
	})
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location, iceberg.Properties{
		table.PropertyFormatVersion:        formatVersion,
		table.CommitNumRetriesKey:          "2",
		table.CommitMinRetryWaitMsKey:      "1",
		table.CommitMaxRetryWaitMsKey:      "2",
		table.CommitTotalRetryTimeoutMsKey: "1000",
	})
	require.NoError(t, err)

	metaLocation := filepath.Join(location, "metadata", "v1.metadata.json")
	fsF := func(ctx context.Context) (iceio.IO, error) {
		return iceio.LoadFS(ctx, nil, location)
	}
	cat := &concurrentTestCatalog{metadata: meta, location: metaLocation, fsF: fsF}

	return table.New(table.Identifier{"db", "workflow"}, meta, metaLocation, fsF, cat)
}
