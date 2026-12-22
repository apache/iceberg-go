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
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"

	"github.com/pterm/pterm"
	"github.com/pterm/pterm/putils"
)

type Output interface {
	Identifiers([]table.Identifier)
	DescribeTable(*table.Table)
	DescribeView(*view.View)
	Files(ctx context.Context, tbl *table.Table, history bool)
	PlannedFiles(tbl *table.Table, tasks []table.FileScanTask)
	DescribeProperties(iceberg.Properties)
	Info(tbl *table.Table)
	Snapshots(tbl *table.Table)
	Refs(tbl *table.Table, filterType string)
	PartitionStats(tbl *table.Table, snapshotID *int64, all bool)
	ComputeStatsResult(result ComputeStatsResult)
	SchemaWithDefaults(schema *iceberg.Schema)
	ExpireSnapshotsResult(result ExpireSnapshotsResult)
	CleanOrphanFilesResult(result CleanOrphanFilesResult)
	RemoveDanglingDeletesResult(result RemoveDanglingDeletesResult)
	UpgradeResult(result UpgradeResult)
	RollbackResult(result RollbackResult)
	RefCreated(result RefCreatedResult)
	RefDeleted(result RefDeletedResult)
	Text(string)
	Schema(*iceberg.Schema)
	Spec(iceberg.PartitionSpec)
	Uuid(uuid.UUID)
	Error(error)
}

type textOutput struct{}

func snapshotSchemaText(schemaID *int) string {
	if schemaID == nil {
		return "unknown"
	}

	return strconv.Itoa(*schemaID)
}

// propertyRows returns one row per property, sorted by key so that the output
// does not change between runs.
func propertyRows(props iceberg.Properties) [][]string {
	rows := make([][]string, 0, len(props))
	for _, k := range slices.Sorted(maps.Keys(props)) {
		rows = append(rows, []string{k, props[k]})
	}

	return rows
}

func (textOutput) Identifiers(idlist []table.Identifier) {
	data := pterm.TableData{[]string{"IDs"}}
	for _, ids := range idlist {
		data = append(data, []string{strings.Join(ids, ".")})
	}

	pterm.DefaultTable.
		WithBoxed(true).
		WithHasHeader(true).
		WithHeaderRowSeparator("-").
		WithData(data).Render()
}

func (t textOutput) DescribeTable(tbl *table.Table) {
	propData := pterm.TableData{{"key", "value"}}
	propData = append(propData, propertyRows(tbl.Metadata().Properties())...)
	propTable := pterm.DefaultTable.
		WithHasHeader(true).
		WithHeaderRowSeparator("-").
		WithData(propData)

	snapshotList := pterm.LeveledList{}
	for _, s := range tbl.Metadata().Snapshots() {
		var manifest string
		if s.ManifestList != "" {
			manifest = ": " + s.ManifestList
		}

		snapshotList = append(snapshotList, pterm.LeveledListItem{
			Level: 0, Text: fmt.Sprintf("Snapshot %d, schema %s%s",
				s.SnapshotID, snapshotSchemaText(s.SchemaID), manifest),
		})
	}

	snapshotTreeNode := putils.TreeFromLeveledList(snapshotList)
	snapshotTreeNode.Text = "Snapshots"

	pterm.DefaultTable.
		WithData(pterm.TableData{
			{"Table format version", strconv.Itoa(tbl.Metadata().FormatVersion())},
			{"Metadata location", tbl.MetadataLocation()},
			{"Table UUID", tbl.Metadata().TableUUID().String()},
			{"Last updated", formatTimestampMillis(tbl.Metadata().LastUpdatedMillis())},
			{"Sort Order", tbl.SortOrder().String()},
			{"Partition Spec", tbl.Spec().String()},
		}).Render()

	t.Schema(tbl.Schema())
	snap := ""
	if tbl.CurrentSnapshot() != nil {
		snap = tbl.CurrentSnapshot().String()
	}
	pterm.DefaultTable.
		WithData(pterm.TableData{
			{"Current Snapshot", snap},
		}).Render()
	pterm.DefaultTree.WithRoot(snapshotTreeNode).Render()
	pterm.Println("Properties")
	propTable.Render()
}

func (t textOutput) DescribeView(v *view.View) {
	meta := v.Metadata()
	version := v.CurrentVersion()

	metadataData := pterm.TableData{
		{"View format version", strconv.Itoa(meta.FormatVersion())},
		{"Metadata location", v.MetadataLocation()},
		{"View UUID", meta.ViewUUID().String()},
		{"Location", v.Location()},
		{"Current version ID", strconv.FormatInt(meta.CurrentVersionID(), 10)},
	}

	if version != nil {
		metadataData = append(metadataData,
			[]string{"Default catalog", version.DefaultCatalog},
			[]string{"Default namespace", strings.Join(version.DefaultNamespace, ".")},
		)
	}

	pterm.DefaultTable.WithData(metadataData).Render()

	t.Schema(v.CurrentSchema())

	if version != nil {
		versionData := pterm.TableData{{"Dialect", "SQL"}}
		for _, repr := range version.Representations {
			versionData = append(versionData, []string{repr.Dialect, repr.SQL})
		}

		pterm.Println("Current version representations")
		pterm.DefaultTable.
			WithHasHeader(true).
			WithHeaderRowSeparator("-").
			WithData(versionData).Render()
	}

	pterm.Println("Properties")
	t.DescribeProperties(v.Properties())
}

func (t textOutput) Files(ctx context.Context, tbl *table.Table, history bool) {
	var snapshots []table.Snapshot
	if history {
		snapshots = tbl.Metadata().Snapshots()
	} else {
		snap := tbl.CurrentSnapshot()
		if snap != nil {
			snapshots = []table.Snapshot{*snap}
		}
	}

	snapshotTree := pterm.LeveledList{}
	for _, snap := range snapshots {
		manifest := snap.ManifestList
		if manifest != "" {
			manifest = ": " + manifest
		}

		snapshotTree = append(snapshotTree, pterm.LeveledListItem{
			Level: 0,
			Text: fmt.Sprintf("Snapshot %d, schema %s%s",
				snap.SnapshotID, snapshotSchemaText(snap.SchemaID), manifest),
		})

		afs, err := tbl.FS(ctx)
		if err != nil {
			t.Error(err)
			osExit(1)
		}
		manifestList, err := snap.Manifests(ctx, afs)
		if err != nil {
			t.Error(err)
			osExit(1)
		}

		for _, m := range manifestList {
			snapshotTree = append(snapshotTree, pterm.LeveledListItem{
				Level: 1, Text: "Manifest: " + m.FilePath(),
			})
			var iterErr error
			for e, err := range m.Entries(ctx, afs, false) {
				if err != nil {
					iterErr = err

					break
				}
				snapshotTree = append(snapshotTree, pterm.LeveledListItem{
					Level: 2, Text: "Datafile: " + e.DataFile().FilePath(),
				})
			}
			if iterErr != nil {
				t.Error(iterErr)
				osExit(1)
			}
		}
	}

	node := putils.TreeFromLeveledList(snapshotTree)
	node.Text = "Snapshots: " + strings.Join(tbl.Identifier(), ".")
	pterm.DefaultTree.WithRoot(node).Render()
}

func (t textOutput) PlannedFiles(tbl *table.Table, tasks []table.FileScanTask) {
	fileTree := pterm.LeveledList{}
	if snap := tbl.CurrentSnapshot(); snap != nil {
		fileTree = append(fileTree, pterm.LeveledListItem{
			Level: 0,
			Text:  fmt.Sprintf("Snapshot %d, schema %s", snap.SnapshotID, snapshotSchemaText(snap.SchemaID)),
		})

		for _, file := range plannedDataFiles(tasks) {
			fileTree = append(fileTree, pterm.LeveledListItem{
				Level: 1, Text: "Datafile: " + file.Path,
			})
			for _, del := range file.DeleteFiles {
				fileTree = append(fileTree, pterm.LeveledListItem{
					Level: 2, Text: "Deletefile: " + del,
				})
			}
		}
	}

	node := putils.TreeFromLeveledList(fileTree)
	node.Text = "Planned files: " + strings.Join(tbl.Identifier(), ".")
	pterm.DefaultTree.WithRoot(node).Render()
}

func (textOutput) DescribeProperties(props iceberg.Properties) {
	data := pterm.TableData{[]string{"Key", "Value"}}
	data = append(data, propertyRows(props)...)

	pterm.DefaultTable.
		WithBoxed(true).
		WithHasHeader(true).
		WithHeaderRowSeparator("-").
		WithData(data).Render()
}

func (textOutput) Text(val string) {
	fmt.Println(val)
}

func (textOutput) Schema(schema *iceberg.Schema) {
	schemaTree := pterm.LeveledList{}
	var addChildren func(iceberg.NestedField, int)
	addChildren = func(nf iceberg.NestedField, depth int) {
		if nested, ok := nf.Type.(iceberg.NestedType); ok {
			for _, n := range nested.Fields() {
				schemaTree = append(schemaTree, pterm.LeveledListItem{
					Level: depth, Text: n.String(),
				})
				addChildren(n, depth+1)
			}
		}
	}

	for _, f := range schema.Fields() {
		schemaTree = append(schemaTree, pterm.LeveledListItem{
			Level: 0, Text: f.String(),
		})
		addChildren(f, 1)
	}
	schemaTreeNode := putils.TreeFromLeveledList(schemaTree)
	schemaTreeNode.Text = "Current Schema, id=" + strconv.Itoa(schema.ID)
	pterm.DefaultTree.WithRoot(schemaTreeNode).Render()
}

func (textOutput) Spec(spec iceberg.PartitionSpec) {
	fmt.Println(spec)
}

func (textOutput) Uuid(u uuid.UUID) {
	if u.String() != "" {
		fmt.Println(u.String())
	} else {
		fmt.Println("missing")
	}
}

func (textOutput) Error(err error) {
	logFatal(err)
}

type jsonOutput struct{}

func (j jsonOutput) Identifiers(idList []table.Identifier) {
	type dataType struct {
		Identifiers []table.Identifier `json:"identifiers"`
	}

	data := dataType{Identifiers: idList}
	if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) DescribeTable(tbl *table.Table) {
	type dataType struct {
		Metadata         table.Metadata        `json:"metadata,omitempty"`
		MetadataLocation string                `json:"metadata-location,omitempty"`
		SortOrder        table.SortOrder       `json:"sort-order"`
		CurrentSnapshot  *table.Snapshot       `json:"current-snapshot,omitempty"`
		Spec             iceberg.PartitionSpec `json:"spec"`
		Schema           *iceberg.Schema       `json:"schema,omitempty"`
	}

	data := dataType{
		Metadata:         tbl.Metadata(),
		MetadataLocation: tbl.MetadataLocation(),
		SortOrder:        tbl.SortOrder(),
		CurrentSnapshot:  tbl.CurrentSnapshot(),
		Spec:             tbl.Spec(),
		Schema:           tbl.Schema(),
	}
	if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) DescribeView(v *view.View) {
	type dataType struct {
		Metadata         view.Metadata   `json:"metadata"`
		MetadataLocation string          `json:"metadata-location"`
		CurrentVersion   *view.Version   `json:"current-version"`
		Schema           *iceberg.Schema `json:"schema"`
	}

	data := dataType{
		Metadata:         v.Metadata(),
		MetadataLocation: v.MetadataLocation(),
		CurrentVersion:   v.CurrentVersion(),
		Schema:           v.CurrentSchema(),
	}

	if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) Files(ctx context.Context, tbl *table.Table, history bool) {
	if history {
		type dataType struct {
			Snapshots []table.Snapshot `json:"snapshots"`
		}

		data := dataType{
			Snapshots: tbl.Metadata().Snapshots(),
		}
		if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
			j.Error(err)
		}
	} else {
		type dataType struct {
			Snapshot *table.Snapshot `json:"snapshot"`
		}

		data := dataType{
			Snapshot: tbl.CurrentSnapshot(),
		}
		if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
			j.Error(err)
		}
	}
}

func (j jsonOutput) PlannedFiles(tbl *table.Table, tasks []table.FileScanTask) {
	type dataType struct {
		Snapshot *table.Snapshot `json:"snapshot"`
		Files    []plannedFile   `json:"files"`
	}

	data := dataType{
		Snapshot: tbl.CurrentSnapshot(),
		Files:    plannedDataFiles(tasks),
	}
	if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) DescribeProperties(props iceberg.Properties) {
	if err := json.NewEncoder(os.Stdout).Encode(props); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) Text(s string) {
	type dataType struct {
		Data string `json:"data"`
	}

	data := dataType{
		Data: s,
	}
	if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) Schema(schema *iceberg.Schema) {
	if err := json.NewEncoder(os.Stdout).Encode(schema); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) Spec(spec iceberg.PartitionSpec) {
	if err := json.NewEncoder(os.Stdout).Encode(spec); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) Uuid(u uuid.UUID) {
	type dataType struct {
		UUID uuid.UUID `json:"uuid"`
	}

	data := dataType{
		UUID: u,
	}
	if err := json.NewEncoder(os.Stdout).Encode(data); err != nil {
		j.Error(err)
	}
}

func (j jsonOutput) Error(err error) {
	logFatal(err)
}
