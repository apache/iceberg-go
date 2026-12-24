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
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/dv"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newRowDeltaTestTable(t *testing.T, formatVersion int) *table.Table {
	t.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, "s3://bucket/test",
		iceberg.Properties{table.PropertyFormatVersion: formatVersionStr(formatVersion)})
	require.NoError(t, err)

	return table.New(
		table.Identifier{"db", "test_table"},
		meta, "s3://bucket/test/metadata/v1.metadata.json",
		nil, nil,
	)
}

func newRowDeltaFloatingPointTestTable(t *testing.T) *table.Table {
	t.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "score", Type: iceberg.PrimitiveTypes.Float32, Required: false},
		iceberg.NestedField{ID: 3, Name: "ratio", Type: iceberg.PrimitiveTypes.Float64, Required: false},
	)

	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, "s3://bucket/test",
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	return table.New(
		table.Identifier{"db", "floating_key_test"},
		meta, "s3://bucket/test/metadata/v1.metadata.json",
		nil, nil,
	)
}

func newRowDeltaEqualityKeyValidationTable(t *testing.T) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	meta, err := table.NewMetadata(equalityDeleteKeyValidationSchema(), iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	return table.New(
		table.Identifier{"db", "equality_key_validation_test"},
		meta, location+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		&rowDeltaCatalog{metadata: meta},
	)
}

func formatVersionStr(v int) string {
	return string(rune('0' + v))
}

func buildDataFile(t *testing.T, path string) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, 10, 1024)
	require.NoError(t, err)

	return b.Build()
}

func buildPosDeleteFile(t *testing.T, path string) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, 5, 512)
	require.NoError(t, err)

	return b.Build()
}

func buildEqDeleteFile(t *testing.T, path string, fieldIDs []int) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, 3, 256)
	require.NoError(t, err)
	b.EqualityFieldIDs(fieldIDs)

	return b.Build()
}

func TestRowDeltaOperationDataOnly(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddRows(buildDataFile(t, "s3://bucket/data/file1.parquet"))

	assert.Equal(t, table.OpAppend, rd.Operation())
}

func TestRowDeltaOperationDeleteOnly(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddDeletes(buildPosDeleteFile(t, "s3://bucket/data/del1.parquet"))

	assert.Equal(t, table.OpDelete, rd.Operation())
}

func TestRowDeltaOperationBoth(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddRows(buildDataFile(t, "s3://bucket/data/file1.parquet"))
	rd.AddDeletes(buildPosDeleteFile(t, "s3://bucket/data/del1.parquet"))

	assert.Equal(t, table.OpOverwrite, rd.Operation())
}

func TestRowDeltaCommitEmpty(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil)

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "at least one data file or delete file")
}

func TestRowDeltaRejectsDuplicateDataFilePaths(t *testing.T) {
	for _, tt := range []struct {
		name     string
		separate bool
	}{
		{name: "same AddRows call"},
		{name: "separate AddRows calls", separate: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tbl := newRowDeltaTestTable(t, 2)
			rd := tbl.NewTransaction().NewRowDelta(nil)
			const path = "s3://bucket/test/data/duplicate.parquet"
			file := buildDataFile(t, path)
			if tt.separate {
				rd.AddRows(file)
				rd.AddRows(buildDataFile(t, path))
			} else {
				rd.AddRows(file, file)
			}

			err := rd.Commit(t.Context())
			require.ErrorIs(t, err, table.ErrDuplicateDataFiles)
			require.ErrorContains(t, err, "duplicate data file path")
		})
	}
}

func TestRowDeltaRejectsDataFileInDeletes(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddDeletes(buildDataFile(t, "s3://bucket/data/file1.parquet"))

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "expected delete file")
}

func TestRowDeltaRejectsDeleteFileInRows(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddRows(buildPosDeleteFile(t, "s3://bucket/data/del1.parquet"))

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "expected data file")
}

func TestRowDeltaAcceptsEqualityDeleteFiles(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddDeletes(buildEqDeleteFile(t, "s3://bucket/data/eq-del1.parquet", []int{1}))

	assert.Equal(t, table.OpDelete, rd.Operation())
}

func TestRowDeltaChaining(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil).
		AddRows(buildDataFile(t, "s3://bucket/data/file1.parquet")).
		AddDeletes(buildEqDeleteFile(t, "s3://bucket/data/eq-del1.parquet", []int{1}))

	assert.Equal(t, table.OpOverwrite, rd.Operation())
}

func TestRowDeltaRejectsDeleteFilesOnV1Table(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 1)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddDeletes(buildPosDeleteFile(t, "s3://bucket/data/del1.parquet"))

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "format version >= 2")
}

func TestRowDeltaAllowsDataOnlyOnV1Table(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 1)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddRows(buildDataFile(t, "s3://bucket/data/file1.parquet"))

	// Operation selection should work — data-only on v1 is fine.
	assert.Equal(t, table.OpAppend, rd.Operation())
}

func TestRowDeltaRejectsEqDeleteWithoutFieldIDs(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)

	// Build an equality delete file without setting EqualityFieldIDs
	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
		"s3://bucket/data/eq-del.parquet", iceberg.ParquetFile, nil, nil, nil, 3, 256)
	require.NoError(t, err)
	df := b.Build()

	rd := tbl.NewTransaction().NewRowDelta(nil)
	rd.AddDeletes(df)

	err = rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "non-empty EqualityFieldIDs")
}

func TestRowDeltaRejectsEqDeleteWithInvalidFieldID(t *testing.T) {
	tbl := newRowDeltaTestTable(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil)
	// Field ID 999 does not exist in the schema (which has fields 1 and 2)
	rd.AddDeletes(buildEqDeleteFile(t, "s3://bucket/data/eq-del.parquet", []int{999}))

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found in table schema")
}

func TestRowDeltaRejectsEqDeleteWithFloatAndDoubleFieldIDs(t *testing.T) {
	tbl := newRowDeltaFloatingPointTestTable(t)

	tests := []struct {
		name      string
		fieldID   int
		fieldName string
		fieldType string
	}{
		{name: "float", fieldID: 2, fieldName: "score", fieldType: "float"},
		{name: "double", fieldID: 3, fieldName: "ratio", fieldType: "double"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rd := tbl.NewTransaction().NewRowDelta(nil)
			rd.AddDeletes(buildEqDeleteFile(t, "s3://bucket/data/eq-del.parquet", []int{tt.fieldID}))

			err := rd.Commit(t.Context())
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			assert.ErrorContains(t, err, "eq-del.parquet")
			assert.ErrorContains(t, err, tt.fieldName)
			assert.ErrorContains(t, err, tt.fieldType)
		})
	}
}

func TestRowDeltaValidatesEqualityKeyShape(t *testing.T) {
	tbl := newRowDeltaEqualityKeyValidationTable(t)
	schema := tbl.Schema()

	for _, tt := range []struct {
		name     string
		fieldIDs []int
		want     string
	}{
		{name: "struct", fieldIDs: []int{equalityDeleteValidationFieldID(t, schema, "struct_key")}, want: "must be primitive"},
		{name: "list element", fieldIDs: []int{equalityDeleteValidationFieldID(t, schema, "items.element")}, want: "cannot be nested in items"},
		{name: "map key", fieldIDs: []int{equalityDeleteValidationFieldID(t, schema, "lookup.key")}, want: "cannot be nested in lookup"},
		{name: "map value", fieldIDs: []int{equalityDeleteValidationFieldID(t, schema, "lookup.value")}, want: "cannot be nested in lookup"},
		{name: "duplicate IDs", fieldIDs: []int{equalityDeleteValidationFieldID(t, schema, "id"), equalityDeleteValidationFieldID(t, schema, "id")}, want: "duplicate equality field ID"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rd := tbl.NewTransaction().NewRowDelta(nil)
			rd.AddDeletes(buildEqDeleteFile(t, tbl.Location()+"/data/eq-del.parquet", tt.fieldIDs))

			err := rd.Commit(t.Context())
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			assert.ErrorContains(t, err, tt.want)
		})
	}

	rd := tbl.NewTransaction().NewRowDelta(nil)
	optionalKeyID := equalityDeleteValidationFieldID(t, schema, "optional_record.key")
	rd.AddDeletes(buildEqDeleteFile(t, tbl.Location()+"/data/optional-key.parquet", []int{optionalKeyID}))
	require.NoError(t, rd.Commit(t.Context()), "optional keys under optional structs are valid")
}

// rowDeltaCatalog simulates catalog behavior for RowDelta commit tests.
type rowDeltaCatalog struct {
	metadata table.Metadata
}

func (m *rowDeltaCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	return nil, nil
}

func (m *rowDeltaCatalog) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	meta, err := table.UpdateTableMetadata(m.metadata, updates, "")
	if err != nil {
		return nil, "", err
	}

	m.metadata = meta

	return meta, "", nil
}

func newRowDeltaCommitTestTable(t *testing.T) *table.Table {
	t.Helper()

	return newRowDeltaCommitTestTableVersion(t, 2)
}

func newRowDeltaCommitTestTableVersion(t *testing.T, formatVersion int) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: formatVersionStr(formatVersion)})
	require.NoError(t, err)

	return table.New(
		table.Identifier{"db", "row_delta_test"},
		meta, location+"/metadata/v1.metadata.json",
		func(ctx context.Context) (iceio.IO, error) {
			return iceio.LocalFS{}, nil
		},
		&rowDeltaCatalog{meta},
	)
}

func TestRowDeltaCommitDataAndDeletes(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(iceberg.Properties{"custom-prop": "test"})
	rd.AddRows(buildDataFile(t, "s3://bucket/data/insert.parquet"))
	rd.AddDeletes(buildPosDeleteFile(t, "s3://bucket/data/pos-del.parquet"))

	require.NoError(t, rd.Commit(t.Context()))

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	assert.Equal(t, table.OpOverwrite, snap.Summary.Operation)
	assert.Equal(t, "1", snap.Summary.Properties["added-data-files"])
	assert.Equal(t, "1", snap.Summary.Properties["added-delete-files"])
	assert.Equal(t, "10", snap.Summary.Properties["added-records"])
}

func TestNewRowDeltaCopiesSnapshotProperties(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	snapshotProps := iceberg.Properties{"custom-prop": "initial"}
	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(snapshotProps)
	snapshotProps["custom-prop"] = "changed"
	snapshotProps["new-prop"] = "added"

	rd.AddRows(buildDataFile(t, "s3://bucket/data/insert.parquet"))
	require.NoError(t, rd.Commit(t.Context()))

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)
	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	assert.Equal(t, "initial", snap.Summary.Properties["custom-prop"])
	assert.NotContains(t, snap.Summary.Properties, "new-prop")
}

func TestRowDeltaCommitDataOnly(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddRows(
		buildDataFile(t, "s3://bucket/data/file1.parquet"),
		buildDataFile(t, "s3://bucket/data/file2.parquet"),
	)

	require.NoError(t, rd.Commit(t.Context()))

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	assert.Equal(t, table.OpAppend, snap.Summary.Operation)
	assert.Equal(t, "2", snap.Summary.Properties["added-data-files"])
	assert.Equal(t, "20", snap.Summary.Properties["added-records"])
}

func TestRowDeltaCommitDeletesOnly(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddDeletes(buildPosDeleteFile(t, "s3://bucket/data/pos-del.parquet"))

	require.NoError(t, rd.Commit(t.Context()))

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	assert.Equal(t, table.OpDelete, snap.Summary.Operation)
	assert.Equal(t, "1", snap.Summary.Properties["added-position-delete-files"])
	assert.Equal(t, "1", snap.Summary.Properties["added-delete-files"])
}

func TestRowDeltaCommitWithEqualityDeletes(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddRows(buildDataFile(t, "s3://bucket/data/insert.parquet"))
	rd.AddDeletes(buildEqDeleteFile(t, "s3://bucket/data/eq-del.parquet", []int{1}))

	require.NoError(t, rd.Commit(t.Context()))

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	assert.Equal(t, table.OpOverwrite, snap.Summary.Operation)
	assert.Equal(t, "1", snap.Summary.Properties["added-data-files"])
	assert.Equal(t, "1", snap.Summary.Properties["added-equality-delete-files"])
}

func TestRowDeltaManifestContents(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddRows(buildDataFile(t, "s3://bucket/data/insert.parquet"))
	rd.AddDeletes(buildPosDeleteFile(t, "s3://bucket/data/pos-del.parquet"))

	require.NoError(t, rd.Commit(t.Context()))

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	fs := iceio.LocalFS{}
	manifests, err := snap.Manifests(t.Context(), fs)
	require.NoError(t, err)

	// Should have separate data and delete manifests
	var dataManifests, deleteManifests int
	for _, m := range manifests {
		switch m.ManifestContent() {
		case iceberg.ManifestContentData:
			dataManifests++
		case iceberg.ManifestContentDeletes:
			deleteManifests++
		}
	}

	assert.Equal(t, 1, dataManifests, "expected 1 data manifest")
	assert.Equal(t, 1, deleteManifests, "expected 1 delete manifest")

	// Verify manifest entries have correct content types
	for _, m := range manifests {
		for e, err := range m.Entries(t.Context(), fs, true) {
			require.NoError(t, err)
			if m.ManifestContent() == iceberg.ManifestContentData {
				assert.Equal(t, iceberg.EntryContentData, e.DataFile().ContentType())
			} else {
				assert.Equal(t, iceberg.EntryContentPosDeletes, e.DataFile().ContentType())
			}
		}
	}
}

func TestRowDeltaMultipleCommitsOnSameTransaction(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	tx := tbl.NewTransaction()

	// First RowDelta: append data
	rd1 := tx.NewRowDelta(nil)
	rd1.AddRows(buildDataFile(t, "s3://bucket/data/batch1.parquet"))
	require.NoError(t, rd1.Commit(t.Context()))

	// Second RowDelta: append + delete
	rd2 := tx.NewRowDelta(nil)
	rd2.AddRows(buildDataFile(t, "s3://bucket/data/batch2.parquet"))
	rd2.AddDeletes(buildPosDeleteFile(t, "s3://bucket/data/del2.parquet"))
	require.NoError(t, rd2.Commit(t.Context()))

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	// The last RowDelta's operation should be reflected
	assert.Equal(t, table.OpOverwrite, snap.Summary.Operation)
	assert.Equal(t, strconv.Itoa(2), snap.Summary.Properties["total-data-files"])
}

// Why: a reused RowDelta builder re-stages every file it already holds,
// so a data file staged by the first Commit goes live twice.
// Condition: Commit is called a second time on the same builder, after a
// successful first call or after a failed one.
// Assertion: the second Commit fails with ErrInvalidOperation and stages
// nothing, so the table holds each file once.
func TestRowDeltaCommitSingleShot(t *testing.T) {
	t.Run("data files are not staged twice", func(t *testing.T) {
		tbl := newRowDeltaCommitTestTable(t)
		tx := tbl.NewTransaction()

		rd := tx.NewRowDelta(nil).AddRows(buildDataFile(t, "s3://bucket/data/f1.parquet"))
		require.NoError(t, rd.Commit(t.Context()))

		rd.AddRows(buildDataFile(t, "s3://bucket/data/f2.parquet"))
		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, table.ErrInvalidOperation)
		assert.Contains(t, err.Error(), "already called")

		result, err := tx.Commit(t.Context())
		require.NoError(t, err)

		snap := result.CurrentSnapshot()
		require.NotNil(t, snap)
		assert.Equal(t, "1", snap.Summary.Properties["total-data-files"])
		assert.Equal(t, "10", snap.Summary.Properties["total-records"])
	})

	t.Run("deletion vector supersession", func(t *testing.T) {
		tbl, location, dataPath, dv1 := newTableWithLiveDV(t)

		dv2 := writeDV(t, location, "dv-002.puffin", dataPath, []int64{0, 1})
		tx := tbl.NewTransaction()
		rd := tx.NewRowDelta(nil).AddDeletes(dv2).RemoveDeletes(dv1)
		require.NoError(t, rd.Commit(t.Context()))

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, table.ErrInvalidOperation)
		assert.Contains(t, err.Error(), "already called")

		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
		assertRowCount(t, tbl, 0)
	})

	t.Run("after a failed first call", func(t *testing.T) {
		tbl := newRowDeltaCommitTestTable(t)
		rd := tbl.NewTransaction().NewRowDelta(nil)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "at least one data file or delete file")

		rd.AddRows(buildDataFile(t, "s3://bucket/data/f1.parquet"))
		err = rd.Commit(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, table.ErrInvalidOperation)
		assert.Contains(t, err.Error(), "already called")
	})
}

// Why: a DV removal that cannot be resolved on the staged snapshot was
// always reported as "do not belong to the table", even when an earlier
// row delta in the same transaction had removed the DV.
// Condition: after an earlier row delta in the transaction removes a DV,
// a second row delta removes that DV, a DV that was never committed, or
// a DV removed before the transaction, on main and on a branch the
// transaction creates.
// Assertion: only the DV removed earlier in the transaction is reported
// as already removed; the others still do not belong to the table.
func TestRowDeltaRemoveDeletesMissingFromStagedSnapshot(t *testing.T) {
	const (
		removedEarlier = "already removed it"
		notInTable     = "do not belong to the table"
	)

	for _, branch := range []string{table.MainBranch, "feature"} {
		t.Run(branch, func(t *testing.T) {
			tbl, location, dataPath, dv1 := newTableWithLiveDV(t)

			dv2 := writeDV(t, location, "dv-002.puffin", dataPath, []int64{0, 1})
			tx := tbl.NewTransaction()
			require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dv2).RemoveDeletes(dv1).Commit(t.Context()))
			tbl, err := tx.Commit(t.Context())
			require.NoError(t, err)

			dv3 := writeDV(t, location, "dv-003.puffin", dataPath, []int64{0, 1})
			dv4 := writeDV(t, location, "dv-004.puffin", dataPath, []int64{0, 1})
			neverCommitted := writeDV(t, location, "dv-never.puffin", dataPath, []int64{1})

			tests := []struct {
				name      string
				remove    iceberg.DataFile
				want      string
				notWant   string
				invalidOp bool
			}{
				{"removed earlier in the transaction", dv2, removedEarlier, notInTable, true},
				{"never committed", neverCommitted, notInTable, removedEarlier, false},
				{"removed before the transaction", dv1, notInTable, removedEarlier, false},
			}
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					tx, err := tbl.NewTransactionOnBranch(branch)
					require.NoError(t, err)
					require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dv3).RemoveDeletes(dv2).Commit(t.Context()))

					err = tx.NewRowDelta(nil).AddDeletes(dv4).RemoveDeletes(tt.remove).Commit(t.Context())
					require.Error(t, err)
					assert.Contains(t, err.Error(), tt.want)
					assert.NotContains(t, err.Error(), tt.notWant)
					if tt.invalidOp {
						assert.ErrorIs(t, err, table.ErrInvalidOperation)
					} else {
						assert.NotErrorIs(t, err, table.ErrInvalidOperation)
					}
				})
			}
		})
	}
}

// writeParquetFile writes Arrow records to a Parquet file on local disk.
func writeParquetFile(t testing.TB, path string, sc *arrow.Schema, jsonData string) {
	t.Helper()

	writeParquetFileWithProperties(t, path, sc, jsonData, 0, nil)
}

func writeParquetFileWithProperties(
	t testing.TB,
	path string,
	sc *arrow.Schema,
	jsonData string,
	rowGroupSize int64,
	writerProps *parquet.WriterProperties,
) {
	t.Helper()

	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc, strings.NewReader(jsonData))
	require.NoError(t, err)
	defer rec.Release()

	fs := iceio.LocalFS{}
	fw, err := fs.Create(context.Background(), path)
	require.NoError(t, err)
	defer fw.Close()

	tbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer tbl.Release()

	if rowGroupSize <= 0 {
		rowGroupSize = rec.NumRows()
	}
	if writerProps == nil {
		writerProps = parquet.NewWriterProperties(parquet.WithStats(true))
	}

	require.NoError(t, pqarrow.WriteTable(tbl, fw, rowGroupSize, writerProps, pqarrow.DefaultWriterProps()))
}

func TestRowDeltaIntegrationPosDeleteRoundTrip(t *testing.T) {
	location := filepath.ToSlash(t.TempDir())

	// Schema: id (int64), data (string)
	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	meta, err := table.NewMetadata(iceSchema, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	cat := &rowDeltaCatalog{metadata: meta}
	tbl := table.New(
		table.Identifier{"db", "pos_del_roundtrip"},
		meta, location+"/metadata/v1.metadata.json",
		func(ctx context.Context) (iceio.IO, error) {
			return iceio.LocalFS{}, nil
		},
		cat,
	)

	// Step 1: Append 5 rows via normal append
	arrowSc, err := table.SchemaToArrowSchema(iceSchema, nil, false, false)
	require.NoError(t, err)

	dataPath := location + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[
		{"id": 1, "data": "alpha"},
		{"id": 2, "data": "beta"},
		{"id": 3, "data": "gamma"},
		{"id": 4, "data": "delta"},
		{"id": 5, "data": "epsilon"}
	]`)

	tx := tbl.NewTransaction()
	err = tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false)
	require.NoError(t, err)

	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	// Verify: 5 rows scannable
	assertRowCount(t, tbl, 5)

	// Step 2: Commit a position delete via RowDelta that removes rows 1 and 3
	// (0-indexed: positions 1 and 3 → "beta" and "delta")
	posDelArrowSc := table.PositionalDeleteArrowSchema
	posDelPath := location + "/data/pos-del-001.parquet"
	writeParquetFileWithProperties(t, posDelPath, posDelArrowSc, `[
		{"file_path": "`+dataPath+`", "pos": 1},
		{"file_path": "`+dataPath+`", "pos": 3}
	]`, 1, parquet.NewWriterProperties(
		parquet.WithStats(true),
		parquet.WithDictionaryDefault(false),
	))

	posDelBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		posDelPath, iceberg.ParquetFile, nil, nil, nil, 2, 256)
	require.NoError(t, err)
	posDelFile := posDelBuilder.Build()

	tx2 := tbl.NewTransaction()
	rd := tx2.NewRowDelta(nil)
	rd.AddDeletes(posDelFile)
	require.NoError(t, rd.Commit(t.Context()))

	tbl, err = tx2.Commit(t.Context())
	require.NoError(t, err)

	// Step 3: Scan and verify rows 1 and 3 (beta, delta) are deleted
	// Remaining: alpha (0), gamma (2), epsilon (4)
	assertRowCount(t, tbl, 3)

	// Verify the actual values
	_, itr, err := tbl.Scan(table.WithSelectedFields("id", "data")).ToArrowRecords(t.Context())
	require.NoError(t, err)

	var ids []int64
	var data []string
	for rec, err := range itr {
		require.NoError(t, err)
		idCol := rec.Column(0).(*array.Int64)
		dataCol := rec.Column(1).(*array.String)
		for i := range idCol.Len() {
			ids = append(ids, idCol.Value(i))
			data = append(data, dataCol.Value(i))
		}
		rec.Release()
	}

	assert.Equal(t, []int64{1, 3, 5}, ids, "expected rows at positions 0,2,4 (beta/delta deleted)")
	assert.Equal(t, []string{"alpha", "gamma", "epsilon"}, data)
}

// buildDVFile builds a deletion-vector manifest entry (puffin pos-delete
// with a referenced data file) without writing any bytes; for tests that
// only exercise metadata validation.
func buildDVFile(t *testing.T, path, refDataFile string) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
		path, iceberg.PuffinFile, nil, nil, nil, 2, 128)
	require.NoError(t, err)

	return b.ReferencedDataFile(refDataFile).
		ContentOffset(4).
		ContentSizeInBytes(64).
		Build()
}

// writeDV writes a single-blob deletion vector puffin file for dataPath
// and returns its manifest entry.
func writeDV(t *testing.T, location, name, dataPath string, positions []int64) iceberg.DataFile {
	t.Helper()

	w := dv.NewDVWriter(iceio.LocalFS{}, func(int32) *iceberg.PartitionSpec {
		return iceberg.UnpartitionedSpec
	})
	require.NoError(t, w.Add(dataPath, positions, 0, nil))
	files, err := w.Flush(t.Context(), location+"/data/"+name)
	require.NoError(t, err)
	require.Len(t, files, 1)

	return files[0]
}

// snapshotDeleteEntryFiles walks snap's delete manifests and returns
// the DataFiles of live (non-DELETED) and removed (DELETED) entries.
func snapshotDeleteEntryFiles(t *testing.T, snap *table.Snapshot, fs iceio.IO) (live, removed []iceberg.DataFile) {
	t.Helper()

	manifests, err := snap.Manifests(t.Context(), fs)
	require.NoError(t, err)

	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for e, err := range m.Entries(t.Context(), fs, false) {
			require.NoError(t, err)
			if e.Status() == iceberg.EntryStatusDELETED {
				removed = append(removed, e.DataFile())
			} else {
				live = append(live, e.DataFile())
			}
		}
	}

	return live, removed
}

// snapshotDVEntries walks snap's delete manifests and returns the paths
// of live (non-DELETED) and removed (DELETED) entries.
func snapshotDVEntries(t *testing.T, snap *table.Snapshot, fs iceio.IO) (live, removed []string) {
	t.Helper()

	liveFiles, removedFiles := snapshotDeleteEntryFiles(t, snap, fs)
	for _, df := range liveFiles {
		live = append(live, df.FilePath())
	}
	for _, df := range removedFiles {
		removed = append(removed, df.FilePath())
	}

	return live, removed
}

// refOf returns df's referenced data file, or "" when unset.
func refOf(df iceberg.DataFile) string {
	if r := df.ReferencedDataFile(); r != nil {
		return *r
	}

	return ""
}

// pathRefPairs maps entries to [path, referenced data file] pairs for
// order-insensitive assertions on shared-Puffin manifests.
func pathRefPairs(files []iceberg.DataFile) [][2]string {
	pairs := make([][2]string, 0, len(files))
	for _, df := range files {
		pairs = append(pairs, [2]string{df.FilePath(), refOf(df)})
	}

	return pairs
}

// newTableWithLiveDV builds a v3 table containing one data file with two
// rows and a live deletion vector hiding position 0, committed across
// two snapshots. Returns the table, its location, the data file path,
// and the live DV's manifest entry.
func newTableWithLiveDV(t *testing.T) (*table.Table, string, string, iceberg.DataFile) {
	t.Helper()

	tbl := newRowDeltaCommitTestTableVersion(t, 3)
	location := tbl.Location()

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := location + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[
		{"id": 1, "data": "alpha"},
		{"id": 2, "data": "beta"}
	]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	dv1 := writeDV(t, location, "dv-001.puffin", dataPath, []int64{0})
	tx2 := tbl.NewTransaction()
	require.NoError(t, tx2.NewRowDelta(nil).AddDeletes(dv1).Commit(t.Context()))
	tbl, err = tx2.Commit(t.Context())
	require.NoError(t, err)

	return tbl, location, dataPath, dv1
}

// newTableWithSharedPuffinDVs builds a v3 table with two 2-row data
// files whose deletion vectors (each hiding position 0) share a single
// multi-blob Puffin file: two live manifest entries with the same
// FilePath and distinct referenced data files. Returns the table, its
// location, the two data paths, and the two DV entries.
func newTableWithSharedPuffinDVs(t *testing.T) (*table.Table, string, string, string, iceberg.DataFile, iceberg.DataFile) {
	t.Helper()

	tbl := newRowDeltaCommitTestTableVersion(t, 3)
	location := tbl.Location()

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	pathA := location + "/data/data-a.parquet"
	pathB := location + "/data/data-b.parquet"
	writeParquetFile(t, pathA, arrowSc, `[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}]`)
	writeParquetFile(t, pathB, arrowSc, `[{"id": 3, "data": "gamma"}, {"id": 4, "data": "delta"}]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{pathA, pathB}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	w := dv.NewDVWriter(iceio.LocalFS{}, func(int32) *iceberg.PartitionSpec {
		return iceberg.UnpartitionedSpec
	})
	require.NoError(t, w.Add(pathA, []int64{0}, 0, nil))
	require.NoError(t, w.Add(pathB, []int64{0}, 0, nil))
	files, err := w.Flush(t.Context(), location+"/data/dv-shared.puffin")
	require.NoError(t, err)
	require.Len(t, files, 2)

	var dvA, dvB iceberg.DataFile
	for _, f := range files {
		switch refOf(f) {
		case pathA:
			dvA = f
		case pathB:
			dvB = f
		}
	}
	require.NotNil(t, dvA)
	require.NotNil(t, dvB)
	require.Equal(t, dvA.FilePath(), dvB.FilePath(), "both DVs must share one Puffin path")

	tx2 := tbl.NewTransaction()
	require.NoError(t, tx2.NewRowDelta(nil).AddDeletes(dvA, dvB).Commit(t.Context()))
	tbl, err = tx2.Commit(t.Context())
	require.NoError(t, err)

	return tbl, location, pathA, pathB, dvA, dvB
}

// scanSingleDVTask plans a scan of tbl and returns its single task's
// deletion-vector file paths.
func scanSingleDVTask(t *testing.T, tbl *table.Table) []string {
	t.Helper()

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)

	dvPaths := make([]string, 0, len(tasks[0].DeletionVectorFiles))
	for _, df := range tasks[0].DeletionVectorFiles {
		dvPaths = append(dvPaths, df.FilePath())
	}

	return dvPaths
}

// Why: the v3 spec allows one live DV per data file and requires a writer
// replacing a DV to add the superseding DV and remove the old one in the
// SAME snapshot; two-snapshot workarounds briefly resurrect rows.
// Condition: a v3 table with 5 rows and a live DV hiding position 1; a
// RowDelta adds a superseding DV for positions {1,3} and removes the old
// DV, then the transaction commits.
// Assertion: exactly one snapshot is produced with operation delete, the
// delete manifests carry one live DV (the replacement) and the superseded
// DV with status DELETED, the scanner plans exactly the replacement DV,
// whose contents hide positions 1 and 3, and the materialized scan
// returns only the three surviving rows.
func TestRowDeltaDVSupersessionSingleSnapshot(t *testing.T) {
	tbl := newRowDeltaCommitTestTableVersion(t, 3)
	location := tbl.Location()

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := location + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[
		{"id": 1, "data": "alpha"},
		{"id": 2, "data": "beta"},
		{"id": 3, "data": "gamma"},
		{"id": 4, "data": "delta"},
		{"id": 5, "data": "epsilon"}
	]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	assertRowCount(t, tbl, 5)

	// First DV: hide position 1 ("beta").
	dv1 := writeDV(t, location, "dv-001.puffin", dataPath, []int64{1})
	tx2 := tbl.NewTransaction()
	require.NoError(t, tx2.NewRowDelta(nil).AddDeletes(dv1).Commit(t.Context()))
	tbl, err = tx2.Commit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{dv1.FilePath()}, scanSingleDVTask(t, tbl))
	assertRowCount(t, tbl, 4)

	snapsBefore := len(tbl.Metadata().Snapshots())

	// Superseding DV: previous position 1 plus new position 3 ("delta").
	dv2 := writeDV(t, location, "dv-002.puffin", dataPath, []int64{1, 3})
	tx3 := tbl.NewTransaction()
	require.NoError(t, tx3.NewRowDelta(nil).AddDeletes(dv2).RemoveDeletes(dv1).Commit(t.Context()))
	tbl, err = tx3.Commit(t.Context())
	require.NoError(t, err)

	require.Len(t, tbl.Metadata().Snapshots(), snapsBefore+1,
		"supersession must produce a single snapshot")

	snap := tbl.CurrentSnapshot()
	require.NotNil(t, snap)
	assert.Equal(t, table.OpDelete, snap.Summary.Operation)
	assert.Equal(t, "1", snap.Summary.Properties["added-delete-files"])
	assert.Equal(t, "1", snap.Summary.Properties["removed-delete-files"])
	assert.Equal(t, "1", snap.Summary.Properties["added-dvs"])
	assert.Equal(t, "1", snap.Summary.Properties["removed-dvs"])
	assert.NotContains(t, snap.Summary.Properties, "added-position-delete-files")
	assert.NotContains(t, snap.Summary.Properties, "removed-position-delete-files")

	fs := iceio.LocalFS{}
	liveDVs, removedDVs := snapshotDVEntries(t, snap, fs)
	assert.Equal(t, []string{dv2.FilePath()}, liveDVs,
		"the data file must carry exactly one live DV: the replacement")
	assert.Equal(t, []string{dv1.FilePath()}, removedDVs,
		"the superseded DV must be recorded as DELETED in the same snapshot")

	// Row visibility: the scanner plans exactly the replacement DV, its
	// bitmap hides positions 1 and 3, and the materialized scan returns
	// the three surviving rows — ids 1/3/5.
	assert.Equal(t, []string{dv2.FilePath()}, scanSingleDVTask(t, tbl))

	bm, err := dv.ReadDV(t.Context(), fs, dv2)
	require.NoError(t, err)
	var hidden []uint64
	for pos := range bm.Positions() {
		hidden = append(hidden, pos)
	}
	assert.Equal(t, []uint64{1, 3}, hidden)

	assertRowCount(t, tbl, 3)
}

// Why: a deletion vector replaces the data file's previous one, so a writer
// that does not carry the old positions forward resurrects deleted rows.
// Condition: a data file has a live DV hiding position 0; a second DV hiding
// position 1 is written with the transaction's previous-deletes loader and
// committed with the writer's rewritten deletes removed.
// Assertion: the replacement DV holds positions 0 and 1, and both rows stay
// hidden.
func TestRowDeltaDVWriterMergesPreviousDeletionVector(t *testing.T) {
	tbl, location, dataPath, dv1 := newTableWithLiveDV(t)
	assertRowCount(t, tbl, 1)

	tx := tbl.NewTransaction()
	dv2, rewritten := writeDVWithPreviousDeletes(t, tx, location+"/data/dv-002.puffin", dataPath, 1)
	require.Len(t, rewritten, 1)
	assert.Equal(t, dv1.FilePath(), rewritten[0].FilePath())

	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dv2...).RemoveDeletes(rewritten...).Commit(t.Context()))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	bm, err := dv.ReadDV(t.Context(), iceio.LocalFS{}, dv2[0])
	require.NoError(t, err)
	assert.Equal(t, []uint64{0, 1}, slices.Collect(bm.Positions()))
	assertRowCount(t, tbl, 0)
}

// writeDVWithPreviousDeletes writes a deletion vector hiding position pos of dataPath through a
// writer loaded with tx's previous deletes, and returns it with the deletes it replaces.
func writeDVWithPreviousDeletes(t *testing.T, tx *table.Transaction, location, dataPath string, pos int64) ([]iceberg.DataFile, []iceberg.DataFile) {
	t.Helper()

	loader, err := tx.PreviousDeletesLoader(t.Context())
	require.NoError(t, err)

	w := dv.NewDVWriterWithPreviousDeletes(iceio.LocalFS{}, func(int32) *iceberg.PartitionSpec {
		return iceberg.UnpartitionedSpec
	}, loader)
	require.NoError(t, w.AddPosition(dataPath, pos, 0, nil))
	dvs, err := w.Flush(t.Context(), location)
	require.NoError(t, err)
	require.Len(t, dvs, 1)

	return dvs, w.RewrittenDeletes()
}

// dataFilePathWithCount returns the path of the table's only data file holding count rows.
func dataFilePathWithCount(t *testing.T, tbl *table.Table, count int64) string {
	t.Helper()

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	var paths []string
	for _, task := range tasks {
		if task.File.Count() == count {
			paths = append(paths, task.File.FilePath())
		}
	}
	require.Len(t, paths, 1)

	return paths[0]
}

// Why: readers ignore v2 position deletes once a data file has a deletion vector, so on a table
// upgraded from v2 the file's first DV must carry their positions forward.
// Condition: a v2 position delete hides id=1 (position 0); after the upgrade a DV hiding id=2
// (position 1) is written with the transaction's previous-deletes loader.
// Assertion: the DV holds positions 0 and 1, id=1 stays deleted, and no delete file is returned for
// removal, since RowDelta only removes deletion vectors.
func TestRowDeltaDVWriterMergesUpgradedPositionDeletes(t *testing.T) {
	tbl := appendRows(t, newMergeOnReadTestTableVersion(t, "2"), abcde)
	tbl = deleteID(t, tbl, 1)
	tbl = upgradeToV3(t, tbl)
	dataPath := dataFilePathWithCount(t, tbl, 5)

	tx := tbl.NewTransaction()
	dvs, rewritten := writeDVWithPreviousDeletes(t, tx, tbl.Location()+"/data/dv-001.puffin", dataPath, 1)
	assert.Empty(t, rewritten)

	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dvs...).Commit(t.Context()))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	bm, err := dv.ReadDV(t.Context(), iceio.LocalFS{}, dvs[0])
	require.NoError(t, err)
	assert.Equal(t, []uint64{0, 1}, slices.Collect(bm.Positions()))
	assert.Equal(t, []int64{3, 4, 5}, idsInTable(t, tbl), "the pre-upgrade delete of id=1 must survive")
}

// Why: a partition-scoped position delete file can cover several data files, so a DV for one of
// them must take over its positions for that file only and leave the file live for the others.
// Condition: one v2 position delete file hides id=1 in the first data file and id=4 in the second;
// after the upgrade a DV hiding id=2 in the first file is written with the loader.
// Assertion: the DV holds positions 0 and 1, the shared delete file stays live, and id=4 stays
// deleted.
func TestRowDeltaDVWriterKeepsSharedPositionDeleteFile(t *testing.T) {
	tbl := newMergeOnReadTestTableVersion(t, "2")
	tbl = appendRows(t, tbl, `[{"id":1,"data":"a"},{"id":2,"data":"b"},{"id":3,"data":"c"}]`)
	tbl = appendRows(t, tbl, `[{"id":4,"data":"d"},{"id":5,"data":"e"}]`)
	tbl, err := tbl.Delete(t.Context(), iceberg.IsIn(iceberg.Reference("id"), int64(1), int64(4)), nil)
	require.NoError(t, err)
	require.Equal(t, 1, livePositionDeleteFiles(t, tbl), "one delete file must cover both data files")
	tbl = upgradeToV3(t, tbl)
	dataPath := dataFilePathWithCount(t, tbl, 3)

	tx := tbl.NewTransaction()
	dvs, rewritten := writeDVWithPreviousDeletes(t, tx, tbl.Location()+"/data/dv-001.puffin", dataPath, 1)
	assert.Empty(t, rewritten)

	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dvs...).Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	bm, err := dv.ReadDV(t.Context(), iceio.LocalFS{}, dvs[0])
	require.NoError(t, err)
	assert.Equal(t, []uint64{0, 1}, slices.Collect(bm.Positions()))
	assert.Equal(t, 1, livePositionDeleteFiles(t, tbl), "the second data file still needs the shared delete file")
	assert.Equal(t, []int64{3, 5}, idsInTable(t, tbl))
}

// Why: removing a DV without publishing a superseding DV for the same
// data file would resurrect the rows the removed DV was hiding.
// Condition: a RowDelta removes a live DV while adding either no DV at
// all or a DV that references a different data file.
// Assertion: Commit fails with a replacement-required error before any
// snapshot work happens.
func TestRowDeltaRemoveDeletesRequiresReplacement(t *testing.T) {
	t.Run("no added deletes", func(t *testing.T) {
		tbl, _, _, dv1 := newTableWithLiveDV(t)
		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddRows(buildDataFile(t, "s3://bucket/data/new.parquet")).
			RemoveDeletes(dv1)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no replacement deletion vector")
	})

	t.Run("replacement references a different data file", func(t *testing.T) {
		tbl, location, _, dv1 := newTableWithLiveDV(t)
		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(buildDVFile(t, location+"/data/dv-002.puffin", "s3://bucket/data/other.parquet")).
			RemoveDeletes(dv1)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no replacement deletion vector")
	})

	t.Run("removal-only delta", func(t *testing.T) {
		tbl, _, _, dv1 := newTableWithLiveDV(t)
		rd := tbl.NewTransaction().NewRowDelta(nil).RemoveDeletes(dv1)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no replacement deletion vector",
			"a removal-only delta must fail with the replacement-required error, not the empty-delta error")
	})
}

// Why: committing a replacement DV while the data file's current live
// DV stays live would put two live DVs on one data file, which the v3
// spec forbids and scan planning rejects; the same holds for two added
// replacements targeting one data file in a single delta.
// Condition: a supersession delta that (a) adds a replacement DV for a
// data file whose live DV is not in RemoveDeletes, or (b) adds two
// replacement DVs referencing the same data file.
// Assertion: Commit fails identifying the surviving live DV (a) or the
// duplicated reference (b).
func TestRowDeltaRemoveDeletesRejectsSurvivingLiveDV(t *testing.T) {
	t.Run("replacement added while live DV not removed (with RemoveDeletes)", func(t *testing.T) {
		tbl, location, pathA, pathB, dvA, _ := newTableWithSharedPuffinDVs(t)

		// Supersede A's DV, but also add a replacement for B without
		// removing B's live DV.
		dvA2 := writeDV(t, location, "dv-a2.puffin", pathA, []int64{0, 1})
		dvB2 := writeDV(t, location, "dv-b2.puffin", pathB, []int64{0, 1})
		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(dvA2, dvB2).
			RemoveDeletes(dvA)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is not removed by this row delta")
		assert.Contains(t, err.Error(), pathB)
	})

	t.Run("replacement added while live DV not removed (without RemoveDeletes)", func(t *testing.T) {
		tbl, location, pathA, _, _, _ := newTableWithSharedPuffinDVs(t)

		// Add a replacement DV for A's live DV without removing the live one.
		// This should fail in the fast-append path (no RemoveDeletes called).
		dvA2 := writeDV(t, location, "dv-a2.puffin", pathA, []int64{0, 1})
		rd := tbl.NewTransaction().NewRowDelta(nil).AddDeletes(dvA2)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is not removed by this row delta")
		assert.Contains(t, err.Error(), pathA)
	})

	t.Run("two replacements for one data file", func(t *testing.T) {
		tbl, location, dataPath, dv1 := newTableWithLiveDV(t)

		rep1 := writeDV(t, location, "dv-002.puffin", dataPath, []int64{0, 1})
		rep2 := buildDVFile(t, location+"/data/dv-003.puffin", dataPath)
		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(rep1, rep2).
			RemoveDeletes(dv1)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "multiple added deletion vectors reference data file "+dataPath)
	})
}

// Why: supersession in the fast-append path (no RemoveDeletes called)
// must still enforce the one-live-DV-per-data-file invariant and require
// explicit removal of the live DV.
// Condition: a RowDelta adds a replacement DV for a data file with a live
// DV, without calling RemoveDeletes.
// Assertion: Commit fails with the same error as the RemoveDeletes case,
// directing the caller to remove the superseded DV. With RemoveDeletes,
// the same operation succeeds.
func TestRowDeltaFastAppendRejectsDVSupersessionWithoutRemoval(t *testing.T) {
	tbl, location, dataPath, dv1 := newTableWithLiveDV(t)

	// Add a replacement DV without removing the live one.
	rep := writeDV(t, location, "dv-002.puffin", dataPath, []int64{0, 1})
	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil).AddDeletes(rep)

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is not removed by this row delta")
	assert.Contains(t, err.Error(), "superseded entry must be removed in the same snapshot")

	// With RemoveDeletes, the same operation succeeds.
	rep2 := writeDV(t, location, "dv-003.puffin", dataPath, []int64{0, 1})
	tx2 := tbl.NewTransaction()
	rd2 := tx2.NewRowDelta(nil).AddDeletes(rep2).RemoveDeletes(dv1)
	require.NoError(t, rd2.Commit(t.Context()))

	result, err := tx2.Commit(t.Context())
	require.NoError(t, err)
	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	fs := iceio.LocalFS{}
	live, removed := snapshotDVEntries(t, snap, fs)
	assert.Equal(t, []string{rep2.FilePath()}, live)
	assert.Equal(t, []string{dv1.FilePath()}, removed)
}

// Why: the fast-append path now prevents tables from being corrupted with
// duplicate DVs for the same data file. Previously, duplicate entries could
// be added through the unvalidated plain AddDeletes path, violating the
// one-live-DV-per-data-file invariant. Now this is detected immediately.
// Condition: a RowDelta attempts to add a replacement DV for a data file
// that already has a live DV without removing the live one.
// Assertion: Commit fails in the fast-append path itself, before any
// corruption can occur.
func TestRowDeltaRemoveDeletesCorruptDuplicateLiveDVs(t *testing.T) {
	t.Run("duplicate entries at one path prevented", func(t *testing.T) {
		tbl, _, dataPath, dv1 := newTableWithLiveDV(t)

		// Attempt to re-add the same DV without removing the live one.
		// This now fails in the fast-append validation, preventing corruption.
		tx := tbl.NewTransaction()
		rd := tx.NewRowDelta(nil).AddDeletes(dv1)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is not removed by this row delta",
			"adding a duplicate DV for the same data file must fail in the fast-append path")
		assert.Contains(t, err.Error(), dataPath)
	})

	t.Run("duplicate entries at two paths prevented", func(t *testing.T) {
		tbl, location, dataPath, _ := newTableWithLiveDV(t)

		// Attempt to add a second live DV for the same data file
		// at a different Puffin path, without removing the first.
		// This now fails in the fast-append validation, preventing corruption.
		dv1b := writeDV(t, location, "dv-001b.puffin", dataPath, []int64{0})
		tx := tbl.NewTransaction()
		rd := tx.NewRowDelta(nil).AddDeletes(dv1b)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is not removed by this row delta",
			"adding a second DV for the same data file must fail in the fast-append path")
		assert.Contains(t, err.Error(), dataPath)
	})
}

// Why: RemoveDeletes resolves removals against the snapshot the writer
// built on, so a commit carrying them must fail on a CAS conflict
// instead of refresh-and-replaying — a replay would inherit the peer's
// replacement DV from the fresh base while the stale removal replays
// as a no-op, stranding two live DVs on one data file.
// Condition: two writers stage supersessions of the same live DV from
// the same view via RowDelta.RemoveDeletes; the peer commits first;
// the stale writer commits with retries enabled.
// Assertion: the stale commit fails wrapping ErrCommitFailed after
// exactly one CommitTable attempt, and the committed table carries
// exactly one live DV — the peer's.
func TestRowDeltaRemoveDeletesFailsInsteadOfReplaying(t *testing.T) {
	ctx := t.Context()
	tbl, cat := newNoReplayV3Table(t)
	tbl = appendTenRows(t, tbl)
	location := tbl.Location()

	tasks, err := tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	dataPath := tasks[0].File.FilePath()

	// Baseline DV hides position 0.
	dv1 := writeDV(t, location, "dv-001.puffin", dataPath, []int64{0})
	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dv1).Commit(ctx))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	// Stage the stale writer's supersession first, from the current view.
	dvStale := writeDV(t, location, "dv-stale.puffin", dataPath, []int64{0, 2})
	staleTxn := tbl.NewTransaction()
	require.NoError(t, staleTxn.NewRowDelta(nil).AddDeletes(dvStale).RemoveDeletes(dv1).Commit(ctx))

	// Peer supersedes dv1 from the same view and wins the race.
	dvPeer := writeDV(t, location, "dv-peer.puffin", dataPath, []int64{0, 1})
	peerTxn := tbl.NewTransaction()
	require.NoError(t, peerTxn.NewRowDelta(nil).AddDeletes(dvPeer).RemoveDeletes(dv1).Commit(ctx))
	_, err = peerTxn.Commit(ctx)
	require.NoError(t, err)

	attemptsBefore := cat.attempts.Load()
	_, err = staleTxn.Commit(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, table.ErrCommitFailed)
	assert.Equal(t, attemptsBefore+1, cat.attempts.Load(),
		"a RowDelta carrying DV removals must fail on the first CAS conflict, not refresh-and-replay")

	// The table is uncorrupted: exactly one live DV — the peer's.
	committed, err := cat.LoadTable(ctx, table.Identifier{"db", "no_replay_removals"})
	require.NoError(t, err)
	assert.Equal(t, []string{dvPeer.FilePath() + " -> " + dataPath},
		deleteEntriesReferencing(t, committed, map[string]struct{}{dataPath: {}}),
		"the data file must carry exactly one live DV: the peer's")
}

func TestRowDeltaRejectsInvalidDeletionVector(t *testing.T) {
	const (
		dataPath = "s3://bucket/data/insert.parquet"
		dvPath   = "s3://bucket/data/dv-001.puffin"
	)
	offset, length := int64(4), int64(64)
	negativeOffset, zeroLength := int64(-1), int64(0)

	tests := []struct {
		name          string
		formatVersion int
		rows          []iceberg.DataFile
		deletes       []iceberg.DataFile
		errContains   string
	}{
		{
			name:          "deletion vector alone on v2",
			formatVersion: 2,
			deletes:       []iceberg.DataFile{buildDVFile(t, dvPath, dataPath)},
			errContains:   "requires table format version >= 3",
		},
		{
			name:          "deletion vector beside valid files on v2",
			formatVersion: 2,
			rows:          []iceberg.DataFile{buildDataFile(t, dataPath)},
			deletes: []iceberg.DataFile{
				buildPosDeleteFile(t, "s3://bucket/data/pos-del.parquet"),
				buildEqDeleteFile(t, "s3://bucket/data/eq-del.parquet", []int{1}),
				buildDVFile(t, dvPath, dataPath),
			},
			errContains: "requires table format version >= 3",
		},
		{
			name:          "format version check precedes field checks on v2",
			formatVersion: 2,
			deletes:       []iceberg.DataFile{newRewriteDeletionVector(t, dvPath, "", nil, nil)},
			errContains:   "requires table format version >= 3",
		},
		{
			// v1 rejects every delete file before the DV check is reached.
			name:          "deletion vector on v1",
			formatVersion: 1,
			deletes:       []iceberg.DataFile{buildDVFile(t, dvPath, dataPath)},
			errContains:   "format version >= 2",
		},
		{
			name:          "missing referenced data file on v3",
			formatVersion: 3,
			deletes:       []iceberg.DataFile{newRewriteDeletionVector(t, dvPath, "", &offset, &length)},
			errContains:   "missing referenced_data_file",
		},
		{
			name:          "missing content offset on v3",
			formatVersion: 3,
			deletes:       []iceberg.DataFile{newRewriteDeletionVector(t, dvPath, dataPath, nil, &length)},
			errContains:   "missing content_offset",
		},
		{
			name:          "negative content offset on v3",
			formatVersion: 3,
			deletes:       []iceberg.DataFile{newRewriteDeletionVector(t, dvPath, dataPath, &negativeOffset, &length)},
			errContains:   "invalid content_offset -1",
		},
		{
			name:          "missing content size on v3",
			formatVersion: 3,
			deletes:       []iceberg.DataFile{newRewriteDeletionVector(t, dvPath, dataPath, &offset, nil)},
			errContains:   "missing content_size_in_bytes",
		},
		{
			name:          "nonpositive content size on v3",
			formatVersion: 3,
			deletes:       []iceberg.DataFile{newRewriteDeletionVector(t, dvPath, dataPath, &offset, &zeroLength)},
			errContains:   "invalid content_size_in_bytes 0",
		},
		{
			name:          "parquet position delete on v3",
			formatVersion: 3,
			deletes:       []iceberg.DataFile{buildPosDeleteFile(t, "s3://bucket/data/pos-del.parquet")},
			errContains:   "must be a deletion vector for v3 table",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := newRowDeltaCommitTestTableVersion(t, tt.formatVersion)

			rd := tbl.NewTransaction().NewRowDelta(nil).AddRows(tt.rows...).AddDeletes(tt.deletes...)

			err := rd.Commit(t.Context())
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.errContains)
			assert.Empty(t, writtenManifests(t, tbl.Location()), "a rejected row delta must not leave manifests behind")

			validTx := tbl.NewTransaction()
			require.NoError(t, validTx.NewRowDelta(nil).AddRows(buildDataFile(t, dataPath)).Commit(t.Context()))
			assert.NotEmpty(t, writtenManifests(t, tbl.Location()), "the same probe must observe the manifests a successful commit writes")
		})
	}
}

func TestRowDeltaAcceptsDeletionVectorOnV3(t *testing.T) {
	tbl := newRowDeltaCommitTestTableVersion(t, 3)
	dataPath := tbl.Location() + "/data/insert.parquet"
	dvPath := tbl.Location() + "/data/dv-001.puffin"

	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(buildDVFile(t, dvPath, dataPath)).Commit(t.Context()))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := tbl.CurrentSnapshot()
	require.NotNil(t, snap)

	live, removed := snapshotDeleteEntryFiles(t, snap, iceio.LocalFS{})
	assert.Empty(t, removed)
	require.Len(t, live, 1)
	assert.Equal(t, dvPath, live[0].FilePath())
	assert.Equal(t, dataPath, refOf(live[0]))
}

// Why: deletion vectors exist only in format v3; a v2 table cannot
// carry the entries RemoveDeletes targets, and the error should say so
// instead of failing resolution with a confusing lookup error.
// Condition: a v2 table commits a RowDelta with a removal.
// Assertion: Commit fails with a format-version error.
func TestRowDeltaRemoveDeletesRequiresV3(t *testing.T) {
	tbl := newRowDeltaCommitTestTableVersion(t, 2)
	rd := tbl.NewTransaction().NewRowDelta(nil).
		AddDeletes(buildPosDeleteFile(t, "s3://bucket/data/pos-del.parquet")).
		RemoveDeletes(buildDVFile(t, "s3://bucket/data/dv-001.puffin", "s3://bucket/data/data-001.parquet"))

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "format version >= 3")
}

// Why: only DV supersession is safe to express through a RowDelta;
// expunging plain position or equality delete files needs the rewrite
// path's data-file validation. The check must classify the LIVE entry,
// not the caller's copy, so a stale copy cannot smuggle a non-DV
// removal through.
// Condition: the table's live delete entry is a plain Parquet
// pos-delete file; a RowDelta removes it (caller copy claims it is a
// DV) while adding a valid DV.
// Assertion: Commit fails identifying the live entry as not a DV.
func TestRowDeltaRemoveDeletesRejectsNonDV(t *testing.T) {
	tbl := newRowDeltaCommitTestTableVersion(t, 2)
	location := tbl.Location()

	// v3 rejects new Parquet pos-deletes, so the live one predates an upgrade.
	posDelPath := location + "/data/pos-del-001.parquet"
	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).
		AddDeletes(buildPosDeleteFile(t, posDelPath)).Commit(t.Context()))
	require.NoError(t, tx.UpgradeFormatVersion(3))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	// The caller's copy carries DV-shaped metadata for the live plain
	// pos-delete's path; classification must follow the live entry.
	disguised := buildDVFile(t, posDelPath, "s3://bucket/data/data-001.parquet")
	rd := tbl.NewTransaction().NewRowDelta(nil).
		AddDeletes(buildDVFile(t, location+"/data/dv-001.puffin", "s3://bucket/data/data-001.parquet")).
		RemoveDeletes(disguised)

	err = rd.Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "only deletion vectors can be removed")
}

// Why: replacement pairing must be validated against the referenced
// data file recorded by the LIVE manifest entry; trusting the caller's
// copy lets a stale or forged DataFile with a real path but a wrong
// referenced_data_file remove an unrelated live DV.
// Condition: removed files whose paths resolve to live DVs but whose
// caller-side referenced_data_file metadata is wrong.
// Assertion: a stale copy still pairs correctly per the live entry and
// the commit succeeds; a forged reference cannot satisfy pairing with a
// replacement for a different data file, so the unrelated DV survives.
func TestRowDeltaRemoveDeletesStaleReference(t *testing.T) {
	t.Run("stale metadata pairs against the live entry", func(t *testing.T) {
		tbl, location, dataPath, dv1 := newTableWithLiveDV(t)

		// Same path as the live DV, wrong referenced data file.
		stale := buildDVFile(t, dv1.FilePath(), "s3://bucket/data/bogus.parquet")
		replacement := writeDV(t, location, "dv-002.puffin", dataPath, []int64{0, 1})

		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).
			AddDeletes(replacement).RemoveDeletes(stale).Commit(t.Context()))
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)

		live, removed := snapshotDVEntries(t, tbl.CurrentSnapshot(), iceio.LocalFS{})
		assert.Equal(t, []string{replacement.FilePath()}, live,
			"the live DV pairs with the replacement per the live entry's reference")
		assert.Equal(t, []string{dv1.FilePath()}, removed)
	})

	t.Run("forged reference cannot remove an unrelated DV", func(t *testing.T) {
		tbl := newRowDeltaCommitTestTableVersion(t, 3)
		location := tbl.Location()

		arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
		require.NoError(t, err)

		pathA := location + "/data/data-a.parquet"
		pathB := location + "/data/data-b.parquet"
		writeParquetFile(t, pathA, arrowSc, `[{"id": 1, "data": "alpha"}, {"id": 2, "data": "beta"}]`)
		writeParquetFile(t, pathB, arrowSc, `[{"id": 3, "data": "gamma"}, {"id": 4, "data": "delta"}]`)

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{pathA, pathB}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)

		dvA := writeDV(t, location, "dv-a.puffin", pathA, []int64{0})
		dvB := writeDV(t, location, "dv-b.puffin", pathB, []int64{0})
		tx2 := tbl.NewTransaction()
		require.NoError(t, tx2.NewRowDelta(nil).AddDeletes(dvA, dvB).Commit(t.Context()))
		tbl, err = tx2.Commit(t.Context())
		require.NoError(t, err)

		// Forged copy: dvB's real path, but claims to reference data
		// file A — for which the delta does add a replacement. Pairing
		// against the caller's copy would remove dvB and strand data
		// file B's deletes.
		forged := buildDVFile(t, dvB.FilePath(), pathA)
		replacementA := writeDV(t, location, "dv-a2.puffin", pathA, []int64{0, 1})

		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(replacementA).RemoveDeletes(forged)

		err = rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no replacement deletion vector for data file "+pathB,
			"pairing must use the live entry's referenced data file")

		// The unrelated DV is untouched: still live on the branch head.
		live, removed := snapshotDVEntries(t, tbl.CurrentSnapshot(), iceio.LocalFS{})
		assert.ElementsMatch(t, []string{dvA.FilePath(), dvB.FilePath()}, live)
		assert.Empty(t, removed)
	})
}

// Why: a multi-blob Puffin file legally carries DVs for several data
// files under one path, one manifest entry each; removal identity must
// be (file path, referenced data file), or superseding one blob would
// silently drop its siblings' entries and resurrect their deleted rows.
// Condition: a v3 table where data files A and B carry DVs in one
// shared Puffin file, then RowDeltas that supersede one blob, both
// blobs, or misidentify a blob.
// Assertion: superseding A's DV alone produces a single snapshot where
// A's old entry is DELETED while B's entry at the SAME path stays live
// and B's rows stay hidden; both blobs can be superseded in one delta;
// removals that cannot identify exactly one live entry fail.
func TestRowDeltaRemoveDeletesSharedPuffin(t *testing.T) {
	fs := iceio.LocalFS{}

	t.Run("superseding one blob leaves siblings live", func(t *testing.T) {
		tbl, location, pathA, pathB, dvA, dvB := newTableWithSharedPuffinDVs(t)
		snapsBefore := len(tbl.Metadata().Snapshots())

		dvA2 := writeDV(t, location, "dv-a2.puffin", pathA, []int64{0, 1})
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dvA2).RemoveDeletes(dvA).Commit(t.Context()))
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)
		require.Len(t, tbl.Metadata().Snapshots(), snapsBefore+1,
			"supersession must produce a single snapshot")

		live, removed := snapshotDeleteEntryFiles(t, tbl.CurrentSnapshot(), fs)
		assert.ElementsMatch(t, [][2]string{
			{dvA2.FilePath(), pathA},
			{dvB.FilePath(), pathB},
		}, pathRefPairs(live),
			"B's entry at the shared Puffin path must survive A's supersession")
		assert.Equal(t, [][2]string{{dvA.FilePath(), pathA}}, pathRefPairs(removed),
			"only A's entry may be recorded as DELETED")

		// B's rows stay hidden: the scanner still plans B's blob of the
		// shared Puffin, and its bitmap still hides position 0.
		tasks, err := tbl.Scan().PlanFiles(t.Context())
		require.NoError(t, err)
		require.Len(t, tasks, 2)
		for _, task := range tasks {
			require.Len(t, task.DeletionVectorFiles, 1)
			planned := task.DeletionVectorFiles[0]
			switch task.File.FilePath() {
			case pathA:
				assert.Equal(t, dvA2.FilePath(), planned.FilePath())
			case pathB:
				assert.Equal(t, dvB.FilePath(), planned.FilePath())
				assert.Equal(t, pathB, refOf(planned))
				bm, err := dv.ReadDV(t.Context(), fs, planned)
				require.NoError(t, err)
				assert.True(t, bm.Contains(0), "B's deleted row must stay hidden")
				assert.EqualValues(t, 1, bm.Cardinality())
			default:
				t.Fatalf("unexpected data file in plan: %s", task.File.FilePath())
			}
		}

		// A hides {0,1} of its 2 rows, B hides {0} of its 2 rows.
		assertRowCount(t, tbl, 1)
	})

	t.Run("all blobs can be superseded in one delta", func(t *testing.T) {
		tbl, location, pathA, pathB, dvA, dvB := newTableWithSharedPuffinDVs(t)

		dvA2 := writeDV(t, location, "dv-a2.puffin", pathA, []int64{0, 1})
		dvB2 := writeDV(t, location, "dv-b2.puffin", pathB, []int64{0, 1})
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).
			AddDeletes(dvA2, dvB2).RemoveDeletes(dvA, dvB).Commit(t.Context()))
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)

		live, removed := snapshotDeleteEntryFiles(t, tbl.CurrentSnapshot(), fs)
		assert.ElementsMatch(t, [][2]string{
			{dvA2.FilePath(), pathA},
			{dvB2.FilePath(), pathB},
		}, pathRefPairs(live))
		assert.ElementsMatch(t, [][2]string{
			{dvA.FilePath(), pathA},
			{dvB.FilePath(), pathB},
		}, pathRefPairs(removed),
			"two removals at the shared path with distinct references are legal")

		assertRowCount(t, tbl, 0)
	})

	t.Run("removal without a referenced data file is ambiguous", func(t *testing.T) {
		tbl, location, pathA, _, dvA, _ := newTableWithSharedPuffinDVs(t)

		dvA2 := writeDV(t, location, "dv-a2.puffin", pathA, []int64{0, 1})
		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(dvA2).
			RemoveDeletes(buildPosDeleteFile(t, dvA.FilePath()))

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ambiguous removal")
	})

	t.Run("reference matching no live entry at the path", func(t *testing.T) {
		tbl, location, pathA, _, dvA, _ := newTableWithSharedPuffinDVs(t)

		dvA2 := writeDV(t, location, "dv-a2.puffin", pathA, []int64{0, 1})
		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(dvA2).
			RemoveDeletes(buildDVFile(t, dvA.FilePath(), "s3://bucket/data/nonexistent.parquet"))

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no live delete entry references data file")
	})

	t.Run("duplicate removals of one entry are rejected", func(t *testing.T) {
		tbl, location, pathA, _, dvA, _ := newTableWithSharedPuffinDVs(t)

		dvA2 := writeDV(t, location, "dv-a2.puffin", pathA, []int64{0, 1})
		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(dvA2).
			RemoveDeletes(dvA, buildDVFile(t, dvA.FilePath(), pathA))

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "removed delete files must be unique")
	})
}

// Why: a removal the producer cannot match against a live delete entry
// would be silently dropped, leaving two live DVs on one data file.
// Condition: remove a DV that no snapshot references, on an empty table
// and on a table whose snapshot has no delete files.
// Assertion: Commit fails naming the missing file (or the missing
// snapshot).
func TestRowDeltaRemoveDeletesUnknownFile(t *testing.T) {
	dataPath := "s3://bucket/data/data-001.parquet"
	oldDV := buildDVFile(t, "s3://bucket/data/dv-001.puffin", dataPath)
	newDV := buildDVFile(t, "s3://bucket/data/dv-002.puffin", dataPath)

	t.Run("no current snapshot", func(t *testing.T) {
		tbl := newRowDeltaCommitTestTableVersion(t, 3)
		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(newDV).
			RemoveDeletes(oldDV)

		err := rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "without an existing snapshot")
	})

	t.Run("not referenced by current snapshot", func(t *testing.T) {
		tbl := newRowDeltaCommitTestTableVersion(t, 3)
		location := tbl.Location()

		arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
		require.NoError(t, err)
		realDataPath := location + "/data/data-001.parquet"
		writeParquetFile(t, realDataPath, arrowSc, `[{"id": 1, "data": "alpha"}]`)

		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{realDataPath}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)

		rd := tbl.NewTransaction().NewRowDelta(nil).
			AddDeletes(newDV).
			RemoveDeletes(oldDV)

		err = rd.Commit(t.Context())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "do not belong to the table")
	})
}

func assertRowCount(t *testing.T, tbl *table.Table, expected int64) {
	t.Helper()

	_, itr, err := tbl.Scan().ToArrowRecords(t.Context())
	require.NoError(t, err)

	var total int64
	next, stop := iter.Pull2(itr)
	defer stop()

	for {
		rec, err, valid := next()
		if !valid {
			break
		}

		require.NoError(t, err)
		total += rec.NumRows()
		rec.Release()
	}

	assert.Equal(t, expected, total, "unexpected row count")
}

func unregisteredSpec() iceberg.PartitionSpec {
	return iceberg.NewPartitionSpecID(99, iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "id_identity", Transform: iceberg.IdentityTransform{},
	})
}

func buildPosDeleteFileForSpec(t *testing.T, spec iceberg.PartitionSpec, path string, partition map[int]any) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(
		spec, iceberg.EntryContentPosDeletes,
		path, iceberg.ParquetFile, partition, nil, nil, 5, 512)
	require.NoError(t, err)

	return b.Build()
}

func buildDataFileForSpec(t *testing.T, spec iceberg.PartitionSpec, path string, partition map[int]any) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(
		spec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, partition, nil, nil, 10, 1024)
	require.NoError(t, err)

	return b.Build()
}

func TestRowDeltaRejectsDeleteFileWithUnregisteredSpec(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddDeletes(buildPosDeleteFileForSpec(t, unregisteredSpec(),
		"s3://bucket/data/pos-del.parquet", map[int]any{1000: int64(7)}))

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.ErrorIs(t, err, table.ErrPartitionSpecNotFound)
	assert.ErrorContains(t, err, "99")

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Nil(t, result.CurrentSnapshot(), "a rejected row delta must not produce a snapshot")
}

func TestRowDeltaRejectsDataFileWithUnregisteredSpec(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	tx := tbl.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddRows(buildDataFileForSpec(t, unregisteredSpec(),
		"s3://bucket/data/insert.parquet", map[int]any{1000: int64(7)}))

	err := rd.Commit(t.Context())
	require.Error(t, err)
	assert.ErrorIs(t, err, table.ErrPartitionSpecNotFound)
	assert.ErrorContains(t, err, "99")
}

func TestRowDeltaWritesRegisteredNonDefaultSpec(t *testing.T) {
	tbl := newRowDeltaCommitTestTable(t)

	evolveTx := tbl.NewTransaction()
	require.NoError(t, evolveTx.UpdateSpec(false).
		AddField("id", iceberg.IdentityTransform{}, "id_identity").
		Commit())
	evolved, err := evolveTx.Commit(t.Context())
	require.NoError(t, err)

	spec := evolved.Metadata().PartitionSpec()
	require.NotEqual(t, 0, spec.ID(), "spec evolution must register a new spec id")
	require.Equal(t, 1, spec.NumFields())
	fieldID := spec.Field(0).FieldID
	partition := map[int]any{fieldID: int64(7)}

	tx := evolved.NewTransaction()
	rd := tx.NewRowDelta(nil)
	rd.AddRows(buildDataFileForSpec(t, spec, "s3://bucket/data/insert.parquet", partition))
	rd.AddDeletes(buildPosDeleteFileForSpec(t, spec, "s3://bucket/data/pos-del.parquet", partition))
	require.NoError(t, rd.Commit(t.Context()))

	result, err := tx.Commit(t.Context())
	require.NoError(t, err)

	snap := result.CurrentSnapshot()
	require.NotNil(t, snap)

	fs := iceio.LocalFS{}
	manifests, err := snap.Manifests(t.Context(), fs)
	require.NoError(t, err)
	require.Len(t, manifests, 2)

	for _, m := range manifests {
		assert.Equal(t, int32(spec.ID()), m.PartitionSpecID(),
			"manifest must declare the spec its entries were written under")
		entries := 0
		for e, err := range m.Entries(t.Context(), fs, true) {
			require.NoError(t, err)
			assert.Equal(t, int32(spec.ID()), e.DataFile().SpecID())
			assert.Equal(t, int64(7), e.DataFile().Partition()[fieldID])
			entries++
		}
		assert.Equal(t, 1, entries)
	}
}

func TestRowDeltaMixedSpecCommitLeavesNoManifests(t *testing.T) {
	validData := func() iceberg.DataFile { return buildDataFile(t, "s3://bucket/data/insert.parquet") }
	validDelete := func() iceberg.DataFile { return buildPosDeleteFile(t, "s3://bucket/data/pos-del.parquet") }
	orphanData := func() iceberg.DataFile {
		return buildDataFileForSpec(t, unregisteredSpec(), "s3://bucket/data/orphan.parquet", map[int]any{1000: int64(7)})
	}
	orphanDelete := func() iceberg.DataFile {
		return buildPosDeleteFileForSpec(t, unregisteredSpec(), "s3://bucket/data/orphan-del.parquet", map[int]any{1000: int64(7)})
	}

	tests := []struct {
		name    string
		rows    []iceberg.DataFile
		deletes []iceberg.DataFile
	}{
		{"valid data with unregistered delete", []iceberg.DataFile{validData()}, []iceberg.DataFile{orphanDelete()}},
		{"valid delete with unregistered data", []iceberg.DataFile{orphanData()}, []iceberg.DataFile{validDelete()}},
		{"valid data group before unregistered one", []iceberg.DataFile{validData(), orphanData()}, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := newRowDeltaCommitTestTable(t)

			tx := tbl.NewTransaction()
			rd := tx.NewRowDelta(nil)
			rd.AddRows(tt.rows...)
			rd.AddDeletes(tt.deletes...)

			err := rd.Commit(t.Context())
			require.Error(t, err)
			assert.ErrorIs(t, err, table.ErrPartitionSpecNotFound)
			assert.Empty(t, writtenManifests(t, tbl.Location()),
				"a rejected row delta must not leave manifests behind")

			validTx := tbl.NewTransaction()
			validRd := validTx.NewRowDelta(nil)
			validRd.AddRows(validData())
			require.NoError(t, validRd.Commit(t.Context()))
			assert.NotEmpty(t, writtenManifests(t, tbl.Location()),
				"the same probe must observe the manifests a successful commit writes")
		})
	}
}

func writtenManifests(t *testing.T, location string) []string {
	t.Helper()

	paths, err := filepath.Glob(filepath.Join(location, "metadata", "*.avro"))
	require.NoError(t, err)

	return paths
}

// Why: two DVs added in one row delta that reference the same data file would
// commit two live DVs even when that data file has no live DV yet, so the
// removal path's duplicate check never runs (no RemoveDeletes → fast-append).
// The fast-append path must reject the duplicate directly.
// Condition: AddDeletes(dvA, dvB) where both reference the same data file that
// currently has no live DV, and no RemoveDeletes is called.
// Assertion: Commit fails with the duplicate-added-DV error before committing.
func TestRowDeltaFastAppendRejectsDuplicateAddedDVs(t *testing.T) {
	tbl := newRowDeltaCommitTestTableVersion(t, 3)
	location := tbl.Location()

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := location + "/data/data-100.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[
		{"id": 1, "data": "alpha"},
		{"id": 2, "data": "beta"}
	]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	// The data file has no live DV yet, and no RemoveDeletes is called, so
	// only the fast-append path can catch the duplicate.
	dvA := writeDV(t, location, "dv-a.puffin", dataPath, []int64{0})
	dvB := writeDV(t, location, "dv-b.puffin", dataPath, []int64{1})

	err = tbl.NewTransaction().NewRowDelta(nil).AddDeletes(dvA, dvB).Commit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "multiple added deletion vectors reference data file "+dataPath)
}

// Why: two writers that each add the FIRST deletion vector for the same data
// file both pass the pre-commit scan against their shared base (no live DV
// yet). After one commits, the other's add-only row delta is replayable, so
// the retry must re-check against the refreshed head, or the table ends up
// with two live DVs for one data file.
// Condition: Writer A adds a DV for data file D; a concurrent writer commits
// the first DV for D before A's commit lands, forcing A to retry.
// Assertion: A's commit fails on the retry (after one refresh, before a second
// commit attempt) with ErrConflictingDeleteFiles, and the transaction becomes
// unusable.
func TestRowDeltaRejectsConcurrentFirstDVOnRetry(t *testing.T) {
	localFS := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String},
	)
	props := iceberg.Properties{
		table.PropertyFormatVersion:        "3",
		table.CommitMinRetryWaitMsKey:      "0",
		table.CommitMaxRetryWaitMsKey:      "0",
		table.CommitTotalRetryTimeoutMsKey: "60000",
		table.CommitNumRetriesKey:          "2",
	}
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location, props)
	require.NoError(t, err)

	ident := table.Identifier{"db", "row_delta_concurrent_dv"}

	// Base: one data file D with two rows and no deletion vector.
	baseCat := &occScenarioCatalog{current: meta, location: location}
	baseTbl := table.New(ident, meta, location+"/metadata/v1.metadata.json", localFS, baseCat)

	arrowSc, err := table.SchemaToArrowSchema(baseTbl.Schema(), nil, false, false)
	require.NoError(t, err)
	dataPath := location + "/data/data-001.parquet"
	writeParquetFile(t, dataPath, arrowSc, `[
		{"id": 1, "data": "alpha"},
		{"id": 2, "data": "beta"}
	]`)

	tx := baseTbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{dataPath}, nil, false))
	_, err = tx.Commit(t.Context())
	require.NoError(t, err)
	metaBase := baseCat.current

	// A concurrent writer commits the first DV for D just before A's commit,
	// advancing the head A will refresh onto.
	addConcurrentDV := func(current table.Metadata) table.Metadata {
		peerCat := &occScenarioCatalog{current: current, location: location}
		peerTbl := table.New(ident, current, location+"/metadata/peer.metadata.json", localFS, peerCat)

		dvC := writeDV(t, location, "dv-concurrent.puffin", dataPath, []int64{0})
		ptx := peerTbl.NewTransaction()
		require.NoError(t, ptx.NewRowDelta(nil).AddDeletes(dvC).Commit(t.Context()))
		_, perr := ptx.Commit(t.Context())
		require.NoError(t, perr)

		return peerCat.current
	}

	// Writer A starts from the DV-free base and adds its own first DV for D.
	// Its catalog conflicts once (landing the concurrent DV), then would accept
	// the retry — which the validator must reject before it commits.
	catA := &occScenarioCatalog{
		current:       metaBase,
		conflictsLeft: 1,
		location:      location,
		onConflict:    addConcurrentDV,
	}
	writerA := table.New(ident, metaBase, location+"/metadata/base.metadata.json", localFS, catA)

	dvA := writeDV(t, location, "dv-writer-a.puffin", dataPath, []int64{1})
	txA := writerA.NewTransaction()
	require.NoError(t, txA.NewRowDelta(nil).AddDeletes(dvA).Commit(t.Context()))

	_, err = txA.Commit(t.Context())
	require.Error(t, err)
	assert.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
	assert.ErrorIs(t, err, table.ErrCommitFailed)
	assert.ErrorIs(t, err, table.ErrTransactionUnusable)
	assert.Contains(t, err.Error(), "concurrent snapshot")
	assert.Contains(t, err.Error(), dataPath)
	assert.Equal(t, int32(1), catA.loadTableCalls.Load(),
		"the commit must refresh once for the retry before rejecting")
	assert.Equal(t, int32(1), catA.commitTableCalls.Load(),
		"the validator must reject on the refreshed retry, before a second commit attempt")

	// The conflict leaves the transaction unusable: committing it again fails
	// before reaching the catalog.
	_, err = txA.Commit(t.Context())
	require.ErrorIs(t, err, table.ErrTransactionUnusable)
	assert.Equal(t, int32(1), catA.loadTableCalls.Load())
	assert.Equal(t, int32(1), catA.commitTableCalls.Load())
}

func writeRowDeltaDataFile(t *testing.T, tbl *table.Table, path string, ids ...int64) iceberg.DataFile {
	t.Helper()

	arrowSc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	rows := make([]string, 0, len(ids))
	for _, id := range ids {
		row := `{"id": ` + strconv.FormatInt(id, 10) + `}`
		rows = append(rows, row)
	}

	jsonData := "[" + strings.Join(rows, ",") + "]"
	writeParquetFile(t, path, arrowSc, jsonData)

	info, err := os.Stat(path)
	require.NoError(t, err)

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path, iceberg.ParquetFile,
		nil, nil, nil, int64(len(ids)), info.Size())
	require.NoError(t, err)

	return b.Build()
}

func seedRowDeltaDataFile(t *testing.T, tbl *table.Table, path string, ids ...int64) *table.Table {
	t.Helper()

	writeRowDeltaDataFile(t, tbl, path, ids...)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{path}, nil, false))

	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)
	require.NotNil(t, tbl.CurrentSnapshot())

	return tbl
}

func writeRowDeltaPositionDelete(t *testing.T, location, name, dataPath string, positions []int64) iceberg.DataFile {
	t.Helper()

	rows := make([]string, 0, len(positions))
	for _, pos := range positions {
		row := `{"file_path": "` + dataPath + `", "pos": ` + strconv.FormatInt(pos, 10) + `}`
		rows = append(rows, row)
	}
	path := location + "/data/" + name
	jsonData := "[" + strings.Join(rows, ",") + "]"
	writeParquetFile(t, path, table.PositionalDeleteArrowSchema, jsonData)

	info, err := os.Stat(path)
	require.NoError(t, err)

	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile,
		nil, nil, nil, int64(len(positions)), info.Size())
	require.NoError(t, err)

	return b.ReferencedDataFile(dataPath).Build()
}

// addedDataFileStages stage a RowDelta that adds dataB with deletes,
// either in the same RowDelta or in a later one of the same transaction.
var addedDataFileStages = []struct {
	name  string
	stage func(t *testing.T, tx *table.Transaction, dataB iceberg.DataFile, deletes ...iceberg.DataFile)
}{
	{
		name: "same row delta",
		stage: func(t *testing.T, tx *table.Transaction, dataB iceberg.DataFile, deletes ...iceberg.DataFile) {
			require.NoError(t, tx.NewRowDelta(nil).AddRows(dataB).AddDeletes(deletes...).Commit(t.Context()))
		},
	},
	{
		name: "earlier row delta in the transaction",
		stage: func(t *testing.T, tx *table.Transaction, dataB iceberg.DataFile, deletes ...iceberg.DataFile) {
			require.NoError(t, tx.NewRowDelta(nil).AddRows(dataB).Commit(t.Context()))
			require.NoError(t, tx.NewRowDelta(nil).AddDeletes(deletes...).Commit(t.Context()))
		},
	},
}

// A data file added by the commit is not on the branch head yet.
//
// Condition: one commit adds file B and deletes for head file A and for B,
// via one RowDelta or two in one transaction, as v2 position deletes or DVs.
// Assertion: the commit succeeds and each delete hides only its own row.
func TestRowDeltaDeletesDataFileAddedInSameCommit(t *testing.T) {
	formats := []struct {
		name          string
		formatVersion int
		ext           string
		writeDelete   func(t *testing.T, location, name, dataPath string, positions []int64) iceberg.DataFile
	}{
		{name: "v2 position delete", formatVersion: 2, ext: ".parquet", writeDelete: writeRowDeltaPositionDelete},
		{name: "v3 deletion vector", formatVersion: 3, ext: ".puffin", writeDelete: writeDV},
	}
	for _, format := range formats {
		for _, tt := range addedDataFileStages {
			t.Run(format.name+"/"+tt.name, func(t *testing.T) {
				tbl := newRowDeltaCommitTestTableVersion(t, format.formatVersion)
				location := tbl.Location()
				pathA := location + "/data/data-a.parquet"
				pathB := location + "/data/data-b.parquet"
				tbl = seedRowDeltaDataFile(t, tbl, pathA, 1, 2, 3)

				dataB := writeRowDeltaDataFile(t, tbl, pathB, 4, 5, 6)
				deleteA := format.writeDelete(t, location, "delete-a"+format.ext, pathA, []int64{0})
				deleteB := format.writeDelete(t, location, "delete-b"+format.ext, pathB, []int64{2})

				tx := tbl.NewTransaction()
				tt.stage(t, tx, dataB, deleteA, deleteB)
				tbl, err := tx.Commit(t.Context())
				require.NoError(t, err)

				assert.Equal(t, []int64{2, 3, 4, 5}, idsInTable(t, tbl))
			})
		}
	}
}

// A delete-file rewrite may target a data file added earlier in the same transaction.
//
// Condition: a RowDelta adds B with a DV for it, then a rewrite replaces that DV.
// Assertion: the commit succeeds and only the replacement DV hides B's rows.
func TestRewriteFilesReplacesDVOfDataFileAddedInSameTransaction(t *testing.T) {
	tbl := newRowDeltaCommitTestTableVersion(t, 3)
	location := tbl.Location()
	pathB := location + "/data/data-b.parquet"
	tbl = seedRowDeltaDataFile(t, tbl, location+"/data/data-a.parquet", 1, 2, 3)

	dataB := writeRowDeltaDataFile(t, tbl, pathB, 4, 5, 6)
	dvB := writeDV(t, location, "dv-b.puffin", pathB, []int64{0})
	replacement := writeDV(t, location, "dv-b-replacement.puffin", pathB, []int64{0, 2})

	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddRows(dataB).AddDeletes(dvB).Commit(t.Context()))
	require.NoError(t, tx.NewRewrite(nil).DeleteFile(dvB).AddDeleteFile(replacement).Commit(t.Context()))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	assert.Equal(t, []int64{1, 2, 3, 5}, idsInTable(t, tbl))
	assert.Equal(t, 1, liveDVCount(t, tbl))
}

// Exempting files the transaction adds must not waive the check for others.
//
// Condition: a DV targets a file that is neither on the head nor added when the DV is staged:
// an unknown file beside a DV for B, B added only by a later RowDelta, which would leave
// the DV with the lower data sequence number, or B added by a RowDelta rolled back before it.
// Assertion: ErrDataFilesMissing names only that file
// and the catalog never receives a commit.
func TestRowDeltaRejectsDeleteForDataFileNotLiveWhenStaged(t *testing.T) {
	tests := []struct {
		name        string
		stage       func(t *testing.T, tx *table.Transaction, headID int64, dataB, dvB, dvUnknown iceberg.DataFile)
		wantMissing string
	}{
		{
			name: "unknown file beside a file the row delta adds",
			stage: func(t *testing.T, tx *table.Transaction, _ int64, dataB, dvB, dvUnknown iceberg.DataFile) {
				require.NoError(t, tx.NewRowDelta(nil).AddRows(dataB).AddDeletes(dvB, dvUnknown).Commit(t.Context()))
			},
			wantMissing: "unknown.parquet",
		},
		{
			name: "file a later row delta adds",
			stage: func(t *testing.T, tx *table.Transaction, _ int64, dataB, dvB, _ iceberg.DataFile) {
				require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dvB).Commit(t.Context()))
				require.NoError(t, tx.NewRowDelta(nil).AddRows(dataB).Commit(t.Context()))
			},
			wantMissing: "data-b.parquet",
		},
		{
			name: "file a rolled back row delta adds",
			stage: func(t *testing.T, tx *table.Transaction, headID int64, dataB, dvB, _ iceberg.DataFile) {
				require.NoError(t, tx.NewRowDelta(nil).AddRows(dataB).Commit(t.Context()))
				require.NoError(t, tx.RollbackToSnapshot(headID))
				require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dvB).Commit(t.Context()))
			},
			wantMissing: "data-b.parquet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl, cat := newConcurrentRewriteTestTableVersion(t, 3)
			location := tbl.Location()
			pathB := location + "/data/data-b.parquet"
			unknownPath := location + "/data/unknown.parquet"

			tbl = seedRowDeltaDataFile(t, tbl, location+"/data/data-a.parquet", 1, 2)
			headBefore := tbl.CurrentSnapshot().SnapshotID
			attemptsBefore := cat.attempts.Load()

			dataB := writeRowDeltaDataFile(t, tbl, pathB, 3, 4)
			dvB := writeDV(t, location, "dv-b.puffin", pathB, []int64{0})
			dvUnknown := writeDV(t, location, "dv-unknown.puffin", unknownPath, []int64{0})

			tx := tbl.NewTransaction()
			tt.stage(t, tx, headBefore, dataB, dvB, dvUnknown)
			_, err := tx.Commit(t.Context())
			require.ErrorIs(t, err, table.ErrDataFilesMissing)
			require.NotErrorIs(t, err, table.ErrCommitFailed)
			require.ErrorIs(t, err, table.ErrTransactionUnusable)
			assert.ErrorContains(t, err, "1 files missing")
			assert.ErrorContains(t, err, location+"/data/"+tt.wantMissing)
			assert.Equal(t, attemptsBefore, cat.attempts.Load())
			require.NotNil(t, cat.metadata.CurrentSnapshot())
			assert.Equal(t, headBefore, cat.metadata.CurrentSnapshot().SnapshotID)
		})
	}
}

// Rolling back a staged removal makes the file live again for later deletes.
//
// Condition: a rewrite removes head file A, the transaction rolls back to the head,
// then a RowDelta adds a DV for A.
// Assertion: the commit succeeds, the DV applies to A, and A carries the only live DV.
func TestRowDeltaDeletesDataFileAfterRollingBackItsRemoval(t *testing.T) {
	tbl := newRowDeltaCommitTestTableVersion(t, 3)
	location := tbl.Location()
	pathA := location + "/data/data-a.parquet"
	tbl = seedRowDeltaDataFile(t, tbl, pathA, 1, 2, 3)
	headID := tbl.CurrentSnapshot().SnapshotID

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	dvA := writeDV(t, location, "dv-a.puffin", pathA, []int64{0})

	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRewrite(nil).DeleteFile(tasks[0].File).Commit(t.Context()))
	require.NoError(t, tx.RollbackToSnapshot(headID))
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dvA).Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	assert.Equal(t, []int64{2, 3}, idsInTable(t, tbl))
	assert.Equal(t, 1, liveDVCount(t, tbl))
}

// A retry re-checks the refreshed head, which still lacks the added B.
//
// Condition: a transaction adds B with DVs for head file A and for B, in one RowDelta
// or two, and a concurrent append or removal of A commits first.
// Assertion: the append retries with both DVs; the removal fails naming A.
func TestRowDeltaDeletesDataFileAddedInSameCommitOnRetry(t *testing.T) {
	tests := []struct {
		name       string
		concurrent func(t *testing.T, tbl *table.Table, dataA iceberg.DataFile)
		wantIDs    []int64
		wantErr    bool
	}{
		{
			name: "concurrent append",
			concurrent: func(t *testing.T, tbl *table.Table, _ iceberg.DataFile) {
				seedRowDeltaDataFile(t, tbl, tbl.Location()+"/data/data-c.parquet", 7)
			},
			wantIDs: []int64{2, 3, 4, 5, 7},
		},
		{
			name: "concurrent removal of a head file",
			concurrent: func(t *testing.T, tbl *table.Table, dataA iceberg.DataFile) {
				tx := tbl.NewTransaction()
				require.NoError(t, tx.NewRewrite(nil).DeleteFile(dataA).Commit(t.Context()))
				_, err := tx.Commit(t.Context())
				require.NoError(t, err)
			},
			wantErr: true,
		},
	}

	for _, stage := range addedDataFileStages {
		for _, tt := range tests {
			t.Run(stage.name+"/"+tt.name, func(t *testing.T) {
				tbl, cat := newConcurrentRewriteTestTableVersion(t, 3)
				location := tbl.Location()
				pathA := location + "/data/data-a.parquet"
				pathB := location + "/data/data-b.parquet"
				tbl = seedRowDeltaDataFile(t, tbl, pathA, 1, 2, 3)

				tasks, err := tbl.Scan().PlanFiles(t.Context())
				require.NoError(t, err)
				require.Len(t, tasks, 1)

				dataB := writeRowDeltaDataFile(t, tbl, pathB, 4, 5, 6)
				dvA := writeDV(t, location, "dv-a.puffin", pathA, []int64{0})
				dvB := writeDV(t, location, "dv-b.puffin", pathB, []int64{2})
				tx := tbl.NewTransaction()
				stage.stage(t, tx, dataB, dvA, dvB)

				tt.concurrent(t, tbl, tasks[0].File)
				require.NotNil(t, cat.metadata.CurrentSnapshot())
				headBefore := cat.metadata.CurrentSnapshot().SnapshotID
				attemptsBefore := cat.attempts.Load()

				committed, err := tx.Commit(t.Context())
				if tt.wantErr {
					require.ErrorIs(t, err, table.ErrDataFilesMissing)
					assert.ErrorContains(t, err, "1 files missing")
					assert.ErrorContains(t, err, pathA)
					assert.Equal(t, int32(1), cat.attempts.Load()-attemptsBefore,
						"the retry must be rejected before reaching the catalog")
					assert.Equal(t, headBefore, cat.metadata.CurrentSnapshot().SnapshotID)

					return
				}

				require.NoError(t, err)
				assert.Equal(t, int32(2), cat.attempts.Load()-attemptsBefore, "the commit must conflict once and retry")
				assert.Equal(t, tt.wantIDs, idsInTable(t, committed))
			})
		}
	}
}

// A rewrite in the same transaction removes the data file a DV targets.
//
// Condition: the rewrite removes head file A, or B added earlier in the transaction,
// before the RowDelta that adds the DV beside a DV for the other, still live file,
// or after the DV together with it.
// Assertion: only the DV staged after the removal fails, naming that file alone and writing
// nothing, as across separate commits; either way the table ends without the file and
// without a live DV.
func TestRowDeltaDeleteForDataFileRemovedInSameTransaction(t *testing.T) {
	files := []struct {
		name    string
		pick    func(dataA, dataB iceberg.DataFile) (target, other iceberg.DataFile)
		wantIDs []int64
	}{
		{
			name:    "head file",
			pick:    func(dataA, dataB iceberg.DataFile) (iceberg.DataFile, iceberg.DataFile) { return dataA, dataB },
			wantIDs: []int64{4, 5, 6},
		},
		{
			name:    "file added earlier in the transaction",
			pick:    func(dataA, dataB iceberg.DataFile) (iceberg.DataFile, iceberg.DataFile) { return dataB, dataA },
			wantIDs: []int64{1, 2, 3},
		},
	}
	orders := []struct {
		name  string
		stage func(t *testing.T, tbl *table.Table, tx *table.Transaction, target, dv, otherDV iceberg.DataFile)
	}{
		{
			name: "removed before the delete",
			stage: func(t *testing.T, tbl *table.Table, tx *table.Transaction, target, dv, otherDV iceberg.DataFile) {
				before := metadataFileCount(t, tbl)
				require.NoError(t, tx.NewRewrite(nil).DeleteFile(target).Commit(t.Context()))
				staged := metadataFileCount(t, tbl)
				require.Greater(t, staged, before, "the probe must see the files a staged operation writes")

				err := tx.NewRowDelta(nil).AddDeletes(otherDV, dv).Commit(t.Context())
				require.ErrorIs(t, err, table.ErrDataFilesMissing)
				require.NotErrorIs(t, err, table.ErrCommitFailed)
				assert.ErrorContains(t, err, "1 files removed earlier in this transaction")
				assert.ErrorContains(t, err, target.FilePath())
				assert.Equal(t, staged, metadataFileCount(t, tbl), "the rejected row delta must write nothing")
			},
		},
		{
			name: "removed after the delete",
			stage: func(t *testing.T, _ *table.Table, tx *table.Transaction, target, dv, _ iceberg.DataFile) {
				require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dv).Commit(t.Context()))
				require.NoError(t, tx.NewRewrite(nil).DeleteFile(target).DeleteFile(dv).Commit(t.Context()))
			},
		},
	}

	for _, file := range files {
		for _, order := range orders {
			t.Run(file.name+"/"+order.name, func(t *testing.T) {
				tbl := newRowDeltaCommitTestTableVersion(t, 3)
				location := tbl.Location()
				tbl = seedRowDeltaDataFile(t, tbl, location+"/data/data-a.parquet", 1, 2, 3)

				tasks, err := tbl.Scan().PlanFiles(t.Context())
				require.NoError(t, err)
				require.Len(t, tasks, 1)

				dataB := writeRowDeltaDataFile(t, tbl, location+"/data/data-b.parquet", 4, 5, 6)
				target, other := file.pick(tasks[0].File, dataB)
				dv := writeDV(t, location, "dv-target.puffin", target.FilePath(), []int64{0})
				otherDV := writeDV(t, location, "dv-other.puffin", other.FilePath(), []int64{0})

				tx := tbl.NewTransaction()
				require.NoError(t, tx.NewRowDelta(nil).AddRows(dataB).Commit(t.Context()))
				order.stage(t, tbl, tx, target, dv, otherDV)
				tbl, err = tx.Commit(t.Context())
				require.NoError(t, err)

				assert.Equal(t, file.wantIDs, idsInTable(t, tbl))
				assert.Zero(t, liveDVCount(t, tbl))
			})
		}
	}
}

// newPartitionedRowDeltaTable returns a table partitioned by identity(data).
func newPartitionedRowDeltaTable(t *testing.T, formatVersion int) *table.Table {
	t.Helper()

	return newRowDeltaTableWithType(t, formatVersion, iceberg.PrimitiveTypes.String)
}

// newRowDeltaTableWithType returns a table partitioned by identity(data),
// where data has the given type.
func newRowDeltaTableWithType(t *testing.T, formatVersion int, dataType iceberg.Type) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: dataType, Required: false},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "data",
	})

	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: formatVersionStr(formatVersion)})
	require.NoError(t, err)

	return table.New(
		table.Identifier{"db", "row_delta_partitioned_test"},
		meta, location+"/metadata/v1.metadata.json",
		func(ctx context.Context) (iceio.IO, error) {
			return iceio.LocalFS{}, nil
		},
		&rowDeltaCatalog{meta},
	)
}

func buildPartitionedDataFile(t *testing.T, spec iceberg.PartitionSpec, path string, partition map[int]any) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, partition, nil, nil, 10, 1024)
	require.NoError(t, err)

	return b.Build()
}

func buildPartitionedDV(t *testing.T, spec iceberg.PartitionSpec, path, refDataFile string, partition map[int]any) iceberg.DataFile {
	t.Helper()

	b, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes,
		path, iceberg.PuffinFile, partition, nil, nil, 2, 128)
	require.NoError(t, err)

	return b.ReferencedDataFile(refDataFile).ContentOffset(4).ContentSizeInBytes(64).Build()
}

// commitPartitionedDataFile commits a data file in partition data=a and
// returns the updated table and the file's path.
func commitPartitionedDataFile(t *testing.T, tbl *table.Table) (*table.Table, string) {
	t.Helper()

	dataPath := tbl.Location() + "/data/data=a/insert.parquet"
	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).
		AddRows(buildPartitionedDataFile(t, tbl.Spec(), dataPath, map[int]any{1000: "a"})).
		Commit(t.Context()))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return tbl, dataPath
}

// commitDeletesErr stages dels in a row delta and commits the transaction,
// returning the first error. Deletes for data files already on the branch
// head are checked when the transaction commits.
func commitDeletesErr(t *testing.T, tbl *table.Table, dels ...iceberg.DataFile) error {
	t.Helper()

	tx := tbl.NewTransaction()
	if err := tx.NewRowDelta(nil).AddDeletes(dels...).Commit(t.Context()); err != nil {
		return err
	}
	_, err := tx.Commit(t.Context())

	return err
}

// Why: the spec requires a delete file to carry the partition of the data
// file it references, and scans match deletion vectors by path only.
// Condition: a DV for a committed data file in data=a declares data=b.
// Assertion: Commit rejects it; the same DV with data=a commits.
func TestRowDeltaDVPartitionMustMatchDataFile(t *testing.T) {
	t.Run("mismatched partition", func(t *testing.T) {
		tbl, dataPath := commitPartitionedDataFile(t, newPartitionedRowDeltaTable(t, 3))

		dv := buildPartitionedDV(t, tbl.Spec(), tbl.Location()+"/data/dv.puffin", dataPath, map[int]any{1000: "b"})
		err := commitDeletesErr(t, tbl, dv)
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		require.ErrorContains(t, err, "partition does not match")
	})

	t.Run("matching partition", func(t *testing.T) {
		tbl, dataPath := commitPartitionedDataFile(t, newPartitionedRowDeltaTable(t, 3))

		dv := buildPartitionedDV(t, tbl.Spec(), tbl.Location()+"/data/dv.puffin", dataPath, map[int]any{1000: "a"})
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dv).Commit(t.Context()))
		_, err := tx.Commit(t.Context())
		require.NoError(t, err)
	})

	t.Run("data file added in the same row delta", func(t *testing.T) {
		tbl := newPartitionedRowDeltaTable(t, 3)
		dataPath := tbl.Location() + "/data/data=a/insert.parquet"

		err := tbl.NewTransaction().NewRowDelta(nil).
			AddRows(buildPartitionedDataFile(t, tbl.Spec(), dataPath, map[int]any{1000: "a"})).
			AddDeletes(buildPartitionedDV(t, tbl.Spec(), tbl.Location()+"/data/dv.puffin", dataPath, map[int]any{1000: "b"})).
			Commit(t.Context())
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		require.ErrorContains(t, err, "partition does not match")
	})
}

// Why: after partition evolution a caller can build a DV with the current
// spec instead of the older spec its data file was written with.
// Condition: the data file uses spec 0, the DV uses the evolved spec 1.
// Assertion: Commit rejects the spec mismatch.
func TestRowDeltaDVSpecMustMatchDataFileAfterEvolution(t *testing.T) {
	tbl, dataPath := commitPartitionedDataFile(t, newPartitionedRowDeltaTable(t, 3))

	tx := tbl.NewTransaction()
	require.NoError(t, tx.UpdateSpec(false).AddIdentity("id").Commit())
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)
	spec := tbl.Spec()
	require.Equal(t, 1, spec.ID())

	dv := buildPartitionedDV(t, spec, tbl.Location()+"/data/dv.puffin", dataPath,
		map[int]any{1000: "a", 1001: int64(1)})
	err = commitDeletesErr(t, tbl, dv)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.ErrorContains(t, err, "uses partition spec 1")
}

// Why: manifests decode decimal partition values as DecimalLiteral while
// callers and writers build iceberg.Decimal; the commit check must compare
// them by value.
// Condition: a decimal(9,2) data file is committed, then a DV for it.
// Assertion: a DV with the same decimal partition commits; one with a
// different decimal is rejected.
func TestRowDeltaDVDecimalPartitionComparedByValue(t *testing.T) {
	commitDecimalDataFile := func(t *testing.T) (*table.Table, string) {
		t.Helper()

		tbl := newRowDeltaTableWithType(t, 3, iceberg.MustDecimalTypeOf(9, 2))
		dataPath := tbl.Location() + "/data/insert.parquet"
		partition := map[int]any{1000: iceberg.Decimal{Val: decimal128.FromI64(1234), Scale: 2}}
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).
			AddRows(buildPartitionedDataFile(t, tbl.Spec(), dataPath, partition)).
			Commit(t.Context()))
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)

		return tbl, dataPath
	}

	t.Run("same decimal", func(t *testing.T) {
		tbl, dataPath := commitDecimalDataFile(t)

		dv := buildPartitionedDV(t, tbl.Spec(), tbl.Location()+"/data/dv.puffin", dataPath,
			map[int]any{1000: iceberg.Decimal{Val: decimal128.FromI64(1234), Scale: 2}})
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dv).Commit(t.Context()))
		_, err := tx.Commit(t.Context())
		require.NoError(t, err)
	})

	t.Run("different decimal", func(t *testing.T) {
		tbl, dataPath := commitDecimalDataFile(t)

		dv := buildPartitionedDV(t, tbl.Spec(), tbl.Location()+"/data/dv.puffin", dataPath,
			map[int]any{1000: iceberg.Decimal{Val: decimal128.FromI64(9999), Scale: 2}})
		err := commitDeletesErr(t, tbl, dv)
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		require.ErrorContains(t, err, "partition does not match")
	})
}

// Why: v2 position deletes that set referenced_data_file are bound to one
// data file the same way DVs are, and iceberg-go's scan rejects a mismatch.
// Condition: a v2 position delete for a data=a file declares data=b.
// Assertion: Commit rejects it instead of committing an unscannable table.
func TestRowDeltaV2PosDeletePartitionMustMatchReferencedDataFile(t *testing.T) {
	tbl, dataPath := commitPartitionedDataFile(t, newPartitionedRowDeltaTable(t, 2))

	b, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentPosDeletes,
		tbl.Location()+"/data/pos-del.parquet", iceberg.ParquetFile, map[int]any{1000: "b"}, nil, nil, 5, 512)
	require.NoError(t, err)

	err = commitDeletesErr(t, tbl, b.ReferencedDataFile(dataPath).Build())
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.ErrorContains(t, err, "partition does not match")
}

// Why: manifests decode date partition values as iceberg.Date, while a
// writer that applies the transform itself holds the day as an int32.
// Condition: a v3 DV for a date-partitioned data file carries the same day
// as an int32.
// Assertion: Commit accepts it; a different day is still rejected.
func TestRowDeltaDVDatePartitionComparedByValue(t *testing.T) {
	commitDateDataFile := func(t *testing.T) (*table.Table, string) {
		t.Helper()

		tbl := newRowDeltaTableWithType(t, 3, iceberg.PrimitiveTypes.Date)
		dataPath := tbl.Location() + "/data/insert.parquet"
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).
			AddRows(buildPartitionedDataFile(t, tbl.Spec(), dataPath, map[int]any{1000: iceberg.Date(19000)})).
			Commit(t.Context()))
		tbl, err := tx.Commit(t.Context())
		require.NoError(t, err)

		return tbl, dataPath
	}

	t.Run("same day", func(t *testing.T) {
		tbl, dataPath := commitDateDataFile(t)

		dv := buildPartitionedDV(t, tbl.Spec(), tbl.Location()+"/data/dv.puffin", dataPath,
			map[int]any{1000: int32(19000)})
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).AddDeletes(dv).Commit(t.Context()))
		_, err := tx.Commit(t.Context())
		require.NoError(t, err)
	})

	t.Run("different day", func(t *testing.T) {
		tbl, dataPath := commitDateDataFile(t)

		dv := buildPartitionedDV(t, tbl.Spec(), tbl.Location()+"/data/dv.puffin", dataPath,
			map[int]any{1000: int32(19001)})
		err := commitDeletesErr(t, tbl, dv)
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		require.ErrorContains(t, err, "partition does not match")
	})
}

// Why: a v2 position delete whose file_path lower and upper bounds are equal
// targets one data file even without referenced_data_file, and scans scope
// it to that file the same way.
// Condition: such a delete for a data=a file declares data=b.
// Assertion: Commit rejects it.
func TestRowDeltaV2PosDeleteScopedByBoundsMustMatchDataFile(t *testing.T) {
	tbl, dataPath := commitPartitionedDataFile(t, newPartitionedRowDeltaTable(t, 2))

	filePath, ok := iceberg.PositionalDeleteSchema.FindFieldByName("file_path")
	require.True(t, ok)
	bound, err := iceberg.StringLiteral(dataPath).MarshalBinary()
	require.NoError(t, err)

	b, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentPosDeletes,
		tbl.Location()+"/data/pos-del.parquet", iceberg.ParquetFile, map[int]any{1000: "b"}, nil, nil, 5, 512)
	require.NoError(t, err)
	del := b.LowerBoundValues(map[int][]byte{filePath.ID: bound}).
		UpperBoundValues(map[int][]byte{filePath.ID: bound}).
		Build()

	err = commitDeletesErr(t, tbl, del)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.ErrorContains(t, err, "partition does not match")
}

// Why: a delete scoped to one data file only by equal file_path bounds must
// go through the same existence check as one that sets referenced_data_file.
// Condition: such a delete names a data file that is not in the table.
// Assertion: the transaction commit reports the missing data file.
func TestRowDeltaV2PosDeleteScopedByBoundsRequiresLiveDataFile(t *testing.T) {
	tbl, _ := commitPartitionedDataFile(t, newPartitionedRowDeltaTable(t, 2))
	missing := tbl.Location() + "/data/data=a/missing.parquet"

	filePath, ok := iceberg.PositionalDeleteSchema.FindFieldByName("file_path")
	require.True(t, ok)
	bound, err := iceberg.StringLiteral(missing).MarshalBinary()
	require.NoError(t, err)

	b, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentPosDeletes,
		tbl.Location()+"/data/pos-del.parquet", iceberg.ParquetFile, map[int]any{1000: "a"}, nil, nil, 5, 512)
	require.NoError(t, err)
	del := b.LowerBoundValues(map[int][]byte{filePath.ID: bound}).
		UpperBoundValues(map[int][]byte{filePath.ID: bound}).
		Build()

	err = commitDeletesErr(t, tbl, del)
	require.ErrorIs(t, err, table.ErrDataFilesMissing)
	require.ErrorContains(t, err, missing)
}
