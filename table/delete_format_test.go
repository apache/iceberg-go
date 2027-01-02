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
	"fmt"
	"iter"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deleteFormatTableWithData appends data under merge-on-read first, then applies
// setProps as a table update: the data exists before the table starts demanding
// a different write format, which is the only way a data=orc table can hold data.
func deleteFormatTableWithData(t *testing.T, partitioned bool, setProps iceberg.Properties) *table.Table {
	t.Helper()
	props := iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeMergeOnRead}
	dataFiles := 1
	if partitioned {
		dataFiles = 2
	}
	tbl := appendDeleteTargetData(t, newDeleteTargetTestTable(t, partitioned, props), dataFiles)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(setProps))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

func deleteFormatEqualityRecords(t *testing.T, tbl *table.Table, partitioned bool) (iter.Seq2[arrow.RecordBatch, error], func()) {
	t.Helper()
	deleteSchema := iceberg.NewSchema(0, tbl.Schema().Field(0))
	if partitioned {
		deleteSchema = tbl.Schema()
	}
	arrowSchema, err := table.SchemaToArrowSchema(deleteSchema, nil, true, false)
	require.NoError(t, err)

	return deleteTargetRecords(t, arrowSchema, 4)
}

func TestWritePathsDeleteFormatOverride(t *testing.T) {
	props := iceberg.Properties{
		table.WriteFormatDefaultKey:       "orc",
		table.WriteDeleteFormatDefaultKey: "parquet",
	}
	for _, partitioned := range []bool{false, true} {
		p := fmt.Sprintf("partitioned=%t", partitioned)

		t.Run("equality/"+p, func(t *testing.T) {
			tbl := deleteFormatTableWithData(t, partitioned, props)
			records, release := deleteFormatEqualityRecords(t, tbl, partitioned)
			defer release()
			files, err := tbl.NewTransaction().WriteEqualityDeletes(t.Context(), []int{1}, records)
			require.NoError(t, err)
			require.NotEmpty(t, files)
			for _, df := range files {
				assert.Equal(t, iceberg.EntryContentEqDeletes, df.ContentType())
				assert.Equal(t, iceberg.ParquetFile, df.FileFormat())
			}
			tx := tbl.NewTransaction()
			require.NoError(t, tx.NewRowDelta(nil).AddDeletes(files...).Commit(t.Context()))
			tbl, err = tx.Commit(t.Context())
			require.NoError(t, err)
			assertDeleteTargetSurvivors(t, tbl)
		})

		t.Run("position/"+p, func(t *testing.T) {
			tbl := deleteFormatTableWithData(t, partitioned, props)
			tbl, err := tbl.Delete(t.Context(), iceberg.LessThan(iceberg.Reference("id"), int64(4)), nil)
			require.NoError(t, err)
			tasks, err := tbl.Scan().PlanFiles(t.Context())
			require.NoError(t, err)
			var deleteFiles int
			for _, task := range tasks {
				for _, df := range task.DeleteFiles {
					assert.Equal(t, iceberg.EntryContentPosDeletes, df.ContentType())
					assert.Equal(t, iceberg.ParquetFile, df.FileFormat())
					deleteFiles++
				}
			}
			assert.Positive(t, deleteFiles)
			assertDeleteTargetSurvivors(t, tbl)
		})
	}
}

func TestWritePathsDeleteFormatUnsupported(t *testing.T) {
	const wantErr = "not implemented: write.delete.format.default=orc, only Parquet files can be written"

	for _, partitioned := range []bool{false, true} {
		p := fmt.Sprintf("partitioned=%t", partitioned)

		dataFiles := 1
		if partitioned {
			dataFiles = 2
		}
		// The fixture append runs with delete=orc set and must succeed,
		// because data files use write.format.default (parquet, the default).
		newTable := func(t *testing.T) *table.Table {
			t.Helper()

			return appendDeleteTargetData(t, newDeleteTargetTestTable(t, partitioned,
				iceberg.Properties{
					table.WriteDeleteModeKey:          table.WriteModeMergeOnRead,
					table.WriteDeleteFormatDefaultKey: "orc",
				}), dataFiles)
		}

		t.Run("equality/"+p, func(t *testing.T) {
			tbl := newTable(t)
			records, release := deleteFormatEqualityRecords(t, tbl, partitioned)
			defer release()
			_, err := tbl.NewTransaction().WriteEqualityDeletes(t.Context(), []int{1}, records)
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
			assert.EqualError(t, err, wantErr)

			// The format is checked before any record is read.
			err = tbl.NewTransaction().CommitEqualityDeletes(t.Context(), []int{1},
				func(func(arrow.RecordBatch, error) bool) {}, nil)
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
		})

		t.Run("position/"+p, func(t *testing.T) {
			tbl := newTable(t)
			_, err := tbl.Delete(t.Context(), iceberg.LessThan(iceberg.Reference("id"), int64(4)), nil)
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
			assert.EqualError(t, err, wantErr)
		})
	}

	// "aa" is inside the file's bounds for data but matches no row.
	t.Run("position/no-match", func(t *testing.T) {
		tbl := deleteFormatTableWithData(t, false, iceberg.Properties{table.WriteDeleteFormatDefaultKey: "orc"})
		_, err := tbl.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("data"), "aa"), nil)
		require.ErrorIs(t, err, iceberg.ErrNotImplemented)
		assert.EqualError(t, err, wantErr)
	})
}

func TestWritePathsDeleteFormatV3(t *testing.T) {
	const wantErr = "not implemented: write.delete.format.default=orc, only Parquet files can be written"

	tbl := appendDeleteTargetData(t, newDeleteTargetTestTable(t, false, iceberg.Properties{
		table.WriteDeleteModeKey:          table.WriteModeMergeOnRead,
		table.WriteDeleteFormatDefaultKey: "orc",
	}), 1)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.UpgradeFormatVersion(3))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	tbl, err = tbl.Delete(t.Context(), iceberg.LessThan(iceberg.Reference("id"), int64(4)), nil)
	require.NoError(t, err)
	require.Equal(t, 1, liveDVCount(t, tbl))
	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	var dvFiles int
	for _, task := range tasks {
		for _, df := range task.DeletionVectorFiles {
			assert.Equal(t, iceberg.PuffinFile, df.FileFormat(), "v3 deletion vectors stay Puffin")
			dvFiles++
		}
	}
	require.Positive(t, dvFiles)

	records, release := deleteFormatEqualityRecords(t, tbl, false)
	defer release()
	_, err = tbl.NewTransaction().WriteEqualityDeletes(t.Context(), []int{1}, records)
	require.ErrorIs(t, err, iceberg.ErrNotImplemented)
	assert.EqualError(t, err, wantErr)
}

func TestWritePathsDeleteFormatInvalidValue(t *testing.T) {
	t.Run("delete-unknown", func(t *testing.T) {
		tbl := deleteFormatTableWithData(t, false,
			iceberg.Properties{table.WriteDeleteFormatDefaultKey: "parqet"})
		_, err := tbl.Delete(t.Context(), iceberg.LessThan(iceberg.Reference("id"), int64(4)), nil)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, table.WriteDeleteFormatDefaultKey)
	})

	t.Run("delete-empty", func(t *testing.T) {
		tbl := deleteFormatTableWithData(t, false,
			iceberg.Properties{table.WriteDeleteFormatDefaultKey: ""})
		_, err := tbl.Delete(t.Context(), iceberg.LessThan(iceberg.Reference("id"), int64(4)), nil)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, table.WriteDeleteFormatDefaultKey)
	})

	t.Run("data-unknown", func(t *testing.T) {
		tbl := deleteFormatTableWithData(t, false,
			iceberg.Properties{table.WriteFormatDefaultKey: "parqet"})
		rdr := rowsReader(t, tbl, `[{"id":8,"data":"a"}]`)
		defer rdr.Release()
		// Append writes the data file eagerly, so the format error
		// surfaces there rather than at commit.
		err := tbl.NewTransaction().Append(t.Context(), rdr, nil)
		require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		require.ErrorContains(t, err, table.WriteFormatDefaultKey)
	})
}
