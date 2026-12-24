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
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cowRewriteOp struct {
	name        string
	run         func(*testing.T, *table.Table) *table.Table
	wantIDs     []int64
	wantRecords int64
}

// TestCoWRewriteKeepsRowsDeleted rewrites a data file that already has a delete on id=1.
// Once the file is replaced that delete no longer reaches the copied rows, so the rewrite itself must drop id=1.
func TestCoWRewriteKeepsRowsDeleted(t *testing.T) {
	deleteID1 := func(t *testing.T, tbl *table.Table) *table.Table {
		t.Helper()

		return mergeOnReadDelete(t, tbl, 1)
	}
	equalityDeleteID1 := func(t *testing.T, tbl *table.Table) *table.Table {
		t.Helper()

		return appendEqualityDelete(t, tbl, []int{1}, `[{"id": 1}]`)
	}

	deletes := []struct {
		name          string
		formatVersion string
		seed          func(*testing.T, *table.Table) *table.Table
		seededDVs     int
	}{
		{name: "position delete", formatVersion: "2", seed: deleteID1},
		{name: "deletion vector", formatVersion: "3", seed: deleteID1, seededDVs: 1},
		{name: "equality delete on v2", formatVersion: "2", seed: equalityDeleteID1},
		{name: "equality delete on v3", formatVersion: "3", seed: equalityDeleteID1},
	}

	matchID2 := iceberg.EqualTo(iceberg.Reference("id"), int64(2))
	operations := []cowRewriteOp{
		{
			name:        "copy-on-write delete",
			run:         func(t *testing.T, tbl *table.Table) *table.Table { return copyOnWriteDelete(t, tbl, matchID2) },
			wantIDs:     []int64{3, 4, 5},
			wantRecords: 3,
		},
		{
			name: "filtered overwrite",
			run: func(t *testing.T, tbl *table.Table) *table.Table {
				return filteredOverwrite(t, tbl, matchID2, `[{"id": 6}]`)
			},
			wantIDs:     []int64{3, 4, 5, 6},
			wantRecords: 4,
		},
	}

	for _, del := range deletes {
		for _, op := range operations {
			t.Run(del.name+"/"+op.name, func(t *testing.T) {
				tbl := newMergeOnReadTestTableVersion(t, del.formatVersion)
				tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1, 2, 3, 4, 5)
				tbl = del.seed(t, tbl)
				require.Equal(t, []int64{2, 3, 4, 5}, idsInTable(t, tbl))
				require.Equal(t, del.seededDVs, liveDVCount(t, tbl))

				var rowIDsBefore map[int64]int64
				if del.formatVersion == "3" {
					rowIDsBefore = readRowIDsByID(t, t.Context(), tbl)
					require.Len(t, rowIDsBefore, 4)
				}

				tbl = op.run(t, tbl)

				assert.Equal(t, op.wantIDs, idsInTable(t, tbl), "id=1 was deleted before the rewrite and must stay deleted")
				assert.Equal(t, op.wantRecords, liveDataRecordCount(t, tbl), "the rewritten file must not carry the already-deleted row")
				assert.Zero(t, liveDVCount(t, tbl), "the deletion vector of the replaced file must be removed with it")

				if rowIDsBefore != nil {
					rowIDsAfter := readRowIDsByID(t, t.Context(), tbl)
					for _, id := range []int64{3, 4, 5} {
						assert.Equal(t, rowIDsBefore[id], rowIDsAfter[id],
							"id=%d must keep its _row_id through the rewrite", id)
					}
				}
			})
		}
	}
}

// TestCoWRewriteKeepsEachFilesOwnRowsDeleted rewrites two partitioned files in one operation.
// Each carrying a deletion vector on a different row position.
// Every rewritten file must drop the row its own vector removed, and no other.
func TestCoWRewriteKeepsEachFilesOwnRowsDeleted(t *testing.T) {
	matchID2Or5 := iceberg.NewOr(
		iceberg.EqualTo(iceberg.Reference("id"), int64(2)),
		iceberg.EqualTo(iceberg.Reference("id"), int64(5)),
	)

	operations := []cowRewriteOp{
		{
			name:        "copy-on-write delete",
			run:         func(t *testing.T, tbl *table.Table) *table.Table { return copyOnWriteDelete(t, tbl, matchID2Or5) },
			wantIDs:     []int64{3, 4},
			wantRecords: 2,
		},
		{
			name: "filtered overwrite",
			run: func(t *testing.T, tbl *table.Table) *table.Table {
				return filteredOverwrite(t, tbl, matchID2Or5, `[{"id": 7, "category": "x"}]`)
			},
			wantIDs:     []int64{3, 4, 7},
			wantRecords: 3,
		},
	}

	recordsJSON := `[
		{"id": 1, "category": "x"}, {"id": 2, "category": "x"}, {"id": 3, "category": "x"},
		{"id": 4, "category": "y"}, {"id": 5, "category": "y"}, {"id": 6, "category": "y"}
	]`

	for _, op := range operations {
		t.Run(op.name, func(t *testing.T) {
			tbl := newPartitionedMergeOnReadTestTable(t)
			tbl = appendRows(t, tbl, recordsJSON)

			// Distinct positions per file: id=1 is first in its file, id=6 is last in its own.
			// So applying one file's vector to the other changes the result.
			tbl = mergeOnReadDelete(t, tbl, 1)
			tbl = mergeOnReadDelete(t, tbl, 6)
			require.Equal(t, 2, liveDVCount(t, tbl))
			require.Equal(t, []int64{2, 3, 4, 5}, idsInTable(t, tbl))

			tbl = op.run(t, tbl)

			assert.Equal(t, op.wantIDs, idsInTable(t, tbl), "each rewritten file must drop only the row its own deletion vector removed")
			assert.Equal(t, op.wantRecords, liveDataRecordCount(t, tbl))
			assert.Zero(t, liveDVCount(t, tbl), "both replaced files must take their deletion vectors with them")
		})
	}
}

func TestCoWRewriteAppliesStackedDeletes(t *testing.T) {
	matchID2 := iceberg.EqualTo(iceberg.Reference("id"), int64(2))
	operations := []cowRewriteOp{
		{
			name:        "copy-on-write delete",
			run:         func(t *testing.T, tbl *table.Table) *table.Table { return copyOnWriteDelete(t, tbl, matchID2) },
			wantIDs:     []int64{4, 5},
			wantRecords: 2,
		},
		{
			name: "filtered overwrite",
			run: func(t *testing.T, tbl *table.Table) *table.Table {
				return filteredOverwrite(t, tbl, matchID2, `[{"id": 6}]`)
			},
			wantIDs:     []int64{4, 5, 6},
			wantRecords: 3,
		},
	}

	for _, op := range operations {
		t.Run(op.name, func(t *testing.T) {
			tbl := newMergeOnReadTestTableVersion(t, "3")
			tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1, 2, 3, 4, 5)
			tbl = mergeOnReadDelete(t, tbl, 1)
			tbl = appendEqualityDelete(t, tbl, []int{1}, `[{"id": 3}]`)
			require.Equal(t, 1, liveDVCount(t, tbl))
			require.Equal(t, []int64{2, 4, 5}, idsInTable(t, tbl))

			tbl = op.run(t, tbl)

			assert.Equal(t, op.wantIDs, idsInTable(t, tbl), "id=1 and id=3 were deleted before the rewrite and must stay deleted")
			assert.Equal(t, op.wantRecords, liveDataRecordCount(t, tbl), "the rewritten file must carry neither already-deleted row")
			assert.Zero(t, liveDVCount(t, tbl))
		})
	}
}

func TestDroppedFilesTakeTheirDeletionVectors(t *testing.T) {
	matchY := iceberg.EqualTo(iceberg.Reference("category"), "y")
	matchYOrID2 := iceberg.NewOr(matchY, iceberg.EqualTo(iceberg.Reference("id"), int64(2)))
	mergeOnReadDeleteWhere := func(filter iceberg.BooleanExpression) func(*testing.T, *table.Table) *table.Table {
		return func(t *testing.T, tbl *table.Table) *table.Table {
			tbl, err := tbl.Delete(t.Context(), filter, nil)
			require.NoError(t, err)

			return tbl
		}
	}

	cases := []struct {
		name    string
		run     func(*testing.T, *table.Table) *table.Table
		wantIDs []int64
		wantDVs int
	}{
		{
			name:    "copy-on-write delete drops a file",
			run:     func(t *testing.T, tbl *table.Table) *table.Table { return copyOnWriteDelete(t, tbl, matchY) },
			wantIDs: []int64{2, 3},
			wantDVs: 1,
		},
		{
			name: "filtered overwrite drops a file",
			run: func(t *testing.T, tbl *table.Table) *table.Table {
				return filteredOverwrite(t, tbl, matchY, `[{"id": 7, "category": "y"}]`)
			},
			wantIDs: []int64{2, 3, 7},
			wantDVs: 1,
		},
		{
			name:    "copy-on-write delete drops a file and rewrites another",
			run:     func(t *testing.T, tbl *table.Table) *table.Table { return copyOnWriteDelete(t, tbl, matchYOrID2) },
			wantIDs: []int64{3},
			wantDVs: 0,
		},
		{
			name: "filtered overwrite drops a file and rewrites another",
			run: func(t *testing.T, tbl *table.Table) *table.Table {
				return filteredOverwrite(t, tbl, matchYOrID2, `[{"id": 7, "category": "y"}]`)
			},
			wantIDs: []int64{3, 7},
			wantDVs: 0,
		},
		{
			name:    "merge-on-read delete drops a file",
			run:     mergeOnReadDeleteWhere(matchY),
			wantIDs: []int64{2, 3},
			wantDVs: 1,
		},
		{
			// The partially deleted file's vector is replaced by a merged one, so one DV stays live.
			name:    "merge-on-read delete drops a file and deletes rows from another",
			run:     mergeOnReadDeleteWhere(matchYOrID2),
			wantIDs: []int64{3},
			wantDVs: 1,
		},
	}

	recordsJSON := `[
		{"id": 1, "category": "x"}, {"id": 2, "category": "x"}, {"id": 3, "category": "x"},
		{"id": 4, "category": "y"}, {"id": 5, "category": "y"}, {"id": 6, "category": "y"}
	]`

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := newPartitionedMergeOnReadTestTable(t)
			tbl = appendRows(t, tbl, recordsJSON)
			tbl = mergeOnReadDelete(t, tbl, 1)
			tbl = mergeOnReadDelete(t, tbl, 6)
			require.Equal(t, 2, liveDVCount(t, tbl))
			require.Equal(t, []int64{2, 3, 4, 5}, idsInTable(t, tbl))

			tbl = tc.run(t, tbl)

			assert.Equal(t, tc.wantIDs, idsInTable(t, tbl))
			assert.Equal(t, tc.wantDVs, liveDVCount(t, tbl), "the deletion vector of every dropped file must be removed with it")
		})
	}
}

// TestCoWRewriteToEmptyWritesNoDataFile rewrites a file whose only surviving row is the one the operation removes,
// so the rewrite has no rows to write.
// No empty data file may stay live, and the file's deletion vector must go too.
func TestCoWRewriteToEmptyWritesNoDataFile(t *testing.T) {
	matchID2 := iceberg.EqualTo(iceberg.Reference("id"), int64(2))
	cases := []struct {
		name          string
		run           func(*testing.T, *table.Table) *table.Table
		wantIDs       []int64
		wantDataFiles int
	}{
		{
			name:          "copy-on-write delete",
			run:           func(t *testing.T, tbl *table.Table) *table.Table { return copyOnWriteDelete(t, tbl, matchID2) },
			wantIDs:       nil,
			wantDataFiles: 0,
		},
		{
			name: "filtered overwrite",
			run: func(t *testing.T, tbl *table.Table) *table.Table {
				return filteredOverwrite(t, tbl, matchID2, `[{"id": 6}]`)
			},
			wantIDs:       []int64{6},
			wantDataFiles: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := newMergeOnReadTestTableVersion(t, "3")
			tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1, 2)
			tbl = mergeOnReadDelete(t, tbl, 1)
			require.Equal(t, 1, liveDVCount(t, tbl))
			require.Equal(t, []int64{2}, idsInTable(t, tbl))

			tbl = tc.run(t, tbl)

			assert.Equal(t, tc.wantIDs, idsInTable(t, tbl))
			dataPaths, _ := liveFilesOnRef(t, tbl, table.MainBranch)
			assert.Len(t, dataPaths, tc.wantDataFiles, "a rewrite with no surviving rows must not leave an empty data file live")
			assert.Zero(t, liveDVCount(t, tbl))
		})
	}
}

// TestCoWRewriteSkipsDeletesThatDoNotApply re-inserts id=1 after an equality delete on it.
// The delete has a lower sequence number than the new file, so rewriting that file must keep the row,
// while the untouched older file must keep its own id=1 hidden.
func TestCoWRewriteSkipsDeletesThatDoNotApply(t *testing.T) {
	matchID4 := iceberg.EqualTo(iceberg.Reference("id"), int64(4))
	operations := []cowRewriteOp{
		{
			name:        "copy-on-write delete",
			run:         func(t *testing.T, tbl *table.Table) *table.Table { return copyOnWriteDelete(t, tbl, matchID4) },
			wantIDs:     []int64{1, 2, 3, 5},
			wantRecords: 5,
		},
		{
			name: "filtered overwrite",
			run: func(t *testing.T, tbl *table.Table) *table.Table {
				return filteredOverwrite(t, tbl, matchID4, `[{"id": 6}]`)
			},
			wantIDs:     []int64{1, 2, 3, 5, 6},
			wantRecords: 6,
		},
	}

	for _, op := range operations {
		t.Run(op.name, func(t *testing.T) {
			tbl := newMergeOnReadTestTableVersion(t, "2")
			tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1, 2, 3)
			tbl = appendEqualityDelete(t, tbl, []int{1}, `[{"id": 1}]`)
			tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1, 4, 5)
			require.Equal(t, []int64{1, 2, 3, 4, 5}, idsInTable(t, tbl))

			tbl = op.run(t, tbl)

			assert.Equal(t, op.wantIDs, idsInTable(t, tbl), "the re-inserted id=1 is newer than the equality delete and must survive the rewrite")
			assert.Equal(t, op.wantRecords, liveDataRecordCount(t, tbl), "only the file holding id=4 is rewritten; the other keeps all 3 of its rows")
		})
	}
}

// TestCoWRewriteKeepsFilesWithoutMatchingRows deletes id=3 from a file holding ids 1, 3 and 5,
// where id=3 is missing or already deleted. The file's bounds say id=3 might be there,
// but no live row matches, so the file and its deletes must stay as they are.
func TestCoWRewriteKeepsFilesWithoutMatchingRows(t *testing.T) {
	matchID3 := iceberg.EqualTo(iceberg.Reference("id"), int64(3))
	cases := []struct {
		name          string
		formatVersion string
		ids           []int64
		seed          func(*testing.T, *table.Table) *table.Table
		seededDVs     int
	}{
		{name: "value inside bounds on v2", formatVersion: "2", ids: []int64{1, 2, 5}},
		{name: "value inside bounds on v3", formatVersion: "3", ids: []int64{1, 2, 5}},
		{
			name: "position delete", formatVersion: "2", ids: []int64{1, 3, 5},
			seed: func(t *testing.T, tbl *table.Table) *table.Table { return mergeOnReadDelete(t, tbl, 3) },
		},
		{
			name: "deletion vector", formatVersion: "3", ids: []int64{1, 3, 5}, seededDVs: 1,
			seed: func(t *testing.T, tbl *table.Table) *table.Table { return mergeOnReadDelete(t, tbl, 3) },
		},
		{
			name: "equality delete on v2", formatVersion: "2", ids: []int64{1, 3, 5},
			seed: func(t *testing.T, tbl *table.Table) *table.Table {
				return appendEqualityDelete(t, tbl, []int{1}, `[{"id": 3}]`)
			},
		},
		{
			name: "equality delete on v3", formatVersion: "3", ids: []int64{1, 3, 5},
			seed: func(t *testing.T, tbl *table.Table) *table.Table {
				return appendEqualityDelete(t, tbl, []int{1}, `[{"id": 3}]`)
			},
		},
		// Row groups hold 5 rows, so 3 falls inside the bounds of the second group only.
		{name: "value inside a row group's bounds on v2", formatVersion: "2", ids: []int64{-6, -5, -4, -3, -2, -1, 0, 1, 2, 4}},
		{name: "value inside a row group's bounds on v3", formatVersion: "3", ids: []int64{-6, -5, -4, -3, -2, -1, 0, 1, 2, 4}},
	}

	operations := []struct {
		name     string
		run      func(*testing.T, *table.Table) *table.Table
		addedIDs []int64
	}{
		{
			name: "copy-on-write delete",
			run:  func(t *testing.T, tbl *table.Table) *table.Table { return copyOnWriteDelete(t, tbl, matchID3) },
		},
		{
			name: "filtered overwrite",
			run: func(t *testing.T, tbl *table.Table) *table.Table {
				return filteredOverwrite(t, tbl, matchID3, `[{"id": 6}]`)
			},
			addedIDs: []int64{6},
		},
	}

	for _, tc := range cases {
		for _, op := range operations {
			t.Run(tc.name+"/"+op.name, func(t *testing.T) {
				tbl := newMergeOnReadTestTableVersion(t, tc.formatVersion)
				tbl = appendRowsOnRef(t, tbl, table.MainBranch, tc.ids...)
				if tc.seed != nil {
					tbl = tc.seed(t, tbl)
				}
				idsBefore := idsInTable(t, tbl)
				require.NotContains(t, idsBefore, int64(3))
				dataBefore, deletesBefore := liveFilesOnRef(t, tbl, table.MainBranch)
				require.Len(t, dataBefore, 1)
				require.Equal(t, tc.seededDVs, liveDVCount(t, tbl))

				tbl = op.run(t, tbl)

				assert.Equal(t, append(idsBefore, op.addedIDs...), idsInTable(t, tbl))
				dataAfter, deletesAfter := liveFilesOnRef(t, tbl, table.MainBranch)
				assert.Contains(t, dataAfter, dataBefore[0], "a file with no row matching the filter must not be rewritten")
				assert.Len(t, dataAfter, 1+len(op.addedIDs))
				assert.ElementsMatch(t, deletesBefore, deletesAfter, "the kept file's deletes must stay live")

				summary := tbl.CurrentSnapshot().Summary.Properties
				assert.Empty(t, summary["deleted-data-files"])
				assert.Empty(t, summary["removed-delete-files"])
			})
		}
	}
}

// TestCoWRewriteOnlyRewritesFilesWithMatchingRows deletes ids 2 and 5 from two files, (1, 3) and (4, 5).
// Both files' bounds overlap the filter, but only the second holds a matching row, so only it is rewritten.
func TestCoWRewriteOnlyRewritesFilesWithMatchingRows(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			tbl := newMergeOnReadTestTableVersion(t, version)
			tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1, 3)
			untouched, _ := liveFilesOnRef(t, tbl, table.MainBranch)
			require.Len(t, untouched, 1)
			tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4, 5)

			tbl = copyOnWriteDelete(t, tbl, iceberg.IsIn(iceberg.Reference("id"), int64(2), int64(5)))

			assert.Equal(t, []int64{1, 3, 4}, idsInTable(t, tbl))
			dataAfter, _ := liveFilesOnRef(t, tbl, table.MainBranch)
			assert.Len(t, dataAfter, 2)
			assert.Contains(t, dataAfter, untouched[0])

			summary := tbl.CurrentSnapshot().Summary.Properties
			assert.Equal(t, "1", summary["deleted-data-files"])
			assert.Equal(t, "1", summary["added-data-files"])
			assert.Equal(t, "2", summary["deleted-records"])
			assert.Equal(t, "1", summary["added-records"])
		})
	}
}

// TestCoWRewriteCheckSkipsRowGroups checks that the check for matching rows skips the row groups
// whose statistics show that none of their rows match.
// Row groups hold 5 rows, so the file has a group with ids 1 to 6 and a group with ids 8 to 12.
// Both filters fall inside the file's bounds and match no row, so the file is kept.
// id = 3 falls inside the first group's bounds and id = 7 falls inside no group's bounds,
// so the check reads the first group for id = 3 and no group for id = 7.
func TestCoWRewriteCheckSkipsRowGroups(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			bytesRead := func(id int64) int64 {
				tbl := newMergeOnReadTestTableVersion(t, version)
				tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1, 2, 4, 5, 6, 8, 9, 10, 11, 12)
				before, _ := liveFilesOnRef(t, tbl, table.MainBranch)
				tbl, counter := withCountingIO(t, tbl)

				tbl = copyOnWriteDelete(t, tbl, iceberg.EqualTo(iceberg.Reference("id"), id))

				after, _ := liveFilesOnRef(t, tbl, table.MainBranch)
				assert.Equal(t, before, after)

				return counter.parquetBytes.Load()
			}

			assert.Less(t, bytesRead(7), bytesRead(3))
		})
	}
}

// TestCoWRewriteChecksRowsLikeTheRewrite checks files that the check for matching rows must still rewrite.
// It must judge the rows of a file as the rewrite does: after type promotion and initial defaults for a rewrite
// that preserves row lineage, and for a filter that binds to a constant on a nullable column.
// It must also read every row group that holds a row to drop, and apply equality deletes on columns
// the filter does not reference.
func TestCoWRewriteChecksRowsLikeTheRewrite(t *testing.T) {
	cases := []struct {
		name          string
		formatVersion string
		setup         func(*testing.T, *table.Table) *table.Table
		filter        iceberg.BooleanExpression
		wantIDs       []int64
	}{
		{
			// i < 2^40 binds to true, but the NULL row must stay, so the file is rewritten.
			name: "literal above an int column's range on v2", formatVersion: "2",
			setup:   withNullableIntColumn,
			filter:  iceberg.LessThan(iceberg.Reference("i"), int64(1<<40)),
			wantIDs: []int64{2},
		},
		{
			name: "literal above an int column's range on v3", formatVersion: "3",
			setup:   withNullableIntColumn,
			filter:  iceberg.LessThan(iceberg.Reference("i"), int64(1<<40)),
			wantIDs: []int64{2},
		},
		{
			// 1.1 written as a float reads as 1.100000023841858 once promoted, which is greater than 1.1.
			name: "float promoted to double", formatVersion: "3",
			setup: func(t *testing.T, tbl *table.Table) *table.Table {
				t.Helper()
				tbl = evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
					return u.AddColumn([]string{"f"}, iceberg.PrimitiveTypes.Float32, "", false, nil)
				})
				tbl = appendRows(t, tbl, `[{"id": 1, "f": 1.1}, {"id": 2, "f": 0.5}, {"id": 3, "f": 0.7}]`)

				return evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
					return u.UpdateColumn([]string{"f"}, table.ColumnUpdate{
						FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Float64},
					})
				})
			},
			filter:  iceberg.GreaterThan(iceberg.Reference("f"), 1.1),
			wantIDs: []int64{2, 3},
		},
		{
			// loc.country is added after the file is written, so present loc structs read its default.
			name: "nested initial default", formatVersion: "3",
			setup: func(t *testing.T, tbl *table.Table) *table.Table {
				t.Helper()
				tbl = evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
					return u.AddColumn([]string{"loc"}, iceberg.NewStructType(
						iceberg.NestedField{ID: 100, Name: "city", Type: iceberg.PrimitiveTypes.String}), "", false, nil)
				})
				tbl = appendRows(t, tbl, `[{"id": 1, "loc": {"city": "Berlin"}}, {"id": 2, "loc": null}, {"id": 3, "loc": {"city": "Seoul"}}]`)

				return evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
					return u.AddColumn([]string{"loc", "country"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("DE"))
				})
			},
			filter:  iceberg.EqualTo(iceberg.Reference("loc.country"), "DE"),
			wantIDs: []int64{2},
		},
		{
			// The filter also reads id, so the check must still read loc's other fields to know which loc structs are null.
			name: "nested initial default with another column", formatVersion: "3",
			setup: withNestedInitialDefault,
			filter: iceberg.NewAnd(
				iceberg.EqualTo(iceberg.Reference("loc.country"), "DE"),
				iceberg.EqualTo(iceberg.Reference("id"), int64(1))),
			wantIDs: []int64{2, 3},
		},
		{
			// st.r is required, but st is optional, so st.r can still be NULL.
			name: "required field in an optional struct", formatVersion: "3",
			setup: func(t *testing.T, tbl *table.Table) *table.Table {
				t.Helper()
				tbl = evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
					return u.AddColumn([]string{"st"}, iceberg.NewStructType(
						iceberg.NestedField{ID: 100, Name: "r", Type: iceberg.PrimitiveTypes.Int32, Required: true}), "", false, nil)
				})

				return appendRows(t, tbl, `[{"id": 1, "st": {"r": 5}}, {"id": 2, "st": null}, {"id": 3, "st": {"r": 7}}]`)
			},
			filter:  iceberg.EqualTo(iceberg.Reference("st.r"), int32(5)),
			wantIDs: []int64{2, 3},
		},
		{
			// Row groups hold 5 rows, so every row of the second group matches and none of the first.
			name: "match fills a row group on v2", formatVersion: "2",
			setup:   withTwoRowGroups,
			filter:  iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(6)),
			wantIDs: []int64{1, 2, 3, 4, 5},
		},
		{
			name: "match fills a row group on v3", formatVersion: "3",
			setup:   withTwoRowGroups,
			filter:  iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(6)),
			wantIDs: []int64{1, 2, 3, 4, 5},
		},
		{
			// 1.3 written as a float reads as 1.2999999523162842 once promoted, which is greater than 1.2999999.
			// Only the first row group matches, so it must not be pruned.
			name: "float promoted to double in a row group", formatVersion: "3",
			setup: func(t *testing.T, tbl *table.Table) *table.Table {
				t.Helper()
				tbl = evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
					return u.AddColumn([]string{"f"}, iceberg.PrimitiveTypes.Float32, "", false, nil)
				})
				tbl = appendRows(t, tbl, `[
					{"id": 1, "f": 1.3}, {"id": 2, "f": 1.3}, {"id": 3, "f": 1.3}, {"id": 4, "f": 1.3}, {"id": 5, "f": 1.3},
					{"id": 6, "f": 0.5}, {"id": 7, "f": 0.5}, {"id": 8, "f": 0.5}, {"id": 9, "f": 0.5}, {"id": 10, "f": 0.5}
				]`)

				return evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
					return u.UpdateColumn([]string{"f"}, table.ColumnUpdate{
						FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Float64},
					})
				})
			},
			filter:  iceberg.GreaterThan(iceberg.Reference("f"), 1.2999999),
			wantIDs: []int64{6, 7, 8, 9, 10},
		},
		{
			// id is required, so "id IS NULL" binds to false and id is not one of the filter columns.
			name: "predicate that binds to a constant on a required column", formatVersion: "3",
			setup: func(t *testing.T, tbl *table.Table) *table.Table {
				t.Helper()

				return appendRows(t, tbl, `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}, {"id": 3, "data": "c"}]`)
			},
			filter:  iceberg.NewOr(iceberg.IsNull(iceberg.Reference("id")), iceberg.EqualTo(iceberg.Reference("data"), "b")),
			wantIDs: []int64{1, 3},
		},
		{
			// The equality delete removes id 2 through the data column, which the filter does not reference.
			name: "equality delete on another column", formatVersion: "3",
			setup: func(t *testing.T, tbl *table.Table) *table.Table {
				t.Helper()
				tbl = appendRows(t, tbl, `[{"id": 1, "data": "a"}, {"id": 2, "data": "b"}, {"id": 3, "data": "c"}]`)

				return appendEqualityDelete(t, tbl, []int{2}, `[{"data": "b"}]`)
			},
			filter:  iceberg.IsIn(iceberg.Reference("id"), int64(2), int64(3)),
			wantIDs: []int64{1},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := tc.setup(t, newMergeOnReadTestTableVersion(t, tc.formatVersion))

			tbl = copyOnWriteDelete(t, tbl, tc.filter)

			assert.Equal(t, tc.wantIDs, idsInTable(t, tbl))
			summary := tbl.CurrentSnapshot().Summary.Properties
			assert.Equal(t, "1", summary["deleted-data-files"])
			assert.Equal(t, "1", summary["added-data-files"])
		})
	}
}

// withTwoRowGroups appends ids 1 to 10 in one file, which the table's row group limit splits into two groups.
func withTwoRowGroups(t *testing.T, tbl *table.Table) *table.Table {
	t.Helper()

	return appendRowsOnRef(t, tbl, table.MainBranch, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
}

// withNullableIntColumn adds an optional int column i and appends ids 1 to 3, where id 2 has a NULL i.
func withNullableIntColumn(t *testing.T, tbl *table.Table) *table.Table {
	t.Helper()

	tbl = evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
		return u.AddColumn([]string{"i"}, iceberg.PrimitiveTypes.Int32, "", false, nil)
	})

	return appendRows(t, tbl, `[{"id": 1, "i": 5}, {"id": 2, "i": null}, {"id": 3, "i": 7}]`)
}

// withNestedInitialDefault adds a struct column loc with a city field and appends ids 1 to 3, where id 2 has a NULL loc.
// It then adds loc.country with the initial default "DE", so the file has no country field.
func withNestedInitialDefault(t *testing.T, tbl *table.Table) *table.Table {
	t.Helper()

	tbl = evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
		return u.AddColumn([]string{"loc"}, iceberg.NewStructType(
			iceberg.NestedField{ID: 100, Name: "city", Type: iceberg.PrimitiveTypes.String}), "", false, nil)
	})
	tbl = appendRows(t, tbl, `[{"id": 1, "loc": {"city": "Berlin"}}, {"id": 2, "loc": null}, {"id": 3, "loc": {"city": "Seoul"}}]`)

	return evolveSchema(t, tbl, func(u *table.UpdateSchema) *table.UpdateSchema {
		return u.AddColumn([]string{"loc", "country"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("DE"))
	})
}

// countingIO counts the bytes read from Parquet files.
type countingIO struct {
	iceio.LocalFS
	parquetBytes atomic.Int64
}

func (c *countingIO) Open(ctx context.Context, name string) (iceio.File, error) {
	f, err := c.LocalFS.Open(ctx, name)
	if err != nil || !strings.HasSuffix(name, ".parquet") {
		return f, err
	}

	return &countingFile{File: f, parent: c}, nil
}

type countingFile struct {
	iceio.File
	parent *countingIO
}

func (f *countingFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	f.parent.parquetBytes.Add(int64(n))

	return n, err
}

// withCountingIO returns tbl with an IO that counts the bytes read from Parquet files from now on.
func withCountingIO(t *testing.T, tbl *table.Table) (*table.Table, *countingIO) {
	t.Helper()

	counter := &countingIO{}
	fsF := func(context.Context) (iceio.IO, error) { return counter, nil }
	cat := &concurrentTestCatalog{metadata: tbl.Metadata(), location: tbl.MetadataLocation(), fsF: fsF}

	return table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), fsF, cat), counter
}

// evolveSchema commits the schema change that update makes.
func evolveSchema(t *testing.T, tbl *table.Table, update func(*table.UpdateSchema) *table.UpdateSchema) *table.Table {
	t.Helper()

	tx := tbl.NewTransaction()
	require.NoError(t, update(tx.UpdateSchema(true, false)).Commit())
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	return tbl
}

// mergeOnReadDelete deletes id on a table configured for merge-on-read deletes.
func mergeOnReadDelete(t *testing.T, tbl *table.Table, id int64) *table.Table {
	t.Helper()

	tbl, err := tbl.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), id), nil)
	require.NoError(t, err)

	return tbl
}

// copyOnWriteDelete switches the table to copy-on-write in its own commit, then deletes the rows matching filter.
func copyOnWriteDelete(t *testing.T, tbl *table.Table, filter iceberg.BooleanExpression) *table.Table {
	t.Helper()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeCopyOnWrite}))
	tbl, err := tx.Commit(t.Context())
	require.NoError(t, err)

	tbl, err = tbl.Delete(t.Context(), filter, nil)
	require.NoError(t, err)

	return tbl
}

// filteredOverwrite replaces the rows matching filter with the given records.
func filteredOverwrite(t *testing.T, tbl *table.Table, filter iceberg.BooleanExpression, recordsJSON string) *table.Table {
	t.Helper()

	rdr := rowsReader(t, tbl, recordsJSON)
	defer rdr.Release()

	tbl, err := tbl.Overwrite(t.Context(), rdr, nil, table.WithOverwriteFilter(filter))
	require.NoError(t, err)

	return tbl
}

func appendRows(t *testing.T, tbl *table.Table, recordsJSON string) *table.Table {
	t.Helper()

	rdr := rowsReader(t, tbl, recordsJSON)
	defer rdr.Release()

	tbl, err := tbl.Append(t.Context(), rdr, nil)
	require.NoError(t, err)

	return tbl
}

func rowsReader(t *testing.T, tbl *table.Table, recordsJSON string) array.RecordReader {
	t.Helper()

	arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{recordsJSON})
	require.NoError(t, err)
	t.Cleanup(data.Release)

	return array.NewTableReader(data, -1)
}

// liveDataRecordCount sums record_count over the live data files of the current snapshot,
// including rows that deletes hide from a scan.
func liveDataRecordCount(t *testing.T, tbl *table.Table) int64 {
	t.Helper()

	fs, err := tbl.FS(t.Context())
	require.NoError(t, err)
	snapshot := tbl.CurrentSnapshot()
	require.NotNil(t, snapshot)
	manifests, err := snapshot.Manifests(t.Context(), fs)
	require.NoError(t, err)

	var total int64
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentData {
			continue
		}
		for entry, err := range m.Entries(t.Context(), fs, true) {
			require.NoError(t, err)
			total += entry.DataFile().Count()
		}
	}

	return total
}
