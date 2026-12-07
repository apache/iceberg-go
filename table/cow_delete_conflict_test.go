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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// newCoWConflictTestTable builds a table that deletes via merge-on-read (so a
// concurrent delete writes delete files rather than rewriting data) and
// retries commits, so a lost CAS race is refreshed and replayed. Both the
// delete and update isolation levels are set to isolation.
func newCoWConflictTestTable(t *testing.T, formatVersion string, isolation table.IsolationLevel) *table.Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion:        formatVersion,
			table.WriteDeleteModeKey:           table.WriteModeMergeOnRead,
			table.WriteDeleteIsolationLevelKey: string(isolation),
			table.WriteUpdateIsolationLevelKey: string(isolation),
			table.CommitNumRetriesKey:          "2",
			table.CommitMinRetryWaitMsKey:      "1",
			table.CommitMaxRetryWaitMsKey:      "2",
			table.CommitTotalRetryTimeoutMsKey: "1000",
		})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}

	return table.New(table.Identifier{"db", "cow_delete_conflict"}, meta, metaLoc, fsF, cat)
}

func cowTestRecords(t *testing.T, rowsJSON string) array.RecordReader {
	t.Helper()

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{rowsJSON})
	require.NoError(t, err)
	t.Cleanup(data.Release)

	rdr := array.NewTableReader(data, -1)
	t.Cleanup(rdr.Release)

	return rdr
}

// stageCopyOnWrite stages, without committing, a copy-on-write removal of the
// rows matching filter through either Delete or Overwrite (with no new rows).
func stageCopyOnWrite(t *testing.T, tbl *table.Table, op string, filter iceberg.BooleanExpression) *table.Transaction {
	t.Helper()
	ctx := context.Background()

	txn := tbl.NewTransaction()
	switch op {
	case "delete":
		require.NoError(t, txn.SetProperties(iceberg.Properties{
			table.WriteDeleteModeKey: table.WriteModeCopyOnWrite,
		}))
		require.NoError(t, txn.Delete(ctx, filter, nil))
	case "overwrite":
		require.NoError(t, txn.Overwrite(ctx, cowTestRecords(t, `[]`), nil, table.WithOverwriteFilter(filter)))
	default:
		t.Fatalf("unknown op %q", op)
	}

	return txn
}

var (
	cowFormatVersions = []string{"2", "3"}
	cowIsolations     = []table.IsolationLevel{table.IsolationSerializable, table.IsolationSnapshot}
	cowOps            = []string{"delete", "overwrite"}

	cowRemovals = []struct {
		name   string
		filter iceberg.BooleanExpression
	}{
		// id==2 matches part of the file, so it is rewritten.
		{"rewritten", iceberg.EqualTo(iceberg.Reference("id"), int64(2))},
		// id>=1 matches every row, so the file is dropped outright.
		{"fully deleted", iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(1))},
	}
)

// TestCopyOnWriteConflict_ConcurrentDeleteOnRemovedFile proves a copy-on-write
// Delete or Overwrite is rejected, at every isolation level, when a concurrent
// commit added a delete against a data file it removes. Without the validator,
// refresh-and-replay swaps the original file for a rewrite built from the stale
// snapshot, dropping the concurrent delete and resurrecting its row (#2090).
func TestCopyOnWriteConflict_ConcurrentDeleteOnRemovedFile(t *testing.T) {
	for _, version := range cowFormatVersions {
		for _, isolation := range cowIsolations {
			for _, op := range cowOps {
				for _, removal := range cowRemovals {
					name := fmt.Sprintf("v%s/%s/%s/%s", version, isolation, op, removal.name)
					t.Run(name, func(t *testing.T) {
						ctx := context.Background()
						tbl := appendTenRows(t, newCoWConflictTestTable(t, version, isolation))

						txn := stageCopyOnWrite(t, tbl, op, removal.filter)

						// A concurrent merge-on-read delete of id==4 commits first.
						_, err := tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(4)), nil)
						require.NoError(t, err)

						_, err = txn.Commit(ctx)
						require.ErrorIs(t, err, table.ErrConflictingDeleteFiles)
					})
				}
			}
		}
	}
}

// TestCopyOnWriteConflict_ConcurrentAppendCommits is the control: a concurrent
// commit that adds no deletes (an append outside the filter) must not trip the
// validator, so the replayed copy-on-write commit lands with both changes.
func TestCopyOnWriteConflict_ConcurrentAppendCommits(t *testing.T) {
	for _, version := range cowFormatVersions {
		for _, isolation := range cowIsolations {
			for _, op := range cowOps {
				t.Run(fmt.Sprintf("v%s/%s/%s", version, isolation, op), func(t *testing.T) {
					ctx := context.Background()
					tbl := appendTenRows(t, newCoWConflictTestTable(t, version, isolation))

					txn := stageCopyOnWrite(t, tbl, op, iceberg.EqualTo(iceberg.Reference("id"), int64(2)))

					_, err := tbl.Append(ctx, cowTestRecords(t, `[{"id":11,"data":"k"},{"id":12,"data":"l"}]`), nil)
					require.NoError(t, err)

					committed, err := txn.Commit(ctx)
					require.NoError(t, err)
					require.Equal(t, []int64{1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, idsInTable(t, committed))
				})
			}
		}
	}
}

func TestCaseInsensitiveFiltersRemainBoundAfterConcurrentAppend(t *testing.T) {
	tests := []struct {
		name            string
		writeDeleteMode string
		operation       string
	}{
		{name: "merge-on-read delete", writeDeleteMode: table.WriteModeMergeOnRead, operation: "delete"},
		{name: "copy-on-write delete", writeDeleteMode: table.WriteModeCopyOnWrite, operation: "delete"},
		{name: "overwrite", writeDeleteMode: table.WriteModeMergeOnRead, operation: "overwrite"},
	}
	scenarios := []struct {
		name             string
		appendCustomerID int64
		wantConflict     bool
	}{
		{name: "unrelated append", appendCustomerID: 99},
		{name: "matching append", appendCustomerID: 2, wantConflict: true},
	}
	for _, tt := range tests {
		for _, scenario := range scenarios {
			t.Run(tt.name+"/"+scenario.name, func(t *testing.T) {
				ctx := context.Background()
				tbl := newCaseInsensitiveRetryTable(t, tt.writeDeleteMode)

				txn := tbl.NewTransaction()
				var err error
				filter := iceberg.EqualTo(iceberg.Reference("customerid"), int64(2))
				switch tt.operation {
				case "delete":
					err = txn.Delete(ctx, filter, nil, table.WithDeleteCaseInsensitive())
				case "overwrite":
					err = txn.Overwrite(ctx, caseInsensitiveRetryRecords(t, `[]`), nil,
						table.WithOverwriteFilter(filter), table.WithOverwriteCaseInsensitive())
				}
				require.NoError(t, err)

				concurrentRows := fmt.Sprintf(`[{"id":3,"CustomerID":%d}]`, scenario.appendCustomerID)
				_, err = tbl.Append(ctx, caseInsensitiveRetryRecords(t, concurrentRows), nil)
				require.NoError(t, err)

				committed, err := txn.Commit(ctx)
				if scenario.wantConflict {
					require.ErrorIs(t, err, table.ErrConflictingDataFiles)

					return
				}
				require.NoError(t, err)
				require.Equal(t, []int64{1, 3}, idsInTable(t, committed))
			})
		}
	}
}

func TestCaseInsensitiveConflictValidationUsesPartitionProjection(t *testing.T) {
	operations := []struct {
		name      string
		overwrite bool
	}{
		{name: "delete"},
		{name: "overwrite", overwrite: true},
	}
	scenarios := []struct {
		name             string
		appendCustomerID int64
		wantConflict     bool
	}{
		{name: "unrelated partition", appendCustomerID: 99},
		{name: "matching partition", appendCustomerID: 2, wantConflict: true},
	}
	for _, operation := range operations {
		for _, scenario := range scenarios {
			t.Run(operation.name+"/"+scenario.name, func(t *testing.T) {
				ctx := context.Background()
				tbl := newPartitionedCaseInsensitiveRetryTable(t, table.WriteModeMergeOnRead)
				txn := tbl.NewTransaction()
				filter := iceberg.EqualTo(iceberg.Reference("customerid"), int64(2))
				var err error
				if operation.overwrite {
					err = txn.Overwrite(ctx, caseInsensitiveRetryRecords(t, `[]`), nil,
						table.WithOverwriteFilter(filter), table.WithOverwriteCaseInsensitive())
				} else {
					err = txn.Delete(ctx, filter, nil, table.WithDeleteCaseInsensitive())
				}
				require.NoError(t, err)

				concurrentRows := fmt.Sprintf(`[ {"id":3,"CustomerID":%d} ]`, scenario.appendCustomerID)
				_, err = tbl.Append(ctx, caseInsensitiveRetryRecords(t, concurrentRows), nil)
				require.NoError(t, err)

				committed, err := txn.Commit(ctx)
				if scenario.wantConflict {
					require.ErrorIs(t, err, table.ErrConflictingDataFiles)

					return
				}
				require.NoError(t, err)
				require.Equal(t, []int64{1, 3}, idsInTable(t, committed))
			})
		}
	}
}

func TestConflictChecksKeepCaseSensitivityPerOperation(t *testing.T) {
	ctx := context.Background()
	tbl := newCaseInsensitiveRetryTable(t, table.WriteModeMergeOnRead)
	txn := tbl.NewTransaction()

	// The first operation binds its filter case-sensitively. The second opts
	// into case-insensitive binding in the same transaction.
	err := txn.Delete(ctx, iceberg.EqualTo(iceberg.Reference("CustomerID"), int64(1)), nil)
	require.NoError(t, err)
	err = txn.Delete(ctx, iceberg.EqualTo(iceberg.Reference("customerid"), int64(2)), nil,
		table.WithDeleteCaseInsensitive())
	require.NoError(t, err)

	_, err = tbl.Append(ctx, caseInsensitiveRetryRecords(t, `[{"id":3,"CustomerID":99}]`), nil)
	require.NoError(t, err)

	committed, err := txn.Commit(ctx)
	require.NoError(t, err)
	require.Equal(t, []int64{3}, idsInTable(t, committed))
}

func newCaseInsensitiveRetryTable(t *testing.T, deleteMode string) *table.Table {
	return newCaseInsensitiveRetryTableWithSpec(t, deleteMode, *iceberg.UnpartitionedSpec)
}

func newPartitionedCaseInsensitiveRetryTable(t *testing.T, deleteMode string) *table.Table {
	spec := iceberg.NewPartitionSpecID(0, iceberg.PartitionField{
		SourceIDs: []int{2},
		FieldID:   1000,
		Name:      "customer_id",
		Transform: iceberg.IdentityTransform{},
	})

	return newCaseInsensitiveRetryTableWithSpec(t, deleteMode, spec)
}

func newCaseInsensitiveRetryTableWithSpec(t *testing.T, deleteMode string, spec iceberg.PartitionSpec) *table.Table {
	t.Helper()
	ctx := context.Background()
	location := filepath.ToSlash(t.TempDir())
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "CustomerID", Type: iceberg.PrimitiveTypes.Int64, Required: false},
	)
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, location,
		iceberg.Properties{
			table.PropertyFormatVersion:        "2",
			table.WriteDeleteModeKey:           deleteMode,
			table.CommitNumRetriesKey:          "2",
			table.CommitMinRetryWaitMsKey:      "1",
			table.CommitMaxRetryWaitMsKey:      "2",
			table.CommitTotalRetryTimeoutMsKey: "1000",
		})
	require.NoError(t, err)

	metaLoc := location + "/metadata/v1.metadata.json"
	fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
	cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "case_sensitive_retry"}, meta, metaLoc, fsF, cat)
	tbl, err = tbl.Append(ctx, caseInsensitiveRetryRecords(t, `[{"id":1,"CustomerID":1},{"id":2,"CustomerID":2}]`), nil)
	require.NoError(t, err)

	return tbl
}

func caseInsensitiveRetryRecords(t *testing.T, rowsJSON string) array.RecordReader {
	t.Helper()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "CustomerID", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	data, err := array.TableFromJSON(memory.DefaultAllocator, schema, []string{rowsJSON})
	require.NoError(t, err)
	t.Cleanup(data.Release)

	rdr := array.NewTableReader(data, -1)
	t.Cleanup(rdr.Release)

	return rdr
}

// TestCopyOnWriteConflict_ConcurrentDeleteOnUntouchedFileCommits pins the
// validator's scope: a concurrent delete against a data file this commit does
// not remove must not reject it. v3 deletion vectors carry
// referenced_data_file, and v2 position deletes keep full file_path bounds
// (#2141), so either resolves to its exact target.
func TestCopyOnWriteConflict_ConcurrentDeleteOnUntouchedFileCommits(t *testing.T) {
	for _, version := range cowFormatVersions {
		for _, isolation := range cowIsolations {
			for _, op := range cowOps {
				t.Run(fmt.Sprintf("v%s/%s/%s", version, isolation, op), func(t *testing.T) {
					ctx := context.Background()
					tbl := appendTenRows(t, newCoWConflictTestTable(t, version, isolation))
					// A second data file that the id==2 removal does not touch.
					tbl, err := tbl.Append(ctx, cowTestRecords(t, `[{"id":11,"data":"k"},{"id":12,"data":"l"}]`), nil)
					require.NoError(t, err)

					txn := stageCopyOnWrite(t, tbl, op, iceberg.EqualTo(iceberg.Reference("id"), int64(2)))

					_, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(12)), nil)
					require.NoError(t, err)

					committed, err := txn.Commit(ctx)
					require.NoError(t, err)
					require.Equal(t, []int64{1, 3, 4, 5, 6, 7, 8, 9, 10, 11}, idsInTable(t, committed))
				})
			}
		}
	}
}

// TestCopyOnWriteConflict_ConcurrentDeleteOnKeptFileCommits checks a file whose
// bounds overlap the filter but that holds no matching row. The commit keeps
// that file, so a concurrent delete against it must not reject the commit.
func TestCopyOnWriteConflict_ConcurrentDeleteOnKeptFileCommits(t *testing.T) {
	for _, version := range cowFormatVersions {
		for _, isolation := range cowIsolations {
			for _, op := range cowOps {
				t.Run(fmt.Sprintf("v%s/%s/%s", version, isolation, op), func(t *testing.T) {
					ctx := context.Background()
					tbl := appendTenRows(t, newCoWConflictTestTable(t, version, isolation))
					// id==12 lies inside this file's [11, 13] bounds, but no row has it.
					tbl, err := tbl.Append(ctx, cowTestRecords(t, `[{"id":11,"data":"k"},{"id":13,"data":"m"}]`), nil)
					require.NoError(t, err)

					txn := stageCopyOnWrite(t, tbl, op, iceberg.IsIn(iceberg.Reference("id"), int64(2), int64(12)))

					_, err = tbl.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(13)), nil)
					require.NoError(t, err)

					committed, err := txn.Commit(ctx)
					require.NoError(t, err)
					require.Equal(t, []int64{1, 3, 4, 5, 6, 7, 8, 9, 10, 11}, idsInTable(t, committed))
				})
			}
		}
	}
}

// TestCopyOnWriteConflict_ConcurrentRemovalOfSameFileDiverges pins the other
// half of copy-on-write conflict detection: when a concurrent commit already
// removed a data file this commit also removes, the stale commit aborts
// terminally with ErrCommitDiverged (the retry rebuild's checkRemovedFiles)
// rather than rebuilding the file from the stale snapshot, and the table keeps
// the concurrent result.
func TestCopyOnWriteConflict_ConcurrentRemovalOfSameFileDiverges(t *testing.T) {
	for _, version := range cowFormatVersions {
		for _, isolation := range cowIsolations {
			for _, op := range cowOps {
				for _, removal := range cowRemovals {
					name := fmt.Sprintf("v%s/%s/%s/%s", version, isolation, op, removal.name)
					t.Run(name, func(t *testing.T) {
						ctx := context.Background()
						tbl := appendTenRows(t, newCoWConflictTestTable(t, version, isolation))

						txn := stageCopyOnWrite(t, tbl, op, removal.filter)

						// A concurrent copy-on-write delete of id==4 rewrites the
						// same data file first.
						_, err := stageCopyOnWrite(t, tbl, "delete", iceberg.EqualTo(iceberg.Reference("id"), int64(4))).Commit(ctx)
						require.NoError(t, err)

						_, err = txn.Commit(ctx)
						require.ErrorIs(t, err, table.ErrCommitDiverged)
						require.ErrorContains(t, err, "no longer on the branch head")
						require.NotErrorIs(t, err, table.ErrCommitFailed)

						require.NoError(t, tbl.Refresh(ctx))
						require.Equal(t, []int64{1, 2, 3, 5, 6, 7, 8, 9, 10}, idsInTable(t, tbl))
					})
				}
			}
		}
	}
}
