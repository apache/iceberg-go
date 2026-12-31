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
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A limited scan must return as many live rows as the limit allows, whichever
// manifests it planned.
func TestRowLimitedScanOfMergeOnReadTable(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			tbl := newBranchPlanningTable(t, iceberg.Properties{
				table.PropertyFormatVersion: version,
				table.WriteDeleteModeKey:    table.WriteModeMergeOnRead,
			})

			// Every round deletes one row of its own batch and one of the previous.
			live := map[int64]bool{}
			for first := int64(1); first <= 13; first += 4 {
				tbl = appendRowsOnRef(t, tbl, table.MainBranch, first, first+1, first+2, first+3)
				for id := first; id < first+4; id++ {
					live[id] = true
				}
				for _, id := range []int64{first, first - 1} {
					if !live[id] {
						continue
					}
					txn := tbl.NewTransaction()
					require.NoError(t, txn.Delete(t.Context(), iceberg.EqualTo(iceberg.Reference("id"), id), nil))
					var err error
					tbl, err = txn.Commit(t.Context())
					require.NoError(t, err)
					delete(live, id)
				}
			}

			all, err := tbl.Scan().PlanFiles(t.Context())
			require.NoError(t, err)
			limited, err := tbl.Scan().UseRowLimit(1).PlanFiles(t.Context())
			require.NoError(t, err)
			require.Less(t, len(limited), len(all), "a small limit must not plan every file")

			for limit := 1; limit <= len(live)+1; limit++ {
				result, err := tbl.Scan().UseRowLimit(int64(limit)).ToArrowTable(t.Context())
				require.NoError(t, err)
				assert.EqualValues(t, min(limit, len(live)), result.NumRows(), "limit %d", limit)
				seen := map[int64]bool{}
				for _, chunk := range result.Column(0).Data().Chunks() {
					for _, id := range chunk.(*array.Int64).Int64Values() {
						assert.True(t, live[id], "limit %d returned deleted row %d", limit, id)
						assert.False(t, seen[id], "limit %d returned row %d twice", limit, id)
						seen[id] = true
					}
				}
				result.Release()
			}
		})
	}
}
