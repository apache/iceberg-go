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
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestCopyOnWriteDeleteSnapshotOperation(t *testing.T) {
	tests := []struct {
		name          string
		formatVersion string
		filter        iceberg.BooleanExpression
		want          table.Operation
	}{
		{"v1 rewrite", "1", iceberg.EqualTo(iceberg.Reference("id"), int64(2)), table.OpOverwrite},
		{"v2 rewrite", "2", iceberg.EqualTo(iceberg.Reference("id"), int64(2)), table.OpOverwrite},
		{"v3 rewrite", "3", iceberg.EqualTo(iceberg.Reference("id"), int64(2)), table.OpOverwrite},
		{"v1 whole file", "1", iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(1)), table.OpDelete},
		{"v2 whole file", "2", iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(1)), table.OpDelete},
		{"v3 whole file", "3", iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(1)), table.OpDelete},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := appendTenRows(t, newCoWConflictTestTable(t, tt.formatVersion, table.IsolationSerializable))

			txn := stageCopyOnWrite(t, tbl.NewTransaction(), "delete", tt.filter)
			tbl, err := txn.Commit(context.Background())
			require.NoError(t, err)

			snap := tbl.CurrentSnapshot()
			require.NotNil(t, snap)
			require.NotNil(t, snap.Summary)
			require.Equal(t, tt.want, snap.Summary.Operation)
		})
	}
}
