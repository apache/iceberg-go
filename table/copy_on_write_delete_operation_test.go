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
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// A copy-on-write delete that writes the kept rows of a file into a new file
// commits an overwrite snapshot, as Java's BaseOverwriteFiles does. A delete
// that only drops whole files keeps the delete operation.
func TestCopyOnWriteDeleteSnapshotOperation(t *testing.T) {
	tests := []struct {
		name          string
		formatVersion string
		filter        iceberg.BooleanExpression
		want          table.Operation
	}{
		{"v1 rewrite", "1", iceberg.EqualTo(iceberg.Reference("id"), int64(2)), table.OpOverwrite},
		{"v2 rewrite", "2", iceberg.EqualTo(iceberg.Reference("id"), int64(2)), table.OpOverwrite},
		{"v1 whole file", "1", iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(1)), table.OpDelete},
		{"v2 whole file", "2", iceberg.GreaterThanEqual(iceberg.Reference("id"), int64(1)), table.OpDelete},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			location := filepath.ToSlash(t.TempDir())
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
			)
			meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
				iceberg.Properties{
					table.PropertyFormatVersion: tt.formatVersion,
					table.WriteDeleteModeKey:    table.WriteModeCopyOnWrite,
				})
			require.NoError(t, err)

			metaLoc := location + "/metadata/v1.metadata.json"
			fsF := func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }
			cat := &concurrentTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}
			tbl := table.New(table.Identifier{"db", "cow_delete_operation"}, meta, metaLoc, fsF, cat)
			tbl = appendTenRows(t, tbl)

			txn := tbl.NewTransaction()
			require.NoError(t, txn.Delete(ctx, tt.filter, nil))
			tbl, err = txn.Commit(ctx)
			require.NoError(t, err)

			snap := tbl.CurrentSnapshot()
			require.NotNil(t, snap)
			require.NotNil(t, snap.Summary)
			require.Equal(t, tt.want, snap.Summary.Operation)
		})
	}
}
