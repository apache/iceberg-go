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

package maintenance

import (
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// A live file of a v4 snapshot is only reachable through its root manifest,
// which iceberg-go cannot read yet. Cleanup must fail rather than delete it.
func TestOrphanCleanupRefusesV4Snapshots(t *testing.T) {
	fs := iceio.NewMemFS()
	location := "mem://v4-cleanup/table"
	metadataLocation := location + "/metadata/v1.metadata.json"
	meta, err := table.ParseMetadataString(`{
		"format-version": 4, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
		"location": "` + location + `", "last-sequence-number": 1, "last-updated-ms": 1602638573590,
		"last-column-id": 1, "next-row-id": 1, "current-schema-id": 0,
		"schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}],
		"default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
		"default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}],
		"current-snapshot-id": 1,
		"snapshots": [{
			"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1602638573590,
			"root-manifest": "` + location + `/metadata/root-1.parquet", "root-size-in-bytes": 1,
			"summary": {"operation": "append"}, "first-row-id": 0, "added-rows": 1
		}]
	}`)
	require.NoError(t, err)

	fsF := testFSF(fs)
	catalog := &orphanCleanupTestCatalog{metadata: meta, location: metadataLocation, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "v4_cleanup"}, meta, metadataLocation, fsF, catalog)
	dataPath := location + "/data/live.parquet"
	require.NoError(t, fs.WriteFile(t.Context(), dataPath, []byte("data")))

	_, err = DeleteOrphanFiles(t.Context(), tbl,
		WithCleanupLocation(location+"/data"),
		WithCleanupFilesOlderThan(0),
	)
	require.ErrorIs(t, err, iceberg.ErrNotImplemented)

	file, err := fs.Open(t.Context(), dataPath)
	require.NoError(t, err, "the live file must not be deleted")
	require.NoError(t, file.Close())
}
