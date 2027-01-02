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
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

const (
	relativePathTestLocation         = "mem://relative-paths/table"
	relativePathTestMetadataLocation = relativePathTestLocation + "/metadata/00001-new.metadata.json"
)

// relativePathTestMetadata returns metadata whose metadata-log, statistics and
// partition statistics use relative paths, and the absolute paths they name.
func relativePathTestMetadata(t *testing.T, formatVersion int) (table.Metadata, []string) {
	t.Helper()
	meta, err := table.ParseMetadataString(fmt.Sprintf(`{
		"format-version": %d, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
		"location": %q, "last-sequence-number": 0, "last-updated-ms": 1602638573590,
		"last-column-id": 0, "next-row-id": 0, "current-schema-id": 0,
		"schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
		"default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
		"default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}],
		"metadata-log": [{"metadata-file": "metadata/00000-old.metadata.json", "timestamp-ms": 1602638573000}],
		"statistics": [{
			"snapshot-id": 1, "statistics-path": "metadata/stats-1.puffin",
			"file-size-in-bytes": 4, "file-footer-size-in-bytes": 1, "blob-metadata": []
		}],
		"partition-statistics": [{
			"snapshot-id": 1, "statistics-path": "metadata/partition-stats-1.parquet", "file-size-in-bytes": 4
		}]
	}`, formatVersion, relativePathTestLocation))
	require.NoError(t, err)

	return meta, []string{
		relativePathTestLocation + "/metadata/00000-old.metadata.json",
		relativePathTestLocation + "/metadata/stats-1.puffin",
		relativePathTestLocation + "/metadata/partition-stats-1.parquet",
	}
}

// V4 metadata may name files by relative paths, which cleanup does not resolve
// yet. It must refuse the table rather than delete those files as orphans.
func TestOrphanCleanupRefusesV4Tables(t *testing.T) {
	v4, referenced := relativePathTestMetadata(t, 4)
	v3, _ := relativePathTestMetadata(t, 3)
	older := WithCleanupFilesOlderThan(0)

	// The plan lists the referenced files, so executing it would delete them.
	plan := func(t *testing.T, fsF table.FSysF) OrphanCleanupPlan {
		t.Helper()
		plan, err := PlanOrphanFiles(t.Context(), table.New(table.Identifier{"db", "t"}, v3,
			relativePathTestMetadataLocation, fsF, nil), older)
		require.NoError(t, err)
		require.ElementsMatch(t, referenced, plan.Files())

		return plan
	}

	for _, tt := range []struct {
		name   string
		loaded table.Metadata // the catalog always holds the v4 metadata
		run    func(context.Context, *table.Table, OrphanCleanupPlan) error
	}{
		{"plan", v4, func(ctx context.Context, tbl *table.Table, _ OrphanCleanupPlan) error {
			_, err := PlanOrphanFiles(ctx, tbl, older)

			return err
		}},
		{"delete", v4, func(ctx context.Context, tbl *table.Table, _ OrphanCleanupPlan) error {
			_, err := DeleteOrphanFiles(ctx, tbl, older)

			return err
		}},
		{"delete dry run", v4, func(ctx context.Context, tbl *table.Table, _ OrphanCleanupPlan) error {
			_, err := DeleteOrphanFiles(ctx, tbl, older, WithCleanupDryRun(true))

			return err
		}},
		{"execute", v4, func(ctx context.Context, tbl *table.Table, plan OrphanCleanupPlan) error {
			_, err := ExecuteOrphanCleanup(ctx, tbl, plan)

			return err
		}},
		{"execute dry run", v4, func(ctx context.Context, tbl *table.Table, plan OrphanCleanupPlan) error {
			_, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithCleanupDryRun(true))

			return err
		}},
		{"delete after upgrade", v3, func(ctx context.Context, tbl *table.Table, _ OrphanCleanupPlan) error {
			_, err := DeleteOrphanFiles(ctx, tbl, older)

			return err
		}},
		{"execute after upgrade", v3, func(ctx context.Context, tbl *table.Table, plan OrphanCleanupPlan) error {
			_, err := ExecuteOrphanCleanup(ctx, tbl, plan)

			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			fs := iceio.NewMemFS()
			for _, path := range append([]string{relativePathTestMetadataLocation}, referenced...) {
				require.NoError(t, fs.WriteFile(ctx, path, []byte("file")))
			}
			fsF := testFSF(fs)
			cat := &orphanCleanupTestCatalog{metadata: v4, location: relativePathTestMetadataLocation, fsF: fsF}
			tbl := table.New(table.Identifier{"db", "t"}, tt.loaded, relativePathTestMetadataLocation, fsF, cat)

			err := tt.run(ctx, tbl, plan(t, fsF))
			for _, path := range referenced {
				file, openErr := fs.Open(ctx, path)
				require.NoError(t, openErr, "a referenced file must not be deleted")
				require.NoError(t, file.Close())
			}
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
		})
	}
}

func TestOrphanCleanupAllowsTablesBeforeV4(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			tbl, orphan := orphanCleanupGCTestTable(t, iceio.NewMemFS(),
				iceberg.Properties{table.PropertyFormatVersion: strconv.Itoa(version)})
			require.Equal(t, version, tbl.Metadata().FormatVersion())

			result, err := DeleteOrphanFiles(t.Context(), tbl, WithCleanupFilesOlderThan(0))
			require.NoError(t, err)
			require.Equal(t, []string{orphan}, result.DeletedFiles)
		})
	}
}
