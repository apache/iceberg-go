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
	"errors"
	"fmt"
	stdfs "io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/schemes"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gocloud.dev/blob/memblob"
)

func TestPrefixMismatchMode_String(t *testing.T) {
	tests := []struct {
		mode     PrefixMismatchMode
		expected string
	}{
		{PrefixMismatchError, "ERROR"},
		{PrefixMismatchIgnore, "IGNORE"},
		{PrefixMismatchDelete, "DELETE"},
		{PrefixMismatchMode(999), "UNKNOWN"},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			assert.Equal(t, tt.expected, tt.mode.String())
		})
	}
}

func TestOrphanCleanupOptions(t *testing.T) {
	cfg := &orphanCleanupConfig{}

	WithCleanupLocation("/test/location")(cfg)
	assert.Equal(t, "/test/location", cfg.location)

	testDuration := 24 * time.Hour
	WithCleanupFilesOlderThan(testDuration)(cfg)
	assert.Equal(t, testDuration, cfg.olderThan)

	WithCleanupDryRun(true)(cfg)
	assert.True(t, cfg.dryRun)

	deleteFunc := func(context.Context, string) error { return nil }
	WithCleanupDeleteFunc(deleteFunc)(cfg)
	assert.NotNil(t, cfg.deleteFunc)

	WithCleanupMaxConcurrency(8)(cfg)
	assert.Equal(t, 8, cfg.maxConcurrency)

	WithPrefixMismatchMode(PrefixMismatchIgnore)(cfg)
	assert.Equal(t, PrefixMismatchIgnore, cfg.prefixMismatchMode)

	schemes := map[string]string{"s3,s3a,s3n": "s3"}
	WithEqualSchemes(schemes)(cfg)
	assert.Equal(t, schemes, cfg.equalSchemes)

	authorities := map[string]string{"host1,host2": "canonical"}
	WithEqualAuthorities(authorities)(cfg)
	assert.Equal(t, authorities, cfg.equalAuthorities)
}

func TestFlattenURIEquivalences(t *testing.T) {
	equivalences := map[string]string{
		"s3,s3a,s3n": "s3",
		"s3a,gs":     "gs",
		"single":     "canonical",
	}

	assert.Equal(t, map[string]string{
		"s3":     "s3",
		"s3a":    "gs",
		"s3n":    "s3",
		"gs":     "gs",
		"single": "canonical",
	}, flattenURIEquivalences(equivalences))
}

func TestFlattenURIEquivalencesUsesLexicographicallyLastGroup(t *testing.T) {
	equivalences := map[string]string{
		"s3, s3a": "s3",
		"s3a,s3n": "s3n",
	}

	assert.Equal(t, map[string]string{
		"s3":  "s3",
		"s3a": "s3n",
		"s3n": "s3n",
	}, flattenURIEquivalences(equivalences))
}

func TestFlattenURIEquivalencesPreservesExactMappingPrecedence(t *testing.T) {
	equivalences := map[string]string{
		"host1":       "canonical",
		"host1,host2": "other",
		"host2":       "canonical",
	}

	flattened := flattenURIEquivalences(equivalences)
	assert.Equal(t, "canonical", flattened["host1"])
	assert.Equal(t, "canonical", flattened["host2"])
}

func TestEqualAuthoritiesPreservesExactMappingAcrossOptions(t *testing.T) {
	cfg := newOrphanCleanupConfig(
		WithEqualAuthorities(map[string]string{
			"host1": "canonical",
		}),
		WithEqualAuthorities(map[string]string{
			"host1,host2": "other",
			"host2":       "canonical",
		}),
	)

	assert.Equal(t, "canonical", applyAuthorityEquivalence("host1", cfg.equalAuthorities))
	assert.Equal(t, "canonical", applyAuthorityEquivalence("host2", cfg.equalAuthorities))
}

func TestNewOrphanCleanupConfigFlattensURIEquivalences(t *testing.T) {
	cfg := newOrphanCleanupConfig(
		WithEqualSchemes(map[string]string{
			"s3,s3a": "s3",
		}),
		WithEqualAuthorities(map[string]string{
			"host1,host2": "canonical",
		}),
	)

	assert.Equal(t, "s3", applySchemeEquivalence("s3a", cfg.equalSchemes))
	assert.Equal(t, "canonical", applyAuthorityEquivalence("host2", cfg.equalAuthorities))
	assert.NotContains(t, cfg.equalSchemes, "s3,s3a")
	assert.NotContains(t, cfg.equalAuthorities, "host1,host2")
}

func TestOrphanCleanupPlanDoesNotExpandAfterPlanning(t *testing.T) {
	ctx := context.Background()
	fs := iceio.NewMemFS()
	location := "mem://plan-race/table"
	metadataLocation := location + "/metadata/v1.metadata.json"

	meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	require.NoError(t, fs.WriteFile(context.Background(), metadataLocation, nil))

	plannedOrphan := location + "/data/planned.parquet"
	newOrphan := location + "/data/appeared-after-confirmation.parquet"
	require.NoError(t, fs.WriteFile(context.Background(), plannedOrphan, []byte("planned")))

	tbl := table.New(
		[]string{"db", "plan_race"},
		meta,
		metadataLocation,
		func(context.Context) (iceio.IO, error) { return fs, nil },
		&orphanCleanupTestCatalog{metadata: meta, location: metadataLocation, fsF: testFSF(fs)},
	)

	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(time.Hour))
	require.NoError(t, err)
	assert.Equal(t, []string{plannedOrphan}, plan.Files())
	assert.Equal(t, []OrphanFile{{Path: plannedOrphan, SizeBytes: int64(len("planned"))}}, plan.OrphanFiles())
	assert.False(t, plan.Cutoff().IsZero())

	require.NoError(t, fs.WriteFile(context.Background(), newOrphan, []byte("new")))
	_, err = ExecuteOrphanCleanup(ctx, tbl, plan, WithCleanupFilesOlderThan(time.Hour))
	require.ErrorContains(t, err, "WithCleanupFilesOlderThan")

	result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithCleanupMaxConcurrency(1))
	require.NoError(t, err)
	assert.Equal(t, []string{plannedOrphan}, result.DeletedFiles)

	_, err = fs.Open(context.Background(), plannedOrphan)
	assert.ErrorIs(t, err, stdfs.ErrNotExist)
	file, err := fs.Open(context.Background(), newOrphan)
	require.NoError(t, err)
	assert.NoError(t, file.Close())
}

func TestPlanOrphanFilesRejectsRefsOnlySnapshotHistory(t *testing.T) {
	fs := iceio.NewMemFS()
	var fsCalls atomic.Int32
	location := "mem://refs-only/table"
	metadataLocation := location + "/metadata/v1.metadata.json"

	meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	tbl := table.New(
		[]string{"db", "refs_only"},
		meta,
		metadataLocation,
		func(context.Context) (iceio.IO, error) {
			fsCalls.Add(1)

			return fs, nil
		},
		nil,
		table.WithSnapshotHistoryLimitedToRefs(true),
	)

	checks := map[string]func() error{
		"plan": func() error {
			_, err := PlanOrphanFiles(context.Background(), tbl)

			return err
		},
		"delete": func() error {
			_, err := DeleteOrphanFiles(context.Background(), tbl)

			return err
		},
		"delete dry run": func() error {
			_, err := DeleteOrphanFiles(context.Background(), tbl, WithCleanupDryRun(true))

			return err
		},
		"execute": func() error {
			_, err := ExecuteOrphanCleanup(context.Background(), tbl, OrphanCleanupPlan{})

			return err
		},
		"execute dry run": func() error {
			_, err := ExecuteOrphanCleanup(context.Background(), tbl, OrphanCleanupPlan{}, WithCleanupDryRun(true))

			return err
		},
	}
	for name, check := range checks {
		t.Run(name, func(t *testing.T) {
			err := check()
			require.ErrorIs(t, err, table.ErrInvalidOperation)
			require.ErrorContains(t, err, "snapshot-loading-mode=refs")
			require.ErrorContains(t, err, "snapshot-loading-mode=all")
			require.Zero(t, fsCalls.Load(), "cleanup must reject before acquiring the filesystem")
		})
	}
}

func TestCleanupWithoutTableLocation(t *testing.T) {
	ctx := t.Context()
	const input = `{
		"format-version": 4, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
		"last-sequence-number": 0, "last-updated-ms": 1602638573590, "last-column-id": 0,
		"next-row-id": 0, "current-schema-id": 0,
		"schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
		"default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}],
		"last-partition-id": 999, "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}]
	}`
	meta, err := table.ParseMetadataString(input)
	require.NoError(t, err)

	const location = "s3://warehouse/db/tbl"
	const metadataPath = location + "/metadata/v1.metadata.json"
	const orphan = location + "/data/orphan.parquet"
	const unrelated = "s3://warehouse/other/data/file.parquet"
	bucket := memblob.OpenBucket(nil)
	t.Cleanup(func() { require.NoError(t, bucket.Close()) })
	fs := blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("warehouse", schemes.S3...))
	for _, path := range []string{metadataPath, orphan, unrelated} {
		require.NoError(t, fs.WriteFile(ctx, path, []byte("file")))
	}
	var fsCalls atomic.Int32
	fsF := func(context.Context) (iceio.IO, error) {
		fsCalls.Add(1)

		return fs, nil
	}
	cat := &orphanCleanupTestCatalog{metadata: meta, location: metadataPath, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "t"}, meta, metadataPath, fsF, cat)

	_, err = PlanOrphanFiles(ctx, tbl)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	for _, dryRun := range []bool{true, false} {
		_, err = DeleteOrphanFiles(ctx, tbl, WithCleanupDryRun(dryRun))
		require.ErrorIs(t, err, table.ErrInvalidOperation)
	}
	require.Zero(t, fsCalls.Load())

	t.Run("cleanup rejects bare keys for a metadata URI", func(t *testing.T) {
		for _, key := range []string{"warehouse/db/tbl", "db/tbl"} {
			opts := []OrphanCleanupOption{WithCleanupLocation(key), WithCleanupFilesOlderThan(0)}
			_, err := PlanOrphanFiles(ctx, tbl, opts...)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument, key)
			result, err := DeleteOrphanFiles(ctx, tbl, opts...)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument, key)
			require.Empty(t, result.DeletedFiles)
		}
		require.Zero(t, fsCalls.Load())
	})

	t.Run("purge removes referenced metadata without a directory walk", func(t *testing.T) {
		listable := &mockListableIO{root: "untouched"}
		tbl := table.New(table.Identifier{"db", "t"}, meta, metadataPath, testFSF(listable), nil)
		require.NoError(t, PurgeFiles(ctx, tbl))
		require.Equal(t, "untouched", listable.root)
		require.Equal(t, []string{metadataPath}, listable.removed)
	})

	t.Run("both table and metadata locations missing", func(t *testing.T) {
		listable := &mockListableIO{root: "untouched"}
		tbl := table.New(table.Identifier{"db", "t"}, meta, "", testFSF(listable), nil)
		_, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location))
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		require.NoError(t, PurgeFiles(ctx, tbl))
		require.Equal(t, "untouched", listable.root)
		require.Empty(t, listable.removed)
	})

	t.Run("purge with GC disabled removes only metadata", func(t *testing.T) {
		disabled, err := table.ParseMetadataString(strings.Replace(input, `"format-version": 4,`,
			`"format-version": 4, "properties": {"gc.enabled": "false"},`, 1))
		require.NoError(t, err)
		listable := &mockListableIO{root: "untouched"}
		tbl := table.New(table.Identifier{"db", "t"}, disabled, metadataPath, testFSF(listable), nil)
		require.NoError(t, PurgeFiles(ctx, tbl))
		require.Equal(t, "untouched", listable.root)
		require.Equal(t, []string{metadataPath}, listable.removed)
	})

	t.Run("purge without directory listing removes referenced metadata", func(t *testing.T) {
		plain := &mockPlainIO{}
		tbl := table.New(table.Identifier{"db", "t"}, meta, metadataPath, testFSF(plain), nil)
		require.NoError(t, PurgeFiles(ctx, tbl))
		require.Equal(t, []string{metadataPath}, plain.removed)
	})

	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location), WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{orphan}, plan.Files())
	result, err := ExecuteOrphanCleanup(ctx, tbl, plan)
	require.NoError(t, err)
	require.Equal(t, []string{orphan}, result.DeletedFiles)
	for _, path := range []string{metadataPath, unrelated} {
		file, err := fs.Open(ctx, path)
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
}

func TestPlanOrphanFilesAllowsFullHistoryOnEmptyTable(t *testing.T) {
	ctx := t.Context()
	fs := iceio.NewMemFS()
	const location = "mem://full-history/empty"
	const metadataLocation = location + "/metadata/v1.metadata.json"
	const orphanPath = location + "/data/orphan.parquet"

	meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	require.NoError(t, fs.WriteFile(ctx, metadataLocation, []byte("metadata")))
	require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

	var fsCalls atomic.Int32
	tbl := table.New(
		table.Identifier{"db", "full_history"},
		meta,
		metadataLocation,
		func(context.Context) (iceio.IO, error) {
			fsCalls.Add(1)

			return fs, nil
		},
		nil,
		table.WithSnapshotHistoryLimitedToRefs(false),
	)
	require.False(t, tbl.SnapshotHistoryLimitedToRefs())

	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
	require.NoError(t, err, "full-history loads must be allowed even when a table has no snapshots")
	require.Equal(t, []string{orphanPath}, plan.Files())
	require.Positive(t, fsCalls.Load(), "full-history planning must reach the filesystem")
}

func TestOrphanCleanupChecksGCBeforeRefsOnlyHistory(t *testing.T) {
	ctx := t.Context()
	location := "mem://refs-only-gc-disabled/table"
	meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder,
		location, iceberg.Properties{table.GCEnabledKey: "false"})
	require.NoError(t, err)

	fsCalls := 0
	tbl := table.New(
		table.Identifier{"db", "refs_only_gc_disabled"}, meta,
		location+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) {
			fsCalls++

			return nil, errors.New("filesystem must not be accessed")
		},
		nil, table.WithSnapshotHistoryLimitedToRefs(true),
	)

	checks := map[string]func() error{
		"plan": func() error {
			_, err := PlanOrphanFiles(ctx, tbl)

			return err
		},
		"delete": func() error {
			_, err := DeleteOrphanFiles(ctx, tbl)

			return err
		},
		"delete dry run": func() error {
			_, err := DeleteOrphanFiles(ctx, tbl, WithCleanupDryRun(true))

			return err
		},
		"execute": func() error {
			_, err := ExecuteOrphanCleanup(ctx, tbl, OrphanCleanupPlan{})

			return err
		},
		"execute dry run": func() error {
			_, err := ExecuteOrphanCleanup(ctx, tbl, OrphanCleanupPlan{}, WithCleanupDryRun(true))

			return err
		},
	}
	for name, check := range checks {
		t.Run(name, func(t *testing.T) {
			err := check()
			require.ErrorContains(t, err, "GC is disabled")
			require.False(t, errors.Is(err, table.ErrInvalidOperation))
			require.Zero(t, fsCalls, "rejection must happen before filesystem access")
		})
	}
}

// PurgeFiles runs after catalogs have dropped a table. A refs-only load must
// not block that cleanup: when GC is enabled the directory walk covers files
// in the table location, while disabled GC still permits metadata removal.
func TestPurgeFilesAllowsRefsOnlySnapshotHistory(t *testing.T) {
	for _, tc := range []struct {
		name       string
		gcEnabled  string
		removeData bool
	}{
		{name: "gc enabled", gcEnabled: "true", removeData: true},
		{name: "gc disabled", gcEnabled: "false", removeData: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			location := t.TempDir()
			metadataLocation := filepath.Join(location, "metadata", "v1.metadata.json")
			dataLocation := filepath.Join(location, "data", "part-0001.parquet")
			for _, filename := range []string{metadataLocation, dataLocation} {
				require.NoError(t, os.MkdirAll(filepath.Dir(filename), 0o755))
				require.NoError(t, os.WriteFile(filename, []byte("test"), 0o644))
			}

			meta, err := table.NewMetadata(iceberg.NewSchema(0), nil,
				table.UnsortedSortOrder, location, iceberg.Properties{table.GCEnabledKey: tc.gcEnabled})
			require.NoError(t, err)
			tbl := table.New(
				table.Identifier{"db", "refs_only"}, meta, metadataLocation,
				func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
				nil, table.WithSnapshotHistoryLimitedToRefs(true),
			)
			require.True(t, tbl.SnapshotHistoryLimitedToRefs())

			require.NoError(t, PurgeFiles(ctx, tbl),
				"purge must not reject refs-only history after catalog drop")
			require.NoFileExists(t, metadataLocation)
			if tc.removeData {
				require.NoFileExists(t, dataLocation)
			} else {
				require.FileExists(t, dataLocation,
					"gc.enabled=false must protect data even when history is refs-only")
			}
		})
	}
}

func TestExecuteOrphanCleanupRejectsPlanningOptions(t *testing.T) {
	tests := []struct {
		name string
		opt  OrphanCleanupOption
	}{
		{name: "location", opt: WithCleanupLocation("mem://other")},
		{name: "age", opt: WithCleanupFilesOlderThan(time.Hour)},
		{name: "prefix mismatch mode", opt: WithPrefixMismatchMode(PrefixMismatchIgnore)},
		{name: "equal schemes", opt: WithEqualSchemes(map[string]string{"s3a": "s3"})},
		{name: "equal authorities", opt: WithEqualAuthorities(map[string]string{"old": "new"})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ExecuteOrphanCleanup(context.Background(), &table.Table{}, OrphanCleanupPlan{}, tt.opt)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "only valid while planning")
		})
	}
}

func TestPlanOrphanFilesHonorsModificationTimes(t *testing.T) {
	ctx := context.Background()
	location := "s3://bucket/mtime-table"
	metadataLocation := location + "/metadata/v1.metadata.json"
	oldPath := location + "/data/old.parquet"
	recentPath := location + "/data/recent.parquet"
	now := time.Now()

	meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	mockFS := &mockListableIO{
		entries: []mockWalkEntry{
			{path: location, info: mockFileInfo{name: "mtime-table", mode: stdfs.ModeDir}},
			{path: metadataLocation, info: mockFileInfo{name: "v1.metadata.json"}},
			{path: oldPath, info: mockFileInfo{name: "old.parquet", size: 10, modTime: now.Add(-2 * time.Hour)}},
			{path: recentPath, info: mockFileInfo{name: "recent.parquet", size: 20, modTime: now.Add(-10 * time.Minute)}},
		},
	}
	tbl := table.New(
		table.Identifier{"db", "mtime"},
		meta,
		metadataLocation,
		func(context.Context) (iceio.IO, error) { return mockFS, nil },
		nil,
	)

	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(time.Hour))
	require.NoError(t, err)
	assert.Equal(t, []string{oldPath}, plan.Files())
	assert.Equal(t, []OrphanFile{{Path: oldPath, SizeBytes: 10}}, plan.OrphanFiles())
}

func TestPlanOrphanFilesPreservesPOSIXInterpretationOfAmbiguousUNCReference(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX double-slash paths are ambiguous only on non-Windows hosts")
	}

	for _, tt := range []struct {
		name           string
		tableLocation  string
		metadataPath   string
		referencedPath string
		listedPath     string
	}{
		{
			name:           "case",
			tableLocation:  "//nas/share/table",
			metadataPath:   "//nas/share/table/metadata/v1.metadata.json",
			referencedPath: "//nas/share/table/Data/file.parquet",
			listedPath:     "/nas/share/table/Data/file.parquet",
		},
		{
			name:           "dot segment",
			tableLocation:  "//nas/share",
			metadataPath:   "//nas/share/metadata/v1.metadata.json",
			referencedPath: "//nas/share/../live.parquet",
			listedPath:     "/nas/live.parquet",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, tt.tableLocation, nil)
			require.NoError(t, err)
			builder, err := table.MetadataBuilderFromBase(meta, tt.metadataPath)
			require.NoError(t, err)
			require.NoError(t, builder.SetStatistics(table.StatisticsFile{
				SnapshotID:      1,
				StatisticsPath:  tt.referencedPath,
				BlobMetadata:    []table.BlobMetadata{},
				FileSizeInBytes: 4,
			}))
			meta, err = builder.Build()
			require.NoError(t, err)

			fsys := &mockListableIO{entries: []mockWalkEntry{{
				path: tt.listedPath,
				info: mockFileInfo{name: "file.parquet", size: 4},
			}}}
			tbl := table.New(
				table.Identifier{"db", "tbl"},
				meta,
				tt.metadataPath,
				func(context.Context) (iceio.IO, error) { return fsys, nil },
				nil,
			)

			plan, err := PlanOrphanFiles(context.Background(), tbl, WithCleanupFilesOlderThan(0))
			require.NoError(t, err)
			assert.Empty(t, plan.Files())
		})
	}
}

func TestPlanOrphanFilesMatchesNativeHierarchicalFileURIPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("covers the native POSIX interpretation of hierarchical file URIs")
	}

	const (
		tableLocation = "/C:/Warehouse/Table"
		metadataPath  = "/C:/Warehouse/Table/metadata/v1.metadata.json"
		listedPath    = "/C:/Warehouse/Table/Data/file.parquet"
	)

	for _, reference := range []string{
		"file:///C:/Warehouse/Table/Data/file.parquet",
		"file://localhost/C:/Warehouse/Table/Data/file.parquet",
	} {
		t.Run(reference, func(t *testing.T) {
			meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, tableLocation, nil)
			require.NoError(t, err)
			builder, err := table.MetadataBuilderFromBase(meta, metadataPath)
			require.NoError(t, err)
			require.NoError(t, builder.SetStatistics(table.StatisticsFile{
				SnapshotID:      1,
				StatisticsPath:  reference,
				BlobMetadata:    []table.BlobMetadata{},
				FileSizeInBytes: 4,
			}))
			meta, err = builder.Build()
			require.NoError(t, err)

			fsys := &mockListableIO{entries: []mockWalkEntry{{
				path: listedPath,
				info: mockFileInfo{name: "file.parquet", size: 4},
			}}}
			tbl := table.New(
				table.Identifier{"db", "tbl"},
				meta,
				metadataPath,
				func(context.Context) (iceio.IO, error) { return fsys, nil },
				nil,
			)

			plan, err := PlanOrphanFiles(context.Background(), tbl, WithCleanupFilesOlderThan(0))
			require.NoError(t, err)
			assert.Empty(t, plan.Files())
		})
	}
}

func TestNormalizeFilePath(t *testing.T) {
	cfg := &orphanCleanupConfig{
		equalSchemes:     map[string]string{"s3": "s3", "s3a": "s3", "s3n": "s3"},
		equalAuthorities: map[string]string{"endpoint1": "canonical", "endpoint2": "canonical"},
	}
	hierarchicalWindowsFileURI := "c:/warehouse/file.parquet"
	if runtime.GOOS != "windows" {
		hierarchicalWindowsFileURI = "/C:/warehouse/file.parquet"
	}

	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "local_path",
			input:    "/local/path/file.txt",
			expected: "/local/path/file.txt",
		},
		{
			name:     "windows_path",
			input:    "C:\\Windows\\path\\file.txt",
			expected: "c:/windows/path/file.txt",
		},
		{
			name:     "s3_url",
			input:    "s3://bucket/path/file.txt",
			expected: "s3://bucket/path/file.txt",
		},
		{
			name:     "s3a_to_s3_scheme_equivalence",
			input:    "s3a://bucket/path/file.txt",
			expected: "s3://bucket/path/file.txt",
		},
		{
			name:     "windows_file_uri",
			input:    "file:///C:/warehouse/data/../file.parquet",
			expected: hierarchicalWindowsFileURI,
		},
		{
			name:     "uppercase_windows_file_uri",
			input:    "FILE:///C:/warehouse/data/../file.parquet",
			expected: hierarchicalWindowsFileURI,
		},
		{
			name:     "opaque_windows_file_uri",
			input:    "file:C:/Warehouse/data/../file.parquet",
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "uppercase_opaque_windows_file_uri",
			input:    "FILE:C:/Warehouse/data/../file.parquet",
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "windows_drive_authority_file_uri",
			input:    "file://C:/Warehouse/data/../file.parquet",
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "windows_drive_double_slash",
			input:    "C://warehouse/file.parquet",
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "windows_drive_triple_slash",
			input:    "C:///warehouse/file.parquet",
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "lowercase_windows_drive_double_slash",
			input:    "c://warehouse/file.parquet",
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "unc_file_uri",
			input:    "file://server/share/data/../file.parquet",
			expected: "//server/share/file.parquet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := normalizeFilePathWithConfig(tt.input, cfg)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestNormalizeNonURLPath(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "unix_path",
			input:    "/path/to/file.txt",
			expected: "/path/to/file.txt",
		},
		{
			name:     "windows_path",
			input:    "C:\\Windows\\path\\file.txt",
			expected: "c:/windows/path/file.txt",
		},
		{
			name:     "relative_path",
			input:    "./relative/path/../file.txt",
			expected: "relative/file.txt",
		},
		{
			name:     "windows_path_with_dot_segments",
			input:    `C:\warehouse\data\..\file.parquet`,
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "mixed_separators_with_dot_segments",
			input:    `C:\warehouse/data\..\file.parquet`,
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "unc_path",
			input:    `\\server\share\data\..\file.parquet`,
			expected: "//server/share/file.parquet",
		},
		{
			name:     "windows_drive_root",
			input:    `C:\..\file.parquet`,
			expected: "c:/file.parquet",
		},
		{
			name:     "windows_drive_root_only",
			input:    `C:\`,
			expected: "c:/",
		},
		{
			name:     "windows_forward_slash_drive_root_only",
			input:    "C:/",
			expected: "c:/",
		},
		{
			name:     "windows_drive_relative_root_only",
			input:    "C:",
			expected: "c:",
		},
		{
			name:     "windows_drive_root_with_multiple_parent_segments",
			input:    `C:\warehouse\..\..\file.parquet`,
			expected: "c:/file.parquet",
		},
		{
			name:     "windows_drive_relative_path",
			input:    `C:foo\..\bar`,
			expected: "c:bar",
		},
		{
			name:     "unc_share_root",
			input:    `\\server\share\..\file.parquet`,
			expected: "//server/share/file.parquet",
		},
		{
			name:     "forward_slash_unc_share_root",
			input:    `//server/share/../file.parquet`,
			expected: "//server/share/file.parquet",
		},
		{
			name:     "bare_unc_share_root",
			input:    `//server/share`,
			expected: "//server/share",
		},
		{
			name:     "unc_parent_to_share_root",
			input:    `\\server\share\foo\..`,
			expected: "//server/share",
		},
		{
			name:     "forward_slash_unc_parent_to_share_root",
			input:    `//server/share/foo/..`,
			expected: "//server/share",
		},
		{
			name:     "forward_slash_unc_dot_share_root",
			input:    `//server/share/.`,
			expected: "//server/share",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := normalizeNonURLPath(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestNormalizeNonURLPathIsIdempotent(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{name: "windows_drive", input: `C:\warehouse\data\..\file.parquet`},
		{name: "windows_drive_root", input: `C:\`},
		{name: "windows_forward_slash_drive_root", input: "C:/"},
		{name: "windows_drive_relative_root", input: "C:"},
		{name: "windows_drive_relative", input: `C:foo\..\bar`},
		{name: "unc", input: `\\server\share\data\..\file.parquet`},
		{name: "forward_slash_unc", input: `//server/share/../file.parquet`},
		{name: "bare_unc_share_root", input: `//server/share`},
		{name: "unc_parent_to_share_root", input: `\\server\share\foo\..`},
		{name: "forward_slash_unc_parent_to_share_root", input: `//server/share/foo/..`},
		{name: "forward_slash_unc_dot_share_root", input: `//server/share/.`},
		{name: "unix", input: "/warehouse/data/../file.parquet"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			normalized := normalizeNonURLPath(tt.input)
			secondPass := normalizeNonURLPath(normalized)
			assert.Equal(t, normalized, secondPass, "normalizeNonURLPath must be idempotent")
		})
	}
}

func TestFilePathKey(t *testing.T) {
	hierarchicalWindowsFileURI := "c:/warehouse/file.parquet"
	if runtime.GOOS != "windows" {
		hierarchicalWindowsFileURI = "/C:/Warehouse/file.parquet"
	}

	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "uppercase file scheme",
			input:    "FILE:///warehouse/file.parquet",
			expected: "/warehouse/file.parquet",
		},
		{
			name:     "encoded local file path",
			input:    "file:///warehouse%20space/file.parquet",
			expected: "/warehouse space/file.parquet",
		},
		{
			name:     "opaque Windows file URI",
			input:    "file:C:/Warehouse/data/../file.parquet",
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "hierarchical Windows file URI",
			input:    "file:///C:/Warehouse/data/../file.parquet",
			expected: hierarchicalWindowsFileURI,
		},
		{
			name:     "uppercase hierarchical Windows file URI",
			input:    "FILE:///C:/Warehouse/data/../file.parquet",
			expected: hierarchicalWindowsFileURI,
		},
		{
			name:     "Windows drive authority file URI",
			input:    "file://C:/Warehouse/data/../file.parquet",
			expected: "c:/warehouse/file.parquet",
		},
		{
			name:     "escaped remote separator",
			input:    "s3://bucket/path%2Ffile.parquet",
			expected: "/path%2Ffile.parquet",
		},
		{
			name:     "duplicate remote separator",
			input:    "s3://bucket/path//file.parquet",
			expected: "/path//file.parquet",
		},
		{
			name:     "remote dot segment",
			input:    "s3://bucket/path/../file.parquet",
			expected: "/path/../file.parquet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, filePathKey(tt.input))
		})
	}
}

func TestIsFileOrphanDoesNotAliasWindowsDrivePaths(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{"C:/data/file.parquet": true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan("D:/data/file.parquet", referencedFiles, index, cfg)
	require.NoError(t, err)
	assert.True(t, isOrphan, "different Windows drives must not share a path key")
}

func TestIsFileOrphanMatchesWindowsDotSegments(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{`C:\warehouse\data\..\file.parquet`: true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan("C:/warehouse/file.parquet", referencedFiles, index, cfg)
	require.NoError(t, err)
	assert.False(t, isOrphan)
}

func TestIsFileOrphanMatchesWindowsCaseInsensitivePaths(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{`C:\Warehouse\Data\file.parquet`: true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan(`c:\warehouse\data\FILE.PARQUET`, referencedFiles, index, cfg)
	require.NoError(t, err)
	assert.False(t, isOrphan)
}

func TestIsFileOrphanConservativelyMatchesUNCCaseOnNonWindows(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("covers the conservative non-Windows UNC behavior")
	}

	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{"//nas/share/Data/file.parquet": true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan("//nas/share/data/file.parquet", referencedFiles, index, cfg)
	require.NoError(t, err)
	assert.False(t, isOrphan, "ambiguous UNC casing must retain the candidate for deletion safety")
}

func TestIsFileOrphanConservativelyMatchesAmbiguousPOSIXDoubleSlash(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX double-slash paths are ambiguous only on non-Windows hosts")
	}

	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	tests := []struct {
		name       string
		referenced string
		listed     string
	}{
		{
			name:       "double_slash_reference",
			referenced: "//tmp/table/data.parquet",
			listed:     "/tmp/table/data.parquet",
		},
		{
			name:       "double_slash_listing",
			referenced: "/tmp/table/data.parquet",
			listed:     "//tmp/table/data.parquet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			referencedFiles := map[string]bool{tt.referenced: true}
			index := newReferencedFileIndex(referencedFiles, cfg)

			isOrphan, err := isFileOrphan(tt.listed, referencedFiles, index, cfg)
			require.NoError(t, err)
			assert.False(t, isOrphan, "either POSIX interpretation must retain the referenced file")
		})
	}
}

func TestNormalizedFilePathAliasesPreserveOriginalPOSIXDotSegments(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX double-slash paths are ambiguous only on non-Windows hosts")
	}

	aliases := normalizedFilePathAliases("//nas/share/../live.parquet", nil)
	assert.Contains(t, aliases, "//nas/share/live.parquet")
	assert.Contains(t, aliases, "/nas/live.parquet")
}

func TestNormalizedFilePathAliasesDoNotTreatBackslashUNCAsPOSIX(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX aliases are only generated on non-Windows hosts")
	}

	aliases := normalizedFilePathAliases(`\\server\share\Data.parquet`, nil)
	assert.Contains(t, aliases, "//server/share/Data.parquet")
	assert.NotContains(t, aliases, "/server/share/Data.parquet")
}

func TestIsFileOrphanMatchesOriginalPOSIXInterpretationOfUNCPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX double-slash paths are ambiguous only on non-Windows hosts")
	}

	const reference = "//nas/share/../live.parquet"
	referencedFiles := map[string]bool{reference: true}
	index := newReferencedFileIndex(referencedFiles, &orphanCleanupConfig{})

	isOrphan, err := isFileOrphan("/nas/live.parquet", referencedFiles, index, &orphanCleanupConfig{})
	require.NoError(t, err)
	assert.False(t, isOrphan)
}

func TestIsFileOrphanPreservesObjectStoreKeyCase(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{"s3://bucket/Data/file.parquet": true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan("s3://bucket/data/file.parquet", referencedFiles, index, cfg)
	require.NoError(t, err)
	assert.True(t, isOrphan, "object-store keys are case-sensitive")
}

func TestIsFileOrphanClampsDotSegmentsAtWindowsDriveRoot(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{`C:\..\file.parquet`: true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan("C:/file.parquet", referencedFiles, index, cfg)
	require.NoError(t, err)
	assert.False(t, isOrphan)
}

func TestIsFileOrphanClampsDotSegmentsAtUNCShareRoot(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{`\\server\share\..\file.parquet`: true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan("//server/share/file.parquet", referencedFiles, index, cfg)
	require.NoError(t, err)
	assert.False(t, isOrphan)
}

func TestVersionHintLocation(t *testing.T) {
	tests := []struct {
		name     string
		location string
		expected string
	}{
		{
			name:     "s3_uri",
			location: "s3://bucket/table",
			expected: "s3://bucket/table/metadata/version-hint.text",
		},
		{
			name:     "s3_literal_space",
			location: "s3://bucket/table space",
			expected: "s3://bucket/table space/metadata/version-hint.text",
		},
		{
			name:     "s3_literal_unicode",
			location: "s3://bucket/café",
			expected: "s3://bucket/café/metadata/version-hint.text",
		},
		{
			name:     "s3_duplicate_slashes_and_dot_segments",
			location: "s3://bucket/table//part/../current",
			expected: "s3://bucket/table//part/../current/metadata/version-hint.text",
		},
		{
			name:     "s3_raw_percent_escape",
			location: "s3://bucket/%zz",
			expected: "s3://bucket/%zz/metadata/version-hint.text",
		},
		{
			name:     "file_uri",
			location: "file:///tmp/table",
			expected: "file:///tmp/table/metadata/version-hint.text",
		},
		{
			name:     "file_uri_opaque",
			location: "file:/tmp/table",
			expected: "file:/tmp/table/metadata/version-hint.text",
		},
		{
			name:     "uppercase_file_uri",
			location: "FILE:///tmp/table",
			expected: "file:///tmp/table/metadata/version-hint.text",
		},
		{
			name:     "opaque_windows_file_uri",
			location: "file:C:/warehouse/table",
			expected: "file:C:/warehouse/table/metadata/version-hint.text",
		},
		{
			name:     "uppercase_opaque_windows_file_uri",
			location: "FILE:C:/warehouse/table",
			expected: "file:C:/warehouse/table/metadata/version-hint.text",
		},
		{
			name:     "local_path",
			location: filepath.Join("local", "table"),
			expected: filepath.Join("local", "table", "metadata", "version-hint.text"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := versionHintLocation(tt.location)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestVersionHintLocationRejectsInvalidPrefix(t *testing.T) {
	_, err := versionHintLocation("s3://[invalid/table")
	assert.Error(t, err)
}

func TestApplySchemeEquivalence(t *testing.T) {
	equalSchemes := map[string]string{
		"s3":  "s3",
		"s3a": "s3",
		"s3n": "s3",
		"gs":  "gs",
	}

	tests := []struct {
		name     string
		scheme   string
		expected string
	}{
		{
			name:     "s3_unchanged",
			scheme:   "s3",
			expected: "s3",
		},
		{
			name:     "s3a_to_s3",
			scheme:   "s3a",
			expected: "s3",
		},
		{
			name:     "s3n_to_s3",
			scheme:   "s3n",
			expected: "s3",
		},
		{
			name:     "gs_unchanged",
			scheme:   "gs",
			expected: "gs",
		},
		{
			name:     "unknown_scheme",
			scheme:   "unknown",
			expected: "unknown",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := applySchemeEquivalence(tt.scheme, equalSchemes)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestApplyAuthorityEquivalence(t *testing.T) {
	equalAuthorities := map[string]string{
		"host1":  "canonical",
		"host2":  "canonical",
		"single": "single",
	}

	tests := []struct {
		name      string
		authority string
		expected  string
	}{
		{
			name:      "host1_to_canonical",
			authority: "host1",
			expected:  "canonical",
		},
		{
			name:      "host2_to_canonical",
			authority: "host2",
			expected:  "canonical",
		},
		{
			name:      "single_unchanged",
			authority: "single",
			expected:  "single",
		},
		{
			name:      "unknown_authority",
			authority: "unknown",
			expected:  "unknown",
		},
		{
			name:      "ADLS container with equivalent host",
			authority: "container@host1",
			expected:  "container@canonical",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := applyAuthorityEquivalence(tt.authority, equalAuthorities)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestCheckPrefixMismatch(t *testing.T) {
	cfg := &orphanCleanupConfig{
		prefixMismatchMode: PrefixMismatchError,
		equalSchemes:       map[string]string{"s3": "s3", "s3a": "s3", "s3n": "s3"},
		equalAuthorities:   map[string]string{"host1": "canonical", "host2": "canonical"},
	}

	tests := []struct {
		name           string
		referencedPath string
		filesystemPath string
		mode           PrefixMismatchMode
		expectDecision prefixMismatchDecision
		expectError    bool
		errorContains  string
	}{
		{
			name:           "no_mismatch",
			referencedPath: "s3://bucket/path/file.txt",
			filesystemPath: "s3://bucket/path/file.txt",
			mode:           PrefixMismatchError,
			expectDecision: prefixMatch,
			expectError:    false,
		},
		{
			name:           "scheme_mismatch_error_mode",
			referencedPath: "s3://bucket/path/file.txt",
			filesystemPath: "gs://bucket/path/file.txt",
			mode:           PrefixMismatchError,
			expectError:    true,
			errorContains:  "prefix mismatch detected",
		},
		{
			name:           "scheme_mismatch_ignore_mode",
			referencedPath: "s3://bucket/path/file.txt",
			filesystemPath: "gs://bucket/path/file.txt",
			mode:           PrefixMismatchIgnore,
			expectDecision: prefixMismatchKeep,
			expectError:    false,
		},
		{
			name:           "scheme_mismatch_delete_mode",
			referencedPath: "s3://bucket/path/file.txt",
			filesystemPath: "gs://bucket/path/file.txt",
			mode:           PrefixMismatchDelete,
			expectDecision: prefixMismatchDeleteCandidate,
			expectError:    false,
		},
		{
			name:           "equivalent_schemes",
			referencedPath: "s3://bucket/path/file.txt",
			filesystemPath: "s3a://bucket/path/file.txt",
			mode:           PrefixMismatchError,
			expectDecision: prefixMatch,
			expectError:    false,
		},
		{
			name:           "equivalent_ADLS_hosts",
			referencedPath: "abfs://container@host1/path/file.txt",
			filesystemPath: "abfs://container@host2/path/file.txt",
			mode:           PrefixMismatchError,
			expectDecision: prefixMatch,
			expectError:    false,
		},
		{
			name:           "non_url_paths",
			referencedPath: "/local/path/file.txt",
			filesystemPath: "/local/path/file.txt",
			mode:           PrefixMismatchError,
			expectDecision: prefixMatch,
			expectError:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testCfg := *cfg
			testCfg.prefixMismatchMode = tt.mode

			decision, err := checkPrefixMismatch(tt.referencedPath, tt.filesystemPath, &testCfg)

			if tt.expectError {
				assert.Error(t, err)
				if tt.errorContains != "" {
					assert.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.expectDecision, decision)
			}
		})
	}
}

func TestCheckPrefixMismatchPreservesExactEquivalencePrecedence(t *testing.T) {
	cfg := newOrphanCleanupConfig(
		WithPrefixMismatchMode(PrefixMismatchDelete),
		WithEqualAuthorities(map[string]string{
			"host1":       "canonical",
			"host1,host2": "other",
			"host2":       "canonical",
		}),
	)

	decision, err := checkPrefixMismatch(
		"s3://host1/path/file.txt",
		"s3://host2/path/file.txt",
		cfg,
	)
	require.NoError(t, err)
	assert.Equal(t, prefixMatch, decision)
}

func TestCheckPrefixMismatchUsesCompleteAuthority(t *testing.T) {
	cfg := newOrphanCleanupConfig(
		WithEqualAuthorities(map[string]string{
			"container@account-a.dfs.core.windows.net,container@account-b.dfs.core.windows.net": "container@canonical.dfs.core.windows.net",
		}),
	)

	decision, err := checkPrefixMismatch(
		"abfs://container@account-a.dfs.core.windows.net/data/file.parquet",
		"abfs://container@account-b.dfs.core.windows.net/data/file.parquet",
		cfg,
	)
	require.NoError(t, err)
	assert.Equal(t, prefixMatch, decision)
}

func TestIsFileOrphan(t *testing.T) {
	// PrefixMismatchError ensures that metadata files (value=false) found via
	// normalized lookup don't accidentally fall through to the prefix-mismatch
	// error path. This would happen if isFileOrphan used a bare map-value check
	// instead of the existence check (_, ok).
	cfg := &orphanCleanupConfig{
		prefixMismatchMode: PrefixMismatchError,
		equalSchemes:       map[string]string{"s3": "s3", "s3a": "s3", "s3n": "s3"},
		equalAuthorities:   map[string]string{"host-a": "host-a", "host-b": "host-a"},
	}

	referencedFiles := map[string]bool{
		"s3://bucket/data/file1.parquet":        true,
		"s3://host-a/metadata/v1.metadata.json": false, // metadata → value=false
		"s3://host-a/data/file1.parquet":        true,
		"/local/path/file2.parquet":             true,
	}

	tests := []struct {
		name         string
		file         string
		expectOrphan bool
	}{
		{
			name:         "referenced_file_exact_match",
			file:         "s3://bucket/data/file1.parquet",
			expectOrphan: false,
		},
		{
			name:         "referenced_file_scheme_equivalence",
			file:         "s3a://bucket/data/file1.parquet",
			expectOrphan: false,
		},
		{
			name:         "orphan_file",
			file:         "s3://bucket/data/orphan.parquet",
			expectOrphan: true,
		},
		{
			name:         "local_referenced_file",
			file:         "/local/path/file2.parquet",
			expectOrphan: false,
		},
		{
			name:         "local_orphan_file",
			file:         "/local/path/orphan.parquet",
			expectOrphan: true,
		},
		{
			name:         "metadata_exact_host_match",
			file:         "s3://host-a/metadata/v1.metadata.json",
			expectOrphan: false,
		},
		{
			name:         "metadata_equivalent_host",
			file:         "s3://host-b/metadata/v1.metadata.json",
			expectOrphan: false,
		},
		{
			name:         "data_equivalent_host",
			file:         "s3://host-b/data/file1.parquet",
			expectOrphan: false,
		},
	}
	referencedIndex := newReferencedFileIndex(referencedFiles, cfg)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isOrphan, err := isFileOrphan(
				tt.file,
				referencedFiles,
				referencedIndex,
				cfg,
			)
			require.NoError(t, err)
			assert.Equal(t, tt.expectOrphan, isOrphan)
		})
	}
}

func TestNormalizeURLPath(t *testing.T) {
	cfg := &orphanCleanupConfig{
		equalSchemes:     map[string]string{"s3": "s3", "s3a": "s3", "s3n": "s3"},
		equalAuthorities: map[string]string{"host1": "canonical", "host2": "canonical"},
	}

	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "simple_s3_url",
			input:    "s3://bucket/path/file.txt",
			expected: "s3://bucket/path/file.txt",
		},
		{
			name:     "s3a_to_s3_conversion",
			input:    "s3a://bucket/path/file.txt",
			expected: "s3://bucket/path/file.txt",
		},
		{
			name:     "authority_equivalence",
			input:    "s3://host1/path/file.txt",
			expected: "s3://canonical/path/file.txt",
		},
		{
			name:     "ADLS_host_authority_equivalence",
			input:    "abfs://container@host1/path/file.txt",
			expected: "abfs://container@canonical/path/file.txt",
		},
		{
			name:     "complex_path_cleaning",
			input:    "s3://bucket/path/../other/./file.txt",
			expected: "s3://bucket/path/../other/./file.txt",
		},
		{
			name:     "slash_path_cleaning",
			input:    "s3://bucket/path/data/../file.txt",
			expected: "s3://bucket/path/data/../file.txt",
		},
		{
			name:     "escaped_separator_is_opaque",
			input:    "s3://bucket/path%2Ffile.txt",
			expected: "s3://bucket/path%2Ffile.txt",
		},
		{
			name:     "duplicate_slashes_are_opaque",
			input:    "s3://bucket/path//file.txt",
			expected: "s3://bucket/path//file.txt",
		},
		{
			name:     "literal_space_is_opaque",
			input:    "s3://bucket/a b",
			expected: "s3://bucket/a b",
		},
		{
			name:     "literal_unicode_is_opaque",
			input:    "s3://bucket/café",
			expected: "s3://bucket/café",
		},
		{
			name:     "empty_fragment_marker_is_opaque",
			input:    "s3://bucket/file#",
			expected: "s3://bucket/file#",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := normalizeURLPath(tt.input, cfg)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestNormalizeURLPathUsesCompleteAuthority(t *testing.T) {
	cfg := newOrphanCleanupConfig(
		WithEqualAuthorities(map[string]string{
			"container@account-a.dfs.core.windows.net,container@account-b.dfs.core.windows.net": "container@canonical.dfs.core.windows.net",
		}),
	)

	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "account_a",
			input:    "abfs://container@account-a.dfs.core.windows.net/data/../file.parquet",
			expected: "abfs://container@canonical.dfs.core.windows.net/data/../file.parquet",
		},
		{
			name:     "account_b",
			input:    "abfs://container@account-b.dfs.core.windows.net/data/file.parquet",
			expected: "abfs://container@canonical.dfs.core.windows.net/data/file.parquet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, normalizeURLPath(tt.input, cfg))
		})
	}
}

func TestNormalizeURLPath_InvalidURL(t *testing.T) {
	cfg := &orphanCleanupConfig{}

	result := normalizeURLPath("not-a-valid-url", cfg)
	expected := normalizeNonURLPath("not-a-valid-url")
	assert.Equal(t, expected, result)
}

func TestIsFileOrphanPreservesRemoteObjectKeySpelling(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	tests := []struct {
		name       string
		referenced string
		listed     string
	}{
		{
			name:       "escaped_separator",
			referenced: "s3://bucket/path%2Ffile.txt",
			listed:     "s3://bucket/path/file.txt",
		},
		{
			name:       "literal_space",
			referenced: "s3://bucket/a b",
			listed:     "s3://bucket/a%20b",
		},
		{
			name:       "literal_unicode",
			referenced: "s3://bucket/café",
			listed:     "s3://bucket/caf%C3%A9",
		},
		{
			name:       "empty_fragment_marker",
			referenced: "s3://bucket/file#",
			listed:     "s3://bucket/file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			referencedFiles := map[string]bool{tt.referenced: true}
			index := newReferencedFileIndex(referencedFiles, cfg)

			isOrphan, err := isFileOrphan(tt.listed, referencedFiles, index, cfg)
			require.NoError(t, err)
			assert.True(t, isOrphan)
		})
	}
}

func TestIsFileOrphanPreservesRemoteQueryAndFragment(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{"s3://bucket/path/file.txt?version=1#metadata": true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan(
		"s3://bucket/path/file.txt?version=2#data",
		referencedFiles,
		index,
		cfg,
	)
	require.NoError(t, err)
	assert.True(t, isOrphan, "query and fragment are part of the raw object key")
}

func TestIsFileOrphanAppliesPrefixMismatchPolicyToEncodedPaths(t *testing.T) {
	cfg := &orphanCleanupConfig{prefixMismatchMode: PrefixMismatchIgnore}
	referencedFiles := map[string]bool{"s3a://bucket/path%20to/file.parquet": true}
	index := newReferencedFileIndex(referencedFiles, cfg)

	isOrphan, err := isFileOrphan(
		"s3://bucket/path%20to/file.parquet",
		referencedFiles,
		index,
		cfg,
	)
	require.NoError(t, err)
	assert.False(t, isOrphan, "encoded paths must still honor prefix-mismatch safety policy")
}

func TestIsFileOrphanDoesNotApplyPrefixMismatchPolicyToDistinctOpaqueKeys(t *testing.T) {
	const (
		referencedPath = "s3a://bucket/path%2Ffile.parquet"
		listedPath     = "s3://bucket/path/file.parquet"
	)

	for _, mode := range []PrefixMismatchMode{
		PrefixMismatchError,
		PrefixMismatchIgnore,
		PrefixMismatchDelete,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			cfg := &orphanCleanupConfig{prefixMismatchMode: mode}
			referencedFiles := map[string]bool{referencedPath: true}
			index := newReferencedFileIndex(referencedFiles, cfg)

			isOrphan, err := isFileOrphan(listedPath, referencedFiles, index, cfg)
			require.NoError(t, err)
			assert.True(t, isOrphan, "distinct object keys must not invoke prefix-mismatch policy")
		})
	}
}

func TestIsFileOrphanAppliesPrefixMismatchPolicyToRawPercentKeys(t *testing.T) {
	const (
		referencedPath = "s3a://bucket/path%zz/file.parquet"
		listedPath     = "s3://bucket/path%zz/file.parquet"
	)

	for _, tt := range []struct {
		name         string
		mode         PrefixMismatchMode
		expectOrphan bool
		expectError  bool
	}{
		{name: "error", mode: PrefixMismatchError, expectError: true},
		{name: "ignore", mode: PrefixMismatchIgnore},
		{name: "delete", mode: PrefixMismatchDelete, expectOrphan: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &orphanCleanupConfig{prefixMismatchMode: tt.mode}
			referencedFiles := map[string]bool{referencedPath: true}
			index := newReferencedFileIndex(referencedFiles, cfg)

			isOrphan, err := isFileOrphan(listedPath, referencedFiles, index, cfg)
			if tt.expectError {
				require.ErrorContains(t, err, "prefix mismatch detected")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expectOrphan, isOrphan)
		})
	}
}

func TestOrphanCleanup_EdgeCases(t *testing.T) {
	t.Run("prefix_mismatch_unknown_mode", func(t *testing.T) {
		cfg := &orphanCleanupConfig{
			prefixMismatchMode: PrefixMismatchMode(999), // Invalid mode
		}

		_, err := checkPrefixMismatch("s3://bucket/file", "gs://bucket/file", cfg)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unknown prefix mismatch mode")
	})

	t.Run("empty_scheme_authority_maps", func(t *testing.T) {
		// Test with nil maps
		result := applySchemeEquivalence("s3", nil)
		assert.Equal(t, "s3", result)

		result = applyAuthorityEquivalence("host", nil)
		assert.Equal(t, "host", result)
	})
}

func TestGetReferencedFiles_IncludesStatisticsFiles(t *testing.T) {
	const metaJSON = `{
  "format-version": 2,
  "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
  "location": "s3://bucket/test/location",
  "last-sequence-number": 0,
  "last-updated-ms": 1602638573590,
  "last-column-id": 1,
  "current-schema-id": 0,
  "schemas": [
    {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}
  ],
  "default-spec-id": 0,
  "partition-specs": [{"spec-id": 0, "fields": []}],
  "last-partition-id": 0,
  "default-sort-order-id": 0,
  "sort-orders": [{"order-id": 0, "fields": []}],
  "metadata-log": [],
  "snapshot-log": [],
  "statistics": [
    {
      "snapshot-id": 1,
      "statistics-path": "s3://bucket/stats/table-stats.puffin",
      "file-size-in-bytes": 1024,
      "file-footer-size-in-bytes": 512,
      "blob-metadata": []
    },
    {
      "snapshot-id": 2,
      "statistics-path": "",
      "file-size-in-bytes": 0,
      "file-footer-size-in-bytes": 0,
      "blob-metadata": []
    }
  ],
  "partition-statistics": [
    {
      "snapshot-id": 1,
      "statistics-path": "s3://bucket/stats/part-stats.puffin",
      "file-size-in-bytes": 512
    }
  ]
}`

	meta, err := table.ParseMetadataString(metaJSON)
	require.NoError(t, err)

	tbl := table.New(
		table.Identifier{"db", "tbl"},
		meta,
		"s3://bucket/test/location/metadata/v1.metadata.json",
		nil,
		nil,
	)

	// No snapshots: FileIO is not used; statistics paths must still be referenced.
	refs, err := getReferencedFiles(context.Background(), tbl, nil, 1, true)
	require.NoError(t, err)

	assert.Contains(t, refs, normalizeFilePath("s3://bucket/stats/table-stats.puffin"))
	assert.Contains(t, refs, normalizeFilePath("s3://bucket/stats/part-stats.puffin"))
	assert.Contains(t, refs, normalizeFilePath(tbl.MetadataLocation()))
	assert.Contains(t, refs, normalizeFilePath("s3://bucket/test/location/metadata/version-hint.text"))
	assert.NotContains(t, refs, normalizeFilePath("s3:/bucket/test/location/metadata/version-hint.text"))
	assert.NotContains(t, refs, normalizeFilePath("s3://bucket/stats/not-referenced.puffin"))
	assert.NotContains(t, refs, "")
}

// mockBulkRemovableIO is a test double that implements BulkRemovableIO.
type mockBulkRemovableIO struct {
	bulkCalled bool
	bulkPaths  []string
}

func (m *mockBulkRemovableIO) Open(context.Context, string) (iceio.File, error) {
	return nil, errors.New("not implemented")
}

func (m *mockBulkRemovableIO) Remove(context.Context, string) error {
	return errors.New("Remove should not be called when BulkRemovableIO is available")
}

func (m *mockBulkRemovableIO) DeleteFiles(_ context.Context, paths []string) ([]string, error) {
	m.bulkCalled = true
	m.bulkPaths = paths

	return paths, nil
}

func TestDeleteFilesUsesBulkRemovableIO(t *testing.T) {
	mock := &mockBulkRemovableIO{}
	orphans := []string{"s3://bucket/data/orphan1.parquet", "s3://bucket/data/orphan2.parquet"}
	cfg := &orphanCleanupConfig{}

	deleted, err := deleteFiles(context.Background(), mock, orphans, cfg)
	require.NoError(t, err)
	assert.True(t, mock.bulkCalled)
	assert.Equal(t, orphans, mock.bulkPaths)
	assert.Equal(t, orphans, deleted)
}

func TestDeleteFilesWithCustomDeleteFunc(t *testing.T) {
	mock := &mockBulkRemovableIO{}

	var customDeleted []string
	cfg := &orphanCleanupConfig{
		deleteFunc: func(_ context.Context, path string) error {
			customDeleted = append(customDeleted, path)

			return nil
		},
		maxConcurrency: 1,
	}
	orphans := []string{"s3://bucket/data/orphan1.parquet"}

	deleted, err := deleteFiles(context.Background(), mock, orphans, cfg)
	require.NoError(t, err)
	assert.False(t, mock.bulkCalled, "BulkRemovableIO should not be used when deleteFunc is set")
	assert.Equal(t, orphans, customDeleted)
	assert.Equal(t, orphans, deleted)
}

func TestDeleteFilesEmpty(t *testing.T) {
	deleted, err := deleteFiles(context.Background(), nil, nil, &orphanCleanupConfig{})
	require.NoError(t, err)
	assert.Nil(t, deleted)
}

// mockPlainIO implements only IO, without optional delete or listing capabilities.
type mockPlainIO struct {
	mu      sync.Mutex
	removed []string
}

func (m *mockPlainIO) Open(context.Context, string) (iceio.File, error) {
	return nil, errors.New("not implemented")
}

func (m *mockPlainIO) Remove(_ context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.removed = append(m.removed, name)

	return nil
}

type mockListableIO struct {
	mockPlainIO
	root    string
	entries []mockWalkEntry
}

type mockWalkEntry struct {
	path string
	info mockFileInfo
}

func (m *mockListableIO) WalkDir(ctx context.Context, root string, fn stdfs.WalkDirFunc) error {
	m.root = root
	for _, entry := range m.entries {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := fn(entry.path, stdfs.FileInfoToDirEntry(entry.info), nil); err != nil {
			return err
		}
	}

	return nil
}

type mockFileInfo struct {
	name    string
	size    int64
	mode    stdfs.FileMode
	modTime time.Time
}

func (m mockFileInfo) Name() string         { return m.name }
func (m mockFileInfo) Size() int64          { return m.size }
func (m mockFileInfo) Mode() stdfs.FileMode { return m.mode }
func (m mockFileInfo) ModTime() time.Time   { return m.modTime }
func (m mockFileInfo) IsDir() bool          { return m.mode.IsDir() }
func (m mockFileInfo) Sys() any             { return nil }

type purgeDeleteTrackingIO struct {
	mockListableIO

	release chan struct{}

	mu        sync.Mutex
	active    int
	maxActive int
	removed   []string
}

func (m *purgeDeleteTrackingIO) Remove(_ context.Context, name string) error {
	m.mu.Lock()
	m.active++
	m.maxActive = max(m.maxActive, m.active)
	m.mu.Unlock()

	<-m.release

	m.mu.Lock()
	m.active--
	m.removed = append(m.removed, name)
	m.mu.Unlock()

	return nil
}

func (m *purgeDeleteTrackingIO) MaxActive() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.maxActive
}

func TestDeleteFilesParallelCollectsPurgeErrors(t *testing.T) {
	const (
		firstPath   = "s3://bucket/table/first.parquet"
		missingPath = "s3://bucket/table/missing.parquet"
		slowPath    = "s3://bucket/table/slow.parquet"
		fastPath    = "s3://bucket/table/fast.parquet"
	)

	slowErr := errors.New("slow removal failed")
	fastErr := errors.New("fast removal failed")
	files := []string{firstPath, missingPath, slowPath, fastPath}
	var mu sync.Mutex
	calls := make(map[string]int)

	deleted, err := deleteFilesParallel(
		context.Background(),
		files,
		4,
		func(_ context.Context, path string) error {
			mu.Lock()
			calls[path]++
			mu.Unlock()

			var err error
			switch path {
			case missingPath:
				err = stdfs.ErrNotExist
			case slowPath:
				time.Sleep(10 * time.Millisecond)

				err = slowErr
			case fastPath:
				err = fastErr
			}
			if os.IsNotExist(err) {
				return nil
			}

			return err
		},
		func(path string, err error) error {
			return fmt.Errorf("failed to remove %s: %w", path, err)
		},
	)

	assert.Equal(t, []string{firstPath, missingPath}, deleted)
	require.ErrorIs(t, err, slowErr)
	require.ErrorIs(t, err, fastErr)
	assert.NotContains(t, err.Error(), missingPath)
	assert.Less(t, strings.Index(err.Error(), slowPath), strings.Index(err.Error(), fastPath))

	mu.Lock()
	assert.Equal(t, map[string]int{
		firstPath:   1,
		missingPath: 1,
		slowPath:    1,
		fastPath:    1,
	}, calls)
	mu.Unlock()
}

func TestDeleteFilesParallelPreservesErrorWithNilWrapper(t *testing.T) {
	deleteErr := errors.New("delete failed")
	files := []string{
		"s3://bucket/table/ok.parquet",
		"s3://bucket/table/failed.parquet",
	}

	deleted, err := deleteFilesParallel(
		context.Background(),
		files,
		2,
		func(_ context.Context, path string) error {
			if path == files[1] {
				return deleteErr
			}

			return nil
		},
		func(string, error) error { return nil },
	)

	assert.Equal(t, []string{files[0]}, deleted)
	require.ErrorIs(t, err, deleteErr)
}

func TestDeleteFilesParallelStopsQueuedWorkOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	called := false
	_, err := deleteFilesParallel(
		ctx,
		[]string{"s3://bucket/table/file.parquet"},
		4,
		func(context.Context, string) error {
			called = true

			return nil
		},
		func(path string, err error) error {
			return fmt.Errorf("failed to remove %s: %w", path, err)
		},
	)

	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, called)
}

// gatedErrContext lets a test cancel after a job is received, before Err returns.
type gatedErrContext struct {
	context.Context
	checks   <-chan struct{}
	errCalls chan<- struct{}
}

func (c gatedErrContext) Err() error {
	c.errCalls <- struct{}{}
	<-c.checks

	return c.Context.Err()
}

func TestDeleteFilesParallelStopsQueuedWorkOnMidFlightCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			fileCount      = 50
			maxConcurrency = 4
		)

		files := make([]string, fileCount)
		for i := range files {
			files[i] = fmt.Sprintf("s3://bucket/table/file-%02d.parquet", i)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		checks := make(chan struct{}, maxConcurrency)
		for range maxConcurrency {
			checks <- struct{}{}
		}
		errCalls := make(chan struct{}, fileCount)
		extraCalls := make(chan struct{}, 1)
		var calls atomic.Int32
		release := make(chan struct{})
		var deleted []string
		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			deleted, err = deleteFilesParallel(
				gatedErrContext{Context: ctx, checks: checks, errCalls: errCalls},
				files,
				maxConcurrency,
				func(context.Context, string) error {
					if calls.Add(1) > maxConcurrency {
						extraCalls <- struct{}{}
					}
					<-release

					return nil
				},
				func(path string, err error) error {
					return fmt.Errorf("failed to remove %s: %w", path, err)
				},
			)
		}()

		synctest.Wait()
		assert.Equal(t, int32(maxConcurrency), calls.Load())
		for range maxConcurrency {
			<-errCalls
		}

		// Let one worker receive another job and wait until its Err check is paused.
		release <- struct{}{}
		synctest.Wait()

		cleanup := func() {
			cancel()
			close(checks)
			close(release)
			<-done
		}
		select {
		case <-errCalls:
		case <-extraCalls:
			cleanup()
			t.Fatal("worker started a deletion before checking cancellation")
		}
		cleanup()

		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, int32(maxConcurrency), calls.Load())
		assert.Equal(t, files[:maxConcurrency], deleted)
	})
}

func TestPurgeFilesDeletesNonBulkFilesConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const maxWorkers = defaultPurgeMaxConcurrency
		const fileCount = maxWorkers * 2
		entries := make([]mockWalkEntry, 0, fileCount)
		for i := range fileCount {
			entries = append(entries, mockWalkEntry{
				path: fmt.Sprintf("s3://bucket/table/data/file-%02d.parquet", i),
				info: mockFileInfo{name: fmt.Sprintf("file-%02d.parquet", i)},
			})
		}

		fsys := &purgeDeleteTrackingIO{
			mockListableIO: mockListableIO{entries: entries},
			release:        make(chan struct{}),
		}

		meta, err := table.NewMetadata(
			iceberg.NewSchema(0),
			iceberg.UnpartitionedSpec,
			table.UnsortedSortOrder,
			"s3://bucket/table",
			iceberg.Properties{},
		)
		require.NoError(t, err)
		tbl := table.New(
			table.Identifier{"db", "tbl"},
			meta,
			"s3://bucket/table/metadata/v1.metadata.json",
			testFSF(fsys),
			nil,
		)

		done := make(chan error, 1)
		go func() { done <- PurgeFiles(context.Background(), tbl) }()

		// Every worker remains blocked in Remove until the full pool is observable.
		synctest.Wait()
		assert.Greater(t, maxWorkers, 1)
		assert.Equal(t, maxWorkers, fsys.MaxActive())
		close(fsys.release)

		require.NoError(t, <-done)
		assert.Equal(t, maxWorkers, fsys.MaxActive())
		assert.Len(t, fsys.removed, fileCount+2) // Data files, metadata, and version hint.
	})
}

func TestPurgeFilesSkipsDataFilesForMalformedGCEnabled(t *testing.T) {
	const orphanDataPath = "s3://bucket/table/data/orphan.parquet"

	for _, gcValue := range []string{"1", "garbage", "false ", "true "} {
		t.Run(gcValue, func(t *testing.T) {
			meta, err := table.NewMetadata(
				iceberg.NewSchema(0),
				iceberg.UnpartitionedSpec,
				table.UnsortedSortOrder,
				"s3://bucket/table",
				iceberg.Properties{table.GCEnabledKey: gcValue},
			)
			require.NoError(t, err)

			fsys := &mockListableIO{entries: []mockWalkEntry{{
				path: orphanDataPath,
				info: mockFileInfo{name: "orphan.parquet"},
			}}}
			tbl := table.New(
				table.Identifier{"db", "tbl"},
				meta,
				"s3://bucket/table/metadata/v1.metadata.json",
				func(context.Context) (iceio.IO, error) { return fsys, nil },
				nil,
			)

			require.NoError(t, PurgeFiles(context.Background(), tbl))
			assert.NotContains(t, fsys.removed, orphanDataPath)
		})
	}
}

func TestDeleteOrphanFilesPrefixMismatchModes(t *testing.T) {
	tests := []struct {
		name           string
		referencedPath string
		listedPath     string
	}{
		{
			name:           "scheme mismatch",
			referencedPath: "s3://bucket/path/file.parquet",
			listedPath:     "s3a://bucket/path/file.parquet",
		},
		{
			name:           "authority mismatch",
			referencedPath: "s3://bucket-a/path/file.parquet",
			listedPath:     "s3://bucket-b/path/file.parquet",
		},
		{
			name:           "ADLS container mismatch",
			referencedPath: "abfs://container-a@acct.dfs.core.windows.net/path/file.parquet",
			listedPath:     "abfs://container-b@acct.dfs.core.windows.net/path/file.parquet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true,
			})
			meta, err := table.NewMetadata(
				schema,
				iceberg.UnpartitionedSpec,
				table.UnsortedSortOrder,
				"s3://bucket/table",
				iceberg.Properties{table.PropertyFormatVersion: "2"},
			)
			require.NoError(t, err)
			builder, err := table.MetadataBuilderFromBase(meta, "")
			require.NoError(t, err)
			require.NoError(t, builder.SetStatistics(table.StatisticsFile{
				SnapshotID:      1,
				StatisticsPath:  tt.referencedPath,
				BlobMetadata:    []table.BlobMetadata{},
				FileSizeInBytes: 4,
			}))
			meta, err = builder.Build()
			require.NoError(t, err)

			fsys := &mockListableIO{
				entries: []mockWalkEntry{{
					path: tt.listedPath,
					info: mockFileInfo{name: "file.parquet", size: 4},
				}},
			}
			tbl := table.New(
				table.Identifier{"db", "tbl"},
				meta,
				"s3://bucket/table/metadata/v1.metadata.json",
				func(context.Context) (iceio.IO, error) { return fsys, nil },
				&orphanCleanupTestCatalog{
					metadata: meta,
					location: "s3://bucket/table/metadata/v1.metadata.json",
					fsF:      func(context.Context) (iceio.IO, error) { return fsys, nil },
				},
			)

			for _, mode := range []PrefixMismatchMode{
				PrefixMismatchError,
				PrefixMismatchIgnore,
				PrefixMismatchDelete,
			} {
				t.Run(mode.String(), func(t *testing.T) {
					var deleted []string
					result, err := DeleteOrphanFiles(
						context.Background(),
						tbl,
						WithCleanupLocation("s3://bucket/path"),
						WithCleanupFilesOlderThan(0),
						WithPrefixMismatchMode(mode),
						WithCleanupDeleteFunc(func(_ context.Context, path string) error {
							deleted = append(deleted, path)

							return nil
						}),
					)

					switch mode {
					case PrefixMismatchError:
						require.ErrorContains(t, err, "prefix mismatch detected")
						assert.Empty(t, deleted)
					case PrefixMismatchIgnore:
						require.NoError(t, err)
						assert.Empty(t, result.OrphanFiles)
						assert.Empty(t, deleted)
					case PrefixMismatchDelete:
						require.NoError(t, err)
						require.Len(t, result.OrphanFiles, 1)
						assert.Equal(t, tt.listedPath, result.OrphanFiles[0].Path)
						assert.Equal(t, []string{tt.listedPath}, deleted)
					}
				})
			}
		})
	}
}

func newOrphanCleanupLocationTable(t *testing.T, location string, fsys iceio.WriteFileIO) (*table.Table, string) {
	t.Helper()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	metadataLocation := location + "/metadata/v1.metadata.json"
	fsF := testFSF(fsys)
	catalog := &orphanCleanupTestCatalog{metadata: meta, location: metadataLocation, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "tbl"}, meta, metadataLocation, fsF, catalog)

	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	rows, err := array.TableFromJSON(memory.DefaultAllocator, arrSchema, []string{`[{"id": 1}]`})
	require.NoError(t, err)
	defer rows.Release()
	tbl, err = tbl.AppendTable(t.Context(), rows, 1, nil)
	require.NoError(t, err)

	orphan := location + "/data/orphan.parquet"
	require.NoError(t, fsys.WriteFile(t.Context(), orphan, []byte("orphan")))

	return tbl, orphan
}

func TestDeleteOrphanFilesRejectsCleanupLocationInAnotherForm(t *testing.T) {
	const s3Table = "s3://warehouse/db/tbl"
	tests := []struct {
		name            string
		tableLocation   string
		cleanupLocation string
		wantRejected    bool
	}{
		{name: "s3 table rejects bare key", tableLocation: s3Table, cleanupLocation: "warehouse/db/tbl", wantRejected: true},
		{name: "s3 table rejects bare key without bucket", tableLocation: s3Table, cleanupLocation: "db/tbl", wantRejected: true},
		{name: "s3 table rejects absolute path", tableLocation: s3Table, cleanupLocation: "/warehouse/db/tbl", wantRejected: true},
		{name: "absolute local table rejects relative path", tableLocation: "{dir}/warehouse/db/tbl", cleanupLocation: "warehouse/db/tbl", wantRejected: true},
		{name: "relative local table rejects absolute path", tableLocation: "warehouse/db/tbl", cleanupLocation: "{dir}/warehouse/db/tbl", wantRejected: true},
		{name: "relative local table rejects malformed file URI", tableLocation: "warehouse/db/tbl", cleanupLocation: "file://{dir}/warehouse/db/%zz", wantRejected: true},
		{name: "s3 table accepts s3 URI", tableLocation: s3Table, cleanupLocation: s3Table},
		{name: "absolute local table accepts file URI", tableLocation: "{dir}/warehouse/db/tbl", cleanupLocation: "file://{dir}/warehouse/db/tbl"},
		{name: "file URI table accepts absolute path", tableLocation: "file://{dir}/warehouse/db/tbl", cleanupLocation: "{dir}/warehouse/db/tbl"},
		{name: "relative local table accepts relative path", tableLocation: "warehouse/db/tbl", cleanupLocation: "./warehouse/db/tbl"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := filepath.ToSlash(t.TempDir())
			t.Chdir(dir)
			tableLocation := strings.ReplaceAll(tt.tableLocation, "{dir}", dir)
			cleanupLocation := strings.ReplaceAll(tt.cleanupLocation, "{dir}", dir)

			var fsys iceio.WriteFileIO = iceio.LocalFS{}
			if tableLocation == s3Table {
				bucket := memblob.OpenBucket(nil)
				t.Cleanup(func() { require.NoError(t, bucket.Close()) })
				fsys = blobfs.New(t.Context(), bucket,
					blobfs.DefaultObjectLocationExtractor("warehouse", schemes.S3...))
			}
			tbl, orphan := newOrphanCleanupLocationTable(t, tableLocation, fsys)
			if tableLocation != s3Table {
				// LocalFS lists native paths, also under a file URI root.
				orphan = filepath.Clean(strings.TrimPrefix(orphan, "file://"))
			}
			listFiles := func() []string {
				var files []string
				require.NoError(t, walkDirectory(t.Context(), fsys, tableLocation, func(path string, _ stdfs.FileInfo) error {
					files = append(files, path)

					return nil
				}))

				return files
			}
			before := listFiles()
			require.Contains(t, before, orphan)
			require.Greater(t, len(before), 1, "the append must leave live files next to the orphan")

			result, err := DeleteOrphanFiles(t.Context(), tbl,
				WithCleanupLocation(cleanupLocation), WithCleanupFilesOlderThan(0))
			if !tt.wantRejected {
				require.NoError(t, err)
				assert.Equal(t, []string{orphan}, result.DeletedFiles)
				assert.ElementsMatch(t, before, append(listFiles(), orphan))

				return
			}

			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			assert.Empty(t, result.DeletedFiles)
			assert.ElementsMatch(t, before, listFiles())
			_, err = PlanOrphanFiles(t.Context(), tbl,
				WithCleanupLocation(cleanupLocation), WithCleanupFilesOlderThan(0))
			assert.ErrorIs(t, err, iceberg.ErrInvalidArgument)
		})
	}
}

func TestDeleteOrphanFilesDryRunKeepsMixedCaseWindowsReference(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true,
	})
	meta, err := table.NewMetadata(
		schema,
		iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder,
		`C:\Warehouse`,
		iceberg.Properties{table.PropertyFormatVersion: "2"},
	)
	require.NoError(t, err)
	builder, err := table.MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.NoError(t, builder.SetStatistics(table.StatisticsFile{
		SnapshotID:      1,
		StatisticsPath:  `C:\Warehouse\Data\File.parquet`,
		BlobMetadata:    []table.BlobMetadata{},
		FileSizeInBytes: 4,
	}))
	meta, err = builder.Build()
	require.NoError(t, err)

	const listedPath = `c:\warehouse\data\FILE.PARQUET`
	fsys := &mockListableIO{
		entries: []mockWalkEntry{{
			path: listedPath,
			info: mockFileInfo{name: "FILE.PARQUET", size: 4},
		}},
	}
	tbl := table.New(
		table.Identifier{"db", "tbl"},
		meta,
		`C:\Warehouse\metadata\v1.metadata.json`,
		func(context.Context) (iceio.IO, error) { return fsys, nil },
		nil,
	)

	result, err := DeleteOrphanFiles(
		context.Background(),
		tbl,
		WithCleanupFilesOlderThan(0),
		WithCleanupDryRun(true),
	)
	require.NoError(t, err)
	assert.Empty(t, result.OrphanFiles)
	assert.Empty(t, result.DeletedFiles)
}

func TestDeleteOrphanFilesDryRunKeepsPortableWindowsReferences(t *testing.T) {
	tests := []struct {
		name           string
		tableLocation  string
		referencedPath string
		listedPaths    []string
	}{
		{
			name:           "opaque file URI and version hint",
			tableLocation:  "file:C:/Warehouse/Table",
			referencedPath: "FILE:C:/Warehouse/Table/Data/../File.parquet",
			listedPaths: []string{
				`C:\Warehouse\Table\File.parquet`,
				`C:\Warehouse\Table\metadata\version-hint.text`,
			},
		},
		{
			name:           "redundant drive separators",
			tableLocation:  `C:\Warehouse\Table`,
			referencedPath: "C://Warehouse/Table/Data/File.parquet",
			listedPaths:    []string{`C:\Warehouse\Table\Data\File.parquet`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0, iceberg.NestedField{
				ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true,
			})
			meta, err := table.NewMetadata(
				schema,
				iceberg.UnpartitionedSpec,
				table.UnsortedSortOrder,
				tt.tableLocation,
				iceberg.Properties{table.PropertyFormatVersion: "2"},
			)
			require.NoError(t, err)
			builder, err := table.MetadataBuilderFromBase(meta, "")
			require.NoError(t, err)
			require.NoError(t, builder.SetStatistics(table.StatisticsFile{
				SnapshotID:      1,
				StatisticsPath:  tt.referencedPath,
				BlobMetadata:    []table.BlobMetadata{},
				FileSizeInBytes: 4,
			}))
			meta, err = builder.Build()
			require.NoError(t, err)

			entries := make([]mockWalkEntry, 0, len(tt.listedPaths))
			for _, path := range tt.listedPaths {
				entries = append(entries, mockWalkEntry{
					path: path,
					info: mockFileInfo{name: filepath.Base(path), size: 4},
				})
			}
			fsys := &mockListableIO{entries: entries}
			tbl := table.New(
				table.Identifier{"db", "tbl"},
				meta,
				tt.tableLocation+"/metadata/v1.metadata.json",
				func(context.Context) (iceio.IO, error) { return fsys, nil },
				nil,
			)

			result, err := DeleteOrphanFiles(
				context.Background(),
				tbl,
				WithCleanupFilesOlderThan(0),
				WithCleanupDryRun(true),
			)
			require.NoError(t, err)
			assert.Empty(t, result.OrphanFiles)
			assert.Empty(t, result.DeletedFiles)
		})
	}
}

func TestDeleteOrphanFilesDryRunKeepsOpaqueVersionHint(t *testing.T) {
	const tableLocation = "s3://bucket/table space"
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true,
	})
	meta, err := table.NewMetadata(
		schema,
		iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder,
		tableLocation,
		iceberg.Properties{table.PropertyFormatVersion: "2"},
	)
	require.NoError(t, err)

	const versionHintPath = tableLocation + "/metadata/version-hint.text"
	fsys := &mockListableIO{
		entries: []mockWalkEntry{{
			path: versionHintPath,
			info: mockFileInfo{name: "version-hint.text", size: 2},
		}},
	}
	tbl := table.New(
		table.Identifier{"db", "tbl"},
		meta,
		tableLocation+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return fsys, nil },
		nil,
	)

	result, err := DeleteOrphanFiles(
		context.Background(),
		tbl,
		WithCleanupFilesOlderThan(0),
		WithCleanupDryRun(true),
	)
	require.NoError(t, err)
	assert.Equal(t, tableLocation, fsys.root)
	assert.Empty(t, result.OrphanFiles)
	assert.Empty(t, result.DeletedFiles)
}

func TestDeleteFilesFallsBackToExistingBehavior(t *testing.T) {
	mock := &mockPlainIO{}
	orphans := []string{"s3://bucket/data/orphan1.parquet", "s3://bucket/data/orphan2.parquet"}
	cfg := &orphanCleanupConfig{maxConcurrency: 1}

	deleted, err := deleteFiles(context.Background(), mock, orphans, cfg)
	require.NoError(t, err)
	assert.ElementsMatch(t, orphans, mock.removed)
	assert.ElementsMatch(t, orphans, deleted)
}

func TestWalkDirectoryUsesListableIO(t *testing.T) {
	mock := &mockListableIO{
		entries: []mockWalkEntry{
			{path: "s3://bucket/data", info: mockFileInfo{name: "data", mode: stdfs.ModeDir}},
			{path: "s3://bucket/data/a.parquet", info: mockFileInfo{name: "a.parquet", size: 3}},
			{path: "s3://bucket/data/nested", info: mockFileInfo{name: "nested", mode: stdfs.ModeDir}},
			{path: "s3://bucket/data/nested/b.parquet", info: mockFileInfo{name: "b.parquet", size: 4}},
		},
	}
	var walked []string
	sizes := make(map[string]int64)

	err := walkDirectory(context.Background(), mock, "s3://bucket/data", func(path string, info stdfs.FileInfo) error {
		walked = append(walked, path)
		sizes[path] = info.Size()

		return nil
	})

	require.NoError(t, err)
	assert.Equal(t, "s3://bucket/data", mock.root)
	assert.Equal(t, []string{
		"s3://bucket/data/a.parquet",
		"s3://bucket/data/nested/b.parquet",
	}, walked)
	assert.Equal(t, map[string]int64{
		"s3://bucket/data/a.parquet":        3,
		"s3://bucket/data/nested/b.parquet": 4,
	}, sizes)
}

func TestDeleteOrphanFilesPopulatesOrphanFileSizes(t *testing.T) {
	const metaJSON = `{
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": "s3://bucket/table",
        "last-sequence-number": 0,
        "last-updated-ms": 1602638573590,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 0,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    }`

	meta, err := table.ParseMetadataString(metaJSON)
	require.NoError(t, err)

	mockFS := &mockListableIO{
		entries: []mockWalkEntry{
			{path: "s3://bucket/table", info: mockFileInfo{name: "table", mode: stdfs.ModeDir}},
			{path: "s3://bucket/table/a.parquet", info: mockFileInfo{name: "a.parquet", size: 1024}},
			{path: "s3://bucket/table/nested", info: mockFileInfo{name: "nested", mode: stdfs.ModeDir}},
			{path: "s3://bucket/table/nested/b.parquet", info: mockFileInfo{name: "b.parquet", size: 4096}},
		},
	}

	tbl := table.New(
		table.Identifier{"db", "tbl"},
		meta,
		"s3://bucket/table/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return mockFS, nil },
		nil,
	)

	result, err := DeleteOrphanFiles(context.Background(), tbl,
		WithCleanupDryRun(true),
		WithCleanupLocation("s3://bucket/table"),
		WithCleanupMaxConcurrency(1),
		WithCleanupFilesOlderThan(0), // Consider files created before the scan.
	)

	require.NoError(t, err)
	require.Len(t, result.OrphanFiles, 2)

	orphanSizes := make(map[string]int64, len(result.OrphanFiles))
	for _, f := range result.OrphanFiles {
		orphanSizes[f.Path] = f.SizeBytes
	}

	assert.Equal(t, int64(1024), orphanSizes["s3://bucket/table/a.parquet"])
	assert.Equal(t, int64(4096), orphanSizes["s3://bucket/table/nested/b.parquet"])
}

func TestWalkDirectoryRequiresListableIO(t *testing.T) {
	err := walkDirectory(context.Background(), &mockPlainIO{}, "s3://bucket/data", func(string, stdfs.FileInfo) error {
		require.Fail(t, "walk callback should not run for non-listable IO")

		return nil
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not implement io.ListableIO")
}

// testFSF wraps an IO object in a function that returns it.
// This is a local copy of the helper from table/updates_test.go
func testFSF(io iceio.IO) func(context.Context) (iceio.IO, error) {
	return func(context.Context) (iceio.IO, error) { return io, nil }
}

type inMemoryCatalog struct {
	metadata table.Metadata
}

func (c *inMemoryCatalog) CommitTable(
	ctx context.Context,
	ident table.Identifier,
	reqs []table.Requirement,
	updates []table.Update,
) (table.Metadata, string, error) {
	meta, err := table.UpdateTableMetadata(c.metadata, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.metadata = meta

	return meta, "", nil
}

func (c *inMemoryCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	return nil, nil
}

func newOverwriteHistoryTable(t *testing.T) (*table.Table, iceio.LocalFS, string, string, int64) {
	t.Helper()
	ctx := t.Context()
	tableLocation := t.TempDir()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	spec := *iceberg.UnpartitionedSpec

	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, tableLocation,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)

	fs := iceio.LocalFS{}
	tbl := table.New(
		table.Identifier{"db", "tbl"},
		meta,
		tableLocation+"/metadata/v0.metadata.json",
		func(context.Context) (iceio.IO, error) { return fs, nil },
		&inMemoryCatalog{meta},
	)

	// Step 1: append id=1. Produces snapshot 1 with one ADDED entry for fileA.
	arrA, err := array.TableFromJSON(memory.DefaultAllocator, arrSchema, []string{`[{"id": 1}]`})
	require.NoError(t, err)
	defer arrA.Release()
	tbl, err = tbl.AppendTable(ctx, arrA, 1, nil)
	require.NoError(t, err)

	snap1 := tbl.CurrentSnapshot()
	require.NotNil(t, snap1)
	pathA := dataFilePathsFromSnapshot(t, snap1, fs, iceberg.EntryStatusADDED)
	require.Len(t, pathA, 1, "expected one ADDED data file after append")
	fileA := pathA[0]
	snapshot1ID := snap1.SnapshotID

	// Step 2: overwrite with id=2. Produces snapshot 2 whose manifest list
	// contains [added-fileB-manifest, deleted-fileA-manifest]. fileA still
	// lives in snapshot 1's manifest as ADDED at this point.
	arrB, err := array.TableFromJSON(memory.DefaultAllocator, arrSchema, []string{`[{"id": 2}]`})
	require.NoError(t, err)
	defer arrB.Release()
	tbl, err = tbl.OverwriteTable(ctx, arrB, 1, nil)
	require.NoError(t, err)
	require.Len(t, tbl.Metadata().Snapshots(), 2, "expected two snapshots after overwrite")

	pathB := dataFilePathsFromSnapshot(t, tbl.CurrentSnapshot(), fs, iceberg.EntryStatusADDED)
	require.Len(t, pathB, 1, "expected one ADDED data file after overwrite")
	fileB := pathB[0]

	return tbl, fs, fileA, fileB, snapshot1ID
}

func TestPlanOrphanFilesRejectsRefsOnlyWithLiveHistoricalData(t *testing.T) {
	ctx := t.Context()
	tbl, fs, historicalFile, _, historicalSnapshotID := newOverwriteHistoryTable(t)
	historicalFile = filepath.Clean(historicalFile)
	location := tbl.Metadata().Location()
	cleanupLocation := location + "/data"

	// Both snapshots are valid in complete metadata, so the overwritten file
	// remains protected even though the current snapshot has a tombstone for it.
	fullPlan, err := PlanOrphanFiles(ctx, tbl,
		WithCleanupLocation(cleanupLocation), WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	assert.NotContains(t, fullPlan.Files(), historicalFile)

	// Model a REST snapshots=refs response: snapshot 1 is omitted while the
	// branch still points to snapshot 2. Without the loading-mode marker, the
	// cleanup planner would treat snapshot 1's data file as an orphan.
	partialBuilder, err := table.MetadataBuilderFromBase(tbl.Metadata(), "")
	require.NoError(t, err)
	require.NoError(t, partialBuilder.RemoveSnapshots([]int64{historicalSnapshotID}, false))
	partialMetadata, err := partialBuilder.Build()
	require.NoError(t, err)
	require.Len(t, partialMetadata.Snapshots(), 1)
	require.Nil(t, partialMetadata.SnapshotByID(historicalSnapshotID))

	metadataLocation := location + "/metadata/v0.metadata.json"
	unmarkedTable := table.New(
		table.Identifier{"db", "refs_only_history"}, partialMetadata,
		metadataLocation, testFSF(fs), nil,
	)
	unsafePlan, err := PlanOrphanFiles(ctx, unmarkedTable,
		WithCleanupLocation(cleanupLocation), WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	assert.Contains(t, unsafePlan.Files(), historicalFile,
		"partial metadata alone would classify the valid historical file as orphaned")

	refsOnlyTable := table.New(
		unmarkedTable.Identifier(), partialMetadata, metadataLocation, testFSF(fs), nil,
		table.WithSnapshotHistoryLimitedToRefs(true),
	)
	_, err = PlanOrphanFiles(ctx, refsOnlyTable,
		WithCleanupLocation(cleanupLocation), WithCleanupFilesOlderThan(0))
	require.ErrorIs(t, err, table.ErrInvalidOperation)

	// The same metadata may have been handed to a separate planner without the
	// loading-mode marker. Executing its non-empty plan must still fail closed.
	result, err := ExecuteOrphanCleanup(ctx, refsOnlyTable, unsafePlan)
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.Empty(t, result.DeletedFiles)

	file, err := fs.Open(ctx, historicalFile)
	require.NoError(t, err, "the historical data file must remain on disk")
	require.NoError(t, file.Close())
}

func TestGetReferencedFiles_OverwriteThenExpireExcludesTombstones(t *testing.T) {
	ctx := t.Context()
	tbl, fs, fileA, fileB, _ := newOverwriteHistoryTable(t)

	// Expire snapshot 1, keeping only the overwrite snapshot.
	// WithPostCommit(false) keeps fileA on disk so the test only exercises
	// metadata reachability, not the side-effect of file removal.
	tx := tbl.NewTransaction()
	require.NoError(t, tx.ExpireSnapshots(ctx,
		table.WithRetainLast(1),
		table.WithOlderThan(0),
		table.WithPostCommit(false),
	))
	tbl, err := tx.Commit(ctx)
	require.NoError(t, err)
	require.Len(t, tbl.Metadata().Snapshots(), 1,
		"only the overwrite snapshot should remain after expiration")

	// fileA is now referenced only via a DELETED entry in the surviving
	// snapshot's tombstone manifest. The fix must exclude it.
	refs, err := getReferencedFiles(ctx, tbl, fs, 1, true)
	require.NoError(t, err)

	assert.Contains(t, refs, normalizeFilePath(fileB),
		"new live file (ADDED in surviving snapshot) must be in reference set")
	assert.NotContains(t, refs, normalizeFilePath(fileA),
		"overwritten file (only present as DELETED tombstone) must NOT be in reference set")
}

// dataFilePathsFromSnapshot returns the data-file paths referenced by the
// given snapshot's manifests, filtered to entries matching wantStatus.
func dataFilePathsFromSnapshot(
	t *testing.T,
	snap *table.Snapshot,
	fs iceio.IO,
	wantStatus iceberg.ManifestEntryStatus,
) []string {
	t.Helper()
	manifests, err := snap.Manifests(t.Context(), fs)
	require.NoError(t, err)

	var paths []string
	for _, m := range manifests {
		for e, err := range m.Entries(t.Context(), fs, false) {
			require.NoError(t, err)
			if e.Status() == wantStatus {
				paths = append(paths, e.DataFile().FilePath())
			}
		}
	}

	return paths
}

func TestGetReferencedFiles_SharedManifestReadOnce(t *testing.T) {
	// A manifest shared by two snapshots must be opened exactly once.
	// A regression that drops the dedup would open it twice, turning
	// O(unique_manifests) into O(snapshots × manifests_per_snapshot).
	const (
		dataPath      = "s3://bucket/data/file-1.parquet"
		manifestPath  = "s3://bucket/meta/manifest-shared.avro"
		manifestList1 = "s3://bucket/meta/snap-1.avro"
		manifestList2 = "s3://bucket/meta/snap-2.avro"
	)

	tio := newTrackingCallsIO()
	mf := writeManifest(t, tio.trackingIO, 1, 1, manifestPath, dataPath)
	writeManifestList(t, tio.trackingIO, 1, manifestList1, []iceberg.ManifestFile{mf})
	writeManifestList(t, tio.trackingIO, 2, manifestList2, []iceberg.ManifestFile{mf})
	tio.files[dataPath] = []byte("data")

	meta, err := table.ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots: fmt.Sprintf(
			`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q},`+
				`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`,
			manifestList1, manifestList2),
	}))
	require.NoError(t, err)

	tbl := table.New(table.Identifier{"ns", "tbl"}, meta, "metadata.json", testFSF(tio), nil)
	refs, err := getReferencedFiles(context.Background(), tbl, tio, 1, true)
	require.NoError(t, err)

	assert.Contains(t, refs, dataPath)
	assert.Contains(t, refs, manifestPath)
	assert.Contains(t, refs, manifestList1)
	assert.Contains(t, refs, manifestList2)

	assert.Equal(t, 1, tio.openCount[manifestPath],
		"shared manifest must be opened exactly once across snapshots")
}

func TestGetReferencedFiles_DisjointManifestsAllRead(t *testing.T) {
	// Two snapshots with disjoint manifests: both must be read,
	// and each data file must appear in the referenced set.
	const (
		dataPath1     = "s3://bucket/data/file-1.parquet"
		dataPath2     = "s3://bucket/data/file-2.parquet"
		manifestPath1 = "s3://bucket/meta/manifest-1.avro"
		manifestPath2 = "s3://bucket/meta/manifest-2.avro"
		manifestList1 = "s3://bucket/meta/snap-1.avro"
		manifestList2 = "s3://bucket/meta/snap-2.avro"
	)

	tio := newTrackingCallsIO()
	mf1 := writeManifest(t, tio.trackingIO, 1, 1, manifestPath1, dataPath1)
	mf2 := writeManifest(t, tio.trackingIO, 2, 2, manifestPath2, dataPath2)
	writeManifestList(t, tio.trackingIO, 1, manifestList1, []iceberg.ManifestFile{mf1})
	writeManifestList(t, tio.trackingIO, 2, manifestList2, []iceberg.ManifestFile{mf2})

	meta, err := table.ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots: fmt.Sprintf(
			`{"snapshot-id":1,"timestamp-ms":1000,"manifest-list":%q},`+
				`{"snapshot-id":2,"timestamp-ms":2000,"manifest-list":%q}`,
			manifestList1, manifestList2),
	}))
	require.NoError(t, err)

	tbl := table.New(table.Identifier{"ns", "tbl"}, meta, "metadata.json", testFSF(tio), nil)
	refs, err := getReferencedFiles(context.Background(), tbl, tio, 1, true)
	require.NoError(t, err)

	assert.Contains(t, refs, dataPath1)
	assert.Contains(t, refs, dataPath2)
	assert.Equal(t, 1, tio.openCount[manifestPath1])
	assert.Equal(t, 1, tio.openCount[manifestPath2])
}

func TestGetReferencedFiles_ManySnapshotsShareManifest(t *testing.T) {
	// Stress the dedup: 10 snapshots all reference the same manifest.
	// The manifest must be opened exactly once.
	const (
		dataPath     = "s3://bucket/data/file-1.parquet"
		manifestPath = "s3://bucket/meta/manifest-shared.avro"
	)

	tio := newTrackingCallsIO()
	mf := writeManifest(t, tio.trackingIO, 1, 1, manifestPath, dataPath)

	numSnapshots := 10
	var snapJSON []string
	for i := 1; i <= numSnapshots; i++ {
		listPath := fmt.Sprintf("s3://bucket/meta/snap-%d.avro", i)
		writeManifestList(t, tio.trackingIO, int64(i), listPath, []iceberg.ManifestFile{mf})
		snapJSON = append(snapJSON,
			fmt.Sprintf(`{"snapshot-id":%d,"timestamp-ms":%d,"manifest-list":%q}`,
				i, i*1000, listPath))
	}

	meta, err := table.ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots: strings.Join(snapJSON, ","),
	}))
	require.NoError(t, err)

	tbl := table.New(table.Identifier{"ns", "tbl"}, meta, "metadata.json", testFSF(tio), nil)
	refs, err := getReferencedFiles(context.Background(), tbl, tio, 4, true)
	require.NoError(t, err)

	assert.Contains(t, refs, dataPath)
	assert.Contains(t, refs, manifestPath)
	assert.Equal(t, 1, tio.openCount[manifestPath],
		"shared manifest must be opened exactly once even with %d snapshots", numSnapshots)
}

func TestGetReferencedFilesFetchesManifestListsConcurrently(t *testing.T) {
	const (
		snapshotCount = 8
		maxWorkers    = 4
		dataPath      = "s3://bucket/data/file.parquet"
		manifestPath  = "s3://bucket/meta/manifest-shared.avro"
	)

	baseIO := newTrackingIO()
	mf := writeManifest(t, baseIO, 1, 1, manifestPath, dataPath)
	var snapshotJSON []string
	for i := 1; i <= snapshotCount; i++ {
		listPath := fmt.Sprintf("s3://bucket/meta/snap-%d.avro", i)
		writeManifestList(t, baseIO, int64(i), listPath, []iceberg.ManifestFile{mf})
		snapshotJSON = append(snapshotJSON,
			fmt.Sprintf(`{"snapshot-id":%d,"timestamp-ms":%d,"manifest-list":%q}`,
				i, i*1000, listPath))
	}

	meta, err := table.ParseMetadataString(buildMetaJSON(metaJSONOpts{
		snapshots: strings.Join(snapshotJSON, ","),
	}))
	require.NoError(t, err)

	trackingFS := &manifestTrackingIO{IO: baseIO, delay: 10 * time.Millisecond}
	tbl := table.New(table.Identifier{"ns", "tbl"}, meta, "metadata.json", testFSF(trackingFS), nil)
	refs, err := getReferencedFiles(context.Background(), tbl, trackingFS, maxWorkers, true)
	require.NoError(t, err)

	assert.Contains(t, refs, dataPath)
	assert.Contains(t, refs, manifestPath)

	trackingFS.mu.Lock()
	maxOpen := trackingFS.maxOpen
	trackingFS.mu.Unlock()
	assert.Greater(t, maxOpen, 1, "manifest lists should be fetched concurrently")
	assert.LessOrEqual(t, maxOpen, maxWorkers, "manifest-list reads must respect the configured limit")
}

func TestReferencePathBatch(t *testing.T) {
	for _, n := range []int{0, 1, 511, 512, 513, 1024, 1031} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			refs := map[string]bool{"existing": false}
			var mu sync.Mutex
			batch := referencePathBatch{referenced: refs, mu: &mu}
			for i := range n {
				batch.add(strconv.Itoa(i))
			}
			batch.flush()
			batch.flush()
			require.Len(t, refs, n+1)
			require.False(t, refs["existing"])
			for i := range n {
				require.True(t, refs[strconv.Itoa(i)])
			}
			require.Empty(t, batch.paths)
		})
	}
}

func TestReferencePathBatchConcurrent(t *testing.T) {
	const workers = 4
	const perWorker = referencePathBatchSize + 1
	refs := make(map[string]bool)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			batch := referencePathBatch{referenced: refs, mu: &mu}
			for i := range perWorker {
				batch.add(fmt.Sprintf("%d-%d", worker, i))
			}
			batch.flush()
		})
	}
	wg.Wait()
	require.Len(t, refs, workers*perWorker)
}

func TestGetReferencedFilesAcrossBatchBoundary(t *testing.T) {
	tbl, fs := referenceManifestFixture(t, 1025)
	refs, err := getReferencedFiles(context.Background(), tbl, fs, 2, true)
	require.NoError(t, err)
	for i := range 1025 {
		require.True(t, refs[fmt.Sprintf("s3://bucket/data/%d.parquet", i)])
	}
}

func TestIsHiddenPath(t *testing.T) {
	root := "s3://bucket/warehouse/db/tbl"
	partitions := map[string]struct{}{"_part": {}, ".x": {}, "region": {}}

	tests := []struct {
		name   string
		root   string
		path   string
		hidden bool
	}{
		{"data file", root, root + "/data/00000.parquet", false},
		{"metadata file", root, root + "/metadata/v1.metadata.json", false},
		{"delta log", root, root + "/_delta_log/00000.json", true},
		{"hoodie dir", root, root + "/.hoodie/hoodie.properties", true},
		{"hidden file", root, root + "/data/.hidden", true},
		{"underscore file", root, root + "/data/_SUCCESS", true},
		{"nested hidden dir", root, root + "/data/_tmp/part.parquet", true},
		{"partition dir with underscore", root, root + "/data/_part=1/00000.parquet", false},
		{"partition dir with dot", root, root + "/data/.x=1/00000.parquet", false},
		{"unknown underscore partition dir", root, root + "/data/_other=1/00000.parquet", true},
		{"unknown dot partition dir", root, root + "/data/.other=1/00000.parquet", true},
		{"regular partition dir", root, root + "/data/region=us/00000.parquet", false},
		{"root with trailing slash", root + "/", root + "/data/_SUCCESS", true},
		{"root with trailing slash and data file", root + "/", root + "/data/00000.parquet", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.hidden, isHiddenPath(tt.path, tt.root, partitions))
		})
	}

	// A hidden segment in the root itself must not hide every file.
	assert.False(t, isHiddenPath("s3://bucket/_wh/tbl/data/a.parquet", "s3://bucket/_wh/tbl/", nil))
	// A different scheme for the same location still resolves relative paths.
	assert.True(t, isHiddenPath("s3a://bucket/warehouse/db/tbl/_delta_log/0.json", root, nil))
	// Hadoop-style file:/ roots and repeated slashes match the bare paths
	// that LocalFS yields while walking.
	assert.False(t, isHiddenPath("/tmp/_wh/tbl/data/a.parquet", "file:/tmp/_wh/tbl", nil))
	assert.False(t, isHiddenPath("/tmp/_wh/tbl/data/a.parquet", "/tmp/_wh//tbl", nil))
	assert.True(t, isHiddenPath("/tmp/_wh/tbl/_delta_log/0.json", "file:/tmp/_wh/tbl", nil))
	// Escaped and relative roots are cleaned and unescaped like the walked
	// paths LocalFS yields, so the prefix check still matches.
	assert.False(t, isHiddenPath("/tmp/_wh/my tbl/data/a.parquet", "file:///tmp/_wh/my%20tbl", nil))
	assert.True(t, isHiddenPath("/tmp/_wh/my tbl/_delta_log/0.json", "file:///tmp/_wh/my%20tbl", nil))
	assert.False(t, isHiddenPath("./_wh/tbl/data/a.parquet", "./_wh/tbl", nil))
	assert.True(t, isHiddenPath("./_wh/tbl/_delta_log/0.json", "./_wh/tbl", nil))
	// Windows walks yield backslash separators; a root written with slashes
	// must still match them, or the hidden directory is one long segment.
	assert.True(t, isHiddenPath(`C:\wh\tbl\_delta_log\0.json`, "file:///C:/wh/tbl", nil))
	// Object keys are kept raw: a percent-encoded underscore is not a hidden
	// segment, so the file is still a cleanup candidate.
	assert.False(t, isHiddenPath("my-bucket/_wh/tbl/data/%5Fencoded.parquet", "my-bucket/_wh/tbl", nil))
}

func TestPlanOrphanFilesSkipsHiddenPathsOnBareKeyObjectStore(t *testing.T) {
	ctx := context.Background()
	bucket := memblob.OpenBucket(nil)
	t.Cleanup(func() { require.NoError(t, bucket.Close()) })

	// A bare-key location keeps the bucket in the table location, while the
	// object walker yields keys without it, so the prefix check has to drop
	// the bucket to see the files at all.
	const location = "my-bucket/_wh/tbl"
	for _, key := range []string{
		"_wh/tbl/metadata/v1.metadata.json",
		"_wh/tbl/data/orphan.parquet",
		"_wh/tbl/data/%5Fencoded.parquet",
		"_wh/tbl/_delta_log/00000.json",
	} {
		require.NoError(t, bucket.WriteAll(ctx, key, []byte("x"), nil))
	}

	meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	tbl := table.New(
		table.Identifier{"db", "tbl"},
		meta,
		location+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) {
			return blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor("my-bucket")), nil
		},
		nil,
	)

	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
	require.NoError(t, err)

	planned := append([]string{}, plan.Files()...)
	assert.Len(t, planned, 2, planned)
	assert.Contains(t, planned, "_wh/tbl/data/orphan.parquet")
	assert.Contains(t, planned, "_wh/tbl/data/%5Fencoded.parquet")
}

func TestPlanOrphanFilesSkipsHiddenPathsOnLocalFS(t *testing.T) {
	ctx := context.Background()
	base := filepath.Join(t.TempDir(), "_wh", "tbl")
	old := time.Now().Add(-48 * time.Hour)

	files := []string{
		"metadata/v1.metadata.json",
		"data/orphan.parquet",
		"_delta_log/00000.json",
		".hoodie/hoodie.properties",
	}
	for _, name := range files {
		full := filepath.Join(base, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte("x"), 0o644))
		require.NoError(t, os.Chtimes(full, old, old))
	}

	for _, location := range []string{
		"file:" + base,
		"file://" + base,
		base,
	} {
		t.Run(location, func(t *testing.T) {
			metadataLocation := location + "/metadata/v1.metadata.json"
			meta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, location, nil)
			require.NoError(t, err)
			tbl := table.New(
				table.Identifier{"db", "tbl"},
				meta,
				metadataLocation,
				func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
				nil,
			)

			plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(time.Hour))
			require.NoError(t, err)
			require.Len(t, plan.Files(), 1)
			assert.True(t, strings.HasSuffix(plan.Files()[0], "data/orphan.parquet"), plan.Files()[0])
		})
	}

	// A partitioned table: a directory named after a partition field, such as
	// "_part=1", is not hidden, so an orphan under it is planned. Hidden files
	// below it and unknown underscore directories are still skipped.
	partBase := filepath.Join(t.TempDir(), "_wh", "part_tbl")
	partFiles := []string{
		"metadata/v1.metadata.json",
		"_part=1/orphan.parquet",
		"_part=1/_delta_log/0.json",
		"_other=1/stray.parquet",
	}
	for _, name := range partFiles {
		full := filepath.Join(partBase, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte("x"), 0o644))
		require.NoError(t, os.Chtimes(full, old, old))
	}

	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "_part", Transform: iceberg.IdentityTransform{},
	})
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part_col", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	partMeta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, partBase, nil)
	require.NoError(t, err)
	partTbl := table.New(
		table.Identifier{"db", "part_tbl"},
		partMeta,
		partBase+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		nil,
	)

	partPlan, err := PlanOrphanFiles(ctx, partTbl, WithCleanupFilesOlderThan(time.Hour))
	require.NoError(t, err)
	require.Len(t, partPlan.Files(), 1)
	assert.True(t, strings.HasSuffix(partPlan.Files()[0], filepath.FromSlash("_part=1/orphan.parquet")), partPlan.Files()[0])

	// An escaped root: LocalFS walks the decoded path, so the prefix check
	// must unescape the root the same way or every file is treated as hidden
	// and nothing is planned.
	escBase := filepath.Join(t.TempDir(), "_wh", "my tbl")
	for _, name := range []string{"metadata/v1.metadata.json", "data/orphan.parquet"} {
		full := filepath.Join(escBase, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte("x"), 0o644))
		require.NoError(t, os.Chtimes(full, old, old))
	}

	escLocation := "file://" + strings.ReplaceAll(escBase, " ", "%20")
	escMeta, err := table.NewMetadata(iceberg.NewSchema(0), nil, table.UnsortedSortOrder, escLocation, nil)
	require.NoError(t, err)
	escTbl := table.New(
		table.Identifier{"db", "esc_tbl"},
		escMeta,
		escLocation+"/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		nil,
	)

	escPlan, err := PlanOrphanFiles(ctx, escTbl, WithCleanupFilesOlderThan(time.Hour))
	require.NoError(t, err)
	require.Len(t, escPlan.Files(), 1)
	assert.True(t, strings.HasSuffix(escPlan.Files()[0], "data/orphan.parquet"), escPlan.Files()[0])
}
