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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package maintenance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	stdfs "io/fs"
	"iter"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestExecuteOrphanCleanupRejectsStalePlanWhenFileBecomesLive(t *testing.T) {
	ctx := context.Background()
	fs := iceio.NewMemFS()
	location := "mem://stale-plan/table"
	metadataLocation := location + "/metadata/v1.metadata.json"
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	fsF := testFSF(fs)
	catalog := &orphanCleanupTestCatalog{metadata: meta, location: metadataLocation, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "stale_plan"}, meta, metadataLocation, fsF, catalog)

	dataPath := location + "/data/newly-live.parquet"
	require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))
	dataLocation := location + "/data"
	plan, err := PlanOrphanFiles(ctx, tbl,
		WithCleanupLocation(dataLocation),
		WithCleanupFilesOlderThan(0),
	)
	require.NoError(t, err)
	require.Equal(t, []string{dataPath}, plan.Files())

	loadErr := errors.New("catalog unavailable")
	catalog.beforeLoad = func() error { return loadErr }
	_, err = ExecuteOrphanCleanup(ctx, tbl, plan)
	require.ErrorIs(t, err, loadErr)
	file, err := fs.Open(ctx, dataPath)
	require.NoError(t, err, "failed refresh must leave the plan's files intact")
	require.NoError(t, file.Close())

	fileBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec,
		iceberg.EntryContentData,
		dataPath,
		iceberg.ParquetFile,
		nil,
		nil,
		nil,
		1,
		int64(len("data")),
	)
	require.NoError(t, err)
	peer := tbl.NewTransaction()
	require.NoError(t, peer.AddDataFiles(ctx, []iceberg.DataFile{fileBuilder.Build()}, nil))
	committed, err := peer.Commit(ctx)
	require.NoError(t, err)
	require.NotEqual(t, plan.metadataLocation, committed.MetadataLocation())

	_, err = ExecuteOrphanCleanup(ctx, tbl, plan)
	require.ErrorIs(t, err, ErrStaleOrphanCleanupPlan)

	file, err = fs.Open(ctx, dataPath)
	require.NoError(t, err, "a file committed after planning must not be deleted")
	require.NoError(t, file.Close())

	// Execution refreshes a copy, so planning again on tbl still sees the old
	// metadata and produces another stale plan.
	staleAgain, err := PlanOrphanFiles(ctx, tbl,
		WithCleanupLocation(dataLocation),
		WithCleanupFilesOlderThan(0),
	)
	require.NoError(t, err)
	require.Equal(t, []string{dataPath}, staleAgain.Files())
	_, err = ExecuteOrphanCleanup(ctx, tbl, staleAgain)
	require.ErrorIs(t, err, ErrStaleOrphanCleanupPlan)

	// Refresh the caller's table before planning again. The committed file is
	// now referenced, so the new plan is empty and execution is safe.
	require.NoError(t, tbl.Refresh(ctx))
	freshPlan, err := PlanOrphanFiles(ctx, tbl,
		WithCleanupLocation(dataLocation),
		WithCleanupFilesOlderThan(0),
	)
	require.NoError(t, err)
	require.Empty(t, freshPlan.Files())
	result, err := ExecuteOrphanCleanup(ctx, tbl, freshPlan)
	require.NoError(t, err)
	require.Empty(t, result.DeletedFiles)
}

func TestOrphanCleanupRejectsRefsOnlyHistoryAfterRefresh(t *testing.T) {
	ctx := t.Context()
	fs := iceio.NewMemFS()
	const location = "mem://stale-plan/refs-only"
	const metadataLocation = location + "/metadata/v1.metadata.json"
	const orphanPath = location + "/data/orphan.parquet"
	meta, err := table.NewMetadata(iceberg.NewSchema(0), iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	var fsCalls int
	fsF := func(context.Context) (iceio.IO, error) {
		fsCalls++

		return fs, nil
	}
	catalog := &orphanCleanupTestCatalog{metadata: meta, location: metadataLocation, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "refs_only_refresh"}, meta, metadataLocation, fsF, catalog)
	require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))
	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{orphanPath}, plan.Files())

	for _, tc := range []struct {
		name        string
		savedPlan   bool
		wantLoads   int
		wantFSCalls int
	}{
		{name: "saved plan", savedPlan: true, wantLoads: 1},
		{name: "before planning", wantLoads: 1},
		{name: "after planning", wantLoads: 2, wantFSCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog.refsOnly = false
			catalog.loadCalls = 0
			fsCalls = 0
			switchCatalogToRefs := func() error {
				// The metadata location stays the same when only the load mode changes.
				catalog.refsOnly = true

				return nil
			}
			catalog.beforeLoad = switchCatalogToRefs
			if tc.wantLoads == 2 {
				catalog.beforeLoad = func() error {
					catalog.beforeLoad = switchCatalogToRefs

					return nil
				}
			}

			var cleanupErr error
			if tc.savedPlan {
				_, cleanupErr = ExecuteOrphanCleanup(ctx, tbl, plan)
			} else {
				_, cleanupErr = DeleteOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
			}
			require.ErrorIs(t, cleanupErr, table.ErrInvalidOperation)
			require.ErrorContains(t, cleanupErr, "snapshot-loading-mode=refs")
			require.Equal(t, tc.wantLoads, catalog.loadCalls)
			require.Equal(t, tc.wantFSCalls, fsCalls, "only the after-planning refresh should follow filesystem access")
			file, err := fs.Open(ctx, orphanPath)
			require.NoError(t, err)
			require.NoError(t, file.Close())
			require.False(t, tbl.SnapshotHistoryLimitedToRefs())
		})
	}
}

func TestOrphanCleanupKeepsFullHistoryAcrossRefresh(t *testing.T) {
	ctx := t.Context()
	fs := iceio.NewMemFS()
	const location = "mem://stale-plan/full-history"
	const metadataLocation = location + "/metadata/v1.metadata.json"
	const orphanPath = location + "/data/orphan.parquet"
	meta, err := table.NewMetadata(iceberg.NewSchema(0), iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	fsF := func(context.Context) (iceio.IO, error) { return fs, nil }
	// Regular loads are refs-only, as with REST snapshot-loading-mode=refs.
	catalog := &fullHistoryOrphanCleanupCatalog{orphanCleanupTestCatalog: &orphanCleanupTestCatalog{
		metadata: meta, location: metadataLocation, fsF: fsF, refsOnly: true,
	}}
	tbl, err := catalog.LoadTableWithFullSnapshotHistory(ctx, table.Identifier{"db", "full_history"})
	require.NoError(t, err)
	require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

	result, err := DeleteOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{orphanPath}, result.DeletedFiles)
	require.Zero(t, catalog.loadCalls, "refresh must not fall back to a refs-only load")
	require.Equal(t, 3, catalog.fullLoads)
}

type fullHistoryOrphanCleanupCatalog struct {
	*orphanCleanupTestCatalog
	fullLoads int
}

func (c *fullHistoryOrphanCleanupCatalog) LoadTableWithFullSnapshotHistory(_ context.Context, ident table.Identifier) (*table.Table, error) {
	c.fullLoads++

	return table.New(ident, c.metadata, c.location, c.fsF, c, table.WithSnapshotHistoryLimitedToRefs(false)), nil
}

func TestDeleteOrphanFilesRefreshesAroundPlanning(t *testing.T) {
	for _, afterPlanning := range []bool{false, true} {
		name := "peer commits before cleanup"
		if afterPlanning {
			name = "peer commits after planning"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			fs := iceio.NewMemFS()
			const location = "mem://stale-plan/one-shot"
			const metadataLocation = location + "/metadata/v1.metadata.json"
			const dataPath = location + "/data/newly-live.parquet"
			const orphanPath = location + "/data/orphan.parquet"
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
			)
			meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
				iceberg.Properties{table.PropertyFormatVersion: "2"})
			require.NoError(t, err)
			fsF := testFSF(fs)
			catalog := &orphanCleanupTestCatalog{metadata: meta, location: metadataLocation, fsF: fsF}
			tbl := table.New(table.Identifier{"db", "one_shot_stale_plan"}, meta, metadataLocation, fsF, catalog)

			require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))
			require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))
			fileBuilder, err := iceberg.NewDataFileBuilder(
				*iceberg.UnpartitionedSpec, iceberg.EntryContentData, dataPath, iceberg.ParquetFile,
				nil, nil, nil, 1, int64(len("data")),
			)
			require.NoError(t, err)

			commitPeer := func() error {
				peer := tbl.NewTransaction()
				if err := peer.AddDataFiles(ctx, []iceberg.DataFile{fileBuilder.Build()}, nil); err != nil {
					return err
				}
				_, err := peer.Commit(ctx)

				return err
			}
			if afterPlanning {
				catalog.beforeLoad = func() error {
					catalog.beforeLoad = commitPeer

					return nil
				}
			} else {
				require.NoError(t, commitPeer())
			}

			result, err := DeleteOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0))
			if afterPlanning {
				require.ErrorIs(t, err, ErrStaleOrphanCleanupPlan)
				orphan, err := fs.Open(ctx, orphanPath)
				require.NoError(t, err, "a stale plan must leave all of its files intact")
				require.NoError(t, orphan.Close())
			} else {
				require.NoError(t, err)
				require.Equal(t, []string{orphanPath}, result.DeletedFiles)
				_, err := fs.Open(ctx, orphanPath)
				require.ErrorIs(t, err, stdfs.ErrNotExist)
			}

			file, err := fs.Open(ctx, dataPath)
			require.NoError(t, err, "cleanup must preserve the committed file")
			require.NoError(t, file.Close())
			require.Equal(t, metadataLocation, tbl.MetadataLocation(), "cleanup refreshes a copy")
		})
	}
}

func TestExecuteOrphanCleanupRejectsPlanForDifferentTable(t *testing.T) {
	ctx := context.Background()
	fs := iceio.NewMemFS()
	location := "mem://stale-plan/same-location"
	metadataLocation := location + "/metadata/v1.metadata.json"
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	firstMeta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	fsF := testFSF(fs)
	firstCatalog := &orphanCleanupTestCatalog{metadata: firstMeta, location: metadataLocation, fsF: fsF}
	firstTable := table.New(table.Identifier{"db", "first"}, firstMeta, metadataLocation, fsF, firstCatalog)

	dataPath := location + "/data/shared.parquet"
	require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))
	plan, err := PlanOrphanFiles(ctx, firstTable, WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{dataPath}, plan.Files())

	secondMeta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	require.NotEqual(t, firstMeta.TableUUID(), secondMeta.TableUUID())
	secondCatalog := &orphanCleanupTestCatalog{metadata: secondMeta, location: metadataLocation, fsF: fsF}
	secondTable := table.New(table.Identifier{"db", "second"}, secondMeta, metadataLocation, fsF, secondCatalog)

	_, err = ExecuteOrphanCleanup(ctx, secondTable, plan)
	require.ErrorIs(t, err, ErrStaleOrphanCleanupPlan)

	file, err := fs.Open(ctx, dataPath)
	require.NoError(t, err, "a plan from another table must not delete this file")
	require.NoError(t, file.Close())
}

func TestExecuteOrphanCleanupChecksMetadataWhenV1TableHasNoUUID(t *testing.T) {
	ctx := t.Context()
	fs := iceio.NewMemFS()
	const location = "mem://stale-plan/legacy-v1"
	const metadataLocation = location + "/metadata/v1.metadata.json"
	const dataPath = location + "/data/live.parquet"
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "1"})
	require.NoError(t, err)

	fsF := testFSF(fs)
	catalog := &orphanCleanupTestCatalog{metadata: stripTableUUID(t, meta), location: metadataLocation, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "legacy"}, catalog.metadata, metadataLocation, fsF, catalog)
	require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))
	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{dataPath}, plan.Files())

	// The catalog may parse a new metadata object on each load.
	catalog.metadata = stripTableUUID(t, meta)
	var deleted []string
	deleteFile := WithCleanupDeleteFunc(func(_ context.Context, path string) error {
		deleted = append(deleted, path)

		return nil
	})
	_, err = ExecuteOrphanCleanup(ctx, tbl, plan, deleteFile)
	require.NoError(t, err)
	require.Equal(t, []string{dataPath}, deleted)

	fileBuilder, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData, dataPath,
		iceberg.ParquetFile, nil, nil, nil, 1, int64(len("data")),
	)
	require.NoError(t, err)
	peer := tbl.NewTransaction()
	require.NoError(t, peer.AddDataFiles(ctx, []iceberg.DataFile{fileBuilder.Build()}, nil))
	committed, err := peer.Commit(ctx)
	require.NoError(t, err)

	// Simulate a legacy catalog reusing the metadata location.
	catalog.metadata = stripTableUUID(t, committed.Metadata())
	catalog.location = metadataLocation
	_, err = ExecuteOrphanCleanup(ctx, tbl, plan, deleteFile)
	require.ErrorIs(t, err, ErrStaleOrphanCleanupPlan)
	require.Equal(t, []string{dataPath}, deleted, "a stale plan must not invoke deletion")
}

func TestOrphanCleanupRequiresCatalogForDeletion(t *testing.T) {
	ctx := context.Background()
	fs := iceio.NewMemFS()
	location := "mem://stale-plan/offline/table"
	metadataLocation := location + "/metadata/v1.metadata.json"
	meta, err := table.NewMetadata(iceberg.NewSchema(0), iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	tbl := table.New(table.Identifier{"db", "offline"}, meta, metadataLocation, testFSF(fs), nil)

	dataPath := location + "/data/orphan.parquet"
	require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))
	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{dataPath}, plan.Files())

	_, err = ExecuteOrphanCleanup(ctx, tbl, plan)
	require.ErrorIs(t, err, table.ErrInvalidOperation)

	dryRun, err := DeleteOrphanFiles(ctx, tbl,
		WithCleanupFilesOlderThan(0), WithCleanupDryRun(true))
	require.NoError(t, err, "planning and dry-run remain available without a catalog")
	require.Len(t, dryRun.OrphanFiles, 1)
	require.Equal(t, dataPath, dryRun.OrphanFiles[0].Path)

	deleteCalls := 0
	_, err = DeleteOrphanFiles(ctx, tbl,
		WithCleanupFilesOlderThan(0),
		WithCleanupDeleteFunc(func(context.Context, string) error {
			deleteCalls++

			return nil
		}))
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	require.Zero(t, deleteCalls, "a custom delete function must not bypass metadata refresh")

	file, err := fs.Open(ctx, dataPath)
	require.NoError(t, err, "execution must fail before deleting files without a catalog")
	require.NoError(t, file.Close())
}

type orphanCleanupTestCatalog struct {
	metadata    table.Metadata
	location    string
	fsF         table.FSysF
	savedConfig iceberg.Properties
	nextFile    int
	loadCalls   int
	beforeLoad  func() error
	refsOnly    bool
}

func (c *orphanCleanupTestCatalog) LoadTable(_ context.Context, ident table.Identifier) (*table.Table, error) {
	c.loadCalls++
	if c.beforeLoad != nil {
		beforeLoad := c.beforeLoad
		c.beforeLoad = nil
		if err := beforeLoad(); err != nil {
			return nil, err
		}
	}

	return table.New(
		ident, c.metadata, c.location, c.fsF, c,
		table.WithSnapshotHistoryLimitedToRefs(c.refsOnly),
		table.WithSavedConfig(c.savedConfig),
	), nil
}

func (c *orphanCleanupTestCatalog) CommitTable(
	_ context.Context,
	_ table.Identifier,
	reqs []table.Requirement,
	updates []table.Update,
) (table.Metadata, string, error) {
	for _, req := range reqs {
		if err := req.Validate(c.metadata); err != nil {
			return nil, "", fmt.Errorf("%w: %w", table.ErrCommitFailed, err)
		}
	}

	meta, err := table.UpdateTableMetadata(c.metadata, updates, c.location)
	if err != nil {
		return nil, "", err
	}
	c.metadata = meta
	c.nextFile++
	c.location = fmt.Sprintf("%s/metadata/v%d.metadata.json", meta.Location(), c.nextFile+1)

	return meta, c.location, nil
}

func stripTableUUID(t *testing.T, meta table.Metadata) table.Metadata {
	t.Helper()
	data, err := json.Marshal(meta)
	require.NoError(t, err)
	var object map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &object))
	delete(object, "table-uuid")
	data, err = json.Marshal(object)
	require.NoError(t, err)
	parsed, err := table.ParseMetadataBytes(data)
	require.NoError(t, err)
	require.Equal(t, uuid.UUID{}, parsed.TableUUID())

	return parsed
}

func newOrphanCleanupTestTable(t *testing.T, fs iceio.IO, name, location string) (*table.Table, *orphanCleanupTestCatalog) {
	t.Helper()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	fsF := testFSF(fs)
	metaLoc := location + "/metadata/v1.metadata.json"
	cat := &orphanCleanupTestCatalog{metadata: meta, location: metaLoc, fsF: fsF}
	tbl := table.New(table.Identifier{"db", name}, meta, metaLoc, fsF, cat)

	return tbl, cat
}

func commitTestDataFile(t *testing.T, ctx context.Context, tbl *table.Table, path string, size int64) *table.Table {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(
		*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path, iceberg.ParquetFile,
		nil, nil, nil, 1, size,
	)
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFiles(ctx, []iceberg.DataFile{b.Build()}, nil))
	committed, err := tx.Commit(ctx)
	require.NoError(t, err)

	return committed
}

func requireFilesExist(t *testing.T, ctx context.Context, fs iceio.IO, paths ...string) {
	t.Helper()
	for _, p := range paths {
		f, err := fs.Open(ctx, p)
		require.NoError(t, err, "expected file %s to exist", p)
		require.NoError(t, f.Close())
	}
}

type openTrackingFS struct {
	*iceio.MemFS
	mu     sync.Mutex
	opened map[string]int
	onOpen func(name string)
}

func newOpenTrackingFS(fs *iceio.MemFS) *openTrackingFS {
	return &openTrackingFS{MemFS: fs, opened: make(map[string]int)}
}

func (f *openTrackingFS) Open(ctx context.Context, name string) (iceio.File, error) {
	f.mu.Lock()
	f.opened[name]++
	onOpen := f.onOpen
	f.mu.Unlock()
	if onOpen != nil {
		onOpen(name)
	}

	return f.MemFS.Open(ctx, name)
}

func (f *openTrackingFS) resetOpens() {
	f.mu.Lock()
	clear(f.opened)
	f.mu.Unlock()
}

func (f *openTrackingFS) openCount(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.opened[name]
}

func TestDeleteOrphanFilesReconcilesConcurrentCommit(t *testing.T) {
	ctx := t.Context()
	fs := iceio.NewMemFS()
	const location = "mem://reconcile/one-shot"
	const nextMetaLoc = location + "/metadata/v2.metadata.json"
	const dataPath = location + "/data/newly-live.parquet"
	const orphanPath = location + "/data/orphan.parquet"

	tbl, catalog := newOrphanCleanupTestTable(t, fs, "reconcile_one_shot", location)
	require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))
	require.NoError(t, fs.WriteFile(ctx, nextMetaLoc, []byte("{}")))
	require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

	catalog.beforeLoad = func() error {
		catalog.beforeLoad = func() error {
			commitTestDataFile(t, ctx, tbl, dataPath, int64(len("data")))

			return nil
		}

		return nil
	}

	result, err := DeleteOrphanFiles(ctx, tbl,
		WithCleanupFilesOlderThan(0),
		WithReconcileConcurrentCommits(),
	)
	require.NoError(t, err)
	require.Equal(t, []string{orphanPath}, result.DeletedFiles)
	require.Equal(t, []OrphanFile{{Path: orphanPath, SizeBytes: int64(len("orphan"))}}, result.OrphanFiles)
	require.Equal(t, int64(len("orphan")), result.TotalSizeBytes)

	_, err = fs.Open(ctx, orphanPath)
	require.ErrorIs(t, err, stdfs.ErrNotExist)
	requireFilesExist(t, ctx, fs, dataPath, nextMetaLoc)
}

func TestExecuteOrphanCleanupReconcilesMultipleConcurrentCommits(t *testing.T) {
	ctx := t.Context()
	rawFS := iceio.NewMemFS()
	trackingFS := newOpenTrackingFS(rawFS)
	const location = "mem://reconcile/multi-commit"
	const existingDataPath = location + "/data/existing.parquet"
	const newlyLiveDataPath = location + "/data/newly-live.parquet"
	const statsPath = location + "/metadata/stats.puffin"
	const partStatsPath = location + "/metadata/part-stats.parquet"
	const orphanPath = location + "/data/orphan.parquet"

	tbl, catalog := newOrphanCleanupTestTable(t, trackingFS, "reconcile_multi", location)
	require.NoError(t, rawFS.WriteFile(ctx, existingDataPath, []byte("existing")))
	tbl = commitTestDataFile(t, ctx, tbl, existingDataPath, int64(len("existing")))
	existingSnap := tbl.CurrentSnapshot()
	require.NotNil(t, existingSnap)
	existingManifests, err := existingSnap.Manifests(ctx, rawFS)
	require.NoError(t, err)
	require.Len(t, existingManifests, 1)

	v3MetaLoc := fmt.Sprintf("%s/metadata/v%d.metadata.json", location, catalog.nextFile+2)
	v4MetaLoc := fmt.Sprintf("%s/metadata/v%d.metadata.json", location, catalog.nextFile+3)
	require.NoError(t, rawFS.WriteFile(ctx, newlyLiveDataPath, []byte("new-data")))
	require.NoError(t, rawFS.WriteFile(ctx, statsPath, []byte("puffin")))
	require.NoError(t, rawFS.WriteFile(ctx, partStatsPath, []byte("part-stats")))
	require.NoError(t, rawFS.WriteFile(ctx, v3MetaLoc, []byte("{}")))
	require.NoError(t, rawFS.WriteFile(ctx, v4MetaLoc, []byte("{}")))
	require.NoError(t, rawFS.WriteFile(ctx, orphanPath, []byte("orphan")))

	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	origPlanFiles := plan.Files()
	require.ElementsMatch(t, []string{newlyLiveDataPath, statsPath, partStatsPath, v3MetaLoc, v4MetaLoc, orphanPath}, origPlanFiles)

	// Commit 1 (v3): concurrent append inheriting existing manifest + adding new manifest.
	afterDataCommit := commitTestDataFile(t, ctx, tbl, newlyLiveDataPath, int64(len("new-data")))
	newSnap := afterDataCommit.CurrentSnapshot()
	require.NotNil(t, newSnap)
	newManifests, err := newSnap.Manifests(ctx, rawFS)
	require.NoError(t, err)
	var addedManifestPath string
	for _, m := range newManifests {
		if m.FilePath() != existingManifests[0].FilePath() {
			addedManifestPath = m.FilePath()
		}
	}
	require.NotEmpty(t, addedManifestPath)

	// Commit 2 (v4): statistics + partition statistics (v3 moves into PreviousFiles).
	_, committedMetaLoc, err := catalog.CommitTable(ctx, table.Identifier{"db", "reconcile_multi"}, nil, []table.Update{
		table.NewSetStatisticsUpdate(table.StatisticsFile{
			SnapshotID:            newSnap.SnapshotID,
			StatisticsPath:        statsPath,
			FileSizeInBytes:       int64(len("puffin")),
			FileFooterSizeInBytes: 1,
		}),
		table.NewSetPartitionStatisticsUpdate(table.PartitionStatisticsFile{
			SnapshotID:      newSnap.SnapshotID,
			StatisticsPath:  partStatsPath,
			FileSizeInBytes: int64(len("part-stats")),
		}),
	})
	require.NoError(t, err)
	require.Equal(t, v4MetaLoc, committedMetaLoc)

	trackingFS.resetOpens()

	result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
	require.NoError(t, err)
	require.Equal(t, []string{orphanPath}, result.DeletedFiles)
	require.Equal(t, []OrphanFile{{Path: orphanPath, SizeBytes: int64(len("orphan"))}}, result.OrphanFiles)
	require.Equal(t, int64(len("orphan")), result.TotalSizeBytes)
	require.Equal(t, origPlanFiles, plan.Files(), "caller plan must remain unmutated")

	require.Zero(t, trackingFS.openCount(existingSnap.ManifestList),
		"must not re-read manifest list of known snapshot")
	require.Zero(t, trackingFS.openCount(existingManifests[0].FilePath()),
		"must not re-read inherited manifest already scanned at plan time")
	require.Positive(t, trackingFS.openCount(newSnap.ManifestList))
	require.Equal(t, 1, trackingFS.openCount(addedManifestPath))

	_, err = rawFS.Open(ctx, orphanPath)
	require.ErrorIs(t, err, stdfs.ErrNotExist)
	requireFilesExist(t, ctx, rawFS, existingDataPath, newlyLiveDataPath, statsPath, partStatsPath, v3MetaLoc, v4MetaLoc)
}

func TestExecuteOrphanCleanupReconcileEdgeCases(t *testing.T) {
	ctx := t.Context()

	t.Run("all candidates become live returns empty result", func(t *testing.T) {
		fs := iceio.NewMemFS()
		const location = "mem://reconcile/all-live"
		const dataPath = location + "/data/live.parquet"
		tbl, _ := newOrphanCleanupTestTable(t, fs, "all_live", location)
		require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))

		plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0))
		require.NoError(t, err)
		require.Equal(t, []string{dataPath}, plan.Files())

		commitTestDataFile(t, ctx, tbl, dataPath, int64(len("data")))
		result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Empty(t, result.DeletedFiles)
		require.Empty(t, result.OrphanFiles)
		require.Zero(t, result.TotalSizeBytes)
		requireFilesExist(t, ctx, fs, dataPath)
	})

	t.Run("reused snapshot ID with changed manifest list is rescanned", func(t *testing.T) {
		rawFS := iceio.NewMemFS()
		trackingFS := newOpenTrackingFS(rawFS)
		const location = "mem://reconcile/reused-snap-id"
		const data1 = location + "/data/d1.parquet"
		const data2 = location + "/data/d2.parquet"

		tbl, catalog := newOrphanCleanupTestTable(t, trackingFS, "reused_snap", location)
		require.NoError(t, rawFS.WriteFile(ctx, data1, []byte("d1")))
		require.NoError(t, rawFS.WriteFile(ctx, data2, []byte("d2")))
		tbl = commitTestDataFile(t, ctx, tbl, data1, int64(len("d1")))
		snap1 := tbl.CurrentSnapshot()
		require.NotNil(t, snap1)

		plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0))
		require.NoError(t, err)
		require.Equal(t, []string{data2}, plan.Files())

		// Commit data2 to produce a second manifest list, then point snap1's ID at it.
		committed := commitTestDataFile(t, ctx, tbl, data2, int64(len("d2")))
		snap2 := committed.CurrentSnapshot()
		require.NotNil(t, snap2)
		rewritten := *snap2
		rewritten.SnapshotID = snap1.SnapshotID
		catalog.metadata = snapshotOverrideMetadata{
			Metadata: committed.Metadata(),
			snaps:    []table.Snapshot{rewritten},
		}

		trackingFS.resetOpens()
		result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Empty(t, result.DeletedFiles)
		require.Positive(t, trackingFS.openCount(snap2.ManifestList))
		requireFilesExist(t, ctx, rawFS, data1, data2)
	})

	t.Run("equal schemes preserved during reconciliation", func(t *testing.T) {
		fs := iceio.NewMemFS()
		const location = "mem://reconcile/equal-schemes"
		const dataPath = location + "/data/live.parquet"
		const altSchemePath = "mema://reconcile/equal-schemes/data/live.parquet"

		tbl, _ := newOrphanCleanupTestTable(t, fs, "equal_schemes", location)
		require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))

		plan, err := PlanOrphanFiles(ctx, tbl,
			WithCleanupLocation(location+"/data"),
			WithCleanupFilesOlderThan(0),
			WithEqualSchemes(map[string]string{"mem,mema": "mem"}),
		)
		require.NoError(t, err)
		require.Equal(t, []string{dataPath}, plan.Files())

		commitTestDataFile(t, ctx, tbl, altSchemePath, int64(len("data")))
		result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Empty(t, result.DeletedFiles)
		requireFilesExist(t, ctx, fs, dataPath)
	})

	t.Run("concurrent delete file preserved during reconciliation", func(t *testing.T) {
		fs := iceio.NewMemFS()
		const location = "mem://reconcile/concurrent-delete-file"
		const deletePath = location + "/data/pos-delete.parquet"
		const orphanPath = location + "/data/orphan.parquet"

		tbl, _ := newOrphanCleanupTestTable(t, fs, "concurrent_delete", location)
		require.NoError(t, fs.WriteFile(ctx, deletePath, []byte("delete")))
		require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

		plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0))
		require.NoError(t, err)
		require.ElementsMatch(t, []string{deletePath, orphanPath}, plan.Files())

		delBuilder, err := iceberg.NewDataFileBuilder(
			*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, deletePath, iceberg.ParquetFile,
			nil, nil, nil, 1, int64(len("delete")),
		)
		require.NoError(t, err)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).AddDeletes(delBuilder.Build()).Commit(ctx))
		_, err = tx.Commit(ctx)
		require.NoError(t, err)

		result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Equal(t, []string{orphanPath}, result.DeletedFiles)
		requireFilesExist(t, ctx, fs, deletePath)
		_, err = fs.Open(ctx, orphanPath)
		require.ErrorIs(t, err, stdfs.ErrNotExist)
	})

	t.Run("dry run ignores WithReconcileConcurrentCommits and skips refresh", func(t *testing.T) {
		fs := iceio.NewMemFS()
		const location = "mem://reconcile/dry-run"
		const orphanPath = location + "/data/orphan.parquet"

		tbl, catalog := newOrphanCleanupTestTable(t, fs, "dry_run", location)
		require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

		plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0))
		require.NoError(t, err)
		commitTestDataFile(t, ctx, tbl, location+"/data/other.parquet", 4)
		catalog.loadCalls = 0

		res, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithCleanupDryRun(true), WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Empty(t, res.DeletedFiles)
		require.Equal(t, []OrphanFile{{Path: orphanPath, SizeBytes: int64(len("orphan"))}}, res.OrphanFiles)
		require.Zero(t, catalog.loadCalls)

		res, err = DeleteOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0), WithCleanupDryRun(true), WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Empty(t, res.DeletedFiles)
		require.Equal(t, []OrphanFile{{Path: orphanPath, SizeBytes: int64(len("orphan"))}}, res.OrphanFiles)
		require.Zero(t, catalog.loadCalls)
		requireFilesExist(t, ctx, fs, orphanPath)
	})

	t.Run("local file://// POSIX alias preserved during reconciliation", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("POSIX double-slash file URI aliases apply only on non-Windows hosts")
		}
		dir := t.TempDir()
		dataDir := filepath.Join(dir, "data")
		require.NoError(t, os.MkdirAll(dataDir, 0o755))
		livePath := filepath.Join(dataDir, "live.parquet")
		orphanPath := filepath.Join(dataDir, "orphan.parquet")
		require.NoError(t, os.WriteFile(livePath, []byte("live"), 0o600))
		require.NoError(t, os.WriteFile(orphanPath, []byte("orphan"), 0o600))

		tbl, _ := newOrphanCleanupTestTable(t, iceio.LocalFS{}, "local_posix_alias", dir)
		plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(dataDir), WithCleanupFilesOlderThan(0))
		require.NoError(t, err)
		require.ElementsMatch(t, []string{livePath, orphanPath}, plan.Files())

		commitTestDataFile(t, ctx, tbl, "file:///"+livePath, int64(len("live")))
		result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Equal(t, []string{orphanPath}, result.DeletedFiles)
		require.FileExists(t, livePath)
		require.NoFileExists(t, orphanPath)
	})

	t.Run("rotated vended credentials in SavedConfig still reconcile", func(t *testing.T) {
		fs := iceio.NewMemFS()
		const location = "mem://reconcile/vended-creds"
		const dataPath = location + "/data/live.parquet"
		const orphanPath = location + "/data/orphan.parquet"

		baseTbl, catalog := newOrphanCleanupTestTable(t, fs, "vended_creds", location)
		catalog.savedConfig = iceberg.Properties{
			iceio.S3EndpointURL:              "https://storage.example",
			iceio.S3AccessKeyID:              "key-1",
			iceio.S3SecretAccessKey:          "secret-1",
			iceio.S3SessionToken:             "session-1",
			"s3.session-token-expires-at-ms": "1000",
			"expiration-time":                "1000",
			"adls.sas-token-expires-at-ms.acct.dfs.core.windows.net": "1000",
		}
		tbl := table.New(baseTbl.Identifier(), baseTbl.Metadata(), baseTbl.MetadataLocation(), catalog.fsF, catalog,
			table.WithSavedConfig(catalog.savedConfig))
		require.NoError(t, fs.WriteFile(ctx, dataPath, []byte("data")))
		require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

		plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0))
		require.NoError(t, err)
		require.ElementsMatch(t, []string{dataPath, orphanPath}, plan.Files())

		commitTestDataFile(t, ctx, tbl, dataPath, int64(len("data")))
		catalog.savedConfig = iceberg.Properties{
			iceio.S3EndpointURL:              "https://storage.example",
			iceio.S3AccessKeyID:              "key-2",
			iceio.S3SecretAccessKey:          "secret-2",
			iceio.S3SessionToken:             "session-2",
			"s3.session-token-expires-at-ms": "2000",
			"expiration-time":                "2000",
			"adls.sas-token-expires-at-ms.acct.dfs.core.windows.net": "2000",
		}

		result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Equal(t, []string{orphanPath}, result.DeletedFiles)
		requireFilesExist(t, ctx, fs, dataPath)
		_, err = fs.Open(ctx, orphanPath)
		require.ErrorIs(t, err, stdfs.ErrNotExist)
	})

	t.Run("isReconcilablePath and platform-aware absolute path checks", func(t *testing.T) {
		require.True(t, tableRequiresURLRef("s3://bucket/warehouse/table"))
		require.False(t, tableRequiresURLRef("file:///C:/Warehouse/Table"))
		require.False(t, tableRequiresURLRef("file:/warehouse/table"))
		require.False(t, tableRequiresURLRef("/warehouse/table"))
		require.False(t, tableRequiresURLRef("C://warehouse/table"))
		require.False(t, tableRequiresURLRef(`C:\warehouse\table`))

		require.False(t, isReconcilablePath(true, "/data/orphan.parquet"))
		require.False(t, isReconcilablePath(true, "data/orphan.parquet"))
		require.False(t, isReconcilablePath(true, "C://warehouse/table/data/orphan.parquet"))
		require.False(t, isReconcilablePath(true, "file:/data/live.parquet"))
		require.False(t, isReconcilablePath(true, "file:data://host/live.parquet"))
		require.False(t, isReconcilablePath(true, "s3:rel://bucket/live.parquet"))
		require.False(t, isReconcilablePath(true, "file://server/"))
		require.False(t, isReconcilablePath(true, "file://./C:/warehouse/data/live.parquet"))
		require.True(t, isReconcilablePath(true, "s3://bucket/warehouse/table/data/orphan.parquet"))
		require.False(t, isReconcilablePath(false, "data/orphan.parquet"))
		require.False(t, isReconcilablePath(false, "file:data/live.parquet"))
		require.False(t, isReconcilablePath(false, "file:"))

		for _, tc := range []struct {
			path        string
			wantUnix    bool
			wantWindows bool
		}{
			{path: `\warehouse\table\data\live.parquet`, wantUnix: false, wantWindows: false},
			{path: "/warehouse/table/data/live.parquet", wantUnix: true, wantWindows: false},
			{path: `/warehouse/table/foo\bar/../data/live.parquet`, wantUnix: false, wantWindows: false},
			{path: "file:///warehouse/table/foo%5Cbar/../data/live.parquet", wantUnix: false, wantWindows: false},
			{path: "file:///warehouse/table/data/live.parquet", wantUnix: true, wantWindows: false},
			{path: "file:////tmp/table/data/live.parquet", wantUnix: true, wantWindows: true},
			{path: `C:\warehouse\table\data\live.parquet`, wantUnix: false, wantWindows: true},
			{path: "C://warehouse/table/data/live.parquet", wantUnix: false, wantWindows: true},
			{path: `\\server\share\data\live.parquet`, wantUnix: false, wantWindows: true},
			{path: `\\server\`, wantUnix: false, wantWindows: false},
			{path: `\\?\C:\warehouse\table\data\live.parquet`, wantUnix: false, wantWindows: false},
			{path: `\\.\C:\warehouse\table\data\live.parquet`, wantUnix: false, wantWindows: false},
			{path: `\\?\UNC\server\share\data\live.parquet`, wantUnix: false, wantWindows: false},
			{path: "//?/C:/warehouse/table/data/live.parquet", wantUnix: true, wantWindows: false},
			{path: "//./C:/warehouse/table/data/live.parquet", wantUnix: true, wantWindows: false},
			{path: "file://./C:/warehouse/data/live.parquet", wantUnix: false, wantWindows: false},
			{path: "file:////./C:/warehouse/data/live.parquet", wantUnix: true, wantWindows: false},
			{path: "file:////%3F/C:/warehouse/data/live.parquet", wantUnix: true, wantWindows: false},
			{path: "C:relative.parquet", wantUnix: false, wantWindows: false},
			{path: "file:///C:/warehouse/data/live.parquet", wantUnix: true, wantWindows: true},
			{path: "file://C:/warehouse/data/live.parquet", wantUnix: true, wantWindows: true},
			{path: "file://server/share/data/live.parquet", wantUnix: true, wantWindows: true},
			{path: "file://server/", wantUnix: false, wantWindows: false},
			{path: "file:data/live.parquet", wantUnix: false, wantWindows: false},
			{path: "file:", wantUnix: false, wantWindows: false},
			{path: "data/orphan.parquet", wantUnix: false, wantWindows: false},
			{path: "s3://bucket/warehouse/table/data/orphan.parquet", wantUnix: true, wantWindows: true},
		} {
			require.Equal(t, tc.wantUnix, isAbsoluteOrphanPathForOS(tc.path, false), "unix: %s", tc.path)
			require.Equal(t, tc.wantWindows, isAbsoluteOrphanPathForOS(tc.path, true), "windows: %s", tc.path)
		}

		// Ordinary non-reconciling matching retains case-insensitive normalization for device paths.
		refs := map[string]bool{`\\?\C:\Table\Data\File.parquet`: true}
		cfg := &orphanCleanupConfig{}
		isOrphan, err := isFileOrphan(`\\?\C:\Table\Data\file.parquet`, refs, newReferencedFileIndex(refs, cfg), cfg)
		require.NoError(t, err)
		require.False(t, isOrphan)
	})

	t.Run("concurrent snapshot expiration fails reconciliation", func(t *testing.T) {
		for _, withNewSnapshot := range []bool{false, true} {
			name := "without new snapshot"
			if withNewSnapshot {
				name = "with new snapshot"
			}
			t.Run(name, func(t *testing.T) {
				fs := iceio.NewMemFS()
				const location = "mem://reconcile/expire-snap"
				const data0 = location + "/data/d0.parquet"
				const data1 = location + "/data/d1.parquet"
				const data2 = location + "/data/d2.parquet"
				const orphanPath = location + "/data/orphan.parquet"

				tbl, catalog := newOrphanCleanupTestTable(t, fs, "expire_snap", location)
				require.NoError(t, fs.WriteFile(ctx, data0, []byte("d0")))
				require.NoError(t, fs.WriteFile(ctx, data1, []byte("d1")))
				require.NoError(t, fs.WriteFile(ctx, data2, []byte("d2")))
				require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

				tbl = commitTestDataFile(t, ctx, tbl, data0, int64(len("d0")))
				expiredSnap := tbl.CurrentSnapshot()
				require.NotNil(t, expiredSnap)
				tbl = commitTestDataFile(t, ctx, tbl, data1, int64(len("d1")))

				plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0))
				require.NoError(t, err)
				require.ElementsMatch(t, []string{data2, orphanPath}, plan.Files())

				if withNewSnapshot {
					commitTestDataFile(t, ctx, tbl, data2, int64(len("d2")))
				}

				_, _, err = catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewRemoveSnapshotsUpdate([]int64{expiredSnap.SnapshotID}, false),
				})
				require.NoError(t, err)

				_, err = ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
				require.ErrorIs(t, err, ErrStaleOrphanCleanupPlan)
				require.ErrorContains(t, err, fmt.Sprintf("snapshot %d was removed after planning", expiredSnap.SnapshotID))
				requireFilesExist(t, ctx, fs, data0, data1, data2, orphanPath)
			})
		}
	})

	t.Run("reconciliation read failures and cancellation", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			setupFault  func(t *testing.T, rawFS *iceio.MemFS, trackingFS *openTrackingFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, cancel context.CancelFunc)
			wantErrs    []error
			wantNotErrs []error
		}{
			{
				name: "missing manifest list wraps ErrStaleOrphanCleanupPlan",
				setupFault: func(t *testing.T, rawFS *iceio.MemFS, _ *openTrackingFS, tbl *table.Table, _ *orphanCleanupTestCatalog, _ context.CancelFunc) {
					committed := commitTestDataFile(t, ctx, tbl, tbl.Metadata().Location()+"/data/live.parquet", 4)
					require.NoError(t, rawFS.Remove(ctx, committed.CurrentSnapshot().ManifestList))
				},
				wantErrs: []error{ErrStaleOrphanCleanupPlan, stdfs.ErrNotExist},
			},
			{
				name: "missing manifest wraps ErrStaleOrphanCleanupPlan",
				setupFault: func(t *testing.T, rawFS *iceio.MemFS, _ *openTrackingFS, tbl *table.Table, _ *orphanCleanupTestCatalog, _ context.CancelFunc) {
					committed := commitTestDataFile(t, ctx, tbl, tbl.Metadata().Location()+"/data/live.parquet", 4)
					manifests, err := committed.CurrentSnapshot().Manifests(ctx, rawFS)
					require.NoError(t, err)
					require.Len(t, manifests, 1)
					require.NoError(t, rawFS.Remove(ctx, manifests[0].FilePath()))
				},
				wantErrs: []error{ErrStaleOrphanCleanupPlan, stdfs.ErrNotExist},
			},
			{
				name: "canceled context is not wrapped in ErrStaleOrphanCleanupPlan",
				setupFault: func(t *testing.T, _ *iceio.MemFS, trackingFS *openTrackingFS, tbl *table.Table, _ *orphanCleanupTestCatalog, cancel context.CancelFunc) {
					committed := commitTestDataFile(t, ctx, tbl, tbl.Metadata().Location()+"/data/live.parquet", 4)
					listPath := committed.CurrentSnapshot().ManifestList
					trackingFS.onOpen = func(name string) {
						if name == listPath {
							cancel()
						}
					}
				},
				wantErrs:    []error{context.Canceled},
				wantNotErrs: []error{ErrStaleOrphanCleanupPlan},
			},
			{
				name: "missing manifest while context cancels still wraps ErrStaleOrphanCleanupPlan",
				setupFault: func(t *testing.T, rawFS *iceio.MemFS, trackingFS *openTrackingFS, tbl *table.Table, _ *orphanCleanupTestCatalog, cancel context.CancelFunc) {
					committed := commitTestDataFile(t, ctx, tbl, tbl.Metadata().Location()+"/data/live.parquet", 4)
					listPath := committed.CurrentSnapshot().ManifestList
					require.NoError(t, rawFS.Remove(ctx, listPath))
					trackingFS.onOpen = func(name string) {
						if name == listPath {
							cancel()
						}
					}
				},
				wantErrs: []error{ErrStaleOrphanCleanupPlan, stdfs.ErrNotExist},
			},
			{
				name: "canceled context on empty manifest in pass 2",
				setupFault: func(t *testing.T, rawFS *iceio.MemFS, trackingFS *openTrackingFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, cancel context.CancelFunc) {
					snapID := int64(77)
					seqNum := int64(1)
					loc := tbl.Metadata().Location()
					emptyManifestPath := loc + "/metadata/deleted-only-manifest.avro"
					listPath := loc + "/metadata/snap-77.avro"

					df, err := iceberg.NewDataFileBuilder(
						*iceberg.UnpartitionedSpec, iceberg.EntryContentData, loc+"/data/deleted.parquet",
						iceberg.ParquetFile, nil, nil, nil, 1, 4,
					)
					require.NoError(t, err)
					deletedEntry := iceberg.NewManifestEntryBuilder(iceberg.EntryStatusDELETED, &snapID, df.Build()).
						DataSequenceNumber(seqNum).Build()

					var mBuf bytes.Buffer
					_, err = iceberg.WriteManifest(emptyManifestPath, &mBuf, 2, *iceberg.UnpartitionedSpec, tbl.Schema(), snapID, []iceberg.ManifestEntry{deletedEntry})
					require.NoError(t, err)
					require.NoError(t, rawFS.WriteFile(ctx, emptyManifestPath, mBuf.Bytes()))

					mf := iceberg.NewManifestBuilder(2, emptyManifestPath, int64(mBuf.Len()), 0, snapID).
						SequenceNumber(seqNum, seqNum).DeletedFiles(1).DeletedRows(1).Build()
					var lBuf bytes.Buffer
					require.NoError(t, iceberg.WriteManifestList(2, &lBuf, snapID, nil, &seqNum, 0, []iceberg.ManifestFile{mf}))
					require.NoError(t, rawFS.WriteFile(ctx, listPath, lBuf.Bytes()))

					catalog.metadata = snapshotOverrideMetadata{
						Metadata: tbl.Metadata(),
						snaps:    []table.Snapshot{{SnapshotID: snapID, TimestampMs: 1, ManifestList: listPath}},
					}
					catalog.location = loc + "/metadata/v2.metadata.json"
					trackingFS.onOpen = func(name string) {
						if name == emptyManifestPath {
							cancel()
						}
					}
				},
				wantErrs:    []error{context.Canceled},
				wantNotErrs: []error{ErrStaleOrphanCleanupPlan},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rawFS := iceio.NewMemFS()
				trackingFS := newOpenTrackingFS(rawFS)
				const location = "mem://reconcile/read-fault"
				const dataPath = location + "/data/live.parquet"
				const orphanPath = location + "/data/orphan.parquet"

				tbl, catalog := newOrphanCleanupTestTable(t, trackingFS, "read_fault", location)
				require.NoError(t, rawFS.WriteFile(ctx, dataPath, []byte("data")))
				require.NoError(t, rawFS.WriteFile(ctx, orphanPath, []byte("orphan")))

				plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupLocation(location+"/data"), WithCleanupFilesOlderThan(0))
				require.NoError(t, err)
				require.ElementsMatch(t, []string{dataPath, orphanPath}, plan.Files())

				execCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				tc.setupFault(t, rawFS, trackingFS, tbl, catalog, cancel)

				_, err = ExecuteOrphanCleanup(execCtx, tbl, plan, WithReconcileConcurrentCommits())
				for _, want := range tc.wantErrs {
					require.ErrorIs(t, err, want)
				}
				for _, unwanted := range tc.wantNotErrs {
					require.NotErrorIs(t, err, unwanted)
				}
				requireFilesExist(t, ctx, rawFS, dataPath, orphanPath)
			})
		}
	})

	t.Run("snapshot without manifest list or manifests rejected in planning and reconciliation", func(t *testing.T) {
		fs := iceio.NewMemFS()
		const location = "mem://reconcile/missing-manifest-src"
		const orphanPath = location + "/data/orphan.parquet"
		tbl, catalog := newOrphanCleanupTestTable(t, fs, "missing_manifest_src", location)
		require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

		plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
		require.NoError(t, err)

		badMeta := snapshotOverrideMetadata{
			Metadata: tbl.Metadata(),
			snaps:    []table.Snapshot{{SnapshotID: 42, TimestampMs: 1}},
		}

		// Rejected in planning.
		badTbl := table.New(tbl.Identifier(), badMeta, catalog.location, catalog.fsF, catalog)
		_, err = PlanOrphanFiles(ctx, badTbl, WithCleanupFilesOlderThan(0))
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		require.ErrorContains(t, err, "neither manifest list nor manifests")

		// Rejected in reconciliation even if snapshot ID was in knownSnapshots.
		plan.knownSnapshots = map[int64]knownSnapshotSource{42: {}}
		catalog.metadata = badMeta
		catalog.location = location + "/metadata/v2.metadata.json"
		_, err = ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
		require.ErrorIs(t, err, table.ErrInvalidOperation)
		require.NotErrorIs(t, err, ErrStaleOrphanCleanupPlan)
		require.ErrorContains(t, err, "neither manifest list nor manifests")
		requireFilesExist(t, ctx, fs, orphanPath)
	})
}

type snapshotOverrideMetadata struct {
	table.Metadata
	snaps []table.Snapshot
}

func (m snapshotOverrideMetadata) Snapshots() []table.Snapshot {
	return m.snaps
}

type previousFilesOverrideMetadata struct {
	table.Metadata
	prev table.MetadataLogEntry
}

func (m previousFilesOverrideMetadata) PreviousFiles() iter.Seq[table.MetadataLogEntry] {
	return func(yield func(table.MetadataLogEntry) bool) {
		if !yield(m.prev) {
			return
		}
		m.Metadata.PreviousFiles()(yield)
	}
}

func TestReconcileConcurrentCommitsEnforcesSafetyGuards(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name        string
		mutate      func(t *testing.T, fs *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, plan *OrphanCleanupPlan) *table.Table
		wantErrIs   error
		wantErrText string
	}{
		{
			name: "table replaced in catalog with new UUID",
			mutate: func(t *testing.T, fs *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, _ *OrphanCleanupPlan) *table.Table {
				replacedTbl, _ := newOrphanCleanupTestTable(t, fs, "guard", tbl.Metadata().Location())
				require.NotEqual(t, tbl.Metadata().TableUUID(), replacedTbl.Metadata().TableUUID())
				catalog.metadata = replacedTbl.Metadata()
				catalog.location = tbl.Metadata().Location() + "/metadata/v2.metadata.json"

				return tbl
			},
			wantErrIs:   table.ErrInvalidMetadata,
			wantErrText: "UUID changed during refresh",
		},
		{
			name: "v1 table without UUID",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, plan *OrphanCleanupPlan) *table.Table {
				schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
				meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, tbl.Metadata().Location(),
					iceberg.Properties{table.PropertyFormatVersion: "1"})
				require.NoError(t, err)
				v1 := stripTableUUID(t, meta)
				catalog.metadata = v1
				v1Tbl := table.New(tbl.Identifier(), v1, catalog.location, catalog.fsF, catalog)
				v1Plan, err := PlanOrphanFiles(ctx, v1Tbl, WithCleanupFilesOlderThan(0))
				require.NoError(t, err)
				*plan = v1Plan
				catalog.location = tbl.Metadata().Location() + "/metadata/v2.metadata.json"

				return v1Tbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "without a UUID",
		},
		{
			name: "table location changed",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, _ *OrphanCleanupPlan) *table.Table {
				_, _, err := catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewSetLocationUpdate("mem://reconcile/relocated"),
				})
				require.NoError(t, err)

				return tbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "table location changed",
		},
		{
			name: "table properties changed concurrently rejected before FS(ctx)",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, _ *OrphanCleanupPlan) *table.Table {
				_, _, err := catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewSetPropertiesUpdate(iceberg.Properties{iceio.S3EndpointURL: "https://other.example"}),
				})
				require.NoError(t, err)
				catalog.fsF = func(context.Context) (iceio.IO, error) {
					return nil, errors.New("FS must not be called")
				}

				return tbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "storage routing configuration changed",
		},
		{
			name: "REST SavedConfig s3.endpoint override changed rejected before FS(ctx)",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, plan *OrphanCleanupPlan) *table.Table {
				initialCfg := iceberg.Properties{iceio.S3EndpointURL: "https://endpoint-a.example"}
				catalog.savedConfig = initialCfg
				cfgTbl := table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), catalog.fsF, catalog,
					table.WithSavedConfig(initialCfg))
				cfgPlan, err := PlanOrphanFiles(ctx, cfgTbl, WithCleanupFilesOlderThan(0))
				require.NoError(t, err)
				*plan = cfgPlan

				catalog.savedConfig = iceberg.Properties{iceio.S3EndpointURL: "https://endpoint-b.example"}
				catalog.fsF = func(context.Context) (iceio.IO, error) {
					return nil, errors.New("FS must not be called")
				}

				return cfgTbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "storage routing configuration changed",
		},
		{
			name: "ADLS connection-string BlobEndpoint changed rejected before FS(ctx)",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, plan *OrphanCleanupPlan) *table.Table {
				const connKey = iceio.ADLSConnectionStringPrefix + "acct"
				initialCfg := iceberg.Properties{
					connKey: "BlobEndpoint=https://acct-a.blob.core.windows.net;SharedAccessSignature=sv=2024&sig=aaa",
				}
				catalog.savedConfig = initialCfg
				cfgTbl := table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), catalog.fsF, catalog,
					table.WithSavedConfig(initialCfg))
				cfgPlan, err := PlanOrphanFiles(ctx, cfgTbl, WithCleanupFilesOlderThan(0))
				require.NoError(t, err)
				*plan = cfgPlan

				catalog.savedConfig = iceberg.Properties{
					connKey: "BlobEndpoint=https://acct-b.blob.core.windows.net;SharedAccessSignature=sv=2024&sig=aaa",
				}
				catalog.fsF = func(context.Context) (iceio.IO, error) {
					return nil, errors.New("FS must not be called")
				}

				return cfgTbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "storage routing configuration changed",
		},
		{
			name: "empty refreshed metadata location",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, _ *OrphanCleanupPlan) *table.Table {
				catalog.location = ""

				return tbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "refreshed table has no metadata location",
		},
		{
			name: "leading-slash non-URI candidate against remote URI table location",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, plan *OrphanCleanupPlan) *table.Table {
				plan.orphanFileLocations = []string{"/data/orphan.parquet"}
				plan.orphanFiles = []OrphanFile{{Path: "/data/orphan.parquet", SizeBytes: 6}}
				catalog.location = tbl.Metadata().Location() + "/metadata/v2.metadata.json"

				return tbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "cannot reconcile candidate path",
		},
		{
			name: "relative candidate on file URI table rejected before FS(ctx)",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, plan *OrphanCleanupPlan) *table.Table {
				plan.tableLocation = "file:/warehouse/table"
				plan.orphanFileLocations = []string{"data/orphan.parquet"}
				plan.orphanFiles = []OrphanFile{{Path: "data/orphan.parquet", SizeBytes: 6}}
				_, _, err := catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewSetLocationUpdate("file:/warehouse/table"),
				})
				require.NoError(t, err)
				catalog.fsF = func(context.Context) (iceio.IO, error) {
					return nil, errors.New("FS must not be called")
				}

				return tbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "cannot reconcile candidate path",
		},
		{
			name: "reverse relative referenced path selects deterministic smallest path",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, _ *OrphanCleanupPlan) *table.Table {
				_, _, err := catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewSetStatisticsUpdate(table.StatisticsFile{
						SnapshotID:            1,
						StatisticsPath:        "z/stats.puffin",
						FileSizeInBytes:       6,
						FileFooterSizeInBytes: 1,
					}),
					table.NewSetStatisticsUpdate(table.StatisticsFile{
						SnapshotID:            2,
						StatisticsPath:        "a/stats.puffin",
						FileSizeInBytes:       6,
						FileFooterSizeInBytes: 1,
					}),
				})
				require.NoError(t, err)

				return tbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: `cannot reconcile relative referenced path "a/stats.puffin" against table location`,
		},
		{
			name: "Windows device namespace reference rejected",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, _ *OrphanCleanupPlan) *table.Table {
				_, _, err := catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewSetStatisticsUpdate(table.StatisticsFile{
						SnapshotID:            1,
						StatisticsPath:        "file://./C:/warehouse/table/metadata/stats.puffin",
						FileSizeInBytes:       6,
						FileFooterSizeInBytes: 1,
					}),
				})
				require.NoError(t, err)

				return tbl
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: "cannot reconcile relative referenced path",
		},
		{
			name: "relative reference in known snapshot rejected before FS(ctx)",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, plan *OrphanCleanupPlan) *table.Table {
				// Commit a snapshot with a relative data file path before planning.
				tblWithRel := commitTestDataFile(t, ctx, tbl, "data/existing-rel.parquet", 4)
				relPlan, err := PlanOrphanFiles(ctx, tblWithRel, WithCleanupFilesOlderThan(0))
				require.NoError(t, err)
				*plan = relPlan

				// Unrelated concurrent commit advances metadata location.
				_, _, err = catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewSetStatisticsUpdate(table.StatisticsFile{
						SnapshotID:            1,
						StatisticsPath:        tbl.Metadata().Location() + "/metadata/stats.puffin",
						FileSizeInBytes:       6,
						FileFooterSizeInBytes: 1,
					}),
				})
				require.NoError(t, err)
				catalog.fsF = func(context.Context) (iceio.IO, error) {
					return nil, errors.New("FS must not be called")
				}

				return tblWithRel
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: `cannot reconcile relative referenced path "data/existing-rel.parquet" against table location`,
		},
		{
			name: "empty previous-file entry alongside relative ref still rejects reconciliation",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, plan *OrphanCleanupPlan) *table.Table {
				tblWithRel := commitTestDataFile(t, ctx, tbl, "data/existing-rel.parquet", 4)
				metaWithEmptyPrev := previousFilesOverrideMetadata{
					Metadata: tblWithRel.Metadata(),
					prev:     table.MetadataLogEntry{MetadataFile: ""},
				}
				tblWithEmptyPrev := table.New(tbl.Identifier(), metaWithEmptyPrev, catalog.location, catalog.fsF, catalog)
				relPlan, err := PlanOrphanFiles(ctx, tblWithEmptyPrev, WithCleanupFilesOlderThan(0))
				require.NoError(t, err)
				require.True(t, relPlan.hasNonReconcilableRef)
				*plan = relPlan

				_, _, err = catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewSetStatisticsUpdate(table.StatisticsFile{
						SnapshotID:            1,
						StatisticsPath:        tbl.Metadata().Location() + "/metadata/stats.puffin",
						FileSizeInBytes:       6,
						FileFooterSizeInBytes: 1,
					}),
				})
				require.NoError(t, err)
				catalog.fsF = func(context.Context) (iceio.IO, error) {
					return nil, errors.New("FS must not be called")
				}

				return tblWithEmptyPrev
			},
			wantErrIs:   ErrStaleOrphanCleanupPlan,
			wantErrText: `cannot reconcile relative referenced path "" against table location`,
		},
		{
			name: "gc.enabled flipped to false concurrently",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, _ *OrphanCleanupPlan) *table.Table {
				_, _, err := catalog.CommitTable(ctx, tbl.Identifier(), nil, []table.Update{
					table.NewSetPropertiesUpdate(iceberg.Properties{table.GCEnabledKey: "false"}),
				})
				require.NoError(t, err)

				return tbl
			},
			wantErrText: "GC is disabled",
		},
		{
			name: "REST refs-only after refresh",
			mutate: func(t *testing.T, _ *iceio.MemFS, tbl *table.Table, catalog *orphanCleanupTestCatalog, _ *OrphanCleanupPlan) *table.Table {
				catalog.location = tbl.Metadata().Location() + "/metadata/v2.metadata.json"
				catalog.refsOnly = true

				return tbl
			},
			wantErrIs:   table.ErrInvalidOperation,
			wantErrText: "snapshot-loading-mode=refs",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := iceio.NewMemFS()
			location := "mem://reconcile/guard"
			orphanPath := location + "/data/orphan.parquet"
			tbl, catalog := newOrphanCleanupTestTable(t, fs, "guard", location)
			require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

			plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
			require.NoError(t, err)

			execTbl := tc.mutate(t, fs, tbl, catalog, &plan)
			_, err = ExecuteOrphanCleanup(ctx, execTbl, plan, WithReconcileConcurrentCommits())
			require.Error(t, err)
			if tc.wantErrIs != nil {
				require.ErrorIs(t, err, tc.wantErrIs)
			}
			require.ErrorContains(t, err, tc.wantErrText)
			requireFilesExist(t, ctx, fs, orphanPath)
		})
	}
}

func TestExecuteOrphanCleanupDetectsMetadataChangeAtSameLocation(t *testing.T) {
	ctx := t.Context()
	fs := iceio.NewMemFS()
	const location = "mem://stale-plan/same-location"
	const newlyLivePath = location + "/data/newly-live.parquet"
	const orphanPath = location + "/data/orphan.parquet"

	tbl, catalog := newOrphanCleanupTestTable(t, fs, "same_location", location)
	require.NotEqual(t, uuid.UUID{}, tbl.Metadata().TableUUID())
	require.NoError(t, fs.WriteFile(ctx, newlyLivePath, []byte("data")))
	require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

	plan, err := PlanOrphanFiles(ctx, tbl,
		WithCleanupLocation(location+"/data"),
		WithCleanupFilesOlderThan(0),
	)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{newlyLivePath, orphanPath}, plan.Files())

	commitTestDataFile(t, ctx, tbl, newlyLivePath, int64(len("data")))
	catalog.location = tbl.MetadataLocation()

	_, err = ExecuteOrphanCleanup(ctx, tbl, plan)
	require.ErrorIs(t, err, ErrStaleOrphanCleanupPlan)
	require.ErrorContains(t, err, "table metadata changed at")
	requireFilesExist(t, ctx, fs, newlyLivePath, orphanPath)

	result, err := ExecuteOrphanCleanup(ctx, tbl, plan, WithReconcileConcurrentCommits())
	require.NoError(t, err)
	require.Equal(t, []string{orphanPath}, result.DeletedFiles)
	require.Equal(t, []OrphanFile{{Path: orphanPath, SizeBytes: int64(len("orphan"))}}, result.OrphanFiles)
	require.Equal(t, int64(len("orphan")), result.TotalSizeBytes)

	_, err = fs.Open(ctx, orphanPath)
	require.ErrorIs(t, err, stdfs.ErrNotExist)
	requireFilesExist(t, ctx, fs, newlyLivePath)
}

func TestExecuteOrphanCleanupV1WithoutSingularSchema(t *testing.T) {
	ctx := t.Context()
	fs := iceio.NewMemFS()
	const location = "mem://stale-plan/v1-no-singular-schema"
	const metadataLocation = location + "/metadata/v1.metadata.json"
	const orphanPath = location + "/data/orphan.parquet"

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	metaWithSchema, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location,
		iceberg.Properties{table.PropertyFormatVersion: "1"})
	require.NoError(t, err)

	withSingularSchemaJSON, err := json.Marshal(metaWithSchema)
	require.NoError(t, err)

	var object map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(withSingularSchemaJSON, &object))
	require.Contains(t, object, "schemas")
	require.Contains(t, object, "current-schema-id")
	require.Contains(t, object, "schema")
	delete(object, "schema")

	withoutSingularSchemaJSON, err := json.Marshal(object)
	require.NoError(t, err)

	plannedMeta, err := table.ParseMetadataBytes(withoutSingularSchemaJSON)
	require.NoError(t, err)

	fsF := testFSF(fs)
	catalog := &orphanCleanupTestCatalog{metadata: plannedMeta, location: metadataLocation, fsF: fsF}
	tbl := table.New(table.Identifier{"db", "v1_no_schema"}, plannedMeta, metadataLocation, fsF, catalog)
	require.NoError(t, fs.WriteFile(ctx, orphanPath, []byte("orphan")))

	plan, err := PlanOrphanFiles(ctx, tbl, WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{orphanPath}, plan.Files())

	var deleted []string
	deleteFile := WithCleanupDeleteFunc(func(_ context.Context, path string) error {
		deleted = append(deleted, path)

		return nil
	})

	refreshedSame, err := table.ParseMetadataBytes(withoutSingularSchemaJSON)
	require.NoError(t, err)
	catalog.metadata = refreshedSame
	_, err = ExecuteOrphanCleanup(ctx, tbl, plan, deleteFile)
	require.NoError(t, err)
	require.Equal(t, []string{orphanPath}, deleted)

	refreshedWithSchema, err := table.ParseMetadataBytes(withSingularSchemaJSON)
	require.NoError(t, err)
	catalog.metadata = refreshedWithSchema
	_, err = ExecuteOrphanCleanup(ctx, tbl, plan, deleteFile)
	require.ErrorIs(t, err, ErrStaleOrphanCleanupPlan)
	require.ErrorContains(t, err, "table metadata changed at")
	require.Equal(t, []string{orphanPath}, deleted)
}
