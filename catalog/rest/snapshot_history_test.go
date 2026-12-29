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

package rest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRESTHistoricalScansReuseSnapshotHistory(t *testing.T) {
	refs, all := snapshotHistoryResponses(t, 4)
	newRefs := bytes.Replace(refs, []byte("/v1.metadata.json"), []byte("/v2.metadata.json"), 1)
	newAll := bytes.Replace(all, []byte("/v1.metadata.json"), []byte("/v2.metadata.json"), 1)
	var advanced atomic.Bool
	var refsNotModified, allRequests atomic.Int32
	cat := newSnapshotHistoryCatalog(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("snapshots") {
		case "refs":
			if advanced.Load() {
				w.Header().Set("ETag", `"refs-v2"`)
				_, _ = w.Write(newRefs)

				return
			}
			w.Header().Set("ETag", `"refs-v1"`)
			if r.Header.Get("If-None-Match") == `"refs-v1"` {
				refsNotModified.Add(1)
				w.WriteHeader(http.StatusNotModified)

				return
			}
			_, _ = w.Write(refs)
		case "all":
			allRequests.Add(1)
			assert.Empty(t, r.Header.Get("If-None-Match"))
			w.Header().Set("ETag", `"all-v1"`)
			if advanced.Load() {
				_, _ = w.Write(newAll)

				return
			}
			_, _ = w.Write(all)
		default:
			t.Error("expected refs or all")
			w.WriteHeader(http.StatusBadRequest)
		}
	}, nil)
	ctx := t.Context()
	ident := catalog.ToIdentifier("db", "history")
	tbl, err := cat.LoadTable(ctx, ident)
	require.NoError(t, err)

	_, err = tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	tag, err := tbl.Scan().UseRef("latest")
	require.NoError(t, err)
	_, err = tag.PlanFiles(ctx)
	require.NoError(t, err)
	_, err = tbl.Scan(table.WithSnapshotAsOf(0)).PlanFiles(ctx)
	require.ErrorContains(t, err, "no snapshot found for timestamp")
	require.Zero(t, allRequests.Load())

	scan := tbl.Scan(table.WithSnapshotID(1))
	_, err = scan.ResolveSnapshot()
	require.ErrorIs(t, err, table.ErrSnapshotHistoryIncomplete)
	require.NotErrorIs(t, err, table.ErrSnapshotNotFound)

	schema, records, err := scan.ToArrowRecords(ctx)
	require.NoError(t, err)
	require.Equal(t, "old_name", schema.Field(0).Name)
	for record, err := range records {
		require.NoError(t, err)
		record.Release()
	}
	require.EqualValues(t, 1, allRequests.Load())
	require.True(t, tbl.SnapshotHistoryLimitedToRefs())
	require.Nil(t, tbl.SnapshotByID(1))

	asOf := tbl.Scan(table.WithSnapshotAsOf(2))
	_, err = asOf.PlanFiles(ctx)
	require.NoError(t, err)
	snap, err := asOf.ResolveSnapshot()
	require.NoError(t, err)
	require.EqualValues(t, 2, snap.SnapshotID)
	_, err = tbl.Scan(table.WithSnapshotID(123)).PlanFiles(ctx)
	require.ErrorIs(t, err, table.ErrSnapshotNotFound)
	require.NotErrorIs(t, err, table.ErrSnapshotHistoryIncomplete)
	require.EqualValues(t, 1, allRequests.Load())

	require.NoError(t, tbl.Refresh(ctx))
	require.EqualValues(t, 1, refsNotModified.Load(), "lazy loading should preserve the refs cache entry")
	_, err = tbl.Scan(table.WithSnapshotID(1)).PlanFiles(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, allRequests.Load(), "an unchanged revision can reuse its history")

	advanced.Store(true)
	require.NoError(t, tbl.Refresh(ctx))
	_, err = tbl.Scan(table.WithSnapshotID(1)).PlanFiles(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, allRequests.Load(), "a new revision should acquire its own history")
	_, err = scan.PlanFiles(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, allRequests.Load(), "existing scans retain their loaded revision")
}

func TestRESTHistoricalScanUsesOldSchemaForRemotePlanning(t *testing.T) {
	refs, all := snapshotHistoryResponses(t, 4)
	var allRequests, planRequests atomic.Int32
	cat := newSnapshotHistoryCatalog(t, func(w http.ResponseWriter, r *http.Request) {
		body := refs
		if r.URL.Query().Get("snapshots") == "all" {
			allRequests.Add(1)
			body = all
		}
		_, _ = w.Write(body)
	}, func(w http.ResponseWriter, r *http.Request) {
		planRequests.Add(1)
		var plan rest.PlanTableScanRequest
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&plan))
		assert.Equal(t, new(int64(2)), plan.SnapshotID)
		assert.Equal(t, new(true), plan.UseSnapshotSchema)
		_, _ = io.WriteString(w, `{"status":"completed","plan-id":"history"}`)
	})
	ctx := t.Context()
	tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "history"))
	require.NoError(t, err)
	// The old column name exists only in the historical schema.
	scan := tbl.Scan(table.WithSnapshotAsOf(2), table.WithScanPlanningMode(table.ScanPlanningRemote),
		table.WithSelectedFields("old_name"))
	schema, _, err := scan.ToArrowRecords(ctx)
	require.NoError(t, err)
	require.Equal(t, "old_name", schema.Field(0).Name)
	require.EqualValues(t, 1, allRequests.Load())
	require.EqualValues(t, 1, planRequests.Load())
}

func TestRESTHistoricalScanChecksMetadataRevision(t *testing.T) {
	refs, all := snapshotHistoryResponses(t, 4)
	for _, tc := range []struct {
		name    string
		change  func(map[string]any)
		wantErr error
	}{
		{
			name: "different metadata location",
			change: func(response map[string]any) {
				response["metadata-location"] = filepath.Join(t.TempDir(), "v2.metadata.json")
			},
			wantErr: table.ErrSnapshotHistoryChanged,
		},
		{
			name: "different table UUID",
			change: func(response map[string]any) {
				response["metadata"].(map[string]any)["table-uuid"] = "2330ec6b-f8af-4881-b510-75d1321a411f"
			},
			wantErr: table.ErrSnapshotHistoryChanged,
		},
		{
			name: "missing metadata location",
			change: func(response map[string]any) {
				delete(response, "metadata-location")
			},
			wantErr: table.ErrSnapshotHistoryIncomplete,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var response map[string]any
			require.NoError(t, json.Unmarshal(all, &response))
			tc.change(response)
			changed, err := json.Marshal(response)
			require.NoError(t, err)

			var allRequests atomic.Int32
			cat := newSnapshotHistoryCatalog(t, func(w http.ResponseWriter, r *http.Request) {
				body := refs
				if r.URL.Query().Get("snapshots") == "all" {
					body = all
					if allRequests.Add(1) == 1 {
						body = changed
					}
				}
				_, _ = w.Write(body)
			}, nil)
			ctx := t.Context()
			tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "history"))
			require.NoError(t, err)
			scan := tbl.Scan(table.WithSnapshotID(1))
			_, err = scan.PlanFiles(ctx)
			require.ErrorIs(t, err, tc.wantErr)
			require.NotErrorIs(t, err, table.ErrSnapshotNotFound)

			_, err = scan.PlanFiles(ctx)
			require.NoError(t, err, "only successful history loads should be reused")
			require.EqualValues(t, 2, allRequests.Load())
		})
	}
}

func TestRESTHistoricalScansShareInFlightRequest(t *testing.T) {
	refs, all := snapshotHistoryResponses(t, 4)
	var allRequests atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	cat := newSnapshotHistoryCatalog(t, func(w http.ResponseWriter, r *http.Request) {
		body := refs
		if r.URL.Query().Get("snapshots") == "all" {
			if allRequests.Add(1) == 1 {
				close(started)
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			body = all
		}
		_, _ = w.Write(body)
	}, nil)
	defer unblock()

	ctx, cancelAll := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelAll()
	tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "history"))
	require.NoError(t, err)
	plan := func(ctx context.Context, id int64) error {
		_, err := tbl.Scan(table.WithSnapshotID(id)).PlanFiles(ctx)

		return err
	}
	first := make(chan error, 1)
	go func() { first <- plan(ctx, 1) }()
	select {
	case <-started:
	case err := <-first:
		t.Fatalf("historical scan returned before loading history: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	waiterCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ready := make(chan struct{})
	waiter := make(chan error, 1)
	go func() {
		waiter <- plan(historyWaitContext{Context: waiterCtx, onDone: sync.OnceFunc(func() { close(ready) })}, 2)
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	require.ErrorIs(t, <-waiter, context.Canceled)

	var group sync.WaitGroup
	for range 8 {
		group.Go(func() { assert.NoError(t, plan(ctx, 2)) })
	}
	unblock()
	require.NoError(t, <-first)
	group.Wait()
	require.EqualValues(t, 1, allRequests.Load())
}

// historyWaitContext signals when a caller starts waiting with a cancelable
// context so the test can cancel while the shared HTTP request is in flight.
type historyWaitContext struct {
	context.Context
	onDone func()
}

func (c historyWaitContext) Done() <-chan struct{} {
	c.onDone()

	return c.Context.Done()
}

func TestRESTHistoricalScanPropagatesFetchError(t *testing.T) {
	refs, all := snapshotHistoryResponses(t, 4)
	var allRequests atomic.Int32
	const failure = `{"error":{"message":"history access denied","type":"ForbiddenException","code":403}}`
	cat := newSnapshotHistoryCatalog(t, func(w http.ResponseWriter, r *http.Request) {
		body := refs
		if r.URL.Query().Get("snapshots") == "all" {
			if allRequests.Add(1) == 1 {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, failure)

				return
			}
			body = all
		}
		_, _ = w.Write(body)
	}, nil)
	tbl, err := cat.LoadTable(t.Context(), catalog.ToIdentifier("db", "history"))
	require.NoError(t, err)
	scan := tbl.Scan(table.WithSnapshotID(1))
	_, err = scan.PlanFiles(t.Context())
	require.ErrorContains(t, err, "history access denied")
	require.NotErrorIs(t, err, table.ErrSnapshotNotFound)

	_, err = scan.PlanFiles(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, allRequests.Load())
}
