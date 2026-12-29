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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

const snapshotHistoryTablePath = "/v1/namespaces/db/tables/history"

func snapshotHistoryResponses(tb testing.TB, count int) (refs, all []byte) {
	tb.Helper()
	dir := tb.TempDir()
	manifestList := filepath.Join(dir, "empty.avro")
	var avro bytes.Buffer
	sequenceNumber := int64(1)
	require.NoError(tb, iceberg.WriteManifestList(2, &avro, 1, nil, &sequenceNumber, 0, nil))
	require.NoError(tb, os.WriteFile(manifestList, avro.Bytes(), 0o600))

	historicalSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "old_name", Type: iceberg.PrimitiveTypes.Int32})
	currentSchema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "new_name", Type: iceberg.PrimitiveTypes.Int32})
	base, err := table.NewMetadata(historicalSchema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dir, nil)
	require.NoError(tb, err)
	data, err := json.Marshal(base)
	require.NoError(tb, err)
	var meta map[string]any
	require.NoError(tb, json.Unmarshal(data, &meta))

	snapshots := make([]table.Snapshot, count)
	log := make([]table.SnapshotLogEntry, count)
	// A realistic summary makes the payload difference visible. The empty
	// manifest list lets the benchmark isolate metadata and scan setup costs.
	summary := &table.Summary{Operation: table.OpAppend, Properties: iceberg.Properties{
		"added-data-files": "1", "added-records": "10000", "added-files-size": "512000", "total-data-files": "10000",
		"total-records": "100000000", "total-files-size": "5120000000", "engine-name": "iceberg-go",
	}}
	for i := range snapshots {
		id := int64(i + 1)
		schemaID := historicalSchema.ID
		if i == count-1 {
			schemaID = currentSchema.ID
		}
		snapshots[i] = table.Snapshot{
			SnapshotID: id, SequenceNumber: id, TimestampMs: id, ManifestList: manifestList,
			SchemaID: &schemaID, Summary: summary,
		}
		if i > 0 {
			snapshots[i].ParentSnapshotID = &snapshots[i-1].SnapshotID
		}
		log[i] = table.SnapshotLogEntry{SnapshotID: id, TimestampMs: id}
	}
	meta["schemas"] = []*iceberg.Schema{historicalSchema, currentSchema}
	meta["current-schema-id"] = currentSchema.ID
	meta["last-sequence-number"] = count
	meta["current-snapshot-id"] = count
	meta["refs"] = map[string]any{
		"main":   map[string]any{"snapshot-id": count, "type": "branch"},
		"latest": map[string]any{"snapshot-id": count, "type": "tag"},
	}
	meta["snapshot-log"] = log
	meta["snapshots"] = snapshots
	response := map[string]any{
		"metadata-location": filepath.Join(dir, "v1.metadata.json"),
		"metadata":          meta,
	}
	all, err = json.Marshal(response)
	require.NoError(tb, err)
	meta["snapshots"] = snapshots[count-1:]
	refs, err = json.Marshal(response)
	require.NoError(tb, err)

	return refs, all
}

func newSnapshotHistoryCatalog(tb testing.TB, handler http.HandlerFunc, plan http.HandlerFunc) *rest.Catalog {
	tb.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, _ *http.Request) {
		if plan != nil {
			_ = json.NewEncoder(w).Encode(map[string]any{"endpoints": rest.AllEndpointStrings})

			return
		}
		_, _ = w.Write([]byte("{}"))
	})
	mux.HandleFunc("GET "+snapshotHistoryTablePath, handler)
	if plan != nil {
		mux.HandleFunc("POST "+snapshotHistoryTablePath+"/plan", plan)
	}
	server := httptest.NewServer(mux)
	tb.Cleanup(server.Close)
	cat, err := rest.NewCatalog(tb.Context(), "rest", server.URL,
		rest.WithAdditionalProps(iceberg.Properties{"snapshot-loading-mode": "refs"}))
	require.NoError(tb, err)
	tb.Cleanup(func() { require.NoError(tb, cat.Close()) })

	return cat
}

func BenchmarkRESTSnapshotHistory(b *testing.B) {
	for _, count := range []int{100, 10_000} {
		b.Run(fmt.Sprintf("%d_snapshots", count), func(b *testing.B) {
			refs, all := snapshotHistoryResponses(b, count)
			for _, name := range []string{"current", "historical_eager", "historical_first", "historical_repeat"} {
				b.Run(name, func(b *testing.B) {
					var requests, responseBytes atomic.Int64
					cat := newSnapshotHistoryCatalog(b, func(w http.ResponseWriter, r *http.Request) {
						body := refs
						if r.URL.Query().Get("snapshots") == "all" {
							body = all
						}
						requests.Add(1)
						responseBytes.Add(int64(len(body)))
						_, _ = w.Write(body)
					}, nil)
					ident := catalog.ToIdentifier("db", "history")
					load := cat.LoadTable
					if name == "historical_eager" {
						load = cat.LoadTableWithFullSnapshotHistory
					}
					var opts []table.ScanOption
					if name != "current" {
						opts = append(opts, table.WithSnapshotID(1))
					}
					ctx := b.Context()
					var tbl *table.Table
					if name == "historical_repeat" {
						var err error
						tbl, err = load(ctx, ident)
						require.NoError(b, err)
						_, err = tbl.Scan(opts...).PlanFiles(ctx)
						require.NoError(b, err)
						requests.Store(0)
						responseBytes.Store(0)
					}
					b.ReportAllocs()
					for b.Loop() {
						if name != "historical_repeat" {
							var err error
							tbl, err = load(ctx, ident)
							if err != nil {
								b.Fatal(err)
							}
						}
						if _, err := tbl.Scan(opts...).PlanFiles(ctx); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(requests.Load())/float64(b.N), "catalog-req/op")
					b.ReportMetric(float64(responseBytes.Load())/float64(b.N), "metadata-B/op")
				})
			}
		})
	}
}
