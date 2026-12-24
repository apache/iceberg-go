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

package glue

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	cataloginternal "github.com/apache/iceberg-go/catalog/internal"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/require"
)

type glueWireTable struct {
	Name, DatabaseName, TableType, VersionId string
	Parameters                               map[string]string
}

type fakeGlueServer struct {
	mu           sync.Mutex
	table        *glueWireTable
	gets, writes atomic.Int32
	failReload   bool
}

type fakeCatalogOpts struct {
	retryCodes []string
	wrapDo     func(aws.HTTPClient) aws.HTTPClient
}

func newFakeGlueCatalog(
	t *testing.T,
	initial *glueWireTable,
	opts fakeCatalogOpts,
	onWrite func(*fakeGlueServer, int, glueWireTable, http.ResponseWriter),
) (*fakeGlueServer, *Catalog) {
	t.Helper()
	f := &fakeGlueServer{table: initial}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		switch r.Header.Get("X-Amz-Target") {
		case "AWSGlue.GetTable":
			if f.gets.Add(1) >= 2 && f.failReload {
				writeGlueErr(w, http.StatusInternalServerError, "InternalServiceException")
			} else if f.table == nil {
				writeGlueErr(w, http.StatusBadRequest, "EntityNotFoundException")
			} else {
				w.Header().Set("Content-Type", "application/x-amz-json-1.1")
				_ = json.NewEncoder(w).Encode(map[string]any{"Table": f.table})
			}
		case "AWSGlue.UpdateTable", "AWSGlue.CreateTable":
			var req struct {
				DatabaseName string
				TableInput   glueWireTable
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode Glue write request: %v", err)
				writeGlueErr(w, http.StatusInternalServerError, "TestDecodeError")

				return
			}
			req.TableInput.DatabaseName = req.DatabaseName
			onWrite(f, int(f.writes.Add(1)), req.TableInput, w)
		}
	}))
	t.Cleanup(srv.Close)

	var client aws.HTTPClient = srv.Client()
	if opts.wrapDo != nil {
		client = opts.wrapDo(client)
	}
	cat, err := NewCatalog(WithAWSConfig(aws.Config{
		Region: "us-east-1", BaseEndpoint: aws.String(srv.URL), HTTPClient: client,
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer: func() aws.Retryer {
			var r aws.Retryer = retry.NewStandard(func(o *retry.StandardOptions) {
				o.MaxAttempts = 3
				o.Backoff = retry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
			})
			if len(opts.retryCodes) > 0 {
				r = retry.AddWithErrorCodes(r, opts.retryCodes...)
			}

			return r
		},
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = cat.Close() })

	return f, cat
}

func (f *fakeGlueServer) applyWrite(tbl glueWireTable, version string) {
	tbl.TableType, tbl.VersionId, tbl.Parameters = glueTableType, version, maps.Clone(tbl.Parameters)
	f.table = &tbl
}

func writeGlueErr(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"__type": code, "Message": code})
}

func seedGlueTable(t *testing.T, name string) *glueWireTable {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	loc := filepath.Join(dir, "metadata", "v1.metadata.json")
	writeGluePurgeTableMetadata(t, iceio.LocalFS{}, dir, loc, nil)

	return &glueWireTable{
		Name: name, DatabaseName: "test_database", TableType: glueTableType, VersionId: "v1",
		Parameters: map[string]string{tableParamTableType: glueTypeIceberg, tableParamMetadataLocation: loc},
	}
}

func writePeerMetadata(baseLoc, nextLoc, peerVal string) error {
	raw, err := os.ReadFile(baseLoc)
	if err != nil {
		return err
	}
	base, err := table.ParseMetadataBytes(raw)
	if err != nil {
		return err
	}
	b, err := table.MetadataBuilderFromBase(base, baseLoc)
	if err != nil {
		return err
	}
	if err := b.SetProperties(iceberg.Properties{"peer": peerVal}); err != nil {
		return err
	}
	next, err := b.Build()
	if err != nil {
		return err
	}

	return cataloginternal.WriteTableMetadata(context.Background(), next, iceio.LocalFS{}, nextLoc, table.MetadataCompressionCodecNone)
}

func assertUnknownCommitErr(t *testing.T, err error, substr string) {
	t.Helper()
	require.Error(t, err)
	require.ErrorIs(t, err, ErrCommitStateUnknown)
	require.NotErrorIs(t, err, table.ErrCommitFailed)
	require.NotErrorIs(t, err, table.ErrCommitRejected)
	if substr != "" {
		require.ErrorContains(t, err, substr)
	}
}

type commitFault int

const (
	faultCME commitFault = iota
	fault429
	faultThrottle
	fault500
	faultAll500
	faultOpTimeout
	fault400BodyTimeout
	faultDropTCP
	faultPreConnDial
	faultPostConnDial
	faultClientTimeout
)

func TestGlueCommitTableRetryState(t *testing.T) {
	t.Parallel()
	ident := TableIdentifier("test_database", "test_table")
	propUpdate := []table.Update{table.NewSetPropertiesUpdate(iceberg.Properties{"k": "v"})}

	tests := []struct {
		name, effect, want, wantSubstr string
		fault                          commitFault
		failReload                     bool
		wantGets, wantUpdates          int32
	}{
		{name: "single 400 CME", fault: faultCME, want: "conflict", wantGets: 1, wantUpdates: 1},
		{name: "429 then 400 CME", fault: fault429, want: "conflict", wantGets: 1, wantUpdates: 2},
		{name: "400 ThrottlingException then 400 CME", fault: faultThrottle, want: "conflict", wantGets: 1, wantUpdates: 2},
		{name: "pre-connect dial error then 400 CME", fault: faultPreConnDial, want: "conflict", wantGets: 1, wantUpdates: 1},
		{name: "post-GotConn dial error then 400 CME", fault: faultPostConnDial, want: "unknown", wantSubstr: "ConcurrentModificationException", wantGets: 2, wantUpdates: 1},
		{name: "per-attempt timeout then 400 CME", fault: faultClientTimeout, want: "unknown", wantSubstr: "ConcurrentModificationException", wantGets: 2, wantUpdates: 1},
		{name: "400 OperationTimeoutException then 400 CME landed", fault: faultOpTimeout, effect: "apply", want: "ok", wantGets: 2, wantUpdates: 2},
		{name: "400 OperationTimeoutException then 400 CME absent", fault: faultOpTimeout, want: "unknown", wantSubstr: "ConcurrentModificationException", wantGets: 2, wantUpdates: 2},
		{name: "400 body read timeout then 400 CME landed", fault: fault400BodyTimeout, effect: "apply", want: "ok", wantGets: 2, wantUpdates: 2},
		{name: "400 body read timeout then 400 CME absent", fault: fault400BodyTimeout, want: "unknown", wantSubstr: "ConcurrentModificationException", wantGets: 2, wantUpdates: 2},
		{name: "500 then 400 CME landed at head", fault: fault500, effect: "apply", want: "ok", wantGets: 2, wantUpdates: 2},
		{name: "500 then 400 CME landed via previous_metadata_location", fault: fault500, effect: "prev-loc-only", want: "ok", wantGets: 2, wantUpdates: 2},
		{name: "500 then 400 CME landed in metadata-log", fault: fault500, effect: "peer-on-staged", want: "ok", wantGets: 2, wantUpdates: 2},
		{name: "500 then 400 CME staged absent", fault: fault500, effect: "peer-on-init", want: "unknown", wantSubstr: "ConcurrentModificationException", wantGets: 2, wantUpdates: 2},
		{name: "500 x3 exhausted landed", fault: faultAll500, effect: "apply", want: "ok", wantGets: 2, wantUpdates: 3},
		{name: "500 x3 exhausted not landed", fault: faultAll500, want: "unknown", wantSubstr: "InternalServiceException", wantGets: 2, wantUpdates: 3},
		{name: "dropped TCP then 400 CME landed", fault: faultDropTCP, effect: "apply", want: "ok", wantGets: 2, wantUpdates: 2},
		{name: "dropped TCP then 400 CME not landed", fault: faultDropTCP, want: "unknown", wantGets: 2, wantUpdates: 2},
		{name: "500 then 400 CME reload GetTable fails", fault: fault500, failReload: true, want: "unknown", wantSubstr: "failed to confirm commit status", wantGets: 4, wantUpdates: 2},
		{name: "500 then 400 CME reload sees ICEBERG_RENAMING", fault: fault500, effect: "renaming", want: "unknown", wantSubstr: "failed to confirm commit status", wantGets: 2, wantUpdates: 2},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			initial := seedGlueTable(t, "test_table")
			initLoc := initial.Parameters[tableParamMetadataLocation]

			var opts fakeCatalogOpts
			if tc.fault == faultOpTimeout {
				opts.retryCodes = []string{"OperationTimeoutException"}
			}
			if tc.fault == faultPreConnDial || tc.fault == faultPostConnDial || tc.fault == faultClientTimeout || tc.fault == fault400BodyTimeout {
				var n atomic.Int32
				opts.wrapDo = func(base aws.HTTPClient) aws.HTTPClient {
					return smithyhttp.ClientDoFunc(func(r *http.Request) (*http.Response, error) {
						if r.Header.Get("X-Amz-Target") == "AWSGlue.UpdateTable" && n.Add(1) == 1 {
							if tc.fault == fault400BodyTimeout {
								resp, err := base.Do(r)
								if err != nil {
									return nil, err
								}
								_, _ = io.Copy(io.Discard, resp.Body)
								_ = resp.Body.Close()
								resp.StatusCode = http.StatusBadRequest
								resp.Body = io.NopCloser(iotest.ErrReader(context.DeadlineExceeded))

								return resp, nil
							}
							if tc.fault != faultPreConnDial {
								if tr := httptrace.ContextClientTrace(r.Context()); tr != nil && tr.GotConn != nil {
									tr.GotConn(httptrace.GotConnInfo{})
								}
							}
							if tc.fault == faultClientTimeout {
								return nil, context.DeadlineExceeded
							}

							return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
						}

						return base.Do(r)
					})
				}
			}

			srv, cat := newFakeGlueCatalog(t, initial, opts, func(f *fakeGlueServer, call int, tbl glueWireTable, w http.ResponseWriter) {
				if call == 1 {
					switch tc.effect {
					case "apply":
						f.applyWrite(tbl, "v2")
					case "prev-loc-only":
						// Unreadable head proves confirmation hits previous_metadata_location without reading metadata JSON.
						f.table = &glueWireTable{
							Name: "test_table", DatabaseName: "test_database", TableType: glueTableType, VersionId: "v3",
							Parameters: map[string]string{
								tableParamTableType:                glueTypeIceberg,
								tableParamMetadataLocation:         filepath.Join(filepath.Dir(initLoc), "missing.metadata.json"),
								tableParamPreviousMetadataLocation: tbl.Parameters[tableParamMetadataLocation],
							},
						}
					case "peer-on-staged":
						peer1Loc := filepath.Join(filepath.Dir(initLoc), "peer1.metadata.json")
						peer2Loc := filepath.Join(filepath.Dir(initLoc), "peer2.metadata.json")
						if err := writePeerMetadata(tbl.Parameters[tableParamMetadataLocation], peer1Loc, "peer1"); err != nil {
							t.Errorf("writePeerMetadata peer1: %v", err)
							writeGlueErr(w, http.StatusInternalServerError, "TestSetupError")

							return
						}
						if err := writePeerMetadata(peer1Loc, peer2Loc, "peer2"); err != nil {
							t.Errorf("writePeerMetadata peer2: %v", err)
							writeGlueErr(w, http.StatusInternalServerError, "TestSetupError")

							return
						}
						f.table = &glueWireTable{
							Name: "test_table", DatabaseName: "test_database", TableType: glueTableType, VersionId: "v4",
							Parameters: map[string]string{
								tableParamTableType:                glueTypeIceberg,
								tableParamMetadataLocation:         peer2Loc,
								tableParamPreviousMetadataLocation: peer1Loc,
							},
						}
					case "peer-on-init":
						peerLoc := filepath.Join(filepath.Dir(initLoc), "peer.metadata.json")
						if err := writePeerMetadata(initLoc, peerLoc, "peer1"); err != nil {
							t.Errorf("writePeerMetadata: %v", err)
							writeGlueErr(w, http.StatusInternalServerError, "TestSetupError")

							return
						}
						f.table = &glueWireTable{
							Name: "test_table", DatabaseName: "test_database", TableType: glueTableType, VersionId: "v2",
							Parameters: map[string]string{
								tableParamTableType:                glueTypeIceberg,
								tableParamMetadataLocation:         peerLoc,
								tableParamPreviousMetadataLocation: initLoc,
							},
						}
					case "renaming":
						f.table.Parameters[tableParamTableType] = glueTypeIcebergRenaming
					}
					switch tc.fault {
					case fault429:
						writeGlueErr(w, http.StatusTooManyRequests, "TooManyRequestsException")
					case faultThrottle:
						writeGlueErr(w, http.StatusBadRequest, "ThrottlingException")
					case faultOpTimeout:
						writeGlueErr(w, http.StatusBadRequest, "OperationTimeoutException")
					case fault500, faultAll500:
						writeGlueErr(w, http.StatusInternalServerError, "InternalServiceException")
					case faultDropTCP:
						panic(http.ErrAbortHandler)
					default:
						writeGlueErr(w, http.StatusBadRequest, "ConcurrentModificationException")
					}
				} else if tc.fault == faultAll500 {
					writeGlueErr(w, http.StatusInternalServerError, "InternalServiceException")
				} else {
					writeGlueErr(w, http.StatusBadRequest, "ConcurrentModificationException")
				}
			})
			srv.failReload = tc.failReload

			meta, loc, err := cat.CommitTable(context.Background(), ident, nil, propUpdate)
			switch tc.want {
			case "ok":
				require.NoError(t, err)
				require.Equal(t, "v", meta.Properties()["k"])
				require.NotEmpty(t, loc)
			case "conflict":
				require.ErrorIs(t, err, table.ErrCommitFailed)
			case "unknown":
				assertUnknownCommitErr(t, err, tc.wantSubstr)
			}
			require.Equal(t, tc.wantGets, srv.gets.Load())
			require.Equal(t, tc.wantUpdates, srv.writes.Load())
		})
	}
}

func TestGlueCommitTableCanceledMidRequest(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	unblock := make(chan struct{})

	srv, cat := newFakeGlueCatalog(t, seedGlueTable(t, "test_table"), fakeCatalogOpts{}, func(_ *fakeGlueServer, _ int, _ glueWireTable, _ http.ResponseWriter) {
		cancel()
		<-unblock
	})
	// LIFO cleanup closes unblock before httptest.Server.Close waits for active handlers.
	t.Cleanup(func() { close(unblock) })

	_, _, err := cat.CommitTable(ctx, TableIdentifier("test_database", "test_table"), nil, []table.Update{
		table.NewSetPropertiesUpdate(iceberg.Properties{"k": "v"}),
	})
	assertUnknownCommitErr(t, err, "failed to confirm commit status")
	require.Equal(t, int32(1), srv.gets.Load())
	require.Equal(t, int32(1), srv.writes.Load())
}

func TestGlueTransactionAndCreateRetryState(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		landed bool
	}{{"tx/landed", true}, {"tx/unknown", false}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, cat := newFakeGlueCatalog(t, seedGlueTable(t, "test_table"), fakeCatalogOpts{}, func(f *fakeGlueServer, call int, tbl glueWireTable, w http.ResponseWriter) {
				if call == 1 {
					if tc.landed {
						f.applyWrite(tbl, "v2")
					}
					writeGlueErr(w, http.StatusInternalServerError, "InternalServiceException")
				} else {
					writeGlueErr(w, http.StatusBadRequest, "ConcurrentModificationException")
				}
			})
			tbl, err := cat.LoadTable(context.Background(), TableIdentifier("test_database", "test_table"))
			require.NoError(t, err)
			tx := tbl.NewTransaction()
			require.NoError(t, tx.SetProperties(iceberg.Properties{"tx.key": "tx.val"}))
			committed, err := tx.Commit(context.Background())
			if tc.landed {
				require.NoError(t, err)
				require.Equal(t, "tx.val", committed.Properties()["tx.key"])
				require.Equal(t, "v2", srv.table.VersionId)
			} else {
				assertUnknownCommitErr(t, err, "")
			}
			require.Equal(t, int32(3), srv.gets.Load())
			require.Equal(t, int32(2), srv.writes.Load())
		})
	}

	for _, tc := range []struct {
		name, mode           string
		firstFault           commitFault
		wantGets, wantWrites int32
	}{
		{"create/plain", "plain", faultCME, 1, 1},
		{"create/500-landed", "landed", fault500, 2, 2},
		{"create/500-peer", "peer", fault500, 2, 2},
		{"create/500-not-found", "not-found", faultAll500, 2, 3},
		{"create/op-timeout-landed", "landed", faultOpTimeout, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var peerTable *glueWireTable
			if tc.mode == "peer" {
				peerTable = seedGlueTable(t, "new_table")
			}
			var opts fakeCatalogOpts
			if tc.firstFault == faultOpTimeout {
				opts.retryCodes = []string{"OperationTimeoutException"}
			}
			srv, cat := newFakeGlueCatalog(t, nil, opts, func(f *fakeGlueServer, call int, tbl glueWireTable, w http.ResponseWriter) {
				if tc.firstFault == faultAll500 {
					writeGlueErr(w, http.StatusInternalServerError, "InternalServiceException")

					return
				}
				if tc.mode != "plain" && call == 1 {
					switch tc.mode {
					case "landed":
						f.applyWrite(tbl, "v1")
					case "peer":
						f.table = peerTable
					}
					if tc.firstFault == faultOpTimeout {
						writeGlueErr(w, http.StatusBadRequest, "OperationTimeoutException")
					} else {
						writeGlueErr(w, http.StatusInternalServerError, "InternalServiceException")
					}
				} else {
					writeGlueErr(w, http.StatusBadRequest, "AlreadyExistsException")
				}
			})
			meta, loc, err := cat.CommitTable(
				context.Background(), TableIdentifier("test_database", "new_table"),
				[]table.Requirement{table.AssertCreate()},
				[]table.Update{table.NewSetLocationUpdate("file://" + filepath.Join(t.TempDir(), "new_table"))},
			)
			switch tc.mode {
			case "plain":
				require.ErrorIs(t, err, catalog.ErrTableAlreadyExists)
			case "landed":
				require.NoError(t, err)
				require.NotNil(t, meta)
				require.NotEmpty(t, loc)
			case "peer":
				assertUnknownCommitErr(t, err, "AlreadyExistsException")
			case "not-found":
				assertUnknownCommitErr(t, err, "")
				require.NotContains(t, err.Error(), "failed to confirm commit status")
			}
			require.Equal(t, tc.wantGets, srv.gets.Load())
			require.Equal(t, tc.wantWrites, srv.writes.Load())
		})
	}
}
