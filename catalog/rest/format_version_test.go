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
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// formatVersionServer answers every table request with metadata of the given
// format version and records the requests it gets.
func formatVersionServer(t *testing.T, formatVersion int, snapshots string, props iceberg.Properties) (*rest.Catalog, *[]string) {
	t.Helper()

	response := `{"metadata-location": "s3://bucket/t/metadata/v1.json", "config": {}, "metadata": {
		"format-version": ` + strconv.Itoa(formatVersion) + `, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
		"location": "s3://bucket/t", "last-sequence-number": 1, "last-updated-ms": 1602638573590,
		"last-column-id": 1, "next-row-id": 1, "current-schema-id": 0,
		"schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}],
		"default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
		"default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "snapshots": ` + snapshots + `}}`

	requests := &[]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/v1/config" {
			_, _ = io.WriteString(w, `{"defaults": {}, "overrides": {}, "endpoints": ["`+strings.Join(rest.AllEndpointStrings, `","`)+`"]}`)

			return
		}
		*requests = append(*requests, req.Method+" "+req.URL.Path)
		if strings.HasSuffix(req.URL.Path, "/transactions/commit") {
			w.WriteHeader(http.StatusNoContent)

			return
		}
		_, _ = io.WriteString(w, response)
	}))
	t.Cleanup(srv.Close)

	cat, err := rest.NewCatalog(t.Context(), "rest", srv.URL, rest.WithAdditionalProps(props))
	require.NoError(t, err)

	return cat, requests
}

var (
	formatVersionIdent  = table.Identifier{"db", "t"}
	formatVersionSchema = iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "x", Required: true, Type: iceberg.PrimitiveTypes.Int64})
)

func TestNewerFormatVersionRequestsAreNotSent(t *testing.T) {
	calls := map[string]func(*rest.Catalog, int) error{
		"create": func(cat *rest.Catalog, version int) error {
			_, err := cat.CreateTable(t.Context(), formatVersionIdent, formatVersionSchema,
				catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: strconv.Itoa(version)}))

			return err
		},
		"staged create": func(cat *rest.Catalog, version int) error {
			_, err := cat.CreateTable(t.Context(), formatVersionIdent, formatVersionSchema,
				catalog.WithStagedUpdates(table.NewUpgradeFormatVersionUpdate(version)))

			return err
		},
		"update": func(cat *rest.Catalog, version int) error {
			_, err := cat.UpdateTable(t.Context(), formatVersionIdent, nil,
				[]table.Update{table.NewUpgradeFormatVersionUpdate(version)})

			return err
		},
		"commit": func(cat *rest.Catalog, version int) error {
			_, _, err := cat.CommitTable(t.Context(), formatVersionIdent, nil,
				[]table.Update{table.NewUpgradeFormatVersionUpdate(version)})

			return err
		},
		"commit transaction": func(cat *rest.Catalog, version int) error {
			return cat.CommitTransaction(t.Context(), []table.TableCommit{
				{Identifier: table.Identifier{"db", "other"}},
				{Identifier: formatVersionIdent, Updates: []table.Update{table.NewUpgradeFormatVersionUpdate(version)}},
			})
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			cat, requests := formatVersionServer(t, 3, "[]", nil)

			for _, version := range []int{4, 5} {
				err := call(cat, version)
				require.ErrorIs(t, err, iceberg.ErrNotImplemented)
				require.ErrorContains(t, err, "format version "+strconv.Itoa(version))
				require.NotErrorIs(t, err, rest.ErrCommitStateUnknown)
				if name != "create" {
					require.ErrorIs(t, err, table.ErrCommitRejected)
				}
			}
			assert.Empty(t, *requests, "nothing may reach the server")

			require.NoError(t, call(cat, 3))
			assert.NotEmpty(t, *requests)
		})
	}
}

func TestStagedUpdateThatCannotBeEncodedIsNotSent(t *testing.T) {
	cat, requests := formatVersionServer(t, 3, "[]", nil)
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "f", Type: iceberg.PrimitiveTypes.Float64, WriteDefault: math.NaN(),
	})

	_, err := cat.CreateTable(t.Context(), formatVersionIdent, formatVersionSchema,
		catalog.WithStagedUpdates(table.NewAddSchemaUpdate(schema)))
	require.ErrorContains(t, err, "failed to encode staged create updates")
	assert.Empty(t, *requests, "nothing may reach the server")
}

// zeroOf gives a typed nil for a pointer type that is not exported.
func zeroOf[T any](T) T {
	var zero T

	return zero
}

// A nil update is sent as null, so the server gets to reject it.
func TestNilUpdateReachesTheServer(t *testing.T) {
	for name, update := range map[string]table.Update{
		"untyped": nil,
		"typed":   zeroOf(table.NewSetPropertiesUpdate(nil)),
	} {
		t.Run(name, func(t *testing.T) {
			cat, requests := formatVersionServer(t, 3, "[]", nil)
			_, err := cat.UpdateTable(t.Context(), formatVersionIdent, nil, []table.Update{update})
			require.NoError(t, err)
			assert.Len(t, *requests, 1)
		})
	}
}

func TestNewerFormatVersionMetadataIsRefused(t *testing.T) {
	calls := map[string]func(*rest.Catalog) error{
		"load": func(cat *rest.Catalog) error {
			_, err := cat.LoadTable(t.Context(), formatVersionIdent)

			return err
		},
		"create": func(cat *rest.Catalog) error {
			_, err := cat.CreateTable(t.Context(), formatVersionIdent, formatVersionSchema)

			return err
		},
		"register": func(cat *rest.Catalog) error {
			_, err := cat.RegisterTable(t.Context(), formatVersionIdent, "s3://bucket/t/metadata/v1.json")

			return err
		},
		"update": func(cat *rest.Catalog) error {
			_, err := cat.UpdateTable(t.Context(), formatVersionIdent, nil, nil)

			return err
		},
		"commit": func(cat *rest.Catalog) error {
			_, _, err := cat.CommitTable(t.Context(), formatVersionIdent, nil, nil)

			return err
		},
	}
	v4Snapshot := `[{"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1602638573590,
		"root-manifest": "s3://bucket/root.parquet", "root-size-in-bytes": 1,
		"summary": {"operation": "append"}, "first-row-id": 0, "added-rows": 1}]`

	for name, call := range calls {
		for _, mode := range []string{"all", "refs"} {
			t.Run(name+" "+mode, func(t *testing.T) {
				props := iceberg.Properties{"snapshot-loading-mode": mode}
				for _, response := range []struct {
					version   int
					snapshots string
				}{{4, "[]"}, {4, v4Snapshot}, {5, "[]"}} {
					cat, requests := formatVersionServer(t, response.version, response.snapshots, props)
					err := call(cat)
					require.ErrorIs(t, err, iceberg.ErrNotImplemented)
					require.ErrorContains(t, err, fmt.Sprintf("format version %d tables through the REST catalog", response.version))
					assert.Len(t, *requests, 1)
					committed := name == "update" || name == "commit"
					assert.Equal(t, committed, errors.Is(err, rest.ErrCommitStateUnknown))
					assert.NotErrorIs(t, err, table.ErrCommitRejected)
				}

				cat, _ := formatVersionServer(t, 3, "[]", props)
				require.NoError(t, call(cat))
			})
		}
	}
}

// A 501 and a refused response match the same errors, but only the second
// means that the server changed something. The message must tell them apart.
func TestNewerFormatVersionErrorSaysWhatTheServerDid(t *testing.T) {
	calls := map[string]struct {
		call    func(*rest.Catalog) error
		applied string
	}{
		"create": {func(cat *rest.Catalog) error {
			_, err := cat.CreateTable(t.Context(), formatVersionIdent, formatVersionSchema)

			return err
		}, "the table was created"},
		"staged create": {func(cat *rest.Catalog) error {
			_, err := cat.CreateTable(t.Context(), formatVersionIdent, formatVersionSchema,
				catalog.WithStagedUpdates(table.NewSetPropertiesUpdate(iceberg.Properties{"k": "v"})))

			return err
		}, ""},
		"register": {func(cat *rest.Catalog) error {
			_, err := cat.RegisterTable(t.Context(), formatVersionIdent, "s3://bucket/t/metadata/v1.json")

			return err
		}, "the table was registered"},
		"rename": {func(cat *rest.Catalog) error {
			_, err := cat.RenameTable(t.Context(), table.Identifier{"db", "old"}, formatVersionIdent)

			return err
		}, "the table was renamed"},
	}

	for name, tc := range calls {
		t.Run(name, func(t *testing.T) {
			cat, _ := formatVersionServer(t, 4, "[]", nil)
			err := tc.call(cat)
			require.ErrorIs(t, err, rest.ErrRESTError)
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
			require.ErrorContains(t, err, "format version 4 tables through the REST catalog")
			if tc.applied == "" {
				assert.NotContains(t, err.Error(), "the table was")
			} else {
				assert.ErrorContains(t, err, tc.applied)
			}

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/v1/config" {
					_, _ = io.WriteString(w, `{"defaults": {}, "overrides": {}, "endpoints": ["`+strings.Join(rest.AllEndpointStrings, `","`)+`"]}`)

					return
				}
				w.WriteHeader(http.StatusNotImplemented)
			}))
			t.Cleanup(srv.Close)
			cat, err = rest.NewCatalog(t.Context(), "rest", srv.URL)
			require.NoError(t, err)

			err = tc.call(cat)
			require.ErrorIs(t, err, rest.ErrRESTError)
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
			assert.NotContains(t, err.Error(), "the table was")
		})
	}
}
