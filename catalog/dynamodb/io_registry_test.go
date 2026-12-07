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

package dynamodb

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/awsconfig"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func tableMetadataServer(t *testing.T, metadataLocation string) *httptest.Server {
	t.Helper()
	itemResp, err := json.Marshal(map[string]any{
		"Item": map[string]map[string]string{
			identifierCol:        {"S": "db.tbl"},
			namespaceCol:         {"S": "db"},
			versionCol:           {"S": "v1"},
			"p.table_type":       {"S": "ICEBERG"},
			metadataLocationProp: {"S": metadataLocation},
		},
	})
	require.NoError(t, err)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		switch r.Header.Get("X-Amz-Target") {
		case "DynamoDB_20120810.DescribeTable":
			_, _ = w.Write([]byte(activeCatalogTable))
		case "DynamoDB_20120810.GetItem":
			_, _ = w.Write(itemResp)
		default:
			assert.Failf(t, "unexpected DynamoDB target", "target=%s", r.Header.Get("X-Amz-Target"))
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)

	return server
}

// Regression test for issue 2718: NewCatalog accepts WithIORegistry alongside
// WithClientOptions (ignoring nil options), uses only the supplied registry for
// table FileIO lookups, and shares the registry so later Register and Unregister
// calls apply.
func TestDynamoDBLoadTableWithScopedIORegistry(t *testing.T) {
	const scheme = "dynamodb-unit-private-registry"
	const metadataLocation = scheme + "://bucket/table/metadata.json"

	registry := &iceio.Registry{}
	fs := iceio.NewMemFS()
	require.NoError(t, registry.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
		return fs, nil
	}))
	contents, err := os.ReadFile("../../table/testdata/TableMetadataV2Valid.json")
	require.NoError(t, err)
	require.NoError(t, fs.WriteFile(t.Context(), metadataLocation, contents))

	server := tableMetadataServer(t, metadataLocation)
	cfg := aws.Config{Region: "us-east-1", Credentials: aws.AnonymousCredentials{}}
	cat, err := NewCatalog(
		t.Context(),
		"isolated",
		cfg,
		iceberg.Properties{"warehouse": scheme + "://bucket/wh"},
		nil,
		WithClientOptions(func(o *sdk.Options) { o.BaseEndpoint = aws.String(server.URL) }),
		WithIORegistry(registry),
		nil,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cat.Close()) })
	require.Same(t, registry, cat.ioRegistry)

	tbl, err := cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
	require.NoError(t, err)
	loaded, err := tbl.FS(t.Context())
	require.NoError(t, err)
	require.Same(t, fs, loaded)

	_, err = iceio.LoadFS(t.Context(), nil, metadataLocation)
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)

	// The catalog shares the registry rather than copying it, matching the
	// other built-in catalogs' WithIORegistry contract.
	registry.Unregister(scheme)
	_, err = tbl.FS(t.Context())
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
	_, err = cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)

	replacementFS := iceio.NewMemFS()
	require.NoError(t, replacementFS.WriteFile(t.Context(), metadataLocation, contents))
	require.NoError(t, registry.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
		return replacementFS, nil
	}))
	reloaded, err := cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
	require.NoError(t, err)
	reloadedFS, err := reloaded.FS(t.Context())
	require.NoError(t, err)
	require.Same(t, replacementFS, reloadedFS)
}

// Regression test for issue 2718: omitting WithIORegistry or passing nil keeps
// the process-wide default registry, while an empty non-nil registry does not
// fall back to global schemes.
func TestDynamoDBCatalogDefaultAndEmptyIORegistry(t *testing.T) {
	contents, err := os.ReadFile("../../table/testdata/TableMetadataV2Valid.json")
	require.NoError(t, err)
	metadataPath := filepath.Join(t.TempDir(), "v1.metadata.json")
	require.NoError(t, os.WriteFile(metadataPath, contents, 0o600))
	metadataLocation := (&url.URL{Scheme: "file", Path: filepath.ToSlash(metadataPath)}).String()

	server := tableMetadataServer(t, metadataLocation)
	cfg := aws.Config{Region: "us-east-1", Credentials: aws.AnonymousCredentials{}}
	props := iceberg.Properties{"warehouse": "file://" + filepath.ToSlash(t.TempDir()), EndpointKey: server.URL}

	t.Run("omitted uses global default", func(t *testing.T) {
		cat, err := NewCatalog(t.Context(), "default", cfg, props)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })
		require.Nil(t, cat.ioRegistry)

		tbl, err := cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
		require.NoError(t, err)
		loaded, err := tbl.FS(t.Context())
		require.NoError(t, err)
		require.IsType(t, iceio.LocalFS{}, loaded)
	})

	t.Run("nil uses global default", func(t *testing.T) {
		cat, err := NewCatalog(t.Context(), "nil-reg", cfg, props, WithIORegistry(nil))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })
		require.Nil(t, cat.ioRegistry)

		tbl, err := cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
		require.NoError(t, err)
		loaded, err := tbl.FS(t.Context())
		require.NoError(t, err)
		require.IsType(t, iceio.LocalFS{}, loaded)
	})

	t.Run("later nil overrides earlier registry", func(t *testing.T) {
		cat, err := NewCatalog(t.Context(), "reset", cfg, props, WithIORegistry(&iceio.Registry{}), WithIORegistry(nil))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })
		require.Nil(t, cat.ioRegistry)

		tbl, err := cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
		require.NoError(t, err)
		loaded, err := tbl.FS(t.Context())
		require.NoError(t, err)
		require.IsType(t, iceio.LocalFS{}, loaded)
	})

	t.Run("empty non-nil registry rejects global file scheme", func(t *testing.T) {
		cat, err := NewCatalog(t.Context(), "empty", cfg, props, WithIORegistry(&iceio.Registry{}))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })

		_, err = cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
		require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
	})
}

// Regression test for issue 2718: separate DynamoDB catalogs built with
// NewCatalog and distinct scoped registries stay isolated even when they use
// the same URI scheme.
func TestDynamoDBCatalogsWithSameSchemeStayIsolated(t *testing.T) {
	const scheme = "dynamodb-shared-scheme"
	const metadataLocation = scheme + "://bucket/table/metadata.json"
	contents, err := os.ReadFile("../../table/testdata/TableMetadataV2Valid.json")
	require.NoError(t, err)

	server := tableMetadataServer(t, metadataLocation)
	cfg := aws.Config{Region: "us-east-1", Credentials: aws.AnonymousCredentials{}}
	props := iceberg.Properties{"warehouse": scheme + "://bucket/wh"}

	filesystems := []*iceio.MemFS{iceio.NewMemFS(), iceio.NewMemFS()}
	catalogs := make([]*Catalog, len(filesystems))
	for i, fs := range filesystems {
		registry := &iceio.Registry{}
		require.NoError(t, registry.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
			return fs, nil
		}))
		require.NoError(t, fs.WriteFile(t.Context(), metadataLocation, contents))

		cat, err := NewCatalog(
			t.Context(),
			"isolated",
			cfg,
			props,
			WithClientOptions(func(o *sdk.Options) { o.BaseEndpoint = aws.String(server.URL) }),
			WithIORegistry(registry),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })
		catalogs[i] = cat
	}

	// Load after both catalogs exist to confirm each keeps its own factory.
	for i, cat := range catalogs {
		tbl, err := cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
		require.NoError(t, err)
		loaded, err := tbl.FS(t.Context())
		require.NoError(t, err)
		require.Same(t, filesystems[i], loaded)
		require.NotSame(t, filesystems[1-i], loaded)
	}
}

// Regression test for issue 2718: catalog.Load binds catalog.WithIORegistry on the DynamoDB catalog.
func TestDynamoDBLoaderUsesScopedIORegistry(t *testing.T) {
	server, hits := describeTableServer(t)
	registry := &iceio.Registry{}
	cfg := aws.Config{Region: "us-east-1", Credentials: aws.AnonymousCredentials{}}
	ctx := awsconfig.NewContext(t.Context(), &cfg)

	loaded, err := catalog.Load(ctx, "loader", iceberg.Properties{
		"type":      "dynamodb",
		"warehouse": "s3://bucket/wh",
		EndpointKey: server.URL,
	}, catalog.WithIORegistry(registry))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, loaded.Close()) })
	require.Positive(t, hits.Load())
	require.Same(t, registry, loaded.(*Catalog).ioRegistry)
}
