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
	"fmt"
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
	_ "github.com/apache/iceberg-go/io/gocloud/s3"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/maintenance"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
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

// Direct NewCatalog shares a scoped FileIO registry alongside WithClientOptions.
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
		WithClientOptions(func(o *sdk.Options) { o.BaseEndpoint = aws.String(server.URL) }),
		WithIORegistry(registry),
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

// Nil or omitted registries use the global default; an empty registry stays isolated.
func TestDynamoDBCatalogDefaultAndEmptyIORegistry(t *testing.T) {
	contents, err := os.ReadFile("../../table/testdata/TableMetadataV2Valid.json")
	require.NoError(t, err)
	metadataPath := filepath.Join(t.TempDir(), "v1.metadata.json")
	require.NoError(t, os.WriteFile(metadataPath, contents, 0o600))
	metadataLocation := (&url.URL{Scheme: "file", Path: filepath.ToSlash(metadataPath)}).String()

	server := tableMetadataServer(t, metadataLocation)
	cfg := aws.Config{Region: "us-east-1", Credentials: aws.AnonymousCredentials{}}
	props := iceberg.Properties{"warehouse": "file://" + filepath.ToSlash(t.TempDir()), EndpointKey: server.URL}

	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{name: "omitted uses global default"},
		{name: "nil uses global default", opts: []Option{WithIORegistry(nil)}},
		{name: "later nil overrides earlier registry", opts: []Option{WithIORegistry(&iceio.Registry{}), WithIORegistry(nil)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cat, err := NewCatalog(t.Context(), "default", cfg, props, tc.opts...)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, cat.Close()) })
			require.Nil(t, cat.ioRegistry)

			tbl, err := cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
			require.NoError(t, err)
			loaded, err := tbl.FS(t.Context())
			require.NoError(t, err)
			require.IsType(t, iceio.LocalFS{}, loaded)
		})
	}

	t.Run("empty non-nil registry rejects global file scheme", func(t *testing.T) {
		cat, err := NewCatalog(t.Context(), "empty", cfg, props, WithIORegistry(&iceio.Registry{}))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })

		_, err = cat.LoadTable(t.Context(), table.Identifier{"db", "tbl"})
		require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
	})
}

// Separate NewCatalog instances keep distinct factories for the same URI scheme.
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

// catalog.Load forwards catalog.WithIORegistry through the DynamoDB registrar.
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

// Failed catalog.Load returns an untyped nil catalog interface rather than a typed-nil *Catalog.
func TestDynamoDBLoaderReturnsNilOnError(t *testing.T) {
	cfg := aws.Config{Region: "us-east-1", Credentials: aws.AnonymousCredentials{}}
	ctx := awsconfig.NewContext(t.Context(), &cfg)

	for _, tc := range []struct {
		name string
		opts []catalog.LoadOption
	}{
		{name: "default registry"},
		{name: "scoped registry", opts: []catalog.LoadOption{catalog.WithIORegistry(&iceio.Registry{})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loaded, err := catalog.Load(ctx, "loader", iceberg.Properties{
				"type":      "dynamodb",
				"warehouse": "",
			}, tc.opts...)
			require.ErrorContains(t, err, "requires a warehouse")
			// Use == nil directly; testify's require.Nil treats a typed-nil *Catalog as nil.
			require.Truef(t, loaded == nil, "expected untyped nil catalog interface, got %T", loaded)
		})
	}
}

func TestDynamoDBOrphanCleanupRejectsBaseEndpointChange(t *testing.T) {
	t.Setenv("AWS_S3_ENDPOINT", "")
	ctx := t.Context()
	const (
		bucketName       = "warehouse"
		tableLoc         = "s3://" + bucketName + "/db/tbl"
		metadataKey      = "db/tbl/metadata/v1.metadata.json"
		metadataLocation = "s3://" + bucketName + "/" + metadataKey
		orphanKey        = "db/tbl/data/orphan.parquet"
		orphanLocation   = "s3://" + bucketName + "/" + orphanKey
	)

	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true,
	})
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, tableLoc, nil)
	require.NoError(t, err)
	metaBytes, err := json.Marshal(meta)
	require.NoError(t, err)

	listXML := fmt.Sprintf(
		`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><IsTruncated>false</IsTruncated><Contents><Key>%s</Key><LastModified>2020-01-01T00:00:00.000Z</LastModified><Size>6</Size></Contents></ListBucketResult>`,
		bucketName, orphanKey,
	)
	newMockS3 := func() *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete || (r.Method == http.MethodPost && r.URL.Query().Has("delete")) {
				t.Errorf("unexpected delete: %s %s", r.Method, r.URL.String())
				w.WriteHeader(http.StatusInternalServerError)

				return
			}
			if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
				w.Header().Set("Content-Type", "application/xml")
				_, _ = w.Write([]byte(listXML))

				return
			}
			if r.URL.Path == "/"+bucketName+"/"+metadataKey {
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(metaBytes)

				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(srv.Close)

		return srv
	}

	storeA := newMockS3()
	storeB := newMockS3()
	ddbServer := tableMetadataServer(t, metadataLocation)

	props := iceberg.Properties{
		"warehouse":                    "s3://" + bucketName + "/wh",
		iceio.S3ForceVirtualAddressing: "false",
	}
	newCat := func(s3Endpoint string) *Catalog {
		cfg := aws.Config{
			Region:       "us-east-1",
			Credentials:  credentials.NewStaticCredentialsProvider("AKIA", "SECRET", ""),
			BaseEndpoint: aws.String(s3Endpoint),
		}
		cat, err := NewCatalog(
			ctx,
			"ddb",
			cfg,
			props,
			WithClientOptions(func(o *sdk.Options) { o.BaseEndpoint = aws.String(ddbServer.URL) }),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })

		return cat
	}

	catA := newCat(storeA.URL)
	catB := newCat(storeB.URL)

	tblA, err := catA.LoadTable(ctx, table.Identifier{"db", "tbl"})
	require.NoError(t, err)
	plan, err := maintenance.PlanOrphanFiles(ctx, tblA,
		maintenance.WithCleanupLocation(tableLoc+"/data"),
		maintenance.WithCleanupFilesOlderThan(0),
	)
	require.NoError(t, err)
	require.Equal(t, []string{orphanLocation}, plan.Files())

	tblB, err := catB.LoadTable(ctx, table.Identifier{"db", "tbl"})
	require.NoError(t, err)
	_, err = maintenance.ExecuteOrphanCleanup(ctx, tblB, plan)
	require.ErrorIs(t, err, maintenance.ErrStaleOrphanCleanupPlan)
}
