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
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/metrics"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/maintenance"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

const (
	TestCreds       = "client:secret"
	TestToken       = "some_jwt_token"
	defaultPageSize = 20
)

var (
	TestHeaders = http.Header{
		"X-Client-Version": {"0.14.1"},
		"User-Agent":       {"iceberg-go/unknown (go " + strings.TrimPrefix(runtime.Version(), "go") + ")"},
		"Authorization":    {"Bearer " + TestToken},
	}
	OAuthTestHeaders = http.Header{
		"Content-Type": {"application/x-www-form-urlencoded"},
	}
)

type RestCatalogSuite struct {
	suite.Suite

	srv *httptest.Server
	mux *http.ServeMux

	configVals url.Values
}

func (r *RestCatalogSuite) SetupTest() {
	r.mux = http.NewServeMux()

	r.mux.HandleFunc("/v1/config", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.configVals = req.URL.Query()

		json.NewEncoder(w).Encode(map[string]any{
			"defaults":  map[string]any{},
			"overrides": map[string]any{},
			"endpoints": rest.AllEndpointStrings,
		})
	})

	r.srv = httptest.NewServer(r.mux)
}

func (r *RestCatalogSuite) TearDownTest() {
	r.srv.Close()
	r.srv = nil
	r.mux = nil
	r.configVals = nil
}

func TestRESTRejectsTrailingJSONInGetResponse(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
		_, err := w.Write([]byte(`{"defaults":{},"overrides":{},"endpoints":[]} {}`))
		if !assert.NoError(t, err) {
			return
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	_, err := rest.NewCatalog(context.Background(), "rest", srv.URL, rest.WithOAuthToken(TestToken))
	require.ErrorIs(t, err, rest.ErrRESTError)
	require.ErrorContains(t, err, "multiple JSON values")
}

func TestRESTRejectsTrailingJSONInPostResponse(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
		if !assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"defaults":  map[string]any{},
			"overrides": map[string]any{},
			"endpoints": rest.AllEndpointStrings,
		})) {
			return
		}
	})
	mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, _ *http.Request) {
		_, err := w.Write([]byte(createTableRestExample + `{}`))
		if !assert.NoError(t, err) {
			return
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL, rest.WithOAuthToken(TestToken))
	require.NoError(t, err)
	_, err = cat.CreateTable(context.Background(), catalog.ToIdentifier("fokko", "fokko2"), tableSchemaSimple)
	require.ErrorIs(t, err, rest.ErrRESTError)
	require.ErrorContains(t, err, "multiple JSON values")
}

func (r *RestCatalogSuite) TestToken200() {
	const scope = "myscope"
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		r.Equal(req.Header.Get("Content-Type"), "application/x-www-form-urlencoded")

		if !r.NoError(req.ParseForm()) {
			return
		}
		values := req.PostForm
		r.Equal(values.Get("grant_type"), "client_credentials")
		r.Equal(values.Get("client_id"), "client")
		r.Equal(values.Get("client_secret"), "secret")
		r.Equal(values.Get("scope"), scope)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token":      TestToken,
			"token_type":        "Bearer",
			"expires_in":        86400,
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithWarehouseLocation("s3://some-bucket"),
		rest.WithCredential(TestCreds),
		rest.WithScope(scope))
	r.Require().NoError(err)

	r.NotNil(cat)
	r.Equal(r.configVals.Get("warehouse"), "s3://some-bucket")
}

func (r *RestCatalogSuite) TestLoadRegisteredCatalog() {
	ctx := context.Background()
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		r.Equal(req.Header.Get("Content-Type"), "application/x-www-form-urlencoded")

		if !r.NoError(req.ParseForm()) {
			return
		}
		values := req.PostForm
		r.Equal(values.Get("grant_type"), "client_credentials")
		r.Equal(values.Get("client_id"), "client")
		r.Equal(values.Get("client_secret"), "secret")
		r.Equal(values.Get("scope"), "catalog")

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token":      TestToken,
			"token_type":        "Bearer",
			"expires_in":        86400,
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})

	cat, err := catalog.Load(ctx, "restful", iceberg.Properties{
		"uri":        r.srv.URL,
		"warehouse":  "s3://some-bucket",
		"credential": TestCreds,
	})
	r.NoError(err)

	r.NotNil(cat)
	r.Equal(r.configVals.Get("warehouse"), "s3://some-bucket")
}

func (r *RestCatalogSuite) TestToken400() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		r.Equal(req.Header.Get("Content-Type"), "application/x-www-form-urlencoded")

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)

		json.NewEncoder(w).Encode(map[string]any{
			"error":             "invalid_client",
			"error_description": "credentials for key invalid_key do not match",
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithCredential(TestCreds))
	r.Nil(cat)

	r.ErrorIs(err, rest.ErrRESTError)
	r.ErrorIs(err, rest.ErrOAuthError)
	r.ErrorContains(err, "invalid_client: credentials for key invalid_key do not match")
}

func (r *RestCatalogSuite) TestToken200AuthUrl() {
	r.mux.HandleFunc("/auth-token-url", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		r.Equal(req.Header.Get("Content-Type"), "application/x-www-form-urlencoded")

		if !r.NoError(req.ParseForm()) {
			return
		}
		values := req.PostForm
		r.Equal(values.Get("grant_type"), "client_credentials")
		r.Equal(values.Get("client_id"), "client")
		r.Equal(values.Get("client_secret"), "secret")
		r.Equal(values.Get("scope"), "catalog")

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token":      TestToken,
			"token_type":        "Bearer",
			"expires_in":        86400,
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})

	authUri, err := url.Parse(r.srv.URL)
	r.Require().NoError(err)
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithWarehouseLocation("s3://some-bucket"),
		rest.WithCredential(TestCreds), rest.WithAuthURI(authUri.JoinPath("auth-token-url")))

	r.Require().NoError(err)

	r.NotNil(cat)
	r.Equal(r.configVals.Get("warehouse"), "s3://some-bucket")
}

func (r *RestCatalogSuite) TestToken401() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		r.Equal(req.Header.Get("Content-Type"), "application/x-www-form-urlencoded")

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)

		json.NewEncoder(w).Encode(map[string]any{
			"error":             "invalid_client",
			"error_description": "credentials for key invalid_key do not match",
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithCredential(TestCreds))
	r.Nil(cat)

	r.ErrorIs(err, rest.ErrRESTError)
	r.ErrorIs(err, rest.ErrOAuthError)
	r.ErrorContains(err, "invalid_client: credentials for key invalid_key do not match")
}

func (r *RestCatalogSuite) TestTokenContentTypeDuplicated() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		values := req.Header.Values("Content-Type")
		r.Equal([]string{"application/x-www-form-urlencoded"}, values)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token":      TestToken,
			"token_type":        "Bearer",
			"expires_in":        86400,
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithCredential(TestCreds))
	r.Require().NoError(err)
	r.NotNil(cat)
}

func (r *RestCatalogSuite) TestWithHeaders() {
	namespace := "examples"
	customHeaders := map[string]string{
		"X-Custom-Header": "custom-value",
		"Another-Header":  "another-value",
	}

	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		// Check for standard headers
		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		// Check for custom headers
		for k, v := range customHeaders {
			r.Equal(v, req.Header.Get(k))
		}

		json.NewEncoder(w).Encode(map[string]any{
			"identifiers": []any{},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken),
		rest.WithHeaders(customHeaders))
	r.Require().NoError(err)

	iter := cat.ListTables(context.Background(), catalog.ToIdentifier(namespace))
	for _, err := range iter {
		r.Require().NoError(err)
	}
}

func (r *RestCatalogSuite) TestAdditionalPropsHeaderPrefix() {
	// Properties prefixed with "header." should be applied as HTTP headers on
	// every request, including the initial /v1/config call (needed for e.g.
	// Google BigLake which requires x-goog-user-project on the config call).
	namespace := "examples"
	customHeaderValue := "my-project"

	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.Equal(customHeaderValue, req.Header.Get("x-goog-user-project"))
		json.NewEncoder(w).Encode(map[string]any{"identifiers": []any{}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken),
		rest.WithAdditionalProps(iceberg.Properties{
			"header.x-goog-user-project": customHeaderValue,
		}))
	r.Require().NoError(err)

	iter := cat.ListTables(context.Background(), catalog.ToIdentifier(namespace))
	for _, err := range iter {
		r.Require().NoError(err)
	}
}

func (r *RestCatalogSuite) TestWithHeadersOnOAuthRoute() {
	customHeaders := map[string]string{
		"X-Custom-Header": "custom-value",
		"Another-Header":  "another-value",
	}

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		// Check that custom headers are present on the OAuth token request
		for k, v := range customHeaders {
			r.Equal(v, req.Header.Get(k))
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token":      TestToken,
			"token_type":        "Bearer",
			"expires_in":        86400,
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds),
		rest.WithHeaders(customHeaders))
	r.Require().NoError(err)

	r.NotNil(cat)
}

func (r *RestCatalogSuite) TestWithHeadersOnAuthURLRoute() {
	customHeaders := map[string]string{
		"X-Custom-Header": "custom-value",
		"Another-Header":  "another-value",
	}

	r.mux.HandleFunc("/custom-auth-url", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		// Check that custom headers are present on the custom auth URL request
		for k, v := range customHeaders {
			r.Equal(v, req.Header.Get(k))
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token":      TestToken,
			"token_type":        "Bearer",
			"expires_in":        86400,
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})

	authUri, err := url.Parse(r.srv.URL)
	r.Require().NoError(err)

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds),
		rest.WithHeaders(customHeaders),
		rest.WithAuthURI(authUri.JoinPath("custom-auth-url")))
	r.Require().NoError(err)

	r.NotNil(cat)
}

func (r *RestCatalogSuite) TestListTables200() {
	namespace := "examples"
	customPageSize := 100
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}
		pageToken := req.URL.Query().Get("pageToken")
		pageSize := req.URL.Query().Get("pageSize")
		r.Equal("", pageToken)
		r.Equal(strconv.Itoa(customPageSize), pageSize)
		json.NewEncoder(w).Encode(map[string]any{
			"identifiers": []any{
				map[string]any{
					"namespace": []string{namespace},
					"name":      "fooshare",
				},
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	ctx := cat.SetPageSize(context.Background(), customPageSize)

	var lastErr error
	tbls := make([]table.Identifier, 0)

	iter := cat.ListTables(ctx, catalog.ToIdentifier(namespace))

	for tbl, err := range iter {
		tbls = append(tbls, tbl)
		if err != nil {
			lastErr = err
			r.FailNow("unexpected error:", err)
		}
	}
	r.Require().NoError(lastErr)
	r.Equal([]table.Identifier{{"examples", "fooshare"}}, tbls)
}

func (r *RestCatalogSuite) TestListTablesPrefixed200() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)

		r.Equal(req.Header.Get("Content-Type"), "application/x-www-form-urlencoded")

		if !r.NoError(req.ParseForm()) {
			return
		}
		values := req.PostForm
		r.Equal(values.Get("grant_type"), "client_credentials")
		r.Equal(values.Get("client_id"), "client")
		r.Equal(values.Get("client_secret"), "secret")
		r.Equal(values.Get("scope"), "catalog")

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token":      TestToken,
			"token_type":        "Bearer",
			"expires_in":        86400,
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})

	namespace := "examples"
	r.mux.HandleFunc("/v1/prefix/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}
		pageToken := req.URL.Query().Get("pageToken")
		pageSize := req.URL.Query().Get("pageSize")
		r.Equal("", pageToken)
		r.Equal(strconv.Itoa(defaultPageSize), pageSize)

		json.NewEncoder(w).Encode(map[string]any{
			"identifiers": []any{
				map[string]any{
					"namespace": []string{namespace},
					"name":      "fooshare",
				},
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithPrefix("prefix"),
		rest.WithWarehouseLocation("s3://some-bucket"),
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	r.NotNil(cat)
	r.Equal(r.configVals.Get("warehouse"), "s3://some-bucket")

	var lastErr error
	tbls := make([]table.Identifier, 0)

	iter := cat.ListTables(context.Background(), catalog.ToIdentifier(namespace))

	for tbl, err := range iter {
		tbls = append(tbls, tbl)
		if err != nil {
			lastErr = err
			r.FailNow("unexpected error:", err)
		}
	}
	r.Require().NoError(lastErr)
	r.Equal([]table.Identifier{{"examples", "fooshare"}}, tbls)
}

func (r *RestCatalogSuite) TestListTablesPagination() {
	defaultPageSize := 20
	namespace := "accounting"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		pageToken := req.URL.Query().Get("pageToken")
		pageSize := req.URL.Query().Get("pageSize")
		r.Equal(strconv.Itoa(defaultPageSize), pageSize)

		var response map[string]any
		switch pageToken {
		case "":
			response = map[string]any{
				"identifiers": []any{
					map[string]any{
						"namespace": []string{namespace},
						"name":      "paid1",
					},
					map[string]any{
						"namespace": []string{namespace},
						"name":      "paid2",
					},
				},
				"next-page-token": "token1",
			}
		case "token1":
			r.Equal("token1", pageToken)
			response = map[string]any{
				"identifiers": []any{
					map[string]any{
						"namespace": []string{namespace},
						"name":      "pending1",
					},
					map[string]any{
						"namespace": []string{namespace},
						"name":      "pending2",
					},
				},
				"next-page-token": "token2",
			}
		default:
			r.Equal("token2", pageToken)
			response = map[string]any{
				"identifiers": []any{
					map[string]any{
						"namespace": []string{namespace},
						"name":      "owned",
					},
				},
			}
		}

		json.NewEncoder(w).Encode(response)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	var lastErr error
	tbls := make([]table.Identifier, 0)
	iter := cat.ListTables(context.Background(), catalog.ToIdentifier(namespace))
	for tbl, err := range iter {
		tbls = append(tbls, tbl)
		if err != nil {
			lastErr = err
			r.FailNow("unexpected error:", err)
		}
	}

	r.Equal([]table.Identifier{
		{"accounting", "paid1"},
		{"accounting", "paid2"},
		{"accounting", "pending1"},
		{"accounting", "pending2"},
		{"accounting", "owned"},
	}, tbls)
	r.Require().NoError(lastErr)
}

func (r *RestCatalogSuite) TestListTablesPaginationCycle() {
	const namespace = "accounting"
	requestCount := 0
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		requestCount++
		if requestCount > 3 {
			r.Fail("pagination continued after a repeated token")
			http.Error(w, "unexpected request", http.StatusInternalServerError)

			return
		}

		var name, nextPageToken string
		switch req.URL.Query().Get("pageToken") {
		case "":
			name, nextPageToken = "first", "token-a"
		case "token-a":
			name, nextPageToken = "second", "token-b"
		case "token-b":
			name, nextPageToken = "third", "token-a"
		default:
			r.Fail("unexpected page token")
			http.Error(w, "unexpected page token", http.StatusBadRequest)

			return
		}

		json.NewEncoder(w).Encode(map[string]any{
			"identifiers": []any{map[string]any{
				"namespace": []string{namespace},
				"name":      name,
			}},
			"next-page-token": nextPageToken,
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	var identifiers []table.Identifier
	var paginationErr error
	for identifier, err := range cat.ListTables(context.Background(), catalog.ToIdentifier(namespace)) {
		if err != nil {
			paginationErr = err

			break
		}
		identifiers = append(identifiers, identifier)
	}

	r.ErrorIs(paginationErr, rest.ErrRESTError)
	r.ErrorContains(paginationErr, "pagination cycle: repeated page token")
	r.Equal(3, requestCount)
	r.Equal([]table.Identifier{
		{"accounting", "first"},
		{"accounting", "second"},
		{"accounting", "third"},
	}, identifiers)
}

func (r *RestCatalogSuite) TestListTablesPaginationErrorOnSubsequentPage() {
	namespace := "accounting"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		pageToken := req.URL.Query().Get("pageToken")

		// First page succeeds
		if pageToken == "" {
			json.NewEncoder(w).Encode(map[string]any{
				"identifiers": []any{
					map[string]any{
						"namespace": []string{namespace},
						"name":      "paid1",
					},
					map[string]any{
						"namespace": []string{namespace},
						"name":      "paid2",
					},
				},
				"next-page-token": "token1",
			})

			return
		}

		// Second page fails with an error
		if pageToken == "token1" {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]any{
					"message": "Token expired or invalid",
					"type":    "NoSuchPageTokenException",
					"code":    404,
				},
			})

			return
		}

		r.Fail("unexpected page token:", pageToken)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	tbls := make([]table.Identifier, 0)
	var lastErr error
	iter := cat.ListTables(context.Background(), catalog.ToIdentifier(namespace))
	for tbl, err := range iter {
		if err != nil {
			lastErr = err

			break
		}
		tbls = append(tbls, tbl)
	}

	// Check that we got the views from the first page
	r.Equal([]table.Identifier{
		{"accounting", "paid1"},
		{"accounting", "paid2"},
	}, tbls)

	// Check that we got the error from the second page
	r.Error(lastErr)
	r.ErrorContains(lastErr, "Token expired or invalid")
}

func (r *RestCatalogSuite) TestListTables404() {
	namespace := "examples"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		pageToken := req.URL.Query().Get("pageToken")
		pageSize := req.URL.Query().Get("pageSize")
		r.Equal("", pageToken)
		r.Equal(strconv.Itoa(defaultPageSize), pageSize)
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Namespace does not exist: personal in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
				"type":    "NoSuchNamespaceException",
				"code":    404,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	var lastErr error
	tbls := make([]table.Identifier, 0)

	iter := cat.ListTables(context.Background(), catalog.ToIdentifier(namespace))

	for tbl, err := range iter {
		tbls = append(tbls, tbl)
		if err != nil {
			lastErr = err
		}
	}
	r.ErrorIs(lastErr, catalog.ErrNoSuchNamespace)
	r.ErrorContains(lastErr, "Namespace does not exist")
}

func (r *RestCatalogSuite) TestListNamespaces200() {
	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		json.NewEncoder(w).Encode(map[string]any{
			"namespaces": []table.Identifier{
				{"default"}, {"examples"}, {"fokko"}, {"system"},
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	results, err := cat.ListNamespaces(context.Background(), nil)
	r.Require().NoError(err)

	r.Equal([]table.Identifier{{"default"}, {"examples"}, {"fokko"}, {"system"}}, results)
}

func (r *RestCatalogSuite) TestListNamespaceWithParent200() {
	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		if !r.Equal("accounting", req.URL.Query().Get("parent")) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		json.NewEncoder(w).Encode(map[string]any{
			"namespaces": []table.Identifier{
				{"accounting", "tax"},
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	results, err := cat.ListNamespaces(context.Background(), catalog.ToIdentifier("accounting"))
	r.Require().NoError(err)

	r.Equal([]table.Identifier{{"accounting", "tax"}}, results)
}

func (r *RestCatalogSuite) TestNamespaceOperationsRejectInvalidComponents() {
	requestCount := 0
	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		requestCount++
	})
	r.mux.HandleFunc("/v1/namespaces/", func(w http.ResponseWriter, req *http.Request) {
		requestCount++
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	for _, namespace := range []table.Identifier{
		{"bad\x00name"},
		{"a\x1fb"},
	} {
		r.ErrorIs(cat.CreateNamespace(context.Background(), namespace, nil), catalog.ErrNoSuchNamespace)
		r.ErrorIs(cat.DropNamespace(context.Background(), namespace), catalog.ErrNoSuchNamespace)
		_, err = cat.LoadNamespaceProperties(context.Background(), namespace)
		r.ErrorIs(err, catalog.ErrNoSuchNamespace)
		_, err = cat.UpdateNamespaceProperties(context.Background(), namespace, nil, nil)
		r.ErrorIs(err, catalog.ErrNoSuchNamespace)
		_, err = cat.CheckNamespaceExists(context.Background(), namespace)
		r.ErrorIs(err, catalog.ErrNoSuchNamespace)
		_, err = cat.ListNamespaces(context.Background(), namespace)
		r.ErrorIs(err, catalog.ErrNoSuchNamespace)

		for _, err := range cat.ListTables(context.Background(), namespace) {
			r.ErrorIs(err, catalog.ErrNoSuchNamespace)
		}
		for _, err := range cat.ListViews(context.Background(), namespace) {
			r.ErrorIs(err, catalog.ErrNoSuchNamespace)
		}
		for _, err := range cat.ListFunctions(context.Background(), namespace) {
			r.ErrorIs(err, catalog.ErrNoSuchNamespace)
		}
	}

	r.Zero(requestCount)
}

func (r *RestCatalogSuite) TestListNamespaces400() {
	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Namespace does not exist: personal in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
				"type":    "NoSuchNamespaceException",
				"code":    404,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.ListNamespaces(context.Background(), catalog.ToIdentifier("accounting"))
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.ErrorContains(err, "Namespace does not exist: personal in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e")
}

func (r *RestCatalogSuite) TestListNamespacesPagination() {
	// Track the number of requests and page tokens received
	requestCount := 0

	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		pageToken := req.URL.Query().Get("pageToken")
		requestCount++

		switch requestCount {
		case 1:
			// First request - no pageToken expected
			r.Empty(pageToken)
			json.NewEncoder(w).Encode(map[string]any{
				"namespaces":      []table.Identifier{{"ns1"}, {"ns2"}},
				"next-page-token": "token1",
			})
		case 2:
			// Second request - expect token1
			r.Equal("token1", pageToken)
			json.NewEncoder(w).Encode(map[string]any{
				"namespaces":      []table.Identifier{{"ns3"}, {"ns4"}},
				"next-page-token": "token2",
			})
		case 3:
			// Third request - expect token2, no next token (last page)
			r.Equal("token2", pageToken)
			json.NewEncoder(w).Encode(map[string]any{
				"namespaces": []table.Identifier{{"ns5"}},
			})
		default:
			r.Fail("unexpected request count: %d", requestCount)
		}
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	results, err := cat.ListNamespaces(context.Background(), nil)
	r.Require().NoError(err)

	// Verify all namespaces from all pages are returned
	r.Equal([]table.Identifier{{"ns1"}, {"ns2"}, {"ns3"}, {"ns4"}, {"ns5"}}, results)
	// Verify 3 requests were made (3 pages)
	r.Equal(3, requestCount)
}

func (r *RestCatalogSuite) TestCreateNamespace200() {
	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}
		if !r.Equal("application/json", req.Header.Get("Content-Type")) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		defer req.Body.Close()
		dec := json.NewDecoder(req.Body)
		body := struct {
			Namespace table.Identifier   `json:"namespace"`
			Props     iceberg.Properties `json:"properties"`
		}{}

		if !r.NoError(dec.Decode(&body)) {
			return
		}
		r.Equal(table.Identifier{"leden"}, body.Namespace)
		r.Empty(body.Props)

		json.NewEncoder(w).Encode(map[string]any{
			"namespace": []string{"leden"}, "properties": map[string]any{},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	r.Require().NoError(cat.CreateNamespace(context.Background(), catalog.ToIdentifier("leden"), nil))
}

func (r *RestCatalogSuite) TestCheckNamespaceExists204() {
	r.mux.HandleFunc("/v1/namespaces/leden", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodHead, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}
		w.WriteHeader(http.StatusNoContent)
	})
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	exists, err := cat.CheckNamespaceExists(context.Background(), catalog.ToIdentifier("leden"))
	r.Require().NoError(err)
	r.Require().True(exists)
}

func (r *RestCatalogSuite) TestCheckNamespaceExists404() {
	r.mux.HandleFunc("/v1/namespaces/noneexistent", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodHead, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		err := json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "The given namespace does not exist",
				"type":    "NoSuchNamespaceException",
				"code":    404,
			},
		})
		if err != nil {
			return
		}
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	exists, err := cat.CheckNamespaceExists(context.Background(), catalog.ToIdentifier("noneexistent"))
	r.Require().NoError(err)
	r.False(exists)
}

func (r *RestCatalogSuite) TestCreateNamespaceWithProps200() {
	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}
		if !r.Equal("application/json", req.Header.Get("Content-Type")) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		defer req.Body.Close()
		dec := json.NewDecoder(req.Body)
		body := struct {
			Namespace table.Identifier   `json:"namespace"`
			Props     iceberg.Properties `json:"properties"`
		}{}

		if !r.NoError(dec.Decode(&body)) {
			return
		}
		r.Equal(table.Identifier{"leden"}, body.Namespace)
		r.Equal(iceberg.Properties{"foo": "bar", "super": "duper"}, body.Props)

		json.NewEncoder(w).Encode(map[string]any{
			"namespace": []string{"leden"}, "properties": body.Props,
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	r.Require().NoError(cat.CreateNamespace(context.Background(), catalog.ToIdentifier("leden"), iceberg.Properties{"foo": "bar", "super": "duper"}))
}

func (r *RestCatalogSuite) TestCreateNamespace409() {
	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}
		if !r.Equal("application/json", req.Header.Get("Content-Type")) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		defer req.Body.Close()
		dec := json.NewDecoder(req.Body)
		body := struct {
			Namespace table.Identifier   `json:"namespace"`
			Props     iceberg.Properties `json:"properties"`
		}{}

		if !r.NoError(dec.Decode(&body)) {
			return
		}
		r.Equal(table.Identifier{"fokko"}, body.Namespace)
		r.Empty(body.Props)

		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Namespace already exists: fokko in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
				"type":    "AlreadyExistsException",
				"code":    409,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.CreateNamespace(context.Background(), catalog.ToIdentifier("fokko"), nil)
	r.ErrorIs(err, catalog.ErrNamespaceAlreadyExists)
	r.ErrorContains(err, "fokko in warehouse")
}

func (r *RestCatalogSuite) TestDropNamespace204() {
	r.mux.HandleFunc("/v1/namespaces/examples", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodDelete, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNoContent)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	r.NoError(cat.DropNamespace(context.Background(), catalog.ToIdentifier("examples")))
}

func (r *RestCatalogSuite) TestDropNamespace404() {
	r.mux.HandleFunc("/v1/namespaces/examples", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodDelete, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Namespace does not exist: examples in warehouse",
				"type":    "NoSuchNamespaceException",
				"code":    404,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.DropNamespace(context.Background(), catalog.ToIdentifier("examples"))
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.ErrorContains(err, "examples in warehouse")
}

func (r *RestCatalogSuite) TestDropNamespace409() {
	r.mux.HandleFunc("/v1/namespaces/examples", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodDelete, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Namespace examples is not empty. Contains 1 table(s).",
				"type":    "NamespaceNotEmptyException",
				"code":    409,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.DropNamespace(context.Background(), catalog.ToIdentifier("examples"))
	r.ErrorIs(err, catalog.ErrNamespaceNotEmpty)
	r.ErrorContains(err, "is not empty")
}

func (r *RestCatalogSuite) TestLoadNamespaceProps200() {
	r.mux.HandleFunc("/v1/namespaces/leden", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]any{
			"namespace":  []string{"fokko"},
			"properties": map[string]any{"prop": "yes"},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	props, err := cat.LoadNamespaceProperties(context.Background(), catalog.ToIdentifier("leden"))
	r.Require().NoError(err)
	r.Equal(iceberg.Properties{"prop": "yes"}, props)
}

func (r *RestCatalogSuite) TestLoadNamespaceProps404() {
	r.mux.HandleFunc("/v1/namespaces/leden", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Namespace does not exist: fokko22 in warehouse",
				"type":    "NoSuchNamespaceException",
				"code":    404,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.LoadNamespaceProperties(context.Background(), catalog.ToIdentifier("leden"))
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.ErrorContains(err, "Namespace does not exist: fokko22 in warehouse")
}

func (r *RestCatalogSuite) TestUpdateNamespaceProps200() {
	r.mux.HandleFunc("/v1/namespaces/fokko/properties", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		json.NewEncoder(w).Encode(map[string]any{
			"removed": []string{},
			"updated": []string{"prop"},
			"missing": []string{"abc"},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	summary, err := cat.UpdateNamespaceProperties(context.Background(), table.Identifier([]string{"fokko"}),
		[]string{"abc"}, iceberg.Properties{"prop": "yes"})
	r.Require().NoError(err)

	r.Equal(catalog.PropertiesUpdateSummary{
		Removed: []string{},
		Updated: []string{"prop"},
		Missing: []string{"abc"},
	}, summary)
}

func (r *RestCatalogSuite) TestUpdateNamespaceProps404() {
	r.mux.HandleFunc("/v1/namespaces/fokko/properties", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Namespace does not exist: does_not_exist in warehouse",
				"type":    "NoSuchNamespaceException",
				"code":    404,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.UpdateNamespaceProperties(context.Background(),
		table.Identifier{"fokko"}, []string{"abc"}, iceberg.Properties{"prop": "yes"})
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.ErrorContains(err, "Namespace does not exist: does_not_exist in warehouse")
}

var (
	exampleTableMetadataNoSnapshotV1 = `{
	"format-version": 1,
	"table-uuid": "bf289591-dcc0-4234-ad4f-5c3eed811a29",
	"location": "s3://warehouse/database/table",
	"last-updated-ms": 1657810967051,
	"last-column-id": 3,
	"schema": {
		"type": "struct",
		"schema-id": 0,
		"identifier-field-ids": [2],
		"fields": [
			{"id": 1, "name": "foo", "required": false, "type": "string"},
			{"id": 2, "name": "bar", "required": true, "type": "int"},
			{"id": 3, "name": "baz", "required": false, "type": "boolean"}
		]
	},
	"current-schema-id": 0,
	"schemas": [
		{
			"type": "struct",
			"schema-id": 0,
			"identifier-field-ids": [2],
			"fields": [
				{"id": 1, "name": "foo", "required": false, "type": "string"},
				{"id": 2, "name": "bar", "required": true, "type": "int"},
				{"id": 3, "name": "baz", "required": false, "type": "boolean"}
			]
		}
	],
	"partition-spec": [],
	"default-spec-id": 0,
	"last-partition-id": 999,
	"default-sort-order-id": 0,
	"sort-orders": [{"order-id": 0, "fields": []}],
	"properties": {
		"write.delete.parquet.compression-codec": "zstd",
		"write.metadata.compression-codec": "gzip",
		"write.summary.partition-limit": "100",
		"write.parquet.compression-codec": "zstd"
	},
	"current-snapshot-id": -1,
	"refs": {},
	"snapshots": [],
	"snapshot-log": [],
	"metadata-log": []
}`

	createTableRestExample = fmt.Sprintf(`{
	"metadata-location": "s3://warehouse/database/table/metadata.json",
	"metadata": %s,
	"config": {
		"client.factory": "io.tabular.iceberg.catalog.TabularAwsClientFactory",
		"region": "us-west-2"
	}
}`, exampleTableMetadataNoSnapshotV1)

	tableSchemaSimple = iceberg.NewSchemaWithIdentifiers(1, []int{2},
		iceberg.NestedField{ID: 1, Name: "foo", Type: iceberg.StringType{}, Required: false},
		iceberg.NestedField{ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool, Required: false},
	)
)

func (r *RestCatalogSuite) TestCreateTable200() {
	r.mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Write([]byte(createTableRestExample))
	})

	t := createTableRestExample
	_ = t
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	tbl, err := cat.CreateTable(
		context.Background(),
		catalog.ToIdentifier("fokko", "fokko2"),
		tableSchemaSimple,
	)
	r.Require().NoError(err)

	r.Equal(catalog.ToIdentifier("fokko", "fokko2"), tbl.Identifier())
	r.Equal("s3://warehouse/database/table/metadata.json", tbl.MetadataLocation())
	r.EqualValues(1, tbl.Metadata().FormatVersion())
	r.Equal("bf289591-dcc0-4234-ad4f-5c3eed811a29", tbl.Metadata().TableUUID().String())
	r.EqualValues(1657810967051, tbl.Metadata().LastUpdatedMillis())
	r.Equal(3, tbl.Metadata().LastColumnID())
	r.Zero(tbl.Schema().ID)
	r.Zero(tbl.Metadata().DefaultPartitionSpec())
	r.Equal(999, *tbl.Metadata().LastPartitionSpecID())
	r.Equal(table.UnsortedSortOrder, tbl.SortOrder())
}

func (r *RestCatalogSuite) TestCreateTable409() {
	// Mock the create table endpoint with 409 response
	r.mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusConflict)
		errorResponse := map[string]any{
			"error": map[string]any{
				"message": "Table already exists: fokko.already_exists in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
				"type":    "AlreadyExistsException",
				"code":    409,
			},
		}
		json.NewEncoder(w).Encode(errorResponse)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	// Attempt to create table with properties
	_, err = cat.CreateTable(
		context.Background(),
		catalog.ToIdentifier("fokko", "fokko2"),
		tableSchemaSimple,
		catalog.WithProperties(map[string]string{"owner": "fokko"}),
	)

	// Verify error
	r.Error(err)
	r.Contains(err.Error(), "Table already exists")
	r.ErrorIs(err, catalog.ErrTableAlreadyExists)
}

// TestCreateTableInvalidReporterDoesNotHitServer pins that an invalid
// metrics-reporter-impl fails CreateTable before the create POST is sent, so a
// bad reporter can't turn a table the server already created into a reported
// failure. The reporter is resolved at the top of CreateTable, so the server
// endpoint is never hit.
func (r *RestCatalogSuite) TestCreateTableInvalidReporterDoesNotHitServer() {
	var serverHit bool
	r.mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		serverHit = true
		w.Write([]byte(createTableRestExample))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken),
		rest.WithAdditionalProps(iceberg.Properties{metrics.ReporterImplKey: "does-not-exist"}),
	)
	r.Require().NoError(err)

	_, err = cat.CreateTable(context.Background(), catalog.ToIdentifier("fokko", "fokko2"), tableSchemaSimple)
	r.Require().Error(err)
	r.False(serverHit, "create POST must not be sent when the reporter is invalid")
}

func (r *RestCatalogSuite) TestCreateTableRejectsMultiSourceBuiltInPartitionField() {
	var serverHit bool
	r.mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		serverHit = true
		w.Write([]byte(createTableRestExample))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	spec := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
		SourceIDs: []int{1, 2},
		FieldID:   1000,
		Name:      "id_bucket",
		Transform: iceberg.BucketTransform{NumBuckets: 16},
	})
	_, err = cat.CreateTable(
		context.Background(),
		catalog.ToIdentifier("fokko", "fokko2"),
		tableSchemaSimple,
		catalog.WithPartitionSpec(&spec),
	)

	r.ErrorIs(err, iceberg.ErrInvalidPartitionSpec)
	r.ErrorIs(err, iceberg.ErrInvalidArgument)
	r.False(serverHit, "create POST must not be sent with a built-in transform that has multiple sources")
}

func (r *RestCatalogSuite) TestCreateTableRejectsIncompatiblePartitionSourceType() {
	var serverHit bool
	r.mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		serverHit = true
		w.Write([]byte(createTableRestExample))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	spec := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
		SourceIDs: []int{1},
		FieldID:   1000,
		Name:      "id_day",
		Transform: iceberg.DayTransform{},
	})
	_, err = cat.CreateTable(
		context.Background(),
		catalog.ToIdentifier("fokko", "fokko2"),
		schema,
		catalog.WithPartitionSpec(&spec),
	)

	r.ErrorIs(err, iceberg.ErrInvalidPartitionSpec)
	r.False(serverHit, "create POST must not be sent with an incompatible partition source type")
}

func (r *RestCatalogSuite) TestCreateTableRejectsDuplicatePartitionFieldIDs() {
	var serverHit bool
	r.mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		serverHit = true
		w.Write([]byte(createTableRestExample))
	})

	cat, err := rest.NewCatalog(r.T().Context(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	spec := iceberg.NewPartitionSpecID(1,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "first", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "second", Transform: iceberg.IdentityTransform{}},
	)
	_, err = cat.CreateTable(r.T().Context(), table.Identifier{"fokko", "fokko2"}, tableSchemaSimple,
		catalog.WithPartitionSpec(&spec))
	r.Require().ErrorIs(err, iceberg.ErrInvalidPartitionSpec)
	r.ErrorContains(err, "duplicate field ID")
	r.False(serverHit)
}

func (r *RestCatalogSuite) TestCreateTableStagedInvalidAddSpecDoesNotCreateStagedTable() {
	var createCalled bool
	r.mux.HandleFunc("/v1/namespaces/db/tables", func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost {
			createCalled = true
		}
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "other_id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	badSpec := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
		SourceIDs: []int{1, 2},
		FieldID:   1000,
		Name:      "id_bucket",
		Transform: iceberg.BucketTransform{NumBuckets: 16},
	})

	_, err = cat.CreateTable(context.Background(), table.Identifier{"db", "test_table"}, schema,
		catalog.WithStagedUpdates(table.NewAddPartitionSpecUpdate(&badSpec, false)))
	r.ErrorIs(err, iceberg.ErrInvalidPartitionSpec)
	r.False(createCalled, "the initial create POST must not run when staged updates cannot be encoded")
}

func (r *RestCatalogSuite) TestCreateTableAllowsMultiSourceUnknownTransform() {
	var createCalled bool
	r.mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			return
		}
		createCalled = true
		_, _ = w.Write([]byte(createTableRestExample))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)
	transform, err := iceberg.ParseTransform("custom_two_arg")
	r.Require().NoError(err)
	spec := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
		SourceIDs: []int{1, 2},
		FieldID:   1000,
		Name:      "combined",
		Transform: transform,
	})

	_, err = cat.CreateTable(context.Background(), catalog.ToIdentifier("fokko", "fokko2"), tableSchemaSimple,
		catalog.WithPartitionSpec(&spec))
	r.Require().NoError(err)
	r.True(createCalled, "unknown multi-source transforms should still reach the REST server")
}

// TestServerVendedReporterImplIgnored pins that a metrics-reporter-impl vended by
// the server via /v1/config cannot select — or, with an unregistered name, break
// — the client's reporter. The client configured none, so the op must succeed and
// fall back to the nop reporter; selection is resolved from client props only.
func TestServerVendedReporterImplIgnored(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, req *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{
			"defaults": map[string]any{},
			// A server-vended reporter impl the Go client does not recognize.
			"overrides": map[string]any{metrics.ReporterImplKey: "does-not-exist"},
			"endpoints": rest.AllEndpointStrings,
		})
	})
	mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		w.Write([]byte(createTableRestExample))
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	// Client does NOT configure a reporter.
	cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL, rest.WithOAuthToken(TestToken))
	require.NoError(t, err)

	tbl, err := cat.CreateTable(context.Background(), catalog.ToIdentifier("fokko", "fokko2"), tableSchemaSimple)
	require.NoError(t, err, "an unregistered server-vended reporter must not fail the create")
	assert.IsType(t, metrics.NopReporter{}, tbl.MetricsReporter())
}

func (r *RestCatalogSuite) TestCheckTableExists204() {
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/fokko2", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodHead, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}
		w.WriteHeader(http.StatusNoContent)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	exists, err := cat.CheckTableExists(context.Background(), catalog.ToIdentifier("fokko", "fokko2"))
	r.Require().NoError(err)
	r.True(exists)
}

func (r *RestCatalogSuite) TestCheckTableExists404() {
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/nonexistent", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodHead, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Table not found",
				"type":    "NoSuchTableException",
				"code":    http.StatusNotFound,
			},
		})
	})
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	exists, err := cat.CheckTableExists(context.Background(), catalog.ToIdentifier("fokko", "nonexistent"))
	r.Require().NoError(err)
	r.False(exists)
}

func (r *RestCatalogSuite) TestLoadTable200() {
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/table", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.Empty(req.URL.Query().Get("snapshots"), "LoadTable must not send ?snapshots by default")

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json",
			"metadata": {
				"format-version": 1,
				"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
				"location": "s3://warehouse/database/table",
				"last-updated-ms": 1646787054459,
				"last-column-id": 2,
				"schema": {
					"type": "struct",
					"schema-id": 0,
					"fields": [
						{"id": 1, "name": "id", "required": false, "type": "int"},
						{"id": 2, "name": "data", "required": false, "type": "string"}
					]
				},
				"current-schema-id": 0,
				"schemas": [
					{
						"type": "struct",
						"schema-id": 0,
						"fields": [
							{"id": 1, "name": "id", "required": false, "type": "int"},
							{"id": 2, "name": "data", "required": false, "type": "string"}
						]
					}
				],
				"partition-spec": [],
				"default-spec-id": 0,
				"partition-specs": [{"spec-id": 0, "fields": []}],
				"last-partition-id": 999,
				"default-sort-order-id": 0,
				"sort-orders": [{"order-id": 0, "fields": []}],
				"properties": {"owner": "bryan", "write.metadata.compression-codec": "gzip"},
				"current-snapshot-id": 3497810964824022504,
				"refs": {"main": {"snapshot-id": 3497810964824022504, "type": "branch"}},
				"snapshots": [
					{
						"snapshot-id": 3497810964824022504,
						"timestamp-ms": 1646787054459,
						"summary": {
							"operation": "append",
							"spark.app.id": "local-1646787004168",
							"added-data-files": "1",
							"added-records": "1",
							"added-files-size": "697",
							"changed-partition-count": "1",
							"total-records": "1",
							"total-files-size": "697",
							"total-data-files": "1",
							"total-delete-files": "0",
							"total-position-deletes": "0",
							"total-equality-deletes": "0"
						},
						"manifest-list": "s3://warehouse/database/table/metadata/snap-3497810964824022504-1-c4f68204-666b-4e50-a9df-b10c34bf6b82.avro",
						"schema-id": 0
					}
				],
				"snapshot-log": [{"timestamp-ms": 1646787054459, "snapshot-id": 3497810964824022504}],
				"metadata-log": [
					{
						"timestamp-ms": 1646787031514,
						"metadata-file": "s3://warehouse/database/table/metadata/00000-88484a1c-00e5-4a07-a787-c0e7aeffa805.gz.metadata.json"
					}
				]
			}
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	tbl, err := cat.LoadTable(context.Background(), catalog.ToIdentifier("fokko", "table"))
	r.Require().NoError(err)

	r.Equal(catalog.ToIdentifier("fokko", "table"), tbl.Identifier())
	r.Equal("s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json", tbl.MetadataLocation())
	r.EqualValues(1, tbl.Metadata().FormatVersion())
	r.Equal("b55d9dda-6561-423a-8bfc-787980ce421f", tbl.Metadata().TableUUID().String())
	r.EqualValues(1646787054459, tbl.Metadata().LastUpdatedMillis())
	r.Equal(2, tbl.Metadata().LastColumnID())
	r.Zero(tbl.Schema().ID)
	r.Zero(tbl.Metadata().DefaultPartitionSpec())
	r.Equal(999, *tbl.Metadata().LastPartitionSpecID())
	r.Equal(table.UnsortedSortOrder, tbl.SortOrder())
	r.EqualValues(3497810964824022504, tbl.CurrentSnapshot().SnapshotID)
	zero := 0
	r.True(tbl.SnapshotByName("main").Equals(table.Snapshot{
		SnapshotID:   3497810964824022504,
		TimestampMs:  1646787054459,
		SchemaID:     &zero,
		ManifestList: "s3://warehouse/database/table/metadata/snap-3497810964824022504-1-c4f68204-666b-4e50-a9df-b10c34bf6b82.avro",
		Summary: &table.Summary{
			Operation: table.OpAppend,
			Properties: map[string]string{
				"spark.app.id":            "local-1646787004168",
				"added-data-files":        "1",
				"added-records":           "1",
				"added-files-size":        "697",
				"changed-partition-count": "1",
				"total-records":           "1",
				"total-files-size":        "697",
				"total-data-files":        "1",
				"total-delete-files":      "0",
				"total-position-deletes":  "0",
				"total-equality-deletes":  "0",
			},
		},
	}))

	r.Nil(tbl.Labels(), "no labels in response should surface as nil")
}

func (r *RestCatalogSuite) TestLoadTableLabels() {
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/table", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/database/table/metadata/00001.metadata.json",
			"metadata": {
				"format-version": 1,
				"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
				"location": "s3://warehouse/database/table",
				"last-updated-ms": 1646787054459,
				"last-column-id": 2,
				"schema": {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]},
				"current-schema-id": 0,
				"schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]}],
				"partition-spec": [],
				"default-spec-id": 0,
				"partition-specs": [{"spec-id":0,"fields":[]}],
				"last-partition-id": 999,
				"default-sort-order-id": 0,
				"sort-orders": [{"order-id":0,"fields":[]}],
				"properties": {}
			},
			"config": {},
			"labels": {
				"object-labels": {"owner": "data-eng", "cost-center": "42"},
				"fields": [
					{"field-id": 2, "labels": {"classification": "pii"}},
					{"field-id": 99, "labels": {"classification": "dropped"}}
				]
			}
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	tbl, err := cat.LoadTable(context.Background(), catalog.ToIdentifier("fokko", "table"))
	r.Require().NoError(err)

	labels := tbl.Labels()
	r.Require().NotNil(labels)
	r.False(labels.IsEmpty())
	r.Equal(iceberg.Properties{"owner": "data-eng", "cost-center": "42"}, labels.Object())
	r.Equal(iceberg.Properties{"classification": "pii"}, labels.Field(2))
	r.Equal(iceberg.Properties{"classification": "dropped"}, labels.Field(99)) // dropped column still resolvable
	r.Nil(labels.Field(1))                                                     // field present in schema but unlabeled
}

func (r *RestCatalogSuite) TestLoadTableScanPlanningDirective() {
	for _, tc := range []struct {
		name       string
		config     string
		properties string
		catOpts    []rest.Option
		want       table.ScanPlanningDirective
		wantErr    bool
	}{
		{name: "absent", config: `{}`, want: table.ScanPlanningDirectiveNone},
		{name: "client", config: `{"scan-planning-mode": "client"}`, want: table.ScanPlanningDirectiveClient},
		{name: "server", config: `{"scan-planning-mode": "server"}`, want: table.ScanPlanningDirectiveServer},
		{name: "unrecognized", config: `{"scan-planning-mode": "bogus"}`, want: table.ScanPlanningDirectiveNone, wantErr: true},
		// Table metadata properties never carry the directive.
		{name: "metadata_property_only", config: `{}`, properties: `{"scan-planning-mode": "server"}`, want: table.ScanPlanningDirectiveNone},
		// As in Java, the catalog's own property applies when the server sends
		// none, and the server's value wins when both are present.
		{
			name:    "catalog_property_only",
			config:  `{}`,
			catOpts: []rest.Option{rest.WithAdditionalProps(iceberg.Properties{"scan-planning-mode": "client"})},
			want:    table.ScanPlanningDirectiveClient,
		},
		{
			name:    "config_wins_over_catalog_property",
			config:  `{"scan-planning-mode": "server"}`,
			catOpts: []rest.Option{rest.WithAdditionalProps(iceberg.Properties{"scan-planning-mode": "client"})},
			want:    table.ScanPlanningDirectiveServer,
		},
		{
			name:       "config_wins_over_metadata_property",
			config:     `{"scan-planning-mode": "client"}`,
			properties: `{"scan-planning-mode": "server"}`,
			want:       table.ScanPlanningDirectiveClient,
		},
	} {
		r.Run(tc.name, func() {
			tableName := "table_" + tc.name
			properties := tc.properties
			if properties == "" {
				properties = `{}`
			}
			r.mux.HandleFunc("/v1/namespaces/fokko/tables/"+tableName, func(w http.ResponseWriter, req *http.Request) {
				r.Require().Equal(http.MethodGet, req.Method)
				w.Write([]byte(`{
					"metadata-location": "s3://warehouse/database/table/metadata/00001.metadata.json",
					"metadata": {
						"format-version": 1,
						"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
						"location": "s3://warehouse/database/table",
						"last-updated-ms": 1646787054459,
						"last-column-id": 2,
						"schema": {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]},
						"current-schema-id": 0,
						"schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]}],
						"partition-spec": [],
						"default-spec-id": 0,
						"partition-specs": [{"spec-id":0,"fields":[]}],
						"last-partition-id": 999,
						"default-sort-order-id": 0,
						"sort-orders": [{"order-id":0,"fields":[]}],
						"properties": ` + properties + `
					},
					"config": ` + tc.config + `
				}`))
			})

			cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
				append([]rest.Option{rest.WithOAuthToken(TestToken)}, tc.catOpts...)...)
			r.Require().NoError(err)

			tbl, err := cat.LoadTable(context.Background(), catalog.ToIdentifier("fokko", tableName))
			r.Require().NoError(err)
			got, err := tbl.ScanPlanningDirective()
			if tc.wantErr {
				r.ErrorIs(err, iceberg.ErrInvalidArgument)
				r.Equal(tc.want, got)

				return
			}
			r.Require().NoError(err)
			r.Equal(tc.want, got)
		})
	}
}

// TestCreateAndRegisterTableScanPlanningDirective pins that the other load
// response paths read the directive from the config block too.
func (r *RestCatalogSuite) TestCreateAndRegisterTableScanPlanningDirective() {
	const metadataLoc = "s3://warehouse/database/table/metadata/00001.metadata.json"

	for _, op := range []struct {
		name string
		path string
		call func(cat *rest.Catalog, ident table.Identifier) (*table.Table, error)
	}{
		{
			name: "create",
			path: "/v1/namespaces/fokko/tables",
			call: func(cat *rest.Catalog, ident table.Identifier) (*table.Table, error) {
				return cat.CreateTable(context.Background(), ident, tableSchemaSimple)
			},
		},
		{
			name: "register",
			path: "/v1/namespaces/fokko/register",
			call: func(cat *rest.Catalog, ident table.Identifier) (*table.Table, error) {
				return cat.RegisterTable(context.Background(), ident, metadataLoc)
			},
		},
	} {
		for _, tc := range []struct {
			name       string
			config     string
			properties string
			want       table.ScanPlanningDirective
			wantErr    bool
		}{
			{name: "absent", config: `{}`, properties: `{}`, want: table.ScanPlanningDirectiveNone},
			{name: "server", config: `{"scan-planning-mode": "server"}`, properties: `{}`, want: table.ScanPlanningDirectiveServer},
			{name: "unrecognized", config: `{"scan-planning-mode": "bogus"}`, properties: `{}`, wantErr: true},
			{name: "metadata_property_only", config: `{}`, properties: `{"scan-planning-mode": "server"}`, want: table.ScanPlanningDirectiveNone},
		} {
			r.Run(op.name+"_"+tc.name, func() {
				mux := http.NewServeMux()
				srv := httptest.NewServer(mux)
				defer srv.Close()

				mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
					json.NewEncoder(w).Encode(map[string]any{
						"defaults":  map[string]any{},
						"overrides": map[string]any{},
						"endpoints": rest.AllEndpointStrings,
					})
				})
				mux.HandleFunc(op.path, func(w http.ResponseWriter, req *http.Request) {
					r.Require().Equal(http.MethodPost, req.Method)
					w.Write([]byte(`{
						"metadata-location": "` + metadataLoc + `",
						"metadata": {
							"format-version": 1,
							"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
							"location": "s3://warehouse/database/table",
							"last-updated-ms": 1646787054459,
							"last-column-id": 2,
							"schema": {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]},
							"current-schema-id": 0,
							"schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]}],
							"partition-spec": [],
							"default-spec-id": 0,
							"partition-specs": [{"spec-id":0,"fields":[]}],
							"last-partition-id": 999,
							"default-sort-order-id": 0,
							"sort-orders": [{"order-id":0,"fields":[]}],
							"properties": ` + tc.properties + `
						},
						"config": ` + tc.config + `
					}`))
				})

				cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL, rest.WithOAuthToken(TestToken))
				r.Require().NoError(err)

				tbl, err := op.call(cat, catalog.ToIdentifier("fokko", "fokko2"))
				r.Require().NoError(err)
				got, err := tbl.ScanPlanningDirective()
				if tc.wantErr {
					r.ErrorIs(err, iceberg.ErrInvalidArgument)

					return
				}
				r.Require().NoError(err)
				r.Equal(tc.want, got)
			})
		}
	}
}

func (r *RestCatalogSuite) TestCreateTableLabels() {
	r.mux.HandleFunc("/v1/namespaces/fokko/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}
		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/database/table/metadata/00001.metadata.json",
			"metadata": {
				"format-version": 1,
				"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
				"location": "s3://warehouse/database/table",
				"last-updated-ms": 1646787054459,
				"last-column-id": 2,
				"schema": {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]},
				"current-schema-id": 0,
				"schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]}],
				"partition-spec": [],
				"default-spec-id": 0,
				"partition-specs": [{"spec-id":0,"fields":[]}],
				"last-partition-id": 999,
				"default-sort-order-id": 0,
				"sort-orders": [{"order-id":0,"fields":[]}],
				"properties": {}
			},
			"config": {},
			"labels": {
				"object-labels": {"owner": "analytics"},
				"fields": [{"field-id": 2, "labels": {"classification": "pii"}}]
			}
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	tbl, err := cat.CreateTable(context.Background(), catalog.ToIdentifier("fokko", "fokko2"), tableSchemaSimple)
	r.Require().NoError(err)

	labels := tbl.Labels()
	r.Require().NotNil(labels)
	r.Equal(iceberg.Properties{"owner": "analytics"}, labels.Object())
	r.Equal(iceberg.Properties{"classification": "pii"}, labels.Field(2))
}

func (r *RestCatalogSuite) TestExpireSnapshotsRequestsFullHistoryOnDemand() {
	ctx := r.T().Context()
	const location = "s3://warehouse/db/table"
	const metadataLocation = location + "/metadata/v2.metadata.json"
	meta, err := table.NewMetadata(tableSchemaSimple, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, location, nil)
	r.Require().NoError(err)
	builder, err := table.MetadataBuilderFromBase(meta, "")
	r.Require().NoError(err)
	now := time.Now()
	r.Require().NoError(builder.AddSnapshot(&table.Snapshot{
		SnapshotID: 1, SequenceNumber: 1, TimestampMs: now.Add(-10 * time.Second).UnixMilli(),
		ManifestList: location + "/metadata/old.avro", Summary: &table.Summary{Operation: table.OpAppend},
	}))
	r.Require().NoError(builder.AddSnapshot(&table.Snapshot{
		SnapshotID: 2, ParentSnapshotID: new(int64(1)), SequenceNumber: 2, TimestampMs: now.Add(-5 * time.Second).UnixMilli(),
		ManifestList: location + "/metadata/head.avro", Summary: &table.Summary{Operation: table.OpAppend},
	}))
	r.Require().NoError(builder.SetSnapshotRef(table.MainBranch, 2, table.BranchRef))
	full, err := builder.Build()
	r.Require().NoError(err)
	partialBuilder, err := table.MetadataBuilderFromBase(full, "")
	r.Require().NoError(err)
	r.Require().NoError(partialBuilder.RemoveSnapshots([]int64{1}, false))
	partial, err := partialBuilder.Build()
	r.Require().NoError(err)

	var refsLoads, fullLoads atomic.Int32
	r.mux.HandleFunc("GET /v1/namespaces/db/tables/table", func(w http.ResponseWriter, req *http.Request) {
		var metadata table.Metadata
		switch req.URL.Query().Get("snapshots") {
		case "refs":
			refsLoads.Add(1)
			metadata = partial
		case "all":
			fullLoads.Add(1)
			metadata = full
		default:
			http.Error(w, "expected snapshots=refs or snapshots=all", http.StatusBadRequest)

			return
		}
		r.NoError(json.NewEncoder(w).Encode(map[string]any{
			"metadata-location": metadataLocation,
			"metadata":          metadata,
		}))
	})
	cat, err := rest.NewCatalog(ctx, "rest", r.srv.URL, rest.WithOAuthToken(TestToken),
		rest.WithAdditionalProps(iceberg.Properties{"snapshot-loading-mode": "refs"}))
	r.Require().NoError(err)

	ident := catalog.ToIdentifier("db", "table")
	tbl, err := cat.LoadTable(ctx, ident)
	r.Require().NoError(err)
	r.Len(tbl.Metadata().Snapshots(), 1)
	r.Zero(fullLoads.Load())

	tx := tbl.NewTransaction()
	r.Require().NoError(tx.ExpireSnapshots(ctx, table.WithOlderThan(0), table.WithRetainLast(1), table.WithPostCommit(false)))
	commit, err := tx.TableCommit()
	r.Require().NoError(err)
	r.Len(commit.Updates, 1)
	update, err := json.Marshal(commit.Updates[0])
	r.Require().NoError(err)
	r.JSONEq(`{"action":"remove-snapshots","snapshot-ids":[1]}`, string(update))
	r.EqualValues(1, fullLoads.Load())

	tbl, err = cat.LoadTable(ctx, ident)
	r.Require().NoError(err)
	r.Len(tbl.Metadata().Snapshots(), 1)
	r.EqualValues(2, refsLoads.Load())
}

func (r *RestCatalogSuite) TestLoadTableWithSnapshotModeRefs() {
	// Server returns only the snapshot referenced by the main branch (refs behaviour).
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/table", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.Equal("refs", req.URL.Query().Get("snapshots"))
		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/database/table/metadata/00002.gz.metadata.json",
			"metadata": {
				"format-version": 1,
				"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
				"location": "s3://warehouse/database/table",
				"last-updated-ms": 1646787054459,
				"last-column-id": 2,
				"schema": {"type": "struct", "schema-id": 0, "fields": [
					{"id": 1, "name": "id", "required": false, "type": "int"},
					{"id": 2, "name": "data", "required": false, "type": "string"}
				]},
				"current-schema-id": 0,
				"schemas": [{"type": "struct", "schema-id": 0, "fields": [
					{"id": 1, "name": "id", "required": false, "type": "int"},
					{"id": 2, "name": "data", "required": false, "type": "string"}
				]}],
				"partition-spec": [], "default-spec-id": 0,
				"partition-specs": [{"spec-id": 0, "fields": []}],
				"last-partition-id": 999, "default-sort-order-id": 0,
				"sort-orders": [{"order-id": 0, "fields": []}],
				"properties": {},
				"current-snapshot-id": 3497810964824022504,
				"refs": {"main": {"snapshot-id": 3497810964824022504, "type": "branch"}},
				"snapshots": [
					{
						"snapshot-id": 3497810964824022504,
						"timestamp-ms": 1646787054459,
						"summary": {"operation": "append"},
						"manifest-list": "s3://warehouse/database/table/metadata/snap-3497810964824022504.avro",
						"schema-id": 0
					}
				],
				"snapshot-log": [], "metadata-log": []
			}
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken),
		rest.WithAdditionalProps(iceberg.Properties{"snapshot-loading-mode": "refs"}))
	r.Require().NoError(err)

	tbl, err := cat.LoadTable(context.Background(), catalog.ToIdentifier("fokko", "table"))
	r.Require().NoError(err)

	r.True(tbl.SnapshotHistoryLimitedToRefs())

	// Only the snapshot referenced by main is returned.
	r.Len(tbl.Metadata().Snapshots(), 1)
	r.EqualValues(3497810964824022504, tbl.Metadata().Snapshots()[0].SnapshotID)
	r.EqualValues(3497810964824022504, tbl.CurrentSnapshot().SnapshotID)
}

func (r *RestCatalogSuite) TestLoadTableWithSnapshotModeAll() {
	// Server returns all snapshots including unreferenced historical ones (all behaviour).
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/table", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.Equal("all", req.URL.Query().Get("snapshots"))
		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/database/table/metadata/00002.gz.metadata.json",
			"metadata": {
				"format-version": 1,
				"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
				"location": "s3://warehouse/database/table",
				"last-updated-ms": 1646787054459,
				"last-column-id": 2,
				"schema": {"type": "struct", "schema-id": 0, "fields": [
					{"id": 1, "name": "id", "required": false, "type": "int"},
					{"id": 2, "name": "data", "required": false, "type": "string"}
				]},
				"current-schema-id": 0,
				"schemas": [{"type": "struct", "schema-id": 0, "fields": [
					{"id": 1, "name": "id", "required": false, "type": "int"},
					{"id": 2, "name": "data", "required": false, "type": "string"}
				]}],
				"partition-spec": [], "default-spec-id": 0,
				"partition-specs": [{"spec-id": 0, "fields": []}],
				"last-partition-id": 999, "default-sort-order-id": 0,
				"sort-orders": [{"order-id": 0, "fields": []}],
				"properties": {},
				"current-snapshot-id": 3497810964824022504,
				"refs": {"main": {"snapshot-id": 3497810964824022504, "type": "branch"}},
				"snapshots": [
					{
						"snapshot-id": 1000000000000000001,
						"timestamp-ms": 1646700000000,
						"summary": {"operation": "append"},
						"manifest-list": "s3://warehouse/database/table/metadata/snap-1000000000000000001.avro",
						"schema-id": 0
					},
					{
						"snapshot-id": 3497810964824022504,
						"timestamp-ms": 1646787054459,
						"parent-snapshot-id": 1000000000000000001,
						"summary": {"operation": "append"},
						"manifest-list": "s3://warehouse/database/table/metadata/snap-3497810964824022504.avro",
						"schema-id": 0
					}
				],
				"snapshot-log": [], "metadata-log": []
			}
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken),
		rest.WithAdditionalProps(iceberg.Properties{"snapshot-loading-mode": "all"}))
	r.Require().NoError(err)

	tbl, err := cat.LoadTable(context.Background(), catalog.ToIdentifier("fokko", "table"))
	r.Require().NoError(err)

	r.False(tbl.SnapshotHistoryLimitedToRefs())

	// Both the current and the unreferenced historical snapshot are returned.
	r.Len(tbl.Metadata().Snapshots(), 2)
	r.EqualValues(1000000000000000001, tbl.Metadata().Snapshots()[0].SnapshotID)
	r.EqualValues(3497810964824022504, tbl.Metadata().Snapshots()[1].SnapshotID)
	r.EqualValues(3497810964824022504, tbl.CurrentSnapshot().SnapshotID)
}

func TestOrphanCleanupHonorsEffectiveRESTSnapshotMode(t *testing.T) {
	const scheme = "orphan-cleanup-test"
	const location = scheme + "://warehouse/table"
	const metadataLocation = location + "/metadata/v1.metadata.json"
	const orphan = location + "/data/orphan.parquet"
	const modeKey = "snapshot-loading-mode"

	metadata, err := table.NewMetadata(tableSchemaSimple, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	response, err := json.Marshal(map[string]any{
		"metadata-location": metadataLocation,
		"metadata":          metadata,
	})
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		overrides iceberg.Properties
		wantMode  string
	}{
		{name: "client all overrides refs default", wantMode: "all"},
		{name: "server refs override wins", overrides: iceberg.Properties{modeKey: "refs"}, wantMode: "refs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fs := iceio.NewMemFS()
			require.NoError(t, fs.WriteFile(ctx, orphan, []byte("orphan")))
			registry := &iceio.Registry{}
			fsCalls := 0
			require.NoError(t, registry.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
				fsCalls++

				return fs, nil
			}))

			mux := http.NewServeMux()
			mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, _ *http.Request) {
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
					"defaults":  iceberg.Properties{modeKey: "refs"},
					"overrides": tc.overrides,
					"endpoints": rest.AllEndpointStrings,
				}))
			})
			mux.HandleFunc("GET /v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
				assert.Equal(t, tc.wantMode, req.URL.Query().Get("snapshots"))
				_, err := w.Write(response)
				assert.NoError(t, err)
			})
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)

			cat, err := rest.NewCatalog(ctx, "rest", srv.URL,
				rest.WithAdditionalProps(iceberg.Properties{modeKey: "all"}),
				rest.WithIORegistry(registry))
			require.NoError(t, err)
			tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "tbl"))
			require.NoError(t, err)

			plan, err := maintenance.PlanOrphanFiles(ctx, tbl, maintenance.WithCleanupFilesOlderThan(0))
			if tc.wantMode == "refs" {
				require.True(t, tbl.SnapshotHistoryLimitedToRefs())
				require.ErrorIs(t, err, table.ErrInvalidOperation)
				require.Zero(t, fsCalls, "refs-only planning should stop before getting FileIO")

				return
			}
			require.False(t, tbl.SnapshotHistoryLimitedToRefs())
			require.NoError(t, err)
			require.Equal(t, []string{orphan}, plan.Files())
		})
	}
}

func TestOrphanCleanupRefreshKeepsRESTFullSnapshotHistory(t *testing.T) {
	const scheme = "orphan-cleanup-full-test"
	const location = scheme + "://warehouse/table"
	const orphan = location + "/data/orphan.parquet"

	metadata, err := table.NewMetadata(tableSchemaSimple, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)
	response, err := json.Marshal(map[string]any{
		"metadata-location": location + "/metadata/v1.metadata.json",
		"metadata":          metadata,
	})
	require.NoError(t, err)

	ctx := t.Context()
	fs := iceio.NewMemFS()
	require.NoError(t, fs.WriteFile(ctx, orphan, []byte("orphan")))
	registry := &iceio.Registry{}
	require.NoError(t, registry.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
		return fs, nil
	}))

	loads := 0
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"defaults":  iceberg.Properties{"snapshot-loading-mode": "refs"},
			"endpoints": rest.AllEndpointStrings,
		}))
	})
	mux.HandleFunc("GET /v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
		loads++
		assert.Equal(t, "all", req.URL.Query().Get("snapshots"))
		_, err := w.Write(response)
		assert.NoError(t, err)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	cat, err := rest.NewCatalog(ctx, "rest", srv.URL, rest.WithIORegistry(registry))
	require.NoError(t, err)
	tbl, err := cat.LoadTableWithFullSnapshotHistory(ctx, catalog.ToIdentifier("db", "tbl"))
	require.NoError(t, err)

	result, err := maintenance.DeleteOrphanFiles(ctx, tbl, maintenance.WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{orphan}, result.DeletedFiles)
	require.Equal(t, 3, loads, "the initial load and both cleanup refreshes request full history")
}

func TestOrphanCleanupRejectsRESTStorageCredentialRoutingChange(t *testing.T) {
	const scheme = "orphan-cleanup-vended-routing-test"
	const location = scheme + "://warehouse/table"
	const orphan = location + "/data/orphan.parquet"

	metadata, err := table.NewMetadata(tableSchemaSimple, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)

	ctx := t.Context()
	fs := iceio.NewMemFS()
	require.NoError(t, fs.WriteFile(ctx, orphan, []byte("orphan")))
	fsCalls := 0
	registry := &iceio.Registry{}
	require.NoError(t, registry.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
		fsCalls++

		return fs, nil
	}))

	endpoint := "https://endpoint-a.example"
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"endpoints": rest.AllEndpointStrings,
		}))
	})
	mux.HandleFunc("GET /v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"metadata-location": location + "/metadata/v1.metadata.json",
			"metadata":          metadata,
			"storage-credentials": []map[string]any{
				{
					"prefix": location,
					"config": iceberg.Properties{
						iceio.S3EndpointURL:     endpoint,
						iceio.S3AccessKeyID:     "key-1",
						iceio.S3SecretAccessKey: "secret-1",
						iceio.S3SessionToken:    "token-1",
						"expiration-time":       "4102444800000",
					},
				},
			},
		}))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	cat, err := rest.NewCatalog(ctx, "rest", srv.URL, rest.WithIORegistry(registry))
	require.NoError(t, err)
	tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "tbl"))
	require.NoError(t, err)

	_, hasFP := tbl.StorageRoutingFingerprint()
	require.True(t, hasFP)

	plan, err := maintenance.PlanOrphanFiles(ctx, tbl, maintenance.WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{orphan}, plan.Files())
	require.Equal(t, 1, fsCalls)

	endpoint = "https://endpoint-b.example"
	_, err = maintenance.ExecuteOrphanCleanup(ctx, tbl, plan, maintenance.WithReconcileConcurrentCommits())
	require.ErrorIs(t, err, maintenance.ErrStaleOrphanCleanupPlan)
	require.ErrorContains(t, err, "storage routing configuration changed")
	require.Equal(t, 1, fsCalls, "must reject before opening refreshed FileIO")

	f, err := fs.Open(ctx, orphan)
	require.NoError(t, err, "orphan file must remain intact")
	require.NoError(t, f.Close())
}

type cachedHandleCatalog struct {
	table.CatalogIO
	refreshed *table.Table
}

func (c *cachedHandleCatalog) LoadTable(context.Context, table.Identifier) (*table.Table, error) {
	return c.refreshed, nil
}

func TestOrphanCleanupRejectsAutomaticCredentialRenewalRoutingChange(t *testing.T) {
	const (
		scheme    = "orphan-cleanup-auto-renew-routing-test"
		location  = scheme + "://warehouse/table"
		orphan    = location + "/data/orphan.parquet"
		endpointA = "https://endpoint-a.example"
		endpointB = "https://endpoint-b.example"
	)

	metadata, err := table.NewMetadata(tableSchemaSimple, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, location, nil)
	require.NoError(t, err)

	setup := func(t *testing.T, renewedProps iceberg.Properties) (context.Context, *rest.Catalog, *iceio.MemFS, *iceio.MemFS) {
		t.Helper()
		ctx := t.Context()
		fsA := iceio.NewMemFS()
		fsB := iceio.NewMemFS()
		require.NoError(t, fsA.WriteFile(ctx, orphan, []byte("orphan-a")))
		require.NoError(t, fsB.WriteFile(ctx, orphan, []byte("orphan-b")))

		registry := &iceio.Registry{}
		require.NoError(t, registry.Register(scheme, func(_ context.Context, _ *url.URL, props map[string]string) (iceio.IO, error) {
			if props[iceio.S3EndpointURL] == endpointB {
				return fsB, nil
			}

			return fsA, nil
		}))

		mux := http.NewServeMux()
		mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, _ *http.Request) {
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"endpoints": rest.AllEndpointStrings,
			}))
		})
		mux.HandleFunc("GET /v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, _ *http.Request) {
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"metadata-location": location + "/metadata/v1.metadata.json",
				"metadata":          metadata,
				"storage-credentials": []map[string]any{
					{
						"prefix": location,
						"config": iceberg.Properties{
							iceio.S3EndpointURL:              endpointA,
							iceio.S3AccessKeyID:              "key-a",
							iceio.S3SecretAccessKey:          "secret-a",
							iceio.S3SessionToken:             "token-a",
							"s3.session-token-expires-at-ms": "1",
						},
					},
				},
			}))
		})
		mux.HandleFunc("GET /v1/namespaces/db/tables/tbl/credentials", func(w http.ResponseWriter, _ *http.Request) {
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"storage-credentials": []map[string]any{
					{
						"prefix": location,
						"config": renewedProps,
					},
				},
			}))
		})
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)

		cat, err := rest.NewCatalog(ctx, "rest", srv.URL, rest.WithIORegistry(registry))
		require.NoError(t, err)

		return ctx, cat, fsA, fsB
	}

	requireOrphanIntact := func(t *testing.T, ctx context.Context, fs *iceio.MemFS) {
		t.Helper()
		f, err := fs.Open(ctx, orphan)
		require.NoError(t, err)
		require.NoError(t, f.Close())
	}

	t.Run("renewal during PlanOrphanFiles switches endpoint before refresh returns old endpoint", func(t *testing.T) {
		ctx, cat, fsA, fsB := setup(t, iceberg.Properties{
			iceio.S3EndpointURL:              endpointB,
			iceio.S3AccessKeyID:              "key-b",
			iceio.S3SecretAccessKey:          "secret-b",
			iceio.S3SessionToken:             "token-b",
			"s3.session-token-expires-at-ms": "4102444800000",
		})
		tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "tbl"))
		require.NoError(t, err)

		_, err = tbl.FS(ctx)
		require.NoError(t, err)

		plan, err := maintenance.PlanOrphanFiles(ctx, tbl, maintenance.WithCleanupFilesOlderThan(0))
		require.NoError(t, err)
		require.Equal(t, []string{orphan}, plan.Files())

		_, err = maintenance.ExecuteOrphanCleanup(ctx, tbl, plan, maintenance.WithReconcileConcurrentCommits())
		require.ErrorIs(t, err, maintenance.ErrStaleOrphanCleanupPlan)
		require.ErrorContains(t, err, "storage routing configuration changed")
		requireOrphanIntact(t, ctx, fsA)
		requireOrphanIntact(t, ctx, fsB)
	})

	for _, tc := range []struct {
		name         string
		renewedProps iceberg.Properties
	}{
		{
			name: "renewal during ExecuteOrphanCleanup switches endpoint",
			renewedProps: iceberg.Properties{
				iceio.S3EndpointURL:              endpointB,
				iceio.S3AccessKeyID:              "key-b",
				iceio.S3SecretAccessKey:          "secret-b",
				iceio.S3SessionToken:             "token-b",
				"s3.session-token-expires-at-ms": "4102444800000",
			},
		},
		{
			name: "renewal during ExecuteOrphanCleanup switches to remote signing",
			renewedProps: iceberg.Properties{
				iceio.S3EndpointURL:              endpointA,
				iceio.S3RemoteSigningEnabled:     "true",
				"signer.endpoint":                "v1/sign",
				"s3.session-token-expires-at-ms": "4102444800000",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cat, fsA, fsB := setup(t, tc.renewedProps)
			planTbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "tbl"))
			require.NoError(t, err)

			plan, err := maintenance.PlanOrphanFiles(ctx, planTbl, maintenance.WithCleanupFilesOlderThan(0))
			require.NoError(t, err)
			require.Equal(t, []string{orphan}, plan.Files())

			primedRefreshed, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "tbl"))
			require.NoError(t, err)
			_, err = primedRefreshed.FS(ctx)
			require.NoError(t, err)

			fp, hasFP := planTbl.StorageRoutingFingerprint()
			require.True(t, hasFP)
			execTbl := table.New(
				planTbl.Identifier(),
				planTbl.Metadata(),
				planTbl.MetadataLocation(),
				planTbl.FS,
				&cachedHandleCatalog{CatalogIO: cat, refreshed: primedRefreshed},
				table.WithSavedConfig(planTbl.SavedConfig()),
				table.WithStorageRouting(fp, nil),
			)

			_, err = maintenance.ExecuteOrphanCleanup(ctx, execTbl, plan, maintenance.WithReconcileConcurrentCommits())
			require.ErrorIs(t, err, maintenance.ErrStaleOrphanCleanupPlan)
			require.ErrorContains(t, err, "storage routing configuration changed")
			requireOrphanIntact(t, ctx, fsA)
			requireOrphanIntact(t, ctx, fsB)
		})
	}

	t.Run("normal credential rotation without routing change succeeds", func(t *testing.T) {
		ctx, cat, fsA, _ := setup(t, iceberg.Properties{
			iceio.S3EndpointURL:              endpointA,
			iceio.S3AccessKeyID:              "key-b",
			iceio.S3SecretAccessKey:          "secret-b",
			iceio.S3SessionToken:             "token-b",
			"s3.session-token-expires-at-ms": "4102444800000",
			"expiration-time":                "4102444800000",
		})
		tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "tbl"))
		require.NoError(t, err)

		_, err = tbl.FS(ctx)
		require.NoError(t, err)

		plan, err := maintenance.PlanOrphanFiles(ctx, tbl, maintenance.WithCleanupFilesOlderThan(0))
		require.NoError(t, err)
		require.Equal(t, []string{orphan}, plan.Files())

		res, err := maintenance.ExecuteOrphanCleanup(ctx, tbl, plan, maintenance.WithReconcileConcurrentCommits())
		require.NoError(t, err)
		require.Equal(t, []string{orphan}, res.DeletedFiles)
		_, err = fsA.Open(ctx, orphan)
		require.Error(t, err)
	})
}

func TestOrphanCleanupRejectsMetadataLocationBackendChangeOnRESTRefresh(t *testing.T) {
	ctx := t.Context()
	tableDir := t.TempDir()
	orphan := filepath.Join(tableDir, "data", "orphan.parquet")
	require.NoError(t, os.MkdirAll(filepath.Dir(orphan), 0o755))
	require.NoError(t, os.WriteFile(orphan, []byte("local-orphan"), 0o644))

	metadata, err := table.NewMetadata(tableSchemaSimple, iceberg.UnpartitionedSpec,
		table.UnsortedSortOrder, tableDir, nil)
	require.NoError(t, err)

	otherFS := iceio.NewMemFS()
	require.NoError(t, otherFS.WriteFile(ctx, orphan, []byte("other-store-file")))

	registry := iceio.NewRegistry()
	var s3Calls int
	registry.Unregister("s3")
	require.NoError(t, registry.Register("s3", func(_ context.Context, _ *url.URL, _ map[string]string) (iceio.IO, error) {
		s3Calls++

		return otherFS, nil
	}))

	metaLoc := filepath.Join(tableDir, "metadata", "v1.metadata.json")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"endpoints": rest.AllEndpointStrings,
		}))
	})
	mux.HandleFunc("GET /v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, _ *http.Request) {
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"metadata-location": metaLoc,
			"metadata":          metadata,
		}))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	cat, err := rest.NewCatalog(ctx, "rest", srv.URL, rest.WithIORegistry(registry))
	require.NoError(t, err)
	tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("db", "tbl"))
	require.NoError(t, err)

	plan, err := maintenance.PlanOrphanFiles(ctx, tbl, maintenance.WithCleanupFilesOlderThan(0))
	require.NoError(t, err)
	require.Equal(t, []string{orphan}, plan.Files())

	metaLoc = "s3://other-store/tbl/metadata/v2.metadata.json"
	_, err = maintenance.ExecuteOrphanCleanup(ctx, tbl, plan, maintenance.WithReconcileConcurrentCommits())
	require.ErrorIs(t, err, maintenance.ErrStaleOrphanCleanupPlan)
	require.ErrorContains(t, err, "storage routing configuration changed")
	require.Zero(t, s3Calls, "must reject before opening refreshed FileIO")

	_, err = os.Stat(orphan)
	require.NoError(t, err, "local orphan file must remain intact")
	f, err := otherFS.Open(ctx, orphan)
	require.NoError(t, err, "other-store file must remain intact")
	require.NoError(t, f.Close())
}

func (r *RestCatalogSuite) TestRenameTable409() {
	r.mux.HandleFunc("/v1/tables/rename", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Table already exists: fokko.destination",
				"type":    "AlreadyExistsException",
				"code":    409,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.RenameTable(context.Background(), catalog.ToIdentifier("fokko", "source"), catalog.ToIdentifier("fokko", "destination"))
	r.ErrorIs(err, catalog.ErrTableAlreadyExists)
}

// renameTableErrors registers a rename endpoint that fails and returns a
// function that sets the failure's status and error.type, renames a table, and
// returns the error RenameTable reports. The handler is registered once, so the
// returned function can be called repeatedly within one test.
func (r *RestCatalogSuite) renameTableErrors() func(status int, errType string) error {
	var status int
	var errType string
	r.mux.HandleFunc("/v1/tables/rename", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		w.WriteHeader(status)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "rename failed",
				"type":    errType,
				"code":    status,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	return func(s int, t string) error {
		status, errType = s, t
		_, err := cat.RenameTable(context.Background(), catalog.ToIdentifier("fokko", "source"), catalog.ToIdentifier("missing", "destination"))

		return err
	}
}

func (r *RestCatalogSuite) TestRenameTable404MissingTable() {
	err := r.renameTableErrors()(http.StatusNotFound, "NoSuchTableException")
	r.ErrorIs(err, catalog.ErrNoSuchTable)
	r.NotErrorIs(err, catalog.ErrNoSuchNamespace)
}

func (r *RestCatalogSuite) TestRenameTable404MissingNamespace() {
	err := r.renameTableErrors()(http.StatusNotFound, "NoSuchNamespaceException")
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.NotErrorIs(err, catalog.ErrNoSuchTable)
}

// TestRenameTable404UntypedFallsBackToNoSuchTable pins the fallback for servers
// that omit or send an unrecognized error.type on a rename 404.
func (r *RestCatalogSuite) TestRenameTable404UntypedFallsBackToNoSuchTable() {
	rename := r.renameTableErrors()
	for _, errType := range []string{"", "SomeUnknownException"} {
		r.Run("type="+errType, func() {
			err := rename(http.StatusNotFound, errType)
			r.ErrorIs(err, catalog.ErrNoSuchTable)
			r.NotErrorIs(err, catalog.ErrNoSuchNamespace)
		})
	}
}

// TestRenameTableNoSuchNamespaceTypeIsStatusGated asserts that the error.type
// refinement only applies to statuses in the rename status map (404 and 409).
// An unmapped status carrying NoSuchNamespaceException must not read as a
// missing namespace.
func (r *RestCatalogSuite) TestRenameTableNoSuchNamespaceTypeIsStatusGated() {
	rename := r.renameTableErrors()
	tests := []struct {
		status int
		want   error
	}{
		{http.StatusServiceUnavailable, rest.ErrServiceUnavailable},
		{http.StatusInternalServerError, rest.ErrServerError},
		{http.StatusUnauthorized, rest.ErrUnauthorized},
		{http.StatusForbidden, rest.ErrForbidden},
	}
	for _, tt := range tests {
		r.Run(http.StatusText(tt.status), func() {
			err := rename(tt.status, "NoSuchNamespaceException")
			r.ErrorIs(err, tt.want)
			r.NotErrorIs(err, catalog.ErrNoSuchNamespace)
		})
	}
}

// TestRenameTable409WithNamespaceTypeResolvesToNamespace pins the edge where a
// 409 carries NoSuchNamespaceException. No real server sends this combo, but
// 409 is in the rename status map, so the type override refines it. The test
// documents that behavior: if status-aware overrides are added later, this
// catches the change.
func (r *RestCatalogSuite) TestRenameTable409WithNamespaceTypeResolvesToNamespace() {
	err := r.renameTableErrors()(http.StatusConflict, "NoSuchNamespaceException")
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.NotErrorIs(err, catalog.ErrTableAlreadyExists)
}

func (r *RestCatalogSuite) TestRenameTable204() {
	// Mock the rename table endpoint
	r.mux.HandleFunc("/v1/tables/rename", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		var payload struct {
			Source struct {
				Namespace []string `json:"namespace"`
				Name      string   `json:"name"`
			} `json:"source"`
			Destination struct {
				Namespace []string `json:"namespace"`
				Name      string   `json:"name"`
			} `json:"destination"`
		}
		r.NoError(json.NewDecoder(req.Body).Decode(&payload))
		r.Equal([]string{"fokko"}, payload.Source.Namespace)
		r.Equal("source", payload.Source.Name)
		r.Equal([]string{"fokko"}, payload.Destination.Namespace)
		r.Equal("destination", payload.Destination.Name)

		w.WriteHeader(http.StatusNoContent)
	})

	// Mock the get table endpoint for loading the renamed table
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/destination", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Write([]byte(createTableRestExample))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	fromIdent := catalog.ToIdentifier("fokko", "source")
	toIdent := catalog.ToIdentifier("fokko", "destination")

	renamedTable, err := cat.RenameTable(context.Background(), fromIdent, toIdent)
	r.Require().NoError(err)

	r.Equal(catalog.ToIdentifier("fokko", "destination"), renamedTable.Identifier())
	r.Equal("s3://warehouse/database/table/metadata.json", renamedTable.MetadataLocation())
	r.EqualValues(1, renamedTable.Metadata().FormatVersion())
	r.Equal("bf289591-dcc0-4234-ad4f-5c3eed811a29", renamedTable.Metadata().TableUUID().String())
	r.EqualValues(1657810967051, renamedTable.Metadata().LastUpdatedMillis())
	r.Equal(3, renamedTable.Metadata().LastColumnID())
	r.Zero(renamedTable.Schema().ID)
	r.Zero(renamedTable.Metadata().DefaultPartitionSpec())
	r.Equal(999, *renamedTable.Metadata().LastPartitionSpecID())
	r.Equal(table.UnsortedSortOrder, renamedTable.SortOrder())
}

func (r *RestCatalogSuite) TestDropTable204() {
	// Mock the drop table endpoint
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/table", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodDelete, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		// Verify purgeRequested=false is explicitly sent
		r.Equal("false", req.URL.Query().Get("purgeRequested"))

		// Return 204 No Content for successful deletion
		w.WriteHeader(http.StatusNoContent)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.DropTable(context.Background(), catalog.ToIdentifier("fokko", "table"))
	r.NoError(err)
}

func (r *RestCatalogSuite) TestPurgeTable204() {
	// Mock the purge table endpoint
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/table", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodDelete, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		// Verify purgeRequested=true is sent for purge
		r.Equal("true", req.URL.Query().Get("purgeRequested"))

		// Return 204 No Content for successful purge
		w.WriteHeader(http.StatusNoContent)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.PurgeTable(context.Background(), catalog.ToIdentifier("fokko", "table"))
	r.NoError(err)
}

func (r *RestCatalogSuite) TestDropTable404() {
	// Mock the drop table endpoint with 404 response
	r.mux.HandleFunc("/v1/namespaces/fokko/tables/table", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodDelete, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		errorResponse := map[string]any{
			"error": map[string]any{
				"message": "Table does not exist: fokko.table",
				"type":    "NoSuchTableException",
				"code":    404,
			},
		}
		json.NewEncoder(w).Encode(errorResponse)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.DropTable(context.Background(), catalog.ToIdentifier("fokko", "table"))
	r.Error(err)
	r.ErrorIs(err, catalog.ErrNoSuchTable)
	r.ErrorContains(err, "Table does not exist: fokko.table")
}

func (r *RestCatalogSuite) TestRegisterTable200() {
	r.mux.HandleFunc("/v1/namespaces/fokko/register", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		var payload struct {
			Name        string `json:"name"`
			MetadataLoc string `json:"metadata-location"`
		}
		r.NoError(json.NewDecoder(req.Body).Decode(&payload))
		r.Equal("fokko2", payload.Name)
		r.Equal("s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json", payload.MetadataLoc)

		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
  "metadata-location": "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json",
  "metadata": {
    "format-version": 1,
    "table-uuid": "d55d9dda-6561-423a-8bfc-787980ce421f",
    "location": "s3://warehouse/database/table",
    "last-updated-ms": 1646787054459,
    "last-column-id": 2,
    "schema": {
      "type": "struct",
      "schema-id": 0,
      "fields": [
        {
          "id": 1,
          "name": "id",
          "required": false,
          "type": "int"
        },
        {
          "id": 2,
          "name": "data",
          "required": false,
          "type": "string"
        }
      ]
    },
    "current-schema-id": 0,
    "schemas": [
      {
        "type": "struct",
        "schema-id": 0,
        "fields": [
          {
            "id": 1,
            "name": "id",
            "required": false,
            "type": "int"
          },
          {
            "id": 2,
            "name": "data",
            "required": false,
            "type": "string"
          }
        ]
      }
    ],
    "partition-spec": [

    ],
    "default-spec-id": 0,
    "partition-specs": [
      {
        "spec-id": 0,
        "fields": [

        ]
      }
    ],
    "last-partition-id": 999,
    "default-sort-order-id": 0,
    "sort-orders": [
      {
        "order-id": 0,
        "fields": [

        ]
      }
    ],
    "properties": {
      "owner": "bryan",
      "write.metadata.compression-codec": "gzip"
    },
    "current-snapshot-id": 3497810964824022504,
    "refs": {
      "main": {
        "snapshot-id": 3497810964824022504,
        "type": "branch"
      }
    },
    "snapshots": [
      {
        "snapshot-id": 3497810964824022504,
        "timestamp-ms": 1646787054459,
        "summary": {
          "operation": "append",
          "spark.app.id": "local-1646787004168",
          "added-data-files": "1",
          "added-records": "1",
          "added-files-size": "697",
          "changed-partition-count": "1",
          "total-records": "1",
          "total-files-size": "697",
          "total-data-files": "1",
          "total-delete-files": "0",
          "total-position-deletes": "0",
          "total-equality-deletes": "0"
        },
        "manifest-list": "s3://warehouse/database/table/metadata/snap-3497810964824022504-1-c4f68204-666b-4e50-a9df-b10c34bf6b82.avro",
        "schema-id": 0
      }
    ],
    "snapshot-log": [
      {
        "timestamp-ms": 1646787054459,
        "snapshot-id": 3497810964824022504
      }
    ],
    "metadata-log": [
      {
        "timestamp-ms": 1646787031514,
        "metadata-file": "s3://warehouse/database/table/metadata/00000-88484a1c-00e5-4a07-a787-c0e7aeffa805.gz.metadata.json"
      }
    ]
  }
}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	tbl, err := cat.RegisterTable(context.Background(), catalog.ToIdentifier("fokko", "fokko2"), "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json")
	r.Require().NoError(err)

	r.Equal(catalog.ToIdentifier("fokko", "fokko2"), tbl.Identifier())
	r.Equal("s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json", tbl.MetadataLocation())
	r.EqualValues(1, tbl.Metadata().FormatVersion())
	r.Equal("d55d9dda-6561-423a-8bfc-787980ce421f", tbl.Metadata().TableUUID().String())
	r.Equal("bryan", tbl.Metadata().Properties()["owner"])
}

func (r *RestCatalogSuite) TestRegisterTableLabels() {
	r.mux.HandleFunc("/v1/namespaces/fokko/register", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}
		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/database/table/metadata/00001.metadata.json",
			"metadata": {
				"format-version": 1,
				"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
				"location": "s3://warehouse/database/table",
				"last-updated-ms": 1646787054459,
				"last-column-id": 2,
				"schema": {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]},
				"current-schema-id": 0,
				"schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]}],
				"partition-spec": [],
				"default-spec-id": 0,
				"partition-specs": [{"spec-id":0,"fields":[]}],
				"last-partition-id": 999,
				"default-sort-order-id": 0,
				"sort-orders": [{"order-id":0,"fields":[]}],
				"properties": {}
			},
			"config": {},
			"labels": {"object-labels": {"owner": "data-eng"}, "fields": [{"field-id": 2, "labels": {"classification": "pii"}}]}
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	tbl, err := cat.RegisterTable(context.Background(), catalog.ToIdentifier("fokko", "fokko2"),
		"s3://warehouse/database/table/metadata/00001.metadata.json")
	r.Require().NoError(err)

	labels := tbl.Labels()
	r.Require().NotNil(labels)
	r.Equal(iceberg.Properties{"owner": "data-eng"}, labels.Object())
	r.Equal(iceberg.Properties{"classification": "pii"}, labels.Field(2))
}

func (r *RestCatalogSuite) TestRegisterTable404() {
	r.mux.HandleFunc("/v1/namespaces/nonexistent/register", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		var payload struct {
			Name        string `json:"name"`
			MetadataLoc string `json:"metadata-location"`
		}

		r.NoError(json.NewDecoder(req.Body).Decode(&payload))
		r.Equal("fokko2", payload.Name)
		r.Equal("s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json", payload.MetadataLoc)
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{
			  "error": {
				"message": "The given namespace does not exist",
			    "type": "NoSuchNamespaceException",
			    "code": 404
			  }
			}`))
	})
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.RegisterTable(context.Background(), catalog.ToIdentifier("nonexistent", "fokko2"), "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json")
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.ErrorContains(err, "The given namespace does not exist")
}

func (r *RestCatalogSuite) TestRegisterTable409() {
	r.mux.HandleFunc("/v1/namespaces/fokko/register", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		var payload struct {
			Name        string `json:"name"`
			MetadataLoc string `json:"metadata-location"`
		}

		r.NoError(json.NewDecoder(req.Body).Decode(&payload))
		r.Equal("alreadyexist", payload.Name)
		r.Equal("s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json", payload.MetadataLoc)
		w.WriteHeader(http.StatusConflict)
		w.Write([]byte(`{
			"error": {
				"message": "The given table already exists",
				"type": "AlreadyExistsException",
				"code": 409
			}
		}`))
	})
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.RegisterTable(context.Background(), catalog.ToIdentifier("fokko", "alreadyexist"), "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json")
	r.ErrorIs(err, catalog.ErrTableAlreadyExists)
	r.ErrorContains(err, "The given table already exists")
}

func (r *RestCatalogSuite) TestListViews200() {
	customPageSize := 100
	namespace := "accounting"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/views", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		pageToken := req.URL.Query().Get("pageToken")
		pageSize := req.URL.Query().Get("pageSize")
		r.Equal("", pageToken)
		r.Equal(strconv.Itoa(customPageSize), pageSize)

		json.NewEncoder(w).Encode(map[string]any{
			"identifiers": []any{
				map[string]any{
					"namespace": []string{"accounting", "tax"},
					"name":      "paid",
				},
				map[string]any{
					"namespace": []string{"accounting", "tax"},
					"name":      "owed",
				},
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)
	// Passing in a custom page size through context
	ctx := cat.SetPageSize(context.Background(), customPageSize)

	var lastErr error
	views := make([]table.Identifier, 0)
	iter := cat.ListViews(ctx, catalog.ToIdentifier(namespace))

	for view, err := range iter {
		views = append(views, view)
		if err != nil {
			lastErr = err
			r.FailNow("unexpected error:", err)
		}
	}

	r.Equal([]table.Identifier{
		{"accounting", "tax", "paid"},
		{"accounting", "tax", "owed"},
	}, views)
	r.Require().NoError(lastErr)
}

func (r *RestCatalogSuite) TestListViewsPagination() {
	defaultPageSize := 20
	namespace := "accounting"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/views", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		pageToken := req.URL.Query().Get("pageToken")
		pageSize := req.URL.Query().Get("pageSize")
		r.Equal(strconv.Itoa(defaultPageSize), pageSize)

		var response map[string]any
		switch pageToken {
		case "":
			response = map[string]any{
				"identifiers": []any{
					map[string]any{
						"namespace": []string{"accounting", "tax"},
						"name":      "paid1",
					},
					map[string]any{
						"namespace": []string{"accounting", "tax"},
						"name":      "paid2",
					},
				},
				"next-page-token": "token1",
			}
		case "token1":
			r.Equal("token1", pageToken)
			response = map[string]any{
				"identifiers": []any{
					map[string]any{
						"namespace": []string{"accounting", "tax"},
						"name":      "pending1",
					},
					map[string]any{
						"namespace": []string{"accounting", "tax"},
						"name":      "pending2",
					},
				},
				"next-page-token": "token2",
			}
		default:
			r.Equal("token2", pageToken)
			response = map[string]any{
				"identifiers": []any{
					map[string]any{
						"namespace": []string{"accounting", "tax"},
						"name":      "owned",
					},
				},
			}
		}

		json.NewEncoder(w).Encode(response)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	var lastErr error
	views := make([]table.Identifier, 0)
	iter := cat.ListViews(context.Background(), catalog.ToIdentifier(namespace))
	for view, err := range iter {
		views = append(views, view)
		if err != nil {
			lastErr = err
			r.FailNow("unexpected error:", err)
		}
	}

	r.Equal([]table.Identifier{
		{"accounting", "tax", "paid1"},
		{"accounting", "tax", "paid2"},
		{"accounting", "tax", "pending1"},
		{"accounting", "tax", "pending2"},
		{"accounting", "tax", "owned"},
	}, views)
	r.Require().NoError(lastErr)
}

func (r *RestCatalogSuite) TestListTablesZeroPageSizeNotSent() {
	namespace := "examples"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.Equal("", req.URL.Query().Get("pageSize"), "pageSize must not be sent when set to 0")
		json.NewEncoder(w).Encode(map[string]any{"identifiers": []any{}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	ctx := cat.SetPageSize(context.Background(), 0)
	for _, err := range cat.ListTables(ctx, catalog.ToIdentifier(namespace)) {
		r.Require().NoError(err)
	}
}

func (r *RestCatalogSuite) TestListNamespacesZeroPageSizeNotSent() {
	r.mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.Equal("", req.URL.Query().Get("pageSize"), "pageSize must not be sent when set to 0")
		json.NewEncoder(w).Encode(map[string]any{"namespaces": []any{}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	ctx := cat.SetPageSize(context.Background(), 0)
	_, err = cat.ListNamespaces(ctx, nil)
	r.Require().NoError(err)
}

func (r *RestCatalogSuite) TestListViewsZeroPageSizeNotSent() {
	namespace := "accounting"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/views", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.Equal("", req.URL.Query().Get("pageSize"), "pageSize must not be sent when set to 0")
		json.NewEncoder(w).Encode(map[string]any{"identifiers": []any{}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	ctx := cat.SetPageSize(context.Background(), 0)
	for _, err := range cat.ListViews(ctx, catalog.ToIdentifier(namespace)) {
		r.Require().NoError(err)
	}
}

func (r *RestCatalogSuite) TestListViewsPaginationErrorOnSubsequentPage() {
	namespace := "accounting"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/views", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		pageToken := req.URL.Query().Get("pageToken")

		// First page succeeds
		if pageToken == "" {
			json.NewEncoder(w).Encode(map[string]any{
				"identifiers": []any{
					map[string]any{
						"namespace": []string{"accounting", "tax"},
						"name":      "paid1",
					},
					map[string]any{
						"namespace": []string{"accounting", "tax"},
						"name":      "paid2",
					},
				},
				"next-page-token": "token1",
			})

			return
		}

		// Second page fails with an error
		if pageToken == "token1" {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]any{
					"message": "Token expired or invalid",
					"type":    "NoSuchPageTokenException",
					"code":    404,
				},
			})

			return
		}

		r.Fail("unexpected page token:", pageToken)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	views := make([]table.Identifier, 0)
	var lastErr error
	iter := cat.ListViews(context.Background(), catalog.ToIdentifier(namespace))
	for view, err := range iter {
		if err != nil {
			lastErr = err

			break
		}
		views = append(views, view)
	}

	// Check that we got the views from the first page
	r.Equal([]table.Identifier{
		{"accounting", "tax", "paid1"},
		{"accounting", "tax", "paid2"},
	}, views)

	// Check that we got the error from the second page
	r.Error(lastErr)
	r.ErrorContains(lastErr, "Token expired or invalid")
}

func (r *RestCatalogSuite) TestListViews404() {
	namespace := "nonexistent"
	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/views", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "The given namespace does not exist",
				"type":    "NoSuchNamespaceException",
				"code":    404,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	var lastErr error
	iter := cat.ListViews(context.Background(), catalog.ToIdentifier(namespace))
	views := make([]table.Identifier, 0)
	for view, err := range iter {
		views = append(views, view)
		if err != nil {
			lastErr = err
		}
	}
	r.ErrorIs(lastErr, catalog.ErrNoSuchNamespace)
	r.ErrorContains(lastErr, "The given namespace does not exist")
}

func (r *RestCatalogSuite) TestDropView204() {
	r.mux.HandleFunc("/v1/namespaces/fokko/views/fokko2", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodDelete, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNoContent)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.DropView(context.Background(), catalog.ToIdentifier("fokko", "fokko2"))
	r.NoError(err)
}

func (r *RestCatalogSuite) TestDropView404() {
	r.mux.HandleFunc("/v1/namespaces/fokko/views/nonexistent", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodDelete, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		errorResponse := map[string]any{
			"error": map[string]any{
				"message": "The given view does not exist",
				"type":    "NoSuchViewException",
				"code":    404,
			},
		}
		json.NewEncoder(w).Encode(errorResponse)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.DropView(context.Background(), catalog.ToIdentifier("fokko", "nonexistent"))
	r.Error(err)
	r.ErrorIs(err, catalog.ErrNoSuchView)
	r.ErrorContains(err, "The given view does not exist")
}

func (r *RestCatalogSuite) TestCheckViewExists204() {
	r.mux.HandleFunc("/v1/namespaces/fokko/views/fokko2", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodHead, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}
		w.WriteHeader(http.StatusNoContent)
	})
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	exists, err := cat.CheckViewExists(context.Background(), catalog.ToIdentifier("fokko", "fokko2"))
	r.Require().NoError(err)
	r.Require().True(exists)
}

func (r *RestCatalogSuite) TestCheckViewExists404() {
	r.mux.HandleFunc("/v1/namespaces/fokko/views/nonexistent", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodHead, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		err := json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "The given view does not exist",
				"type":    "NoSuchViewException",
				"code":    404,
			},
		})
		if err != nil {
			return
		}
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	exists, err := cat.CheckViewExists(context.Background(), catalog.ToIdentifier("fokko", "nonexistent"))
	r.Require().NoError(err)
	r.False(exists)
}

func (r *RestCatalogSuite) TestLoadView200() {
	r.mux.HandleFunc("/v1/namespaces/fokko/views/myview", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Write([]byte(`{
			"metadata-location": "s3://bucket/warehouse/default.db/event_agg/metadata/00001.metadata.json",
			"metadata": {
				"view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
				"format-version": 1,
				"location": "s3://bucket/warehouse/default.db/event_agg",
				"current-version-id": 1,
				"properties": {
					"comment": "Daily event counts"
				},
				"versions": [{
					"version-id": 1,
					"timestamp-ms": 1573518431292,
					"schema-id": 1,
					"default-catalog": "prod",
					"default-namespace": ["default"],
					"summary": {
						"engine-name": "Spark",
						"engine-version": "3.3.2"
					},
					"representations": [{
						"type": "sql",
						"sql": "SELECT COUNT(1), CAST(event_ts AS DATE) FROM events GROUP BY 2",
						"dialect": "spark"
					}]
				}],
				"schemas": [{
					"schema-id": 1,
					"type": "struct",
					"fields": [
						{"id": 1, "name": "event_count", "required": false, "type": "int"},
						{"id": 2, "name": "event_date", "required": false, "type": "date"}
					]
				}],
				"version-log": [{
					"timestamp-ms": 1573518431292,
					"version-id": 1
				}]
			},
			"config": {}
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	v, err := cat.LoadView(context.Background(), catalog.ToIdentifier("fokko", "myview"))
	r.Require().NoError(err)

	r.Equal(table.Identifier{"fokko", "myview"}, v.Identifier())
	r.Equal("s3://bucket/warehouse/default.db/event_agg/metadata/00001.metadata.json", v.MetadataLocation())

	metadata := v.Metadata()
	r.Equal(uuid.MustParse("fa6506c3-7681-40c8-86dc-e36561f83385"), metadata.ViewUUID())
	r.Equal(1, metadata.FormatVersion())
	r.Equal("s3://bucket/warehouse/default.db/event_agg", metadata.Location())
	r.Equal("Daily event counts", metadata.Properties()["comment"])

	currentVersion := metadata.CurrentVersion()
	r.NotNil(currentVersion)
	r.EqualValues(1, currentVersion.VersionID)
	r.Equal(1, currentVersion.SchemaID)
	r.EqualValues(1573518431292, currentVersion.TimestampMS)
	r.Equal("Spark", currentVersion.Summary["engine-name"])
	r.Len(currentVersion.Representations, 1)
	r.Equal("sql", currentVersion.Representations[0].Type)
	r.Equal("spark", currentVersion.Representations[0].Dialect)

	r.Nil(v.Labels(), "no labels in response should surface as nil")
}

func (r *RestCatalogSuite) TestLoadViewLabels() {
	r.mux.HandleFunc("/v1/namespaces/fokko/views/myview", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		w.Write([]byte(`{
			"metadata-location": "s3://bucket/warehouse/default.db/event_agg/metadata/00001.metadata.json",
			"metadata": {
				"view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
				"format-version": 1,
				"location": "s3://bucket/warehouse/default.db/event_agg",
				"current-version-id": 1,
				"properties": {},
				"versions": [{
					"version-id": 1,
					"timestamp-ms": 1573518431292,
					"schema-id": 1,
					"default-catalog": "prod",
					"default-namespace": ["default"],
					"summary": {"engine-name": "Spark"},
					"representations": [{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}]
				}],
				"schemas": [{"schema-id": 1, "type": "struct", "fields": [
					{"id": 1, "name": "event_count", "required": false, "type": "int"},
					{"id": 2, "name": "event_date", "required": false, "type": "date"}
				]}],
				"version-log": [{"timestamp-ms": 1573518431292, "version-id": 1}]
			},
			"config": {},
			"labels": {
				"object-labels": {"owner": "analytics"},
				"fields": [{"field-id": 2, "labels": {"classification": "internal"}}]
			}
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	v, err := cat.LoadView(context.Background(), catalog.ToIdentifier("fokko", "myview"))
	r.Require().NoError(err)

	labels := v.Labels()
	r.Require().NotNil(labels)
	r.Equal(iceberg.Properties{"owner": "analytics"}, labels.Object())
	r.Equal(iceberg.Properties{"classification": "internal"}, labels.Field(2))
	r.Nil(labels.Field(1)) // field present in schema but unlabeled
}

func (r *RestCatalogSuite) TestLoadView404() {
	r.mux.HandleFunc("/v1/namespaces/fokko/views/nonexistent", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "View does not exist: fokko.nonexistent",
				"type":    "NoSuchViewException",
				"code":    404,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.LoadView(context.Background(), catalog.ToIdentifier("fokko", "nonexistent"))
	r.Error(err)
	r.ErrorIs(err, catalog.ErrNoSuchView)
	r.ErrorContains(err, "View does not exist: fokko.nonexistent")
}

type RestTLSCatalogSuite struct {
	suite.Suite

	srv *httptest.Server
	mux *http.ServeMux

	configVals       url.Values
	configAuthHeader string
}

func (r *RestTLSCatalogSuite) SetupTest() {
	r.mux = http.NewServeMux()

	r.mux.HandleFunc("/v1/config", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}
		r.configVals = req.URL.Query()
		r.configAuthHeader = req.Header.Get("Authorization")

		json.NewEncoder(w).Encode(map[string]any{
			"defaults":  map[string]any{},
			"overrides": map[string]any{},
			"endpoints": rest.AllEndpointStrings,
		})
	})

	r.srv = httptest.NewTLSServer(r.mux)
}

func (r *RestTLSCatalogSuite) TearDownTest() {
	r.srv.Close()
	r.srv = nil
	r.mux = nil
	r.configVals = nil
	r.configAuthHeader = ""
}

func (r *RestTLSCatalogSuite) TestSSLFail() {
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Nil(cat)

	r.ErrorContains(err, "tls: failed to verify certificate")
}

func (r *RestTLSCatalogSuite) TestSSLLoadRegisteredCatalog() {
	ctx := context.Background()
	cat, err := catalog.Load(ctx, "foobar", iceberg.Properties{
		"uri":                  r.srv.URL,
		"warehouse":            "s3://some-bucket",
		"token":                TestToken,
		"rest.tls.skip-verify": "true",
	})
	r.NoError(err)

	r.NotNil(cat)
	r.Equal(r.configVals.Get("warehouse"), "s3://some-bucket")
	r.Equal("Bearer "+TestToken, r.configAuthHeader)
}

func (r *RestTLSCatalogSuite) TestSSLConfig() {
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken),
		rest.WithWarehouseLocation("s3://some-bucket"),
		rest.WithTLSConfig(&tls.Config{InsecureSkipVerify: true}))
	r.NoError(err)

	r.NotNil(cat)
	r.Equal(r.configVals.Get("warehouse"), "s3://some-bucket")
}

func (r *RestTLSCatalogSuite) TestSSLCerts() {
	certs := x509.NewCertPool()
	for _, c := range r.srv.TLS.Certificates {
		roots, err := x509.ParseCertificates(c.Certificate[len(c.Certificate)-1])
		r.Require().NoError(err)
		for _, root := range roots {
			certs.AddCert(root)
		}
	}

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken),
		rest.WithWarehouseLocation("s3://some-bucket"),
		rest.WithTLSConfig(&tls.Config{RootCAs: certs}))
	r.NoError(err)

	r.NotNil(cat)
	r.Equal(r.configVals.Get("warehouse"), "s3://some-bucket")
}

func TestClientScopeBeatsServerDefaultScope(t *testing.T) {
	var scopes []string

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, r.ParseForm())
		scopes = append(scopes, r.PostForm.Get("scope"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"some_jwt_token","token_type":"Bearer","expires_in":3600}`))
	})
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"defaults":{"scope":"server-scope"},"overrides":{}}`))
	})
	mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"namespaces":[]}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL,
		rest.WithCredential(TestCreds), rest.WithScope("client-scope"))
	require.NoError(t, err)
	defer cat.Close()

	_, err = cat.ListNamespaces(context.Background(), nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"client-scope", "client-scope"}, scopes)
}

func TestRestCatalog(t *testing.T) {
	suite.Run(t, new(RestCatalogSuite))
	suite.Run(t, new(RestTLSCatalogSuite))
}

type errorResponse struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    int    `json:"code"`
}

type createViewRequest struct {
	Name        string             `json:"name"`
	Schema      *iceberg.Schema    `json:"schema"`
	Props       iceberg.Properties `json:"properties"`
	ViewVersion struct {
		VersionID       int               `json:"version-id"`
		TimestampMs     int64             `json:"timestamp-ms"`
		SchemaID        int               `json:"schema-id"`
		Summary         map[string]string `json:"summary"`
		Representations []struct {
			Type    string `json:"type"`
			SQL     string `json:"sql"`
			Dialect string `json:"dialect"`
		} `json:"representations"`
		DefaultCatalog   string   `json:"default-catalog"`
		DefaultNamespace []string `json:"default-namespace"`
	} `json:"view-version"`
}

var (
	exampleViewSQL          = "SELECT * FROM table"
	exampleViewMetadataJSON = fmt.Sprintf(`{
		"view-uuid": "a1b2c3d4-e5f6-7890-1234-567890abcdef",
		"format-version": 1,
		"location": "metadata-location",
		"current-version-id": 1,
		"versions": [
		  {
			"version-id": 1,
			"timestamp-ms": 0,
			"schema-id": 0,
			"summary": {"engine-name": "iceberg-go"},
			"representations": [
			  {
				"type": "sql",
				"sql": "%s",
				"dialect": "default"
			  }
			],
			"default-namespace": ["ns"],
			"default-catalog": "default-catalog"
		  }
		],
		"version-log": [
		  {
			"version-id": 1,
			"timestamp-ms": 0
		  }
		],
		"schemas": [
		  {
			"type": "struct",
			"fields": [
			  {
				"id": 1,
				"name": "id",
				"type": "int",
				"required": true
			  }
			],
			"identifier-field-ids": [1],
			"schema-id": 0
		  }
		],
		"properties": {}
	}`, exampleViewSQL)

	createViewRestExample = fmt.Sprintf(`{
	"metadata-location": "metadata-location",
	"metadata": %s,
	"config": {
        "comment":     "Example view created via REST catalog",
		"owner":       "admin",
		"view-format": "iceberg"
    }
}`, exampleViewMetadataJSON)
)

func (r *RestCatalogSuite) TestRequestPathsEncodeNamesAndBodiesRemainRaw() {
	const objectName = "a b+c"

	type namedPayload struct {
		Name string `json:"name"`
	}
	type updatePayload struct {
		Identifier namedPayload `json:"identifier"`
	}

	decodePayload := func(req *http.Request, payload any) bool {
		return r.NoError(json.NewDecoder(req.Body).Decode(payload))
	}
	writeTableResponse := func(w http.ResponseWriter) {
		_, err := w.Write([]byte(createTableRestExample))
		r.NoError(err)
	}

	r.mux.HandleFunc("/v1/namespaces/create-ns/tables", func(w http.ResponseWriter, req *http.Request) {
		r.Equal("/v1/namespaces/create-ns/tables", req.URL.EscapedPath())

		var payload namedPayload
		if !decodePayload(req, &payload) {
			return
		}
		r.Equal(objectName, payload.Name)
		writeTableResponse(w)
	})

	r.mux.HandleFunc("/v1/namespaces/register-ns/register", func(w http.ResponseWriter, req *http.Request) {
		r.Equal("/v1/namespaces/register-ns/register", req.URL.EscapedPath())

		var payload namedPayload
		if !decodePayload(req, &payload) {
			return
		}
		r.Equal(objectName, payload.Name)
		writeTableResponse(w)
	})

	for _, namespace := range []string{"commit-ns", "update-ns"} {
		r.mux.HandleFunc("/v1/namespaces/"+namespace+"/tables/", func(w http.ResponseWriter, req *http.Request) {
			r.Equal("/v1/namespaces/"+namespace+"/tables/a%20b%2Bc", req.URL.EscapedPath())

			var payload updatePayload
			if !decodePayload(req, &payload) {
				return
			}
			r.Equal(objectName, payload.Identifier.Name)
			writeTableResponse(w)
		})
	}

	r.mux.HandleFunc("/v1/namespaces/view-ns/views/", func(w http.ResponseWriter, req *http.Request) {
		r.Equal("/v1/namespaces/view-ns/views/a%20b%2Bc", req.URL.EscapedPath())

		var payload updatePayload
		if !decodePayload(req, &payload) {
			return
		}
		r.Equal(objectName, payload.Identifier.Name)

		_, err := w.Write([]byte(createViewRestExample))
		r.NoError(err)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.Require().NoError(err)
	ctx := context.Background()

	_, err = cat.CreateTable(ctx, table.Identifier{"create-ns", objectName}, tableSchemaSimple)
	r.Require().NoError(err)

	_, err = cat.RegisterTable(ctx, table.Identifier{"register-ns", objectName}, "metadata.json")
	r.Require().NoError(err)

	_, _, err = cat.CommitTable(ctx, table.Identifier{"commit-ns", objectName}, nil, nil)
	r.Require().NoError(err)

	_, err = cat.UpdateTable(ctx, table.Identifier{"update-ns", objectName}, nil, nil)
	r.Require().NoError(err)

	_, err = cat.UpdateView(ctx, table.Identifier{"view-ns", objectName}, nil, nil)
	r.Require().NoError(err)
}

func (r *RestCatalogSuite) TestCreateView200() {
	ns := "ns"
	viewName := "a b+c"
	identifier := table.Identifier{ns, viewName}
	schema := iceberg.NewSchemaWithIdentifiers(0, []int{1}, iceberg.NestedField{
		ID:       1,
		Name:     "id",
		Type:     iceberg.PrimitiveTypes.Int32,
		Required: true,
	})
	config := iceberg.Properties{
		"comment":     "Example view created via REST catalog",
		"owner":       "admin",
		"view-format": "iceberg",
	}
	reprs := []view.Representation{view.NewRepresentation(view.Representation{SQL: exampleViewSQL, Dialect: "default"})}
	version, err := view.NewVersion(1, 0, reprs, table.Identifier{ns},
		view.WithDefaultViewCatalog("default-catalog"),
		view.WithTimestampMS(0))
	r.Require().NoError(err)
	uuidVal, _ := uuid.Parse("a1b2c3d4-e5f6-7890-1234-567890abcdef")
	expectedViewMD, err := view.NewMetadataWithUUID(version, schema, "metadata-location", iceberg.Properties{}, uuidVal)
	r.Require().NoError(err)

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/views", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)
		r.Equal("application/json", req.Header.Get("Content-Type"))

		var payload createViewRequest
		err := json.NewDecoder(req.Body).Decode(&payload)
		r.NoError(err)
		r.Equal(viewName, payload.Name)
		r.Equal(schema.ID, payload.Schema.ID)
		r.Equal(1, payload.ViewVersion.VersionID)
		r.Equal(0, payload.ViewVersion.SchemaID)
		r.Equal("sql", payload.ViewVersion.Representations[0].Type)
		r.Equal(exampleViewSQL, payload.ViewVersion.Representations[0].SQL)
		r.Equal("default", payload.ViewVersion.Representations[0].Dialect)
		r.Equal("default-catalog", payload.ViewVersion.DefaultCatalog)
		r.Equal([]string{ns}, payload.ViewVersion.DefaultNamespace)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(createViewRestExample))
	})

	ctlg, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.NoError(err)

	createdView, err := ctlg.CreateView(context.Background(), identifier, version, schema, catalog.WithViewProperties(config))
	r.NoError(err)
	r.Equal("metadata-location", createdView.MetadataLocation())
	r.True(expectedViewMD.Equals(createdView.Metadata()))
}

func (r *RestCatalogSuite) TestCreateViewDefaultsMissingNamespace() {
	const namespace = "ns"
	identifier := table.Identifier{namespace, "view"}
	version, err := view.NewVersion(
		99,
		0,
		[]view.Representation{view.NewRepresentation(view.Representation{SQL: exampleViewSQL, Dialect: "default"})},
		nil,
	)
	r.Require().NoError(err)

	r.mux.HandleFunc("/v1/namespaces/"+namespace+"/views", func(w http.ResponseWriter, req *http.Request) {
		var payload createViewRequest
		r.NoError(json.NewDecoder(req.Body).Decode(&payload))
		r.Equal(1, payload.ViewVersion.VersionID)
		r.Equal([]string{namespace}, payload.ViewVersion.DefaultNamespace)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(createViewRestExample))
		r.NoError(err)
	})

	ctlg, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.Require().NoError(err)

	_, err = ctlg.CreateView(context.Background(), identifier, version, iceberg.NewSchema(0))
	r.Require().NoError(err)
	r.Nil(version.DefaultNamespace)
	r.Equal(int64(99), version.VersionID)
}

func (r *RestCatalogSuite) TestCreateViewRejectsNilVersion() {
	ctlg, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.Require().NoError(err)

	_, err = ctlg.CreateView(
		context.Background(),
		table.Identifier{"ns", "view"},
		nil,
		iceberg.NewSchema(0),
	)
	r.ErrorIs(err, iceberg.ErrInvalidArgument)
}

func (r *RestCatalogSuite) TestCreateView409() {
	ns := "ns"
	viewName := "view"
	identifier := table.Identifier{ns, viewName}
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:       1,
		Name:     "id",
		Type:     iceberg.PrimitiveTypes.Int32,
		Required: true,
	})
	sql := "SELECT * FROM table"
	reprs := []view.Representation{view.NewRepresentation(view.Representation{SQL: sql, Dialect: "default"})}
	version, err := view.NewVersion(1, 1, reprs, table.Identifier{ns})
	r.Require().NoError(err)

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/views", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(errorResponse{
			Message: "The given view already exists",
			Type:    "AlreadyExistsException",
			Code:    409,
		})
	})

	ctlg, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.NoError(err)

	_, err = ctlg.CreateView(context.Background(), identifier, version, schema)
	r.Error(err)
	r.ErrorIs(err, catalog.ErrViewAlreadyExists)
}

func (r *RestCatalogSuite) TestCreateView404() {
	ns := "ns"
	viewName := "view"
	identifier := table.Identifier{ns, viewName}
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID:       1,
		Name:     "id",
		Type:     iceberg.PrimitiveTypes.Int32,
		Required: true,
	})
	sql := "SELECT * FROM table"
	reprs := []view.Representation{
		view.NewRepresentation(view.Representation{SQL: sql, Dialect: "spark"}),
	}
	version, err := view.NewVersion(1, 1, reprs, table.Identifier{ns})
	r.Require().NoError(err)

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/views", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(errorResponse{
			Message: "namespace does not exist",
			Type:    "NoSuchNamespaceException",
			Code:    404,
		})
	})

	ctlg, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.NoError(err)

	_, err = ctlg.CreateView(context.Background(), identifier, version, schema)
	r.Error(err)
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
}

func (r *RestCatalogSuite) TestRegisterView200() {
	const (
		ns          = "fokko"
		viewName    = "a b+c"
		metadataLoc = "s3://bucket/warehouse/fokko.db/myview/metadata/00001.metadata.json"
	)
	identifier := table.Identifier{ns, viewName}

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/register-view", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		var payload struct {
			Name        string `json:"name"`
			MetadataLoc string `json:"metadata-location"`
		}
		r.NoError(json.NewDecoder(req.Body).Decode(&payload))
		r.Equal(viewName, payload.Name)
		r.Equal(metadataLoc, payload.MetadataLoc)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, `{"metadata-location": %q, "metadata": %s, "config": {}}`,
			metadataLoc, exampleViewMetadataJSON)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	v, err := cat.RegisterView(context.Background(), identifier, metadataLoc)
	r.Require().NoError(err)

	r.Equal(identifier, v.Identifier())
	r.Equal(metadataLoc, v.MetadataLocation())
	r.Equal(uuid.MustParse("a1b2c3d4-e5f6-7890-1234-567890abcdef"), v.Metadata().ViewUUID())
	r.EqualValues(1, v.Metadata().CurrentVersionID())
	r.Equal(exampleViewSQL, v.Metadata().CurrentVersion().Representations[0].SQL)
}

func (r *RestCatalogSuite) TestRegisterViewLabels() {
	const (
		ns          = "fokko"
		viewName    = "myview"
		metadataLoc = "s3://bucket/warehouse/fokko.db/myview/metadata/00001.metadata.json"
	)

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/register-view", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"metadata-location": %q, "metadata": %s, "config": {}, "labels": {"object-labels": {"owner": "analytics"}}}`,
			metadataLoc, exampleViewMetadataJSON)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	v, err := cat.RegisterView(context.Background(), table.Identifier{ns, viewName}, metadataLoc)
	r.Require().NoError(err)

	labels := v.Labels()
	r.Require().NotNil(labels)
	r.Equal(iceberg.Properties{"owner": "analytics"}, labels.Object())
}

func (r *RestCatalogSuite) TestCreateViewLabels() {
	ns := "ns"
	viewName := "view"
	metadataLoc := "s3://bucket/warehouse/ns.db/view/metadata/00001.metadata.json"
	identifier := table.Identifier{ns, viewName}
	schema := iceberg.NewSchemaWithIdentifiers(0, []int{1}, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	reprs := []view.Representation{view.NewRepresentation(view.Representation{SQL: exampleViewSQL, Dialect: "default"})}
	version, err := view.NewVersion(1, 0, reprs, table.Identifier{ns},
		view.WithDefaultViewCatalog("default-catalog"), view.WithTimestampMS(0))
	r.Require().NoError(err)

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/views", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"metadata-location": %q, "metadata": %s, "config": {}, "labels": {"object-labels": {"owner": "analytics"}, "fields": [{"field-id": 1, "labels": {"classification": "internal"}}]}}`,
			metadataLoc, exampleViewMetadataJSON)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.Require().NoError(err)

	v, err := cat.CreateView(context.Background(), identifier, version, schema)
	r.Require().NoError(err)

	labels := v.Labels()
	r.Require().NotNil(labels)
	r.Equal(iceberg.Properties{"owner": "analytics"}, labels.Object())
	r.Equal(iceberg.Properties{"classification": "internal"}, labels.Field(1))
}

func (r *RestCatalogSuite) TestUpdateViewLabels() {
	ns := "ns"
	viewName := "view"
	metadataLoc := "s3://bucket/warehouse/ns.db/view/metadata/00002.metadata.json"

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/views/"+viewName, func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"metadata-location": %q, "metadata": %s, "config": {}, "labels": {"object-labels": {"owner": "analytics"}, "fields": [{"field-id": 1, "labels": {"classification": "internal"}}]}}`,
			metadataLoc, exampleViewMetadataJSON)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.Require().NoError(err)

	v, err := cat.UpdateView(context.Background(), table.Identifier{ns, viewName}, nil, nil)
	r.Require().NoError(err)

	labels := v.Labels()
	r.Require().NotNil(labels)
	r.Equal(iceberg.Properties{"owner": "analytics"}, labels.Object())
	r.Equal(iceberg.Properties{"classification": "internal"}, labels.Field(1))
}

func (r *RestCatalogSuite) TestRegisterView404() {
	const (
		ns          = "nonexistent"
		viewName    = "myview"
		metadataLoc = "s3://bucket/warehouse/nonexistent.db/myview/metadata/00001.metadata.json"
	)

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/register-view", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{"error": errorResponse{
			Message: "The given namespace does not exist",
			Type:    "NoSuchNamespaceException",
			Code:    404,
		}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.RegisterView(context.Background(), catalog.ToIdentifier(ns, viewName), metadataLoc)
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.ErrorContains(err, "The given namespace does not exist")
}

func (r *RestCatalogSuite) TestRegisterView409() {
	const (
		ns          = "fokko"
		viewName    = "alreadyexists"
		metadataLoc = "s3://bucket/warehouse/fokko.db/alreadyexists/metadata/00001.metadata.json"
	)

	r.mux.HandleFunc("/v1/namespaces/"+ns+"/register-view", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(map[string]any{"error": errorResponse{
			Message: "The given view already exists",
			Type:    "AlreadyExistsException",
			Code:    409,
		}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.RegisterView(context.Background(), catalog.ToIdentifier(ns, viewName), metadataLoc)
	r.ErrorIs(err, catalog.ErrViewAlreadyExists)
	r.ErrorContains(err, "The given view already exists")
}

func (r *RestCatalogSuite) TestRenameView204() {
	const metadataLoc = "s3://bucket/warehouse/example.db/destination/metadata/00001.metadata.json"

	r.mux.HandleFunc("/v1/views/rename", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		var payload struct {
			Source struct {
				Namespace []string `json:"namespace"`
				Name      string   `json:"name"`
			} `json:"source"`
			Destination struct {
				Namespace []string `json:"namespace"`
				Name      string   `json:"name"`
			} `json:"destination"`
		}
		r.NoError(json.NewDecoder(req.Body).Decode(&payload))
		r.Equal([]string{"example"}, payload.Source.Namespace)
		r.Equal("source", payload.Source.Name)
		r.Equal([]string{"example"}, payload.Destination.Namespace)
		r.Equal("destination", payload.Destination.Name)

		w.WriteHeader(http.StatusNoContent)
	})

	// Mock the load view endpoint for loading the renamed view.
	r.mux.HandleFunc("/v1/namespaces/example/views/destination", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodGet, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"metadata-location": %q, "metadata": %s, "config": {}}`,
			metadataLoc, exampleViewMetadataJSON)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	fromIdent := catalog.ToIdentifier("example", "source")
	toIdent := catalog.ToIdentifier("example", "destination")

	renamed, err := cat.RenameView(context.Background(), fromIdent, toIdent)
	r.Require().NoError(err)

	r.Equal(toIdent, renamed.Identifier())
	r.Equal(metadataLoc, renamed.MetadataLocation())
	r.Equal(uuid.MustParse("a1b2c3d4-e5f6-7890-1234-567890abcdef"), renamed.Metadata().ViewUUID())
	r.Equal(exampleViewSQL, renamed.Metadata().CurrentVersion().Representations[0].SQL)
}

func (r *RestCatalogSuite) TestRenameView404() {
	r.mux.HandleFunc("/v1/views/rename", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{"error": errorResponse{
			Message: "The given view does not exist",
			Type:    "NoSuchViewException",
			Code:    404,
		}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.RenameView(context.Background(),
		catalog.ToIdentifier("example", "source"), catalog.ToIdentifier("example", "destination"))
	r.ErrorIs(err, catalog.ErrNoSuchView)
	r.ErrorContains(err, "The given view does not exist")
}

func (r *RestCatalogSuite) TestRenameView404MissingNamespace() {
	r.mux.HandleFunc("/v1/views/rename", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{"error": errorResponse{
			Message: "Namespace does not exist: missing",
			Type:    "NoSuchNamespaceException",
			Code:    404,
		}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.RenameView(context.Background(),
		catalog.ToIdentifier("example", "source"), catalog.ToIdentifier("missing", "destination"))
	r.ErrorIs(err, catalog.ErrNoSuchNamespace)
	r.NotErrorIs(err, catalog.ErrNoSuchView)
}

func (r *RestCatalogSuite) TestRenameView409() {
	r.mux.HandleFunc("/v1/views/rename", func(w http.ResponseWriter, req *http.Request) {
		if !r.Equal(http.MethodPost, req.Method) {
			return
		}

		for k, v := range TestHeaders {
			r.Equal(v, req.Header.Values(k))
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(map[string]any{"error": errorResponse{
			Message: "The given view already exists",
			Type:    "AlreadyExistsException",
			Code:    409,
		}})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.RenameView(context.Background(),
		catalog.ToIdentifier("example", "source"), catalog.ToIdentifier("example", "destination"))
	r.ErrorIs(err, catalog.ErrViewAlreadyExists)
	r.ErrorContains(err, "The given view already exists")
}

type mockTransport struct {
	calls []struct {
		method, path string
	}
}

// RoundTrip implements http.RoundTripper.
func (m *mockTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	m.calls = append(m.calls, struct {
		method string
		path   string
	}{method: r.Method, path: r.URL.Path})

	return http.DefaultTransport.RoundTrip(r)
}

func (r *RestCatalogSuite) TestCatalogWithCustomTransport() {
	var transport mockTransport

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithCustomTransport(&transport))
	r.NoError(err)
	r.NotNil(cat)

	r.Len(transport.calls, 1)
	r.Equal("GET", transport.calls[0].method)
	r.Equal("/v1/config", transport.calls[0].path)

	// Not expected to succeed
	tbl, err := cat.LoadTable(context.Background(), table.Identifier{"namespace", "unknown"})
	r.Error(err)
	r.Nil(tbl)

	r.Len(transport.calls, 2)
	r.Equal("GET", transport.calls[1].method)
	r.Equal("/v1/namespaces/namespace/tables/unknown", transport.calls[1].path)
}

func (r *RestCatalogSuite) TestTableAndViewIdentifiersRequireNamespace() {
	var transport mockTransport

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithCustomTransport(&transport))
	r.Require().NoError(err)
	r.Require().Len(transport.calls, 1)

	_, err = cat.LoadTable(context.Background(), table.Identifier{"table"})
	r.ErrorIs(err, catalog.ErrNoSuchTable)

	_, err = cat.LoadView(context.Background(), table.Identifier{"view"})
	r.ErrorIs(err, catalog.ErrNoSuchView)
	r.NotErrorIs(err, catalog.ErrNoSuchTable)

	for _, ident := range []table.Identifier{
		{"namespace", ""},
		{"namespace", "."},
		{"namespace", ".."},
		{"namespace", "table/name"},
		{"namespace", "table\nname"},
	} {
		_, err = cat.LoadTable(context.Background(), ident)
		r.ErrorIs(err, catalog.ErrNoSuchTable)
	}

	for _, ident := range []table.Identifier{
		{"namespace", ""},
		{"namespace", "."},
		{"namespace", ".."},
		{"namespace", "view/name"},
		{"namespace", "view\nname"},
	} {
		_, err = cat.LoadView(context.Background(), ident)
		r.ErrorIs(err, catalog.ErrNoSuchView)
		r.NotErrorIs(err, catalog.ErrNoSuchTable)
	}

	_, err = cat.RenameTable(context.Background(), table.Identifier{"source"}, table.Identifier{"namespace", "destination"})
	r.ErrorIs(err, catalog.ErrNoSuchTable)

	_, err = cat.RenameTable(context.Background(), table.Identifier{"namespace", "source"}, table.Identifier{"destination"})
	r.ErrorIs(err, catalog.ErrNoSuchTable)

	_, err = cat.RenameView(context.Background(), table.Identifier{"source"}, table.Identifier{"namespace", "destination"})
	r.ErrorIs(err, catalog.ErrNoSuchView)

	_, err = cat.RenameView(context.Background(), table.Identifier{"namespace", "source"}, table.Identifier{"destination"})
	r.ErrorIs(err, catalog.ErrNoSuchView)

	err = cat.CommitTransaction(context.Background(), []table.TableCommit{
		{Identifier: table.Identifier{"table"}},
	})
	r.ErrorIs(err, catalog.ErrNoSuchTable)
	r.NotErrorIs(err, catalog.ErrMissingIdentifier)

	err = cat.CommitTransaction(context.Background(), []table.TableCommit{
		{Identifier: table.Identifier{"namespace", "table/name"}},
	})
	r.ErrorIs(err, catalog.ErrNoSuchTable)
	r.NotErrorIs(err, catalog.ErrMissingIdentifier)

	r.Len(transport.calls, 1)
}

func (r *RestTLSCatalogSuite) TestCatalogWithCustomTransportAndTlsConfig() {
	tlsConfig := tls.Config{InsecureSkipVerify: true}
	transport := http.Transport{}

	// expect failure connecting to TLS server without tls.Config
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL)
	r.Error(err)
	r.Nil(cat)

	// expect success connecting to TLS server with tls.Config
	cat, err = rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithTLSConfig(&tlsConfig))
	r.NoError(err)
	r.NotNil(cat)

	// expect failure connecting to TLS server with custom transport but no tls.Config
	cat, err = rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithCustomTransport(&transport))
	r.Error(err)
	r.Nil(cat)

	// expect success connecting to TLS server with tls.Config configured on provided transport
	transport.TLSClientConfig = &tlsConfig
	cat, err = rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithCustomTransport(&transport))
	r.NoError(err)
	r.NotNil(cat)

	// expect failure specifying WithTLSConfig and WithCustomTransport, which would result in shadowing the provided tls.Config
	cat, err = rest.NewCatalog(context.Background(), "rest", r.srv.URL, rest.WithTLSConfig(&tlsConfig), rest.WithCustomTransport(&transport))
	r.ErrorContains(err, "invalid catalog config with non-nil tlsConfig and transport")
	r.Nil(cat)
}

// tableMetadataV1JSON returns a minimal valid V1 table metadata JSON
// suitable for use in test server responses.
func tableMetadataV1JSON(tableUUID string) string {
	if tableUUID == "" {
		tableUUID = "bf289591-dcc0-4234-ad4f-5c3eed811a29"
	}

	return fmt.Sprintf(`{
		"format-version": 1,
		"table-uuid": "%s",
		"location": "s3://warehouse/db/tbl",
		"last-updated-ms": 1657810967051,
		"last-column-id": 3,
		"schema": {
			"type": "struct",
			"schema-id": 0,
			"fields": [
				{"id": 1, "name": "id", "required": true, "type": "long"},
				{"id": 2, "name": "data", "required": false, "type": "string"},
				{"id": 3, "name": "ts", "required": false, "type": "timestamp"}
			]
		},
		"current-schema-id": 0,
		"schemas": [{
			"type": "struct",
			"schema-id": 0,
			"fields": [
				{"id": 1, "name": "id", "required": true, "type": "long"},
				{"id": 2, "name": "data", "required": false, "type": "string"},
				{"id": 3, "name": "ts", "required": false, "type": "timestamp"}
			]
		}],
		"partition-spec": [],
		"default-spec-id": 0,
		"last-partition-id": 999,
		"default-sort-order-id": 0,
		"sort-orders": [{"order-id": 0, "fields": []}],
		"properties": {},
		"current-snapshot-id": -1,
		"refs": {},
		"snapshots": [],
		"snapshot-log": [],
		"metadata-log": []
	}`, tableUUID)
}

func (r *RestCatalogSuite) TestCreateTableStaged() {
	var createCalled bool
	var commitCalled bool
	var lastCreateBody map[string]any
	var lastCommitBody map[string]any

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	// Phase 1: staged create POST
	r.mux.HandleFunc("/v1/namespaces/db/tables", func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)

			return
		}
		createCalled = true
		json.NewDecoder(req.Body).Decode(&lastCreateBody)

		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/db/tbl/metadata/staged.json",
			"metadata": ` + tableMetadataV1JSON("") + `
		}`))
	})

	// Phase 2: commit POST — return metadata with the user's UUID
	// to simulate the server applying the assign-uuid update.
	testUUID := uuid.MustParse("12345678-1234-1234-1234-123456789abc")
	r.mux.HandleFunc("/v1/namespaces/db/tables/test_table", func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)

			return
		}
		commitCalled = true
		json.NewDecoder(req.Body).Decode(&lastCommitBody)

		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/db/tbl/metadata/v1.json",
			"metadata": ` + tableMetadataV1JSON(testUUID.String()) + `
		}`))
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String, Required: false},
	)

	tbl, err := cat.CreateTable(context.Background(),
		table.Identifier{"db", "test_table"},
		schema,
		catalog.WithStagedUpdates(
			table.NewAssignUUIDUpdate(testUUID),
		),
	)
	r.Require().NoError(err)
	r.NotNil(tbl)

	// Verify phase 1: create request had stage-create=true
	r.True(createCalled, "create endpoint should be called")
	stageCreate, _ := lastCreateBody["stage-create"].(bool)
	r.True(stageCreate, "stage-create should be true")

	// Verify payload
	r.Equal("test_table", lastCreateBody["name"])
	r.NotNil(lastCreateBody["schema"], "staged create should include schema")
	r.NotNil(lastCreateBody["write-order"], "staged create should include write-order")

	// Verify phase 2: commit request was sent
	r.True(commitCalled, "commit endpoint should be called")

	// Verify commit has assert-create requirement
	requirements, ok := lastCommitBody["requirements"].([]any)
	r.Require().True(ok, "commit should have requirements")
	r.Require().Len(requirements, 1)
	req0 := requirements[0].(map[string]any)
	r.Equal("assert-create", req0["type"])

	// Verify commit updates: server-derived first, user staged last.
	updates, ok := lastCommitBody["updates"].([]any)
	r.Require().True(ok, "commit should have updates")

	actionNames := make([]string, len(updates))
	for i, u := range updates {
		actionNames[i] = u.(map[string]any)["action"].(string)
	}

	// Server-derived updates should come first
	r.Contains(actionNames, "upgrade-format-version")
	r.Contains(actionNames, "add-schema")
	r.Contains(actionNames, "set-current-schema")
	r.Contains(actionNames, "add-spec")
	r.Contains(actionNames, "set-default-spec")
	r.Contains(actionNames, "add-sort-order")
	r.Contains(actionNames, "set-default-sort-order")
	r.Contains(actionNames, "set-location")

	// User staged update (assign-uuid with our UUID) should be last,
	// so it takes precedence over the server-derived assign-uuid.
	lastUpdate := updates[len(updates)-1].(map[string]any)
	r.Equal("assign-uuid", lastUpdate["action"])
	r.Equal(testUUID.String(), lastUpdate["uuid"])

	// Verify exactly two assign-uuid entries (server + user) and
	// user's comes last so it wins.
	var assignUUIDCount int
	for _, name := range actionNames {
		if name == "assign-uuid" {
			assignUUIDCount++
		}
	}
	r.Equal(2, assignUUIDCount, "should have server and user assign-uuid")

	// Verify the returned table has the user's UUID, not the server's.
	r.Equal(testUUID, tbl.Metadata().TableUUID())
}

func (r *RestCatalogSuite) TestCreateTableNotStaged() {
	var createBody map[string]any
	var commitCalled bool

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/namespaces/db/tables", func(w http.ResponseWriter, req *http.Request) {
		json.NewDecoder(req.Body).Decode(&createBody)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
			"metadata-location": "s3://warehouse/db/tbl/metadata/v1.json",
			"metadata": ` + tableMetadataV1JSON("") + `
		}`))
	})

	r.mux.HandleFunc("/v1/namespaces/db/tables/test_table", func(w http.ResponseWriter, req *http.Request) {
		commitCalled = true
		w.WriteHeader(http.StatusOK)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)

	_, err = cat.CreateTable(context.Background(),
		table.Identifier{"db", "test_table"},
		schema,
	)
	r.Require().NoError(err)

	stageCreate, _ := createBody["stage-create"].(bool)
	r.False(stageCreate, "stage-create should be false without staged updates")
	r.False(commitCalled, "commit should not be called for non-staged create")
}

func (r *RestCatalogSuite) TestCommitTableErrCommitStateUnknown() {
	var statusCode int

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(statusCode)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": http.StatusText(statusCode),
				"type":    "ServerException",
				"code":    statusCode,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	for _, code := range []int{
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	} {
		statusCode = code
		r.Run(strconv.Itoa(code), func() {
			_, _, err := cat.CommitTable(context.Background(),
				table.Identifier{"db", "tbl"},
				[]table.Requirement{},
				[]table.Update{},
			)
			r.Require().Error(err)
			r.ErrorIs(err, rest.ErrCommitStateUnknown,
				"%d should return ErrCommitStateUnknown, got: %v", code, err)
		})
	}
}

func lostCommitResponseHandler(mux *http.ServeMux, path string) chan struct{} {
	applied := make(chan struct{}, 2)
	mux.HandleFunc(path, func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		applied <- struct{}{}

		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		conn, _, err := hijacker.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	})

	return applied
}

func (r *RestCatalogSuite) TestPreCanceledCommitIsNotUnknown() {
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r.Run("commit table", func() {
		_, _, err := cat.CommitTable(ctx, table.Identifier{"db", "tbl"},
			[]table.Requirement{}, []table.Update{})
		r.ErrorIs(err, context.Canceled)
		r.NotErrorIs(err, rest.ErrCommitStateUnknown)
	})
	r.Run("update table", func() {
		_, err := cat.UpdateTable(ctx, table.Identifier{"db", "tbl"},
			[]table.Requirement{}, []table.Update{})
		r.ErrorIs(err, context.Canceled)
		r.NotErrorIs(err, rest.ErrCommitStateUnknown)
	})
	r.Run("commit transaction", func() {
		err := cat.CommitTransaction(ctx, []table.TableCommit{{
			Identifier:   table.Identifier{"db", "tbl"},
			Requirements: []table.Requirement{},
			Updates:      []table.Update{},
		}})
		r.ErrorIs(err, context.Canceled)
		r.NotErrorIs(err, rest.ErrCommitStateUnknown)
	})
}

func (r *RestCatalogSuite) TestCommitTableLostResponseIsUnknown() {
	applied := lostCommitResponseHandler(r.mux, "/v1/namespaces/db/tables/tbl")
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, _, err = cat.CommitTable(context.Background(), table.Identifier{"db", "tbl"},
		[]table.Requirement{}, []table.Update{})
	r.ErrorIs(err, rest.ErrCommitStateUnknown)
	r.Equal(1, len(applied), "the client must not resend a commit with an unknown outcome")
}

func (r *RestCatalogSuite) TestUpdateTableLostResponseIsUnknown() {
	applied := lostCommitResponseHandler(r.mux, "/v1/namespaces/db/tables/tbl")
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	_, err = cat.UpdateTable(context.Background(), table.Identifier{"db", "tbl"},
		[]table.Requirement{}, []table.Update{})
	r.ErrorIs(err, rest.ErrCommitStateUnknown)
	r.Equal(1, len(applied), "the client must not resend a commit with an unknown outcome")
}

func (r *RestCatalogSuite) TestCommitTransactionLostResponseIsUnknown() {
	applied := lostCommitResponseHandler(r.mux, "/v1/transactions/commit")
	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)

	err = cat.CommitTransaction(context.Background(), []table.TableCommit{{
		Identifier:   table.Identifier{"db", "tbl"},
		Requirements: []table.Requirement{},
		Updates:      []table.Update{},
	}})
	r.ErrorIs(err, rest.ErrCommitStateUnknown)
	r.Equal(1, len(applied), "the client must not resend a transaction with an unknown outcome")
}

func (r *RestCatalogSuite) TestCommitEndpointsClassifyUnreadable200Bodies() {
	var responseBody []byte
	requests := make(chan struct{}, 6)
	writeResponse := func(w http.ResponseWriter, req *http.Request) {
		requests <- struct{}{}
		r.Equal(http.MethodPost, req.Method)
		_, err := io.Copy(io.Discard, req.Body)
		r.NoError(err)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(responseBody)))
		if len(responseBody) > 0 {
			_, err = w.Write(responseBody)
			r.NoError(err)
		}
	}
	r.mux.HandleFunc("/v1/namespaces/db/tables/tbl", writeResponse)
	r.mux.HandleFunc("/v1/transactions/commit", writeResponse)

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithOAuthToken(TestToken))
	r.Require().NoError(err)
	defer cat.Close()

	operations := []struct {
		name              string
		allowEmptySuccess bool
		call              func() error
	}{
		{
			name: "commit table",
			call: func() error {
				_, _, err := cat.CommitTable(context.Background(), table.Identifier{"db", "tbl"},
					[]table.Requirement{}, []table.Update{})

				return err
			},
		},
		{
			name: "update table",
			call: func() error {
				_, err := cat.UpdateTable(context.Background(), table.Identifier{"db", "tbl"},
					[]table.Requirement{}, []table.Update{})

				return err
			},
		},
		{
			name:              "commit transaction",
			allowEmptySuccess: true,
			call: func() error {
				return cat.CommitTransaction(context.Background(), []table.TableCommit{{
					Identifier:   table.Identifier{"db", "tbl"},
					Requirements: []table.Requirement{},
					Updates:      []table.Update{},
				}})
			},
		},
	}
	responses := []struct {
		name string
		body []byte
	}{
		{name: "truncated JSON", body: []byte(`{"metadata":`)},
		{name: "empty body"},
	}

	for _, operation := range operations {
		for _, response := range responses {
			r.Run(operation.name+"/"+response.name, func() {
				responseBody = response.body
				err := operation.call()
				if response.name == "empty body" && operation.allowEmptySuccess {
					r.NoError(err)

					return
				}
				r.ErrorIs(err, rest.ErrCommitStateUnknown)
			})
		}
	}

	r.Len(requests, len(operations)*len(responses))
}

func (r *RestCatalogSuite) TestCommitTableErrorBodyKeepsCommitStateUnknown() {
	// A 5xx commit with a well-formed Iceberg error envelope and one whose
	// body a proxy replaced with invalid JSON must classify the same:
	// ErrCommitStateUnknown. The status line, not the payload, carries the
	// ambiguous-commit semantics callers retry on.
	var statusCode int
	var body []byte

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		w.Write(body)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	wellFormed := func(code int) []byte {
		b, err := json.Marshal(map[string]any{
			"error": map[string]any{
				"message": http.StatusText(code),
				"type":    "ServerException",
				"code":    code,
			},
		})
		r.Require().NoError(err)

		return b
	}

	for _, tc := range []struct {
		name       string
		body       func(int) []byte
		wantDecode bool
	}{
		{"well-formed envelope", wellFormed, false},
		{"malformed body", func(int) []byte { return []byte(`{"error":{"message":"boom`) }, true},
	} {
		for _, code := range []int{
			http.StatusInternalServerError,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout,
		} {
			statusCode = code
			body = tc.body(code)
			r.Run(tc.name+"/"+strconv.Itoa(code), func() {
				_, _, err := cat.CommitTable(context.Background(),
					table.Identifier{"db", "tbl"},
					[]table.Requirement{},
					[]table.Update{},
				)
				r.Require().Error(err)
				r.ErrorIs(err, rest.ErrCommitStateUnknown,
					"%s %d should return ErrCommitStateUnknown, got: %v", tc.name, code, err)
				if tc.wantDecode {
					r.ErrorContains(err, "failed to decode error response")
				}
			})
		}
	}
}

func (r *RestCatalogSuite) TestCommitTableClassifiesRejections() {
	var statusCode int
	var body []byte

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		w.Write(body)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	for _, tc := range []struct {
		status   int
		errType  string
		want     []error
		rejected bool
	}{
		{http.StatusBadRequest, "BadRequestException", []error{rest.ErrBadRequest, rest.ErrRESTError}, true},
		{http.StatusUnauthorized, "NotAuthorizedException", []error{rest.ErrUnauthorized, rest.ErrRESTError}, true},
		{http.StatusForbidden, "ForbiddenException", []error{rest.ErrForbidden, rest.ErrRESTError}, true},
		{http.StatusNotFound, "NoSuchTableException", []error{catalog.ErrNoSuchTable}, true},
		{http.StatusConflict, "CommitFailedException", []error{table.ErrCommitFailed, rest.ErrRESTError}, false},
		{http.StatusInternalServerError, "CommitStateUnknownException", []error{rest.ErrCommitStateUnknown}, false},
	} {
		jsonBody, err := json.Marshal(map[string]any{
			"error": map[string]any{"message": http.StatusText(tc.status), "type": tc.errType, "code": tc.status},
		})
		r.Require().NoError(err)

		for _, b := range []struct {
			name string
			body []byte
		}{
			{"JSON body", jsonBody},
			{"undecodable body", []byte(`{"error":{"message":"boom`)},
		} {
			statusCode, body = tc.status, b.body
			r.Run(strconv.Itoa(tc.status)+"/"+b.name, func() {
				_, _, err := cat.CommitTable(context.Background(),
					table.Identifier{"db", "tbl"},
					[]table.Requirement{},
					[]table.Update{},
				)
				r.Require().Error(err)
				for _, want := range tc.want {
					r.ErrorIs(err, want)
				}
				if tc.rejected {
					r.ErrorIs(err, table.ErrCommitRejected)
				} else {
					r.NotErrorIs(err, table.ErrCommitRejected)
				}
			})
		}
	}
}

func (r *RestCatalogSuite) TestUpdateTableErrCommitStateUnknown() {
	var statusCode int

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(statusCode)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": http.StatusText(statusCode),
				"type":    "ServerException",
				"code":    statusCode,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	for _, code := range []int{
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	} {
		statusCode = code
		r.Run(strconv.Itoa(code), func() {
			_, err := cat.UpdateTable(context.Background(),
				table.Identifier{"db", "tbl"},
				[]table.Requirement{},
				[]table.Update{},
			)
			r.Require().Error(err)
			r.ErrorIs(err, rest.ErrCommitStateUnknown,
				"%d should return ErrCommitStateUnknown, got: %v", code, err)
		})
	}
}

func (r *RestCatalogSuite) TestUpdateTableClassifiesRejections() {
	var statusCode int
	var errType string

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/namespaces/db/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": http.StatusText(statusCode),
				"type":    errType,
				"code":    statusCode,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	for _, tc := range []struct {
		status   int
		errType  string
		want     []error
		rejected bool
	}{
		{http.StatusBadRequest, "BadRequestException", []error{rest.ErrBadRequest, rest.ErrRESTError}, true},
		{http.StatusUnauthorized, "NotAuthorizedException", []error{rest.ErrUnauthorized, rest.ErrRESTError}, true},
		{http.StatusForbidden, "ForbiddenException", []error{rest.ErrForbidden, rest.ErrRESTError}, true},
		{http.StatusNotFound, "NoSuchTableException", []error{catalog.ErrNoSuchTable}, true},
		{http.StatusConflict, "CommitFailedException", []error{table.ErrCommitFailed, rest.ErrRESTError}, false},
		{http.StatusInternalServerError, "CommitStateUnknownException", []error{rest.ErrCommitStateUnknown}, false},
	} {
		statusCode, errType = tc.status, tc.errType
		r.Run(strconv.Itoa(tc.status), func() {
			_, err := cat.UpdateTable(context.Background(),
				table.Identifier{"db", "tbl"},
				[]table.Requirement{},
				[]table.Update{},
			)
			r.Require().Error(err)
			for _, want := range tc.want {
				r.ErrorIs(err, want)
			}
			if tc.rejected {
				r.ErrorIs(err, table.ErrCommitRejected,
					"%d should map to ErrCommitRejected, got: %v", tc.status, err)
				r.NotErrorIs(err, rest.ErrCommitStateUnknown)
			} else {
				r.NotErrorIs(err, table.ErrCommitRejected)
			}
		})
	}
}

func (r *RestCatalogSuite) TestCommitTransactionSuccess() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	var receivedBody map[string]any
	r.mux.HandleFunc("/v1/transactions/commit", func(w http.ResponseWriter, req *http.Request) {
		r.Equal(http.MethodPost, req.Method)
		r.NoError(json.NewDecoder(req.Body).Decode(&receivedBody))
		w.WriteHeader(http.StatusNoContent)
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	// Verify the interface is satisfied when accessed through catalog.Catalog.
	var catIface catalog.Catalog = cat
	_, ok := catIface.(catalog.TransactionalCatalog)
	r.Require().True(ok, "REST catalog must implement TransactionalCatalog")

	err = cat.CommitTransaction(context.Background(), []table.TableCommit{
		{
			Identifier:   table.Identifier{"db", "t1"},
			Requirements: []table.Requirement{},
			Updates:      []table.Update{},
		},
		{
			Identifier:   table.Identifier{"db", "t2"},
			Requirements: []table.Requirement{},
			Updates:      []table.Update{},
		},
	})
	r.Require().NoError(err)

	// Verify request body structure
	r.Contains(receivedBody, "table-changes")
	changes, ok := receivedBody["table-changes"].([]any)
	r.True(ok)
	r.Len(changes, 2)

	first := changes[0].(map[string]any)
	ident := first["identifier"].(map[string]any)
	r.Equal("t1", ident["name"])

	ns := ident["namespace"].([]any)
	r.Len(ns, 1)
	r.Equal("db", ns[0])
}

func (r *RestCatalogSuite) TestCommitTransactionEmptyList() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	err = cat.CommitTransaction(context.Background(), []table.TableCommit{})
	r.ErrorIs(err, catalog.ErrEmptyCommitList)
}

func (r *RestCatalogSuite) TestCommitTransactionMissingIdentifier() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	err = cat.CommitTransaction(context.Background(), []table.TableCommit{
		{Identifier: nil, Requirements: []table.Requirement{}, Updates: []table.Update{}},
	})
	r.ErrorIs(err, catalog.ErrMissingIdentifier)
}

func (r *RestCatalogSuite) TestCommitTransactionConflict() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/transactions/commit", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusConflict)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Conflict", "type": "CommitFailedException", "code": 409,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	err = cat.CommitTransaction(context.Background(), []table.TableCommit{
		{Identifier: table.Identifier{"db", "t1"}, Requirements: []table.Requirement{}, Updates: []table.Update{}},
	})
	r.ErrorIs(err, rest.ErrCommitFailed)
}

func (r *RestCatalogSuite) TestCommitTransactionNotFound() {
	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/transactions/commit", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "Table does not exist: db.missing",
				"type":    "NoSuchTableException",
				"code":    404,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	err = cat.CommitTransaction(context.Background(), []table.TableCommit{
		{Identifier: table.Identifier{"db", "missing"}, Requirements: []table.Requirement{}, Updates: []table.Update{}},
	})
	r.ErrorIs(err, catalog.ErrNoSuchTable)
}

func (r *RestCatalogSuite) TestCommitTransactionRejectedStatuses() {
	var statusCode int
	var errType string

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/transactions/commit", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(statusCode)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": http.StatusText(statusCode),
				"type":    errType,
				"code":    statusCode,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	for _, tc := range []struct {
		status  int
		errType string
		want    error
	}{
		{http.StatusBadRequest, "BadRequestException", rest.ErrBadRequest},
		{http.StatusUnauthorized, "NotAuthorizedException", rest.ErrUnauthorized},
		{http.StatusForbidden, "ForbiddenException", rest.ErrForbidden},
		{http.StatusNotFound, "NoSuchTableException", catalog.ErrNoSuchTable},
	} {
		statusCode, errType = tc.status, tc.errType
		r.Run(strconv.Itoa(tc.status), func() {
			err := cat.CommitTransaction(context.Background(), []table.TableCommit{
				{Identifier: table.Identifier{"db", "t1"}, Requirements: []table.Requirement{}, Updates: []table.Update{}},
			})
			r.Require().Error(err)
			r.ErrorIs(err, tc.want)
			r.ErrorIs(err, table.ErrCommitRejected,
				"%d should map to ErrCommitRejected, got: %v", tc.status, err)
			r.NotErrorIs(err, rest.ErrCommitStateUnknown)
		})
	}
}

func (r *RestCatalogSuite) TestCommitTransactionErrCommitStateUnknown() {
	var statusCode int

	r.mux.HandleFunc("/v1/oauth/tokens", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"access_token": TestToken, "token_type": "Bearer", "expires_in": 3600,
		})
	})

	r.mux.HandleFunc("/v1/transactions/commit", func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(statusCode)
		json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": http.StatusText(statusCode),
				"type":    "ServerException",
				"code":    statusCode,
			},
		})
	})

	cat, err := rest.NewCatalog(context.Background(), "rest", r.srv.URL,
		rest.WithCredential(TestCreds))
	r.Require().NoError(err)

	for _, code := range []int{
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	} {
		statusCode = code
		r.Run(strconv.Itoa(code), func() {
			err := cat.CommitTransaction(context.Background(), []table.TableCommit{
				{Identifier: table.Identifier{"db", "t1"}, Requirements: []table.Requirement{}, Updates: []table.Update{}},
			})
			r.Require().Error(err)
			r.ErrorIs(err, rest.ErrCommitStateUnknown,
				"%d should return ErrCommitStateUnknown, got: %v", code, err)
		})
	}
}

// TestEndpointNegotiation drives a catalog against a server that advertises only
// a subset of endpoints, exercising the negotiation path end to end.
func TestEndpointNegotiation(t *testing.T) {
	var listNamespacesHit, tablesHit bool

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, req *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{
			"defaults":  map[string]any{},
			"overrides": map[string]any{},
			// Advertise list-namespaces only: create-table and list-tables are
			// deliberately absent.
			"endpoints": []string{"GET /v1/{prefix}/namespaces"},
		})
	})
	mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		listNamespacesHit = true
		json.NewEncoder(w).Encode(map[string]any{"namespaces": []any{}})
	})
	mux.HandleFunc("/v1/namespaces/", func(w http.ResponseWriter, req *http.Request) {
		tablesHit = true
		http.Error(w, "unexpected request to unsupported endpoint", http.StatusInternalServerError)
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL, rest.WithOAuthToken(TestToken))
	require.NoError(t, err)

	// An unsupported op fails with the capability sentinel, not a transport error.
	_, err = cat.CreateTable(context.Background(), table.Identifier{"ns", "tbl"}, tableSchemaSimple)
	assert.ErrorIs(t, err, rest.ErrEndpointNotSupported)
	assert.NotErrorIs(t, err, rest.ErrRESTError)
	// It is also iceberg.ErrNotImplemented, as a 501 for the same op is, so
	// catalogtest's "not supported" cases hold for a REST server that leaves an
	// optional endpoint out.
	assert.ErrorIs(t, err, iceberg.ErrNotImplemented)
	_, err = cat.RenameTable(context.Background(), table.Identifier{"ns", "a"}, table.Identifier{"ns", "b"})
	assert.ErrorIs(t, err, iceberg.ErrNotImplemented)

	// An advertised op works.
	nss, err := cat.ListNamespaces(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, nss)
	assert.True(t, listNamespacesHit)

	// An unsupported list op yields empty without erroring or calling the server.
	for _, err := range cat.ListTables(context.Background(), table.Identifier{"ns"}) {
		require.NoError(t, err)
	}
	assert.False(t, tablesHit)
}

// directiveTestMetadata is minimal table metadata for the scan-planning
// directive tests.
const directiveTestMetadata = `{
	"format-version": 1,
	"table-uuid": "b55d9dda-6561-423a-8bfc-787980ce421f",
	"location": "s3://warehouse/database/table",
	"last-updated-ms": 1646787054459,
	"last-column-id": 2,
	"schema": {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]},
	"current-schema-id": 0,
	"schemas": [{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"int"},{"id":2,"name":"data","required":false,"type":"string"}]}],
	"partition-spec": [],
	"default-spec-id": 0,
	"partition-specs": [{"spec-id":0,"fields":[]}],
	"last-partition-id": 999,
	"default-sort-order-id": 0,
	"sort-orders": [{"order-id":0,"fields":[]}],
	"properties": {}
}`

// A server directive without the plan endpoint must not block loading or
// metadata-only use of the table; only planning a scan fails (#2102).
func TestLoadTableServerDirectiveWithoutPlanEndpoint(t *testing.T) {
	planning := map[string]bool{
		"POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan":             true,
		"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}":    true,
		"DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}": true,
		"POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks":            true,
	}
	var endpoints []string
	for _, e := range rest.AllEndpointStrings {
		if !planning[e] {
			endpoints = append(endpoints, e)
		}
	}
	require.Len(t, endpoints, len(rest.AllEndpointStrings)-len(planning), "planning endpoint strings changed")

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"defaults": map[string]any{}, "overrides": map[string]any{}, "endpoints": endpoints,
		}))
	})
	mux.HandleFunc("/v1/namespaces/fokko/tables/tbl", func(w http.ResponseWriter, _ *http.Request) {
		_, err := w.Write([]byte(`{
			"metadata-location": "s3://warehouse/database/table/metadata/00001.metadata.json",
			"metadata": ` + directiveTestMetadata + `,
			"config": {"scan-planning-mode": "server"}
		}`))
		require.NoError(t, err)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL, rest.WithOAuthToken(TestToken))
	require.NoError(t, err)
	require.False(t, cat.SupportsPlanTableScan())

	tbl, err := cat.LoadTable(context.Background(), catalog.ToIdentifier("fokko", "tbl"))
	require.NoError(t, err)
	assert.Len(t, tbl.Schema().Fields(), 2)
	directive, err := tbl.ScanPlanningDirective()
	require.NoError(t, err)
	assert.Equal(t, table.ScanPlanningDirectiveServer, directive)

	_, err = tbl.Scan().PlanFiles(context.Background())
	require.ErrorIs(t, err, table.ErrInvalidOperation)
	assert.ErrorContains(t, err, "requires server-side scan planning")
}

// A catalog commonly advertises scan-planning-mode through the /v1/config
// defaults block rather than client options. Tables from both LoadTable and
// UpdateTable, whose commit response carries no table config, must enforce it.
func TestCatalogConfigScanPlanningDirective(t *testing.T) {
	const metadataLoc = "s3://warehouse/database/table/metadata/00001.metadata.json"

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"defaults":  map[string]any{"scan-planning-mode": "server"},
			"overrides": map[string]any{},
		}))
	})
	mux.HandleFunc("/v1/namespaces/fokko/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
		body := `{"metadata-location": "` + metadataLoc + `", "metadata": ` + directiveTestMetadata
		if req.Method == http.MethodGet {
			body += `, "config": {}`
		}
		_, err := w.Write([]byte(body + `}`))
		require.NoError(t, err)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL, rest.WithOAuthToken(TestToken))
	require.NoError(t, err)
	ident := catalog.ToIdentifier("fokko", "tbl")

	loaded, err := cat.LoadTable(context.Background(), ident)
	require.NoError(t, err)
	updated, err := cat.UpdateTable(context.Background(), ident, nil, nil)
	require.NoError(t, err)

	for name, tbl := range map[string]*table.Table{"load": loaded, "update": updated} {
		t.Run(name, func(t *testing.T) {
			directive, err := tbl.ScanPlanningDirective()
			require.NoError(t, err)
			assert.Equal(t, table.ScanPlanningDirectiveServer, directive)

			_, err = tbl.Scan().PlanFiles(context.Background())
			require.ErrorIs(t, err, table.ErrInvalidOperation)
			assert.ErrorContains(t, err, "requires server-side scan planning")
		})
	}
}

// A commit response carries no table config, so UpdateTable keeps only the
// catalog's own scan-planning-mode property and drops the per-table directive
// from the load config. This pins both directions: a per-table server directive
// is dropped, and a per-table client directive under a catalog-wide server
// directive comes back as server.
func TestUpdateTableKeepsOnlyCatalogScanPlanningDirective(t *testing.T) {
	const metadataLoc = "s3://warehouse/database/table/metadata/00001.metadata.json"

	for _, tc := range []struct {
		name        string
		catalogMode string
		tableConfig string
		wantLoaded  table.ScanPlanningDirective
		wantUpdated table.ScanPlanningDirective
	}{
		{
			name:        "per-table server is dropped",
			tableConfig: `{"scan-planning-mode": "server"}`,
			wantLoaded:  table.ScanPlanningDirectiveServer,
			wantUpdated: table.ScanPlanningDirectiveNone,
		},
		{
			name:        "per-table client under catalog server becomes server",
			catalogMode: "server",
			tableConfig: `{"scan-planning-mode": "client"}`,
			wantLoaded:  table.ScanPlanningDirectiveClient,
			wantUpdated: table.ScanPlanningDirectiveServer,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
					"defaults": map[string]any{}, "overrides": map[string]any{},
				}))
			})
			mux.HandleFunc("/v1/namespaces/fokko/tables/tbl", func(w http.ResponseWriter, req *http.Request) {
				body := `{"metadata-location": "` + metadataLoc + `", "metadata": ` + directiveTestMetadata
				if req.Method == http.MethodGet {
					body += `, "config": ` + tc.tableConfig
				}
				_, err := w.Write([]byte(body + `}`))
				require.NoError(t, err)
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()

			opts := []rest.Option{rest.WithOAuthToken(TestToken)}
			if tc.catalogMode != "" {
				opts = append(opts, rest.WithAdditionalProps(iceberg.Properties{"scan-planning-mode": tc.catalogMode}))
			}
			cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL, opts...)
			require.NoError(t, err)
			ident := catalog.ToIdentifier("fokko", "tbl")

			loaded, err := cat.LoadTable(context.Background(), ident)
			require.NoError(t, err)
			got, err := loaded.ScanPlanningDirective()
			require.NoError(t, err)
			assert.Equal(t, tc.wantLoaded, got)

			updated, err := cat.UpdateTable(context.Background(), ident, nil, nil)
			require.NoError(t, err)
			got, err = updated.ScanPlanningDirective()
			require.NoError(t, err)
			assert.Equal(t, tc.wantUpdated, got)

			if tc.wantUpdated == table.ScanPlanningDirectiveServer {
				_, err = updated.Scan(table.WithScanPlanningMode(table.ScanPlanningLocal)).PlanFiles(context.Background())
				require.ErrorIs(t, err, table.ErrInvalidOperation)
				assert.ErrorContains(t, err, "requires server-side scan planning")
			}
		})
	}
}

// TestUnsupportedOperationStatusesAreNotImplemented: 406, the spec's
// UnsupportedOperationResponse, and 501 both mean the server does not support
// the operation, so both surface as iceberg.ErrNotImplemented and stay
// rest.ErrRESTError.
func TestUnsupportedOperationStatusesAreNotImplemented(t *testing.T) {
	for _, status := range []int{http.StatusNotAcceptable, http.StatusNotImplemented} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("/v1/config", func(w http.ResponseWriter, req *http.Request) {
				json.NewEncoder(w).Encode(map[string]any{
					"defaults": map[string]any{}, "overrides": map[string]any{},
					"endpoints": []string{"POST /v1/{prefix}/namespaces"},
				})
			})
			mux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
					"message": "Cannot create namespace ns: metadata is not supported",
					"type":    "UnsupportedOperationException",
					"code":    status,
				}})
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()

			cat, err := rest.NewCatalog(context.Background(), "rest", srv.URL, rest.WithOAuthToken(TestToken))
			require.NoError(t, err)

			err = cat.CreateNamespace(context.Background(), table.Identifier{"ns"}, iceberg.Properties{"owner": "x"})
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
			assert.ErrorIs(t, err, rest.ErrRESTError)
			assert.ErrorContains(t, err, "metadata is not supported")
		})
	}
}
