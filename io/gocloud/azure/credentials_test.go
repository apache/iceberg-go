// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package azure

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/cloud"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newWorkloadIdentity makes workload identity, with a fake Entra ID that counts
// token requests, the only source of the default credential.
func newWorkloadIdentity(t *testing.T) (*azidentity.DefaultAzureCredentialOptions, *atomic.Int32) {
	t.Helper()
	var tokens atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		tenant := strings.Split(r.URL.Path, "/")[1]
		if strings.HasSuffix(r.URL.Path, "/openid-configuration") {
			base := srv.URL + "/" + tenant
			_, _ = fmt.Fprintf(w, `{"issuer":"%[1]s/v2.0","authorization_endpoint":"%[1]s/authorize","token_endpoint":"%[1]s/token"}`, base)

			return
		}
		tokens.Add(1)
		_, _ = fmt.Fprintf(w, `{"access_token":%q,"expires_in":3600,"token_type":"Bearer"}`, r.FormValue("client_id"))
	}))
	t.Cleanup(srv.Close)

	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("jwt"), 0o600))
	t.Setenv("AZURE_TOKEN_CREDENTIALS", "WorkloadIdentityCredential")
	t.Setenv("AZURE_TENANT_ID", "tenant")
	t.Setenv("AZURE_CLIENT_ID", "client-a")
	t.Setenv("AZURE_FEDERATED_TOKEN_FILE", token)

	return &azidentity.DefaultAzureCredentialOptions{
		ClientOptions: azcore.ClientOptions{
			Cloud:     cloud.Configuration{ActiveDirectoryAuthorityHost: srv.URL},
			Transport: srv.Client(),
		},
		DisableInstanceDiscovery: true,
	}, &tokens
}

func TestBucketsShareDefaultAzureCredential(t *testing.T) {
	opts, tokens := newWorkloadIdentity(t)
	factories := productionAzureCredentialFactories()
	production := factories.newDefaultCredential
	factories.newDefaultCredential = func(*azidentity.DefaultAzureCredentialOptions) (azcore.TokenCredential, error) {
		return production(opts)
	}

	var auth string
	storage := &container.ClientOptions{ClientOptions: azcore.ClientOptions{
		Transport: tokenTestTransport(func(req *http.Request) (*http.Response, error) {
			auth = req.Header.Get("Authorization")
			header := http.Header{}
			header.Set("Last-Modified", "Mon, 21 Sep 2026 00:00:00 GMT")
			header.Set("x-ms-creation-time", "Mon, 21 Sep 2026 00:00:00 GMT")

			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     header,
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    req,
			}, nil
		}),
	}}
	read := func(ctx context.Context, account string) string {
		parsed, err := url.Parse("abfss://container@" + account + ".dfs.core.windows.net/path")
		require.NoError(t, err)
		bucket, err := createAzureBucketWithOptions(ctx, parsed, nil, factories, storage)
		require.NoError(t, err)
		defer bucket.Close()
		_, err = bucket.Exists(ctx, "file.parquet")
		require.NoError(t, err)

		return auth
	}

	// The first bucket's context must not end the credential with it.
	ctx, cancel := context.WithCancel(t.Context())
	assert.Equal(t, "Bearer client-a", read(ctx, "account"))
	cancel()
	for _, account := range []string{"account", "account", "other", "other"} {
		assert.Equal(t, "Bearer client-a", read(t.Context(), account))
	}
	assert.EqualValues(t, 1, tokens.Load())

	t.Setenv("AZURE_CLIENT_ID", "client-b")
	for range 2 {
		assert.Equal(t, "Bearer client-b", read(t.Context(), "account"))
	}
	assert.EqualValues(t, 2, tokens.Load())
}

func TestSharedDefaultCredentialKey(t *testing.T) {
	t.Setenv("AZURE_TOKEN_CREDENTIALS", "dev") // creates no network client
	path := filepath.Join(t.TempDir(), "cert.pem")
	t.Setenv("AZURE_CLIENT_CERTIFICATE_PATH", path)
	get := func() azcore.TokenCredential {
		cred, err := sharedDefaultCredential(nil)
		require.NoError(t, err)

		return cred
	}

	missing := get()
	assert.Same(t, missing, get())
	require.NoError(t, os.WriteFile(path, []byte("one"), 0o600))
	one := get()
	assert.NotSame(t, missing, one)
	assert.Same(t, one, get())
	require.NoError(t, os.WriteFile(path, []byte("two"), 0o600))
	assert.NotSame(t, one, get())
}
