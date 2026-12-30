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

package azure

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingCredential struct {
	token string
	calls int
}

func (c *countingCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	c.calls++

	return azcore.AccessToken{Token: c.token, ExpiresOn: time.Now().Add(time.Hour)}, nil
}

// requestAuth builds a bucket with ctx, sends a request with it, and returns the
// Authorization header and the SAS signature of that request.
func requestAuth(ctx context.Context, t *testing.T, props map[string]string, status int) (auth, sas string, err error) {
	t.Helper()
	parsed, err := url.Parse("abfss://container@testaccount.dfs.core.windows.net/path")
	require.NoError(t, err)
	factories := azureCredentialFactories{
		newDefaultCredential: func(*azidentity.DefaultAzureCredentialOptions) (azcore.TokenCredential, error) {
			return &countingCredential{token: "default"}, nil
		},
		newManagedIdentity: func(*azidentity.ManagedIdentityCredentialOptions) (azcore.TokenCredential, error) {
			return &countingCredential{token: "managed"}, nil
		},
	}
	options := &container.ClientOptions{ClientOptions: azcore.ClientOptions{
		Retry: policy.RetryOptions{MaxRetries: -1},
		Transport: tokenTestTransport(func(req *http.Request) (*http.Response, error) {
			auth, sas = req.Header.Get("Authorization"), req.URL.Query().Get("sig")
			header := http.Header{}
			header.Set("Last-Modified", "Mon, 21 Sep 2026 00:00:00 GMT")
			header.Set("x-ms-creation-time", "Mon, 21 Sep 2026 00:00:00 GMT")

			return &http.Response{
				StatusCode: status,
				Header:     header,
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    req,
			}, nil
		}),
	}}
	bucket, err := createAzureBucketWithOptions(ctx, parsed, props, factories, options)
	if err != nil {
		return "", "", err
	}
	defer bucket.Close()
	_, err = bucket.Exists(ctx, "file.parquet")

	return auth, sas, err
}

func TestTokenCredentialPrecedence(t *testing.T) {
	const host = "testaccount.dfs.core.windows.net"
	for _, tt := range []struct {
		name       string
		props      map[string]string
		status     int
		wantAuth   string
		wantSAS    string
		wantErr    string
		wantCaller bool
	}{
		{name: "no properties", wantAuth: "Bearer caller", wantCaller: true},
		{
			// Like the default chain, for which the caller's credential stands in.
			name: "properties without credentials for the location",
			props: map[string]string{
				icebergio.ADLSToken:                                         "",
				icebergio.ADLSSharedKeyAccountName:                          "",
				icebergio.ADLSManagedIdentityEnabled:                        "false",
				icebergio.ADLSClientID:                                      "client",
				icebergio.ADLSSASTokenPrefix + "other.dfs.core.windows.net": "sig=other",
				icebergio.ADLSConnectionStringPrefix + "other":              "other",
			},
			wantAuth:   "Bearer caller",
			wantCaller: true,
		},
		{
			name: "shared key",
			props: map[string]string{
				icebergio.ADLSSharedKeyAccountName: "testaccount",
				icebergio.ADLSSharedKeyAccountKey:  "YQ==",
			},
			wantAuth: "SharedKey testaccount:",
		},
		{
			name:    "shared key without the key",
			props:   map[string]string{icebergio.ADLSSharedKeyAccountName: "testaccount"},
			wantErr: "shared-key requires both",
		},
		{
			name:    "vended SAS",
			props:   map[string]string{icebergio.ADLSSASTokenPrefix + host: "sig=vended"},
			wantSAS: "vended",
		},
		{
			name: "connection string",
			props: map[string]string{
				icebergio.ADLSConnectionStringPrefix + "testaccount": "DefaultEndpointsProtocol=https;AccountName=testaccount;AccountKey=YQ==;EndpointSuffix=core.windows.net",
			},
			wantAuth: "SharedKey testaccount:",
		},
		{
			name:    "invalid connection string",
			props:   map[string]string{icebergio.ADLSConnectionStringPrefix + "testaccount": "invalid"},
			wantErr: "NewClientFromConnectionString",
		},
		{
			name:     "vended token",
			props:    map[string]string{icebergio.ADLSToken: "vended"},
			wantAuth: "Bearer vended",
		},
		{
			name:     "rejected vended token",
			props:    map[string]string{icebergio.ADLSToken: "vended"},
			status:   http.StatusUnauthorized,
			wantAuth: "Bearer vended",
			wantErr:  "401",
		},
		{
			name:     "managed identity",
			props:    map[string]string{icebergio.ADLSManagedIdentityEnabled: "true"},
			wantAuth: "Bearer managed",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.status == 0 {
				tt.status = http.StatusOK
			}
			caller := &countingCredential{token: "caller"}
			auth, sas, err := requestAuth(WithTokenCredential(t.Context(), caller), t, tt.props, tt.status)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			if strings.HasPrefix(tt.wantAuth, "SharedKey ") {
				assert.True(t, strings.HasPrefix(auth, tt.wantAuth))
			} else {
				assert.Equal(t, tt.wantAuth, auth)
			}
			assert.Equal(t, tt.wantSAS, sas)
			assert.Equal(t, tt.wantCaller, caller.calls > 0)
		})
	}
}

func TestTokenCredentialOnlyAppliesToItsContext(t *testing.T) {
	a := WithTokenCredential(t.Context(), &countingCredential{token: "a"})
	b := WithTokenCredential(a, &countingCredential{token: "b"})

	for _, tt := range []struct {
		ctx  context.Context
		want string
	}{
		{a, "Bearer a"},
		{b, "Bearer b"},
		{a, "Bearer a"},
		{t.Context(), "Bearer default"},
		{WithTokenCredential(a, nil), "Bearer default"},
	} {
		auth, _, err := requestAuth(tt.ctx, t, nil, http.StatusOK)
		require.NoError(t, err)
		assert.Equal(t, tt.want, auth)
	}
}
