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

package gcs

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	stdio "io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

type countingTokenSource struct {
	token string
	calls int
}

func (s *countingTokenSource) Token() (*oauth2.Token, error) {
	s.calls++

	return &oauth2.Token{AccessToken: s.token}, nil
}

// newAuthServer serves its own metadata server and service account tokens, and
// objects that contain the Authorization header they were requested with. It
// keeps the default credentials away from real ones.
func newAuthServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/token"):
			w.Header().Set("Content-Type", "application/json")
			name := "default"
			if r.URL.Path == "/token" {
				name = "key"
			}
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"expires_in":3600,"token_type":"Bearer"}`, name)
		case strings.HasPrefix(r.URL.Path, "/computeMetadata"):
			w.Header().Set("Metadata-Flavor", "Google")
			_, _ = fmt.Fprint(w, "project")
		default:
			_, _ = fmt.Fprint(w, r.Header.Get("Authorization"))
		}
	}))
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("APPDATA", dir)
	t.Setenv("CLOUDSDK_CONFIG", dir)
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(srv.URL, "http://"))

	return srv
}

// readAuth loads a FileIO with ctx and returns the Authorization header it reads with.
func readAuth(ctx context.Context, srv *httptest.Server, props map[string]string) (string, error) {
	all := map[string]string{io.GCSEndpoint: srv.URL + "/storage/v1/"}
	maps.Copy(all, props)
	fs, err := io.LoadFS(ctx, all, "gs://bucket/key")
	if err != nil {
		return "", err
	}
	file, err := fs.Open(ctx, "gs://bucket/key")
	if err != nil {
		return "", err
	}
	defer file.Close()
	content, err := stdio.ReadAll(file)

	return string(content), err
}

func TestTokenSourcePrecedence(t *testing.T) {
	srv := newAuthServer(t)
	key := serviceAccountKey(t, srv.URL+"/token")
	keyPath := filepath.Join(t.TempDir(), "key.json")
	require.NoError(t, os.WriteFile(keyPath, []byte(key), 0o600))

	for _, tt := range []struct {
		name       string
		props      map[string]string
		want       string
		wantErr    string
		wantCaller bool
	}{
		{name: "no properties", want: "Bearer caller", wantCaller: true},
		{
			name: "properties without credentials",
			props: map[string]string{
				io.GCSNoAuth: "false", io.GCSOAuthToken: "", io.GCSJSONKey: "", io.GCSKeyPath: "",
				io.GCSCredType: "authorized_user",
			},
			want:       "Bearer caller",
			wantCaller: true,
		},
		{name: "no-auth", props: map[string]string{io.GCSNoAuth: "true"}, want: ""},
		{name: "vended token", props: map[string]string{io.GCSOAuthToken: "vended"}, want: "Bearer vended"},
		{
			name:  "expired vended token",
			props: map[string]string{io.GCSOAuthToken: "vended", io.GCSOAuthExpiresAt: "1"},
			want:  "Bearer vended",
		},
		{name: "inline key", props: map[string]string{io.GCSJSONKey: key}, want: "Bearer key"},
		{name: "key file", props: map[string]string{io.GCSKeyPath: keyPath}, want: "Bearer key"},
		{name: "invalid inline key", props: map[string]string{io.GCSJSONKey: "{}"}, wantErr: io.GCSJSONKey},
		{name: "missing key file", props: map[string]string{io.GCSKeyPath: keyPath + ".missing"}, wantErr: io.GCSKeyPath},
	} {
		t.Run(tt.name, func(t *testing.T) {
			caller := &countingTokenSource{token: "caller"}
			got, err := readAuth(WithTokenSource(t.Context(), caller), srv, tt.props)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
			assert.Equal(t, tt.wantCaller, caller.calls > 0)
		})
	}
}

func TestTokenSourceOnlyAppliesToItsContext(t *testing.T) {
	srv := newAuthServer(t)
	a := WithTokenSource(t.Context(), &countingTokenSource{token: "a"})
	b := WithTokenSource(a, &countingTokenSource{token: "b"})

	for _, tt := range []struct {
		ctx  context.Context
		want string
	}{
		{a, "Bearer a"},
		{b, "Bearer b"},
		{a, "Bearer a"},
		{t.Context(), "Bearer default"},
		{WithTokenSource(a, nil), "Bearer default"},
	} {
		got, err := readAuth(tt.ctx, srv, nil)
		require.NoError(t, err)
		assert.Equal(t, tt.want, got)
	}
}

func TestFileIOsReuseTokensOfCallerTokenSource(t *testing.T) {
	srv := newAuthServer(t)
	caller := &countingTokenSource{token: "caller"}
	ctx := WithTokenSource(t.Context(), oauth2.ReuseTokenSource(nil, caller))

	for range 5 {
		_, err := readAuth(ctx, srv, nil)
		require.NoError(t, err)
	}
	assert.Equal(t, 1, caller.calls)
}

// serviceAccountKey returns a new key whose tokens come from tokenURL.
func serviceAccountKey(t *testing.T, tokenURL string) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	data, err := json.Marshal(map[string]string{
		"type":         "service_account",
		"client_email": "test@example.com",
		"private_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"token_uri":    tokenURL,
	})
	require.NoError(t, err)

	return string(data)
}
