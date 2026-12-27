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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// fakeGCP serves GCS objects, the GCE metadata server and an OAuth2 token
// endpoint, and counts the token requests.
type fakeGCP struct {
	*httptest.Server
	tokens    atomic.Int32
	expiresIn atomic.Int32
}

// newFakeGCP makes the fake metadata server the only source of default credentials.
func newFakeGCP(t *testing.T) *fakeGCP {
	t.Helper()
	f := &fakeGCP{}
	f.expiresIn.Store(3600)
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/token"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"access_token":"token-%d","expires_in":%d,"token_type":"Bearer"}`,
				f.tokens.Add(1), f.expiresIn.Load())
		case strings.HasPrefix(r.URL.Path, "/computeMetadata"):
			w.Header().Set("Metadata-Flavor", "Google")
			_, _ = fmt.Fprint(w, "project")
		default:
			_, _ = fmt.Fprint(w, r.Header.Get("Authorization"))
		}
	}))
	t.Cleanup(f.Close)

	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("APPDATA", dir)
	t.Setenv("CLOUDSDK_CONFIG", dir)
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(f.URL, "http://"))

	return f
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

// read loads a FileIO and reads an object with it. It returns the content,
// which is the Authorization header of the request.
func (f *fakeGCP) read(ctx context.Context, props map[string]string) (string, error) {
	all := map[string]string{io.GCSEndpoint: f.URL + "/storage/v1/"}
	maps.Copy(all, props)
	fs, err := io.LoadFS(ctx, all, "gs://bucket/key")
	if err != nil {
		return "", err
	}
	file, err := fs.Open(context.Background(), "gs://bucket/key")
	if err != nil {
		return "", err
	}
	defer file.Close()
	content, err := stdio.ReadAll(file)

	return string(content), err
}

func TestFileIOsShareGCSTokens(t *testing.T) {
	for _, tt := range []struct {
		name  string
		props func(t *testing.T, f *fakeGCP) map[string]string
	}{
		{"metadata server", func(*testing.T, *fakeGCP) map[string]string { return nil }},
		{"service account key", func(t *testing.T, f *fakeGCP) map[string]string {
			return map[string]string{io.GCSJSONKey: serviceAccountKey(t, f.URL+"/token")}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeGCP(t)
			props := tt.props(t, f)

			// The first FileIO's context must not end the token source with it.
			ctx, cancel := context.WithCancel(t.Context())
			_, err := f.read(ctx, props)
			require.NoError(t, err)
			cancel()
			_, err = f.read(ctx, props)
			require.ErrorIs(t, err, context.Canceled)

			for range 4 {
				_, err := f.read(t.Context(), props)
				require.NoError(t, err)
			}
			assert.EqualValues(t, 1, f.tokens.Load())
		})
	}
}

// A refresh after the first FileIO's context is done must still work.
func TestSharedGCSTokensAreRefreshed(t *testing.T) {
	f := newFakeGCP(t)
	f.expiresIn.Store(1) // less than the margin before expiry at which oauth2 refreshes
	props := map[string]string{io.GCSJSONKey: serviceAccountKey(t, f.URL+"/token")}

	for range 3 {
		ctx, cancel := context.WithCancel(t.Context())
		_, err := f.read(ctx, props)
		cancel()
		require.NoError(t, err)
	}
	assert.EqualValues(t, 3, f.tokens.Load())
}

func TestFileIOsShareGCSTokensConcurrently(t *testing.T) {
	f := newFakeGCP(t)

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_, err := f.read(t.Context(), nil)
			assert.NoError(t, err)
		})
	}
	wg.Wait()
	assert.EqualValues(t, 1, f.tokens.Load())
}

func TestGCSIdentitiesDoNotShareTokens(t *testing.T) {
	f := newFakeGCP(t)
	path := filepath.Join(t.TempDir(), "key.json")

	_, err := f.read(t.Context(), nil)
	require.NoError(t, err)
	assert.EqualValues(t, 1, f.tokens.Load())

	// A rotated key file is picked up by the next FileIO.
	for i := range 2 {
		require.NoError(t, os.WriteFile(path, []byte(serviceAccountKey(t, f.URL+"/token")), 0o600))
		for range 2 {
			got, err := f.read(t.Context(), map[string]string{io.GCSKeyPath: path})
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprintf("Bearer token-%d", i+2), got)
		}
	}

	for _, token := range []string{"vended-1", "vended-2"} {
		got, err := f.read(t.Context(), map[string]string{io.GCSOAuthToken: token})
		require.NoError(t, err)
		assert.Equal(t, "Bearer "+token, got)
	}
	assert.EqualValues(t, 3, f.tokens.Load())
}

// Token requests of a caller's own HTTP client stay with that caller.
func TestGCSTokensOfCustomHTTPClientAreNotShared(t *testing.T) {
	f := newFakeGCP(t)
	props := map[string]string{io.GCSJSONKey: serviceAccountKey(t, f.URL+"/token")}
	ctx := context.WithValue(t.Context(), oauth2.HTTPClient, &http.Client{})

	for range 2 {
		_, err := f.read(ctx, props)
		require.NoError(t, err)
	}
	assert.EqualValues(t, 2, f.tokens.Load())
}

type tokenSourceFunc func() (*oauth2.Token, error)

func (f tokenSourceFunc) Token() (*oauth2.Token, error) { return f() }

func TestContextTokenSourceStopsWaiting(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	ctx, cancel := context.WithCancel(t.Context())
	src := contextTokenSource{ctx: ctx, src: tokenSourceFunc(func() (*oauth2.Token, error) {
		close(started)
		<-release

		return &oauth2.Token{}, nil
	})}

	go func() {
		<-started
		cancel()
	}()
	_, err := src.Token()
	require.ErrorIs(t, err, context.Canceled)
}
