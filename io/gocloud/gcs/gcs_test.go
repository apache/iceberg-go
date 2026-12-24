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
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2/google"
)

// Both parse without a real RSA key (the private key is only read lazily when a
// token is fetched), keeping tests hermetic.
const (
	authorizedUserJSON = `{"type":"authorized_user","client_id":"id","client_secret":"secret","refresh_token":"token"}`
	serviceAccountJSON = `{"type":"service_account","project_id":"p","private_key":"fake","client_email":"sa@p.iam.gserviceaccount.com","token_uri":"https://oauth2.googleapis.com/token"}`
)

func TestParseGCSConfigUseJSONAPI(t *testing.T) {
	t.Run("defaults to disabled", func(t *testing.T) {
		cfg := parseGCSConfig(map[string]string{}, gcsTarget{})
		assert.Len(t, cfg.ClientOptions, 0)
	})

	t.Run("enables reads on true", func(t *testing.T) {
		cfg := parseGCSConfig(map[string]string{io.GCSUseJSONAPI: "true"}, gcsTarget{})
		assert.Len(t, cfg.ClientOptions, 1)
	})

	t.Run("does not enable on false", func(t *testing.T) {
		cfg := parseGCSConfig(map[string]string{io.GCSUseJSONAPI: "false"}, gcsTarget{})
		assert.Len(t, cfg.ClientOptions, 0)
	})

	t.Run("does not enable on invalid value", func(t *testing.T) {
		cfg := parseGCSConfig(map[string]string{io.GCSUseJSONAPI: "not-a-bool"}, gcsTarget{})
		assert.Len(t, cfg.ClientOptions, 0)
	})
}

// Inline JSON key (gcs.jsonkey) yields explicit credentials, not ADC.
func TestGCSCredentialsFromInlineJSONKey(t *testing.T) {
	creds, err := gcsCredentials(context.Background(), map[string]string{
		io.GCSJSONKey:  authorizedUserJSON,
		io.GCSCredType: "authorized_user",
	})
	require.NoError(t, err)
	require.NotNil(t, creds, "GCSJSONKey should yield explicit credentials")
	assert.JSONEq(t, authorizedUserJSON, string(creds.JSON),
		"credentials must originate from the supplied key, not ADC")
}

// gcsCredentials must build credentials from a key file (GCSKeyPath).
func TestGCSCredentialsFromKeyPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sa.json")
	require.NoError(t, os.WriteFile(path, []byte(authorizedUserJSON), 0o600))

	creds, err := gcsCredentials(context.Background(), map[string]string{
		io.GCSKeyPath:  path,
		io.GCSCredType: "authorized_user",
	})
	require.NoError(t, err)
	require.NotNil(t, creds, "GCSKeyPath should yield explicit credentials")
	assert.JSONEq(t, authorizedUserJSON, string(creds.JSON))
}

// A missing key file is a hard error, not a silent fallback to ADC.
func TestGCSCredentialsMissingKeyPath(t *testing.T) {
	_, err := gcsCredentials(context.Background(), map[string]string{
		io.GCSKeyPath: filepath.Join(t.TempDir(), "does-not-exist.json"),
	})
	require.Error(t, err)
}

func TestResolveGCSCredType(t *testing.T) {
	for _, ct := range []string{"service_account", "authorized_user", "impersonated_service_account", "external_account"} {
		got, ok := resolveGCSCredType(map[string]string{io.GCSCredType: ct})
		require.True(t, ok, ct)
		assert.Equal(t, ct, got)
	}

	for name, props := range map[string]map[string]string{
		"unset":   {},
		"unknown": {io.GCSCredType: "not-a-real-type"},
	} {
		_, ok := resolveGCSCredType(props)
		assert.False(t, ok, name)
	}
}

func TestGCSCredentialsDefaultsToServiceAccount(t *testing.T) {
	creds, err := gcsCredentials(context.Background(), map[string]string{
		io.GCSJSONKey: serviceAccountJSON,
	})
	require.NoError(t, err)
	require.NotNil(t, creds)
	assert.JSONEq(t, serviceAccountJSON, string(creds.JSON))
}

func TestGCSCredentialsNonServiceAccountNeedsCredType(t *testing.T) {
	_, err := gcsCredentials(context.Background(), map[string]string{
		io.GCSJSONKey: authorizedUserJSON,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), io.GCSCredType)
}

func TestGCSCredentialsIgnoresUnknownCredType(t *testing.T) {
	creds, err := gcsCredentials(context.Background(), map[string]string{
		io.GCSJSONKey:  serviceAccountJSON,
		io.GCSCredType: "not-a-real-type",
	})
	require.NoError(t, err)
	require.NotNil(t, creds)
}

// gcs.no-auth yields nil credentials so the client is built anonymously.
func TestGCSCredentialsNoAuth(t *testing.T) {
	creds, err := gcsCredentials(context.Background(), map[string]string{io.GCSNoAuth: "true"})
	require.NoError(t, err)
	assert.Nil(t, creds)
}

func TestGCSCredentialsPropagatesADCError(t *testing.T) {
	t.Run("missing configured file", func(t *testing.T) {
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "missing.json"))

		creds, err := gcsCredentials(context.Background(), nil)
		require.ErrorContains(t, err, "gcs: no credentials found")
		require.ErrorContains(t, err, io.GCSNoAuth)
		assert.Nil(t, creds)
	})

	t.Run("no configured credentials", func(t *testing.T) {
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")

		creds, err := gcsCredentialsWithDefault(context.Background(), nil,
			func(context.Context) (*google.Credentials, error) {
				return nil, errors.New("application default credentials unavailable")
			})
		require.ErrorContains(t, err, "gcs: no credentials found")
		require.ErrorContains(t, err, io.GCSNoAuth)
		assert.Nil(t, creds)
	})

	t.Run("nil credentials", func(t *testing.T) {
		creds, err := gcsCredentialsWithDefault(context.Background(), nil,
			func(context.Context) (*google.Credentials, error) { return nil, nil })
		require.ErrorContains(t, err, "gcs: no credentials found")
		assert.Nil(t, creds)
	})

	t.Run("no-auth skips default credentials", func(t *testing.T) {
		called := false
		creds, err := gcsCredentialsWithDefault(context.Background(), map[string]string{io.GCSNoAuth: "true"},
			func(context.Context) (*google.Credentials, error) {
				called = true

				return nil, errors.New("default credentials should not be requested")
			})
		require.NoError(t, err)
		assert.Nil(t, creds)
		assert.False(t, called)
	})

	creds, err := gcsCredentials(context.Background(), map[string]string{io.GCSNoAuth: "true"})
	require.NoError(t, err)
	assert.Nil(t, creds)
}

// A vended gcs.oauth2.token is turned into a static token source, not dropped.
func TestGCSCredentialsFromOAuthToken(t *testing.T) {
	exp := time.Now().Add(time.Hour).UnixMilli()
	creds, err := gcsCredentials(context.Background(), map[string]string{
		io.GCSOAuthToken:     "vended-token",
		io.GCSOAuthExpiresAt: strconv.FormatInt(exp, 10),
	})
	require.NoError(t, err)
	require.NotNil(t, creds)
	require.NotNil(t, creds.TokenSource)

	tok, err := creds.TokenSource.Token()
	require.NoError(t, err)
	assert.Equal(t, "vended-token", tok.AccessToken)
	assert.Equal(t, time.UnixMilli(exp), tok.Expiry)
}

// gcs.service.host is the standard endpoint key; gcs.endpoint is a fallback alias.
func TestGCSEndpointPrefersServiceHost(t *testing.T) {
	assert.Equal(t, "svc", gcsEndpoint(map[string]string{io.GCSServiceHost: "svc"}))
	assert.Equal(t, "ep", gcsEndpoint(map[string]string{io.GCSEndpoint: "ep"}))
	assert.Equal(t, "svc", gcsEndpoint(map[string]string{io.GCSServiceHost: "svc", io.GCSEndpoint: "ep"}))
	assert.Empty(t, gcsEndpoint(map[string]string{}))
}

func clearGCSEnv(t *testing.T) {
	for k, v := range map[string]string{"STORAGE_EMULATOR_HOST": "", "GOOGLE_CLOUD_UNIVERSE_DOMAIN": "", "GOOGLE_API_USE_MTLS_ENDPOINT": "never", "GOOGLE_API_USE_MTLS": "", "GOOGLE_API_USE_CLIENT_CERTIFICATE": ""} {
		t.Setenv(k, v)
	}
}

func TestGCSStorageIdentity(t *testing.T) {
	clearGCSEnv(t)
	ctx := t.Context()
	idOf := func(location string, props map[string]string) string {
		merged := map[string]string{io.GCSNoAuth: "true"}
		maps.Copy(merged, props)
		fsys, err := io.LoadFS(ctx, merged, location)
		require.NoError(t, err)
		id, err := fsys.(io.StorageIdentityIO).StorageIdentity()
		require.NoError(t, err)
		require.NotEmpty(t, id)

		return id
	}

	const loc = "gs://bucket-a/table"
	base := idOf(loc, nil)
	assert.Equal(t, base, idOf(loc, map[string]string{"comment": "ok", io.GCSUseJSONAPI: "true"}))
	assert.NotEqual(t, base, idOf("gs://bucket-b/table", nil))
	assert.NotEqual(t, base, idOf(loc, map[string]string{io.GCSServiceHost: "http://gcs-a.example"}))
	assert.NotEqual(t, base, idOf(loc, map[string]string{io.GCSEndpoint: "http://gcs-b.example"}))
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", defaultGCSUniverseDomain)
	assert.Equal(t, base, idOf(loc, nil))
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "custom.universe.example")
	assert.NotEqual(t, base, idOf(loc, nil))
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
	fullEP, bareEP := idOf(loc, map[string]string{io.GCSServiceHost: "https://gcs-a.example/storage/v1/"}), idOf(loc, map[string]string{io.GCSEndpoint: "127.0.0.1:4443"})
	t.Setenv("STORAGE_EMULATOR_HOST", "localhost:4443")
	emuBare := idOf(loc, nil)
	assert.NotEqual(t, base, emuBare)
	assert.NotEqual(t, bareEP, idOf(loc, map[string]string{io.GCSEndpoint: "127.0.0.1:4443"}))
	assert.Equal(t, fullEP, idOf(loc, map[string]string{io.GCSServiceHost: "https://gcs-a.example/storage/v1/"}))
	t.Setenv("STORAGE_EMULATOR_HOST", "http://localhost:4443")
	assert.Equal(t, emuBare, idOf(loc, nil))
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestResolveGCSTargetAndBucketConsistency(t *testing.T) {
	ctx, noAuth := t.Context(), map[string]string{io.GCSNoAuth: "true"}
	parsedBucket, err := url.Parse("gs://bucket-a/table")
	require.NoError(t, err)
	captureHost := func(target gcsTarget) string {
		var gotHost string
		bkt, storageClient, err := createGCSBucketWithTransport(ctx, parsedBucket, noAuth, target, roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotHost = r.URL.Scheme + "://" + r.URL.Host

			return nil, errors.New("stop-after-capture")
		}))
		require.NoError(t, err)
		defer func() {
			_ = bkt.Close()
			_ = storageClient.Close()
		}()
		_, _ = bkt.Exists(ctx, "probe")
		require.NotEmpty(t, gotHost)

		return gotHost
	}
	probeBucket := func(props map[string]string, target gcsTarget) {
		bkt, storageClient, err := createGCSBucket(ctx, parsedBucket, props, target)
		require.NoError(t, err)
		_, _ = bkt.Exists(ctx, "probe")
		require.NoError(t, bkt.Close())
		require.NoError(t, storageClient.Close())
	}
	newStub := func() (*httptest.Server, *atomic.Int32, *atomic.Value) {
		var hits atomic.Int32
		var lastAuth atomic.Value
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			lastAuth.Store(r.Header.Get("Authorization"))
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(srv.Close)

		return srv, &hits, &lastAuth
	}

	clearGCSEnv(t)
	emuA, hitsA, _ := newStub()
	emuB, hitsB, _ := newStub()
	defTarget, err := resolveGCSTarget(ctx, noAuth)
	require.NoError(t, err)
	assert.Equal(t, "https://storage.googleapis.com/storage/v1/", defTarget.endpoint)
	t.Setenv("STORAGE_EMULATOR_HOST", emuA.URL)
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "mutated.universe.example")
	assert.Equal(t, "https://storage.googleapis.com", captureHost(defTarget))
	assert.Zero(t, hitsA.Load())

	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
	emuTarget, err := resolveGCSTarget(ctx, noAuth)
	require.NoError(t, err)
	for _, mutated := range []string{"", emuB.URL} {
		t.Setenv("STORAGE_EMULATOR_HOST", mutated)
		probeBucket(noAuth, emuTarget)
	}
	assert.Equal(t, int32(2), hitsA.Load())
	assert.Zero(t, hitsB.Load())

	clearGCSEnv(t)
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "custom.universe.example")
	univTarget, err := resolveGCSTarget(ctx, noAuth)
	require.NoError(t, err)
	assert.Equal(t, "https://storage.custom.universe.example/storage/v1/", univTarget.endpoint)
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "")
	assert.Equal(t, "https://storage.custom.universe.example", captureHost(univTarget))
	t.Setenv("GOOGLE_API_USE_MTLS_ENDPOINT", "always")
	mtlsTarget, err := resolveGCSTarget(ctx, noAuth)
	require.NoError(t, err)
	assert.Equal(t, "https://storage.mtls.googleapis.com/storage/v1/", mtlsTarget.endpoint)
	assert.Equal(t, "https://storage.mtls.googleapis.com", captureHost(mtlsTarget))
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "custom.universe.example")
	_, err = resolveGCSTarget(ctx, noAuth)
	require.Error(t, err)

	srv, _, lastAuth := newStub()
	srvURL, err := url.Parse(srv.URL)
	require.NoError(t, err)
	for _, tc := range [][3]string{
		{"localhost:4443", srv.URL + "/storage/v1/", ""},
		{"localhost:4443", srvURL.Host, ""},
		{"", srv.URL + "/storage/v1/", "Bearer secret-token"},
	} {
		clearGCSEnv(t)
		t.Setenv("STORAGE_EMULATOR_HOST", tc[0])
		lastAuth.Store("<unset>")
		props := map[string]string{io.GCSOAuthToken: "secret-token", io.GCSEndpoint: tc[1]}
		target, err := resolveGCSTarget(ctx, props)
		require.NoError(t, err)
		probeBucket(props, target)
		assert.Equal(t, tc[2], lastAuth.Load())
	}
}
