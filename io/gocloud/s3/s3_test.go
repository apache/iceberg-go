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

package s3

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	stdio "io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/awsconfig"
	internalaws "github.com/apache/iceberg-go/internal/awsconfig"
	"github.com/apache/iceberg-go/io"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type httpClientFunc func(*http.Request) (*http.Response, error)

func (f httpClientFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestResolveS3AWSConfigCredentialPrecedence(t *testing.T) {
	t.Parallel()

	retrieve := func(t *testing.T, cfg *aws.Config) string {
		t.Helper()
		creds, err := cfg.Credentials.Retrieve(context.Background())
		require.NoError(t, err)

		return creds.AccessKeyID
	}

	ctxCfg := aws.Config{Credentials: credentials.NewStaticCredentialsProvider("CTX", "ctxsecret", "")}
	ctxWith := awsconfig.NewContext(context.Background(), &ctxCfg)

	// Explicit s3.* creds win over an ambient context config, without mutating it.
	t.Run("explicit props override ctx config", func(t *testing.T) {
		t.Parallel()
		cfg, err := resolveS3AWSConfig(ctxWith, map[string]string{
			io.S3AccessKeyID: "PROPS", io.S3SecretAccessKey: "propssecret",
		})
		require.NoError(t, err)
		assert.Equal(t, "PROPS", retrieve(t, cfg))
		assert.Equal(t, "CTX", retrieve(t, &ctxCfg), "shared ctx config must not be mutated")
	})

	// With no s3.* creds, the context config is used unchanged.
	t.Run("ctx config used when no props creds", func(t *testing.T) {
		t.Parallel()
		cfg, err := resolveS3AWSConfig(ctxWith, map[string]string{})
		require.NoError(t, err)
		assert.Equal(t, "CTX", retrieve(t, cfg))
	})

	// With no context config, creds come from the s3.* props.
	t.Run("props creds used when no ctx config", func(t *testing.T) {
		t.Parallel()
		cfg, err := resolveS3AWSConfig(context.Background(), map[string]string{
			io.S3AccessKeyID: "PROPS", io.S3SecretAccessKey: "propssecret", io.S3Region: "us-east-1",
		})
		require.NoError(t, err)
		assert.Equal(t, "PROPS", retrieve(t, cfg))
	})

	// The result is always a copy, so mutating it never touches the shared config.
	t.Run("never mutates the shared ctx config", func(t *testing.T) {
		t.Parallel()
		shared := &aws.Config{Credentials: credentials.NewStaticCredentialsProvider("CTX", "ctxsecret", "")}
		cfg, err := resolveS3AWSConfig(awsconfig.NewContext(context.Background(), shared), map[string]string{})
		require.NoError(t, err)
		require.NotSame(t, shared, cfg)

		cfg.HTTPClient = http.DefaultClient
		assert.Nil(t, shared.HTTPClient, "shared ctx config must stay unmutated")
	})

	// A partial key set must fail consistently, even with ambient credentials.
	t.Run("partial props creds are rejected", func(t *testing.T) {
		t.Parallel()
		_, err := resolveS3AWSConfig(ctxWith, map[string]string{io.S3AccessKeyID: "PARTIAL"})
		require.ErrorIs(t, err, internalaws.ErrIncompleteStaticCredentials)
		require.ErrorContains(t, err, "s3.access-key-id and s3.secret-access-key must be configured together")
	})

	// Explicit region overrides the context config's region, without mutating it.
	t.Run("explicit region overrides ctx config", func(t *testing.T) {
		t.Parallel()
		shared := &aws.Config{Region: "ctx-region", Credentials: credentials.NewStaticCredentialsProvider("CTX", "s", "")}
		cfg, err := resolveS3AWSConfig(awsconfig.NewContext(context.Background(), shared), map[string]string{io.S3Region: "props-region"})
		require.NoError(t, err)
		assert.Equal(t, "props-region", cfg.Region)
		assert.Equal(t, "ctx-region", shared.Region, "shared ctx config must not be mutated")
	})

	// Explicit proxy and connect timeout apply over a context config without mutating it.
	t.Run("explicit proxy and connect timeout apply over ctx config", func(t *testing.T) {
		t.Parallel()
		shared := &aws.Config{Region: "ctx-region", Credentials: credentials.NewStaticCredentialsProvider("CTX", "s", "")}
		cfg, err := resolveS3AWSConfig(awsconfig.NewContext(context.Background(), shared), map[string]string{
			io.S3ProxyURI:       "http://proxy.example.com:8080",
			io.S3ConnectTimeout: "5s",
		})
		require.NoError(t, err)
		client, ok := cfg.HTTPClient.(*awshttp.BuildableClient)
		require.True(t, ok)
		assert.Equal(t, 5*time.Second, client.GetDialer().Timeout)
		assertS3TransportTuning(t, client.GetTransport())
		assertProxyURL(t, client.GetTransport(), "http://proxy.example.com:8080")
		assert.Nil(t, shared.HTTPClient, "shared ctx config must not be mutated")
	})

	// Existing BuildableClient transport options are preserved when applying proxy/timeout.
	t.Run("buildable client options preserved when applying proxy and timeout", func(t *testing.T) {
		t.Parallel()
		baseClient := newS3BuildableClient().WithTransportOptions(func(tr *http.Transport) {
			tr.MaxResponseHeaderBytes = 1 << 20
		})
		origTimeout := baseClient.GetDialer().Timeout
		shared := &aws.Config{Region: "ctx-region", HTTPClient: baseClient}
		cfg, err := resolveS3AWSConfig(awsconfig.NewContext(context.Background(), shared), map[string]string{
			io.S3ProxyURI:       "http://proxy.example.com:8080",
			io.S3ConnectTimeout: "7s",
		})
		require.NoError(t, err)
		client, ok := cfg.HTTPClient.(*awshttp.BuildableClient)
		require.True(t, ok)
		assert.Equal(t, int64(1<<20), client.GetTransport().MaxResponseHeaderBytes)
		assertProxyURL(t, client.GetTransport(), "http://proxy.example.com:8080")
		assert.Equal(t, origTimeout, baseClient.GetDialer().Timeout, "shared buildable client dialer must not be mutated")
		baseProxy, err := baseClient.GetTransport().Proxy(&http.Request{URL: &url.URL{Scheme: "https", Host: "s3.amazonaws.com"}})
		require.NoError(t, err)
		assert.NotEqual(t, "http://proxy.example.com:8080", fmt.Sprint(baseProxy), "shared buildable client proxy must not be mutated")
	})

	// Caller-supplied BuildableClient custom DialContext is preserved and wrapped with the connect timeout.
	t.Run("buildable client custom DialContext preserved when applying connect timeout", func(t *testing.T) {
		t.Parallel()
		var (
			dialCalls int
			hasDL     bool
			remDL     time.Duration
		)
		baseClient := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
			tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				dialCalls++
				var dl time.Time
				dl, hasDL = ctx.Deadline()
				if hasDL {
					remDL = time.Until(dl)
				}

				return nil, errors.New("custom buildable dial sentinel")
			}
		})
		shared := &aws.Config{Region: "ctx-region", HTTPClient: baseClient}
		cfg, err := resolveS3AWSConfig(awsconfig.NewContext(context.Background(), shared), map[string]string{
			io.S3ProxyURI:       "http://proxy.example.com:8080",
			io.S3ConnectTimeout: "3s",
		})
		require.NoError(t, err)
		client, ok := cfg.HTTPClient.(*awshttp.BuildableClient)
		require.True(t, ok)

		assertProxyURL(t, client.GetTransport(), "http://proxy.example.com:8080")
		_, dialErr := client.GetTransport().DialContext(context.Background(), "tcp", "example.com:443")
		require.ErrorContains(t, dialErr, "custom buildable dial sentinel")
		assert.Equal(t, 1, dialCalls, "custom DialContext must be invoked")
		assert.True(t, hasDL, "wrapped DialContext must carry a deadline")
		assert.Greater(t, remDL, time.Duration(0))
		assert.LessOrEqual(t, remDL, 3*time.Second)

		// Original caller BuildableClient must not be mutated.
		hasDL = false
		_, baseErr := baseClient.GetTransport().DialContext(context.Background(), "tcp", "example.com:443")
		require.ErrorContains(t, baseErr, "custom buildable dial sentinel")
		assert.Equal(t, 2, dialCalls)
		assert.False(t, hasDL, "original buildable client DialContext must not be mutated")
		baseProxy, err := baseClient.GetTransport().Proxy(&http.Request{URL: &url.URL{Scheme: "https", Host: "s3.amazonaws.com"}})
		require.NoError(t, err)
		assert.NotEqual(t, "http://proxy.example.com:8080", fmt.Sprint(baseProxy), "original buildable client proxy must not be mutated")
	})

	// Deprecated Dial and DialTLS hooks are rejected when s3.connect-timeout is set,
	// but remain allowed for proxy-only overrides.
	//nolint:staticcheck // SA1019: intentionally exercise deprecated Transport.Dial and DialTLS hooks
	t.Run("deprecated Dial and DialTLS hooks rejected with connect timeout", func(t *testing.T) {
		t.Parallel()
		legacyDial := func(_, _ string) (net.Conn, error) { return nil, errors.New("legacy dial") }

		// *http.Client with deprecated Dial.
		_, err := resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{
				HTTPClient: &http.Client{Transport: &http.Transport{Dial: legacyDial}},
			}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.ErrorContains(t, err, "deprecated Dial hook")

		// *http.Client with deprecated DialTLS.
		_, err = resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{
				HTTPClient: &http.Client{Transport: &http.Transport{DialTLS: legacyDial}},
			}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.ErrorContains(t, err, "deprecated DialTLS hook")

		// *awshttp.BuildableClient with deprecated Dial (nil DialContext).
		buildableDial := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
			tr.DialContext = nil
			tr.Dial = legacyDial
		})
		_, err = resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{HTTPClient: buildableDial}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.ErrorContains(t, err, "deprecated Dial hook")

		// *awshttp.BuildableClient with deprecated DialTLS (nil DialTLSContext).
		buildableDialTLS := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
			tr.DialTLS = legacyDial
		})
		_, err = resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{HTTPClient: buildableDialTLS}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.ErrorContains(t, err, "deprecated DialTLS hook")

		// Proxy-only succeeds without dropping deprecated Dial or DialTLS hooks.
		cfg, err := resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{
				HTTPClient: &http.Client{Transport: &http.Transport{Dial: legacyDial, DialTLS: legacyDial}},
			}),
			map[string]string{io.S3ProxyURI: "http://proxy.example.com:8080"},
		)
		require.NoError(t, err)
		gotTr := cfg.HTTPClient.(*http.Client).Transport.(*http.Transport)
		assertProxyURL(t, gotTr, "http://proxy.example.com:8080")
		assert.Nil(t, gotTr.DialContext)
		assert.NotNil(t, gotTr.Dial)
		assert.NotNil(t, gotTr.DialTLS)

		cfg, err = resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{HTTPClient: buildableDial}),
			map[string]string{io.S3ProxyURI: "http://proxy.example.com:8080"},
		)
		require.NoError(t, err)
		gotBuildableTr := cfg.HTTPClient.(*awshttp.BuildableClient).GetTransport()
		assertProxyURL(t, gotBuildableTr, "http://proxy.example.com:8080")
		assert.Nil(t, gotBuildableTr.DialContext)
		assert.NotNil(t, gotBuildableTr.Dial)
	})

	// createS3Bucket lets s3.NewFromConfig apply DefaultsMode TLS/read-timeout
	// settings first, then restores s3.connect-timeout and any wrapped dial hooks.
	t.Run("createS3Bucket preserves connect timeout, custom DialContext, and DefaultsMode TLS timeout", func(t *testing.T) {
		t.Parallel()
		bucketURL, err := url.Parse("s3://test-bucket")
		require.NoError(t, err)

		var (
			dialCalls int
			dialAddr  string
			hasDL     bool
			remDL     time.Duration
		)
		baseClient := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
			tr.DialContext = func(ctx context.Context, _, addr string) (net.Conn, error) {
				dialCalls++
				dialAddr = addr
				var dl time.Time
				dl, hasDL = ctx.Deadline()
				if hasDL {
					remDL = time.Until(dl)
				}

				return nil, errors.New("defaults-mode dial sentinel")
			}
		})
		shared := &aws.Config{
			Region:       "us-east-1",
			DefaultsMode: aws.DefaultsModeMobile,
			HTTPClient:   baseClient,
		}
		bucket, s3Client, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), shared),
			bucketURL,
			map[string]string{
				io.S3ProxyURI:       "http://proxy.example.com:8080",
				io.S3ConnectTimeout: "3s",
			},
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket.Close() })

		gotBuildable, isBuildable := s3Client.Options().HTTPClient.(*awshttp.BuildableClient)
		require.True(t, isBuildable, "HTTPClient should remain a BuildableClient after DefaultsMode resolution")
		assert.Equal(t, 30*time.Second, gotBuildable.GetTransport().TLSHandshakeTimeout,
			"DefaultsModeMobile TLSHandshakeTimeout must be preserved")
		assert.Equal(t, 3*time.Second, gotBuildable.GetDialer().Timeout,
			"s3.connect-timeout must win over DefaultsModeMobile connect timeout")

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.com", nil)
		require.NoError(t, err)
		_, doErr := s3Client.Options().HTTPClient.Do(req)
		require.ErrorContains(t, doErr, "defaults-mode dial sentinel")
		assert.Equal(t, 1, dialCalls, "custom DialContext must be preserved under DefaultsModeMobile")
		assert.Equal(t, "proxy.example.com:8080", dialAddr, "configured proxy must be used")
		assert.True(t, hasDL, "wrapped DialContext must carry a deadline")
		assert.Greater(t, remDL, time.Duration(0))
		assert.LessOrEqual(t, remDL, 3*time.Second)

		// nil HTTPClient + DefaultsModeMobile + s3.connect-timeout keeps Mobile TLS timeout and 7s connect timeout.
		nilClientCfg := &aws.Config{
			Region:       "us-east-1",
			DefaultsMode: aws.DefaultsModeMobile,
		}
		bucket2, s3Client2, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), nilClientCfg),
			bucketURL,
			map[string]string{io.S3ConnectTimeout: "7s"},
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket2.Close() })

		gotBuildable2, isBuildable2 := s3Client2.Options().HTTPClient.(*awshttp.BuildableClient)
		require.True(t, isBuildable2)
		assert.Equal(t, 30*time.Second, gotBuildable2.GetTransport().TLSHandshakeTimeout)
		assert.Equal(t, 7*time.Second, gotBuildable2.GetDialer().Timeout)

		// Proxy-only without s3.connect-timeout keeps both DefaultsMode timeouts active.
		proxyOnlyCfg := &aws.Config{
			Region:       "us-east-1",
			DefaultsMode: aws.DefaultsModeStandard,
		}
		bucket3, s3Client3, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), proxyOnlyCfg),
			bucketURL,
			map[string]string{io.S3ProxyURI: "http://proxy.example.com:8080"},
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket3.Close() })

		gotBuildable3, isBuildable3 := s3Client3.Options().HTTPClient.(*awshttp.BuildableClient)
		require.True(t, isBuildable3)
		assert.Equal(t, 3100*time.Millisecond, gotBuildable3.GetTransport().TLSHandshakeTimeout)
		assert.Equal(t, 3100*time.Millisecond, gotBuildable3.GetDialer().Timeout)
		assertProxyURL(t, gotBuildable3.GetTransport(), "http://proxy.example.com:8080")
	})

	t.Run("ServiceOptions custom DialContext preserved with s3.connect-timeout", func(t *testing.T) {
		var (
			dialCalls int
			hasDL     bool
			remDL     time.Duration
		)
		shared := &aws.Config{
			Region:       "us-east-1",
			DefaultsMode: aws.DefaultsModeMobile,
			ServiceOptions: []func(string, any){
				func(serviceID string, opt any) {
					if serviceID != s3.ServiceID {
						return
					}
					o := opt.(*s3.Options)
					b := o.HTTPClient.(*awshttp.BuildableClient)
					o.HTTPClient = b.WithTransportOptions(func(tr *http.Transport) {
						tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
							dialCalls++
							var dl time.Time
							dl, hasDL = ctx.Deadline()
							if hasDL {
								remDL = time.Until(dl)
							}

							return nil, errors.New("service-opt dial sentinel")
						}
					})
				},
			},
		}
		bucket, s3Client, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), shared),
			&url.URL{Scheme: "s3", Host: "test-bucket"},
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket.Close() })

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://example.com", nil)
		require.NoError(t, err)
		_, doErr := s3Client.Options().HTTPClient.Do(req)
		require.ErrorContains(t, doErr, "service-opt dial sentinel")
		assert.Equal(t, 1, dialCalls, "ServiceOptions custom DialContext must not be overwritten")
		assert.True(t, hasDL, "ServiceOptions DialContext must still receive s3.connect-timeout deadline")
		assert.Greater(t, remDL, time.Duration(0))
		assert.LessOrEqual(t, remDL, 3*time.Second)
	})

	t.Run("ServiceOptions replacing HTTPClient still applies proxy and connect timeout or errors", func(t *testing.T) {
		props := map[string]string{
			io.S3ProxyURI:       "http://proxy.example.com:8080",
			io.S3ConnectTimeout: "3s",
		}
		makeCfg := func(replace aws.HTTPClient) *aws.Config {
			return &aws.Config{
				Region: "us-east-1",
				ServiceOptions: []func(string, any){
					func(serviceID string, opt any) {
						if serviceID == s3.ServiceID {
							opt.(*s3.Options).HTTPClient = replace
						}
					},
				},
			}
		}

		// Replacement BuildableClient retains both s3.proxy-uri and s3.connect-timeout.
		bucket, s3Client, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), makeCfg(awshttp.NewBuildableClient())),
			&url.URL{Scheme: "s3", Host: "test-bucket"},
			props,
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket.Close() })
		gotBuildable, ok := s3Client.Options().HTTPClient.(*awshttp.BuildableClient)
		require.True(t, ok)
		assertProxyURL(t, gotBuildable.GetTransport(), "http://proxy.example.com:8080")

		// Replacement *http.Client gets cloned with both s3.proxy-uri and s3.connect-timeout.
		customStd := &http.Client{Transport: &http.Transport{}}
		bucket2, s3Client2, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), makeCfg(customStd)),
			&url.URL{Scheme: "s3", Host: "test-bucket"},
			props,
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket2.Close() })
		gotStd, ok := s3Client2.Options().HTTPClient.(*http.Client)
		require.True(t, ok)
		require.NotSame(t, customStd, gotStd)
		assertProxyURL(t, gotStd.Transport.(*http.Transport), "http://proxy.example.com:8080")
		assert.NotNil(t, gotStd.Transport.(*http.Transport).DialContext)

		// Replacement unsupported aws.HTTPClient returns an error instead of silently ignoring properties.
		_, _, err = createS3Bucket(
			awsconfig.NewContext(context.Background(), makeCfg(&wrappedHTTPClient{Client: &http.Client{}})),
			&url.URL{Scheme: "s3", Host: "test-bucket"},
			props,
		)
		require.ErrorContains(t, err, "cannot apply s3 proxy or connect timeout")

		// ServiceOptions mutating *http.Client.Transport in place still gets proxy and connect timeout applied.
		inPlaceStd := &http.Client{Transport: &http.Transport{}}
		inPlaceCfg := &aws.Config{
			Region:     "us-east-1",
			HTTPClient: inPlaceStd,
			ServiceOptions: []func(string, any){
				func(serviceID string, opt any) {
					if serviceID == s3.ServiceID {
						opt.(*s3.Options).HTTPClient.(*http.Client).Transport = &http.Transport{}
					}
				},
			},
		}
		bucket3, s3Client3, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), inPlaceCfg),
			&url.URL{Scheme: "s3", Host: "test-bucket"},
			props,
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket3.Close() })
		gotStd3 := s3Client3.Options().HTTPClient.(*http.Client)
		assertProxyURL(t, gotStd3.Transport.(*http.Transport), "http://proxy.example.com:8080")
		assert.NotNil(t, gotStd3.Transport.(*http.Transport).DialContext)

		// Uncomparable function-backed aws.HTTPClient does not panic when no transport overrides are configured.
		fnClient := aws.HTTPClient(httpClientFunc(func(*http.Request) (*http.Response, error) { return nil, nil }))
		bucket4, _, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), &aws.Config{Region: "us-east-1", HTTPClient: fnClient}),
			&url.URL{Scheme: "s3", Host: "test-bucket"},
			map[string]string{},
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket4.Close() })

		// Remote signing wrapped client stays intact when proxy and connect timeout are also set.
		rsProps := map[string]string{
			io.S3ProxyURI:             "http://proxy.example.com:8080",
			io.S3ConnectTimeout:       "3s",
			io.S3RemoteSigningEnabled: "true",
			"s3.signer.uri":           "https://signer.example.com/sign",
		}
		bucket5, s3Client5, err := createS3Bucket(
			awsconfig.NewContext(context.Background(), &aws.Config{Region: "us-east-1"}),
			&url.URL{Scheme: "s3", Host: "test-bucket"},
			rsProps,
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = bucket5.Close() })
		_, ok = s3Client5.Options().HTTPClient.(*remoteSigningClient)
		assert.True(t, ok)
	})

	// Cloning a default &http.Transport{} preserves HTTP/2 over TLS when adding a dialer,
	// while explicit HTTP/2 opt-outs stay on HTTP/1.1.
	t.Run("cloned http transport preserves effective HTTP/2 configuration over TLS", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		srv.EnableHTTP2 = true
		srv.StartTLS()
		t.Cleanup(srv.Close)

		rootCAs := srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs

		// Zero-value &http.Transport{} enables HTTP/2 by default; cloning and setting
		// s3.connect-timeout must keep HTTP/2 working instead of advertising "h2" without a handler.
		cfg, err := resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{
				HTTPClient: &http.Client{Transport: &http.Transport{}},
			}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.NoError(t, err)
		gotClient := cfg.HTTPClient.(*http.Client)
		gotTr := gotClient.Transport.(*http.Transport)
		if gotTr.TLSClientConfig == nil {
			gotTr.TLSClientConfig = &tls.Config{RootCAs: rootCAs}
		} else {
			gotTr.TLSClientConfig.RootCAs = rootCAs
		}
		resp, err := gotClient.Get(srv.URL)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, 2, resp.ProtoMajor)

		// Explicit TLSNextProto opt-out stays on HTTP/1.1.
		optOutCfg, err := resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{
				HTTPClient: &http.Client{Transport: &http.Transport{
					TLSNextProto:    make(map[string]func(string, *tls.Conn) http.RoundTripper),
					TLSClientConfig: &tls.Config{RootCAs: rootCAs},
				}},
			}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.NoError(t, err)
		optOutClient := optOutCfg.HTTPClient.(*http.Client)
		assert.False(t, optOutClient.Transport.(*http.Transport).ForceAttemptHTTP2)
		optOutResp, err := optOutClient.Get(srv.URL)
		require.NoError(t, err)
		_ = optOutResp.Body.Close()
		assert.Equal(t, 1, optOutResp.ProtoMajor)

		// Custom TLSClientConfig with ForceAttemptHTTP2=false stays on HTTP/1.1.
		customTLSCfg, err := resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{
				HTTPClient: &http.Client{Transport: &http.Transport{
					TLSClientConfig: &tls.Config{RootCAs: rootCAs},
				}},
			}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.NoError(t, err)
		customTLSClient := customTLSCfg.HTTPClient.(*http.Client)
		assert.False(t, customTLSClient.Transport.(*http.Transport).ForceAttemptHTTP2)
		customTLSResp, err := customTLSClient.Get(srv.URL)
		require.NoError(t, err)
		_ = customTLSResp.Body.Close()
		assert.Equal(t, 1, customTLSResp.ProtoMajor)
	})

	// Invalid proxy or connect timeout fails even when a context config is present.
	t.Run("invalid transport props rejected with ctx config", func(t *testing.T) {
		t.Parallel()
		_, err := resolveS3AWSConfig(ctxWith, map[string]string{io.S3ProxyURI: "://bad"})
		require.ErrorContains(t, err, "invalid s3 proxy url")
		_, err = resolveS3AWSConfig(ctxWith, map[string]string{io.S3ConnectTimeout: "not-a-duration"})
		require.ErrorContains(t, err, "invalid s3.connect-timeout")
	})

	// Standard *http.Client transport settings, DialContext, and DialTLSContext are preserved on a cloned client.
	t.Run("http client transport options preserved when applying proxy and timeout", func(t *testing.T) {
		t.Parallel()
		var (
			dialCalled    bool
			hasDL         bool
			remDL         time.Duration
			tlsDialCalled bool
			hasTLSDL      bool
			remTLSDL      time.Duration
		)
		baseTr := &http.Transport{
			MaxResponseHeaderBytes: 2 << 20,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				dialCalled = true
				var dl time.Time
				dl, hasDL = ctx.Deadline()
				if hasDL {
					remDL = time.Until(dl)
				}

				return nil, errors.New("custom dial sentinel")
			},
			DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				tlsDialCalled = true
				var dl time.Time
				dl, hasTLSDL = ctx.Deadline()
				if hasTLSDL {
					remTLSDL = time.Until(dl)
				}

				return nil, errors.New("custom tls dial sentinel")
			},
		}
		baseClient := &http.Client{Transport: baseTr, Timeout: 42 * time.Second}
		shared := &aws.Config{Region: "ctx-region", HTTPClient: baseClient}

		cfg, err := resolveS3AWSConfig(awsconfig.NewContext(context.Background(), shared), map[string]string{
			io.S3ProxyURI:       "http://proxy.example.com:8080",
			io.S3ConnectTimeout: "3s",
		})
		require.NoError(t, err)
		gotClient, ok := cfg.HTTPClient.(*http.Client)
		require.True(t, ok)
		require.NotSame(t, baseClient, gotClient)
		assert.Equal(t, 42*time.Second, gotClient.Timeout)
		gotTr, ok := gotClient.Transport.(*http.Transport)
		require.True(t, ok)
		require.NotSame(t, baseTr, gotTr)
		assert.Equal(t, int64(2<<20), gotTr.MaxResponseHeaderBytes)
		assertProxyURL(t, gotTr, "http://proxy.example.com:8080")
		require.NotNil(t, gotTr.DialContext)
		_, dialErr := gotTr.DialContext(context.Background(), "tcp", "example.com:443")
		require.ErrorContains(t, dialErr, "custom dial sentinel")
		assert.True(t, dialCalled, "custom DialContext must be preserved")
		assert.True(t, hasDL, "wrapped DialContext must carry a deadline")
		assert.LessOrEqual(t, remDL, 3*time.Second)
		require.NotNil(t, gotTr.DialTLSContext)
		_, tlsErr := gotTr.DialTLSContext(context.Background(), "tcp", "example.com:443")
		require.ErrorContains(t, tlsErr, "custom tls dial sentinel")
		assert.True(t, tlsDialCalled, "custom DialTLSContext must be preserved")
		assert.True(t, hasTLSDL, "wrapped DialTLSContext must carry a deadline")
		assert.LessOrEqual(t, remTLSDL, 3*time.Second)
		assert.Nil(t, baseTr.Proxy, "shared transport must not be mutated")
	})

	// *http.Client with nil Transport uses tuned transport with the configured proxy and timeout.
	t.Run("http client with nil transport applies proxy and timeout", func(t *testing.T) {
		t.Parallel()
		baseClient := &http.Client{Timeout: 42 * time.Second}
		shared := &aws.Config{Region: "ctx-region", HTTPClient: baseClient}

		cfg, err := resolveS3AWSConfig(awsconfig.NewContext(context.Background(), shared), map[string]string{
			io.S3ProxyURI:       "http://proxy.example.com:8080",
			io.S3ConnectTimeout: "60s",
		})
		require.NoError(t, err)
		gotClient, ok := cfg.HTTPClient.(*http.Client)
		require.True(t, ok)
		require.NotSame(t, baseClient, gotClient)
		assert.Equal(t, 42*time.Second, gotClient.Timeout)
		gotTr, ok := gotClient.Transport.(*http.Transport)
		require.True(t, ok)
		assertS3TransportTuning(t, gotTr)
		assertProxyURL(t, gotTr, "http://proxy.example.com:8080")
		assert.Nil(t, baseClient.Transport, "shared http client must not be mutated")
	})

	// *http.Transport with only DialTLSContext still gets a timed fallback DialContext.
	t.Run("http transport with only DialTLSContext also sets fallback DialContext", func(t *testing.T) {
		t.Parallel()
		baseTr := &http.Transport{
			DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				_, ok := ctx.Deadline()
				require.True(t, ok)

				return nil, errors.New("tls-only sentinel")
			},
		}
		cfg, err := resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{HTTPClient: &http.Client{Transport: baseTr}}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.NoError(t, err)
		gotTr := cfg.HTTPClient.(*http.Client).Transport.(*http.Transport)
		require.NotNil(t, gotTr.DialContext)
		_, tlsErr := gotTr.DialTLSContext(context.Background(), "tcp", "example.com:443")
		require.ErrorContains(t, tlsErr, "tls-only sentinel")
	})

	// Incompatible custom HTTP clients or RoundTrippers fail loudly instead of being silently dropped.
	t.Run("incompatible custom http client and transport return error", func(t *testing.T) {
		t.Parallel()
		customClient := &wrappedHTTPClient{Client: &http.Client{}}
		_, err := resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{HTTPClient: customClient}),
			map[string]string{io.S3ProxyURI: "http://proxy.example.com:8080"},
		)
		require.ErrorContains(t, err, "cannot apply s3 proxy or connect timeout to HTTP client")

		customRTClient := &http.Client{Transport: remoteSigningRoundTripFunc(func(*http.Request) (*http.Response, error) { return nil, nil })}
		_, err = resolveS3AWSConfig(
			awsconfig.NewContext(context.Background(), &aws.Config{HTTPClient: customRTClient}),
			map[string]string{io.S3ConnectTimeout: "3s"},
		)
		require.ErrorContains(t, err, "cannot apply s3 proxy or connect timeout to HTTP transport")
	})
}

func TestParseAWSConfigRejectsIncompleteStaticCredentials(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		props map[string]string
		err   string
	}{
		{"access key only", map[string]string{io.S3AccessKeyID: "access"}, "s3.access-key-id and s3.secret-access-key must be configured together"},
		{"secret key only", map[string]string{io.S3SecretAccessKey: "secret"}, "s3.access-key-id and s3.secret-access-key must be configured together"},
		{"session token only", map[string]string{io.S3SessionToken: "token"}, "s3.session-token requires s3.access-key-id and s3.secret-access-key"},
		{"access key and token", map[string]string{io.S3AccessKeyID: "access", io.S3SessionToken: "token"}, "s3.access-key-id and s3.secret-access-key must be configured together"},
		{"secret key and token", map[string]string{io.S3SecretAccessKey: "secret", io.S3SessionToken: "token"}, "s3.access-key-id and s3.secret-access-key must be configured together"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseAWSConfig(context.Background(), tt.props)
			require.ErrorIs(t, err, internalaws.ErrIncompleteStaticCredentials)
			require.ErrorContains(t, err, tt.err)
		})
	}

	t.Run("empty props use the default chain", func(t *testing.T) {
		t.Parallel()
		cfg, err := ParseAWSConfig(context.Background(), map[string]string{})
		require.NoError(t, err)
		_, static := cfg.Credentials.(credentials.StaticCredentialsProvider)
		assert.False(t, static)
	})

	t.Run("key pair without token is accepted", func(t *testing.T) {
		t.Parallel()
		cfg, err := ParseAWSConfig(context.Background(), map[string]string{
			io.S3AccessKeyID: "access", io.S3SecretAccessKey: "secret",
		})
		require.NoError(t, err)
		creds, err := cfg.Credentials.Retrieve(context.Background())
		require.NoError(t, err)
		assert.Empty(t, creds.SessionToken)
	})

	cfg, err := ParseAWSConfig(context.Background(), map[string]string{
		io.S3AccessKeyID: "access", io.S3SecretAccessKey: "secret", io.S3SessionToken: "token",
	})
	require.NoError(t, err)
	creds, err := cfg.Credentials.Retrieve(context.Background())
	require.NoError(t, err)
	require.Equal(t, "access", creds.AccessKeyID)
	require.Equal(t, "secret", creds.SecretAccessKey)
	require.Equal(t, "token", creds.SessionToken)
}

func TestParseAWSConfigRemoteSigningEnabled(t *testing.T) {
	t.Parallel()

	t.Run("signer uri present with remote signing explicitly enabled", func(t *testing.T) {
		t.Parallel()

		_, err := ParseAWSConfig(context.Background(), map[string]string{
			io.S3SignerURI:            "https://signer.example.com",
			io.S3RemoteSigningEnabled: "true",
		})
		require.NoError(t, err)
	})

	t.Run("signer uri present with remote signing explicitly disabled", func(t *testing.T) {
		t.Parallel()

		_, err := ParseAWSConfig(context.Background(), map[string]string{
			io.S3SignerURI:            "https://signer.example.com",
			io.S3RemoteSigningEnabled: "false",
			io.S3Region:               "us-east-1",
		})
		require.NoError(t, err)
	})

	t.Run("signer uri present without remote signing property", func(t *testing.T) {
		t.Parallel()

		_, err := ParseAWSConfig(context.Background(), map[string]string{
			io.S3SignerURI: "https://signer.example.com",
			io.S3Region:    "us-west-2",
		})
		require.NoError(t, err)
	})

	t.Run("remote signing enabled without signer uri", func(t *testing.T) {
		t.Parallel()

		_, err := ParseAWSConfig(context.Background(), map[string]string{
			io.S3RemoteSigningEnabled: "true",
		})
		require.NoError(t, err)
	})

	t.Run("no signer properties at all", func(t *testing.T) {
		t.Parallel()

		cfg, err := ParseAWSConfig(context.Background(), map[string]string{
			io.S3Region: "eu-west-1",
		})
		require.NoError(t, err)
		assert.Equal(t, "eu-west-1", cfg.Region)
	})
}

func TestParseAWSConfigInvalidConnectTimeout(t *testing.T) {
	t.Parallel()

	_, err := ParseAWSConfig(context.Background(), map[string]string{
		io.S3Region:         "us-east-1",
		io.S3ConnectTimeout: "not-a-duration",
	})
	require.ErrorContains(t, err, "invalid s3.connect-timeout")
}

func TestParseAWSConfigConnectTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		timeout string
		want    time.Duration
	}{
		{
			name:    "integer seconds",
			timeout: "60",
			want:    60 * time.Second,
		},
		{
			name:    "decimal seconds",
			timeout: "60.0",
			want:    60 * time.Second,
		},
		{
			name:    "fractional seconds",
			timeout: "1.5",
			want:    1500 * time.Millisecond,
		},
		{
			name:    "go duration",
			timeout: "5s",
			want:    5 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := ParseAWSConfig(context.Background(), map[string]string{
				io.S3Region:         "us-east-1",
				io.S3ConnectTimeout: tt.timeout,
			})
			require.NoError(t, err)

			client, ok := cfg.HTTPClient.(*awshttp.BuildableClient)
			require.True(t, ok)
			assert.Equal(t, tt.want, client.GetDialer().Timeout)
			assertS3TransportTuning(t, client.GetTransport())
		})
	}
}

func TestParseAWSConfigConnectTimeoutRejectsNonPositiveDurations(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		timeout string
	}{
		{
			name:    "zero",
			timeout: "0",
		},
		{
			name:    "negative",
			timeout: "-5s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := ParseAWSConfig(context.Background(), map[string]string{
				io.S3Region:         "us-east-1",
				io.S3ConnectTimeout: tt.timeout,
			})
			require.ErrorContains(t, err, "must be a positive duration")
		})
	}
}

func TestParseAWSConfigProxyUsesTunedTransport(t *testing.T) {
	t.Parallel()

	cfg, err := ParseAWSConfig(context.Background(), map[string]string{
		io.S3Region:   "us-east-1",
		io.S3ProxyURI: "http://proxy.example.com:8080",
	})
	require.NoError(t, err)

	client, ok := cfg.HTTPClient.(*awshttp.BuildableClient)
	require.True(t, ok)
	assertS3TransportTuning(t, client.GetTransport())
	assertProxyURL(t, client.GetTransport(), "http://proxy.example.com:8080")
}

func TestParseAWSConfigProxyAndConnectTimeout(t *testing.T) {
	t.Parallel()

	cfg, err := ParseAWSConfig(context.Background(), map[string]string{
		io.S3Region:         "us-east-1",
		io.S3ProxyURI:       "http://proxy.example.com:8080",
		io.S3ConnectTimeout: "5s",
	})
	require.NoError(t, err)

	client, ok := cfg.HTTPClient.(*awshttp.BuildableClient)
	require.True(t, ok)
	assert.Equal(t, 5*time.Second, client.GetDialer().Timeout)
	assertS3TransportTuning(t, client.GetTransport())
	assertProxyURL(t, client.GetTransport(), "http://proxy.example.com:8080")
}

func assertProxyURL(t *testing.T, transport *http.Transport, want string) {
	t.Helper()

	require.NotNil(t, transport)
	proxyFunc := transport.Proxy
	require.NotNil(t, proxyFunc)

	proxyURL, err := proxyFunc(&http.Request{
		URL: &url.URL{Scheme: "https", Host: "bucket.s3.amazonaws.com"},
	})
	require.NoError(t, err)
	require.NotNil(t, proxyURL)
	assert.Equal(t, want, proxyURL.String())
}

func assertS3TransportTuning(t *testing.T, transport *http.Transport) {
	t.Helper()

	require.NotNil(t, transport)
	assert.Equal(t, 256, transport.MaxIdleConns)
	assert.Equal(t, 256, transport.MaxIdleConnsPerHost)
	assert.Equal(t, 2048, transport.MaxConnsPerHost)
	assert.Equal(t, 90*time.Second, transport.IdleConnTimeout)
}

func TestResolveUsePathStyle(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		endpoint string
		props    map[string]string
		want     bool
	}{
		{
			name:     "no endpoint defaults to virtual-hosted style",
			endpoint: "",
			props:    nil,
			want:     false,
		},
		{
			name:     "custom endpoint defaults to path-style",
			endpoint: "http://localhost:9000",
			props:    nil,
			want:     true,
		},
		{
			name:     "force virtual-addressing overrides custom endpoint",
			endpoint: "http://localhost:9000",
			props: map[string]string{
				io.S3ForceVirtualAddressing: "true",
			},
			want: false,
		},
		{
			name:     "force virtual-addressing=false with no endpoint",
			endpoint: "",
			props: map[string]string{
				io.S3ForceVirtualAddressing: "false",
			},
			want: true,
		},
		{
			name:     "force virtual-addressing=true with no endpoint",
			endpoint: "",
			props: map[string]string{
				io.S3ForceVirtualAddressing: "true",
			},
			want: false,
		},
		{
			name:     "invalid force-virtual-addressing value ignored, custom endpoint",
			endpoint: "http://localhost:9000",
			props: map[string]string{
				io.S3ForceVirtualAddressing: "not-a-bool",
			},
			want: true,
		},
		{
			name:     "invalid force-virtual-addressing value ignored, no endpoint",
			endpoint: "",
			props: map[string]string{
				io.S3ForceVirtualAddressing: "not-a-bool",
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := resolveUsePathStyle(tt.endpoint, tt.props)
			assert.Equal(t, tt.want, got)
		})
	}
}

func compatModeS3Options(endpoint string) func(*s3.Options) {
	return func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.APIOptions = append(o.APIOptions, stripS3InputChecksumAlgorithm, stripGCSIncompatibleSignedHeaders)
		o.UsePathStyle = true
	}
}

func assertNoAwsChunkedWriteHeaders(t *testing.T, captured http.Header, op string) {
	t.Helper()

	require.NotNil(t, captured)

	for header := range captured {
		h := strings.ToLower(header)
		assert.Falsef(t, strings.HasPrefix(h, "x-amz-checksum-"),
			"%s must not send checksum headers against custom endpoints, got %s=%q",
			op, header, captured.Get(header))
		assert.NotEqualf(t, "x-amz-trailer", h,
			"%s must not declare a SigV4 trailer against custom endpoints, got %s=%q",
			op, header, captured.Get(header))
		assert.NotEqualf(t, "x-amz-sdk-checksum-algorithm", h,
			"%s must not declare an SDK checksum algorithm against custom endpoints, got %s=%q",
			op, header, captured.Get(header))
	}

	if ce := captured.Get("Content-Encoding"); ce != "" {
		assert.NotContainsf(t, ce, "aws-chunked",
			"%s must not use aws-chunked transfer encoding against custom endpoints, got Content-Encoding=%q", op, ce)
	}
	if sha := captured.Get("X-Amz-Content-Sha256"); sha != "" {
		assert.NotContainsf(t, sha, "STREAMING-",
			"%s must use a precomputed payload hash against custom endpoints, got X-Amz-Content-Sha256=%q", op, sha)
	}

	for _, h := range []string{"Amz-Sdk-Invocation-Id", "Amz-Sdk-Request"} {
		assert.Emptyf(t, captured.Get(h),
			"%s must not include SDK-internal header %s on the wire, got %q", op, h, captured.Get(h))
	}

	auth := captured.Get("Authorization")
	require.NotEmpty(t, auth, "Authorization header must be set")
	for _, h := range []string{"amz-sdk-invocation-id", "amz-sdk-request", "accept-encoding"} {
		assert.NotContainsf(t, auth, h,
			"SignedHeaders in Authorization must not list GCS-incompatible header %q, got Authorization=%q", h, auth)
	}
}

func TestCompatModePutObjectNoAwsChunked(t *testing.T) {
	t.Parallel()

	var captured http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	cfg := aws.Config{
		Region:      "auto",
		Credentials: credentials.NewStaticCredentialsProvider("AKIA-TEST", "secret-test", ""),
		HTTPClient:  srv.Client(),
	}
	client := s3.NewFromConfig(cfg, compatModeS3Options(srv.URL))

	_, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("test-bucket"),
		Key:    aws.String("test-key"),
		Body:   strings.NewReader("hello"),
	})
	require.NoError(t, err)

	assertNoAwsChunkedWriteHeaders(t, captured, "PutObject")
}

func TestCompatModeTransferManagerNoAwsChunked(t *testing.T) {
	t.Parallel()

	var captured http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	cfg := aws.Config{
		Region:      "auto",
		Credentials: credentials.NewStaticCredentialsProvider("AKIA-TEST", "secret-test", ""),
		HTTPClient:  srv.Client(),
	}
	client := s3.NewFromConfig(cfg, compatModeS3Options(srv.URL))

	tm := transfermanager.New(client)
	_, err := tm.UploadObject(context.Background(), &transfermanager.UploadObjectInput{
		Bucket:      aws.String("test-bucket"),
		Key:         aws.String("test-key"),
		Body:        strings.NewReader("hello"),
		ContentType: aws.String("application/octet-stream"),
	})
	require.NoError(t, err)

	assertNoAwsChunkedWriteHeaders(t, captured, "transfer-manager PutObject")
}

func TestCompatModeGetObjectStripsSignedHeaders(t *testing.T) {
	t.Parallel()

	var captured http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello"))
	}))
	t.Cleanup(srv.Close)

	cfg := aws.Config{
		Region:      "auto",
		Credentials: credentials.NewStaticCredentialsProvider("AKIA-TEST", "secret-test", ""),
		HTTPClient:  srv.Client(),
	}
	client := s3.NewFromConfig(cfg, compatModeS3Options(srv.URL))

	out, err := client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("test-bucket"),
		Key:    aws.String("test-key"),
	})
	require.NoError(t, err)
	_ = out.Body.Close()

	require.NotNil(t, captured)

	// SDK-internal headers must be stripped on reads too; otherwise GCS's S3 interop
	// endpoint returns SignatureDoesNotMatch when loading table metadata (GetObject).
	for _, h := range []string{"Amz-Sdk-Invocation-Id", "Amz-Sdk-Request"} {
		assert.Emptyf(t, captured.Get(h),
			"GetObject must not send SDK-internal header %s on the wire, got %q", h, captured.Get(h))
	}
	auth := captured.Get("Authorization")
	require.NotEmpty(t, auth, "Authorization header must be set")
	// None of these may appear in the signed set, or GCS rejects with SignatureDoesNotMatch.
	for _, h := range []string{"amz-sdk-invocation-id", "amz-sdk-request", "accept-encoding"} {
		assert.NotContainsf(t, auth, h,
			"SignedHeaders in Authorization must not list %q on reads, got Authorization=%q", h, auth)
	}

	// Re-added as identity after signing: on the wire (no silent gzip) but not in the
	// signature checked above.
	assert.Equal(t, "identity", captured.Get("Accept-Encoding"),
		"GetObject must keep Accept-Encoding: identity on the wire")
}

func TestS3CompatModeEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		props map[string]string
		want  bool
	}{
		{name: "absent defaults to off", props: nil, want: false},
		{name: "explicitly enabled", props: map[string]string{io.S3CompatMode: "true"}, want: true},
		{name: "explicitly disabled", props: map[string]string{io.S3CompatMode: "false"}, want: false},
		{name: "invalid value treated as off", props: map[string]string{io.S3CompatMode: "not-a-bool"}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, s3CompatModeEnabled(tt.props))
		})
	}
}

func TestStripS3InputChecksumAlgorithmMiddleware(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		input any
		check func(t *testing.T, in any)
	}{
		{
			name:  "PutObjectInput",
			input: &s3.PutObjectInput{ChecksumAlgorithm: s3types.ChecksumAlgorithmCrc32},
			check: func(t *testing.T, in any) {
				assert.Equal(t, s3types.ChecksumAlgorithm(""), in.(*s3.PutObjectInput).ChecksumAlgorithm)
			},
		},
		{
			name:  "UploadPartInput",
			input: &s3.UploadPartInput{ChecksumAlgorithm: s3types.ChecksumAlgorithmCrc32},
			check: func(t *testing.T, in any) {
				assert.Equal(t, s3types.ChecksumAlgorithm(""), in.(*s3.UploadPartInput).ChecksumAlgorithm)
			},
		},
		{
			name:  "CreateMultipartUploadInput",
			input: &s3.CreateMultipartUploadInput{ChecksumAlgorithm: s3types.ChecksumAlgorithmCrc32},
			check: func(t *testing.T, in any) {
				assert.Equal(t, s3types.ChecksumAlgorithm(""), in.(*s3.CreateMultipartUploadInput).ChecksumAlgorithm)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := smithymiddleware.NewStack("test", smithyhttp.NewStackRequest)

			var sawAlgorithm s3types.ChecksumAlgorithm
			anchor := smithymiddleware.InitializeMiddlewareFunc(
				"AWSChecksum:SetupInputContext",
				func(ctx context.Context, in smithymiddleware.InitializeInput, next smithymiddleware.InitializeHandler) (smithymiddleware.InitializeOutput, smithymiddleware.Metadata, error) {
					switch v := in.Parameters.(type) {
					case *s3.PutObjectInput:
						sawAlgorithm = v.ChecksumAlgorithm
					case *s3.UploadPartInput:
						sawAlgorithm = v.ChecksumAlgorithm
					case *s3.CreateMultipartUploadInput:
						sawAlgorithm = v.ChecksumAlgorithm
					}

					return next.HandleInitialize(ctx, in)
				},
			)
			require.NoError(t, s.Initialize.Add(anchor, smithymiddleware.After))
			require.NoError(t, stripS3InputChecksumAlgorithm(s))

			handler := smithymiddleware.DecorateHandler(
				smithymiddleware.HandlerFunc(func(context.Context, any) (any, smithymiddleware.Metadata, error) {
					return nil, smithymiddleware.Metadata{}, nil
				}),
				s,
			)
			_, _, err := handler.Handle(context.Background(), tc.input)
			require.NoError(t, err)
			tc.check(t, tc.input)
			assert.Equal(t, s3types.ChecksumAlgorithm(""), sawAlgorithm,
				"strip middleware must run before AWSChecksum:SetupInputContext so the SDK observes an empty algorithm")
		})
	}
}

// compatModeTestConfig builds the AWS config used by the compat-mode wire tests.
// RequestChecksumCalculation is resolved explicitly to WhenSupported, the value
// config.LoadDefaultConfig would resolve (the aws.Config zero value is Unset), so
// these tests exercise checksum suppression rather than an unset default.
func compatModeTestConfig(srv *httptest.Server) aws.Config {
	return aws.Config{
		Region:                     "auto",
		Credentials:                credentials.NewStaticCredentialsProvider("AKIA-TEST", "secret-test", ""),
		HTTPClient:                 srv.Client(),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenSupported,
	}
}

// assertNoChecksumHeaders asserts a single request carried none of the checksum
// headers GCS's S3 interop endpoint rejects, including x-amz-checksum-type.
//
// The header map must be non-nil: an absent capture means the request never
// reached the server (or was classified under a different operation name), which
// would otherwise let every assertion below pass vacuously.
func assertNoChecksumHeaders(t *testing.T, captured http.Header, op string) {
	t.Helper()

	require.NotNilf(t, captured, "no request captured for %s", op)

	for header := range captured {
		h := strings.ToLower(header)
		assert.Falsef(t, strings.HasPrefix(h, "x-amz-checksum-"),
			"%s must not send checksum headers against custom endpoints, got %s=%q",
			op, header, captured.Get(header))
		assert.NotEqualf(t, "x-amz-trailer", h,
			"%s must not declare a SigV4 trailer against custom endpoints, got %s=%q",
			op, header, captured.Get(header))
		assert.NotEqualf(t, "x-amz-sdk-checksum-algorithm", h,
			"%s must not declare an SDK checksum algorithm against custom endpoints, got %s=%q",
			op, header, captured.Get(header))
	}

	if ce := captured.Get("Content-Encoding"); ce != "" {
		assert.NotContainsf(t, ce, "aws-chunked",
			"%s must not use aws-chunked transfer encoding against custom endpoints, got Content-Encoding=%q", op, ce)
	}
	if sha := captured.Get("X-Amz-Content-Sha256"); sha != "" {
		assert.NotContainsf(t, sha, "STREAMING-",
			"%s must use a precomputed payload hash against custom endpoints, got X-Amz-Content-Sha256=%q", op, sha)
	}
}

// s3OpName classifies a multipart-upload request by method and query string.
func s3OpName(r *http.Request) string {
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		return "CreateMultipartUpload"
	case r.Method == http.MethodPut && q.Has("partNumber"):
		return "UploadPart"
	case r.Method == http.MethodPost && q.Has("uploadId"):
		return "CompleteMultipartUpload"
	default:
		return r.Method
	}
}

// newMultipartUploadServer serves the minimal multipart-upload responses the SDK
// needs, recording the headers of every request it receives.
func newMultipartUploadServer(t *testing.T, record func(op string, h http.Header)) *httptest.Server {
	t.Helper()

	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		op := s3OpName(r)

		mu.Lock()
		record(op, r.Header.Clone())
		mu.Unlock()

		// Drain the body before responding. Part uploads are megabytes, and
		// replying without consuming them closes the connection while the
		// client is still writing, which surfaces as a broken pipe. Discard
		// rather than buffer: the bodies are never inspected here.
		_, _ = stdio.Copy(stdio.Discard, r.Body)

		w.Header().Set("Content-Type", "application/xml")
		switch op {
		case "CreateMultipartUpload":
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>` +
				`<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
				`<Bucket>test-bucket</Bucket><Key>test-key</Key><UploadId>test-upload-id</UploadId>` +
				`</InitiateMultipartUploadResult>`))
		case "UploadPart":
			w.Header().Set("ETag", `"test-part-etag"`)
			w.WriteHeader(http.StatusOK)
		case "CompleteMultipartUpload":
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>` +
				`<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
				`<Location>http://example.com/test-bucket/test-key</Location>` +
				`<Bucket>test-bucket</Bucket><Key>test-key</Key><ETag>"test-final-etag"</ETag>` +
				`</CompleteMultipartUploadResult>`))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(srv.Close)

	return srv
}

// A real multipart upload in compat mode must be checksum-free on every leg:
// CreateMultipartUpload and CompleteMultipartUpload register no checksum setup
// middleware in the SDK, so they are only covered by the input-clearing pass.
//
// Every request is asserted individually rather than one per operation kind, so
// a checksum leaking onto only some of the parts cannot slip through.
func TestCompatModeMultipartUploadNoChecksumHeaders(t *testing.T) {
	t.Parallel()

	const (
		partSize = 5 * 1024 * 1024
		bodySize = 12 * 1024 * 1024
		// 12MiB in 5MiB parts: two full parts plus a 2MiB remainder.
		wantParts = 3
	)

	type request struct {
		op     string
		header http.Header
	}

	var requests []request
	srv := newMultipartUploadServer(t, func(op string, h http.Header) {
		requests = append(requests, request{op: op, header: h})
	})

	client := s3.NewFromConfig(compatModeTestConfig(srv), compatModeS3Options(srv.URL))
	tm := transfermanager.New(client, func(o *transfermanager.Options) {
		o.PartSizeBytes = partSize
		o.MultipartUploadThreshold = partSize
	})

	// Exceeds the threshold above, so this is a genuine multipart upload.
	body := strings.NewReader(strings.Repeat("x", bodySize))
	_, err := tm.UploadObject(context.Background(), &transfermanager.UploadObjectInput{
		Bucket: aws.String("test-bucket"),
		Key:    aws.String("test-key"),
		Body:   body,
	})
	require.NoError(t, err)

	// Parts upload concurrently, so only the create/complete bookends have a
	// fixed position. Assert the exact operation counts instead of a sequence.
	counts := map[string]int{}
	for _, req := range requests {
		counts[req.op]++
	}
	assert.Equalf(t, map[string]int{
		"CreateMultipartUpload":   1,
		"UploadPart":              wantParts,
		"CompleteMultipartUpload": 1,
	}, counts, "unexpected multipart request mix, got %d requests", len(requests))

	require.NotEmpty(t, requests)
	assert.Equal(t, "CreateMultipartUpload", requests[0].op,
		"the upload must begin with CreateMultipartUpload")
	assert.Equal(t, "CompleteMultipartUpload", requests[len(requests)-1].op,
		"the upload must end with CompleteMultipartUpload")

	// Assert every individual request, including each part.
	partsSeen := 0
	for i, req := range requests {
		if req.op == "UploadPart" {
			partsSeen++
		}
		assertNoChecksumHeaders(t, req.header, fmt.Sprintf("%s (request %d of %d)", req.op, i+1, len(requests)))
	}
	assert.Equalf(t, wantParts, partsSeen, "expected %d UploadPart requests", wantParts)
}

// Caller-supplied checksum values and ChecksumType are bound straight to headers
// by the serializers, bypassing the checksum context entirely, so compat mode
// must clear them off the input too.
func TestCompatModeExplicitChecksumFieldsStripped(t *testing.T) {
	t.Parallel()

	const crc32Value = "NhCmhg=="

	t.Run("PutObject", func(t *testing.T) {
		t.Parallel()

		var captured http.Header
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			captured = r.Header.Clone()
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		client := s3.NewFromConfig(compatModeTestConfig(srv), compatModeS3Options(srv.URL))
		_, err := client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket:        aws.String("test-bucket"),
			Key:           aws.String("test-key"),
			Body:          strings.NewReader("hello"),
			ChecksumCRC32: aws.String(crc32Value),
		})
		require.NoError(t, err)

		require.NotNil(t, captured)
		assertNoChecksumHeaders(t, captured, "PutObject with explicit checksum")
	})

	t.Run("CreateAndCompleteMultipartUpload", func(t *testing.T) {
		t.Parallel()

		captured := map[string]http.Header{}
		srv := newMultipartUploadServer(t, func(op string, h http.Header) {
			captured[op] = h
		})

		client := s3.NewFromConfig(compatModeTestConfig(srv), compatModeS3Options(srv.URL))

		_, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
			Bucket:            aws.String("test-bucket"),
			Key:               aws.String("test-key"),
			ChecksumAlgorithm: s3types.ChecksumAlgorithmCrc32,
			ChecksumType:      s3types.ChecksumTypeFullObject,
		})
		require.NoError(t, err)
		// Require the capture first: a missing entry would make every absence
		// assertion below pass vacuously.
		require.Contains(t, captured, "CreateMultipartUpload")
		assertNoChecksumHeaders(t, captured["CreateMultipartUpload"],
			"CreateMultipartUpload with explicit checksum")

		_, err = client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{
			Bucket:        aws.String("test-bucket"),
			Key:           aws.String("test-key"),
			UploadId:      aws.String("test-upload-id"),
			ChecksumCRC32: aws.String(crc32Value),
			ChecksumType:  s3types.ChecksumTypeFullObject,
			MultipartUpload: &s3types.CompletedMultipartUpload{
				Parts: []s3types.CompletedPart{{
					ETag:          aws.String(`"test-part-etag"`),
					PartNumber:    aws.Int32(1),
					ChecksumCRC32: aws.String(crc32Value),
				}},
			},
		})
		require.NoError(t, err)
		require.Contains(t, captured, "CompleteMultipartUpload")
		assertNoChecksumHeaders(t, captured["CompleteMultipartUpload"],
			"CompleteMultipartUpload with explicit checksum")
	})
}

// Per-part checksums live in the CompleteMultipartUpload XML body rather than in
// headers, so they are legitimate and must survive compat-mode clearing.
func TestCompatModeKeepsCompletedPartBodyChecksums(t *testing.T) {
	t.Parallel()

	const crc32Value = "NhCmhg=="

	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = stdio.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>` +
			`<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
			`<Location>http://example.com/test-bucket/test-key</Location>` +
			`<Bucket>test-bucket</Bucket><Key>test-key</Key><ETag>"test-final-etag"</ETag>` +
			`</CompleteMultipartUploadResult>`))
	}))
	t.Cleanup(srv.Close)

	client := s3.NewFromConfig(compatModeTestConfig(srv), compatModeS3Options(srv.URL))
	_, err := client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String("test-bucket"),
		Key:      aws.String("test-key"),
		UploadId: aws.String("test-upload-id"),
		MultipartUpload: &s3types.CompletedMultipartUpload{
			Parts: []s3types.CompletedPart{{
				ETag:          aws.String(`"test-part-etag"`),
				PartNumber:    aws.Int32(1),
				ChecksumCRC32: aws.String(crc32Value),
			}},
		},
	})
	require.NoError(t, err)

	assert.Contains(t, string(body), "<ChecksumCRC32>"+crc32Value+"</ChecksumCRC32>",
		"per-part checksums are body elements, not headers, and must not be stripped")
}

// Over-suppression guard: DeleteObjects is modeled with RequireChecksum, so S3
// rejects it without a checksum. Compat mode must leave it alone.
func TestCompatModeKeepsRequiredChecksumForDeleteObjects(t *testing.T) {
	t.Parallel()

	var captured http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured = r.Header.Clone()
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>` +
			`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`))
	}))
	t.Cleanup(srv.Close)

	client := s3.NewFromConfig(compatModeTestConfig(srv), compatModeS3Options(srv.URL))
	_, err := client.DeleteObjects(context.Background(), &s3.DeleteObjectsInput{
		Bucket: aws.String("test-bucket"),
		Delete: &s3types.Delete{
			Objects: []s3types.ObjectIdentifier{{Key: aws.String("test-key")}},
		},
	})
	require.NoError(t, err)

	require.NotNil(t, captured)
	assert.NotEmpty(t, captured.Get("X-Amz-Checksum-Crc32"),
		"DeleteObjects requires a checksum, so compat mode must not suppress it")
}

// Clients without compat mode must be untouched: checksums still apply for real AWS.
func TestNonCompatModeStillSendsChecksums(t *testing.T) {
	t.Parallel()

	newClient := func(srv *httptest.Server) *s3.Client {
		return s3.NewFromConfig(compatModeTestConfig(srv), func(o *s3.Options) {
			o.BaseEndpoint = aws.String(srv.URL)
			o.UsePathStyle = true
		})
	}

	t.Run("PutObject", func(t *testing.T) {
		t.Parallel()

		var captured http.Header
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			captured = r.Header.Clone()
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		_, err := newClient(srv).PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: aws.String("test-bucket"),
			Key:    aws.String("test-key"),
			Body:   strings.NewReader("hello"),
		})
		require.NoError(t, err)

		require.NotNil(t, captured)
		assert.NotEmpty(t, captured.Get("X-Amz-Checksum-Crc32"),
			"non-compat PutObject must still send the SDK-computed checksum")
	})

	t.Run("TransferManager", func(t *testing.T) {
		t.Parallel()

		var captured http.Header
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			captured = r.Header.Clone()
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		tm := transfermanager.New(newClient(srv))
		_, err := tm.UploadObject(context.Background(), &transfermanager.UploadObjectInput{
			Bucket: aws.String("test-bucket"),
			Key:    aws.String("test-key"),
			Body:   strings.NewReader("hello"),
		})
		require.NoError(t, err)

		require.NotNil(t, captured)
		assert.NotEmpty(t, captured.Get("X-Amz-Checksum-Crc32"),
			"non-compat transfer-manager upload must still send a checksum")
	})
}
