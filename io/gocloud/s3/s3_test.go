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
	"errors"
	"fmt"
	stdio "io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/awsconfig"
	internalaws "github.com/apache/iceberg-go/internal/awsconfig"
	"github.com/apache/iceberg-go/internal/remotesigning"
	"github.com/apache/iceberg-go/io"
	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyendpoints "github.com/aws/smithy-go/endpoints"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

type staticS3EndpointResolverV2 struct {
	uri     string
	headers http.Header
	err     error
}

func (r staticS3EndpointResolverV2) ResolveEndpoint(_ context.Context, _ s3.EndpointParameters) (smithyendpoints.Endpoint, error) {
	if r.err != nil {
		return smithyendpoints.Endpoint{}, r.err
	}
	u, err := url.Parse(r.uri)
	if err != nil {
		return smithyendpoints.Endpoint{}, err
	}

	return smithyendpoints.Endpoint{URI: *u, Headers: r.headers}, nil
}

func TestS3StorageIdentity(t *testing.T) {
	t.Setenv("AWS_S3_ENDPOINT", "")

	baseProps := func(extra map[string]string) map[string]string {
		props := map[string]string{
			io.S3AccessKeyID:     "AKIA1",
			io.S3SecretAccessKey: "SECRET1",
			io.S3Region:          "us-east-1",
		}
		maps.Copy(props, extra)

		return props
	}
	idOf := func(t *testing.T, ctx context.Context, location string, props map[string]string) string {
		t.Helper()
		fsys, err := io.LoadFS(ctx, props, location)
		require.NoError(t, err)
		sio, ok := fsys.(io.StorageIdentityIO)
		require.True(t, ok)
		id, err := sio.StorageIdentity()
		require.NoError(t, err)
		require.NotEmpty(t, id)

		return id
	}

	ctx := t.Context()
	const loc = "s3://bucket-a/table"
	base := idOf(t, ctx, loc, baseProps(nil))

	rotated := idOf(t, ctx, loc, baseProps(map[string]string{
		io.S3AccessKeyID:                      "AKIA2",
		io.S3SecretAccessKey:                  "SECRET2",
		io.S3SessionToken:                     "TOK2",
		"comment":                             "updated",
		"s3.delete.num-threads":               "8",
		io.S3ConnectTimeout:                   "5s",
		"client.refresh-credentials-endpoint": "/v1/creds",
		"custom.unrelated":                    "value",
	}))
	assert.Equal(t, base, rotated)

	compat := idOf(t, ctx, loc, baseProps(map[string]string{io.S3CompatMode: "true"}))
	assert.Equal(t, base, compat)

	withEndpoint := idOf(t, ctx, loc, baseProps(map[string]string{io.S3EndpointURL: "https://minio-a.example"}))
	assert.NotEqual(t, base, withEndpoint)
	assert.NotEqual(t, withEndpoint, idOf(t, ctx, loc, baseProps(map[string]string{
		io.S3EndpointURL: "https://minio-a.example", io.S3ForceVirtualAddressing: "true",
	})))
	assert.NotEqual(t, base, idOf(t, ctx, loc, baseProps(map[string]string{io.S3Region: "us-west-2"})))
	assert.NotEqual(t, base, idOf(t, ctx, loc, map[string]string{
		io.S3AccessKeyID: "AKIA1", io.S3SecretAccessKey: "SECRET1", io.S3ClientRegion: "eu-west-1",
	}))
	proxy1 := idOf(t, ctx, loc, baseProps(map[string]string{io.S3ProxyURI: "http://u:p1@proxy.example:8080"}))
	proxy2 := idOf(t, ctx, loc, baseProps(map[string]string{io.S3ProxyURI: "http://u:p2@proxy.example:8080"}))
	proxyOther := idOf(t, ctx, loc, baseProps(map[string]string{io.S3ProxyURI: "http://other-proxy.example:8080"}))
	assert.NotEqual(t, base, proxy1)
	assert.Equal(t, proxy1, proxy2)
	assert.NotEqual(t, proxy1, proxyOther)
	assert.NotEqual(t, base, idOf(t, ctx, "s3://bucket-b/table", baseProps(nil)))

	t.Run("AWS_S3_ENDPOINT", func(t *testing.T) {
		t.Setenv("AWS_S3_ENDPOINT", "https://env-endpoint.example")
		assert.NotEqual(t, base, idOf(t, ctx, loc, baseProps(nil)))
	})

	ctxCfg := func(fn func(*aws.Config)) context.Context {
		cfg := aws.Config{
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("AKIA1", "SECRET1", ""),
		}
		fn(&cfg)

		return awsconfig.NewContext(ctx, &cfg)
	}
	ctxBase := idOf(t, ctxCfg(func(*aws.Config) {}), loc, nil)
	assert.NotEqual(t, ctxBase, idOf(t, ctxCfg(func(c *aws.Config) { c.BaseEndpoint = aws.String("https://ep-a.example") }), loc, nil))
	assert.NotEqual(t, ctxBase, idOf(t, ctxCfg(func(c *aws.Config) { c.Region = "ap-south-1" }), loc, nil))

	withSvcOpt := func(fn func(*s3.Options)) context.Context {
		return ctxCfg(func(c *aws.Config) {
			c.ServiceOptions = append(c.ServiceOptions, func(serviceID string, opts any) {
				if serviceID == s3.ServiceID {
					if o, ok := opts.(*s3.Options); ok {
						fn(o)
					}
				}
			})
		})
	}
	assert.NotEqual(t, ctxBase, idOf(t, withSvcOpt(func(o *s3.Options) { o.BaseEndpoint = aws.String("https://svc-ep.example") }), loc, nil))
	assert.NotEqual(t, ctxBase, idOf(t, withSvcOpt(func(o *s3.Options) { o.Region = "ca-central-1" }), loc, nil))
	assert.NotEqual(t, ctxBase, idOf(t, withSvcOpt(func(o *s3.Options) { o.EndpointOptions.DisableHTTPS = true }), loc, nil))
	assert.NotEqual(t,
		idOf(t, withSvcOpt(func(o *s3.Options) { o.EndpointResolverV2 = staticS3EndpointResolverV2{uri: "https://v2-a.example"} }), loc, nil),
		idOf(t, withSvcOpt(func(o *s3.Options) { o.EndpointResolverV2 = staticS3EndpointResolverV2{uri: "https://v2-b.example"} }), loc, nil),
	)
	v2WithHeaders := func(headers http.Header) string {
		return idOf(t, withSvcOpt(func(o *s3.Options) {
			o.EndpointResolverV2 = staticS3EndpointResolverV2{uri: "https://v2-a.example", headers: headers}
		}), loc, nil)
	}
	v2TenantA := v2WithHeaders(http.Header{"X-Tenant": {"a"}, "Authorization": {"Bearer 1"}})
	assert.Equal(t, v2TenantA, v2WithHeaders(http.Header{"X-Tenant": {"a"}, "Authorization": {"Bearer 2"}}))
	assert.NotEqual(t, v2TenantA, v2WithHeaders(http.Header{"X-Tenant": {"b"}}))
	assert.NotEqual(t, v2WithHeaders(http.Header{"x-tenant": {"a"}}), v2WithHeaders(http.Header{"X-Tenant": {"a"}}))

	legacyResolver := func(ep string, hostnameImmutable bool) context.Context {
		return ctxCfg(func(c *aws.Config) {
			//nolint:staticcheck // SA1019: verify legacy EndpointResolverWithOptions affects identity
			c.EndpointResolverWithOptions = aws.EndpointResolverWithOptionsFunc(
				func(_, _ string, _ ...any) (aws.Endpoint, error) {
					return aws.Endpoint{URL: ep, HostnameImmutable: hostnameImmutable}, nil
				},
			)
		})
	}
	assert.NotEqual(t, idOf(t, legacyResolver("https://v1-a.example", false), loc, nil), idOf(t, legacyResolver("https://v1-b.example", false), loc, nil))
	assert.NotEqual(t, idOf(t, legacyResolver("https://v1-a.example", false), loc, nil), idOf(t, legacyResolver("https://v1-a.example", true), loc, nil))
	assert.NotEqual(t,
		idOf(t, legacyResolver("https://same.example", false), loc, nil),
		idOf(t, withSvcOpt(func(o *s3.Options) { o.EndpointResolverV2 = staticS3EndpointResolverV2{uri: "https://same.example"} }), loc, nil),
	)

	resolverErr := errors.New("boom")
	v2ErrFS, err := io.LoadFS(withSvcOpt(func(o *s3.Options) { o.EndpointResolverV2 = staticS3EndpointResolverV2{err: resolverErr} }), nil, loc)
	require.NoError(t, err)
	gotID, err := v2ErrFS.(io.StorageIdentityIO).StorageIdentity()
	require.ErrorIs(t, err, resolverErr)
	assert.Empty(t, gotID)

	v1ErrCtx := ctxCfg(func(c *aws.Config) {
		//nolint:staticcheck // SA1019: verify legacy EndpointResolverWithOptions error fails closed
		c.EndpointResolverWithOptions = aws.EndpointResolverWithOptionsFunc(
			func(_, _ string, _ ...any) (aws.Endpoint, error) {
				return aws.Endpoint{}, resolverErr
			},
		)
	})
	v1ErrFS, err := io.LoadFS(v1ErrCtx, nil, loc)
	require.NoError(t, err)
	gotID, err = v1ErrFS.(io.StorageIdentityIO).StorageIdentity()
	require.ErrorIs(t, err, resolverErr)
	assert.Empty(t, gotID)

	unsetBaseline := idOf(t, withSvcOpt(func(o *s3.Options) {
		o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateUnset
		o.EndpointOptions.UseFIPSEndpoint = aws.FIPSEndpointStateUnset
	}), loc, nil)
	disabledBaseline := idOf(t, withSvcOpt(func(o *s3.Options) {
		o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateDisabled
		o.EndpointOptions.UseFIPSEndpoint = aws.FIPSEndpointStateDisabled
	}), loc, nil)
	assert.Equal(t, unsetBaseline, disabledBaseline)
	assert.NotEqual(t, disabledBaseline, idOf(t, withSvcOpt(func(o *s3.Options) {
		o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateEnabled
		o.EndpointOptions.UseFIPSEndpoint = aws.FIPSEndpointStateDisabled
	}), loc, nil))
	assert.NotEqual(t, disabledBaseline, idOf(t, withSvcOpt(func(o *s3.Options) {
		o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateDisabled
		o.EndpointOptions.UseFIPSEndpoint = aws.FIPSEndpointStateEnabled
	}), loc, nil))
	dualStackEnabled := idOf(t, withSvcOpt(func(o *s3.Options) {
		o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateEnabled
	}), loc, nil)
	dualStackLegacy := idOf(t, withSvcOpt(func(o *s3.Options) {
		o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateUnset
		//nolint:staticcheck // SA1019: verify legacy UseDualstack promotion
		o.UseDualstack = true
	}), loc, nil)
	assert.Equal(t, dualStackEnabled, dualStackLegacy)

	rsProps := func(endpoint, cfgJSON, tok string) map[string]string {
		p := map[string]string{
			io.S3Region:                    "us-east-1",
			io.S3RemoteSigningEnabled:      "true",
			remotesigning.EndpointProperty: endpoint,
			remotesigning.ConfigProperty:   cfgJSON,
		}
		if tok != "" {
			p[remotesigning.TokenProperty] = tok
		}

		return p
	}
	rs1 := idOf(t, ctx, loc, rsProps(
		"https://signer-a.example/sign",
		`{"properties":{"resource":"table-1","token":"secret-1","s3.session-token-expires-at-ms":"100"},"headers":{"Host":["a.example"],"Authorization":["Bearer old"],"Proxy-Authorization":["Basic old"]}}`,
		"tok-1",
	))
	rsSame := idOf(t, ctx, loc, rsProps(
		"https://signer-a.example/sign",
		`{ "headers": { "host": ["a.example"], "Authorization": ["Bearer new"], "Proxy-Authorization": ["Basic new"] }, "properties": { "token": "secret-2", "s3.session-token-expires-at-ms": "200", "resource": "table-1" } }`,
		"tok-2",
	))
	assert.Equal(t, rs1, rsSame)

	assert.NotEqual(t, rs1, idOf(t, ctx, loc, rsProps(
		"https://signer-a.example/sign",
		`{"properties":{"resource":"table-1","custom-expires-at":"100"},"headers":{"Host":["a.example"]}}`,
		"",
	)))
	assert.NotEqual(t, rs1, idOf(t, ctx, loc, rsProps(
		"https://signer-b.example/sign",
		`{"properties":{"resource":"table-1"},"headers":{"Host":["a.example"]}}`,
		"",
	)))
	assert.NotEqual(t, rs1, idOf(t, ctx, loc, rsProps(
		"https://signer-a.example/sign",
		`{"properties":{"resource":"table-1"},"headers":{"Host":["b.example"]}}`,
		"",
	)))
	assert.NotEqual(t, rs1, idOf(t, ctx, loc, rsProps(
		"https://signer-a.example/sign",
		`{"properties":{"resource":"table-1"},"headers":{"Host":["a.example"],"X-Tenant":["t2"]}}`,
		"",
	)))
	assert.NotEqual(t, rs1, idOf(t, ctx, loc, rsProps(
		"https://signer-a.example/sign",
		`{"properties":{"resource":"table-2"},"headers":{"Host":["a.example"]}}`,
		"",
	)))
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
