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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/storage"

	"github.com/apache/iceberg-go/io"
	"gocloud.dev/blob"
	"gocloud.dev/blob/gcsblob"
	"gocloud.dev/gcp"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/option"
	"google.golang.org/api/option/internaloption"
	htransport "google.golang.org/api/transport/http"
)

var allowedGCSCredTypes = map[string]struct{}{
	"service_account":              {},
	"authorized_user":              {},
	"impersonated_service_account": {},
	"external_account":             {},
}

func resolveGCSCredType(props map[string]string) (string, bool) {
	v := props[io.GCSCredType]
	if v == "" {
		return "", false
	}
	if _, ok := allowedGCSCredTypes[v]; !ok {
		return "", false
	}

	return v, true
}

// gcsEndpoint returns the endpoint override, preferring Iceberg's standard
// gcs.service.host and falling back to gcs.endpoint.
func gcsEndpoint(props map[string]string) string {
	if v := props[io.GCSServiceHost]; v != "" {
		return v
	}

	return props[io.GCSEndpoint]
}

const (
	defaultGCSUniverseDomain   = "googleapis.com"
	gcsDefaultEndpointTemplate = "https://storage.UNIVERSE_DOMAIN/storage/v1/"
	gcsDefaultMTLSEndpoint     = "https://storage.mtls.googleapis.com/storage/v1/"
)

type gcsTarget struct {
	endpoint          string
	universe          string
	useEmulatorClient bool
}

// resolveGCSTarget resolves the effective GCS endpoint URL once from props and
// environment variables so both the storage.Client and storage identity pin the
// exact same target even if env vars change concurrently.
func resolveGCSTarget(ctx context.Context, props map[string]string) (gcsTarget, error) {
	rawEndpoint := gcsEndpoint(props)
	emulator := os.Getenv("STORAGE_EMULATOR_HOST")
	useEmulatorClient := emulator != ""
	if rawEndpoint != "" && strings.Contains(rawEndpoint, "://") {
		return gcsTarget{
			endpoint:          rawEndpoint,
			useEmulatorClient: useEmulatorClient,
		}, nil
	}

	if useEmulatorClient {
		emuEndpoint, err := gcsEmulatorEndpoint(emulator)
		if err != nil {
			return gcsTarget{}, err
		}
		if rawEndpoint == "" {
			return gcsTarget{
				endpoint:          emuEndpoint,
				useEmulatorClient: true,
			}, nil
		}
		// Bare host endpoint (no scheme) merges into the active default endpoint template.
		_, resolved, err := htransport.NewClient(ctx,
			option.WithHTTPClient(http.DefaultClient),
			internaloption.WithDefaultEndpointTemplate(emuEndpoint),
			internaloption.WithDefaultMTLSEndpoint(emuEndpoint),
			option.WithEndpoint(rawEndpoint),
		)
		if err != nil {
			return gcsTarget{}, err
		}

		return gcsTarget{
			endpoint:          resolved,
			useEmulatorClient: true,
		}, nil
	}

	universe := os.Getenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN")
	if universe == "" {
		universe = defaultGCSUniverseDomain
	}
	probeOpts := []option.ClientOption{
		option.WithHTTPClient(http.DefaultClient),
		internaloption.WithDefaultEndpointTemplate(gcsDefaultEndpointTemplate),
		internaloption.WithDefaultMTLSEndpoint(gcsDefaultMTLSEndpoint),
		internaloption.WithDefaultUniverseDomain(defaultGCSUniverseDomain),
		option.WithUniverseDomain(universe),
	}
	if rawEndpoint != "" {
		probeOpts = append(probeOpts, option.WithEndpoint(rawEndpoint))
	}
	_, resolved, err := htransport.NewClient(ctx, probeOpts...)
	if err != nil {
		return gcsTarget{}, err
	}

	return gcsTarget{
		endpoint: resolved,
		universe: universe,
	}, nil
}

func gcsEmulatorEndpoint(host string) (string, error) {
	var hostURL *url.URL
	if strings.Contains(host, "://") {
		u, err := url.Parse(host)
		if err != nil {
			return "", fmt.Errorf("gcs: invalid STORAGE_EMULATOR_HOST %q: %w", host, err)
		}
		hostURL = u
	} else {
		hostURL = &url.URL{Scheme: "http", Host: host}
	}
	hostURL.Path = "storage/v1/"

	return hostURL.String(), nil
}

func gcsStorageIdentity(bucket string, target gcsTarget) string {
	sum := sha256.Sum256([]byte(
		strconv.Itoa(len(bucket)) + ":" + bucket + "|" +
			strconv.Itoa(len(target.endpoint)) + ":" + target.endpoint,
	))

	return "gcs:" + hex.EncodeToString(sum[:])
}

// parseGCSConfig parses non-credential GCS client options from props and the
// resolved target; credentials are applied by createGCSBucket.
func parseGCSConfig(props map[string]string, target gcsTarget) *gcsblob.Options {
	var o []option.ClientOption
	if target.useEmulatorClient {
		o = append(o, option.WithoutAuthentication())
	}
	if target.endpoint != "" {
		o = append(o, option.WithEndpoint(target.endpoint))
	}
	if target.universe != "" {
		o = append(o, option.WithUniverseDomain(target.universe))
	}
	if v, ok := props[io.GCSUseJSONAPI]; ok {
		if parse, err := strconv.ParseBool(v); err == nil && parse {
			o = append(o, storage.WithJSONReads())
		}
	}

	return &gcsblob.Options{
		ClientOptions: o,
	}
}

const gcsScope = "https://www.googleapis.com/auth/devstorage.read_write"

func gcsCredentials(ctx context.Context, props map[string]string) (*google.Credentials, error) {
	return gcsCredentialsWithDefault(ctx, props, gcp.DefaultCredentials)
}

func gcsCredentialsWithDefault(
	ctx context.Context,
	props map[string]string,
	defaultCredentials func(context.Context) (*google.Credentials, error),
) (*google.Credentials, error) {
	// Explicit no-auth wins over everything: use an anonymous client even when
	// ADC is available.
	if noAuth, err := strconv.ParseBool(props[io.GCSNoAuth]); err == nil && noAuth {
		return nil, nil
	}

	// A vended OAuth2 access token (e.g. from a REST catalog) is used directly.
	if tok := props[io.GCSOAuthToken]; tok != "" {
		t := &oauth2.Token{AccessToken: tok}
		if ms, err := strconv.ParseInt(props[io.GCSOAuthExpiresAt], 10, 64); err == nil {
			t.Expiry = time.UnixMilli(ms)
		}

		return &google.Credentials{TokenSource: oauth2.StaticTokenSource(t)}, nil
	}

	credType := google.ServiceAccount
	if v, ok := resolveGCSCredType(props); ok {
		credType = google.CredentialsType(v)
	}

	// CredentialsFromJSONWithType requires the key's type to equal credType, so
	// hint at gcs.credtype when a non-service-account key fails against it.
	parse := func(data []byte, source string) (*google.Credentials, error) {
		creds, err := google.CredentialsFromJSONWithType(ctx, data, credType, gcsScope)
		if err != nil {
			return nil, fmt.Errorf("gcs: parsing %s: set %s if the key is not a service account: %w", source, io.GCSCredType, err)
		}

		return creds, nil
	}

	if jsonKey := props[io.GCSJSONKey]; jsonKey != "" {
		return parse([]byte(jsonKey), io.GCSJSONKey)
	}

	if path := props[io.GCSKeyPath]; path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("gcs: reading %s %q: %w", io.GCSKeyPath, path, err)
		}

		return parse(data, fmt.Sprintf("%s %q", io.GCSKeyPath, path))
	}

	creds, err := defaultCredentials(ctx)
	if err != nil {
		return nil, fmt.Errorf("gcs: no credentials found; set %s=true for anonymous/public bucket access: %w", io.GCSNoAuth, err)
	}
	if creds == nil {
		return nil, fmt.Errorf("gcs: no credentials found; set %s=true for anonymous/public bucket access", io.GCSNoAuth)
	}

	return creds, nil
}

// Construct a GCS bucket from a URL
func createGCSBucket(ctx context.Context, parsed *url.URL, props map[string]string, target gcsTarget) (*blob.Bucket, *storage.Client, error) {
	return createGCSBucketWithTransport(ctx, parsed, props, target, gcp.DefaultTransport())
}

func createGCSBucketWithTransport(
	ctx context.Context,
	parsed *url.URL,
	props map[string]string,
	target gcsTarget,
	transport http.RoundTripper,
) (*blob.Bucket, *storage.Client, error) {
	if parsed.Host == "" {
		return nil, nil, errors.New("gcsblob.OpenBucket: bucketName is required")
	}

	gcscfg := parseGCSConfig(props, target)
	clientOpts := make([]option.ClientOption, 0, len(gcscfg.ClientOptions)+1)

	if target.useEmulatorClient {
		clientOpts = append(clientOpts, option.WithHTTPClient(http.DefaultClient))
	} else {
		creds, err := gcsCredentials(ctx, props)
		if err != nil {
			return nil, nil, err
		}

		var client *gcp.HTTPClient
		if creds == nil {
			client = gcp.NewAnonymousHTTPClient(transport)
		} else {
			client, err = gcp.NewHTTPClient(
				transport,
				gcp.CredentialsTokenSource(creds),
			)
			if err != nil {
				return nil, nil, err
			}
		}
		clientOpts = append(clientOpts, option.WithHTTPClient(&client.Client))
	}
	clientOpts = append(clientOpts, gcscfg.ClientOptions...)

	// Build storage.Client directly and pass it via Options.Client so gcsblob.OpenBucket
	// does not re-read STORAGE_EMULATOR_HOST independently of resolveGCSTarget.
	storageClient, err := storage.NewClient(ctx, clientOpts...)
	if err != nil {
		return nil, nil, err
	}

	bucket, err := gcsblob.OpenBucket(ctx, nil, parsed.Host, &gcsblob.Options{Client: storageClient})
	if err != nil {
		_ = storageClient.Close()

		return nil, nil, err
	}

	return bucket, storageClient, nil
}
