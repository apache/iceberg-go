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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/apache/iceberg-go/internal/adlsauth"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"gocloud.dev/blob"
	"gocloud.dev/blob/azureblob"
)

// adlsURIPattern is taken from the Java implementation:
// https://github.com/apache/iceberg/blob/2114bf631e49af532d66e2ce148ee49dd1dd1f1f/azure/src/main/java/org/apache/iceberg/azure/adlsv2/ADLSLocation.java#L47
var adlsURIPattern = regexp.MustCompile(`^(abfss?|wasbs?)://([^/?#]+)(.*)?$`)

// adlsLocation represents the parsed components of an Azure Data Lake Storage URI
type adlsLocation struct {
	accountName   string // Azure storage account name
	containerName string // Container (bucket) name
	hostname      string // Hostname of the Azure storage account
	path          string // Object path within the container
}

type azureCredentialFactories struct {
	newDefaultCredential func(*azidentity.DefaultAzureCredentialOptions) (azcore.TokenCredential, error)
	newManagedIdentity   func(*azidentity.ManagedIdentityCredentialOptions) (azcore.TokenCredential, error)
}

type staticTokenCredential struct {
	token string
}

func (c staticTokenCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	// adls.token carries no expiration metadata. Like Java and PyIceberg, use a
	// one-hour SDK cache window. This does not refresh the token or extend its
	// actual validity, which Azure enforces.
	return azcore.AccessToken{Token: c.token, ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func productionAzureCredentialFactories() azureCredentialFactories {
	return azureCredentialFactories{
		newDefaultCredential: func(opts *azidentity.DefaultAzureCredentialOptions) (azcore.TokenCredential, error) {
			return azidentity.NewDefaultAzureCredential(opts)
		},
		newManagedIdentity: func(opts *azidentity.ManagedIdentityCredentialOptions) (azcore.TokenCredential, error) {
			return azidentity.NewManagedIdentityCredential(opts)
		},
	}
}

// createServiceURL creates an Azure blob service URL from adls.* properties.
// Loopback endpoints such as Azurite use the emulator form
// "<protocol>://<endpoint>/<account>"; other endpoints use
// "<protocol>://<account>.<endpoint>". The endpoint is either operator
// configuration or a domain derived from the location, which the caller has
// already checked against gocloud's azureblob.AllowedStorageDomains.
func createServiceURL(accountName, protocol, endpoint, sasToken string) (string, error) {
	if accountName == "" {
		return "", errors.New("azure: account name is required")
	}
	if endpoint == "" {
		endpoint = "blob.core.windows.net"
	}
	switch protocol {
	case "":
		protocol = "https"
	case "http", "https":
	default:
		return "", fmt.Errorf("azure: invalid protocol %q", protocol)
	}

	var svcURL string
	if strings.HasPrefix(endpoint, "127.0.0.1") || strings.HasPrefix(endpoint, "localhost") {
		svcURL = fmt.Sprintf("%s://%s/%s", protocol, endpoint, accountName)
	} else {
		svcURL = fmt.Sprintf("%s://%s.%s", protocol, accountName, endpoint)
	}
	if sasToken != "" {
		svcURL += "?" + sasToken
	}

	return svcURL, nil
}

// createContainerURL creates a full container URL by building the service URL and joining with container name
func createContainerURL(accountName, protocol, endpoint, sasToken, containerName string) (string, error) {
	serviceURL, err := createServiceURL(accountName, protocol, endpoint, sasToken)
	if err != nil {
		return "", err
	}

	return url.JoinPath(serviceURL, containerName)
}

// getContainerNameFromURI extracts the container name from a URI
func getContainerNameFromURI(uri *url.URL) string {
	return uri.User.Username()
}

// newAdlsLocation parses an Azure Data Lake Storage URI and extracts location components
// Supports the pattern: <scheme>://<file_system>@<account_name>.<endpoint>/<path>
func newAdlsLocation(adlsURI *url.URL) (*adlsLocation, error) {
	// Extract container name from User field
	containerName := getContainerNameFromURI(adlsURI)
	if containerName == "" {
		return nil, errors.New("container name is required for azure bucket")
	}

	if adlsURI.Hostname() == "" {
		return nil, errors.New("hostname is required for azure bucket")
	}

	// The account name is the hostname's first label (ignore the storage domain).
	acct, ok := adlsauth.AccountForURL(adlsURI)
	if !ok {
		return nil, errors.New("account name is required for azure bucket")
	}

	path := adlsURI.Path

	return &adlsLocation{
		accountName:   acct.Name,
		containerName: containerName,
		hostname:      acct.Host,
		path:          path,
	}, nil
}

// Construct a Azure bucket from a URL
func createAzureBucket(ctx context.Context, parsed *url.URL, props map[string]string) (*blob.Bucket, string, error) {
	return createAzureBucketWithOptions(ctx, parsed, props, productionAzureCredentialFactories(), nil)
}

func createAzureBucketWithOptions(
	ctx context.Context,
	parsed *url.URL,
	props map[string]string,
	credentialFactories azureCredentialFactories,
	clientOptions *container.ClientOptions,
) (*blob.Bucket, string, error) {
	adlsSasTokens := propertiesWithPrefix(props, io.ADLSSASTokenPrefix)
	adlsConnectionStrings := propertiesWithPrefix(props, io.ADLSConnectionStringPrefix)

	// Construct the client
	location, err := newAdlsLocation(parsed)
	if err != nil {
		return nil, "", err
	}

	sharedKeyAccountName := props[io.ADLSSharedKeyAccountName]
	endpoint := props[io.ADLSEndpoint]
	if endpoint == "" {
		// The host comes from table metadata, so credentials only follow it to
		// known Azure storage domains.
		_, domain, _ := strings.Cut(strings.ToLower(location.hostname), ".")
		if d, ok := strings.CutPrefix(domain, "dfs."); ok {
			domain = "blob." + d
		}
		if azureblob.AllowedStorageDomains[domain] || domain == "blob.fabric.microsoft.com" {
			endpoint = domain
		}
	}
	protocol := props[io.ADLSProtocol]

	var client *container.Client

	if sharedKeyAccountName != "" {
		sharedKeyAccountKey, ok := props[io.ADLSSharedKeyAccountKey]
		if !ok || sharedKeyAccountKey == "" {
			return nil, "", fmt.Errorf("azure authentication: shared-key requires both %s and %s", io.ADLSSharedKeyAccountName, io.ADLSSharedKeyAccountKey)
		}

		containerURL, err := createContainerURL(location.accountName, protocol, endpoint, "", location.containerName)
		if err != nil {
			return nil, "", err
		}

		sharedKeyCred, err := azblob.NewSharedKeyCredential(sharedKeyAccountName, sharedKeyAccountKey)
		if err != nil {
			return nil, "", fmt.Errorf("failed azblob.NewSharedKeyCredential: %w", err)
		}

		client, err = container.NewClientWithSharedKeyCredential(containerURL, sharedKeyCred, clientOptions)
		if err != nil {
			return nil, "", fmt.Errorf("failed container.NewClientWithSharedKeyCredential: %w", err)
		}
	} else if sasToken, ok := adlsSasTokens[location.hostname]; ok {
		containerURL, err := createContainerURL(location.accountName, protocol, endpoint, sasToken, location.containerName)
		if err != nil {
			return nil, "", err
		}

		client, err = container.NewClientWithNoCredential(containerURL, clientOptions)
		if err != nil {
			return nil, "", fmt.Errorf("failed container.NewClientWithNoCredential: %w", err)
		}
	} else if connectionString, ok := adlsConnectionStrings[location.accountName]; ok {
		var err error
		client, err = container.NewClientFromConnectionString(connectionString, location.containerName, clientOptions)
		if err != nil {
			return nil, "", fmt.Errorf("failed container.NewClientFromConnectionString: %w", err)
		}
	} else if token := props[io.ADLSToken]; token != "" {
		containerURL, err := createContainerURL(location.accountName, protocol, endpoint, "", location.containerName)
		if err != nil {
			return nil, "", err
		}

		client, err = container.NewClient(containerURL, staticTokenCredential{token: token}, clientOptions)
		if err != nil {
			return nil, "", fmt.Errorf("failed container.NewClient: %w", err)
		}
	} else if props[io.ADLSManagedIdentityEnabled] == "true" {
		containerURL, err := createContainerURL(location.accountName, protocol, endpoint, "", location.containerName)
		if err != nil {
			return nil, "", err
		}

		var miOpts *azidentity.ManagedIdentityCredentialOptions
		if clientID := props[io.ADLSClientID]; clientID != "" {
			miOpts = &azidentity.ManagedIdentityCredentialOptions{
				ID: azidentity.ClientID(clientID),
			}
		}

		cred, err := credentialFactories.newManagedIdentity(miOpts)
		if err != nil {
			return nil, "", fmt.Errorf("failed azidentity.NewManagedIdentityCredential: %w", err)
		}

		client, err = container.NewClient(containerURL, cred, clientOptions)
		if err != nil {
			return nil, "", fmt.Errorf("failed container.NewClient: %w", err)
		}
	} else {
		containerURL, err := createContainerURL(location.accountName, protocol, endpoint, "", location.containerName)
		if err != nil {
			return nil, "", err
		}

		cred, err := credentialFactories.newDefaultCredential(nil)
		if err != nil {
			return nil, "", fmt.Errorf("failed azidentity.NewDefaultAzureCredential: %w", err)
		}

		client, err = container.NewClient(containerURL, cred, clientOptions)
		if err != nil {
			return nil, "", fmt.Errorf("failed container.NewClient: %w", err)
		}
	}

	bucket, err := azureblob.OpenBucket(ctx, client, nil)
	if err != nil {
		return nil, "", err
	}

	return bucket, client.URL(), nil
}

var errInvalidAzureStorageURL = errors.New("azure: invalid container URL")

func azureStorageIdentity(rawURL string) (string, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "", errInvalidAzureStorageURL
	}
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	sum := sha256.Sum256([]byte(parsed.String()))

	return "azure:" + hex.EncodeToString(sum[:]), nil
}

func adlsAuthority(parsed *url.URL) string {
	if parsed.User == nil {
		return parsed.Hostname()
	}

	return parsed.User.Username() + "@" + parsed.Hostname()
}

func adlsObjectLocationExtractor(parsedURL *url.URL) blobfs.ObjectLocationExtractor {
	expectedAuthority := adlsAuthority(parsedURL)

	return func(location string) (blobfs.ObjectLocation, error) {
		matches := adlsURIPattern.FindStringSubmatch(location)
		if len(matches) < 4 {
			return blobfs.ObjectLocation{}, fmt.Errorf("invalid ADLS location: %s", location)
		}

		authority := matches[2]
		if authority != expectedAuthority {
			return blobfs.ObjectLocation{}, fmt.Errorf("%w: URI authority %q does not match configured authority %q",
				blobfs.ErrUnsupportedObjectAuthority,
				authority, expectedAuthority)
		}

		uriPath := matches[3]
		if uriPath != "" && !strings.HasPrefix(uriPath, "/") {
			return blobfs.ObjectLocation{}, fmt.Errorf("URI authority %q must be followed by an object path: %s",
				authority, location)
		}

		key := strings.TrimPrefix(uriPath, "/")

		parsed := blobfs.NewObjectLocation(matches[1], authority, key)

		if key == "" {
			return parsed, fmt.Errorf("%w: %s", blobfs.ErrEmptyObjectKey, location)
		}

		return parsed, nil
	}
}
