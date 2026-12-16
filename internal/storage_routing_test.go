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

package internal_test

import (
	"testing"

	"github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/remotesigning"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestStorageRoutingFingerprintIgnoresRotatingCredentialsAndNameMapping(t *testing.T) {
	base := map[string]string{
		iceio.S3EndpointURL: "https://storage.example",
		iceio.S3Region:      "us-west-2",
	}
	rotated := map[string]string{
		iceio.S3EndpointURL:              "https://storage.example",
		iceio.S3Region:                   "us-west-2",
		"schema.name-mapping.default":    `[{"field-id":1,"names":["id"]}]`,
		iceio.S3AccessKeyID:              "ak-2",
		iceio.S3SecretAccessKey:          "sk-2",
		iceio.S3SessionToken:             "st-2",
		"s3.session-token-expires-at-ms": "2000",
		"expiration-time":                "2000",
		"token":                          "oauth-2",
		remotesigning.TokenProperty:      "sign-2",
		iceio.GCSOAuthToken:              "gcs-2",
		iceio.GCSOAuthExpiresAt:          "2000",
		iceio.ADLSToken:                  "adls-2",
		iceio.ADLSSASTokenPrefix + "acct.dfs.core.windows.net":   "sig=2",
		"adls.sas-token-expires-at-ms.acct.dfs.core.windows.net": "2000",
	}

	require.Equal(t, internal.StorageRoutingFingerprint(base), internal.StorageRoutingFingerprint(rotated))

	differentEndpoint := map[string]string{
		iceio.S3EndpointURL: "https://other.example",
		iceio.S3Region:      "us-west-2",
	}
	require.NotEqual(t, internal.StorageRoutingFingerprint(base), internal.StorageRoutingFingerprint(differentEndpoint))
}

func TestStorageRoutingFingerprintIncludesRemoteSigningConfig(t *testing.T) {
	base := map[string]string{
		iceio.S3EndpointURL: "https://storage.example",
		"token":             "tok-1",
	}
	tokenRotated := map[string]string{
		iceio.S3EndpointURL:         "https://storage.example",
		"token":                     "tok-2",
		remotesigning.TokenProperty: "sign-tok-2",
	}
	require.Equal(t, internal.StorageRoutingFingerprint(base), internal.StorageRoutingFingerprint(tokenRotated))

	for _, change := range []map[string]string{
		{iceio.S3EndpointURL: "https://storage.example", iceio.S3RemoteSigningEnabled: "true"},
		{iceio.S3EndpointURL: "https://storage.example", iceio.S3SignerURI: "https://signer.example"},
		{iceio.S3EndpointURL: "https://storage.example", "signer.endpoint": "v1/sign"},
		{iceio.S3EndpointURL: "https://storage.example", remotesigning.EndpointProperty: "https://signer.example/sign"},
	} {
		require.NotEqual(t, internal.StorageRoutingFingerprint(base), internal.StorageRoutingFingerprint(change))
	}
}

func TestStorageRoutingFingerprintADLSConnectionStringAndAuthPrecedence(t *testing.T) {
	const (
		connKey = iceio.ADLSConnectionStringPrefix + "acct"
		sasKey  = iceio.ADLSSASTokenPrefix + "acct.dfs.core.windows.net"
	)

	connA := map[string]string{
		connKey: "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=secretA==;EndpointSuffix=core.windows.net",
	}
	connARotatedKey := map[string]string{
		connKey: "EndpointSuffix=core.windows.net;AccountKey=secretB==;AccountName=acct;DefaultEndpointsProtocol=https",
	}
	require.Equal(t, internal.StorageRoutingFingerprint(connA), internal.StorageRoutingFingerprint(connARotatedKey))

	// Exact-case and last-value-wins matching azblob.
	dupAB := map[string]string{connKey: "BlobEndpoint=https://a.example;BlobEndpoint=https://b.example"}
	dupBA := map[string]string{connKey: "BlobEndpoint=https://b.example;BlobEndpoint=https://a.example"}
	require.NotEqual(t, internal.StorageRoutingFingerprint(dupAB), internal.StorageRoutingFingerprint(dupBA))

	lowerCase := map[string]string{connKey: "blobendpoint=https://a.example"}
	exactCase := map[string]string{connKey: "BlobEndpoint=https://a.example"}
	require.NotEqual(t, internal.StorageRoutingFingerprint(lowerCase), internal.StorageRoutingFingerprint(exactCase))

	// Rotating SAS value inside connection string preserves digest; changing BlobEndpoint alters it.
	connSAS1 := map[string]string{connKey: "BlobEndpoint=https://acct.blob.core.windows.net;SharedAccessSignature=sv=2024&sig=aaa"}
	connSAS2 := map[string]string{connKey: "BlobEndpoint=https://acct.blob.core.windows.net;SharedAccessSignature=sv=2025&sig=bbb"}
	require.Equal(t, internal.StorageRoutingFingerprint(connSAS1), internal.StorageRoutingFingerprint(connSAS2))

	connOtherBlob := map[string]string{connKey: "BlobEndpoint=https://other.blob.core.windows.net;SharedAccessSignature=sv=2024&sig=aaa"}
	require.NotEqual(t, internal.StorageRoutingFingerprint(connSAS1), internal.StorageRoutingFingerprint(connOtherBlob))

	// Presence of a connection-string key is preserved even with no recognized routing segments.
	connSecretOnly := map[string]string{connKey: "AccountKey=secretOnly=="}
	require.NotEqual(t, internal.StorageRoutingFingerprint(map[string]string{}), internal.StorageRoutingFingerprint(connSecretOnly))

	// Auth precedence: shared-key or SAS auth outranks connection-string BlobEndpoint.
	withSharedKey1 := map[string]string{
		connKey:                        connSAS1[connKey],
		iceio.ADLSSharedKeyAccountName: "acct",
		iceio.ADLSSharedKeyAccountKey:  "key-1",
	}
	withSharedKey2 := map[string]string{
		connKey:                        connSAS1[connKey],
		iceio.ADLSSharedKeyAccountName: "acct",
		iceio.ADLSSharedKeyAccountKey:  "key-2",
	}
	require.NotEqual(t, internal.StorageRoutingFingerprint(connSAS1), internal.StorageRoutingFingerprint(withSharedKey1))
	require.Equal(t, internal.StorageRoutingFingerprint(withSharedKey1), internal.StorageRoutingFingerprint(withSharedKey2))

	withSAS1 := map[string]string{connKey: connSAS1[connKey], sasKey: "sig=1"}
	withSAS2 := map[string]string{connKey: connSAS1[connKey], sasKey: "sig=2"}
	withEmptySAS := map[string]string{connKey: connSAS1[connKey], sasKey: ""}
	require.NotEqual(t, internal.StorageRoutingFingerprint(connSAS1), internal.StorageRoutingFingerprint(withSAS1))
	require.Equal(t, internal.StorageRoutingFingerprint(withSAS1), internal.StorageRoutingFingerprint(withSAS2))
	require.NotEqual(t, internal.StorageRoutingFingerprint(connSAS1), internal.StorageRoutingFingerprint(withEmptySAS))
}

func TestStorageRoutingFingerprintPrecedence(t *testing.T) {
	first := map[string]string{iceio.S3EndpointURL: "https://a.example"}
	second := map[string]string{iceio.S3EndpointURL: "https://b.example"}

	require.Equal(t,
		internal.StorageRoutingFingerprint(second),
		internal.StorageRoutingFingerprint(first, second),
	)
	require.NotEqual(t,
		internal.StorageRoutingFingerprint(first, second),
		internal.StorageRoutingFingerprint(second, first),
	)
}
