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

const testS3MetaLoc = "s3://bucket/warehouse/tbl/metadata/00001-a.metadata.json"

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

	require.Equal(t, internal.StorageRoutingFingerprint(testS3MetaLoc, base), internal.StorageRoutingFingerprint(testS3MetaLoc, rotated))

	differentEndpoint := map[string]string{
		iceio.S3EndpointURL: "https://other.example",
		iceio.S3Region:      "us-west-2",
	}
	require.NotEqual(t, internal.StorageRoutingFingerprint(testS3MetaLoc, base), internal.StorageRoutingFingerprint(testS3MetaLoc, differentEndpoint))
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
	require.Equal(t, internal.StorageRoutingFingerprint(testS3MetaLoc, base), internal.StorageRoutingFingerprint(testS3MetaLoc, tokenRotated))

	for _, change := range []map[string]string{
		{iceio.S3EndpointURL: "https://storage.example", iceio.S3RemoteSigningEnabled: "true"},
		{iceio.S3EndpointURL: "https://storage.example", iceio.S3SignerURI: "https://signer.example"},
		{iceio.S3EndpointURL: "https://storage.example", "signer.endpoint": "v1/sign"},
		{iceio.S3EndpointURL: "https://storage.example", remotesigning.EndpointProperty: "https://signer.example/sign"},
	} {
		require.NotEqual(t, internal.StorageRoutingFingerprint(testS3MetaLoc, base), internal.StorageRoutingFingerprint(testS3MetaLoc, change))
	}
}

func TestStorageRoutingFingerprintADLSConnectionStringAndAuthPrecedence(t *testing.T) {
	const (
		adlsLoc = "abfs://container@acct.dfs.core.windows.net/tbl/metadata/v1.metadata.json"
		connKey = iceio.ADLSConnectionStringPrefix + "acct"
		sasKey  = iceio.ADLSSASTokenPrefix + "acct.dfs.core.windows.net"
	)

	connA := map[string]string{
		connKey: "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=secretA==;EndpointSuffix=core.windows.net",
	}
	connARotatedKey := map[string]string{
		connKey: "EndpointSuffix=core.windows.net;AccountKey=secretB==;AccountName=acct;DefaultEndpointsProtocol=https",
	}
	require.Equal(t, internal.StorageRoutingFingerprint(adlsLoc, connA), internal.StorageRoutingFingerprint(adlsLoc, connARotatedKey))

	// Exact-case and last-value-wins matching azblob.
	dupAB := map[string]string{connKey: "BlobEndpoint=https://a.example;BlobEndpoint=https://b.example"}
	dupBA := map[string]string{connKey: "BlobEndpoint=https://b.example;BlobEndpoint=https://a.example"}
	require.NotEqual(t, internal.StorageRoutingFingerprint(adlsLoc, dupAB), internal.StorageRoutingFingerprint(adlsLoc, dupBA))

	lowerCase := map[string]string{connKey: "blobendpoint=https://a.example"}
	exactCase := map[string]string{connKey: "BlobEndpoint=https://a.example"}
	require.NotEqual(t, internal.StorageRoutingFingerprint(adlsLoc, lowerCase), internal.StorageRoutingFingerprint(adlsLoc, exactCase))

	// Rotating SAS value inside connection string preserves digest; changing BlobEndpoint alters it.
	connSAS1 := map[string]string{connKey: "BlobEndpoint=https://acct.blob.core.windows.net;SharedAccessSignature=sv=2024&sig=aaa"}
	connSAS2 := map[string]string{connKey: "BlobEndpoint=https://acct.blob.core.windows.net;SharedAccessSignature=sv=2025&sig=bbb"}
	require.Equal(t, internal.StorageRoutingFingerprint(adlsLoc, connSAS1), internal.StorageRoutingFingerprint(adlsLoc, connSAS2))

	connOtherBlob := map[string]string{connKey: "BlobEndpoint=https://other.blob.core.windows.net;SharedAccessSignature=sv=2024&sig=aaa"}
	require.NotEqual(t, internal.StorageRoutingFingerprint(adlsLoc, connSAS1), internal.StorageRoutingFingerprint(adlsLoc, connOtherBlob))

	// Presence of a connection-string key is preserved even with no recognized routing segments.
	connSecretOnly := map[string]string{connKey: "AccountKey=secretOnly=="}
	require.NotEqual(t, internal.StorageRoutingFingerprint(adlsLoc, map[string]string{}), internal.StorageRoutingFingerprint(adlsLoc, connSecretOnly))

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
	require.NotEqual(t, internal.StorageRoutingFingerprint(adlsLoc, connSAS1), internal.StorageRoutingFingerprint(adlsLoc, withSharedKey1))
	require.Equal(t, internal.StorageRoutingFingerprint(adlsLoc, withSharedKey1), internal.StorageRoutingFingerprint(adlsLoc, withSharedKey2))

	withSAS1 := map[string]string{connKey: connSAS1[connKey], sasKey: "sig=1"}
	withSAS2 := map[string]string{connKey: connSAS1[connKey], sasKey: "sig=2"}
	withEmptySAS := map[string]string{connKey: connSAS1[connKey], sasKey: ""}
	require.NotEqual(t, internal.StorageRoutingFingerprint(adlsLoc, connSAS1), internal.StorageRoutingFingerprint(adlsLoc, withSAS1))
	require.Equal(t, internal.StorageRoutingFingerprint(adlsLoc, withSAS1), internal.StorageRoutingFingerprint(adlsLoc, withSAS2))
	require.NotEqual(t, internal.StorageRoutingFingerprint(adlsLoc, connSAS1), internal.StorageRoutingFingerprint(adlsLoc, withEmptySAS))
}

func TestStorageRoutingFingerprintPrecedence(t *testing.T) {
	first := map[string]string{iceio.S3EndpointURL: "https://a.example"}
	second := map[string]string{iceio.S3EndpointURL: "https://b.example"}

	require.Equal(t,
		internal.StorageRoutingFingerprint(testS3MetaLoc, second),
		internal.StorageRoutingFingerprint(testS3MetaLoc, first, second),
	)
	require.NotEqual(t,
		internal.StorageRoutingFingerprint(testS3MetaLoc, first, second),
		internal.StorageRoutingFingerprint(testS3MetaLoc, second, first),
	)
}

func TestStorageRoutingFingerprintIncludesLocationBackendAndAuthority(t *testing.T) {
	// Same backend and bucket/container with a new metadata filename stays equal.
	require.Equal(t,
		internal.StorageRoutingFingerprint("s3://bucket-a/tbl/metadata/00001-a.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("s3://bucket-a/tbl/metadata/00002-b.metadata.json", map[string]string{}),
	)
	require.Equal(t,
		internal.StorageRoutingFingerprint("S3://bucket-a/tbl/metadata/v1.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("s3://bucket-a/tbl/metadata/v2.metadata.json", map[string]string{}),
	)
	require.Equal(t,
		internal.StorageRoutingFingerprint("abfs://c1@acct.dfs.core.windows.net/tbl/metadata/v1.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("abfs://c1@acct.dfs.core.windows.net/tbl/metadata/v2.metadata.json", map[string]string{}),
	)

	// Native local paths and file:// URIs use distinct registry scheme keys ("" vs "file").
	localNativeV1 := internal.StorageRoutingFingerprint("/tmp/warehouse/tbl/metadata/v1.metadata.json", map[string]string{})
	localNativeV2 := internal.StorageRoutingFingerprint("/tmp/warehouse/tbl/metadata/v2.metadata.json", map[string]string{})
	require.Equal(t, localNativeV1, localNativeV2)

	fileURIV1 := internal.StorageRoutingFingerprint("file:///tmp/warehouse/tbl/metadata/v1.metadata.json", map[string]string{})
	require.NotEqual(t, localNativeV1, fileURIV1)
	require.Equal(t, fileURIV1, internal.StorageRoutingFingerprint("file://localhost/tmp/warehouse/tbl/metadata/v2.metadata.json", map[string]string{}))
	require.Equal(t, fileURIV1, internal.StorageRoutingFingerprint("file://LOCALHOST/tmp/warehouse/tbl/metadata/v2.metadata.json", map[string]string{}))
	require.NotEqual(t, fileURIV1, internal.StorageRoutingFingerprint("file://other-host/share/tbl/metadata/v2.metadata.json", map[string]string{}))

	// Opaque file: URIs (such as Windows drive URIs) ignore changing metadata filenames.
	require.Equal(t,
		internal.StorageRoutingFingerprint("file:C:/warehouse/metadata/v1.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("file:C:/warehouse/metadata/v2.metadata.json", map[string]string{}),
	)

	// Empty location falls back to warehouse, matching io.Registry.LoadFS.
	warehouseProps := map[string]string{"warehouse": "s3://bucket-a/wh"}
	require.Equal(t,
		internal.StorageRoutingFingerprint("", warehouseProps),
		internal.StorageRoutingFingerprint("s3://bucket-a/tbl/metadata/v1.metadata.json", warehouseProps),
	)

	// Switching backend, bucket, container, or account changes the fingerprint.
	require.NotEqual(t, localNativeV1, internal.StorageRoutingFingerprint("s3://other-store/tbl/metadata/v2.metadata.json", map[string]string{}))
	require.NotEqual(t,
		internal.StorageRoutingFingerprint("s3://bucket-a/tbl/metadata/v1.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("s3://bucket-b/tbl/metadata/v2.metadata.json", map[string]string{}),
	)
	require.NotEqual(t,
		internal.StorageRoutingFingerprint("s3://bucket-a/tbl/metadata/v1.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("gs://bucket-a/tbl/metadata/v2.metadata.json", map[string]string{}),
	)
	require.NotEqual(t,
		internal.StorageRoutingFingerprint("abfs://c1@acct.dfs.core.windows.net/tbl/metadata/v1.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("abfs://c2@acct.dfs.core.windows.net/tbl/metadata/v2.metadata.json", map[string]string{}),
	)
	require.NotEqual(t,
		internal.StorageRoutingFingerprint("abfs://c1@acct1.dfs.core.windows.net/tbl/metadata/v1.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("abfs://c1@acct2.dfs.core.windows.net/tbl/metadata/v2.metadata.json", map[string]string{}),
	)
	require.NotEqual(t,
		internal.StorageRoutingFingerprint("s3://bucket-a/tbl/metadata/v1.metadata.json", map[string]string{}),
		internal.StorageRoutingFingerprint("s3://bad\x7fhost/tbl/metadata/v1.metadata.json", map[string]string{}),
	)
}
