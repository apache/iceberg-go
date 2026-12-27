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

package azure

import (
	"os"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/apache/iceberg-go/internal/credcache"
)

type defaultCredentialKey struct {
	opts *azidentity.DefaultAzureCredentialOptions
	env  credcache.Fingerprint
}

var defaultCredentials = credcache.New[defaultCredentialKey, azcore.TokenCredential]()

// sharedDefaultCredential returns a DefaultAzureCredential shared by every
// Azure FileIO that is created with the same environment.
func sharedDefaultCredential(opts *azidentity.DefaultAzureCredentialOptions) (azcore.TokenCredential, error) {
	// DefaultAzureCredential reads the environment and the certificate only when it
	// is created. It reads a federated token file again for every token request.
	values := credcache.Environ("AZURE_", "DEFAULT_IDENTITY_", "IDENTITY_", "IMDS_", "MSI_")
	if path := os.Getenv("AZURE_CLIENT_CERTIFICATE_PATH"); path != "" {
		// Without the certificate the credential skips this source, and the key
		// differs from the one that the certificate gives.
		cert, _ := os.ReadFile(path)
		values = append(values, string(cert))
	}

	key := defaultCredentialKey{opts: opts, env: credcache.NewFingerprint(values...)}
	if cred, ok := defaultCredentials.Get(key); ok {
		return cred, nil
	}
	cred, err := azidentity.NewDefaultAzureCredential(opts)
	if err != nil {
		return nil, err
	}

	return defaultCredentials.GetOrAdd(key, cred), nil
}
