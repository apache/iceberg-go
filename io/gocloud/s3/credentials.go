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

package s3

import (
	"context"
	"encoding/json"
	"os"
	"time"

	"github.com/apache/iceberg-go/internal/credcache"
	"github.com/apache/iceberg-go/io"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
)

// credentialsExpiryWindow is how long before they expire temporary credentials
// are refreshed. FileIOs that share credentials use them until then.
const credentialsExpiryWindow = time.Minute

var awsCredentials = credcache.New[credcache.Fingerprint, *sharedCredentials]()

// sharedCredentials are the credentials of the default chain, shared by every
// S3 FileIO that resolves to the same configuration.
type sharedCredentials struct {
	aws.CredentialsProvider
	key credcache.Fingerprint
}

func (c *sharedCredentials) Retrieve(ctx context.Context) (aws.Credentials, error) {
	creds, err := c.CredentialsProvider.Retrieve(ctx)
	if err == nil && !creds.CanExpire {
		// The SDK never refreshes these, for example those of a credential_process
		// that reports no expiration, so the next FileIO has to fetch them again.
		awsCredentials.Remove(c.key)
	}

	return creds, err
}

// ProviderSources and IsCredentialsProvider are optional interfaces that the
// SDK looks for on a provider.
func (c *sharedCredentials) ProviderSources() []aws.CredentialSource {
	if p, ok := c.CredentialsProvider.(aws.CredentialProviderSource); ok {
		return p.ProviderSources()
	}

	return nil
}

func (c *sharedCredentials) IsCredentialsProvider(target aws.CredentialsProvider) bool {
	return aws.IsCredentialsProvider(c.CredentialsProvider, target)
}

// shareAWSCredentials replaces the credentials that the default chain resolved
// for cfg with those of an earlier configuration that resolved the same way.
func shareAWSCredentials(cfg *aws.Config, props map[string]string) {
	if cfg.Credentials == nil ||
		aws.IsCredentialsProvider(cfg.Credentials, credentials.StaticCredentialsProvider{}) ||
		aws.IsCredentialsProvider(cfg.Credentials, aws.AnonymousCredentials{}) {
		return
	}

	// Besides the environment and the profile, the STS and SSO clients inside the
	// credentials depend on the region and on the HTTP client that props configure.
	values := append(credcache.Environ("AWS_"),
		cfg.Region, props[io.S3ProxyURI], props[io.S3ConnectTimeout])
	for _, source := range cfg.ConfigSources {
		var caBundle string
		switch source := source.(type) {
		case config.EnvConfig:
			caBundle = source.CustomCABundle
		case config.SharedConfig:
			profile, err := json.Marshal(source)
			if err != nil {
				return
			}
			values = append(values, string(profile))
			caBundle = source.CustomCABundle
		}
		if caBundle != "" {
			pem, err := os.ReadFile(caBundle)
			if err != nil {
				return
			}
			values = append(values, string(pem))
		}
	}

	key := credcache.NewFingerprint(values...)
	cfg.Credentials = awsCredentials.GetOrAdd(key, &sharedCredentials{CredentialsProvider: cfg.Credentials, key: key})
}
