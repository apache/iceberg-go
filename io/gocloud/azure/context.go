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

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

type tokenCredentialKey struct{}

// WithTokenCredential returns a context with which Azure FileIOs authenticate
// with cred instead of creating a DefaultAzureCredential. Credentials in the
// FileIO properties that apply to the location, including
// adls.auth.managed-identity.enabled, take precedence over cred.
//
// cred must be safe for concurrent use. Nothing is cached here beyond the token
// that each Azure client keeps, so cred should reuse tokens itself, as the
// service principal and managed identity credentials of azidentity do.
//
// A FileIO keeps the credential of the context it was built with. A table that
// caches its FileIO, as REST catalogs do for vended credentials, keeps the one
// of the first context, so do not use one table with different credentials.
func WithTokenCredential(ctx context.Context, cred azcore.TokenCredential) context.Context {
	return context.WithValue(ctx, tokenCredentialKey{}, cred)
}

// tokenCredentialFromContext returns nil if ctx has no credential.
func tokenCredentialFromContext(ctx context.Context) azcore.TokenCredential {
	cred, _ := ctx.Value(tokenCredentialKey{}).(azcore.TokenCredential)

	return cred
}
