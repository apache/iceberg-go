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
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
)

type clientOptionsKey struct{}

// WithClientOptions returns a context with which Azure FileIOs create their
// storage clients with opts, for example to set the HTTP client or the retry
// policy. It does not apply to the token requests of the credentials that
// iceberg-go creates.
//
// A FileIO keeps the options of the context it was loaded with. A Transport in
// opts stays owned by the caller and must be safe for concurrent use.
func WithClientOptions(ctx context.Context, opts azcore.ClientOptions) context.Context {
	return context.WithValue(ctx, clientOptionsKey{}, opts)
}

// clientOptionsFromContext returns nil, for the SDK defaults, if ctx has no options.
func clientOptionsFromContext(ctx context.Context) *container.ClientOptions {
	opts, ok := ctx.Value(clientOptionsKey{}).(azcore.ClientOptions)
	if !ok {
		return nil
	}

	return &container.ClientOptions{ClientOptions: opts}
}
