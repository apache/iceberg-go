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
	"net/http"

	"gocloud.dev/gcp"
)

type transportKey struct{}

// WithTransport returns a context with which GCS FileIOs send their storage
// requests through transport instead of http.DefaultTransport. Credentials are
// resolved as usual and added on top of it; token requests do not use it.
//
// A FileIO keeps the transport of the context it was loaded with. The transport
// stays owned by the caller and must be safe for concurrent use.
func WithTransport(ctx context.Context, transport http.RoundTripper) context.Context {
	return context.WithValue(ctx, transportKey{}, transport)
}

func transportFromContext(ctx context.Context) http.RoundTripper {
	if transport, ok := ctx.Value(transportKey{}).(http.RoundTripper); ok {
		return transport
	}

	return gcp.DefaultTransport()
}
