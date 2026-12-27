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

	"golang.org/x/oauth2"
)

type tokenSourceKey struct{}

// WithTokenSource returns a context with which GCS FileIOs get their tokens from
// ts instead of looking for Application Default Credentials. Credentials in the
// FileIO properties, including gcs.no-auth, take precedence over ts.
//
// The tokens need a scope that allows reading and writing objects. ts is called
// for every request, possibly concurrently, and nothing is cached here: wrap it
// in [oauth2.ReuseTokenSource] if it does not reuse tokens itself. Requests for
// tokens do not follow the context of the FileIO.
//
// A FileIO keeps the token source of the context it was built with. A table that
// caches its FileIO, as REST catalogs do for vended credentials, keeps the one
// of the first context, so do not use one table with different token sources.
func WithTokenSource(ctx context.Context, ts oauth2.TokenSource) context.Context {
	return context.WithValue(ctx, tokenSourceKey{}, ts)
}

// tokenSourceFromContext returns nil if ctx has no token source.
func tokenSourceFromContext(ctx context.Context) oauth2.TokenSource {
	ts, _ := ctx.Value(tokenSourceKey{}).(oauth2.TokenSource)

	return ts
}
