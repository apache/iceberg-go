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

package gcs

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/apache/iceberg-go/internal/credcache"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

// tokenRequestTimeout bounds token requests, which no caller can cancel once
// the token source is shared.
const tokenRequestTimeout = time.Minute

var gcsTokenSources = credcache.New[credcache.Fingerprint, oauth2.TokenSource]()

// sharedGCSCredentials returns the credentials that load finds, with a token
// source shared by every GCS FileIO that finds the same ones. kind separates
// credentials that ask for different scopes.
func sharedGCSCredentials(
	ctx context.Context,
	kind string,
	load func(context.Context) (*google.Credentials, error),
) (*google.Credentials, error) {
	if ctx.Value(oauth2.HTTPClient) != nil {
		// The caller chose how tokens are requested, so keep them to this FileIO.
		return load(ctx)
	}

	// A token source keeps the context it is created with for all of its requests,
	// so a shared one must not use the context of the FileIO that came first.
	creds, err := load(context.WithValue(context.Background(), oauth2.HTTPClient,
		&http.Client{Timeout: tokenRequestTimeout}))
	if err != nil || creds == nil || creds.TokenSource == nil {
		return creds, err
	}

	// Credentials without JSON come from the metadata server.
	key := credcache.NewFingerprint(kind, string(creds.JSON), os.Getenv("GCE_METADATA_HOST"))
	shared := gcsTokenSources.GetOrAdd(key, creds.TokenSource)
	// Do not wrap this in oauth2.ReuseTokenSource, which writes to the shared token.
	creds.TokenSource = contextTokenSource{ctx: ctx, src: shared}

	return creds, nil
}

// contextTokenSource stops waiting for a token of src when ctx is done. The
// request itself goes on for the other users of src.
type contextTokenSource struct {
	ctx context.Context
	src oauth2.TokenSource
}

func (s contextTokenSource) Token() (*oauth2.Token, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}

	type result struct {
		token *oauth2.Token
		err   error
	}
	done := make(chan result, 1)
	go func() {
		token, err := s.src.Token()
		done <- result{token, err}
	}()

	select {
	case r := <-done:
		return r.token, r.err
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}
