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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"golang.org/x/oauth2"
	"golang.org/x/sync/singleflight"
)

// AuthManager is an interface for providing custom authorization headers.
type AuthManager interface {
	// AuthHeader returns the key and value for the authorization header.
	// ctx is the request's context, so its deadline and cancellation also
	// bound the auth step.
	AuthHeader(ctx context.Context) (string, string, error)
}

// OAuth2AuthManager is an implementation of the AuthManager interface which
// uses an oauth2.TokenSource to provide bearer tokens. The token source
// handles caching, thread-safe refresh, and expiry management.
type OAuth2AuthManager struct {
	tokenSource oauth2.TokenSource
	// refresh shares one in-flight Token call, so a caller that stops waiting
	// leaves nothing queued behind it.
	refresh singleflight.Group
}

var _ AuthManager = (*OAuth2AuthManager)(nil)

// NewOAuth2AuthManager returns an AuthManager that sends tokens from ts, for
// identity providers the built-in client-credentials flow can't reach, such as
// Google Application Default Credentials for BigLake. Pass the result to
// WithAuthManager.
//
// Like oauth2.NewClient, it wraps ts in oauth2.ReuseTokenSource, so ts is
// called only when the cached token is missing or expired. A token without an
// expiry is reused indefinitely. The header uses the token's type, and an
// *oauth2.RetrieveError from ts is reported as ErrOAuthError.
//
// The built-in flows bound each refresh with their own HTTP client timeout.
// A refresh through ts is bounded only by the HTTP client ts uses; for
// sources built from a context, such as google.DefaultTokenSource, that is
// the client in the context's oauth2.HTTPClient value, or
// http.DefaultClient, which has no timeout. AuthHeader still
// returns when its context is done.
//
// NewOAuth2AuthManager panics if ts is nil.
func NewOAuth2AuthManager(ts oauth2.TokenSource) *OAuth2AuthManager {
	if ts == nil {
		panic("rest: NewOAuth2AuthManager called with a nil oauth2.TokenSource")
	}

	return &OAuth2AuthManager{tokenSource: oauth2.ReuseTokenSource(nil, ts)}
}

// AuthHeader returns the authorization header with the bearer token. A
// cached, unexpired token is returned without a network call. When a refresh
// is required, the caller waits for it only until ctx is done; the refresh
// itself keeps running, bounded by the token-refresh client's Timeout, and its
// result serves later callers.
func (o *OAuth2AuthManager) AuthHeader(ctx context.Context) (string, string, error) {
	if err := ctx.Err(); err != nil {
		return "", "", err
	}

	select {
	case <-ctx.Done():
		return "", "", ctx.Err()
	case result := <-o.refresh.DoChan("token", o.fetchToken):
		return o.authHeader(result.Val, result.Err)
	}
}

// fetchToken adapts the token source to singleflight's untyped callback.
func (o *OAuth2AuthManager) fetchToken() (any, error) {
	return o.tokenSource.Token()
}

func (o *OAuth2AuthManager) authHeader(tok any, err error) (string, string, error) {
	if err != nil {
		if re, ok := errors.AsType[*oauth2.RetrieveError](err); ok {
			return "", "", newOAuthError(re)
		}

		return "", "", fmt.Errorf("%w: %s", ErrOAuthError, err)
	}

	token := tok.(*oauth2.Token)

	return "Authorization", token.Type() + " " + token.AccessToken, nil
}

// newOAuthError reports the OAuth error in re. oauth2/jwt leaves the error
// fields unset, so they are then read from the body. Any other body is left
// out, as it can echo the credentials in the request.
func newOAuthError(re *oauth2.RetrieveError) error {
	fields := oauthError{code: re.ErrorCode, desc: re.ErrorDescription, uri: re.ErrorURI}
	if fields != (oauthError{}) {
		return fields
	}

	var body struct {
		Code string `json:"error"`
		Desc string `json:"error_description"`
		URI  string `json:"error_uri"`
	}
	if err := json.Unmarshal(re.Body, &body); err == nil {
		fields = oauthError{code: body.Code, desc: body.Desc, uri: body.URI}
	}
	if fields != (oauthError{}) {
		return fields
	}

	if re.Response == nil {
		return fmt.Errorf("%w: token request failed", ErrOAuthError)
	}

	return fmt.Errorf("%w: token request failed: HTTP %d", ErrOAuthError, re.Response.StatusCode)
}

// oauthError wraps OAuth2 error details and implements the error chain
// so that errors.Is(err, ErrOAuthError) returns true.
type oauthError struct {
	code string
	desc string
	uri  string
}

func (e oauthError) Error() string {
	msg := e.code
	if msg == "" {
		msg = ErrOAuthError.Error()
	}
	if e.desc != "" {
		msg += ": " + e.desc
	}
	if e.uri != "" {
		msg += " (" + e.uri + ")"
	}

	return msg
}

func (e oauthError) Unwrap() error { return ErrOAuthError }
