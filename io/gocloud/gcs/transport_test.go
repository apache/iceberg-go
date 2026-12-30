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
	"io"
	"net/http"
	"strings"
	"testing"

	icebergio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gocloud.dev/gcp"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestWithTransport(t *testing.T) {
	const location = "gs://bucket/file"

	for name, test := range map[string]struct {
		props         map[string]string
		authorization string
	}{
		"anonymous": {map[string]string{icebergio.GCSNoAuth: "true"}, ""},
		"token":     {map[string]string{icebergio.GCSOAuthToken: "token"}, "Bearer token"},
	} {
		t.Run(name, func(t *testing.T) {
			var authorizations []string
			ctx := WithTransport(context.Background(), roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				authorizations = append(authorizations, req.Header.Get("Authorization"))

				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader("data")),
					Request:    req,
				}, nil
			}))

			fs, err := icebergio.LoadFS(ctx, test.props, location)
			require.NoError(t, err)
			file, err := fs.Open(ctx, location)
			require.NoError(t, err)
			defer file.Close()

			data, err := io.ReadAll(file)
			require.NoError(t, err)
			assert.Equal(t, "data", string(data))
			assert.Equal(t, []string{test.authorization}, authorizations)
		})
	}
}

func TestTransportDefault(t *testing.T) {
	assert.Same(t, gcp.DefaultTransport(), transportFromContext(context.Background()))
}
