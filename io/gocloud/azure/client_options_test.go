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
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestWithClientOptions(t *testing.T) {
	const (
		host     = "account.dfs.core.windows.net"
		location = "abfss://container@" + host + "/file"
	)

	for name, props := range map[string]map[string]string{
		"shared key": {
			icebergio.ADLSSharedKeyAccountName: "account",
			icebergio.ADLSSharedKeyAccountKey:  "a2V5",
		},
		"sas token":         {icebergio.ADLSSASTokenPrefix + host: "sig=x"},
		"connection string": {icebergio.ADLSConnectionStringPrefix + "account": "AccountName=account;AccountKey=a2V5"},
		"token":             {icebergio.ADLSToken: "token"},
	} {
		t.Run(name, func(t *testing.T) {
			var requests int
			ctx := WithClientOptions(context.Background(), azcore.ClientOptions{
				Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
					requests++

					return &http.Response{
						StatusCode: http.StatusCreated,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("")),
						Request:    req,
					}, nil
				}),
			})

			fs, err := icebergio.LoadFS(ctx, props, location)
			require.NoError(t, err)
			require.NoError(t, fs.(icebergio.WriteFileIO).WriteFile(ctx, location, []byte("data")))
			assert.Positive(t, requests)
		})
	}
}

func TestClientOptionsDefaultToSDK(t *testing.T) {
	assert.Nil(t, clientOptionsFromContext(context.Background()))
}
