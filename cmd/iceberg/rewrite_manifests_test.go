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

package main

import (
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type rewriteManifestsOutput struct {
	errCapture
	results []RewriteManifestsResult
}

func (o *rewriteManifestsOutput) RewriteManifestsResult(result RewriteManifestsResult) {
	o.results = append(o.results, result)
}

func TestRunRewriteManifests(t *testing.T) {
	for _, tt := range []struct {
		name    string
		appends int
		commits int
		want    RewriteManifestsResult
		text    string
		json    string
	}{
		{
			name: "rewrite", appends: 3, commits: 1,
			want: RewriteManifestsResult{Table: "db.events", RewrittenManifestCount: 3, AddedManifestCount: 1},
			text: "Rewrote 3 manifests into 1.",
			json: `{"table":"db.events","rewritten_manifest_count":3,"added_manifest_count":1}`,
		},
		{
			name: "no snapshot",
			want: RewriteManifestsResult{Table: "db.events", NoOpReason: "no current snapshot"},
			text: "Table has no current snapshot; nothing to rewrite.",
			json: `{"table":"db.events","rewritten_manifest_count":0,"added_manifest_count":0,"no_op_reason":"no current snapshot"}`,
		},
		{
			name: "already optimal", appends: 1,
			want: RewriteManifestsResult{Table: "db.events", NoOpReason: "manifests already optimal"},
			text: "Manifests already optimal; nothing to rewrite.",
			json: `{"table":"db.events","rewritten_manifest_count":0,"added_manifest_count":0,"no_op_reason":"manifests already optimal"}`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cat := newComputeStatsCatalog(t)
			for i := range tt.appends {
				appendComputeStatsRows(t, cat, i, i)
			}
			cat.commits = 0

			var out rewriteManifestsOutput
			cmd := &RewriteManifestsCmd{TableID: "db.events", SpecID: -1}
			code := captureExit(func() { runRewriteManifests(t.Context(), &out, cat, cmd) })
			require.NoError(t, out.lastErr)
			require.Zero(t, code)
			assert.Equal(t, tt.commits, cat.commits)
			require.Len(t, out.results, 1)
			got := out.results[0]
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.text+"\n", renderRewriteResult(t, textOutput{}, got))
			assert.JSONEq(t, tt.json, renderRewriteResult(t, jsonOutput{}, got))
		})
	}
}

func renderRewriteResult(t *testing.T, out Output, result RewriteManifestsResult) string {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	old := os.Stdout
	os.Stdout = w
	defer func() { os.Stdout = old }()

	out.RewriteManifestsResult(result)
	require.NoError(t, w.Close())
	data, err := io.ReadAll(r)
	require.NoError(t, err)

	return string(data)
}
