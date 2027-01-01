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
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

func runRewriteManifests(ctx context.Context, output Output, cat catalog.Catalog, cmd *RewriteManifestsCmd) {
	tbl := loadTable(ctx, output, cat, cmd.TableID)

	var opts []table.RewriteManifestsOpt
	if cmd.TargetManifestSize > 0 {
		opts = append(opts, table.WithManifestTargetSize(cmd.TargetManifestSize))
	}
	if cmd.SpecID >= 0 {
		opts = append(opts, table.WithRewriteSpecID(cmd.SpecID))
	}

	tx := tbl.NewTransaction()
	res, err := tx.RewriteManifests(ctx, opts...)
	if err != nil {
		output.Error(fmt.Errorf("rewrite manifests failed: %w", err))
		osExit(1)
	}

	result := RewriteManifestsResult{
		Table:                  tableIDString(tbl),
		RewrittenManifestCount: len(res.RewrittenManifests),
		AddedManifestCount:     len(res.AddedManifests),
	}
	if res.IsNoOp() {
		result.NoOpReason = res.NoOpReason.String()
	} else if _, err := tx.Commit(ctx); err != nil {
		output.Error(fmt.Errorf("commit failed: %w", err))
		osExit(1)
	}

	output.RewriteManifestsResult(result)
}

func (t textOutput) RewriteManifestsResult(result RewriteManifestsResult) {
	switch result.NoOpReason {
	case table.NoOpNoSnapshot.String():
		t.Text("Table has no current snapshot; nothing to rewrite.")
	case table.NoOpAlreadyOptimal.String():
		t.Text("Manifests already optimal; nothing to rewrite.")
	default:
		t.Text(fmt.Sprintf("Rewrote %d manifests into %d.", result.RewrittenManifestCount, result.AddedManifestCount))
	}
}

func (j jsonOutput) RewriteManifestsResult(result RewriteManifestsResult) {
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		j.Error(err)
	}
}
