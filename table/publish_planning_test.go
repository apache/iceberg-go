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

package table_test

import (
	"cmp"
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// publishGate blocks the first manifest list written after arm is called, so
// an operation can be held after planning and before publishing.
type publishGate struct {
	trackingFS
	armed   atomic.Bool
	blocked chan string
	resume  chan struct{}
}

func (g *publishGate) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	if strings.HasPrefix(filepath.Base(name), "snap-") && g.armed.CompareAndSwap(true, false) {
		g.blocked <- name
		select {
		case <-g.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	return g.trackingFS.Create(ctx, name)
}

func (g *publishGate) manifests() map[string]struct{} {
	paths := g.snapshotCreated()
	for path := range paths {
		if !strings.HasSuffix(path, ".avro") {
			delete(paths, path)
		}
	}

	return paths
}

// Why: an operation planned against staged state that has since changed used to
// publish anyway, silently dropping the change made in between.
// Condition: an operation is held after writing its manifests while another
// operation stages on the same transaction.
// Assertion: the held operation fails with ErrCommitFailed and its manifests are
// removed, while everything staged around it commits. A property edit in
// between does not fail it.
func TestPublishRejectsStalePlanning(t *testing.T) {
	appendIDs := func(json string) func(*testing.T, context.Context, *table.Table, *table.Transaction) error {
		return func(t *testing.T, ctx context.Context, tbl *table.Table, tx *table.Transaction) error {
			rdr := rowsReader(t, tbl, json)
			defer rdr.Release()

			return tx.Append(ctx, rdr, nil)
		}
	}
	deleteID1 := func(_ *testing.T, ctx context.Context, _ *table.Table, tx *table.Transaction) error {
		return tx.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil)
	}
	cherryPick := func(_ *testing.T, ctx context.Context, tbl *table.Table, tx *table.Transaction) error {
		return tx.CherryPickSnapshot(ctx, tbl.SnapshotByName("audit").SnapshotID, nil)
	}

	// Main holds {1}, {2}, audit forks from there and adds {3}, then main adds {4}.
	// The table is v2 unless version is set.
	for _, tc := range []struct {
		name    string
		version int
		// empty starts from a table without snapshots.
		empty bool
		// stagedFirst stages {5} before the held operation is planned.
		stagedFirst bool
		held        func(*testing.T, context.Context, *table.Table, *table.Transaction) error
		between     func(*testing.T, context.Context, *table.Table, *table.Transaction) error
		compatible  bool
		want        []int64
	}{
		{
			name: "append and replace branch",
			held: appendIDs(`[{"id":10}]`),
			between: func(_ *testing.T, _ context.Context, tbl *table.Table, tx *table.Transaction) error {
				return tx.ReplaceBranch(table.MainBranch, *tbl.CurrentSnapshot().ParentSnapshotID)
			},
			want: []int64{1, 2},
		},
		{
			name:    "append and append",
			held:    appendIDs(`[{"id":10}]`),
			between: appendIDs(`[{"id":11}]`),
			want:    []int64{1, 2, 4, 11},
		},
		{
			// v1 has no sequence numbers to catch the stale snapshot.
			name:    "append and append on v1",
			version: 1,
			held:    appendIDs(`[{"id":10}]`),
			between: appendIDs(`[{"id":11}]`),
			want:    []int64{1, 2, 4, 11},
		},
		{
			// Sequence numbers are not checked for a snapshot without a parent.
			name:    "first append and append",
			empty:   true,
			held:    appendIDs(`[{"id":10}]`),
			between: appendIDs(`[{"id":11}]`),
			want:    []int64{11},
		},
		{
			name:        "append after a staged append",
			stagedFirst: true,
			held:        appendIDs(`[{"id":10}]`),
			between:     appendIDs(`[{"id":11}]`),
			want:        []int64{1, 2, 4, 5, 11},
		},
		{
			name: "append and expire snapshots",
			held: appendIDs(`[{"id":10}]`),
			between: func(_ *testing.T, ctx context.Context, _ *table.Table, tx *table.Transaction) error {
				return tx.ExpireSnapshots(ctx, table.WithOlderThan(0), table.WithRetainLast(1))
			},
			want: []int64{1, 2, 4},
		},
		{
			name:    "delete and append",
			held:    deleteID1,
			between: appendIDs(`[{"id":11}]`),
			want:    []int64{1, 2, 4, 11},
		},
		{
			name:    "cherry-pick and append",
			held:    cherryPick,
			between: appendIDs(`[{"id":11}]`),
			want:    []int64{1, 2, 4, 11},
		},
		{
			name: "append and unrelated property",
			held: appendIDs(`[{"id":10}]`),
			between: func(_ *testing.T, _ context.Context, _ *table.Table, tx *table.Transaction) error {
				return tx.SetProperties(iceberg.Properties{"publish-test": "updated"})
			},
			compatible: true,
			want:       []int64{1, 2, 4, 10},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			tbl, cat := newConcurrentRewriteTestTableVersion(t, cmp.Or(tc.version, 2))
			if !tc.empty {
				tbl = appendRowsOnRef(t, tbl, table.MainBranch, 1)
				tbl = appendRowsOnRef(t, tbl, table.MainBranch, 2)
				tbl = appendRowsOnRef(t, tbl, "audit", 3)
				tbl = appendRowsOnRef(t, tbl, table.MainBranch, 4)
			}

			gate := &publishGate{blocked: make(chan string, 1), resume: make(chan struct{})}
			tx := table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(),
				func(context.Context) (iceio.IO, error) { return gate, nil }, cat).NewTransaction()
			if tc.stagedFirst {
				require.NoError(t, appendIDs(`[{"id":5}]`)(t, ctx, tbl, tx))
			}
			kept := gate.manifests()

			gate.armed.Store(true)
			heldDone := make(chan error, 1)
			go func() { heldDone <- tc.held(t, ctx, tbl, tx) }()
			var staleList string
			select {
			case staleList = <-gate.blocked:
			case err := <-heldDone:
				t.Fatalf("operation returned before writing its manifest list: %v", err)
			}
			stale := gate.manifests()
			for path := range kept {
				delete(stale, path)
			}
			require.NotEmpty(t, stale)
			stale[staleList] = struct{}{}

			require.NoError(t, tc.between(t, ctx, tbl, tx))
			close(gate.resume)
			err := <-heldDone
			if tc.compatible {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, table.ErrCommitFailed)
				require.ErrorContains(t, err, "transaction changed while the operation was being planned")
				for path := range stale {
					require.NoFileExists(t, path)
				}
			}
			for path := range kept {
				require.FileExists(t, path)
			}

			committed, err := tx.Commit(ctx)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, scanIDs(t, committed))
		})
	}
}
