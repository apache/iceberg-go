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

package table

import (
	"fmt"
	"testing"
	"time"
)

// Model hourly commits with branch heads on successive snapshots. Only
// planning is timed, including the metadata captured for expired snapshots.
func BenchmarkPlanExpiration(b *testing.B) {
	const (
		history = 5000
		hourMs  = int64(time.Hour / time.Millisecond)
	)
	for _, tc := range []struct {
		branches int
		ageHours int
	}{
		{branches: 1, ageHours: 5 * 24},
		{branches: 32, ageHours: 5 * 24},
		{branches: 32, ageHours: history},
	} {
		b.Run(fmt.Sprintf("snapshots=%d/branches=%d/ageHours=%d", history, tc.branches, tc.ageHours), func(b *testing.B) {
			meta := &MetadataBuilder{
				snapshotList: make([]Snapshot, history),
				refs:         make(map[string]SnapshotRef, tc.branches),
			}
			for i := range meta.snapshotList {
				id := int64(i + 1)
				snap := &meta.snapshotList[i]
				snap.SnapshotID = id
				snap.TimestampMs = id * hourMs
				snap.ManifestList = fmt.Sprintf("s3://bucket/metadata/snap-%d.avro", id)
				if i > 0 {
					snap.ParentSnapshotID = new(id - 1)
				}
			}
			meta.ensureSnapshotIndex()
			meta.refs[MainBranch] = SnapshotRef{Type: BranchRef, SnapshotID: history}
			for i := 1; i < tc.branches; i++ {
				meta.refs[fmt.Sprintf("dev-%d", i)] = SnapshotRef{Type: BranchRef, SnapshotID: history - int64(i)}
			}
			cfg := expireSnapshotsCfg{maxSnapshotAgeMs: new(int64(tc.ageHours) * hourMs), postCommit: true}
			wantExpired := max(0, history-tc.ageHours-1)
			b.ReportAllocs()
			for b.Loop() {
				updates, _, err := planExpiration(meta, cfg, history*hourMs)
				if err != nil {
					b.Fatal(err)
				}
				if wantExpired == 0 && len(updates) == 0 {
					continue
				}
				if len(updates) != 1 || wantExpired == 0 {
					b.Fatalf("unexpected number of updates: %d", len(updates))
				}
				removal, ok := updates[0].(*removeSnapshotsUpdate)
				if !ok || len(removal.SnapshotIDs) != wantExpired || len(removal.expired) != wantExpired {
					b.Fatal("unexpected expiration plan")
				}
			}
		})
	}
}
