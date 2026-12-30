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
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
)

var benchmarkUpdates Updates

func BenchmarkUnmarshalUpdates(b *testing.B) {
	for _, legacy := range []bool{false, true} {
		label := "canonical"
		if legacy {
			label = "legacy-properties"
		}
		for _, count := range []int{1, 10, 100, 1000} {
			b.Run(fmt.Sprintf("%s/%d", label, count), func(b *testing.B) {
				payload, err := benchmarkUpdatesPayload(count, legacy)
				if err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				b.SetBytes(int64(len(payload)))
				b.ResetTimer()
				for b.Loop() {
					var updates Updates
					if err := json.Unmarshal(payload, &updates); err != nil {
						b.Fatal(err)
					}
					if len(updates) != count {
						b.Fatalf("decoded %d updates, want %d", len(updates), count)
					}
					benchmarkUpdates = updates
				}
			})
		}
	}
}

func benchmarkUpdatesPayload(count int, legacyProperties bool) ([]byte, error) {
	updates := make([]map[string]any, count)
	for i := range updates {
		switch i % 8 {
		case 0:
			updates[i] = map[string]any{
				"action": "assign-uuid",
				"uuid":   "550e8400-e29b-41d4-a716-446655440000",
			}
		case 1:
			updates[i] = map[string]any{
				"action":         "upgrade-format-version",
				"format-version": 2,
			}
		case 2:
			updates[i] = map[string]any{
				"action":   "set-location",
				"location": "s3://bucket/table",
			}
		case 3:
			field := "updates"
			if legacyProperties {
				field = "updated"
			}
			updates[i] = map[string]any{
				"action": "set-properties",
				field:    map[string]string{"key": "value"},
			}
		case 4:
			field := "removals"
			if legacyProperties {
				field = "removed"
			}
			updates[i] = map[string]any{
				"action": "remove-properties",
				field:    []string{"key"},
			}
		case 5:
			updates[i] = map[string]any{
				"action":     "remove-schemas",
				"schema-ids": []int{1, 2, 3},
			}
		case 6:
			updates[i] = map[string]any{
				"action":   "remove-partition-specs",
				"spec-ids": []int{1, 2, 3},
			}
		default:
			updates[i] = map[string]any{
				"action":      "set-snapshot-ref",
				"ref-name":    "main",
				"type":        "branch",
				"snapshot-id": 1,
			}
		}
	}

	return json.Marshal(updates)
}

type noopRemoveIO struct {
	*trackingIO
	delay time.Duration
}

func (n *noopRemoveIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if n.delay > 0 {
		time.Sleep(n.delay)
	}

	return n.trackingIO.Open(ctx, name)
}

func (n *noopRemoveIO) Remove(_ context.Context, _ string) error {
	return nil
}

func buildExpireBenchmarkTables(b *testing.B, expiredCount, retainedCount, filesPerMan int, sharedOnly bool, delay time.Duration) (*Table, *Table, *removeSnapshotsUpdate) {
	b.Helper()

	bio := &noopRemoveIO{trackingIO: newTrackingIO(), delay: delay}
	writeBenchManifest := func(id int64, prefix string, idx int) iceberg.ManifestFile {
		specs := make([]manifestEntrySpec, filesPerMan)
		for j := range filesPerMan {
			specs[j] = manifestEntrySpec{
				status: iceberg.EntryStatusADDED,
				path:   fmt.Sprintf("s3://bucket/data/%s-%d-%d.parquet", prefix, idx, j),
			}
		}

		return writeManifestEntries(b, bio.trackingIO, id, id, fmt.Sprintf("s3://bucket/meta/man-%s-%d.avro", prefix, idx), specs)
	}

	var preSnaps, postSnaps []string
	expiredIDs := make([]int64, 0, expiredCount)
	retainedManifests := make([]iceberg.ManifestFile, 0, retainedCount)

	for i := 1; i <= retainedCount; i++ {
		id := int64(expiredCount + i)
		mf := writeBenchManifest(id, "ret", i)
		retainedManifests = append(retainedManifests, mf)
		listPath := fmt.Sprintf("s3://bucket/meta/snap-ret-%d.avro", i)
		writeManifestList(b, bio.trackingIO, id, listPath, []iceberg.ManifestFile{mf})
		snapJSON := fmt.Sprintf(`{"snapshot-id":%d,"timestamp-ms":%d,"manifest-list":%q}`, id, int(id)*1000, listPath)
		preSnaps = append(preSnaps, snapJSON)
		postSnaps = append(postSnaps, snapJSON)
	}

	for i := 1; i <= expiredCount; i++ {
		id := int64(i)
		expiredIDs = append(expiredIDs, id)
		listPath := fmt.Sprintf("s3://bucket/meta/snap-exp-%d.avro", i)
		var mans []iceberg.ManifestFile
		if sharedOnly {
			mans = retainedManifests[:i]
		} else {
			mans = []iceberg.ManifestFile{writeBenchManifest(id, "exp", i)}
		}
		writeManifestList(b, bio.trackingIO, id, listPath, mans)
		preSnaps = append(preSnaps, fmt.Sprintf(`{"snapshot-id":%d,"timestamp-ms":%d,"manifest-list":%q}`, id, i*1000, listPath))
	}

	pre, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{snapshots: strings.Join(preSnaps, ",")}))
	if err != nil {
		b.Fatal(err)
	}
	post, err := ParseMetadataString(buildMetaJSON(metaJSONOpts{snapshots: strings.Join(postSnaps, ",")}))
	if err != nil {
		b.Fatal(err)
	}

	fsF := testFSF(bio)

	return New(Identifier{"ns", "tbl"}, pre, "metadata.json", fsF, nil),
		New(Identifier{"ns", "tbl"}, post, "metadata.json", fsF, nil),
		NewRemoveSnapshotsUpdate(expiredIDs, true)
}

// Compare planning the same expiration with and without post-commit cleanup.
// The CLI preview disables cleanup even when the subsequent commit enables it.
func BenchmarkPlanExpirationPostCommit(b *testing.B) {
	const (
		count    = 5_000
		ageHours = 5 * 24
		hourMs   = int64(time.Hour / time.Millisecond)
	)
	meta := benchmarkSnapshotBuilder(count)
	for i := range meta.snapshotList {
		snap := &meta.snapshotList[i]
		snap.TimestampMs = int64(i) * hourMs
		snap.ManifestList = fmt.Sprintf("s3://bucket/meta/snap-%d.avro", i)
		if i > 0 {
			snap.ParentSnapshotID = new(int64(i - 1))
		}
	}
	meta.ensureSnapshotIndex()

	for _, postCommit := range []bool{false, true} {
		b.Run(fmt.Sprintf("postCommit=%t", postCommit), func(b *testing.B) {
			cfg := expireSnapshotsCfg{maxSnapshotAgeMs: new(ageHours * hourMs), postCommit: postCommit}
			b.ReportAllocs()
			for b.Loop() {
				updates, _, err := planExpiration(meta, cfg, (count-1)*hourMs)
				if err != nil {
					b.Fatal(err)
				}
				if len(updates) != 1 {
					b.Fatalf("got %d updates, want 1", len(updates))
				}
				removal, ok := updates[0].(*removeSnapshotsUpdate)
				if !ok {
					b.Fatalf("got %T, want *removeSnapshotsUpdate", updates[0])
				}
				if got := len(removal.SnapshotIDs); got != count-ageHours-1 {
					b.Fatalf("got %d expired snapshot IDs, want %d", got, count-ageHours-1)
				}
				if captured := removal.expired != nil; captured != postCommit {
					b.Fatalf("expired snapshot capture = %t, want %t", captured, postCommit)
				}
			}
		})
	}
}

func BenchmarkDeleteExpiredFiles(b *testing.B) {
	cases := []struct {
		name          string
		expiredCount  int
		retainedCount int
		sharedOnly    bool
		delay         time.Duration
	}{
		{name: "data_expiration/zero_latency", expiredCount: 16, retainedCount: 16, delay: 0},
		{name: "data_expiration/io_delay=1ms", expiredCount: 16, retainedCount: 16, delay: time.Millisecond},
		{name: "metadata_only/io_delay=1ms", expiredCount: 8, retainedCount: 32, sharedOnly: true, delay: time.Millisecond},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			preTable, postTable, update := buildExpireBenchmarkTables(b, tc.expiredCount, tc.retainedCount, 10, tc.sharedOnly, tc.delay)
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := deleteExpiredFiles(ctx, preTable, postTable, update); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
