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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	v4SnapshotRequired = `{
		"snapshot-id": 2, "parent-snapshot-id": 1, "sequence-number": 2, "timestamp-ms": 1602638573590,
		"root-manifest": "metadata/root-2.parquet", "root-size-in-bytes": 4096,
		"summary": {"operation": "append"}, "first-row-id": 10, "added-rows": 5
	}`
	v4SnapshotAllFields = `{
		"snapshot-id": 2, "parent-snapshot-id": 1, "sequence-number": 2, "timestamp-ms": 1602638573590,
		"root-manifest": "s3://bucket/root-2.parquet", "root-size-in-bytes": 4096,
		"summary": {"operation": "append"}, "schema-id": 0, "first-row-id": 10, "added-rows": 5,
		"encrypted-key-metadata": "aWNlYmVyZwo=", "encrypted-by-id": "key-1",
		"constraint-statuses": {"validated": [1], "valid": [2, 3], "invalid": [], "unvalidated": [4]}
	}`
	// Iceberg Java writes no root-size-in-bytes.
	v4SnapshotFromJava = `{
		"sequence-number": 2, "snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 1602638573590,
		"summary": {"operation": "append"}, "root-manifest": "s3://bucket/root-2.parquet",
		"schema-id": 0, "first-row-id": 10, "added-rows": 5
	}`
	// The table-metadata example in the spec has this shape.
	v4SnapshotWithManifestList = `{
		"snapshot-id": 3, "sequence-number": 1, "timestamp-ms": 1602638573000,
		"manifest-list": "s3://bucket/snap-3.avro", "summary": {"operation": "append"}, "schema-id": 0,
		"constraint-statuses": {"validated": [1], "unvalidated": [2]}
	}`
	v3SnapshotInV4Table = `{
		"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1602638573000,
		"manifest-list": "s3://bucket/snap-1.avro", "summary": {"operation": "append"},
		"first-row-id": 0, "added-rows": 10, "key-id": "old-key"
	}`
)

var snapshotMetadataParsers = map[string]func([]byte) (Metadata, error){
	"eager":    ParseMetadataBytes,
	"deferred": ParseMetadataBytesDeferredSnapshots,
}

// editSnapshotJSON sets fields of a snapshot object; an empty value removes one.
func editSnapshotJSON(t *testing.T, snapshot string, edits map[string]string) string {
	t.Helper()

	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(snapshot), &fields))
	for name, value := range edits {
		if value == "" {
			delete(fields, name)
		} else {
			fields[name] = json.RawMessage(value)
		}
	}
	data, err := json.Marshal(fields)
	require.NoError(t, err)

	return string(data)
}

// v4TableMetadata has no refs, so the deferred parser leaves the snapshots raw.
func v4TableMetadata(formatVersion int, snapshots ...string) []byte {
	data := strings.Replace(exampleTableMetadataV4, `"snapshots": []`,
		`"snapshots": [`+strings.Join(snapshots, ",")+`]`, 1)

	return []byte(strings.Replace(data, `"format-version": 4`, fmt.Sprintf(`"format-version": %d`, formatVersion), 1))
}

func TestV4SnapshotJSONRoundTrip(t *testing.T) {
	for name, data := range map[string]string{
		"required fields": v4SnapshotRequired,
		"all fields":      v4SnapshotAllFields,
		"written by Java": v4SnapshotFromJava,
		"manifest list":   v4SnapshotWithManifestList,
	} {
		t.Run(name, func(t *testing.T) {
			var snapshot Snapshot
			require.NoError(t, json.Unmarshal([]byte(data), &snapshot))
			encoded, err := json.Marshal(snapshot)
			require.NoError(t, err)
			assert.JSONEq(t, data, string(encoded))
		})
	}
}

func TestV4SnapshotRejected(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edits map[string]string
		want  string
	}{
		{"no root manifest", map[string]string{"root-manifest": ""}, "requires manifest-list or manifests"},
		{"empty root manifest", map[string]string{"root-manifest": `""`}, "requires manifest-list or manifests"},
		{"manifest list instead of root", map[string]string{"root-manifest": "", "manifest-list": `"s3://a/l.avro"`}, "no root-manifest"},
		{"root and manifest list", map[string]string{"manifest-list": `"s3://a/l.avro"`}, "both root-manifest and"},
		{"root and embedded manifests", map[string]string{"manifests": `[]`}, "both root-manifest and"},
		{"zero root size", map[string]string{"root-size-in-bytes": "0"}, "root-size-in-bytes"},
		{"negative root size", map[string]string{"root-size-in-bytes": "-1"}, "root-size-in-bytes"},
		{"no sequence number", map[string]string{"sequence-number": ""}, "sequence-number"},
		{"no summary", map[string]string{"summary": ""}, "summary"},
		{"null summary", map[string]string{"summary": "null"}, "summary"},
		{"no first row ID", map[string]string{"first-row-id": ""}, "first-row-id"},
		{"negative first row ID", map[string]string{"first-row-id": "-1"}, "first-row-id"},
		{"no added rows", map[string]string{"added-rows": ""}, "added-rows"},
		{"negative added rows", map[string]string{"added-rows": "-1"}, "added-rows"},
		{"key ID without key metadata", map[string]string{"encrypted-by-id": `"k"`}, "without encrypted-key-metadata"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := editSnapshotJSON(t, v4SnapshotRequired, tc.edits)
			errs := map[string]string{}
			for name, parse := range snapshotMetadataParsers {
				_, err := parse(v4TableMetadata(4, snapshot))
				require.ErrorIs(t, err, ErrInvalidMetadata, name)
				require.ErrorContains(t, err, tc.want, name)
				errs[name] = err.Error()
			}
			assert.Equal(t, errs["eager"], errs["deferred"])
		})
	}

	t.Run("each root manifest field needs a root manifest", func(t *testing.T) {
		for field, value := range map[string]string{
			"root-size-in-bytes":     "1",
			"encrypted-key-metadata": `"a2V5"`,
			"encrypted-by-id":        `"k"`,
		} {
			var snapshot Snapshot
			err := json.Unmarshal([]byte(editSnapshotJSON(t, v3SnapshotInV4Table, map[string]string{field: value})), &snapshot)
			require.ErrorIs(t, err, ErrInvalidMetadata, field)
			require.ErrorContains(t, err, "no root-manifest", field)
		}
	})
}

func TestV4MetadataKeepsSnapshots(t *testing.T) {
	embedded := `{"snapshot-id": 5, "timestamp-ms": 1602638572000, "manifests": ["s3://bucket/m.avro"]}`
	data := v4TableMetadata(4, embedded, v3SnapshotInV4Table, v4SnapshotWithManifestList, v4SnapshotAllFields,
		editSnapshotJSON(t, v4SnapshotFromJava, map[string]string{"snapshot-id": "4"}))

	for name, parse := range snapshotMetadataParsers {
		t.Run(name, func(t *testing.T) {
			meta, err := parse(data)
			require.NoError(t, err)

			encoded, err := json.Marshal(meta)
			require.NoError(t, err)
			var got, want map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &got))
			require.NoError(t, json.Unmarshal(data, &want))
			assert.JSONEq(t, string(want["snapshots"]), string(got["snapshots"]))
		})
	}
}

func TestV4MetadataRejectsNegativeFirstRowIDOfOlderSnapshot(t *testing.T) {
	data := v4TableMetadata(4, editSnapshotJSON(t, v3SnapshotInV4Table, map[string]string{"first-row-id": "-1"}))
	for name, parse := range snapshotMetadataParsers {
		_, err := parse(data)
		require.ErrorIs(t, err, ErrInvalidMetadata, name)
		require.ErrorContains(t, err, "invalid first-row-id -1", name)
	}
}

func TestV4SnapshotRejectedBeforeV4(t *testing.T) {
	for shape, snapshotJSON := range map[string]string{
		"root manifest": v4SnapshotRequired,
		"manifest list": editSnapshotJSON(t, v4SnapshotWithManifestList, map[string]string{"snapshot-id": "2"}),
	} {
		var snapshot Snapshot
		require.NoError(t, json.Unmarshal([]byte(snapshotJSON), &snapshot))

		for version, base := range map[int]string{1: ExampleTableMetadataV1, 2: ExampleTableMetadataV2, 3: ExampleTableMetadataV3} {
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(base), &fields))
			fields["snapshots"] = json.RawMessage("[" + snapshotJSON + "]")
			fields["refs"] = json.RawMessage("{}")
			fields["current-snapshot-id"] = json.RawMessage("-1")
			delete(fields, "snapshot-log")
			data, err := json.Marshal(fields)
			require.NoError(t, err)

			want := fmt.Sprintf("snapshot 2 has v4 fields in a format version %d table", version)
			for name, parse := range snapshotMetadataParsers {
				t.Run(fmt.Sprintf("%s v%d %s", shape, version, name), func(t *testing.T) {
					_, err := parse(data)
					require.ErrorIs(t, err, ErrInvalidMetadata)
					require.ErrorContains(t, err, want)
				})
			}
			t.Run(fmt.Sprintf("%s v%d add snapshot", shape, version), func(t *testing.T) {
				builder := builderWithoutChanges(version)
				err := builder.AddSnapshot(&snapshot)
				require.ErrorIs(t, err, ErrInvalidMetadata)
				require.ErrorContains(t, err, want)
				require.Empty(t, builder.snapshotList)
			})
		}
	}
}

func TestV4SnapshotEqualsAndClone(t *testing.T) {
	var source Snapshot
	require.NoError(t, json.Unmarshal([]byte(v4SnapshotAllFields), &source))
	require.True(t, source.Equals(cloneSnapshot(source)))

	// Each edit goes through the clone's pointers and slices, so it also shows
	// that the clone shares none of them with the source.
	for name, edit := range map[string]func(*Snapshot){
		"root manifest": func(s *Snapshot) { s.v4.RootManifest = "other" },
		"root size":     func(s *Snapshot) { *s.v4.RootSizeInBytes++ },
		"key metadata":  func(s *Snapshot) { *s.v4.EncryptedKeyMetadata = "other" },
		"key ID":        func(s *Snapshot) { *s.v4.EncryptedByID = "other" },
		"validated":     func(s *Snapshot) { s.v4.ConstraintStatuses.Validated[0] = 9 },
		"valid":         func(s *Snapshot) { s.v4.ConstraintStatuses.Valid[0] = 9 },
		"invalid":       func(s *Snapshot) { s.v4.ConstraintStatuses.Invalid = []int{9} },
		"unvalidated":   func(s *Snapshot) { s.v4.ConstraintStatuses.Unvalidated[0] = 9 },
		"no root size":  func(s *Snapshot) { s.v4.RootSizeInBytes = nil },
		"no statuses":   func(s *Snapshot) { s.v4.ConstraintStatuses = nil },
	} {
		t.Run(name, func(t *testing.T) {
			clone := cloneSnapshot(source)
			edit(&clone)
			assert.False(t, source.Equals(clone))
			assert.False(t, clone.Equals(source))

			encoded, err := json.Marshal(source)
			require.NoError(t, err)
			assert.JSONEq(t, v4SnapshotAllFields, string(encoded))
		})
	}
}

func TestV4SnapshotManifestsNotImplemented(t *testing.T) {
	data := strings.Replace(string(v4TableMetadata(4, v3SnapshotInV4Table, v4SnapshotRequired)),
		`"current-snapshot-id": null`, `"current-snapshot-id": 2`, 1)

	// The deferred parser decodes the current snapshot eagerly.
	for name, parse := range snapshotMetadataParsers {
		t.Run(name, func(t *testing.T) {
			meta, err := parse([]byte(data))
			require.NoError(t, err)

			snapshot := meta.CurrentSnapshot()
			require.NotNil(t, snapshot)
			assert.Contains(t, snapshot.String(), "root_manifest=metadata/root-2.parquet")
			_, err = snapshot.Manifests(t.Context(), iceio.NewMemFS())
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)

			tbl := New(Identifier{"db", "v4"}, meta, "", testFSF(iceio.NewMemFS()), nil)
			_, err = tbl.Scan().PlanFiles(t.Context())
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
		})
	}
}
