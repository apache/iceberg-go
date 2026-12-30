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

package iceberg

import (
	"bytes"
	"encoding/json"
	"strconv"
	"testing"

	"github.com/apache/iceberg-go/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/avro/ocf"
)

const readerContentTestDataPath = "s3://bucket/namespace/table/data/00000-0-content.parquet"

// writeManifestWithMetadata encodes a single-entry manifest of an
// unpartitioned table with the entry schema of schemaVersion. The Avro file
// metadata holds the schema and partition spec keys plus exactly the keys in
// extra, so a test chooses whether "format-version" and "content" are present
// and what they say.
func writeManifestWithMetadata(t *testing.T, schemaVersion int, extra map[string]string) []byte {
	t.Helper()

	spec := NewPartitionSpec()
	builder, err := NewDataFileBuilder(spec, EntryContentData, readerContentTestDataPath, ParquetFile,
		nil, nil, nil, 100, 1024)
	require.NoError(t, err)

	snapshotID, seqNum := int64(42), int64(1)
	entry := &manifestEntry{
		EntryStatus: EntryStatusADDED,
		Snapshot:    &snapshotID,
		SeqNum:      &seqNum,
		FileSeqNum:  &seqNum,
		Data:        builder.Build(),
	}

	partitionSchema, err := partitionTypeToAvroSchema(spec.PartitionType(testSchema))
	require.NoError(t, err)
	entrySchema, err := internal.NewManifestEntrySchema(partitionSchema, schemaVersion)
	require.NoError(t, err)
	schemaJSON, err := json.Marshal(testSchema)
	require.NoError(t, err)

	metadata := map[string][]byte{
		"schema":            schemaJSON,
		"schema-id":         []byte(strconv.Itoa(testSchema.ID)),
		"partition-spec":    []byte("[]"),
		"partition-spec-id": []byte("0"),
	}
	for key, value := range extra {
		metadata[key] = []byte(value)
	}

	var buf bytes.Buffer
	wr, err := ocf.NewWriter(&buf, entrySchema,
		ocf.WithSchema(entrySchema.String()),
		ocf.WithMetadata(metadata))
	require.NoError(t, err)
	if schemaVersion == 1 {
		// A v1 entry has a required snapshot_id.
		require.NoError(t, wr.Encode(&fallbackManifestEntry{manifestEntry: *entry, Snapshot: snapshotID}))
	} else {
		require.NoError(t, wr.Encode(entry))
	}
	require.NoError(t, wr.Close())

	return buf.Bytes()
}

// listedManifest returns a manifest as a manifest list of listVersion records
// it, with the content the list gives for it.
func listedManifest(listVersion int, content ManifestContent) ManifestFile {
	file := &manifestFile{
		Path:    "s3://bucket/namespace/table/metadata/00000-content.avro",
		Content: content,
	}
	file.setVersion(listVersion)

	return file
}

// A v1 manifest has no "content" key: Java's ManifestWriter.V1Writer writes
// schema, partition-spec, partition-spec-id and format-version only, and the
// spec makes format-version optional for v1 as well. Both shapes are data
// manifests.
func TestNewManifestReaderV1WithoutContent(t *testing.T) {
	tests := []struct {
		name  string
		extra map[string]string
	}{
		{name: "format-version 1", extra: map[string]string{"format-version": "1"}},
		{name: "no format-version", extra: nil},
	}

	for _, tt := range tests {
		for _, listVersion := range []int{1, 2} {
			t.Run(tt.name+" in v"+strconv.Itoa(listVersion)+" list", func(t *testing.T) {
				data := writeManifestWithMetadata(t, 1, tt.extra)
				file := listedManifest(listVersion, ManifestContentData)

				reader, err := NewManifestReader(file, bytes.NewReader(data))
				require.NoError(t, err)
				assert.Equal(t, 1, reader.Version())
				assert.Equal(t, ManifestContentData, reader.ManifestContent())
				require.NoError(t, reader.Close())

				entries, err := ReadManifest(file, bytes.NewReader(data), false)
				require.NoError(t, err)
				require.Len(t, entries, 1)
				assert.Equal(t, EntryStatusADDED, entries[0].Status())
				assert.Equal(t, int64(42), entries[0].SnapshotID())
				assert.Equal(t, EntryContentData, entries[0].DataFile().ContentType())
				assert.Equal(t, readerContentTestDataPath, entries[0].DataFile().FilePath())
				assert.Equal(t, int64(100), entries[0].DataFile().Count())
			})
		}
	}
}

func TestNewManifestReaderRejectsBadContent(t *testing.T) {
	tests := []struct {
		name string
		// version is the format version of the entry schema and of the
		// manifest list.
		version     int
		extra       map[string]string
		listContent ManifestContent
		wantErr     string
	}{
		{
			name:        "v2 without content",
			extra:       map[string]string{"format-version": "2"},
			version:     2,
			listContent: ManifestContentData,
			wantErr:     "'content' metadata is missing and 'format-version' is 2",
		},
		{
			name:        "v3 without content",
			extra:       map[string]string{"format-version": "3"},
			version:     3,
			listContent: ManifestContentData,
			wantErr:     "'content' metadata is missing and 'format-version' is 3",
		},
		{
			name:        "unknown content",
			extra:       map[string]string{"format-version": "2", "content": "bogus"},
			version:     2,
			listContent: ManifestContentData,
			wantErr:     `'content' metadata is invalid, should be "data" or "deletes" but instead is "bogus"`,
		},
		{
			name:        "deletes manifest listed as data",
			extra:       map[string]string{"format-version": "2", "content": "deletes"},
			version:     2,
			listContent: ManifestContentData,
			wantErr:     `'content' metadata indicates "deletes", but entry from manifest list indicates "data"`,
		},
		{
			// A v1 manifest has no "content" and cannot hold delete files,
			// so it is never the delete manifest a list claims it to be.
			name:        "v1 manifest without content listed as deletes",
			version:     1,
			extra:       map[string]string{"format-version": "1"},
			listContent: ManifestContentDeletes,
			wantErr:     `'content' metadata indicates "data", but entry from manifest list indicates "deletes"`,
		},
		{
			name:        "data manifest listed as deletes",
			extra:       map[string]string{"format-version": "2", "content": "data"},
			version:     2,
			listContent: ManifestContentDeletes,
			wantErr:     `'content' metadata indicates "data", but entry from manifest list indicates "deletes"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := writeManifestWithMetadata(t, tt.version, tt.extra)

			_, err := NewManifestReader(listedManifest(max(tt.version, 2), tt.listContent), bytes.NewReader(data))
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// A manifest list may reference manifests older than itself, which is how a
// table is upgraded in place, but never newer ones.
func TestNewManifestReaderRejectsManifestNewerThanList(t *testing.T) {
	tests := []struct {
		name            string
		manifestVersion int
		listVersion     int
	}{
		{name: "v3 manifest in v2 list", manifestVersion: 3, listVersion: 2},
		{name: "v2 manifest in v1 list", manifestVersion: 2, listVersion: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := writeManifestWithMetadata(t, tt.manifestVersion, map[string]string{
				"format-version": strconv.Itoa(tt.manifestVersion),
				"content":        "data",
			})

			_, err := NewManifestReader(listedManifest(tt.listVersion, ManifestContentData), bytes.NewReader(data))
			require.ErrorContains(t, err, "indicates version "+strconv.Itoa(tt.manifestVersion)+
				", which is newer than the v"+strconv.Itoa(tt.listVersion)+" manifest list referencing it")
		})
	}
}

func TestNewManifestReaderRejectsNonNumericFormatVersion(t *testing.T) {
	data := writeManifestWithMetadata(t, 2, map[string]string{"format-version": "two", "content": "data"})

	_, err := NewManifestReader(listedManifest(2, ManifestContentData), bytes.NewReader(data))
	require.ErrorContains(t, err, "'format-version' metadata is invalid")
}
