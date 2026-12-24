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
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
)

// dvMockDataFile extends mockDataFile with the DV-specific fields
// (referenced data file, content offset/size) needed by scan planning tests.
type dvMockDataFile struct {
	mockDataFile
	referencedDataFile *string
	contentOffset      *int64
	contentSizeInBytes *int64
}

func (d *dvMockDataFile) ReferencedDataFile() *string { return d.referencedDataFile }
func (d *dvMockDataFile) ContentOffset() *int64       { return d.contentOffset }
func (d *dvMockDataFile) ContentSizeInBytes() *int64  { return d.contentSizeInBytes }

func TestIsDeletionVector(t *testing.T) {
	tests := []struct {
		name     string
		df       iceberg.DataFile
		expected bool
	}{
		{
			name: "regular data file",
			df: &mockDataFile{
				path:        "s3://bucket/data/file.parquet",
				contentType: iceberg.EntryContentData,
			},
			expected: false,
		},
		{
			name: "regular position delete file",
			df: &mockDataFile{
				path:        "s3://bucket/data/pos-del.parquet",
				contentType: iceberg.EntryContentPosDeletes,
			},
			expected: false,
		},
		{
			name: "deletion vector",
			df: &dvMockDataFile{
				mockDataFile: mockDataFile{
					path:        "s3://bucket/data/dv.puffin",
					contentType: iceberg.EntryContentPosDeletes,
					format:      iceberg.PuffinFile,
				},
				referencedDataFile: new("s3://bucket/data/file.parquet"),
				contentOffset:      new(int64(100)),
				contentSizeInBytes: new(int64(256)),
			},
			expected: true,
		},
		{
			name: "equality delete file (never a DV)",
			df: &mockDataFile{
				path:        "s3://bucket/data/eq-del.parquet",
				contentType: iceberg.EntryContentEqDeletes,
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, IsDeletionVector(tt.df))
		})
	}
}

func TestManifestEntries_DVClassification(t *testing.T) {
	snapshotID := int64(1)

	// Data entry
	dataFile := &mockDataFile{
		path:        "s3://bucket/data/data-001.parquet",
		contentType: iceberg.EntryContentData,
	}

	// Regular position delete entry
	posDelFile := &mockDataFile{
		path:        "s3://bucket/data/pos-del-001.parquet",
		contentType: iceberg.EntryContentPosDeletes,
	}

	// DV entry
	dvFile := &dvMockDataFile{
		mockDataFile: mockDataFile{
			path:        "s3://bucket/data/dv-001.puffin",
			contentType: iceberg.EntryContentPosDeletes,
			format:      iceberg.PuffinFile,
		},
		referencedDataFile: new("s3://bucket/data/data-001.parquet"),
		contentOffset:      new(int64(0)),
		contentSizeInBytes: new(int64(128)),
	}

	// Equality delete entry
	eqDelFile := &mockDataFile{
		path:        "s3://bucket/data/eq-del-001.parquet",
		contentType: iceberg.EntryContentEqDeletes,
	}

	entries := newManifestEntries()
	assert.NoError(t, entries.merge([]iceberg.ManifestEntry{
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, dataFile),
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, posDelFile),
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, dvFile),
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, eqDelFile),
	}))

	assert.Len(t, entries.dataEntries, 1)
	assert.Len(t, entries.positionalDeleteEntries, 1)
	assert.Len(t, entries.dvEntries, 1)
	assert.Len(t, entries.equalityDeleteEntries, 1)
}

func TestManifestEntries_MergeRejectsUnknownContent(t *testing.T) {
	snapshotID := int64(1)
	validEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
		path:        "s3://bucket/data/data-001.parquet",
		contentType: iceberg.EntryContentData,
	})
	invalidEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
		path:        "s3://bucket/data/unknown.bin",
		contentType: iceberg.ManifestEntryContent(99),
	})
	entryAfterInvalid := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
		path:        "s3://bucket/data/data-002.parquet",
		contentType: iceberg.EntryContentData,
	})

	entries := newManifestEntries()
	err := entries.merge([]iceberg.ManifestEntry{validEntry, invalidEntry, entryAfterInvalid})

	assert.ErrorIs(t, err, ErrInvalidMetadata)
	assert.ErrorContains(t, err, "unknown DataFileContent type")
	assert.Equal(t, []iceberg.ManifestEntry{validEntry}, entries.dataEntries)
}

func TestManifestEntries_MergeRejectsUnknownContentAfterMixedEntries(t *testing.T) {
	snapshotID := int64(1)
	dataEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
		path:        "s3://bucket/data/data-001.parquet",
		contentType: iceberg.EntryContentData,
	})
	positionalDeleteEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
		path:        "s3://bucket/data/pos-delete-001.parquet",
		contentType: iceberg.EntryContentPosDeletes,
	})
	invalidEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
		path:        "s3://bucket/data/unknown.bin",
		contentType: iceberg.ManifestEntryContent(99),
	})
	entryAfterInvalid := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
		path:        "s3://bucket/data/data-002.parquet",
		contentType: iceberg.EntryContentData,
	})

	entries := newManifestEntries()
	err := entries.merge([]iceberg.ManifestEntry{
		dataEntry,
		positionalDeleteEntry,
		invalidEntry,
		entryAfterInvalid,
	})

	assert.ErrorIs(t, err, ErrInvalidMetadata)
	assert.ErrorContains(t, err, "unknown DataFileContent type")
	assert.Equal(t, []iceberg.ManifestEntry{dataEntry}, entries.dataEntries)
	assert.Equal(t, []iceberg.ManifestEntry{positionalDeleteEntry}, entries.positionalDeleteEntries)
	assert.Empty(t, entries.equalityDeleteEntries)
	assert.Empty(t, entries.dvEntries)
}

func TestManifestEntries_ConcurrentMerge(t *testing.T) {
	snapshotID := int64(1)
	batch := []iceberg.ManifestEntry{
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
			path:        "s3://bucket/data/data-001.parquet",
			contentType: iceberg.EntryContentData,
		}),
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
			path:        "s3://bucket/data/pos-del-001.parquet",
			contentType: iceberg.EntryContentPosDeletes,
		}),
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &mockDataFile{
			path:        "s3://bucket/data/eq-del-001.parquet",
			contentType: iceberg.EntryContentEqDeletes,
		}),
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, &dvMockDataFile{
			mockDataFile: mockDataFile{
				path:        "s3://bucket/data/dv-001.puffin",
				contentType: iceberg.EntryContentPosDeletes,
				format:      iceberg.PuffinFile,
			},
			referencedDataFile: new("s3://bucket/data/data-001.parquet"),
			contentOffset:      new(int64(0)),
			contentSizeInBytes: new(int64(128)),
		}),
	}

	const manifestCount = 64
	entries := newManifestEntries()
	var wg sync.WaitGroup
	for range manifestCount {
		wg.Go(func() {
			assert.NoError(t, entries.merge(batch))
		})
	}
	wg.Wait()

	assert.Len(t, entries.dataEntries, manifestCount)
	assert.Len(t, entries.positionalDeleteEntries, manifestCount)
	assert.Len(t, entries.equalityDeleteEntries, manifestCount)
	assert.Len(t, entries.dvEntries, manifestCount)
}

func TestDVMatchingToDataFiles(t *testing.T) {
	dataFilePath := "s3://bucket/data/data-001.parquet"
	otherDataFilePath := "s3://bucket/data/data-002.parquet"

	dvForData1 := &dvMockDataFile{
		mockDataFile: mockDataFile{
			path:        "s3://bucket/data/dv-001.puffin",
			contentType: iceberg.EntryContentPosDeletes,
		},
		referencedDataFile: new(dataFilePath),
		contentOffset:      new(int64(0)),
		contentSizeInBytes: new(int64(128)),
	}

	dvForData2 := &dvMockDataFile{
		mockDataFile: mockDataFile{
			path:        "s3://bucket/data/dv-002.puffin",
			contentType: iceberg.EntryContentPosDeletes,
		},
		referencedDataFile: new(otherDataFilePath),
		contentOffset:      new(int64(0)),
		contentSizeInBytes: new(int64(64)),
	}

	snapshotID := int64(1)
	seqNum := int64(1)
	dvEntries := []iceberg.ManifestEntry{
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil, dvForData1),
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil, dvForData2),
	}

	dvIndex, err := buildDVIndex(dvEntries)
	assert.NoError(t, err)
	assert.Len(t, dvIndex, 2)

	// Match DVs against data-001 — should only get dv-001
	dataEntry1 := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil,
		&mockDataFile{path: dataFilePath, contentType: iceberg.EntryContentData})
	var visitedSpecIDs []int
	matched, err := matchDVToData(dataEntry1, dvIndex, func(id int) (*iceberg.PartitionSpec, error) {
		visitedSpecIDs = append(visitedSpecIDs, id)

		return iceberg.UnpartitionedSpec, nil
	}, nil)
	assert.NoError(t, err)
	assert.Equal(t, []int{int(dataEntry1.DataFile().SpecID())}, visitedSpecIDs)
	assert.Len(t, matched, 1)
	assert.Equal(t, dvForData1.path, matched[0].FilePath())

	// Match DVs against data-002 — should only get dv-002
	dataEntry2 := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil,
		&mockDataFile{path: otherDataFilePath, contentType: iceberg.EntryContentData})
	matched2, err := matchDVToData(dataEntry2, dvIndex, nil, nil)
	assert.NoError(t, err)
	assert.Len(t, matched2, 1)
	assert.Equal(t, dvForData2.path, matched2[0].FilePath())
}

func TestDVMatchingNoMatch(t *testing.T) {
	snapshotID := int64(1)
	seqNum := int64(1)

	dvFile := &dvMockDataFile{
		mockDataFile: mockDataFile{
			path:        "s3://bucket/data/dv-001.puffin",
			contentType: iceberg.EntryContentPosDeletes,
		},
		referencedDataFile: new("s3://bucket/data/data-999.parquet"),
		contentOffset:      new(int64(0)),
		contentSizeInBytes: new(int64(128)),
	}

	dvEntries := []iceberg.ManifestEntry{
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil, dvFile),
	}

	dvIndex, err := buildDVIndex(dvEntries)
	assert.NoError(t, err)

	dataEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil,
		&mockDataFile{path: "s3://bucket/data/data-001.parquet", contentType: iceberg.EntryContentData})
	matched, err := matchDVToData(dataEntry, dvIndex, func(id int) (*iceberg.PartitionSpec, error) {
		t.Fatalf("partition spec %d was looked up without a matching deletion vector", id)

		return nil, nil
	}, nil)
	assert.NoError(t, err)
	assert.Empty(t, matched)
}

func TestMatchDVToDataValidatesPartition(t *testing.T) {
	const dataPath = "s3://bucket/data/partitioned.parquet"
	snapshotID, dvSeq := int64(1), int64(5)

	tests := []struct {
		name          string
		dataSpecID    int32
		dvSpecID      int32
		dataPartition map[int]any
		dvPartition   map[int]any
		dataSeq       int64
		wantError     bool
	}{
		{
			name:          "matching partition",
			dataPartition: map[int]any{1000: int32(4)},
			dvPartition:   map[int]any{1000: int32(4)},
			dataSeq:       4,
		},
		{
			name:          "matching promoted int to long",
			dataPartition: map[int]any{1000: int32(42)},
			dvPartition:   map[int]any{1000: int64(42)},
			dataSeq:       4,
		},
		{
			name:          "matching temporal representation",
			dataPartition: map[int]any{1000: iceberg.Date(-1)},
			dvPartition:   map[int]any{1000: int32(-1)},
			dataSeq:       4,
		},
		{
			name:          "matching binary values",
			dataPartition: map[int]any{1000: []byte{0, ';', 0xff}},
			dvPartition:   map[int]any{1000: []byte{0, ';', 0xff}},
			dataSeq:       4,
		},
		{
			name:          "binary must not match text",
			dataPartition: map[int]any{1000: []byte("same")},
			dvPartition:   map[int]any{1000: "same"},
			dataSeq:       4,
			wantError:     true,
		},
		{
			name:          "null must not match literal nil",
			dataPartition: map[int]any{1000: nil},
			dvPartition:   map[int]any{1000: "<nil>"},
			dataSeq:       4,
			wantError:     true,
		},
		{
			name:          "different partition values",
			dataPartition: map[int]any{1000: int32(4)},
			dvPartition:   map[int]any{1000: int32(5)},
			dataSeq:       4,
			wantError:     true,
		},
		{
			name:          "different field IDs with the same value",
			dataPartition: map[int]any{1000: int32(4)},
			dvPartition:   map[int]any{1001: int32(4)},
			dataSeq:       4,
			wantError:     true,
		},
		{
			name:          "matching null partition values",
			dataPartition: map[int]any{1000: nil},
			dvPartition:   map[int]any{1000: nil},
			dataSeq:       4,
		},
		{
			name:          "missing null partition field",
			dataPartition: map[int]any{1000: nil},
			dataSeq:       4,
			wantError:     true,
		},
		{
			name:      "different spec IDs",
			dvSpecID:  1,
			dataSeq:   4,
			wantError: true,
		},
		{
			name:          "inapplicable older DV",
			dataPartition: map[int]any{1000: int32(4)},
			dvPartition:   map[int]any{1000: int32(5)},
			dataSeq:       6,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dv := &dvMockDataFile{
				mockDataFile: mockDataFile{
					path:        "s3://bucket/data/dv.puffin",
					contentType: iceberg.EntryContentPosDeletes,
					specid:      tt.dvSpecID,
					partition:   tt.dvPartition,
				},
				referencedDataFile: new(dataPath),
				contentOffset:      new(int64(0)),
				contentSizeInBytes: new(int64(128)),
			}
			data := &mockDataFile{
				path:        dataPath,
				contentType: iceberg.EntryContentData,
				specid:      tt.dataSpecID,
				partition:   tt.dataPartition,
			}
			dvEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &dvSeq, nil, dv)
			dataEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &tt.dataSeq, nil, data)
			dvIndex, err := buildDVIndex([]iceberg.ManifestEntry{dvEntry})
			assert.NoError(t, err)

			matched, err := matchDVToData(dataEntry, dvIndex, nil, nil)
			if tt.wantError {
				assert.ErrorIs(t, err, ErrInvalidMetadata)
				assert.Empty(t, matched)
				// File scan task construction must fail before any DV is applied.
				_, taskErr := fileScanTaskForDataEntry(dataEntry, nil, dvIndex, nil, nil, nil)
				assert.ErrorIs(t, taskErr, ErrInvalidMetadata)
			} else {
				assert.NoError(t, err)
				if tt.dataSeq <= dvSeq {
					assert.Equal(t, []iceberg.DataFile{dv}, matched)
				} else {
					assert.Empty(t, matched)
				}
			}
		})
	}
}

func TestBuildDVIndex_RejectsMultipleDVsPerDataFile(t *testing.T) {
	dataFilePath := "s3://bucket/data/data-001.parquet"
	snapshotID := int64(1)
	seqNum := int64(1)

	dv1 := &dvMockDataFile{
		mockDataFile: mockDataFile{
			path:        "s3://bucket/data/dv-001.puffin",
			contentType: iceberg.EntryContentPosDeletes,
		},
		referencedDataFile: new(dataFilePath),
		contentOffset:      new(int64(0)),
		contentSizeInBytes: new(int64(128)),
	}

	dv2 := &dvMockDataFile{
		mockDataFile: mockDataFile{
			path:        "s3://bucket/data/dv-002.puffin",
			contentType: iceberg.EntryContentPosDeletes,
		},
		referencedDataFile: new(dataFilePath),
		contentOffset:      new(int64(256)),
		contentSizeInBytes: new(int64(64)),
	}

	dvEntries := []iceberg.ManifestEntry{
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil, dv1),
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil, dv2),
	}

	_, err := buildDVIndex(dvEntries)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "can't index multiple deletion vectors")
	assert.Contains(t, err.Error(), dataFilePath)
}

// A v3 deletion vector must name its data file. Ignoring a malformed DV
// would let scans return rows that the vector was meant to delete.
func TestBuildDVIndexRejectsMissingReferencedDataFile(t *testing.T) {
	snapshotID, seqNum := int64(1), int64(1)
	const dvPath = "s3://bucket/data/dv.puffin"

	for _, tt := range []struct {
		name string
		ref  *string
	}{
		{name: "nil", ref: nil},
		{name: "empty", ref: new("")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dvFile := &dvMockDataFile{
				mockDataFile: mockDataFile{
					path:        dvPath,
					contentType: iceberg.EntryContentPosDeletes,
					format:      iceberg.PuffinFile,
				},
				referencedDataFile: tt.ref,
			}
			entries := []iceberg.ManifestEntry{
				iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil, dvFile),
			}

			index, err := buildDVIndex(entries)
			assert.ErrorIs(t, err, ErrInvalidMetadata)
			assert.ErrorContains(t, err, "referenced_data_file")
			assert.ErrorContains(t, err, dvPath)
			assert.Nil(t, index)
		})
	}
}

func TestMatchDVToData_SequenceNumberGuard(t *testing.T) {
	dataFilePath := "s3://bucket/data/data-001.parquet"
	snapshotID := int64(1)

	dvFile := &dvMockDataFile{
		mockDataFile: mockDataFile{
			path:        "s3://bucket/data/dv-001.puffin",
			contentType: iceberg.EntryContentPosDeletes,
		},
		referencedDataFile: new(dataFilePath),
		contentOffset:      new(int64(0)),
		contentSizeInBytes: new(int64(128)),
	}

	dvSeqNum := int64(5)
	dvEntries := []iceberg.ManifestEntry{
		iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &dvSeqNum, nil, dvFile),
	}

	dvIndex, err := buildDVIndex(dvEntries)
	assert.NoError(t, err)

	tests := []struct {
		name       string
		dataSeqNum int64
		expectDV   bool
	}{
		{"data seq < DV seq — DV applies", 3, true},
		{"data seq == DV seq — DV applies", 5, true},
		{"data seq > DV seq — DV skipped", 7, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seqNum := tt.dataSeqNum
			dataEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, &seqNum, nil,
				&mockDataFile{path: dataFilePath, contentType: iceberg.EntryContentData})
			matched, err := matchDVToData(dataEntry, dvIndex, nil, nil)
			assert.NoError(t, err)
			if tt.expectDV {
				assert.Len(t, matched, 1)
				assert.Equal(t, dvFile.path, matched[0].FilePath())
			} else {
				assert.Empty(t, matched)
			}
		})
	}
}

func TestMatchDVToData_LooksUpSpecOnlyForApplicableVectors(t *testing.T) {
	const dataPath = "s3://bucket/data/data-001.parquet"
	dataFile := &mockDataFile{path: dataPath, contentType: iceberg.EntryContentData}
	dvFile := &mockDataFile{path: "s3://bucket/data/dv-001.puffin", contentType: iceberg.EntryContentPosDeletes}

	for _, tt := range []struct {
		name    string
		dataSeq int64
		dvSeq   *int64
		lookup  bool
	}{
		{"older DV", 7, new(int64(5)), false},
		{"same sequence", 5, new(int64(5)), true},
		{"newer DV", 3, new(int64(5)), true},
		{"unset DV sequence", 7, nil, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dataEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, nil, &tt.dataSeq, nil, dataFile)
			dvEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, nil, tt.dvSeq, nil, dvFile)
			called := false
			lookup := func(int) (*iceberg.PartitionSpec, error) {
				called = true

				return nil, ErrPartitionSpecNotFound
			}
			matched, err := matchDVToData(dataEntry, map[string]iceberg.ManifestEntry{dataPath: dvEntry}, lookup, nil)
			assert.Equal(t, tt.lookup, called)
			assert.Empty(t, matched)
			if tt.lookup {
				assert.ErrorIs(t, err, ErrPartitionSpecNotFound)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestMatchDVToData_NilDVSequenceNumber covers indeterminate sequence
// numbers, for which ManifestEntry.SequenceNum reports the -1 sentinel. An
// unset sequence number on either side must be treated as "applies": before
// the guard, a real (>= 0) data sequence number compared against an unset
// DV sequence (-1) was always false, silently dropping the DV and
// resurfacing deleted rows. A known sequence of 0 is a real value, not
// "unset", so the < 0 guard must stay tight.
func TestMatchDVToData_NilDVSequenceNumber(t *testing.T) {
	dataFilePath := "s3://bucket/data/data-001.parquet"
	snapshotID := int64(1)

	tests := []struct {
		name     string
		dvSeq    *int64 // nil → unset, SequenceNum reports -1
		dataSeq  *int64 // nil → unset
		expectDV bool
	}{
		{"unset DV seq, real data seq — applies (regression)", nil, new(int64(7)), true},
		{"unset DV seq and unset data seq — applies", nil, nil, true},
		{"known DV seq 0, newer data — skipped (guard stays tight)", new(int64(0)), new(int64(5)), false},
		{"known DV seq 0, same data seq 0 — applies", new(int64(0)), new(int64(0)), true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dvFile := &dvMockDataFile{
				mockDataFile: mockDataFile{
					path:        "s3://bucket/data/dv-001.puffin",
					contentType: iceberg.EntryContentPosDeletes,
				},
				referencedDataFile: new(dataFilePath),
				contentOffset:      new(int64(0)),
				contentSizeInBytes: new(int64(128)),
			}
			dvEntries := []iceberg.ManifestEntry{
				iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, tt.dvSeq, nil, dvFile),
			}
			dvIndex, err := buildDVIndex(dvEntries)
			assert.NoError(t, err)

			dataEntry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, tt.dataSeq, nil,
				&mockDataFile{path: dataFilePath, contentType: iceberg.EntryContentData})

			matched, err := matchDVToData(dataEntry, dvIndex, nil, nil)
			assert.NoError(t, err)
			if tt.expectDV {
				assert.Len(t, matched, 1)
				assert.Equal(t, dvFile.path, matched[0].FilePath())
			} else {
				assert.Empty(t, matched)
			}
		})
	}
}

func TestFileScanTask_DeletionVectorFilesField(t *testing.T) {
	dataFile := &mockDataFile{
		path:        "s3://bucket/data/data-001.parquet",
		contentType: iceberg.EntryContentData,
		filesize:    1024,
	}

	dvFile := &dvMockDataFile{
		mockDataFile: mockDataFile{
			path:        "s3://bucket/data/dv-001.puffin",
			contentType: iceberg.EntryContentPosDeletes,
			format:      iceberg.PuffinFile,
		},
		referencedDataFile: new("s3://bucket/data/data-001.parquet"),
		contentOffset:      new(int64(0)),
		contentSizeInBytes: new(int64(128)),
	}

	task := FileScanTask{
		File:                dataFile,
		DeletionVectorFiles: []iceberg.DataFile{dvFile},
		Start:               0,
		Length:              1024,
	}

	assert.Equal(t, dataFile, task.File)
	assert.Len(t, task.DeletionVectorFiles, 1)
	assert.Equal(t, dvFile, task.DeletionVectorFiles[0])
	assert.NotNil(t, task.DeletionVectorFiles[0].ReferencedDataFile())
	assert.Equal(t, "s3://bucket/data/data-001.parquet", *task.DeletionVectorFiles[0].ReferencedDataFile())
	assert.Empty(t, task.DeleteFiles)
	assert.Empty(t, task.EqualityDeleteFiles)
}
