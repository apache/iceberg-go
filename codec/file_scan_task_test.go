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

package codec_test

import (
	"math"
	"strconv"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/codec"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestEncodeDecodeFileScanTaskRoundTrip(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		t.Run("v"+strconv.Itoa(version), func(t *testing.T) {
			spec, schema, original := fullyPopulatedFileScanTask(t, version)
			snapshotID := int64(9192388479229)
			original.PlanningSnapshotID = &snapshotID

			bytes, err := codec.EncodeCompactionFileScanTask(original, spec, schema, version)
			require.NoError(t, err)
			require.NotEmpty(t, bytes)

			decoded, err := codec.DecodeFileScanTask(bytes, spec, schema, version)
			require.NoError(t, err)

			require.Equal(t, original.File.FilePath(), decoded.File.FilePath())
			require.Equal(t, original.File.Count(), decoded.File.Count())
			require.Equal(t, original.File.Partition(), decoded.File.Partition())

			require.Len(t, decoded.DeleteFiles, len(original.DeleteFiles))
			for i := range original.DeleteFiles {
				require.Equal(t, original.DeleteFiles[i].FilePath(), decoded.DeleteFiles[i].FilePath())
			}
			require.Len(t, decoded.EqualityDeleteFiles, len(original.EqualityDeleteFiles))
			for i := range original.EqualityDeleteFiles {
				require.Equal(t, original.EqualityDeleteFiles[i].FilePath(), decoded.EqualityDeleteFiles[i].FilePath())
			}
			require.Len(t, decoded.DeletionVectorFiles, len(original.DeletionVectorFiles))
			for i := range original.DeletionVectorFiles {
				require.Equal(t, original.DeletionVectorFiles[i].FilePath(), decoded.DeletionVectorFiles[i].FilePath(),
					"DV file path must round-trip")
				require.Equal(t, original.DeletionVectorFiles[i].ReferencedDataFile(), decoded.DeletionVectorFiles[i].ReferencedDataFile(),
					"DV file must remember the data file it deletes from")
				require.Equal(t, original.DeletionVectorFiles[i].ContentOffset(), decoded.DeletionVectorFiles[i].ContentOffset(),
					"DV file content offset (puffin blob offset) must round-trip")
				require.Equal(t, original.DeletionVectorFiles[i].ContentSizeInBytes(), decoded.DeletionVectorFiles[i].ContentSizeInBytes(),
					"DV file content size must round-trip")
				require.Equal(t, original.DeletionVectorFiles[i].FileFormat(), decoded.DeletionVectorFiles[i].FileFormat(),
					"DV file format must round-trip")
			}

			require.Equal(t, original.Start, decoded.Start)
			require.Equal(t, original.Length, decoded.Length)
			require.Equal(t, original.FirstRowID, decoded.FirstRowID)
			require.Equal(t, original.DataSequenceNumber, decoded.DataSequenceNumber)
			require.Equal(t, original.PlanningSnapshotID, decoded.PlanningSnapshotID)
			require.NotNil(t, decoded.Residual)
			require.True(t, decoded.Residual.Equals(original.Residual))
		})
	}
}

func TestEncodeFileScanTaskPreservesLegacyWireFormat(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		t.Run("v"+strconv.Itoa(version), func(t *testing.T) {
			spec, schema, task := fullyPopulatedFileScanTask(t, version)
			for _, withResidual := range []bool{true, false} {
				if !withResidual {
					task.Residual = nil
				}
				task.PlanningSnapshotID = nil
				legacy, err := codec.EncodeFileScanTask(task, spec, schema, version)
				require.NoError(t, err)

				snapshotID := int64(123456)
				task.PlanningSnapshotID = &snapshotID
				encoded, err := codec.EncodeFileScanTask(task, spec, schema, version)
				require.NoError(t, err)
				require.Equal(t, legacy, encoded)
				require.Equal(t, &snapshotID, task.PlanningSnapshotID)

				decoded, err := codec.DecodeFileScanTask(encoded, spec, schema, version)
				require.NoError(t, err)
				require.Nil(t, decoded.PlanningSnapshotID)
			}
		})
	}
}

func TestEncodeCompactionFileScanTaskRequiresSnapshot(t *testing.T) {
	spec, schema, task := fullyPopulatedFileScanTask(t, 2)
	encoded, err := codec.EncodeCompactionFileScanTask(task, spec, schema, 2)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "missing planning snapshot ID")
	require.Nil(t, encoded)
}

func TestEncodeFileScanTaskRejectsMismatchedDeleteFileSpec(t *testing.T) {
	schema := iceberg.NewSchema(123,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
	)
	specMain := iceberg.NewPartitionSpecID(7,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_part", Transform: iceberg.IdentityTransform{}},
	)
	specOther := iceberg.NewPartitionSpecID(99,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_part", Transform: iceberg.IdentityTransform{}},
	)

	mainFile := newScanTaskDataFile(t, specMain, "s3://bucket/main.parquet",
		iceberg.EntryContentData, iceberg.ParquetFile, "", 2)
	mismatchedDelete := newScanTaskDataFile(t, specOther, "s3://bucket/del.parquet",
		iceberg.EntryContentPosDeletes, iceberg.ParquetFile, "", 2)

	task := table.FileScanTask{
		File:        mainFile,
		DeleteFiles: []iceberg.DataFile{mismatchedDelete},
	}
	_, err := codec.EncodeFileScanTask(task, specMain, schema, 2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "codec: EncodeFileScanTask:",
		"propagated error must carry the codec function marker")
	require.Contains(t, err.Error(), "spec id",
		"error must call out the spec-id mismatch")
	require.Contains(t, err.Error(), "data file spec id 99",
		"error must include the offending delete file's spec id")
	require.Contains(t, err.Error(), "codec spec id 7",
		"error must include the codec's spec id")
}

func TestEncodeFileScanTaskRejectsMismatchedPrimaryDataFileSpec(t *testing.T) {
	schema := iceberg.NewSchema(123,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
	)
	specMain := iceberg.NewPartitionSpecID(7,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_part", Transform: iceberg.IdentityTransform{}},
	)
	specOther := iceberg.NewPartitionSpecID(99,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_part", Transform: iceberg.IdentityTransform{}},
	)

	// Primary data file written under a different spec than the codec spec.
	// Without the guard, EncodeDataFile would encode its partition data against
	// the wrong spec and silently return a corrupt blob.
	mismatchedMain := newScanTaskDataFile(t, specOther, "s3://bucket/main.parquet",
		iceberg.EntryContentData, iceberg.ParquetFile, "", 2)

	task := table.FileScanTask{File: mismatchedMain}
	_, err := codec.EncodeFileScanTask(task, specMain, schema, 2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "codec: EncodeFileScanTask:",
		"error must carry the codec function marker")
	require.Contains(t, err.Error(), "spec id",
		"error must call out the spec-id mismatch")
	require.Contains(t, err.Error(), "data file spec id 99",
		"error must include the offending data file's spec id")
	require.Contains(t, err.Error(), "codec spec id 7",
		"error must include the codec's spec id")
}

func TestEncodeFileScanTaskRejectsNilDataFiles(t *testing.T) {
	spec, schema, task := fullyPopulatedFileScanTask(t, 2)
	tests := []struct {
		name   string
		update func(*table.FileScanTask)
		part   string
	}{
		{"primary file", func(task *table.FileScanTask) { task.File = nil }, "data file is nil"},
		{"delete file", func(task *table.FileScanTask) { task.DeleteFiles = []iceberg.DataFile{nil} }, "delete files: entry 0"},
		{"equality delete file", func(task *table.FileScanTask) { task.EqualityDeleteFiles = []iceberg.DataFile{nil} }, "equality delete files: entry 0"},
		{"deletion vector file", func(task *table.FileScanTask) { task.DeletionVectorFiles = []iceberg.DataFile{nil} }, "deletion vector files: entry 0"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := task
			tt.update(&task)
			_, err := codec.EncodeFileScanTask(task, spec, schema, 2)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, tt.part)
		})
	}
}

func TestEncodeFileScanTaskRejectsTypedNilDataFiles(t *testing.T) {
	spec, schema, task := fullyPopulatedFileScanTask(t, 3)
	var typedNil *stubDataFile
	tests := []struct {
		name   string
		update func(*table.FileScanTask)
		part   string
	}{
		{"primary file", func(task *table.FileScanTask) { task.File = typedNil }, "data file is nil"},
		{"delete file", func(task *table.FileScanTask) { task.DeleteFiles = []iceberg.DataFile{typedNil} }, "delete files: entry 0"},
		{"equality delete file", func(task *table.FileScanTask) { task.EqualityDeleteFiles = []iceberg.DataFile{typedNil} }, "equality delete files: entry 0"},
		{"deletion vector file", func(task *table.FileScanTask) { task.DeletionVectorFiles = []iceberg.DataFile{typedNil} }, "deletion vector files: entry 0"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := task
			tt.update(&task)
			_, err := codec.EncodeFileScanTask(task, spec, schema, 3)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, tt.part)
		})
	}
}

func TestDecodeFileScanTaskErrorCarriesMarker(t *testing.T) {
	schema := iceberg.NewSchema(123,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
	)
	spec := iceberg.NewPartitionSpecID(7,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_part", Transform: iceberg.IdentityTransform{}},
	)

	_, err := codec.DecodeFileScanTask([]byte("not a valid envelope"), spec, schema, 2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "codec: DecodeFileScanTask:",
		"decode error must carry the codec function marker")
}

func TestEncodeFileScanTaskEmptyDeleteLists(t *testing.T) {
	spec, schema, task := fullyPopulatedFileScanTask(t, 2)
	task.DeleteFiles = nil
	task.EqualityDeleteFiles = nil
	task.DeletionVectorFiles = nil
	task.Residual = nil

	bytes, err := codec.EncodeFileScanTask(task, spec, schema, 2)
	require.NoError(t, err)

	decoded, err := codec.DecodeFileScanTask(bytes, spec, schema, 2)
	require.NoError(t, err)
	require.Empty(t, decoded.DeleteFiles)
	require.Empty(t, decoded.EqualityDeleteFiles)
	require.Empty(t, decoded.DeletionVectorFiles)
	require.Nil(t, decoded.Residual)
	require.Nil(t, decoded.PlanningSnapshotID)
}

func TestDecodeFileScanTaskRejectsTruncatedPlanningSnapshot(t *testing.T) {
	spec, schema, task := fullyPopulatedFileScanTask(t, 2)
	task.Residual = nil
	snapshotID := int64(123456)
	task.PlanningSnapshotID = &snapshotID

	encoded, err := codec.EncodeCompactionFileScanTask(task, spec, schema, 2)
	require.NoError(t, err)
	decoded, err := codec.DecodeFileScanTask(encoded, spec, schema, 2)
	require.NoError(t, err)
	require.Equal(t, task.PlanningSnapshotID, decoded.PlanningSnapshotID)
	require.Nil(t, decoded.Residual)

	_, err = codec.DecodeFileScanTask(encoded[:len(encoded)-1], spec, schema, 2)
	require.ErrorContains(t, err, "invalid planning snapshot ID")
}

func TestEncodeFileScanTaskTimestampResidualUsesSchema(t *testing.T) {
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "event_time", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	)
	spec := *iceberg.UnpartitionedSpec
	builder, err := iceberg.NewDataFileBuilder(
		spec,
		iceberg.EntryContentData,
		"s3://bucket/data.parquet",
		iceberg.ParquetFile,
		nil,
		nil,
		nil,
		10,
		100,
	)
	require.NoError(t, err)
	task := table.FileScanTask{
		File:     builder.Build(),
		Length:   100,
		Residual: iceberg.EqualTo(iceberg.Reference("event_time"), iceberg.Timestamp(1_700_000_000_000_000)),
	}

	encoded, err := codec.EncodeFileScanTask(task, spec, schema, 2)
	require.NoError(t, err)
	decoded, err := codec.DecodeFileScanTask(encoded, spec, schema, 2)
	require.NoError(t, err)
	require.NotNil(t, decoded.Residual)
	require.True(t, decoded.Residual.Equals(task.Residual))
}

func TestEncodeFileScanTaskRejectsNegativeScanRanges(t *testing.T) {
	spec, _, task := fullyPopulatedFileScanTask(t, 2)

	t.Run("start", func(t *testing.T) {
		task.Start = -1
		_, err := codec.EncodeFileScanTask(task, spec, nil, 2)
		require.Error(t, err)
		require.Contains(t, err.Error(), "codec: EncodeFileScanTask:")
		require.Contains(t, err.Error(), "start must be non-negative")
	})

	t.Run("length", func(t *testing.T) {
		task.Length = -1
		task.Start = 0
		_, err := codec.EncodeFileScanTask(task, spec, nil, 2)
		require.Error(t, err)
		require.Contains(t, err.Error(), "codec: EncodeFileScanTask:")
		require.Contains(t, err.Error(), "length must be non-negative")
	})
}

func TestEncodeFileScanTaskValidatesRangeAgainstFileSize(t *testing.T) {
	spec, schema, base := fullyPopulatedFileScanTask(t, 2)
	fileSize := base.File.FileSizeBytes()
	tests := []struct {
		name        string
		start       int64
		length      int64
		shouldError bool
	}{
		{"full file", 0, fileSize, false},
		{"suffix ending at EOF", fileSize - 1, 1, false},
		{"zero length at EOF", fileSize, 0, false},
		{"start after EOF", fileSize + 1, 0, true},
		{"range ends after EOF", fileSize - 1, 2, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := base
			task.Start, task.Length = tt.start, tt.length
			_, err := codec.EncodeFileScanTask(task, spec, schema, 2)
			if tt.shouldError {
				require.ErrorContains(t, err, "exceeds file size")
			} else {
				require.NoError(t, err)
			}
		})
	}

	overflowFile := newScanTaskDataFileWithFileSize(t, spec,
		"s3://bucket/ns/tbl/data/overflow.parquet", iceberg.EntryContentData,
		iceberg.ParquetFile, "", 2, math.MaxInt64)
	overflowTask := base
	overflowTask.File = overflowFile
	overflowTask.Start = math.MaxInt64 - 1
	overflowTask.Length = 2
	_, err := codec.EncodeFileScanTask(overflowTask, spec, schema, 2)
	require.ErrorContains(t, err, "exceeds file size")
}

func fullyPopulatedFileScanTask(t *testing.T, version int) (iceberg.PartitionSpec, *iceberg.Schema, table.FileScanTask) {
	t.Helper()
	schema := iceberg.NewSchema(123,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
	)
	spec := iceberg.NewPartitionSpecID(7,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id_part", Transform: iceberg.IdentityTransform{}},
	)

	file := newScanTaskDataFile(t, spec, "s3://bucket/ns/tbl/data/part-0000.parquet", iceberg.EntryContentData, iceberg.ParquetFile, "", version)
	delete1 := newScanTaskDataFile(t, spec, "s3://bucket/ns/tbl/data/del-0001.parquet", iceberg.EntryContentPosDeletes, iceberg.ParquetFile, "", version)

	firstRow := int64(0)
	dataSeq := int64(17)

	task := table.FileScanTask{
		File:               file,
		DeleteFiles:        []iceberg.DataFile{delete1},
		Start:              0,
		Length:             1024 * 1024,
		Residual:           iceberg.EqualTo(iceberg.Reference("id"), int64(42)),
		FirstRowID:         &firstRow,
		DataSequenceNumber: &dataSeq,
	}

	if version >= 2 {
		eq1 := newScanTaskDataFile(t, spec, "s3://bucket/ns/tbl/data/eq-0001.parquet", iceberg.EntryContentEqDeletes, iceberg.ParquetFile, "", version)
		task.EqualityDeleteFiles = []iceberg.DataFile{eq1}
	}

	if version >= 3 {
		// Deletion vectors are v3's first-class delete mechanism: a
		// Puffin blob that references the data file whose rows it
		// deletes. The round-trip test asserts the DV-specific fields
		// (file format, ReferencedDataFile, ContentOffset, ContentSize
		// In Bytes) so a regression in the DV encode path surfaces.
		dv := newScanTaskDataFile(t, spec, "s3://bucket/ns/tbl/data/dv-0001.puffin",
			iceberg.EntryContentPosDeletes, iceberg.PuffinFile, file.FilePath(), version)
		task.DeletionVectorFiles = []iceberg.DataFile{dv}
	}

	return spec, schema, task
}

func newScanTaskDataFile(t *testing.T, spec iceberg.PartitionSpec, path string, content iceberg.ManifestEntryContent, format iceberg.FileFormat, referencedDataFile string, version int) iceberg.DataFile {
	return newScanTaskDataFileWithFileSize(t, spec, path, content, format, referencedDataFile, version, 1024*1024)
}

func newScanTaskDataFileWithFileSize(t *testing.T, spec iceberg.PartitionSpec, path string, content iceberg.ManifestEntryContent, format iceberg.FileFormat, referencedDataFile string, version int, fileSize int64) iceberg.DataFile {
	t.Helper()
	builder, err := iceberg.NewDataFileBuilder(
		spec,
		content,
		path,
		format,
		map[int]any{1000: int64(42)},
		map[int]string{},
		map[int]int{},
		1024,
		fileSize,
	)
	require.NoError(t, err)
	builder.
		ColumnSizes(map[int]int64{1: 512}).
		ValueCounts(map[int]int64{1: 1024}).
		NullValueCounts(map[int]int64{1: 0}).
		LowerBoundValues(map[int][]byte{1: {0x01}}).
		UpperBoundValues(map[int][]byte{1: {0xff}})
	if content == iceberg.EntryContentEqDeletes {
		builder.EqualityFieldIDs([]int{1})
	}
	if version >= 3 {
		builder.FirstRowID(0)
	}
	if referencedDataFile != "" {
		builder.ReferencedDataFile(referencedDataFile).
			ContentOffset(128).
			ContentSizeInBytes(2048)
	}

	return builder.Build()
}

func TestEncodeFileScanTaskRejectsProjectedFiles(t *testing.T) {
	for _, tt := range []struct {
		name    string
		project func(*table.FileScanTask)
	}{
		{"data", func(task *table.FileScanTask) { task.File = iceberg.DataFileWithoutColumnStats(task.File) }},
		{"positional delete", func(task *table.FileScanTask) {
			task.DeleteFiles[0] = iceberg.DataFileWithoutColumnStats(task.DeleteFiles[0])
		}},
		{"equality delete", func(task *table.FileScanTask) {
			task.EqualityDeleteFiles[0] = iceberg.DataFileWithoutColumnStats(task.EqualityDeleteFiles[0])
		}},
		{"deletion vector", func(task *table.FileScanTask) {
			task.DeletionVectorFiles[0] = iceberg.DataFileWithoutColumnStats(task.DeletionVectorFiles[0])
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec, schema, task := fullyPopulatedFileScanTask(t, 3)
			tt.project(&task)
			encoded, err := codec.EncodeFileScanTask(task, spec, schema, 3)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.Nil(t, encoded)
			require.ErrorContains(t, err, "projected data file")
		})
	}
}
