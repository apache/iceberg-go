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
	"maps"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/apache/iceberg-go/io"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGenerateDataFileName(t *testing.T) {
	tests := []struct {
		name      string
		task      WriteTask
		extension string
		want      string
	}{
		{
			name: "unpartitioned table first file",
			task: WriteTask{
				UUID:        uuid.MustParse("12345678-1234-1234-1234-123456789abc"),
				ID:          0,
				PartitionID: 0,
				FileCount:   1,
			},
			extension: "parquet",
			want:      "00000-0-12345678-1234-1234-1234-123456789abc-00001.parquet",
		},
		{
			name: "unpartitioned table multiple files",
			task: WriteTask{
				UUID:        uuid.MustParse("12345678-1234-1234-1234-123456789abc"),
				ID:          0,
				PartitionID: 0,
				FileCount:   42,
			},
			extension: "parquet",
			want:      "00000-0-12345678-1234-1234-1234-123456789abc-00042.parquet",
		},
		{
			name: "partitioned table first partition",
			task: WriteTask{
				UUID:        uuid.MustParse("87654321-4321-4321-4321-cba987654321"),
				ID:          1,
				PartitionID: 0,
				FileCount:   1,
			},
			extension: "parquet",
			want:      "00000-1-87654321-4321-4321-4321-cba987654321-00001.parquet",
		},
		{
			name: "partitioned table second partition",
			task: WriteTask{
				UUID:        uuid.MustParse("87654321-4321-4321-4321-cba987654321"),
				ID:          2,
				PartitionID: 1,
				FileCount:   1,
			},
			extension: "parquet",
			want:      "00001-2-87654321-4321-4321-4321-cba987654321-00001.parquet",
		},
		{
			name: "partitioned table multiple files in partition",
			task: WriteTask{
				UUID:        uuid.MustParse("87654321-4321-4321-4321-cba987654321"),
				ID:          3,
				PartitionID: 2,
				FileCount:   15,
			},
			extension: "parquet",
			want:      "00002-3-87654321-4321-4321-4321-cba987654321-00015.parquet",
		},
		{
			name: "large partition ID",
			task: WriteTask{
				UUID:        uuid.MustParse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
				ID:          100,
				PartitionID: 12345,
				FileCount:   99999,
			},
			extension: "parquet",
			want:      "12345-100-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee-99999.parquet",
		},
		{
			name: "more than 5 digits",
			task: WriteTask{
				UUID:        uuid.MustParse("ffffffff-ffff-ffff-ffff-ffffffffffff"),
				ID:          123456,
				PartitionID: 567890,
				FileCount:   123456,
			},
			extension: "parquet",
			want:      "567890-123456-ffffffff-ffff-ffff-ffff-ffffffffffff-123456.parquet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.task.GenerateDataFileName(tt.extension)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestGenerateDataFileNameFormat(t *testing.T) {
	// Test that the format matches the Java implementation:
	// {partitionId:05d}-{taskId}-{operationId}-{fileCount:05d}.{extension}

	task := WriteTask{
		UUID:        uuid.MustParse("12345678-1234-1234-1234-123456789abc"),
		ID:          5,
		PartitionID: 3,
		FileCount:   7,
	}

	filename := task.GenerateDataFileName("parquet")

	// Verify format components
	require.Contains(t, filename, "00003-", "partition ID should be 5-digit padded")
	require.Contains(t, filename, "-5-", "task ID should be present")
	require.Contains(t, filename, "-12345678-1234-1234-1234-123456789abc-", "UUID should be present")
	require.Contains(t, filename, "-00007.parquet", "file count should be 5-digit padded with extension")

	// Verify exact format
	expected := "00003-5-12345678-1234-1234-1234-123456789abc-00007.parquet"
	assert.Equal(t, expected, filename)
}

func TestGenerateDataFileNameUniqueness(t *testing.T) {
	// Test that different tasks generate different filenames
	baseUUID := uuid.MustParse("12345678-1234-1234-1234-123456789abc")

	task1 := WriteTask{UUID: baseUUID, ID: 0, PartitionID: 0, FileCount: 1}
	task2 := WriteTask{UUID: baseUUID, ID: 0, PartitionID: 0, FileCount: 2}
	task3 := WriteTask{UUID: baseUUID, ID: 1, PartitionID: 0, FileCount: 1}
	task4 := WriteTask{UUID: baseUUID, ID: 0, PartitionID: 1, FileCount: 1}

	file1 := task1.GenerateDataFileName("parquet")
	file2 := task2.GenerateDataFileName("parquet")
	file3 := task3.GenerateDataFileName("parquet")
	file4 := task4.GenerateDataFileName("parquet")

	// All filenames should be unique
	filenames := []string{file1, file2, file3, file4}
	seen := make(map[string]bool)
	for _, f := range filenames {
		assert.False(t, seen[f], "filename %s should be unique", f)
		seen[f] = true
	}
}

// writeFile records a non-zero WriteTask.SortOrderID on the DataFile, nothing
// when the task makes no claim.
func TestWriteFileHonorsExplicitSortOrderID(t *testing.T) {
	t.Parallel()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)

	metadataBuilder, err := NewMetadataBuilder(2)
	require.NoError(t, err)
	require.NoError(t, metadataBuilder.AddSchema(schema))
	require.NoError(t, metadataBuilder.SetCurrentSchemaID(0))
	unpartitioned := *iceberg.UnpartitionedSpec
	require.NoError(t, metadataBuilder.AddPartitionSpec(&unpartitioned, true))
	require.NoError(t, metadataBuilder.SetDefaultSpecID(0))
	sortOrder, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{1},
		Direction: SortASC,
		Transform: iceberg.IdentityTransform{},
		NullOrder: NullsFirst,
	}})
	require.NoError(t, err)
	require.NoError(t, metadataBuilder.AddSortOrder(&sortOrder))
	require.NoError(t, metadataBuilder.SetDefaultSortOrderID(-1))

	built, err := metadataBuilder.Build()
	require.NoError(t, err)
	claimedID := built.DefaultSortOrder()
	require.NotZero(t, claimedID, "sanity: sort order id should be non-zero")

	arrowSc, err := SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)

	writer, err := newDataFileWriter(t.TempDir(), &io.LocalFS{}, metadataBuilder, iceberg.Properties{})
	require.NoError(t, err)

	writeTask := func(id, sortOrderID int) WriteTask {
		rb := mustLoadRecordBatchFromJSON(arrowSc, `[{"id": 2}, {"id": 1}]`)

		return WriteTask{
			UUID:        uuid.New(),
			ID:          id,
			FileCount:   1,
			Schema:      schema,
			Batches:     []arrow.RecordBatch{rb},
			SortOrderID: sortOrderID,
		}
	}

	t.Run("non-zero claim lands on the data file", func(t *testing.T) {
		df, err := writer.writeFile(t.Context(), nil, writeTask(0, claimedID))
		require.NoError(t, err)
		require.NotNil(t, df.SortOrderID(), "explicit claim must be recorded on the DataFile")
		assert.Equal(t, claimedID, *df.SortOrderID())
	})

	t.Run("zero claim leaves the field absent", func(t *testing.T) {
		df, err := writer.writeFile(t.Context(), nil, writeTask(1, UnsortedSortOrderID))
		require.NoError(t, err)
		assert.Nil(t, df.SortOrderID())
	})
}

// A sort order claim on position delete content is rejected with an error, not
// a panic deep in the file writer's Close().
func TestWriteFileRejectsPosDeleteSortOrderClaim(t *testing.T) {
	t.Parallel()

	metadataBuilder, err := NewMetadataBuilder(2)
	require.NoError(t, err)
	require.NoError(t, metadataBuilder.AddSchema(clonePositionalDeleteSchema()))
	require.NoError(t, metadataBuilder.SetCurrentSchemaID(0))
	unpartitioned := *iceberg.UnpartitionedSpec
	require.NoError(t, metadataBuilder.AddPartitionSpec(&unpartitioned, true))
	require.NoError(t, metadataBuilder.SetDefaultSpecID(0))

	writer, err := newPositionDeleteWriter(t.TempDir(), &io.LocalFS{}, metadataBuilder, iceberg.Properties{})
	require.NoError(t, err)

	rb := mustLoadRecordBatchFromJSON(PositionalDeleteArrowSchema,
		`[{"file_path": "file://t/data.parquet", "pos": 0}]`)
	task := WriteTask{
		UUID:        uuid.New(),
		ID:          0,
		FileCount:   1,
		Schema:      iceberg.PositionalDeleteSchema,
		Batches:     []arrow.RecordBatch{rb},
		SortOrderID: 1,
	}

	df, err := writer.writeFile(t.Context(), nil, task)
	require.Error(t, err, "a sort order claim on position delete content must be rejected")
	assert.Nil(t, df)
	assert.Contains(t, err.Error(), "position delete")
}

// Only Parquet can be written. Other formats must fail here with an error, not
// with a nil pointer panic in the position and equality delete writers built on this writer.
func TestNewDataFileWriterRejectsUnsupportedFormat(t *testing.T) {
	t.Parallel()

	metadataBuilder, err := NewMetadataBuilder(2)
	require.NoError(t, err)
	require.NoError(t, metadataBuilder.AddSchema(iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)))
	require.NoError(t, metadataBuilder.SetCurrentSchemaID(0))
	unpartitioned := *iceberg.UnpartitionedSpec
	require.NoError(t, metadataBuilder.AddPartitionSpec(&unpartitioned, true))
	require.NoError(t, metadataBuilder.SetDefaultSpecID(0))

	for _, format := range []string{"avro", "orc"} {
		writer, err := newDataFileWriter(t.TempDir(), &io.LocalFS{}, metadataBuilder,
			iceberg.Properties{WriteFormatDefaultKey: format})
		require.ErrorIs(t, err, iceberg.ErrNotImplemented)
		assert.ErrorContains(t, err, WriteFormatDefaultKey+"="+format)
		assert.Nil(t, writer)
	}
}

func TestMetricsPropsFor(t *testing.T) {
	tableProps := iceberg.Properties{
		DefaultWriteMetricsModeKey:                 "counts",
		MetricsModeColumnConfPrefix + ".file_path": "none",
	}

	tests := []struct {
		content iceberg.ManifestEntryContent
		want    iceberg.Properties
	}{
		{iceberg.EntryContentData, tableProps},
		{iceberg.EntryContentEqDeletes, tableProps},
		{iceberg.EntryContentPosDeletes, positionDeleteMetricsProps},
	}

	for _, tt := range tests {
		t.Run(tt.content.String(), func(t *testing.T) {
			assert.Equal(t, tt.want, metricsPropsFor(tt.content, tableProps))
		})
	}
}

func TestWriterInvariantsParityAndValidation(t *testing.T) {
	t.Parallel()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.VariantType{}, Required: false},
	)

	newMeta := func(t *testing.T, props iceberg.Properties) *MetadataBuilder {
		t.Helper()
		b, err := NewMetadataBuilder(3)
		require.NoError(t, err)
		require.NoError(t, b.AddSchema(schema))
		require.NoError(t, b.SetCurrentSchemaID(0))
		unpartitioned := *iceberg.UnpartitionedSpec
		require.NoError(t, b.AddPartitionSpec(&unpartitioned, true))
		require.NoError(t, b.SetDefaultSpecID(0))
		unsorted := UnsortedSortOrder
		require.NoError(t, b.AddSortOrder(&unsorted))
		require.NoError(t, b.SetDefaultSortOrderID(UnsortedSortOrderID))
		require.NoError(t, b.SetProperties(props))

		return b
	}

	t.Run("matching invariants for data and delete content", func(t *testing.T) {
		props := iceberg.Properties{
			ParquetRowGroupSizeBytesKey:                               "4194304",
			DeleteParquetRowGroupSizeBytesKey:                         "2097152",
			tblutils.ParquetBloomFilterColumnEnabledKeyPrefix + ".id": "true",
			tblutils.ParquetColumnStatsEnabledKeyPrefix + ".id":       "true",
			DefaultWriteMetricsModeKey:                                "counts",
		}
		meta := newMeta(t, props)
		id := uuid.New()

		wantSchemaOpts := SchemaOptions{
			DowncastTimestamp: true,
			IncludeFieldIDs:   true,
			UseWriteDefault:   true,
			TableProperties:   props,
		}

		cases := []struct {
			content             iceberg.ManifestEntryContent
			fileSchema          *iceberg.Schema
			wantRowGroupBytes   int64
			wantColMapping      map[string]int
			wantVariantFieldIDs map[int]struct{}
			wantStatsColIDs     []int
			wantStatsMode       tblutils.MetricModeType
		}{
			{
				content:             iceberg.EntryContentData,
				fileSchema:          schema,
				wantRowGroupBytes:   4194304,
				wantColMapping:      map[string]int{"id": 1, "payload": 2},
				wantVariantFieldIDs: map[int]struct{}{2: {}},
				wantStatsColIDs:     []int{1, 2},
				wantStatsMode:       tblutils.MetricModeCounts,
			},
			{
				content:             iceberg.EntryContentPosDeletes,
				fileSchema:          iceberg.PositionalDeleteSchema,
				wantRowGroupBytes:   2097152,
				wantColMapping:      map[string]int{"file_path": iceberg.DeleteFilePathFieldID, "pos": iceberg.DeleteFilePosFieldID},
				wantVariantFieldIDs: map[int]struct{}{},
				wantStatsColIDs:     []int{iceberg.DeleteFilePosFieldID, iceberg.DeleteFilePathFieldID},
				wantStatsMode:       tblutils.MetricModeFull,
			},
			{
				content:             iceberg.EntryContentEqDeletes,
				fileSchema:          schema,
				wantRowGroupBytes:   2097152,
				wantColMapping:      map[string]int{"id": 1, "payload": 2},
				wantVariantFieldIDs: map[int]struct{}{2: {}},
				wantStatsColIDs:     []int{1, 2},
				wantStatsMode:       tblutils.MetricModeCounts,
			},
		}

		for _, tc := range cases {
			wantArrowSchema, err := SchemaToArrowSchemaWithOptions(tc.fileSchema, ArrowSchemaOptions{
				IncludeFieldIDs: true,
				TableProperties: props,
			})
			require.NoError(t, err)

			writer, err := newDataFileWriter(t.TempDir(), io.NewMemFS(), meta, props,
				withContent(tc.content), withFileSchema(tc.fileSchema))
			require.NoError(t, err)

			factory, err := newWriterFactory(t.TempDir(), recordWritingArgs{
				fs:        io.NewMemFS(),
				writeUUID: &id,
				counter:   internal.Counter(0),
			}, meta, tc.fileSchema, 1024*1024,
				withContentType(tc.content), withFactoryFileSchema(tc.fileSchema))
			require.NoError(t, err)
			t.Cleanup(func() { _ = factory.closeAll() })

			for _, got := range []dataWriterInvariants{writer.invariants, factory.dataWriterInvariants} {
				assert.Equal(t, tc.wantRowGroupBytes, got.rowGroupBytes)
				assert.Equal(t, tc.wantColMapping, got.colMapping)
				assert.Equal(t, tc.wantVariantFieldIDs, got.variantFieldIDs)
				assert.Equal(t, "parquet", got.extension)
				assert.True(t, got.currentSpec.Equals(*iceberg.UnpartitionedSpec))
				assert.Equal(t, wantSchemaOpts, got.schemaOpts)
				assert.True(t, wantArrowSchema.Equal(got.arrowSchema))
				assert.Equal(t, tc.wantStatsColIDs, slices.Sorted(maps.Keys(got.statsCols)))
				for _, col := range got.statsCols {
					assert.Equal(t, tc.wantStatsMode, col.Mode.Typ)
				}
			}
		}
	})

	t.Run("invalid parquet properties rejected by both paths", func(t *testing.T) {
		for _, props := range []iceberg.Properties{
			{ParquetRowGroupSizeBytesKey: "0"},
			{tblutils.ParquetBloomFilterMaxBytesKey: "1"},
		} {
			meta := newMeta(t, props)
			id := uuid.New()

			_, err := newDataFileWriter(t.TempDir(), io.NewMemFS(), meta, props)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)

			var capturedNext func() (int, bool)
			_, err = newWriterFactory(t.TempDir(), recordWritingArgs{
				fs:        io.NewMemFS(),
				writeUUID: &id,
				counter:   internal.Counter(0),
			}, meta, schema, 1024*1024, func(f *writerFactory) {
				capturedNext = f.nextCount
			})
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.NotNil(t, capturedNext)
			_, more := capturedNext()
			assert.False(t, more, "stopCount must stop the counter pull iterator on error")
		}
	})

	t.Run("missing current spec rejected by both paths", func(t *testing.T) {
		meta, err := NewMetadataBuilder(3)
		require.NoError(t, err)
		require.NoError(t, meta.AddSchema(schema))
		require.NoError(t, meta.SetCurrentSchemaID(0))

		id := uuid.New()
		_, err = newDataFileWriter(t.TempDir(), io.NewMemFS(), meta, iceberg.Properties{})
		require.ErrorContains(t, err, "cannot write files without a current spec")

		_, err = newWriterFactory(t.TempDir(), recordWritingArgs{
			fs:        io.NewMemFS(),
			writeUUID: &id,
			counter:   internal.Counter(0),
		}, meta, schema, 1024*1024)
		require.ErrorContains(t, err, "cannot write files without a current spec")
	})
}
