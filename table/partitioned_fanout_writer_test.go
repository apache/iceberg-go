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
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	arrowdecimal "github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/config"
	"github.com/apache/iceberg-go/internal"

	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/suite"
)

type FanoutWriterTestSuite struct {
	suite.Suite

	mem *memory.CheckedAllocator
	ctx context.Context
}

func (s *FanoutWriterTestSuite) SetupTest() {
	s.mem = memory.NewCheckedAllocator(memory.NewGoAllocator())
	s.ctx = compute.WithAllocator(context.Background(), s.mem)
}

func (s *FanoutWriterTestSuite) TearDownTest() {
	s.mem.AssertSize(s.T(), 0)
}

func TestFanoutWriter(t *testing.T) {
	suite.Run(t, new(FanoutWriterTestSuite))
}

func (s *FanoutWriterTestSuite) createCustomTestRecord(arrSchema *arrow.Schema, data [][]any) arrow.RecordBatch {
	bldr := array.NewRecordBuilder(s.mem, arrSchema)
	defer bldr.Release()

	for _, row := range data {
		for i, val := range row {
			field := bldr.Field(i)

			if val == nil {
				field.AppendNull()

				continue
			}

			v := reflect.ValueOf(val)
			appendMethod := reflect.ValueOf(field).MethodByName("Append")

			switch t := val.(type) {
			case uuid.UUID:
				field.(*extensions.UUIDBuilder).AppendBytes(t)
			case []byte:
				switch builder := field.(type) {
				case *array.BinaryBuilder:
					builder.Append(t)
				case *array.FixedSizeBinaryBuilder:
					builder.Append(t)
				default:
					s.FailNow("unsupported byte-slice builder", "%T", field)
				}
			default:
				appendMethod.Call([]reflect.Value{v})
			}
		}
	}

	return bldr.NewRecordBatch()
}

func (s *FanoutWriterTestSuite) createLargeTestRecord(arrSchema *arrow.Schema, rows int, idOffset int64, payloadSize int) arrow.RecordBatch {
	bldr := array.NewRecordBuilder(s.mem, arrSchema)
	defer bldr.Release()

	payload := strings.Repeat("p", payloadSize)
	for i := range rows {
		bldr.Field(0).(*array.Int64Builder).Append(idOffset + int64(i))
		bldr.Field(1).(*array.StringBuilder).Append(payload)
	}

	return bldr.NewRecordBatch()
}

func (s *FanoutWriterTestSuite) createSkewedTestRecord(arrSchema *arrow.Schema, rows int, idOffset int64, largePayloadRows, largePayloadSize, smallPayloadSize int) arrow.RecordBatch {
	bldr := array.NewRecordBuilder(s.mem, arrSchema)
	defer bldr.Release()

	largePayload := strings.Repeat("l", largePayloadSize)
	smallPayload := strings.Repeat("s", smallPayloadSize)
	for i := range rows {
		bldr.Field(0).(*array.Int64Builder).Append(idOffset + int64(i))
		payload := smallPayload
		if i < largePayloadRows {
			payload = largePayload
		}
		bldr.Field(1).(*array.StringBuilder).Append(payload)
	}

	return bldr.NewRecordBatch()
}

func (s *FanoutWriterTestSuite) TestCloseAllFlushesAfterFanoutSuccessContextCancel() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "payload", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)

	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	s.Require().NoError(err)

	sortOrder, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{icebergSchema.Fields()[0].ID},
		Direction: SortASC,
		Transform: iceberg.IdentityTransform{},
		NullOrder: NullsFirst,
	}})
	s.Require().NoError(err)

	loc := filepath.ToSlash(s.T().TempDir())
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{icebergSchema.Fields()[0].ID},
		FieldID:   1000,
		Transform: iceberg.BucketTransform{NumBuckets: 1},
		Name:      "id_bucket",
	})
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	s.Require().NoError(err)
	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	s.Require().NoError(err)
	s.Require().NoError(metaBuilder.AddSortOrder(&sortOrder))
	s.Require().NoError(metaBuilder.SetDefaultSortOrderID(-1))

	const totalRows = 10000
	record := s.createLargeTestRecord(arrSchema, totalRows, 0, 512)
	defer record.Release()

	itr := func(yield func(arrow.RecordBatch, error) bool) {
		yield(record, nil)
	}

	writeUUID := uuid.New()
	factory, err := newWriterFactory(loc, recordWritingArgs{
		sc:        arrSchema,
		itr:       itr,
		fs:        iceio.LocalFS{},
		writeUUID: &writeUUID,
		counter: func(yield func(int) bool) {
			for i := 0; ; i++ {
				if !yield(i) {
					break
				}
			}
		},
	}, metaBuilder, icebergSchema, 1024*1024*256)
	s.Require().NoError(err)
	defer factory.closeAll()

	partitionedWriter := newPartitionedFanoutWriter(spec, icebergSchema, itr, factory)

	dataFiles := partitionedWriter.Write(s.ctx, 1)
	type result struct {
		total int64
		err   error
	}
	resultCh := make(chan result, 1)
	go func() {
		var total int64
		for dataFile, iterErr := range dataFiles {
			if iterErr != nil {
				resultCh <- result{err: iterErr}

				return
			}
			total += dataFile.Count()
		}
		resultCh <- result{total: total}
	}()

	sum := <-resultCh
	s.Require().NoError(sum.err)
	s.Equal(int64(totalRows), sum.total)
}

func (s *FanoutWriterTestSuite) TestWriteReportsFailedUploadAfterWriterLeftFactory() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "part", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, nil)
	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	s.Require().NoError(err)
	partField, ok := icebergSchema.FindFieldByName("part")
	s.Require().True(ok)

	loc := filepath.ToSlash(s.T().TempDir())
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{partField.ID},
		FieldID:   1000,
		Transform: iceberg.IdentityTransform{},
		Name:      "part",
	})
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	s.Require().NoError(err)
	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	s.Require().NoError(err)

	bldr := array.NewRecordBuilder(s.mem, arrSchema)
	bldr.Field(0).(*array.Int64Builder).Append(1)
	bldr.Field(1).(*array.Int32Builder).Append(1)
	batch := bldr.NewRecordBatch()
	bldr.Release()
	defer batch.Release()

	fs := newFailingCloseFS()
	writeUUID := uuid.New()
	args := recordWritingArgs{
		sc:        arrSchema,
		fs:        fs,
		writeUUID: &writeUUID,
		counter:   internal.Counter(0),
	}
	// A one byte target rolls to a new file, and so closes it, after the batch.
	factory, err := newWriterFactory(loc, args, metaBuilder, icebergSchema, 1)
	s.Require().NoError(err)

	itr := fs.batchThenWriterExit(factory, batch)
	var writeErr error
	for _, iterErr := range newPartitionedFanoutWriter(spec, icebergSchema, itr, factory).Write(s.ctx, 1) {
		if iterErr != nil {
			writeErr = iterErr
		}
	}

	s.Equal(int64(1), fs.created.Load())
	s.ErrorContains(writeErr, "upload failed")
}

func (s *FanoutWriterTestSuite) testTransformPartition(transform iceberg.Transform, sourceFieldName string, transformName string, testRecord arrow.RecordBatch, expectedPartitionCount int) {
	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(testRecord.Schema(), false)
	s.Require().NoError(err, "Failed to convert Arrow Schema to Iceberg Schema")

	sourceField, ok := icebergSchema.FindFieldByName(sourceFieldName)
	s.Require().True(ok, "Source field %s not found in schema", sourceFieldName)

	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{
			SourceIDs: []int{sourceField.ID},
			FieldID:   1000,
			Transform: transform,
			Name:      "test_%s" + transformName,
		},
	)

	loc := filepath.ToSlash(s.T().TempDir())
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	s.Require().NoError(err)

	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	s.Require().NoError(err)

	args := recordWritingArgs{
		sc: testRecord.Schema(),
		itr: func(yield func(arrow.RecordBatch, error) bool) {
			testRecord.Retain()
			yield(testRecord, nil)
			testRecord.Release()
		},
		fs: iceio.LocalFS{},
		writeUUID: func() *uuid.UUID {
			u := uuid.New()

			return &u
		}(),
		counter: func(yield func(int) bool) {
			for i := 0; ; i++ {
				if !yield(i) {
					break
				}
			}
		},
	}

	rollingDataWriters, err := newWriterFactory(loc, args, metaBuilder, icebergSchema, 1024*1024)
	s.Require().NoError(err)

	partitionWriter := newPartitionedFanoutWriter(spec, icebergSchema, args.itr, rollingDataWriters)
	workers := config.EnvConfig.MaxWorkers

	dataFiles := partitionWriter.Write(s.ctx, workers)

	fileCount := 0
	totalRecords := int64(0)
	partitionPaths := make(map[string]int64)

	for dataFile, err := range dataFiles {
		s.Require().NoError(err, "Transform %s should work", transformName)
		s.NotNil(dataFile)
		fileCount++
		totalRecords += dataFile.Count()

		partitionRec := GetPartitionRecord(dataFile, spec.PartitionType(icebergSchema))
		partitionPath := spec.PartitionToPath(partitionRec, icebergSchema)
		partitionPaths[partitionPath] += dataFile.Count()
	}

	s.Equal(expectedPartitionCount, fileCount, "Expected %d files, got %d", expectedPartitionCount, fileCount)
	s.Equal(totalRecords, testRecord.NumRows(), "Expected %d records, got %d", testRecord.NumRows(), totalRecords)

	s.T().Logf("Transform %s created %d partitions with distribution: %v", transformName, fileCount, partitionPaths)
}

func (s *FanoutWriterTestSuite) TestIdentityTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "large_name", Type: arrow.BinaryTypes.LargeString, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), "partition_a", "partition_a"},
		{int32(2), "partition_b", "partition_b"},
		{int32(3), "partition_a", "partition_c"},
		{int32(4), "partition_b", "partition_d"},
		{nil, nil, nil},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.IdentityTransform{}, "name", "identity", testRecord, 3)
	s.testTransformPartition(iceberg.IdentityTransform{}, "large_name", "identity_large_string", testRecord, 5)
}

func (s *FanoutWriterTestSuite) TestBinaryPartitionValuesUseComparableKeys() {
	tests := []struct {
		name        string
		arrowType   arrow.DataType
		icebergType iceberg.Type
	}{
		{name: "binary", arrowType: arrow.BinaryTypes.Binary, icebergType: iceberg.PrimitiveTypes.Binary},
		{name: "fixed", arrowType: &arrow.FixedSizeBinaryType{ByteWidth: 4}, icebergType: iceberg.MustFixedTypeOf(4)},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "part", Type: test.arrowType}}, nil)
			record := s.createCustomTestRecord(arrowSchema, [][]any{{[]byte{1, 2, 3, 4}}, {[]byte{1, 2, 3, 4}}, {[]byte{5, 6, 7, 8}}})
			defer record.Release()

			icebergSchema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "part", Type: test.icebergType})
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{1}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
			})

			partitions, err := getRecordPartitions(spec, icebergSchema, record)
			s.Require().NoError(err)
			s.Require().Len(partitions, 2)
			switch values := record.Column(0).(type) {
			case *array.Binary:
				values.Value(0)[0] = 9
			case *array.FixedSizeBinary:
				values.Value(0)[0] = 9
			}

			rowsByValue := make(map[string]int)
			for _, partition := range partitions {
				value, ok := partition.partitionRec[0].([]byte)
				s.Require().True(ok)
				rowsByValue[string(value)] = len(partition.rows)
			}
			s.Equal(2, rowsByValue[string([]byte{1, 2, 3, 4})])
			s.Equal(1, rowsByValue[string([]byte{5, 6, 7, 8})])
		})
	}
}

func (s *FanoutWriterTestSuite) TestNaNPartitionValuesUseStableKeys() {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "part", Type: arrow.PrimitiveTypes.Float64}}, nil)
	record := s.createCustomTestRecord(arrowSchema, [][]any{{math.NaN()}, {math.NaN()}})
	defer record.Release()

	icebergSchema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Float64})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
	})

	partitions, err := getRecordPartitions(spec, icebergSchema, record)
	s.Require().NoError(err)
	s.Require().Len(partitions, 1)
	s.Len(partitions[0].rows, 2)
	s.True(math.IsNaN(partitions[0].partitionRec[0].(float64)))
}

func (s *FanoutWriterTestSuite) TestFloatPartitionValuesUseIcebergKeys() {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "part", Type: arrow.PrimitiveTypes.Float64}}, nil)
	record := s.createCustomTestRecord(arrowSchema, [][]any{
		{math.Copysign(0, -1)},
		{0.0},
		{math.Float64frombits(0x7ff8000000000001)},
		{math.Float64frombits(0x7ff8000000000002)},
	})
	defer record.Release()

	icebergSchema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Float64})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
	})

	partitions, err := getRecordPartitions(spec, icebergSchema, record)
	s.Require().NoError(err)
	s.Require().Len(partitions, 3)

	rowsByBits := make(map[uint64]int)
	for _, partition := range partitions {
		value := partition.partitionRec[0].(float64)
		rowsByBits[math.Float64bits(value)] = len(partition.rows)
	}
	s.Equal(1, rowsByBits[math.Float64bits(math.Copysign(0, -1))])
	s.Equal(1, rowsByBits[math.Float64bits(0)])
	s.Equal(2, rowsByBits[math.Float64bits(math.Float64frombits(0x7ff8000000000001))])
}

func (s *FanoutWriterTestSuite) TestFloat32PartitionValuesUseIcebergKeys() {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "part", Type: arrow.PrimitiveTypes.Float32}}, nil)
	record := s.createCustomTestRecord(arrowSchema, [][]any{
		{math.Float32frombits(0x80000000)},
		{float32(0)},
		{math.Float32frombits(0xffc00001)},
		{math.Float32frombits(0x7fc00002)},
	})
	defer record.Release()

	icebergSchema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Float32})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
	})

	partitions, err := getRecordPartitions(spec, icebergSchema, record)
	s.Require().NoError(err)
	s.Require().Len(partitions, 3)

	rowsByBits := make(map[uint32]int)
	for _, partition := range partitions {
		value := partition.partitionRec[0].(float32)
		rowsByBits[math.Float32bits(value)] = len(partition.rows)
	}
	s.Equal(1, rowsByBits[0x80000000])
	s.Equal(1, rowsByBits[0])
	s.Equal(2, rowsByBits[0xffc00001])
}

func (s *FanoutWriterTestSuite) TestPartitionMapUsesComparableKeysAtEveryLevel() {
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "first", Type: arrow.PrimitiveTypes.Float64},
		{Name: "second", Type: arrow.PrimitiveTypes.Float64},
	}, nil)
	record := s.createCustomTestRecord(arrowSchema, [][]any{
		{math.Float64frombits(0x7ff8000000000001), math.Copysign(0, -1)},
		{math.Float64frombits(0xfff8000000000001), math.Copysign(0, -1)},
		{math.Float64frombits(0x7ff8000000000001), float64(0)},
		{float64(0), math.Float64frombits(0x7ff8000000000001)},
		{float64(0), math.Float64frombits(0xfff8000000000001)},
	})
	defer record.Release()

	icebergSchema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "first", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 2, Name: "second", Type: iceberg.PrimitiveTypes.Float64},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "first", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "second", Transform: iceberg.IdentityTransform{}},
	)

	partitions, err := getRecordPartitions(spec, icebergSchema, record)
	s.Require().NoError(err)
	s.Require().Len(partitions, 3)

	rowsByPartition := make([][]int64, 0, len(partitions))
	for _, partition := range partitions {
		rowsByPartition = append(rowsByPartition, partition.rows)
	}
	s.ElementsMatch([][]int64{{0, 1}, {2}, {3, 4}}, rowsByPartition)
}

func (s *FanoutWriterTestSuite) TestCollectPartitionsReturnsAllLeavesInOneResult() {
	fieldInfo := []partitionFieldInfo{
		{fieldID: 1000},
		{fieldID: 1001},
		{fieldID: 1002},
	}
	records := []partitionRecord{
		{int32(0), int32(0), int32(0)},
		{int32(0), int32(1), int32(0)},
		{int32(1), int32(0), int32(0)},
		{int32(1), int32(0), int32(1)},
	}

	tree := newPartitionMapNode()
	for _, record := range records {
		tree.getOrCreate(record, fieldInfo, int64(len(records)))
	}

	partitions := tree.collectPartitions()
	s.Require().Len(partitions, len(records))
	s.Equal(len(records), tree.partitionCount)
	s.Equal(len(records), cap(partitions), "collection should use one exact result buffer")

	got := make([]partitionRecord, 0, len(partitions))
	for _, partition := range partitions {
		got = append(got, partition.partitionRec)
	}
	s.ElementsMatch(records, got)
}

func (s *FanoutWriterTestSuite) TestBucketTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "large_name", Type: arrow.BinaryTypes.LargeString, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), "partition_a", "partition_a"},
		{int32(2), "partition_b", "partition_b"},
		{int32(3), "partition_a", "partition_c"},
		{int32(4), "partition_b", "partition_d"},
		{nil, nil, nil},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.BucketTransform{NumBuckets: 3}, "id", "bucket", testRecord, 3)
	s.testTransformPartition(iceberg.BucketTransform{NumBuckets: 3}, "large_name", "bucket_large_string", testRecord, 3)
}

func (s *FanoutWriterTestSuite) TestTruncateTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "large_name", Type: arrow.BinaryTypes.LargeString, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), "abcdef", "abcdef"},
		{int32(2), "abcxyz", "abcxyz"},
		{int32(3), "abcuvw", "bcduvw"},
		{int32(4), "defghi", "defghi"},
		{nil, nil, nil},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.TruncateTransform{Width: 3}, "name", "truncate", testRecord, 3)
	s.testTransformPartition(iceberg.TruncateTransform{Width: 3}, "large_name", "truncate_large_string", testRecord, 4)
}

func (s *FanoutWriterTestSuite) TestNullAndValuesPrintedAsNullGetSeparateFiles() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "data", Type: arrow.BinaryTypes.Binary, Nullable: true},
	}, nil)
	// A null value prints as null in a partition path, and so do "null",
	// truncate[4] of "nullable", and the bytes 9e e9 65 (base64 null).
	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{nil, nil},
		{"null", []byte{0x9e, 0xe9, 0x65}},
		{"nullable", []byte{0x9e, 0xe9, 0x65}},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.IdentityTransform{}, "name", "identity", testRecord, 3)
	s.testTransformPartition(iceberg.TruncateTransform{Width: 4}, "name", "truncate", testRecord, 2)
	s.testTransformPartition(iceberg.IdentityTransform{}, "data", "identity_binary", testRecord, 2)
}

// A null and the string "null" share the partition path cat=null, but an
// append must keep them in separate partitions for filters and deletes to tell them apart.
func (s *FanoutWriterTestSuite) TestAppendKeepsNullAndNullStringPartitionsApart() {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "cat", Type: iceberg.PrimitiveTypes.String},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2}, FieldID: 1000, Name: "cat", Transform: iceberg.IdentityTransform{},
	})
	tbl := identityPartitionTestTable(s.T(), schema, spec, nil)

	arrowSchema, err := SchemaToArrowSchema(schema, nil, true, false)
	s.Require().NoError(err)
	data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema,
		[]string{`[{"id":1,"cat":null},{"id":2,"cat":"null"}]`})
	s.Require().NoError(err)
	defer data.Release()
	tbl, err = tbl.AppendTable(s.T().Context(), data, data.NumRows(), nil)
	s.Require().NoError(err)

	cat := iceberg.Reference("cat")
	s.Equal([]string{"1:<null>"}, scanIDAndColumn(s.T(), tbl, WithRowFilter(iceberg.IsNull(cat))))

	tbl, err = tbl.Delete(s.T().Context(), iceberg.EqualTo(cat, "null"), nil)
	s.Require().NoError(err)
	s.Equal([]string{"1:<null>"}, scanIDAndColumn(s.T(), tbl))
}

func (s *FanoutWriterTestSuite) TestYearTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "created_date", Type: arrow.PrimitiveTypes.Date32, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), arrow.Date32(19358)},
		{int32(2), arrow.Date32(19723)},
		{int32(3), arrow.Date32(19400)},
		{int32(4), arrow.Date32(19800)},
		{nil, nil},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.YearTransform{}, "created_date", "year", testRecord, 3)
}

func (s *FanoutWriterTestSuite) TestMonthTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "created_date", Type: arrow.PrimitiveTypes.Date32, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), arrow.Date32(19358)},
		{int32(2), arrow.Date32(19386)},
		{int32(3), arrow.Date32(19389)},
		{int32(4), arrow.Date32(19416)},
		{nil, nil},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.MonthTransform{}, "created_date", "month", testRecord, 3)
}

func (s *FanoutWriterTestSuite) TestDayTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "created_date", Type: arrow.PrimitiveTypes.Date32, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), arrow.Date32(19358)},
		{int32(2), arrow.Date32(19358)},
		{int32(3), arrow.Date32(19359)},
		{int32(4), arrow.Date32(19359)},
		{nil, nil},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.DayTransform{}, "created_date", "day", testRecord, 3)
}

func (s *FanoutWriterTestSuite) TestHourTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "created_ts", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), arrow.Timestamp(1672531200000000)},
		{int32(2), arrow.Timestamp(1672531800000000)},
		{int32(3), arrow.Timestamp(1672534800000000)},
		{int32(4), arrow.Timestamp(1672535400000000)},
		{nil, nil},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.HourTransform{}, "created_ts", "hour", testRecord, 3)
}

func (s *FanoutWriterTestSuite) TestTimestampPartitionUsesArrowUnit() {
	tests := []struct {
		name           string
		arrowType      *arrow.TimestampType
		value          arrow.Timestamp
		expectedSource iceberg.Type
	}{
		{
			name:           "second",
			arrowType:      &arrow.TimestampType{Unit: arrow.Second},
			value:          arrow.Timestamp(1_700_000_000),
			expectedSource: iceberg.PrimitiveTypes.Timestamp,
		},
		{
			name:           "millisecond",
			arrowType:      &arrow.TimestampType{Unit: arrow.Millisecond},
			value:          arrow.Timestamp(1_700_000_000_000),
			expectedSource: iceberg.PrimitiveTypes.Timestamp,
		},
		{
			name:           "microsecond",
			arrowType:      &arrow.TimestampType{Unit: arrow.Microsecond},
			value:          arrow.Timestamp(1_700_000_000_000_000),
			expectedSource: iceberg.PrimitiveTypes.Timestamp,
		},
		{
			name:           "millisecond UTC",
			arrowType:      &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"},
			value:          arrow.Timestamp(1_700_000_000_000),
			expectedSource: iceberg.PrimitiveTypes.TimestampTz,
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			arrSchema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
				{Name: "created_ts", Type: tt.arrowType, Nullable: true},
			}, nil)

			testRecord := s.createCustomTestRecord(arrSchema, [][]any{
				{int32(1), tt.value},
			})
			defer testRecord.Release()

			icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(testRecord.Schema(), false)
			s.Require().NoError(err)

			sourceField, ok := icebergSchema.FindFieldByName("created_ts")
			s.Require().True(ok)
			s.True(tt.expectedSource.Equals(sourceField.Type))

			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{sourceField.ID},
				FieldID:   1000,
				Transform: iceberg.DayTransform{},
				Name:      "created_day",
			})

			partitions, err := getRecordPartitions(spec, icebergSchema, testRecord)
			s.Require().NoError(err)
			s.Require().Len(partitions, 1)

			partitionPath := spec.PartitionToPath(partitions[0].partitionRec, icebergSchema)
			s.Equal("created_day=2023-11-14", partitionPath)
		})
	}
}

func (s *FanoutWriterTestSuite) TestTimestampNsPartitionUsesArrowUnit() {
	tests := []struct {
		name           string
		arrowType      *arrow.TimestampType
		expectedSource iceberg.Type
	}{
		{
			name:           "nanosecond",
			arrowType:      &arrow.TimestampType{Unit: arrow.Nanosecond},
			expectedSource: iceberg.PrimitiveTypes.TimestampNs,
		},
		{
			name:           "nanosecond UTC",
			arrowType:      &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"},
			expectedSource: iceberg.PrimitiveTypes.TimestampTzNs,
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			arrSchema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
				{Name: "created_ts", Type: tt.arrowType, Nullable: true},
			}, nil)

			testRecord := s.createCustomTestRecord(arrSchema, [][]any{
				{int32(1), arrow.Timestamp(1_700_000_000_000_000_000)},
			})
			defer testRecord.Release()

			icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(testRecord.Schema(), false)
			s.Require().NoError(err)

			sourceField, ok := icebergSchema.FindFieldByName("created_ts")
			s.Require().True(ok)
			s.True(tt.expectedSource.Equals(sourceField.Type))

			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{sourceField.ID},
				FieldID:   1000,
				Transform: iceberg.DayTransform{},
				Name:      "created_day",
			})

			partitions, err := getRecordPartitions(spec, icebergSchema, testRecord)
			s.Require().NoError(err)
			s.Require().Len(partitions, 1)

			partitionPath := spec.PartitionToPath(partitions[0].partitionRec, icebergSchema)
			s.Equal("created_day=2023-11-14", partitionPath)
		})
	}
}

func (s *FanoutWriterTestSuite) TestTimestampPartitionFloorsNegativeNanoseconds() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "created_ts", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), arrow.Timestamp(-1_500)},
	})
	defer testRecord.Release()

	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "created_ts", Type: iceberg.PrimitiveTypes.Timestamp},
	)

	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2},
		FieldID:   1000,
		Transform: iceberg.IdentityTransform{},
		Name:      "created_ts",
	})

	partitions, err := getRecordPartitions(spec, icebergSchema, testRecord)
	s.Require().NoError(err)
	s.Require().Len(partitions, 1)
	s.Equal(iceberg.Timestamp(-2), partitions[0].partitionRec.Get(0))

	partitionPath := spec.PartitionToPath(partitions[0].partitionRec, icebergSchema)
	s.Equal("created_ts=1969-12-31T23%3A59%3A59.999998", partitionPath)
}

func (s *FanoutWriterTestSuite) TestTimestampPartitionRejectsOverflowWhenScalingArrowUnit() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "created_ts", Type: &arrow.TimestampType{Unit: arrow.Second}, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), arrow.Timestamp(math.MaxInt64)},
	})
	defer testRecord.Release()

	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "created_ts", Type: iceberg.PrimitiveTypes.Timestamp},
	)

	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{2},
		FieldID:   1000,
		Transform: iceberg.DayTransform{},
		Name:      "created_day",
	})

	_, err := getRecordPartitions(spec, icebergSchema, testRecord)
	s.Require().ErrorContains(err, "overflows int64")
}

func (s *FanoutWriterTestSuite) TestGetRecordPartitionsWithDroppedLeadingSourceColumn() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "bar", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "baz", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(7), true},
	})
	defer testRecord.Release()

	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool},
	)

	spec := iceberg.NewPartitionSpecID(3,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000,
			Transform: iceberg.IdentityTransform{}, Name: "foo",
		},
		iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001,
			Transform: iceberg.IdentityTransform{}, Name: "bar",
		},
		iceberg.PartitionField{
			SourceIDs: []int{3}, FieldID: 1002,
			Transform: iceberg.IdentityTransform{}, Name: "baz",
		},
	)

	partitions, err := getRecordPartitions(spec, icebergSchema, testRecord)
	s.Require().NoError(err)
	s.Require().Len(partitions, 1)
	s.Nil(partitions[0].partitionRec.Get(0))
	s.Equal(int32(7), partitions[0].partitionRec.Get(1))
	s.Equal(true, partitions[0].partitionRec.Get(2))
	s.Equal("foo=null/bar=7/baz=true", spec.PartitionToPath(partitions[0].partitionRec, icebergSchema))
}

func (s *FanoutWriterTestSuite) TestInitialPartitionRowCapacity() {
	tests := []struct {
		name           string
		rows           int64
		partitionCount int
		expected       int
	}{
		{name: "first low cardinality partition", rows: 32_768, expected: 128},
		{name: "keep cap for 256 partitions", rows: 32_768, partitionCount: 255, expected: 128},
		{name: "round up near max capacity", rows: 32_768, partitionCount: 256, expected: 128},
		{name: "keep growth-safe capacity at boundary", rows: 32_768, partitionCount: 511, expected: 64},
		{name: "round up below boundary", rows: 32_768, partitionCount: 512, expected: 64},
		{name: "estimate 32 rows per partition", rows: 32_768, partitionCount: 1023, expected: 32},
		{name: "one row per partition", rows: 32_768, partitionCount: 32_767, expected: 1},
		{name: "more partitions than rows", rows: 10, partitionCount: 100, expected: 1},
		{name: "zero rows", rows: 0, expected: 1},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			s.Equal(test.expected, initialPartitionRowCapacity(test.rows, test.partitionCount))
		})
	}
}

func (s *FanoutWriterTestSuite) TestPartitionRowCapacityUsesBatchPartitionCount() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "region", Type: arrow.PrimitiveTypes.Int32},
		{Name: "bucket", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	record := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(0), int32(0)},
		{int32(0), int32(1)},
		{int32(1), int32(0)},
		{int32(1), int32(1)},
	})
	defer record.Release()

	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "region", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "bucket", Type: iceberg.PrimitiveTypes.Int32},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "region"},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Transform: iceberg.IdentityTransform{}, Name: "bucket"},
	)

	partitions, err := getRecordPartitions(spec, icebergSchema, record)
	s.Require().NoError(err)
	s.Require().Len(partitions, 4)

	capacities := make([]int, 0, len(partitions))
	for _, partition := range partitions {
		capacities = append(capacities, cap(partition.rows))
	}

	s.ElementsMatch([]int{4, 2, 1, 1}, capacities)
}

func (s *FanoutWriterTestSuite) TestPartitionRowCapacityLateDiscoveryIsGrowthSafe() {
	const (
		rows                      = 32_768
		firstDiscoveredPartitions = 300
		latePartitionStart        = 256
		latePartitionRows         = 128
		latePartitionCount        = firstDiscoveredPartitions - latePartitionStart
		lateRows                  = latePartitionCount * (latePartitionRows - 1)
	)

	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "part", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewInt32Builder(s.mem)
	for row := range rows {
		var value int32
		switch {
		case row < firstDiscoveredPartitions:
			value = int32(row)
		case row < firstDiscoveredPartitions+lateRows:
			value = int32(latePartitionStart + (row-firstDiscoveredPartitions)%latePartitionCount)
		}
		builder.Append(value)
	}
	column := builder.NewArray()
	builder.Release()

	record := array.NewRecordBatch(arrSchema, []arrow.Array{column}, rows)
	column.Release()
	defer record.Release()

	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Int32},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
	})

	partitions, err := getRecordPartitions(spec, icebergSchema, record)
	s.Require().NoError(err)
	s.Require().Len(partitions, firstDiscoveredPartitions)

	partitionByValue := make(map[int32]*partitionInfo, len(partitions))
	for _, partition := range partitions {
		value, ok := partition.partitionRec[0].(int32)
		s.Require().True(ok)
		partitionByValue[value] = partition
	}

	for value := int32(latePartitionStart); value < firstDiscoveredPartitions; value++ {
		partition := partitionByValue[value]
		s.Require().NotNil(partition, "missing partition %d", value)
		s.Len(partition.rows, latePartitionRows)
		s.Equal(maxInitialPartitionRowCapacity, cap(partition.rows))
	}
}

func (s *FanoutWriterTestSuite) TestRecordHasRowBoundedStorage() {
	intSchema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil)
	intRecord := s.createCustomTestRecord(intSchema, [][]any{{int64(1)}})
	defer intRecord.Release()
	s.True(recordHasRowBoundedStorage(intRecord))

	stringSchema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.BinaryTypes.String}}, nil)
	stringRecord := s.createCustomTestRecord(stringSchema, [][]any{{"value"}})
	defer stringRecord.Release()
	s.False(recordHasRowBoundedStorage(stringRecord))

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
	}
	indexBuilder := array.NewInt8Builder(s.mem)
	indexBuilder.Append(0)
	indices := indexBuilder.NewInt8Array()
	indexBuilder.Release()

	dictBuilder := array.NewStringBuilder(s.mem)
	dictBuilder.Append("dictionary value")
	dictionary := dictBuilder.NewStringArray()
	dictBuilder.Release()

	dict := array.NewDictionaryArray(dictType, indices, dictionary)
	indices.Release()
	dictionary.Release()
	defer dict.Release()

	dictSchema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType}}, nil)
	dictRecord := array.NewRecordBatch(dictSchema, []arrow.Array{dict}, 1)
	defer dictRecord.Release()
	s.False(recordHasRowBoundedStorage(dictRecord))
}

func (s *FanoutWriterTestSuite) TestContiguousSliceHasBoundedRetention() {
	tests := []struct {
		name        string
		start       int64
		end         int64
		numRows     int64
		wantBounded bool
	}{
		{name: "small partial range", start: 1, end: 2, numRows: 5},
		{name: "just below half", start: 1, end: 3, numRows: 5},
		{name: "half", start: 1, end: 3, numRows: 4, wantBounded: true},
		{name: "more than half", start: 1, end: 4, numRows: 5, wantBounded: true},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			s.Equal(test.wantBounded, contiguousSliceHasBoundedRetention(test.start, test.end, test.numRows))
		})
	}
}

func (s *FanoutWriterTestSuite) TestPartitionBatchByKeyCopiesVariableWidthPartialSlices() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "payload", Type: arrow.BinaryTypes.String},
	}, nil)
	record := s.createSkewedTestRecord(arrSchema, 4, 0, 2, 1024, 1)
	defer record.Release()

	partitionBatch := partitionBatchByKey(s.ctx)
	partitioned, err := partitionBatch(record, []int64{2, 3})
	s.Require().NoError(err)
	defer partitioned.Release()

	s.NotSame(record.Column(0).Data().Buffers()[1], partitioned.Column(0).Data().Buffers()[1])
	s.NotSame(record.Column(1).Data().Buffers()[2], partitioned.Column(1).Data().Buffers()[2])
	values := partitioned.Column(1).(*array.String)
	s.Equal([]string{"s", "s"}, []string{values.Value(0), values.Value(1)})
}

func (s *FanoutWriterTestSuite) TestMaterializeDictionaryColumnsReturnsOriginalRecordWithoutDictionaries() {
	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil)
	record := s.createCustomTestRecord(arrSchema, [][]any{{int64(1)}, {int64(2)}})
	defer record.Release()

	record.Retain()
	materialized, err := materializeDictionaryColumns(s.ctx, record, arrow.Metadata{})
	s.Require().NoError(err)
	s.Same(record, materialized)
	materialized.Release()
}

func (s *FanoutWriterTestSuite) TestPartitionBatchByKeyMaterializesDictionaryPartialSlices() {
	largeValue := strings.Repeat("l", 16*1024)

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
	}
	indexBuilder := array.NewInt8Builder(s.mem)
	indexBuilder.AppendValues([]int8{0, 1, 1, 1}, nil)
	indices := indexBuilder.NewInt8Array()
	indexBuilder.Release()

	dictBuilder := array.NewStringBuilder(s.mem)
	dictBuilder.Append(largeValue)
	dictBuilder.Append("small dictionary value")
	dictionary := dictBuilder.NewStringArray()
	dictBuilder.Release()
	originalValuesBuffer := dictionary.Data().Buffers()[2]

	dict := array.NewDictionaryArray(dictType, indices, dictionary)
	indices.Release()
	dictionary.Release()

	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType}}, nil)
	recordMetadata := arrow.MetadataFrom(map[string]string{"record": "metadata"})
	record := array.NewRecordBatchWithMetadata(arrSchema, []arrow.Array{dict}, 4, recordMetadata)
	dict.Release()
	defer record.Release()

	partitionBatch := partitionBatchByKey(s.ctx)
	partitioned, err := partitionBatch(record, []int64{2, 3})
	s.Require().NoError(err)
	defer partitioned.Release()

	s.Equal(arrow.STRING, partitioned.Column(0).DataType().ID())
	s.NotSame(originalValuesBuffer, partitioned.Column(0).Data().Buffers()[2])
	metadataRecord, ok := partitioned.(arrow.RecordBatchWithMetadata)
	s.Require().True(ok)
	recordMetadataValue, ok := metadataRecord.Metadata().GetValue("record")
	s.Require().True(ok)
	s.Equal("metadata", recordMetadataValue)
	values := partitioned.Column(0).(*array.String)
	s.Equal([]string{"small dictionary value", "small dictionary value"}, []string{values.Value(0), values.Value(1)})
}

func (s *FanoutWriterTestSuite) TestPartitionBatchByKeyMaterializesDictionaryColumnsAcrossColumns() {
	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
	}
	indexBuilder := array.NewInt8Builder(s.mem)
	indexBuilder.AppendValues([]int8{0, 1, 1, 1}, nil)
	indices := indexBuilder.NewInt8Array()
	indexBuilder.Release()

	dictBuilder := array.NewStringBuilder(s.mem)
	dictBuilder.Append("large dictionary value")
	dictBuilder.Append("small dictionary value")
	dictionary := dictBuilder.NewStringArray()
	dictBuilder.Release()

	dict := array.NewDictionaryArray(dictType, indices, dictionary)
	indices.Release()
	dictionary.Release()

	idBuilder := array.NewInt64Builder(s.mem)
	idBuilder.AppendValues([]int64{10, 11, 12, 13}, nil)
	ids := idBuilder.NewInt64Array()
	idBuilder.Release()

	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "value", Type: dictType},
	}, nil)
	record := array.NewRecordBatch(arrSchema, []arrow.Array{ids, dict}, 4)
	ids.Release()
	dict.Release()
	defer record.Release()

	partitioned, err := partitionBatchByKey(s.ctx)(record, []int64{2, 3})
	s.Require().NoError(err)
	defer partitioned.Release()

	s.Equal(arrow.INT64, partitioned.Column(0).DataType().ID())
	ids = partitioned.Column(0).(*array.Int64)
	s.Equal([]int64{12, 13}, []int64{ids.Value(0), ids.Value(1)})
	s.Equal(arrow.STRING, partitioned.Column(1).DataType().ID())
	values := partitioned.Column(1).(*array.String)
	s.Equal([]string{"small dictionary value", "small dictionary value"}, []string{values.Value(0), values.Value(1)})
}

func (s *FanoutWriterTestSuite) TestPartitionBatchByKeyMaterializesNestedDictionaryPartialSlices() {
	largeValue := strings.Repeat("l", 16*1024)

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
	}
	indexBuilder := array.NewInt8Builder(s.mem)
	indexBuilder.AppendValues([]int8{0, 1, 1, 1}, nil)
	indices := indexBuilder.NewInt8Array()
	indexBuilder.Release()

	dictBuilder := array.NewStringBuilder(s.mem)
	dictBuilder.Append(largeValue)
	dictBuilder.Append("small nested dictionary value")
	dictionary := dictBuilder.NewStringArray()
	dictBuilder.Release()
	originalValuesBuffer := dictionary.Data().Buffers()[2]

	dict := array.NewDictionaryArray(dictType, indices, dictionary)
	indices.Release()
	dictionary.Release()

	structFields := []arrow.Field{{Name: "value", Type: dictType}}
	nested, err := array.NewStructArrayWithFields([]arrow.Array{dict}, structFields)
	s.Require().NoError(err)
	dict.Release()

	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "nested", Type: nested.DataType()}}, nil)
	record := array.NewRecordBatch(arrSchema, []arrow.Array{nested}, 4)
	nested.Release()
	defer record.Release()

	partitionBatch := partitionBatchByKey(s.ctx)
	partitioned, err := partitionBatch(record, []int64{2, 3})
	s.Require().NoError(err)
	defer partitioned.Release()

	values := partitioned.Column(0).(*array.Struct).Field(0).(*array.String)
	s.Equal(arrow.STRING, values.DataType().ID())
	s.NotSame(originalValuesBuffer, values.Data().Buffers()[2])
	s.Equal([]string{"small nested dictionary value", "small nested dictionary value"}, []string{values.Value(0), values.Value(1)})
}

func (s *FanoutWriterTestSuite) TestPartitionBatchByKeyMaterializesNestedDictionaryContainers() {
	const rowCount = 4

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
	}
	newDictionary := func() (*array.Dictionary, *memory.Buffer) {
		indexBuilder := array.NewInt8Builder(s.mem)
		indexBuilder.AppendValues([]int8{0, 1, 1, 1}, nil)
		indices := indexBuilder.NewInt8Array()
		indexBuilder.Release()

		dictBuilder := array.NewStringBuilder(s.mem)
		dictBuilder.Append(strings.Repeat("l", 16*1024))
		dictBuilder.Append("small container dictionary value")
		dictionary := dictBuilder.NewStringArray()
		dictBuilder.Release()
		originalValuesBuffer := dictionary.Data().Buffers()[2]

		dict := array.NewDictionaryArray(dictType, indices, dictionary)
		indices.Release()
		dictionary.Release()

		return dict, originalValuesBuffer
	}
	newOffsets := func() *array.Int32 {
		offsetBuilder := array.NewInt32Builder(s.mem)
		offsetBuilder.AppendValues([]int32{0, 1, 2, 3, 4}, nil)
		offsets := offsetBuilder.NewInt32Array()
		offsetBuilder.Release()

		return offsets
	}

	s.Run("list", func() {
		dict, originalValuesBuffer := newDictionary()
		offsets := newOffsets()
		listType := arrow.ListOf(dictType)
		listData := array.NewData(listType, rowCount, []*memory.Buffer{nil, offsets.Data().Buffers()[1]}, []arrow.ArrayData{dict.Data()}, 0, 0)
		list := array.NewListData(listData)
		listData.Release()
		offsets.Release()
		dict.Release()

		record := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "values", Type: listType}}, nil), []arrow.Array{list}, rowCount)
		list.Release()
		defer record.Release()

		partitioned, err := partitionBatchByKey(s.ctx)(record, []int64{2, 3})
		s.Require().NoError(err)
		defer partitioned.Release()

		values := partitioned.Column(0).(*array.List).ListValues().(*array.String)
		s.Equal(arrow.STRING, values.DataType().ID())
		s.NotSame(originalValuesBuffer, values.Data().Buffers()[2])
		s.Equal([]string{"small container dictionary value", "small container dictionary value"}, []string{values.Value(0), values.Value(1)})
	})

	s.Run("map", func() {
		dict, originalValuesBuffer := newDictionary()
		keysBuilder := array.NewStringBuilder(s.mem)
		keysBuilder.AppendValues([]string{"a", "b", "c", "d"}, nil)
		keys := keysBuilder.NewStringArray()
		keysBuilder.Release()

		entryFields := []arrow.Field{
			{Name: "key", Type: arrow.BinaryTypes.String},
			{Name: "value", Type: dictType, Nullable: true},
		}
		entries, err := array.NewStructArrayWithFields([]arrow.Array{keys, dict}, entryFields)
		s.Require().NoError(err)
		keys.Release()
		dict.Release()

		offsets := newOffsets()
		mapType := arrow.MapOfFields(entryFields[0], entryFields[1])
		mapData := array.NewData(mapType, rowCount, []*memory.Buffer{nil, offsets.Data().Buffers()[1]}, []arrow.ArrayData{entries.Data()}, 0, 0)
		mapArray := array.NewMapData(mapData)
		mapData.Release()
		offsets.Release()
		entries.Release()

		record := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "values", Type: mapType}}, nil), []arrow.Array{mapArray}, rowCount)
		mapArray.Release()
		defer record.Release()

		partitioned, err := partitionBatchByKey(s.ctx)(record, []int64{2, 3})
		s.Require().NoError(err)
		defer partitioned.Release()

		values := partitioned.Column(0).(*array.Map).Items().(*array.String)
		s.Equal(arrow.STRING, values.DataType().ID())
		s.NotSame(originalValuesBuffer, values.Data().Buffers()[2])
		s.Equal([]string{"small container dictionary value", "small container dictionary value"}, []string{values.Value(0), values.Value(1)})
	})
}

func (s *FanoutWriterTestSuite) TestPartitionBatchByKeyBoundsQueuedWriterMemoryForSkewedPayload() {
	const (
		inputRows         = 256
		largePayloadRows  = inputRows / 2
		largePayloadSize  = 16 * 1024
		smallPayloadSize  = 1
		selectedRowsCount = inputRows / 2
	)

	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "payload", Type: arrow.BinaryTypes.String},
	}, nil)

	probe := s.createSkewedTestRecord(arrSchema, inputRows, 0, largePayloadRows, largePayloadSize, smallPayloadSize)
	fullBatchBytes := s.mem.CurrentAlloc()
	probe.Release()

	writer := &RollingDataWriter{
		recordCh: make(chan arrow.RecordBatch, rollingDataWriterQueueCapacity),
		errorCh:  make(chan error, 1),
		ctx:      s.ctx,
	}
	defer func() {
		for len(writer.recordCh) > 0 {
			(<-writer.recordCh).Release()
		}
	}()

	partitionBatch := partitionBatchByKey(s.ctx)
	selectedRows := make([]int64, selectedRowsCount)
	for i := range selectedRows {
		selectedRows[i] = int64(largePayloadRows + i)
	}

	peakBytes := 0
	for batch := range rollingDataWriterQueueCapacity {
		record := s.createSkewedTestRecord(arrSchema, inputRows, int64(batch*inputRows), largePayloadRows, largePayloadSize, smallPayloadSize)
		partitioned, err := partitionBatch(record, selectedRows)
		s.Require().NoError(err)

		s.Require().NoError(writer.Add(partitioned))
		partitioned.Release()
		record.Release()

		peakBytes = max(peakBytes, s.mem.CurrentAlloc())
	}

	s.Less(peakBytes, fullBatchBytes*4, "queued partial batches should not retain complete input batches")
}

func (s *FanoutWriterTestSuite) TestPartitionedWriterReusesExtractionPlan() {
	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "value", Type: iceberg.PrimitiveTypes.String},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "part",
	})

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "part", Type: arrow.PrimitiveTypes.Int32},
		{Name: "value", Type: arrow.BinaryTypes.String},
	}, nil)
	firstRecord := s.createCustomTestRecord(arrowSchema, [][]any{{int32(7), "a"}})
	defer firstRecord.Release()

	writer := newPartitionedFanoutWriter(spec, icebergSchema, nil, nil)
	partitions, err := writer.getPartitions(firstRecord)
	s.Require().NoError(err)
	s.Require().Len(partitions, 1)
	s.Equal(int32(7), partitions[0].partitionRec.Get(0))
	firstPlan := writer.plan
	s.Require().NotNil(firstPlan)

	equivalentSchema := arrow.NewSchema(arrowSchema.Fields(), nil)
	secondRecord := s.createCustomTestRecord(equivalentSchema, [][]any{{int32(8), "b"}})
	defer secondRecord.Release()

	partitions, err = writer.getPartitions(secondRecord)
	s.Require().NoError(err)
	s.Require().Len(partitions, 1)
	s.Equal(int32(8), partitions[0].partitionRec.Get(0))
	s.Same(firstPlan, writer.plan)
}

func (s *FanoutWriterTestSuite) TestPartitionedWriterRebuildsPlanForDivergentSchemas() {
	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "value", Type: iceberg.PrimitiveTypes.String},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "part",
	})

	firstSchema := arrow.NewSchema([]arrow.Field{
		{Name: "part", Type: arrow.PrimitiveTypes.Int32},
		{Name: "value", Type: arrow.BinaryTypes.String},
	}, nil)
	firstRecord := s.createCustomTestRecord(firstSchema, [][]any{{int32(7), "first"}})
	defer firstRecord.Release()

	writer := newPartitionedFanoutWriter(spec, icebergSchema, nil, nil)
	partitions, err := writer.getPartitions(firstRecord)
	s.Require().NoError(err)
	s.Require().Len(partitions, 1)
	s.Equal(int32(7), partitions[0].partitionRec.Get(0))

	secondSchema := arrow.NewSchema([]arrow.Field{
		{Name: "value", Type: arrow.BinaryTypes.String},
		{Name: "part", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	secondRecord := s.createCustomTestRecord(secondSchema, [][]any{{"second", int32(8)}})
	defer secondRecord.Release()

	partitions, err = writer.getPartitions(secondRecord)
	s.Require().NoError(err)
	s.Require().Len(partitions, 1)
	s.Equal(int32(8), partitions[0].partitionRec.Get(0))
}

func (s *FanoutWriterTestSuite) TestPartitionExtractionPlanMatchesSchema() {
	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "value", Type: iceberg.PrimitiveTypes.String},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "part",
	})

	originalSchema := arrow.NewSchema([]arrow.Field{
		{Name: "part", Type: arrow.PrimitiveTypes.Int32},
		{Name: "value", Type: arrow.BinaryTypes.String},
	}, nil)
	plan, err := newPartitionExtractionPlan(spec, icebergSchema, originalSchema)
	s.Require().NoError(err)

	tests := []struct {
		name   string
		schema *arrow.Schema
		match  bool
	}{
		{name: "same schema pointer", schema: originalSchema, match: true},
		{name: "equivalent schema", schema: arrow.NewSchema(originalSchema.Fields(), nil), match: true},
		{
			name: "reordered fields",
			schema: arrow.NewSchema([]arrow.Field{
				{Name: "value", Type: arrow.BinaryTypes.String},
				{Name: "part", Type: arrow.PrimitiveTypes.Int32},
			}, nil),
			match: false,
		},
		{
			name: "added field",
			schema: arrow.NewSchema([]arrow.Field{
				{Name: "part", Type: arrow.PrimitiveTypes.Int32},
				{Name: "value", Type: arrow.BinaryTypes.String},
				{Name: "extra", Type: arrow.FixedWidthTypes.Boolean},
			}, nil),
			match: false,
		},
		{
			name: "changed field type",
			schema: arrow.NewSchema([]arrow.Field{
				{Name: "part", Type: arrow.PrimitiveTypes.Int64},
				{Name: "value", Type: arrow.BinaryTypes.String},
			}, nil),
			match: false,
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			s.Equal(test.match, plan.matchesSchema(test.schema))
		})
	}
}

func (s *FanoutWriterTestSuite) TestPartitionExtractionPlanHandlesReorderedRecordSchema() {
	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "value", Type: iceberg.PrimitiveTypes.String},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "part",
	})

	originalSchema := arrow.NewSchema([]arrow.Field{
		{Name: "part", Type: arrow.PrimitiveTypes.Int32},
		{Name: "value", Type: arrow.BinaryTypes.String},
	}, nil)
	plan, err := newPartitionExtractionPlan(spec, icebergSchema, originalSchema)
	s.Require().NoError(err)
	s.Equal([]int{0}, plan.fields[0].columnPath)

	reorderedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "value", Type: arrow.BinaryTypes.String},
		{Name: "part", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	record := s.createCustomTestRecord(reorderedSchema, [][]any{{"a", int32(7)}, {"b", int32(8)}})
	defer record.Release()

	partitions, err := plan.getRecordPartitions(record)
	s.Require().NoError(err)
	s.Require().Len(partitions, 2)
	values := []int32{
		partitions[0].partitionRec.Get(0).(int32),
		partitions[1].partitionRec.Get(0).(int32),
	}
	s.ElementsMatch([]int32{7, 8}, values)
}

func (s *FanoutWriterTestSuite) TestPartitionExtractionPlanSourceFieldPaths() {
	s.Run("nested struct field", func() {
		// "payload" is a struct column; the partition source field ("event_time",
		// iceberg field ID 2) lives inside it rather than at the top level.
		icebergSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "payload", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "event_time", Type: iceberg.PrimitiveTypes.Int32},
			)},
		)
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "event_time",
		})

		structType := arrow.StructOf(arrow.Field{Name: "event_time", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "payload", Type: structType, Nullable: true},
		}, nil)

		plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
		s.Require().NoError(err)
		s.Equal([]int{0, 0}, plan.fields[0].columnPath)

		bldr := array.NewRecordBuilder(s.mem, arrowSchema)
		defer bldr.Release()
		structBldr := bldr.Field(0).(*array.StructBuilder)
		eventTimeBldr := structBldr.FieldBuilder(0).(*array.Int32Builder)

		structBldr.Append(true)
		eventTimeBldr.Append(7)

		structBldr.Append(true)
		eventTimeBldr.Append(8)

		structBldr.Append(false) // null struct row -> partition value should be nil
		eventTimeBldr.AppendNull()

		structBldr.Append(true) // non-null struct, null leaf -> partition value should still be nil
		eventTimeBldr.AppendNull()

		record := bldr.NewRecordBatch()
		defer record.Release()

		partitions, err := plan.getRecordPartitions(record)
		s.Require().NoError(err)
		s.Require().Len(partitions, 3)

		values := make(map[any][]int64)
		for _, p := range partitions {
			values[p.partitionRec.Get(0)] = p.rows
		}
		s.Equal([]int64{0}, values[int32(7)])
		s.Equal([]int64{1}, values[int32(8)])
		s.Equal([]int64{2, 3}, values[nil])
	})

	s.Run("literal dot in top-level name", func() {
		icebergSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "user.name", Type: iceberg.PrimitiveTypes.String},
		)
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "user.name",
		})

		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "user.name", Type: arrow.BinaryTypes.String},
		}, nil)

		plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
		s.Require().NoError(err)
		s.Equal([]int{0}, plan.fields[0].columnPath)

		record := s.createCustomTestRecord(arrowSchema, [][]any{{"alice"}, {"bob"}})
		defer record.Release()

		partitions, err := plan.getRecordPartitions(record)
		s.Require().NoError(err)
		s.Require().Len(partitions, 2)
		values := []string{
			partitions[0].partitionRec.Get(0).(string),
			partitions[1].partitionRec.Get(0).(string),
		}
		s.ElementsMatch([]string{"alice", "bob"}, values)
	})

	s.Run("mixed top-level, literal-dot, and nested sources", func() {
		icebergSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "region", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: 2, Name: "user.name", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: 3, Name: "payload", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 4, Name: "event_time", Type: iceberg.PrimitiveTypes.Int32},
			)},
		)
		spec := iceberg.NewPartitionSpec(
			iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "region"},
			iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Transform: iceberg.IdentityTransform{}, Name: "user.name"},
			iceberg.PartitionField{SourceIDs: []int{4}, FieldID: 1002, Transform: iceberg.IdentityTransform{}, Name: "event_time"},
		)

		structType := arrow.StructOf(arrow.Field{Name: "event_time", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
		// Arrow field order deliberately differs from iceberg field order, so
		// resolution must go by name rather than position.
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "user.name", Type: arrow.BinaryTypes.String},
			{Name: "region", Type: arrow.BinaryTypes.String},
			{Name: "payload", Type: structType, Nullable: true},
		}, nil)

		plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
		s.Require().NoError(err)
		s.Require().Len(plan.fields, 3)
		s.Equal([]int{1}, plan.fields[0].columnPath)
		s.Equal([]int{0}, plan.fields[1].columnPath)
		s.Equal([]int{2, 0}, plan.fields[2].columnPath)

		bldr := array.NewRecordBuilder(s.mem, arrowSchema)
		defer bldr.Release()
		userNameBldr := bldr.Field(0).(*array.StringBuilder)
		regionBldr := bldr.Field(1).(*array.StringBuilder)
		structBldr := bldr.Field(2).(*array.StructBuilder)
		eventTimeBldr := structBldr.FieldBuilder(0).(*array.Int32Builder)

		userNameBldr.Append("alice")
		regionBldr.Append("us")
		structBldr.Append(true)
		eventTimeBldr.Append(7)

		userNameBldr.Append("bob")
		regionBldr.Append("eu")
		structBldr.Append(true)
		eventTimeBldr.Append(8)

		record := bldr.NewRecordBatch()
		defer record.Release()

		partitions, err := plan.getRecordPartitions(record)
		s.Require().NoError(err)
		s.Require().Len(partitions, 2)

		type key struct {
			region    string
			userName  string
			eventTime int32
		}
		got := make(map[key][]int64)
		for _, p := range partitions {
			got[key{
				region:    p.partitionRec.Get(0).(string),
				userName:  p.partitionRec.Get(1).(string),
				eventTime: p.partitionRec.Get(2).(int32),
			}] = p.rows
		}
		s.Equal([]int64{0}, got[key{region: "us", userName: "alice", eventTime: 7}])
		s.Equal([]int64{1}, got[key{region: "eu", userName: "bob", eventTime: 8}])
	})

	s.Run("three levels of nesting", func() {
		icebergSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "c", Type: iceberg.NewStructType(
						iceberg.NestedField{ID: 4, Name: "event_time", Type: iceberg.PrimitiveTypes.Int32},
					)},
				)},
			)},
		)
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{4}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "event_time",
		})

		cType := arrow.StructOf(arrow.Field{Name: "event_time", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
		bType := arrow.StructOf(arrow.Field{Name: "c", Type: cType, Nullable: true})
		aType := arrow.StructOf(arrow.Field{Name: "b", Type: bType, Nullable: true})
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "a", Type: aType, Nullable: true},
		}, nil)

		plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
		s.Require().NoError(err)
		s.Equal([]int{0, 0, 0, 0}, plan.fields[0].columnPath)

		bldr := array.NewRecordBuilder(s.mem, arrowSchema)
		defer bldr.Release()
		aBldr := bldr.Field(0).(*array.StructBuilder)
		bBldr := aBldr.FieldBuilder(0).(*array.StructBuilder)
		cBldr := bBldr.FieldBuilder(0).(*array.StructBuilder)
		eventTimeBldr := cBldr.FieldBuilder(0).(*array.Int32Builder)

		aBldr.Append(true)
		bBldr.Append(true)
		cBldr.Append(true)
		eventTimeBldr.Append(7)

		aBldr.Append(true)
		bBldr.Append(true)
		cBldr.Append(true)
		eventTimeBldr.Append(8)

		aBldr.Append(true) // middle struct ("b") is null -> partition value should be nil
		bBldr.Append(false)
		cBldr.Append(false)
		eventTimeBldr.AppendNull()

		record := bldr.NewRecordBatch()
		defer record.Release()

		partitions, err := plan.getRecordPartitions(record)
		s.Require().NoError(err)
		s.Require().Len(partitions, 3)

		values := make(map[any][]int64)
		for _, p := range partitions {
			values[p.partitionRec.Get(0)] = p.rows
		}
		s.Equal([]int64{0}, values[int32(7)])
		s.Equal([]int64{1}, values[int32(8)])
		s.Equal([]int64{2}, values[nil])
	})

	s.Run("literal dot in nested field name", func() {
		icebergSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "payload", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "user.name", Type: iceberg.PrimitiveTypes.String},
			)},
		)
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "user.name",
		})

		structType := arrow.StructOf(arrow.Field{Name: "user.name", Type: arrow.BinaryTypes.String, Nullable: true})
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "payload", Type: structType, Nullable: true},
		}, nil)

		plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
		s.Require().NoError(err)
		s.Equal([]int{0, 0}, plan.fields[0].columnPath)

		bldr := array.NewRecordBuilder(s.mem, arrowSchema)
		defer bldr.Release()
		structBldr := bldr.Field(0).(*array.StructBuilder)
		nameBldr := structBldr.FieldBuilder(0).(*array.StringBuilder)

		structBldr.Append(true)
		nameBldr.Append("alice")

		structBldr.Append(true)
		nameBldr.Append("bob")

		record := bldr.NewRecordBatch()
		defer record.Release()

		partitions, err := plan.getRecordPartitions(record)
		s.Require().NoError(err)
		s.Require().Len(partitions, 2)
		values := []string{
			partitions[0].partitionRec.Get(0).(string),
			partitions[1].partitionRec.Get(0).(string),
		}
		s.ElementsMatch([]string{"alice", "bob"}, values)
	})

	s.Run("mistyped intermediate struct errors", func() {
		icebergSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.NewStructType(
					iceberg.NestedField{ID: 3, Name: "event_time", Type: iceberg.PrimitiveTypes.Int32},
				)},
			)},
		)
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{3}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "event_time",
		})

		structTypeC := arrow.StructOf(arrow.Field{Name: "event_time", Type: arrow.PrimitiveTypes.Int32, Nullable: true})

		leafBldr := array.NewInt32Builder(s.mem)
		leafBldr.AppendValues([]int32{42, 43}, nil)
		mistyped := leafBldr.NewInt32Array()
		leafBldr.Release()
		defer mistyped.Release()

		// n.b. field "b" is *declared* as a struct, but the actual data contains an int32 array
		structAType := arrow.StructOf(arrow.Field{Name: "b", Type: structTypeC, Nullable: true})
		structAData := array.NewData(structAType, mistyped.Len(), []*memory.Buffer{nil}, []arrow.ArrayData{mistyped.Data()}, 0, 0)
		defer structAData.Release()
		structA := array.NewStructData(structAData)
		defer structA.Release()

		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "a", Type: structAType, Nullable: true}}, nil)
		record := array.NewRecordBatch(arrowSchema, []arrow.Array{structA}, int64(structA.Len()))
		defer record.Release()

		plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
		s.Require().NoError(err)

		_, err = plan.getRecordPartitions(record)
		s.Require().Error(err)
	})
}

func (s *FanoutWriterTestSuite) TestPartitionBatchByKeyFastPaths() {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil)
	record := s.createCustomTestRecord(arrowSchema, [][]any{{int64(0)}, {int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}})
	defer record.Release()

	partitionBatch := partitionBatchByKey(s.ctx)

	full, err := partitionBatch(record, []int64{0, 1, 2, 3, 4})
	s.Require().NoError(err)
	s.Same(record, full)
	full.Release()

	contiguous, err := partitionBatch(record, []int64{1, 2, 3})
	s.Require().NoError(err)
	defer contiguous.Release()
	s.Same(record.Column(0).Data().Buffers()[1], contiguous.Column(0).Data().Buffers()[1])
	s.Equal(int64(3), contiguous.NumRows())
	contiguousValues := contiguous.Column(0).(*array.Int64)
	s.Equal([]int64{1, 2, 3}, []int64{
		contiguousValues.Value(0), contiguousValues.Value(1), contiguousValues.Value(2),
	})

	narrow, err := partitionBatch(record, []int64{1})
	s.Require().NoError(err)
	defer narrow.Release()
	s.NotSame(record.Column(0).Data().Buffers()[1], narrow.Column(0).Data().Buffers()[1])

	s.Equal(int64(1), narrow.NumRows())
	narrowValues := narrow.Column(0).(*array.Int64)
	s.Equal(int64(1), narrowValues.Value(0))

	scattered, err := partitionBatch(record, []int64{0, 2, 4})
	s.Require().NoError(err)
	defer scattered.Release()
	s.Equal(int64(3), scattered.NumRows())
	scatteredValues := scattered.Column(0).(*array.Int64)
	s.Equal([]int64{0, 2, 4}, []int64{
		scatteredValues.Value(0), scatteredValues.Value(1), scatteredValues.Value(2),
	})

	empty, err := partitionBatch(record, nil)
	s.Require().NoError(err)
	defer empty.Release()
	s.Zero(empty.NumRows())

	emptyRecord := s.createCustomTestRecord(arrowSchema, nil)
	defer emptyRecord.Release()
	emptyFull, err := partitionBatch(emptyRecord, nil)
	s.Require().NoError(err)
	s.Same(emptyRecord, emptyFull)
	emptyFull.Release()

	_, err = partitionBatch(record, []int64{4, 5})
	s.Error(err)
}

func (s *FanoutWriterTestSuite) TestContiguousRowRangeRejectsInvalidRanges() {
	tests := []struct {
		name    string
		indices []int64
		rows    int64
		start   int64
		end     int64
		ok      bool
	}{
		{name: "empty", rows: 5},
		{name: "single", indices: []int64{2}, rows: 5, start: 2, end: 3, ok: true},
		{name: "full", indices: []int64{0, 1, 2, 3, 4}, rows: 5, start: 0, end: 5, ok: true},
		{name: "gap", indices: []int64{1, 3}, rows: 5},
		{name: "descending", indices: []int64{2, 1}, rows: 5},
		{name: "negative", indices: []int64{-1}, rows: 5},
		{name: "past end", indices: []int64{4, 5}, rows: 5},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			start, end, ok := contiguousRowRange(test.indices, test.rows)
			s.Equal(test.ok, ok)
			s.Equal(test.start, start)
			s.Equal(test.end, end)
		})
	}
}

func (s *FanoutWriterTestSuite) TestPartitionBatchByKeyBoundsQueuedWriterMemory() {
	const inputRows = 4096
	const payloadSize = 128

	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "payload", Type: arrow.BinaryTypes.String},
	}, nil)

	probe := s.createLargeTestRecord(arrSchema, inputRows, 0, payloadSize)
	fullBatchBytes := s.mem.CurrentAlloc()
	probe.Release()

	writer := &RollingDataWriter{
		recordCh: make(chan arrow.RecordBatch, rollingDataWriterQueueCapacity),
		errorCh:  make(chan error, 1),
		ctx:      s.ctx,
	}
	defer func() {
		for len(writer.recordCh) > 0 {
			(<-writer.recordCh).Release()
		}
	}()

	partitionBatch := partitionBatchByKey(s.ctx)
	peakBytes := 0
	for batch := range rollingDataWriterQueueCapacity {
		record := s.createLargeTestRecord(arrSchema, inputRows, int64(batch*inputRows), payloadSize)
		partitioned, err := partitionBatch(record, []int64{inputRows / 2})
		s.Require().NoError(err)

		s.Require().NoError(writer.Add(partitioned))
		partitioned.Release()
		record.Release()

		peakBytes = max(peakBytes, s.mem.CurrentAlloc())
	}

	s.Less(peakBytes, fullBatchBytes*4, "queued partial batches should not retain complete input batches")
}

func (s *FanoutWriterTestSuite) TestBoundPartitionTransformsMatchGenericApply() {
	unknown, err := iceberg.ParseTransform("custom-transform")
	s.Require().NoError(err)

	tests := []struct {
		name       string
		transform  iceberg.Transform
		sourceType iceberg.Type
		value      iceberg.Literal
		fallback   bool
	}{
		{
			name: "identity", transform: iceberg.IdentityTransform{},
			sourceType: iceberg.PrimitiveTypes.Int64, value: iceberg.Int64Literal(34),
		},
		{
			name: "void", transform: iceberg.VoidTransform{},
			sourceType: iceberg.PrimitiveTypes.String, value: iceberg.StringLiteral("abc"),
		},
		{
			name: "bucket", transform: iceberg.BucketTransform{NumBuckets: 16},
			sourceType: iceberg.PrimitiveTypes.String, value: iceberg.StringLiteral("abc"),
		},
		{
			name: "truncate", transform: iceberg.TruncateTransform{Width: 3},
			sourceType: iceberg.PrimitiveTypes.String, value: iceberg.StringLiteral("abcdef"),
		},
		{
			name: "year", transform: iceberg.YearTransform{},
			sourceType: iceberg.PrimitiveTypes.Date, value: iceberg.DateLiteral(19_358),
		},
		{
			name: "month", transform: iceberg.MonthTransform{},
			sourceType: iceberg.PrimitiveTypes.Timestamp, value: iceberg.TimestampLiteral(1_672_531_200_000_000),
		},
		{
			name: "day nanoseconds", transform: iceberg.DayTransform{},
			sourceType: iceberg.PrimitiveTypes.TimestampNs, value: iceberg.TimestampNsLiteral(1_672_531_200_000_000_000),
		},
		{
			name: "hour", transform: iceberg.HourTransform{},
			sourceType: iceberg.PrimitiveTypes.Timestamp, value: iceberg.TimestampLiteral(1_672_531_200_000_000),
		},
		{
			name: "invalid truncate fallback", transform: iceberg.TruncateTransform{Width: 0},
			sourceType: iceberg.PrimitiveTypes.String, value: iceberg.StringLiteral("abc"), fallback: true,
		},
		{
			name: "unknown_transform", transform: unknown,
			sourceType: iceberg.PrimitiveTypes.String, value: iceberg.StringLiteral("abc"),
		},
		{
			name: "unsupported bucket source fallback", transform: iceberg.BucketTransform{NumBuckets: 16},
			sourceType: iceberg.PrimitiveTypes.Bool, value: iceberg.BoolLiteral(true), fallback: true,
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			expected := test.transform.Apply(iceberg.Optional[iceberg.Literal]{Valid: true, Val: test.value})
			var expectedValue any
			if expected.Valid {
				expectedValue = expected.Val.Any()
			}

			bound, ok := bindPartitionTransform(test.transform, test.sourceType)
			if test.fallback {
				s.False(ok)

				return
			}

			s.Require().True(ok)
			s.Equal(expectedValue, bound(test.value.Any()))
		})
	}
}

func (s *FanoutWriterTestSuite) TestBoundPartitionTransformsMatchArrowValues() {
	buildDecimal := func() arrow.Array {
		builder := array.NewDecimal128Builder(s.mem, &arrow.Decimal128Type{Precision: 10, Scale: 2})
		for _, value := range []string{"-123.45", "67.89"} {
			decimal, err := arrowdecimal.Decimal128FromString(value, 10, 2)
			s.Require().NoError(err)
			builder.Append(decimal)
		}
		result := builder.NewArray()
		builder.Release()

		return result
	}

	tests := []struct {
		name       string
		sourceType iceberg.Type
		transform  iceberg.Transform
		build      func() arrow.Array
	}{
		{
			name:       "bucket int32",
			sourceType: iceberg.PrimitiveTypes.Int32,
			transform:  iceberg.BucketTransform{NumBuckets: 16},
			build: func() arrow.Array {
				builder := array.NewInt32Builder(s.mem)
				builder.AppendValues([]int32{-7, 34}, nil)
				result := builder.NewArray()
				builder.Release()

				return result
			},
		},
		{
			name:       "bucket date",
			sourceType: iceberg.PrimitiveTypes.Date,
			transform:  iceberg.BucketTransform{NumBuckets: 16},
			build: func() arrow.Array {
				builder := array.NewDate32Builder(s.mem)
				builder.AppendValues([]arrow.Date32{-7, 19_358}, nil)
				result := builder.NewArray()
				builder.Release()

				return result
			},
		},
		{
			name:       "bucket decimal",
			sourceType: iceberg.MustDecimalTypeOf(10, 2),
			transform:  iceberg.BucketTransform{NumBuckets: 16},
			build:      buildDecimal,
		},
		{
			name:       "truncate decimal",
			sourceType: iceberg.MustDecimalTypeOf(10, 2),
			transform:  iceberg.TruncateTransform{Width: 10},
			build:      buildDecimal,
		},
		{
			name:       "bucket uuid",
			sourceType: iceberg.PrimitiveTypes.UUID,
			transform:  iceberg.BucketTransform{NumBuckets: 16},
			build: func() arrow.Array {
				builder := extensions.NewUUIDBuilder(s.mem)
				builder.AppendBytes(uuid.MustParse("12345678-9abc-def0-1234-56789abcdef0"))
				builder.AppendBytes(uuid.MustParse("fedcba98-7654-3210-fedc-ba9876543210"))
				result := builder.NewArray()
				builder.Release()

				return result
			},
		},
		{
			name:       "bucket fixed",
			sourceType: iceberg.MustFixedTypeOf(4),
			transform:  iceberg.BucketTransform{NumBuckets: 16},
			build: func() arrow.Array {
				builder := array.NewFixedSizeBinaryBuilder(s.mem, &arrow.FixedSizeBinaryType{ByteWidth: 4})
				builder.Append([]byte{1, 2, 3, 4})
				builder.Append([]byte{5, 6, 7, 8})
				result := builder.NewArray()
				builder.Release()

				return result
			},
		},
		{
			name:       "truncate binary",
			sourceType: iceberg.PrimitiveTypes.Binary,
			transform:  iceberg.TruncateTransform{Width: 3},
			build: func() arrow.Array {
				builder := array.NewBinaryBuilder(s.mem, arrow.BinaryTypes.Binary)
				builder.Append([]byte{1, 2, 3, 4})
				builder.Append([]byte{5, 6})
				result := builder.NewArray()
				builder.Release()

				return result
			},
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			column := test.build()
			defer column.Release()

			bound, ok := bindPartitionTransform(test.transform, test.sourceType)
			s.Require().True(ok)
			for row := range column.Len() {
				nativeValue, err := getArrowValueAsIcebergValue(column, row, test.sourceType)
				s.Require().NoError(err)
				literalValue, err := getArrowValueAsIcebergLiteral(column, row, test.sourceType)
				s.Require().NoError(err)

				expected := test.transform.Apply(iceberg.Optional[iceberg.Literal]{Valid: true, Val: literalValue})
				var expectedValue any
				if expected.Valid {
					expectedValue = expected.Val.Any()
				}

				s.Equal(expectedValue, bound(nativeValue), "row %d", row)
			}
		})
	}
}

func (s *FanoutWriterTestSuite) TestArrowDecimalValuesPreserveSign() {
	tests := []struct {
		name       string
		sourceType iceberg.Type
		build      func() arrow.Array
		want       iceberg.Decimal
	}{
		{
			name:       "decimal32",
			sourceType: iceberg.MustDecimalTypeOf(8, 2),
			build: func() arrow.Array {
				builder := array.NewDecimal32Builder(s.mem, &arrow.Decimal32Type{Precision: 8, Scale: 2})
				builder.Append(arrowdecimal.Decimal32(-1234))
				result := builder.NewArray()
				builder.Release()

				return result
			},
			want: iceberg.Decimal{Val: decimal128.FromI64(-1234), Scale: 2},
		},
		{
			name:       "decimal64",
			sourceType: iceberg.MustDecimalTypeOf(18, 2),
			build: func() arrow.Array {
				builder := array.NewDecimal64Builder(s.mem, &arrow.Decimal64Type{Precision: 18, Scale: 2})
				builder.Append(arrowdecimal.Decimal64(-1234))
				result := builder.NewArray()
				builder.Release()

				return result
			},
			want: iceberg.Decimal{Val: decimal128.FromI64(-1234), Scale: 2},
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			column := test.build()
			defer column.Release()

			value, err := getArrowValueAsIcebergValue(column, 0, test.sourceType)
			s.Require().NoError(err)
			s.Equal(test.want, value)
		})
	}
}

func (s *FanoutWriterTestSuite) TestBoundPartitionValueHandlesNull() {
	builder := array.NewInt32Builder(s.mem)
	builder.AppendNull()
	column := builder.NewArray()
	builder.Release()
	defer column.Release()

	valueAt := bindPartitionValue(iceberg.BucketTransform{NumBuckets: 16}, iceberg.PrimitiveTypes.Int32)
	value, err := valueAt(column, 0)
	s.Require().NoError(err)
	s.Nil(value)
}

func (s *FanoutWriterTestSuite) TestPartitionTransformBindingFallsBackForInvalidTransform() {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "part", Type: arrow.BinaryTypes.String}}, nil)
	record := s.createCustomTestRecord(arrowSchema, [][]any{{"abc"}})
	defer record.Release()

	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.String},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "part",
		Transform: iceberg.TruncateTransform{Width: 0},
	})

	partitions, err := getRecordPartitions(spec, icebergSchema, record)
	s.Require().NoError(err)
	s.Require().Len(partitions, 1)
	s.Nil(partitions[0].partitionRec.Get(0))
}

func (s *FanoutWriterTestSuite) TestPartitionTransformBindingRejectsUnsupportedSource() {
	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "part", Type: arrow.FixedWidthTypes.Boolean}}, nil)
	record := s.createCustomTestRecord(arrSchema, [][]any{{true}})
	defer record.Release()

	icebergSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.PrimitiveTypes.Bool},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "part",
		Transform: iceberg.BucketTransform{NumBuckets: 16},
	})

	partitions, err := getRecordPartitions(spec, icebergSchema, record)
	s.Require().ErrorIs(err, iceberg.ErrInvalidTransform)
	s.ErrorContains(err, "invalid source type boolean for transform bucket[16]")
	s.Nil(partitions)
}

func (s *FanoutWriterTestSuite) TestPartitionTransformBindingRejectsMultipleSources() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "first", Type: arrow.BinaryTypes.String},
		{Name: "second", Type: arrow.BinaryTypes.String},
	}, nil)
	record := s.createCustomTestRecord(arrSchema, [][]any{{"a", "b"}})
	defer record.Release()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "first", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "second", Type: iceberg.PrimitiveTypes.String},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1, 2}, FieldID: 1000, Name: "first", Transform: iceberg.IdentityTransform{},
	})

	_, err := getRecordPartitions(spec, schema, record)
	s.Require().ErrorIs(err, iceberg.ErrInvalidTransform)
	s.ErrorContains(err, "multiple source fields")
}

func (s *FanoutWriterTestSuite) TestPartitionTransformBindingNormalizesPointerSource() {
	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "source", Type: arrow.BinaryTypes.String}}, nil)
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "source", Type: &iceberg.StringType{}})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "partition", Transform: iceberg.BucketTransform{NumBuckets: 8},
	})

	_, err := newPartitionExtractionPlan(spec, schema, arrSchema)
	s.Require().NoError(err)
}

type valueSourceTransform struct{ iceberg.IdentityTransform }

func (valueSourceTransform) CanTransform(source iceberg.Type) bool {
	_, ok := source.(iceberg.StringType)

	return ok
}

func (s *FanoutWriterTestSuite) TestPartitionTransformBindingPassesValueToCustomTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{{Name: "source", Type: arrow.BinaryTypes.String}}, nil)
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "source", Type: &iceberg.StringType{}})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "partition", Transform: valueSourceTransform{},
	})

	_, err := newPartitionExtractionPlan(spec, schema, arrSchema)
	s.Require().NoError(err)
}

func (s *FanoutWriterTestSuite) TestVoidTransform() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "nothing", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, nil)

	testRecord := s.createCustomTestRecord(arrSchema, [][]any{
		{int32(1), int32(100)},
		{int32(2), int32(200)},
		{int32(3), int32(300)},
		{int32(4), int32(400)},
		{nil, nil},
	})
	defer testRecord.Release()

	s.testTransformPartition(iceberg.VoidTransform{}, "nothing", "void", testRecord, 1)
}

func (s *FanoutWriterTestSuite) TestPartitionedLogicalTypesRequireIntFieldIDCase() {
	icebergSchema := iceberg.NewSchemaWithIdentifiers(1, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "decimal_col", Type: iceberg.MustDecimalTypeOf(10, 6), Required: true},
		iceberg.NestedField{ID: 3, Name: "time_col", Type: iceberg.PrimitiveTypes.Time, Required: true},
		iceberg.NestedField{ID: 4, Name: "timestamp_col", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
		iceberg.NestedField{ID: 5, Name: "timestamptz_col", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
		iceberg.NestedField{ID: 6, Name: "uuid_col", Type: iceberg.PrimitiveTypes.UUID, Required: true},
		iceberg.NestedField{ID: 7, Name: "date_col", Type: iceberg.PrimitiveTypes.Date, Required: true},
	)

	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 4008, Transform: iceberg.IdentityTransform{}, Name: "decimal_col"},
		iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 4009, Transform: iceberg.IdentityTransform{}, Name: "time_col"},
		iceberg.PartitionField{SourceIDs: []int{4}, FieldID: 4010, Transform: iceberg.IdentityTransform{}, Name: "timestamp_col"},
		iceberg.PartitionField{SourceIDs: []int{5}, FieldID: 4011, Transform: iceberg.IdentityTransform{}, Name: "timestamptz_col"},
		iceberg.PartitionField{SourceIDs: []int{6}, FieldID: 4014, Transform: iceberg.IdentityTransform{}, Name: "uuid_col"},
		iceberg.PartitionField{SourceIDs: []int{7}, FieldID: 4015, Transform: iceberg.IdentityTransform{}, Name: "date_col"},
	)

	loc := filepath.ToSlash(s.T().TempDir())
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	s.Require().NoError(err)

	tbl := New(
		Identifier{"test", "table"},
		meta,
		filepath.Join(loc, "metadata", "v1.metadata.json"),
		func(ctx context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		nil,
	)

	record := s.createComprehensiveTestRecord()
	defer record.Release()
	arrowTable := array.NewTableFromRecords(record.Schema(), []arrow.RecordBatch{record})
	defer arrowTable.Release()

	snapshotProps := iceberg.Properties{
		"operation":  "append",
		"source":     "iceberg-go-fanout-test",
		"timestamp":  strconv.FormatInt(time.Now().Unix(), 10),
		"rows-added": strconv.FormatInt(int64(arrowTable.NumRows()), 10),
	}

	batchSize := int64(record.NumRows())
	txn := tbl.NewTransaction()
	err = txn.AppendTable(s.ctx, arrowTable, batchSize, snapshotProps)
	s.Require().NoError(err, "AppendTable should succeed with all primitive types")
}

func (s *FanoutWriterTestSuite) createComprehensiveTestRecord() arrow.RecordBatch {
	pool := s.mem

	fields := []arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "decimal_col", Type: &arrow.Decimal128Type{Precision: 10, Scale: 6}},
		{Name: "time_col", Type: arrow.FixedWidthTypes.Time64us},
		{Name: "timestamp_col", Type: &arrow.TimestampType{Unit: arrow.Microsecond}},
		{Name: "timestamptz_col", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
		{Name: "uuid_col", Type: extensions.NewUUIDType()},
		{Name: "date_col", Type: arrow.FixedWidthTypes.Date32},
	}
	arrSchema := arrow.NewSchema(fields, nil)

	bldr := array.NewRecordBuilder(pool, arrSchema)
	defer bldr.Release()

	for i := range 4 {
		bldr.Field(0).(*array.Int64Builder).Append(int64(i))
		val := fmt.Sprintf("%d.%06d", 123, i)
		arrowDec, _ := arrowdecimal.Decimal128FromString(val, 10, 6)
		bldr.Field(1).(*array.Decimal128Builder).Append(arrowDec)
		bldr.Field(2).(*array.Time64Builder).Append(arrow.Time64(time.Duration(i * 1_000_000)))
		bldr.Field(3).(*array.TimestampBuilder).Append(arrow.Timestamp(1_600_000_000_000_000 + int64(i)*1_000_000))
		bldr.Field(4).(*array.TimestampBuilder).Append(arrow.Timestamp(1_600_000_000_000_000 + int64(i)*1_000_000))
		bldr.Field(5).(*extensions.UUIDBuilder).AppendBytes(uuid.New())
		bldr.Field(6).(*array.Date32Builder).Append(arrow.Date32(20000 + i))
	}

	return bldr.NewRecordBatch()
}

func (s *FanoutWriterTestSuite) TestGetArrowValueAsIcebergLiteralTime64() {
	// time64[us]: value passes through unchanged.
	usBldr := array.NewTime64Builder(s.mem, &arrow.Time64Type{Unit: arrow.Microsecond})
	defer usBldr.Release()
	usBldr.Append(arrow.Time64(5_000_000))
	usArr := usBldr.NewTime64Array()
	defer usArr.Release()

	lit, err := getArrowValueAsIcebergLiteral(usArr, 0, iceberg.PrimitiveTypes.Time)
	s.Require().NoError(err)
	s.Equal(iceberg.NewLiteral(iceberg.Time(5_000_000)), lit)

	// time64[ns]: explicitly rejected to avoid silently producing wrong partition keys.
	nsBldr := array.NewTime64Builder(s.mem, &arrow.Time64Type{Unit: arrow.Nanosecond})
	defer nsBldr.Release()
	nsBldr.Append(arrow.Time64(5_000_000_000))
	nsArr := nsBldr.NewTime64Array()
	defer nsArr.Release()

	_, err = getArrowValueAsIcebergLiteral(nsArr, 0, iceberg.PrimitiveTypes.Time)
	s.Require().ErrorIs(err, iceberg.ErrInvalidSchema)
	s.Contains(err.Error(), "time64[ns]")
}
