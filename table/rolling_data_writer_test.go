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
	"errors"
	"iter"
	"maps"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"github.com/stretchr/testify/suite"
)

type RollingDataWriterTestSuite struct {
	suite.Suite

	mem memory.Allocator
	ctx context.Context
}

type unsupportedType struct{}

func (unsupportedType) Type() string { return "unsupported" }
func (unsupportedType) String() string {
	return "unsupported"
}

func (unsupportedType) Equals(other iceberg.Type) bool {
	_, ok := other.(unsupportedType)

	return ok
}

func (s *RollingDataWriterTestSuite) SetupTest() {
	s.ctx = context.Background()
	s.mem = memory.NewCheckedAllocator(memory.NewGoAllocator())
}

func TestRollingDataWriter(t *testing.T) {
	suite.Run(t, new(RollingDataWriterTestSuite))
}

func BenchmarkWriterFactoryCacheHit(b *testing.B) {
	for _, partitionCount := range []int{1, 8, 128} {
		b.Run(strconv.Itoa(partitionCount)+"_partitions", func(b *testing.B) {
			factory := &writerFactory{}
			partitions := make([]string, partitionCount)
			values := make([]map[int]any, partitionCount)
			for i := range partitionCount {
				partitions[i] = strconv.Itoa(i)
				values[i] = map[int]any{1000: partitions[i]}
				key, err := canonicalPartitionKey(int32(factory.currentSpec.ID()), values[i])
				if err != nil {
					b.Fatal(err)
				}
				factory.writers.Store(key, &RollingDataWriter{})
			}

			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				var i int
				for pb.Next() {
					writer, err := factory.getOrCreateRollingDataWriter(
						context.Background(), partitions[i%partitionCount], values[i%partitionCount], nil, factory.currentSpec)
					if err != nil || writer == nil {
						b.Fatalf("get existing writer: writer=%v, err=%v", writer, err)
					}
					i++
				}
			})
		})
	}
}

func (s *RollingDataWriterTestSuite) createWriterFactory(loc string, arrSchema *arrow.Schema, targetFileSize int64) (*writerFactory, *iceberg.Schema) {
	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	s.Require().NoError(err)

	spec := iceberg.NewPartitionSpec()
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	s.Require().NoError(err)

	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	s.Require().NoError(err)

	writeUUID := uuid.New()
	args := recordWritingArgs{
		sc:        arrSchema,
		fs:        iceio.LocalFS{},
		writeUUID: &writeUUID,
		counter: func(yield func(int) bool) {
			for i := 0; ; i++ {
				if !yield(i) {
					break
				}
			}
		},
	}

	factory, err := newWriterFactory(loc, args, metaBuilder, icebergSchema, targetFileSize)
	s.Require().NoError(err)

	return factory, icebergSchema
}

func (s *RollingDataWriterTestSuite) buildRecord(arrSchema *arrow.Schema, numRows int) arrow.RecordBatch {
	bldr := array.NewRecordBuilder(s.mem, arrSchema)
	defer bldr.Release()

	for i := range numRows {
		bldr.Field(0).(*array.Int32Builder).Append(int32(i))
		bldr.Field(1).(*array.StringBuilder).Append("value")
	}

	return bldr.NewRecordBatch()
}

func (s *RollingDataWriterTestSuite) createFileWriter(loc string, arrSchema *arrow.Schema, fileName string) tblutils.FileWriter {
	s.T().Helper()

	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	s.Require().NoError(err)

	spec := iceberg.NewPartitionSpec()
	format := tblutils.GetFileFormat(iceberg.ParquetFile)
	writeProps := format.GetWriteProperties(iceberg.Properties{})

	statsCols, err := computeStatsPlan(icebergSchema, iceberg.Properties{})
	s.Require().NoError(err)

	fw, err := format.NewFileWriter(s.ctx, iceio.LocalFS{}, nil, tblutils.WriteFileInfo{
		FileSchema: icebergSchema,
		FileName:   filepath.Join(loc, fileName),
		StatsCols:  statsCols,
		WriteProps: writeProps,
		Spec:       spec,
	}, arrSchema)
	s.Require().NoError(err)

	return fw
}

func (s *RollingDataWriterTestSuite) TestSingleFileUnderTarget() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, arrSchema, 1024*1024)
	defer factory.closeAll()

	outputCh := make(chan iceberg.DataFile, 10)
	writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)

	record := s.buildRecord(arrSchema, 5)
	defer record.Release()

	s.Require().NoError(writer.Add(record))
	s.Require().NoError(writer.closeAndWait())
	close(outputCh)

	var dataFiles []iceberg.DataFile
	for df := range outputCh {
		dataFiles = append(dataFiles, df)
	}

	s.Require().Len(dataFiles, 1)
	s.Equal(int64(5), dataFiles[0].Count())
}

func (s *RollingDataWriterTestSuite) TestRollsMultipleFiles() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, arrSchema, 1)
	defer factory.closeAll()

	outputCh := make(chan iceberg.DataFile, 100)
	writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)

	totalRows := int64(0)
	for range 10 {
		record := s.buildRecord(arrSchema, 50)
		s.Require().NoError(writer.Add(record))
		totalRows += record.NumRows()
		record.Release()
	}

	s.Require().NoError(writer.closeAndWait())
	close(outputCh)

	var dataFiles []iceberg.DataFile
	for df := range outputCh {
		dataFiles = append(dataFiles, df)
	}

	s.Greater(len(dataFiles), 1, "expected multiple files when targetFileSize is 1 byte")

	var actualRows int64
	for _, df := range dataFiles {
		actualRows += df.Count()
	}
	s.Equal(totalRows, actualRows)
}

func (s *RollingDataWriterTestSuite) TestNewWriterFactoryReturnsErrorForInvalidFileSchema() {
	loc := filepath.ToSlash(s.T().TempDir())
	spec := iceberg.NewPartitionSpec()
	taskSchema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	meta, err := NewMetadata(taskSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	s.Require().NoError(err)
	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	s.Require().NoError(err)

	args := recordWritingArgs{
		fs:      iceio.LocalFS{},
		counter: internal.Counter(0),
	}

	invalidSchema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "bad", Type: unsupportedType{}, Required: true,
	})

	factory, err := newWriterFactory(
		loc,
		args,
		metaBuilder,
		taskSchema,
		1024*1024,
		withFactoryFileSchema(invalidSchema),
	)
	s.Require().Error(err)
	s.Nil(factory)
	s.ErrorContains(err, "withFactoryFileSchema")
}

func (s *RollingDataWriterTestSuite) TestNewWriterFactoryRejectsUnsupportedFormat() {
	loc := filepath.ToSlash(s.T().TempDir())
	spec := iceberg.NewPartitionSpec()
	schema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true,
	})
	args := recordWritingArgs{
		fs:      iceio.LocalFS{},
		counter: internal.Counter(0),
	}

	for _, format := range []string{"avro", "orc"} {
		meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, loc,
			iceberg.Properties{WriteFormatDefaultKey: format})
		s.Require().NoError(err)
		metaBuilder, err := MetadataBuilderFromBase(meta, "")
		s.Require().NoError(err)

		factory, err := newWriterFactory(loc, args, metaBuilder, schema, 1024*1024)
		s.Require().ErrorIs(err, iceberg.ErrNotImplemented)
		s.ErrorContains(err, WriteFormatDefaultKey+"="+format)
		s.Nil(factory)
	}
}

func (s *RollingDataWriterTestSuite) TestCloseAllFinishesQueuedRecordsWithoutCancellingContext() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, arrSchema, 1024*1024)

	outputCh := make(chan iceberg.DataFile, 10)
	writerCtx, cancel := context.WithCancel(s.ctx)
	defer cancel()

	writer, err := factory.getOrCreateRollingDataWriter(writerCtx, "", nil, outputCh, factory.currentSpec)
	s.Require().NoError(err)
	const totalBatches = 4
	const rowsPerBatch = 25
	var expectedRows int64
	for range totalBatches {
		record := s.buildRecord(arrSchema, rowsPerBatch)
		expectedRows += record.NumRows()
		s.Require().NoError(writer.Add(record))
		record.Release()
	}

	s.Require().NoError(factory.closeAll())
	s.Require().Nil(writerCtx.Err(), "normal close should finish queued writes without aborting context")

	close(outputCh)
	var actualRows int64
	for df := range outputCh {
		actualRows += df.Count()
	}

	s.Equal(expectedRows, actualRows, "all queued records should be flushed when closeAll is used")
}

func (s *RollingDataWriterTestSuite) TestConcurrentGetOrCreateCreatesOneWriter() {
	const goroutineCount = 32

	factory := &writerFactory{}
	outputCh := make(chan iceberg.DataFile)
	start := make(chan struct{})
	results := make(chan struct {
		writer *RollingDataWriter
		err    error
	}, goroutineCount)

	var wg sync.WaitGroup
	for range goroutineCount {
		wg.Go(func() {
			<-start
			writer, err := factory.getOrCreateRollingDataWriter(s.ctx, "partition", nil, outputCh, factory.currentSpec)
			results <- struct {
				writer *RollingDataWriter
				err    error
			}{writer, err}
		})
	}

	close(start)
	wg.Wait()
	close(results)

	var expected *RollingDataWriter
	for result := range results {
		s.Require().NoError(result.err)
		if expected == nil {
			expected = result.writer
		}
		s.Same(expected, result.writer)
	}

	s.EqualValues(1, factory.partitionIDCounter.Load())
	s.Require().NotNil(expected)
	s.Require().NoError(expected.closeAndWait())
}

func (s *RollingDataWriterTestSuite) TestWriterKeysIncludeSpecAndAreRemoved() {
	factory := &writerFactory{}
	output := make(chan iceberg.DataFile)
	spec0 := iceberg.NewPartitionSpecID(0)
	spec1 := iceberg.NewPartitionSpecID(1)
	first, err := factory.getOrCreateRollingDataWriter(s.ctx, "same-path", nil, output, spec0)
	s.Require().NoError(err)
	second, err := factory.getOrCreateRollingDataWriter(s.ctx, "same-path", nil, output, spec1)
	s.Require().NoError(err)
	s.NotSame(first, second)
	s.Require().NoError(first.closeAndWait())
	_, firstExists := factory.writers.Load(first.key)
	_, secondExists := factory.writers.Load(second.key)
	s.False(firstExists)
	s.True(secondExists)
	second.abortAndWait()
	_, secondExists = factory.writers.Load(second.key)
	s.False(secondExists)
}

func (s *RollingDataWriterTestSuite) TestWriterKeysUsePartitionValuesNotPath() {
	factory := &writerFactory{}
	output := make(chan iceberg.DataFile)
	spec := iceberg.NewPartitionSpecID(0)
	nullWriter, err := factory.getOrCreateRollingDataWriter(s.ctx, "cat=null", map[int]any{1000: nil}, output, spec)
	s.Require().NoError(err)
	defer nullWriter.abortAndWait()
	stringWriter, err := factory.getOrCreateRollingDataWriter(s.ctx, "cat=null", map[int]any{1000: "null"}, output, spec)
	s.Require().NoError(err)
	defer stringWriter.abortAndWait()
	s.NotSame(nullWriter, stringWriter)

	again, err := factory.getOrCreateRollingDataWriter(s.ctx, "cat=null", map[int]any{1000: "null"}, output, spec)
	s.Require().NoError(err)
	s.Same(stringWriter, again)

	_, err = factory.getOrCreateRollingDataWriter(s.ctx, "cat=x", map[int]any{1000: time.Time{}}, output, spec)
	s.ErrorContains(err, "unsupported partition value type time.Time")
	s.Len(factory.created, 2)
}

func (s *RollingDataWriterTestSuite) TestAbortAndWaitCancelsContext() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, arrSchema, 1024*1024)
	defer factory.closeAll()

	outputCh := make(chan iceberg.DataFile, 10)
	writerCtx, cancel := context.WithCancel(s.ctx)
	defer cancel()

	writer, err := factory.getOrCreateRollingDataWriter(writerCtx, "", nil, outputCh, factory.currentSpec)
	s.Require().NoError(err)
	record := s.buildRecord(arrSchema, 5)
	s.Require().NoError(writer.Add(record))
	record.Release()

	writer.abortAndWait()
	s.Require().ErrorIs(writer.ctx.Err(), context.Canceled)
}

func (s *RollingDataWriterTestSuite) TestBytesWrittenNoDoubleCountAcrossRowGroups() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())

	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	s.Require().NoError(err)

	spec := iceberg.NewPartitionSpec()
	format := tblutils.GetFileFormat(iceberg.ParquetFile)
	writeProps := format.GetWriteProperties(iceberg.Properties{
		tblutils.ParquetRowGroupLimitKey: "10",
	})

	statsCols, err := computeStatsPlan(icebergSchema, iceberg.Properties{})
	s.Require().NoError(err)

	filePath := filepath.Join(loc, "test-no-double-count.parquet")
	fw, err := format.NewFileWriter(s.ctx, iceio.LocalFS{}, nil, tblutils.WriteFileInfo{
		FileSchema: icebergSchema,
		FileName:   filePath,
		StatsCols:  statsCols,
		WriteProps: writeProps,
		Spec:       spec,
	}, arrSchema)
	s.Require().NoError(err)

	var prevBytes int64
	for batch := range 5 {
		record := s.buildRecord(arrSchema, 100)
		s.Require().NoError(fw.Write(record))
		record.Release()

		bytesWritten := fw.BytesWritten()
		s.Greater(bytesWritten, prevBytes,
			"BytesWritten must monotonically increase after batch %d", batch)
		prevBytes = bytesWritten
	}

	bytesBeforeClose := fw.BytesWritten()

	df, err := fw.Close()
	s.Require().NoError(err)
	s.Equal(int64(500), df.Count())

	s.GreaterOrEqual(df.FileSizeBytes(), bytesBeforeClose,
		"final file size should be >= BytesWritten before close (close flushes the last row group)")

	stat, err := os.Stat(filePath)
	s.Require().NoError(err)
	s.Equal(df.FileSizeBytes(), stat.Size(),
		"DataFile.FileSizeBytes should match actual file size on disk")
}

// The rolling path sorts per batch but takes no per-task claim, so the emitted
// DataFile must not claim the table's sort order even when one is set.
func (s *RollingDataWriterTestSuite) TestWriterFactoryDoesNotStampSortOrderID() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	s.Require().NoError(err)

	spec := iceberg.NewPartitionSpec()
	sortOrder, err := NewSortOrder(1, []SortField{{
		SourceIDs: []int{icebergSchema.Fields()[0].ID},
		Direction: SortASC,
		Transform: iceberg.IdentityTransform{},
		NullOrder: NullsFirst,
	}})
	s.Require().NoError(err)

	loc := filepath.ToSlash(s.T().TempDir())
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	s.Require().NoError(err)
	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	s.Require().NoError(err)
	s.Require().NoError(metaBuilder.AddSortOrder(&sortOrder))
	// -1 means "use the sort order that was just added". AddSortOrder
	// re-maps the caller-supplied ID, so we can't refer to it by literal.
	s.Require().NoError(metaBuilder.SetDefaultSortOrderID(-1))
	builtMeta, err := metaBuilder.Build()
	s.Require().NoError(err)
	s.Require().NotEqual(UnsortedSortOrderID, builtMeta.DefaultSortOrder(),
		"sanity: sort order id should be non-zero")

	writeUUID := uuid.New()
	args := recordWritingArgs{
		sc:        arrSchema,
		fs:        iceio.LocalFS{},
		writeUUID: &writeUUID,
		counter: func(yield func(int) bool) {
			for i := 0; ; i++ {
				if !yield(i) {
					break
				}
			}
		},
	}

	factory, err := newWriterFactory(loc, args, metaBuilder, icebergSchema, 1024*1024)
	s.Require().NoError(err)
	defer factory.closeAll()

	outputCh := make(chan iceberg.DataFile, 10)
	writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)

	record := s.buildRecord(arrSchema, 5)
	defer record.Release()

	s.Require().NoError(writer.Add(record))
	s.Require().NoError(writer.closeAndWait())
	close(outputCh)

	var dataFiles []iceberg.DataFile
	for df := range outputCh {
		dataFiles = append(dataFiles, df)
	}

	s.Require().Len(dataFiles, 1)
	s.Nil(dataFiles[0].SortOrderID(),
		"emitted DataFile must not claim a sort order id: batches are only sorted individually")
}

func (s *RollingDataWriterTestSuite) TestAbortWithZeroRowsWritten() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	fileName := "test-abort-zero-rows.parquet"
	filePath := filepath.Join(loc, fileName)
	fw := s.createFileWriter(loc, arrSchema, fileName)

	// Abort without writing any rows must not panic.
	s.Require().NoError(fw.Abort())
	_, err := os.Stat(filePath)
	s.True(os.IsNotExist(err), "abort should remove the incomplete file")
}

func (s *RollingDataWriterTestSuite) TestStreamErrorPathUsesAbort() {
	writerSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, writerSchema, 1024*1024)
	defer factory.closeAll()

	outputCh := make(chan iceberg.DataFile, 10)
	writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)

	// Send a record with an incompatible schema to trigger a
	// ToRequestedSchema error, exercising the deferred Abort() path.
	badSchema := arrow.NewSchema([]arrow.Field{
		{Name: "x", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)

	bldr := array.NewRecordBuilder(s.mem, badSchema)
	bldr.Field(0).(*array.Float64Builder).Append(1.0)
	badRecord := bldr.NewRecordBatch()
	bldr.Release()
	defer badRecord.Release()

	s.Require().NoError(writer.Add(badRecord))
	s.Require().Error(writer.closeAndWait())

	var files []string
	err := filepath.Walk(loc, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			files = append(files, path)
		}

		return nil
	})
	s.Require().NoError(err)
	s.Empty(files, "deferred abort should remove the incomplete file")
}

func (s *RollingDataWriterTestSuite) TestAddReturnsErrorAfterStreamStopsCleanly() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	record := s.buildRecord(arrSchema, 1)
	defer record.Release()

	errorCh := make(chan error)
	close(errorCh)

	writer := &RollingDataWriter{
		recordCh: make(chan arrow.RecordBatch),
		errorCh:  errorCh,
		ctx:      s.ctx,
	}

	s.ErrorIs(writer.Add(record), ErrWriterClosed)
}

func (s *RollingDataWriterTestSuite) TestStreamErrorRemovesWriterFromFactory() {
	writerSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, writerSchema, 1024*1024)
	defer factory.closeAll()

	outputCh := make(chan iceberg.DataFile, 10)
	writer, err := factory.getOrCreateRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)
	s.Require().NoError(err)

	badSchema := arrow.NewSchema([]arrow.Field{
		{Name: "x", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	bldr := array.NewRecordBuilder(s.mem, badSchema)
	bldr.Field(0).(*array.Float64Builder).Append(1.0)
	badRecord := bldr.NewRecordBatch()
	bldr.Release()
	defer badRecord.Release()

	s.Require().NoError(writer.Add(badRecord))
	writer.wg.Wait()

	_, ok := factory.writers.Load(writer.key)
	s.False(ok, "failed writer should be removed from partition writer cache")

	err, ok = <-writer.errorCh
	s.True(ok)
	s.Error(err)
}

// failingCloseFS fails Close on the first file it creates. Close reports that
// it was entered, then blocks until release is closed, so a test can find the
// writer while it is still in the factory.
type failingCloseFS struct {
	iceio.LocalFS

	created atomic.Int64
	closing chan struct{}
	release chan struct{}
}

func newFailingCloseFS() *failingCloseFS {
	return &failingCloseFS{closing: make(chan struct{}), release: make(chan struct{})}
}

func (f *failingCloseFS) Create(ctx context.Context, name string) (iceio.FileWriter, error) {
	w, err := f.LocalFS.Create(ctx, name)
	if err != nil || f.created.Add(1) != 1 {
		return w, err
	}

	return &failingCloseWriter{FileWriter: w, fs: f}, nil
}

type failingCloseWriter struct {
	iceio.FileWriter

	fs *failingCloseFS
}

func (w *failingCloseWriter) Close() error {
	_ = w.FileWriter.Close()
	close(w.fs.closing)
	<-w.fs.release

	return errors.New("upload failed")
}

// batchThenWriterExit yields batch, then returns only after the writer whose
// Close fails has left factory. stream removes the writer from the factory
// before it calls wg.Done, so closeAll cannot find the writer in the factory.
func (f *failingCloseFS) batchThenWriterExit(factory *writerFactory, batch arrow.RecordBatch) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		if !yield(batch, nil) {
			close(f.release)

			return
		}
		<-f.closing
		var writer *RollingDataWriter
		factory.writers.Range(func(_, v any) bool {
			writer = v.(*RollingDataWriter)

			return false
		})
		close(f.release)
		writer.wg.Wait()
	}
}

func (s *RollingDataWriterTestSuite) TestBytesWrittenReflectsCompressedSize() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())

	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	s.Require().NoError(err)

	spec := iceberg.NewPartitionSpec()
	format := tblutils.GetFileFormat(iceberg.ParquetFile)
	writeProps := format.GetWriteProperties(iceberg.Properties{})

	statsCols, err := computeStatsPlan(icebergSchema, iceberg.Properties{})
	s.Require().NoError(err)

	filePath := filepath.Join(loc, "test-bytes-written.parquet")
	fw, err := format.NewFileWriter(s.ctx, iceio.LocalFS{}, nil, tblutils.WriteFileInfo{
		FileSchema: icebergSchema,
		FileName:   filePath,
		StatsCols:  statsCols,
		WriteProps: writeProps,
		Spec:       spec,
	}, arrSchema)
	s.Require().NoError(err)

	record := s.buildRecord(arrSchema, 100)
	defer record.Release()

	s.Require().NoError(fw.Write(record))

	bytesWritten := fw.BytesWritten()
	s.Greater(bytesWritten, int64(0), "BytesWritten should be positive after writing data")

	arrowBytes := int64(record.NumCols()) * record.NumRows() * 4
	s.Less(bytesWritten, arrowBytes, "compressed parquet should be smaller than raw arrow estimate")

	df, err := fw.Close()
	s.Require().NoError(err)
	s.Equal(int64(100), df.Count())
}

// TestPartitionedDataLocations checks partitioned data file paths against the
// Java layout: with object storage the entropy hash comes right after the
// data path, and write.object-storage.partitioned-paths=false drops the
// partition directories (#2367). write.data.path is honored as well.
func (s *RollingDataWriterTestSuite) TestPartitionedDataLocations() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(arrSchema, false)
	s.Require().NoError(err)

	const (
		partition = "dt=2026-06-04"
		hash      = `[01]{4}/[01]{4}/[01]{4}/[01]{8}`
		file      = `[^/]+\.parquet`
	)

	for _, tt := range []struct {
		name  string
		props iceberg.Properties
		want  string
	}{
		{"simple", iceberg.Properties{}, "data/" + partition + "/" + file},
		{"simple custom path", iceberg.Properties{WriteDataPathKey: "custom"}, "custom/" + partition + "/" + file},
		{"object storage", iceberg.Properties{ObjectStoreEnabledKey: "true"}, "data/" + hash + "/" + partition + "/" + file},
		{"object storage without partition paths", iceberg.Properties{
			ObjectStoreEnabledKey:               "true",
			WriteObjectStorePartitionedPathsKey: "false",
		}, "data/" + hash + "-" + file},
		{"object storage custom path", iceberg.Properties{
			ObjectStoreEnabledKey: "true",
			WriteDataPathKey:      "custom",
		}, "custom/" + hash + "/" + partition + "/" + file},
	} {
		s.Run(tt.name, func() {
			loc := filepath.ToSlash(s.T().TempDir())
			props := maps.Clone(tt.props)
			if dataPath, ok := props[WriteDataPathKey]; ok {
				props[WriteDataPathKey] = loc + "/" + dataPath
			}

			spec := iceberg.NewPartitionSpec()
			meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, props)
			s.Require().NoError(err)
			metaBuilder, err := MetadataBuilderFromBase(meta, "")
			s.Require().NoError(err)

			writeUUID := uuid.New()
			args := recordWritingArgs{
				sc:        arrSchema,
				fs:        iceio.LocalFS{},
				writeUUID: &writeUUID,
				counter: func(yield func(int) bool) {
					for i := 0; ; i++ {
						if !yield(i) {
							break
						}
					}
				},
			}
			factory, err := newWriterFactory(loc, args, metaBuilder, icebergSchema, 1024*1024)
			s.Require().NoError(err)
			defer factory.closeAll()

			outputCh := make(chan iceberg.DataFile, 1)
			writer := factory.newRollingDataWriter(s.ctx, partition, nil, outputCh, factory.currentSpec)

			record := s.buildRecord(arrSchema, 5)
			defer record.Release()

			s.Require().NoError(writer.Add(record))
			s.Require().NoError(writer.closeAndWait())
			close(outputCh)

			df := <-outputCh
			s.Require().NotNil(df)
			s.Regexp("^"+regexp.QuoteMeta(loc)+"/"+tt.want+"$", df.FilePath())
		})
	}
}

// TestSortsRowsBeforeWriting exercises the sort-on-write path: the rolling
// data writer must reorder rows according to the table's default sort order
// before flushing them to the data file. We use a multi-key order with mixed
// directions and null placement to cover the full SortField surface.
func (s *RollingDataWriterTestSuite) TestSortsRowsBeforeWriting() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	// id ASC NULLS LAST, name DESC NULLS FIRST.
	factory, err := s.sortedWriterFactory(arrSchema, func(sc *iceberg.Schema) []SortField {
		return []SortField{
			{SourceIDs: []int{sc.Fields()[0].ID}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsLast},
			{SourceIDs: []int{sc.Fields()[1].ID}, Transform: iceberg.IdentityTransform{}, Direction: SortDESC, NullOrder: NullsFirst},
		}
	})
	s.Require().NoError(err)
	defer factory.closeAll()
	s.Len(factory.sortKeys, 2, "top-level sort keys use Arrow's sort kernel")
	s.Nil(factory.nestedSortKeys.fields)

	bldr := array.NewRecordBuilder(s.mem, arrSchema)
	defer bldr.Release()
	idBldr := bldr.Field(0).(*array.Int32Builder)
	nameBldr := bldr.Field(1).(*array.StringBuilder)
	type row struct {
		id   int32
		idOK bool
		name string
		nmOK bool
	}
	rows := []row{
		{id: 3, idOK: true, name: "c", nmOK: true},
		{id: 1, idOK: true, name: "b", nmOK: true},
		{id: 1, idOK: true, name: "a", nmOK: true},
		{idOK: false, name: "x", nmOK: true},
		{id: 2, idOK: true, nmOK: false},
		{id: 1, idOK: true, name: "z", nmOK: true},
	}
	for _, r := range rows {
		if r.idOK {
			idBldr.Append(r.id)
		} else {
			idBldr.AppendNull()
		}
		if r.nmOK {
			nameBldr.Append(r.name)
		} else {
			nameBldr.AppendNull()
		}
	}
	record := bldr.NewRecordBatch()
	defer record.Release()

	outputCh := make(chan iceberg.DataFile, 10)
	writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)
	s.Require().NoError(writer.Add(record))
	s.Require().NoError(writer.closeAndWait())
	close(outputCh)

	var dataFiles []iceberg.DataFile
	for df := range outputCh {
		dataFiles = append(dataFiles, df)
	}
	s.Require().Len(dataFiles, 1)

	rdr, err := file.OpenParquetFile(dataFiles[0].FilePath(), false)
	s.Require().NoError(err)
	defer rdr.Close()
	arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	s.Require().NoError(err)
	tbl, err := arrowRdr.ReadTable(s.ctx)
	s.Require().NoError(err)
	defer tbl.Release()

	s.Equal(int64(len(rows)), tbl.NumRows())

	type observed struct {
		id   int32
		idOK bool
		name string
		nmOK bool
	}
	var got []observed
	idChunks := tbl.Column(0).Data().Chunks()
	nameChunks := tbl.Column(1).Data().Chunks()
	for c := range idChunks {
		idArr := idChunks[c].(*array.Int32)
		nameArr := nameChunks[c].(*array.String)
		for i := range idArr.Len() {
			o := observed{}
			if idArr.IsValid(i) {
				o.id = idArr.Value(i)
				o.idOK = true
			}
			if nameArr.IsValid(i) {
				o.name = nameArr.Value(i)
				o.nmOK = true
			}
			got = append(got, o)
		}
	}

	// Expected order: id ASC NULLS LAST, then name DESC NULLS FIRST.
	want := []observed{
		{id: 1, idOK: true, name: "z", nmOK: true},
		{id: 1, idOK: true, name: "b", nmOK: true},
		{id: 1, idOK: true, name: "a", nmOK: true},
		{id: 2, idOK: true, nmOK: false},
		{id: 3, idOK: true, name: "c", nmOK: true},
		{idOK: false, name: "x", nmOK: true},
	}
	s.Equal(want, got)
}

// sortedWriterFactory returns a writer factory for an unpartitioned table
// of arrSchema whose default sort order has fields built by sortFields
// from the table schema.
func (s *RollingDataWriterTestSuite) sortedWriterFactory(
	arrSchema *arrow.Schema, sortFields func(*iceberg.Schema) []SortField,
) (*writerFactory, error) {
	return s.sortedWriterFactoryForInput(arrSchema, arrSchema, sortFields)
}

// sortedWriterFactoryForInput is sortedWriterFactory for input batches of
// inputSchema, whose fields map to tableSchema by name as on the write path.
func (s *RollingDataWriterTestSuite) sortedWriterFactoryForInput(
	tableSchema, inputSchema *arrow.Schema, sortFields func(*iceberg.Schema) []SortField,
) (*writerFactory, error) {
	icebergSchema, err := ArrowSchemaToIcebergWithFreshIDs(tableSchema, false)
	s.Require().NoError(err)
	taskSchema, err := ArrowSchemaToIcebergWithOptions(inputSchema, ArrowToIcebergOptions{
		NameMapping: icebergSchema.NameMapping(),
		TableSchema: icebergSchema,
	})
	s.Require().NoError(err)
	sortOrder, err := NewSortOrder(1, sortFields(icebergSchema))
	s.Require().NoError(err)

	loc := filepath.ToSlash(s.T().TempDir())
	spec := iceberg.NewPartitionSpec()
	meta, err := NewMetadata(icebergSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
	s.Require().NoError(err)
	metaBuilder, err := MetadataBuilderFromBase(meta, "")
	s.Require().NoError(err)
	s.Require().NoError(metaBuilder.AddSortOrder(&sortOrder))
	s.Require().NoError(metaBuilder.SetDefaultSortOrderID(-1))

	writeUUID := uuid.New()
	args := recordWritingArgs{
		sc:        inputSchema,
		fs:        iceio.LocalFS{},
		writeUUID: &writeUUID,
		counter: func(yield func(int) bool) {
			for i := 0; ; i++ {
				if !yield(i) {
					break
				}
			}
		},
	}

	return newWriterFactory(loc, args, metaBuilder, taskSchema, 1024*1024)
}

// TestSortsRowsByNestedKeyBeforeWriting sorts on write by a struct child.
// A row whose struct is null sorts as a null key even though the child
// array holds a value in its slot.
func (s *RollingDataWriterTestSuite) TestSortsRowsByNestedKeyBeforeWriting() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "loc", Type: arrow.StructOf(
			arrow.Field{Name: "lat", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		), Nullable: true},
	}, nil)
	factory, err := s.sortedWriterFactory(arrSchema, func(sc *iceberg.Schema) []SortField {
		lat, ok := sc.FindFieldByName("loc.lat")
		s.Require().True(ok)

		return []SortField{{SourceIDs: []int{lat.ID}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsLast}}
	})
	s.Require().NoError(err)
	defer factory.closeAll()
	s.Nil(factory.sortKeys, "a nested sort key is hoisted before Arrow's sort kernel")
	s.Require().Len(factory.nestedSortKeys.fields, 1)
	s.Equal([]int{1, 0}, factory.nestedSortKeys.fields[0].path)

	bldr := array.NewRecordBuilder(s.mem, arrSchema)
	defer bldr.Release()
	locBldr := bldr.Field(1).(*array.StructBuilder)
	latBldr := locBldr.FieldBuilder(0).(*array.Float64Builder)
	for _, r := range []struct {
		id    int32
		lat   float64
		locOK bool
	}{
		{id: 3, lat: 30, locOK: true},
		{id: 5, lat: 15, locOK: false},
		{id: 2, lat: math.NaN(), locOK: true},
		{id: 1, lat: 10, locOK: true},
		{id: 4, lat: math.Copysign(0, -1), locOK: true},
	} {
		bldr.Field(0).(*array.Int32Builder).Append(r.id)
		// AppendValues, unlike Append(false), appends nothing to the children.
		locBldr.AppendValues([]bool{r.locOK})
		latBldr.Append(r.lat)
	}
	record := bldr.NewRecordBatch()
	defer record.Release()

	outputCh := make(chan iceberg.DataFile, 10)
	writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)
	s.Require().NoError(writer.Add(record))
	s.Require().NoError(writer.closeAndWait())
	close(outputCh)

	var dataFiles []iceberg.DataFile
	for df := range outputCh {
		dataFiles = append(dataFiles, df)
	}
	s.Require().Len(dataFiles, 1)
	s.Nil(dataFiles[0].SortOrderID(), "per-batch sorting must not claim a sort order")

	rdr, err := file.OpenParquetFile(dataFiles[0].FilePath(), false)
	s.Require().NoError(err)
	defer rdr.Close()
	arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	s.Require().NoError(err)
	tbl, err := arrowRdr.ReadTable(s.ctx)
	s.Require().NoError(err)
	defer tbl.Release()

	var got []int32
	for _, chunk := range tbl.Column(0).Data().Chunks() {
		got = append(got, chunk.(*array.Int32).Int32Values()...)
	}
	// -0 < 10 < 30 < NaN, then the null struct last.
	s.Equal([]int32{4, 1, 3, 2, 5}, got)
}

// TestSortsNestedKeysWhenInputOrderDiffersFromTable sorts on write by two
// struct children when the input orders both the top-level fields and the
// struct children differently from the table. Sort paths resolve against the
// table's Arrow schema, so they apply only after the batch is projected to it.
func (s *RollingDataWriterTestSuite) TestSortsNestedKeysWhenInputOrderDiffersFromTable() {
	tableSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "loc", Type: arrow.StructOf(
			arrow.Field{Name: "lat", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
			arrow.Field{Name: "lon", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
			arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		), Nullable: true},
	}, nil)
	// lon and lat each sit at a different child index than in the table.
	inputSchema := arrow.NewSchema([]arrow.Field{
		{Name: "loc", Type: arrow.StructOf(
			arrow.Field{Name: "lon", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
			arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
			arrow.Field{Name: "lat", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		), Nullable: true},
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, nil)
	factory, err := s.sortedWriterFactoryForInput(tableSchema, inputSchema, func(sc *iceberg.Schema) []SortField {
		lon, ok := sc.FindFieldByName("loc.lon")
		s.Require().True(ok)
		lat, ok := sc.FindFieldByName("loc.lat")
		s.Require().True(ok)

		return []SortField{
			{SourceIDs: []int{lon.ID}, Transform: iceberg.IdentityTransform{}, Direction: SortDESC, NullOrder: NullsFirst},
			{SourceIDs: []int{lat.ID}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsLast},
		}
	})
	s.Require().NoError(err)
	defer factory.closeAll()
	s.Require().Len(factory.nestedSortKeys.fields, 2)
	s.Equal([]int{1, 1}, factory.nestedSortKeys.fields[0].path, "loc.lon resolves in table order")
	s.Equal([]int{1, 0}, factory.nestedSortKeys.fields[1].path, "loc.lat resolves in table order")

	bldr := array.NewRecordBuilder(s.mem, inputSchema)
	defer bldr.Release()
	locBldr := bldr.Field(0).(*array.StructBuilder)
	lonBldr := locBldr.FieldBuilder(0).(*array.Float64Builder)
	nameBldr := locBldr.FieldBuilder(1).(*array.StringBuilder)
	latBldr := locBldr.FieldBuilder(2).(*array.Float64Builder)
	appendOpt := func(b *array.Float64Builder, v *float64) {
		if v == nil {
			b.AppendNull()
		} else {
			b.Append(*v)
		}
	}
	f := func(v float64) *float64 { return &v }
	for _, r := range []struct {
		id       int32
		lon, lat *float64
	}{
		{id: 1, lon: f(5), lat: f(2)},
		{id: 2, lon: nil, lat: f(1)},
		{id: 3, lon: f(5), lat: f(1)},
		{id: 4, lon: f(7), lat: f(9)},
		{id: 5, lon: f(5), lat: nil},
		{id: 6, lon: f(3), lat: f(0)},
	} {
		locBldr.Append(true)
		appendOpt(lonBldr, r.lon)
		nameBldr.Append("x")
		appendOpt(latBldr, r.lat)
		bldr.Field(1).(*array.Int32Builder).Append(r.id)
	}
	record := bldr.NewRecordBatch()
	defer record.Release()

	outputCh := make(chan iceberg.DataFile, 10)
	writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)
	s.Require().NoError(writer.Add(record))
	s.Require().NoError(writer.closeAndWait())
	close(outputCh)

	var dataFiles []iceberg.DataFile
	for df := range outputCh {
		dataFiles = append(dataFiles, df)
	}
	s.Require().Len(dataFiles, 1)

	rdr, err := file.OpenParquetFile(dataFiles[0].FilePath(), false)
	s.Require().NoError(err)
	defer rdr.Close()
	arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	s.Require().NoError(err)
	tbl, err := arrowRdr.ReadTable(s.ctx)
	s.Require().NoError(err)
	defer tbl.Release()

	s.Equal("id", tbl.Schema().Field(0).Name, "file is written in table order")
	var got []int32
	for _, chunk := range tbl.Column(0).Data().Chunks() {
		got = append(got, chunk.(*array.Int32).Int32Values()...)
	}
	// lon DESC NULLS FIRST: null, 7, 5, 5, 5, 3; the lon=5 tie breaks on
	// lat ASC NULLS LAST: 1, 2, null.
	s.Equal([]int32{2, 4, 3, 1, 5, 6}, got)
}

// TestRejectsSortKeyUnderList fails factory creation for a sort source
// under a list.
func (s *RollingDataWriterTestSuite) TestRejectsSortKeyUnderList() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "ids", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true},
	}, nil)
	_, err := s.sortedWriterFactory(arrSchema, func(sc *iceberg.Schema) []SortField {
		elem, ok := sc.FindFieldByName("ids.element")
		s.Require().True(ok)

		return []SortField{{SourceIDs: []int{elem.ID}, Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsLast}}
	})
	s.ErrorIs(err, iceberg.ErrInvalidArgument)
	s.ErrorContains(err, "nested under a list or map")
}

// TestUnsortedOrderIsNoOp confirms that when the table has no sort order
// (id 0), batches are written in arrival order — i.e. the sort path costs
// nothing for unsorted tables.
func (s *RollingDataWriterTestSuite) TestUnsortedOrderIsNoOp() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, arrSchema, 1024*1024)
	defer factory.closeAll()
	s.Require().Nil(factory.sortKeys, "unsorted tables must skip sort key resolution")
	s.Require().Nil(factory.nestedSortKeys.fields, "unsorted tables must skip sort key resolution")

	bldr := array.NewRecordBuilder(s.mem, arrSchema)
	defer bldr.Release()
	for _, v := range []int32{3, 1, 2} {
		bldr.Field(0).(*array.Int32Builder).Append(v)
		bldr.Field(1).(*array.StringBuilder).Append("x")
	}
	record := bldr.NewRecordBatch()
	defer record.Release()

	outputCh := make(chan iceberg.DataFile, 10)
	writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)
	s.Require().NoError(writer.Add(record))
	s.Require().NoError(writer.closeAndWait())
	close(outputCh)

	var dataFiles []iceberg.DataFile
	for df := range outputCh {
		dataFiles = append(dataFiles, df)
	}
	s.Require().Len(dataFiles, 1)

	rdr, err := file.OpenParquetFile(dataFiles[0].FilePath(), false)
	s.Require().NoError(err)
	defer rdr.Close()
	arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	s.Require().NoError(err)
	tbl, err := arrowRdr.ReadTable(s.ctx)
	s.Require().NoError(err)
	defer tbl.Release()

	var ids []int32
	for _, chunk := range tbl.Column(0).Data().Chunks() {
		arr := chunk.(*array.Int32)
		for i := range arr.Len() {
			ids = append(ids, arr.Value(i))
		}
	}
	s.Equal([]int32{3, 1, 2}, ids, "unsorted order must preserve arrival order")
}

// panicOnCloseFormat wraps a real FileFormat but hands out writers whose Close
// panics, mimicking stats.ToDataFile panicking when NewDataFileBuilder fails.
// bytesWritten is reported by every writer it creates: a value >= the target
// file size makes stream roll (and Close) mid-loop, 0 defers Close to the end
// of the stream.
type panicOnCloseFormat struct {
	tblutils.FileFormat
	bytesWritten int64
}

func (f panicOnCloseFormat) NewFileWriter(_ context.Context, _ iceio.WriteFileIO, _ map[int]any, _ tblutils.WriteFileInfo, _ *arrow.Schema) (tblutils.FileWriter, error) {
	return panicOnCloseWriter{bytesWritten: f.bytesWritten}, nil
}

// panicOnCloseWriter is a FileWriter whose Close panics with an error, like the
// real stats.ToDataFile -> NewDataFileBuilder failure path.
type panicOnCloseWriter struct {
	bytesWritten int64
}

func (panicOnCloseWriter) Write(arrow.RecordBatch) error { return nil }
func (w panicOnCloseWriter) BytesWritten() int64         { return w.bytesWritten }
func (panicOnCloseWriter) Close() (iceberg.DataFile, error) {
	panic(errors.New("simulated NewDataFileBuilder failure"))
}
func (panicOnCloseWriter) Abort() error { return nil }

// TestStreamRecoversWriterClosePanic drives the rolling writer so the file
// writer's Close panics inside the stream goroutine, and asserts the panic is
// recovered and surfaced as an error on errorCh rather than crashing the
// process. Both Close call sites are covered: the mid-loop roll (the common
// production path) and the end-of-stream close.
func (s *RollingDataWriterTestSuite) TestStreamRecoversWriterClosePanic() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	const targetFileSize = 1024 * 1024
	tests := []struct {
		name         string
		bytesWritten int64
	}{
		{"end-of-stream close", 0},
		{"mid-stream file roll", targetFileSize}, // >= target rolls (and closes) mid-loop
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			loc := filepath.ToSlash(s.T().TempDir())
			factory, _ := s.createWriterFactory(loc, arrSchema, targetFileSize)
			defer factory.closeAll()

			// Hand out a writer whose Close panics. Assigned before
			// newRollingDataWriter so it happens-before the stream goroutine
			// reads factory.format. Before the recover in stream, this panic
			// escaped the goroutine and crashed the process.
			factory.format = panicOnCloseFormat{FileFormat: factory.format, bytesWritten: tt.bytesWritten}

			outputCh := make(chan iceberg.DataFile, 1)
			writer := factory.newRollingDataWriter(s.ctx, "", nil, outputCh, factory.currentSpec)

			record := s.buildRecord(arrSchema, 5)
			defer record.Release()
			s.Require().NoError(writer.Add(record))

			err := writer.closeAndWait()
			s.Require().Error(err)
			s.Contains(err.Error(), "panic during rolling data file writing")
			s.Contains(err.Error(), "simulated NewDataFileBuilder failure")
		})
	}
}

// failingOpenFormat always fails to open a file writer, simulating a
// mid-stream write error (e.g. an unwritable location) that makes stream
// return before it ever dequeues most of what's already buffered in recordCh.
type failingOpenFormat struct {
	tblutils.FileFormat
}

func (failingOpenFormat) NewFileWriter(context.Context, iceio.WriteFileIO, map[int]any, tblutils.WriteFileInfo, *arrow.Schema) (tblutils.FileWriter, error) {
	return nil, errors.New("simulated open failure")
}

// TestStreamErrorDrainsBufferedRecords reproduces the leak from #1825: when
// stream exits early on a write error, records already sitting in recordCh —
// queued by Add before stream's first dequeue attempt fails — must still be
// released. Before the fix, stream's deferred CompareAndDelete deregisters the
// writer before abortAll ever has a chance to run, so nothing drains what's
// left in recordCh. Records are queued directly, bypassing Add and the
// goroutine start in newRollingDataWriter, so all of them are buffered before
// stream ever runs — otherwise Add would race stream's error exit for the
// later records once errorCh closes.
func (s *RollingDataWriterTestSuite) TestStreamErrorDrainsBufferedRecords() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, arrSchema, 1024*1024)
	defer factory.closeAll() // stops the iter.Pull counter goroutine
	factory.format = failingOpenFormat{FileFormat: factory.format}

	outputCh := make(chan iceberg.DataFile, 10)
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	writer := &RollingDataWriter{
		recordCh: make(chan arrow.RecordBatch, 64),
		errorCh:  make(chan error, 1),
		factory:  factory,
		ctx:      ctx,
		cancel:   cancel,
	}

	const numRecords = 5
	for range numRecords {
		record := s.buildRecord(arrSchema, 3)
		record.Retain()
		writer.recordCh <- record
		record.Release()
	}

	writer.wg.Add(1)
	go writer.stream(outputCh)
	writer.wg.Wait()

	checked := s.mem.(*memory.CheckedAllocator)
	s.Require().Zero(checked.CurrentAlloc(),
		"records still queued in recordCh when stream exited on the open error must still be released")
}

// gatedFailFormat blocks the first file open until openGate is closed, then
// fails it. Holding stream inside openFileWriter keeps ctx live and stops it
// consuming, so the drain can be triggered at a controlled moment. inOpen lets
// the test observe that stream has actually parked in the open.
type gatedFailFormat struct {
	tblutils.FileFormat
	openGate chan struct{}
	inOpen   *atomic.Bool
}

func (f gatedFailFormat) NewFileWriter(context.Context, iceio.WriteFileIO, map[int]any, tblutils.WriteFileInfo, *arrow.Schema) (tblutils.FileWriter, error) {
	f.inOpen.Store(true)
	<-f.openGate

	return nil, errors.New("simulated open failure")
}

// gatedRetainRecord blocks in Retain until retainGate is closed, signalling
// atRetain first. Add calls Retain between its closed check and its enqueue, so
// this parks a sender in exactly that window: past the check, not yet sent. It
// is the interleaving the reviewer hit with an instrumented Retain, made
// deterministic. Every other method (Release included) delegates to the
// embedded batch, so allocator accounting is unaffected.
type gatedRetainRecord struct {
	arrow.RecordBatch
	retainGate chan struct{}
	atRetain   *sync.WaitGroup
}

func (r gatedRetainRecord) Retain() {
	r.atRetain.Done()
	<-r.retainGate
	r.RecordBatch.Retain()
}

// TestConcurrentAddDuringStreamErrorLeaksNothing exercises the barrier between
// in-flight Add calls and stream's shutdown drain. Every record handed to Add
// must end owned by exactly one path: enqueued and released by the drain, or
// rejected/aborted and released by Add itself. Without a real barrier a send
// that lands in free buffer after the drain emptied the channel strands its
// record; the checked allocator must still return to zero.
//
// The interleaving is forced, not left to chance. A trigger record parks stream
// in the gated open with ctx still live. The real senders then pass their
// closed check and block in Retain (via gatedRetainRecord) — past the check,
// not yet enqueued. Closing openGate makes stream fail and run its drain; only
// then does retainGate release the senders to complete their sends. On a
// lockless drain those sends land in the drained-empty channel and strand; the
// write-lock barrier serializes them against the drain so none can.
func (s *RollingDataWriterTestSuite) TestConcurrentAddDuringStreamErrorLeaksNothing() {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	loc := filepath.ToSlash(s.T().TempDir())
	factory, _ := s.createWriterFactory(loc, arrSchema, 1024*1024)
	defer factory.closeAll() // stops the iter.Pull counter goroutine
	openGate := make(chan struct{})
	var inOpen atomic.Bool
	factory.format = gatedFailFormat{FileFormat: factory.format, openGate: openGate, inOpen: &inOpen}

	outputCh := make(chan iceberg.DataFile, 64)
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	writer := &RollingDataWriter{
		recordCh: make(chan arrow.RecordBatch, 64),
		errorCh:  make(chan error, 1),
		factory:  factory,
		ctx:      ctx,
		cancel:   cancel,
	}
	writer.wg.Add(1)
	go writer.stream(outputCh)

	// Trigger record: drives stream into the gated open so ctx stays live while
	// the real senders line up. Consumed and released by stream itself.
	trigger := s.buildRecord(arrSchema, 3)
	trigger.Retain()
	writer.recordCh <- trigger
	trigger.Release()
	for !inOpen.Load() {
		runtime.Gosched()
	}

	const senders = 24
	retainGate := make(chan struct{})
	var atRetain, done sync.WaitGroup
	atRetain.Add(senders)
	for range senders {
		done.Go(func() {
			record := s.buildRecord(arrSchema, 3)
			// Add retains (via gatedRetainRecord.Retain, which parks the sender
			// between the closed check and the enqueue) then enqueues or aborts;
			// the caller always drops its own reference afterward.
			_ = writer.Add(gatedRetainRecord{RecordBatch: record, retainGate: retainGate, atRetain: &atRetain})
			record.Release()
		})
	}

	atRetain.Wait() // every sender is past its closed check, parked in Retain
	close(openGate) // stream's open fails -> cleanup runs its drain
	time.Sleep(20 * time.Millisecond)
	close(retainGate) // now release the parked sends into the just-drained channel

	done.Wait()      // every Add call has returned
	writer.wg.Wait() // stream has exited and finished its drain

	checked := s.mem.(*memory.CheckedAllocator)
	s.Require().Zero(checked.CurrentAlloc(),
		"no record may be stranded when a send completes after stream's shutdown drain")
}
