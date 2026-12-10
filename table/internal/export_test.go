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

package internal

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
)

// WrapParquetFileReader exposes wrapPqArrowReader for testing.
func WrapParquetFileReader(fr *pqarrow.FileReader) FileReader {
	return wrapPqArrowReader{FileReader: fr}
}

// WrapParquetFileReaderWithDictionarySource exposes the dictionary source for
// tests that need to exercise the section-read path used by production scans.
func WrapParquetFileReaderWithDictionarySource(fr *pqarrow.FileReader, source parquet.ReaderAtSeeker) FileReader {
	return wrapPqArrowReader{
		FileReader:       fr,
		dictionarySource: source,
		mem:              memory.DefaultAllocator,
	}
}

// WrapStatsForType exposes wrapStatsForType for testing.
func WrapStatsForType(stats metadata.TypedStatistics, typ iceberg.PrimitiveType) metadata.TypedStatistics {
	return wrapStatsForType(stats, typ)
}

// NormalizeTimestampMillisArray exposes normalizeParquetTimestampArray for testing and benchmarks.
func NormalizeTimestampMillisArray(alloc memory.Allocator, arr arrow.Array) (arrow.Array, error) {
	return normalizeParquetTimestampArray(alloc, arr)
}
