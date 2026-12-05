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
	"context"
	"fmt"
	"maps"
	"math"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/iceberg-go"
)

const (
	ParquetMaxCompressedPageSizeBytesKey     = "read.parquet.max-compressed-page-size-bytes"
	ParquetMaxCompressedPageSizeBytesDefault = parquet.DefaultMaxCompressedPageSize

	ParquetMaxUncompressedPageSizeBytesKey     = "read.parquet.max-uncompressed-page-size-bytes"
	ParquetMaxUncompressedPageSizeBytesDefault = parquet.DefaultMaxUncompressedPageSize

	ParquetPageStreamingEnabledKey     = "read.parquet.page-streaming-enabled"
	ParquetPageStreamingEnabledDefault = false

	ParquetBufferedStreamEnabledKey     = "read.parquet.buffered-stream-enabled"
	ParquetBufferedStreamEnabledDefault = false

	ParquetBufferSizeBytesKey     = "read.parquet.buffer-size-bytes"
	ParquetBufferSizeBytesDefault = parquet.DefaultBufSize

	ParquetPreAllocBinaryDataKey     = "read.parquet.pre-alloc-binary-data"
	ParquetPreAllocBinaryDataDefault = false
)

var parquetReadPropertyKeys = [...]string{
	ParquetMaxCompressedPageSizeBytesKey,
	ParquetMaxUncompressedPageSizeBytesKey,
	ParquetPageStreamingEnabledKey,
	ParquetBufferedStreamEnabledKey,
	ParquetBufferSizeBytesKey,
	ParquetPreAllocBinaryDataKey,
}

// ApplyParquetReadOptionOverrides returns base with any Go-specific Parquet
// reader properties present in options overlaid, cloning base at most once.
func ApplyParquetReadOptionOverrides(base, options iceberg.Properties) iceberg.Properties {
	if len(options) == 0 {
		return base
	}
	var out iceberg.Properties
	for _, key := range parquetReadPropertyKeys {
		value, ok := options[key]
		if !ok {
			continue
		}
		if out == nil {
			out = maps.Clone(base)
			if out == nil {
				out = iceberg.Properties{}
			}
		}
		out[key] = value
	}
	if out == nil {
		return base
	}

	return out
}

func parquetPositiveInt32(props iceberg.Properties, key string, fallback int64) (int64, error) {
	raw, ok := props[key]
	if !ok {
		return fallback, nil
	}
	limit, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || limit <= 0 || limit > math.MaxInt32 {
		return 0, fmt.Errorf("%w: %s must be an integer between 1 and %d, got %q",
			iceberg.ErrInvalidArgument, key, math.MaxInt32, raw)
	}

	return limit, nil
}

func parquetReadBool(props iceberg.Properties, key string, fallback bool) (bool, error) {
	raw, ok := props[key]
	if !ok {
		return fallback, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%w: %s must be a boolean, got %q",
			iceberg.ErrInvalidArgument, key, raw)
	}

	return v, nil
}

// ValidateParquetReadProperties rejects invalid Parquet reader properties
// before a scan or delete starts reader goroutines.
func ValidateParquetReadProperties(props iceberg.Properties) error {
	if _, err := parquetPositiveInt32(props, ParquetMaxCompressedPageSizeBytesKey, ParquetMaxCompressedPageSizeBytesDefault); err != nil {
		return err
	}
	if _, err := parquetPositiveInt32(props, ParquetMaxUncompressedPageSizeBytesKey, ParquetMaxUncompressedPageSizeBytesDefault); err != nil {
		return err
	}
	if _, err := parquetReadBool(props, ParquetPageStreamingEnabledKey, ParquetPageStreamingEnabledDefault); err != nil {
		return err
	}
	if _, err := parquetReadBool(props, ParquetBufferedStreamEnabledKey, ParquetBufferedStreamEnabledDefault); err != nil {
		return err
	}
	if _, err := parquetPositiveInt32(props, ParquetBufferSizeBytesKey, ParquetBufferSizeBytesDefault); err != nil {
		return err
	}
	_, err := parquetReadBool(props, ParquetPreAllocBinaryDataKey, ParquetPreAllocBinaryDataDefault)

	return err
}

func newParquetReaderProperties(ctx context.Context, mem memory.Allocator) (*parquet.ReaderProperties, error) {
	props := parquet.NewReaderProperties(mem)
	tableProps := TablePropertiesFromContext(ctx)
	var err error
	props.MaxCompressedPageSize, err = parquetPositiveInt32(tableProps, ParquetMaxCompressedPageSizeBytesKey, ParquetMaxCompressedPageSizeBytesDefault)
	if err != nil {
		return nil, err
	}
	props.MaxUncompressedPageSize, err = parquetPositiveInt32(tableProps, ParquetMaxUncompressedPageSizeBytesKey, ParquetMaxUncompressedPageSizeBytesDefault)
	if err != nil {
		return nil, err
	}
	props.PageStreamingEnabled, err = parquetReadBool(tableProps, ParquetPageStreamingEnabledKey, ParquetPageStreamingEnabledDefault)
	if err != nil {
		return nil, err
	}
	props.BufferedStreamEnabled, err = parquetReadBool(tableProps, ParquetBufferedStreamEnabledKey, ParquetBufferedStreamEnabledDefault)
	if err != nil {
		return nil, err
	}
	props.BufferSize, err = parquetPositiveInt32(tableProps, ParquetBufferSizeBytesKey, ParquetBufferSizeBytesDefault)
	if err != nil {
		return nil, err
	}

	return props, nil
}

func parquetPreAllocBinaryData(ctx context.Context) (bool, error) {
	return parquetReadBool(TablePropertiesFromContext(ctx), ParquetPreAllocBinaryDataKey, ParquetPreAllocBinaryDataDefault)
}
