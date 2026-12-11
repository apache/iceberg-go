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

// ParquetReadConfig holds the parsed Parquet reader settings for a scan or
// delete operation so individual file and row-group opens do not re-parse
// table properties.
type ParquetReadConfig struct {
	MaxCompressedPageSize   int64
	MaxUncompressedPageSize int64
	PageStreamingEnabled    bool
	BufferedStreamEnabled   bool
	BufferSize              int64
	PreAllocBinaryData      bool
	BatchSize               int64
}

func lookupParquetProperty(base, options iceberg.Properties, key string) (string, bool) {
	if raw, ok := options[key]; ok {
		return raw, true
	}
	raw, ok := base[key]

	return raw, ok
}

func parquetPositiveInt32(base, options iceberg.Properties, key string, fallback int64) (int64, error) {
	raw, ok := lookupParquetProperty(base, options, key)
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

func parquetReadBool(base, options iceberg.Properties, key string, fallback bool) (bool, error) {
	raw, ok := lookupParquetProperty(base, options, key)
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

func parquetBatchSize(base, options iceberg.Properties) int64 {
	if options.Get(ParquetBatchSizeKey, "") != "" {
		return int64(options.GetInt(ParquetBatchSizeKey, ParquetBatchSizeDefault))
	}

	return int64(base.GetInt(ParquetBatchSizeKey, ParquetBatchSizeDefault))
}

func defaultParquetReadConfig() ParquetReadConfig {
	return ParquetReadConfig{
		MaxCompressedPageSize:   ParquetMaxCompressedPageSizeBytesDefault,
		MaxUncompressedPageSize: ParquetMaxUncompressedPageSizeBytesDefault,
		PageStreamingEnabled:    ParquetPageStreamingEnabledDefault,
		BufferedStreamEnabled:   ParquetBufferedStreamEnabledDefault,
		BufferSize:              ParquetBufferSizeBytesDefault,
		PreAllocBinaryData:      ParquetPreAllocBinaryDataDefault,
		BatchSize:               ParquetBatchSizeDefault,
	}
}

// ParseParquetReadConfig parses Parquet read settings from props.
func ParseParquetReadConfig(props iceberg.Properties) (ParquetReadConfig, error) {
	return ParseParquetReadConfigWithOverrides(props, nil)
}

// ParseParquetReadConfigWithOverrides parses Parquet read settings from base
// with any Parquet read properties present in options taking precedence,
// without cloning base.
func ParseParquetReadConfigWithOverrides(base, options iceberg.Properties) (ParquetReadConfig, error) {
	var (
		cfg ParquetReadConfig
		err error
	)
	cfg.MaxCompressedPageSize, err = parquetPositiveInt32(base, options, ParquetMaxCompressedPageSizeBytesKey, ParquetMaxCompressedPageSizeBytesDefault)
	if err != nil {
		return ParquetReadConfig{}, err
	}
	cfg.MaxUncompressedPageSize, err = parquetPositiveInt32(base, options, ParquetMaxUncompressedPageSizeBytesKey, ParquetMaxUncompressedPageSizeBytesDefault)
	if err != nil {
		return ParquetReadConfig{}, err
	}
	cfg.PageStreamingEnabled, err = parquetReadBool(base, options, ParquetPageStreamingEnabledKey, ParquetPageStreamingEnabledDefault)
	if err != nil {
		return ParquetReadConfig{}, err
	}
	cfg.BufferedStreamEnabled, err = parquetReadBool(base, options, ParquetBufferedStreamEnabledKey, ParquetBufferedStreamEnabledDefault)
	if err != nil {
		return ParquetReadConfig{}, err
	}
	cfg.BufferSize, err = parquetPositiveInt32(base, options, ParquetBufferSizeBytesKey, ParquetBufferSizeBytesDefault)
	if err != nil {
		return ParquetReadConfig{}, err
	}
	cfg.PreAllocBinaryData, err = parquetReadBool(base, options, ParquetPreAllocBinaryDataKey, ParquetPreAllocBinaryDataDefault)
	if err != nil {
		return ParquetReadConfig{}, err
	}
	cfg.BatchSize = parquetBatchSize(base, options)

	return cfg, nil
}

type parquetReadConfigContextKey struct{}

// WithParquetReadConfig returns a new context with the pre-parsed Parquet read
// configuration attached.
func WithParquetReadConfig(ctx context.Context, cfg ParquetReadConfig) context.Context {
	return context.WithValue(ctx, parquetReadConfigContextKey{}, cfg)
}

func parquetReadConfigFromContext(ctx context.Context) ParquetReadConfig {
	if cfg, ok := ctx.Value(parquetReadConfigContextKey{}).(ParquetReadConfig); ok {
		return cfg
	}

	return defaultParquetReadConfig()
}

func (c ParquetReadConfig) readerProperties(mem memory.Allocator) *parquet.ReaderProperties {
	props := parquet.NewReaderProperties(mem)
	props.MaxCompressedPageSize = c.MaxCompressedPageSize
	props.MaxUncompressedPageSize = c.MaxUncompressedPageSize
	props.PageStreamingEnabled = c.PageStreamingEnabled
	props.BufferedStreamEnabled = c.BufferedStreamEnabled
	props.BufferSize = c.BufferSize

	return props
}
