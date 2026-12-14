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
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestParquetReadPropertiesDefaultsAndValidation(t *testing.T) {
	props, err := newParquetReaderProperties(t.Context(), nil)
	require.NoError(t, err)
	require.Equal(t, parquet.DefaultMaxCompressedPageSize, props.MaxCompressedPageSize)
	require.Equal(t, parquet.DefaultMaxUncompressedPageSize, props.MaxUncompressedPageSize)
	require.False(t, props.PageStreamingEnabled)
	require.False(t, props.BufferedStreamEnabled)
	require.Equal(t, parquet.DefaultBufSize, props.BufferSize)
	preAlloc, err := parquetPreAllocBinaryData(t.Context())
	require.NoError(t, err)
	require.False(t, preAlloc)

	intKeys := []string{
		ParquetMaxCompressedPageSizeBytesKey,
		ParquetMaxUncompressedPageSizeBytesKey,
		ParquetBufferSizeBytesKey,
	}
	for _, key := range intKeys {
		for _, invalid := range []string{"", "0", "-1", "abc", "1.5", "2147483648", "9223372036854775808"} {
			t.Run(key+"/"+invalid, func(t *testing.T) {
				values := iceberg.Properties{key: invalid}
				require.ErrorIs(t, ValidateParquetReadProperties(values), iceberg.ErrInvalidArgument)
				_, err := newParquetReaderProperties(WithTableProperties(t.Context(), values), nil)
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
				require.ErrorContains(t, err, key)
			})
		}
		for _, valid := range []string{"1", "1048576", "2147483647"} {
			require.NoError(t, ValidateParquetReadProperties(iceberg.Properties{key: valid}))
		}
	}

	boolKeys := []string{
		ParquetPageStreamingEnabledKey,
		ParquetBufferedStreamEnabledKey,
		ParquetPreAllocBinaryDataKey,
	}
	for _, key := range boolKeys {
		for _, invalid := range []string{"", "yes", "no", "2", "abc"} {
			t.Run(key+"/"+invalid, func(t *testing.T) {
				values := iceberg.Properties{key: invalid}
				err := ValidateParquetReadProperties(values)
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
				require.ErrorContains(t, err, key)
				ctx := WithTableProperties(t.Context(), values)
				if key == ParquetPreAllocBinaryDataKey {
					_, err = parquetPreAllocBinaryData(ctx)
				} else {
					_, err = newParquetReaderProperties(ctx, nil)
				}
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
				require.ErrorContains(t, err, key)
			})
		}
		for _, valid := range []string{"true", "false", "1", "0"} {
			require.NoError(t, ValidateParquetReadProperties(iceberg.Properties{key: valid}))
		}
	}

	configured, err := newParquetReaderProperties(WithTableProperties(t.Context(), iceberg.Properties{
		ParquetMaxCompressedPageSizeBytesKey:   "1048576",
		ParquetMaxUncompressedPageSizeBytesKey: "2097152",
		ParquetPageStreamingEnabledKey:         "true",
		ParquetBufferedStreamEnabledKey:        "true",
		ParquetBufferSizeBytesKey:              "65536",
		ParquetPreAllocBinaryDataKey:           "1",
	}), nil)
	require.NoError(t, err)
	require.Equal(t, int64(1048576), configured.MaxCompressedPageSize)
	require.Equal(t, int64(2097152), configured.MaxUncompressedPageSize)
	require.True(t, configured.PageStreamingEnabled)
	require.True(t, configured.BufferedStreamEnabled)
	require.Equal(t, int64(65536), configured.BufferSize)
	preAlloc, err = parquetPreAllocBinaryData(WithTableProperties(t.Context(), iceberg.Properties{
		ParquetPreAllocBinaryDataKey: "1",
	}))
	require.NoError(t, err)
	require.True(t, preAlloc)
}

func TestApplyParquetReadOptionOverrides(t *testing.T) {
	base := iceberg.Properties{
		ParquetBufferSizeBytesKey: "16384",
		"other.prop":              "keep",
	}
	options := iceberg.Properties{
		ParquetMaxCompressedPageSizeBytesKey:   "1048576",
		ParquetMaxUncompressedPageSizeBytesKey: "2097152",
		ParquetPageStreamingEnabledKey:         "true",
		ParquetBufferedStreamEnabledKey:        "true",
		ParquetBufferSizeBytesKey:              "65536",
		ParquetPreAllocBinaryDataKey:           "true",
		"unrelated.option":                     "ignored",
	}

	got := ApplyParquetReadOptionOverrides(base, options)
	require.Equal(t, "16384", base[ParquetBufferSizeBytesKey], "base properties must not be mutated")
	require.Equal(t, "keep", got["other.prop"])
	require.NotContains(t, got, "unrelated.option")
	for _, key := range parquetReadPropertyKeys {
		require.Equal(t, options[key], got[key])
	}

	fromNil := ApplyParquetReadOptionOverrides(nil, iceberg.Properties{ParquetPageStreamingEnabledKey: "true"})
	require.Equal(t, iceberg.Properties{ParquetPageStreamingEnabledKey: "true"}, fromNil)
	require.Equal(t, base, ApplyParquetReadOptionOverrides(base, iceberg.Properties{"unrelated": "ignored"}))
	require.Equal(t, base, ApplyParquetReadOptionOverrides(base, nil))
	require.Nil(t, ApplyParquetReadOptionOverrides(nil, nil))
}

func TestParquetPreAllocBinaryDataReaderProps(t *testing.T) {
	data, _ := pageLimitFixture(t, false, false)
	fs, source := pageLimitSource(t, data)

	for _, enabled := range []bool{false, true} {
		props := iceberg.Properties{}
		if enabled {
			props[ParquetPreAllocBinaryDataKey] = "true"
		}
		ctx := WithTableProperties(t.Context(), props)

		sourceReader, err := source.GetReader(ctx)
		require.NoError(t, err)
		require.Equal(t, enabled, sourceReader.(wrapPqArrowReader).Props.PreAllocBinaryData)
		require.NoError(t, sourceReader.Close())

		openReader, err := (parquetFormat{}).Open(ctx, fs, "mem://page-limit-fixture/data.parquet")
		require.NoError(t, err)
		require.Equal(t, enabled, openReader.(wrapPqArrowReader).Props.PreAllocBinaryData)
		require.NoError(t, openReader.Close())
	}

	invalidCtx := WithTableProperties(t.Context(), iceberg.Properties{ParquetPreAllocBinaryDataKey: "yes"})
	_, err := source.GetReader(invalidCtx)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	_, err = (parquetFormat{}).Open(invalidCtx, fs, "mem://page-limit-fixture/data.parquet")
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
}

// largePlainPageFixture writes one binary value large enough that its PLAIN
// data page exceeds the 1 MiB page-streaming threshold.
func largePlainPageFixture(t *testing.T) []byte {
	t.Helper()
	value := bytes.Repeat([]byte("stream-page-"), (2<<20)/len("stream-page-")+1)
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value", Type: arrow.BinaryTypes.Binary,
		Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": "1"}),
	}}, nil)
	builder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer builder.Release()
	builder.Append(value)
	column := builder.NewArray()
	defer column.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
	defer record.Release()
	var output bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &output, parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Uncompressed),
		parquet.WithDictionaryDefault(false),
		parquet.WithDataPageSize(4<<20)), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	return output.Bytes()
}

// pageDataLen returns len(Page.Data()) for the first data page of the single
// column, which is the whole uncompressed page unless page streaming hands back
// only the rep/def level region.
func pageDataLen(t *testing.T, source FileSource, streaming bool) int {
	t.Helper()
	props := iceberg.Properties{}
	if streaming {
		props[ParquetPageStreamingEnabledKey] = "true"
	}
	reader, err := source.GetReader(WithTableProperties(t.Context(), props))
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	pq := reader.(wrapPqArrowReader).ParquetReader()
	pages, err := pq.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	defer func() { require.NoError(t, pages.Close()) }()
	require.True(t, pages.Next())
	require.NoError(t, pages.Err())

	return len(pages.Page().Data())
}

func TestParquetPageStreamingReleasesLargePage(t *testing.T) {
	_, source := pageLimitSource(t, largePlainPageFixture(t))

	full := pageDataLen(t, source, false)
	streamed := pageDataLen(t, source, true)
	t.Logf("page bytes: streaming off=%d on=%d", full, streamed)
	require.Greater(t, full, 1<<20, "the whole page must be materialized when streaming is off")
	require.Less(t, streamed, 1<<20, "streaming must hand back the level region only")
}

func pageLimitFixture(t *testing.T, compressed, dictionary bool) ([]byte, []byte) {
	t.Helper()
	value := bytes.Repeat([]byte("page-limit"), 8192)
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value", Type: arrow.BinaryTypes.Binary,
		Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": "1"}),
	}}, nil)
	builder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer builder.Release()
	builder.Append(value)
	column := builder.NewArray()
	defer column.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
	defer record.Release()
	codec := compress.Codecs.Uncompressed
	if compressed {
		codec = compress.Codecs.Zstd
	}
	var output bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &output, parquet.NewWriterProperties(
		parquet.WithCompression(codec), parquet.WithDictionaryDefault(dictionary),
		parquet.WithDataPageSize(256*1024), parquet.WithDictionaryPageSizeLimit(256*1024)), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	return output.Bytes(), value
}

func pageLimitSource(t *testing.T, data []byte) (icebergio.WriteFileIO, FileSource) {
	t.Helper()
	const location = "mem://page-limit-fixture/data.parquet"
	fs := icebergio.NewMemFS()
	require.NoError(t, fs.WriteFile(t.Context(), location, data))
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		location, iceberg.ParquetFile, nil, nil, nil, 1, int64(len(data)))
	require.NoError(t, err)
	source, err := GetFile(t.Context(), fs, builder.Build(), false)
	require.NoError(t, err)

	return fs, source
}

func readPageLimitValue(ctx context.Context, reader FileReader) ([]byte, error) {
	records, err := reader.GetRecords(ctx, nil, nil)
	if err != nil {
		return nil, err
	}
	defer records.Release()
	var value []byte
	for records.Next() {
		value = bytes.Clone(records.RecordBatch().Column(0).(*array.Binary).Value(0))
	}
	if err := records.Err(); err != nil && err != io.EOF {
		return nil, err
	}

	return value, nil
}

func TestParquetReadPageLimitsAcrossReaderPaths(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		data, want := pageLimitFixture(t, compressed, false)
		fs, source := pageLimitSource(t, data)
		for _, path := range []string{"open", "source", "cache"} {
			for _, limit := range []string{"compressed", "uncompressed", "generous"} {
				if compressed && limit == "compressed" {
					continue
				}
				t.Run(fmt.Sprintf("%t/%s/%s", compressed, path, limit), func(t *testing.T) {
					values := iceberg.Properties{ParquetMaxCompressedPageSizeBytesKey: "1048576", ParquetMaxUncompressedPageSizeBytesKey: "1048576"}
					switch limit {
					case "compressed":
						values[ParquetMaxCompressedPageSizeBytesKey] = "1024"
					case "uncompressed":
						values[ParquetMaxUncompressedPageSizeBytesKey] = "1024"
					}
					ctx := WithTableProperties(t.Context(), values)
					if path == "cache" {
						ctx = WithParquetMetadataCache(ctx)
					}
					for range 2 {
						var reader FileReader
						var err error
						if path == "open" {
							reader, err = (parquetFormat{}).Open(ctx, fs, "mem://page-limit-fixture/data.parquet")
						} else {
							reader, err = source.GetReader(ctx)
						}
						require.NoError(t, err)
						value, readErr := readPageLimitValue(ctx, reader)
						require.NoError(t, reader.Close())
						if limit == "generous" {
							require.NoError(t, readErr)
							require.Equal(t, want, value)
						} else {
							require.ErrorContains(t, readErr, limit+" page size")
						}
					}
				})
			}
		}
	}
}

func TestParquetMetadataCacheDoesNotCachePageLimits(t *testing.T) {
	data, want := pageLimitFixture(t, false, false)
	_, source := pageLimitSource(t, data)
	cache := WithParquetMetadataCache(t.Context())
	for _, size := range []string{"1048576", "1024", "1048576"} {
		ctx := WithTableProperties(cache, iceberg.Properties{ParquetMaxCompressedPageSizeBytesKey: size})
		reader, err := source.GetReader(ctx)
		require.NoError(t, err)
		value, readErr := readPageLimitValue(ctx, reader)
		require.NoError(t, reader.Close())
		if size == "1024" {
			require.ErrorContains(t, readErr, "compressed page size")
		} else {
			require.NoError(t, readErr)
			require.Equal(t, want, value)
		}
	}
}

func TestParquetDictionaryReaderKeepsPageLimits(t *testing.T) {
	data, _ := pageLimitFixture(t, false, true)
	metadataReader, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer metadataReader.Close()
	configured := parquet.NewReaderProperties(memory.DefaultAllocator)
	configured.MaxCompressedPageSize = 1024
	configured.BufferSize = 32768
	configured.PageStreamingEnabled = true
	reader, err := newParquetDictionaryReader(bytes.NewReader(data), metadataReader.MetaData(), memory.DefaultAllocator, configured)
	require.NoError(t, err)
	defer reader.Close()
	require.False(t, configured.BufferedStreamEnabled, "the temporary reader must not mutate shared properties")
	require.Equal(t, int64(32768), configured.BufferSize)
	require.True(t, configured.PageStreamingEnabled)
	pages, err := reader.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	defer pages.Close()
	require.False(t, pages.Next())
	require.ErrorContains(t, pages.Err(), "compressed page size")
}
