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
	cfg := parquetReadConfigFromContext(t.Context())
	props := cfg.readerProperties(nil)
	require.Equal(t, parquet.DefaultMaxCompressedPageSize, props.MaxCompressedPageSize)
	require.Equal(t, parquet.DefaultMaxUncompressedPageSize, props.MaxUncompressedPageSize)
	require.False(t, props.PageStreamingEnabled)
	require.False(t, props.BufferedStreamEnabled)
	require.Equal(t, parquet.DefaultBufSize, props.BufferSize)
	require.False(t, cfg.PreAllocBinaryData)
	require.Equal(t, int64(ParquetBatchSizeDefault), cfg.BatchSize)

	intKeys := []string{
		ParquetMaxCompressedPageSizeBytesKey,
		ParquetMaxUncompressedPageSizeBytesKey,
		ParquetBufferSizeBytesKey,
	}
	for _, key := range intKeys {
		for _, invalid := range []string{"", "0", "-1", "abc", "1.5", "2147483648", "9223372036854775808"} {
			t.Run(key+"/"+invalid, func(t *testing.T) {
				_, err := ParseParquetReadConfig(iceberg.Properties{key: invalid})
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
				require.ErrorContains(t, err, key)
			})
		}
		for _, valid := range []string{"1", "1048576", "2147483647"} {
			_, err := ParseParquetReadConfig(iceberg.Properties{key: valid})
			require.NoError(t, err)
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
				_, err := ParseParquetReadConfig(iceberg.Properties{key: invalid})
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
				require.ErrorContains(t, err, key)
			})
		}
		for _, valid := range []string{"true", "false", "1", "0"} {
			_, err := ParseParquetReadConfig(iceberg.Properties{key: valid})
			require.NoError(t, err)
		}
	}

	configuredCfg, err := ParseParquetReadConfig(iceberg.Properties{
		ParquetMaxCompressedPageSizeBytesKey:   "1048576",
		ParquetMaxUncompressedPageSizeBytesKey: "2097152",
		ParquetPageStreamingEnabledKey:         "true",
		ParquetBufferedStreamEnabledKey:        "true",
		ParquetBufferSizeBytesKey:              "65536",
		ParquetPreAllocBinaryDataKey:           "1",
		ParquetBatchSizeKey:                    "4096",
	})
	require.NoError(t, err)
	configured := configuredCfg.readerProperties(nil)
	require.Equal(t, int64(1048576), configured.MaxCompressedPageSize)
	require.Equal(t, int64(2097152), configured.MaxUncompressedPageSize)
	require.True(t, configured.PageStreamingEnabled)
	require.True(t, configured.BufferedStreamEnabled)
	require.Equal(t, int64(65536), configured.BufferSize)
	require.True(t, configuredCfg.PreAllocBinaryData)
	require.Equal(t, int64(4096), configuredCfg.BatchSize)
}

func TestParseParquetReadConfigWithOverrides(t *testing.T) {
	base := iceberg.Properties{
		ParquetBufferSizeBytesKey: "16384",
		ParquetBatchSizeKey:       "512",
		"other.prop":              "keep",
	}
	options := iceberg.Properties{
		ParquetMaxCompressedPageSizeBytesKey:   "1048576",
		ParquetMaxUncompressedPageSizeBytesKey: "2097152",
		ParquetPageStreamingEnabledKey:         "true",
		ParquetBufferedStreamEnabledKey:        "true",
		ParquetBufferSizeBytesKey:              "65536",
		ParquetPreAllocBinaryDataKey:           "true",
		ParquetBatchSizeKey:                    "2048",
		"unrelated.option":                     "ignored",
	}

	got, err := ParseParquetReadConfigWithOverrides(base, options)
	require.NoError(t, err)
	require.Equal(t, "16384", base[ParquetBufferSizeBytesKey], "base properties must not be mutated")
	require.Equal(t, ParquetReadConfig{
		MaxCompressedPageSize:   1048576,
		MaxUncompressedPageSize: 2097152,
		PageStreamingEnabled:    true,
		BufferedStreamEnabled:   true,
		BufferSize:              65536,
		PreAllocBinaryData:      true,
		BatchSize:               2048,
	}, got)

	fromNilBase, err := ParseParquetReadConfigWithOverrides(nil, iceberg.Properties{
		ParquetPageStreamingEnabledKey: "true",
	})
	require.NoError(t, err)
	require.True(t, fromNilBase.PageStreamingEnabled)
	require.Equal(t, int64(ParquetBatchSizeDefault), fromNilBase.BatchSize)

	emptyBatchOpt, err := ParseParquetReadConfigWithOverrides(base, iceberg.Properties{
		ParquetBatchSizeKey: "",
		"unrelated":         "ignored",
	})
	require.NoError(t, err)
	require.Equal(t, int64(512), emptyBatchOpt.BatchSize)
	require.Equal(t, int64(16384), emptyBatchOpt.BufferSize)

	for _, tc := range []struct {
		name string
		raw  string
		want int64
	}{
		{name: "not_a_number", raw: "not-a-number", want: ParquetBatchSizeDefault},
		{name: "zero", raw: "0", want: 0},
		{name: "negative", raw: "-5", want: -5},
		{name: "overflow", raw: "99999999999999999999999999", want: ParquetBatchSizeDefault},
	} {
		t.Run("batch_size/"+tc.name, func(t *testing.T) {
			cfg, err := ParseParquetReadConfigWithOverrides(base, iceberg.Properties{
				ParquetBatchSizeKey: tc.raw,
			})
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.BatchSize)
		})
	}

	validOptOverridesInvalidBase, err := ParseParquetReadConfigWithOverrides(
		iceberg.Properties{ParquetBufferSizeBytesKey: "not-a-number"},
		iceberg.Properties{ParquetBufferSizeBytesKey: "32768"},
	)
	require.NoError(t, err)
	require.Equal(t, int64(32768), validOptOverridesInvalidBase.BufferSize)

	_, err = ParseParquetReadConfigWithOverrides(base, iceberg.Properties{
		ParquetBufferSizeBytesKey: "",
	})
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)

	defaults, err := ParseParquetReadConfigWithOverrides(nil, nil)
	require.NoError(t, err)
	require.Equal(t, defaultParquetReadConfig(), defaults)
}

func TestWithParquetReadConfigContext(t *testing.T) {
	require.Equal(t, defaultParquetReadConfig(), parquetReadConfigFromContext(t.Context()))

	outerCfg, err := ParseParquetReadConfig(iceberg.Properties{
		ParquetMaxCompressedPageSizeBytesKey: "1048576",
		ParquetBatchSizeKey:                  "256",
		ParquetPreAllocBinaryDataKey:         "true",
	})
	require.NoError(t, err)
	ctx := WithParquetReadConfig(t.Context(), outerCfg)
	require.Equal(t, outerCfg, parquetReadConfigFromContext(ctx))

	innerCfg, err := ParseParquetReadConfig(iceberg.Properties{
		ParquetMaxCompressedPageSizeBytesKey: "4096",
		ParquetBatchSizeKey:                  "512",
	})
	require.NoError(t, err)
	ctx = WithParquetReadConfig(ctx, innerCfg)
	require.Equal(t, innerCfg, parquetReadConfigFromContext(ctx))
}

func TestParquetPreAllocBinaryDataReaderProps(t *testing.T) {
	data, _ := pageLimitFixture(t, false, false)
	fs, source := pageLimitSource(t, data)

	for _, enabled := range []bool{false, true} {
		props := iceberg.Properties{}
		if enabled {
			props[ParquetPreAllocBinaryDataKey] = "true"
		}
		cfg, err := ParseParquetReadConfig(props)
		require.NoError(t, err)
		ctx := WithParquetReadConfig(t.Context(), cfg)

		sourceReader, err := source.GetReader(ctx)
		require.NoError(t, err)
		require.Equal(t, enabled, sourceReader.(wrapPqArrowReader).Props.PreAllocBinaryData)
		require.NoError(t, sourceReader.Close())

		openReader, err := (parquetFormat{}).Open(ctx, fs, "mem://page-limit-fixture/data.parquet")
		require.NoError(t, err)
		require.Equal(t, enabled, openReader.(wrapPqArrowReader).Props.PreAllocBinaryData)
		require.NoError(t, openReader.Close())
	}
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
	cfg, err := ParseParquetReadConfig(props)
	require.NoError(t, err)
	reader, err := source.GetReader(WithParquetReadConfig(t.Context(), cfg))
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
					cfg, err := ParseParquetReadConfig(values)
					require.NoError(t, err)
					ctx := WithParquetReadConfig(t.Context(), cfg)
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
		cfg, err := ParseParquetReadConfig(iceberg.Properties{ParquetMaxCompressedPageSizeBytesKey: size})
		require.NoError(t, err)
		ctx := WithParquetReadConfig(cache, cfg)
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

type recordingReaderAtSeeker struct {
	*bytes.Reader
	reads []int
}

func (r *recordingReaderAtSeeker) ReadAt(p []byte, off int64) (int, error) {
	r.reads = append(r.reads, len(p))

	return r.Reader.ReadAt(p, off)
}

func TestParquetDictionaryReaderBufferSize(t *testing.T) {
	data, _ := pageLimitFixture(t, false, true)
	metadataReader, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer metadataReader.Close()

	for _, tc := range []struct {
		name            string
		bufferedEnabled bool
		wantBufSize     int64
	}{
		{
			name:            "disabled_resets_to_default_buf_size",
			bufferedEnabled: false,
			wantBufSize:     parquet.DefaultBufSize,
		},
		{
			name:            "enabled_preserves_configured_buf_size",
			bufferedEnabled: true,
			wantBufSize:     32768,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configured := parquet.NewReaderProperties(memory.DefaultAllocator)
			configured.BufferedStreamEnabled = tc.bufferedEnabled
			configured.BufferSize = 32768

			src := &recordingReaderAtSeeker{Reader: bytes.NewReader(data)}
			reader, err := newParquetDictionaryReader(src, metadataReader.MetaData(), memory.DefaultAllocator, configured)
			require.NoError(t, err)
			defer reader.Close()

			require.Equal(t, tc.bufferedEnabled, configured.BufferedStreamEnabled, "must not mutate configured")
			require.Equal(t, int64(32768), configured.BufferSize, "must not mutate configured")

			pages, err := reader.RowGroup(0).GetColumnPageReader(0)
			require.NoError(t, err)
			defer pages.Close()
			require.True(t, pages.Next())
			require.NoError(t, pages.Err())
			require.NotEmpty(t, src.reads)
			require.Equal(t, int(tc.wantBufSize), src.reads[0])
		})
	}
}
