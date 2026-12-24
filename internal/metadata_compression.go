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
	"compress/gzip"
	"fmt"
	"io"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// These values match the table.MetadataCompressionCodec constants. They are
// repeated here because this package cannot import the table package.
const (
	metadataCompressionCodecGzip = "gzip"
	metadataCompressionCodecZstd = "zstd"
)

// MetadataCompressionCodec returns the compression codec of a table or view
// metadata file from its file name, or an empty string when the file is not
// compressed.
func MetadataCompressionCodec(location string) string {
	switch {
	case strings.HasSuffix(location, ".gz.metadata.json") || strings.HasSuffix(location, "metadata.json.gz"):
		return metadataCompressionCodecGzip
	case strings.HasSuffix(location, ".zstd.metadata.json") || strings.HasSuffix(location, "metadata.json.zstd"):
		return metadataCompressionCodecZstd
	default:
		return ""
	}
}

// NewMetadataDecompressor returns a reader that decompresses a metadata file
// written with the given codec.
func NewMetadataDecompressor(r io.Reader, codec string) (io.ReadCloser, error) {
	switch codec {
	case metadataCompressionCodecGzip:
		return gzip.NewReader(r)
	case metadataCompressionCodecZstd:
		dec, err := zstd.NewReader(r)
		if err != nil {
			return nil, err
		}

		return dec.IOReadCloser(), nil
	default:
		return nil, fmt.Errorf("unsupported metadata decompression codec: %s", codec)
	}
}
