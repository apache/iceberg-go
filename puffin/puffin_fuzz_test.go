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

package puffin_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go/puffin"
)

// fuzzMaxSize is a small WithMaxBlobSize and WithMaxFooterSize, so the fuzzer
// can reach both limits with short inputs.
const fuzzMaxSize = 1 << 20

// FuzzReader feeds arbitrary bytes to the Puffin reader. The reader must not
// panic, every blob it returns must fit within WithMaxBlobSize, the
// availability limit SECURITY-THREAT-MODEL.md documents, and ReadAllBlobs,
// which reads in offset order, must return what ReadBlob returns per index.
func FuzzReader(f *testing.F) {
	// The testdata Puffin files: empty, uncompressed and zstd blobs, an
	// LZ4-compressed footer, and a deletion vector.
	for _, name := range []string{
		"empty-puffin-uncompressed.bin",
		"sample-metric-data-uncompressed.bin",
		"sample-metric-data-compressed-zstd.bin",
		"compressed-footer-lz4-cli.puffin",
		"deletion-vector-v1.puffin",
	} {
		data, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	// None of those has an LZ4-compressed blob, so write one.
	f.Add(lz4BlobsSeed(f))

	f.Fuzz(func(t *testing.T, data []byte) {
		r, err := puffin.NewReader(bytes.NewReader(data),
			puffin.WithMaxBlobSize(fuzzMaxSize), puffin.WithMaxFooterSize(fuzzMaxSize))
		if err != nil {
			return
		}

		single := make([][]byte, len(r.Blobs()))
		allRead := true
		for i := range single {
			blob, err := r.ReadBlob(i)
			if err != nil {
				allRead = false

				continue
			}
			if len(blob.Data) > fuzzMaxSize {
				t.Fatalf("blob %d decoded to %d bytes, above the %d byte limit", i, len(blob.Data), fuzzMaxSize)
			}
			single[i] = blob.Data
		}

		blobs, err := r.ReadAllBlobs()
		if err != nil {
			if allRead {
				t.Fatalf("ReadAllBlobs failed after every ReadBlob succeeded: %v", err)
			}

			return
		}
		if len(blobs) != len(single) {
			t.Fatalf("ReadAllBlobs returned %d blobs, the footer lists %d", len(blobs), len(single))
		}
		for i, blob := range blobs {
			if !bytes.Equal(blob.Data, single[i]) {
				t.Fatalf("blob %d differs between ReadAllBlobs and ReadBlob", i)
			}
		}
	})
}

// lz4BlobsSeed writes a Puffin file with two LZ4-compressed blobs.
func lz4BlobsSeed(f *testing.F) []byte {
	f.Helper()
	var buf bytes.Buffer
	w, err := puffin.NewWriter(&buf)
	if err != nil {
		f.Fatal(err)
	}
	for _, payload := range []string{"abcabcabcabc", "the second blob"} {
		_, err := w.AddBlob(puffin.BlobMetadataInput{
			Type:             puffin.BlobTypeDataSketchesTheta,
			Fields:           []int32{1},
			CompressionCodec: puffin.CompressionCodecLZ4,
		}, []byte(payload))
		if err != nil {
			f.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		f.Fatal(err)
	}

	return buf.Bytes()
}
