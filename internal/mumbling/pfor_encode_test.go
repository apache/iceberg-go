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

package mumbling

import (
	"math/bits"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPForEncodeSpecBytes(t *testing.T) {
	cases := []struct {
		name   string
		values []int
		want   []byte
	}{
		{"all-zero-256", slices.Repeat([]int{0}, 256), []byte{0x00, 0x00, 0x00}},
		{"all-five-51", slices.Repeat([]int{5}, 51), []byte{0x00, 0x00, 0x05}},
		{"two-exceptions-8", []int{0, 0, 0, 0, 0xFF, 0, 0, 0xFE}, []byte{0x80, 0x02, 0x00, 0x04, 0x07, 0xFF, 0xFE}},
		{"width2-no-exc-3", []int{6, 7, 8}, []byte{0x02, 0x00, 0x06, 0x18}},
		// a size tie goes to the larger primary width, like the Java encoder
		{"width2-tiebreak-4", []int{6, 34, 8, 7}, []byte{0x05, 0x00, 0x06, 0x07, 0x04, 0x10}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := pforEncode(tc.values)
			require.Equal(t, tc.want, got)
			back, err := pforDecode(got, len(tc.values))
			require.NoError(t, err)
			assert.Equal(t, tc.values, back)
		})
	}
}

func TestPForRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(1938745))
	for _, n := range []int{1, 7, 8, 9, 255, 256, 257, 512, 1000, 8192} {
		for range 50 {
			vals := make([]int, n)
			maxV := rng.Intn(256)
			for i := range vals {
				vals[i] = rng.Intn(maxV + 1)
			}
			dec, err := pforDecode(pforEncode(vals), n)
			require.NoError(t, err, "n=%d", n)
			require.Equal(t, vals, dec, "n=%d", n)
		}
	}
}

// pforDecode decodes count values with the production chunk decoder.
func pforDecode(data []byte, count int) ([]int, error) {
	out := make([]int, count)
	if _, err := decodeChunks(data, 0, out); err != nil {
		return nil, err
	}

	return out, nil
}

// pforEncode encodes unsigned byte values (0-255) the way the Java PFOREncoding does.
func pforEncode(values []int) []byte {
	out := make([]byte, chunkHeaderSize*((len(values)+chunkSize-1)/chunkSize)+len(values))
	written := 0
	for done := 0; done < len(values); done += chunkSize {
		written += encodeChunk(values[done:min(done+chunkSize, len(values))], out[written:])
	}

	return out[:written]
}

func encodeChunk(values []int, out []byte) int {
	base := slices.Min(values)
	normalized := make([]int, len(values))
	setBits := 0
	for i, v := range values {
		normalized[i] = v - base
		setBits |= normalized[i]
	}
	maxWidth := bits.Len(uint(setBits))
	b1, excCount := chooseBitWidth(normalized, maxWidth)
	b2 := maxWidth - b1

	// b1 == 8 stores the original values with b2, e and m set to 0
	if b1 == 8 {
		writeHeader(out, 8, 0, 0, 0)

		return chunkHeaderSize + packBits(out[chunkHeaderSize:], 8, values)
	}

	written := writeHeader(out, b1, b2, excCount, base)
	written += packBits(out[written:], b1, normalized)
	if excCount > 0 {
		excOffsets := make([]int, 0, excCount)
		excValues := make([]int, 0, excCount)
		for i, v := range normalized {
			if v >= 1<<b1 {
				excOffsets = append(excOffsets, i)
				excValues = append(excValues, v>>b1)
			}
		}
		written += packBits(out[written:], 8, excOffsets)
		written += packBits(out[written:], b2, excValues)
	}

	return written
}

// chooseBitWidth picks the primary width with the smallest chunk, preferring the larger width on ties.
func chooseBitWidth(normalized []int, maxWidth int) (int, int) {
	bestWidth, bestExc, bestSize := 0, 0, int(^uint(0)>>1)
	for width := range maxWidth + 1 {
		exc := 0
		if width < 8 {
			for _, v := range normalized {
				if v >= 1<<width {
					exc++
				}
			}
		}
		size := byteWidth(len(normalized)*width) + exc + byteWidth(exc*(maxWidth-width))
		if size <= bestSize {
			bestSize, bestWidth, bestExc = size, width, exc
		}
	}

	return bestWidth, bestExc
}

func writeHeader(out []byte, b1, b2, excCount, base int) int {
	out[0] = byte(b2<<4 | b1)
	out[1] = byte(excCount)
	out[2] = byte(base)

	return chunkHeaderSize
}

// packBits writes values of width bits each, MSB-first, and returns the bytes written.
func packBits(out []byte, width int, values []int) int {
	bitPos := 0
	for _, v := range values {
		for k := width - 1; k >= 0; k-- {
			out[bitPos>>3] |= byte((v>>k)&1) << (7 - (bitPos & 7))
			bitPos++
		}
	}

	return byteWidth(len(values) * width)
}

func byteWidth(numBits int) int { return (numBits + 7) / 8 }
