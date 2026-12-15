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
	"bytes"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// header returns a version 1 bitmap header.
func header(card, count int) []byte {
	return []byte{version, byte(card), byte(card >> 8), byte(card >> 16), byte(count), byte(count >> 8)}
}

// bitmapBytes concatenates a header and the parts that follow it.
func bitmapBytes(card, count int, parts ...[]byte) []byte {
	return slices.Concat(append([][]byte{header(card, count)}, parts...)...)
}

// assertPositions checks every position of bm, plus one container past the end.
func assertPositions(t *testing.T, bm *Bitmap, want []int) {
	t.Helper()
	var got []int
	for pos := range len(bm.offsets) * 256 {
		if bm.Contains(pos) {
			got = append(got, pos)
		}
	}
	want = slices.Sorted(slices.Values(want))
	assert.Equal(t, want, got)
}

func positions(from, to, step int) []int {
	var out []int
	for p := from; p < to; p += step {
		out = append(out, p)
	}

	return out
}

func TestPFORSpecVectors(t *testing.T) {
	cases := []struct {
		name  string
		bytes []byte
		want  []int
	}{
		{"all-zero-256", []byte{0x00, 0x00, 0x00}, slices.Repeat([]int{0}, 256)},
		{"all-five-51", []byte{0x00, 0x00, 0x05}, slices.Repeat([]int{5}, 51)},
		{"two-exceptions-8", []byte{0x80, 0x02, 0x00, 0x04, 0x07, 0xFF, 0xFE}, []int{0, 0, 0, 0, 0xFF, 0, 0, 0xFE}},
		{"width2-no-exc-3", []byte{0x02, 0x00, 0x06, 0x18}, []int{6, 7, 8}},
		{"width2-one-exc-4", []byte{0x32, 0x01, 0x06, 0x09, 0x01, 0xE0}, []int{6, 34, 8, 7}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := make([]int, len(tc.want))
			read, err := decodeChunks(tc.bytes, 0, out)
			require.NoError(t, err)
			assert.Equal(t, len(tc.bytes), read)
			assert.Equal(t, tc.want, out)
		})
	}
}

func TestSparseContainer(t *testing.T) {
	bm, err := New(bitmapBytes(3, 1, []byte{0x00, 0x00, 0x03}, []byte{0x00, 0x22, 0xFF}))
	require.NoError(t, err)
	assert.Equal(t, 3, bm.Cardinality())
	assertPositions(t, bm, []int{0, 34, 255})
}

func TestDenseContainerSpecExamples(t *testing.T) {
	cases := []struct {
		name      string
		container []byte
		want      []int
	}{
		{"0-31", slices.Concat([]byte{0xFF, 0xFF, 0xFF, 0xFF}, make([]byte, 28)), positions(0, 32, 1)},
		{"0-32", slices.Concat([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0x80}, make([]byte, 27)), positions(0, 33, 1)},
		{"0-15 and 240-255", slices.Concat([]byte{0xFF, 0xFF}, make([]byte, 28), []byte{0xFF, 0xFF}), slices.Concat(positions(0, 16, 1), positions(240, 256, 1))},
		{"even positions", bytes.Repeat([]byte{0xAA}, 32), positions(0, 256, 2)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bm, err := New(bitmapBytes(len(tc.want), 1, []byte{0x00, 0x00, 0x20}, tc.container))
			require.NoError(t, err)
			assertPositions(t, bm, tc.want)
		})
	}
}

func TestDenseDescriptorIgnoresLowBits(t *testing.T) {
	bm, err := New(bitmapBytes(256, 1, []byte{0x08, 0x00, 0x00, 0x21}, bytes.Repeat([]byte{0xFF}, 32)))
	require.NoError(t, err)
	assertPositions(t, bm, positions(0, 256, 1))
}

func TestMultipleContainers(t *testing.T) {
	// descriptors [2, 0, 32] packed with b1=8, then a sparse, an empty and a dense container
	dense := slices.Concat([]byte{0x80}, make([]byte, 30), []byte{0x01})
	bm, err := New(bitmapBytes(4, 3, []byte{0x08, 0x00, 0x00, 0x02, 0x00, 0x20}, []byte{0x07, 0x09}, dense))
	require.NoError(t, err)
	assertPositions(t, bm, []int{7, 9, 512, 767})
}

func TestEmptyBitmap(t *testing.T) {
	bm, err := New(header(0, 0))
	require.NoError(t, err)
	assert.Equal(t, 0, bm.Cardinality())
	assert.False(t, bm.Contains(0))
}

func TestPositionsOutsideBitmap(t *testing.T) {
	bm, err := New(bitmapBytes(1, 1, []byte{0x00, 0x00, 0x01}, []byte{0xFF}))
	require.NoError(t, err)
	assert.True(t, bm.Contains(255))
	for _, pos := range []int{-1, math.MinInt, 256, math.MaxInt} {
		assert.False(t, bm.Contains(pos), "pos %d", pos)
	}
}

func TestTrailingBytesIgnored(t *testing.T) {
	bm, err := New(bitmapBytes(1, 1, []byte{0x00, 0x00, 0x01}, []byte{0x05}, []byte{0xAA, 0xBB}))
	require.NoError(t, err)
	assertPositions(t, bm, []int{5})
}

func TestHeaderLimits(t *testing.T) {
	_, err := New(header(maxCardinality, 0))
	require.NoError(t, err, "cardinality at the cap is allowed")

	_, err = New(bitmapBytes(0, maxContainers, bytes.Repeat([]byte{0x00, 0x00, 0x00}, maxContainers/chunkSize)))
	require.NoError(t, err, "container count at the cap is allowed")

	_, err = New(header(maxCardinality+1, 0))
	require.ErrorIs(t, err, ErrCapExceeded)
	require.ErrorContains(t, err, "cardinality 2097153")

	_, err = New(header(0, maxContainers+1))
	require.ErrorIs(t, err, ErrCapExceeded)
	require.ErrorContains(t, err, "container count 8193")
}

func TestUnsupportedVersion(t *testing.T) {
	for _, v := range []byte{0, 2} {
		b := header(0, 0)
		b[0] = v
		_, err := New(b)
		require.ErrorIs(t, err, ErrUnsupportedVersion)
	}
}

func TestInvalidDescriptors(t *testing.T) {
	// reserved type bits (the 2 most significant bits) must not be read as a container
	for _, d := range []byte{0x40, 0x5F, 0x60, 0x80, 0xC0, 0xFF} {
		_, err := New(bitmapBytes(1, 1, []byte{0x00, 0x00, d}, make([]byte, 256)))
		require.ErrorIs(t, err, ErrMalformed, "descriptor %#x", d)
		require.ErrorContains(t, err, "not sparse or dense")
	}

	// the base m pushes the value past a byte: 1 + 0xFF = 256
	_, err := New(bitmapBytes(1, 1, []byte{0x01, 0x00, 0xFF, 0x80}, make([]byte, 256)))
	require.ErrorIs(t, err, ErrMalformed)
	require.ErrorContains(t, err, "descriptor 256")
	require.ErrorContains(t, err, "out of range")
}

func TestInvalidChunkHeaders(t *testing.T) {
	cases := []struct {
		name  string
		chunk []byte
	}{
		{"b1 = 9", []byte{0x09, 0x00, 0x00, 0x00, 0x00}},
		{"b2 = 9", []byte{0x91, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00}},
		{"b1 + b2 = 12", []byte{0x84, 0x01, 0x00, 0x00, 0x00, 0x01}},
		{"exception with b1 = 8", []byte{0x08, 0x01, 0x00, 0x05, 0x00}},
		{"more exceptions than values", []byte{0x01, 0x02, 0x00, 0x00, 0x00, 0x00}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(bitmapBytes(0, 1, tc.chunk, make([]byte, 32)))
			require.ErrorIs(t, err, ErrMalformed)
		})
	}
}

func TestExceptionOffsetOutOfRange(t *testing.T) {
	// b1=1, b2=0, one exception; offsets 1 and 5 are both past a 1-value chunk
	for _, o := range []byte{0x01, 0x05} {
		_, err := New(bitmapBytes(0, 1, []byte{0x01, 0x01, 0x00, 0x00, o}))
		require.ErrorIs(t, err, ErrMalformed, "offset %d", o)
		require.ErrorContains(t, err, "exception offset")
	}
}

func TestTruncated(t *testing.T) {
	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"partial header", []byte{0x01, 0x00, 0x00, 0x00, 0x00}},
		{"no descriptors", header(0, 1)},
		{"second chunk header cut to 2 bytes", bitmapBytes(0, 257, []byte{0x01, 0x00, 0x00}, make([]byte, 32), []byte{0x00, 0x00})},
		{"primary array", bitmapBytes(0, 1, []byte{0x08, 0x00, 0x00})},
		{"exception values", bitmapBytes(0, 1, []byte{0x11, 0x01, 0x00, 0x00, 0x00})},
		{"sparse container", bitmapBytes(3, 1, []byte{0x00, 0x00, 0x03}, []byte{0x00})},
		{"dense container", bitmapBytes(32, 1, []byte{0x00, 0x00, 0x20}, make([]byte, 31))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.data)
			require.ErrorIs(t, err, ErrTruncated)
		})
	}
}

func TestConcurrentContains(t *testing.T) {
	bm, err := New(bitmapBytes(2, 2, []byte{0x08, 0x00, 0x00, 0x01, 0x01}, []byte{0x05, 0x06}))
	require.NoError(t, err)

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			assert.True(t, bm.Contains(5))
			assert.True(t, bm.Contains(256+6))
		})
	}
	wg.Wait()
}
