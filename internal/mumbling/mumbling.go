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

// Package mumbling decodes the Mumbling compressed-bitmap format
// (format/mumbling-spec.md, version 1) used for bounded-size deletion vectors.
package mumbling

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by New, for use with errors.Is.
var (
	// ErrTruncated means the buffer is shorter than the structure it declares.
	ErrTruncated = errors.New("mumbling: truncated buffer")
	// ErrMalformed means the bytes are present but invalid.
	ErrMalformed = errors.New("mumbling: malformed data")
	// ErrCapExceeded means a header value is above the spec cap.
	ErrCapExceeded = errors.New("mumbling: spec cap exceeded")
	// ErrUnsupportedVersion means the format version is not 1.
	ErrUnsupportedVersion = errors.New("mumbling: unsupported version")
)

const (
	version           = 1
	headerSize        = 6
	chunkHeaderSize   = 3
	chunkSize         = 256
	denseContainerBit = 0x20
	reservedTypeBits  = 0xC0
	denseBytes        = 32
	maxBitWidth       = 8

	maxContainers  = 8192
	maxCardinality = maxContainers * 256
)

// Bitmap is a read-only view over a Mumbling-encoded byte slice. New validates
// the whole buffer, so a Bitmap is safe for concurrent use.
type Bitmap struct {
	data        []byte
	cardinality int
	offsets     []int // container i spans data[offsets[i]:offsets[i+1]]
}

// New validates data and returns a Bitmap that reads from it without copying.
// The caller must not modify data while the Bitmap is in use. Like the Java
// reader, New trusts that sparse positions are ascending and that the header
// cardinality matches the containers.
func New(data []byte) (*Bitmap, error) {
	if len(data) < headerSize {
		return nil, fmt.Errorf("%w: header needs %d bytes, have %d", ErrTruncated, headerSize, len(data))
	}
	if data[0] != version {
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedVersion, data[0])
	}
	card := int(data[1]) | int(data[2])<<8 | int(data[3])<<16
	count := int(data[4]) | int(data[5])<<8
	if count > maxContainers {
		return nil, fmt.Errorf("%w: container count %d > %d", ErrCapExceeded, count, maxContainers)
	}
	if card > maxCardinality {
		return nil, fmt.Errorf("%w: cardinality %d > %d", ErrCapExceeded, card, maxCardinality)
	}

	descriptors := make([]int, count)
	read, err := decodeChunks(data, headerSize, descriptors)
	if err != nil {
		return nil, err
	}
	offsets := make([]int, count+1)
	offsets[0] = headerSize + read
	for i, d := range descriptors {
		switch {
		case d > 0xFF:
			return nil, fmt.Errorf("%w: descriptor %d for container %d is out of range", ErrMalformed, d, i)
		case d&reservedTypeBits != 0:
			return nil, fmt.Errorf("%w: descriptor %d for container %d is not sparse or dense", ErrMalformed, d, i)
		case d&denseContainerBit != 0: // the spec says to ignore the low bits of a dense descriptor
			offsets[i+1] = offsets[i] + denseBytes
		default:
			offsets[i+1] = offsets[i] + d
		}
	}
	if end := offsets[count]; end > len(data) {
		return nil, fmt.Errorf("%w: containers end at byte %d, have %d", ErrTruncated, end, len(data))
	}

	return &Bitmap{data: data, cardinality: card, offsets: offsets}, nil
}

// Cardinality returns the number of set bits stored in the header.
func (b *Bitmap) Cardinality() int { return b.cardinality }

// Contains reports whether bit pos is set. Positions outside the bitmap are unset.
func (b *Bitmap) Contains(pos int) bool {
	if pos < 0 {
		return false
	}
	idx := pos >> 8
	if idx >= len(b.offsets)-1 {
		return false
	}
	start, end := b.offsets[idx], b.offsets[idx+1]
	posInContainer := pos & 0xFF

	if end-start == denseBytes {
		// dense: bit 0 is the most significant bit of the first byte
		return (b.data[start+(posInContainer>>3)]>>(7-(posInContainer&7)))&1 == 1
	}
	// sparse: sorted positions, one byte per set bit
	for _, stored := range b.data[start:end] {
		if int(stored) == posInContainer {
			return true
		}
		if int(stored) > posInContainer {
			return false
		}
	}

	return false
}

// decodeChunks PFOR-decodes len(out) values starting at offset and returns the bytes read.
func decodeChunks(data []byte, offset int, out []int) (int, error) {
	read := 0
	for done := 0; done < len(out); done += chunkSize {
		n, err := decodeChunk(data, offset+read, out[done:min(done+chunkSize, len(out))])
		if err != nil {
			return 0, err
		}
		read += n
	}

	return read, nil
}

// decodeChunk decodes one PFOR chunk of len(out) values and returns the bytes read.
func decodeChunk(data []byte, off int, out []int) (int, error) {
	if off+chunkHeaderSize > len(data) {
		return 0, fmt.Errorf("%w: chunk header at %d", ErrTruncated, off)
	}
	b1 := int(data[off]) & 0x0F
	b2 := int(data[off]) >> 4
	excCount := int(data[off+1])
	base := int(data[off+2])
	switch {
	case b1+b2 > maxBitWidth:
		return 0, fmt.Errorf("%w: chunk at %d has bit widths %d and %d (sum must be at most %d)", ErrMalformed, off, b1, b2, maxBitWidth)
	case b1 == maxBitWidth && excCount > 0:
		return 0, fmt.Errorf("%w: chunk at %d has %d exceptions with %d-bit primary values", ErrMalformed, off, excCount, maxBitWidth)
	case excCount > len(out):
		return 0, fmt.Errorf("%w: chunk at %d has %d exceptions for %d values", ErrMalformed, off, excCount, len(out))
	}
	read := chunkHeaderSize

	n, err := unpackBits(data, off+read, b1, out)
	if err != nil {
		return 0, err
	}
	read += n

	if excCount > 0 {
		excOffsets := make([]int, excCount)
		excValues := make([]int, excCount)
		if n, err = unpackBits(data, off+read, 8, excOffsets); err != nil {
			return 0, err
		}
		read += n
		if n, err = unpackBits(data, off+read, b2, excValues); err != nil {
			return 0, err
		}
		read += n
		for i, o := range excOffsets {
			if o >= len(out) {
				return 0, fmt.Errorf("%w: exception offset %d out of range (chunk len %d)", ErrMalformed, o, len(out))
			}
			out[o] |= excValues[i] << b1
		}
	}
	for i := range out {
		out[i] += base
	}

	return read, nil
}

// unpackBits reads len(out) values of width bits each, MSB-first, and returns the bytes read.
func unpackBits(data []byte, off, width int, out []int) (int, error) {
	if width == 0 {
		clear(out)

		return 0, nil
	}
	size := (len(out)*width + 7) / 8
	if off+size > len(data) {
		return 0, fmt.Errorf("%w: bit-packed section at %d", ErrTruncated, off)
	}
	bitPos := 0
	for i := range out {
		v := 0
		for range width {
			bit := int(data[off+(bitPos>>3)]>>(7-(bitPos&7))) & 1
			v = (v << 1) | bit
			bitPos++
		}
		out[i] = v
	}

	return size, nil
}
