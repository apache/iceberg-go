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
	"testing"

	"github.com/stretchr/testify/require"
)

// benchBitmap builds n containers; each is dense with probability pDense, else sparse with up to maxSparse positions.
func benchBitmap(n int, pDense float64, maxSparse int, seed int64) []byte {
	rng := rand.New(rand.NewSource(seed))
	descriptors := make([]int, n)
	var containers []byte
	card := 0
	for i := range descriptors {
		if rng.Float64() < pDense {
			dense := make([]byte, denseBytes)
			for j := range dense {
				dense[j] = byte(rng.Intn(256))
				card += bits.OnesCount8(dense[j])
			}
			descriptors[i] = denseContainerBit
			containers = append(containers, dense...)

			continue
		}
		set := make([]bool, 256)
		for k := rng.Intn(maxSparse + 1); k > 0; {
			if p := rng.Intn(256); !set[p] {
				set[p] = true
				k--
			}
		}
		for p, ok := range set {
			if ok {
				containers = append(containers, byte(p))
				descriptors[i]++
			}
		}
		card += descriptors[i]
	}

	return bitmapBytes(card, n, pforEncode(descriptors), containers)
}

var (
	benchShapes = []struct {
		name string
		data []byte
	}{
		{"mixed-1024", benchBitmap(1024, 0.5, 31, 1)},
		{"sparse5-8192", benchBitmap(8192, 0, 5, 2)},
		{"dense-8192", benchBitmap(8192, 1, 0, 3)},
	}
	benchSink bool
)

func BenchmarkNewAndContains(b *testing.B) {
	for _, s := range benchShapes {
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bm, err := New(s.data)
				if err != nil {
					b.Fatal(err)
				}
				benchSink = bm.Contains(300)
			}
		})
	}
}

func BenchmarkContains(b *testing.B) {
	for _, s := range benchShapes {
		b.Run(s.name, func(b *testing.B) {
			bm, err := New(s.data)
			require.NoError(b, err)
			limit := (len(bm.offsets) - 1) * 256
			b.ReportAllocs()
			pos := 0
			for b.Loop() {
				benchSink = bm.Contains(pos)
				if pos += 97; pos >= limit {
					pos -= limit
				}
			}
		})
	}
}
