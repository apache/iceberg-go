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
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

// FuzzNew checks that New never panics and that an accepted bitmap stays in bounds.
func FuzzNew(f *testing.F) {
	for _, row := range readFixtures(f, "bitmap-java-fixtures.tsv") {
		buf, err := hex.DecodeString(row[0])
		require.NoError(f, err)
		f.Add(buf)
	}
	f.Add(header(0, 0))
	f.Add(bitmapBytes(1, 1, []byte{0x00, 0x00, 0x01}, []byte{0x05}))
	f.Add(bitmapBytes(32, 1, []byte{0x00, 0x00, 0x20}))
	f.Add(bitmapBytes(0, 3, []byte{0x00}))
	f.Add(bitmapBytes(0, 1, []byte{0x01, 0x01, 0x00, 0x00, 0x05}))
	f.Add(bitmapBytes(0, 300, []byte{0x12, 0x02, 0x00}))

	f.Fuzz(func(t *testing.T, data []byte) {
		bm, err := New(data)
		if err != nil {
			return
		}
		containers := len(bm.offsets) - 1
		require.LessOrEqual(t, bm.offsets[containers], len(data))
		for _, pos := range []int{0, 1, 255, 256, containers*256 - 1, containers * 256} {
			bm.Contains(pos)
		}
	})
}
