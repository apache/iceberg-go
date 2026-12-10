// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package uuid_test

import (
	"testing"

	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFromBytes(t *testing.T) {
	want := uuid.MustParse("01234567-89ab-cdef-0123-456789abcdef")

	got, err := uuid.FromBytes(want[:])
	require.NoError(t, err)
	assert.Equal(t, want, got)

	for _, n := range []int{0, 15, 17} {
		_, err := uuid.FromBytes(make([]byte, n))
		assert.Error(t, err, "%d bytes", n)
	}
}

func TestNewV7(t *testing.T) {
	u := uuid.NewV7()
	assert.Equal(t, byte(7), u[6]>>4, "version")
	assert.Equal(t, byte(0b10), u[8]>>6, "variant")
}

func TestFromArray(t *testing.T) {
	type otherUUID [16]byte

	want := uuid.MustParse("01234567-89ab-cdef-0123-456789abcdef")
	for _, v := range []any{want, [16]byte(want), otherUUID(want)} {
		got, ok := uuid.FromArray(v)
		assert.True(t, ok, "%T", v)
		assert.Equal(t, want, got, "%T", v)
	}

	for _, v := range []any{nil, want.String(), want[:], [15]byte{}} {
		_, ok := uuid.FromArray(v)
		assert.False(t, ok, "%T", v)
	}
}
