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

package main

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseDurationRejectsInvalidValues(t *testing.T) {
	for _, input := range []string{"-1d", "-1h", "NaNd", "+Infd", "106752d"} {
		t.Run(input, func(t *testing.T) {
			_, err := parseDuration(input)
			require.Error(t, err)
		})
	}
}

func TestParseDurationAcceptsZeroAndChecksDayOverflow(t *testing.T) {
	zero, err := parseDuration("0d")
	require.NoError(t, err)
	require.Zero(t, zero)

	withinRange, err := parseDuration("106751d")
	require.NoError(t, err)
	require.Equal(t, 106751*24*time.Hour, withinRange)

	_, err = parseDuration("2562047h47m16.854775808s")
	require.Error(t, err)
}

func TestFormatDurationMs(t *testing.T) {
	firstOverflow := int64(math.MaxInt64/int64(time.Millisecond)) + 1
	value := func(ms int64) *int64 { return &ms }
	tests := []struct {
		name string
		ms   *int64
		want string
	}{
		{name: "nil", want: "-"},
		{name: "one hour", ms: value(3600000), want: "1h"},
		{name: "one minute and thirty seconds", ms: value(90000), want: "1m30s"},
		{name: "largest value that fits", ms: value(math.MaxInt64 / int64(time.Millisecond)), want: "2562047h47m16.854s"},
		{name: "first value that overflows", ms: value(firstOverflow), want: "9223372036855ms"},
		{name: "maximum int64", ms: value(math.MaxInt64), want: "9223372036854775807ms"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, formatDurationMs(tt.ms))
		})
	}
}
