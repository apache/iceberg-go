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

package iceberg_test

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

func TestDateLiteralISOYears(t *testing.T) {
	// Expected epoch days and canonical forms come from Java's ISO_LOCAL_DATE.
	tests := []struct {
		input, canonical string
		days             int32
	}{
		{"1970-01-01", "1970-01-01", 0},
		{"1969-12-31", "1969-12-31", -1},
		{"0000-02-29", "0000-02-29", -719469},
		{"-0004-02-29", "-0004-02-29", -720930},
		{"-0001-01-01", "-0001-01-01", -719893},
		{"9999-12-31", "9999-12-31", 2932896},
		{"+10000-01-01", "+10000-01-01", 2932897},
		{"+10000-02-29", "+10000-02-29", 2932956},
		{"-10000-01-01", "-10000-01-01", -4371953},
		{"+00001-01-01", "0001-01-01", -719162},
		{"-00001-01-01", "-0001-01-01", -719893},
		{"+00000-01-01", "0000-01-01", -719528},
		{"+5881580-07-11", "+5881580-07-11", math.MaxInt32},
		{"-5877641-06-23", "-5877641-06-23", math.MinInt32},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			lit, err := iceberg.StringLiteral(tt.input).To(iceberg.PrimitiveTypes.Date)
			require.NoError(t, err)
			require.Equal(t, iceberg.DateLiteral(tt.days), lit)
			require.Equal(t, tt.canonical, lit.String())
			encoded, err := json.Marshal(lit)
			require.NoError(t, err)
			require.JSONEq(t, `"`+tt.canonical+`"`, string(encoded))
		})
	}
}

func TestDateLiteralRejectsInvalidISOYearsAndRange(t *testing.T) {
	for _, input := range []string{
		"10000-01-01", "-0000-01-01", "+0001-01-01", "001-01-01",
		"+10000-1-01", "+10000-01-1", "+10001-02-29", "-0001-02-29",
		"2024-02-30", "2024-00-01", "2024-13-01", "2024-01-00",
		"+5881580-07-12", "-5877641-06-22", "+999999999-01-01",
		"+00000000001-01-01", " 2024-01-01", "2024-01-01 ", "２０２４-01-01",
	} {
		t.Run(input, func(t *testing.T) {
			_, err := iceberg.StringLiteral(input).To(iceberg.PrimitiveTypes.Date)
			require.ErrorIs(t, err, iceberg.ErrBadCast)
		})
	}
}

func TestDateLiteralRoundTripsAcrossDayRange(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for range 10000 {
		day := iceberg.DateLiteral(int32(random.Uint32()))
		parsed, err := iceberg.StringLiteral(day.String()).To(iceberg.PrimitiveTypes.Date)
		require.NoError(t, err, "day %d", int32(day))
		require.Equal(t, day, parsed)
	}
}

func TestExpandedDateDefaultsRoundTrip(t *testing.T) {
	for _, tt := range []struct {
		value any
		want  string
	}{
		{iceberg.Date(2932897), "+10000-01-01"},
		{iceberg.Date(-719893), "-0001-01-01"},
		{int64(math.MaxInt32), "+5881580-07-11"},
		{int64(math.MinInt32), "-5877641-06-23"},
		{"+010000-01-01", "+10000-01-01"},
	} {
		field := iceberg.NestedField{
			ID: 1, Name: "expiry", Type: iceberg.PrimitiveTypes.Date,
			InitialDefault: tt.value, WriteDefault: tt.value,
		}
		data, err := json.Marshal(field)
		require.NoError(t, err)
		var reloaded iceberg.NestedField
		require.NoError(t, json.Unmarshal(data, &reloaded))
		require.Equal(t, tt.want, reloaded.InitialDefault)
		require.Equal(t, tt.want, reloaded.WriteDefault)
	}
}
