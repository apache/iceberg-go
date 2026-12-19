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
	"math"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBucketTransformerSpecHashVectors checks BucketTransform.Transformer, the
// hash the partitioned fanout writer uses to place rows, against the test
// values in Appendix B of the Iceberg table spec. Each value is the Go type
// the writer passes for that Iceberg type. A wrong hash writes rows to a
// bucket that other engines do not look in, so their scans miss the rows
// without an error.
func TestBucketTransformerSpecHashVectors(t *testing.T) {
	// The transform masks the hash's sign bit before the modulo, so with
	// 2^31-1 buckets the bucket compares the low 31 bits of the hash with
	// those of the spec's value.
	transform := iceberg.BucketTransform{NumBuckets: math.MaxInt32}
	bucketOf := func(hash int32) int32 {
		return (hash & math.MaxInt32) % math.MaxInt32
	}

	ts := time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC)
	tsMicro := time.Date(2017, 11, 16, 22, 31, 8, 1_000, time.UTC)
	tsNano := time.Date(2017, 11, 16, 22, 31, 8, 1_001, time.UTC)
	// 2017-11-16T14:31:08-08:00 is the same instant as ts.
	pst := time.FixedZone("", -8*60*60)
	tsTz := time.Date(2017, 11, 16, 14, 31, 8, 0, pst)
	tsTzMicro := time.Date(2017, 11, 16, 14, 31, 8, 1_000, pst)
	tsTzNano := time.Date(2017, 11, 16, 14, 31, 8, 1_001, pst)

	tests := []struct {
		name  string
		typ   iceberg.Type
		value any
		hash  int32
	}{
		{"int", iceberg.PrimitiveTypes.Int32, int32(34), 2017239379},
		{"long", iceberg.PrimitiveTypes.Int64, int64(34), 2017239379},
		{"date", iceberg.PrimitiveTypes.Date, iceberg.Date(ts.Unix() / (24 * 60 * 60)), -653330422},
		{
			"time", iceberg.PrimitiveTypes.Time,
			iceberg.Time((22*time.Hour + 31*time.Minute + 8*time.Second).Microseconds()), -662762989,
		},
		{"timestamp", iceberg.PrimitiveTypes.Timestamp, iceberg.Timestamp(ts.UnixMicro()), -2047944441},
		{"timestamp with micros", iceberg.PrimitiveTypes.Timestamp, iceberg.Timestamp(tsMicro.UnixMicro()), -1207196810},
		{"timestamptz", iceberg.PrimitiveTypes.TimestampTz, iceberg.Timestamp(tsTz.UnixMicro()), -2047944441},
		{"timestamptz with micros", iceberg.PrimitiveTypes.TimestampTz, iceberg.Timestamp(tsTzMicro.UnixMicro()), -1207196810},
		{"timestamp_ns", iceberg.PrimitiveTypes.TimestampNs, iceberg.TimestampNano(ts.UnixNano()), -2047944441},
		{"timestamp_ns with nanos", iceberg.PrimitiveTypes.TimestampNs, iceberg.TimestampNano(tsNano.UnixNano()), -1207196810},
		{"timestamptz_ns", iceberg.PrimitiveTypes.TimestampTzNs, iceberg.TimestampNano(tsTz.UnixNano()), -2047944441},
		{"timestamptz_ns with nanos", iceberg.PrimitiveTypes.TimestampTzNs, iceberg.TimestampNano(tsTzNano.UnixNano()), -1207196810},
		{"string", iceberg.PrimitiveTypes.String, "iceberg", 1210000089},
		{"uuid", iceberg.PrimitiveTypes.UUID, uuid.MustParse("f79c3e09-677c-4bbd-a479-3f349cb785e7"), 1488055340},
		{"fixed", iceberg.MustFixedTypeOf(4), []byte{0x00, 0x01, 0x02, 0x03}, -188683207},
		{"binary", iceberg.PrimitiveTypes.Binary, []byte{0x00, 0x01, 0x02, 0x03}, -188683207},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.True(t, transform.CanTransform(tt.typ))
			got := transform.Transformer(tt.typ)(tt.value)
			require.True(t, got.Valid)
			assert.Equal(t, bucketOf(tt.hash), got.Val)
		})
	}
}
