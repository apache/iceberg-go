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

package table

import (
	"encoding/base64"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

// overwritingAllocator overwrites freed buffers, like an allocator that reuses them.
type overwritingAllocator struct{ memory.GoAllocator }

func (*overwritingAllocator) Free(b []byte) {
	for i := range b {
		b[i] = 0xDB
	}
}

func TestPartitionValuesOutliveRecord(t *testing.T) {
	for _, tt := range []struct {
		name      string
		typ       iceberg.Type
		arrowType arrow.DataType
		transform iceberg.Transform
		want      any
	}{
		{"string", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String, iceberg.IdentityTransform{}, "value"},
		{"large string", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.LargeString, iceberg.IdentityTransform{}, "value"},
		{"truncated string", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String, iceberg.TruncateTransform{Width: 3}, "val"},
		{"binary", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.Binary, iceberg.IdentityTransform{}, []byte("value")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "part", Type: tt.typ})
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{1}, FieldID: 1000, Transform: tt.transform, Name: "part",
			})
			newRecord := func() arrow.RecordBatch {
				builder := array.NewRecordBuilder(&overwritingAllocator{},
					arrow.NewSchema([]arrow.Field{{Name: "part", Type: tt.arrowType}}, nil))
				defer builder.Release()
				require.NoError(t, builder.Field(0).AppendValueFromString(encodeForBuilder(tt.typ, "value")))

				return builder.NewRecordBatch()
			}

			record := newRecord()
			plan, err := newPartitionExtractionPlan(spec, schema, record.Schema())
			require.NoError(t, err)
			partitions, err := plan.getRecordPartitions(record)
			require.NoError(t, err)
			record.Release()
			require.Len(t, partitions, 1)
			require.Equal(t, tt.want, partitions[0].partitionValues[1000])
			require.Equal(t, tt.want, partitions[0].partitionRec[0])

			record = newRecord()
			uniform, ok, err := plan.tryUniformPartition(record)
			require.NoError(t, err)
			record.Release()
			require.True(t, ok)
			require.Equal(t, tt.want, uniform.partitionValues[1000])
			require.Equal(t, tt.want, uniform.partitionRec[0])
		})
	}
}

// encodeForBuilder returns value as AppendValueFromString expects it.
func encodeForBuilder(typ iceberg.Type, value string) string {
	if typ.Equals(iceberg.PrimitiveTypes.Binary) {
		return base64.StdEncoding.EncodeToString([]byte(value))
	}

	return value
}
