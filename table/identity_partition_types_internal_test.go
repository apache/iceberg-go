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
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

// The identity partition value of a column the data file does not store is
// read back from the manifest in the Go type of the partition field, and
// converted to the type the column has in the schema being read. Each case
// commits one file that stores only id, with the partition value given, and
// reads the partition column from a scan, through a row filter, which
// planning answers from the partition value, and through a delete, which
// evaluates its filter against each file. String, float and decimal values
// have their own tests in identity_partition_projection_internal_test.go.
func TestScanFillsIdentityPartitionColumnByType(t *testing.T) {
	fixed4 := iceberg.MustFixedTypeOf(4)

	tests := []struct {
		name    string
		version string
		typ     iceberg.Type
		// promoted, when set, is the type the column is updated to after
		// the file is added.
		promoted  iceberg.Type
		partition any
		// equal and notEqual build the row filters from the same value in
		// the type the column has when it is read.
		equal, notEqual iceberg.BooleanExpression
		want            string
	}{
		{
			name: "bool", version: "2", typ: iceberg.PrimitiveTypes.Bool, partition: true,
			equal: iceberg.EqualTo(iceberg.Reference("v"), true), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), true),
			want: "true",
		},
		{
			// 19783 days after 1970-01-01.
			name: "date", version: "2", typ: iceberg.PrimitiveTypes.Date, partition: iceberg.Date(19783),
			equal: iceberg.EqualTo(iceberg.Reference("v"), iceberg.Date(19783)), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), iceberg.Date(19783)),
			want: "2024-03-01",
		},
		{
			// 01:02:03.000004 in microseconds.
			name: "time", version: "2", typ: iceberg.PrimitiveTypes.Time, partition: iceberg.Time(3_723_000_004),
			equal: iceberg.EqualTo(iceberg.Reference("v"), iceberg.Time(3_723_000_004)), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), iceberg.Time(3_723_000_004)),
			want: "01:02:03.000004",
		},
		{
			// 2023-11-14T22:13:20.000001 in microseconds.
			name: "timestamp", version: "2", typ: iceberg.PrimitiveTypes.Timestamp, partition: iceberg.Timestamp(1_700_000_000_000_001),
			equal: iceberg.EqualTo(iceberg.Reference("v"), iceberg.Timestamp(1_700_000_000_000_001)), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), iceberg.Timestamp(1_700_000_000_000_001)),
			want: "2023-11-14T22:13:20.000001",
		},
		{
			name: "timestamptz", version: "2", typ: iceberg.PrimitiveTypes.TimestampTz, partition: iceberg.Timestamp(1_700_000_000_000_001),
			equal: iceberg.EqualTo(iceberg.Reference("v"), iceberg.Timestamp(1_700_000_000_000_001)), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), iceberg.Timestamp(1_700_000_000_000_001)),
			want: "2023-11-14T22:13:20.000001Z",
		},
		{
			// 2023-11-14T22:13:20.000000001 in nanoseconds.
			name: "timestamp_ns", version: "3", typ: iceberg.PrimitiveTypes.TimestampNs, partition: iceberg.TimestampNano(1_700_000_000_000_000_001),
			equal: iceberg.EqualTo(iceberg.Reference("v"), iceberg.TimestampNano(1_700_000_000_000_000_001)), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), iceberg.TimestampNano(1_700_000_000_000_000_001)),
			want: "2023-11-14T22:13:20.000000001",
		},
		{
			// Arrow prints binary values in base64: "AQID" is 0x01 0x02 0x03.
			name: "binary", version: "2", typ: iceberg.PrimitiveTypes.Binary, partition: []byte{1, 2, 3},
			equal: iceberg.EqualTo(iceberg.Reference("v"), []byte{1, 2, 3}), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), []byte{1, 2, 3}),
			want: "AQID",
		},
		{
			// "AQIDBA==" is 0x01 0x02 0x03 0x04.
			name: "fixed", version: "2", typ: fixed4, partition: []byte{1, 2, 3, 4},
			equal: iceberg.EqualTo(iceberg.Reference("v"), []byte{1, 2, 3, 4}), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), []byte{1, 2, 3, 4}),
			want: "AQIDBA==",
		},
		{
			name: "uuid", version: "2", typ: iceberg.PrimitiveTypes.UUID,
			partition: iceberg.UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			equal:     iceberg.EqualTo(iceberg.Reference("v"), iceberg.UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}),
			notEqual:  iceberg.NotEqualTo(iceberg.Reference("v"), iceberg.UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}),
			want:      "01020304-0506-0708-090a-0b0c0d0e0f10",
		},
		{
			name: "long", version: "2", typ: iceberg.PrimitiveTypes.Int64, partition: int64(1) << 40,
			equal: iceberg.EqualTo(iceberg.Reference("v"), int64(1)<<40), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), int64(1)<<40),
			want: "1099511627776",
		},
		{
			name: "double", version: "2", typ: iceberg.PrimitiveTypes.Float64, partition: 2.5,
			equal: iceberg.EqualTo(iceberg.Reference("v"), 2.5), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), 2.5),
			want: "2.5",
		},
		{
			name: "int promoted to long", version: "2", typ: iceberg.PrimitiveTypes.Int32, promoted: iceberg.PrimitiveTypes.Int64,
			partition: int32(7),
			equal:     iceberg.EqualTo(iceberg.Reference("v"), int64(7)), notEqual: iceberg.NotEqualTo(iceberg.Reference("v"), int64(7)),
			want: "7",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "v", Type: tt.typ},
			)
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{2}, FieldID: 1000, Name: "v", Transform: iceberg.IdentityTransform{},
			})
			tbl := identityPartitionTestTable(t, schema, spec, iceberg.Properties{PropertyFormatVersion: tt.version})
			tbl = addIDOnlyFile(t, tbl, "v", map[int]any{1000: tt.partition}, `[{"id":1},{"id":2}]`)

			if tt.promoted != nil {
				txn := tbl.NewTransaction()
				require.NoError(t, txn.UpdateSchema(true, false).UpdateColumn([]string{"v"}, ColumnUpdate{
					FieldType: iceberg.Optional[iceberg.Type]{Val: tt.promoted, Valid: true},
				}).Commit())
				var err error
				tbl, err = txn.Commit(t.Context())
				require.NoError(t, err)
			}

			want := []string{"1:" + tt.want, "2:" + tt.want}
			require.Equal(t, want, scanIDAndColumn(t, tbl))
			require.Equal(t, want, scanIDAndColumn(t, tbl, WithRowFilter(tt.equal)))
			require.Empty(t, scanIDAndColumn(t, tbl, WithRowFilter(tt.notEqual)))

			txn := tbl.NewTransaction()
			require.NoError(t, txn.Delete(t.Context(),
				iceberg.NewAnd(tt.equal, iceberg.EqualTo(iceberg.Reference("id"), int64(1))), nil))
			tbl, err := txn.Commit(t.Context())
			require.NoError(t, err)
			require.Equal(t, []string{"2:" + tt.want}, scanIDAndColumn(t, tbl))
		})
	}
}

// A partition value already held as a literal is converted like a plain one.
func TestIdentityPartitionValueConvertsLiteral(t *testing.T) {
	got, err := identityPartitionValue(iceberg.NewLiteral(int32(7)), iceberg.PrimitiveTypes.Int64)
	require.NoError(t, err)
	require.Equal(t, int64(7), got)
}

func TestIdentityPartitionValueRejectsUnsupportedValue(t *testing.T) {
	// A Go type no partition value has.
	_, err := identityPartitionValue(struct{}{}, iceberg.PrimitiveTypes.Int64)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "struct {}")

	// A supported value that cannot become the column's type.
	_, err = identityPartitionValue(true, iceberg.PrimitiveTypes.Int64)
	require.ErrorContains(t, err, "partition value true for type long")
}
