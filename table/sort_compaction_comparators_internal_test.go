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
	"cmp"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sortKeyTypeCases lists, per Arrow type the row comparator accepts as a
// sort key, two values in JSON with less ordered before greater. The
// comparator is chosen from the Arrow type of the column it is handed, so
// the list includes Arrow types its switch accepts that SchemaToArrowSchema
// does not emit; ice only gives the field an Iceberg type to resolve. The pairs
// are chosen so that a wrong comparison shows: negative against positive for
// the signed types, values above the signed range for the unsigned ones, and
// bytes on either side of 0x80 for strings and binary, which the spec orders
// as unsigned bytes.
var sortKeyTypeCases = []struct {
	name          string
	ice           iceberg.Type
	arr           arrow.DataType
	less, greater string
}{
	{"bool", iceberg.PrimitiveTypes.Bool, arrow.FixedWidthTypes.Boolean, `false`, `true`},
	{"int8", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int8, `-1`, `1`},
	{"int16", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int16, `-300`, `300`},
	{"int32", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, `-70000`, `70000`},
	{"int64", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, `-5000000000`, `5000000000`},
	{"uint8", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint8, `1`, `200`},
	{"uint16", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint16, `1`, `40000`},
	{"uint32", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint32, `1`, `3000000000`},
	{"uint64", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64, `1`, `10000000000000000000`},
	{"date32", iceberg.PrimitiveTypes.Date, arrow.FixedWidthTypes.Date32, `"1969-12-31"`, `"1970-01-02"`},
	{"date64", iceberg.PrimitiveTypes.Date, arrow.FixedWidthTypes.Date64, `"1969-12-31"`, `"1970-01-02"`},
	{"time32", iceberg.PrimitiveTypes.Time, arrow.FixedWidthTypes.Time32ms, `"00:00:01.000"`, `"23:59:59.000"`},
	{"time64", iceberg.PrimitiveTypes.Time, arrow.FixedWidthTypes.Time64us, `"00:00:01.000000"`, `"23:59:59.000000"`},
	{
		"timestamp", iceberg.PrimitiveTypes.Timestamp, &arrow.TimestampType{Unit: arrow.Microsecond},
		`"1969-12-31T23:59:59.999999"`, `"2022-01-10T00:00:00.000000"`,
	},
	{
		"timestamptz", iceberg.PrimitiveTypes.TimestampTz, &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
		`"1969-12-31T23:59:59.999999Z"`, `"2022-01-10T00:00:00.000000Z"`,
	},
	{"string", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String, `"Z"`, `"é"`},
	{"large string", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.LargeString, `"Z"`, `"é"`},
	{"string view", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.StringView, `"Z"`, `"é"`},
	// Base64 of 01 7f and 01 80.
	{"binary", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.Binary, `"AX8="`, `"AYA="`},
	// Base64 of 01 01 and 01 01 01: a prefix orders first.
	{"binary prefix", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.Binary, `"AQE="`, `"AQEB"`},
	{"large binary", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.LargeBinary, `"AX8="`, `"AYA="`},
	{"binary view", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.BinaryView, `"AX8="`, `"AYA="`},
	{"fixed", iceberg.MustFixedTypeOf(2), &arrow.FixedSizeBinaryType{ByteWidth: 2}, `"AX8="`, `"AYA="`},
	// The first pair differs in sign and the second only above 64 bits.
	{
		"decimal sign", iceberg.MustDecimalTypeOf(38, 5), &arrow.Decimal128Type{Precision: 38, Scale: 5},
		`"-12345678901234567890.12345"`, `"0.00001"`,
	},
	{
		"decimal high word", iceberg.MustDecimalTypeOf(38, 5), &arrow.Decimal128Type{Precision: 38, Scale: 5},
		`"12345678901234567890.12345"`, `"92345678901234567890.12345"`,
	},
	{
		"uuid", iceberg.PrimitiveTypes.UUID, extensions.NewUUIDType(),
		`"7f000000-0000-0000-0000-000000000000"`, `"80000000-0000-0000-0000-000000000000"`,
	},
}

// TestRowComparatorKeyTypes orders two values, copies of both in a second
// batch and a null, for each sort key type, modeled on Java's
// TestSortOrderComparators. Each pair is compared both through compare, which
// the merge heap uses, and through bind, which the in-memory sort uses.
// Direction and null order are applied outside the per-type comparator, so
// only the first type runs every combination of them.
func TestRowComparatorKeyTypes(t *testing.T) {
	// Rows are addressed as (batch, row). The copies sit at other row
	// indexes than their originals, so a comparator that reads the wrong
	// batch or row gets a different value.
	type row struct{ batch, row int }
	less, greater := row{0, 0}, row{0, 1}
	null, greaterCopy, lessCopy := row{1, 0}, row{1, 1}, row{1, 2}

	orders := []struct {
		direction SortDirection
		nullOrder NullOrder
		// lessGreater is the sign of compare(less, greater), and nullValue
		// the sign of compare(null, any value): the null order places nulls
		// whatever the direction.
		lessGreater, nullValue int
	}{
		{SortASC, NullsFirst, -1, -1},
		{SortASC, NullsLast, -1, 1},
		{SortDESC, NullsFirst, 1, -1},
		{SortDESC, NullsLast, 1, 1},
	}

	for i, tt := range sortKeyTypeCases {
		typeOrders := orders[:1]
		if i == 0 {
			typeOrders = orders
		}
		for _, o := range typeOrders {
			t.Run(fmt.Sprintf("%s %s %s", tt.name, o.direction, o.nullOrder), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "field", Type: tt.ice})
				sc := arrow.NewSchema([]arrow.Field{{Name: "field", Type: tt.arr, Nullable: true}}, nil)
				batches := make([]arrow.RecordBatch, 2)
				for n, rows := range []string{
					`[{"field": ` + tt.less + `}, {"field": ` + tt.greater + `}]`,
					`[{"field": null}, {"field": ` + tt.greater + `}, {"field": ` + tt.less + `}]`,
				} {
					rec, _, err := array.RecordFromJSON(mem, sc, strings.NewReader(rows))
					require.NoError(t, err)
					defer rec.Release()
					batches[n] = rec
				}

				order, err := NewSortOrder(1, []SortField{identSort(1, o.direction, o.nullOrder)})
				require.NoError(t, err)
				rows, err := newRowComparator(order, schema, sc)
				require.NoError(t, err)
				bound := rows.bind(batches)

				for _, pair := range []struct {
					name string
					x, y row
					want int
				}{
					{"less, greater", less, greater, o.lessGreater},
					{"greater, less", greater, less, -o.lessGreater},
					{"less, its copy", less, lessCopy, 0},
					{"greater, itself", greater, greater, 0},
					{"less, greater in the other batch", less, greaterCopy, o.lessGreater},
					{"greater in the other batch, less", greaterCopy, less, -o.lessGreater},
					{"copy of less, greater", lessCopy, greater, o.lessGreater},
					{"copy of greater, copy of less", greaterCopy, lessCopy, -o.lessGreater},
					{"null, less", null, less, o.nullValue},
					{"null, greater", null, greater, o.nullValue},
					{"less, null", less, null, -o.nullValue},
					{"null, itself", null, null, 0},
				} {
					got := rows.compare(batches[pair.x.batch], pair.x.row, batches[pair.y.batch], pair.y.row)
					assert.Equal(t, pair.want, cmp.Compare(got, 0), "compare(%s)", pair.name)
					got = bound(newRowRef(pair.x.batch, pair.x.row), newRowRef(pair.y.batch, pair.y.row))
					assert.Equal(t, pair.want, cmp.Compare(got, 0), "bound compare(%s)", pair.name)
				}
			})
		}
	}
}

// listExtensionType is an extension type whose storage, a list, is not a
// sort key type.
type listExtensionType struct{ arrow.ExtensionBase }

func (*listExtensionType) ArrayType() reflect.Type {
	return reflect.TypeFor[array.ExtensionArrayBase]()
}

func (*listExtensionType) ExtensionName() string { return "test.list" }

func (*listExtensionType) Serialize() string { return "" }

func (e *listExtensionType) ExtensionEquals(o arrow.ExtensionType) bool {
	return e.ExtensionName() == o.ExtensionName()
}

func (e *listExtensionType) Deserialize(arrow.DataType, string) (arrow.ExtensionType, error) {
	return e, nil
}

func TestNewValueComparatorRejectsUnsupportedType(t *testing.T) {
	list := arrow.ListOf(arrow.PrimitiveTypes.Int64)
	for _, tt := range []struct {
		name string
		dt   arrow.DataType
		want string
	}{
		{"list", list, "cannot sort by values of type list"},
		{
			"struct", arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64}),
			"cannot sort by values of type struct",
		},
		// An extension type is ordered by its storage, so it is rejected
		// for its storage type.
		{
			"extension over list", &listExtensionType{arrow.ExtensionBase{Storage: list}},
			"cannot sort by values of type list",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newValueComparator(tt.dt)
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
			require.ErrorContains(t, err, tt.want)
		})
	}
}
