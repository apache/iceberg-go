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
// are chosen so that a wrong comparison shows. The signed integers are the two
// extremes, whose difference overflows. The unsigned ones are 1 against a value
// with only the high half of its bits set, which a signed read, a wrapped
// difference and a truncation to the low half all order the other way. Strings
// and binary have bytes on either side of 0x80, which the spec orders as
// unsigned, in a longer value against a shorter one.
var sortKeyTypeCases = []struct {
	name          string
	ice           iceberg.Type
	arr           arrow.DataType
	less, greater string
}{
	{"bool", iceberg.PrimitiveTypes.Bool, arrow.FixedWidthTypes.Boolean, `false`, `true`},
	{"int8", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int8, `-128`, `127`},
	{"int16", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int16, `-32768`, `32767`},
	{"int32", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, `-2147483648`, `2147483647`},
	{"int64", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, `-9223372036854775808`, `9223372036854775807`},
	{"uint8", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint8, `1`, `240`},
	{"uint16", iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint16, `1`, `65280`},
	{"uint32", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint32, `1`, `4294901760`},
	{"uint64", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64, `1`, `18446744069414584320`},
	// Neighbors that round to the same float64.
	{"int64 neighbors", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, `9223372036854775806`, `9223372036854775807`},
	{"uint64 neighbors", iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64, `18446744073709551614`, `18446744073709551615`},
	// A comparator that truncated to an integer would call each pair equal.
	{"float32", iceberg.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float32, `-0.5`, `0.25`},
	{"float64", iceberg.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64, `-0.5`, `0.25`},
	{"date32", iceberg.PrimitiveTypes.Date, arrow.FixedWidthTypes.Date32, `"1969-12-31"`, `"1970-01-02"`},
	{"date64", iceberg.PrimitiveTypes.Date, arrow.FixedWidthTypes.Date64, `"1969-12-31"`, `"1970-01-26"`},
	// The time and timestamptz pairs are one unit apart. The greater time64 and
	// timestamp values are 2^31 microseconds, past the int32 range.
	{"time32", iceberg.PrimitiveTypes.Time, arrow.FixedWidthTypes.Time32ms, `"23:59:59.998"`, `"23:59:59.999"`},
	{"time64", iceberg.PrimitiveTypes.Time, arrow.FixedWidthTypes.Time64us, `"00:35:47.483647"`, `"00:35:47.483648"`},
	{
		"timestamp", iceberg.PrimitiveTypes.Timestamp, &arrow.TimestampType{Unit: arrow.Microsecond},
		`"1969-12-31T23:59:59.999999"`, `"1970-01-01T00:35:47.483648"`,
	},
	{
		"timestamptz", iceberg.PrimitiveTypes.TimestampTz, &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
		`"2022-01-10T00:00:00.000000Z"`, `"2022-01-10T00:00:00.000001Z"`,
	},
	{"string", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String, `"ZZZ"`, `"é"`},
	{"large string", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.LargeString, `"ZZZ"`, `"é"`},
	// A view holds up to 12 bytes inline and a 4-byte prefix of longer values,
	// so the first view pair of each type differs only past both. The second
	// has an inline value that is a prefix of a longer one.
	{"string view", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.StringView, `"not inlined ZZZ"`, `"not inlined é"`},
	{"string view inline", iceberg.PrimitiveTypes.String, arrow.BinaryTypes.StringView, `"not inline"`, `"not inlined é"`},
	// Base64 of 01 7f 01 and 01 80.
	{"binary", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.Binary, `"AX8B"`, `"AYA="`},
	// Base64 of 01 01 and 01 01 01: a prefix orders first.
	{"binary prefix", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.Binary, `"AQE="`, `"AQEB"`},
	{"large binary", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.LargeBinary, `"AX8B"`, `"AYA="`},
	// Base64 of "not inlined " followed by 7f 7f and by 80, and of "not inline".
	{"binary view", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.BinaryView, `"bm90IGlubGluZWQgf38="`, `"bm90IGlubGluZWQggA=="`},
	{"binary view inline", iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.BinaryView, `"bm90IGlubGluZQ=="`, `"bm90IGlubGluZWQggA=="`},
	// Base64 of 01 7f and 01 80.
	{"fixed", iceberg.MustFixedTypeOf(2), &arrow.FixedSizeBinaryType{ByteWidth: 2}, `"AX8="`, `"AYA="`},
	// The first pair is the two extremes, whose difference overflows. In the
	// second the high words order the values and the low words, all ones against
	// zero, order the other way. The rest differ only in the low word, the last
	// under a negative high word.
	{
		"decimal extremes", iceberg.MustDecimalTypeOf(38, 5), &arrow.Decimal128Type{Precision: 38, Scale: 5},
		`"-999999999999999999999999999999999.99999"`, `"999999999999999999999999999999999.99999"`,
	},
	{
		"decimal high word", iceberg.MustDecimalTypeOf(38, 5), &arrow.Decimal128Type{Precision: 38, Scale: 5},
		`"184467440737095.51615"`, `"184467440737095.51616"`,
	},
	{
		"decimal low word", iceberg.MustDecimalTypeOf(38, 5), &arrow.Decimal128Type{Precision: 38, Scale: 5},
		`"0.00001"`, `"0.00002"`,
	},
	{
		"decimal low word top bit", iceberg.MustDecimalTypeOf(38, 5), &arrow.Decimal128Type{Precision: 38, Scale: 5},
		`"92233720368547.75807"`, `"92233720368547.75808"`,
	},
	{
		"decimal negative", iceberg.MustDecimalTypeOf(38, 5), &arrow.Decimal128Type{Precision: 38, Scale: 5},
		`"-0.00002"`, `"-0.00001"`,
	},
	{
		"uuid", iceberg.PrimitiveTypes.UUID, extensions.NewUUIDType(),
		`"7f000000-0000-0000-0000-000000000000"`, `"80000000-0000-0000-0000-000000000000"`,
	},
	{
		"uuid low half", iceberg.PrimitiveTypes.UUID, extensions.NewUUIDType(),
		`"00000000-0000-0000-7fff-ffffffffffff"`, `"00000000-0000-0000-8000-000000000000"`,
	},
}

// TestRowComparatorKeyTypes orders two values, copies of both in other batches
// and a null, for each sort key type, modeled on Java's
// TestSortOrderComparators. Each pair is compared both through compare, which
// the merge heap uses, and through bind, which the in-memory sort uses.
// Direction and null order are applied outside the per-type comparator, so
// only the first type runs every combination of them.
func TestRowComparatorKeyTypes(t *testing.T) {
	// Rows are addressed as (batch, row). The copies sit at other row
	// indexes than their originals, so a comparator that reads the wrong
	// batch or row gets a different value or none. Only the middle batch has a
	// null, so bind has to look for nulls in every batch.
	type row struct{ batch, row int }
	less, greater := row{0, 0}, row{0, 1}
	null, lessCopy, greaterCopy := row{1, 0}, row{1, 1}, row{2, 0}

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
				batches := make([]arrow.RecordBatch, 3)
				for n, values := range [][]string{{tt.less, tt.greater}, {"null", tt.less}, {tt.greater}} {
					// The comparator gets a slice without the leading row, as
					// it can when compaction splits a batch by partition.
					rows := `[{"field": null}, {"field": ` + strings.Join(values, `}, {"field": `) + `}]`
					rec, _, err := array.RecordFromJSON(mem, sc, strings.NewReader(rows))
					require.NoError(t, err)
					defer rec.Release()
					batches[n] = rec.NewSlice(1, rec.NumRows())
					defer batches[n].Release()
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
					{"greater, its copy", greater, greaterCopy, 0},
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

// TestRowComparatorBreaksTiesOnLaterKeys orders rows that tie on the first key,
// by value or because both are null, by the second key with its own direction
// and null order. The first key decides against the second where they disagree.
func TestRowComparatorBreaksTiesOnLaterKeys(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "b", Type: iceberg.PrimitiveTypes.Int64},
	)
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	// In the order of a ascending nulls first, b descending nulls last.
	rec, _, err := array.RecordFromJSON(mem, sc, strings.NewReader(`[
		{"a": null, "b": 2}, {"a": null, "b": 1}, {"a": null, "b": null},
		{"a": 1, "b": 2}, {"a": 1, "b": 1}, {"a": 1, "b": null},
		{"a": 2, "b": 3}
	]`))
	require.NoError(t, err)
	defer rec.Release()

	order, err := NewSortOrder(1, []SortField{identSort(1, SortASC, NullsFirst), identSort(2, SortDESC, NullsLast)})
	require.NoError(t, err)
	rows, err := newRowComparator(order, schema, sc)
	require.NoError(t, err)
	bound := rows.bind([]arrow.RecordBatch{rec})

	for i := range int(rec.NumRows()) {
		for j := range int(rec.NumRows()) {
			want := cmp.Compare(i, j)
			assert.Equal(t, want, cmp.Compare(rows.compare(rec, i, rec, j), 0), "compare(row %d, row %d)", i, j)
			assert.Equal(t, want, cmp.Compare(bound(newRowRef(0, i), newRowRef(0, j)), 0), "bound compare(row %d, row %d)", i, j)
		}
	}
}

// listExtensionType is an extension type whose storage, a list, is not a
// sort key type.
type listExtensionType struct{ arrow.ExtensionBase }

func (*listExtensionType) ArrayType() reflect.Type {
	// Only used to resolve a comparator: NewExtensionData needs a type that
	// embeds array.ExtensionArrayBase, so no array can be built from this.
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

func TestRowComparatorRejectsUnsupportedKeyType(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "field", Type: iceberg.PrimitiveTypes.String})
	order, err := NewSortOrder(1, []SortField{identSort(1, SortASC, NullsFirst)})
	require.NoError(t, err)

	list := arrow.ListOf(arrow.PrimitiveTypes.Int64)
	for _, tt := range []struct {
		name string
		dt   arrow.DataType
		want string
	}{
		{"list", list, "cannot sort by values of type list"},
		{"decimal64", &arrow.Decimal64Type{Precision: 10, Scale: 2}, "cannot sort by values of type decimal64"},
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
			sc := arrow.NewSchema([]arrow.Field{{Name: "field", Type: tt.dt, Nullable: true}}, nil)
			_, err := newRowComparator(order, schema, sc)
			require.ErrorIs(t, err, iceberg.ErrNotImplemented)
			require.ErrorContains(t, err, `column "field"`)
			require.ErrorContains(t, err, tt.want)
		})
	}
}
