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
	"context"
	"encoding/binary"
	"errors"
	"iter"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	guuid "github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func assertUniformSoundness(
	tb testing.TB,
	plan *partitionExtractionPlan,
	record arrow.RecordBatch,
) (ok, hadErr bool) {
	tb.Helper()

	uniform, ok, uErr := plan.tryUniformPartition(record)
	general, gErr := plan.getRecordPartitions(record)

	if uErr != nil {
		require.Error(tb, gErr, "tryUniformPartition returned error %v but getRecordPartitions succeeded", uErr)

		return false, true
	}
	if gErr != nil {
		require.False(tb, ok, "getRecordPartitions returned error %v but tryUniformPartition returned ok=true", gErr)

		return false, true
	}
	if !ok {
		return false, false
	}

	require.Len(tb, general, 1, "tryUniformPartition returned ok=true on multi-partition batch")
	require.NotNil(tb, uniform, "tryUniformPartition returned ok=true with nil partitionInfo")
	require.Nil(tb, uniform.rows, "uniform partition must not allocate row index slice")
	require.True(tb, partitionRecordsEqual(uniform.partitionRec, general[0].partitionRec),
		"partitionRec mismatch: got %#v, want %#v", uniform.partitionRec, general[0].partitionRec)
	require.Len(tb, uniform.partitionValues, len(general[0].partitionValues))
	for k, wantVal := range general[0].partitionValues {
		gotVal, exists := uniform.partitionValues[k]
		require.True(tb, exists, "missing partitionValues key %d", k)
		require.True(tb, partitionValuesEqual(gotVal, wantVal),
			"partitionValues[%d] mismatch: got %#v, want %#v", k, gotVal, wantVal)
	}

	return true, false
}

func assertUniformMatchesGeneral(
	t *testing.T,
	plan *partitionExtractionPlan,
	record arrow.RecordBatch,
	expectUniform bool,
) {
	t.Helper()

	ok, hadErr := assertUniformSoundness(t, plan, record)
	if hadErr {
		return
	}

	require.Equal(t, expectUniform, ok, "unexpected tryUniformPartition ok result")
}

func timeToArrowTS(tm time.Time, unit arrow.TimeUnit) arrow.Timestamp {
	switch unit {
	case arrow.Second:
		return arrow.Timestamp(tm.Unix())
	case arrow.Millisecond:
		return arrow.Timestamp(tm.UnixMilli())
	case arrow.Microsecond:
		return arrow.Timestamp(tm.UnixMicro())
	case arrow.Nanosecond:
		return arrow.Timestamp(tm.UnixNano())
	default:
		panic("unsupported unit")
	}
}

func TestTryUniformPartitionTimeTransforms(t *testing.T) {
	t.Parallel()

	units := []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond}
	tsSourceTypes := []struct {
		name string
		typ  iceberg.Type
		tz   string
	}{
		{"timestamp", iceberg.PrimitiveTypes.Timestamp, ""},
		{"timestamptz", iceberg.PrimitiveTypes.TimestampTz, "UTC"},
		{"timestamp_ns", iceberg.PrimitiveTypes.TimestampNs, ""},
		{"timestamptz_ns", iceberg.PrimitiveTypes.TimestampTzNs, "UTC"},
	}

	type boundaryCase struct {
		name      string
		transform iceberg.Transform
		lo        time.Time
		hi        time.Time
	}

	cases := []boundaryCase{
		// Pre-1970 negative timestamps
		{
			name:      "day_pre_epoch_1969_12_31",
			transform: iceberg.DayTransform{},
			lo:        time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC),
			hi:        time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "hour_pre_epoch_1969_12_31_23",
			transform: iceberg.HourTransform{},
			lo:        time.Date(1969, 12, 31, 23, 0, 0, 0, time.UTC),
			hi:        time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "month_pre_epoch_1969_12",
			transform: iceberg.MonthTransform{},
			lo:        time.Date(1969, 12, 1, 0, 0, 0, 0, time.UTC),
			hi:        time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "year_pre_epoch_1969",
			transform: iceberg.YearTransform{},
			lo:        time.Date(1969, 1, 1, 0, 0, 0, 0, time.UTC),
			hi:        time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		// Epoch & leap years
		{
			name:      "day_epoch_1970_01_01",
			transform: iceberg.DayTransform{},
			lo:        time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
			hi:        time.Date(1970, 1, 2, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "month_leap_2024_02",
			transform: iceberg.MonthTransform{},
			lo:        time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC),
			hi:        time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "month_century_leap_2000_02",
			transform: iceberg.MonthTransform{},
			lo:        time.Date(2000, 2, 1, 0, 0, 0, 0, time.UTC),
			hi:        time.Date(2000, 3, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "month_century_nonleap_1900_02",
			transform: iceberg.MonthTransform{},
			lo:        time.Date(1900, 2, 1, 0, 0, 0, 0, time.UTC),
			hi:        time.Date(1900, 3, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "year_leap_2024",
			transform: iceberg.YearTransform{},
			lo:        time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
			hi:        time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		},
	}

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for _, src := range tsSourceTypes {
		for _, unit := range units {
			for _, tc := range cases {
				name := src.name + "/" + unit.String() + "/" + tc.name
				t.Run(name, func(t *testing.T) {
					arrowType := &arrow.TimestampType{Unit: unit, TimeZone: src.tz}
					arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: arrowType, Nullable: true}}, nil)
					icebergSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "ts", Type: src.typ})
					spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
						SourceIDs: []int{1}, FieldID: 1000, Name: "p", Transform: tc.transform,
					})
					plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
					require.NoError(t, err)

					loTick := timeToArrowTS(tc.lo, unit)
					hiTick := timeToArrowTS(tc.hi, unit)
					midTick := loTick + (hiTick-loTick)/2

					buildBatch := func(vals ...arrow.Timestamp) arrow.RecordBatch {
						b := array.NewTimestampBuilder(mem, arrowType)
						defer b.Release()
						for _, v := range vals {
							b.Append(v)
						}
						arr := b.NewArray()
						defer arr.Release()

						return array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, int64(len(vals)))
					}

					// Uniform: [lo, mid, hi-1]
					uniformRec := buildBatch(loTick, midTick, hiTick-1)
					assertUniformMatchesGeneral(t, plan, uniformRec, true)
					uniformRec.Release()

					// Mixed at lower boundary: [lo, lo-1]
					belowRec := buildBatch(loTick, loTick-1)
					assertUniformMatchesGeneral(t, plan, belowRec, false)
					belowRec.Release()

					// Mixed at upper boundary: [lo, hi]
					aboveRec := buildBatch(loTick, hiTick)
					assertUniformMatchesGeneral(t, plan, aboveRec, false)
					aboveRec.Release()
				})
			}
		}
	}
}

func TestTryUniformPartitionDate32Transforms(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: arrow.FixedWidthTypes.Date32, Nullable: true}}, nil)
	icebergSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.Date})

	buildBatch := func(vals ...arrow.Date32) arrow.RecordBatch {
		b := array.NewDate32Builder(mem)
		defer b.Release()
		for _, v := range vals {
			b.Append(v)
		}
		arr := b.NewArray()
		defer arr.Release()

		return array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, int64(len(vals)))
	}

	utcDay := func(y int, m time.Month, d int) arrow.Date32 {
		return arrow.Date32(time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix() / 86_400)
	}

	tests := []struct {
		name      string
		transform iceberg.Transform
		lo        arrow.Date32
		hi        arrow.Date32
	}{
		{"day_pre_epoch", iceberg.DayTransform{}, -1, 0},
		{"month_pre_epoch_1969_12", iceberg.MonthTransform{}, -31, 0},
		{"month_leap_2024_02", iceberg.MonthTransform{}, utcDay(2024, time.February, 1), utcDay(2024, time.March, 1)},
		{"month_nonleap_1900_02", iceberg.MonthTransform{}, utcDay(1900, time.February, 1), utcDay(1900, time.March, 1)},
		{"year_pre_epoch_1969", iceberg.YearTransform{}, utcDay(1969, time.January, 1), utcDay(1970, time.January, 1)},
		{"year_2024", iceberg.YearTransform{}, utcDay(2024, time.January, 1), utcDay(2025, time.January, 1)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{1}, FieldID: 1000, Name: "p", Transform: tc.transform,
			})
			plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
			require.NoError(t, err)

			uniformRec := buildBatch(tc.lo, tc.hi-1)
			assertUniformMatchesGeneral(t, plan, uniformRec, true)
			uniformRec.Release()

			belowRec := buildBatch(tc.lo, tc.lo-1)
			assertUniformMatchesGeneral(t, plan, belowRec, false)
			belowRec.Release()

			aboveRec := buildBatch(tc.lo, tc.hi)
			assertUniformMatchesGeneral(t, plan, aboveRec, false)
			aboveRec.Release()
		})
	}
}

func TestTryUniformPartitionTimestampOverflowBoundaries(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Extreme min/max int64 values must fall back safely without overflow or false positives.
	tsMicroType := &arrow.TimestampType{Unit: arrow.Microsecond}
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: tsMicroType, Nullable: true}}, nil)
	icebergSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "day", Transform: iceberg.DayTransform{},
	})
	plan, err := newPartitionExtractionPlan(spec, icebergSchema, arrowSchema)
	require.NoError(t, err)

	for _, vals := range [][]arrow.Timestamp{
		{math.MinInt64, math.MinInt64 + 1},
		{math.MaxInt64, math.MaxInt64 - 1},
		{math.MinInt64, math.MaxInt64},
	} {
		b := array.NewTimestampBuilder(mem, tsMicroType)
		for _, v := range vals {
			b.Append(v)
		}
		arr := b.NewArray()
		b.Release()
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, int64(len(vals)))
		arr.Release()
		assertUniformMatchesGeneral(t, plan, rec, false)
		rec.Release()
	}

	// Second-unit Arrow timestamp with TimestampNsType near overflow boundary:
	// row 0 valid, row 1 overflows scaleTimestamp -> must fall back and surface error.
	tsSecType := &arrow.TimestampType{Unit: arrow.Second}
	secSchema := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: tsSecType, Nullable: true}}, nil)
	nsSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampNs})
	secPlan, err := newPartitionExtractionPlan(spec, nsSchema, secSchema)
	require.NoError(t, err)

	b := array.NewTimestampBuilder(mem, tsSecType)
	b.Append(arrow.Timestamp(math.MaxInt64/1_000_000_000 - 1))
	b.Append(arrow.Timestamp(math.MaxInt64/1_000_000_000 + 1))
	arr := b.NewArray()
	b.Release()
	rec := array.NewRecordBatch(secSchema, []arrow.Array{arr}, 2)
	arr.Release()
	assertUniformMatchesGeneral(t, secPlan, rec, false)
	rec.Release()
}

func TestTryUniformPartitionIdentityTypes(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	runCase := func(t *testing.T, iceType iceberg.Type, arrowType arrow.DataType, arr arrow.Array, expectUniform bool) {
		t.Helper()
		defer arr.Release()
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: arrowType, Nullable: true}}, nil)
		iceSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: iceType})
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "c", Transform: iceberg.IdentityTransform{},
		})
		plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
		require.NoError(t, err)
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, int64(arr.Len()))
		defer rec.Release()
		assertUniformMatchesGeneral(t, plan, rec, expectUniform)
	}

	t.Run("int32", func(t *testing.T) {
		b := array.NewInt32Builder(mem)
		b.AppendValues([]int32{7, 7, 7}, nil)
		runCase(t, iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, b.NewArray(), true)
		b.Release()

		b2 := array.NewInt32Builder(mem)
		b2.AppendValues([]int32{7, 7, 8}, nil)
		runCase(t, iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, b2.NewArray(), false)
		b2.Release()
	})

	t.Run("int64", func(t *testing.T) {
		b := array.NewInt64Builder(mem)
		b.AppendValues([]int64{-42, -42}, nil)
		runCase(t, iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, b.NewArray(), true)
		b.Release()
	})

	t.Run("uint64_overflow_not_suppressed", func(t *testing.T) {
		b := array.NewUint64Builder(mem)
		b.AppendValues([]uint64{10, math.MaxInt64 + 1}, nil)
		runCase(t, iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64, b.NewArray(), false)
		b.Release()
	})

	t.Run("string_and_large_string", func(t *testing.T) {
		b := array.NewStringBuilder(mem)
		b.AppendValues([]string{"org-1", "org-1", "org-1"}, nil)
		runCase(t, iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String, b.NewArray(), true)
		b.Release()

		lb := array.NewLargeStringBuilder(mem)
		lb.AppendValues([]string{"org-1", "org-2"}, nil)
		runCase(t, iceberg.PrimitiveTypes.String, arrow.BinaryTypes.LargeString, lb.NewArray(), false)
		lb.Release()
	})

	t.Run("binary_large_binary_fixed", func(t *testing.T) {
		b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		b.AppendValues([][]byte{[]byte("ab"), []byte("ab")}, nil)
		runCase(t, iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.Binary, b.NewArray(), true)
		b.Release()

		lb := array.NewBinaryBuilder(mem, arrow.BinaryTypes.LargeBinary)
		lb.AppendValues([][]byte{[]byte("ab"), []byte("ac")}, nil)
		runCase(t, iceberg.PrimitiveTypes.Binary, arrow.BinaryTypes.LargeBinary, lb.NewArray(), false)
		lb.Release()

		ft := &arrow.FixedSizeBinaryType{ByteWidth: 4}
		fb := array.NewFixedSizeBinaryBuilder(mem, ft)
		fb.AppendValues([][]byte{[]byte("abcd"), []byte("abcd")}, nil)
		fixedType, err := iceberg.FixedTypeOf(4)
		require.NoError(t, err)
		runCase(t, fixedType, ft, fb.NewArray(), true)
		fb.Release()
	})

	t.Run("bool", func(t *testing.T) {
		b := array.NewBooleanBuilder(mem)
		b.AppendValues([]bool{true, true}, nil)
		runCase(t, iceberg.PrimitiveTypes.Bool, arrow.FixedWidthTypes.Boolean, b.NewArray(), true)
		b.Release()

		b2 := array.NewBooleanBuilder(mem)
		b2.AppendValues([]bool{true, false}, nil)
		runCase(t, iceberg.PrimitiveTypes.Bool, arrow.FixedWidthTypes.Boolean, b2.NewArray(), false)
		b2.Release()
	})

	t.Run("time64", func(t *testing.T) {
		b := array.NewTime64Builder(mem, arrow.FixedWidthTypes.Time64us.(*arrow.Time64Type))
		b.AppendValues([]arrow.Time64{12345, 12345}, nil)
		runCase(t, iceberg.PrimitiveTypes.Time, arrow.FixedWidthTypes.Time64us, b.NewArray(), true)
		b.Release()
	})

	t.Run("timestamp_ns_to_micro_same_microsecond", func(t *testing.T) {
		nsType := &arrow.TimestampType{Unit: arrow.Nanosecond}
		b := array.NewTimestampBuilder(mem, nsType)
		// -1000 ns and -1 ns both floor-divide to -1 us!
		b.AppendValues([]arrow.Timestamp{-1000, -500, -1}, nil)
		runCase(t, iceberg.PrimitiveTypes.Timestamp, nsType, b.NewArray(), true)
		b.Release()

		b2 := array.NewTimestampBuilder(mem, nsType)
		// -1 ns -> -1 us, 0 ns -> 0 us
		b2.AppendValues([]arrow.Timestamp{-1, 0}, nil)
		runCase(t, iceberg.PrimitiveTypes.Timestamp, nsType, b2.NewArray(), false)
		b2.Release()
	})

	t.Run("float32_float64_signed_zero_and_nan", func(t *testing.T) {
		// Distinct NaN payloads compare equal in ComparablePartitionKey.
		f64Nan := array.NewFloat64Builder(mem)
		f64Nan.AppendValues([]float64{
			math.Float64frombits(0x7ff8000000000001),
			math.Float64frombits(0x7ff8000000000002),
		}, nil)
		runCase(t, iceberg.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64, f64Nan.NewArray(), true)
		f64Nan.Release()

		// -0.0 and +0.0 stay distinct.
		f64Zero := array.NewFloat64Builder(mem)
		f64Zero.AppendValues([]float64{math.Copysign(0, -1), 0.0}, nil)
		runCase(t, iceberg.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64, f64Zero.NewArray(), false)
		f64Zero.Release()

		f32Nan := array.NewFloat32Builder(mem)
		f32Nan.AppendValues([]float32{
			math.Float32frombits(0xffc00001),
			math.Float32frombits(0x7fc00002),
		}, nil)
		runCase(t, iceberg.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float32, f32Nan.NewArray(), true)
		f32Nan.Release()

		f32Zero := array.NewFloat32Builder(mem)
		f32Zero.AppendValues([]float32{float32(math.Copysign(0, -1)), 0.0}, nil)
		runCase(t, iceberg.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float32, f32Zero.NewArray(), false)
		f32Zero.Release()
	})

	t.Run("decimal128", func(t *testing.T) {
		dt := &arrow.Decimal128Type{Precision: 10, Scale: 2}
		decType, err := iceberg.DecimalTypeOf(10, 2)
		require.NoError(t, err)
		b := array.NewDecimal128Builder(mem, dt)
		b.AppendValues([]decimal128.Num{decimal128.FromI64(12345), decimal128.FromI64(12345)}, nil)
		runCase(t, decType, dt, b.NewArray(), true)
		b.Release()

		b2 := array.NewDecimal128Builder(mem, dt)
		b2.AppendValues([]decimal128.Num{decimal128.FromI64(12345), decimal128.FromI64(12346)}, nil)
		runCase(t, decType, dt, b2.NewArray(), false)
		b2.Release()
	})

	t.Run("decimal32_and_decimal64", func(t *testing.T) {
		dt32 := &arrow.Decimal32Type{Precision: 9, Scale: 2}
		dec32Type, err := iceberg.DecimalTypeOf(9, 2)
		require.NoError(t, err)
		b32 := array.NewDecimal32Builder(mem, dt32)
		b32.AppendValues([]decimal.Decimal32{100, 100}, nil)
		runCase(t, dec32Type, dt32, b32.NewArray(), true)
		b32.Release()

		dt64 := &arrow.Decimal64Type{Precision: 18, Scale: 2}
		dec64Type, err := iceberg.DecimalTypeOf(18, 2)
		require.NoError(t, err)
		b64 := array.NewDecimal64Builder(mem, dt64)
		b64.AppendValues([]decimal.Decimal64{200, 200}, nil)
		runCase(t, dec64Type, dt64, b64.NewArray(), true)
		b64.Release()
	})

	t.Run("uuid", func(t *testing.T) {
		u1 := guuid.MustParse("11111111-2222-3333-4444-555555555555")
		u2 := guuid.MustParse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
		ut := extensions.NewUUIDType()
		b := extensions.NewUUIDBuilder(mem)
		b.Append(u1)
		b.Append(u1)
		runCase(t, iceberg.PrimitiveTypes.UUID, ut, b.NewArray(), true)
		b.Release()

		b2 := extensions.NewUUIDBuilder(mem)
		b2.Append(u1)
		b2.Append(u2)
		runCase(t, iceberg.PrimitiveTypes.UUID, ut, b2.NewArray(), false)
		b2.Release()
	})
}

func TestTryUniformPartitionTruncateVoidBucket(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("truncate_int32_negative_and_boundaries", func(t *testing.T) {
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
		iceSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "v", Type: iceberg.PrimitiveTypes.Int32})
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "t", Transform: iceberg.TruncateTransform{Width: 10},
		})
		plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
		require.NoError(t, err)

		for _, tc := range []struct {
			vals          []int32
			expectUniform bool
		}{
			{[]int32{-10, -5, -1}, true},
			{[]int32{-10, -11}, false},
			{[]int32{-1, 0}, false},
			{[]int32{0, 9}, true},
			{[]int32{0, 10}, false},
		} {
			b := array.NewInt32Builder(mem)
			b.AppendValues(tc.vals, nil)
			arr := b.NewArray()
			b.Release()
			rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, int64(len(tc.vals)))
			arr.Release()
			assertUniformMatchesGeneral(t, plan, rec, tc.expectUniform)
			rec.Release()
		}
	})

	t.Run("truncate_int64_overflow_boundary", func(t *testing.T) {
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
		iceSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "v", Type: iceberg.PrimitiveTypes.Int64})
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "t", Transform: iceberg.TruncateTransform{Width: 10},
		})
		plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
		require.NoError(t, err)

		b := array.NewInt64Builder(mem)
		b.AppendValues([]int64{math.MaxInt64 - 2, math.MaxInt64}, nil)
		arr := b.NewArray()
		b.Release()
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, 2)
		arr.Release()
		assertUniformMatchesGeneral(t, plan, rec, false)
		rec.Release()
	})

	t.Run("truncate_string_utf8_and_short", func(t *testing.T) {
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
		iceSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String})
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "t", Transform: iceberg.TruncateTransform{Width: 3},
		})
		plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
		require.NoError(t, err)

		for _, tc := range []struct {
			vals          []string
			expectUniform bool
		}{
			{[]string{"🔥αβgamma", "🔥αβdelta", "🔥αβ"}, true},
			{[]string{"🔥αβ", "🔥αδ"}, false},
			{[]string{"ab", "ab"}, true},
			{[]string{"ab", "abc"}, false},
		} {
			b := array.NewStringBuilder(mem)
			b.AppendValues(tc.vals, nil)
			arr := b.NewArray()
			b.Release()
			rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, int64(len(tc.vals)))
			arr.Release()
			assertUniformMatchesGeneral(t, plan, rec, tc.expectUniform)
			rec.Release()
		}
	})

	t.Run("void_and_bucket", func(t *testing.T) {
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
		iceSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String})

		voidSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "v", Transform: iceberg.VoidTransform{},
		})
		voidPlan, err := newPartitionExtractionPlan(voidSpec, iceSchema, arrowSchema)
		require.NoError(t, err)

		b := array.NewStringBuilder(mem)
		b.AppendNull()
		b.Append("alpha")
		b.Append("beta")
		arr := b.NewArray()
		b.Release()
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, 3)
		arr.Release()
		assertUniformMatchesGeneral(t, voidPlan, rec, true)
		rec.Release()

		bucketSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "b", Transform: iceberg.BucketTransform{NumBuckets: 16},
		})
		bucketPlan, err := newPartitionExtractionPlan(bucketSpec, iceSchema, arrowSchema)
		require.NoError(t, err)

		b2 := array.NewStringBuilder(mem)
		b2.AppendValues([]string{"same", "same", "same"}, nil)
		arr2 := b2.NewArray()
		b2.Release()
		rec2 := array.NewRecordBatch(arrowSchema, []arrow.Array{arr2}, 3)
		arr2.Release()
		assertUniformMatchesGeneral(t, bucketPlan, rec2, true)
		rec2.Release()
	})

	t.Run("void_with_uint64_overflow_does_not_suppress_error", func(t *testing.T) {
		arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "u", Type: arrow.PrimitiveTypes.Uint64, Nullable: true}}, nil)
		iceSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "u", Type: iceberg.PrimitiveTypes.Int64})
		voidSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "v", Transform: iceberg.VoidTransform{},
		})
		plan, err := newPartitionExtractionPlan(voidSpec, iceSchema, arrowSchema)
		require.NoError(t, err)

		b := array.NewUint64Builder(mem)
		b.Append(1)
		b.Append(math.MaxInt64 + 1)
		arr := b.NewArray()
		b.Release()
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, 2)
		arr.Release()
		assertUniformMatchesGeneral(t, plan, rec, false)
		rec.Release()
	})
}

func TestTryUniformPartitionMultiFieldNullsSlicedAndNested(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const microsPerDay = 86_400_000_000
	tsType := &arrow.TimestampType{Unit: arrow.Microsecond}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "org_id", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "ts", Type: tsType, Nullable: true},
	}, nil)
	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "org_id", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "org_id", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "day", Transform: iceberg.DayTransform{}},
	)
	plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
	require.NoError(t, err)

	makeBatch := func(orgs []*string, tss []*int64) arrow.RecordBatch {
		ob := array.NewStringBuilder(mem)
		tb := array.NewTimestampBuilder(mem, tsType)
		for i := range orgs {
			if orgs[i] == nil {
				ob.AppendNull()
			} else {
				ob.Append(*orgs[i])
			}
			if tss[i] == nil {
				tb.AppendNull()
			} else {
				tb.Append(arrow.Timestamp(*tss[i]))
			}
		}
		oa, ta := ob.NewArray(), tb.NewArray()
		ob.Release()
		tb.Release()
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{oa, ta}, int64(len(orgs)))
		oa.Release()
		ta.Release()

		return rec
	}

	str := func(s string) *string { return &s }
	i64 := func(v int64) *int64 { return &v }

	t.Run("empty_batch", func(t *testing.T) {
		rec := makeBatch(nil, nil)
		defer rec.Release()
		assertUniformMatchesGeneral(t, plan, rec, false)
	})

	t.Run("single_row", func(t *testing.T) {
		rec := makeBatch([]*string{str("org-a")}, []*int64{i64(100)})
		defer rec.Release()
		assertUniformMatchesGeneral(t, plan, rec, true)
	})

	t.Run("all_null", func(t *testing.T) {
		rec := makeBatch([]*string{nil, nil, nil}, []*int64{nil, nil, nil})
		defer rec.Release()
		assertUniformMatchesGeneral(t, plan, rec, true)
	})

	t.Run("row0_null_mixed", func(t *testing.T) {
		rec := makeBatch([]*string{nil, str("org-a")}, []*int64{i64(1), i64(2)})
		defer rec.Release()
		assertUniformMatchesGeneral(t, plan, rec, false)
	})

	t.Run("last_row_null_mixed", func(t *testing.T) {
		rec := makeBatch([]*string{str("org-a"), str("org-a")}, []*int64{i64(1), nil})
		defer rec.Release()
		assertUniformMatchesGeneral(t, plan, rec, false)
	})

	t.Run("sliced_non_zero_offset", func(t *testing.T) {
		// Full batch has day 0, day 1, day 1, day 1, day 2.
		full := makeBatch(
			[]*string{str("org-0"), str("org-1"), str("org-1"), str("org-1"), str("org-1")},
			[]*int64{i64(0), i64(microsPerDay + 1), i64(microsPerDay + 500), i64(2*microsPerDay - 1), i64(2 * microsPerDay)},
		)
		defer full.Release()

		// Slice [1, 4): non-zero offset, all org-1 + day 1 -> uniform!
		uniformSlice := full.NewSlice(1, 4)
		defer uniformSlice.Release()
		assertUniformMatchesGeneral(t, plan, uniformSlice, true)

		// Slice [1, 5): non-zero offset, crosses into day 2 -> NOT uniform!
		mixedSlice := full.NewSlice(1, 5)
		defer mixedSlice.Release()
		assertUniformMatchesGeneral(t, plan, mixedSlice, false)
	})

	t.Run("nested_struct_columns", func(t *testing.T) {
		structType := arrow.StructOf(arrow.Field{Name: "ts", Type: tsType, Nullable: true})
		nestedArrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "meta", Type: structType, Nullable: true},
		}, nil)
		nestedIceSchema := iceberg.NewSchema(0, iceberg.NestedField{
			ID:   1,
			Name: "meta",
			Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp},
			),
		})
		nestedSpec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1000, Name: "day", Transform: iceberg.DayTransform{},
		})
		nestedPlan, err := newPartitionExtractionPlan(nestedSpec, nestedIceSchema, nestedArrowSchema)
		require.NoError(t, err)

		buildNested := func(structValid []bool, tsVals []arrow.Timestamp) arrow.RecordBatch {
			sb := array.NewStructBuilder(mem, structType)
			tb := sb.FieldBuilder(0).(*array.TimestampBuilder)
			for i := range structValid {
				if !structValid[i] {
					sb.AppendNull()

					continue
				}
				sb.Append(true)
				tb.Append(tsVals[i])
			}
			arr := sb.NewArray()
			sb.Release()
			rec := array.NewRecordBatch(nestedArrowSchema, []arrow.Array{arr}, int64(len(structValid)))
			arr.Release()

			return rec
		}

		// Non-null struct, uniform leaf (also test non-zero offset slice!)
		recUniform := buildNested([]bool{true, true, true, true}, []arrow.Timestamp{0, microsPerDay, microsPerDay + 100, 2 * microsPerDay})
		slicedUniform := recUniform.NewSlice(1, 3)
		assertUniformMatchesGeneral(t, nestedPlan, slicedUniform, true)
		slicedUniform.Release()
		recUniform.Release()

		// All-null struct -> uniform nil partition
		recAllNull := buildNested([]bool{false, false}, []arrow.Timestamp{0, 0})
		assertUniformMatchesGeneral(t, nestedPlan, recAllNull, true)
		recAllNull.Release()

		// Partially-null struct -> falls back safely
		recPartialNull := buildNested([]bool{true, false}, []arrow.Timestamp{microsPerDay, 0})
		assertUniformMatchesGeneral(t, nestedPlan, recPartialNull, false)
		recPartialNull.Release()
	})
}

func TestWritersUniformFastPathAndFallback(t *testing.T) {
	t.Parallel()

	const microsPerDay = 86_400_000_000
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	tsType := &arrow.TimestampType{Unit: arrow.Microsecond}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "org_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "ts", Type: tsType, Nullable: false},
	}, nil)
	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "org_id", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "org_id", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "day", Transform: iceberg.DayTransform{}},
	)

	buildBatch := func(n int, org string, baseDay int64, corruptLastDay bool) arrow.RecordBatch {
		ob := array.NewStringBuilder(mem)
		tb := array.NewTimestampBuilder(mem, tsType)
		for i := range n {
			ob.Append(org)
			day := baseDay
			if corruptLastDay && i == n-1 {
				day = baseDay + 1
			}
			tb.Append(arrow.Timestamp(day*microsPerDay + int64(i)))
		}
		oa, ta := ob.NewArray(), tb.NewArray()
		ob.Release()
		tb.Release()
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{oa, ta}, int64(n))
		oa.Release()
		ta.Release()

		return rec
	}

	newFactory := func(t *testing.T) *writerFactory {
		t.Helper()
		loc := filepath.ToSlash(t.TempDir())
		meta, err := NewMetadata(iceSchema, &spec, UnsortedSortOrder, loc, iceberg.Properties{})
		require.NoError(t, err)

		metaBuilder, err := MetadataBuilderFromBase(meta, "")
		require.NoError(t, err)

		writeUUID := uuid.New()
		args := recordWritingArgs{
			sc:        arrowSchema,
			fs:        iceio.LocalFS{},
			writeUUID: &writeUUID,
			counter: func(yield func(int) bool) {
				for i := 0; ; i++ {
					if !yield(i) {
						break
					}
				}
			},
		}

		factory, err := newWriterFactory(loc, args, metaBuilder, iceSchema, 64*1024*1024)
		require.NoError(t, err)

		return factory
	}

	// Uniform batch + corrupt-last-row batch through both clusteredPartitionedWrite and partitionedFanoutWriter.
	for _, corruptLast := range []bool{false, true} {
		name := "uniform"
		if corruptLast {
			name = "mixed_last_row_fallback"
		}
		t.Run(name, func(t *testing.T) {
			rec1 := buildBatch(1000, "org-a", 20000, corruptLast)
			defer rec1.Release()

			seq := func() iter.Seq2[arrow.RecordBatch, error] {
				return func(yield func(arrow.RecordBatch, error) bool) {
					yield(rec1, nil)
				}
			}

			var clusteredFiles []iceberg.DataFile
			for df, err := range clusteredPartitionedWrite(ctx, spec, iceSchema, newFactory(t), seq()) {
				require.NoError(t, err)
				clusteredFiles = append(clusteredFiles, df)
			}

			var fanoutFiles []iceberg.DataFile
			fw := newPartitionedFanoutWriter(spec, iceSchema, seq(), newFactory(t))
			for df, err := range fw.Write(ctx, 2) {
				require.NoError(t, err)
				fanoutFiles = append(fanoutFiles, df)
			}

			wantFiles := 1
			if corruptLast {
				wantFiles = 2
			}
			require.Len(t, clusteredFiles, wantFiles)
			require.Len(t, fanoutFiles, wantFiles)

			var clusteredRows, fanoutRows int64
			for _, f := range clusteredFiles {
				clusteredRows += f.Count()
			}
			for _, f := range fanoutFiles {
				fanoutRows += f.Count()
			}
			require.Equal(t, int64(1000), clusteredRows)
			require.Equal(t, int64(1000), fanoutRows)
		})
	}

	t.Run("clustered_empty_batch_and_uniform_revisit_error", func(t *testing.T) {
		emptyRec := buildBatch(0, "org-a", 20000, false)
		defer emptyRec.Release()
		recA1 := buildBatch(5, "org-a", 20000, false)
		defer recA1.Release()
		recB := buildBatch(5, "org-b", 20000, false)
		defer recB.Release()
		recA2 := buildBatch(5, "org-a", 20000, false)
		defer recA2.Release()

		// Empty batch between uniform batches succeeds cleanly.
		emptySeq := func(yield func(arrow.RecordBatch, error) bool) {
			if !yield(emptyRec, nil) {
				return
			}
			if !yield(recA1, nil) {
				return
			}
			yield(emptyRec, nil)
		}
		var okFiles []iceberg.DataFile
		for df, err := range clusteredPartitionedWrite(ctx, spec, iceSchema, newFactory(t), emptySeq) {
			require.NoError(t, err)
			okFiles = append(okFiles, df)
		}
		require.Len(t, okFiles, 1)
		require.Equal(t, int64(5), okFiles[0].Count())

		// Uniform batch revisiting an already-closed partition must error.
		revisitSeq := func(yield func(arrow.RecordBatch, error) bool) {
			if !yield(recA1, nil) {
				return
			}
			if !yield(recB, nil) {
				return
			}
			yield(recA2, nil)
		}
		var revisitErr error
		for _, err := range clusteredPartitionedWrite(ctx, spec, iceSchema, newFactory(t), revisitSeq) {
			if err != nil {
				revisitErr = err
			}
		}
		require.Error(t, revisitErr)
		require.Contains(t, revisitErr.Error(), "violate the clustering assumption")
	})

	t.Run("collectCompactionPartitions_uniform_and_mixed_refcounts", func(t *testing.T) {
		order, err := NewSortOrder(1, []SortField{{
			SourceIDs: []int{2},
			Transform: iceberg.IdentityTransform{},
			Direction: SortASC,
			NullOrder: NullsFirst,
		}})
		require.NoError(t, err)

		recU1 := buildBatch(10, "org-a", 20000, false)
		recU2 := buildBatch(10, "org-a", 20000, false)
		recMixed := buildBatch(10, "org-a", 20000, true)

		seq := func(yield func(arrow.RecordBatch, error) bool) {
			if !yield(recU1, nil) {
				return
			}
			if !yield(recU2, nil) {
				return
			}
			yield(recMixed, nil)
		}

		parts, _, err := collectCompactionPartitions(ctx, spec, iceSchema, order, seq)
		require.NoError(t, err)
		require.Len(t, parts, 2)

		var totalRows int64
		for _, p := range parts {
			for _, b := range p.batches {
				totalRows += b.NumRows()
				b.Release()
			}
		}
		require.Equal(t, int64(30), totalRows)
	})
}

func TestTryUniformPartitionPointerTransformsAndConversionErrors(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	unknownTransform, err := iceberg.ParseTransform("custom_unknown")
	require.NoError(t, err)
	fixed4, err := iceberg.FixedTypeOf(4)
	require.NoError(t, err)
	nsTimeType := arrow.FixedWidthTypes.Time64ns.(*arrow.Time64Type)

	cases := []struct {
		name          string
		transform     iceberg.Transform
		iceType       iceberg.Type
		makeArr       func() arrow.Array
		expectUniform bool
		expectErr     bool
	}{
		{
			name:      "ptr_void_fixed_row0_valid",
			transform: &iceberg.VoidTransform{},
			iceType:   fixed4,
			makeArr: func() arrow.Array {
				b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
				defer b.Release()
				b.AppendValues([][]byte{[]byte("abcd"), []byte("x")}, nil)

				return b.NewArray()
			},
			expectErr: true,
		},
		{
			name:      "ptr_void_fixed_row0_null",
			transform: &iceberg.VoidTransform{},
			iceType:   fixed4,
			makeArr: func() arrow.Array {
				b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
				defer b.Release()
				b.AppendNull()
				b.Append([]byte("x"))

				return b.NewArray()
			},
			expectErr: true,
		},
		{
			name:      "unknown_transform_falls_back",
			transform: unknownTransform,
			iceType:   iceberg.PrimitiveTypes.String,
			makeArr: func() arrow.Array {
				b := array.NewStringBuilder(mem)
				defer b.Release()
				b.AppendValues([]string{"a", "b"}, nil)

				return b.NewArray()
			},
		},
		{
			name:      "uint32_int32_overflow_under_void",
			transform: iceberg.VoidTransform{},
			iceType:   iceberg.PrimitiveTypes.Int32,
			makeArr: func() arrow.Array {
				b := array.NewUint32Builder(mem)
				defer b.Release()
				b.AppendValues([]uint32{5, math.MaxInt32 + 1}, nil)

				return b.NewArray()
			},
			expectErr: true,
		},
		{
			name:      "uint32_int64_promoted_under_void",
			transform: iceberg.VoidTransform{},
			iceType:   iceberg.PrimitiveTypes.Int64,
			makeArr: func() arrow.Array {
				b := array.NewUint32Builder(mem)
				defer b.Release()
				b.AppendValues([]uint32{5, math.MaxInt32 + 1}, nil)

				return b.NewArray()
			},
			expectUniform: true,
		},
		{
			name:      "void_non_microsecond_time64",
			transform: iceberg.VoidTransform{},
			iceType:   iceberg.PrimitiveTypes.Time,
			makeArr: func() arrow.Array {
				b := array.NewTime64Builder(mem, nsTimeType)
				defer b.Release()
				b.AppendNull()
				b.Append(1000)

				return b.NewArray()
			},
			expectErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			arr := tc.makeArr()
			defer arr.Release()
			arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: arr.DataType(), Nullable: true}}, nil)
			iceSchema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: tc.iceType})
			spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{1}, FieldID: 1000, Name: "p", Transform: tc.transform,
			})
			plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
			require.NoError(t, err)
			rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, int64(arr.Len()))
			defer rec.Release()

			if tc.expectErr {
				_, ok, uErr := plan.tryUniformPartition(rec)
				require.NoError(t, uErr)
				require.False(t, ok)
				_, gErr := plan.getRecordPartitions(rec)
				require.Error(t, gErr)

				return
			}
			assertUniformMatchesGeneral(t, plan, rec, tc.expectUniform)
		})
	}
}

func TestTryUniformPartitionTruncateEdgeCases(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("truncate_min_int32_and_min_int64", func(t *testing.T) {
		s32 := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
		ice32 := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "v", Type: iceberg.PrimitiveTypes.Int32})
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "t", Transform: iceberg.TruncateTransform{Width: 10},
		})
		plan32, err := newPartitionExtractionPlan(spec, ice32, s32)
		require.NoError(t, err)

		b32 := array.NewInt32Builder(mem)
		b32.AppendValues([]int32{math.MinInt32, math.MinInt32 + 1}, nil)
		a32 := b32.NewArray()
		b32.Release()
		r32 := array.NewRecordBatch(s32, []arrow.Array{a32}, 2)
		a32.Release()
		assertUniformMatchesGeneral(t, plan32, r32, false)
		r32.Release()

		s64 := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
		ice64 := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "v", Type: iceberg.PrimitiveTypes.Int64})
		plan64, err := newPartitionExtractionPlan(spec, ice64, s64)
		require.NoError(t, err)

		b64 := array.NewInt64Builder(mem)
		b64.AppendValues([]int64{math.MinInt64, math.MinInt64 + 1}, nil)
		a64 := b64.NewArray()
		b64.Release()
		r64 := array.NewRecordBatch(s64, []arrow.Array{a64}, 2)
		a64.Release()
		assertUniformMatchesGeneral(t, plan64, r64, false)
		r64.Release()
	})

	t.Run("truncate_binary_and_large_binary", func(t *testing.T) {
		iceBin := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "b", Type: iceberg.PrimitiveTypes.Binary})
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "t", Transform: iceberg.TruncateTransform{Width: 3},
		})

		for _, binType := range []arrow.BinaryDataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
			s := arrow.NewSchema([]arrow.Field{{Name: "b", Type: binType, Nullable: true}}, nil)
			plan, err := newPartitionExtractionPlan(spec, iceBin, s)
			require.NoError(t, err)

			for _, tc := range []struct {
				vals          [][]byte
				expectUniform bool
			}{
				{[][]byte{[]byte("abc1"), []byte("abc2"), []byte("abc")}, true},
				{[][]byte{[]byte("abc1"), []byte("ab")}, false},
				{[][]byte{[]byte("ab"), []byte("ab")}, true},
				{[][]byte{[]byte("ab"), []byte("abc")}, false},
			} {
				b := array.NewBinaryBuilder(mem, binType)
				b.AppendValues(tc.vals, nil)
				arr := b.NewArray()
				b.Release()
				rec := array.NewRecordBatch(s, []arrow.Array{arr}, int64(len(tc.vals)))
				arr.Release()
				assertUniformMatchesGeneral(t, plan, rec, tc.expectUniform)
				rec.Release()
			}
		}
	})

	t.Run("truncate_malformed_utf8_falls_back_cleanly", func(t *testing.T) {
		s := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
		iceStr := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.PrimitiveTypes.String})
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "t", Transform: iceberg.TruncateTransform{Width: 3},
		})
		plan, err := newPartitionExtractionPlan(spec, iceStr, s)
		require.NoError(t, err)

		b := array.NewStringBuilder(mem)
		b.AppendValues([]string{"\xff\xfe\xfdabc", "\xff\xfe\xfddef"}, nil)
		arr := b.NewArray()
		b.Release()
		rec := array.NewRecordBatch(s, []arrow.Array{arr}, 2)
		arr.Release()
		assertUniformMatchesGeneral(t, plan, rec, false)
		rec.Release()
	})
}

func buildUniformBenchmarkBatch(
	tb testing.TB,
	mem memory.Allocator,
	numRows int,
	mismatchLastRow bool,
) (*partitionExtractionPlan, arrow.RecordBatch) {
	tb.Helper()

	const microsPerDay = 86_400_000_000
	tsType := &arrow.TimestampType{Unit: arrow.Microsecond}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "org_id", Type: arrow.BinaryTypes.String, Nullable: false},
		{Name: "ts", Type: tsType, Nullable: false},
	}, nil)
	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "org_id", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "org_id", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "day", Transform: iceberg.DayTransform{}},
	)
	plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
	require.NoError(tb, err)

	ob := array.NewStringBuilder(mem)
	tsb := array.NewTimestampBuilder(mem, tsType)
	baseTS := int64(20000) * microsPerDay
	for i := range numRows {
		ob.Append("org-prod-0001")
		if mismatchLastRow && i == numRows-1 {
			tsb.Append(arrow.Timestamp(baseTS + microsPerDay))
		} else {
			tsb.Append(arrow.Timestamp(baseTS + int64(i)*1000))
		}
	}
	oa, ta := ob.NewArray(), tsb.NewArray()
	ob.Release()
	tsb.Release()
	rec := array.NewRecordBatch(arrowSchema, []arrow.Array{oa, ta}, int64(numRows))
	oa.Release()
	ta.Release()

	return plan, rec
}

func TestTryUniformPartitionConstantAllocs(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	plan, rec := buildUniformBenchmarkBatch(t, mem, 65536, false)
	defer rec.Release()

	allocs := testing.AllocsPerRun(20, func() {
		part, ok, err := plan.tryUniformPartition(rec)
		if err != nil || !ok || part == nil {
			t.Fatalf("unexpected result: part=%v ok=%v err=%v", part, ok, err)
		}
	})

	// O(1) allocations independent of the 65,536 rows.
	require.LessOrEqual(t, allocs, float64(12), "expected O(1) allocs on 65,536-row uniform batch, got %.1f", allocs)
}

func BenchmarkUniformPartitionExtraction(b *testing.B) {
	const numRows = 65536
	const microsPerDay = 86_400_000_000

	b.Run("day_ts", func(b *testing.B) {
		tsType := &arrow.TimestampType{Unit: arrow.Microsecond}
		arrowSchema := arrow.NewSchema([]arrow.Field{
			{Name: "ts", Type: tsType, Nullable: false},
		}, nil)
		iceSchema := iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: true},
		)
		spec := iceberg.NewPartitionSpec(
			iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "day", Transform: iceberg.DayTransform{}},
		)
		plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
		require.NoError(b, err)

		tsb := array.NewTimestampBuilder(memory.DefaultAllocator, tsType)
		baseTS := int64(20000) * microsPerDay
		for i := range numRows {
			tsb.Append(arrow.Timestamp(baseTS + int64(i)*1000))
		}
		ta := tsb.NewArray()
		tsb.Release()
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{ta}, numRows)
		ta.Release()
		defer rec.Release()

		b.Run("tryUniformPartition", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				part, ok, err := plan.tryUniformPartition(rec)
				if err != nil || !ok || part == nil {
					b.Fatal("expected uniform partition")
				}
			}
		})

		b.Run("getRecordPartitions", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				parts, err := plan.getRecordPartitions(rec)
				if err != nil || len(parts) != 1 {
					b.Fatal("expected single partition")
				}
			}
		})
	})

	b.Run("identity_org_day_ts", func(b *testing.B) {
		plan, rec := buildUniformBenchmarkBatch(b, memory.DefaultAllocator, numRows, false)
		defer rec.Release()

		b.Run("tryUniformPartition", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				part, ok, err := plan.tryUniformPartition(rec)
				if err != nil || !ok || part == nil {
					b.Fatal("expected uniform partition")
				}
			}
		})

		b.Run("getRecordPartitions", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				parts, err := plan.getRecordPartitions(rec)
				if err != nil || len(parts) != 1 {
					b.Fatal("expected single partition")
				}
			}
		})
	})

	b.Run("identity_org_day_ts_fallback_last_row", func(b *testing.B) {
		plan, rec := buildUniformBenchmarkBatch(b, memory.DefaultAllocator, numRows, true)
		defer rec.Release()

		b.Run("tryUniformPartition_then_fallback", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				part, ok, err := plan.tryUniformPartition(rec)
				if err != nil || ok || part != nil {
					b.Fatal("expected fallback on last-row mismatch")
				}
				parts, err := plan.getRecordPartitions(rec)
				if err != nil || len(parts) != 2 {
					b.Fatal("expected two partitions")
				}
			}
		})

		b.Run("getRecordPartitions", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				parts, err := plan.getRecordPartitions(rec)
				if err != nil || len(parts) != 2 {
					b.Fatal("expected two partitions")
				}
			}
		})
	})
}

func TestPartitionExtractionPlanForSchema(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "k", Type: iceberg.PrimitiveTypes.Int32, Required: false},
		iceberg.NestedField{ID: 2, Name: "v", Type: iceberg.PrimitiveTypes.String, Required: false},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "k", Transform: iceberg.IdentityTransform{}},
	)

	schemaA := arrow.NewSchema([]arrow.Field{
		{Name: "k", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "v", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	schemaAEqual := arrow.NewSchema([]arrow.Field{
		{Name: "k", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "v", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	schemaB := arrow.NewSchema([]arrow.Field{
		{Name: "v", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "k", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, nil)

	planA, err := partitionPlanForSchema(nil, spec, iceSchema, schemaA)
	require.NoError(t, err)

	gotSame, err := partitionPlanForSchema(planA, spec, iceSchema, schemaA)
	require.NoError(t, err)
	require.Same(t, planA, gotSame)

	gotEqual, err := partitionPlanForSchema(planA, spec, iceSchema, schemaAEqual)
	require.NoError(t, err)
	require.Same(t, planA, gotEqual)

	planB, err := partitionPlanForSchema(planA, spec, iceSchema, schemaB)
	require.NoError(t, err)
	require.NotSame(t, planA, planB)
	require.Equal(t, schemaB, planB.recordSchema)

	vb := array.NewStringBuilder(mem)
	kb := array.NewInt32Builder(mem)
	vb.AppendValues([]string{"a", "b"}, nil)
	kb.AppendValues([]int32{1, 2}, nil)
	va, ka := vb.NewArray(), kb.NewArray()
	vb.Release()
	kb.Release()
	recB := array.NewRecordBatch(schemaB, []arrow.Array{va, ka}, 2)
	va.Release()
	ka.Release()
	defer recB.Release()

	// Both fast path and fallback match planB.recordSchema directly.
	assertUniformMatchesGeneral(t, planB, recB, false)

	w := &partitionedFanoutWriter{
		partitionSpec: spec,
		schema:        iceSchema,
	}
	ensuredA, err := w.ensurePlan(schemaA)
	require.NoError(t, err)
	require.Equal(t, schemaA, ensuredA.recordSchema)

	ensuredB, err := w.ensurePlan(schemaB)
	require.NoError(t, err)
	require.NotSame(t, ensuredA, ensuredB)
	require.Equal(t, schemaB, ensuredB.recordSchema)
	require.Same(t, ensuredA, w.plan)
}

func TestPartitionExtractionPlanForEachPartition(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	ctx := compute.WithAllocator(context.Background(), mem)

	iceSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "k", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "v", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "k", Transform: iceberg.IdentityTransform{}},
	)
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "k", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "v", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
	}, nil)

	buildRec := func(keys, vals []int32) arrow.RecordBatch {
		kb := array.NewInt32Builder(mem)
		vb := array.NewInt32Builder(mem)
		kb.AppendValues(keys, nil)
		vb.AppendValues(vals, nil)
		ka, va := kb.NewArray(), vb.NewArray()
		kb.Release()
		vb.Release()
		rec := array.NewRecordBatch(arrowSchema, []arrow.Array{ka, va}, int64(len(keys)))
		ka.Release()
		va.Release()

		return rec
	}

	plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
	require.NoError(t, err)

	t.Run("uniform_zero_copy_and_retain", func(t *testing.T) {
		rec := buildRec([]int32{7, 7, 7}, []int32{1, 2, 3})
		var retained arrow.RecordBatch
		err := plan.forEachPartition(ctx, rec, func(batch arrow.RecordBatch, part *partitionInfo) error {
			require.Same(t, rec, batch)
			require.Equal(t, partitionRecord{int32(7)}, part.partitionRec)
			batch.Retain()
			retained = batch

			return nil
		})
		rec.Release()
		require.NoError(t, err)
		require.NotNil(t, retained)
		require.Equal(t, int64(3), retained.NumRows())
		retained.Release()
	})

	t.Run("empty_and_single_row_batches", func(t *testing.T) {
		empty := buildRec(nil, nil)
		defer empty.Release()

		calls := 0
		require.NoError(t, plan.forEachPartition(ctx, empty, func(arrow.RecordBatch, *partitionInfo) error {
			calls++

			return nil
		}))
		require.Equal(t, 0, calls)

		single := buildRec([]int32{42}, []int32{9})
		defer single.Release()

		require.NoError(t, plan.forEachPartition(ctx, single, func(batch arrow.RecordBatch, part *partitionInfo) error {
			calls++
			require.Same(t, single, batch)
			require.Equal(t, partitionRecord{int32(42)}, part.partitionRec)

			return nil
		}))
		require.Equal(t, 1, calls)
	})

	t.Run("multi_partition_ordered", func(t *testing.T) {
		rec := buildRec([]int32{30, 10, 20, 30, 10}, []int32{1, 2, 3, 4, 5})
		defer rec.Release()

		var seen []int32
		var rows []int64
		err := plan.forEachPartition(ctx, rec, func(batch arrow.RecordBatch, part *partitionInfo) error {
			seen = append(seen, part.partitionRec[0].(int32))
			rows = append(rows, batch.NumRows())

			return nil
		})
		require.NoError(t, err)
		require.Equal(t, []int32{30, 10, 20}, seen)
		require.Equal(t, []int64{2, 2, 1}, rows)
	})

	t.Run("callback_error_releases_subbatch", func(t *testing.T) {
		rec := buildRec([]int32{1, 2, 3}, []int32{10, 20, 30})
		defer rec.Release()

		sentinel := errors.New("stop")
		calls := 0
		err := plan.forEachPartition(ctx, rec, func(batch arrow.RecordBatch, part *partitionInfo) error {
			calls++

			return sentinel
		})
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, 1, calls)
	})

	t.Run("callback_panic_releases_subbatch", func(t *testing.T) {
		rec := buildRec([]int32{1, 2, 3}, []int32{10, 20, 30})
		defer rec.Release()

		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			_ = plan.forEachPartition(ctx, rec, func(arrow.RecordBatch, *partitionInfo) error {
				panic("boom")
			})
		}()
		require.Equal(t, "boom", recovered)
	})

	t.Run("precancelled_context_uniform_batch", func(t *testing.T) {
		rec := buildRec([]int32{7, 7, 7}, []int32{1, 2, 3})
		defer rec.Release()

		cancelCause := errors.New("already canceled")
		cancelCtx, cancel := context.WithCancelCause(ctx)
		cancel(cancelCause)

		calls := 0
		err := plan.forEachPartition(cancelCtx, rec, func(arrow.RecordBatch, *partitionInfo) error {
			calls++

			return nil
		})
		require.ErrorIs(t, err, cancelCause)
		require.Equal(t, 0, calls)
	})

	t.Run("cancelled_context_stops_multi_partition", func(t *testing.T) {
		rec := buildRec([]int32{1, 2, 3}, []int32{10, 20, 30})
		defer rec.Release()

		cancelCause := errors.New("canceled by caller")
		cancelCtx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)

		calls := 0
		err := plan.forEachPartition(cancelCtx, rec, func(batch arrow.RecordBatch, part *partitionInfo) error {
			calls++
			cancel(cancelCause)

			return nil
		})
		require.ErrorIs(t, err, cancelCause)
		require.Equal(t, 1, calls)
	})
}

type fuzzCursor []byte

func (c *fuzzCursor) u8() byte {
	if len(*c) == 0 {
		return 0
	}
	b := (*c)[0]
	*c = (*c)[1:]

	return b
}

func (c *fuzzCursor) i32() int32 {
	var buf [4]byte
	n := copy(buf[:], *c)
	*c = (*c)[n:]

	return int32(binary.LittleEndian.Uint32(buf[:]))
}

func (c *fuzzCursor) i64() int64 {
	var buf [8]byte
	n := copy(buf[:], *c)
	*c = (*c)[n:]

	return int64(binary.LittleEndian.Uint64(buf[:]))
}

func (c *fuzzCursor) bytes(maxLen int) []byte {
	n := min(int(c.u8())%(maxLen+1), len(*c))
	out := (*c)[:n]
	*c = (*c)[n:]

	return out
}

func buildFuzzColumn[T any, B interface {
	Append(T)
	AppendNull()
	NewArray() arrow.Array
	Release()
}](b B, rows int, shouldNull func() bool, next func() T) arrow.Array {
	defer b.Release()
	for range rows {
		if shouldNull() {
			b.AppendNull()

			continue
		}
		b.Append(next())
	}

	return b.NewArray()
}

func FuzzUniformPartitionMatchesGeneral(f *testing.F) {
	// Targeted seeds covering all 8 scenarios, every supported transform
	// (including VoidTransform), all 4 timestamp units & source types,
	// and empty / single-row / uniform / delta / mixed-null / all-null modes.
	seeds := []struct {
		scenario, trSel, numRows, mode, param uint8
		data                                  []byte
	}{
		// Scenario 0 (int32): identity, truncate, bucket, void, empty batch
		{0, 0, 4, 0, 3, []byte{1, 2, 3, 4, 5, 6}},
		{0, 1, 4, 1, 5, []byte{0xff, 0xff, 0xff, 0xff, 2, 3, 4}},
		{0, 2, 4, 2, 4, []byte{10, 0, 0, 0, 0, 1, 2, 3}},
		{0, 3, 4, 3, 1, []byte{1, 2, 3, 4}},
		{0, 0, 0, 0, 1, nil},
		// Scenario 1 (int64): identity, truncate, bucket
		{1, 0, 4, 0, 3, []byte{1, 2, 3, 4, 5, 6, 7, 8}},
		{1, 1, 4, 1, 7, []byte{0xf0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1, 2, 3}},
		{1, 2, 4, 2, 8, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2}},
		// Scenario 2 (string): identity, truncate (UTF-8 / invalid UTF-8), void
		{2, 0, 4, 0, 3, []byte{3, 'a', 'b', 'c'}},
		{2, 1, 4, 1, 3, []byte{4, 0xff, 0xfe, 'a', 'b', 2, 'x', 'y', 2, 'z', 'w'}},
		{2, 3, 3, 2, 2, []byte{2, 'k', '1', 0, 1}},
		// Scenario 3 (binary): truncate, bucket
		{3, 1, 4, 1, 3, []byte{3, 0xaa, 0xbb, 0xcc, 2, 1, 2, 2, 3, 4}},
		{3, 2, 4, 0, 5, []byte{4, 1, 2, 3, 4}},
		// Scenario 4 (date32): year, month, day, void
		{4, 1, 4, 1, 1, []byte{0x10, 0x27, 0, 0, 4, 8, 12}},
		{4, 2, 4, 1, 1, []byte{0x10, 0x27, 0, 0, 4, 8, 12}},
		{4, 3, 4, 0, 1, []byte{0x20, 0x4e, 0, 0}},
		{4, 5, 3, 2, 1, []byte{0x10, 0, 0, 0, 0, 1, 2}},
		// Scenario 5 (timestamp): all 7 transforms + all 4 units & 4 source types
		// First data byte selects (unit = b%4, srcKind = (b/4)%4).
		{5, 1, 4, 1, 2, []byte{0, 0x80, 0x51, 0x01, 0, 0, 0, 0, 0, 1, 2}},  // s, Timestamp, year
		{5, 2, 4, 1, 3, []byte{5, 0x00, 0xca, 0x9a, 0x3b, 0, 0, 0, 0, 1}},  // ms, TimestampTz, month
		{5, 3, 4, 0, 4, []byte{10, 0x00, 0x80, 0xc6, 0xa4, 0x7e, 0, 0, 0}}, // us, TimestampNs, day
		{5, 4, 4, 1, 5, []byte{15, 0x00, 0x00, 0x64, 0xa7, 0xb3, 0, 0, 0}}, // ns, TimestampTzNs, hour
		{5, 0, 4, 1, 1, []byte{3, 0x00, 0x00, 0x00, 0x01, 0, 0, 0, 0, 1}},  // ns, Timestamp, identity
		{5, 5, 4, 2, 6, []byte{6, 0x10, 0x20, 0x30, 0x40, 0, 0, 0, 0, 0}},  // us, TimestampTz, bucket
		{5, 6, 1, 0, 1, []byte{9, 0x10, 0x20, 0x30, 0x40, 0, 0, 0, 0}},     // ms, TimestampNs, void (1 row)
		// Scenario 6 (float64): identity (special floats), void
		{6, 0, 4, 1, 1, []byte{0, 1, 2, 3, 4}},
		{6, 1, 4, 0, 1, []byte{2}},
		// Scenario 7 (multi-field): uniform, delta, all-null
		{7, 0, 4, 0, 1, []byte{3, 'o', 'r', 'g', 0x10, 0x27, 0, 0}},
		{7, 0, 4, 1, 1, []byte{3, 'o', 'r', 'g', 0x10, 0x27, 0, 0, 1, 2, 3}},
		{7, 0, 5, 3, 1, []byte{2, 'a', 'b'}},
	}
	for _, s := range seeds {
		f.Add(s.scenario, s.trSel, s.numRows, s.mode, s.param, s.data)
	}

	tsUnits := []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond}
	tsKinds := []struct {
		typ iceberg.Type
		tz  string
	}{
		{iceberg.PrimitiveTypes.Timestamp, ""},
		{iceberg.PrimitiveTypes.TimestampTz, "UTC"},
		{iceberg.PrimitiveTypes.TimestampNs, ""},
		{iceberg.PrimitiveTypes.TimestampTzNs, "UTC"},
	}
	specialFloats := []float64{
		0.0,
		math.Copysign(0, -1),
		math.NaN(),
		math.Float64frombits(0x7ff8000000000001),
		math.Inf(1),
		math.Inf(-1),
		1.5,
		-1.5,
	}

	f.Fuzz(func(t *testing.T, scenario, trSel, rawRows, rawMode, rawParam uint8, data []byte) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		cur := fuzzCursor(data)
		numRows := int(rawRows) % 17
		mode := rawMode % 4
		param := int(rawParam)%16 + 1
		shouldNull := func() bool {
			return mode == 3 || (mode == 2 && cur.u8()%3 == 0)
		}

		var (
			arrowSchema *arrow.Schema
			iceSchema   *iceberg.Schema
			spec        iceberg.PartitionSpec
			cols        []arrow.Array
		)

		if scenario%8 < 7 {
			var (
				arrowType  arrow.DataType
				iceType    iceberg.Type
				transforms []iceberg.Transform
				col        arrow.Array
			)

			switch scenario % 8 {
			case 0: // int32
				arrowType, iceType = arrow.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int32
				transforms = []iceberg.Transform{
					iceberg.IdentityTransform{},
					iceberg.TruncateTransform{Width: param},
					iceberg.BucketTransform{NumBuckets: param},
					iceberg.VoidTransform{},
				}
				base := cur.i32()
				col = buildFuzzColumn(array.NewInt32Builder(mem), numRows, shouldNull, func() int32 {
					switch mode {
					case 0:
						return base
					case 1:
						return base + int32(int8(cur.u8()))
					default:
						return cur.i32()
					}
				})

			case 1: // int64
				arrowType, iceType = arrow.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.Int64
				transforms = []iceberg.Transform{
					iceberg.IdentityTransform{},
					iceberg.TruncateTransform{Width: param},
					iceberg.BucketTransform{NumBuckets: param},
					iceberg.VoidTransform{},
				}
				base := cur.i64()
				col = buildFuzzColumn(array.NewInt64Builder(mem), numRows, shouldNull, func() int64 {
					switch mode {
					case 0:
						return base
					case 1:
						return base + int64(int8(cur.u8()))
					default:
						return cur.i64()
					}
				})

			case 2: // string
				arrowType, iceType = arrow.BinaryTypes.String, iceberg.PrimitiveTypes.String
				transforms = []iceberg.Transform{
					iceberg.IdentityTransform{},
					iceberg.TruncateTransform{Width: param},
					iceberg.BucketTransform{NumBuckets: param},
					iceberg.VoidTransform{},
				}
				prefix := string(cur.bytes(6))
				col = buildFuzzColumn(array.NewStringBuilder(mem), numRows, shouldNull, func() string {
					switch mode {
					case 0:
						return prefix
					case 1:
						return prefix + string(cur.bytes(4))
					default:
						return string(cur.bytes(10))
					}
				})

			case 3: // binary
				arrowType, iceType = arrow.BinaryTypes.Binary, iceberg.PrimitiveTypes.Binary
				transforms = []iceberg.Transform{
					iceberg.IdentityTransform{},
					iceberg.TruncateTransform{Width: param},
					iceberg.BucketTransform{NumBuckets: param},
					iceberg.VoidTransform{},
				}
				prefix := cur.bytes(6)
				col = buildFuzzColumn(array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary), numRows, shouldNull, func() []byte {
					switch mode {
					case 0:
						return prefix
					case 1:
						suffix := cur.bytes(4)
						val := make([]byte, 0, len(prefix)+len(suffix))

						return append(append(val, prefix...), suffix...)
					default:
						return cur.bytes(10)
					}
				})

			case 4: // date32
				arrowType, iceType = arrow.FixedWidthTypes.Date32, iceberg.PrimitiveTypes.Date
				transforms = []iceberg.Transform{
					iceberg.IdentityTransform{},
					iceberg.YearTransform{},
					iceberg.MonthTransform{},
					iceberg.DayTransform{},
					iceberg.BucketTransform{NumBuckets: param},
					iceberg.VoidTransform{},
				}
				base := cur.i32() % 200_000
				col = buildFuzzColumn(array.NewDate32Builder(mem), numRows, shouldNull, func() arrow.Date32 {
					switch mode {
					case 0:
						return arrow.Date32(base)
					case 1:
						return arrow.Date32(base + int32(int8(cur.u8()))/4)
					default:
						return arrow.Date32(cur.i32())
					}
				})

			case 5: // timestamp (unit & source type independent of param/NumBuckets)
				tsSel := cur.u8()
				kind := tsKinds[int(tsSel/4)%len(tsKinds)]
				tsType := &arrow.TimestampType{Unit: tsUnits[int(tsSel)%len(tsUnits)], TimeZone: kind.tz}
				arrowType, iceType = tsType, kind.typ
				transforms = []iceberg.Transform{
					iceberg.IdentityTransform{},
					iceberg.YearTransform{},
					iceberg.MonthTransform{},
					iceberg.DayTransform{},
					iceberg.HourTransform{},
					iceberg.BucketTransform{NumBuckets: param},
					iceberg.VoidTransform{},
				}
				base := cur.i64()
				col = buildFuzzColumn(array.NewTimestampBuilder(mem, tsType), numRows, shouldNull, func() arrow.Timestamp {
					switch mode {
					case 0:
						return arrow.Timestamp(base)
					case 1:
						return arrow.Timestamp(base + int64(int8(cur.u8()))*1000)
					default:
						return arrow.Timestamp(cur.i64())
					}
				})

			case 6: // float64
				arrowType, iceType = arrow.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Float64
				transforms = []iceberg.Transform{
					iceberg.IdentityTransform{},
					iceberg.VoidTransform{},
				}
				base := specialFloats[int(cur.u8())%len(specialFloats)]
				col = buildFuzzColumn(array.NewFloat64Builder(mem), numRows, shouldNull, func() float64 {
					switch mode {
					case 0:
						return base
					case 1:
						return specialFloats[int(cur.u8())%len(specialFloats)]
					default:
						return math.Float64frombits(uint64(cur.i64()))
					}
				})
			}

			arrowSchema = arrow.NewSchema([]arrow.Field{{Name: "c", Type: arrowType, Nullable: true}}, nil)
			iceSchema = iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: iceType, Required: false})
			spec = iceberg.NewPartitionSpec(iceberg.PartitionField{
				SourceIDs: []int{1},
				FieldID:   1000,
				Name:      "p",
				Transform: transforms[int(trSel)%len(transforms)],
			})
			cols = []arrow.Array{col}
		} else { // scenario 7: multi-field identity(string) + day(timestamp)
			tsType := &arrow.TimestampType{Unit: arrow.Microsecond}
			arrowSchema = arrow.NewSchema([]arrow.Field{
				{Name: "k", Type: arrow.BinaryTypes.String, Nullable: true},
				{Name: "ts", Type: tsType, Nullable: true},
			}, nil)
			iceSchema = iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "k", Type: iceberg.PrimitiveTypes.String, Required: false},
				iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp, Required: false},
			)
			spec = iceberg.NewPartitionSpec(
				iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "k", Transform: iceberg.IdentityTransform{}},
				iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "day", Transform: iceberg.DayTransform{}},
			)

			baseKey := string(cur.bytes(4))
			baseTS := int64(cur.i32()) * 1_000_000
			kCol := buildFuzzColumn(array.NewStringBuilder(mem), numRows, shouldNull, func() string {
				if mode == 0 || mode == 1 {
					return baseKey
				}

				return string(cur.bytes(4))
			})
			tsCol := buildFuzzColumn(array.NewTimestampBuilder(mem, tsType), numRows, shouldNull, func() arrow.Timestamp {
				switch mode {
				case 0:
					return arrow.Timestamp(baseTS)
				case 1:
					return arrow.Timestamp(baseTS + int64(int8(cur.u8()))*3_600_000_000)
				default:
					return arrow.Timestamp(cur.i64())
				}
			})
			cols = []arrow.Array{kCol, tsCol}
		}

		rec := array.NewRecordBatch(arrowSchema, cols, int64(numRows))
		for _, c := range cols {
			c.Release()
		}
		defer rec.Release()

		plan, err := newPartitionExtractionPlan(spec, iceSchema, arrowSchema)
		require.NoError(t, err)

		assertUniformSoundness(t, plan, rec)
	})
}
