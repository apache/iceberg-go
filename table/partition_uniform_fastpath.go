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
	"bytes"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal"
)

// tryUniformPartition checks whether every row in record maps to row 0's
// partition using zero-allocation typed Arrow scans. On success it returns the
// single partitionInfo without allocating row index slices (rows is nil) and
// ok=true; callers can pass the full record batch directly without compute.Take.
// When the batch is empty, spans multiple partitions, or uses an unsupported
// combination, it returns (nil, false, nil) so callers fall back to
// getRecordPartitions.
func (p *partitionExtractionPlan) tryUniformPartition(record arrow.RecordBatch) (*partitionInfo, bool, error) {
	if !p.matchesSchema(record.Schema()) {
		plan, err := newPartitionExtractionPlan(p.spec, p.schema, record.Schema())
		if err != nil {
			return nil, false, err
		}

		return plan.tryUniformPartition(record)
	}

	numRows := record.NumRows()
	if numRows == 0 || len(p.fields) == 0 {
		return nil, false, nil
	}

	partitionRec := make(partitionRecord, len(p.fields))

	for i, fieldInfo := range p.fields {
		col, allNull, ok, err := resolveUniformLeafColumn(record, fieldInfo)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, false, nil
		}
		if allNull || col.NullN() == col.Len() {
			partitionRec[i] = nil

			continue
		}

		transform := fieldInfo.sourceField.Transform
		_, isVoid := transform.(iceberg.VoidTransform)
		if col.IsNull(0) {
			if isVoid && columnCannotErrorPerRow(col, fieldInfo.sourceType) {
				partitionRec[i] = nil

				continue
			}

			return nil, false, nil
		}

		value, err := fieldInfo.valueAt(col, 0)
		if err != nil {
			return nil, false, fmt.Errorf(
				"failed to convert source column %q (field ID %d) from Arrow type %s to Iceberg type %s: %w",
				fieldInfo.sourceName,
				fieldInfo.sourceField.FirstSourceID(),
				col.DataType(),
				fieldInfo.sourceType,
				err,
			)
		}
		partitionRec[i] = value

		if numRows == 1 {
			continue
		}

		if isVoid {
			if columnCannotErrorPerRow(col, fieldInfo.sourceType) {
				continue
			}

			return nil, false, nil
		}

		if col.NullN() > 0 {
			return nil, false, nil
		}

		if !isUniformNonNullColumn(col, transform, fieldInfo.sourceType, value) {
			return nil, false, nil
		}
	}

	partitionValues := make(map[int]any, len(p.fields))
	for i := range partitionRec {
		value := clonePartitionValue(partitionRec[i])
		partitionRec[i] = value
		partitionValues[p.fields[i].fieldID] = value
	}

	return &partitionInfo{
		partitionValues: partitionValues,
		partitionRec:    partitionRec,
	}, true, nil
}

// resolveUniformLeafColumn walks fieldInfo.columnPath without allocating a
// chain slice. It reports allNull=true when the column is absent or any
// ancestor struct is all-null, and ok=false when an ancestor struct has mixed
// nulls (requiring per-row evaluation).
func resolveUniformLeafColumn(record arrow.RecordBatch, fieldInfo partitionFieldInfo) (col arrow.Array, allNull, ok bool, err error) {
	path := fieldInfo.columnPath
	switch len(path) {
	case 0:
		return nil, true, true, nil
	case 1:
		return record.Column(path[0]), false, true, nil
	}

	cur := record.Column(path[0])
	partialNull := false
	for _, fieldIdx := range path[1:] {
		structCol, isStruct := cur.(*array.Struct)
		if !isStruct {
			return nil, false, false, fmt.Errorf(
				"failed to resolve source column %q (field ID %d): expected struct array in column path, got %T",
				fieldInfo.sourceName, fieldInfo.sourceField.FirstSourceID(), cur,
			)
		}
		nullN := structCol.NullN()
		switch {
		case nullN == structCol.Len():
			allNull = true
		case nullN > 0:
			partialNull = true
		}
		cur = structCol.Field(fieldIdx)
	}

	if allNull {
		return nil, true, true, nil
	}
	if partialNull {
		return nil, false, false, nil
	}

	return cur, false, true, nil
}

// columnCannotErrorPerRow reports whether getArrowValueAsIcebergValue is
// guaranteed not to fail on any non-null element of col for sourceType.
func columnCannotErrorPerRow(col arrow.Array, sourceType iceberg.Type) bool {
	switch arr := col.(type) {
	case *array.Date32, *array.Int8, *array.Int16, *array.Int32, *array.Int64,
		*array.Uint8, *array.Uint16, *array.Float32, *array.Float64, *array.Boolean,
		*array.String, *array.LargeString, *array.Binary, *array.LargeBinary,
		*array.Decimal32, *array.Decimal64, *array.Decimal128, *extensions.UUIDArray:
		return true
	case *array.Uint32:
		_, ok := sourceType.(iceberg.Int64Type)

		return ok
	case *array.Time64:
		dt, ok := arr.DataType().(*arrow.Time64Type)

		return ok && dt.Unit == arrow.Microsecond
	case *array.Timestamp:
		dt, ok := arr.DataType().(*arrow.TimestampType)
		if !ok {
			return false
		}
		switch sourceType.(type) {
		case iceberg.TimestampType, iceberg.TimestampTzType:
			return dt.Unit == arrow.Microsecond || dt.Unit == arrow.Nanosecond
		case iceberg.TimestampNsType, iceberg.TimestampTzNsType:
			return dt.Unit == arrow.Nanosecond
		}
	}

	return false
}

func isUniformNonNullColumn(col arrow.Array, transform iceberg.Transform, sourceType iceberg.Type, row0Val any) bool {
	switch t := transform.(type) {
	case iceberg.IdentityTransform:
		return isUniformIdentityColumn(col, sourceType, row0Val)
	case iceberg.HourTransform:
		return isUniformHourColumn(col, sourceType)
	case iceberg.DayTransform:
		return isUniformDayColumn(col, sourceType, row0Val)
	case iceberg.MonthTransform:
		return isUniformMonthColumn(col, sourceType, row0Val)
	case iceberg.YearTransform:
		return isUniformYearColumn(col, sourceType, row0Val)
	case iceberg.TruncateTransform:
		return isUniformTruncateColumn(col, t.Width, row0Val)
	case iceberg.BucketTransform:
		return isUniformRawColumn(col)
	default:
		return false
	}
}

func isUniformIdentityColumn(col arrow.Array, sourceType iceberg.Type, row0Val any) bool {
	if tsArr, ok := col.(*array.Timestamp); ok {
		unit := tsArr.DataType().(*arrow.TimestampType).Unit
		switch sourceType.(type) {
		case iceberg.TimestampType, iceberg.TimestampTzType:
			if unit == arrow.Nanosecond {
				micros, ok := row0Val.(iceberg.Timestamp)
				if !ok {
					return false
				}
				lo, hi, ok := checkedTimestampRange(int64(micros), int64(micros)+1, 1_000, sourceType, unit)
				if ok {
					return allInRange(tsArr.TimestampValues(), lo, hi)
				}
			}
		}
	}

	return isUniformRawColumn(col)
}

// isUniformRawColumn checks whether every element in a non-null column has the
// same raw value as row 0. Float comparisons match ComparablePartitionKey:
// all NaN payloads compare equal while -0.0 and +0.0 remain distinct.
func isUniformRawColumn(col arrow.Array) bool {
	switch arr := col.(type) {
	case *array.Int64:
		return allEqual(arr.Int64Values())
	case *array.Int32:
		return allEqual(arr.Int32Values())
	case *array.Int16:
		return allEqual(arr.Int16Values())
	case *array.Int8:
		return allEqual(arr.Int8Values())
	case *array.Uint64:
		return allEqual(arr.Uint64Values())
	case *array.Uint32:
		return allEqual(arr.Uint32Values())
	case *array.Uint16:
		return allEqual(arr.Uint16Values())
	case *array.Uint8:
		return allEqual(arr.Uint8Values())
	case *array.Date32:
		return allEqual(arr.Date32Values())
	case *array.Time64:
		return allEqual(arr.Time64Values())
	case *array.Timestamp:
		return allEqual(arr.TimestampValues())
	case *array.Decimal32:
		return allEqual(arr.Values())
	case *array.Decimal64:
		return allEqual(arr.Values())
	case *array.Decimal128:
		return allEqual(arr.Values())
	case *array.Boolean:
		return allEqualAccessor(arr)
	case *array.String:
		return allEqualAccessor(arr)
	case *array.LargeString:
		return allEqualAccessor(arr)
	case *extensions.UUIDArray:
		return allEqualAccessor(arr)
	case *array.Binary:
		return allEqualBytesAccessor(arr)
	case *array.LargeBinary:
		return allEqualBytesAccessor(arr)
	case *array.FixedSizeBinary:
		return allEqualBytesAccessor(arr)
	case *array.Float32:
		vals := arr.Float32Values()
		if math.IsNaN(float64(vals[0])) {
			for _, v := range vals[1:] {
				if !math.IsNaN(float64(v)) {
					return false
				}
			}

			return true
		}
		b0 := math.Float32bits(vals[0])
		for _, v := range vals[1:] {
			if math.Float32bits(v) != b0 {
				return false
			}
		}

		return true
	case *array.Float64:
		vals := arr.Float64Values()
		if math.IsNaN(vals[0]) {
			for _, v := range vals[1:] {
				if !math.IsNaN(v) {
					return false
				}
			}

			return true
		}
		b0 := math.Float64bits(vals[0])
		for _, v := range vals[1:] {
			if math.Float64bits(v) != b0 {
				return false
			}
		}

		return true
	default:
		return false
	}
}

func allEqual[T comparable](vals []T) bool {
	v0 := vals[0]
	for _, v := range vals[1:] {
		if v != v0 {
			return false
		}
	}

	return true
}

func allEqualAccessor[T comparable, A interface {
	Len() int
	Value(int) T
}](arr A) bool {
	v0 := arr.Value(0)
	for row := 1; row < arr.Len(); row++ {
		if arr.Value(row) != v0 {
			return false
		}
	}

	return true
}

func allEqualBytesAccessor[A interface {
	Len() int
	Value(int) []byte
}](arr A) bool {
	v0 := arr.Value(0)
	for row := 1; row < arr.Len(); row++ {
		if !bytes.Equal(arr.Value(row), v0) {
			return false
		}
	}

	return true
}

func allInRange[T ~int32 | ~int64](vals []T, lo, hi int64) bool {
	for _, v := range vals[1:] {
		iv := int64(v)
		if iv < lo || iv >= hi {
			return false
		}
	}

	return true
}

func isUniformHourColumn(col arrow.Array, sourceType iceberg.Type) bool {
	arr, ok := col.(*array.Timestamp)
	if !ok {
		return false
	}
	unit := arr.DataType().(*arrow.TimestampType).Unit
	sec, ok := ticksPerSecond(unit)
	if !ok {
		return false
	}
	ticks := sec * 3_600
	vals := arr.TimestampValues()
	hour0 := internal.FloorDiv(int64(vals[0]), ticks)
	lo, hi, ok := checkedTimestampRange(hour0, hour0+1, ticks, sourceType, unit)
	if !ok {
		return false
	}

	return allInRange(vals, lo, hi)
}

func isUniformDayColumn(col arrow.Array, sourceType iceberg.Type, row0Val any) bool {
	day0, ok := row0Val.(iceberg.Date)
	if !ok {
		return false
	}

	return isUniformDayRangeColumn(col, sourceType, int64(day0), int64(day0)+1)
}

func isUniformMonthColumn(col arrow.Array, sourceType iceberg.Type, row0Val any) bool {
	months32, ok := row0Val.(int32)
	if !ok {
		return false
	}
	q, r := int(months32/12), time.Month(months32%12)
	dayLo := time.Date(1970+q, time.January+r, 1, 0, 0, 0, 0, time.UTC).Unix() / 86_400
	dayHi := time.Date(1970+q, time.January+r+1, 1, 0, 0, 0, 0, time.UTC).Unix() / 86_400

	return isUniformDayRangeColumn(col, sourceType, dayLo, dayHi)
}

func isUniformYearColumn(col arrow.Array, sourceType iceberg.Type, row0Val any) bool {
	years32, ok := row0Val.(int32)
	if !ok || years32 < -10_000_000 || years32 > 10_000_000 {
		return false
	}
	year := 1970 + int(years32)
	dayLo := time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC).Unix() / 86_400
	dayHi := time.Date(year+1, time.January, 1, 0, 0, 0, 0, time.UTC).Unix() / 86_400

	return isUniformDayRangeColumn(col, sourceType, dayLo, dayHi)
}

func isUniformDayRangeColumn(col arrow.Array, sourceType iceberg.Type, dayLo, dayHi int64) bool {
	switch arr := col.(type) {
	case *array.Date32:
		return allInRange(arr.Date32Values(), dayLo, dayHi)
	case *array.Timestamp:
		unit := arr.DataType().(*arrow.TimestampType).Unit
		sec, ok := ticksPerSecond(unit)
		if !ok {
			return false
		}
		lo, hi, ok := checkedTimestampRange(dayLo, dayHi, sec*86_400, sourceType, unit)
		if !ok {
			return false
		}

		return allInRange(arr.TimestampValues(), lo, hi)
	default:
		return false
	}
}

func isUniformTruncateColumn(col arrow.Array, width int, row0Val any) bool {
	if width <= 0 || width > math.MaxInt32 {
		return false
	}

	switch arr := col.(type) {
	case *array.Int32:
		lo32, ok := row0Val.(int32)
		if !ok {
			return false
		}
		vals := arr.Int32Values()
		lo := int64(lo32)
		hi := lo + int64(width)
		if int64(vals[0]) < lo || int64(vals[0]) >= hi {
			return false
		}

		return allInRange(vals, lo, hi)
	case *array.Int64:
		lo, ok := row0Val.(int64)
		if !ok {
			return false
		}
		w := int64(width)
		if lo > math.MaxInt64-w {
			return false
		}
		hi := lo + w
		vals := arr.Int64Values()
		if vals[0] < lo || vals[0] >= hi {
			return false
		}

		return allInRange(vals, lo, hi)
	case *array.String:
		prefix, ok := row0Val.(string)

		return ok && isUniformTruncatedStrings(arr, prefix, width)
	case *array.LargeString:
		prefix, ok := row0Val.(string)

		return ok && isUniformTruncatedStrings(arr, prefix, width)
	case *array.Binary:
		prefix, ok := row0Val.([]byte)

		return ok && isUniformTruncatedBinary(arr, prefix, width)
	case *array.LargeBinary:
		prefix, ok := row0Val.([]byte)

		return ok && isUniformTruncatedBinary(arr, prefix, width)
	case *array.Decimal32, *array.Decimal64, *array.Decimal128:
		return isUniformRawColumn(col)
	default:
		return false
	}
}

func isUniformTruncatedStrings[A interface {
	Len() int
	Value(int) string
}](arr A, prefix string, width int) bool {
	if !utf8.ValidString(prefix) {
		return false
	}
	fullWidth := utf8.RuneCountInString(prefix) == width
	for row := 1; row < arr.Len(); row++ {
		s := arr.Value(row)
		if fullWidth {
			if !strings.HasPrefix(s, prefix) {
				return false
			}
		} else if s != prefix {
			return false
		}
	}

	return true
}

func isUniformTruncatedBinary[A interface {
	Len() int
	Value(int) []byte
}](arr A, prefix []byte, width int) bool {
	fullWidth := len(prefix) == width
	for row := 1; row < arr.Len(); row++ {
		b := arr.Value(row)
		if fullWidth {
			if len(b) < width || !bytes.Equal(b[:width], prefix) {
				return false
			}
		} else if !bytes.Equal(b, prefix) {
			return false
		}
	}

	return true
}

func ticksPerSecond(unit arrow.TimeUnit) (int64, bool) {
	switch unit {
	case arrow.Second:
		return 1, true
	case arrow.Millisecond:
		return 1_000, true
	case arrow.Microsecond:
		return 1_000_000, true
	case arrow.Nanosecond:
		return 1_000_000_000, true
	default:
		return 0, false
	}
}

// checkedTimestampRange converts a half-open bucket interval [bucketLo, bucketHi)
// into raw Arrow timestamp ticks [lo, hi), returning ok=false if either bound
// overflows int64 or falls outside the values that convert without overflow
// into sourceType.
func checkedTimestampRange(bucketLo, bucketHi, ticksPerBucket int64, sourceType iceberg.Type, unit arrow.TimeUnit) (lo, hi int64, ok bool) {
	if ticksPerBucket <= 0 || bucketLo >= bucketHi {
		return 0, 0, false
	}
	lo, ok = checkedMulInt64(bucketLo, ticksPerBucket)
	if !ok {
		return 0, 0, false
	}
	hi, ok = checkedMulInt64(bucketHi, ticksPerBucket)
	if !ok {
		return 0, 0, false
	}
	if !timestampEndpointsValid(lo, hi-1, sourceType, unit) {
		return 0, 0, false
	}

	return lo, hi, true
}

func timestampEndpointsValid(lo, hiInclusive int64, sourceType iceberg.Type, unit arrow.TimeUnit) bool {
	switch sourceType.(type) {
	case iceberg.TimestampType, iceberg.TimestampTzType:
		_, errLo := arrowTimestampToMicros(lo, unit)
		_, errHi := arrowTimestampToMicros(hiInclusive, unit)

		return errLo == nil && errHi == nil
	case iceberg.TimestampNsType, iceberg.TimestampTzNsType:
		_, errLo := arrowTimestampToNanos(lo, unit)
		_, errHi := arrowTimestampToNanos(hiInclusive, unit)

		return errLo == nil && errHi == nil
	default:
		return false
	}
}

func checkedMulInt64(a, b int64) (int64, bool) {
	if a > math.MaxInt64/b || a < math.MinInt64/b {
		return 0, false
	}

	return a * b, true
}
