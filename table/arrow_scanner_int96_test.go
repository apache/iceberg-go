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

package table_test

import (
	"context"
	"maps"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeInt96Timestamps writes a Parquet file whose single column "ts" is
// stored as INT96, the physical type Spark uses for timestamps by default and
// that imported or migrated tables carry. arrow-go reads INT96 back as
// timestamp[ns, UTC], whatever unit the table declares.
func writeInt96Timestamps(t *testing.T, path string, values []time.Time) {
	t.Helper()

	typ := &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}
	sc := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: typ, Nullable: true}}, nil)
	bldr := array.NewTimestampBuilder(memory.DefaultAllocator, typ)
	defer bldr.Release()
	for _, v := range values {
		bldr.Append(arrow.Timestamp(v.UnixNano()))
	}
	col := bldr.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(sc, []arrow.Array{col}, int64(len(values)))
	defer rec.Release()
	tbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer tbl.Release()

	fo, err := iceio.LocalFS{}.Create(context.Background(), path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(tbl, fo, tbl.NumRows(), parquet.NewWriterProperties(),
		pqarrow.NewArrowWriterProperties(pqarrow.WithDeprecatedInt96Timestamps(true))))

	pf, err := file.OpenParquetFile(path, false)
	require.NoError(t, err)
	defer pf.Close()
	require.Equal(t, parquet.Types.Int96, pf.MetaData().Schema.Column(0).PhysicalType(),
		"the fixture must store ts as INT96")
}

// int96Table returns a table of the given format version whose timestamptz
// column is backed by one INT96 file holding values, as after importing Spark
// files.
func int96Table(t *testing.T, formatVersion int, props iceberg.Properties, values []time.Time) (*table.Table, *iceberg.Schema, string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "int96.parquet")
	writeInt96Timestamps(t, path, values)

	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz})
	tblProps := iceberg.Properties{table.PropertyFormatVersion: strconv.Itoa(formatVersion)}
	maps.Copy(tblProps, props)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dir, tblProps)
	require.NoError(t, err)
	tbl := table.New(table.Identifier{"default", "int96"}, meta, dir+"/metadata/00000.json",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
		&mergeCatalog{meta: meta})

	bldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		path, iceberg.ParquetFile, nil, nil, nil, int64(len(values)), mustFileSize(t, path))
	require.NoError(t, err)
	if formatVersion >= 3 {
		bldr.FirstRowID(0)
	}
	txn := tbl.NewTransaction()
	require.NoError(t, txn.AddDataFiles(ctx, []iceberg.DataFile{bldr.Build()}, nil))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	return tbl, schema, dir
}

func scanTimestamps(t *testing.T, tbl *table.Table, filter iceberg.BooleanExpression) []arrow.Timestamp {
	t.Helper()

	got, err := tbl.Scan(table.WithRowFilter(filter)).ToArrowTable(context.Background())
	require.NoError(t, err)
	defer got.Release()
	require.True(t, arrow.TypeEqual(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
		got.Schema().Field(0).Type), "got %s", got.Schema().Field(0).Type)

	return timestampValues(t, got.Column(0))
}

// TestScanReadsInt96TimestampsIntoMicrosecondColumn scans a table whose
// timestamptz column is backed by an INT96 file. The read floors the file's
// nanoseconds to the table's microseconds on every format version, as Java's
// INT96 reader does, and filters and deletes compare the floored values.
func TestScanReadsInt96TimestampsIntoMicrosecondColumn(t *testing.T) {
	values := []time.Time{
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2024, 6, 15, 12, 30, 0, 123456789, time.UTC),
		time.Date(1969, 12, 31, 23, 59, 59, 999999999, time.UTC),
	}
	// Narrowing floors to the microsecond, before the epoch as well.
	want := []arrow.Timestamp{
		arrow.Timestamp(values[0].UnixMicro()),
		arrow.Timestamp(time.Date(2024, 6, 15, 12, 30, 0, 123456000, time.UTC).UnixMicro()),
		arrow.Timestamp(-1),
	}
	// The scan shows values[1] as this value; its file nanoseconds lie above it.
	const shown = "2024-06-15T12:30:00.123456+00:00"
	ts := iceberg.Reference("ts")

	for _, formatVersion := range []int{1, 2, 3} {
		t.Run("v"+strconv.Itoa(formatVersion), func(t *testing.T) {
			tbl, schema, dir := int96Table(t, formatVersion, nil, values)

			assert.Equal(t, want, scanTimestamps(t, tbl, iceberg.AlwaysTrue{}))

			// A filter compares the value the scan shows, not the file's
			// nanoseconds.
			for _, tc := range []struct {
				filter iceberg.BooleanExpression
				want   []arrow.Timestamp
			}{
				{iceberg.EqualTo(ts, shown), want[1:2]},
				{iceberg.NotEqualTo(ts, shown), []arrow.Timestamp{want[0], want[2]}},
				{iceberg.GreaterThan(ts, shown), nil},
				{iceberg.GreaterThanEqual(ts, shown), want[1:2]},
				{iceberg.LessThan(ts, shown), []arrow.Timestamp{want[0], want[2]}},
				{iceberg.LessThanEqual(ts, shown), want},
				{iceberg.IsIn(ts, shown, "1969-12-31T23:59:59.999999+00:00"), want[1:]},
				{iceberg.NotIn(ts, shown, "1969-12-31T23:59:59.999999+00:00"), want[0:1]},
				// A sentinel after the nanosecond range compares with every row.
				{iceberg.LessThan(ts, "9999-12-31T00:00:00+00:00"), want},
				{iceberg.GreaterThan(ts, "9999-12-31T00:00:00+00:00"), nil},
			} {
				assert.Equal(t, tc.want, scanTimestamps(t, tbl, tc.filter), "%s", tc.filter)
			}

			// The changelog reader projects through the same path.
			assert.Equal(t, want, changelogTimestamps(t, tbl))

			if formatVersion < 2 {
				return
			}
			// An equality delete written by an Iceberg writer stores the
			// table's microseconds and must match the floored data value.
			tbl = addTimestampEqualityDelete(t, tbl, schema, dir, "eq-delete.parquet", want[1], false)
			assert.Equal(t, []arrow.Timestamp{want[0], want[2]}, scanTimestamps(t, tbl, iceberg.AlwaysTrue{}))

			// An INT96 equality delete file is floored too, so a value with
			// other digits below the microsecond deletes the same row.
			tbl = addTimestampEqualityDelete(t, tbl, schema, dir, "eq-delete-int96.parquet",
				arrow.Timestamp(time.Date(1969, 12, 31, 23, 59, 59, 999999001, time.UTC).UnixNano()), true)
			assert.Equal(t, want[0:1], scanTimestamps(t, tbl, iceberg.AlwaysTrue{}))
		})
	}
}

// TestDeleteInt96TimestampsComparesFlooredValues deletes by a filter on an
// INT96-backed column. A row the scan shows as v must not match ts > v, in
// either delete mode.
func TestDeleteInt96TimestampsComparesFlooredValues(t *testing.T) {
	values := []time.Time{
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2024, 6, 15, 12, 30, 0, 123456789, time.UTC),
	}
	want := []arrow.Timestamp{
		arrow.Timestamp(values[0].UnixMicro()),
		arrow.Timestamp(time.Date(2024, 6, 15, 12, 30, 0, 123456000, time.UTC).UnixMicro()),
	}
	const shown = "2024-06-15T12:30:00.123456+00:00"
	ts := iceberg.Reference("ts")

	for _, formatVersion := range []int{2, 3} {
		for _, mode := range []string{table.WriteModeCopyOnWrite, table.WriteModeMergeOnRead} {
			t.Run("v"+strconv.Itoa(formatVersion)+"/"+mode, func(t *testing.T) {
				ctx := context.Background()
				tbl, _, _ := int96Table(t, formatVersion, iceberg.Properties{table.WriteDeleteModeKey: mode}, values)

				txn := tbl.NewTransaction()
				require.NoError(t, txn.Delete(ctx, iceberg.GreaterThan(ts, shown), nil))
				tbl, err := txn.Commit(ctx)
				require.NoError(t, err)
				assert.Equal(t, want, scanTimestamps(t, tbl, iceberg.AlwaysTrue{}))

				txn = tbl.NewTransaction()
				require.NoError(t, txn.Delete(ctx, iceberg.EqualTo(ts, shown), nil))
				tbl, err = txn.Commit(ctx)
				require.NoError(t, err)
				assert.Equal(t, want[0:1], scanTimestamps(t, tbl, iceberg.AlwaysTrue{}))
			})
		}
	}
}

// TestScanInt96TimestampsAfterUpgradeToV3 reads a v2 table with INT96 files
// after it is upgraded to format version 3. The files do not change, so the
// read must not either.
func TestScanInt96TimestampsAfterUpgradeToV3(t *testing.T) {
	ctx := context.Background()
	value := time.Date(2024, 6, 15, 12, 30, 0, 123456789, time.UTC)
	tbl, _, _ := int96Table(t, 2, nil, []time.Time{value})

	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpgradeFormatVersion(3))
	tbl, err := txn.Commit(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, tbl.Metadata().FormatVersion())

	assert.Equal(t, []arrow.Timestamp{arrow.Timestamp(time.Date(2024, 6, 15, 12, 30, 0, 123456000, time.UTC).UnixMicro())},
		scanTimestamps(t, tbl, iceberg.AlwaysTrue{}))
}

func changelogTimestamps(t *testing.T, tbl *table.Table) []arrow.Timestamp {
	t.Helper()

	_, records, err := tbl.NewIncrementalChangelogScan().ToArrowRecords(context.Background())
	require.NoError(t, err)
	var out []arrow.Timestamp
	for rec, err := range records {
		require.NoError(t, err)
		col, ok := rec.Column(0).(*array.Timestamp)
		require.True(t, ok, "column is %T", rec.Column(0))
		out = append(out, col.TimestampValues()...)
		rec.Release()
	}

	return out
}

// addTimestampEqualityDelete commits an equality delete on ts. With int96 the
// file stores value as INT96 nanoseconds, otherwise as the table's
// microseconds.
func addTimestampEqualityDelete(t *testing.T, tbl *table.Table, schema *iceberg.Schema, dir, name string,
	value arrow.Timestamp, int96 bool,
) *table.Table {
	t.Helper()
	ctx := context.Background()

	sc, err := table.SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)
	tsType, ok := sc.Field(0).Type.(*arrow.TimestampType)
	require.True(t, ok, "field is %s", sc.Field(0).Type)
	arrowProps := pqarrow.DefaultWriterProps()
	if int96 {
		tsType = &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}
		sc = arrow.NewSchema([]arrow.Field{{
			Name: sc.Field(0).Name, Type: tsType, Nullable: true,
			Metadata: sc.Field(0).Metadata,
		}}, nil)
		arrowProps = pqarrow.NewArrowWriterProperties(pqarrow.WithDeprecatedInt96Timestamps(true))
	}
	bldr := array.NewTimestampBuilder(memory.DefaultAllocator, tsType)
	defer bldr.Release()
	bldr.Append(value)
	col := bldr.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(sc, []arrow.Array{col}, 1)
	defer rec.Release()
	arrTbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer arrTbl.Release()

	path := filepath.Join(dir, name)
	fo, err := iceio.LocalFS{}.Create(ctx, path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(arrTbl, fo, arrTbl.NumRows(), parquet.NewWriterProperties(), arrowProps))

	del, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentEqDeletes,
		path, iceberg.ParquetFile, nil, nil, nil, 1, mustFileSize(t, path))
	require.NoError(t, err)
	del.EqualityFieldIDs([]int{1})

	txn := tbl.NewTransaction()
	rd := txn.NewRowDelta(nil)
	rd.AddDeletes(del.Build())
	require.NoError(t, rd.Commit(ctx))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	return tbl
}

func timestampValues(t *testing.T, col *arrow.Column) []arrow.Timestamp {
	t.Helper()

	var out []arrow.Timestamp
	for _, chunk := range col.Data().Chunks() {
		ts, ok := chunk.(*array.Timestamp)
		require.True(t, ok, "chunk is %T", chunk)
		out = append(out, ts.TimestampValues()...)
	}

	return out
}
