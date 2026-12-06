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

// TestScanReadsInt96TimestampsIntoMicrosecondColumn scans a table whose
// timestamptz column is backed by an INT96 file, as after importing Spark
// files. Format versions 1 and 2 have no nanosecond types, so the read
// narrows the file's nanoseconds to the table's microseconds, as PyIceberg
// does; format version 3 can declare nanosecond columns and keeps refusing.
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

	tests := []struct {
		formatVersion int
		wantErr       string
	}{
		{formatVersion: 1},
		{formatVersion: 2},
		{formatVersion: 3, wantErr: "cannot promote timestamptz_ns to timestamptz"},
	}
	for _, tc := range tests {
		t.Run("v"+strconv.Itoa(tc.formatVersion), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			path := filepath.Join(dir, "int96.parquet")
			writeInt96Timestamps(t, path, values)

			schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz})
			meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, dir,
				iceberg.Properties{table.PropertyFormatVersion: strconv.Itoa(tc.formatVersion)})
			require.NoError(t, err)
			tbl := table.New(table.Identifier{"default", "int96"}, meta, dir+"/metadata/00000.json",
				func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil },
				&mergeCatalog{meta: meta})

			bldr, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
				path, iceberg.ParquetFile, nil, nil, nil, int64(len(values)), mustFileSize(t, path))
			require.NoError(t, err)
			if tc.formatVersion >= 3 {
				bldr.FirstRowID(0)
			}
			txn := tbl.NewTransaction()
			require.NoError(t, txn.AddDataFiles(ctx, []iceberg.DataFile{bldr.Build()}, nil))
			tbl, err = txn.Commit(ctx)
			require.NoError(t, err)

			got, err := tbl.Scan().ToArrowTable(ctx)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)

				return
			}
			require.NoError(t, err)
			defer got.Release()

			require.True(t, arrow.TypeEqual(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
				got.Schema().Field(0).Type), "got %s", got.Schema().Field(0).Type)
			assert.Equal(t, want, timestampValues(t, got.Column(0)))

			// A filter on the column binds against the table type and must
			// select the same row the narrowed value shows.
			filtered, err := tbl.Scan(table.WithRowFilter(iceberg.EqualTo(
				iceberg.Reference("ts"), "2024-01-01T00:00:00+00:00"))).ToArrowTable(ctx)
			require.NoError(t, err)
			defer filtered.Release()
			assert.Equal(t, want[0:1], timestampValues(t, filtered.Column(0)))

			// The changelog reader projects through the same path.
			assert.Equal(t, want, changelogTimestamps(t, tbl))

			if tc.formatVersion < 2 {
				return
			}
			// An equality delete written by an Iceberg writer stores the
			// table's microseconds and must match the narrowed data value.
			tbl = addTimestampEqualityDelete(t, tbl, schema, dir, want[0])
			afterDelete, err := tbl.Scan().ToArrowTable(ctx)
			require.NoError(t, err)
			defer afterDelete.Release()
			assert.Equal(t, want[1:], timestampValues(t, afterDelete.Column(0)))
		})
	}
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

func addTimestampEqualityDelete(t *testing.T, tbl *table.Table, schema *iceberg.Schema, dir string,
	value arrow.Timestamp,
) *table.Table {
	t.Helper()
	ctx := context.Background()

	sc, err := table.SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)
	tsType, ok := sc.Field(0).Type.(*arrow.TimestampType)
	require.True(t, ok, "field is %s", sc.Field(0).Type)
	bldr := array.NewTimestampBuilder(memory.DefaultAllocator, tsType)
	defer bldr.Release()
	bldr.Append(value)
	col := bldr.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(sc, []arrow.Array{col}, 1)
	defer rec.Release()
	arrTbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer arrTbl.Release()

	path := filepath.Join(dir, "eq-delete.parquet")
	fo, err := iceio.LocalFS{}.Create(ctx, path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(arrTbl, fo, arrTbl.NumRows(), parquet.NewWriterProperties(),
		pqarrow.DefaultWriterProps()))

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
