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
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReadTasksRequiresDataSequenceNumberForLineage: a task with a first_row_id
// but no data sequence number, as remote planning returns, cannot populate
// _last_updated_sequence_number. A file storing [7, null] would read as a
// column mixing a real value with a null that should have been inherited.
// ReadTasks must fail instead, also for a file storing the column on every row
// ([7, 8]), which would otherwise read back intact: the guard is per task, not
// per row.
func TestReadTasksRequiresDataSequenceNumberForLineage(t *testing.T) {
	ctx := context.Background()
	tbl := newV3RowLineageTestTable(t)

	field := func(name string, id int, typ arrow.DataType, nullable bool) arrow.Field {
		return arrow.Field{
			Name: name, Type: typ, Nullable: nullable,
			Metadata: arrow.NewMetadata([]string{table.ArrowParquetFieldIDKey}, []string{strconv.Itoa(id)}),
		}
	}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		field("id", 1, arrow.PrimitiveTypes.Int64, false),
		field("data", 2, arrow.BinaryTypes.String, true),
		field(iceberg.LastUpdatedSequenceNumberColumnName, iceberg.LastUpdatedSequenceNumberFieldID,
			arrow.PrimitiveTypes.Int64, true),
	}, nil)
	writeFile := func(name, rows string) (iceberg.DataFile, int64) {
		data, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema, []string{rows})
		require.NoError(t, err)
		defer data.Release()

		path := tbl.Location() + "/data/" + name + ".parquet"
		out, err := iceio.LocalFS{}.Create(ctx, path)
		require.NoError(t, err)
		require.NoError(t, pqarrow.WriteTable(data, out, data.NumRows(), parquet.NewWriterProperties(),
			pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))) // WriteTable closes out

		f, err := iceio.LocalFS{}.Open(ctx, path)
		require.NoError(t, err)
		info, err := f.Stat()
		require.NoError(t, err)
		require.NoError(t, f.Close())

		builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, path,
			iceberg.ParquetFile, nil, nil, nil, data.NumRows(), info.Size())
		require.NoError(t, err)

		return builder.Build(), info.Size()
	}
	mixedFile, mixedSize := writeFile("stored-sequence-mixed", `[
		{"id": 1, "data": "a", "_last_updated_sequence_number": 7},
		{"id": 2, "data": "b", "_last_updated_sequence_number": null}]`)
	fullFile, fullSize := writeFile("stored-sequence-full", `[
		{"id": 1, "data": "a", "_last_updated_sequence_number": 7},
		{"id": 2, "data": "b", "_last_updated_sequence_number": 8}]`)

	ptr := func(v int64) *int64 { return &v }
	readRows := func(scan *table.Scan, task table.FileScanTask) (int64, error) {
		_, itr, err := scan.ReadTasks(ctx, []table.FileScanTask{task})
		if err != nil {
			return 0, err
		}
		var rows int64
		for rec, err := range itr {
			require.NoError(t, err)
			rows += rec.NumRows()
			rec.Release()
		}

		return rows, nil
	}

	for name, task := range map[string]table.FileScanTask{
		"stored [7, null]": {File: mixedFile, Length: mixedSize, FirstRowID: ptr(1_000)},
		"stored [7, 8]":    {File: fullFile, Length: fullSize, FirstRowID: ptr(1_000)},
	} {
		t.Run("no data sequence number, "+name, func(t *testing.T) {
			_, err := readRows(tbl.Scan(table.WithRowLineage()), task)
			require.ErrorIs(t, err, table.ErrInvalidOperation)
			assert.ErrorContains(t, err, iceberg.LastUpdatedSequenceNumberColumnName)
		})
	}

	noSequence := table.FileScanTask{File: mixedFile, Length: mixedSize, FirstRowID: ptr(1_000)}

	for name, tc := range map[string]struct {
		scan *table.Scan
		task table.FileScanTask
	}{
		"with a data sequence number": {
			tbl.Scan(table.WithRowLineage()),
			table.FileScanTask{File: mixedFile, Length: mixedSize, FirstRowID: ptr(1_000), DataSequenceNumber: ptr(3)},
		},
		"without row lineage projected": {tbl.Scan(), noSequence},
		"without a first_row_id": {
			tbl.Scan(table.WithRowLineage()),
			table.FileScanTask{File: mixedFile, Length: mixedSize},
		},
	} {
		t.Run(name, func(t *testing.T) {
			rows, err := readRows(tc.scan, tc.task)
			require.NoError(t, err)
			assert.Equal(t, int64(2), rows)
		})
	}
}
