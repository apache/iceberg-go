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

package inspect

import (
	"context"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// BenchmarkInspectManifestPartitionSummaries measures reading and rendering
// manifest lists with bounds on a partition field shared by all manifests.
func BenchmarkInspectManifestPartitionSummaries(b *testing.B) {
	for _, workload := range []struct {
		columns   int
		manifests int
	}{
		{columns: 20, manifests: 100},
		{columns: 250, manifests: 5_000},
	} {
		b.Run(fmt.Sprintf("columns=%d/manifests=%d", workload.columns, workload.manifests), func(b *testing.B) {
			tbl := benchmarkManifestSummaryTable(b, workload.columns, workload.manifests)
			for _, view := range []struct {
				name string
				read func(context.Context, *table.Table, ...Option) (array.RecordReader, error)
			}{
				{name: "current", read: Manifests},
				{name: "all", read: AllManifests},
			} {
				b.Run(view.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						reader, err := view.read(b.Context(), tbl)
						if err != nil {
							b.Fatal(err)
						}
						var rows int64
						for reader.Next() {
							rows += reader.RecordBatch().NumRows()
						}
						readErr := reader.Err()
						reader.Release()
						if readErr != nil {
							b.Fatal(readErr)
						}
						if rows != int64(workload.manifests) {
							b.Fatalf("read %d manifest rows, want %d", rows, workload.manifests)
						}
					}
					b.ReportMetric(float64(workload.manifests), "manifests/op")
				})
			}
		})
	}
}

func benchmarkManifestSummaryTable(b *testing.B, columns, manifestCount int) *table.Table {
	b.Helper()

	fields := make([]iceberg.NestedField, columns)
	for i := range fields {
		fields[i] = iceberg.NestedField{
			ID: i + 1, Name: fmt.Sprintf("field_%d", i), Type: iceberg.PrimitiveTypes.Int32,
		}
	}
	schema := iceberg.NewSchema(0, fields...)
	spec := partitionedSpec()
	bound, err := iceberg.Int32Literal(42).MarshalBinary()
	require.NoError(b, err)
	summaries := []iceberg.FieldSummary{{LowerBound: &bound, UpperBound: &bound}}

	manifests := make([]iceberg.ManifestFile, manifestCount)
	for i := range manifests {
		path := fmt.Sprintf("mem://default/table-location/metadata/manifest-%d.avro", i)
		manifests[i] = iceberg.NewManifestBuilder(2, path, 1, int32(spec.ID()), 1).
			SequenceNumber(1, 1).
			AddedFiles(1).
			Partitions(summaries).
			Build()
	}

	return inspectTableWithManifestListAndSchemas(b, schema, nil, spec, 2, manifests)
}
