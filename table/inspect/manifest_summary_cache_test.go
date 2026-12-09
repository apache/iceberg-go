// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package inspect

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type manifestSummaryMetadata struct {
	table.Metadata
	schemaReads int
	specReads   map[int]int
}

func (m *manifestSummaryMetadata) CurrentSchema() *iceberg.Schema {
	m.schemaReads++

	return m.Metadata.CurrentSchema()
}

func (m *manifestSummaryMetadata) PartitionSpecByID(id int) *iceberg.PartitionSpec {
	m.specReads[id]++

	return m.Metadata.PartitionSpecByID(id)
}

func TestInspectManifestSummaryTypesAcrossBatches(t *testing.T) {
	const location = "mem://default/inspect-manifest-summary-types"
	const manifestCount = tblutils.RecordBatchSize + 1
	ctx := t.Context()
	memFS := iceio.NewMemFS()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String, Required: true},
	)
	specs := []iceberg.PartitionSpec{
		iceberg.NewPartitionSpecID(1, iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "id", Transform: iceberg.IdentityTransform{},
		}),
		iceberg.NewPartitionSpecID(2, iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001, Name: "region", Transform: iceberg.IdentityTransform{},
		}),
	}
	idBound, err := iceberg.Int32Literal(7).MarshalBinary()
	require.NoError(t, err)
	regionBound, err := iceberg.StringLiteral("west").MarshalBinary()
	require.NoError(t, err)
	bounds := []*[]byte{&idBound, &regionBound}

	manifests := make([]iceberg.ManifestFile, manifestCount)
	for idx := range manifests {
		specIndex := idx % len(specs)
		snapshotID := int64(2)
		if idx == 0 {
			snapshotID = 1
		}
		manifests[idx] = iceberg.NewManifestBuilder(2, fmt.Sprintf("%s/manifest-%d.avro", location, idx),
			100, int32(specs[specIndex].ID()), snapshotID).
			SequenceNumber(snapshotID, snapshotID).
			AddedFiles(1).
			Partitions([]iceberg.FieldSummary{{LowerBound: bounds[specIndex], UpperBound: bounds[specIndex]}}).
			Build()
	}
	firstID, currentID, lastPartitionID := int64(1), int64(2), 1001
	snapshots := []table.Snapshot{
		{SnapshotID: firstID, SequenceNumber: firstID, ManifestList: location + "/first.avro"},
		{SnapshotID: currentID, SequenceNumber: currentID, ParentSnapshotID: &firstID, ManifestList: location + "/current.avro"},
	}
	for i, manifestList := range [][]iceberg.ManifestFile{manifests[:1], manifests} {
		snapshot := snapshots[i]
		var buf bytes.Buffer
		require.NoError(t, iceberg.WriteManifestList(2, &buf, snapshot.SnapshotID,
			snapshot.ParentSnapshotID, &snapshot.SequenceNumber, 0, manifestList))
		require.NoError(t, memFS.WriteFile(ctx, snapshot.ManifestList, buf.Bytes()))
	}
	metadata := newTestMetadata(testMetadata{
		Loc: location, SchemaList: []*iceberg.Schema{schema},
		Specs: specs, DefaultSpecID: specs[1].ID(), LastPartitionID: &lastPartitionID,
		SnapshotList: snapshots, CurrentSnapshotID: &currentID,
	})

	for _, tc := range []struct {
		name           string
		read           func(context.Context, *table.Table, ...Option) (array.RecordReader, error)
		includeHistory bool
		batchSizes     []int64
	}{
		{name: "manifests", read: Manifests, batchSizes: []int64{manifestCount}},
		{name: "all manifests", read: AllManifests, includeHistory: true, batchSizes: []int64{tblutils.RecordBatchSize, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counts := &manifestSummaryMetadata{Metadata: metadata, specReads: make(map[int]int)}
			tbl := table.New(table.Identifier{"db", "tbl"}, counts, location+"/metadata.json",
				func(context.Context) (iceio.IO, error) { return memFS, nil }, nil)
			counts.schemaReads = 0
			clear(counts.specReads)

			rr, err := tc.read(ctx, tbl)
			require.NoError(t, err)
			defer rr.Release()

			var batchSizes []int64
			manifestIndex := 0
			if tc.includeHistory {
				// The earlier snapshot contributes one reference before the current snapshot.
				manifestIndex = -1
			}
			expectedBounds := []string{"7", "west"}
			for rr.Next() {
				batch := rr.RecordBatch()
				batchSizes = append(batchSizes, batch.NumRows())
				specIDs := batch.Column(3).(*array.Int32)
				summaries := batch.Column(11).(*array.List)
				fields := summaries.ListValues().(*array.Struct)
				lower, upper := fields.Field(2).(*array.String), fields.Field(3).(*array.String)
				for row := range int(batch.NumRows()) {
					specIndex := max(manifestIndex, 0) % len(specs)
					require.EqualValues(t, specs[specIndex].ID(), specIDs.Value(row))
					start, end := summaries.ValueOffsets(row)
					require.EqualValues(t, 1, end-start)
					require.Equal(t, expectedBounds[specIndex], lower.Value(int(start)))
					require.Equal(t, expectedBounds[specIndex], upper.Value(int(start)))

					if tc.includeHistory {
						snapshotID := currentID
						if manifestIndex < 0 {
							snapshotID = firstID
						}
						require.Equal(t, snapshotID, batch.Column(12).(*array.Int64).Value(row))
					}
					manifestIndex++
				}
			}
			require.NoError(t, rr.Err())
			require.Equal(t, tc.batchSizes, batchSizes)
			for _, spec := range specs {
				assert.LessOrEqual(t, counts.specReads[spec.ID()], 1, "partition spec %d lookups", spec.ID())
			}
			assert.LessOrEqual(t, counts.schemaReads, 1, "current schema lookups")
		})
	}
}
