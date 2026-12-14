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
	"context"
	"fmt"
	"iter"
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	tblutils "github.com/apache/iceberg-go/table/internal"
)

// AllManifests returns every manifest referenced by every snapshot currently
// tracked by the table. A manifest referenced by multiple snapshots produces
// one row per reference, identified by reference_snapshot_id.
// Results are streamed in bounded record batches while each snapshot's
// manifest list is traversed.
func AllManifests(ctx context.Context, tbl *table.Table, opts ...Option) (array.RecordReader, error) {
	return newInspector(tbl, opts...).allManifests(ctx)
}

func (i inspector) allManifests(ctx context.Context) (array.RecordReader, error) {
	arrowSchema, err := table.SchemaToArrowSchema(AllManifestsSchema(), nil, true, false)
	if err != nil {
		return nil, fmt.Errorf("inspect all manifests: build arrow schema: %w", err)
	}

	snapshots := i.tbl.Metadata().Snapshots()
	var readSnapshotManifests func(table.Snapshot) (iter.Seq[iceberg.ManifestFile], error)
	if len(snapshots) > 0 {
		provider := i.tbl.ManifestProvider()
		readSnapshotManifests = func(snapshot table.Snapshot) (iter.Seq[iceberg.ManifestFile], error) {
			return provider.Manifests(ctx, snapshot)
		}
	}

	return array.ReaderFromIter(arrowSchema, func(yield func(arrow.RecordBatch, error) bool) {
		bldr := array.NewRecordBuilder(i.alloc, arrowSchema)
		defer bldr.Release()

		summaryFields := manifestSummaryFieldCache{metadata: i.tbl.Metadata()}
		rows := 0
		emitted := false
		chunk := make([]iceberg.ManifestFile, 0, tblutils.RecordBatchSize)
		emit := func() bool {
			if rows == 0 {
				return true
			}

			batch := bldr.NewRecordBatch()
			rows = 0
			emitted = true

			return yield(batch, nil)
		}
		emitEmpty := func() {
			batch := bldr.NewRecordBatch()
			emitted = true
			_ = yield(batch, nil)
		}
		yieldError := func(err error) {
			_ = yield(nil, err)
		}

		for _, snapshot := range snapshots {
			if err := ctx.Err(); err != nil {
				yieldError(err)

				return
			}

			manifests, err := readSnapshotManifests(snapshot)
			if err != nil {
				yieldError(fmt.Errorf("inspect all manifests: read snapshot %d manifests: %w",
					snapshot.SnapshotID, err))

				return
			}

			// Gather manifests into a reused chunk so each record batch is
			// filled to RecordBatchSize across snapshot boundaries.
			referenceSnapshotID := snapshot.SnapshotID
			appendChunk := func() bool {
				if err := appendManifestRows(ctx, bldr, slices.Values(chunk), &referenceSnapshotID, &summaryFields); err != nil {
					yieldError(fmt.Errorf("inspect all manifests: snapshot %d: %w", snapshot.SnapshotID, err))

					return false
				}
				rows += len(chunk)
				chunk = chunk[:0]

				return true
			}
			for manifest := range manifests {
				chunk = append(chunk, manifest)
				if rows+len(chunk) < tblutils.RecordBatchSize {
					continue
				}
				if !appendChunk() || !emit() {
					return
				}
			}
			if len(chunk) > 0 && !appendChunk() {
				return
			}
		}

		if rows > 0 {
			_ = emit()
		} else if !emitted {
			emitEmpty()
		}
	}), nil
}

// AllManifestsSchema returns the schema of the all_manifests metadata table.
func AllManifestsSchema() *iceberg.Schema {
	fields := ManifestsSchema().Fields()
	fields = append(fields,
		iceberg.NestedField{
			ID: 18, Name: "reference_snapshot_id", Type: iceberg.PrimitiveTypes.Int64, Required: true,
		},
		iceberg.NestedField{
			ID: 19, Name: "key_metadata", Type: iceberg.PrimitiveTypes.Binary, Required: false,
		},
	)

	return iceberg.NewSchema(0, fields...)
}
