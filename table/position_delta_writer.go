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
	"fmt"
	"iter"
	"slices"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
)

// PositionDeltaWriter writes data files for the position-delta MoR pattern,
// distinguishing reinserted rows (survivors of a position-delta rewrite that
// preserve their original _row_id) from fresh inserts (rows that get a new
// _row_id synthesized at read time).
//
// Scope: this writer produces *data files only*. The position-delete entries
// that pair with reinserts (and that turn an UPDATE into delete-old + reinsert)
// are not emitted here — the engine driver is responsible for composing this
// writer with a position-delete writer and committing both via a RowDelta-style
// snapshot. The data files carry lineage for reinserted rows and leave it
// unassigned for fresh inserts.
//
// Reinsert treats rows as modified and assigns the new snapshot's sequence
// number. Use ReinsertUnchanged for rows that move to a new file without being
// modified. Insert also assigns the new snapshot's sequence number.
//
// Memory model: Reinsert and Insert retain each batch and accumulate them in
// memory until [PositionDeltaWriter.Close] flushes everything to Parquet in a
// single WriteRecords pass. Peak memory therefore scales with the total Arrow
// payload of all staged batches, which is appropriate for engine-driver UPDATE
// flows but not for full-partition compaction. A streaming variant that takes
// the iterator at construction time is left for the position-delete writer PR.
//
// Usage:
//
//	w, err := table.NewPositionDeltaWriter(tbl)
//	w.Reinsert(updatedBatch)          // preserves _row_id; assigns the new sequence
//	w.ReinsertUnchanged(survivorBatch) // preserves _row_id and the original sequence
//	w.Insert(freshBatch)       // batch without _row_id (writer appends nulls)
//	dataFiles, err := w.Close(ctx)
type PositionDeltaWriter struct {
	tbl       *Table
	writeUUID uuid.UUID
	// userOpts are caller-supplied [WriteRecordOption]s threaded through to
	// the underlying [WriteRecords] call. WithWriteUUID and
	// WithPreserveRowLineage are owned by this writer and are appended after
	// userOpts so they take precedence.
	userOpts []WriteRecordOption

	// reinsertBatches hold records with explicit _row_id values (preserving lineage).
	reinsertBatches []arrow.RecordBatch
	// unchangedBatches hold rows whose row ID and update sequence are preserved.
	unchangedBatches []arrow.RecordBatch
	// insertBatches hold fresh records without lineage.
	insertBatches []arrow.RecordBatch

	closed bool
}

// NewPositionDeltaWriter creates a writer for the position-delta MoR update
// pattern on the given table. The table must be format version 3 or higher.
//
// Caller-supplied opts are forwarded to the underlying [WriteRecords] call at
// [PositionDeltaWriter.Close]. WithWriteUUID and WithPreserveRowLineage are
// reserved by this writer and will override any caller-supplied values for
// those two options; everything else (target file size, worker count,
// clustered write) flows through.
func NewPositionDeltaWriter(tbl *Table, opts ...WriteRecordOption) (*PositionDeltaWriter, error) {
	if tbl == nil {
		return nil, fmt.Errorf("%w: table is nil", iceberg.ErrInvalidArgument)
	}

	if tbl.metadata.FormatVersion() < 3 {
		return nil, fmt.Errorf("%w: PositionDeltaWriter requires format version >= 3, got %d",
			iceberg.ErrInvalidArgument, tbl.metadata.FormatVersion())
	}

	return &PositionDeltaWriter{
		tbl:       tbl,
		writeUUID: uuid.New(),
		userOpts:  opts,
	}, nil
}

// Reinsert adds rows that preserve their original _row_id and are treated as
// modified. The batch MUST contain a _row_id column (field name "_row_id")
// with non-null int64 values. Any _last_updated_sequence_number column in the
// batch is ignored, so the new snapshot's sequence number is assigned. Use
// [PositionDeltaWriter.ReinsertUnchanged] for rows moved without modification.
//
// Per the Iceberg spec, only position-delete rewrites and CoW can preserve
// lineage. Equality deletes cannot preserve lineage because the engine writes
// without reading old identity.
func (w *PositionDeltaWriter) Reinsert(batch arrow.RecordBatch) error {
	return w.reinsert(batch, false)
}

// ReinsertUnchanged adds rows moved to a new data file without modification.
// The batch MUST contain non-null int64 _row_id and
// _last_updated_sequence_number columns. Both values are preserved, as
// required by the Iceberg spec's Row lineage assignment rules.
func (w *PositionDeltaWriter) ReinsertUnchanged(batch arrow.RecordBatch) error {
	return w.reinsert(batch, true)
}

func (w *PositionDeltaWriter) reinsert(batch arrow.RecordBatch, unchanged bool) error {
	if w.closed {
		return fmt.Errorf("%w: writer is already closed", ErrInvalidOperation)
	}

	rowIDIndex, found, err := lineageColumnIndex(batch.Schema(), iceberg.RowIDColumnName)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: Reinsert batch must contain %s column",
			iceberg.ErrInvalidArgument, iceberg.RowIDColumnName)
	}

	col := batch.Column(rowIDIndex)
	if col.NullN() > 0 {
		return fmt.Errorf("%w: Reinsert batch %s column must not contain null values",
			iceberg.ErrInvalidArgument, iceberg.RowIDColumnName)
	}

	seqIndex, seqFound, err := lineageColumnIndex(batch.Schema(), iceberg.LastUpdatedSequenceNumberColumnName)
	if err != nil {
		return err
	}
	if unchanged {
		if !seqFound {
			return fmt.Errorf("%w: ReinsertUnchanged batch must contain %s column",
				iceberg.ErrInvalidArgument, iceberg.LastUpdatedSequenceNumberColumnName)
		}
		if batch.Column(seqIndex).NullN() > 0 {
			return fmt.Errorf("%w: ReinsertUnchanged batch %s column must not contain null values",
				iceberg.ErrInvalidArgument, iceberg.LastUpdatedSequenceNumberColumnName)
		}
	}

	batch.Retain()
	if unchanged {
		w.unchangedBatches = append(w.unchangedBatches, batch)
	} else {
		w.reinsertBatches = append(w.reinsertBatches, batch)
	}

	return nil
}

// Insert adds fresh rows that get a new _row_id and update sequence at read
// time. If lineage columns are present, all their values must be null.
func (w *PositionDeltaWriter) Insert(batch arrow.RecordBatch) error {
	if w.closed {
		return fmt.Errorf("%w: writer is already closed", ErrInvalidOperation)
	}

	rowIDIndex, found, err := lineageColumnIndex(batch.Schema(), iceberg.RowIDColumnName)
	if err != nil {
		return err
	}
	if found {
		if batch.Column(rowIDIndex).NullN() != int(batch.NumRows()) {
			return fmt.Errorf("%w: Insert batch %s column must be all null (use Reinsert for preserved IDs)",
				iceberg.ErrInvalidArgument, iceberg.RowIDColumnName)
		}
	}
	seqIndex, found, err := lineageColumnIndex(batch.Schema(), iceberg.LastUpdatedSequenceNumberColumnName)
	if err != nil {
		return err
	}
	if found && batch.Column(seqIndex).NullN() != int(batch.NumRows()) {
		return fmt.Errorf("%w: Insert batch %s column must be all null (use Reinsert for existing rows)",
			iceberg.ErrInvalidArgument, iceberg.LastUpdatedSequenceNumberColumnName)
	}

	batch.Retain()
	w.insertBatches = append(w.insertBatches, batch)

	return nil
}

// Close finalizes the writer and returns the data files produced. The returned
// files contain both reinserted and fresh rows, with the _row_id column written
// explicitly for reinserted rows (non-null) and left null for fresh inserts.
//
// The caller is responsible for adding these files to a snapshot (typically via
// a Transaction's snapshot producer) along with any position-delete entries
// that pair with the reinserts.
func (w *PositionDeltaWriter) Close(ctx context.Context) ([]iceberg.DataFile, error) {
	if w.closed {
		return nil, fmt.Errorf("%w: writer is already closed", ErrInvalidOperation)
	}
	w.closed = true

	defer func() {
		for _, b := range w.reinsertBatches {
			b.Release()
		}
		for _, b := range w.unchangedBatches {
			b.Release()
		}
		for _, b := range w.insertBatches {
			b.Release()
		}
	}()

	if len(w.reinsertBatches) == 0 && len(w.unchangedBatches) == 0 && len(w.insertBatches) == 0 {
		return nil, nil
	}

	fileSchema := iceberg.SchemaWithRowLineage(w.tbl.Schema())
	arrowSc, err := SchemaToArrowSchemaWithOptions(fileSchema, ArrowSchemaOptions{
		IncludeFieldIDs: true,
		TableProperties: w.tbl.Metadata().Properties(),
	})
	if err != nil {
		return nil, fmt.Errorf("PositionDeltaWriter: build arrow schema: %w", err)
	}

	writeOpts := append(append([]WriteRecordOption{}, w.userOpts...),
		WithPreserveRowLineage(fileSchema),
		WithWriteUUID(w.writeUUID),
	)

	records := w.buildUnifiedIterator()

	var result []iceberg.DataFile
	for df, err := range WriteRecords(ctx, w.tbl, arrowSc, records, writeOpts...) {
		if err != nil {
			return nil, fmt.Errorf("PositionDeltaWriter: write records: %w", err)
		}
		result = append(result, df)
	}

	return result, nil
}

// buildUnifiedIterator assigns the new update sequence to modified reinserted
// rows, preserves lineage for unchanged rows, and adds null lineage to inserts.
// WriteRecords owns the yielded references, including when it stops early.
func (w *PositionDeltaWriter) buildUnifiedIterator() iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		alloc := memory.NewGoAllocator()

		for _, batch := range w.reinsertBatches {
			enriched, err := nullLastUpdatedSequenceNumber(alloc, batch)
			if err != nil {
				yield(nil, err)

				return
			}
			if !yield(enriched, nil) {
				return
			}
		}

		for _, batch := range w.unchangedBatches {
			batch.Retain()
			if !yield(batch, nil) {
				return
			}
		}

		for _, batch := range w.insertBatches {
			enriched, err := appendNullLineageColumns(alloc, batch)
			if err != nil {
				yield(nil, err)

				return
			}
			if !yield(enriched, nil) {
				return
			}
		}
	}
}

// nullLastUpdatedSequenceNumber replaces a batch's update sequence with nulls.
func nullLastUpdatedSequenceNumber(alloc memory.Allocator, batch arrow.RecordBatch) (arrow.RecordBatch, error) {
	seqIndex, found, err := lineageColumnIndex(batch.Schema(), iceberg.LastUpdatedSequenceNumberColumnName)
	if err != nil {
		return nil, err
	}
	if !found {
		return appendNullLineageColumns(alloc, batch)
	}

	bldr := array.NewInt64Builder(alloc)
	defer bldr.Release()
	bldr.AppendNulls(int(batch.NumRows()))
	nullCol := bldr.NewArray()
	defer nullCol.Release()

	cols := slices.Clone(batch.Columns())
	cols[seqIndex] = nullCol

	return array.NewRecordBatch(batch.Schema(), cols, batch.NumRows()), nil
}

// appendNullLineageColumns returns a retained batch with both lineage columns.
func appendNullLineageColumns(alloc memory.Allocator, batch arrow.RecordBatch) (arrow.RecordBatch, error) {
	var missing []arrow.Field
	for _, column := range []struct {
		name string
		id   int
	}{
		{iceberg.RowIDColumnName, iceberg.RowIDFieldID},
		{iceberg.LastUpdatedSequenceNumberColumnName, iceberg.LastUpdatedSequenceNumberFieldID},
	} {
		_, found, err := lineageColumnIndex(batch.Schema(), column.name)
		if err != nil {
			return nil, err
		}
		if !found {
			missing = append(missing, arrow.Field{
				Name: column.name, Type: arrow.PrimitiveTypes.Int64, Nullable: true,
				Metadata: arrow.MetadataFrom(map[string]string{ArrowParquetFieldIDKey: strconv.Itoa(column.id)}),
			})
		}
	}
	if len(missing) == 0 {
		batch.Retain()

		return batch, nil
	}

	bldr := array.NewInt64Builder(alloc)
	defer bldr.Release()
	bldr.AppendNulls(int(batch.NumRows()))
	nullCol := bldr.NewArray()
	defer nullCol.Release()

	// Appending must not mutate the source batch's slices.
	fields := append(slices.Clip(batch.Schema().Fields()), missing...)
	cols := slices.Clone(batch.Columns())
	for range missing {
		cols = append(cols, nullCol)
	}
	metadata := batch.Schema().Metadata()

	return array.NewRecordBatch(arrow.NewSchema(fields, &metadata), cols, batch.NumRows()), nil
}

func lineageColumnIndex(schema *arrow.Schema, name string) (int, bool, error) {
	indices := schema.FieldIndices(name)
	switch len(indices) {
	case 0:
		return 0, false, nil
	case 1:
		if !arrow.TypeEqual(schema.Field(indices[0]).Type, arrow.PrimitiveTypes.Int64) {
			return 0, false, fmt.Errorf("%w: %s column must be int64", iceberg.ErrInvalidArgument, name)
		}

		return indices[0], true, nil
	default:
		return 0, false, fmt.Errorf("%w: batch contains multiple %s columns", iceberg.ErrInvalidArgument, name)
	}
}
