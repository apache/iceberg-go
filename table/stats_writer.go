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
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/puffin"
)

// ndvBlobProperty is the blob-metadata property key under which the estimated
// number of distinct values is recorded, matching Iceberg-Java.
const ndvBlobProperty = "ndv"

// WriteStatistics computes NDV Theta sketches for a snapshot, writes them to a
// Puffin statistics file, registers the file via SetStatistics, and commits.
// The updated table is returned.
//
// When snapshotID is 0 the current snapshot is used; a table without a
// snapshot is returned unchanged, as in Iceberg-Java's ComputeTableStats. When
// columns is empty all top-level primitive columns are analyzed (see
// ComputeNDVs); it is an error if none can be. Sketch blobs are
// zstd-compressed, as in Iceberg-Java.
//
// If registering or committing the statistics file fails, the file is removed
// on a best-effort basis. It is kept when the commit outcome is unknown, since
// the catalog may have accepted it; orphan-file cleanup can remove it later if
// it turns out to be unreferenced.
//
// Each call replaces the statistics file registered for the snapshot, so a
// narrower column list drops the other columns' blobs. The previously
// registered file is not deleted.
func (t Table) WriteStatistics(ctx context.Context, snapshotID int64, columns ...string) (*Table, error) {
	ndv, err := t.ComputeNDVs(ctx, snapshotID, columns...)
	if err != nil {
		return nil, err
	}
	if ndv.Snapshot == nil {
		return &t, nil
	}
	if len(ndv.Columns) == 0 {
		return nil, fmt.Errorf("%w: no columns found to compute statistics", iceberg.ErrInvalidArgument)
	}

	statsFile, wfs, err := t.writeStatisticsFile(ctx, ndv.Snapshot, ndv.Columns)
	if err != nil {
		return nil, err
	}

	tx := t.NewTransaction()
	if err := tx.SetStatistics(*statsFile); err != nil {
		_ = wfs.Remove(context.WithoutCancel(ctx), statsFile.StatisticsPath)

		return nil, fmt.Errorf("write statistics: %w", err)
	}

	updated, err := tx.Commit(ctx)
	if err != nil && updated == nil {
		// Only a definite failure means nothing references the file. After an
		// unknown-state failure the catalog may have accepted the commit. This
		// relies on doCommit wrapping every ambiguous failure in
		// commitStateUnknownError.
		if _, unknown := errors.AsType[*commitStateUnknownError](err); !unknown {
			_ = wfs.Remove(context.WithoutCancel(ctx), statsFile.StatisticsPath)
		}
	}

	return updated, err
}

// writeStatisticsFile assembles the sketches into a Puffin file, persists it via
// the table's FileIO, and returns the StatisticsFile describing it along with
// the FileIO it was written through.
func (t Table) writeStatisticsFile(ctx context.Context, snap *Snapshot, results map[int]NDVResult) (*StatisticsFile, icebergio.WriteFileIO, error) {
	fs, err := t.FS(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("write statistics: %w", err)
	}
	wfs, err := requireWriteFileIO(fs)
	if err != nil {
		return nil, nil, fmt.Errorf("write statistics: %w", err)
	}

	lp, err := t.LocationProvider()
	if err != nil {
		return nil, nil, fmt.Errorf("write statistics: %w", err)
	}
	path := lp.NewMetadataLocation(fmt.Sprintf("%d-%s.stats", snap.SnapshotID, uuid.New().String()))

	var buf bytes.Buffer
	w, err := puffin.NewWriter(&buf)
	if err != nil {
		return nil, nil, fmt.Errorf("write statistics: %w", err)
	}

	// Emit blobs in field-ID order for deterministic output.
	fieldIDs := make([]int, 0, len(results))
	for id := range results {
		fieldIDs = append(fieldIDs, id)
	}
	slices.Sort(fieldIDs)

	blobMeta := make([]BlobMetadata, 0, len(fieldIDs))
	for _, id := range fieldIDs {
		res := results[id]
		meta, err := w.AddBlob(puffin.BlobMetadataInput{
			Type:             puffin.BlobTypeDataSketchesTheta,
			SnapshotID:       snap.SnapshotID,
			SequenceNumber:   snap.SequenceNumber,
			Fields:           []int32{int32(id)},
			Properties:       map[string]string{ndvBlobProperty: strconv.FormatInt(res.NDV, 10)},
			CompressionCodec: puffin.CompressionCodecZstd,
		}, res.Sketch)
		if err != nil {
			return nil, nil, fmt.Errorf("write statistics: add blob for field %d: %w", id, err)
		}
		blobMeta = append(blobMeta, BlobMetadata{
			Type:           meta.Type,
			SnapshotID:     meta.SnapshotID,
			SequenceNumber: meta.SequenceNumber,
			Fields:         meta.Fields,
			Properties:     meta.Properties,
		})
	}

	if err := w.Finish(); err != nil {
		return nil, nil, fmt.Errorf("write statistics: finish puffin: %w", err)
	}

	if err := wfs.WriteFile(ctx, path, buf.Bytes()); err != nil {
		// A failed write may leave a partial file behind.
		_ = wfs.Remove(context.WithoutCancel(ctx), path)

		return nil, nil, fmt.Errorf("write statistics: write file: %w", err)
	}

	return &StatisticsFile{
		SnapshotID:            snap.SnapshotID,
		StatisticsPath:        path,
		FileSizeInBytes:       w.FileSizeInBytes(),
		FileFooterSizeInBytes: w.FileFooterSizeInBytes(),
		BlobMetadata:          blobMeta,
	}, wfs, nil
}
