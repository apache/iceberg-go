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
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// Embedding only IO hides the writer methods provided by LocalFS.
type readOnlyPositionDeleteIO struct{ iceio.IO }

func TestRewritePositionDeleteFilesCommit(t *testing.T) {
	tbl, cat := newConcurrentRewriteTestTable(t)
	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	a, b := tbl.Location()+"/data/a.parquet", tbl.Location()+"/data/b.parquet"
	writeParquetFile(t, a, schema, `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
	writeParquetFile(t, b, schema, `[{"id":3,"data":"c"}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{a, b}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	var deletes []iceberg.DataFile
	for i := range 2 {
		path := fmt.Sprintf("%s/data/delete-%d.parquet", tbl.Location(), i)
		// The second row is outside the file's referenced-data-file scope.
		writeParquetFile(t, path, table.PositionalDeleteArrowSchema, fmt.Sprintf(`[{"file_path":%q,"pos":0},{"file_path":%q,"pos":0}]`, a, b))
		builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 2, 128)
		require.NoError(t, err)
		deletes = append(deletes, builder.ReferencedDataFile(a).Build())
	}
	tx = tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(deletes...).Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	sequence := currentManifestEntry(t, tbl, deletes[0].FilePath()).DataSequenceNumber()
	require.ElementsMatch(t, []int64{2, 3}, scanIDs(t, tbl))

	// When all inputs exceed the configured budget, the action is a no-op
	// and must not require a filesystem that can create files.
	readOnlyFS := func(context.Context) (iceio.IO, error) {
		return readOnlyPositionDeleteIO{IO: iceio.LocalFS{}}, nil
	}
	readOnly := table.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), readOnlyFS, nil)
	noOp, err := readOnly.RewritePositionDeleteFiles(t.Context(), table.PositionDeleteRewriteOptions{
		MinInputFiles: 1, MaxInputBytes: 1,
	})
	require.NoError(t, err)
	require.Zero(t, noOp.RemovedDeleteFiles)
	require.Equal(t, tbl.Metadata(), noOp.Table.Metadata())

	result, err := tbl.RewritePositionDeleteFiles(t.Context(), table.PositionDeleteRewriteOptions{})
	require.NoError(t, err)
	updated := result.Table
	require.Equal(t, 2, result.RemovedDeleteFiles)
	require.Equal(t, 1, result.AddedDeleteFiles)
	require.Equal(t, int64(256), result.BytesBefore)
	require.Positive(t, result.BytesAfter)
	require.ElementsMatch(t, []int64{2, 3}, scanIDs(t, updated))
	tasks, err := updated.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	var replacement iceberg.DataFile
	for _, task := range tasks {
		if task.File.FilePath() == a {
			require.Len(t, task.DeleteFiles, 1)
			replacement = task.DeleteFiles[0]
		}
	}
	require.NotNil(t, replacement)
	require.Equal(t, sequence, currentManifestEntry(t, updated, replacement.FilePath()).DataSequenceNumber())
	require.Equal(t, int64(1), replacement.Count())

	// Only one delete file remains, so the default minimum of two prevents
	// a rewrite even if the table is exposed through read-only I/O.
	readOnly = table.New(updated.Identifier(), updated.Metadata(), updated.MetadataLocation(), readOnlyFS, nil)
	noOp, err = readOnly.RewritePositionDeleteFiles(t.Context(), table.PositionDeleteRewriteOptions{})
	require.NoError(t, err)
	require.Zero(t, noOp.RemovedDeleteFiles)
	require.Equal(t, updated.Metadata(), noOp.Table.Metadata())

	attemptsBefore := cat.attempts.Load()
	_, err = tbl.RewritePositionDeleteFiles(t.Context(), table.PositionDeleteRewriteOptions{})
	require.ErrorIs(t, err, table.ErrCommitFailed)
	require.Equal(t, attemptsBefore+1, cat.attempts.Load(),
		"the pinned planning snapshot must stop a stale delete rewrite without retrying")
}

func TestRewritePositionDeleteFilesDropsDanglingRowsFromUnscopedFiles(t *testing.T) {
	tbl, _ := newConcurrentRewriteTestTable(t)
	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	a := tbl.Location() + "/data/a.parquet"
	b := tbl.Location() + "/data/b.parquet"
	dangling := tbl.Location() + "/data/removed.parquet"
	writeParquetFile(t, a, schema, `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
	writeParquetFile(t, b, schema, `[{"id":3,"data":"c"},{"id":4,"data":"d"}]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{a, b}, nil, false))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)

	var deletes []iceberg.DataFile
	for i := range 2 {
		path := fmt.Sprintf("%s/data/unscoped-delete-%d.parquet", tbl.Location(), i)
		writeParquetFile(t, path, table.PositionalDeleteArrowSchema, fmt.Sprintf(
			`[{"file_path":%q,"pos":1},{"file_path":%q,"pos":0},{"file_path":%q,"pos":0}]`, a, b, dangling))
		builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec,
			iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 3, 128)
		require.NoError(t, err)
		deletes = append(deletes, builder.Build())
	}

	tx = tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(deletes...).Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{1, 4}, scanIDs(t, tbl))

	result, err := tbl.RewritePositionDeleteFiles(t.Context(), table.PositionDeleteRewriteOptions{})
	require.NoError(t, err)
	updated := result.Table
	require.Equal(t, 2, result.RemovedDeleteFiles)
	require.Equal(t, 1, result.AddedDeleteFiles)
	require.ElementsMatch(t, []int64{1, 4}, scanIDs(t, updated))

	tasks, err := updated.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	var replacement iceberg.DataFile
	for _, task := range tasks {
		require.Len(t, task.DeleteFiles, 1)
		if replacement == nil {
			replacement = task.DeleteFiles[0]
		}
		require.Equal(t, replacement.FilePath(), task.DeleteFiles[0].FilePath())
	}
	require.Nil(t, replacement.ReferencedDataFile())
	require.Equal(t, int64(2), replacement.Count(), "drop dangling and duplicate delete positions")

	again, err := updated.RewritePositionDeleteFiles(t.Context(), table.PositionDeleteRewriteOptions{})
	require.NoError(t, err)
	require.Zero(t, again.RemovedDeleteFiles)
	require.Equal(t, updated.Metadata(), again.Table.Metadata())
}

func TestRewritePositionDeleteFilesAcrossSequences(t *testing.T) {
	ctx := t.Context()
	tbl, _ := newConcurrentRewriteTestTable(t)
	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)
	a, b := tbl.Location()+"/data/a.parquet", tbl.Location()+"/data/b.parquet"
	writeParquetFile(t, a, schema, `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
	writeParquetFile(t, b, schema, `[{"id":3,"data":"c"},{"id":4,"data":"d"}]`)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(ctx, []string{a}, nil, false))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	// The first delete predates file b. Its row targeting b must not
	// become applicable after the rewrite raises the replacement sequence.
	olderPath := tbl.Location() + "/data/older-delete.parquet"
	writeParquetFile(t, olderPath, table.PositionalDeleteArrowSchema, fmt.Sprintf(
		`[{"file_path":%q,"pos":0},{"file_path":%q,"pos":0}]`, a, b))
	olderBuilder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec,
		iceberg.EntryContentPosDeletes, olderPath, iceberg.ParquetFile, nil, nil, nil, 2, 128)
	require.NoError(t, err)
	tx = tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(olderBuilder.Build()).Commit(ctx))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	tx = tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(ctx, []string{b}, nil, false))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	newerPath := tbl.Location() + "/data/newer-delete.parquet"
	writeParquetFile(t, newerPath, table.PositionalDeleteArrowSchema,
		fmt.Sprintf(`[{"file_path":%q,"pos":1}]`, a))
	newerBuilder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec,
		iceberg.EntryContentPosDeletes, newerPath, iceberg.ParquetFile, nil, nil, nil, 1, 128)
	require.NoError(t, err)
	newer := newerBuilder.Build()
	tx = tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(newer).Commit(ctx))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	maxSourceSequence := currentManifestEntry(t, tbl, newer.FilePath()).DataSequenceNumber()
	require.ElementsMatch(t, []int64{3, 4}, scanIDs(t, tbl))

	result, err := tbl.RewritePositionDeleteFiles(ctx, table.PositionDeleteRewriteOptions{})
	require.NoError(t, err)
	updated := result.Table
	require.Equal(t, 2, result.RemovedDeleteFiles, "delete files from separate commits should compact")
	require.Equal(t, 1, result.AddedDeleteFiles)
	require.ElementsMatch(t, []int64{3, 4}, scanIDs(t, updated))

	tasks, err := updated.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	var replacement iceberg.DataFile
	for _, task := range tasks {
		if task.File.FilePath() == a {
			require.Len(t, task.DeleteFiles, 1)
			replacement = task.DeleteFiles[0]
		}
	}
	require.NotNil(t, replacement)
	require.Equal(t, maxSourceSequence,
		currentManifestEntry(t, updated, replacement.FilePath()).DataSequenceNumber())
	require.Equal(t, int64(2), replacement.Count(),
		"stale positions must not gain applicability from the replacement sequence")
}

func TestRewritePositionDeleteFilesPreservesPathScopedDeletesOnOldSpec(t *testing.T) {
	ctx := t.Context()
	tbl, _ := newConcurrentRewriteTestTable(t)
	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/old-spec.parquet"
	writeParquetFile(t, dataPath, schema, `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFilesByPath(ctx, []string{dataPath}, nil, false))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	// The data and path-scoped deletes keep using the old unpartitioned spec
	// after the table's default spec evolves.
	tx = tbl.NewTransaction()
	require.NoError(t, tx.UpdateSpec(false).
		AddField("id", iceberg.IdentityTransform{}, "id_identity").Commit())
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)
	var deletes []iceberg.DataFile
	for i := range 2 {
		path := fmt.Sprintf("%s/data/cross-spec-delete-%d.parquet", tbl.Location(), i)
		writeParquetFile(t, path, table.PositionalDeleteArrowSchema,
			fmt.Sprintf(`[{"file_path":%q,"pos":0}]`, dataPath))
		builder, buildErr := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec,
			iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 1, 128)
		require.NoError(t, buildErr)
		deletes = append(deletes, builder.ReferencedDataFile(dataPath).Build())
	}
	tx = tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(deletes...).Commit(ctx))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{2}, scanIDs(t, tbl))

	// Combining these sources can lose their path-based scope because the
	// output may be partition-scoped. Keep the original files instead.
	result, err := tbl.RewritePositionDeleteFiles(ctx, table.PositionDeleteRewriteOptions{})
	require.NoError(t, err)
	require.Zero(t, result.RemovedDeleteFiles)
	require.Zero(t, result.AddedDeleteFiles)
	require.Equal(t, tbl.Metadata(), result.Table.Metadata())
	require.ElementsMatch(t, []int64{2}, scanIDs(t, result.Table))
}

func TestRewritePositionDeleteFilesStagesOnTargetBranch(t *testing.T) {
	ctx := t.Context()
	tbl, cat := newConcurrentRewriteTestTable(t)
	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	dataPath := tbl.Location() + "/data/branch-data.parquet"
	writeParquetFile(t, dataPath, schema, "[{\"id\":1,\"data\":\"a\"},{\"id\":2,\"data\":\"b\"}]")
	txn := tbl.NewTransaction()
	require.NoError(t, txn.AddDataFilesByPath(ctx, []string{dataPath}, nil, false))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	var deletes []iceberg.DataFile
	for i := range 2 {
		path := fmt.Sprintf("%s/data/branch-delete-%d.parquet", tbl.Location(), i)
		writeParquetFile(t, path, table.PositionalDeleteArrowSchema,
			fmt.Sprintf("[{\"file_path\":%q,\"pos\":0}]", dataPath))
		builder, buildErr := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec,
			iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 1, 128)
		require.NoError(t, buildErr)
		deletes = append(deletes, builder.Build())
	}
	txn, err = tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)
	require.NoError(t, txn.NewRowDelta(nil).AddDeletes(deletes...).Commit(ctx))
	tbl, err = txn.Commit(ctx)
	require.NoError(t, err)

	require.ElementsMatch(t, []int64{1, 2}, idsOnRef(t, tbl, table.MainBranch))
	require.ElementsMatch(t, []int64{2}, idsOnRef(t, tbl, "feature"))

	txn, err = tbl.NewTransactionOnBranch("feature")
	require.NoError(t, err)
	commitsBefore := cat.attempts.Load()
	result, err := txn.RewritePositionDeleteFiles(ctx, table.PositionDeleteRewriteOptions{})
	require.NoError(t, err)
	require.Nil(t, result.Table, "transaction rewrite must not commit itself")
	require.Equal(t, 2, result.RemovedDeleteFiles)
	require.Equal(t, 1, result.AddedDeleteFiles)
	require.Equal(t, int64(256), result.BytesBefore)
	require.Positive(t, result.BytesAfter)
	require.Equal(t, commitsBefore, cat.attempts.Load(), "staging must not contact the catalog")

	require.NoError(t, txn.SetProperties(iceberg.Properties{"test.position-delete-rewrite": "staged"}))
	updated, err := txn.Commit(ctx)
	require.NoError(t, err)
	require.Equal(t, commitsBefore+1, cat.attempts.Load())
	require.Equal(t, "staged", updated.Properties()["test.position-delete-rewrite"])
	require.ElementsMatch(t, []int64{1, 2}, idsOnRef(t, updated, table.MainBranch))
	require.ElementsMatch(t, []int64{2}, idsOnRef(t, updated, "feature"))
}

// TestRewritePositionDeleteFilesForcesParquetOutput pins that the rewrite
// writes Parquet position deletes whatever the table's write format
// properties say: the action forces the format of its own writer, so tables
// configured with delete=orc or data=orc still rewrite successfully and keep
// the same surviving rows.
func TestRewritePositionDeleteFilesForcesParquetOutput(t *testing.T) {
	for _, tc := range []struct {
		name  string
		props iceberg.Properties
	}{
		{"delete-format-orc", iceberg.Properties{table.WriteDeleteFormatDefaultKey: "orc"}},
		{"data-format-orc", iceberg.Properties{table.WriteFormatDefaultKey: "orc"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			tbl, _ := newConcurrentRewriteTestTable(t)
			schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
			require.NoError(t, err)
			a, b := tbl.Location()+"/data/a.parquet", tbl.Location()+"/data/b.parquet"
			writeParquetFile(t, a, schema, `[{"id":1,"data":"a"},{"id":2,"data":"b"}]`)
			writeParquetFile(t, b, schema, `[{"id":3,"data":"c"},{"id":4,"data":"d"}]`)

			tx := tbl.NewTransaction()
			require.NoError(t, tx.AddDataFilesByPath(ctx, []string{a, b}, nil, false))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)

			// Two delete files, each removing one row, meet the default
			// minimum of two input files.
			var deletes []iceberg.DataFile
			for i, target := range []struct {
				path string
				pos  int
			}{{a, 0}, {b, 1}} {
				path := fmt.Sprintf("%s/data/delete-%d.parquet", tbl.Location(), i)
				writeParquetFile(t, path, table.PositionalDeleteArrowSchema,
					fmt.Sprintf(`[{"file_path":%q,"pos":%d}]`, target.path, target.pos))
				builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec,
					iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, nil, nil, nil, 1, 128)
				require.NoError(t, err)
				deletes = append(deletes, builder.Build())
			}
			tx = tbl.NewTransaction()
			require.NoError(t, tx.NewRowDelta(nil).AddDeletes(deletes...).Commit(ctx))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)
			require.ElementsMatch(t, []int64{2, 3}, scanIDs(t, tbl))

			// The write format properties decide what new writes produce;
			// committed delete files stay as they are.
			tx = tbl.NewTransaction()
			require.NoError(t, tx.SetProperties(tc.props))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)

			result, err := tbl.RewritePositionDeleteFiles(ctx, table.PositionDeleteRewriteOptions{})
			require.NoError(t, err)
			updated := result.Table
			require.Equal(t, 2, result.RemovedDeleteFiles)
			require.Equal(t, 1, result.AddedDeleteFiles)
			require.ElementsMatch(t, []int64{2, 3}, scanIDs(t, updated))

			tasks, err := updated.Scan().PlanFiles(ctx)
			require.NoError(t, err)
			var replacement iceberg.DataFile
			for _, task := range tasks {
				if task.File.FilePath() == a {
					require.Len(t, task.DeleteFiles, 1)
					replacement = task.DeleteFiles[0]
				}
			}
			require.NotNil(t, replacement)
			require.Equal(t, iceberg.ParquetFile, replacement.FileFormat())
		})
	}
}
