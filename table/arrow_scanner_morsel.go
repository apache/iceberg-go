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
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/compute/exprs"
	"github.com/apache/iceberg-go"
	iceinternal "github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/table/dv"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"github.com/apache/iceberg-go/table/internal/substrait"
)

func anyParquetTask(tasks []FileScanTask) bool {
	for _, t := range tasks {
		if t.File != nil && t.File.FileFormat() == iceberg.ParquetFile {
			return true
		}
	}

	return false
}

func (as *arrowScan) buildParquetRowGroupTester(
	task FileScanTask,
	fileSchema *iceberg.Schema,
	pruningFilter iceberg.BooleanExpression,
	rdr tblutils.FileReader,
	plans *compiledFileFilterPlans,
) (*tblutils.ParquetRowGroupTester, error) {
	var tester *tblutils.ParquetRowGroupTester
	if plans != nil && plans.pruning != nil {
		tester = &tblutils.ParquetRowGroupTester{
			StatsFn:         plans.pruning.statsEvaluator(),
			StatsFieldIDs:   plans.pruning.statsFieldIDs,
			BloomPreds:      plans.pruning.bloomPreds,
			DictionaryPreds: plans.pruning.dictionaryPreds,
		}
	} else {
		logicalSchema := as.logicalFilterSchema(as.projectedSchema)

		hasMissingDefault, err := pruningFilterHasMissingInitialDefault(
			pruningFilter, logicalSchema, fileSchema)
		if err != nil {
			return nil, err
		}
		if hasMissingDefault {
			// TranslateColumnNames treats fields missing from the physical file
			// as null, which is unsafe when an added field has a non-null initial-default.
			pruningFilter = iceberg.AlwaysTrue{}
		}

		pruningFilter, err = stripExtractPredicates(pruningFilter)
		if err != nil {
			return nil, err
		}

		filePruningFilter, err := iceberg.TranslateColumnNamesForPruning(pruningFilter, fileSchema)
		if err != nil {
			return nil, err
		}

		filePruningFilter, err = iceberg.BindExpr(fileSchema, filePruningFilter, as.caseSensitive)
		if err != nil {
			return nil, err
		}
		statsFieldIDs, err := iceberg.ExtractFieldIDs(filePruningFilter)
		if err != nil {
			return nil, err
		}

		statsFn, err := newParquetRowGroupStatsEvaluator(fileSchema, filePruningFilter, false)
		if err != nil {
			return nil, err
		}

		bloomPreds, err := newBloomFilterPredicates(filePruningFilter)
		if err != nil {
			return nil, err
		}

		dictionaryPreds, err := newDictionaryPredicates(filePruningFilter)
		if err != nil {
			return nil, err
		}

		tester = &tblutils.ParquetRowGroupTester{
			StatsFn:         statsFn,
			StatsFieldIDs:   statsFieldIDs,
			BloomPreds:      bloomPreds,
			DictionaryPreds: dictionaryPreds,
		}
	}

	// Leave byte range unset on complete tasks so malformed or legacy
	// row-group offsets cannot drop data.
	if task.Start != 0 ||
		(task.Length != 0 && task.Length != task.File.FileSizeBytes()) {
		tester.RangeSet = true
		tester.Start, tester.Length = adjustParquetTaskRange(task, rdr.SourceFileSize())
		tester.PlanningSplitOffsets = iceinternal.BorrowedDataFileSplitOffsets(task.File)
	}

	return tester, nil
}

type morselWorkKind uint8

const (
	morselWorkDone morselWorkKind = iota
	morselWorkTask
	morselWorkRowGroup
)

type morselWork struct {
	kind     morselWorkKind
	task     tblutils.Enumerated[FileScanTask]
	prepared *preparedParquetTask
	rg       tblutils.SelectedRowGroup
}

type preparedParquetTask struct {
	pipeline   *preparedTaskPipeline
	colIndices []int
	selected   []tblutils.SelectedRowGroup
	// nextRG is guarded by morselScheduler.mu.
	nextRG int
}

type morselScheduler struct {
	mu          sync.Mutex
	tasks       []FileScanTask
	nextTask    int
	preparing   int
	activeFiles []*preparedParquetTask
	wake        chan struct{}
}

func newMorselScheduler(tasks []FileScanTask) *morselScheduler {
	return &morselScheduler{
		tasks: tasks,
		wake:  make(chan struct{}),
	}
}

func (s *morselScheduler) broadcastLocked() {
	close(s.wake)
	s.wake = make(chan struct{})
}

func (s *morselScheduler) nextWork(ctx context.Context) morselWork {
	for {
		if ctx.Err() != nil {
			return morselWork{kind: morselWorkDone}
		}

		s.mu.Lock()
		if len(s.activeFiles) > 0 {
			pf := s.activeFiles[0]
			rg := pf.selected[pf.nextRG]
			pf.nextRG++
			if pf.nextRG >= len(pf.selected) {
				s.activeFiles[0] = nil
				s.activeFiles = s.activeFiles[1:]
				if len(s.activeFiles) == 0 {
					s.activeFiles = nil
				}
			}
			s.mu.Unlock()

			return morselWork{kind: morselWorkRowGroup, prepared: pf, rg: rg}
		}

		if s.nextTask < len(s.tasks) {
			idx := s.nextTask
			s.nextTask++
			t := s.tasks[idx]
			if t.File != nil && t.File.FileFormat() == iceberg.ParquetFile {
				s.preparing++
			}
			s.mu.Unlock()

			return morselWork{
				kind: morselWorkTask,
				task: tblutils.Enumerated[FileScanTask]{
					Value: t,
					Index: idx,
					Last:  idx == len(s.tasks)-1,
				},
			}
		}

		if s.preparing == 0 {
			s.mu.Unlock()

			return morselWork{kind: morselWorkDone}
		}

		wake := s.wake
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return morselWork{kind: morselWorkDone}
		case <-wake:
		}
	}
}

func (s *morselScheduler) finishPrepare(pf *preparedParquetTask) {
	s.mu.Lock()
	s.preparing--
	if pf != nil && pf.nextRG < len(pf.selected) {
		s.activeFiles = append(s.activeFiles, pf)
	}
	s.broadcastLocked()
	s.mu.Unlock()
}

func (as *arrowScan) openParquetMorselReader(
	ctx context.Context,
	file iceberg.DataFile,
	invariants *arrowScanInvariants,
) (tblutils.RowGroupFileReader, error) {
	rdr, err := as.openFileReaderWithDictionaries(ctx, file, invariants)
	if err != nil {
		return nil, err
	}

	rgRdr, ok := rdr.(tblutils.RowGroupFileReader)
	if !ok {
		_ = rdr.Close()

		return nil, fmt.Errorf("%w: parquet reader does not support row-group selection", iceberg.ErrNotImplemented)
	}

	return rgRdr, nil
}

func (as *arrowScan) prepareParquetTask(
	ctx context.Context,
	task tblutils.Enumerated[FileScanTask],
	positionalDeleteBitmap *dv.RoaringPositionBitmap,
	dvBitmap *dv.RoaringPositionBitmap,
	eqDeleteSets []*equalityDeleteSet,
	invariants *arrowScanInvariants,
) (pf *preparedParquetTask, rgRdr tblutils.RowGroupFileReader, err error) {
	rowFilter, err := as.rowFilterForTask(task.Value)
	if err != nil {
		return nil, nil, err
	}

	iceSchema, colIndices, rdr, err := as.prepareToRead(ctx, task.Value.File, invariants, eqDeleteSets)
	if err != nil {
		return nil, nil, err
	}

	keepReader := false
	defer func() {
		if !keepReader {
			iceinternal.CheckedClose(rdr, &err)
		}
	}()

	rgRdr, ok := rdr.(tblutils.RowGroupFileReader)
	if !ok {
		return nil, nil, fmt.Errorf("%w: parquet reader does not support row-group selection", iceberg.ErrNotImplemented)
	}

	prep, err := as.prepareTaskPipeline(task, iceSchema, colIndices, rdr, rowFilter,
		positionalDeleteBitmap, dvBitmap, eqDeleteSets, eqDeleteSets, invariants)
	if err != nil {
		return nil, nil, err
	}
	if prep.dropFile {
		return nil, nil, nil
	}

	pruningFilter := prep.rowFilter
	if prep.pruningFilter != nil {
		pruningFilter = prep.pruningFilter
	}
	if pruningFilter == nil {
		pruningFilter = iceberg.AlwaysTrue{}
	}

	tester, err := as.buildParquetRowGroupTester(task.Value, prep.fileSchema, pruningFilter, rdr, prep.filterPlans)
	if err != nil {
		return nil, nil, err
	}

	selected, err := rgRdr.SelectRowGroups(prep.colIndices, tester)
	if err != nil {
		return nil, nil, err
	}
	if len(selected) == 0 {
		return nil, nil, nil
	}

	pf = &preparedParquetTask{
		pipeline:   prep,
		colIndices: prep.colIndices,
		selected:   selected,
		// The preparing worker keeps selected[0] on its open reader.
		nextRG: 1,
	}

	keepReader = true

	return pf, rgRdr, nil
}

func (as *arrowScan) readParquetMorsel(
	ctx context.Context,
	pf *preparedParquetTask,
	rg tblutils.SelectedRowGroup,
	rdr tblutils.RowGroupFileReader,
	sink *recordSink,
	invariants *arrowScanInvariants,
) error {
	var posSource *rowPositionSource
	if pf.pipeline.needsPosSource(false) {
		posSource = &rowPositionSource{
			spans: []tblutils.RowGroupSpan{{FirstRowPos: rg.FirstRowPos, NumRows: rg.NumRows}},
		}
	}

	pipeline, err := pf.pipeline.buildPipeline(ctx, as, posSource, invariants, nil)
	if err != nil {
		return err
	}

	// Decode columns in parallel while selected row groups cannot saturate the
	// worker pool; once len(pf.selected) >= as.concurrency, keep columns serial
	// so workers parallelize across row groups without nested decoder spikes.
	recRdr, err := rdr.GetRowGroupRecords(ctx, pf.colIndices, []int{rg.Index}, len(pf.selected) < as.concurrency)
	if err != nil {
		return err
	}
	defer recRdr.Release()

	return as.streamUnorderedRecords(ctx, pf.pipeline.task, recRdr, pipeline, sink)
}

func (as *arrowScan) recordBatchesUnorderedMorselized(
	ctx context.Context,
	tasks []FileScanTask,
	positionDeleteLoader *lazyPositionDeleteLoader,
	dvLoader *lazyDeletionVectorLoader,
	equalityDeleteLoader *lazyEqualityDeleteLoader,
	invariants *arrowScanInvariants,
	cleanup func(),
) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		extSet := substrait.NewExtensionSet()
		scanCtx, cancel := context.WithCancelCause(exprs.WithExtensionIDSet(ctx, extSet))
		numWorkers := as.concurrency
		sched := newMorselScheduler(tasks)
		records := make(chan enumeratedRecord, numWorkers)

		var wg sync.WaitGroup
		wg.Add(numWorkers)
		for range numWorkers {
			go func() {
				defer wg.Done()
				sink := newUnorderedRecordSink(records, cancel)

				var (
					cachedFile *preparedParquetTask
					cachedRdr  tblutils.RowGroupFileReader
				)
				closeCachedReader := func() error {
					if cachedRdr == nil {
						return nil
					}
					rdr := cachedRdr
					cachedRdr = nil
					cachedFile = nil

					return rdr.Close()
				}
				defer func() {
					if closeErr := closeCachedReader(); closeErr != nil && scanCtx.Err() == nil {
						cancel(closeErr)
					}
				}()

				handleParquetTask := func(task tblutils.Enumerated[FileScanTask]) (err error) {
					published := false
					defer func() {
						if !published {
							sched.finishPrepare(nil)
						}
					}()

					if closeErr := closeCachedReader(); closeErr != nil {
						return closeErr
					}

					posBitmap, dvBitmap, eqDeleteSets, err := loadTaskDeletes(
						scanCtx, task, 0, positionDeleteLoader, dvLoader, equalityDeleteLoader)
					if err != nil {
						return err
					}

					pf, rdr, err := as.prepareParquetTask(scanCtx, task, posBitmap, dvBitmap, eqDeleteSets, invariants)
					if err != nil {
						return err
					}
					if pf == nil {
						published = true
						sched.finishPrepare(nil)

						return nil
					}

					published = true
					sched.finishPrepare(pf)

					if len(pf.selected) > 1 {
						cachedFile = pf
						cachedRdr = rdr

						return as.readParquetMorsel(scanCtx, pf, pf.selected[0], cachedRdr, sink, invariants)
					}

					defer iceinternal.CheckedClose(rdr, &err)

					return as.readParquetMorsel(scanCtx, pf, pf.selected[0], rdr, sink, invariants)
				}

				for {
					work := sched.nextWork(scanCtx)
					switch work.kind {
					case morselWorkDone:
						return

					case morselWorkTask:
						if work.task.Value.File.FileFormat() != iceberg.ParquetFile {
							if closeErr := closeCachedReader(); closeErr != nil {
								sink.fail(work.task, closeErr)

								return
							}
							posBitmap, dvBitmap, eqDeleteSets, err := loadTaskDeletes(
								scanCtx, work.task, 0, positionDeleteLoader, dvLoader, equalityDeleteLoader)
							if err != nil {
								sink.fail(work.task, err)

								return
							}
							if err := as.recordsFromTask(scanCtx, work.task, sink,
								posBitmap, dvBitmap, eqDeleteSets, invariants); err != nil {
								cancel(err)

								return
							}

							continue
						}
						if err := handleParquetTask(work.task); err != nil {
							sink.fail(work.task, err)

							return
						}

					case morselWorkRowGroup:
						if cachedFile != work.prepared {
							if closeErr := closeCachedReader(); closeErr != nil {
								sink.fail(work.prepared.pipeline.task, closeErr)

								return
							}
							rdr, err := as.openParquetMorselReader(scanCtx, work.prepared.pipeline.task.Value.File, invariants)
							if err != nil {
								sink.fail(work.prepared.pipeline.task, err)

								return
							}
							cachedFile = work.prepared
							cachedRdr = rdr
						}
						if err := as.readParquetMorsel(scanCtx, work.prepared, work.rg, cachedRdr, sink, invariants); err != nil {
							sink.fail(work.prepared.pipeline.task, err)

							return
						}
					}
				}
			}()
		}

		go func() {
			wg.Wait()
			close(records)
		}()

		iterateRecords(scanCtx, records, nil, cancel, as.rowLimit, cleanup)(yield)
	}
}
