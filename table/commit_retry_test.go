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
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readOnlyIO implements iceio.IO but NOT iceio.WriteFileIO.
// Used to verify that doCommit fails early when the FS cannot write.
type readOnlyIO struct{}

func (readOnlyIO) Open(_ context.Context, _ string) (iceio.File, error) {
	return nil, errors.New("readOnlyIO: no files")
}

func (readOnlyIO) Remove(_ context.Context, _ string) error {
	return errors.New("readOnlyIO: read-only")
}

// sequentialCatalog returns a predetermined error per CommitTable attempt.
// If attempts exceed the len(errs) slice it returns nil (success).
// When loadMeta is set, LoadTable returns that metadata instead of c.metadata.
type sequentialCatalog struct {
	metadata Metadata
	loadMeta Metadata // optional: returned by LoadTable if non-nil
	errs     []error
	attempts atomic.Int32
	lastReqs []Requirement
}

func (c *sequentialCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	m := c.metadata
	if c.loadMeta != nil {
		m = c.loadMeta
	}

	return New(ident, m, "",
		func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, c), nil
}

func (c *sequentialCatalog) CommitTable(_ context.Context, _ Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	c.lastReqs = reqs
	n := int(c.attempts.Add(1)) - 1 // 0-indexed
	if n < len(c.errs) && c.errs[n] != nil {
		return nil, "", c.errs[n]
	}
	meta, err := UpdateTableMetadata(c.metadata, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.metadata = meta

	return meta, "", nil
}

// flakyCatalog commits successfully only on a specified attempt number.
// Earlier attempts return the given error.
type flakyCatalog struct {
	metadata         Metadata
	failUntilAttempt int
	failWith         error
	attempts         atomic.Int32
}

func (c *flakyCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	if c.metadata == nil {
		return nil, nil
	}

	return New(ident, c.metadata, "", func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, c), nil
}

func (c *flakyCatalog) CommitTable(ctx context.Context, ident Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	n := c.attempts.Add(1)
	if int(n) <= c.failUntilAttempt {
		return nil, "", c.failWith
	}

	meta, err := UpdateTableMetadata(c.metadata, updates, "")
	if err != nil {
		return nil, "", err
	}
	c.metadata = meta

	return meta, "", nil
}

func newRetryTestTable(t *testing.T, cat CatalogIO, props iceberg.Properties) *Table {
	t.Helper()

	location := filepath.ToSlash(t.TempDir())

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)

	if props == nil {
		props = iceberg.Properties{}
	}
	props[PropertyFormatVersion] = "2"

	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec,
		UnsortedSortOrder, location, props)
	require.NoError(t, err)

	return New(
		Identifier{"db", "retry_test"},
		meta, location+"/metadata/v1.metadata.json",
		func(ctx context.Context) (iceio.IO, error) {
			return iceio.LocalFS{}, nil
		},
		cat,
	)
}

func TestDoCommit_SucceedsFirstTry(t *testing.T) {
	cat := &flakyCatalog{}
	tbl := newRetryTestTable(t, cat, nil)
	cat.metadata = tbl.Metadata()

	_, err := tbl.doCommit(t.Context(), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, int32(1), cat.attempts.Load())
}

func TestDoCommit_RetriesOnCommitFailed(t *testing.T) {
	cat := &flakyCatalog{
		failUntilAttempt: 2,
		failWith:         fmt.Errorf("REST: %w", ErrCommitFailed),
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitNumRetriesKey:     "4",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	})
	cat.metadata = tbl.Metadata()

	_, err := tbl.doCommit(t.Context(), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, int32(3), cat.attempts.Load(), "should retry 2x then succeed on 3rd")
}

func TestDoCommit_GivesUpAfterMaxRetries(t *testing.T) {
	cat := &flakyCatalog{
		failUntilAttempt: 100,
		failWith:         fmt.Errorf("REST: %w", ErrCommitFailed),
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitNumRetriesKey:     "2",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	})
	cat.metadata = tbl.Metadata()

	_, err := tbl.doCommit(t.Context(), nil, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrCommitFailed)
	// 1 initial + 2 retries = 3 attempts
	assert.Equal(t, int32(3), cat.attempts.Load())
}

func TestDoCommit_DoesNotRetryUnknownStateError(t *testing.T) {
	unknownErr := errors.New("500 internal server error")
	cat := &flakyCatalog{
		failUntilAttempt: 5,
		failWith:         unknownErr,
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitNumRetriesKey:     "10",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	})
	cat.metadata = tbl.Metadata()

	_, err := tbl.doCommit(t.Context(), nil, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, unknownErr)
	// Must not retry — unknown state could mean the commit actually succeeded.
	assert.Equal(t, int32(1), cat.attempts.Load())
}

func TestDoCommit_DoesNotRetryUnrelatedError(t *testing.T) {
	otherErr := errors.New("network unreachable")
	cat := &flakyCatalog{
		failUntilAttempt: 5,
		failWith:         otherErr,
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitNumRetriesKey:     "10",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	})
	cat.metadata = tbl.Metadata()

	_, err := tbl.doCommit(t.Context(), nil, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, otherErr)
	assert.Equal(t, int32(1), cat.attempts.Load())
}

func TestDoCommit_RetriesConflictThatIsAlsoRejected(t *testing.T) {
	cat := &flakyCatalog{
		failUntilAttempt: 1,
		failWith:         fmt.Errorf("%w: %w", ErrCommitFailed, ErrCommitRejected),
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitNumRetriesKey:     "2",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	})
	cat.metadata = tbl.Metadata()

	_, err := tbl.doCommit(t.Context(), nil, nil)
	require.NoError(t, err)
	assert.Equal(t, int32(2), cat.attempts.Load(), "a rejection that is also a conflict must be retried")
}

func TestDoCommit_RespectsContextCancellation(t *testing.T) {
	cat := &flakyCatalog{
		failUntilAttempt: 100,
		failWith:         fmt.Errorf("REST: %w", ErrCommitFailed),
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitNumRetriesKey:     "10",
		CommitMinRetryWaitMsKey: "50",
		CommitMaxRetryWaitMsKey: "200",
	})
	cat.metadata = tbl.Metadata()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()

	_, err := tbl.doCommit(ctx, nil, nil)
	require.Error(t, err)
	// Either the commit error bubbles up or context cancellation does.
	// Both are acceptable outcomes — the test just verifies we don't hang.
	assert.True(t, errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrCommitFailed))
	assert.Less(t, cat.attempts.Load(), int32(10), "should stop retrying after context cancels")
}

func TestDoCommit_ZeroRetriesOnlyOneAttempt(t *testing.T) {
	cat := &flakyCatalog{
		failUntilAttempt: 5,
		failWith:         fmt.Errorf("REST: %w", ErrCommitFailed),
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitNumRetriesKey:     "0",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	})
	cat.metadata = tbl.Metadata()

	_, err := tbl.doCommit(t.Context(), nil, nil)
	require.Error(t, err)
	assert.Equal(t, int32(1), cat.attempts.Load())
}

func TestBackoffDuration_ExponentialWithJitter(t *testing.T) {
	const minMs, maxMs = 100, 60000
	minWait := time.Duration(minMs) * time.Millisecond

	// Attempt 0: cap == minMs, wait is exactly minMs.
	for range 20 {
		d := backoffDuration(0, minMs, maxMs)
		assert.Equal(t, minWait, d)
	}

	// Attempt 3: cap = 800ms (100 << 3), wait in [minMs, 800ms].
	for range 20 {
		d := backoffDuration(3, minMs, maxMs)
		assert.GreaterOrEqual(t, d, minWait)
		assert.LessOrEqual(t, d, 800*time.Millisecond)
	}

	// Attempt 20: overflow protection, wait in [minMs, maxMs].
	for range 20 {
		d := backoffDuration(20, minMs, maxMs)
		assert.GreaterOrEqual(t, d, minWait)
		assert.LessOrEqual(t, d, time.Duration(maxMs)*time.Millisecond)
	}
}

func TestBackoffDuration_HandlesZeroInputs(t *testing.T) {
	// Zero min/max should fall back to defaults rather than return garbage.
	d := backoffDuration(0, 0, 0)
	assert.Equal(t, time.Duration(CommitMinRetryWaitMsDefault)*time.Millisecond, d)

	// Very large attempt counts must not panic on shift; clamps to maxMs.
	d = backoffDuration(100, 100, 60000)
	assert.GreaterOrEqual(t, d, 100*time.Millisecond)
	assert.LessOrEqual(t, d, 60000*time.Millisecond)
}

func TestReadRetryConfig_ClampsNegativeProperties(t *testing.T) {
	// Negative values in properties should be replaced with defaults.
	cfg, err := readRetryConfig(iceberg.Properties{
		CommitNumRetriesKey:          "-1",
		CommitMinRetryWaitMsKey:      "-100",
		CommitMaxRetryWaitMsKey:      "-1000",
		CommitTotalRetryTimeoutMsKey: "-5",
	})
	require.NoError(t, err)
	assert.Equal(t, uint(CommitNumRetriesDefault), cfg.numRetries)
	assert.Equal(t, uint64(CommitMinRetryWaitMsDefault), cfg.minWaitMs)
	assert.Equal(t, uint64(CommitMaxRetryWaitMsDefault), cfg.maxWaitMs)
	assert.Equal(t, uint64(CommitTotalRetryTimeoutMsDefault), cfg.totalTimeoutMs)
}

func TestReadRetryConfigRejectsUnsafeProperties(t *testing.T) {
	maxUint := strconv.FormatUint(math.MaxUint64, 10)
	maxUintMinusOne := strconv.FormatUint(math.MaxUint64-1, 10)
	maxIntPlusOne := strconv.FormatUint(uint64(math.MaxInt64)+1, 10)
	maxDurationPlusOne := strconv.FormatUint(maxRetryDurationMs+1, 10)

	tests := []struct {
		name  string
		key   string
		value string
	}{
		{name: "minimum wait max uint64", key: CommitMinRetryWaitMsKey, value: maxUint},
		{name: "maximum wait above max int64", key: CommitMaxRetryWaitMsKey, value: maxIntPlusOne},
		{name: "total timeout above max int64", key: CommitTotalRetryTimeoutMsKey, value: maxIntPlusOne},
		{name: "retry count max uint64", key: CommitNumRetriesKey, value: maxUint},
		{name: "retry count max uint64 minus one", key: CommitNumRetriesKey, value: maxUintMinusOne},
		{name: "minimum wait above maximum duration", key: CommitMinRetryWaitMsKey, value: maxDurationPlusOne},
		{name: "maximum wait above maximum duration", key: CommitMaxRetryWaitMsKey, value: maxDurationPlusOne},
		{name: "total timeout above maximum duration", key: CommitTotalRetryTimeoutMsKey, value: maxDurationPlusOne},
		{name: "retry count above practical maximum", key: CommitNumRetriesKey, value: strconv.FormatUint(maxRetryCount+1, 10)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := readRetryConfig(iceberg.Properties{tt.key: tt.value})
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.key)
		})
	}

	_, err := readRetryConfig(iceberg.Properties{
		CommitMinRetryWaitMsKey: "200",
		CommitMaxRetryWaitMsKey: "100",
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, CommitMinRetryWaitMsKey)
	assert.ErrorContains(t, err, CommitMaxRetryWaitMsKey)
}

func TestReadRetryConfigUsesDefaultForZeroTotalTimeout(t *testing.T) {
	cfg, err := readRetryConfig(iceberg.Properties{
		CommitTotalRetryTimeoutMsKey: "0",
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(CommitTotalRetryTimeoutMsDefault), cfg.totalTimeoutMs)
}

func TestReadRetryConfigAcceptsLargestSafeDuration(t *testing.T) {
	maxDurationMs := uint64(math.MaxInt64 / int64(time.Millisecond))
	value := strconv.FormatUint(maxDurationMs, 10)

	cfg, err := readRetryConfig(iceberg.Properties{
		CommitMinRetryWaitMsKey:      value,
		CommitMaxRetryWaitMsKey:      value,
		CommitTotalRetryTimeoutMsKey: value,
	})
	require.NoError(t, err)
	assert.Equal(t, maxDurationMs, cfg.minWaitMs)
	assert.Equal(t, maxDurationMs, cfg.maxWaitMs)
	assert.Equal(t, maxDurationMs, cfg.totalTimeoutMs)
	assert.Equal(t, time.Duration(maxDurationMs)*time.Millisecond,
		backoffDuration(0, cfg.minWaitMs, cfg.maxWaitMs))
}

func TestBackoffDurationClampsUnsafeDirectInputs(t *testing.T) {
	var got time.Duration
	assert.NotPanics(t, func() {
		got = backoffDuration(0, math.MaxUint64, math.MaxUint64)
	})
	assert.Equal(t, time.Duration(maxRetryDurationMs)*time.Millisecond, got)
}

func TestDoCommitRejectsUnsafeRetryProperty(t *testing.T) {
	cat := &flakyCatalog{}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitMinRetryWaitMsKey: strconv.FormatUint(math.MaxUint64, 10),
	})
	cat.metadata = tbl.Metadata()

	_, err := tbl.doCommit(t.Context(), nil, nil)
	require.Error(t, err)
	assert.ErrorContains(t, err, CommitMinRetryWaitMsKey)
	assert.Zero(t, cat.attempts.Load())
}

// ---------------------------------------------------------------------------
// Fix 5 — mandatory WriteFileIO check at top of doCommit
// ---------------------------------------------------------------------------

// TestDoCommit_NonWriteFileIOReturnsError verifies that doCommit fails
// immediately when the table's file system does not implement WriteFileIO.
// A silent skip would reuse the stale manifest list — exactly the bug
// this PR was designed to fix.
func TestDoCommit_NonWriteFileIOReturnsError(t *testing.T) {
	cat := &flakyCatalog{}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	meta, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder, "file:///tmp/rotest",
		iceberg.Properties{PropertyFormatVersion: "2"})
	require.NoError(t, err)
	cat.metadata = meta

	tbl := New(
		Identifier{"db", "ro-test"},
		meta, "file:///tmp/rotest/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return readOnlyIO{}, nil },
		cat,
	)

	_, doErr := tbl.doCommit(t.Context(), nil, nil)
	require.Error(t, doErr, "doCommit must fail when FS does not implement WriteFileIO")
	require.ErrorIs(t, doErr, ErrWriteIORequired,
		"doCommit must wrap ErrWriteIORequired so callers can detect this condition with errors.Is")
	assert.Equal(t, int32(0), cat.attempts.Load(),
		"CommitTable must not be called when FS check fails")
}

// ---------------------------------------------------------------------------
// Fix 6 — orphan cleanup via defer
// ---------------------------------------------------------------------------

// newOCCTable creates a table that uses the given wfs for its FS and the given
// catalog for commits. meta should include retry-config properties so that
// doCommit's retry loop allows at least one retry.
func newOCCTable(t *testing.T, meta Metadata, wfs iceio.WriteFileIO, cat CatalogIO) *Table {
	t.Helper()

	return New(
		Identifier{"db", "occ-cleanup-test"},
		meta,
		"mem://default/table-location/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return wfs, nil },
		cat,
	)
}

// newMemIOWithRetryMeta creates a test memIO and a matching table Metadata that
// includes retry-config properties, so doCommit's retry loop allows retries.
// The location matches createTestTransactionWithMemIO so they share the same
// memIO for writing manifest files.
func newMemIOWithRetryMeta(t *testing.T, spec iceberg.PartitionSpec) (*memIO, Metadata) {
	t.Helper()
	wfs := newMemIO(1<<20, nil)
	schema := simpleSchema()
	meta, err := NewMetadata(schema, &spec, UnsortedSortOrder, "mem://default/table-location",
		iceberg.Properties{
			CommitNumRetriesKey:          "3",
			CommitMinRetryWaitMsKey:      "1",
			CommitMaxRetryWaitMsKey:      "2",
			CommitTotalRetryTimeoutMsKey: "60000",
		})
	require.NoError(t, err, "new metadata")

	return wfs, meta
}

// TestDoCommit_OrphanCleanedOnSuccess verifies that manifest-list files
// orphaned by OCC retries are removed after a successful commit. These files
// are written during rebuild and must not leak on the happy path.
func TestDoCommit_OrphanCleanedOnSuccess(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs, meta := newMemIOWithRetryMeta(t, spec)

	// Build a transaction from the retry-enabled meta and commit via the producer.
	tbl := newOCCTable(t, meta, wfs, nil)
	txn := tbl.NewTransaction()
	sp := newFastAppendFilesProducer(OpAppend, txn, wfs, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil))

	updates, reqs, err := sp.commit(context.Background())
	require.NoError(t, err)
	addSnap := updates[0].(*addSnapshotUpdate)
	originalManifestList := addSnap.Snapshot.ManifestList

	// R3: assert the producer actually wrote the manifest list (real flow,
	// not pre-populated placeholder). The orphan/cleanup contract is only
	// meaningful when there is a real file to clean up.
	require.Contains(t, wfs.files, originalManifestList,
		"producer.commit() must persist the manifest list via WriteFileIO before doCommit runs")

	// Catalog: fail once with ErrCommitFailed (triggers rebuild that orphans
	// originalManifestList), then succeed.
	cat := &sequentialCatalog{
		metadata: meta,
		errs:     []error{ErrCommitFailed},
	}
	tbl = newOCCTable(t, meta, wfs, cat)

	_, err = tbl.doCommit(t.Context(), updates, reqs, withCommitBranch(MainBranch))
	require.NoError(t, err, "doCommit must succeed on the second attempt")

	_, stillExists := wfs.files[originalManifestList]
	assert.False(t, stillExists,
		"orphaned manifest list must be removed after successful commit")

	// R3 (latest review): prove the LIVE committed path was preserved, not
	// just that something got deleted. The catalog's CurrentSnapshot is the
	// rebuilt one; its ManifestList must (a) differ from the orphan, and
	// (b) still be present in the filesystem. A regression that flipped the
	// cleanup loop to delete the committed path instead of the orphan would
	// fail (b).
	committedSnap := cat.metadata.CurrentSnapshot()
	require.NotNil(t, committedSnap, "catalog must record the committed snapshot")
	committedManifestList := committedSnap.ManifestList
	require.NotEqual(t, originalManifestList, committedManifestList,
		"committed manifest list must be the rebuilt path, not the original")
	require.Contains(t, wfs.files, committedManifestList,
		"live committed manifest list must be preserved by the cleanup defer")
}

// TestDoCommit_CommitReportRecordsRetryAttempts drives one retryable
// ErrCommitFailed before success and asserts the emitted CommitReport records
// Attempts == 2. This exercises the attempt-counting on the emit path, which no
// other test does — every other commit test is a clean single-attempt success.
func TestDoCommit_CommitReportRecordsRetryAttempts(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs, meta := newMemIOWithRetryMeta(t, spec)

	tbl := newOCCTable(t, meta, wfs, nil)
	txn := tbl.NewTransaction()
	sp := newFastAppendFilesProducer(OpAppend, txn, wfs, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil))

	updates, reqs, err := sp.commit(context.Background())
	require.NoError(t, err)

	// Fail once with ErrCommitFailed (one retry), then succeed on the 2nd attempt.
	cat := &sequentialCatalog{
		metadata: meta,
		errs:     []error{ErrCommitFailed},
	}
	sink := &metrics.InMemoryReporter{}
	tbl = New(
		Identifier{"db", "commit-report-retry"},
		meta,
		"mem://default/table-location/metadata/v1.metadata.json",
		func(context.Context) (iceio.IO, error) { return wfs, nil },
		cat,
		WithMetricsReporter(sink),
	)

	_, err = tbl.doCommit(t.Context(), updates, reqs, withCommitBranch(MainBranch))
	require.NoError(t, err, "doCommit must succeed on the second attempt")

	var cr *metrics.CommitReport
	for _, r := range sink.Reports() {
		if c, ok := r.(metrics.CommitReport); ok {
			cr = &c
		}
	}
	require.NotNil(t, cr, "a successful commit must emit a CommitReport")
	require.NotNil(t, cr.Metrics.Attempts)
	assert.Equal(t, int64(2), cr.Metrics.Attempts.Value,
		"one retry then success must record 2 attempts")
}

// TestDoCommit_OrphanNotCleanedOnUnknownError verifies that manifest-list
// files are NOT removed when CommitTable returns an unknown non-ErrCommitFailed
// error (5xx / gateway timeout). In that case the catalog may have silently
// accepted the commit, meaning one of the "orphaned" files is actually the
// live snapshot. Deleting it would permanently corrupt the table.
func TestDoCommit_OrphanNotCleanedOnUnknownError(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs, meta := newMemIOWithRetryMeta(t, spec)

	tbl := newOCCTable(t, meta, wfs, nil)
	txn := tbl.NewTransaction()
	sp := newFastAppendFilesProducer(OpAppend, txn, wfs, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil))

	updates, reqs, err := sp.commit(context.Background())
	require.NoError(t, err)
	addSnap := updates[0].(*addSnapshotUpdate)
	originalManifestList := addSnap.Snapshot.ManifestList

	require.Contains(t, wfs.files, originalManifestList,
		"producer.commit() must persist the manifest list via WriteFileIO before doCommit runs")

	unknown5xxErr := errors.New("simulated 5xx: internal server error")
	// Catalog: fail once (ErrCommitFailed → rebuild → orphan created),
	// then return a 5xx (non-ErrCommitFailed → cleanupOrphans=false).
	cat := &sequentialCatalog{
		metadata: meta,
		errs:     []error{ErrCommitFailed, unknown5xxErr},
	}
	tbl = newOCCTable(t, meta, wfs, cat)

	_, err = tbl.doCommit(t.Context(), updates, reqs, withCommitBranch(MainBranch))
	require.ErrorIs(t, err, unknown5xxErr, "5xx error must propagate")

	_, stillExists := wfs.files[originalManifestList]
	assert.True(t, stillExists,
		"orphaned manifest list must NOT be removed when commit outcome is unknown (5xx)")

	// R3 (latest review): on unknown-state, EVERY rebuild output must be
	// preserved — any of them might be the snapshot the catalog silently
	// accepted. Walk wfs.files and assert there are >=2 distinct manifest-list
	// entries (the original + at least one rebuild). A regression that
	// flipped cleanupOrphans=true on this path would leave only the original.
	manifestListCount := 0
	for name := range wfs.files {
		if strings.HasSuffix(name, ".avro") && strings.Contains(name, "snap-") {
			manifestListCount++
		}
	}
	require.GreaterOrEqual(t, manifestListCount, 2,
		"on unknown 5xx every rebuild's manifest list must be preserved (one may be the live commit)")
}

// TestDoCommit_OrphanCleanedOnCommitDiverged verifies that when a conflict
// validator returns ErrCommitDiverged after a rebuild, the manifest list the
// rebuild wrote is removed while the staged list the caller owns is kept.
func TestDoCommit_OrphanCleanedOnCommitDiverged(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs, meta := newMemIOWithRetryMeta(t, spec)

	// freshMeta has a snapshot on MainBranch so validators run on the retry attempt.
	freshID := int64(42)
	freshMeta := newConflictTestMetadataWithPropsAndWriter(t, &freshID, iceberg.Properties{
		CommitNumRetriesKey:          "3",
		CommitMinRetryWaitMsKey:      "1",
		CommitMaxRetryWaitMsKey:      "2",
		CommitTotalRetryTimeoutMsKey: "60000",
	}, func(id int64) string {
		path := fmt.Sprintf("mem://default/table-location/metadata/peer-%d-manifests.avro", id)

		return writeTestManifestListToIO(t, wfs, path, id, nil)
	})
	peerManifestList := freshMeta.CurrentSnapshot().ManifestList
	require.Contains(t, wfs.files, peerManifestList, "peer manifest list must be readable by the table's IO")
	freshBuilder, err := MetadataBuilderFromBase(freshMeta, "")
	require.NoError(t, err)
	require.NoError(t, freshBuilder.SetUUID(meta.TableUUID()))
	freshMeta, err = freshBuilder.Build()
	require.NoError(t, err)

	tbl := newOCCTable(t, meta, wfs, nil)
	txn := tbl.NewTransaction()
	sp := newFastAppendFilesProducer(OpAppend, txn, wfs, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil))

	updates, reqs, err := sp.commit(context.Background())
	require.NoError(t, err)
	addSnap := updates[0].(*addSnapshotUpdate)
	originalManifestList := addSnap.Snapshot.ManifestList

	require.Contains(t, wfs.files, originalManifestList,
		"producer.commit() must persist the manifest list via WriteFileIO before doCommit runs")

	// Catalog: fail once (ErrCommitFailed → rebuild → orphan created).
	// LoadTable returns freshMeta (has branch snapshot → validators run on retry).
	// Validator returns ErrCommitDiverged immediately.
	cat := &sequentialCatalog{
		metadata: meta,
		loadMeta: freshMeta,
		errs:     []error{ErrCommitFailed},
	}
	tbl = newOCCTable(t, meta, wfs, cat)

	divergedValidator := func(*conflictContext) error { return ErrCommitDiverged }

	_, err = tbl.doCommit(t.Context(), updates, reqs,
		withCommitBranch(MainBranch),
		withCommitValidators(divergedValidator),
	)
	require.ErrorIs(t, err, ErrCommitDiverged)

	assertOnlyManifestList(t, wfs, originalManifestList)
	require.Contains(t, wfs.files, peerManifestList, "peer manifest list must not be cleaned up as an orphan")
}

func assertOnlyManifestList(t *testing.T, wfs *memIO, want ...string) {
	t.Helper()
	var lists []string
	for path := range wfs.files {
		if strings.HasPrefix(filepath.Base(path), "snap-") {
			lists = append(lists, path)
		}
	}
	slices.Sort(lists)
	assert.Equal(t, slices.Sorted(slices.Values(want)), lists)
}

// TestDoCommit_OrphanCleanedOnRetriesExhausted verifies that when every retry
// attempt fails with ErrCommitFailed, the manifest lists the rebuilds wrote,
// including the final attempt's, are removed while the staged list the caller
// owns is kept for a later Commit.
func TestDoCommit_OrphanCleanedOnRetriesExhausted(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs, meta := newMemIOWithRetryMeta(t, spec)

	tbl := newOCCTable(t, meta, wfs, nil)
	txn := tbl.NewTransaction()
	sp := newFastAppendFilesProducer(OpAppend, txn, wfs, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil))

	updates, reqs, err := sp.commit(context.Background())
	require.NoError(t, err)
	addSnap := updates[0].(*addSnapshotUpdate)
	originalManifestList := addSnap.Snapshot.ManifestList

	require.Contains(t, wfs.files, originalManifestList,
		"producer.commit() must persist the manifest list via WriteFileIO before doCommit runs")

	// numRetries=3 → 4 attempts; every attempt fails with ErrCommitFailed.
	cat := &sequentialCatalog{
		metadata: meta,
		errs:     []error{ErrCommitFailed, ErrCommitFailed, ErrCommitFailed, ErrCommitFailed},
	}
	tbl = newOCCTable(t, meta, wfs, cat)

	_, err = tbl.doCommit(t.Context(), updates, reqs, withCommitBranch(MainBranch))
	require.ErrorIs(t, err, ErrCommitFailed,
		"retries exhausted: terminal error must be ErrCommitFailed")

	assertOnlyManifestList(t, wfs, originalManifestList)
}

// cancelAwareRemoveIO wraps memIO and, like blobfs, rejects Remove on a
// canceled context.
type cancelAwareRemoveIO struct {
	*memIO
}

func (c *cancelAwareRemoveIO) Remove(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	return c.memIO.Remove(ctx, name)
}

// cancelAfterCommitCatalog cancels the commit context once CommitTable has
// been called cancelAfter times.
type cancelAfterCommitCatalog struct {
	*sequentialCatalog
	cancelAfter int32
	cancel      context.CancelFunc
}

func (c *cancelAfterCommitCatalog) CommitTable(ctx context.Context, ident Identifier, reqs []Requirement, updates []Update) (Metadata, string, error) {
	meta, loc, err := c.sequentialCatalog.CommitTable(ctx, ident, reqs, updates)
	if c.attempts.Load() == c.cancelAfter {
		c.cancel()
	}

	return meta, loc, err
}

// TestDoCommit_OrphanCleanedOnCancellation verifies that orphan cleanup does
// not inherit the caller's cancellation: when doCommit exits because ctx was
// canceled, an IO that honors ctx on Remove must still remove the manifest
// lists its rebuilds wrote, while the caller's staged list is kept for a
// re-commit.
func TestDoCommit_OrphanCleanedOnCancellation(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	mem, meta := newMemIOWithRetryMeta(t, spec)
	wfs := &cancelAwareRemoveIO{memIO: mem}

	tbl := newOCCTable(t, meta, wfs, nil)
	txn := tbl.NewTransaction()
	sp := newFastAppendFilesProducer(OpAppend, txn, wfs, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil))

	updates, reqs, err := sp.commit(context.Background())
	require.NoError(t, err)
	originalManifestList := updates[0].(*addSnapshotUpdate).Snapshot.ManifestList
	require.Contains(t, mem.files, originalManifestList)
	filesBefore := slices.Sorted(maps.Keys(mem.files))

	// The first failure triggers a rebuild that writes a new manifest list;
	// the context is canceled during the second attempt, so doCommit exits
	// on the cancellation with orphan cleanup still enabled.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cat := &cancelAfterCommitCatalog{
		sequentialCatalog: &sequentialCatalog{
			metadata: meta,
			errs:     []error{ErrCommitFailed, ErrCommitFailed},
		},
		cancelAfter: 2,
		cancel:      cancel,
	}
	tbl = newOCCTable(t, meta, wfs, cat)

	_, err = tbl.doCommit(ctx, updates, reqs, withCommitBranch(MainBranch))
	require.ErrorIs(t, err, context.Canceled)

	assert.Equal(t, filesBefore, slices.Sorted(maps.Keys(mem.files)),
		"rebuilt manifest lists must be removed even when the commit ends on cancellation, and the staged list kept")
}

// ---------------------------------------------------------------------------
// Fix 7 (R4) — retry-progression: every fix exercised end-to-end
// ---------------------------------------------------------------------------

// progressingRebuildCatalog grafts a real peer commit (with a readable
// manifest-list file in wfs.files) onto its tracked metadata between every
// failed retry, then accepts on the final attempt. Each peer commit:
//
//   - advances LastSequenceNumber and the branch head,
//   - publishes a Summary increment ("total-data-files"+1, etc.) so the
//     next retry's rebuild closure observes an evolving freshParent.Summary,
//   - writes a real (empty) manifest-list file at a unique path so
//     freshParent.Manifests(fio) succeeds inside rebuildFn.
//
// This is the helper reviewer R4 asked for: a single test that drives ≥2
// ErrCommitFailed retries with a freshMeta that progresses between attempts,
// so the rebuild closure is exercised for real (not just the retry-loop
// refresh path with nil updates). The existing headTrackingCatalog cannot
// do this — it only advances metadata on a SUCCESSFUL CommitTable call.
type progressingRebuildCatalog struct {
	metadata  Metadata
	wfs       *memIO
	location  string
	branch    string
	failTimes int

	commitTableCalls atomic.Int32

	// Per-call captures (used by assertions).
	loadedLastSeqNums     []int64  // freshMeta.LastSequenceNumber() at each LoadTable
	observedManifestLists []string // ManifestList path submitted at each CommitTable
	observedSeqNums       []int64  // SequenceNumber submitted at each CommitTable

	committedSnapshot *Snapshot // populated when CommitTable accepts
	peerCount         int       // running peer-commit counter (= total-data-files contributed by peers)

	// failLoad makes that LoadTable call (1-based) fail. cancel runs once
	// CommitTable has been called cancelAt times.
	loads    int
	failLoad int
	cancelAt int32
	cancel   context.CancelFunc
}

func (c *progressingRebuildCatalog) LoadTable(_ context.Context, ident Identifier) (*Table, error) {
	c.loads++
	if c.loads == c.failLoad {
		return nil, errors.New("simulated refresh failure")
	}
	c.loadedLastSeqNums = append(c.loadedLastSeqNums, c.metadata.LastSequenceNumber())

	return New(ident, c.metadata, "",
		func(context.Context) (iceio.IO, error) { return c.wfs, nil }, c), nil
}

func (c *progressingRebuildCatalog) CommitTable(_ context.Context, _ Identifier, _ []Requirement, updates []Update) (Metadata, string, error) {
	n := c.commitTableCalls.Add(1)
	if c.cancel != nil && n == c.cancelAt {
		defer c.cancel()
	}

	// Capture the manifest-list path and sequence number being submitted
	// this attempt — the test asserts each retry produces a unique path
	// and a strictly advancing seq number.
	for _, u := range updates {
		su, ok := u.(*addSnapshotUpdate)
		if !ok {
			continue
		}
		c.observedManifestLists = append(c.observedManifestLists, su.Snapshot.ManifestList)
		c.observedSeqNums = append(c.observedSeqNums, su.Snapshot.SequenceNumber)

		break
	}

	if int(n) <= c.failTimes {
		c.graftPeer()

		return nil, "", ErrCommitFailed
	}

	// Accept: capture the submitted snapshot for assertions and apply
	// the updates so c.metadata.CurrentSnapshot() reflects the commit.
	for _, u := range updates {
		if su, ok := u.(*addSnapshotUpdate); ok {
			snapCopy := *su.Snapshot
			c.committedSnapshot = &snapCopy

			break
		}
	}
	builder, err := MetadataBuilderFromBase(c.metadata, "")
	if err != nil {
		return nil, "", err
	}
	for _, u := range updates {
		if applyErr := u.Apply(builder); applyErr != nil {
			return nil, "", applyErr
		}
	}
	out, err := builder.Build()
	if err != nil {
		return nil, "", err
	}
	c.metadata = out

	return out, "", nil
}

// graftPeer adds a peer snapshot (with a real, readable empty manifest list)
// to c.metadata and advances LastSequenceNumber. The peer's Summary contains
// "total-data-files" = c.peerCount (cumulative), so the producer's rebuild
// closure observes summary chaining when it rebases against this freshParent.
func (c *progressingRebuildCatalog) graftPeer() {
	c.peerCount++
	peerID := int64(9_000) + int64(c.peerCount)
	peerSeq := c.metadata.LastSequenceNumber() + 1

	manifestListPath := fmt.Sprintf("%s/metadata/peer-%d-manifest-list.avro", c.location, peerID)
	out, err := c.wfs.Create(context.Background(), manifestListPath)
	if err != nil {
		panic(err)
	}
	if writeErr := iceberg.WriteManifestList(2, out, peerID, nil, &peerSeq, 0, nil); writeErr != nil {
		panic(writeErr)
	}
	if closeErr := out.Close(); closeErr != nil {
		panic(closeErr)
	}

	parent := c.metadata.SnapshotByName(c.branch)
	var parentID *int64
	if parent != nil {
		id := parent.SnapshotID
		parentID = &id
	}

	builder, err := MetadataBuilderFromBase(c.metadata, "")
	if err != nil {
		panic(err)
	}
	count := strconv.Itoa(c.peerCount)
	if addErr := builder.AddSnapshot(&Snapshot{
		SnapshotID:       peerID,
		ParentSnapshotID: parentID,
		SequenceNumber:   peerSeq,
		TimestampMs:      c.metadata.LastUpdatedMillis() + 1,
		ManifestList:     manifestListPath,
		Summary: &Summary{
			Operation: OpAppend,
			Properties: iceberg.Properties{
				"total-data-files":       count,
				"total-records":          count,
				"total-files-size":       count,
				"total-delete-files":     "0",
				"total-position-deletes": "0",
				"total-equality-deletes": "0",
			},
		},
	}); addErr != nil {
		panic(addErr)
	}
	if refErr := builder.SetSnapshotRef(c.branch, peerID, BranchRef); refErr != nil {
		panic(refErr)
	}
	out2, err := builder.Build()
	if err != nil {
		panic(err)
	}
	c.metadata = out2
}

// TestDoCommit_RetryProgressesFreshMeta is the end-to-end regression test
// for reviewer R4. It drives doCommit through ≥2 ErrCommitFailed retries
// with a freshMeta that progresses between attempts, and asserts every
// PR fix is exercised at once:
//
//   - Fix 3 (newSeq from freshMeta): the rebuilt SequenceNumber observed
//     on each retry strictly advances and matches freshMeta.LastSequenceNumber+1.
//   - Fix 2 (summary chained against fresh parent): the final committed
//     summary's total-data-files == peerCount + this producer's adds.
//   - Fix 6 (orphan defer cleanup): the original (attempt-0) and intermediate
//     rebuild manifest-list paths are deleted; the live committed path is
//     preserved in wfs.files.
//   - "Orphan list grows by N": each retry submits a DISTINCT ManifestList
//     path (proves the rebuild closure rewrote the list every attempt).
//
// A regression that cached freshMeta across retries, skipped the rebuild,
// or carried over the captured-attempt-0 summary would fail one or more
// of these assertions.
func TestDoCommit_RetryProgressesFreshMeta(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs, meta := newMemIOWithRetryMeta(t, spec)

	// Build a real producer commit (with a real rebuildManifestList closure).
	tbl := newOCCTable(t, meta, wfs, nil)
	txn := tbl.NewTransaction()
	sp := newFastAppendFilesProducer(OpAppend, txn, wfs, nil, nil)
	sp.appendDataFile(newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil))

	updates, reqs, err := sp.commit(context.Background())
	require.NoError(t, err)
	addSnap := updates[0].(*addSnapshotUpdate)
	originalManifestList := addSnap.Snapshot.ManifestList
	require.Contains(t, wfs.files, originalManifestList,
		"producer must persist the attempt-0 manifest list before doCommit runs")

	cat := &progressingRebuildCatalog{
		metadata:  meta,
		wfs:       wfs,
		location:  "mem://default/table-location",
		branch:    MainBranch,
		failTimes: 2, // 2 fails + 1 success = 3 CommitTable calls
	}
	tbl = newOCCTable(t, meta, wfs, cat)

	_, err = tbl.doCommit(context.Background(), updates, reqs, withCommitBranch(MainBranch))
	require.NoError(t, err, "doCommit must succeed on the third attempt")

	// (a) commitTableCalls: 2 fails + 1 success.
	require.Equal(t, int32(3), cat.commitTableCalls.Load(),
		"failTimes=2 → 2 ErrCommitFailed + 1 success = 3 CommitTable calls")

	// (b) Orphan list grows by N: every retry's submitted ManifestList path
	// must be DISTINCT. The first equals the producer's original; attempts
	// 2 and 3 are rebuilt paths from the rebuild closure.
	require.Len(t, cat.observedManifestLists, 3)
	seen := make(map[string]struct{}, 3)
	for i, p := range cat.observedManifestLists {
		require.NotEmpty(t, p, "attempt %d submitted an empty manifest list path", i)
		_, dup := seen[p]
		require.False(t, dup,
			"every retry must submit a UNIQUE manifest list path (orphan list grows by N): %v",
			cat.observedManifestLists)
		seen[p] = struct{}{}
	}
	require.Equal(t, originalManifestList, cat.observedManifestLists[0],
		"attempt 0 must submit the producer's original manifest list")

	// (c) Each rebuild observed a different LastSequenceNumber. LoadTable
	// is called once per retry (attempts 1 and 2 here — attempt 0 uses
	// the writer's own base), so we expect 2 entries that strictly advance.
	require.Len(t, cat.loadedLastSeqNums, 2,
		"LoadTable must be called once per retry attempt (=2)")
	require.Greater(t, cat.loadedLastSeqNums[1], cat.loadedLastSeqNums[0],
		"freshMeta.LastSequenceNumber() must strictly advance across retries: %v",
		cat.loadedLastSeqNums)

	// (d) Fix 3 — newSeq derives from freshMeta.LastSequenceNumber()+1 on
	// each retry. Submitted seq numbers must strictly increase across the
	// 3 attempts, AND attempts 1 and 2 (the rebuilds) must equal the
	// freshMeta.LastSequenceNumber observed by their respective LoadTable.
	require.Len(t, cat.observedSeqNums, 3)
	require.Greater(t, cat.observedSeqNums[1], cat.observedSeqNums[0],
		"rebuild attempt 1 must submit a strictly higher seq num than attempt 0: %v",
		cat.observedSeqNums)
	require.Greater(t, cat.observedSeqNums[2], cat.observedSeqNums[1],
		"rebuild attempt 2 must submit a strictly higher seq num than attempt 1: %v",
		cat.observedSeqNums)
	require.Equal(t, cat.loadedLastSeqNums[0]+1, cat.observedSeqNums[1],
		"attempt-1 rebuild seq must equal freshMeta.LastSequenceNumber()+1 from its LoadTable")
	require.Equal(t, cat.loadedLastSeqNums[1]+1, cat.observedSeqNums[2],
		"attempt-2 rebuild seq must equal freshMeta.LastSequenceNumber()+1 from its LoadTable")

	// (e) Fix 2 — summary chains on top of an evolving freshParent.
	// 2 peer commits (each contributing total-data-files=1, then =2) +
	// this producer's 1 file → final total-data-files == 3.
	require.NotNil(t, cat.committedSnapshot, "committed snapshot must be captured")
	require.NotNil(t, cat.committedSnapshot.Summary)
	gotDataFiles := cat.committedSnapshot.Summary.Properties.GetInt("total-data-files", -1)
	require.Equal(t, 3, gotDataFiles,
		"committed total-data-files must = peer cumulative (2) + producer (1) = 3; "+
			"a regression that ignored freshParent.Summary would publish 1")

	// (f) Fix 6 — defer cleanup: the live committed manifest list is
	// preserved in wfs.files; the original and intermediate rebuilds
	// were orphans and have been removed.
	committedML := cat.committedSnapshot.ManifestList
	require.Equal(t, cat.observedManifestLists[2], committedML,
		"the third (accepted) submission must be the live committed manifest list")
	require.Contains(t, wfs.files, committedML,
		"live committed manifest list must be preserved by the cleanup defer")
	require.NotContains(t, wfs.files, originalManifestList,
		"attempt-0 manifest list must be cleaned as orphan after success")
	require.NotContains(t, wfs.files, cat.observedManifestLists[1],
		"attempt-1 rebuild manifest list must be cleaned as orphan after success")
}

// To verify a retried commit does not accumulate duplicates.
func countAssertTableUUID(reqs []Requirement) int {
	n := 0
	for _, r := range reqs {
		if r.GetType() == "assert-table-uuid" {
			n++
		}
	}

	return n
}

func TestTransactionCommit_RetriesConflictsByDefault(t *testing.T) {
	cat := &sequentialCatalog{
		errs: []error{ErrCommitFailed},
	}
	tbl := newRetryTestTable(t, cat, nil)
	cat.metadata = tbl.Metadata()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(map[string]string{"key": "value"}))

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "value", committed.Properties()["key"])
	assert.Equal(t, int32(2), cat.attempts.Load(), "the conflict must be retried within one Commit")
}

func TestTransactionCommit_RetriableAfterCleanConflict(t *testing.T) {
	// With retries disabled, each Commit is a single CommitTable attempt.
	// The first fails with a clean conflict, the second succeeds.
	cat := &sequentialCatalog{
		errs: []error{ErrCommitFailed},
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{CommitNumRetriesKey: "0"})
	cat.metadata = tbl.Metadata()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(map[string]string{"key": "value"}))

	_, err := tx.Commit(t.Context())
	require.ErrorIs(t, err, ErrCommitFailed, "first commit must surface the clean conflict")
	assert.NotErrorIs(t, err, ErrTransactionUnusable)
	assert.False(t, tx.committed, "clean-conflict failure must leave committed == false")
	assert.Equal(t, int32(1), cat.attempts.Load(), "first commit must reach the catalog once")

	// Changes staged after the conflict are part of the re-commit.
	require.NoError(t, tx.SetProperties(map[string]string{"key2": "value2"}),
		"apply must be allowed after a failed commit")

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err, "commit retry must be allowed after a clean conflict")
	require.NotNil(t, committed)
	assert.Equal(t, "value", committed.Properties()["key"])
	assert.Equal(t, "value2", committed.Properties()["key2"])
	assert.True(t, tx.committed, "committed must be set only after a successful commit")
	assert.Equal(t, int32(2), cat.attempts.Load(), "the retry must reach the catalog")

	assert.Equal(t, 1, countAssertTableUUID(cat.lastReqs),
		"retry must not append a duplicate AssertTableUUID")

	_, err = tx.Commit(t.Context())
	assert.ErrorContains(t, err, "already been committed")
}

func TestTransactionCommit_ResumedConflictStaysResumable(t *testing.T) {
	cat := &sequentialCatalog{errs: []error{ErrCommitFailed, ErrCommitFailed}}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{CommitNumRetriesKey: "0"})
	cat.metadata = tbl.Metadata()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(map[string]string{"key": "value"}))

	for range 2 {
		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.NotErrorIs(t, err, ErrTransactionUnusable)
	}

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "value", committed.Properties()["key"])
	assert.Equal(t, int32(3), cat.attempts.Load(), "each Commit submits once with retries disabled")
}

func TestTransactionCommit_ResumeRebuildsAfterPeerSnapshotOnAnotherBranch(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs := newMemIO(1<<20, nil)
	meta, err := NewMetadata(simpleSchema(), &spec, UnsortedSortOrder, "mem://default/table-location",
		iceberg.Properties{PropertyFormatVersion: "2", CommitNumRetriesKey: "0"})
	require.NoError(t, err)
	cat := &sequentialCatalog{metadata: meta}
	tbl := newOCCTable(t, meta, wfs, cat)

	seed := tbl.NewTransaction()
	require.NoError(t, seed.AddDataFiles(t.Context(), []iceberg.DataFile{
		newTestDataFile(t, spec, "mem://default/table-location/data/f1.parquet", nil),
	}, nil))
	tbl, err = seed.Commit(t.Context())
	require.NoError(t, err)
	mainHead := tbl.CurrentSnapshot().SnapshotID

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{
		newTestDataFile(t, spec, "mem://default/table-location/data/f2.parquet", nil),
	}, nil))

	// A peer adds a snapshot on another branch. main is unchanged, but the
	// staged snapshot's sequence number is now taken, so the catalog
	// rejects the commit as a conflict.
	builder, err := MetadataBuilderFromBase(cat.metadata, "")
	require.NoError(t, err)
	peerSeq := cat.metadata.LastSequenceNumber() + 1
	require.NoError(t, builder.AddSnapshot(&Snapshot{
		SnapshotID:       mainHead + 1,
		ParentSnapshotID: &mainHead,
		SequenceNumber:   peerSeq,
		TimestampMs:      cat.metadata.LastUpdatedMillis() + 1,
		ManifestList:     "s3://test/commit-retry-peer-manifest-list.avro",
		Summary:          &Summary{Operation: OpAppend},
	}))
	require.NoError(t, builder.SetSnapshotRef("other", mainHead+1, BranchRef))
	cat.metadata, err = builder.Build()
	require.NoError(t, err)
	cat.errs = []error{nil, ErrCommitFailed}
	var stagedList string
	for _, u := range tx.meta.updates {
		if su, ok := u.(*addSnapshotUpdate); ok {
			stagedList = su.Snapshot.ManifestList
		}
	}

	_, err = tx.Commit(t.Context())
	require.ErrorIs(t, err, ErrCommitFailed)
	require.NotErrorIs(t, err, ErrTransactionUnusable)

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	head := committed.CurrentSnapshot()
	require.NotNil(t, head.ParentSnapshotID)
	assert.Equal(t, mainHead, *head.ParentSnapshotID)
	assert.Equal(t, peerSeq+1, head.SequenceNumber, "the resume must renumber the staged snapshot")
	assert.NotEqual(t, stagedList, head.ManifestList, "the rebuilt manifest list must not reuse the first call's name")
}

func TestTransactionCommit_ResumeOfNonReplayableCommit(t *testing.T) {
	const hint = "commit carries snapshot-relative delete-file removals and cannot be replayed; reload the table and rebuild the removals"
	head := int64(100)

	t.Run("branch unchanged resubmits", func(t *testing.T) {
		base := newConflictTestMetadataWithProps(t, &head, nil)
		cat := &sequentialCatalog{metadata: base, errs: []error{ErrCommitFailed}}
		tbl := New(Identifier{"db", "no-replay"}, base, "metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.SetProperties(iceberg.Properties{"k": "v"}))
		tx.noReplay = true

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.NotErrorIs(t, err, ErrTransactionUnusable)
		assert.EqualError(t, err, "commit failed, refresh and try again ("+hint+")")

		_, err = tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int32(2), cat.attempts.Load())
	})

	t.Run("branch moved is unusable", func(t *testing.T) {
		base := newConflictTestMetadataWithProps(t, &head, nil)
		cat := &sequentialCatalog{metadata: base, loadMeta: graftSnapshotOnto(t, base, MainBranch, 200), errs: []error{ErrCommitFailed}}
		tbl := New(Identifier{"db", "no-replay"}, base, "metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.SetProperties(iceberg.Properties{"k": "v"}))
		tx.noReplay = true

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.NotErrorIs(t, err, ErrTransactionUnusable)

		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrTransactionUnusable)
		require.ErrorIs(t, err, ErrCommitFailed)
		assert.EqualError(t, err, "transaction cannot be committed again: requirement no longer holds after refresh ("+hint+"): "+
			`requirement failed: branch "main" has changed: expected id 100, found 200`)
		assert.Equal(t, int32(1), cat.attempts.Load(), "the resume must stop before the catalog")
	})

	t.Run("implicit new branch inherited main moved is unusable on resume", func(t *testing.T) {
		base := newConflictTestMetadataWithProps(t, &head, nil)
		cat := &sequentialCatalog{metadata: base, loadMeta: graftSnapshotOnto(t, base, MainBranch, 200), errs: []error{ErrCommitFailed}}
		tbl := New(Identifier{"db", "no-replay-branch"}, base, "metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
		tx, err := tbl.NewTransactionOnBranch("compaction")
		require.NoError(t, err)
		snap := &Snapshot{
			SnapshotID:       101,
			ParentSnapshotID: &head,
			SequenceNumber:   base.LastSequenceNumber() + 1,
			TimestampMs:      base.LastUpdatedMillis() + 1000,
			ManifestList:     "s3://bucket/snap-101.avro",
			Summary:          &Summary{Operation: OpReplace},
		}
		require.NoError(t, tx.applyPinned(
			[]Update{NewAddSnapshotUpdate(snap), NewSetSnapshotRefUpdate("compaction", snap.SnapshotID, BranchRef, 0, 0, 0)},
			[]Requirement{AssertRefSnapshotID("compaction", nil), AssertRefSnapshotID(MainBranch, &head)},
			[]string{"compaction"},
		))
		tx.noReplay = true

		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.NotErrorIs(t, err, ErrTransactionUnusable)

		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrTransactionUnusable)
		require.ErrorIs(t, err, ErrCommitFailed)
		assert.EqualError(t, err, "transaction cannot be committed again: requirement no longer holds after refresh ("+hint+"): "+
			`requirement failed: branch "main" has changed: expected id 100, found 200`)
		assert.Equal(t, int32(1), cat.attempts.Load(), "the resume must stop before the catalog")
	})
}

func TestTransactionCommit_ResumeOfRejectedNonReplayableCommit(t *testing.T) {
	head := int64(100)
	rejected := fmt.Errorf("%w: simulated metadata update failure", ErrCommitRejected)
	newRejectedTx := func(t *testing.T) (*Transaction, *sequentialCatalog, Metadata) {
		base := newConflictTestMetadataWithProps(t, &head, nil)
		cat := &sequentialCatalog{metadata: base, errs: []error{rejected}}
		tbl := New(Identifier{"db", "no-replay"}, base, "metadata.json",
			func(context.Context) (iceio.IO, error) { return iceio.LocalFS{}, nil }, cat)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.SetProperties(iceberg.Properties{"k": "v"}))
		tx.noReplay = true

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitRejected)
		require.NotErrorIs(t, err, ErrTransactionUnusable)

		return tx, cat, base
	}

	t.Run("branch unchanged lands", func(t *testing.T) {
		tx, cat, _ := newRejectedTx(t)

		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, "v", committed.Properties()["k"])
		assert.Equal(t, int32(2), cat.attempts.Load())
	})

	t.Run("branch moved is unusable", func(t *testing.T) {
		tx, cat, base := newRejectedTx(t)
		cat.loadMeta = graftSnapshotOnto(t, base, MainBranch, 200)

		_, err := tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrTransactionUnusable)
		assert.EqualError(t, err, "transaction cannot be committed again: requirement no longer holds after refresh ("+noReplayHint+"): "+
			`requirement failed: branch "main" has changed: expected id 100, found 200`)
		assert.Equal(t, int32(1), cat.attempts.Load(), "the resume must stop before the catalog")
	})
}

// doCommit exhausts its own retry loop on ErrCommitFailed, the transaction must still be left retriable.
func TestTransactionCommit_RetriableAfterExhaustedInternalRetries(t *testing.T) {
	// numRetries == 2 → doCommit makes 3 attempts, all clean conflicts, so it
	// exhausts its internal retries and returns ErrCommitFailed.
	cat := &sequentialCatalog{
		errs: []error{ErrCommitFailed, ErrCommitFailed, ErrCommitFailed},
	}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{
		CommitNumRetriesKey:     "2",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	})
	cat.metadata = tbl.Metadata()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(map[string]string{"key": "value"}))

	_, err := tx.Commit(t.Context())
	require.ErrorIs(t, err, ErrCommitFailed)
	assert.NotErrorIs(t, err, ErrTransactionUnusable)
	assert.Equal(t, int32(3), cat.attempts.Load(), "doCommit must exhaust all internal attempts")
	assert.False(t, tx.committed, "exhausted clean-conflict retries must leave committed == false")

	_, err = tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, int32(4), cat.attempts.Load())
	assert.Equal(t, 1, countAssertTableUUID(cat.lastReqs),
		"retry must not append a duplicate AssertTableUUID")
}

func TestTransactionCommit_CommittableAfterTransientFailureFollowingRebuild(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(*progressingRebuildCatalog, context.CancelFunc)
		wantErr error
		message string
	}{
		{
			name:    "refresh error",
			setup:   func(c *progressingRebuildCatalog, _ context.CancelFunc) { c.failLoad = 2 },
			message: "refresh table for retry: simulated refresh failure",
		},
		{
			name:    "context cancelled during retry wait",
			setup:   func(c *progressingRebuildCatalog, cancel context.CancelFunc) { c.cancelAt, c.cancel = 2, cancel },
			wantErr: context.Canceled,
			message: "context canceled",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := iceberg.NewPartitionSpec()
			wfs, meta := newMemIOWithRetryMeta(t, spec)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			// The first two submissions conflict and the third lands.
			cat := &progressingRebuildCatalog{
				metadata: meta, wfs: wfs, location: "mem://default/table-location", branch: MainBranch, failTimes: 2,
			}
			tt.setup(cat, cancel)
			tbl := newOCCTable(t, meta, wfs, cat)

			tx := tbl.NewTransaction()
			require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{
				newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil),
			}, nil))
			var staged string
			for _, u := range tx.meta.updates {
				if su, ok := u.(*addSnapshotUpdate); ok {
					staged = su.Snapshot.ManifestList
				}
			}
			require.NotEmpty(t, staged)

			_, err := tx.Commit(ctx)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
			require.EqualError(t, err, tt.message)
			require.NotErrorIs(t, err, ErrTransactionUnusable)
			require.Equal(t, int32(2), cat.commitTableCalls.Load(), "the failure must follow a rebuilt attempt")
			assertOnlyManifestList(t, wfs, staged)

			committed, err := tx.Commit(t.Context())
			require.NoError(t, err)
			assert.Equal(t, int32(3), cat.commitTableCalls.Load())
			require.NotNil(t, committed.CurrentSnapshot().ParentSnapshotID)
			assert.Equal(t, int64(9_002), *committed.CurrentSnapshot().ParentSnapshotID, "the resume must rebase onto the peers")
			_, stillExists := wfs.files[staged]
			assert.False(t, stillExists, "the staged list is deleted once the commit lands")
			_, live := wfs.files[committed.CurrentSnapshot().ManifestList]
			assert.True(t, live)
		})
	}
}

func TestTransactionCommit_BusyTableWithRetriesDisabledResumesUntilItLands(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs := newMemIO(1<<20, nil)
	meta, err := NewMetadata(simpleSchema(), &spec, UnsortedSortOrder, "mem://default/table-location",
		iceberg.Properties{CommitNumRetriesKey: "0"})
	require.NoError(t, err)
	// Each failed submission grafts a peer commit, so every resume must
	// rebuild onto a head that moves again before the next submission.
	cat := &progressingRebuildCatalog{
		metadata: meta, wfs: wfs, location: "mem://default/table-location", branch: MainBranch, failTimes: 2,
	}
	tbl := newOCCTable(t, meta, wfs, cat)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{
		newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil),
	}, nil))
	var staged string
	for _, u := range tx.meta.updates {
		if su, ok := u.(*addSnapshotUpdate); ok {
			staged = su.Snapshot.ManifestList
		}
	}

	for range 2 {
		_, err = tx.Commit(t.Context())
		require.ErrorIs(t, err, ErrCommitFailed)
		require.NotErrorIs(t, err, ErrTransactionUnusable)
		assertOnlyManifestList(t, wfs, staged)
	}

	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, int32(3), cat.commitTableCalls.Load(), "each Commit submits once with retries disabled")
	head := committed.CurrentSnapshot()
	require.NotNil(t, head.ParentSnapshotID)
	assert.Equal(t, int64(9_002), *head.ParentSnapshotID, "the last resume must rebase onto both peers")
	assert.Equal(t, "3", head.Summary.Properties["total-data-files"], "both peers' files and ours")
	assertOnlyManifestList(t, wfs, head.ManifestList)
}

func TestTransactionCommit_AbandonedAfterFailureLeavesOnlyStagedFiles(t *testing.T) {
	spec := iceberg.NewPartitionSpec()
	wfs, meta := newMemIOWithRetryMeta(t, spec)
	cat := &progressingRebuildCatalog{
		metadata: meta, wfs: wfs, location: "mem://default/table-location", branch: MainBranch, failTimes: 99,
	}
	tbl := newOCCTable(t, meta, wfs, cat)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{
		newTestDataFile(t, spec, "mem://default/table-location/data/f.parquet", nil),
	}, nil))
	before := slices.Sorted(maps.Keys(wfs.files))

	_, err := tx.Commit(t.Context())
	require.ErrorIs(t, err, ErrCommitFailed)
	require.Equal(t, int32(4), cat.commitTableCalls.Load())

	var after []string
	for path := range wfs.files {
		if !strings.HasPrefix(filepath.Base(path), "peer-") {
			after = append(after, path)
		}
	}
	slices.Sort(after)
	assert.Equal(t, before, after, "only the staged files may remain, and all of them")
}

func TestTransactionTableCommitRefusedAfterFailedCommit(t *testing.T) {
	cat := &sequentialCatalog{errs: []error{ErrCommitFailed}}
	tbl := newRetryTestTable(t, cat, iceberg.Properties{CommitNumRetriesKey: "0"})
	cat.metadata = tbl.Metadata()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(map[string]string{"key": "value"}))
	_, err := tx.TableCommit()
	require.NoError(t, err)

	_, err = tx.Commit(t.Context())
	require.ErrorIs(t, err, ErrCommitFailed)

	_, err = tx.TableCommit()
	require.EqualError(t, err, "a previous commit of this transaction failed, call Commit to resume it")
	assert.NotErrorIs(t, err, ErrTransactionUnusable)

	_, err = tx.Commit(t.Context())
	require.NoError(t, err)
}

// A rebuild that writes the first staged snapshot's list and then fails on
// the second still owns the list it wrote. The staged lists stay.
func TestDoCommit_PartialRebuildFailureRemovesWrittenList(t *testing.T) {
	head := int64(100)
	base := newConflictTestMetadataWithProps(t, &head, iceberg.Properties{
		CommitNumRetriesKey:     "1",
		CommitMinRetryWaitMsKey: "1",
		CommitMaxRetryWaitMsKey: "2",
	})
	wfs := newMemIO(1<<20, nil)
	const loc = "mem://default/table-location/metadata/"
	for _, name := range []string{"staged-1.avro", "staged-2.avro"} {
		require.NoError(t, wfs.WriteFile(t.Context(), loc+name, []byte("list")))
	}

	rebuildErr := errors.New("simulated rebuild failure")
	first := &addSnapshotUpdate{
		baseUpdate: baseUpdate{ActionName: UpdateAddSnapshot},
		Snapshot:   &Snapshot{SnapshotID: 101, ParentSnapshotID: &head, SequenceNumber: 2, ManifestList: loc + "staged-1.avro"},
		rebuildManifestList: func(ctx context.Context, fresh Metadata, parent *Snapshot, fio iceio.WriteFileIO, _ int) (*Snapshot, error) {
			if err := fio.WriteFile(ctx, loc+"rebuilt-1.avro", []byte("list")); err != nil {
				return nil, err
			}
			parentID := parent.SnapshotID

			return &Snapshot{SnapshotID: 101, ParentSnapshotID: &parentID, SequenceNumber: 3, TimestampMs: fresh.LastUpdatedMillis(), ManifestList: loc + "rebuilt-1.avro"}, nil
		},
	}
	firstID := int64(101)
	second := &addSnapshotUpdate{
		baseUpdate: baseUpdate{ActionName: UpdateAddSnapshot},
		Snapshot:   &Snapshot{SnapshotID: 102, ParentSnapshotID: &firstID, SequenceNumber: 3, ManifestList: loc + "staged-2.avro"},
		rebuildManifestList: func(context.Context, Metadata, *Snapshot, iceio.WriteFileIO, int) (*Snapshot, error) {
			return nil, rebuildErr
		},
	}

	cat := &sequentialCatalog{metadata: base, loadMeta: graftSnapshotOnto(t, base, MainBranch, 200), errs: []error{ErrCommitFailed}}
	tbl := newOCCTable(t, base, wfs, cat)
	_, err := tbl.doCommit(t.Context(), []Update{first, second}, nil, withCommitBranch(MainBranch))
	require.ErrorIs(t, err, rebuildErr)

	assert.Contains(t, wfs.files, loc+"staged-1.avro")
	assert.Contains(t, wfs.files, loc+"staged-2.avro")
	assert.NotContains(t, wfs.files, loc+"rebuilt-1.avro", "the list the failed rebuild wrote must be removed")
}

func TestTransactionCommit_TerminalOnUnknownState(t *testing.T) {
	cat := &sequentialCatalog{
		errs: []error{errors.New("simulated 5xx: internal server error")},
	}
	tbl := newRetryTestTable(t, cat, nil)
	cat.metadata = tbl.Metadata()

	tx := tbl.NewTransaction()
	require.NoError(t, tx.SetProperties(map[string]string{"key": "value"}))

	_, err := tx.Commit(t.Context())
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrCommitFailed, "test must exercise the unknown-state path")
	assert.True(t, tx.committed, "unknown-state failure must mark the transaction terminal")

	// A retry must be rejected — retrying could double-apply if the first
	// attempt actually landed at the catalog.
	_, err = tx.Commit(t.Context())
	assert.ErrorContains(t, err, "already been committed")
	assert.Equal(t, int32(1), cat.attempts.Load(), "terminal failure must not reach the catalog again")
}
