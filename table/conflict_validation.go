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

// This file is the client-side conflict-validation framework for
// concurrent commits. It lives alongside the catalog-side Requirement
// machinery in requirements.go, and the two serve different roles:
//
//   - A Requirement (requirements.go) is asserted by the catalog on
//     commit. It can only check invariants visible to the catalog
//     (branch heads, schema ids, spec ids, table UUID) and has no
//     access to manifest or data-file content.
//
//   - A validator in this file runs client-side against a freshly
//     loaded Metadata, walks the concurrent snapshots added on the
//     committer's branch since the committer's base, and rejects
//     commits whose semantics would be violated by those concurrent
//     snapshots (e.g. a concurrent append into a partition the
//     committer is overwriting, or a concurrent pos-delete against a
//     file the committer is rewriting).
//
// Both systems cooperate: Requirement ensures the committer's base
// assumption about the branch head still holds, and if it does not
// the retry loop re-fetches metadata; these validators then check
// whether the semantic invariants still hold against the new head.
//
// The validators themselves are unexported: they are producer-facing
// plumbing, not a library API. The only user-visible surface is
// IsolationLevel, the isolation property keys, and the conflict
// error sentinels — mirroring Java's split where validators are
// `protected` on MergingSnapshotProducer and only the inputs and
// outputs are public.

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	iceberginternal "github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table/internal"
)

var errRewriteSourceRemoved = fmt.Errorf("%w: rewrite source file removed", ErrCommitFailed)

func rewriteSourceRemoved(snapshotID int64, path string) error {
	return fmt.Errorf("%w: snapshot %d removed %q after planning", errRewriteSourceRemoved, snapshotID, path)
}

func rewriteSourcePaths(files []iceberg.DataFile) map[string]struct{} {
	paths := make(map[string]struct{}, len(files))
	for _, df := range files {
		paths[df.FilePath()] = struct{}{}
	}

	return paths
}

func validateRewriteConflicts(cc *conflictContext, files []iceberg.DataFile) error {
	if len(files) == 0 || len(cc.concurrent) == 0 {
		return nil
	}
	paths := rewriteSourcePaths(files)
	if err := cc.forEachRemovedDataFile(func(snapshotID int64, path string) error {
		if _, ok := paths[path]; ok {
			return rewriteSourceRemoved(snapshotID, path)
		}

		return nil
	}); err != nil {
		return err
	}

	return validateNoNewDeletesForRewrittenFiles(cc, files)
}

var errSnapshotHistoryIncompleteForRewrite = errors.New(
	"cannot validate compaction: history may be incomplete under REST snapshot-loading-mode=refs; reload with snapshot-loading-mode=all",
)

// validateRewriteFromSnapshot covers changes already visible when the rewrite
// is staged. The transaction's existing validators cover subsequent changes
// discovered during commit retries.
func (t *Transaction) validateRewriteFromSnapshot(ctx context.Context, head *Snapshot, snapshotID *int64, rewrittenFiles []iceberg.DataFile) error {
	if snapshotID == nil || (head != nil && head.SnapshotID == *snapshotID) {
		return nil
	}
	current, err := t.meta.Build()
	if err != nil {
		return err
	}
	fs, err := t.tbl.fsF(ctx)
	if err != nil {
		return err
	}
	cc, err := newConflictContextAt(ctx, current, t.branch, head, snapshotID, fs, true)
	if errors.Is(err, ErrCommitDiverged) && t.tbl.snapshotHistoryRefsOnly && head != nil {
		_, full, loadErr := loadStagedSnapshotHistory(ctx, t.tbl, t.meta, errSnapshotHistoryIncompleteForRewrite, ErrCommitFailed)
		if loadErr != nil {
			return loadErr
		}
		current, err = full.Build()
		if err != nil {
			return err
		}
		cc, err = newConflictContextAt(ctx, current, t.branch, current.SnapshotByID(head.SnapshotID), snapshotID, fs, true)
	}
	if err != nil {
		return err
	}

	return validateRewriteConflicts(cc, rewrittenFiles)
}

// IsolationLevel controls how strictly a commit rejects concurrent
// writes on the same branch. It mirrors
// org.apache.iceberg.IsolationLevel from the Java reference.
type IsolationLevel string

const (
	// IsolationSerializable rejects any concurrent commit that added
	// data files matching the committer's filter since the base
	// snapshot. This is the strongest guarantee: a serializable commit
	// behaves as if it ran in isolation against the base snapshot.
	IsolationSerializable IsolationLevel = "serializable"

	// IsolationSnapshot only rejects concurrent commits that touched
	// files the committer explicitly references (e.g. a position
	// delete whose referenced data file was removed). Concurrent
	// appends into the committer's filter region are allowed.
	IsolationSnapshot IsolationLevel = "snapshot"
)

// Property keys for configuring isolation per write operation. Names
// match the Java TableProperties constants so configs can be ported
// directly between engines.
const (
	// WriteDeleteIsolationLevelKey controls isolation for DeleteFiles
	// and RowDelta eq-delete commits. Default: serializable (matches
	// Java trunk). Older Java releases and some pyiceberg codepaths
	// used "snapshot"; set this property explicitly to snapshot if
	// you are migrating from a pipeline that relied on that behavior.
	WriteDeleteIsolationLevelKey     = "write.delete.isolation-level"
	WriteDeleteIsolationLevelDefault = IsolationSerializable

	// WriteUpdateIsolationLevelKey controls isolation for overwrite /
	// merge commits. Default: serializable (matches Java trunk).
	// Older Java releases and some pyiceberg codepaths used
	// "snapshot"; set this property explicitly to snapshot if you are
	// migrating from a pipeline that relied on that behavior.
	// write.merge.isolation-level is not modeled separately here yet;
	// merge-style producers continue to use write.update.isolation-level.
	WriteUpdateIsolationLevelKey     = "write.update.isolation-level"
	WriteUpdateIsolationLevelDefault = IsolationSerializable
)

// ErrInvalidIsolationLevel is returned when a configured isolation level
// value is invalid. It is terminal for the current commit attempt and does
// not wrap ErrCommitFailed, so config errors are not retried as conflicts.
var ErrInvalidIsolationLevel = errors.New("invalid isolation level")

// readIsolationLevel returns the isolation level for the given
// property key, falling back to defVal when the key is absent.
func readIsolationLevel(props iceberg.Properties, key string, defVal IsolationLevel) (IsolationLevel, error) {
	v, ok := props[key]
	if !ok || v == "" {
		return defVal, nil
	}

	lower := IsolationLevel(strings.ToLower(v))
	switch lower {
	case IsolationSerializable, IsolationSnapshot:
		return lower, nil
	default:
		return defVal, fmt.Errorf("%w: %q for property %q", ErrInvalidIsolationLevel, v, key)
	}
}

// ErrCommitDiverged is returned when the committer's base snapshot is
// no longer on the branch, so conflict validation cannot enumerate
// concurrent snapshots. The committer must refresh and rebuild their
// commit from the new base — naive retry would fail identically.
//
// Unlike ErrConflictingDataFiles and ErrConflictingDeleteFiles,
// ErrCommitDiverged does NOT wrap ErrCommitFailed: it is terminal for
// the current attempt. This mirrors Java's ValidationException, which
// the SnapshotProducer retry machinery does not catch.
var ErrCommitDiverged = errors.New("commit diverged: base snapshot is no longer on the branch")

// ErrConflictingDataFiles is returned when a concurrent commit added data
// files that satisfy the committer's conflict filter. It wraps ErrCommitFailed:
// a new transaction built from a reloaded table may succeed.
var ErrConflictingDataFiles = fmt.Errorf("%w: concurrent data files added", ErrCommitFailed)

// ErrDuplicateDataFiles is returned when a RowDelta adds the same data file
// path twice or when a retry finds a concurrent addition of that path still
// live. It does not wrap ErrCommitFailed: refreshing the table alone cannot
// resolve a collision. The caller must use a different data file path.
var ErrDuplicateDataFiles = errors.New("duplicate data file path")

// ErrConflictingDeleteFiles is returned when a concurrent commit added
// delete files that could mask rows the committer is writing or replacing.
// It wraps ErrCommitFailed: a new transaction built from a reloaded table
// may succeed.
var ErrConflictingDeleteFiles = fmt.Errorf("%w: concurrent delete files added", ErrCommitFailed)

// ErrDataFilesMissing is returned when data files the committer
// explicitly references (e.g. the target of a position delete) are
// not live, for example because a concurrent commit removed them or an
// operation staged earlier in the same transaction did. The same delete
// can never apply, so retrying it cannot succeed: the caller must
// rebuild the delete against the current table.
//
// Like ErrCommitDiverged, it does NOT wrap ErrCommitFailed, and when
// Transaction.Commit fails with it the error also matches
// ErrTransactionUnusable. This mirrors Java's ValidationException,
// which the SnapshotProducer retry machinery does not catch.
var ErrDataFilesMissing = errors.New("referenced data files missing")

// conflictContext carries the inputs every validator needs: the
// latest catalog state (current) and the filesystem used to read
// manifest content on demand. Build it with newConflictContext.
//
// A validator inspects snapshots committed on the committer's branch
// between the writer's base and the current head. When both metadata
// values refer to the same snapshot on the branch, there are no
// concurrent commits and validators return nil without reading
// manifests.
//
// The metadata and concurrent-snapshot walk are fixed once constructed — do
// NOT reuse the same context across retry attempts that re-fetch catalog
// state, because both the walk and its read caches would become stale. There
// is deliberately no Refresh or mutator method; a refresh must flow as a
// fresh call to newConflictContext(newBase, newCurrent, ...).
type conflictContext struct {
	ctx           context.Context
	current       Metadata
	branch        string
	fs            iceio.IO
	caseSensitive bool

	// Resolved once; subsequent validator calls reuse the walk.
	concurrent []Snapshot

	// Lazily caches raw manifest bytes for this validation attempt. The
	// cache is intentionally scoped to the context because all validators
	// inspect the same immutable metadata snapshot, while ManifestFile.Entries
	// still performs descriptor-specific inheritance for each logical read.
	manifestIO *conflictManifestIO

	// Parsed manifest-list descriptors are also shared across validators.
	manifestLists map[int64]conflictManifestList
}

type conflictManifestList struct {
	manifests []iceberg.ManifestFile
	err       error
}

const maxConflictManifestCacheBytes = 64 << 20

var errConflictManifestIOReadOnly = errors.New("conflict manifest IO is read-only")

// conflictManifestIO is a read-through cache used only while conflict
// validators inspect one conflictContext. Manifest files are immutable after
// they are committed, so the same path can be safely served from the cached
// bytes to later validators without reopening the backing object store.
//
// The cache stores raw bytes instead of decoded entries. The first read still
// streams from the backing IO and is recorded only when it has consumed the
// size reported by Stat, so an early validator exit does not cache a partial
// manifest. The cache is bounded per validation attempt; reads after the
// bound fall through to the backing IO. Later reads stream decoded entries
// from completed bytes and let each ManifestFile descriptor apply its own
// inheritance metadata.
type conflictManifestIO struct {
	base        iceio.IO
	files       map[string][]byte
	cachedBytes int64
}

func newConflictManifestIO(base iceio.IO) *conflictManifestIO {
	return &conflictManifestIO{
		base:  base,
		files: make(map[string][]byte),
	}
}

func (c *conflictManifestIO) Open(ctx context.Context, name string) (iceio.File, error) {
	if data, ok := c.files[name]; ok {
		return newConflictManifestFile(name, data), nil
	}

	f, err := c.base.Open(ctx, name)
	if err != nil {
		return nil, err
	}
	if c.cachedBytes >= maxConflictManifestCacheBytes {
		return f, nil
	}

	info, statErr := f.Stat()
	if statErr != nil || info == nil || info.Size() < 0 {
		if statIO, ok := c.base.(iceio.StatIO); ok {
			info, statErr = statIO.Stat(ctx, name)
		}
	}
	if statErr != nil || info == nil || info.Size() < 0 {
		return f, nil
	}

	return &conflictManifestRecordingFile{
		base:         f,
		cache:        c,
		name:         name,
		expectedSize: info.Size(),
		cacheLimit:   maxConflictManifestCacheBytes - c.cachedBytes,
		cacheable:    true,
		complete:     info.Size() == 0,
	}, nil
}

func (c *conflictManifestIO) Remove(context.Context, string) error {
	return errConflictManifestIOReadOnly
}

func (c *conflictManifestIO) Stat(ctx context.Context, name string) (fs.FileInfo, error) {
	if data, ok := c.files[name]; ok {
		return conflictManifestFileInfo{name: name, size: int64(len(data))}, nil
	}

	if statIO, ok := c.base.(iceio.StatIO); ok {
		return statIO.Stat(ctx, name)
	}

	f, err := c.Open(ctx, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	return f.Stat()
}

type conflictManifestFile struct {
	*bytes.Reader
	name string
	size int64
}

func newConflictManifestFile(name string, data []byte) *conflictManifestFile {
	return &conflictManifestFile{
		Reader: bytes.NewReader(data),
		name:   name,
		size:   int64(len(data)),
	}
}

func (f *conflictManifestFile) Close() error { return nil }

func (f *conflictManifestFile) Stat() (fs.FileInfo, error) {
	return conflictManifestFileInfo{name: f.name, size: f.size}, nil
}

type conflictManifestRecordingFile struct {
	base         iceio.File
	cache        *conflictManifestIO
	name         string
	expectedSize int64
	cacheLimit   int64
	data         []byte
	cacheable    bool
	complete     bool
}

func (f *conflictManifestRecordingFile) Read(p []byte) (int, error) {
	n, err := f.base.Read(p)
	if f.cacheable && n > 0 {
		if int64(len(f.data))+int64(n) > f.cacheLimit {
			f.cacheable = false
			f.data = nil
		} else {
			f.data = append(f.data, p[:n]...)
			f.complete = int64(len(f.data)) == f.expectedSize
		}
	}

	return n, err
}

func (f *conflictManifestRecordingFile) ReadAt(p []byte, offset int64) (int, error) {
	f.disableCaching()

	return f.base.ReadAt(p, offset)
}

func (f *conflictManifestRecordingFile) Seek(offset int64, whence int) (int64, error) {
	f.disableCaching()

	return f.base.Seek(offset, whence)
}

func (f *conflictManifestRecordingFile) Stat() (fs.FileInfo, error) {
	return f.base.Stat()
}

func (f *conflictManifestRecordingFile) Close() error {
	err := f.base.Close()
	if err == nil && f.cacheable && f.complete && int64(len(f.data)) == f.expectedSize {
		f.cache.files[f.name] = f.data
		f.cache.cachedBytes += int64(len(f.data))
	}

	return err
}

func (f *conflictManifestRecordingFile) disableCaching() {
	f.cacheable = false
	f.complete = false
	f.data = nil
}

var (
	_ iceio.IO   = (*conflictManifestIO)(nil)
	_ iceio.File = (*conflictManifestFile)(nil)
	_ iceio.File = (*conflictManifestRecordingFile)(nil)
)

type conflictManifestFileInfo struct {
	name string
	size int64
}

func (f conflictManifestFileInfo) Name() string       { return f.name }
func (f conflictManifestFileInfo) Size() int64        { return f.size }
func (f conflictManifestFileInfo) Mode() fs.FileMode  { return 0 }
func (f conflictManifestFileInfo) ModTime() time.Time { return time.Time{} }
func (f conflictManifestFileInfo) IsDir() bool        { return false }
func (f conflictManifestFileInfo) Sys() any           { return nil }

func (c *conflictContext) manifestReadIO() *conflictManifestIO {
	if c.manifestIO == nil {
		c.manifestIO = newConflictManifestIO(c.fs)
	}

	return c.manifestIO
}

func (c *conflictContext) manifestsFor(snap Snapshot) ([]iceberg.ManifestFile, error) {
	if c.manifestLists == nil {
		c.manifestLists = make(map[int64]conflictManifestList)
	}
	if cached, ok := c.manifestLists[snap.SnapshotID]; ok {
		return cached.manifests, cached.err
	}

	manifests, err := snap.Manifests(c.ctx, c.fs)
	c.manifestLists[snap.SnapshotID] = conflictManifestList{manifests: manifests, err: err}

	return manifests, err
}

// newConflictContext builds a validation context for the given
// branch. It walks the ancestry of the branch's current head back to
// the writer's base snapshot to enumerate concurrent commits.
//
// caseSensitive is the default used by validators that do not carry an
// operation-specific setting. Validators for filters with their own binding
// option must use that option so partition-spec projection resolves the same
// column identifiers used when the operation was staged.
//
// When base and current point at the same snapshot on the branch, the
// returned context has no concurrent snapshots and validators that
// inspect them short-circuit to nil; validateDataFilesExist still reads
// the branch head. When the base snapshot is no longer on the
// branch (divergent commit, expired base), newConflictContext returns
// ErrCommitDiverged; the commit cannot be safely revalidated without
// a refresh-and-rebuild.
func newConflictContext(ctx context.Context, base, current Metadata, branch string, fs iceio.IO, caseSensitive bool) (*conflictContext, error) {
	var baseID *int64
	if baseHead := base.SnapshotByName(branch); baseHead != nil {
		baseID = &baseHead.SnapshotID
	}

	return newConflictContextAt(ctx, current, branch, current.SnapshotByName(branch), baseID, fs, caseSensitive)
}

// newConflictContextAt walks from the head the operation will inherit to the
// snapshot its reads were based on.
func newConflictContextAt(ctx context.Context, current Metadata, branch string, currentHead *Snapshot, baseID *int64, fs iceio.IO, caseSensitive bool) (*conflictContext, error) {
	if currentHead == nil {
		// Branch does not exist on the current side — either it was
		// deleted concurrently or the writer is creating it. Treat as
		// divergent; refresh-and-replay will decide.
		return nil, fmt.Errorf("%w: branch %q missing on current metadata", ErrCommitDiverged, branch)
	}

	if baseID == nil {
		// Writer's base has no view of this branch (empty table or
		// branch created concurrently). Every snapshot now reachable
		// from the branch head is concurrent relative to base.
		// Truncation (missing intermediate, cycle) is treated as
		// divergent for the same reason AncestorsBetween's
		// baseFound=false is: an under-counted concurrent list silently
		// hides conflicts.
		concurrent, complete := AncestorsOfChecked(currentHead.SnapshotID, current.SnapshotByID)
		if !complete {
			return nil, fmt.Errorf("%w: ancestry walk from %d on %s truncated; no base snapshot to bound against",
				ErrCommitDiverged, currentHead.SnapshotID, branch)
		}

		return &conflictContext{
			ctx:           ctx,
			current:       current,
			branch:        branch,
			fs:            fs,
			caseSensitive: caseSensitive,
			concurrent:    concurrent,
		}, nil
	}

	concurrent, baseFound := AncestorsBetween(currentHead.SnapshotID, *baseID, current.SnapshotByID)
	if !baseFound {
		return nil, fmt.Errorf("%w: base snapshot %d not found in %s ancestry from %d",
			ErrCommitDiverged, *baseID, branch, currentHead.SnapshotID)
	}

	return &conflictContext{
		ctx:           ctx,
		current:       current,
		branch:        branch,
		fs:            fs,
		caseSensitive: caseSensitive,
		concurrent:    concurrent,
	}, nil
}

// forEachEntryInSnapshot visits entries in the selected manifest content
// whose status is included and whose entry snapshot ID matches
// snap. Entry snapshot IDs provide attribution across manifest rewrites,
// which may carry entries from an earlier snapshot in a newer manifest.
//
// The visitor returns early if the callback returns a non-nil error.
func (c *conflictContext) forEachEntryInSnapshot(
	snap Snapshot,
	content iceberg.ManifestContent,
	includeAdded, includeDeleted bool,
	visit func(Snapshot, iceberg.ManifestEntry) error,
) error {
	manifests, err := c.manifestsFor(snap)
	if err != nil {
		return fmt.Errorf("loading entries for concurrent snapshot %d: %w", snap.SnapshotID, err)
	}
	for _, mf := range manifests {
		if content >= 0 && mf.ManifestContent() != content {
			continue
		}
		if !includeAdded && mf.DeletedDataFiles() == 0 {
			continue
		}

		for entry, err := range mf.Entries(c.ctx, c.manifestReadIO(), false) {
			if err != nil {
				return fmt.Errorf("loading entries for concurrent snapshot %d: %w", snap.SnapshotID, err)
			}
			status := entry.Status()
			if entry.SnapshotID() != snap.SnapshotID ||
				((!includeAdded || status != iceberg.EntryStatusADDED) &&
					(!includeDeleted || status != iceberg.EntryStatusDELETED)) {
				continue
			}
			if err := visit(snap, entry); err != nil {
				return err
			}
		}
	}

	return nil
}

// forEachAddedEntry visits every ADDED entry attributed to a concurrent
// snapshot. A manifest rewrite may carry an entry from an earlier snapshot,
// so attribution uses the entry snapshot ID instead of the manifest snapshot ID.
func (c *conflictContext) forEachAddedEntry(content iceberg.ManifestContent, visit func(Snapshot, iceberg.ManifestEntry) error) error {
	for _, snap := range c.concurrent {
		if err := c.forEachEntryInSnapshot(snap, content,
			/* includeAdded */ true,
			/* includeDeleted */ false,
			visit); err != nil {
			return err
		}
	}

	return nil
}

// forEachChangedEntryInSnapshot visits ADDED and DELETED entries attributed
// to snap. Both statuses are needed when resolving whether a path added by a
// concurrent snapshot remains live.
func (c *conflictContext) forEachChangedEntryInSnapshot(
	snap Snapshot,
	content iceberg.ManifestContent,
	visit func(Snapshot, iceberg.ManifestEntry) error,
) error {
	return c.forEachEntryInSnapshot(snap, content,
		/* includeAdded */ true,
		/* includeDeleted */ true,
		visit)
}

func (c *conflictContext) forEachRemovedDataFile(visit func(snapshotID int64, path string) error) error {
	for _, snap := range c.concurrent {
		if err := c.forEachEntryInSnapshot(snap, iceberg.ManifestContentData,
			/* includeAdded */ false,
			/* includeDeleted */ true,
			func(snap Snapshot, entry iceberg.ManifestEntry) error {
				return visit(snap.SnapshotID, entry.DataFile().FilePath())
			}); err != nil {
			return err
		}
	}

	return nil
}

// validateDataFilesExist verifies that every file path in
// referencedPaths is still a live data file on the current branch head.
// Files the transaction stages are not on the head yet, so callers pass
// only the paths Transaction.headDataFiles returns when the delete is staged.
// This is the check a position-delete commit performs to prove the
// files it references have not been removed by a concurrent commit
// (at which point the pos-delete would apply to rewritten data and
// produce incorrect results).
//
// A file counts as present only if the head carries a non-deleted entry
// (ADDED or EXISTING) for it. A DELETED entry — left behind by a
// concurrent compaction or overwrite that rewrote the file — does NOT
// satisfy existence: the rows moved to a new file, so the pos-delete is
// orphaned and the commit must be rejected. This mirrors Java's
// MergingSnapshotProducer, which treats a concurrently-deleted entry for
// a referenced path as a conflict.
//
// Returns ErrDataFilesMissing listing the first few missing paths.
// It is unrecoverable: the transaction cannot be committed again, and
// the committer must rebuild the delete against the current
// snapshot's data files.
//
// Cost is O(all data manifests × all entries) regardless of
// len(referencedPaths); callers MUST batch referenced paths into a
// single call rather than calling once per path.
func validateDataFilesExist(cc *conflictContext, referencedPaths []string) error {
	return validateDataFilesExistMatchingDeletes(cc, referencedPaths, nil)
}

// validateDataFilesExistMatchingDeletes is validateDataFilesExist that also
// checks each live data file it finds against the added delete files deletes
// scopes to it (keyed by data file path) with validateDeletesMatchDataFile,
// so the partition check shares the same manifest walk.
func validateDataFilesExistMatchingDeletes(cc *conflictContext, referencedPaths []string, deletes map[string][]iceberg.DataFile) error {
	if len(referencedPaths) == 0 {
		return nil
	}
	needed := make(map[string]struct{}, len(referencedPaths))
	for _, p := range referencedPaths {
		needed[p] = struct{}{}
	}

	head := cc.current.SnapshotByName(cc.branch)
	if head == nil {
		return fmt.Errorf("%w: branch %q missing on current metadata", ErrCommitDiverged, cc.branch)
	}

	manifests, err := cc.manifestsFor(*head)
	if err != nil {
		return fmt.Errorf("iterating data files for current head %d: %w", head.SnapshotID, err)
	}
	for _, mf := range manifests {
		if mf.ManifestContent() != iceberg.ManifestContentData {
			continue
		}
		for entry, err := range mf.Entries(cc.ctx, cc.manifestReadIO(), false) {
			if err != nil {
				return fmt.Errorf("iterating data files for current head %d: %w", head.SnapshotID, err)
			}
			// A DELETED entry means the file was removed (e.g. rewritten by a
			// concurrent compaction); it is no longer live data a pos-delete can
			// apply to, so it does not satisfy existence.
			if entry.Status() == iceberg.EntryStatusDELETED {
				continue
			}
			data := entry.DataFile()
			if err := validateDeletesMatchDataFile(data, deletes[data.FilePath()]); err != nil {
				return err
			}
			delete(needed, data.FilePath())
		}
		if len(needed) == 0 {
			return nil
		}
	}

	if len(needed) == 0 {
		return nil
	}

	missing := make([]string, 0, len(needed))
	for p := range needed {
		missing = append(missing, p)
	}

	return dataFilesMissingError(missing, "missing")
}

// validateNoConcurrentDVs returns an error wrapping ErrConflictingDeleteFiles
// if a concurrently committed snapshot added a deletion vector for a data file
// in targets. hint ends the error message. Errors reading the concurrent
// snapshots' manifests are returned without ErrConflictingDeleteFiles.
func validateNoConcurrentDVs(cc *conflictContext, targets map[string]struct{}, hint string) error {
	if len(targets) == 0 {
		return nil
	}

	return cc.forEachAddedEntry(iceberg.ManifestContentDeletes, func(snap Snapshot, entry iceberg.ManifestEntry) error {
		df := entry.DataFile()
		ref := explicitReferencedDataFile(df)
		if !IsDeletionVector(df) || ref == "" {
			return nil
		}
		if _, ok := targets[ref]; ok {
			return fmt.Errorf("%w: cannot add a deletion vector for data file %s: concurrent snapshot %d committed a live deletion vector %s for it; %s",
				ErrConflictingDeleteFiles, ref, snap.SnapshotID, df.FilePath(), hint)
		}

		return nil
	})
}

// headDataFiles returns the paths in referenced that a delete staged next must still
// find live on the branch head when the transaction commits (validateDataFilesExist).
// It replays, oldest first, the data files added and removed by the staged snapshots
// the delete is layered on (its parent and the parent's staged ancestors, a chain a
// rollback can shorten), then sorts each referenced file into one case:
//   - added by those snapshots or in added (the delete's own data files), and not
//     removed since: left out, as no concurrent commit can remove an uncommitted file;
//   - removed by those snapshots: rejected with ErrDataFilesMissing, as it would be
//     across separate commits;
//   - anything else: returned for the head check, which also rejects a file that only
//     a later snapshot adds, since the delete would carry the lower sequence number.
//
// A retry sees the same changes: it reuses the staged snapshots' added manifests and
// fails if a file one of them removes is gone from the fresh parent (checkRemovedFiles).
func (t *Transaction) headDataFiles(ctx context.Context, fs iceio.IO, referenced []string, added []iceberg.DataFile) ([]string, error) {
	if len(referenced) == 0 {
		return nil, nil
	}
	meta, err := t.txnMeta()
	if err != nil {
		return nil, err
	}

	staged := make(map[int64]*addSnapshotUpdate)
	for _, u := range meta.updates {
		if su, ok := u.(*addSnapshotUpdate); ok {
			staged[su.Snapshot.SnapshotID] = su
		}
	}
	// A parent is always added before its child, so the walk ends at the first
	// snapshot this transaction did not stage.
	var chain []*addSnapshotUpdate
	if parent := t.planningSnapshot(meta); parent != nil {
		for su, ok := staged[parent.SnapshotID]; ok; {
			chain = append(chain, su)
			if su.Snapshot.ParentSnapshotID == nil {
				break
			}
			su, ok = staged[*su.Snapshot.ParentSnapshotID]
		}
	}
	slices.Reverse(chain)

	live := make(map[string]struct{}, len(added))
	removed := make(map[string]struct{})
	for _, su := range chain {
		id := su.Snapshot.SnapshotID
		manifests, err := su.Snapshot.Manifests(ctx, fs)
		if err != nil {
			return nil, fmt.Errorf("iterating data files removed by staged snapshot %d: %w", id, err)
		}
		for _, mf := range manifests {
			// Only data manifests this snapshot wrote can hold its tombstones; inherited
			// ones restate the head (re-read at commit) and the snapshots replayed before it.
			if mf.ManifestContent() != iceberg.ManifestContentData || mf.SnapshotID() != id || mf.DeletedDataFiles() == 0 {
				continue
			}
			for entry, err := range mf.Entries(ctx, fs, false) {
				if err != nil {
					return nil, fmt.Errorf("iterating data files removed by staged snapshot %d: %w", id, err)
				}
				if entry.Status() == iceberg.EntryStatusDELETED && entry.SnapshotID() == id {
					path := entry.DataFile().FilePath()
					delete(live, path)
					removed[path] = struct{}{}
				}
			}
		}

		for _, mf := range su.ownManifests {
			if mf.ManifestContent() != iceberg.ManifestContentData {
				continue
			}
			for entry, err := range mf.Entries(ctx, fs, true) {
				if err != nil {
					return nil, fmt.Errorf("iterating data files added by staged snapshot %d: %w", id, err)
				}
				path := entry.DataFile().FilePath()
				live[path] = struct{}{}
			}
		}
	}
	for _, df := range added {
		live[df.FilePath()] = struct{}{}
	}

	head := make([]string, 0, len(referenced))
	var missing []string
	for _, path := range referenced {
		// Not committed yet, so no concurrent commit can remove it.
		if _, ok := live[path]; ok {
			continue
		}
		if _, ok := removed[path]; ok {
			missing = append(missing, path)

			continue
		}
		head = append(head, path)
	}
	if len(missing) > 0 {
		return nil, dataFilesMissingError(missing, "removed earlier in this transaction")
	}

	return head, nil
}

// dataFilesMissingError reports the referenced data files a delete cannot apply to,
// naming the first few in path order; state says what became of them.
func dataFilesMissingError(missing []string, state string) error {
	sort.Strings(missing)
	sample := missing
	if len(sample) > 5 {
		sample = sample[:5]
	}

	return fmt.Errorf("%w: %d files %s, e.g. %v", ErrDataFilesMissing, len(missing), state, sample)
}

// validateAddedDataFilesMatchingFilter returns an error if any
// concurrent snapshot added a data file whose partition satisfies the
// given filter. Overwrite and delete operations that declare a
// predicate call this so that a concurrent append into the same
// partition is rejected before the commit overwrites it.
//
// The check runs in three layers:
//  1. A manifest-level partition-summary evaluator prunes manifests
//     whose summaries cannot overlap the filter.
//  2. Inside surviving manifests, every ADDED entry attributed to the
//     concurrent snapshot is evaluated against a per-spec partition
//     evaluator on its partition tuple, so a manifest whose summary
//     straddles the filter only triggers a conflict when at least
//     one actual added file's partition value satisfies the filter.
//  3. The surviving files are evaluated against their column metrics so
//     files whose bounds cannot match the filter are ignored.
func validateAddedDataFilesMatchingFilter(
	cc *conflictContext, filter iceberg.BooleanExpression, caseSensitive bool,
) error {
	if len(cc.concurrent) == 0 {
		return nil
	}
	if filter == nil {
		filter = iceberg.AlwaysTrue{}
	}

	// Per-spec projected filter, memoized per spec id. Concurrent
	// snapshots may have been written against different spec ids
	// after a spec evolution, so each needs its own projection.
	// Reuses the same projection/evaluator helpers the scanner uses
	// (buildPartitionProjection, buildManifestEvaluator,
	// buildPartitionEvaluator) so there is one code path that pruning
	// semantics flow through.
	partitionFilters := newKeyDefaultMapWrapErr(func(specID int) (iceberg.BooleanExpression, error) {
		return buildPartitionProjection(specID, cc.current, cc.current.CurrentSchema(), filter, caseSensitive)
	})
	manifestEvals := newKeyDefaultMapWrapErr(func(specID int) (func(iceberg.ManifestFile) (bool, error), error) {
		return buildManifestEvaluator(specID, cc.current, cc.current.CurrentSchema(), partitionFilters, caseSensitive)
	})
	partitionEvals := newKeyDefaultMapWrapErr(func(specID int) (func(iceberg.DataFile) (bool, error), error) {
		return buildPartitionEvaluator(specID, cc.current, cc.current.CurrentSchema(), partitionFilters, caseSensitive)
	})
	// Eval copies each file's metrics into fresh evaluator state, so this
	// evaluator can be reused across concurrent manifests.
	// includeEmptyFiles=false is intentional: an empty file has no rows that
	// can match the filter and must not create a conflict.
	metricsEval, err := newInclusiveMetricsEvaluator(cc.current.CurrentSchema(), filter, caseSensitive, false)
	if err != nil {
		return fmt.Errorf("failed to build metrics evaluator: %w", err)
	}

	for _, snap := range cc.concurrent {
		manifests, err := cc.manifestsFor(snap)
		if err != nil {
			return fmt.Errorf("loading manifests for concurrent snapshot %d: %w", snap.SnapshotID, err)
		}
		for _, mf := range manifests {
			if mf.ManifestContent() != iceberg.ManifestContentData {
				continue
			}

			mEval, err := manifestEvals.Get(int(mf.PartitionSpecID()))
			if err != nil {
				return fmt.Errorf("failed to build manifest evaluator for spec %d: %w", mf.PartitionSpecID(), err)
			}
			keep, err := mEval(mf)
			if err != nil {
				return err
			}
			if !keep {
				continue
			}

			pEval, err := partitionEvals.Get(int(mf.PartitionSpecID()))
			if err != nil {
				return fmt.Errorf("failed to build partition evaluator for spec %d: %w", mf.PartitionSpecID(), err)
			}
			for e, err := range mf.Entries(cc.ctx, cc.manifestReadIO(), false) {
				if err != nil {
					return fmt.Errorf("reading entries from manifest %s: %w", mf.FilePath(), err)
				}
				if e.Status() != iceberg.EntryStatusADDED || e.SnapshotID() != snap.SnapshotID {
					continue
				}
				matches, err := pEval(e.DataFile())
				if err != nil {
					return err
				}
				if !matches {
					continue
				}
				matches, err = metricsEval(e.DataFile())
				if err != nil {
					return fmt.Errorf("evaluating metrics for data file %s: %w", e.DataFile().FilePath(), err)
				}
				if !matches {
					continue
				}

				return fmt.Errorf("%w: snapshot %d added data file %s matching filter %s",
					ErrConflictingDataFiles, snap.SnapshotID, e.DataFile().FilePath(), filter)
			}
		}
	}

	return nil
}

// validateNoConflictingDataFiles is the serializable-isolation check
// used by RowDelta and other delete operations. It rejects the commit
// if any concurrent snapshot added data files into the partition(s)
// the committer is modifying.
//
// Under IsolationSnapshot this validator is a no-op: concurrent
// appends are allowed and will simply land in the same partition
// alongside the new deletes.
func validateNoConflictingDataFiles(cc *conflictContext, filter iceberg.BooleanExpression, level IsolationLevel) error {
	if level != IsolationSerializable {
		return nil
	}

	return validateAddedDataFilesMatchingFilter(cc, filter, cc.caseSensitive)
}

// validateNoConflictingDataFilesInPartitions is like
// validateNoConflictingDataFiles but scoped to the partitions touched
// by equality-delete files. It builds an OR-of-equalities filter from
// the provided partition tuples and delegates to
// validateAddedDataFilesMatchingFilter, which performs per-spec
// projection, manifest-summary pruning, and type-aware evaluation via
// iceberg.Literal — making it safe for UUID, decimal, binary, fixed,
// and future partition types, and correct across partition-spec
// evolution because each concurrent manifest is projected against its
// own spec ID.
//
// Callers are responsible for ensuring the table is partitioned
// (i.e. at least one partition field exists) before calling this
// function. For unpartitioned tables, call
// validateNoConflictingDataFiles(ctx, iceberg.AlwaysTrue{}, level)
// directly.
//
// Under IsolationSnapshot this validator is a no-op.
func validateNoConflictingDataFilesInPartitions(cc *conflictContext, eqDeleteFiles []iceberg.DataFile, level IsolationLevel) error {
	if level != IsolationSerializable {
		return nil
	}

	if len(cc.concurrent) == 0 || len(eqDeleteFiles) == 0 {
		return nil
	}

	filter, err := eqDeletePartitionsToFilter(eqDeleteFiles, cc.current)
	if err != nil {
		return fmt.Errorf("building partition conflict filter: %w", err)
	}

	return validateNoConflictingDataFiles(cc, filter, level)
}

type equalityDeletePartitionSpecInfo struct {
	fields       map[int]iceberg.PartitionField
	sourceFields map[int]equalityDeleteSourceFieldInfo
}

type equalityDeleteSourceFieldInfo struct {
	name      string
	fieldType iceberg.Type
}

// NaNs are not equal to themselves as Go map keys, while the existing
// equality evaluator compares two NaNs as equal. Binary sets use hash keys,
// which can collide, so retain individual predicates for those values too.
// Keep literals that require a cast on the equality path.
func equalityDeleteLiteralCanUseSet(lit iceberg.Literal, fieldType iceberg.Type) bool {
	switch value := lit.(type) {
	case iceberg.Float32Literal:
		return !math.IsNaN(float64(value)) && lit.Type().Equals(fieldType)
	case iceberg.Float64Literal:
		return !math.IsNaN(float64(value)) && lit.Type().Equals(fieldType)
	case iceberg.DecimalLiteral:
		// DecimalLiteral.Type reports a placeholder precision of 9.
		// Equal scales bind without conversion for any declared precision.
		decimalType, ok := fieldType.(iceberg.DecimalType)

		return ok && value.Scale == decimalType.Scale()
	case iceberg.BoolLiteral, iceberg.Int32Literal, iceberg.Int64Literal,
		iceberg.DateLiteral, iceberg.TimeLiteral, iceberg.TimestampLiteral,
		iceberg.TimestampNsLiteral, iceberg.StringLiteral, iceberg.UUIDLiteral:
		return lit.Type().Equals(fieldType)
	default:
		return false
	}
}

type equalityDeleteIdentityGroupKey struct {
	specID  int
	fieldID int
}

type equalityDeleteIdentityGroup struct {
	fieldName string
	index     int
	literals  []iceberg.Literal
}

// balancedConflictDisjunction combines partition terms pairwise so the OR
// expression tree has logarithmic depth while preserving term order.
func balancedConflictDisjunction(terms []iceberg.BooleanExpression) iceberg.BooleanExpression {
	if len(terms) == 0 {
		return iceberg.AlwaysTrue{}
	}
	for len(terms) > 1 {
		next := terms[:0]
		for i := 0; i < len(terms); i += 2 {
			if i+1 == len(terms) {
				next = append(next, terms[i])
			} else {
				next = append(next, iceberg.NewOr(terms[i], terms[i+1]))
			}
		}
		terms = next
	}

	return terms[0]
}

// eqDeletePartitionsToFilter converts equality-delete data files into an
// OR-of-ANDs BooleanExpression in row (source) space, suitable for passing
// to validateAddedDataFilesMatchingFilter.
//
// For each distinct (spec ID, partition) tuple it resolves each partition
// field ID to the source schema field name via the file's partition spec, then
// builds an EqualTo predicate using Reference(sourceFieldName). Multiple
// fields within one partition are AND-ed; multiple partitions are OR-ed.
//
// The resulting expression is projected per-concurrent-manifest's spec ID
// inside validateAddedDataFilesMatchingFilter (via buildPartitionProjection),
// ensuring correct conflict detection even after partition-spec evolution.
//
// An empty partition tuple (unpartitioned delete) returns AlwaysTrue so the
// caller falls back to the conservative full-table scan. Callers should
// normally guard against calling this function for unpartitioned tables (see
// RowDelta.validate).
func eqDeletePartitionsToFilter(files []iceberg.DataFile, meta Metadata) (iceberg.BooleanExpression, error) {
	terms := make([]iceberg.BooleanExpression, 0, len(files))
	specInfoByID := make(map[int]*equalityDeletePartitionSpecInfo)
	var identityGroups map[equalityDeleteIdentityGroupKey]*equalityDeleteIdentityGroup
	var groups []*equalityDeleteIdentityGroup
	seen := make(map[string]struct{}, len(files))
	var currentSchema *iceberg.Schema

	for _, f := range files {
		p := iceberginternal.BorrowedDataFilePartition(f)
		if len(p) == 0 {
			return iceberg.AlwaysTrue{}, nil
		}

		specID := int(f.SpecID())
		specInfo, ok := specInfoByID[specID]
		if !ok {
			spec := meta.PartitionSpecByID(specID)
			if spec == nil {
				return nil, fmt.Errorf("partition spec ID %d not found in metadata", f.SpecID())
			}

			specInfo = &equalityDeletePartitionSpecInfo{
				fields:       make(map[int]iceberg.PartitionField, spec.NumFields()),
				sourceFields: make(map[int]equalityDeleteSourceFieldInfo, spec.NumFields()),
			}
			for _, pf := range spec.Fields() {
				specInfo.fields[pf.FieldID] = pf
			}
			specInfoByID[specID] = specInfo
		}

		// Sort partition field IDs for deterministic expression order.
		fieldIDs := make([]int, 0, len(p))
		for id := range p {
			fieldIDs = append(fieldIDs, id)
		}
		sort.Ints(fieldIDs)

		// Non-identity transforms (bucket, day, hour, truncate, year, month) store
		// post-transform values in DataFile.Partition(). Building a row-space predicate
		// with those values would cause validateAddedDataFilesMatchingFilter to
		// re-apply the transform, producing wrong matches (double-transformation).
		// Fall back to AlwaysTrue (conservative: treat the eq-delete as table-wide)
		// until a full PartitionSet-style partition-space approach is added.
		identityOnly := true
		for _, fid := range fieldIDs {
			if pf, ok := specInfo.fields[fid]; ok {
				if _, isIdentity := pf.Transform.(iceberg.IdentityTransform); !isIdentity {
					identityOnly = false

					break
				}
			}
		}
		if !identityOnly {
			return iceberg.AlwaysTrue{}, nil
		}

		// canonicalPartitionKey is injective for the supported partition values
		// and includes the spec ID. If a custom Literal implementation is not
		// part of that closed set, skip deduplication and let the existing literal
		// conversion below preserve its behavior.
		if key, err := canonicalPartitionKey(f.SpecID(), p); err == nil {
			if _, duplicate := seen[key]; duplicate {
				continue
			}
			seen[key] = struct{}{}
		}

		conjuncts := make([]iceberg.BooleanExpression, 0, len(p))
		grouped := false
		for _, partFieldID := range fieldIDs {
			pf, ok := specInfo.fields[partFieldID]
			if !ok {
				return nil, fmt.Errorf("partition field ID %d not found in spec %d", partFieldID, f.SpecID())
			}

			// Resolve each source field at most once per partition spec. The
			// current schema is cloned lazily, and only once for this filter.
			sourceField, resolved := specInfo.sourceFields[partFieldID]
			if !resolved {
				if currentSchema == nil {
					currentSchema = meta.CurrentSchema()
				}
				field, found := currentSchema.FindFieldByID(pf.FirstSourceID())
				if !found {
					return nil, fmt.Errorf("source field ID %d (partition field %q) not found in schema", pf.FirstSourceID(), pf.Name)
				}
				name, ok := currentSchema.FindColumnName(pf.FirstSourceID())
				resolvedField, resolved := currentSchema.FindFieldByName(name)
				if !ok || !resolved || resolvedField.ID != pf.FirstSourceID() {
					// A path that cannot uniquely name its source must not narrow
					// conflict validation to a different field.
					return iceberg.AlwaysTrue{}, nil
				}
				sourceField = equalityDeleteSourceFieldInfo{name: name, fieldType: field.Type}
				specInfo.sourceFields[partFieldID] = sourceField
			}

			value := p[partFieldID]
			if value == nil {
				conjuncts = append(conjuncts, iceberg.IsNull(iceberg.Reference(sourceField.name)))

				continue
			}

			lit, err := internal.LiteralForPartitionValue(value)
			if err != nil {
				return nil, fmt.Errorf("partition field %q: %w", sourceField.name, err)
			}

			// x = NaN is never true and Bind rejects a NaN literal, so a NaN
			// partition value matches through IsNaN, as in
			// internal.BuildPartitionMatchPredicate. The value is checked after
			// conversion to the source type, which also catches a string that
			// casts to NaN.
			if isNaNPartitionLiteral(lit, sourceField.fieldType) {
				conjuncts = append(conjuncts, iceberg.IsNaN(iceberg.Reference(sourceField.name)))

				continue
			}

			// Keep values needing a cast on the equality path.
			if len(fieldIDs) == 1 && equalityDeleteLiteralCanUseSet(lit, sourceField.fieldType) {
				key := equalityDeleteIdentityGroupKey{specID: specID, fieldID: partFieldID}
				group := identityGroups[key]
				if group == nil {
					if identityGroups == nil {
						identityGroups = make(map[equalityDeleteIdentityGroupKey]*equalityDeleteIdentityGroup)
					}
					group = &equalityDeleteIdentityGroup{fieldName: sourceField.name, index: len(terms)}
					identityGroups[key] = group
					groups = append(groups, group)
					terms = append(terms, nil)
				}
				group.literals = append(group.literals, lit)
				grouped = true

				break
			}

			conjuncts = append(conjuncts,
				iceberg.LiteralPredicate(iceberg.OpEQ, iceberg.Reference(sourceField.name), lit))
		}
		if grouped {
			continue
		}

		var term iceberg.BooleanExpression
		if len(conjuncts) == 1 {
			term = conjuncts[0]
		} else {
			term = iceberg.NewAnd(conjuncts[0], conjuncts[1], conjuncts[2:]...)
		}
		terms = append(terms, term)
	}

	for _, group := range groups {
		// SetPredicate keeps singleton groups as ordinary equality predicates.
		// Keep larger IN sets within the metrics evaluator's per-value limit.
		for start := 0; start < len(group.literals); start += inPredicateLimit {
			end := min(start+inPredicateLimit, len(group.literals))
			term := iceberg.SetPredicate(iceberg.OpIn, iceberg.Reference(group.fieldName), group.literals[start:end])
			if start == 0 {
				terms[group.index] = term
			} else {
				terms = append(terms, term)
			}
		}
	}

	return balancedConflictDisjunction(terms), nil
}

// validateNoNewDeletesForRewrittenFiles rejects the commit if a concurrent
// snapshot added delete files that could change the rows visible after the
// committer's rewrite replaces one of rewrittenFiles.
//
// Two cases are flagged:
//
//   - A position-delete that resolves to one of the rewritten paths,
//     via referencedDataFilePath (explicit referenced_data_file, then
//     equal file_path lower/upper bounds), or, when no single path can
//     be resolved, whose (specID, partition) matches a rewritten file
//     — the delete applies to a file the rewrite is removing, so it
//     would be orphaned and its semantics lost. This mirrors Java's
//     DeleteFileIndex, which indexes path-scoped deletes by path and
//     falls back to indexing partition-scoped deletes by (specId,
//     partition).
//
//   - An equality-delete added by a concurrent snapshot. A rewrite can move
//     rows to another partition spec while preserving an older data sequence
//     number, so a delete that did not apply to the original file may apply
//     to its replacement. Reject concurrent equality deletes conservatively.
func validateNoNewDeletesForRewrittenFiles(cc *conflictContext, rewrittenFiles []iceberg.DataFile) error {
	if len(rewrittenFiles) == 0 || len(cc.concurrent) == 0 {
		return nil
	}

	rewritten, err := newRewrittenFileSet(rewrittenFiles)
	if err != nil {
		return err
	}

	return cc.forEachAddedEntry(iceberg.ManifestContentDeletes, func(snap Snapshot, e iceberg.ManifestEntry) error {
		added, err := newAddedDelete(snap, e.DataFile())
		if err != nil {
			return err
		}

		return rewritten.conflict(added)
	})
}

// addedDelete is a delete file added by a concurrent snapshot, reduced to
// what rewrittenFileSet.conflict needs, so callers can keep it without
// holding on to manifest entries.
type addedDelete struct {
	snapshotID int64
	path       string
	specID     int32
	content    iceberg.ManifestEntryContent
	// refPath is the data file a position delete targets, or "" when the
	// delete is partition-scoped.
	refPath string
	// partitionKey is set only for partition-scoped position deletes.
	partitionKey string
}

func newAddedDelete(snap Snapshot, df iceberg.DataFile) (addedDelete, error) {
	added := addedDelete{
		snapshotID: snap.SnapshotID,
		path:       df.FilePath(),
		specID:     df.SpecID(),
		content:    df.ContentType(),
	}
	if added.content != iceberg.EntryContentPosDeletes {
		return added, nil
	}

	if added.refPath = referencedDataFilePath(df); added.refPath != "" {
		return added, nil
	}

	key, err := canonicalPartitionKey(df.SpecID(), dataFilePartition(df))
	if err != nil {
		return added, fmt.Errorf("building partition conflict key for concurrent pos-delete %s (spec %d): %w",
			df.FilePath(), df.SpecID(), err)
	}
	added.partitionKey = key

	return added, nil
}

// rewrittenFileSet indexes the data files a rewrite replaces by path and by
// (spec, partition).
type rewrittenFileSet struct {
	paths      map[string]struct{}
	partitions map[string]struct{}
}

func newRewrittenFileSet(files []iceberg.DataFile) (rewrittenFileSet, error) {
	set := rewrittenFileSet{
		paths:      make(map[string]struct{}, len(files)),
		partitions: make(map[string]struct{}, len(files)),
	}
	for _, df := range files {
		set.paths[df.FilePath()] = struct{}{}
		key, err := canonicalPartitionKey(df.SpecID(), dataFilePartition(df))
		if err != nil {
			return set, fmt.Errorf("building partition conflict key for rewritten file %s (spec %d): %w",
				df.FilePath(), df.SpecID(), err)
		}
		set.partitions[key] = struct{}{}
	}

	return set, nil
}

// conflict returns ErrConflictingDeleteFiles when d could apply to a file in
// the set.
func (s rewrittenFileSet) conflict(d addedDelete) error {
	switch d.content {
	case iceberg.EntryContentPosDeletes:
		if d.refPath != "" {
			if _, overlap := s.paths[d.refPath]; overlap {
				return fmt.Errorf("%w: snapshot %d added pos-delete %s referencing rewritten file %s",
					ErrConflictingDeleteFiles, d.snapshotID, d.path, d.refPath)
			}

			return nil
		}

		if _, overlap := s.partitions[d.partitionKey]; overlap {
			return fmt.Errorf("%w: snapshot %d added partition-scoped pos-delete %s overlapping rewritten partition (spec %d)",
				ErrConflictingDeleteFiles, d.snapshotID, d.path, d.specID)
		}

	case iceberg.EntryContentEqDeletes:
		// Conservative: any concurrent eq-delete is a conflict
		// for a rewrite, because the predicate could cover a
		// rewritten file. Follow-up: accept partition-overlap
		// hints to narrow this.
		return fmt.Errorf("%w: snapshot %d added equality delete %s during rewrite",
			ErrConflictingDeleteFiles, d.snapshotID, d.path)
	}

	return nil
}

// referencedDataFilePath resolves the single data file a pos-delete
// targets, mirroring Java ContentFileUtil.referencedDataFile: explicit
// referenced_data_file first, then equal file_path lower/upper bounds.
// Returns "" when the delete is partition-scoped (no single data file
// can be determined), which callers must treat conservatively via a
// partition-tuple match rather than skipping the delete.
func referencedDataFilePath(df iceberg.DataFile) string {
	if ref := iceberginternal.BorrowedDataFileReferencedDataFile(df); ref != nil && *ref != "" {
		return *ref
	}

	lowerBounds, upperBounds := iceberginternal.BorrowedDataFileBounds(df)
	lower := lowerBounds[filePathFieldID]
	upper := upperBounds[filePathFieldID]
	if len(lower) == 0 || !bytes.Equal(lower, upper) {
		return ""
	}

	lit, err := iceberg.LiteralFromBytes(iceberg.PrimitiveTypes.String, lower)
	if err != nil {
		return ""
	}
	value, ok := lit.(iceberg.TypedLiteral[string])
	if !ok {
		return ""
	}

	return value.Value()
}

// filePathFieldID is the reserved field ID of the file_path column in a
// positional delete file, sourced from the canonical delete schema.
var filePathFieldID = func() int {
	f, _ := iceberg.PositionalDeleteSchema.FindFieldByName("file_path")

	return f.ID
}()

// isNaNPartitionLiteral reports whether a partition literal is a floating-point
// NaN once converted to the source field's type. A literal that cannot be
// converted is left for Bind to reject.
func isNaNPartitionLiteral(lit iceberg.Literal, fieldType iceberg.Type) bool {
	converted, err := lit.To(fieldType)
	if err != nil {
		return false
	}
	switch v := converted.(type) {
	case iceberg.Float32Literal:
		return math.IsNaN(float64(v))
	case iceberg.Float64Literal:
		return math.IsNaN(float64(v))
	}

	return false
}

// canonicalPartitionKey returns a deterministic, injective string key for a
// (specID, partition) tuple. Partition values are compared post-transform
// (direct equality), matching Java's DeleteFileIndex — no transform-aware
// logic is needed because both sides store the same post-transform
// representation.
//
// Values are encoded type-normalized across the known Avro-decode and
// write-side representations (see appendCanonicalPartitionValue):
// integer-backed types are unified per field, so e.g. an int32 and an
// iceberg.Date carrying the same day match. An unknown value type fails the
// key build rather than falling back to lossy formatting that could silently
// mismatch.
//
// Different spec IDs never match, even with identical-looking tuples:
// Java's DeleteFileIndex keys its PartitionMap by specId, and field IDs
// are only meaningful within a single spec.
func canonicalPartitionKey(specID int32, partition map[int]any) (string, error) {
	var idStorage [8]int
	ids := idStorage[:0]
	if len(partition) > len(idStorage) {
		ids = make([]int, 0, len(partition))
	}
	for id := range partition {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	var bufStorage [256]byte
	buf := strconv.AppendInt(bufStorage[:0], int64(specID), 10)
	buf = append(buf, '|')
	for _, id := range ids {
		buf = strconv.AppendInt(buf, int64(id), 10)
		buf = append(buf, ':')
		var err error
		buf, err = appendCanonicalPartitionValue(buf, partition[id])
		if err != nil {
			return "", fmt.Errorf("partition field %d: %w", id, err)
		}
		buf = append(buf, ';')
	}

	return string(buf), nil
}

// appendCanonicalPartitionValue encodes one partition value into dst by
// semantic class, so different Go representations of the same logical
// value produce the same bytes:
//
//   - integer-backed types (int/int32/int64, Date, Time, Timestamp,
//     TimestampNano) collapse into one class — within a single
//     (specID, fieldID) the logical type is fixed, so this only
//     tolerates decoder representation drift, never conflates two
//     logical values of one field;
//   - uuid.UUID and []byte collapse into raw-bytes hex;
//   - Decimal and DecimalLiteral collapse into (scale, unscaled).
//
// String values are length-prefixed so keys stay injective for inputs
// containing the field separators. Unknown types return an error.
func appendCanonicalPartitionValue(dst []byte, v any) ([]byte, error) {
	switch v := v.(type) {
	case nil:
		return append(dst, 'z'), nil
	case bool:
		return strconv.AppendBool(append(dst, 'b', ':'), v), nil
	case int:
		return strconv.AppendInt(append(dst, 'i', ':'), int64(v), 10), nil
	case int32:
		return strconv.AppendInt(append(dst, 'i', ':'), int64(v), 10), nil
	case int64:
		return strconv.AppendInt(append(dst, 'i', ':'), v, 10), nil
	case iceberg.Date:
		return strconv.AppendInt(append(dst, 'i', ':'), int64(v), 10), nil
	case iceberg.Time:
		return strconv.AppendInt(append(dst, 'i', ':'), int64(v), 10), nil
	case iceberg.Timestamp:
		return strconv.AppendInt(append(dst, 'i', ':'), int64(v), 10), nil
	case iceberg.TimestampNano:
		return strconv.AppendInt(append(dst, 'i', ':'), int64(v), 10), nil
	case float32:
		return strconv.AppendFloat(append(dst, 'f', ':'), float64(v), 'x', -1, 64), nil
	case float64:
		return strconv.AppendFloat(append(dst, 'f', ':'), v, 'x', -1, 64), nil
	case string:
		dst = strconv.AppendInt(append(dst, 's', ':'), int64(len(v)), 10)

		return append(append(dst, ':'), v...), nil
	case []byte:
		return hex.AppendEncode(append(dst, 'B', ':'), v), nil
	case uuid.UUID:
		return hex.AppendEncode(append(dst, 'B', ':'), v[:]), nil
	case iceberg.Decimal:
		return appendCanonicalPartitionDecimal(dst, v), nil
	case iceberg.DecimalLiteral:
		return appendCanonicalPartitionDecimal(dst, iceberg.Decimal(v)), nil
	default:
		return nil, fmt.Errorf("unsupported partition value type %T in canonical key", v)
	}
}

func appendCanonicalPartitionDecimal(dst []byte, v iceberg.Decimal) []byte {
	dst = strconv.AppendInt(append(dst, 'd', ':'), int64(v.Scale), 10)

	return append(append(dst, ':'), v.Val.BigInt().String()...)
}
