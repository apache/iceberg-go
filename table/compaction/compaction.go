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

// Package compaction provides bin-pack compaction planning for Iceberg tables.
package compaction

import (
	"bytes"
	"fmt"
	"math"
	"reflect"
	"slices"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/table"
	tblutils "github.com/apache/iceberg-go/table/internal"
)

// Config holds tunable thresholds for bin-pack compaction.
type Config struct {
	// TargetFileSizeBytes is the desired output file size.
	// Default: table.WriteTargetFileSizeBytesDefault (512 MB).
	TargetFileSizeBytes int64

	// MinFileSizeBytes is the lower bound for a file to be considered "optimal".
	// Files smaller than this are candidates for compaction.
	// Default: 75% of TargetFileSizeBytes.
	MinFileSizeBytes int64

	// MaxFileSizeBytes is the upper bound for size-based compaction.
	// Default: 180% of TargetFileSizeBytes.
	MaxFileSizeBytes int64

	// MinInputFiles is the minimum number of files in a group to justify rewriting.
	// Groups with fewer files are retained if they contain a file that reaches
	// either delete threshold, or if RewriteAll is set.
	// Default: DefaultMinInputFiles.
	MinInputFiles uint

	// DeleteFileThreshold is the minimum number of delete files associated with
	// a data file to force it into compaction regardless of file size or group file count.
	// Default: 5.
	DeleteFileThreshold int

	// DeleteRatioThreshold forces a data file into compaction when the fraction
	// of its rows shadowed by file-scoped deletes (deletion vectors and
	// path-scoped positional deletes) reaches this value, regardless of file
	// size or group file count. File-scoped deletes apply to exactly one data
	// file and carry an exact deleted-row count. This rule reclaims dead space
	// in right-sized files. Range [0,1]; 0 disables it.
	// Default: DefaultDeleteRatioThreshold.
	DeleteRatioThreshold float64

	// PackingLookback controls how many open bins the packer considers
	// before evicting. Must be at least 1. Higher values produce better
	// packing at the cost of memory. DefaultConfig sets DefaultPackingLookback.
	PackingLookback uint

	// PreserveDeadEqualityDeletes, when true, retains equality delete
	// files that are provably dead after the rewrite. The cleanup
	// predicate follows scan planning's partition-spec applicability rule
	// (see DecideDeadEqualityDeletesWithSpecs) and never removes one that could still
	// affect a surviving data file.
	//
	// Zero value (false) is the recommended default: dead eq-deletes are
	// expunged during the rewrite commit, which keeps manifest fanout
	// bounded under sustained CDC workloads where eq-deletes accumulate
	// one-per-snapshot. Set to true only if a downstream consumer
	// depends on the historical eq-delete files surviving in the live
	// snapshot's manifests (rare).
	//
	// Honored only in atomic mode (RewriteDataFilesOptions.PartialProgress=false).
	// The CLI / library caller is responsible for translating this flag
	// into the snapshot walk + RewriteDataFilesOptions.ExtraDeleteFilesToRemove
	// — see CollectDeadEqualityDeletesWithSpecs.
	PreserveDeadEqualityDeletes bool

	// RewriteAll selects every file for rewriting regardless of size or
	// deletes and keeps every packed group regardless of MinInputFiles.
	// Mirrors Java's rewrite-all option. Use it with
	// [table.WithCompactionSortOrder] to sort files that the size-based
	// selection would skip as already optimal.
	RewriteAll bool

	// MaxGroupSizeBytes caps the total input size of one group. Candidates
	// of a partition are packed into groups of up to this size, and each
	// group is rewritten into files of about TargetFileSizeBytes, so group
	// size and output file size are set independently. When zero, groups
	// are packed to TargetFileSizeBytes (always positive; see Validate) and
	// each group yields about one file. Mirrors Java's
	// max-file-group-size-bytes.
	//
	// Bin-pack rewrites are unaffected by the group size beyond how work is
	// split. Sort rewrites ([table.WithCompactionSortOrder]) depend on it:
	// rows are ordered only within a group, so a partition split across
	// several groups yields files that each span the partition's whole key
	// range, and readers cannot skip any of them by min/max statistics. For
	// example, 10 GB of small files with a 512 MB target is about 20
	// separately sorted groups whose files all overlap; one 10 GB group is
	// sorted once and written as about 20 files with disjoint key ranges.
	MaxGroupSizeBytes int64
}

const (
	// DefaultMinInputFiles is the default minimum number of files per group.
	DefaultMinInputFiles uint = 5

	// DefaultPackingLookback is the default packing lookback.
	DefaultPackingLookback uint = 128

	// DefaultDeleteRatioThreshold mirrors Java's delete-ratio default: a file
	// whose file-scoped deletes (deletion vectors and path-scoped positional
	// deletes) shadow at least 30% of its rows is rewritten.
	DefaultDeleteRatioThreshold float64 = 0.3
)

// DefaultConfig returns a Config with production defaults.
func DefaultConfig() Config {
	target := int64(table.WriteTargetFileSizeBytesDefault)

	return Config{
		TargetFileSizeBytes:  target,
		MinFileSizeBytes:     target * 3 / 4, // 75%
		MaxFileSizeBytes:     target * 9 / 5, // 180%
		MinInputFiles:        DefaultMinInputFiles,
		DeleteFileThreshold:  5,
		DeleteRatioThreshold: DefaultDeleteRatioThreshold,
		PackingLookback:      DefaultPackingLookback,
	}
}

// Validate checks that the config values are sensible.
func (cfg Config) Validate() error {
	if cfg.TargetFileSizeBytes <= 0 {
		return fmt.Errorf("target file size must be positive, got %d", cfg.TargetFileSizeBytes)
	}
	if cfg.MinFileSizeBytes < 0 {
		return fmt.Errorf("min file size must be non-negative, got %d", cfg.MinFileSizeBytes)
	}
	if cfg.MaxFileSizeBytes <= 0 {
		return fmt.Errorf("max file size must be positive, got %d", cfg.MaxFileSizeBytes)
	}
	if cfg.MinFileSizeBytes >= cfg.MaxFileSizeBytes {
		return fmt.Errorf("min file size (%d) must be less than max (%d)",
			cfg.MinFileSizeBytes, cfg.MaxFileSizeBytes)
	}
	if cfg.TargetFileSizeBytes < cfg.MinFileSizeBytes || cfg.TargetFileSizeBytes > cfg.MaxFileSizeBytes {
		return fmt.Errorf("target file size (%d) must be between min (%d) and max (%d)",
			cfg.TargetFileSizeBytes, cfg.MinFileSizeBytes, cfg.MaxFileSizeBytes)
	}
	if cfg.DeleteFileThreshold < 1 {
		return fmt.Errorf("delete file threshold must be >= 1, got %d", cfg.DeleteFileThreshold)
	}
	if cfg.DeleteRatioThreshold < 0 || cfg.DeleteRatioThreshold > 1 {
		return fmt.Errorf("delete ratio threshold must be in [0,1], got %g", cfg.DeleteRatioThreshold)
	}
	if cfg.MaxGroupSizeBytes != 0 && cfg.MaxGroupSizeBytes < cfg.TargetFileSizeBytes {
		return fmt.Errorf("max group size (%d) must be zero or at least the target file size (%d)",
			cfg.MaxGroupSizeBytes, cfg.TargetFileSizeBytes)
	}
	if cfg.PackingLookback == 0 {
		return fmt.Errorf("packing lookback must be >= 1, got %d", cfg.PackingLookback)
	}
	if cfg.PackingLookback > math.MaxInt {
		return fmt.Errorf("packing lookback must be <= %d, got %d", math.MaxInt, cfg.PackingLookback)
	}

	return nil
}

// groupSizeBytes is the weight candidates are bin-packed to.
func (cfg Config) groupSizeBytes() int64 {
	if cfg.MaxGroupSizeBytes > 0 {
		return cfg.MaxGroupSizeBytes
	}

	return cfg.TargetFileSizeBytes
}

// Group represents a set of files in the same partition
// that should be compacted together.
type Group struct {
	// PartitionKey is an opaque grouping key derived from partition values.
	// Empty string for unpartitioned tables.
	PartitionKey string

	// Tasks are the input FileScanTasks that should be compacted together.
	Tasks []table.FileScanTask

	// TotalSizeBytes is the sum of data file sizes in this group.
	TotalSizeBytes int64

	// DeleteFileCount is the total number of delete files across all tasks.
	DeleteFileCount int
}

// Plan is the output of analyzing a table for compaction.
type Plan struct {
	// Groups are the sets of files to compact, each within a single partition.
	Groups []Group

	// SkippedFiles is the count of input files omitted from the rewrite groups.
	SkippedFiles int

	// TotalInputFiles is the total number of files scanned.
	TotalInputFiles int

	// TotalInputBytes is the total size of all scanned files.
	TotalInputBytes int64

	// EstOutputFiles is the estimated number of output files after compaction.
	EstOutputFiles int

	// EstOutputBytes is the estimated total size of output files.
	// This is an upper-bound estimate: actual output may be smaller because
	// deleted rows are removed and Parquet compression/encoding is more
	// effective on larger files with better column statistics.
	EstOutputBytes int64
}

// PlanCompaction analyzes the given scan tasks and produces a Plan.
// Tasks are grouped by partition, classified as candidates or skipped,
// and candidates are bin-packed into groups of up to MaxGroupSizeBytes
// (TargetFileSizeBytes when zero).
// Tasks should come from one coherent scan plan; split tasks for the same file
// are collapsed, retaining the first task's per-file delete and lineage data.
// Residual filters select files to rewrite, but are not applied to file contents.
func (cfg Config) PlanCompaction(tasks []table.FileScanTask) (Plan, error) {
	if err := cfg.Validate(); err != nil {
		return Plan{}, fmt.Errorf("invalid compaction config: %w", err)
	}

	// Compaction operates on whole physical files. A scan planner may split a
	// file into multiple tasks, so collapse tasks by path before counting,
	// selecting, or packing them. Keep the first task's delete and lineage
	// metadata while replacing its range with the complete file range.
	wholeFileTasks := make([]table.FileScanTask, 0, len(tasks))
	// Store indexes rather than task copies: a FileScanTask contains several
	// interfaces and slices, so a map value copy is expensive at scale.
	seenFiles := make(map[string]int, len(tasks))
	for _, task := range tasks {
		if task.File == nil {
			return Plan{}, fmt.Errorf("%w: compaction task has no data file", table.ErrInvalidOperation)
		}
		path := task.File.FilePath()
		if index, ok := seenFiles[path]; ok {
			if !sameCompactionMetadata(wholeFileTasks[index], task) {
				return Plan{}, fmt.Errorf("%w: split tasks for %q have different delete or lineage metadata", table.ErrInvalidOperation, path)
			}

			continue
		}
		seenFiles[path] = len(wholeFileTasks)
		task.Start = 0
		task.Length = task.File.FileSizeBytes()
		task.Residual = nil
		wholeFileTasks = append(wholeFileTasks, task)
	}

	plan := Plan{
		TotalInputFiles: len(wholeFileTasks),
	}

	for _, t := range wholeFileTasks {
		plan.TotalInputBytes += t.File.FileSizeBytes()
	}

	// Only candidate files need partition keys. Most tables have many
	// right-sized files, so avoid encoding their partitions and retaining
	// empty buckets for files the planner will not rewrite.
	type partitionBucket struct {
		key        string
		candidates []table.FileScanTask
	}
	partitionIndices := make(map[string]int)
	var partitionBuckets []partitionBucket
	var deleteTriggeredPaths map[string]struct{}

	for _, t := range wholeFileTasks {
		candidate, deleteTriggered := cfg.classifyCandidate(t)
		if !candidate {
			plan.SkippedFiles++

			continue
		}
		if deleteTriggered {
			if deleteTriggeredPaths == nil {
				deleteTriggeredPaths = make(map[string]struct{})
			}
			deleteTriggeredPaths[t.File.FilePath()] = struct{}{}
		}

		key, err := tblutils.CanonicalPartitionKey(t.File.SpecID(), internal.BorrowedDataFilePartition(t.File))
		if err != nil {
			return Plan{}, fmt.Errorf("%w: invalid partition for compaction data file %q: %v",
				table.ErrInvalidOperation, t.File.FilePath(), err)
		}
		index, ok := partitionIndices[key]
		if !ok {
			index = len(partitionBuckets)
			partitionIndices[key] = index
			partitionBuckets = append(partitionBuckets, partitionBucket{key: key})
		}
		partitionBuckets[index].candidates = append(partitionBuckets[index].candidates, t)
	}

	// Group candidates per partition by size. This only splits the work;
	// how each group's rows are rewritten (bin-pack or sort) is chosen per
	// group with [table.CompactionGroupOption]s.
	packer := internal.SlicePacker[table.FileScanTask]{
		TargetWeight:    cfg.groupSizeBytes(),
		Lookback:        int(cfg.PackingLookback),
		LargestBinFirst: false,
	}

	skipSmallGroup := func(tasks []table.FileScanTask) bool {
		if cfg.RewriteAll || uint(len(tasks)) >= cfg.MinInputFiles {
			return false
		}

		return len(deleteTriggeredPaths) == 0 || !slices.ContainsFunc(tasks, func(t table.FileScanTask) bool {
			_, deleteTriggered := deleteTriggeredPaths[t.File.FilePath()]

			return deleteTriggered
		})
	}

	for _, bucket := range partitionBuckets {
		if skipSmallGroup(bucket.candidates) {
			plan.SkippedFiles += len(bucket.candidates)

			continue
		}

		bins := packer.PackEnd(bucket.candidates, func(t table.FileScanTask) int64 {
			return t.File.FileSizeBytes()
		})

		for _, bin := range bins {
			if skipSmallGroup(bin) {
				plan.SkippedFiles += len(bin)

				continue
			}

			group := Group{
				PartitionKey: bucket.key,
				Tasks:        bin,
			}
			for _, t := range bin {
				group.TotalSizeBytes += t.File.FileSizeBytes()
				group.DeleteFileCount += len(t.DeleteFiles) + len(t.EqualityDeleteFiles) + len(t.DeletionVectorFiles)
			}

			estFiles := max(1, int((group.TotalSizeBytes+cfg.TargetFileSizeBytes-1)/cfg.TargetFileSizeBytes))
			plan.EstOutputFiles += estFiles
			plan.EstOutputBytes += group.TotalSizeBytes

			plan.Groups = append(plan.Groups, group)
		}
	}

	return plan, nil
}

// sameCompactionOptionalInt64 compares the values, not pointer identities:
// independently decoded scan tasks may have distinct pointers.
func sameCompactionOptionalInt64(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}

	return *a == *b
}

func sameCompactionMetadata(a, b table.FileScanTask) bool {
	equalDataFiles := func(a, b []iceberg.DataFile) bool {
		if len(a) != len(b) {
			return false
		}
		// Scan planning commonly reuses immutable delete-file slices across
		// splits. The same backing array and length prove identical elements,
		// regardless of capacity, without a deep comparison.
		if len(a) == 0 || &a[0] == &b[0] {
			return true
		}

		// Keep deep value equality for independently decoded delete lists.
		// DataFile is an interface and may contain an uncomparable value.
		return slices.EqualFunc(a, b, func(a, b iceberg.DataFile) bool {
			return reflect.DeepEqual(a, b)
		})
	}

	return sameCompactionOptionalInt64(a.FirstRowID, b.FirstRowID) &&
		sameCompactionOptionalInt64(a.DataSequenceNumber, b.DataSequenceNumber) &&
		sameCompactionOptionalInt64(a.PlanningSnapshotID, b.PlanningSnapshotID) &&
		equalDataFiles(a.DeleteFiles, b.DeleteFiles) &&
		equalDataFiles(a.EqualityDeleteFiles, b.EqualityDeleteFiles) &&
		equalDataFiles(a.DeletionVectorFiles, b.DeletionVectorFiles)
}

// classifyCandidate reports eligibility and whether deletes override the minimum group file count.
func (cfg Config) classifyCandidate(t table.FileScanTask) (candidate, deleteTriggered bool) {
	if cfg.RewriteAll {
		return true, false
	}

	// Deletion vectors are counted here alongside positional and equality
	// delete files, matching Java's unified task.deletes() count. A data file
	// has at most one DV, so at the minimum DeleteFileThreshold of 1 a single
	// DV trips this rule before the ratio rule below runs; at the default of 5
	// it does not. The ratio rule still owns right-sized DV-backed files at any
	// threshold above 1.
	deleteCount := len(t.DeleteFiles) + len(t.EqualityDeleteFiles) + len(t.DeletionVectorFiles)

	// Too many delete files — always compact regardless of size.
	if deleteCount >= cfg.DeleteFileThreshold {
		return true, true
	}

	// Enough rows shadowed by file-scoped deletes — compact to reclaim the dead
	// space. Mirrors Java BinPackRewriteFilePlanner.tooHighDeleteRatio: sum the
	// record counts of file-scoped deletes (deletion vectors and path-scoped
	// positional deletes — see isFileScoped), cap at the data file's record
	// count, and compare the ratio. Equality deletes and partition-scoped
	// positional deletes are not file-scoped (their counts cannot be attributed
	// to one data file) and are left to the count rule.
	if cfg.DeleteRatioThreshold > 0 {
		if records := t.File.Count(); records > 0 {
			deleted := min(fileScopedDeletedRows(t), records)
			if float64(deleted)/float64(records) >= cfg.DeleteRatioThreshold {
				return true, true
			}
		}
	}

	size := t.File.FileSizeBytes()

	return size <= cfg.MaxFileSizeBytes && size < cfg.MinFileSizeBytes, false
}

// fileScopedDeletedRows sums the record counts of the task's file-scoped
// deletes — deletion vectors and path-scoped positional deletes. These apply
// to exactly one data file, so their counts are attributable to it. The sum is
// not capped here; callers cap at the data file's record count.
func fileScopedDeletedRows(t table.FileScanTask) int64 {
	var deleted int64
	for _, d := range t.DeletionVectorFiles {
		if isFileScoped(d) {
			deleted += d.Count()
		}
	}
	for _, d := range t.DeleteFiles {
		if isFileScoped(d) {
			deleted += d.Count()
		}
	}

	return deleted
}

// isFileScoped reports whether a delete file applies to exactly one data file.
// Equality deletes and partition-scoped positional deletes are not file-scoped.
// Mirrors Java ContentFileUtil.isFileScoped. Stricter than a nil check on
// referenced_data_file: an empty-string ref counts as unset and falls through
// to the file_path bounds.
func isFileScoped(d iceberg.DataFile) bool {
	if d.ContentType() == iceberg.EntryContentEqDeletes {
		return false
	}

	return referencedDataFilePath(d) != ""
}

// referencedDataFilePath resolves the single data file a delete targets, or ""
// when it is partition-scoped (no single target). Mirrors Java
// ContentFileUtil.referencedDataFile: explicit referenced_data_file first, then
// equal file_path lower/upper bounds — the bounds fallback matters because
// referenced_data_file is optional in V2 and our own scan planning never sets
// it (see matchDeletesToData).
func referencedDataFilePath(d iceberg.DataFile) string {
	if ref := internal.BorrowedDataFileReferencedDataFile(d); ref != nil && *ref != "" {
		return *ref
	}

	lowerBounds, upperBounds := internal.BorrowedDataFileBounds(d)
	lower := lowerBounds[filePathFieldID]
	upper := upperBounds[filePathFieldID]
	if len(lower) == 0 || !bytes.Equal(lower, upper) {
		return ""
	}

	lit, err := iceberg.LiteralFromBytes(iceberg.PrimitiveTypes.String, lower)
	if err != nil {
		return ""
	}
	s, ok := lit.(iceberg.TypedLiteral[string])
	if !ok {
		return ""
	}

	return s.Value()
}

// filePathFieldID is the reserved field ID of the file_path column in a
// positional delete file, sourced from the canonical delete schema.
var filePathFieldID = func() int {
	f, _ := iceberg.PositionalDeleteSchema.FindFieldByName("file_path")

	return f.ID
}()
