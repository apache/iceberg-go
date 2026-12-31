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
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal"
	iceio "github.com/apache/iceberg-go/io"
	tblutils "github.com/apache/iceberg-go/table/internal"
)

type Operation string

const (
	OpAppend    Operation = "append"
	OpReplace   Operation = "replace"
	OpOverwrite Operation = "overwrite"
	OpDelete    Operation = "delete"
)

var (
	ErrInvalidOperation  = errors.New("invalid operation value")
	ErrMissingOperation  = errors.New("missing operation key")
	ErrInvalidRowLineage = errors.New("invalid row lineage")
)

// ValidOperation ensures that a given string is one of the valid operation
// types: append,replace,overwrite,delete
func ValidOperation(s string) (Operation, error) {
	switch s {
	case "append", "replace", "overwrite", "delete":
		return Operation(s), nil
	}

	return "", fmt.Errorf("%w: found '%s'", ErrInvalidOperation, s)
}

const (
	operationKey = tblutils.SummaryOperationKey

	addedDataFilesKey         = "added-data-files"
	addedDeleteFilesKey       = "added-delete-files"
	addedEqDeletesKey         = "added-equality-deletes"
	addedFileSizeKey          = "added-files-size"
	addedPosDeletesKey        = "added-position-deletes"
	addedPosDeleteFilesKey    = "added-position-delete-files"
	addedRecordsKey           = "added-records"
	addedEqDeleteFilesKey     = "added-equality-delete-files"
	addedDVsKey               = "added-dvs"
	deletedDataFilesKey       = "deleted-data-files"
	deletedRecordsKey         = "deleted-records"
	removedDeleteFilesKey     = "removed-delete-files"
	removedEqDeletesKey       = "removed-equality-deletes"
	removedEqDeleteFilesKey   = "removed-equality-delete-files"
	removedFileSizeKey        = "removed-files-size"
	removedPosDeletesKey      = "removed-position-deletes"
	removedPosDeleteFilesKey  = "removed-position-delete-files"
	removedDVsKey             = "removed-dvs"
	totalEqDeletesKey         = "total-equality-deletes"
	totalPosDeletesKey        = "total-position-deletes"
	totalDataFilesKey         = "total-data-files"
	totalDeleteFilesKey       = "total-delete-files"
	totalRecordsKey           = "total-records"
	totalFileSizeKey          = "total-files-size"
	changedPartitionCountProp = "changed-partition-count"
	changedPartitionPrefix    = "partitions."
)

type updateMetrics struct {
	addedFileSize         int64
	removedFileSize       int64
	addedDataFiles        int64
	removedDataFiles      int64
	addedEqDeleteFiles    int64
	removedEqDeleteFiles  int64
	addedPosDeleteFiles   int64
	removedPosDeleteFiles int64
	addedDVs              int64
	removedDVs            int64
	addedDeleteFiles      int64
	removedDeleteFiles    int64
	addedRecords          int64
	deletedRecords        int64
	addedPosDeletes       int64
	removedPosDeletes     int64
	addedEqDeletes        int64
	removedEqDeletes      int64
}

// contentSizeInBytes returns the bytes a file contributes to the table. A DV
// shares its Puffin file with other DVs, so it counts only its own blob.
func contentSizeInBytes(df iceberg.DataFile) int64 {
	if IsDeletionVector(df) && df.ContentSizeInBytes() != nil {
		return *df.ContentSizeInBytes()
	}

	return df.FileSizeBytes()
}

func (m *updateMetrics) addDataFile(df iceberg.DataFile) error {
	m.addedFileSize += contentSizeInBytes(df)
	switch df.ContentType() {
	case iceberg.EntryContentData:
		m.addedDataFiles++
		m.addedRecords += df.Count()
	case iceberg.EntryContentPosDeletes:
		m.addedDeleteFiles++
		if IsDeletionVector(df) {
			m.addedDVs++
		} else {
			m.addedPosDeleteFiles++
		}
		m.addedPosDeletes += df.Count()
	case iceberg.EntryContentEqDeletes:
		m.addedDeleteFiles++
		m.addedEqDeleteFiles++
		m.addedEqDeletes += df.Count()
	default:
		return fmt.Errorf("unknown data file content: %s", df.ContentType())
	}

	return nil
}

func (m *updateMetrics) removeFile(df iceberg.DataFile) error {
	m.removedFileSize += contentSizeInBytes(df)
	switch df.ContentType() {
	case iceberg.EntryContentData:
		m.removedDataFiles++
		m.deletedRecords += df.Count()
	case iceberg.EntryContentPosDeletes:
		m.removedDeleteFiles++
		if IsDeletionVector(df) {
			m.removedDVs++
		} else {
			m.removedPosDeleteFiles++
		}
		m.removedPosDeletes += df.Count()
	case iceberg.EntryContentEqDeletes:
		m.removedDeleteFiles++
		m.removedEqDeleteFiles++
		m.removedEqDeletes += df.Count()
	default:
		return fmt.Errorf("unknown data file content: %s", df.ContentType())
	}

	return nil
}

func setWhenPositive(props iceberg.Properties, key string, value int64) {
	if value > 0 {
		props[key] = strconv.FormatInt(value, 10)
	}
}

func (m *updateMetrics) toProps() iceberg.Properties {
	props := iceberg.Properties{}
	setWhenPositive(props, addedFileSizeKey, m.addedFileSize)
	setWhenPositive(props, removedFileSizeKey, m.removedFileSize)
	setWhenPositive(props, addedDataFilesKey, m.addedDataFiles)
	setWhenPositive(props, deletedDataFilesKey, m.removedDataFiles)
	setWhenPositive(props, addedEqDeleteFilesKey, m.addedEqDeleteFiles)
	setWhenPositive(props, removedEqDeleteFilesKey, m.removedEqDeleteFiles)
	setWhenPositive(props, addedPosDeleteFilesKey, m.addedPosDeleteFiles)
	setWhenPositive(props, removedPosDeleteFilesKey, m.removedPosDeleteFiles)
	setWhenPositive(props, addedDVsKey, m.addedDVs)
	setWhenPositive(props, removedDVsKey, m.removedDVs)
	setWhenPositive(props, addedDeleteFilesKey, m.addedDeleteFiles)
	setWhenPositive(props, removedDeleteFilesKey, m.removedDeleteFiles)
	setWhenPositive(props, addedRecordsKey, m.addedRecords)
	setWhenPositive(props, deletedRecordsKey, m.deletedRecords)
	setWhenPositive(props, addedPosDeletesKey, m.addedPosDeletes)
	setWhenPositive(props, removedPosDeletesKey, m.removedPosDeletes)
	setWhenPositive(props, addedEqDeletesKey, m.addedEqDeletes)
	setWhenPositive(props, removedEqDeletesKey, m.removedEqDeletes)

	return props
}

// Summary stores the summary information for a snapshot indicating
// the operation that created the snapshot, and various properties
// which might exist in the summary.
type Summary struct {
	Operation  Operation
	Properties iceberg.Properties
}

func (s *Summary) String() string {
	out := string(s.Operation)
	if s.Properties != nil {
		data, _ := json.Marshal(s.Properties)
		out += ", " + string(data)
	}

	return out
}

func (s *Summary) Equals(other *Summary) bool {
	if s == other {
		return true
	}

	if s == nil || other == nil {
		return false
	}

	if s.Operation != other.Operation {
		return false
	}

	if len(s.Properties) == 0 && len(other.Properties) == 0 {
		return true
	}

	return maps.Equal(s.Properties, other.Properties)
}

func (s *Summary) UnmarshalJSON(b []byte) (err error) {
	alias := map[string]string{}
	if err = json.Unmarshal(b, &alias); err != nil {
		return err
	}

	op, present := alias[operationKey]
	delete(alias, operationKey)

	return s.setJSONProperties(alias, op, present)
}

func (s *Summary) setJSONProperties(properties map[string]string, operation string, present bool) error {
	if !present {
		// Match Java's compatibility behavior for older snapshots that contain
		// summary properties but omit the required operation.
		s.Operation = ""
		if len(properties) > 0 {
			s.Operation = OpOverwrite
		}
		s.Properties = properties

		return nil
	}

	if operation == "" {
		return fmt.Errorf("%w: found empty operation", ErrInvalidOperation)
	}
	s.Operation = Operation(operation)

	s.Properties = properties

	return nil
}

func (s *Summary) MarshalJSON() ([]byte, error) {
	props := maps.Clone(s.Properties)
	if s.Operation != "" {
		if props == nil {
			props = make(map[string]string)
		}
		props[operationKey] = string(s.Operation)
	}

	return json.Marshal(props)
}

type Snapshot struct {
	SnapshotID        int64    `json:"snapshot-id"`
	ParentSnapshotID  *int64   `json:"parent-snapshot-id,omitempty"`
	SequenceNumber    int64    `json:"sequence-number"`
	TimestampMs       int64    `json:"timestamp-ms"`
	ManifestList      string   `json:"manifest-list,omitempty"`
	ManifestLocations []string `json:"manifests,omitempty"` // V1: Embedded manifest locations
	Summary           *Summary `json:"summary,omitempty"`
	SchemaID          *int     `json:"schema-id,omitempty"`
	FirstRowID        *int64   `json:"first-row-id,omitempty"` // V3: Starting row ID for this snapshot
	AddedRows         *int64   `json:"added-rows,omitempty"`   // V3: Number of rows added by this snapshot
	KeyID             *string  `json:"key-id,omitempty"`       // V3: Manifest list encryption key ID

	// v4 stays unexported until v1, because the v4 spec can still change.
	v4 snapshotV4Fields
}

// snapshotV4Fields are the snapshot fields added in v4. They have a type of
// their own so that both snapshot decoders can embed it.
type snapshotV4Fields struct {
	// RootManifest is the location of the snapshot's root manifest, which
	// replaces the manifest list in V4. It is kept as stored and may be relative
	// to the table location.
	RootManifest         string              `json:"root-manifest,omitempty"`
	RootSizeInBytes      *int64              `json:"root-size-in-bytes,omitempty"`     // Size of the root manifest file
	EncryptedKeyMetadata *string             `json:"encrypted-key-metadata,omitempty"` // Base64 key metadata of the root manifest
	EncryptedByID        *string             `json:"encrypted-by-id,omitempty"`        // ID of the key that encrypts EncryptedKeyMetadata
	ConstraintStatuses   *constraintStatuses `json:"constraint-statuses,omitempty"`    // Status of the table's constraints
}

// constraintStatuses lists, for each status, the IDs of the constraints that
// have it for a snapshot. A constraint in none of the lists is unvalidated.
type constraintStatuses struct {
	Validated   []int `json:"validated,omitzero"`
	Valid       []int `json:"valid,omitzero"`
	Invalid     []int `json:"invalid,omitzero"`
	Unvalidated []int `json:"unvalidated,omitzero"`
}

// equals reports whether both values list the same constraint IDs in the same
// order. A nil list equals an empty one.
func (c *constraintStatuses) equals(other *constraintStatuses) bool {
	if c == nil || other == nil {
		return c == other
	}

	return slices.Equal(c.Validated, other.Validated) &&
		slices.Equal(c.Valid, other.Valid) &&
		slices.Equal(c.Invalid, other.Invalid) &&
		slices.Equal(c.Unvalidated, other.Unvalidated)
}

func (c *constraintStatuses) clone() *constraintStatuses {
	if c == nil {
		return nil
	}

	return &constraintStatuses{
		Validated:   slices.Clone(c.Validated),
		Valid:       slices.Clone(c.Valid),
		Invalid:     slices.Clone(c.Invalid),
		Unvalidated: slices.Clone(c.Unvalidated),
	}
}

// checkManifestSource requires a snapshot to identify its manifests. The legacy
// v1 manifests array counts even when empty; a nil array, an empty manifest-list
// and an empty root-manifest do not.
//
// A snapshot does not know its table's format version, so this holds for any
// version. checkNoV4Fields adds the rule for tables before v4.
func (s *Snapshot) checkManifestSource() error {
	invalid := func(problem string) error {
		return fmt.Errorf("%w: snapshot %d %s", ErrInvalidMetadata, s.SnapshotID, problem)
	}

	hasOlderSource := s.ManifestList != "" || s.ManifestLocations != nil
	if s.v4.RootManifest == "" {
		switch {
		case !hasOlderSource:
			return invalid("requires manifest-list or manifests")
		case s.hasRootManifestFields():
			return invalid("has root manifest fields but no root-manifest")
		}

		return nil
	}

	switch {
	case hasOlderSource:
		return invalid("has both root-manifest and manifest-list or manifests")
	// The spec requires root-size-in-bytes, but Iceberg Java does not write it.
	case s.v4.RootSizeInBytes != nil && *s.v4.RootSizeInBytes <= 0:
		return invalid("has a root-size-in-bytes that is not positive")
	case s.SequenceNumber <= 0:
		return invalid("with root-manifest requires a positive sequence-number")
	case s.Summary == nil:
		return invalid("with root-manifest requires summary")
	case s.FirstRowID == nil || *s.FirstRowID < 0:
		return invalid("with root-manifest requires a non-negative first-row-id")
	case s.AddedRows == nil || *s.AddedRows < 0:
		return invalid("with root-manifest requires a non-negative added-rows")
	case s.v4.EncryptedByID != nil && s.v4.EncryptedKeyMetadata == nil:
		return invalid("has encrypted-by-id without encrypted-key-metadata")
	}

	return nil
}

// hasRootManifestFields reports whether any v4 field that describes the root
// manifest is set. constraint-statuses is not one: it may accompany a manifest-list.
func (s *Snapshot) hasRootManifestFields() bool {
	return s.v4.RootManifest != "" || s.v4.RootSizeInBytes != nil || s.v4.EncryptedKeyMetadata != nil ||
		s.v4.EncryptedByID != nil
}

func (s *Snapshot) hasV4Fields() bool {
	return s.hasRootManifestFields() || s.v4.ConstraintStatuses != nil
}

// checkNoV4Fields rejects v4 snapshot fields in a table before v4.
func (s *Snapshot) checkNoV4Fields(formatVersion int) error {
	if formatVersion < 4 && s.hasV4Fields() {
		return fmt.Errorf("%w: snapshot %d has v4 fields in a format version %d table",
			ErrInvalidMetadata, s.SnapshotID, formatVersion)
	}

	return nil
}

func (s *Snapshot) UnmarshalJSON(data []byte) error {
	type Alias Snapshot
	var next Alias
	// snapshot-id and timestamp-ms are required by the spec for every format
	// version. Decode them through pointers so an absent or null field stays
	// distinguishable from an explicit zero, which would otherwise be accepted
	// as a valid identity or as the Unix epoch.
	aux := struct {
		SnapshotID  *int64 `json:"snapshot-id"`
		TimestampMs *int64 `json:"timestamp-ms"`
		*Alias
		snapshotV4Fields
	}{Alias: &next}

	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if aux.SnapshotID == nil {
		return fmt.Errorf("%w: snapshot-id is absent or null", ErrInvalidMetadata)
	}
	if aux.TimestampMs == nil {
		return fmt.Errorf("%w: timestamp-ms is absent or null", ErrInvalidMetadata)
	}
	// The pointer fields shadow Alias, so json.Unmarshal does not populate next.
	next.SnapshotID, next.TimestampMs = *aux.SnapshotID, *aux.TimestampMs
	next.v4 = aux.snapshotV4Fields

	if err := (*Snapshot)(&next).checkManifestSource(); err != nil {
		return err
	}

	if next.ManifestList != "" {
		next.ManifestLocations = nil
	}

	*s = Snapshot(next)

	return nil
}

func (s Snapshot) MarshalJSON() ([]byte, error) {
	type Alias Snapshot
	if s.ManifestList != "" {
		// The manifest list is authoritative when both legacy and current
		// representations are present. Do not write the V1 fallback alongside it.
		s.ManifestLocations = nil
	}

	data, err := json.Marshal(struct {
		*Alias
		snapshotV4Fields
	}{(*Alias)(&s), s.v4})
	if err != nil {
		return nil, err
	}
	if s.ManifestLocations == nil {
		return data, nil
	}

	// A non-nil slice represents the V1 embedded-manifest form, including an
	// explicitly empty manifests array. Match Java by omitting the default
	// sequence number while preserving any positive value accepted on read.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	locations, err := json.Marshal(s.ManifestLocations)
	if err != nil {
		return nil, err
	}
	fields["manifests"] = locations
	if s.SequenceNumber <= 0 {
		delete(fields, "sequence-number")
	}

	return json.Marshal(fields)
}

func (s Snapshot) String() string {
	var op, parent, schema string

	if s.Summary != nil {
		op = s.Summary.String() + ": "
	}
	if s.ParentSnapshotID != nil {
		parent = ", parent_id=" + strconv.FormatInt(*s.ParentSnapshotID, 10)
	}
	if s.SchemaID != nil {
		schema = ", schema_id=" + strconv.Itoa(*s.SchemaID)
	}

	source := "manifest_list=" + s.ManifestList
	if s.v4.RootManifest != "" {
		source = "root_manifest=" + s.v4.RootManifest
	}

	return fmt.Sprintf("%sid=%d%s%s, sequence_number=%d, timestamp_ms=%d, %s",
		op, s.SnapshotID, parent, schema, s.SequenceNumber, s.TimestampMs, source)
}

func (s Snapshot) Equals(other Snapshot) bool {
	manifestLocationsEqual := (s.ManifestLocations == nil) == (other.ManifestLocations == nil) &&
		slices.Equal(s.ManifestLocations, other.ManifestLocations)

	switch {
	case s.ParentSnapshotID == nil && other.ParentSnapshotID != nil:
		fallthrough
	case s.ParentSnapshotID != nil && other.ParentSnapshotID == nil:
		fallthrough
	case s.SchemaID == nil && other.SchemaID != nil:
		fallthrough
	case s.SchemaID != nil && other.SchemaID == nil:
		fallthrough
	case s.FirstRowID == nil && other.FirstRowID != nil:
		fallthrough
	case s.FirstRowID != nil && other.FirstRowID == nil:
		fallthrough
	case s.AddedRows == nil && other.AddedRows != nil:
		fallthrough
	case s.AddedRows != nil && other.AddedRows == nil:
		fallthrough
	case s.KeyID == nil && other.KeyID != nil:
		fallthrough
	case s.KeyID != nil && other.KeyID == nil:
		return false
	}

	return s.SnapshotID == other.SnapshotID &&
		((s.ParentSnapshotID == other.ParentSnapshotID) || (*s.ParentSnapshotID == *other.ParentSnapshotID)) &&
		((s.SchemaID == other.SchemaID) || (*s.SchemaID == *other.SchemaID)) &&
		((s.FirstRowID == other.FirstRowID) || (*s.FirstRowID == *other.FirstRowID)) &&
		((s.AddedRows == other.AddedRows) || (*s.AddedRows == *other.AddedRows)) &&
		((s.KeyID == other.KeyID) || (*s.KeyID == *other.KeyID)) &&
		s.SequenceNumber == other.SequenceNumber &&
		s.TimestampMs == other.TimestampMs &&
		s.ManifestList == other.ManifestList &&
		manifestLocationsEqual &&
		s.v4.RootManifest == other.v4.RootManifest &&
		pointerEqual(s.v4.RootSizeInBytes, other.v4.RootSizeInBytes) &&
		pointerEqual(s.v4.EncryptedKeyMetadata, other.v4.EncryptedKeyMetadata) &&
		pointerEqual(s.v4.EncryptedByID, other.v4.EncryptedByID) &&
		s.v4.ConstraintStatuses.equals(other.v4.ConstraintStatuses) &&
		s.Summary.Equals(other.Summary)
}

func (s Snapshot) ValidateRowLineage() error {
	if s.FirstRowID != nil && s.AddedRows == nil {
		return fmt.Errorf("%w: added-rows is required when first-row-id is set", ErrInvalidRowLineage)
	}
	if s.AddedRows != nil && *s.AddedRows < 0 {
		return fmt.Errorf("%w: added-rows cannot be negative: %d", ErrInvalidRowLineage, *s.AddedRows)
	}
	if s.FirstRowID != nil && *s.FirstRowID < 0 {
		return fmt.Errorf("%w: first-row-id cannot be negative: %d", ErrInvalidRowLineage, *s.FirstRowID)
	}

	return nil
}

// Manifests returns the snapshot's manifests. It returns
// [iceberg.ErrNotImplemented] for a v4 snapshot: iceberg-go cannot read root
// manifests yet, and an empty result would make the snapshot's live files look
// unreferenced to callers that delete files.
func (s Snapshot) Manifests(ctx context.Context, fio iceio.IO) (_ []iceberg.ManifestFile, err error) {
	if s.v4.RootManifest != "" {
		return nil, fmt.Errorf("%w: reading root manifest %q of snapshot %d",
			iceberg.ErrNotImplemented, s.v4.RootManifest, s.SnapshotID)
	}
	if s.ManifestList != "" {
		f, err := fio.Open(ctx, s.ManifestList)
		if err != nil {
			return nil, fmt.Errorf("could not open manifest file: %w", err)
		}
		defer internal.CheckedClose(f, &err)

		return iceberg.ReadManifestList(f)
	}
	if s.ManifestLocations != nil {
		manifests := make([]iceberg.ManifestFile, len(s.ManifestLocations))
		for i, path := range s.ManifestLocations {
			length, err := embeddedManifestLength(ctx, fio, path)
			if err != nil {
				return nil, err
			}

			manifests[i] = iceberg.NewManifestBuilder(1, path, length, 0, s.SnapshotID).
				AddedFiles(-1).
				ExistingFiles(-1).
				DeletedFiles(-1).
				AddedRows(-1).
				ExistingRows(-1).
				DeletedRows(-1).
				Build()
		}

		return manifests, nil
	}

	return nil, nil
}

func embeddedManifestLength(ctx context.Context, fio iceio.IO, path string) (_ int64, err error) {
	if fio == nil {
		return 0, fmt.Errorf("cannot stat embedded manifest %q without IO", path)
	}

	if statIO, ok := fio.(iceio.StatIO); ok {
		info, err := statIO.Stat(ctx, path)
		if err != nil {
			return 0, fmt.Errorf("could not stat embedded manifest %q: %w", path, err)
		}

		return info.Size(), nil
	}

	f, err := fio.Open(ctx, path)
	if err != nil {
		return 0, fmt.Errorf("could not open embedded manifest %q: %w", path, err)
	}
	defer internal.CheckedClose(f, &err)

	info, err := f.Stat()
	if err != nil {
		return 0, fmt.Errorf("could not stat embedded manifest %q: %w", path, err)
	}

	return info.Size(), nil
}

func (s Snapshot) dataFiles(ctx context.Context, fio iceio.IO, fileFilter set[iceberg.ManifestEntryContent]) iter.Seq2[iceberg.DataFile, error] {
	return func(yield func(iceberg.DataFile, error) bool) {
		manifests, err := s.Manifests(ctx, fio)
		if err != nil {
			yield(nil, err)

			return
		}

		for _, m := range manifests {
			// Discard DELETED entries: they are tombstones recording a
			// removal, not files reachable from this snapshot. Yielding
			// them would make existence and duplicate checks treat a
			// file deleted by this snapshot as still live.
			for entry, err := range m.Entries(ctx, fio, true) {
				if err != nil {
					yield(nil, err)

					return
				}

				if fileFilter != nil {
					if _, ok := fileFilter[entry.DataFile().ContentType()]; !ok {
						continue
					}
				}
				if !yield(entry.DataFile(), nil) {
					return
				}
			}
		}
	}
}

// entries iterates every manifest entry in the snapshot, filtered by
// manifest content (data or deletes). It is the entry-level analog
// of dataFiles and exposes the underlying ManifestEntry so callers
// can inspect Status / SnapshotID / DataFile — needed by conflict
// validation where attribution of an entry to a specific snapshot
// matters.
//
// manifestContent < 0 yields entries across both data and delete
// manifests. Set discardDeleted to skip DELETED entries: they are files
// already removed from the table, not files still in it.
func (s Snapshot) entries(ctx context.Context, fio iceio.IO, manifestContent iceberg.ManifestContent, discardDeleted bool) iter.Seq2[iceberg.ManifestEntry, error] {
	return func(yield func(iceberg.ManifestEntry, error) bool) {
		manifests, err := s.Manifests(ctx, fio)
		if err != nil {
			yield(nil, err)

			return
		}

		for _, m := range manifests {
			if manifestContent >= 0 && m.ManifestContent() != manifestContent {
				continue
			}

			for entry, err := range m.Entries(ctx, fio, discardDeleted) {
				if err != nil {
					yield(nil, err)

					return
				}
				if !yield(entry, nil) {
					return
				}
			}
		}
	}
}

type MetadataLogEntry struct {
	MetadataFile string `json:"metadata-file"`
	TimestampMs  int64  `json:"timestamp-ms"`
}

// UnmarshalJSON requires both fields that identify an entry in the metadata log.
// Decoding into non-pointer fields would silently accept missing or null fields
// as an empty file path or a timestamp of zero.
func (e *MetadataLogEntry) UnmarshalJSON(data []byte) error {
	var wire struct {
		MetadataFile *string `json:"metadata-file"`
		TimestampMs  *int64  `json:"timestamp-ms"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if wire.MetadataFile == nil {
		return fmt.Errorf("%w: metadata-log entry is missing required metadata-file", ErrInvalidMetadata)
	}
	if wire.TimestampMs == nil {
		return fmt.Errorf("%w: metadata-log entry is missing required timestamp-ms", ErrInvalidMetadata)
	}

	*e = MetadataLogEntry{MetadataFile: *wire.MetadataFile, TimestampMs: *wire.TimestampMs}

	return nil
}

type SnapshotLogEntry struct {
	SnapshotID  int64 `json:"snapshot-id"`
	TimestampMs int64 `json:"timestamp-ms"`
}

// UnmarshalJSON distinguishes absent or null log fields from valid zero values.
func (e *SnapshotLogEntry) UnmarshalJSON(data []byte) error {
	var wire struct {
		SnapshotID  *int64 `json:"snapshot-id"`
		TimestampMs *int64 `json:"timestamp-ms"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if wire.SnapshotID == nil {
		return fmt.Errorf("%w: snapshot-log entry is missing required snapshot-id", ErrInvalidMetadata)
	}
	if wire.TimestampMs == nil {
		return fmt.Errorf("%w: snapshot-log entry is missing required timestamp-ms", ErrInvalidMetadata)
	}

	*e = SnapshotLogEntry{SnapshotID: *wire.SnapshotID, TimestampMs: *wire.TimestampMs}

	return nil
}

// SnapshotLogEntryAsOf returns the snapshot-log entry with the greatest
// timestamp at or before timestampMs (or strictly before it when inclusive is
// false), and whether one was found. Snapshot-log entries can be out of
// chronological order when commits have small clock skews, so the entry is
// chosen by timestamp rather than by position. On equal timestamps the earliest
// entry in log order wins, matching Java's
// SnapshotUtil.nullableSnapshotIdAsOfTime. It is the time-travel resolution
// used by the as-of-timestamp scan and the metadata_log_entries metadata table.
func SnapshotLogEntryAsOf(entries iter.Seq[SnapshotLogEntry], timestampMs int64, inclusive bool) (SnapshotLogEntry, bool) {
	var (
		best  SnapshotLogEntry
		found bool
	)

	for entry := range entries {
		eligible := entry.TimestampMs < timestampMs
		if inclusive {
			eligible = entry.TimestampMs <= timestampMs
		}

		if eligible && (!found || entry.TimestampMs > best.TimestampMs) {
			best = entry
			found = true
		}
	}

	return best, found
}

type SnapshotSummaryCollector struct {
	metrics                          updateMetrics
	partitionMetrics                 map[string]updateMetrics
	partitionPathPlans               map[snapshotPartitionPathKey][]snapshotPartitionPathPlan
	maxChangedPartitionsForSummaries int
}

// Spec IDs are unique only within a table, so a collector used across table
// metadata can see different specs with the same ID. Plans are grouped by
// schema and spec ID, and a lookup matches the spec itself within the group.
type snapshotPartitionPathKey struct {
	schema *iceberg.Schema
	specID int
}

type snapshotPartitionPathPlan struct {
	spec          iceberg.PartitionSpec
	partitionType iceberg.StructType
	pathPlan      partitionPathPlan
}

// partitionPath reuses schema-dependent formatting state across files in the
// same snapshot summary.
func (s *SnapshotSummaryCollector) partitionPath(partition map[int]any, sc *iceberg.Schema, spec iceberg.PartitionSpec) string {
	if s.partitionPathPlans == nil {
		s.partitionPathPlans = make(map[snapshotPartitionPathKey][]snapshotPartitionPathPlan)
	}

	key := snapshotPartitionPathKey{schema: sc, specID: spec.ID()}
	plans := s.partitionPathPlans[key]
	i := slices.IndexFunc(plans, func(p snapshotPartitionPathPlan) bool { return p.spec.Equals(spec) })
	var plan snapshotPartitionPathPlan
	if i >= 0 {
		plan = plans[i]
	} else {
		partitionType := spec.PartitionType(sc)
		pathPlan := partitionPathPlan{fields: make([]partitionPathField, 0, partitionType.NumFields())}
		for i, field := range spec.Fields() {
			pathField := partitionPathField{
				escapedName: field.EscapedName(),
				transform:   field.Transform,
				resultType:  partitionType.Field(i).Type,
			}
			pathPlan.fields = append(pathPlan.fields, pathField)
			pathPlan.estimatedSize += len(pathField.escapedName) + 20
		}

		plan = snapshotPartitionPathPlan{spec: spec, partitionType: partitionType, pathPlan: pathPlan}
		s.partitionPathPlans[key] = append(plans, plan)
	}

	return plan.pathPlan.format(borrowedPartitionRecord{partition: partition, partitionType: plan.partitionType})
}

func (s *SnapshotSummaryCollector) setPartitionSummaryLimit(limit int) {
	s.maxChangedPartitionsForSummaries = limit
}

func (s *SnapshotSummaryCollector) updatePartitionMetrics(partitionPath string, df iceberg.DataFile, isAddFile bool) error {
	if s.partitionMetrics == nil {
		s.partitionMetrics = make(map[string]updateMetrics)
	}

	metrics := s.partitionMetrics[partitionPath]
	if isAddFile {
		if err := metrics.addDataFile(df); err != nil {
			return err
		}
	} else {
		if err := metrics.removeFile(df); err != nil {
			return err
		}
	}
	s.partitionMetrics[partitionPath] = metrics

	return nil
}

func (s *SnapshotSummaryCollector) addFile(df iceberg.DataFile, sc *iceberg.Schema, spec iceberg.PartitionSpec) error {
	if err := s.metrics.addDataFile(df); err != nil {
		return err
	}

	partition := dataFilePartition(df)
	if len(partition) > 0 {
		partitionPath := s.partitionPath(partition, sc, spec)

		return s.updatePartitionMetrics(partitionPath, df, true)
	}

	return nil
}

func (s *SnapshotSummaryCollector) removeFile(df iceberg.DataFile, sc *iceberg.Schema, spec iceberg.PartitionSpec) error {
	if err := s.metrics.removeFile(df); err != nil {
		return err
	}

	partition := dataFilePartition(df)
	if len(partition) > 0 {
		partitionPath := s.partitionPath(partition, sc, spec)

		return s.updatePartitionMetrics(partitionPath, df, false)
	}

	return nil
}

func (s *SnapshotSummaryCollector) partitionSummary(metrics *updateMetrics) string {
	props := metrics.toProps()
	parts := make([]string, 0, len(props))
	for k, v := range props {
		parts = append(parts, k+"="+v)
	}
	slices.Sort(parts)

	return strings.Join(parts, ",")
}

func (s *SnapshotSummaryCollector) build() iceberg.Properties {
	props := s.metrics.toProps()
	changedPartitionsSize := len(s.partitionMetrics)
	setWhenPositive(props, changedPartitionCountProp, int64(changedPartitionsSize))
	if changedPartitionsSize <= s.maxChangedPartitionsForSummaries {
		for partPath, updateMetricsPart := range s.partitionMetrics {
			if summary := s.partitionSummary(&updateMetricsPart); len(summary) > 0 {
				props[changedPartitionPrefix+partPath] = summary
			}
		}
	}

	return props
}

func updateSnapshotSummaries(sum Summary, previous iceberg.Properties) (Summary, error) {
	switch sum.Operation {
	case OpAppend, OpOverwrite, OpDelete, OpReplace:
	default:
		return sum, fmt.Errorf("%w: operation: %s", iceberg.ErrNotImplemented, sum.Operation)
	}

	if sum.Properties == nil {
		sum.Properties = make(iceberg.Properties)
	}

	if previous == nil {
		previous = iceberg.Properties{
			totalDataFilesKey:   "0",
			totalDeleteFilesKey: "0",
			totalRecordsKey:     "0",
			totalFileSizeKey:    "0",
			totalPosDeletesKey:  "0",
			totalEqDeletesKey:   "0",
		}
	}

	// A total is carried forward only when the previous snapshot reports it
	// as a valid non-negative number. A missing or unparseable total is
	// unknown and is left out rather than restarted from 0, matching Java's
	// SnapshotProducer.updateTotal.
	updateTotals := func(totalProp, addedProp, removedProp string) {
		prevTotal, ok := previous[totalProp]
		if !ok {
			return
		}

		newTotal, err := strconv.ParseInt(prevTotal, 10, 64)
		if err != nil || newTotal < 0 {
			return
		}

		newTotal += sum.Properties.GetInt64(addedProp, 0)
		newTotal -= sum.Properties.GetInt64(removedProp, 0)

		if newTotal >= 0 {
			sum.Properties[totalProp] = strconv.FormatInt(newTotal, 10)
		}
	}

	updateTotals(totalDataFilesKey, addedDataFilesKey, deletedDataFilesKey)
	updateTotals(totalDeleteFilesKey, addedDeleteFilesKey, removedDeleteFilesKey)
	updateTotals(totalRecordsKey, addedRecordsKey, deletedRecordsKey)
	updateTotals(totalFileSizeKey, addedFileSizeKey, removedFileSizeKey)
	updateTotals(totalPosDeletesKey, addedPosDeletesKey, removedPosDeletesKey)
	updateTotals(totalEqDeletesKey, addedEqDeletesKey, removedEqDeletesKey)

	return sum, nil
}
