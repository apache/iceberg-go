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

package codec

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/twmb/avro"
)

// EncodeFileScanTask encodes a FileScanTask for cross-process transport.
// Each carried DataFile is encoded with [EncodeDataFile] and wrapped in
// a small record that also carries the scan range and v3 row lineage. A task
// residual, when present, is appended as a framed JSON extension.
// The planning snapshot ID is not encoded, so ordinary scans remain compatible
// with older workers. Use [EncodeCompactionFileScanTask] to preserve the ID.
// The (spec, schema, version) triple must match what [DecodeFileScanTask]
// is given on the receiver.
//
// All carried DataFiles (data, positional deletes, equality deletes,
// and deletion vectors) must share the supplied spec.ID(): every file's
// SpecID is validated and a mismatch returns an error. After partition
// evolution, delete files may have been written under a different
// partition spec than the data file; the caller is responsible for
// partitioning the FileScanTask by per-file specID and calling
// EncodeFileScanTask once per group.
// The scan range is checked against the DataFile's recorded file size, which
// is manifest metadata rather than a filesystem stat.
func EncodeFileScanTask(task table.FileScanTask, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) ([]byte, error) {
	task.PlanningSnapshotID = nil

	return encodeFileScanTask(task, spec, schema, version)
}

// EncodeCompactionFileScanTask encodes a task with its planning snapshot ID
// for distributed compaction. The task must have a known planning snapshot.
// Upgrade workers to a decoder that supports the snapshot extension before
// using this function. To use the ordinary codec with older workers, retain
// the planning snapshot on the coordinator and call
// [table.RewriteFiles.ValidateFromSnapshot] before committing worker results.
// The remaining encoding requirements are the same as [EncodeFileScanTask].
func EncodeCompactionFileScanTask(task table.FileScanTask, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) ([]byte, error) {
	if task.PlanningSnapshotID == nil {
		return nil, fmt.Errorf("%w: codec: EncodeCompactionFileScanTask: missing planning snapshot ID", iceberg.ErrInvalidArgument)
	}

	return encodeFileScanTask(task, spec, schema, version)
}

func encodeFileScanTask(task table.FileScanTask, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) ([]byte, error) {
	if version < 1 || version > 3 {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: unsupported format version %d", version)
	}
	if task.Start < 0 {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: start must be non-negative: %d", task.Start)
	}
	if task.Length < 0 {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: length must be non-negative: %d", task.Length)
	}
	// Validate the primary data file's spec, like encodeDataFileSlice does for
	// every delete/equality/DV file.
	if err := checkDataFileSpecID(task.File, spec); err != nil {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: %w", err)
	}
	if err := validateScanRange(task.Start, task.Length, task.File.FileSizeBytes()); err != nil {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: %w", err)
	}
	fileBytes, err := EncodeDataFile(task.File, spec, schema, version)
	if err != nil {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: file: %w", err)
	}
	del, err := encodeDataFileSlice(task.DeleteFiles, spec, schema, version)
	if err != nil {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: delete files: %w", err)
	}
	eq, err := encodeDataFileSlice(task.EqualityDeleteFiles, spec, schema, version)
	if err != nil {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: equality delete files: %w", err)
	}
	dv, err := encodeDataFileSlice(task.DeletionVectorFiles, spec, schema, version)
	if err != nil {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: deletion vector files: %w", err)
	}
	envelope := fileScanTaskEnvelope{
		File:                fileBytes,
		DeleteFiles:         del,
		EqualityDeleteFiles: eq,
		DeletionVectorFiles: dv,
		Start:               task.Start,
		Length:              task.Length,
		FirstRowID:          task.FirstRowID,
		DataSequenceNumber:  task.DataSequenceNumber,
	}
	encodedTask, err := fileScanTaskSchema.Encode(&envelope)
	if err != nil {
		return nil, err
	}
	if task.PlanningSnapshotID != nil {
		encodedTask = append(encodedTask, fileScanTaskSnapshotMagic...)
		encodedTask = binary.AppendVarint(encodedTask, *task.PlanningSnapshotID)
	}
	if task.Residual == nil {
		return encodedTask, nil
	}

	encoded, err := json.Marshal(task.Residual)
	if err != nil && schema != nil {
		// Unbound timestamp predicates need the field type to choose timestamp
		// versus timestamptz JSON. Bind only as a marshal fallback; already-bound
		// expressions marshal directly and must not be rebound.
		if bound, bindErr := iceberg.BindExpr(schema, task.Residual, true); bindErr == nil {
			encoded, err = json.Marshal(bound)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("codec: EncodeFileScanTask: residual: %w", err)
	}
	encodedTask = append(encodedTask, fileScanTaskResidualMagic...)
	encodedTask = binary.AppendUvarint(encodedTask, uint64(len(encoded)))
	encodedTask = append(encodedTask, encoded...)

	return encodedTask, nil
}

// DecodeFileScanTask reverses [EncodeFileScanTask] and
// [EncodeCompactionFileScanTask]. The triple
// (spec, schema, version) must match the encoder.
// Decode accepts non-negative ranges beyond the recorded file size for
// interoperability with foreign encoders; callers that re-encode the task
// must validate the range before doing so.
func DecodeFileScanTask(data []byte, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) (table.FileScanTask, error) {
	if version < 1 || version > 3 {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: unsupported format version %d", version)
	}
	var envelope fileScanTaskEnvelope
	rest, err := fileScanTaskSchema.Decode(data, &envelope)
	if err != nil {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: decode: %w", err)
	}
	if envelope.Start < 0 {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: start must be non-negative: %d", envelope.Start)
	}
	if envelope.Length < 0 {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: length must be non-negative: %d", envelope.Length)
	}
	file, err := DecodeDataFile(envelope.File, spec, schema, version)
	if err != nil {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: file: %w", err)
	}
	del, err := decodeDataFileSlice(envelope.DeleteFiles, spec, schema, version)
	if err != nil {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: delete files: %w", err)
	}
	eq, err := decodeDataFileSlice(envelope.EqualityDeleteFiles, spec, schema, version)
	if err != nil {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: equality delete files: %w", err)
	}
	dv, err := decodeDataFileSlice(envelope.DeletionVectorFiles, spec, schema, version)
	if err != nil {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: deletion vector files: %w", err)
	}
	var snapshotID *int64
	if afterMagic, ok := bytes.CutPrefix(rest, fileScanTaskSnapshotMagic); ok {
		id, n := binary.Varint(afterMagic)
		if n <= 0 {
			return table.FileScanTask{}, errors.New("codec: DecodeFileScanTask: invalid planning snapshot ID")
		}
		snapshotID, rest = &id, afterMagic[n:]
	}
	residual, err := decodeFileScanTaskResidual(rest, schema)
	if err != nil {
		return table.FileScanTask{}, fmt.Errorf("codec: DecodeFileScanTask: residual: %w", err)
	}

	return table.FileScanTask{
		File:                file,
		DeleteFiles:         del,
		EqualityDeleteFiles: eq,
		DeletionVectorFiles: dv,
		Start:               envelope.Start,
		Length:              envelope.Length,
		Residual:            residual,
		FirstRowID:          envelope.FirstRowID,
		DataSequenceNumber:  envelope.DataSequenceNumber,
		PlanningSnapshotID:  snapshotID,
	}, nil
}

// validateScanRange checks a non-negative scan range against a recorded file
// size. Callers must reject negative start and length values first. The end is
// checked as a subtraction after confirming start <= fileSize, so the
// fileSize-start subtraction cannot underflow and start+length cannot overflow.
func validateScanRange(start, length, fileSize int64) error {
	if start > fileSize || length > fileSize-start {
		return fmt.Errorf("scan range start=%d length=%d exceeds file size %d", start, length, fileSize)
	}

	return nil
}

// fileScanTaskShape is a compile-time drift guard for FileScanTask.
// Go only permits struct conversion between two types that have
// identical underlying field sequences (names, types, and order; tags
// are ignored), so the var _ below fails to build the moment
// table.FileScanTask gains, loses, renames, retypes, or reorders a
// field. That forces a deliberate decision about whether the change
// must be carried by [EncodeFileScanTask] / [DecodeFileScanTask]; when
// extending, update the base envelope or extension framing, the encode/decode
// bodies, and this shape together.
type fileScanTaskShape struct {
	File                iceberg.DataFile
	DeleteFiles         []iceberg.DataFile
	EqualityDeleteFiles []iceberg.DataFile
	DeletionVectorFiles []iceberg.DataFile
	Start, Length       int64
	Residual            iceberg.BooleanExpression
	FirstRowID          *int64
	DataSequenceNumber  *int64
	PlanningSnapshotID  *int64
}

var _ = table.FileScanTask(fileScanTaskShape{})

// fileScanTaskEnvelope is the base Avro on-wire shape. The DataFile payloads
// (File and the three delete-file lists) are themselves [EncodeDataFile]
// bytes; this struct frames them with the scan range and v3 lineage. Optional
// extensions such as Residual are appended after this stable base envelope.
type fileScanTaskEnvelope struct {
	File                []byte   `avro:"file"`
	DeleteFiles         [][]byte `avro:"delete_files"`
	EqualityDeleteFiles [][]byte `avro:"equality_delete_files"`
	DeletionVectorFiles [][]byte `avro:"deletion_vector_files"`
	Start               int64    `avro:"start"`
	Length              int64    `avro:"length"`
	FirstRowID          *int64   `avro:"first_row_id"`
	DataSequenceNumber  *int64   `avro:"data_sequence_number"`
}

const fileScanTaskSchemaJSON = `{
  "type": "record",
  "name": "file_scan_task",
  "fields": [
    {"name": "file", "type": "bytes"},
    {"name": "delete_files", "type": {"type": "array", "items": "bytes"}},
    {"name": "equality_delete_files", "type": {"type": "array", "items": "bytes"}},
    {"name": "deletion_vector_files", "type": {"type": "array", "items": "bytes"}},
    {"name": "start", "type": "long"},
    {"name": "length", "type": "long"},
    {"name": "first_row_id", "type": ["null", "long"]},
    {"name": "data_sequence_number", "type": ["null", "long"]}
  ]
}`

var fileScanTaskSchema *avro.Schema

// The optional snapshot ID precedes the optional residual. The Avro
// envelope and residual framing stay stable for tasks without a snapshot ID.
var fileScanTaskSnapshotMagic = []byte{0xf5, 's', 'n', 'p', 1}

var fileScanTaskResidualMagic = []byte{0xf5, 'r', 'e', 's', 1}

func init() {
	s, err := avro.Parse(fileScanTaskSchemaJSON)
	if err != nil {
		panic("codec: fileScanTaskSchema invalid: " + err.Error())
	}
	fileScanTaskSchema = s
}

func decodeFileScanTaskResidual(data []byte, schema *iceberg.Schema) (iceberg.BooleanExpression, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if !bytes.HasPrefix(data, fileScanTaskResidualMagic) {
		return nil, errors.New("unknown trailing extension")
	}
	data = data[len(fileScanTaskResidualMagic):]
	size, n := binary.Uvarint(data)
	if n <= 0 {
		return nil, errors.New("invalid residual length")
	}
	data = data[n:]
	if size != uint64(len(data)) {
		return nil, fmt.Errorf("residual length is %d, payload has %d bytes", size, len(data))
	}

	return iceberg.ParseExpr(data, schema)
}

// checkDataFileSpecID verifies a data file's SpecID matches the codec spec.
// EncodeDataFile encodes partition data against the passed-in spec, so a file
// carrying a different spec would silently mis-map or drop partition values and
// still succeed. Every file in a FileScanTask must therefore share spec.ID().
func checkDataFileSpecID(f iceberg.DataFile, spec iceberg.PartitionSpec) error {
	if isNilDataFile(f) {
		return fmt.Errorf("%w: data file is nil", iceberg.ErrInvalidArgument)
	}
	if int(f.SpecID()) != spec.ID() {
		return fmt.Errorf("data file spec id %d does not match codec spec id %d (partition evolution requires per-spec grouping)", f.SpecID(), spec.ID())
	}

	return nil
}

func isNilDataFile(f iceberg.DataFile) bool {
	if f == nil {
		return true
	}

	v := reflect.ValueOf(f)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice, reflect.UnsafePointer:
		return v.IsNil()
	default:
		return false
	}
}

func encodeDataFileSlice(files []iceberg.DataFile, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) ([][]byte, error) {
	if len(files) == 0 {
		return nil, nil
	}
	out := make([][]byte, 0, len(files))
	for i, f := range files {
		if err := checkDataFileSpecID(f, spec); err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, err)
		}
		b, err := EncodeDataFile(f, spec, schema, version)
		if err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, err)
		}
		out = append(out, b)
	}

	return out, nil
}

func decodeDataFileSlice(blobs [][]byte, spec iceberg.PartitionSpec, schema *iceberg.Schema, version int) ([]iceberg.DataFile, error) {
	if len(blobs) == 0 {
		return nil, nil
	}
	out := make([]iceberg.DataFile, 0, len(blobs))
	for i, b := range blobs {
		df, err := DecodeDataFile(b, spec, schema, version)
		if err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, err)
		}
		out = append(out, df)
	}

	return out, nil
}
