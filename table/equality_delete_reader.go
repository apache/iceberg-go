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
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"reflect"
	"slices"
	"sync"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	iceinternal "github.com/apache/iceberg-go/internal"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table/internal"
	"golang.org/x/sync/errgroup"
)

var ErrAmbiguousEqualityColumn = errors.New("equality delete column is ambiguous")

// ErrConflictingEqualityDeleteMetadata indicates incompatible metadata for one delete-file path.
var ErrConflictingEqualityDeleteMetadata = errors.New("conflicting equality delete metadata")

// equalityDeleteSet holds the set of delete keys and the column names
// used to look them up in data records. Each set corresponds to one
// group of equality field IDs — delete files with different field IDs
// produce separate sets. Key material and metadata are immutable after
// construction; derived typed indexes are built once and shared safely.
// Typed indexes retain additional map storage alongside keys for the lifetime
// of the set. Merged groups can hold their own indexes on top of per-file ones.
// Do not copy the set after the first use of an index.
type equalityDeleteSet struct {
	keys       set[string]
	fieldIDs   []int
	colNames   []string
	fieldTypes []iceberg.Type // Logical types used to encode keys across schema promotions.

	singleInt64Once sync.Once
	singleInt64     *singleInt64EqualityDeleteSet
	singleInt32Once sync.Once
	singleInt32     *singleInt32EqualityDeleteSet
	singleBytesOnce sync.Once
	singleBytes     *singleBytesEqualityDeleteSet
}

type arrowFieldRef struct {
	path []int
}

type arrowFieldRefsByID map[int][]arrowFieldRef

func equalityFieldLocation(filePath string) string {
	location := filePath
	if location == "" {
		location = "data record"
	}

	return location
}

func equalityFieldTypes(schema *iceberg.Schema, fieldIDs []int) ([]iceberg.Type, error) {
	fieldTypes := make([]iceberg.Type, len(fieldIDs))
	for i, fieldID := range fieldIDs {
		field, ok := schema.FindFieldByID(fieldID)
		if !ok {
			return nil, fmt.Errorf("equality field ID %d not found in schema", fieldID)
		}
		fieldTypes[i] = field.Type
	}

	return fieldTypes, nil
}

func equalityArrowFieldTypes(schema *arrow.Schema, refs []arrowFieldRef, fieldIDs []int) ([]iceberg.Type, error) {
	fieldTypes := make([]iceberg.Type, len(refs))
	for i, ref := range refs {
		if len(ref.path) == 0 {
			return nil, fmt.Errorf("equality field ID %d has an empty Arrow path", fieldIDs[i])
		}

		field := schema.Field(ref.path[0])
		for _, index := range ref.path[1:] {
			structType, ok := field.Type.(*arrow.StructType)
			if !ok {
				return nil, fmt.Errorf("equality field ID %d has a non-struct parent in its Arrow path", fieldIDs[i])
			}
			field = structType.Field(index)
		}

		typ, err := ArrowTypeToIceberg(field.Type, false)
		if err != nil {
			return nil, fmt.Errorf("resolve Arrow type for equality field ID %d: %w", fieldIDs[i], err)
		}
		fieldTypes[i] = typ
	}

	return fieldTypes, nil
}

// indexArrowFields derives Arrow child paths from the structurally aligned,
// ID-resolved Iceberg file schema. It deliberately ignores names: dots in an
// Iceberg name are literal and must not be interpreted as a path.
func indexArrowFields(schema *iceberg.Schema) arrowFieldRefsByID {
	refs := make(arrowFieldRefsByID)
	if schema == nil {
		return refs
	}

	var visit func([]iceberg.NestedField, []int)
	visit = func(fields []iceberg.NestedField, parentPath []int) {
		for i, field := range fields {
			path := append(append([]int(nil), parentPath...), i)
			refs[field.ID] = append(refs[field.ID], arrowFieldRef{path: path})

			if nested, ok := field.Type.(iceberg.StructType); ok {
				visit(nested.Fields(), path)
			}
		}
	}
	visit(schema.Fields(), nil)

	return refs
}

type requestedArrowFieldResolver struct {
	requested map[int]struct{}
	refs      arrowFieldRefsByID
	path      []int
	pathBuf   [8]int
}

func (r *requestedArrowFieldResolver) visit(fields iter.Seq2[int, iceberg.NestedField]) {
	for i, field := range fields {
		parentLen := len(r.path)
		r.path = append(r.path, i)

		if _, ok := r.requested[field.ID]; ok {
			r.refs[field.ID] = append(r.refs[field.ID], arrowFieldRef{path: slices.Clone(r.path)})
		}

		if nested, ok := field.Type.(iceberg.StructType); ok {
			r.visit(nested.All())
		}

		r.path = r.path[:parentLen]
	}
}

// resolveArrowFieldsByID resolves paths only for the requested field IDs.
// It walks the schema without copying field lists and keeps one reusable path stack,
// copying a path only when it matches an equality field.
func resolveArrowFieldsByID(schema *iceberg.Schema, fieldIDs []int) arrowFieldRefsByID {
	refs := make(arrowFieldRefsByID, len(fieldIDs))
	if schema == nil || len(fieldIDs) == 0 {
		return refs
	}

	requested := make(map[int]struct{}, len(fieldIDs))
	for _, fieldID := range fieldIDs {
		requested[fieldID] = struct{}{}
	}

	resolver := requestedArrowFieldResolver{
		requested: requested,
		refs:      refs,
	}
	resolver.path = resolver.pathBuf[:0]
	resolver.visit(schema.All())

	return refs
}

// indexArrowFieldsByMetadata is used for delete files whose Arrow fields carry
// IDs directly, before any name mapping is needed.
func indexArrowFieldsByMetadata(schema *arrow.Schema) arrowFieldRefsByID {
	refs := make(arrowFieldRefsByID)
	var visit func([]arrow.Field, []int)
	visit = func(fields []arrow.Field, parentPath []int) {
		for i, field := range fields {
			path := append(append([]int(nil), parentPath...), i)
			if id := getFieldID(field); id != nil {
				refs[*id] = append(refs[*id], arrowFieldRef{path: path})
			}

			if nested, ok := field.Type.(*arrow.StructType); ok {
				visit(nested.Fields(), path)
			}
		}
	}
	visit(schema.Fields(), nil)

	return refs
}

type requestedArrowMetadataFieldResolver struct {
	requested map[int]struct{}
	refs      arrowFieldRefsByID
	path      []int
	pathBuf   [8]int
}

func (r *requestedArrowMetadataFieldResolver) visitField(field arrow.Field, index int) {
	parentLen := len(r.path)
	r.path = append(r.path, index)

	if id := getFieldID(field); id != nil {
		if _, ok := r.requested[*id]; ok {
			r.refs[*id] = append(r.refs[*id], arrowFieldRef{path: slices.Clone(r.path)})
		}
	}

	if nested, ok := field.Type.(*arrow.StructType); ok {
		r.visitStruct(nested)
	}

	r.path = r.path[:parentLen]
}

func (r *requestedArrowMetadataFieldResolver) visitStruct(schema *arrow.StructType) {
	for i := range schema.NumFields() {
		r.visitField(schema.Field(i), i)
	}
}

// resolveArrowFieldsByMetadata resolves paths only for requested field IDs in
// an Arrow schema whose fields carry Iceberg IDs in metadata.
func resolveArrowFieldsByMetadata(schema *arrow.Schema, fieldIDs []int) arrowFieldRefsByID {
	refs := make(arrowFieldRefsByID, len(fieldIDs))
	if schema == nil || len(fieldIDs) == 0 {
		return refs
	}

	requested := make(map[int]struct{}, len(fieldIDs))
	for _, fieldID := range fieldIDs {
		requested[fieldID] = struct{}{}
	}

	resolver := requestedArrowMetadataFieldResolver{
		requested: requested,
		refs:      refs,
	}
	resolver.path = resolver.pathBuf[:0]
	for i := range schema.NumFields() {
		resolver.visitField(schema.Field(i), i)
	}

	return refs
}

func resolveArrowField(refs arrowFieldRefsByID, fieldID int, fieldName, filePath string) (arrowFieldRef, error) {
	matches := refs[fieldID]
	location := equalityFieldLocation(filePath)
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		return arrowFieldRef{}, fmt.Errorf("%w: equality field ID %d (%s) in %s: found %d fields",
			ErrAmbiguousEqualityColumn, fieldID, fieldName, location, len(matches))
	}

	return arrowFieldRef{}, fmt.Errorf("equality field ID %d (%s) not found in %s", fieldID, fieldName, location)
}

func arrowArraysAtField(record arrow.RecordBatch, ref arrowFieldRef, fieldID int, fieldName, filePath string) (arrow.Array, []arrow.Array, error) {
	location := filePath
	if location == "" {
		location = "data record"
	}
	if len(ref.path) == 0 || ref.path[0] >= int(record.NumCols()) {
		return nil, nil, fmt.Errorf("equality field ID %d (%s) not found in %s", fieldID, fieldName, location)
	}

	result := record.Column(ref.path[0])
	parents := make([]arrow.Array, 0, len(ref.path)-1)
	for _, index := range ref.path[1:] {
		structArray, ok := result.(*array.Struct)
		if !ok || index >= structArray.NumField() {
			return nil, nil, fmt.Errorf("equality field ID %d (%s) has unsupported nested path in %s", fieldID, fieldName, location)
		}
		parents = append(parents, result)
		result = structArray.Field(index)
	}

	return result, parents, nil
}

// makeArrowFieldEncoderFromArray preserves nulls in struct parents before
// encoding the logical leaf value.
func makeArrowFieldEncoderFromArray(column arrow.Array, parents []arrow.Array) colEncoder {
	encoder := makeColEncoder(column)
	if len(parents) == 0 {
		return encoder
	}

	return func(buf *bytes.Buffer, row int) {
		for _, parent := range parents {
			if parent.IsNull(row) {
				buf.WriteByte(0)

				return
			}
		}

		encoder(buf, row)
	}
}

func makeArrowFieldEncoderWithTypes(
	ctx context.Context,
	record arrow.RecordBatch,
	ref arrowFieldRef,
	fieldID int,
	fieldName, filePath string,
	sourceType, targetType iceberg.Type,
) (colEncoder, func(), error) {
	if sourceType == nil || targetType == nil {
		return nil, nil, fmt.Errorf("%w: missing equality delete type for field %d (%s)",
			iceberg.ErrInvalidArgument, fieldID, fieldName)
	}
	column, parents, err := arrowArraysAtField(record, ref, fieldID, fieldName, filePath)
	if err != nil {
		return nil, nil, err
	}

	var release func()
	if canDowncastTimestampPrecision(sourceType, targetType, true) {
		// A nanosecond column under a microsecond table column, such as Spark
		// INT96, keys on the microseconds the scan projects it to. This holds
		// for data files and equality delete files alike, on every format
		// version.
		arrowType, err := TypeToArrowType(targetType, false, false)
		if err != nil {
			return nil, nil, err
		}
		values, okValues := column.(*array.Timestamp)
		targetArrowType, okTarget := arrowType.(*arrow.TimestampType)
		if !okValues || !okTarget {
			return nil, nil, fmt.Errorf("%w: equality delete field %d (%s) is %s, not a timestamp",
				iceberg.ErrInvalidArgument, fieldID, fieldName, column.DataType())
		}
		floored := floorTimestampNanosecondsToMicroseconds(compute.GetAllocator(ctx), values, targetArrowType)
		column = floored
		release = floored.Release
	} else if !sourceType.Equals(targetType) {
		// Iceberg v3 permits date-to-timestamp promotions, which PromoteType
		// does not handle; use the same exception as schema projection.
		if !canPromoteDateToTimestamp(sourceType, targetType) {
			if _, err := iceberg.PromoteType(sourceType, targetType); err != nil {
				return nil, nil, fmt.Errorf("cannot promote equality delete field %d (%s) from %s to %s: %w",
					fieldID, fieldName, sourceType, targetType, err)
			}
		}

		targetArrowType, err := TypeToArrowType(targetType, false, false)
		if err != nil {
			return nil, nil, err
		}
		if !arrow.TypeEqual(column.DataType(), targetArrowType) {
			promoted, err := compute.CastArray(ctx, column, compute.SafeCastOptions(targetArrowType))
			if err != nil {
				return nil, nil, fmt.Errorf("cast equality delete field %d (%s) from %s to %s: %w",
					fieldID, fieldName, column.DataType(), targetArrowType, err)
			}
			column = promoted
			release = promoted.Release
		}
	}

	return makeArrowFieldEncoderFromArray(column, parents), release, nil
}

func makeArrowFieldEncodersWithTypes(
	ctx context.Context,
	record arrow.RecordBatch,
	fieldRefs []arrowFieldRef,
	fieldIDs []int,
	colNames []string,
	sourceTypes []iceberg.Type,
	fieldTypes []iceberg.Type,
	filePath string,
) ([]colEncoder, func(), error) {
	if len(fieldRefs) != len(fieldIDs) || len(fieldIDs) != len(colNames) {
		return nil, nil, fmt.Errorf("%w: mismatched equality delete field metadata", iceberg.ErrInvalidArgument)
	}
	if len(fieldTypes) != len(fieldIDs) {
		return nil, nil, fmt.Errorf("%w: equality delete set has %d field IDs and %d field types",
			iceberg.ErrInvalidArgument, len(fieldIDs), len(fieldTypes))
	}
	if len(sourceTypes) != len(fieldIDs) {
		return nil, nil, fmt.Errorf("%w: equality delete set has %d field IDs and %d source types",
			iceberg.ErrInvalidArgument, len(fieldIDs), len(sourceTypes))
	}

	encoders := make([]colEncoder, len(fieldIDs))
	var releases []func()
	release := func() {
		for _, cleanup := range releases {
			cleanup()
		}
	}
	for i, fieldID := range fieldIDs {
		encoder, cleanup, err := makeArrowFieldEncoderWithTypes(
			ctx, record, fieldRefs[i], fieldID, colNames[i], filePath, sourceTypes[i], fieldTypes[i])
		if err != nil {
			release()

			return nil, nil, err
		}
		encoders[i] = encoder
		if cleanup != nil {
			releases = append(releases, cleanup)
		}
	}

	return encoders, release, nil
}

type equalityDeleteFileSet struct {
	id       int
	groupKey string
	*equalityDeleteSet
}

func newEqualityDeleteFileSet(id int, deleteSet *equalityDeleteSet) *equalityDeleteFileSet {
	return &equalityDeleteFileSet{
		id: id,
		// Keys are encoded in fieldIDs order, so this key must remain
		// order-sensitive unless the encoded keys are canonicalized too.
		groupKey:          fmt.Sprint(deleteSet.fieldIDs),
		equalityDeleteSet: deleteSet,
	}
}

func sameEqualityFieldIDSet(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}

	for _, id := range left {
		if !slices.Contains(right, id) {
			return false
		}
	}
	for _, id := range right {
		if !slices.Contains(left, id) {
			return false
		}
	}

	return true
}

func dataFileHasPointerIdentity(dataFile iceberg.DataFile) bool {
	return reflect.TypeOf(dataFile).Kind() == reflect.Pointer
}

func validateEqualityDeleteMetadata(
	dataFile iceberg.DataFile,
	existingFile iceberg.DataFile,
	existingFieldIDs []int,
	existingHasPointerIdentity bool,
) error {
	// Callers have already inspected ContentType, so both files must be non-nil.
	// A pointer-backed retained file makes interface identity comparison safe,
	// even when a later custom DataFile value itself is not comparable.
	if existingHasPointerIdentity && dataFile == existingFile {
		return nil
	}

	fieldIDs := dataFileEqualityFieldIDsRef(dataFile)
	if len(fieldIDs) == 0 {
		return fmt.Errorf("%w: equality delete file %s", ErrEmptyEqualityFieldIDs, dataFile.FilePath())
	}
	// Equality delete field IDs are a set predicate. The first file keeps its
	// encoding order; later entries for the same path may list the same IDs in
	// a different order.
	if dataFile.FileFormat() == existingFile.FileFormat() && sameEqualityFieldIDSet(fieldIDs, existingFieldIDs) {
		return nil
	}

	return fmt.Errorf(
		"%w for file %s: first format=%s equality field IDs=%v, later format=%s equality field IDs=%v",
		ErrConflictingEqualityDeleteMetadata, dataFile.FilePath(),
		existingFile.FileFormat(), existingFieldIDs, dataFile.FileFormat(), fieldIDs)
}

func schemaForEqualityFields(current *iceberg.Schema, schemas []*iceberg.Schema, fieldIDs []int) *iceberg.Schema {
	hasAllFields := func(schema *iceberg.Schema) bool {
		for _, fieldID := range fieldIDs {
			if _, ok := schema.FindFieldByID(fieldID); !ok {
				return false
			}
		}

		return true
	}

	if hasAllFields(current) {
		return current
	}
	// Scan tasks do not retain the equality delete's sequence number, so use
	// the newest schema that can resolve the file's complete equality key.
	for _, v := range slices.Backward(schemas) {
		if hasAllFields(v) {
			return v
		}
	}

	return current
}

// missingEqualityProjectionFields resolves fields absent from the file schema
// once for both the physical read projection and the logical equality schema.
func missingEqualityProjectionFields(
	fileSchema, currentSchema *iceberg.Schema,
	schemas []*iceberg.Schema,
	deleteSets []*equalityDeleteSet,
) ([]iceberg.NestedField, error) {
	var missing []iceberg.NestedField

	for _, deleteSet := range deleteSets {
		for _, fieldID := range deleteSet.fieldIDs {
			if _, ok := fileSchema.FindFieldByID(fieldID); ok {
				continue
			}

			fieldSchema := schemaForEqualityFields(currentSchema, schemas, []int{fieldID})
			if _, ok := fieldSchema.FindFieldByID(fieldID); !ok {
				return nil, fmt.Errorf("equality field ID %d not found in current or historical schema", fieldID)
			}

			projected, err := iceberg.PruneColumns(fieldSchema, map[int]iceberg.Void{fieldID: {}}, true)
			if err != nil {
				return nil, err
			}

			missing = mergeEqualityProjectionFields(missing, projected.Fields())
		}
	}

	return missing, nil
}

// equalityDeleteReadSchema adds missing equality fields to the schema used to
// project data rows. Older files may not physically contain a field that was
// added later, but Iceberg still requires that field to be read using its
// initial default or null value when applying equality deletes.
func equalityDeleteReadSchema(
	fileSchema, currentSchema *iceberg.Schema,
	schemas []*iceberg.Schema,
	deleteSets []*equalityDeleteSet,
) (*iceberg.Schema, error) {
	missing, err := missingEqualityProjectionFields(fileSchema, currentSchema, schemas, deleteSets)
	if err != nil {
		return nil, err
	}
	if len(missing) == 0 {
		return fileSchema, nil
	}

	fields := mergeEqualityProjectionFields(fileSchema.Fields(), missing)

	return iceberg.NewSchemaWithIdentifiers(fileSchema.ID, fileSchema.IdentifierFieldIDs(), fields...), nil
}

func mergeEqualityProjectionFields(
	existing, projected []iceberg.NestedField,
) []iceberg.NestedField {
	fields := append([]iceberg.NestedField(nil), existing...)
	for _, projectedField := range projected {
		merged := false
		for i := range fields {
			if fields[i].ID != projectedField.ID {
				continue
			}

			existingStruct, existingIsStruct := fields[i].Type.(iceberg.StructType)
			projectedStruct, projectedIsStruct := projectedField.Type.(iceberg.StructType)
			if existingIsStruct && projectedIsStruct {
				fields[i].Type = iceberg.NewStructType(mergeEqualityProjectionFields(existingStruct.Fields(), projectedStruct.Fields())...)
			}

			merged = true

			break
		}

		if !merged {
			fields = append(fields, projectedField)
		}
	}

	return fields
}

type lazyEqualityDeleteLoader struct {
	fs           iceio.IO
	tableSchema  *iceberg.Schema
	tableSchemas []*iceberg.Schema
	nameMapping  iceberg.NameMapping
	files        map[string]*lazyEqualityDeleteFile
	singleFile   *lazyEqualityDeleteFile
	combinations sync.Map
}

type lazyEqualityDeleteFile struct {
	id                 int
	dataFile           iceberg.DataFile
	fieldIDs           []int
	hasPointerIdentity bool

	once sync.Once
	set  *equalityDeleteFileSet
	err  error
}

type lazyEqualityDeleteCombination struct {
	once sync.Once
	set  *equalityDeleteSet
}

func newLazyEqualityDeleteLoader(
	fs iceio.IO,
	tableSchema *iceberg.Schema,
	tableSchemas []*iceberg.Schema,
	nameMapping iceberg.NameMapping,
	tasks []FileScanTask,
) (*lazyEqualityDeleteLoader, error) {
	loader := &lazyEqualityDeleteLoader{
		fs:           fs,
		tableSchema:  tableSchema,
		tableSchemas: tableSchemas,
		nameMapping:  nameMapping,
	}

	var firstPath string
	var firstFile *lazyEqualityDeleteFile
	for _, task := range tasks {
		for _, dataFile := range task.EqualityDeleteFiles {
			if loader.files == nil && firstFile != nil &&
				firstFile.hasPointerIdentity && dataFile == firstFile.dataFile {
				continue
			}
			if dataFile.ContentType() != iceberg.EntryContentEqDeletes {
				continue
			}

			path := dataFile.FilePath()
			if loader.files == nil {
				if firstFile == nil {
					fieldIDs := dataFileEqualityFieldIDs(dataFile)
					if len(fieldIDs) == 0 {
						return nil, fmt.Errorf("%w: equality delete file %s", ErrEmptyEqualityFieldIDs, path)
					}

					firstPath = path
					firstFile = &lazyEqualityDeleteFile{
						dataFile:           dataFile,
						fieldIDs:           fieldIDs,
						hasPointerIdentity: dataFileHasPointerIdentity(dataFile),
					}

					continue
				}
				if path == firstPath {
					if err := validateEqualityDeleteMetadata(
						dataFile, firstFile.dataFile, firstFile.fieldIDs, firstFile.hasPointerIdentity,
					); err != nil {
						return nil, err
					}

					continue
				}

				loader.files = make(map[string]*lazyEqualityDeleteFile, 2)
				loader.files[firstPath] = firstFile
			}
			if file, ok := loader.files[path]; ok {
				if err := validateEqualityDeleteMetadata(
					dataFile, file.dataFile, file.fieldIDs, file.hasPointerIdentity,
				); err != nil {
					return nil, err
				}

				continue
			}

			fieldIDs := dataFileEqualityFieldIDs(dataFile)
			if len(fieldIDs) == 0 {
				return nil, fmt.Errorf("%w: equality delete file %s", ErrEmptyEqualityFieldIDs, path)
			}

			loader.files[path] = &lazyEqualityDeleteFile{
				id:                 len(loader.files),
				dataFile:           dataFile,
				fieldIDs:           fieldIDs,
				hasPointerIdentity: dataFileHasPointerIdentity(dataFile),
			}
		}
	}

	if firstFile == nil {
		return nil, nil
	}
	if loader.files == nil {
		loader.files = map[string]*lazyEqualityDeleteFile{firstPath: firstFile}
		loader.singleFile = firstFile
	}

	return loader, nil
}

func (l *lazyEqualityDeleteLoader) needsSchemaHistory() bool {
	if l == nil {
		return false
	}

	for _, file := range l.files {
		for _, fieldID := range file.fieldIDs {
			if _, found := l.tableSchema.FindFieldByID(fieldID); !found {
				return true
			}
		}
	}

	return false
}

func (l *lazyEqualityDeleteLoader) addFieldIDs(idset set[int]) {
	if l == nil {
		return
	}

	for _, file := range l.files {
		for _, fieldID := range file.fieldIDs {
			idset[fieldID] = struct{}{}
		}
	}
}

func (l *lazyEqualityDeleteLoader) loadFile(ctx context.Context, file *lazyEqualityDeleteFile) (*equalityDeleteFileSet, error) {
	file.once.Do(func() {
		deleteSchema := l.tableSchema
		if len(l.tableSchemas) > 0 {
			deleteSchema = schemaForEqualityFields(l.tableSchema, l.tableSchemas, file.fieldIDs)
		}
		keys, colNames, err := readEqualityDeleteFile(
			ctx, l.fs, deleteSchema, l.nameMapping, file.dataFile, file.fieldIDs)
		if err != nil {
			file.err = err

			return
		}
		fieldTypes, err := equalityFieldTypes(deleteSchema, file.fieldIDs)
		if err != nil {
			file.err = err

			return
		}

		file.set = newEqualityDeleteFileSet(file.id, &equalityDeleteSet{
			fieldIDs:   file.fieldIDs,
			colNames:   colNames,
			fieldTypes: fieldTypes,
			keys:       keys,
		})
	})

	return file.set, file.err
}

func (l *lazyEqualityDeleteLoader) combine(files []*equalityDeleteFileSet) *equalityDeleteSet {
	files = normalizeEqualityDeleteFiles(files)
	if len(files) == 1 {
		return files[0].equalityDeleteSet
	}

	// A comparable pair avoids building a string key for the common two-file case.
	// Keep the existing string key for larger combinations.
	var key any
	if len(files) == 2 {
		key = equalityDeletePairKey(files)
	} else {
		key = equalityDeleteSetCombinationKey(files)
	}
	entryValue, ok := l.combinations.Load(key)
	if !ok {
		entryValue, _ = l.combinations.LoadOrStore(key, &lazyEqualityDeleteCombination{})
	}
	entry := entryValue.(*lazyEqualityDeleteCombination)
	entry.once.Do(func() {
		entry.set = mergeEqualityDeleteSets(files)
	})

	return entry.set
}

func (l *lazyEqualityDeleteLoader) load(ctx context.Context, task FileScanTask) ([]*equalityDeleteSet, error) {
	if l == nil || len(task.EqualityDeleteFiles) == 0 {
		return nil, nil
	}
	if len(task.EqualityDeleteFiles) == 1 {
		dataFile := task.EqualityDeleteFiles[0]
		file := l.singleFile
		if file == nil || !file.hasPointerIdentity || dataFile != file.dataFile {
			if dataFile.ContentType() != iceberg.EntryContentEqDeletes {
				return nil, nil
			}

			var ok bool
			file, ok = l.files[dataFile.FilePath()]
			if !ok {
				return nil, nil
			}
		}

		fileSet, err := l.loadFile(ctx, file)
		if err != nil {
			return nil, err
		}
		if len(fileSet.keys) == 0 {
			return nil, nil
		}

		return []*equalityDeleteSet{fileSet.equalityDeleteSet}, nil
	}

	files := make([]*equalityDeleteFileSet, 0, len(task.EqualityDeleteFiles))
	for _, dataFile := range task.EqualityDeleteFiles {
		if dataFile.ContentType() != iceberg.EntryContentEqDeletes {
			continue
		}

		file, ok := l.files[dataFile.FilePath()]
		if !ok {
			continue
		}

		fileSet, err := l.loadFile(ctx, file)
		if err != nil {
			return nil, err
		}
		files = append(files, fileSet)
	}

	return buildEqualityDeleteSetsForFiles(files, l.combine), nil
}

// readAllEqualityDeleteFiles reads all unique equality delete files from
// the tasks and builds per-task delete key sets. Returns nil if there are
// no equality deletes. Delete files with different equality field IDs are
// kept as separate sets (not merged).
func readAllEqualityDeleteFiles(ctx context.Context, fs iceio.IO, schema *iceberg.Schema, nameMapping iceberg.NameMapping, tasks []FileScanTask, concurrency int) (map[int][]*equalityDeleteSet, error) {
	type deleteFileInfo struct {
		id                 int
		file               iceberg.DataFile
		fieldIDs           []int
		hasPointerIdentity bool
	}

	uniqueDeletes := make(map[string]deleteFileInfo)

	for _, t := range tasks {
		for _, d := range t.EqualityDeleteFiles {
			if d.ContentType() != iceberg.EntryContentEqDeletes {
				continue
			}

			path := d.FilePath()
			if info, ok := uniqueDeletes[path]; ok {
				if err := validateEqualityDeleteMetadata(
					d, info.file, info.fieldIDs, info.hasPointerIdentity,
				); err != nil {
					return nil, err
				}

				continue
			}

			fieldIDs := dataFileEqualityFieldIDs(d)
			if len(fieldIDs) == 0 {
				return nil, fmt.Errorf("%w: equality delete file %s", ErrEmptyEqualityFieldIDs, path)
			}

			uniqueDeletes[path] = deleteFileInfo{
				id:                 len(uniqueDeletes),
				file:               d,
				fieldIDs:           fieldIDs,
				hasPointerIdentity: dataFileHasPointerIdentity(d),
			}
		}
	}

	if len(uniqueDeletes) == 0 {
		return nil, nil
	}

	type deleteFileResult struct {
		id         int
		path       string
		fieldIDs   []int
		colNames   []string
		fieldTypes []iceberg.Type
		keys       set[string]
	}

	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)

	resultCh := make(chan deleteFileResult, len(uniqueDeletes))

	go func() {
		defer close(resultCh)

		for _, info := range uniqueDeletes {
			g.Go(func() error {
				keys, colNames, err := readEqualityDeleteFile(ctx, fs, schema, nameMapping, info.file, info.fieldIDs)
				if err != nil {
					return err
				}
				fieldTypes, err := equalityFieldTypes(schema, info.fieldIDs)
				if err != nil {
					return err
				}

				resultCh <- deleteFileResult{
					id:         info.id,
					path:       info.file.FilePath(),
					fieldIDs:   info.fieldIDs,
					colNames:   colNames,
					fieldTypes: fieldTypes,
					keys:       keys,
				}

				return nil
			})
		}

		_ = g.Wait()
	}()

	perFile := make(map[string]*equalityDeleteFileSet)
	for result := range resultCh {
		perFile[result.path] = newEqualityDeleteFileSet(result.id, &equalityDeleteSet{
			fieldIDs:   result.fieldIDs,
			colNames:   result.colNames,
			fieldTypes: result.fieldTypes,
			keys:       result.keys,
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	return buildEqualityDeleteSetsPerTask(tasks, perFile), nil
}

// buildEqualityDeleteSetsPerTask groups delete files by field IDs and merges
// their keys into the sets used by each scan task.
func buildEqualityDeleteSetsPerTask(
	tasks []FileScanTask,
	perFile map[string]*equalityDeleteFileSet,
) map[int][]*equalityDeleteSet {
	perTask := make(map[int][]*equalityDeleteSet)
	// File IDs are sufficient as the cache key because each ID identifies one
	// immutable delete set with a fixed equality-field group for this call.
	sharedSets := make(map[string]*equalityDeleteSet)
	pairSets := make(map[equalityDeleteFilePair]*equalityDeleteSet)
	combine := func(files []*equalityDeleteFileSet) *equalityDeleteSet {
		return equalityDeleteSetForFiles(files, sharedSets, pairSets)
	}

	for i, t := range tasks {
		sets := buildEqualityDeleteSetsForTask(t, perFile, combine)
		if len(sets) > 0 {
			perTask[i] = sets
		}
	}

	return perTask
}

func buildEqualityDeleteSetsForTask(
	task FileScanTask,
	perFile map[string]*equalityDeleteFileSet,
	combine func([]*equalityDeleteFileSet) *equalityDeleteSet,
) []*equalityDeleteSet {
	if len(task.EqualityDeleteFiles) == 0 {
		return nil
	}
	if len(task.EqualityDeleteFiles) == 1 {
		fileSet, ok := perFile[task.EqualityDeleteFiles[0].FilePath()]
		if !ok || len(fileSet.keys) == 0 {
			return nil
		}

		return []*equalityDeleteSet{fileSet.equalityDeleteSet}
	}

	files := make([]*equalityDeleteFileSet, 0, len(task.EqualityDeleteFiles))
	for _, dataFile := range task.EqualityDeleteFiles {
		if fileSet, ok := perFile[dataFile.FilePath()]; ok {
			files = append(files, fileSet)
		}
	}

	return buildEqualityDeleteSetsForFiles(files, combine)
}

func buildEqualityDeleteSetsForFiles(
	files []*equalityDeleteFileSet,
	combine func([]*equalityDeleteFileSet) *equalityDeleteSet,
) []*equalityDeleteSet {
	if len(files) == 0 {
		return nil
	}
	if len(files) == 1 {
		if len(files[0].keys) == 0 {
			return nil
		}

		return []*equalityDeleteSet{files[0].equalityDeleteSet}
	}

	groupKey := files[0].groupKey
	oneGroup := true
	for _, file := range files[1:] {
		if file.groupKey != groupKey {
			oneGroup = false

			break
		}
	}
	if oneGroup {
		deleteSet := combine(files)
		if len(deleteSet.keys) == 0 {
			return nil
		}

		return []*equalityDeleteSet{deleteSet}
	}

	groups := make(map[string][]*equalityDeleteFileSet, 2)
	for _, file := range files {
		groups[file.groupKey] = append(groups[file.groupKey], file)
	}

	sets := make([]*equalityDeleteSet, 0, len(groups))
	for _, groupFiles := range groups {
		deleteSet := combine(groupFiles)
		if len(deleteSet.keys) > 0 {
			sets = append(sets, deleteSet)
		}
	}

	return sets
}

func equalityDeleteSetForFiles(
	files []*equalityDeleteFileSet,
	sharedSets map[string]*equalityDeleteSet,
	pairSets map[equalityDeleteFilePair]*equalityDeleteSet,
) *equalityDeleteSet {
	files = normalizeEqualityDeleteFiles(files)
	if len(files) == 1 {
		return files[0].equalityDeleteSet
	}
	if len(files) == 2 {
		key := equalityDeletePairKey(files)
		if deleteSet, ok := pairSets[key]; ok {
			return deleteSet
		}
		deleteSet := mergeEqualityDeleteSets(files)
		pairSets[key] = deleteSet

		return deleteSet
	}

	key := equalityDeleteSetCombinationKey(files)
	if deleteSet, ok := sharedSets[key]; ok {
		return deleteSet
	}

	deleteSet := mergeEqualityDeleteSets(files)
	sharedSets[key] = deleteSet

	return deleteSet
}

func normalizeEqualityDeleteFiles(files []*equalityDeleteFileSet) []*equalityDeleteFileSet {
	switch len(files) {
	case 0, 1:
		return files
	case 2:
		if files[0].id == files[1].id {
			return files[:1]
		}
		if files[0].id > files[1].id {
			files[0], files[1] = files[1], files[0]
		}

		return files
	}

	slices.SortFunc(files, func(a, b *equalityDeleteFileSet) int {
		return cmp.Compare(a.id, b.id)
	})

	return slices.CompactFunc(files, func(a, b *equalityDeleteFileSet) bool {
		return a.id == b.id
	})
}

// equalityDeleteFilePair is a comparable cache key for two delete files.
// normalizeEqualityDeleteFiles ensures the IDs are distinct and sorted.
type equalityDeleteFilePair struct {
	firstID  int
	secondID int
}

func equalityDeletePairKey(files []*equalityDeleteFileSet) equalityDeleteFilePair {
	return equalityDeleteFilePair{firstID: files[0].id, secondID: files[1].id}
}

func equalityDeleteSetCombinationKey(files []*equalityDeleteFileSet) string {
	combinationKey := make([]byte, 0, len(files)*8)
	for _, file := range files {
		combinationKey = binary.LittleEndian.AppendUint64(combinationKey, uint64(file.id))
	}

	return string(combinationKey)
}

func mergeEqualityDeleteSets(files []*equalityDeleteFileSet) *equalityDeleteSet {
	largest := 0
	for i := 1; i < len(files); i++ {
		if len(files[i].keys) > len(files[largest].keys) {
			largest = i
		}
	}

	deleteSet := &equalityDeleteSet{
		keys:       maps.Clone(files[largest].keys),
		fieldIDs:   files[0].fieldIDs,
		colNames:   files[0].colNames,
		fieldTypes: slices.Clone(files[0].fieldTypes),
	}
	for i, file := range files {
		if i == largest {
			continue
		}

		for key := range file.keys {
			deleteSet.keys[key] = struct{}{}
		}
	}

	return deleteSet
}

// readEqualityDeleteFile reads a single equality delete file and returns
// the set of encoded delete keys and the column names used.
func readEqualityDeleteFile(ctx context.Context, fs iceio.IO, tableSchema *iceberg.Schema, nameMapping iceberg.NameMapping, dataFile iceberg.DataFile, fieldIDs []int) (keys set[string], colNames []string, err error) {
	src, err := internal.GetFile(ctx, fs, dataFile, true)
	if err != nil {
		return nil, nil, err
	}

	rdr, err := src.GetReader(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer iceinternal.CheckedClose(rdr, &err)

	if nameMapping == nil {
		nameMapping = tableSchema.NameMapping()
	}

	projectedIDs := make(map[int]struct{}, len(fieldIDs))
	for _, fieldID := range fieldIDs {
		projectedIDs[fieldID] = struct{}{}
	}

	projectedSchema, colIndices, err := rdr.PrunedSchema(projectedIDs, nameMapping)
	if err != nil {
		return nil, nil, err
	}

	hasFieldIDs, err := VisitArrowSchema(projectedSchema, hasIDs{})
	if err != nil {
		return nil, nil, err
	}

	var fileSchema *iceberg.Schema
	var fieldRefsByID arrowFieldRefsByID
	if hasFieldIDs {
		fieldRefsByID = resolveArrowFieldsByMetadata(projectedSchema, fieldIDs)
	} else {
		fileSchema, err = dataFileSchemaToIceberg(projectedSchema, ArrowToIcebergOptions{
			NameMapping: nameMapping,
			TableSchema: tableSchema,
		})
		if err != nil {
			return nil, nil, err
		}
		fieldRefsByID = resolveArrowFieldsByID(fileSchema, fieldIDs)
	}

	// Writers omit unknown columns, so a key column can be missing from a file
	// that has field IDs. Its values are null, as for any other missing column.
	var missingKeys []arrow.Field
	if hasFieldIDs {
		projectedSchema, missingKeys, err = addMissingEqualityKeys(projectedSchema, fieldRefsByID, tableSchema, fieldIDs)
		if err != nil {
			return nil, nil, err
		}
	}

	// Resolve projected field paths from field IDs.
	colNames = make([]string, len(fieldIDs))
	fieldRefs := make([]arrowFieldRef, len(fieldIDs))

	for i, fid := range fieldIDs {
		name, ok := tableSchema.FindColumnName(fid)
		if !ok {
			return nil, nil, fmt.Errorf("equality delete field ID %d not found in table schema for %s", fid, dataFile.FilePath())
		}

		ref, err := resolveArrowField(fieldRefsByID, fid, name, dataFile.FilePath())
		if err != nil {
			return nil, nil, err
		}

		colNames[i] = name
		fieldRefs[i] = ref
	}
	fieldTypes, err := equalityFieldTypes(tableSchema, fieldIDs)
	if err != nil {
		return nil, nil, err
	}
	var sourceTypes []iceberg.Type
	if hasFieldIDs {
		sourceTypes, err = equalityArrowFieldTypes(projectedSchema, fieldRefs, fieldIDs)
	} else {
		sourceTypes, err = equalityFieldTypes(fileSchema, fieldIDs)
	}
	if err != nil {
		return nil, nil, err
	}

	// Stream projected batches directly into the encoded key set. The reader
	// owns the current record and releases it before producing the next one.
	recRdr, err := rdr.GetRecords(ctx, colIndices, nil)
	if err != nil {
		return nil, nil, err
	}
	defer recRdr.Release()

	keys = make(set[string])
	var keyBuf bytes.Buffer

	for recRdr.Next() {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}

		rec := recRdr.RecordBatch()
		processErr := func() error {
			if len(missingKeys) > 0 {
				rec = appendNullColumns(ctx, rec, projectedSchema, missingKeys)
				defer rec.Release()
			}

			encoders, release, err := makeArrowFieldEncodersWithTypes(
				ctx, rec, fieldRefs, fieldIDs, colNames, sourceTypes, fieldTypes, dataFile.FilePath())
			if err != nil {
				return err
			}
			defer release()

			numRows := int(rec.NumRows())
			for row := range numRows {
				if row&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}

				keyBuf.Reset()
				for _, enc := range encoders {
					enc(&keyBuf, row)
				}

				keys[keyBuf.String()] = struct{}{}
			}

			return nil
		}()
		if processErr != nil {
			return nil, nil, processErr
		}
	}
	if err := recRdr.Err(); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	return keys, colNames, nil
}

// addMissingEqualityKeys appends a top-level field to schema for each optional
// key column that the delete file does not have, and records its position in
// refs. It returns the new schema and the appended fields. Required columns and
// columns with an initial default are left out, so resolving them still fails.
func addMissingEqualityKeys(schema *arrow.Schema, refs arrowFieldRefsByID, tableSchema *iceberg.Schema, fieldIDs []int) (*arrow.Schema, []arrow.Field, error) {
	var missing []arrow.Field
	for _, fieldID := range fieldIDs {
		if len(refs[fieldID]) > 0 {
			continue
		}
		field, ok := tableSchema.FindFieldByID(fieldID)
		if !ok || field.Required || field.InitialDefault != nil {
			continue
		}
		dt, err := TypeToArrowType(field.Type, false, false)
		if err != nil {
			return nil, nil, err
		}

		refs[fieldID] = []arrowFieldRef{{path: []int{schema.NumFields() + len(missing)}}}
		missing = append(missing, arrow.Field{Name: field.Name, Type: dt, Nullable: true})
	}
	if len(missing) == 0 {
		return schema, nil, nil
	}

	metadata := schema.Metadata()

	return arrow.NewSchema(append(schema.Fields(), missing...), &metadata), missing, nil
}

// appendNullColumns returns rec with an all-null column added for each of
// fields. The caller must release the result.
func appendNullColumns(ctx context.Context, rec arrow.RecordBatch, schema *arrow.Schema, fields []arrow.Field) arrow.RecordBatch {
	columns := slices.Clone(rec.Columns())
	for _, field := range fields {
		nulls := array.MakeArrayOfNull(compute.GetAllocator(ctx), field.Type, int(rec.NumRows()))
		defer nulls.Release()
		columns = append(columns, nulls)
	}

	return array.NewRecordBatch(schema, columns, rec.NumRows())
}

// bufPutUint16 writes a uint16 in big-endian without allocating.
func bufPutUint16(buf *bytes.Buffer, v uint16) {
	buf.Write([]byte{byte(v >> 8), byte(v)})
}

// bufPutUint32 writes a uint32 in big-endian without allocating.
func bufPutUint32(buf *bytes.Buffer, v uint32) {
	buf.Write([]byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)})
}

// bufPutUint64 writes a uint64 in big-endian without allocating.
func bufPutUint64(buf *bytes.Buffer, v uint64) {
	buf.Write([]byte{
		byte(v >> 56), byte(v >> 48), byte(v >> 40), byte(v >> 32),
		byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v),
	})
}

// bufString returns the buffer contents as a string without copying.
// The returned string is only valid until the next buffer modification.
func bufString(buf *bytes.Buffer) string {
	b := buf.Bytes()

	return unsafe.String(unsafe.SliceData(b), len(b))
}

// encodeArrowValue writes a single Arrow value to the buffer for key
// encoding. Values are type-tagged and length-prefixed for variable-length
// types to avoid hash collisions.
func encodeArrowValue(buf *bytes.Buffer, arr arrow.Array, idx int) {
	if arr.IsNull(idx) {
		buf.WriteByte(0) // null tag

		return
	}

	buf.WriteByte(1) // non-null tag

	switch a := arr.(type) {
	case *array.Int8:
		buf.WriteByte(byte(a.Value(idx)))
	case *array.Int16:
		bufPutUint16(buf, uint16(a.Value(idx)))
	case *array.Int32:
		bufPutUint32(buf, uint32(a.Value(idx)))
	case *array.Int64:
		bufPutUint64(buf, uint64(a.Value(idx)))
	case *array.Float32:
		bufPutUint32(buf, math.Float32bits(a.Value(idx)))
	case *array.Float64:
		bufPutUint64(buf, math.Float64bits(a.Value(idx)))
	case *array.String:
		s := a.Value(idx)
		bufPutUint32(buf, uint32(len(s)))
		buf.WriteString(s)
	case *array.LargeString:
		s := a.Value(idx)
		bufPutUint32(buf, uint32(len(s)))
		buf.WriteString(s)
	case *array.Binary:
		b := a.Value(idx)
		bufPutUint32(buf, uint32(len(b)))
		buf.Write(b)
	case *array.LargeBinary:
		b := a.Value(idx)
		bufPutUint32(buf, uint32(len(b)))
		buf.Write(b)
	case *array.FixedSizeBinary:
		buf.Write(a.Value(idx))
	case *array.Boolean:
		if a.Value(idx) {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
	case *array.Date32:
		bufPutUint32(buf, uint32(a.Value(idx)))
	case *array.Date64:
		bufPutUint64(buf, uint64(a.Value(idx)))
	case *array.Time32:
		bufPutUint32(buf, uint32(a.Value(idx)))
	case *array.Time64:
		bufPutUint64(buf, uint64(a.Value(idx)))
	case *array.Timestamp:
		bufPutUint64(buf, uint64(a.Value(idx)))
	default:
		// Fallback: length-prefixed string representation.
		s := a.ValueStr(idx)
		bufPutUint32(buf, uint32(len(s)))
		buf.WriteString(s)
	}
}

// colEncoder writes the value at row idx to buf. Resolved once per column
// to avoid per-row type switches.
type colEncoder func(buf *bytes.Buffer, row int)

func writeNullTagIfNull(buf *bytes.Buffer, arr arrow.Array, row int) bool {
	if arr.IsNull(row) {
		buf.WriteByte(0)

		return true
	}

	return false
}

func withNullGuard(arr arrow.Array, enc colEncoder) colEncoder {
	if arr.NullN() == 0 {
		return enc
	}

	return func(buf *bytes.Buffer, row int) {
		if writeNullTagIfNull(buf, arr, row) {
			return
		}

		enc(buf, row)
	}
}

// makeColEncoder returns a colEncoder for the given Arrow array that writes
// values directly from the raw typed backing slice when possible.
func makeColEncoder(arr arrow.Array) colEncoder {
	switch a := arr.(type) {
	case *array.Null:
		// IsNull returns false for this type because it has no validity bitmap.
		return func(buf *bytes.Buffer, _ int) {
			buf.WriteByte(0)
		}
	case *array.Int8:
		vals := a.Int8Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			buf.WriteByte(byte(vals[row]))
		})
	case *array.Int16:
		vals := a.Int16Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint16(buf, uint16(vals[row]))
		})
	case *array.Int32:
		vals := a.Int32Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint32(buf, uint32(vals[row]))
		})
	case *array.Int64:
		vals := a.Int64Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint64(buf, uint64(vals[row]))
		})
	case *array.Float32:
		vals := a.Float32Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint32(buf, math.Float32bits(vals[row]))
		})
	case *array.Float64:
		vals := a.Float64Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint64(buf, math.Float64bits(vals[row]))
		})
	case *array.Date32:
		vals := a.Date32Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint32(buf, uint32(vals[row]))
		})
	case *array.Date64:
		vals := a.Date64Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint64(buf, uint64(vals[row]))
		})
	case *array.Time32:
		vals := a.Time32Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint32(buf, uint32(vals[row]))
		})
	case *array.Time64:
		vals := a.Time64Values()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint64(buf, uint64(vals[row]))
		})
	case *array.Timestamp:
		vals := a.TimestampValues()

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			bufPutUint64(buf, uint64(vals[row]))
		})
	case *array.String:
		offsets := a.ValueOffsets()
		rawBytes := a.ValueBytes()
		baseOffset := offsets[0]

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			start, end := offsets[row]-baseOffset, offsets[row+1]-baseOffset
			bufPutUint32(buf, uint32(end-start))
			buf.Write(rawBytes[start:end])
		})
	case *array.LargeString:
		offsets := a.ValueOffsets()
		rawBytes := a.ValueBytes()
		baseOffset := offsets[0]

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			start, end := offsets[row]-baseOffset, offsets[row+1]-baseOffset
			bufPutUint32(buf, uint32(end-start))
			buf.Write(rawBytes[start:end])
		})
	case *array.Binary:
		offsets := a.ValueOffsets()
		rawBytes := a.ValueBytes()
		baseOffset := offsets[0]

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			start, end := offsets[row]-baseOffset, offsets[row+1]-baseOffset
			bufPutUint32(buf, uint32(end-start))
			buf.Write(rawBytes[start:end])
		})
	case *array.LargeBinary:
		offsets := a.ValueOffsets()
		rawBytes := a.ValueBytes()
		baseOffset := offsets[0]

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			start, end := offsets[row]-baseOffset, offsets[row+1]-baseOffset
			bufPutUint32(buf, uint32(end-start))
			buf.Write(rawBytes[start:end])
		})
	case *array.Boolean:
		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			if a.Value(row) {
				buf.WriteByte(1)
			} else {
				buf.WriteByte(0)
			}
		})
	case *array.FixedSizeBinary:
		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			buf.WriteByte(1)
			buf.Write(a.Value(row))
		})
	case *array.Dictionary:
		valueEncoder := makeColEncoder(a.Dictionary())

		return withNullGuard(a, func(buf *bytes.Buffer, row int) {
			valueEncoder(buf, a.GetValueIndex(row))
		})
	default:
		return withNullGuard(arr, func(buf *bytes.Buffer, row int) {
			encodeArrowValue(buf, arr, row)
		})
	}
}

type singleInt64EqualityDeleteSet struct {
	keys    set[uint64]
	hasNull bool
}

func (e *equalityDeleteSet) singleInt64Set(fileSchema *iceberg.Schema) *singleInt64EqualityDeleteSet {
	if fileSchema == nil || len(e.fieldIDs) != 1 {
		return nil
	}

	field, ok := fileSchema.FindFieldByID(e.fieldIDs[0])
	if !ok {
		return nil
	}
	switch field.Type.(type) {
	case iceberg.Int64Type:
	case iceberg.Int32Type:
		// Widen older int data with the long delete-key index, without a cast.
		if len(e.fieldTypes) != 1 || !e.fieldTypes[0].Equals(iceberg.PrimitiveTypes.Int64) {
			return nil
		}
	default:
		return nil
	}

	e.singleInt64Once.Do(func() {
		result := &singleInt64EqualityDeleteSet{
			keys: make(set[uint64], len(e.keys)),
		}
		for key := range e.keys {
			if len(key) == 1 && key[0] == 0 {
				result.hasNull = true

				continue
			}
			if len(key) != 9 || key[0] != 1 {
				// Unexpected key formats must keep using the generic path.
				return
			}

			value := uint64(key[1])<<56 |
				uint64(key[2])<<48 |
				uint64(key[3])<<40 |
				uint64(key[4])<<32 |
				uint64(key[5])<<24 |
				uint64(key[6])<<16 |
				uint64(key[7])<<8 |
				uint64(key[8])
			result.keys[value] = struct{}{}
		}

		e.singleInt64 = result
	})

	return e.singleInt64
}

// singleInt32EqualityDeleteSet avoids encoding one key buffer per data row.
// The 4-byte value is stored as its raw bit pattern, preserving negative values.
type singleInt32EqualityDeleteSet struct {
	keys    set[uint32]
	hasNull bool
}

func (e *equalityDeleteSet) singleInt32Set(fileSchema *iceberg.Schema) *singleInt32EqualityDeleteSet {
	if fileSchema == nil || len(e.fieldIDs) != 1 {
		return nil
	}

	field, ok := fileSchema.FindFieldByID(e.fieldIDs[0])
	if !ok {
		return nil
	}
	if _, ok := field.Type.(iceberg.Int32Type); !ok {
		return nil
	}
	if len(e.fieldTypes) != 1 || !e.fieldTypes[0].Equals(iceberg.PrimitiveTypes.Int32) {
		return nil
	}

	e.singleInt32Once.Do(func() {
		result := &singleInt32EqualityDeleteSet{
			keys: make(set[uint32], len(e.keys)),
		}
		for key := range e.keys {
			if len(key) == 1 && key[0] == 0 {
				result.hasNull = true

				continue
			}
			if len(key) != 5 || key[0] != 1 {
				// An unexpected encoding must use the generic path.
				return
			}
			result.keys[binary.BigEndian.Uint32([]byte(key[1:]))] = struct{}{}
		}
		e.singleInt32 = result
	})

	return e.singleInt32
}

type singleBytesEqualityDeleteSet struct {
	keys    set[string]
	hasNull bool
}

// singleBytesSet indexes one string or binary equality field by its raw
// value. The encoded representation has a null tag and, for non-null values,
// a four-byte length prefix. Unexpected keys must use the generic encoder.
func (e *equalityDeleteSet) singleBytesSet(fileSchema *iceberg.Schema) *singleBytesEqualityDeleteSet {
	if fileSchema == nil || len(e.fieldIDs) != 1 {
		return nil
	}

	field, ok := fileSchema.FindFieldByID(e.fieldIDs[0])
	if !ok {
		return nil
	}
	switch field.Type.(type) {
	case iceberg.StringType, iceberg.BinaryType:
	default:
		return nil
	}

	e.singleBytesOnce.Do(func() {
		result := &singleBytesEqualityDeleteSet{
			keys: make(set[string], len(e.keys)),
		}
		for key := range e.keys {
			if len(key) == 1 && key[0] == 0 {
				result.hasNull = true

				continue
			}
			if len(key) < 5 || key[0] != 1 ||
				int(binary.BigEndian.Uint32([]byte(key[1:5]))) != len(key)-5 {
				return
			}
			// A substring retains the immutable encoded key's backing bytes.
			result.keys[key[5:]] = struct{}{}
		}
		e.singleBytes = result
	})

	return e.singleBytes
}

type equalityDeleteMask struct {
	buffer *memory.Buffer
	bits   []byte
}

func (m *equalityDeleteMask) ensure(mem memory.Allocator, numRows int) {
	if m.buffer != nil {
		return
	}

	m.buffer = memory.NewResizableBuffer(mem)
	m.buffer.Resize(int(bitutil.BytesForBits(int64(numRows))))
	m.bits = m.buffer.Bytes()
	for i := range m.bits {
		m.bits[i] = 0xFF
	}
}

func (m *equalityDeleteMask) release() {
	if m.buffer != nil {
		m.buffer.Release()
	}
}

// applySingleInt64 returns false for unexpected Arrow column types, allowing
// the caller to fall back to the generic field encoder.
func (m *equalityDeleteMask) applySingleInt64(
	column arrow.Array,
	deleteSet *singleInt64EqualityDeleteSet,
	mem memory.Allocator,
) bool {
	values, ok := column.(*array.Int64)
	if !ok {
		return false
	}

	rawValues := values.Int64Values()
	numRows := values.Len()
	if values.NullN() == 0 {
		for row := range numRows {
			if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
				continue
			}
			if _, deleted := deleteSet.keys[uint64(rawValues[row])]; deleted {
				m.ensure(mem, numRows)
				bitutil.ClearBit(m.bits, row)
			}
		}
	} else {
		for row := range numRows {
			if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
				continue
			}

			if values.IsNull(row) {
				if !deleteSet.hasNull {
					continue
				}
			} else if _, deleted := deleteSet.keys[uint64(rawValues[row])]; !deleted {
				continue
			}
			m.ensure(mem, numRows)
			bitutil.ClearBit(m.bits, row)
		}
	}

	return true
}

// applyWidenedInt32 compares int32 data files with normalized int64 delete keys.
// Convert through int64 before uint64 so negative values are sign-extended.
func (m *equalityDeleteMask) applyWidenedInt32(
	column arrow.Array,
	deleteSet *singleInt64EqualityDeleteSet,
	mem memory.Allocator,
) bool {
	values, ok := column.(*array.Int32)
	if !ok {
		return false
	}

	rawValues := values.Int32Values()
	numRows := values.Len()
	if values.NullN() == 0 {
		for row := range numRows {
			if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
				continue
			}
			if _, deleted := deleteSet.keys[uint64(int64(rawValues[row]))]; deleted {
				m.ensure(mem, numRows)
				bitutil.ClearBit(m.bits, row)
			}
		}
	} else {
		for row := range numRows {
			if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
				continue
			}
			if values.IsNull(row) {
				if !deleteSet.hasNull {
					continue
				}
			} else if _, deleted := deleteSet.keys[uint64(int64(rawValues[row]))]; !deleted {
				continue
			}
			m.ensure(mem, numRows)
			bitutil.ClearBit(m.bits, row)
		}
	}

	return true
}

func applySingleBytesValues[Offset ~int32 | ~int64](
	m *equalityDeleteMask,
	column arrow.Array,
	offsets []Offset,
	data []byte,
	deleteSet *singleBytesEqualityDeleteSet,
	mem memory.Allocator,
) {
	numRows := column.Len()
	baseOffset := offsets[0]
	if column.NullN() == 0 {
		for row := range numRows {
			if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
				continue
			}
			start, end := offsets[row]-baseOffset, offsets[row+1]-baseOffset
			if _, deleted := deleteSet.keys[string(data[start:end])]; !deleted {
				continue
			}
			m.ensure(mem, numRows)
			bitutil.ClearBit(m.bits, row)
		}

		return
	}

	for row := range numRows {
		if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
			continue
		}
		if column.IsNull(row) {
			if !deleteSet.hasNull {
				continue
			}
		} else {
			start, end := offsets[row]-baseOffset, offsets[row+1]-baseOffset
			if _, deleted := deleteSet.keys[string(data[start:end])]; !deleted {
				continue
			}
		}
		m.ensure(mem, numRows)
		bitutil.ClearBit(m.bits, row)
	}
}

// applySingleBytes avoids length-prefix serialization for string/binary
// columns, including their large-offset and dictionary Arrow variants.
func (m *equalityDeleteMask) applySingleBytes(
	column arrow.Array,
	deleteSet *singleBytesEqualityDeleteSet,
	mem memory.Allocator,
) bool {
	switch values := column.(type) {
	case *array.String:
		applySingleBytesValues(m, column, values.ValueOffsets(), values.ValueBytes(), deleteSet, mem)
	case *array.LargeString:
		applySingleBytesValues(m, column, values.ValueOffsets(), values.ValueBytes(), deleteSet, mem)
	case *array.Binary:
		applySingleBytesValues(m, column, values.ValueOffsets(), values.ValueBytes(), deleteSet, mem)
	case *array.LargeBinary:
		applySingleBytesValues(m, column, values.ValueOffsets(), values.ValueBytes(), deleteSet, mem)
	case *array.Dictionary:
		return m.applySingleBytesDictionary(values, deleteSet, mem)
	default:
		return false
	}

	return true
}

// applySingleBytesDictionary returns false when the dictionary is larger than
// the batch to avoid checking more dictionary entries than rows.
func (m *equalityDeleteMask) applySingleBytesDictionary(
	column *array.Dictionary,
	deleteSet *singleBytesEqualityDeleteSet,
	mem memory.Allocator,
) bool {
	dict := column.Dictionary()
	numRows := column.Len()
	if dict.Len() > numRows {
		return false
	}

	var entryMask equalityDeleteMask
	defer entryMask.release()
	if !entryMask.applySingleBytes(dict, deleteSet, mem) {
		return false
	}
	if entryMask.bits == nil && (!deleteSet.hasNull || column.NullN() == 0) {
		return true
	}

	for row := range numRows {
		if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
			continue
		}
		if column.IsNull(row) {
			if !deleteSet.hasNull {
				continue
			}
		} else if entryMask.bits == nil || bitutil.BitIsSet(entryMask.bits, column.GetValueIndex(row)) {
			continue
		}
		m.ensure(mem, numRows)
		bitutil.ClearBit(m.bits, row)
	}

	return true
}

const (
	dictionaryEntryUnknown uint8 = iota
	dictionaryEntryKept
	dictionaryEntryDeleted
)

// dictionaryEntryMemo caches one delete set's results across a file's
// batches while they share a dictionary object. Batches must be filtered one
// at a time. Holding the dictionary without Retain still prevents its address
// from being reused, and on a match the current batch keeps it alive. Reuse
// relies on Arrow arrays being immutable.
type dictionaryEntryMemo struct {
	dict    arrow.ArrayData
	results []uint8
}

// apply looks up each dictionary entry that a row references at most once
// per dictionary. It returns false, leaving m unchanged, for value types other
// than string and binary.
func (c *dictionaryEntryMemo) apply(
	m *equalityDeleteMask,
	column *array.Dictionary,
	deleteSet *singleBytesEqualityDeleteSet,
	mem memory.Allocator,
) bool {
	switch d := column.Dictionary().(type) {
	case *array.String:
		applyDictionaryEntryResults(m, column, d, d.ValueOffsets(), d.ValueBytes(), deleteSet, mem, c.resultsFor(column))
	case *array.LargeString:
		applyDictionaryEntryResults(m, column, d, d.ValueOffsets(), d.ValueBytes(), deleteSet, mem, c.resultsFor(column))
	case *array.Binary:
		applyDictionaryEntryResults(m, column, d, d.ValueOffsets(), d.ValueBytes(), deleteSet, mem, c.resultsFor(column))
	case *array.LargeBinary:
		applyDictionaryEntryResults(m, column, d, d.ValueOffsets(), d.ValueBytes(), deleteSet, mem, c.resultsFor(column))
	default:
		return false
	}

	return true
}

// resultsFor returns zeroed per-entry results sized to column's dictionary,
// reusing them while they belong to the same dictionary data.
func (c *dictionaryEntryMemo) resultsFor(column *array.Dictionary) []uint8 {
	if data := column.Data().Dictionary(); c.dict != data {
		c.dict = data
		n := column.Dictionary().Len()
		c.results = slices.Grow(c.results[:0], n)[:n]
		clear(c.results)
	}

	return c.results
}

func applyDictionaryEntryResults[Offset ~int32 | ~int64](
	m *equalityDeleteMask,
	column *array.Dictionary,
	dict arrow.Array,
	offsets []Offset,
	data []byte,
	deleteSet *singleBytesEqualityDeleteSet,
	mem memory.Allocator,
	results []uint8,
) {
	numRows := column.Len()
	baseOffset := offsets[0]
	for row := range numRows {
		if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
			continue
		}
		if column.IsNull(row) {
			if !deleteSet.hasNull {
				continue
			}
		} else {
			entry := column.GetValueIndex(row)
			result := results[entry]
			if result == dictionaryEntryUnknown {
				result = dictionaryEntryKept
				if dict.IsNull(entry) {
					if deleteSet.hasNull {
						result = dictionaryEntryDeleted
					}
				} else if _, deleted := deleteSet.keys[string(data[offsets[entry]-baseOffset:offsets[entry+1]-baseOffset])]; deleted {
					result = dictionaryEntryDeleted
				}
				results[entry] = result
			}
			if result != dictionaryEntryDeleted {
				continue
			}
		}
		m.ensure(mem, numRows)
		bitutil.ClearBit(m.bits, row)
	}
}

// applySingleInt32 returns false for other physical Arrow types, so callers
// can preserve the generic key encoder for schema evolution.
func (m *equalityDeleteMask) applySingleInt32(
	column arrow.Array,
	deleteSet *singleInt32EqualityDeleteSet,
	mem memory.Allocator,
) bool {
	values, ok := column.(*array.Int32)
	if !ok {
		return false
	}

	rawValues := values.Int32Values()
	numRows := values.Len()
	if values.NullN() == 0 {
		for row := range numRows {
			if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
				continue
			}
			if _, deleted := deleteSet.keys[uint32(rawValues[row])]; deleted {
				m.ensure(mem, numRows)
				bitutil.ClearBit(m.bits, row)
			}
		}
	} else {
		for row := range numRows {
			if m.bits != nil && !bitutil.BitIsSet(m.bits, row) {
				continue
			}
			if values.IsNull(row) {
				if !deleteSet.hasNull {
					continue
				}
			} else if _, deleted := deleteSet.keys[uint32(rawValues[row])]; !deleted {
				continue
			}
			m.ensure(mem, numRows)
			bitutil.ClearBit(m.bits, row)
		}
	}

	return true
}

// processEqualityDeletesColumnarForFile resolves field paths once per file and
// typed column encoders once per batch, then iterates rows without per-row type
// switches. Each delete set is applied independently because sets may have
// different field IDs.
func processEqualityDeletesColumnarForFile(ctx context.Context, eqDeleteSets []*equalityDeleteSet, fileSchema *iceberg.Schema, dataFilePath string) (recProcessFn, error) {
	requestedFieldIDs := make([]int, 0)
	requestedFieldIDSet := make(map[int]struct{})
	sourceFieldTypes := make([][]iceberg.Type, len(eqDeleteSets))
	for i, eqDel := range eqDeleteSets {
		if len(eqDel.fieldIDs) != len(eqDel.colNames) {
			return nil, fmt.Errorf("%w: equality delete set has %d field IDs and %d column names",
				iceberg.ErrInvalidArgument, len(eqDel.fieldIDs), len(eqDel.colNames))
		}
		var err error
		sourceFieldTypes[i], err = equalityFieldTypes(fileSchema, eqDel.fieldIDs)
		if err != nil {
			return nil, err
		}

		for _, fieldID := range eqDel.fieldIDs {
			if _, ok := requestedFieldIDSet[fieldID]; !ok {
				requestedFieldIDSet[fieldID] = struct{}{}
				requestedFieldIDs = append(requestedFieldIDs, fieldID)
			}
		}
	}

	fieldRefsByID := resolveArrowFieldsByID(fileSchema, requestedFieldIDs)
	fieldRefs := make([][]arrowFieldRef, len(eqDeleteSets))
	for i, eqDel := range eqDeleteSets {
		fieldRefs[i] = make([]arrowFieldRef, len(eqDel.fieldIDs))
		for fieldIdx, fieldID := range eqDel.fieldIDs {
			ref, err := resolveArrowField(fieldRefsByID, fieldID, eqDel.colNames[fieldIdx], dataFilePath)
			if err != nil {
				return nil, err
			}

			fieldRefs[i][fieldIdx] = ref
		}
	}

	singleInt64Sets := make([]*singleInt64EqualityDeleteSet, len(eqDeleteSets))
	singleInt32Sets := make([]*singleInt32EqualityDeleteSet, len(eqDeleteSets))
	singleBytesSets := make([]*singleBytesEqualityDeleteSet, len(eqDeleteSets))
	for i, eqDel := range eqDeleteSets {
		// Nested fields need parent validity checks and use the generic path.
		// Do not duplicate their encoded keys in an index that cannot be used.
		if len(fieldRefs[i]) == 1 && len(fieldRefs[i][0].path) == 1 {
			singleInt64Sets[i] = eqDel.singleInt64Set(fileSchema)
			singleInt32Sets[i] = eqDel.singleInt32Set(fileSchema)
			singleBytesSets[i] = eqDel.singleBytesSet(fileSchema)
		}
	}

	var dictMemos []dictionaryEntryMemo

	return func(r arrow.RecordBatch) (arrow.RecordBatch, error) {
		defer r.Release()

		mem := compute.GetAllocator(ctx)
		numRows := int(r.NumRows())

		var mask equalityDeleteMask
		defer mask.release()

		var keyBuf bytes.Buffer

		for setIdx, eqDel := range eqDeleteSets {
			int32Set, int64Set, bytesSet := singleInt32Sets[setIdx], singleInt64Sets[setIdx], singleBytesSets[setIdx]
			if int32Set != nil || int64Set != nil || bytesSet != nil {
				column, _, err := arrowArraysAtField(
					r, fieldRefs[setIdx][0], eqDel.fieldIDs[0], eqDel.colNames[0], dataFilePath)
				if err != nil {
					return nil, err
				}
				if int32Set != nil && mask.applySingleInt32(column, int32Set, mem) {
					continue
				}
				if int64Set != nil && mask.applySingleInt64(column, int64Set, mem) {
					continue
				}
				if int64Set != nil && mask.applyWidenedInt32(column, int64Set, mem) {
					continue
				}
				if bytesSet != nil && mask.applySingleBytes(column, bytesSet, mem) {
					continue
				}
				if dictColumn, ok := column.(*array.Dictionary); ok && bytesSet != nil {
					if dictMemos == nil {
						dictMemos = make([]dictionaryEntryMemo, len(eqDeleteSets))
					}
					if dictMemos[setIdx].apply(&mask, dictColumn, bytesSet, mem) {
						continue
					}
				}
			}

			encoders, release, err := makeArrowFieldEncodersWithTypes(
				ctx, r, fieldRefs[setIdx], eqDel.fieldIDs, eqDel.colNames,
				sourceFieldTypes[setIdx], eqDel.fieldTypes, dataFilePath)
			if err != nil {
				return nil, err
			}

			for row := range numRows {
				if mask.bits != nil && !bitutil.BitIsSet(mask.bits, row) {
					continue
				}

				keyBuf.Reset()

				for _, enc := range encoders {
					enc(&keyBuf, row)
				}

				if _, deleted := eqDel.keys[bufString(&keyBuf)]; !deleted {
					continue
				}

				mask.ensure(mem, numRows)
				bitutil.ClearBit(mask.bits, row)
			}
			release()
		}

		if mask.buffer == nil {
			r.Retain()

			return r, nil
		}

		maskData := array.NewData(
			arrow.FixedWidthTypes.Boolean, numRows,
			[]*memory.Buffer{nil, mask.buffer}, nil, 0, 0)
		filterMask := array.NewBooleanData(maskData)
		maskData.Release()
		defer filterMask.Release()

		filtered, err := compute.Filter(ctx,
			compute.NewDatumWithoutOwning(r),
			compute.NewDatumWithoutOwning(filterMask),
			*compute.DefaultFilterOptions())
		if err != nil {
			return nil, err
		}

		return filtered.(*compute.RecordDatum).Value, nil
	}, nil
}
