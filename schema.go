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

package iceberg

import (
	"bytes"
	"encoding/json"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/apache/iceberg-go/internal"
)

// Schema is an Iceberg table schema, represented as a struct with
// multiple fields. The fields are only exported via accessor methods
// rather than exposing the slice directly in order to ensure a schema
// as immutable.
type Schema struct {
	ID int `json:"schema-id"`

	identifierFieldIDs []int

	fields []NestedField

	// the following maps are lazily populated as needed.
	// rather than have lock contention with a mutex, we can use
	// atomic pointers to Store/Load the values.
	idToName      atomic.Pointer[map[int]string]
	idToField     atomic.Pointer[map[int]NestedField]
	nameToID      atomic.Pointer[map[string]int]
	nameToIDLower atomic.Pointer[map[string]caseInsensitiveNameEntry]
	idToAccessor  atomic.Pointer[map[int]accessor]

	lazyIDToParent  func() (map[int]int, error)
	lazyNameMapping func() NameMapping
}

// NewSchemaFromJSONFields constructs a new schema with the provided ID and fields in JSON form.
func NewSchemaFromJSONFields(id int, jsonFieldsStr string) (*Schema, error) {
	var fields []NestedField
	err := json.Unmarshal([]byte(jsonFieldsStr), &fields)
	if err != nil {
		return nil, fmt.Errorf("failed to parse schema JSON: %w", err)
	}
	if err := checkDuplicateFieldIDs(nil, fields); err != nil {
		return nil, err
	}

	return NewSchema(id, fields...), nil
}

// NewSchema constructs a new schema with the provided ID
// and list of fields.
func NewSchema(id int, fields ...NestedField) *Schema {
	return NewSchemaWithIdentifiers(id, []int{}, fields...)
}

// NewSchemaWithIdentifiers constructs a new schema with the provided ID
// and fields, along with a slice of field IDs to be listed as identifier
// fields.
//
// The defaults of binary and fixed fields, including fields nested in structs,
// lists and maps, are stored as hex strings when given as []byte,
// [BinaryLiteral] or [FixedLiteral], the form they take in metadata JSON.
// Date, time and timestamp defaults are stored as ISO-8601 strings, such as
// "2017-11-16", for the same reason. Byte slices inside other defaults are
// left as they are. The provided fields
// and types are not modified, and the schema keeps its own copy of
// identifierIDs.
func NewSchemaWithIdentifiers(id int, identifierIDs []int, fields ...NestedField) *Schema {
	fields, _ = normalizeDefaults(fields)
	s := &Schema{ID: id, fields: fields, identifierFieldIDs: slices.Clone(identifierIDs)}
	s.init()

	// Eagerly check for duplicate field IDs, mirroring Java's Schema.<init>.
	// We use a lightweight walker that only inspects IDs and does not
	// dereference field types, so schemas with nil types (used in some
	// tests) are not affected.
	if err := checkDuplicateFieldIDs(nil, fields); err != nil {
		panic(err)
	}

	return s
}

// ValidateIdentifierFields enforces the identifier-field rules in the Iceberg
// spec. Identifiers must be required primitive fields, excluding floats, and
// may only be nested in required structs. Callers that construct temporary
// schemas can defer this validation until reading or writing metadata.
func (s *Schema) ValidateIdentifierFields() error {
	if len(s.identifierFieldIDs) == 0 {
		return nil
	}

	fieldsByID, err := IndexByID(s)
	if err != nil {
		return err
	}
	parents, err := IndexParents(s)
	if err != nil {
		return err
	}

	seen := make(map[int]struct{}, len(s.identifierFieldIDs))
	for _, id := range s.identifierFieldIDs {
		if _, exists := seen[id]; exists {
			return fmt.Errorf("%w: duplicate identifier field id %d", ErrInvalidSchema, id)
		}
		seen[id] = struct{}{}

		field, ok := fieldsByID[id]
		if !ok {
			return fmt.Errorf("%w: identifier field id %d does not exist", ErrInvalidSchema, id)
		}
		if _, primitive := field.Type.(PrimitiveType); !primitive {
			return fmt.Errorf("%w: identifier field %q must be primitive", ErrInvalidSchema, field.Name)
		}
		if !field.Required {
			return fmt.Errorf("%w: identifier field %q must be required", ErrInvalidSchema, field.Name)
		}
		switch field.Type.(type) {
		case Float32Type, Float64Type, *Float32Type, *Float64Type:
			return fmt.Errorf("%w: identifier field %q cannot be float or double", ErrInvalidSchema, field.Name)
		case VectorType, *VectorType:
			return fmt.Errorf("%w: identifier field %q cannot be a vector", ErrInvalidSchema, field.Name)
		}

		for parentID, exists := parents[id]; exists; parentID, exists = parents[parentID] {
			parent, ok := fieldsByID[parentID]
			if !ok {
				return fmt.Errorf("%w: identifier field %q has unknown parent %d", ErrInvalidSchema, field.Name, parentID)
			}
			if _, isStruct := parent.Type.(*StructType); !isStruct {
				return fmt.Errorf("%w: identifier field %q cannot be nested in %q", ErrInvalidSchema, field.Name, parent.Name)
			}
			if !parent.Required {
				return fmt.Errorf("%w: identifier field %q cannot be nested in optional field %q", ErrInvalidSchema, field.Name, parent.Name)
			}
		}
	}

	return nil
}

// checkDuplicateFieldIDs recursively walks a list of fields and returns an
// error if any field ID appears more than once anywhere in the tree. The
// seen map is lazily created on the first call so the top-level caller can
// pass nil. IDs <= 0 are skipped, because they are used as unassigned
// placeholders while a schema is being built (#879).
func checkDuplicateFieldIDs(seen map[int]string, fields []NestedField) error {
	return checkFieldIDs(seen, fields, false)
}

// checkAllDuplicateFieldIDs checks every ID, including 0 and negatives, for a
// schema that is already complete. A schema read from metadata JSON has final
// IDs, so a duplicate 0 is not a placeholder: it makes lookups by ID return an
// arbitrary one of the two fields (#2540).
func checkAllDuplicateFieldIDs(fields []NestedField) error {
	return checkFieldIDs(nil, fields, true)
}

// checkFieldIDs is the shared walker. allIDs reports whether IDs <= 0 take
// part in the uniqueness check.
func checkFieldIDs(seen map[int]string, fields []NestedField, allIDs bool) error {
	if seen == nil {
		seen = make(map[int]string)
	}
	for _, f := range fields {
		if allIDs || f.ID > 0 {
			if prev, ok := seen[f.ID]; ok {
				return fmt.Errorf("%w: multiple fields for id %d: %s and %s",
					ErrInvalidSchema, f.ID, prev, f.Name)
			}
			seen[f.ID] = f.Name
		}

		// Recurse into nested types without touching the type pointer for
		// primitives — only StructType, ListType, and MapType carry child fields.
		switch t := f.Type.(type) {
		case *StructType:
			if t != nil {
				if err := checkFieldIDs(seen, t.fields, allIDs); err != nil {
					return err
				}
			}
		case *ListType:
			if t != nil {
				elem := t.ElementField()
				if err := checkFieldIDs(seen, []NestedField{elem}, allIDs); err != nil {
					return err
				}
			}
		case *MapType:
			if t != nil {
				if err := checkFieldIDs(seen, []NestedField{t.KeyField(), t.ValueField()}, allIDs); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func (s *Schema) init() {
	s.lazyIDToParent = sync.OnceValues(func() (map[int]int, error) {
		return IndexParents(s)
	})
	s.lazyNameMapping = sync.OnceValue(func() NameMapping {
		return createMappingFromSchema(s)
	})
}

func (s *Schema) String() string {
	var b strings.Builder
	b.WriteString("table {")
	for _, f := range s.fields {
		b.WriteString("\n\t")
		b.WriteString(f.String())
	}
	b.WriteString("\n}")

	return b.String()
}

func (s *Schema) lazyNameToID() (map[string]int, error) {
	index := s.nameToID.Load()
	if index != nil {
		return *index, nil
	}

	idx, err := IndexByName(s)
	if err != nil {
		return nil, err
	}

	s.nameToID.Store(&idx)

	return idx, nil
}

// FlatFields returns an iterator over the flattened fields in the schema
// The fields are returned in arbitrary order.
func (s *Schema) FlatFields() (iter.Seq[NestedField], error) {
	fields, err := s.lazyIDToField()
	if err != nil {
		return nil, err
	}

	return func(yield func(NestedField) bool) {
		for field := range maps.Values(fields) {
			if !yield(cloneField(field)) {
				return
			}
		}
	}, nil
}

func (s *Schema) lazyIDToField() (map[int]NestedField, error) {
	index := s.idToField.Load()
	if index != nil {
		return *index, nil
	}

	idx, err := IndexByID(s)
	if err != nil {
		return nil, err
	}

	s.idToField.Store(&idx)

	return idx, nil
}

func (s *Schema) lazyIDToName() (map[int]string, error) {
	index := s.idToName.Load()
	if index != nil {
		return *index, nil
	}

	idx, err := IndexNameByID(s)
	if err != nil {
		return nil, err
	}

	s.idToName.Store(&idx)

	return idx, nil
}

// caseInsensitiveNameEntry stores a collision alongside its lowercase name.
// Only lookups for that name fail; unrelated columns stay accessible.
type caseInsensitiveNameEntry struct {
	id              int
	name            string
	conflictingName string
}

func (e caseInsensitiveNameEntry) ambiguityError() error {
	if e.conflictingName == "" {
		return nil
	}

	return fmt.Errorf("%w: ambiguous case-insensitive field names %q and %q",
		ErrInvalidSchema, e.name, e.conflictingName)
}

func (s *Schema) lazyNameToIDLower() (map[string]caseInsensitiveNameEntry, error) {
	index := s.nameToIDLower.Load()
	if index != nil {
		return *index, nil
	}

	idx, err := s.lazyNameToID()
	if err != nil {
		return nil, err
	}

	names := make([]string, 0, len(idx))
	for name := range idx {
		names = append(names, name)
	}
	slices.Sort(names)

	out := make(map[string]caseInsensitiveNameEntry, len(idx))
	for _, name := range names {
		id := idx[name]
		lower := strings.ToLower(name)
		if previous, exists := out[lower]; exists {
			if previous.id != id && previous.conflictingName == "" {
				previous.conflictingName = name
				out[lower] = previous
			}

			continue
		}

		out[lower] = caseInsensitiveNameEntry{id: id, name: name}
	}

	s.nameToIDLower.Store(&out)

	return out, nil
}

func (s *Schema) lazyIdToAccessor() (map[int]accessor, error) {
	index := s.idToAccessor.Load()
	if index != nil {
		return *index, nil
	}

	idx, err := buildAccessors(s)
	if err != nil {
		return nil, err
	}

	s.idToAccessor.Store(&idx)

	return idx, nil
}

func (s *Schema) NameMapping() NameMapping { return s.lazyNameMapping() }

func (s *Schema) Type() string { return "struct" }

// AsStruct returns a Struct with the same fields as the schema which can
// then be used as a Type.
func (s *Schema) AsStruct() StructType { return StructType{fields: cloneFields(s.fields)} }

// asStructRef returns a read-only view over the schema field slice for
// internal callers that only traverse fields and must avoid clone-on-read
// overhead on hot paths.
func (s *Schema) asStructRef() StructType { return StructType{fields: s.fields} }

func (s *Schema) NumFields() int          { return len(s.fields) }
func (s *Schema) Field(i int) NestedField { return cloneField(s.fields[i]) }
func (s *Schema) Fields() []NestedField   { return cloneFields(s.fields) }

// FieldsRef returns the schema-owned fields for trusted internal callers.
// The returned slice and everything reachable through the fields must be
// treated as read-only.
//
// FieldsRef is for use by iceberg-go's own packages only: its sentinel argument
// cannot be constructed outside this module. It is not covered by the module's
// compatibility guarantees. Use [Schema.Fields] instead.
func (s *Schema) FieldsRef(_ internal.SchemaRef) []NestedField { return s.fields }

// IdentifierFieldIDs returns a copy of the IDs of the schema's identifier
// fields.
func (s *Schema) IdentifierFieldIDs() []int { return slices.Clone(s.identifierFieldIDs) }

func (s *Schema) FieldIDs() []int {
	idx, _ := s.lazyNameToID()

	return slices.Collect(maps.Values(idx))
}

func (s *Schema) UnmarshalJSON(b []byte) error {
	aux := struct {
		Type               *string         `json:"type"`
		Fields             json.RawMessage `json:"fields"`
		ID                 int             `json:"schema-id"`
		IdentifierFieldIDs []int           `json:"identifier-field-ids"`
	}{}

	if err := json.Unmarshal(b, &aux); err != nil {
		return err
	}
	if aux.Type == nil {
		return fmt.Errorf("%w: schema type is required", ErrInvalidSchema)
	}
	if *aux.Type != "struct" {
		return fmt.Errorf("%w: schema type must be struct, got %q", ErrInvalidSchema, *aux.Type)
	}
	fieldsJSON := bytes.TrimSpace(aux.Fields)
	if len(fieldsJSON) == 0 || bytes.Equal(fieldsJSON, []byte("null")) {
		return fmt.Errorf("%w: schema fields are required", ErrInvalidSchema)
	}

	var fields []NestedField
	if err := json.Unmarshal(fieldsJSON, &fields); err != nil {
		return fmt.Errorf("%w: invalid schema fields: %w", ErrInvalidSchema, err)
	}

	if err := checkAllDuplicateFieldIDs(fields); err != nil {
		return err
	}

	// Java reads identifier IDs into a set. Ignore repeated IDs while
	// preserving the order of their first occurrence in the JSON array.
	ids := make([]int, 0, len(aux.IdentifierFieldIDs))
	seenIDs := make(map[int]struct{}, len(aux.IdentifierFieldIDs))
	for _, id := range aux.IdentifierFieldIDs {
		if _, exists := seenIDs[id]; exists {
			continue
		}
		seenIDs[id] = struct{}{}
		ids = append(ids, id)
	}
	if err := (&Schema{fields: fields, identifierFieldIDs: ids}).ValidateIdentifierFields(); err != nil {
		return err
	}

	s.ID = aux.ID
	s.identifierFieldIDs = ids
	s.fields = fields
	s.idToName.Store(nil)
	s.idToField.Store(nil)
	s.nameToID.Store(nil)
	s.nameToIDLower.Store(nil)
	s.idToAccessor.Store(nil)
	s.init()

	return nil
}

func (s *Schema) MarshalJSON() ([]byte, error) {
	ids := s.identifierFieldIDs
	if ids == nil {
		ids = []int{}
	}
	fields := s.fields
	if fields == nil {
		fields = []NestedField{}
	}

	// Name every serialized field instead of encoding through an alias of
	// Schema, so the wire format does not depend on which fields are exported.
	return json.Marshal(struct {
		Type               string        `json:"type"`
		Fields             []NestedField `json:"fields"`
		ID                 int           `json:"schema-id"`
		IdentifierFieldIDs []int         `json:"identifier-field-ids"`
	}{Type: "struct", Fields: fields, ID: s.ID, IdentifierFieldIDs: ids})
}

func cloneFields(fields []NestedField) []NestedField {
	if len(fields) == 0 {
		return nil
	}

	cloned := make([]NestedField, len(fields))
	for i, field := range fields {
		cloned[i] = cloneField(field)
	}

	return cloned
}

func cloneField(field NestedField) NestedField {
	return NestedField{
		ID:             field.ID,
		Name:           field.Name,
		Type:           cloneType(field.Type),
		Required:       field.Required,
		Doc:            field.Doc,
		InitialDefault: CloneDefaultValue(field.InitialDefault),
		WriteDefault:   CloneDefaultValue(field.WriteDefault),
	}
}

func cloneType(t Type) Type {
	if t == nil {
		return nil
	}

	switch typed := t.(type) {
	case *StructType:
		return &StructType{fields: cloneFields(typed.fields)}
	case *ListType:
		cloned := *typed
		cloned.element = cloneType(typed.element)

		return &cloned
	case *MapType:
		cloned := *typed
		cloned.keyType = cloneType(typed.keyType)
		cloned.valueType = cloneType(typed.valueType)

		return &cloned
	default:
		// Leaf and parameterized non-container types are immutable value objects,
		// so sharing them between clones is safe.
		return t
	}
}

// FindColumnName returns the name of the column identified by the
// passed in field id. The second return value reports whether or
// not the field id was found in the schema.
func (s *Schema) FindColumnName(fieldID int) (string, bool) {
	idx, _ := s.lazyIDToName()
	col, ok := idx[fieldID]

	return col, ok
}

// FindFieldByName returns the field identified by the name given,
// the second return value will be false if no field by this name
// is found.
//
// Note: This search is done in a case sensitive manner. To perform
// a case insensitive search, use [*Schema.FindFieldByNameCaseInsensitive].
func (s *Schema) FindFieldByName(name string) (NestedField, bool) {
	idx, err := s.lazyNameToID()
	if err != nil {
		return NestedField{}, false
	}

	id, ok := idx[name]
	if !ok {
		return NestedField{}, false
	}

	return s.FindFieldByID(id)
}

// FindFieldByNameCaseInsensitive is like [*Schema.FindFieldByName],
// but performs a case insensitive search.
func (s *Schema) FindFieldByNameCaseInsensitive(name string) (NestedField, bool) {
	field, found, _ := s.findFieldByNameCaseInsensitive(name)

	return field, found
}

func (s *Schema) findFieldByNameCaseInsensitive(name string) (NestedField, bool, error) {
	idx, err := s.lazyNameToIDLower()
	if err != nil {
		return NestedField{}, false, err
	}

	entry, ok := idx[strings.ToLower(name)]
	if !ok {
		return NestedField{}, false, nil
	}
	if err := entry.ambiguityError(); err != nil {
		return NestedField{}, false, err
	}

	field, found := s.FindFieldByID(entry.id)

	return field, found, nil
}

// FindFieldByID is like [*Schema.FindColumnName], but returns the whole
// field rather than just the field name.
func (s *Schema) FindFieldByID(id int) (NestedField, bool) {
	f, ok := s.FindFieldByIDRef(id, internal.SchemaRef{})
	if ok {
		f = cloneField(f)
	}

	return f, ok
}

// FindFieldByIDRef returns a schema-owned field without cloning it. The returned
// field is a value copy, but its Type and everything reachable from that Type
// are shared with the schema and must be treated as read-only. This method is
// limited to internal callers that need to avoid clone-on-read overhead.
//
// FindFieldByIDRef is for use by iceberg-go's own packages only: its sentinel
// argument cannot be constructed outside this module. It is not covered by the
// module's compatibility guarantees. Use [Schema.FindFieldByID] instead.
func (s *Schema) FindFieldByIDRef(id int, _ internal.SchemaRef) (NestedField, bool) {
	idx, _ := s.lazyIDToField()
	f, ok := idx[id]

	return f, ok
}

// FindTypeByID is like [*Schema.FindFieldByID], but returns only the data
// type of the field.
func (s *Schema) FindTypeByID(id int) (Type, bool) {
	f, ok := s.FindFieldByID(id)
	if !ok {
		return nil, false
	}

	return f.Type, true
}

// FindTypeByName is a convenience function for calling [*Schema.FindFieldByName],
// and then returning just the type.
func (s *Schema) FindTypeByName(name string) (Type, bool) {
	f, ok := s.FindFieldByName(name)
	if !ok {
		return nil, false
	}

	return f.Type, true
}

// FindTypeByNameCaseInsensitive is like [*Schema.FindTypeByName] but
// performs a case insensitive search.
func (s *Schema) FindTypeByNameCaseInsensitive(name string) (Type, bool) {
	f, ok := s.FindFieldByNameCaseInsensitive(name)
	if !ok {
		return nil, false
	}

	return f.Type, true
}

func (s *Schema) accessorForField(id int) (accessor, bool) {
	idx, err := s.lazyIdToAccessor()
	if err != nil {
		return accessor{}, false
	}

	acc, ok := idx[id]

	return acc, ok
}

// columnPathSegments returns the own-name path segments from the top-level column down to id, so a name containing '.' stays one segment.
func (s *Schema) columnPathSegments(id int) []string {
	idToField, err := s.lazyIDToField()
	if err != nil {
		return nil
	}
	parents, err := s.lazyIDToParent()
	if err != nil {
		return nil
	}
	var segs []string
	for cur := id; ; {
		f, ok := idToField[cur]
		if !ok {
			return nil
		}
		segs = append(segs, f.Name)
		p, ok := parents[cur]
		if !ok {
			break
		}
		cur = p
	}

	slices.Reverse(segs)

	return segs
}

// Equals compares the fields and identifierIDs, but does not compare
// the schema ID itself.
func (s *Schema) Equals(other *Schema) bool {
	if other == nil {
		return false
	}

	if s == other {
		return true
	}

	if len(s.fields) != len(other.fields) {
		return false
	}

	if !slices.Equal(s.identifierFieldIDs, other.identifierFieldIDs) {
		return false
	}

	return slices.EqualFunc(s.fields, other.fields, func(a, b NestedField) bool {
		return a.Equals(b)
	})
}

// HighestFieldID returns the value of the numerically highest field ID
// in this schema.
func (s *Schema) HighestFieldID() int {
	if s == nil {
		return 0
	}

	return highestFieldIDFields(s.fields)
}

func highestFieldIDFields(fields []NestedField) int {
	highest := 0
	for i := range fields {
		highest = max(highest, fields[i].ID, highestFieldIDType(fields[i].Type))
	}

	return highest
}

func highestFieldIDType(typ Type) int {
	switch typ := typ.(type) {
	case *StructType:
		if typ != nil {
			return highestFieldIDFields(typ.fields)
		}
	case *ListType:
		if typ != nil {
			return max(typ.elementID, highestFieldIDType(typ.element))
		}
	case *MapType:
		if typ != nil {
			return max(typ.keyID, typ.valueID, highestFieldIDType(typ.keyType), highestFieldIDType(typ.valueType))
		}
	}

	// New types with nested field IDs must be included in the traversal above.
	return 0
}

type Void = struct{}

var void = Void{}

// Select creates a new schema with just the fields identified by name
// passed in the order they are provided. If caseSensitive is false,
// then fields will be identified by case insensitive search.
//
// An error is returned if a requested name cannot be found.
func (s *Schema) Select(caseSensitive bool, names ...string) (*Schema, error) {
	ids := make(map[int]Void)
	if caseSensitive {
		nameMap, err := s.lazyNameToID()
		if err != nil {
			return nil, err
		}

		for _, n := range names {
			id, ok := nameMap[n]
			if !ok {
				return nil, fmt.Errorf("%w: could not find column %s", ErrInvalidSchema, n)
			}
			ids[id] = void
		}
	} else {
		nameMap, err := s.lazyNameToIDLower()
		if err != nil {
			return nil, err
		}

		for _, n := range names {
			entry, ok := nameMap[strings.ToLower(n)]
			if !ok {
				return nil, fmt.Errorf("%w: could not find column %s", ErrInvalidSchema, n)
			}
			if err := entry.ambiguityError(); err != nil {
				return nil, err
			}
			ids[entry.id] = void
		}
	}

	return PruneColumns(s, ids, true)
}

func (s *Schema) FieldHasOptionalParent(id int) bool {
	idToParent, _ := s.lazyIDToParent()
	idToField, _ := s.lazyIDToField()

	f, ok := idToField[id]
	if !ok {
		return false
	}

	for {
		parent, ok := idToParent[f.ID]
		if !ok {
			return false
		}

		if f = idToField[parent]; !f.Required {
			return true
		}
	}
}

// SchemaVisitor is an interface that can be implemented to allow for
// easy traversal and processing of a schema.
//
// A SchemaVisitor can also optionally implement the Before/After Field,
// ListElement, MapKey, or MapValue interfaces to allow them to get called
// at the appropriate points within schema traversal.
type SchemaVisitor[T any] interface {
	Schema(schema *Schema, structResult T) T
	Struct(st StructType, fieldResults []T) T
	Field(field NestedField, fieldResult T) T
	List(list ListType, elemResult T) T
	Map(mapType MapType, keyResult, valueResult T) T
	Primitive(p PrimitiveType) T
	Variant(v VariantType) T
}

type BeforeFieldVisitor interface {
	BeforeField(field NestedField)
}

type AfterFieldVisitor interface {
	AfterField(field NestedField)
}

type BeforeListElementVisitor interface {
	BeforeListElement(elem NestedField)
}

type AfterListElementVisitor interface {
	AfterListElement(elem NestedField)
}

type BeforeMapKeyVisitor interface {
	BeforeMapKey(key NestedField)
}

type AfterMapKeyVisitor interface {
	AfterMapKey(key NestedField)
}

type BeforeMapValueVisitor interface {
	BeforeMapValue(value NestedField)
}

type AfterMapValueVisitor interface {
	AfterMapValue(value NestedField)
}

type SchemaVisitorPerPrimitiveType[T any] interface {
	SchemaVisitor[T]

	VisitFixed(FixedType) T
	VisitDecimal(DecimalType) T
	VisitBoolean() T
	VisitInt32() T
	VisitInt64() T
	VisitFloat32() T
	VisitFloat64() T
	VisitDate() T
	VisitTime() T
	VisitTimestamp() T
	VisitTimestampNs() T
	VisitTimestampTz() T
	VisitTimestampNsTz() T
	VisitString() T
	VisitBinary() T
	VisitUUID() T
	VisitUnknown() T
	VisitVariant() T
	VisitGeometry(GeometryType) T
	VisitGeography(GeographyType) T
}

// Visit accepts a visitor and performs a post-order traversal of the given schema.
func Visit[T any](sc *Schema, visitor SchemaVisitor[T]) (res T, err error) {
	if sc == nil {
		err = fmt.Errorf("%w: cannot visit nil schema", ErrInvalidArgument)

		return res, err
	}

	defer func() {
		if r := recover(); r != nil {
			switch e := r.(type) {
			case string:
				err = fmt.Errorf("%w: %s", ErrInvalidSchema, e)
			case error:
				err = fmt.Errorf("error encountered during schema visitor: %w", e)
			}
		}
	}()

	return visitor.Schema(sc, visitStruct(sc.asStructRef(), visitor)), nil
}

func visitStruct[T any](obj StructType, visitor SchemaVisitor[T]) T {
	results := make([]T, len(obj.fields))

	bf, _ := visitor.(BeforeFieldVisitor)
	af, _ := visitor.(AfterFieldVisitor)

	for i, f := range obj.fields {
		if bf != nil {
			bf.BeforeField(f)
		}

		res := visitField(f, visitor)

		if af != nil {
			af.AfterField(f)
		}

		results[i] = visitor.Field(f, res)
	}

	return visitor.Struct(obj, results)
}

func visitList[T any](obj ListType, visitor SchemaVisitor[T]) T {
	elemField := obj.ElementField()

	if bl, ok := visitor.(BeforeListElementVisitor); ok {
		bl.BeforeListElement(elemField)
	} else if bf, ok := visitor.(BeforeFieldVisitor); ok {
		bf.BeforeField(elemField)
	}

	res := visitField(elemField, visitor)

	if al, ok := visitor.(AfterListElementVisitor); ok {
		al.AfterListElement(elemField)
	} else if af, ok := visitor.(AfterFieldVisitor); ok {
		af.AfterField(elemField)
	}

	return visitor.List(obj, res)
}

func visitMap[T any](obj MapType, visitor SchemaVisitor[T]) T {
	keyField, valueField := obj.KeyField(), obj.ValueField()

	if bmk, ok := visitor.(BeforeMapKeyVisitor); ok {
		bmk.BeforeMapKey(keyField)
	} else if bf, ok := visitor.(BeforeFieldVisitor); ok {
		bf.BeforeField(keyField)
	}

	keyRes := visitField(keyField, visitor)

	if amk, ok := visitor.(AfterMapKeyVisitor); ok {
		amk.AfterMapKey(keyField)
	} else if af, ok := visitor.(AfterFieldVisitor); ok {
		af.AfterField(keyField)
	}

	if bmk, ok := visitor.(BeforeMapValueVisitor); ok {
		bmk.BeforeMapValue(valueField)
	} else if bf, ok := visitor.(BeforeFieldVisitor); ok {
		bf.BeforeField(valueField)
	}

	valueRes := visitField(valueField, visitor)

	if amk, ok := visitor.(AfterMapValueVisitor); ok {
		amk.AfterMapValue(valueField)
	} else if af, ok := visitor.(AfterFieldVisitor); ok {
		af.AfterField(valueField)
	}

	return visitor.Map(obj, keyRes, valueRes)
}

func visitField[T any](f NestedField, visitor SchemaVisitor[T]) T {
	switch typ := f.Type.(type) {
	case *StructType:
		return visitStruct(*typ, visitor)
	case *ListType:
		return visitList(*typ, visitor)
	case *MapType:
		return visitMap(*typ, visitor)
	case VariantType:
		if perPrimitive, ok := visitor.(SchemaVisitorPerPrimitiveType[T]); ok {
			return perPrimitive.VisitVariant()
		}

		return visitor.Variant(typ)
	default: // primitive
		if perPrimitive, ok := visitor.(SchemaVisitorPerPrimitiveType[T]); ok {
			switch t := typ.(type) {
			case BooleanType:
				return perPrimitive.VisitBoolean()
			case Int32Type:
				return perPrimitive.VisitInt32()
			case Int64Type:
				return perPrimitive.VisitInt64()
			case Float32Type:
				return perPrimitive.VisitFloat32()
			case Float64Type:
				return perPrimitive.VisitFloat64()
			case DateType:
				return perPrimitive.VisitDate()
			case TimeType:
				return perPrimitive.VisitTime()
			case TimestampType:
				return perPrimitive.VisitTimestamp()
			case TimestampNsType:
				return perPrimitive.VisitTimestampNs()
			case TimestampTzType:
				return perPrimitive.VisitTimestampTz()
			case TimestampTzNsType:
				return perPrimitive.VisitTimestampNsTz()
			case StringType:
				return perPrimitive.VisitString()
			case BinaryType:
				return perPrimitive.VisitBinary()
			case UUIDType:
				return perPrimitive.VisitUUID()
			case DecimalType:
				return perPrimitive.VisitDecimal(t)
			case FixedType:
				return perPrimitive.VisitFixed(t)
			case UnknownType:
				return perPrimitive.VisitUnknown()
			case GeographyType:
				return perPrimitive.VisitGeography(t)
			case GeometryType:
				return perPrimitive.VisitGeometry(t)
			}
		}

		return visitor.Primitive(typ.(PrimitiveType))
	}
}

type PreOrderSchemaVisitor[T any] interface {
	Schema(*Schema, func() T) T
	Struct(StructType, []func() T) T
	Field(NestedField, func() T) T
	List(ListType, func() T) T
	Map(MapType, func() T, func() T) T
	Primitive(PrimitiveType) T
	Variant(VariantType) T
}

func PreOrderVisit[T any](sc *Schema, visitor PreOrderSchemaVisitor[T]) (res T, err error) {
	if sc == nil {
		err = fmt.Errorf("%w: cannot visit nil schema", ErrInvalidArgument)

		return res, err
	}

	defer func() {
		if r := recover(); r != nil {
			switch e := r.(type) {
			case string:
				err = fmt.Errorf("%w: %s", ErrInvalidSchema, e)
			case error:
				err = fmt.Errorf("error encountered during schema visitor: %w", e)
			}
		}
	}()

	return visitor.Schema(sc, func() T {
		return visitStructPreOrder(sc.asStructRef(), visitor)
	}), nil
}

func visitStructPreOrder[T any](obj StructType, visitor PreOrderSchemaVisitor[T]) T {
	results := make([]func() T, len(obj.fields))

	for i, f := range obj.fields {
		results[i] = func() T {
			return visitFieldPreOrder(f, visitor)
		}
	}

	return visitor.Struct(obj, results)
}

func visitListPreOrder[T any](obj ListType, visitor PreOrderSchemaVisitor[T]) T {
	return visitor.List(obj, func() T {
		return visitFieldPreOrder(obj.ElementField(), visitor)
	})
}

func visitMapPreOrder[T any](obj MapType, visitor PreOrderSchemaVisitor[T]) T {
	return visitor.Map(obj, func() T {
		return visitFieldPreOrder(obj.KeyField(), visitor)
	}, func() T {
		return visitFieldPreOrder(obj.ValueField(), visitor)
	})
}

func visitFieldPreOrder[T any](f NestedField, visitor PreOrderSchemaVisitor[T]) T {
	var fn func() T
	switch typ := f.Type.(type) {
	case *StructType:
		fn = func() T { return visitStructPreOrder(*typ, visitor) }
	case *ListType:
		fn = func() T { return visitListPreOrder(*typ, visitor) }
	case *MapType:
		fn = func() T { return visitMapPreOrder(*typ, visitor) }
	case VariantType:
		fn = func() T { return visitor.Variant(typ) }
	default:
		fn = func() T { return visitor.Primitive(typ.(PrimitiveType)) }
	}

	return visitor.Field(f, fn)
}

// IndexByID performs a post-order traversal of the given schema and
// returns a mapping from field ID to field.
func IndexByID(schema *Schema) (map[int]NestedField, error) {
	return Visit(schema, &indexByID{index: make(map[int]NestedField)})
}

type indexByID struct {
	index map[int]NestedField
}

func (i *indexByID) Schema(*Schema, map[int]NestedField) map[int]NestedField {
	return i.index
}

func (i *indexByID) Struct(StructType, []map[int]NestedField) map[int]NestedField {
	return i.index
}

func (i *indexByID) Field(field NestedField, _ map[int]NestedField) map[int]NestedField {
	i.index[field.ID] = field

	return i.index
}

func (i *indexByID) List(list ListType, _ map[int]NestedField) map[int]NestedField {
	i.index[list.elementID] = list.ElementField()

	return i.index
}

func (i *indexByID) Map(mapType MapType, _, _ map[int]NestedField) map[int]NestedField {
	i.index[mapType.keyID] = mapType.KeyField()
	i.index[mapType.valueID] = mapType.ValueField()

	return i.index
}

func (i *indexByID) Primitive(PrimitiveType) map[int]NestedField {
	return i.index
}

func (i *indexByID) Variant(VariantType) map[int]NestedField {
	return i.index
}

// IndexByName performs a post-order traversal of the schema and returns
// a mapping from field name to field ID.
func IndexByName(schema *Schema) (map[string]int, error) {
	if schema == nil {
		return nil, fmt.Errorf("%w: cannot index nil schema", ErrInvalidArgument)
	}

	if len(schema.fields) > 0 {
		indexer := &indexByName{
			index:       make(map[string]int),
			shortNameId: make(map[string]int),
		}
		if _, err := Visit(schema, indexer); err != nil {
			return nil, err
		}

		return indexer.ByName(), nil
	}

	return map[string]int{}, nil
}

// IndexNameByID performs a post-order traversal of the schema and returns
// a mapping from field ID to field name.
func IndexNameByID(schema *Schema) (map[int]string, error) {
	indexer := &indexByName{
		index: make(map[string]int),
	}
	if _, err := Visit(schema, indexer); err != nil {
		return nil, err
	}

	return indexer.ByID(), nil
}

type indexByName struct {
	index         map[string]int
	shortNameId   map[string]int
	combinedIndex map[string]int

	fullPath  nameIndexPath
	shortPath nameIndexPath
}

// nameIndexPath retains a mutable prefix across the schema traversal. Fields
// at the same level share the prefix instead of repeatedly joining ancestors.
// Checkpoints also preserve empty path segments, including their separators.
type nameIndexPath struct {
	buf         []byte
	checkpoints []int
}

func (p *nameIndexPath) push(name string) {
	depth := len(p.checkpoints)
	p.checkpoints = append(p.checkpoints, len(p.buf))
	if depth > 0 {
		p.buf = append(p.buf, '.')
	}
	p.buf = append(p.buf, name...)
}

func (p *nameIndexPath) pop() {
	last := len(p.checkpoints) - 1
	p.buf = p.buf[:p.checkpoints[last]]
	p.checkpoints = p.checkpoints[:last]
}

func (p *nameIndexPath) prefixedName(name string) string {
	if len(p.checkpoints) == 0 {
		return name
	}

	var b strings.Builder
	b.Grow(len(p.buf) + 1 + len(name))
	b.Write(p.buf)
	b.WriteByte('.')
	b.WriteString(name)

	return b.String()
}

func (i *indexByName) ByID() map[int]string {
	idToName := make(map[int]string)
	for k, v := range i.index {
		idToName[v] = k
	}

	return idToName
}

func (i *indexByName) ByName() map[string]int {
	i.combinedIndex = maps.Clone(i.shortNameId)
	maps.Copy(i.combinedIndex, i.index)

	return i.combinedIndex
}

func (i *indexByName) Primitive(PrimitiveType) map[string]int { return i.index }
func (i *indexByName) Variant(VariantType) map[string]int     { return i.index }
func (i *indexByName) addField(name string, fieldID int) {
	fullName := i.fullPath.prefixedName(name)
	if _, ok := i.index[fullName]; ok {
		panic(fmt.Errorf("%w: multiple fields for name %s: %d and %d",
			ErrInvalidSchema, fullName, i.index[fullName], fieldID))
	}

	i.index[fullName] = fieldID
	if len(i.shortPath.checkpoints) > 0 {
		// A regular struct path is the same in both indexes. Reuse the
		// immutable full-name string rather than formatting it twice.
		shortName := fullName
		if len(i.fullPath.checkpoints) == 0 || !bytes.Equal(i.fullPath.buf, i.shortPath.buf) {
			shortName = i.shortPath.prefixedName(name)
		}
		i.shortNameId[shortName] = fieldID
	}
}

func (i *indexByName) Schema(*Schema, map[string]int) map[string]int {
	return i.index
}

func (i *indexByName) Struct(StructType, []map[string]int) map[string]int {
	return i.index
}

func (i *indexByName) Field(field NestedField, _ map[string]int) map[string]int {
	i.addField(field.Name, field.ID)

	return i.index
}

func (i *indexByName) List(list ListType, _ map[string]int) map[string]int {
	i.addField(list.ElementField().Name, list.elementID)

	return i.index
}

func (i *indexByName) Map(mapType MapType, _, _ map[string]int) map[string]int {
	i.addField(mapType.KeyField().Name, mapType.keyID)
	i.addField(mapType.ValueField().Name, mapType.valueID)

	return i.index
}

func (i *indexByName) BeforeListElement(elem NestedField) {
	if _, ok := elem.Type.(*StructType); !ok && i.shortNameId != nil {
		i.shortPath.push(elem.Name)
	}
	i.fullPath.push(elem.Name)
}

func (i *indexByName) AfterListElement(elem NestedField) {
	if _, ok := elem.Type.(*StructType); !ok && i.shortNameId != nil {
		i.shortPath.pop()
	}
	i.fullPath.pop()
}

func (i *indexByName) BeforeField(field NestedField) {
	i.fullPath.push(field.Name)
	if i.shortNameId != nil {
		i.shortPath.push(field.Name)
	}
}

func (i *indexByName) AfterField(NestedField) {
	i.fullPath.pop()
	if i.shortNameId != nil {
		i.shortPath.pop()
	}
}

// PruneColumns visits a schema pruning any columns which do not exist in the
// provided selected set. Parent fields of a selected child will be retained.
func PruneColumns(schema *Schema, selected map[int]Void, selectFullTypes bool) (*Schema, error) {
	result, err := Visit(schema, &pruneColVisitor{
		selected:  selected,
		fullTypes: selectFullTypes,
	})
	if err != nil {
		return nil, err
	}

	n, ok := result.(NestedType)
	if !ok {
		n = &StructType{}
	}

	newIdentifierIDs := make([]int, 0, len(schema.identifierFieldIDs))
	for _, id := range schema.identifierFieldIDs {
		if _, ok := selected[id]; ok {
			newIdentifierIDs = append(newIdentifierIDs, id)
		}
	}

	return &Schema{
		fields:             n.Fields(),
		ID:                 schema.ID,
		identifierFieldIDs: newIdentifierIDs,
	}, nil
}

type pruneColVisitor struct {
	selected  map[int]Void
	fullTypes bool
}

func (p *pruneColVisitor) Schema(_ *Schema, structResult Type) Type {
	return structResult
}

func (p *pruneColVisitor) Struct(st StructType, fieldResults []Type) Type {
	selected, fields := []NestedField{}, st.fields
	sameType := true

	for i, t := range fieldResults {
		field := fields[i]
		if field.Type == t {
			selected = append(selected, field)
		} else if t != nil {
			sameType = false
			// type has changed, create a new field with the projected type
			selected = append(selected, NestedField{
				ID:             field.ID,
				Name:           field.Name,
				Type:           t,
				Doc:            field.Doc,
				Required:       field.Required,
				InitialDefault: field.InitialDefault,
				WriteDefault:   field.WriteDefault,
			})
		}
	}

	if len(selected) > 0 {
		if len(selected) == len(fields) && sameType {
			// nothing changed, return the original
			return &st
		} else {
			return &StructType{fields: selected}
		}
	}

	return nil
}

func (p *pruneColVisitor) Field(field NestedField, fieldResult Type) Type {
	_, ok := p.selected[field.ID]
	if !ok {
		if fieldResult != nil {
			return fieldResult
		}

		return nil
	}

	if p.fullTypes {
		return field.Type
	}

	if _, ok := field.Type.(*StructType); ok {
		return p.projectSelectedStruct(fieldResult)
	}

	if _, ok := field.Type.(VariantType); ok {
		return field.Type
	}

	typ, ok := field.Type.(PrimitiveType)
	if !ok {
		panic(fmt.Errorf("%w: cannot explicitly project List or Map types, %d:%s of type %s was selected",
			ErrInvalidSchema, field.ID, field.Name, field.Type))
	}

	return typ
}

func (p *pruneColVisitor) List(list ListType, elemResult Type) Type {
	_, ok := p.selected[list.elementID]
	if !ok {
		if elemResult != nil {
			return p.projectList(&list, elemResult)
		}

		return nil
	}

	if p.fullTypes {
		return &list
	}

	_, ok = list.element.(*StructType)
	if list.element != nil && ok {
		projected := p.projectSelectedStruct(elemResult)

		return p.projectList(&list, projected)
	}

	if _, ok = list.element.(PrimitiveType); !ok {
		panic(fmt.Errorf("%w: cannot explicitly project List or Map types, %d of type %s was selected",
			ErrInvalidSchema, list.elementID, list.element))
	}

	return &list
}

func (p *pruneColVisitor) Map(mapType MapType, keyResult, valueResult Type) Type {
	_, ok := p.selected[mapType.valueID]
	if !ok {
		if valueResult != nil {
			return p.projectMap(&mapType, valueResult)
		}

		if _, ok = p.selected[mapType.keyID]; ok {
			return &mapType
		}

		return nil
	}

	if p.fullTypes {
		return &mapType
	}

	_, ok = mapType.valueType.(*StructType)
	if mapType.valueType != nil && ok {
		projected := p.projectSelectedStruct(valueResult)

		return p.projectMap(&mapType, projected)
	}

	if _, ok = mapType.valueType.(PrimitiveType); !ok {
		panic(fmt.Errorf("%w: cannot explicitly project List or Map types, Map value %d of type %s was selected",
			ErrInvalidSchema, mapType.valueID, mapType.valueType))
	}

	return &mapType
}

func (p *pruneColVisitor) Primitive(_ PrimitiveType) Type { return nil }
func (p *pruneColVisitor) Variant(_ VariantType) Type     { return nil }

func (*pruneColVisitor) projectSelectedStruct(projected Type) *StructType {
	if projected == nil {
		return &StructType{}
	}

	if ty, ok := projected.(*StructType); ok {
		return ty
	}

	panic(fmt.Errorf("%w: expected a struct type, got %T", ErrInvalidSchema, projected))
}

func (*pruneColVisitor) projectList(listType *ListType, elementResult Type) *ListType {
	if listType.element.Equals(elementResult) {
		return listType
	}

	return &ListType{
		elementID: listType.elementID, element: elementResult,
		elementRequired: listType.elementRequired,
	}
}

func (*pruneColVisitor) projectMap(mapType *MapType, valueResult Type) *MapType {
	if mapType.valueType.Equals(valueResult) {
		return mapType
	}

	return &MapType{
		keyID:         mapType.keyID,
		valueID:       mapType.valueID,
		keyType:       mapType.keyType,
		valueType:     valueResult,
		valueRequired: mapType.valueRequired,
	}
}

// IndexParents generates an index of field IDs to their parent field
// IDs. Root fields are not indexed
func IndexParents(schema *Schema) (map[int]int, error) {
	indexer := &indexParents{
		idToParent: make(map[int]int),
		idStack:    make([]int, 0),
	}

	return Visit(schema, indexer)
}

type indexParents struct {
	idToParent map[int]int
	idStack    []int
}

func (i *indexParents) BeforeField(field NestedField) {
	i.idStack = append(i.idStack, field.ID)
}

func (i *indexParents) AfterField(field NestedField) {
	i.idStack = i.idStack[:len(i.idStack)-1]
}

func (i *indexParents) Schema(schema *Schema, _ map[int]int) map[int]int {
	return i.idToParent
}

func (i *indexParents) Struct(st StructType, _ []map[int]int) map[int]int {
	var parent int
	stackLen := len(i.idStack)
	if stackLen > 0 {
		parent = i.idStack[stackLen-1]
		for _, f := range st.fields {
			i.idToParent[f.ID] = parent
		}
	}

	return i.idToParent
}

func (i *indexParents) Field(NestedField, map[int]int) map[int]int {
	return i.idToParent
}

func (i *indexParents) List(list ListType, _ map[int]int) map[int]int {
	i.idToParent[list.elementID] = i.idStack[len(i.idStack)-1]

	return i.idToParent
}

func (i *indexParents) Map(mapType MapType, _, _ map[int]int) map[int]int {
	parent := i.idStack[len(i.idStack)-1]
	i.idToParent[mapType.keyID] = parent
	i.idToParent[mapType.valueID] = parent

	return i.idToParent
}

func (i *indexParents) Primitive(PrimitiveType) map[int]int {
	return i.idToParent
}

func (i *indexParents) Variant(VariantType) map[int]int {
	return i.idToParent
}

type buildPosAccessors struct{}

func (buildPosAccessors) Schema(_ *Schema, structResult map[int]accessor) map[int]accessor {
	return structResult
}

func (buildPosAccessors) Struct(st StructType, fieldResults []map[int]accessor) map[int]accessor {
	result := map[int]accessor{}
	for pos, f := range st.fields {
		if innerMap := fieldResults[pos]; len(innerMap) != 0 {
			for inner, acc := range innerMap {
				result[inner] = accessor{pos: pos, inner: &acc}
			}
		} else {
			result[f.ID] = accessor{pos: pos}
		}
	}

	return result
}

func (buildPosAccessors) Field(_ NestedField, fieldResult map[int]accessor) map[int]accessor {
	return fieldResult
}

func (buildPosAccessors) List(ListType, map[int]accessor) map[int]accessor {
	return map[int]accessor{}
}

func (buildPosAccessors) Map(_ MapType, _, _ map[int]accessor) map[int]accessor {
	return map[int]accessor{}
}

func (buildPosAccessors) Primitive(PrimitiveType) map[int]accessor {
	return map[int]accessor{}
}

func (buildPosAccessors) Variant(VariantType) map[int]accessor {
	return map[int]accessor{}
}

func buildAccessors(schema *Schema) (map[int]accessor, error) {
	return Visit(schema, buildPosAccessors{})
}

type setFreshIDs struct {
	oldIdToNew map[int]int
	nextIDFunc func() int
	source     *Schema
	base       *Schema
}

func (s *setFreshIDs) getAndInc(currentID int) int {
	next := s.idFor(currentID)
	s.oldIdToNew[currentID] = next

	return next
}

func (s *setFreshIDs) idFor(currentID int) int {
	if s.base != nil {
		if name, ok := s.source.FindColumnName(currentID); ok {
			if f, ok := s.base.FindFieldByName(name); ok {
				return f.ID
			}
		}
	}

	return s.nextIDFunc()
}

func (s *setFreshIDs) Schema(_ *Schema, structResult func() Type) Type {
	return structResult()
}

func (s *setFreshIDs) Struct(st StructType, fieldResults []func() Type) Type {
	// Assign all sibling IDs before recursing, matching Java.
	newIDs := make([]int, len(st.fields))
	for idx, f := range st.fields {
		newIDs[idx] = s.getAndInc(f.ID)
	}

	newFields := make([]NestedField, len(st.fields))
	for idx, f := range st.fields {
		newFields[idx] = NestedField{
			ID:             newIDs[idx],
			Name:           f.Name,
			Type:           fieldResults[idx](),
			Doc:            f.Doc,
			Required:       f.Required,
			InitialDefault: f.InitialDefault,
			WriteDefault:   f.WriteDefault,
		}
	}

	return &StructType{fields: newFields}
}

func (s *setFreshIDs) Field(_ NestedField, fieldResult func() Type) Type {
	return fieldResult()
}

func (s *setFreshIDs) List(list ListType, elemResult func() Type) Type {
	elemID := s.getAndInc(list.elementID)

	return &ListType{
		elementID:       elemID,
		element:         elemResult(),
		elementRequired: list.elementRequired,
	}
}

func (s *setFreshIDs) Map(mapType MapType, keyResult, valueResult func() Type) Type {
	keyID := s.getAndInc(mapType.keyID)
	valueID := s.getAndInc(mapType.valueID)

	return &MapType{
		keyID:         keyID,
		valueID:       valueID,
		keyType:       keyResult(),
		valueType:     valueResult(),
		valueRequired: mapType.valueRequired,
	}
}

func (s *setFreshIDs) Primitive(p PrimitiveType) Type {
	return p
}

func (s *setFreshIDs) Variant(v VariantType) Type {
	return v
}

// AssignFreshSchemaIDs creates a new schema with fresh field IDs for all of the
// fields in it. The nextID function is used to iteratively generate the ids, if
// it is nil then a simple incrementing counter is used starting at 1.
func AssignFreshSchemaIDs(sc *Schema, nextID func() int) (*Schema, error) {
	return AssignFreshSchemaIDsWithBase(sc, nil, nextID)
}

// AssignFreshSchemaIDsWithBase is like AssignFreshSchemaIDs, but fields whose
// full name exists in base reuse the ID from base. Only fields not found in
// base get fresh IDs from nextID. Name matching is case-sensitive.
//
// nextID must return IDs greater than base.HighestFieldID(), otherwise an
// error is returned for the duplicate. If nextID is nil, the counter starts
// after base's highest field ID.
func AssignFreshSchemaIDsWithBase(sc, base *Schema, nextID func() int) (*Schema, error) {
	if nextID == nil {
		id := 0
		if base != nil {
			id = base.HighestFieldID()
		}
		nextID = func() int {
			id++

			return id
		}
	}
	visitor := &setFreshIDs{oldIdToNew: make(map[int]int), nextIDFunc: nextID, source: sc, base: base}
	outType, err := PreOrderVisit(sc, visitor)
	if err != nil {
		return nil, err
	}

	fields := outType.(*StructType).fields
	var newIdentifierIDs []int
	if len(sc.identifierFieldIDs) != 0 {
		newIdentifierIDs = make([]int, len(sc.identifierFieldIDs))
		for i, id := range sc.identifierFieldIDs {
			newID, ok := visitor.oldIdToNew[id]
			if !ok {
				return nil, fmt.Errorf("%w: cannot find field for identifier field id %d", ErrInvalidSchema, id)
			}
			newIdentifierIDs[i] = newID
		}
	}

	if err := checkDuplicateFieldIDs(nil, fields); err != nil {
		return nil, err
	}

	return NewSchemaWithIdentifiers(0, newIdentifierIDs, fields...), nil
}

type SchemaWithPartnerVisitor[T, P any] interface {
	Schema(sc *Schema, schemaPartner P, structResult T) T
	Struct(st StructType, structPartner P, fieldResults []T) T
	Field(field NestedField, fieldPartner P, fieldResult T) T
	List(l ListType, listPartner P, elemResult T) T
	Map(m MapType, mapPartner P, keyResult, valResult T) T
	Primitive(p PrimitiveType, primitivePartner P) T
	Variant(v VariantType, variantPartner P) T
}

type PartnerAccessor[P any] interface {
	SchemaPartner(P) P
	FieldPartner(partnerStruct P, fieldID int, fieldName string) P
	ListElementPartner(P) P
	MapKeyPartner(P) P
	MapValuePartner(P) P
}

func VisitSchemaWithPartner[T, P any](sc *Schema, partner P, visitor SchemaWithPartnerVisitor[T, P], accessor PartnerAccessor[P]) (res T, err error) {
	if sc == nil {
		err = fmt.Errorf("%w: cannot visit nil schema", ErrInvalidArgument)

		return res, err
	}

	if visitor == nil || accessor == nil {
		err = fmt.Errorf("%w: cannot visit with nil visitor or accessor", ErrInvalidArgument)

		return res, err
	}

	defer func() {
		if r := recover(); r != nil {
			switch e := r.(type) {
			case string:
				err = fmt.Errorf("%w: %s", ErrInvalidSchema, e)
			case error:
				err = fmt.Errorf("error encountered during schema visitor: %w", e)
			}
		}
	}()

	structPartner := accessor.SchemaPartner(partner)

	return visitor.Schema(sc, partner, visitStructWithPartner(sc.asStructRef(), structPartner, visitor, accessor)), nil
}

func visitStructWithPartner[T, P any](st StructType, partner P, visitor SchemaWithPartnerVisitor[T, P], accessor PartnerAccessor[P]) T {
	type (
		beforeField interface {
			BeforeField(NestedField, P)
		}
		afterField interface {
			AfterField(NestedField, P)
		}
	)

	bf, _ := visitor.(beforeField)
	af, _ := visitor.(afterField)

	fieldResults := make([]T, len(st.fields))

	for i, f := range st.fields {
		fieldPartner := accessor.FieldPartner(partner, f.ID, f.Name)
		if bf != nil {
			bf.BeforeField(f, fieldPartner)
		}
		fieldResult := visitTypeWithPartner(f.Type, fieldPartner, visitor, accessor)
		fieldResults[i] = visitor.Field(f, fieldPartner, fieldResult)
		if af != nil {
			af.AfterField(f, fieldPartner)
		}
	}

	return visitor.Struct(st, partner, fieldResults)
}

func visitListWithPartner[T, P any](listType ListType, partner P, visitor SchemaWithPartnerVisitor[T, P], accessor PartnerAccessor[P]) T {
	type (
		beforeListElem interface {
			BeforeListElement(NestedField, P)
		}
		afterListElem interface {
			AfterListElement(NestedField, P)
		}
	)

	elemPartner := accessor.ListElementPartner(partner)
	if ble, ok := visitor.(beforeListElem); ok {
		ble.BeforeListElement(listType.ElementField(), elemPartner)
	}
	elemResult := visitTypeWithPartner(listType.element, elemPartner, visitor, accessor)
	if ale, ok := visitor.(afterListElem); ok {
		ale.AfterListElement(listType.ElementField(), elemPartner)
	}

	return visitor.List(listType, partner, elemResult)
}

func visitMapWithPartner[T, P any](m MapType, partner P, visitor SchemaWithPartnerVisitor[T, P], accessor PartnerAccessor[P]) T {
	type (
		beforeMapKey interface {
			BeforeMapKey(NestedField, P)
		}
		afterMapKey interface {
			AfterMapKey(NestedField, P)
		}

		beforeMapValue interface {
			BeforeMapValue(NestedField, P)
		}
		afterMapValue interface {
			AfterMapValue(NestedField, P)
		}
	)

	keyPartner := accessor.MapKeyPartner(partner)
	if bmk, ok := visitor.(beforeMapKey); ok {
		bmk.BeforeMapKey(m.KeyField(), keyPartner)
	}
	keyResult := visitTypeWithPartner(m.keyType, keyPartner, visitor, accessor)
	if amk, ok := visitor.(afterMapKey); ok {
		amk.AfterMapKey(m.KeyField(), keyPartner)
	}

	valPartner := accessor.MapValuePartner(partner)
	if bmv, ok := visitor.(beforeMapValue); ok {
		bmv.BeforeMapValue(m.ValueField(), valPartner)
	}
	valResult := visitTypeWithPartner(m.valueType, valPartner, visitor, accessor)
	if amv, ok := visitor.(afterMapValue); ok {
		amv.AfterMapValue(m.ValueField(), valPartner)
	}

	return visitor.Map(m, partner, keyResult, valResult)
}

func visitTypeWithPartner[T, P any](t Type, fieldPartner P, visitor SchemaWithPartnerVisitor[T, P], accessor PartnerAccessor[P]) T {
	switch t := t.(type) {
	case *ListType:
		return visitListWithPartner(*t, fieldPartner, visitor, accessor)
	case *StructType:
		return visitStructWithPartner(*t, fieldPartner, visitor, accessor)
	case *MapType:
		return visitMapWithPartner(*t, fieldPartner, visitor, accessor)
	case VariantType:
		return visitor.Variant(t, fieldPartner)
	default:
		return visitor.Primitive(t.(PrimitiveType), fieldPartner)
	}
}

func makeCompatibleName(n string) string {
	if !validAvroName(n) {
		return sanitizeName(n)
	}

	return n
}

func validAvroName(n string) bool {
	if len(n) == 0 {
		return false
	}

	for i, r := range n {
		if i == 0 {
			if !isAvroNameStart(r) {
				return false
			}

			continue
		}

		if !isAvroNamePart(r) {
			return false
		}
	}

	return true
}

const maxBMPRune rune = 0xFFFF

func isAvroNameStart(r rune) bool {
	return r <= maxBMPRune && (r == '_' || unicode.IsLetter(r))
}

func isAvroNamePart(r rune) bool {
	return r <= maxBMPRune && (isAvroNameStart(r) || unicode.IsDigit(r))
}

func sanitize(r rune) string {
	if r > maxBMPRune {
		high, low := utf16.EncodeRune(r)

		return fmt.Sprintf("_x%X_x%X", high, low)
	}

	if unicode.IsDigit(r) {
		return "_" + string(r)
	}

	return fmt.Sprintf("_x%X", r)
}

func sanitizeName(n string) string {
	if len(n) == 0 {
		return ""
	}

	var b strings.Builder
	b.Grow(len(n) * 3)

	for i, r := range n {
		valid := isAvroNamePart(r)
		if i == 0 {
			valid = isAvroNameStart(r)
		}

		if !valid {
			b.WriteString(sanitize(r))
		} else {
			b.WriteRune(r)
		}
	}

	return b.String()
}

// SanitizeColumnNames returns a copy of sc whose field names are compatible
// with Java Iceberg's Avro name sanitization. Characters outside the BMP are
// escaped as UTF-16 surrogate pairs, and only Unicode decimal digits are
// treated as digits; other numeric categories are escaped.
//
// Empty or invalid UTF-8 field names and names that collide after sanitization
// return an error wrapping ErrInvalidSchema. Collision errors are reported here
// before a downstream Avro schema builder encounters the duplicate field name.
func SanitizeColumnNames(sc *Schema) (*Schema, error) {
	result, err := Visit(sc, sanitizeColumnNameVisitor{})
	if err != nil {
		return nil, err
	}

	return NewSchemaWithIdentifiers(sc.ID, sc.identifierFieldIDs,
		result.Type.(*StructType).fields...), nil
}

type sanitizeColumnNameVisitor struct{}

func (sanitizeColumnNameVisitor) Schema(_ *Schema, structResult NestedField) NestedField {
	return structResult
}

func (sanitizeColumnNameVisitor) Field(field NestedField, fieldResult NestedField) NestedField {
	field.Type = fieldResult.Type

	if field.Name == "" {
		panic(fmt.Errorf("%w: field name cannot be empty", ErrInvalidSchema))
	}
	if !utf8.ValidString(field.Name) {
		panic(fmt.Errorf("%w: field %d name is not valid UTF-8", ErrInvalidSchema, field.ID))
	}

	field.Name = makeCompatibleName(field.Name)

	return field
}

func (sanitizeColumnNameVisitor) Struct(_ StructType, fieldResults []NestedField) NestedField {
	seen := make(map[string]int, len(fieldResults))
	for _, field := range fieldResults {
		if previousID, ok := seen[field.Name]; ok {
			panic(fmt.Errorf(
				"%w: fields %d and %d produce duplicate sanitized name %q",
				ErrInvalidSchema, previousID, field.ID, field.Name))
		}
		seen[field.Name] = field.ID
	}

	return NestedField{Type: &StructType{fields: fieldResults}}
}

func (sanitizeColumnNameVisitor) List(list ListType, elemResult NestedField) NestedField {
	list.element = elemResult.Type

	return NestedField{Type: &list}
}

func (sanitizeColumnNameVisitor) Map(mapType MapType, keyResult, valueResult NestedField) NestedField {
	mapType.keyType = keyResult.Type
	mapType.valueType = valueResult.Type

	return NestedField{Type: &mapType}
}

func (sanitizeColumnNameVisitor) Primitive(p PrimitiveType) NestedField {
	return NestedField{Type: p}
}

func (sanitizeColumnNameVisitor) Variant(v VariantType) NestedField {
	return NestedField{Type: v}
}
