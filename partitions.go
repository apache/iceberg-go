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
	"errors"
	"fmt"
	"iter"
	"net/url"
	"slices"
	"strings"

	"github.com/apache/iceberg-go/internal"
)

const (
	PartitionDataIDStart   = 1000
	InitialPartitionSpecID = 0
	unassignedFieldID      = 0
)

// UnpartitionedSpec is the default unpartitioned spec which can
// be used for comparisons or to just provide a convenience for referencing
// the same unpartitioned spec object.
var UnpartitionedSpec = &PartitionSpec{id: 0}

// specBinding tells the decoder whether the spec it reads is already bound to
// a schema, which decides how strictly source IDs are validated.
type specBinding bool

const (
	boundSpec   specBinding = true
	unboundSpec specBinding = false
)

// PartitionField represents how one partition value is derived from the
// source column by transformation.
type PartitionField struct {
	// SourceIDs contains the source column ids from the table's schema.
	// For single-argument transforms this will have exactly one element.
	// For multi-argument transforms this will have multiple elements.
	SourceIDs []int `json:"-"`
	// FieldID is the partition field id across all the table partition specs
	FieldID int `json:"field-id"`
	// Name is the name of the partition field itself
	Name string `json:"name"`
	// Transform is the transform used to produce the partition value
	Transform Transform `json:"transform"`

	// escapedName is a cached URL-escaped version of Name for performance
	// This is populated during initialization and not serialized
	escapedName string
}

// FirstSourceID returns the first source column id, or 0 when SourceIDs is
// empty. For single-argument transforms this is the only source column; for
// multi-argument transforms the other ids are only in SourceIDs.
func (p PartitionField) FirstSourceID() int {
	if len(p.SourceIDs) == 0 {
		return 0
	}

	return p.SourceIDs[0]
}

// HasMultipleSourcesForBuiltInTransform reports whether this field has
// multiple source IDs and uses a built-in transform. Unknown transforms may
// have multiple sources.
func (p PartitionField) HasMultipleSourcesForBuiltInTransform() bool {
	return hasMultipleSourcesForBuiltInTransform(p.Transform, p.SourceIDs)
}

// ProjectInclusive projects a predicate on the source column onto this field.
// It can return a compound expression, or nil when every partition must be kept.
func (p PartitionField) ProjectInclusive(pred BoundPredicate) (BooleanExpression, error) {
	// Only project a matching source with a supported number of arguments.
	if p.HasMultipleSourcesForBuiltInTransform() || !slices.Contains(p.SourceIDs, pred.Ref().Field().ID) {
		return nil, nil
	}

	switch t := p.Transform.(type) {
	case TruncateTransform:
		return t.projectInclusive(p.Name, pred)
	case *TruncateTransform:
		return t.projectInclusive(p.Name, pred)
	default:
		return p.Transform.Project(p.Name, pred)
	}
}

// EscapedName returns the URL-escaped version of the partition field name.
// initialize() pre-populates escapedName for specs built through a constructor.
func (p *PartitionField) EscapedName() string {
	if p.escapedName != "" {
		return p.escapedName
	}

	return url.QueryEscape(p.Name)
}

func validatePartitionFieldSourceCount(transform Transform, sourceIDs []int) error {
	if len(sourceIDs) == 0 {
		return fmt.Errorf("%w: partition field requires a source ID", ErrInvalidPartitionSpec)
	}
	if hasMultipleSourcesForBuiltInTransform(transform, sourceIDs) {
		return fmt.Errorf("%w: built-in partition transform %s requires exactly one source ID, got %d",
			ErrInvalidPartitionSpec, transform, len(sourceIDs))
	}

	return nil
}

func hasMultipleSourcesForBuiltInTransform(transform Transform, sourceIDs []int) bool {
	return len(sourceIDs) > 1 && isBuiltInPartitionTransform(transform)
}

func (p PartitionField) MarshalJSON() ([]byte, error) {
	if len(p.SourceIDs) == 1 && p.SourceIDs[0] == 0 {
		if _, isVoid := p.Transform.(VoidTransform); isVoid {
			return json.Marshal(struct {
				FieldID   int       `json:"field-id"`
				Name      string    `json:"name"`
				Transform Transform `json:"transform"`
			}{p.FieldID, p.Name, p.Transform})
		}
	}
	if len(p.SourceIDs) > 1 {
		return json.Marshal(struct {
			SourceIDs []int     `json:"source-ids"`
			FieldID   int       `json:"field-id"`
			Name      string    `json:"name"`
			Transform Transform `json:"transform"`
		}{p.SourceIDs, p.FieldID, p.Name, p.Transform})
	}

	return json.Marshal(struct {
		SourceID  int       `json:"source-id"`
		FieldID   int       `json:"field-id"`
		Name      string    `json:"name"`
		Transform Transform `json:"transform"`
	}{p.FirstSourceID(), p.FieldID, p.Name, p.Transform})
}

func (p PartitionField) Equals(other PartitionField) bool {
	return slices.Equal(p.SourceIDs, other.SourceIDs) &&
		p.FieldID == other.FieldID &&
		p.Name == other.Name &&
		p.Transform.Equals(other.Transform)
}

func (p *PartitionField) String() string {
	if len(p.SourceIDs) > 1 {
		return fmt.Sprintf("%d: %s: %s(%v)", p.FieldID, p.Name, p.Transform, p.SourceIDs)
	}

	return fmt.Sprintf("%d: %s: %s(%d)", p.FieldID, p.Name, p.Transform, p.FirstSourceID())
}

func (p *PartitionField) UnmarshalJSON(b []byte) error {
	return p.unmarshal(b, boundSpec)
}

func (p *PartitionField) unmarshal(b []byte, binding specBinding) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return fmt.Errorf("%w: failed to unmarshal partition field", err)
	}

	_, hasSourceID := raw["source-id"]
	_, hasSourceIDs := raw["source-ids"]
	if hasSourceID && hasSourceIDs {
		return fmt.Errorf("%w: partition field cannot contain both source-id and source-ids", ErrInvalidPartitionSpec)
	}

	transformJSON, hasTransform := raw["transform"]
	if !hasTransform || string(transformJSON) == "null" {
		return fmt.Errorf("%w: partition field requires a transform", ErrInvalidTransform)
	}

	var sourceID int
	if hasSourceID {
		if err := unmarshalJSONField(raw["source-id"], "source-id", &sourceID); err != nil {
			return err
		}
	}
	var sourceIDs []int
	if hasSourceIDs {
		if err := unmarshalJSONField(raw["source-ids"], "source-ids", &sourceIDs); err != nil {
			return err
		}
	}
	var transformString string
	if err := unmarshalJSONField(transformJSON, "transform", &transformString); err != nil {
		return err
	}

	var fieldID int
	if fieldIDJSON, ok := raw["field-id"]; ok {
		if err := unmarshalJSONField(fieldIDJSON, "field-id", &fieldID); err != nil {
			return err
		}
	}
	var name string
	if nameJSON, ok := raw["name"]; ok {
		if err := unmarshalJSONField(nameJSON, "name", &name); err != nil {
			return err
		}
	}

	next := PartitionField{
		FieldID: fieldID,
		Name:    name,
	}

	var err error
	if next.Transform, err = ParseTransform(transformString); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPartitionSpec, err)
	}
	if err := validateTransform(next.Transform); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPartitionSpec, err)
	}

	if hasSourceIDs && len(sourceIDs) == 0 {
		return fmt.Errorf("%w: partition source-ids cannot be empty", ErrInvalidPartitionSpec)
	}
	switch {
	case hasSourceIDs:
		next.SourceIDs = sourceIDs
	case hasSourceID:
		next.SourceIDs = []int{sourceID}
	default:
		if _, isVoid := next.Transform.(VoidTransform); !isVoid {
			return fmt.Errorf("%w: partition field requires source-id or source-ids", ErrInvalidPartitionSpec)
		}
		// Preserve compatibility with historical source-less void tombstones,
		// which carry no source column to validate.
		next.SourceIDs = []int{0}
	}
	// Unbound specs are new request payloads (create-table and add-spec), so
	// reject invalid built-in transform arity before they reach the server or
	// metadata builder. Bound specs may be historical metadata: keep reading
	// those fields so an old malformed spec does not make the whole table
	// unreadable.
	if binding == unboundSpec {
		if err := validatePartitionFieldSourceCount(next.Transform, next.SourceIDs); err != nil {
			return err
		}
	}
	if hasSourceID || hasSourceIDs {
		for _, sourceID := range next.SourceIDs {
			if err := validatePartitionSourceID(sourceID, binding); err != nil {
				return err
			}
		}
	}
	if next.Name == "" {
		return fmt.Errorf("%w: partition name cannot be empty", ErrInvalidPartitionSpec)
	}

	*p = next

	return nil
}

func unmarshalJSONField(data json.RawMessage, field string, value any) error {
	if err := json.Unmarshal(data, value); err != nil {
		if typeErr, ok := errors.AsType[*json.UnmarshalTypeError](err); ok {
			typeErr.Struct = ""
			typeErr.Field = field
		}

		return err
	}

	return nil
}

// PartitionSpec captures the transformation from table data to partition values
type PartitionSpec struct {
	// any change to a PartitionSpec will produce a new spec id
	id     int
	fields []PartitionField

	// this is populated by initialize after creation
	sourceIdToFields map[int][]PartitionField
}

// UnboundPartitionSpec decodes a partition spec whose source IDs have not yet
// been resolved against the schema that decides them, so unlike bound field IDs
// they need not be positive. Two wire forms arrive this way:
//
//   - A create-table request's spec, which carries the client's placeholder
//     source IDs rather than table field IDs. A client numbers those
//     placeholders however it likes: Spark numbers the columns of a new table
//     from zero, so partitioning by the first column arrives as source-id 0.
//   - An add-spec commit payload, whose source IDs are the current schema's
//     field IDs, except that a dropped partition field arrives as a void
//     transform over source-id 0. Applying the update binds the spec to the
//     table's current schema, which is what decides whether the rest resolve.
//
// A create-table spec's placeholders are field IDs of the schema the client
// sent with it, so BindToSchema resolves them only when given that same
// schema. Passing the schema the table ends up with instead binds against
// unrelated IDs, and a placeholder that collides with one of them binds
// silently to the wrong column. table.NewMetadata does the whole create-table
// flow, resolving the placeholders through the request schema by name and
// reassigning fresh IDs.
//
// Use PartitionSpec for specs read from table metadata, where source IDs are
// bound field IDs: positive, apart from the void tombstone a dropped field
// leaves behind. Catalog implementations should decode both the REST
// create-table request's spec and an add-spec commit payload into this type.
type UnboundPartitionSpec struct {
	PartitionSpec
}

func (u *UnboundPartitionSpec) UnmarshalJSON(b []byte) error {
	return u.unmarshal(b, unboundSpec)
}

// MarshalJSON validates an unbound spec before writing it as a new request
// payload. PartitionSpec JSON remains lenient so historical metadata can be
// read and serialized even when it contains an invalid built-in field.
func (u UnboundPartitionSpec) MarshalJSON() ([]byte, error) {
	for _, field := range u.fields {
		if err := validatePartitionFieldSourceCount(field.Transform, field.SourceIDs); err != nil {
			return nil, err
		}
	}

	return u.PartitionSpec.MarshalJSON()
}

type PartitionOption func(*PartitionSpec) error

// BindToSchema creates a new PartitionSpec by copying the fields from the
// existing spec verifying compatibility with the schema.
//
// If newSpecID is not nil, it will be used as the spec id for the new spec.
// Otherwise, the existing spec id will be used.
// If a field in the spec is incompatible with the schema, an error will be
// returned.
func (p *PartitionSpec) BindToSchema(schema *Schema, lastPartitionID *int, newSpecID *int) (PartitionSpec, error) {
	opts := make([]PartitionOption, 0)
	if newSpecID != nil {
		opts = append(opts, WithSpecID(*newSpecID))
	} else {
		opts = append(opts, WithSpecID(p.id))
	}

	for _, field := range p.Fields() {
		// A void field is also kept when its source column was dropped, as in
		// Java. v1 keeps a removed partition field as void with its old source ID.
		if len(field.SourceIDs) == 1 && (field.SourceIDs[0] == 0 || isSourceMissing(schema, field.SourceIDs[0])) {
			if _, isVoid := field.Transform.(VoidTransform); isVoid {
				opts = append(opts, func(spec *PartitionSpec) error {
					spec.fields = append(spec.fields, clonePartitionField(field))

					return nil
				})

				continue
			}
		}
		opts = append(opts, AddPartitionFieldBySourceIDs(field.SourceIDs, field.Name, field.Transform, schema, &field.FieldID))
	}

	// Replay, not authoring: the spec may come from another client, so it only
	// has to satisfy what every spec must. See validateReplayedFields.
	freshSpec, err := newPartitionSpec(validateReplayedFields, opts...)
	if err != nil {
		return PartitionSpec{}, err
	}
	if err = freshSpec.assignPartitionFieldIds(lastPartitionID); err != nil {
		return PartitionSpec{}, fmt.Errorf("%w: %w", ErrInvalidPartitionSpec, err)
	}

	return freshSpec, err
}

// isSourceMissing reports whether the schema has no column with the given ID.
func isSourceMissing(schema *Schema, sourceID int) bool {
	if schema == nil {
		return false
	}
	_, ok := schema.FindFieldByID(sourceID)

	return !ok
}

// NewPartitionSpecOpts assembles a brand new spec and validates it as authored,
// so it permits at most one time transform per source column.
// That rule is narrower than the replay rule, so anything it accepts still parses back.
func NewPartitionSpecOpts(opts ...PartitionOption) (PartitionSpec, error) {
	return newPartitionSpec(validateAuthoredFields, opts...)
}

// newPartitionSpec validates the assembled set rather than each field as it is
// added, so the outcome does not depend on the order of opts.
func newPartitionSpec(validate func([]PartitionField) error, opts ...PartitionOption) (PartitionSpec, error) {
	spec := PartitionSpec{
		id: 0,
	}
	for _, opt := range opts {
		if err := opt(&spec); err != nil {
			return PartitionSpec{}, fmt.Errorf("%w: %w", ErrInvalidPartitionSpec, err)
		}
	}
	if err := validate(spec.fields); err != nil {
		return PartitionSpec{}, err
	}
	spec.initialize()

	return spec, nil
}

func WithSpecID(id int) PartitionOption {
	return func(p *PartitionSpec) error {
		if id < 0 {
			return fmt.Errorf("spec id must be non-negative: %d", id)
		}
		p.id = id

		return nil
	}
}

func AddPartitionFieldByName(sourceName string, targetName string, transform Transform, schema *Schema, fieldID *int) PartitionOption {
	return func(p *PartitionSpec) error {
		if schema == nil {
			return errors.New("cannot add partition field with nil schema")
		}
		field, ok := schema.FindFieldByName(sourceName)

		if !ok {
			return fmt.Errorf("cannot find source column with name: %s in schema", sourceName)
		}
		err := p.addSpecFieldInternal(schema, targetName, []NestedField{field}, transform, fieldID)
		if err != nil {
			return err
		}

		return nil
	}
}

func AddPartitionFieldBySourceID(sourceID int, targetName string, transform Transform, schema *Schema, fieldID *int) PartitionOption {
	return AddPartitionFieldBySourceIDs([]int{sourceID}, targetName, transform, schema, fieldID)
}

// AddPartitionFieldBySourceIDs adds a partition field from one or more source
// columns. The source IDs are kept in the order provided for multi-argument
// transforms.
func AddPartitionFieldBySourceIDs(sourceIDs []int, targetName string, transform Transform, schema *Schema, fieldID *int) PartitionOption {
	sourceIDs = slices.Clone(sourceIDs)

	return func(p *PartitionSpec) error {
		if schema == nil {
			return errors.New("cannot add partition field with nil schema")
		}
		if len(sourceIDs) == 0 {
			return errors.New("cannot add partition field without source IDs")
		}

		fields := make([]NestedField, len(sourceIDs))
		for i, sourceID := range sourceIDs {
			field, ok := schema.FindFieldByID(sourceID)
			if !ok {
				return fmt.Errorf("cannot find source column with id: %d in schema", sourceID)
			}
			fields[i] = field
		}

		return p.addSpecFieldInternal(schema, targetName, fields, transform, fieldID)
	}
}

func (p *PartitionSpec) addSpecFieldInternal(schema *Schema, targetName string, sourceFields []NestedField, transform Transform, fieldID *int) error {
	if targetName == "" {
		return errors.New("cannot use empty partition name")
	}
	if len(sourceFields) == 0 {
		return errors.New("cannot add partition field without source IDs")
	}
	if isNilTransform(transform) {
		return fmt.Errorf("partition field %s has no transform", targetName)
	}
	if err := validateTransform(transform); err != nil {
		return err
	}
	builtIn := isBuiltInPartitionTransform(transform)
	if builtIn && len(sourceFields) > 1 {
		return fmt.Errorf("%w: transform %s requires a single source field", ErrInvalidArgument, transform)
	}
	isVoid := isVoidPartitionTransform(transform)
	var parents map[int]int
	if !isVoid {
		var err error
		parents, err = schema.lazyIDToParent()
		if err != nil {
			return err
		}
	}
	sourceIDs := make([]int, len(sourceFields))
	for i, field := range sourceFields {
		if _, ok := field.Type.(VariantType); ok {
			return fmt.Errorf("%w: cannot partition by %s source field: %s", ErrInvalidArgument, field.Type, field.Name)
		}
		if !isVoid {
			if _, ok := field.Type.(PrimitiveType); !ok {
				return fmt.Errorf("%w: cannot partition by non-primitive source field: %s", ErrInvalidArgument, field.Name)
			}
			for parentID, ok := parents[field.ID]; ok; parentID, ok = parents[parentID] {
				parent, found := schema.FindFieldByID(parentID)
				if !found {
					return fmt.Errorf("%w: cannot find parent field %d for %s", ErrInvalidArgument, parentID, field.Name)
				}
				if _, ok := parent.Type.(StructType); !ok {
					return fmt.Errorf("%w: partition source field %s cannot be nested in %s", ErrInvalidArgument, field.Name, parent.Name)
				}
			}
		}
		sourceIDs[i] = field.ID
	}
	// CanTransform describes a single input type. Multi-source transforms may
	// accept different types for their other inputs, so check the first only.
	if !isVoid {
		if err := ValidatePartitionTransformSourceType(transform, sourceFields[0].Type); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidArgument, err)
		}
	}
	for _, existingField := range p.fields {
		if existingField.Name == targetName {
			return errors.New("duplicate partition name: " + targetName)
		}
	}
	if err := validatePartitionNameAgainstSchema(schema, targetName, sourceIDs); err != nil {
		return err
	}
	var fieldIDValue int
	if fieldID == nil {
		fieldIDValue = unassignedFieldID
	} else {
		fieldIDValue = *fieldID
	}
	unboundField := PartitionField{
		SourceIDs: sourceIDs,
		FieldID:   fieldIDValue,
		Name:      targetName,
		Transform: transform,
	}
	p.fields = append(p.fields, unboundField)

	return nil
}

// A partition field named after a schema column must be sourced from that
// column. Without this, a spec bound to a schema its source IDs do not refer to
// resolves each field to whichever column happens to hold that ID and reports
// no error, so every partition field silently shifts.
func validatePartitionNameAgainstSchema(schema *Schema, targetName string, sourceIDs []int) error {
	collision, ok := schema.FindFieldByName(targetName)
	if !ok || slices.Contains(sourceIDs, collision.ID) {
		return nil
	}
	if len(sourceIDs) == 1 {
		return fmt.Errorf("partition name %s matches schema column with field ID %d, but the field is sourced from %d",
			targetName, collision.ID, sourceIDs[0])
	}

	return fmt.Errorf("partition name %s matches schema column with field ID %d, but the field is sourced from %v",
		targetName, collision.ID, sourceIDs)
}

func validateTransform(transform Transform) error {
	switch t := transform.(type) {
	case BucketTransform:
		return t.validateNumBuckets()
	case *BucketTransform:
		return t.validateNumBuckets()
	case TruncateTransform:
		return t.validateWidth()
	case *TruncateTransform:
		return t.validateWidth()
	case UnknownTransform:
		// The zero value is constructible from outside the package and would
		// serialize as "transform": "".
		if t.String() == "" {
			return fmt.Errorf("%w: unknown transform has no name", ErrInvalidTransform)
		}

		return nil
	default:
		return nil
	}
}

func (p *PartitionSpec) Len() int {
	return len(p.fields)
}

func (ps *PartitionSpec) assignPartitionFieldIds(lastAssignedFieldIDPtr *int) error {
	// This is set_field_ids from iceberg-rust
	// Already assigned partition ids. If we see one of these during iteration,
	// we skip it.
	assignedIds := make(map[int]struct{})
	for _, field := range ps.fields {
		if field.FieldID != unassignedFieldID {
			if _, exists := assignedIds[field.FieldID]; exists {
				return fmt.Errorf("duplicate field ID provided: %d", field.FieldID)
			}
			assignedIds[field.FieldID] = struct{}{}
		}
	}

	lastAssignedFieldID := ps.LastAssignedFieldID()
	if lastAssignedFieldIDPtr != nil {
		lastAssignedFieldID = *lastAssignedFieldIDPtr
	}
	for i := range ps.fields {
		if ps.fields[i].FieldID == unassignedFieldID {
			// Find the next available ID by incrementing from the last known good ID.
			lastAssignedFieldID++
			for {
				if _, exists := assignedIds[lastAssignedFieldID]; !exists {
					break // Found an unused ID.
				}
				lastAssignedFieldID++
			}

			// Assign the new ID and immediately record it as used.
			ps.fields[i].FieldID = lastAssignedFieldID
		} else {
			lastAssignedFieldID = max(lastAssignedFieldID, ps.fields[i].FieldID)
		}
	}

	return nil
}

// NewPartitionSpec creates a new PartitionSpec with the given fields.
//
// The fields are not verified against a schema, use NewPartitionSpecOpts if you have to ensure compatibility.
//
// The fields are not checked for redundancy either, so this accepts a spec that
// UnmarshalJSON would reject, meaning the result may not survive a metadata
// round trip. Use NewPartitionSpecOpts when the spec has to be readable back.
func NewPartitionSpec(fields ...PartitionField) PartitionSpec {
	return NewPartitionSpecID(InitialPartitionSpecID, fields...)
}

// NewPartitionSpecID creates a new PartitionSpec with the given fields and id.
//
// The fields are not verified against a schema, use NewPartitionSpecOpts if you have to ensure compatibility.
//
// The fields are not checked for redundancy either, so this accepts a spec that
// UnmarshalJSON would reject, meaning the result may not survive a metadata
// round trip. Use NewPartitionSpecOpts when the spec has to be readable back.
func NewPartitionSpecID(id int, fields ...PartitionField) PartitionSpec {
	fieldCopies := make([]PartitionField, len(fields))
	for i, field := range fields {
		fieldCopies[i] = clonePartitionField(field)
	}
	ret := PartitionSpec{id: id, fields: fieldCopies}
	ret.initialize()

	return ret
}

// Clone returns a deep copy of the partition spec, including mutable transform
// values and the source-ID lookup index.
func (ps *PartitionSpec) Clone() PartitionSpec {
	clone := PartitionSpec{id: ps.id, fields: make([]PartitionField, len(ps.fields))}
	for i, field := range ps.fields {
		clone.fields[i] = clonePartitionField(field)
	}
	clone.initialize()

	return clone
}

// CompatibleWith returns true if this partition spec is considered
// compatible with the passed in partition spec. This means that the two
// specs have equivalent field lists regardless of the spec id.
func (ps *PartitionSpec) CompatibleWith(other *PartitionSpec) bool {
	if ps == other {
		return true
	}

	if len(ps.fields) != len(other.fields) {
		return false
	}

	return slices.EqualFunc(ps.fields, other.fields, func(left, right PartitionField) bool {
		return slices.Equal(left.SourceIDs, right.SourceIDs) && left.Name == right.Name &&
			left.Transform.Equals(right.Transform)
	})
}

// Equals returns true iff the field lists are the same AND the spec id
// is the same between this partition spec and the provided one.
func (ps PartitionSpec) Equals(other PartitionSpec) bool {
	return ps.id == other.id && slices.EqualFunc(ps.fields, other.fields, func(a, b PartitionField) bool {
		return a.Equals(b)
	})
}

// Fields returns an iterator over the partition fields in this spec.
func (ps *PartitionSpec) Fields() iter.Seq2[int, PartitionField] {
	return func(yield func(int, PartitionField) bool) {
		for i, field := range ps.fields {
			if !yield(i, clonePartitionField(field)) {
				return
			}
		}
	}
}

func (ps PartitionSpec) MarshalJSON() ([]byte, error) {
	if ps.fields == nil {
		ps.fields = []PartitionField{}
	}

	return json.Marshal(struct {
		ID     int              `json:"spec-id"`
		Fields []PartitionField `json:"fields"`
	}{ps.id, ps.fields})
}

func (ps *PartitionSpec) UnmarshalJSON(b []byte) error {
	return ps.unmarshal(b, boundSpec)
}

func (ps *PartitionSpec) unmarshal(b []byte, binding specBinding) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return fmt.Errorf("%w: invalid partition spec JSON: %w", ErrInvalidPartitionSpec, err)
	}

	id := InitialPartitionSpecID
	if rawID, ok := raw["spec-id"]; ok {
		if bytes.Equal(bytes.TrimSpace(rawID), []byte("null")) {
			return fmt.Errorf("%w: partition spec spec-id cannot be null", ErrInvalidPartitionSpec)
		}
		if err := json.Unmarshal(rawID, &id); err != nil {
			return fmt.Errorf("%w: invalid partition spec ID: %w", ErrInvalidPartitionSpec, err)
		}
	}
	if id < 0 {
		return fmt.Errorf("%w: spec ID must be non-negative: %d", ErrInvalidPartitionSpec, id)
	}

	rawFields, ok := raw["fields"]
	if !ok || bytes.Equal(bytes.TrimSpace(rawFields), []byte("null")) {
		return fmt.Errorf("%w: partition spec is missing required fields", ErrInvalidPartitionSpec)
	}
	var rawFieldList []json.RawMessage
	if err := json.Unmarshal(rawFields, &rawFieldList); err != nil {
		return fmt.Errorf("%w: invalid partition spec fields: %w", ErrInvalidPartitionSpec, err)
	}

	fields := make([]PartitionField, len(rawFieldList))
	for i, rawField := range rawFieldList {
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(rawField, &keys); err != nil {
			return fmt.Errorf("%w: invalid partition field JSON: %w", ErrInvalidPartitionSpec, err)
		}
		if rawFieldID, ok := keys["field-id"]; ok {
			var fieldID *int
			if err := json.Unmarshal(rawFieldID, &fieldID); err != nil {
				return fmt.Errorf("%w: invalid partition field ID: %w", ErrInvalidPartitionSpec, err)
			}
			if fieldID == nil {
				return fmt.Errorf("%w: partition field ID cannot be null", ErrInvalidPartitionSpec)
			}
		}
		if err := fields[i].unmarshal(rawField, binding); err != nil {
			return fmt.Errorf("%w: invalid partition field: %w", ErrInvalidPartitionSpec, err)
		}
	}
	if err := validateReplayedFields(fields); err != nil {
		return err
	}

	decoded := PartitionSpec{id: id, fields: fields}
	if err := decoded.assignPartitionFieldIds(nil); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPartitionSpec, err)
	}
	decoded.initialize()
	*ps = decoded

	return nil
}

// Source IDs are schema field IDs, and therefore positive, once a spec is bound
// to a schema. Unbound specs carry client placeholders that start at zero.
func validatePartitionSourceID(sourceID int, binding specBinding) error {
	if binding == boundSpec && sourceID <= 0 {
		return fmt.Errorf("%w: partition source ID must be positive: %d", ErrInvalidPartitionSpec, sourceID)
	}
	if sourceID < 0 {
		return fmt.Errorf("%w: partition source ID must be non-negative: %d", ErrInvalidPartitionSpec, sourceID)
	}

	return nil
}

// validateReplayedFields checks a spec that already exists, from metadata JSON
// or BindToSchema; "partition-specs" retains every old spec.
func validateReplayedFields(fields []PartitionField) error {
	return validatePartitionFields(fields, Transform.Equals)
}

// validateAuthoredFields checks a spec this process is building from scratch.
// Refusing to author a bad spec is cheap; refusing to read one costs the table,
// so only this side gets the one-time-transform-per-source rule.
func validateAuthoredFields(fields []PartitionField) error {
	return validatePartitionFields(fields, transformsRedundant)
}

// validatePartitionFields is the single definition of a well-formed field set;
// its two callers differ only in which transform pairs count as redundant.
func validatePartitionFields(fields []PartitionField, redundant func(a, b Transform) bool) error {
	names := make(map[string]struct{}, len(fields))
	// Keyed by source IDs only, with transforms compared by the redundant
	// predicate rather than by name, so a transform whose String() is not
	// injective cannot make two distinct transforms collide.
	bySource := make(map[string][]PartitionField, len(fields))
	for _, field := range fields {
		if _, ok := names[field.Name]; ok {
			return fmt.Errorf("%w: duplicate partition name: %s", ErrInvalidPartitionSpec, field.Name)
		}
		names[field.Name] = struct{}{}
		// Reject a nil transform before the redundancy comparison below calls
		// Equals on it. The option constructors accept any Transform and
		// validateTransform's default branch passes nil through, so this is the
		// first place a nil would be dereferenced.
		if field.Transform == nil {
			return fmt.Errorf("%w: partition field %s has no transform", ErrInvalidPartitionSpec, field.Name)
		}
		if _, isVoid := field.Transform.(VoidTransform); isVoid {
			continue
		}

		key := fmt.Sprint(field.SourceIDs)
		for _, existing := range bySource[key] {
			if redundant(existing.Transform, field.Transform) {
				return fmt.Errorf("%w: redundant partition field for source IDs %v: %s (%s) conflicts with %s (%s)",
					ErrInvalidPartitionSpec, field.SourceIDs, field.Name, field.Transform, existing.Name, existing.Transform)
			}
		}
		bySource[key] = append(bySource[key], field)
	}

	return nil
}

// transformsRedundant widens Transform.Equals to collide any two time
// transforms regardless of granularity: time partitions nest, so day(ts) prunes
// nothing hour(ts) has not already pruned.
func transformsRedundant(a, b Transform) bool {
	if a.Equals(b) {
		return true
	}
	_, aTime := a.(TimeTransform)
	_, bTime := b.(TimeTransform)

	return aTime && bTime
}

func (ps *PartitionSpec) initialize() {
	ps.sourceIdToFields = make(map[int][]PartitionField)

	for i := range ps.fields {
		ps.fields[i].escapedName = url.QueryEscape(ps.fields[i].Name)
		ps.sourceIdToFields[ps.fields[i].FirstSourceID()] = append(ps.sourceIdToFields[ps.fields[i].FirstSourceID()], ps.fields[i])
	}
}

func (ps *PartitionSpec) ID() int        { return ps.id }
func (ps *PartitionSpec) NumFields() int { return len(ps.fields) }
func (ps *PartitionSpec) Field(i int) PartitionField {
	return clonePartitionField(ps.fields[i])
}

func (ps PartitionSpec) IsUnpartitioned() bool {
	if len(ps.fields) == 0 {
		return true
	}

	for _, f := range ps.fields {
		switch transform := f.Transform.(type) {
		case VoidTransform:
		case *VoidTransform:
			if transform == nil {
				return false
			}
		default:
			return false
		}
	}

	return true
}

func (ps *PartitionSpec) FieldsBySourceID(fieldID int) []PartitionField {
	fields := ps.sourceIdToFields[fieldID]
	if fields == nil {
		return nil
	}

	clones := make([]PartitionField, len(fields))
	for i, field := range fields {
		clones[i] = clonePartitionField(field)
	}

	return clones
}

func clonePartitionField(field PartitionField) PartitionField {
	field.SourceIDs = slices.Clone(field.SourceIDs)
	switch transform := field.Transform.(type) {
	case *BucketTransform:
		if transform != nil {
			cloned := *transform
			field.Transform = &cloned
		}
	case *TruncateTransform:
		if transform != nil {
			cloned := *transform
			field.Transform = &cloned
		}
	}

	return field
}

func (ps PartitionSpec) String() string {
	var b strings.Builder
	b.WriteByte('[')
	for i, f := range ps.fields {
		if i == 0 {
			b.WriteString("\n")
		}
		b.WriteString("\t")
		b.WriteString(f.String())
		b.WriteString("\n")
	}
	b.WriteByte(']')

	return b.String()
}

func (ps *PartitionSpec) LastAssignedFieldID() int {
	if len(ps.fields) == 0 {
		return PartitionDataIDStart - 1
	}

	id := ps.fields[0].FieldID
	for _, f := range ps.fields[1:] {
		if f.FieldID > id {
			id = f.FieldID
		}
	}

	if id == unassignedFieldID {
		// If no fields have been assigned an ID, return the default starting ID.
		return PartitionDataIDStart - 1
	}

	return id
}

type resolvedPartitionField struct {
	field      PartitionField
	resultType Type
}

func (ps *PartitionSpec) resolvedPartitionFields(schema *Schema) []resolvedPartitionField {
	fields := make([]resolvedPartitionField, 0, len(ps.fields))
	for _, field := range ps.fields {
		sourceType := Type(UnknownType{})
		if sourceField, ok := schema.FindFieldByID(field.FirstSourceID()); ok {
			sourceType = sourceField.Type
		}

		fields = append(fields, resolvedPartitionField{
			field:      field,
			resultType: field.Transform.ResultType(sourceType),
		})
	}

	return fields
}

// PartitionType produces a struct of the partition spec.
//
// The partition fields should be optional:
//   - All partition transforms are required to produce null if the input value
//     is null. This can happen when the source column is optional.
//   - Partition fields may be added later, in which case not all files would
//     have the result field and it may be null.
//
// There is a case where we can guarantee that a partition field in the first
// and only partition spec that uses a required source column will never be
// null, but it doesn't seem worth tracking this case.
//
// If a source column is missing, UnknownType is passed to the transform. This
// retains the field's position and lets transforms with fixed result types,
// such as bucket, continue to resolve their result type.
func (ps *PartitionSpec) PartitionType(schema *Schema) StructType {
	nestedFields := make([]NestedField, len(ps.fields))
	for i, field := range ps.fields {
		sourceType := Type(UnknownType{})
		if typ, ok := schema.FindTypeByID(field.FirstSourceID()); ok {
			sourceType = typ
		}

		nestedFields[i] = NestedField{
			ID:       field.FieldID,
			Name:     field.Name,
			Type:     field.Transform.ResultType(sourceType),
			Required: false,
		}
	}

	return newStructType(nestedFields)
}

// PartitionToPath produces a proper partition path from the data and schema by
// converting the values to human readable strings and properly escaping.
//
// The path will be in the form of `name1=value1/name2=value2/...`.
//
// This does not apply the transforms to the data, it is assumed the provided data
// has already been transformed appropriately.
func (ps *PartitionSpec) PartitionToPath(data StructLike, sc *Schema) string {
	resolvedFields := ps.resolvedPartitionFields(sc)

	if len(resolvedFields) == 0 {
		return ""
	}

	// Use strings.Builder for efficient string concatenation
	// Estimate capacity: escaped_name + "=" + escaped_value + "/" per field
	var sb strings.Builder
	estimatedSize := 0
	for i := range resolvedFields {
		estimatedSize += len(resolvedFields[i].field.EscapedName()) + 20 // name + "=" + avg value + "/"
	}
	sb.Grow(estimatedSize)

	for i := range resolvedFields {
		if i > 0 {
			sb.WriteByte('/')
		}

		// Use pre-escaped field name (now guaranteed to be initialized)
		sb.WriteString(resolvedFields[i].field.EscapedName())
		sb.WriteByte('=')

		// Only escape the value (which changes per row)
		valueStr := resolvedFields[i].field.Transform.ToHumanString(resolvedFields[i].resultType, data.Get(i))
		internal.AppendQueryEscaped(&sb, valueStr)
	}

	return sb.String()
}

// GeneratePartitionFieldName returns default partition field name based on field transform type
//
// The default names are aligned with other client implementations
// https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/BaseUpdatePartitionSpec.java#L518-L563
func GeneratePartitionFieldName(schema *Schema, field PartitionField) (string, error) {
	if len(field.Name) > 0 {
		return field.Name, nil
	}

	sourceName, exists := schema.FindColumnName(field.FirstSourceID())
	if !exists {
		return "", fmt.Errorf("could not find field with id %d", field.FirstSourceID())
	}

	transform := field.Transform
	switch t := transform.(type) {
	case UnknownTransform:
		// A generated name would embed the transform's brackets, e.g.
		// "id_custom_transform[42]". Make the caller supply one.
		return "", fmt.Errorf("%w: partition field using unknown transform %s must be given an explicit name",
			ErrInvalidTransform, t)
	case IdentityTransform:
		return sourceName, nil
	case VoidTransform:
		return sourceName + "_null", nil
	case BucketTransform:
		return fmt.Sprintf("%s_bucket_%d", sourceName, t.NumBuckets), nil
	case TruncateTransform:
		return fmt.Sprintf("%s_trunc_%d", sourceName, t.Width), nil
	default:
		return sourceName + "_" + t.String(), nil
	}
}
