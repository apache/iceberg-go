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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/config"
	"github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table/dv"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"github.com/geoarrow/geoarrow-go"
	"golang.org/x/sync/errgroup"
)

// constants to look for as Keys in Arrow field metadata
const (
	ArrowFieldDocKey = "doc"
	// Arrow schemas that are generated from the Parquet library will utilize
	// this key to identify the field id of the source Parquet field.
	// We use this when converting to Iceberg to provide field IDs
	ArrowParquetFieldIDKey = "PARQUET:field_id"

	defaultBinPackLookback = 20
)

// ArrowSchemaVisitor is an interface that can be implemented and used to
// call VisitArrowSchema for iterating
type ArrowSchemaVisitor[T any] interface {
	Schema(*arrow.Schema, T) T
	Struct(*arrow.StructType, []T) T
	Field(arrow.Field, T) T
	List(arrow.ListLikeType, T) T
	Map(mt *arrow.MapType, keyResult T, valueResult T) T
	Primitive(arrow.DataType) T
}

func VisitArrowSchema[T any](sc *arrow.Schema, visitor ArrowSchemaVisitor[T]) (res T, err error) {
	if sc == nil {
		err = fmt.Errorf("%w: cannot visit nil arrow schema", iceberg.ErrInvalidArgument)

		return res, err
	}

	defer internal.RecoverError(&err)

	return visitor.Schema(sc, visitArrowStruct(arrow.StructOf(sc.Fields()...), visitor)), err
}

func visitArrowField[T any](f arrow.Field, visitor ArrowSchemaVisitor[T]) T {
	switch typ := f.Type.(type) {
	case *arrow.StructType:
		return visitArrowStruct(typ, visitor)
	case *arrow.MapType:
		return visitArrowMap(typ, visitor)
	case arrow.ListLikeType:
		return visitArrowList(typ, visitor)
	default:
		return visitor.Primitive(typ)
	}
}

func visitArrowStruct[T any](dt *arrow.StructType, visitor ArrowSchemaVisitor[T]) T {
	type (
		beforeField interface {
			BeforeField(arrow.Field)
		}
		afterField interface {
			AfterField(arrow.Field)
		}
	)

	results := make([]T, dt.NumFields())
	bf, _ := visitor.(beforeField)
	af, _ := visitor.(afterField)

	for i, f := range dt.Fields() {
		if bf != nil {
			bf.BeforeField(f)
		}

		res := visitArrowField(f, visitor)

		if af != nil {
			af.AfterField(f)
		}

		results[i] = visitor.Field(f, res)
	}

	return visitor.Struct(dt, results)
}

func visitArrowMap[T any](dt *arrow.MapType, visitor ArrowSchemaVisitor[T]) T {
	type (
		beforeMapKey interface {
			BeforeMapKey(arrow.Field)
		}
		beforeMapValue interface {
			BeforeMapValue(arrow.Field)
		}
		afterMapKey interface {
			AfterMapKey(arrow.Field)
		}
		afterMapValue interface {
			AfterMapValue(arrow.Field)
		}
	)

	key, val := dt.KeyField(), dt.ItemField()

	if bmk, ok := visitor.(beforeMapKey); ok {
		bmk.BeforeMapKey(key)
	}

	keyResult := visitArrowField(key, visitor)

	if amk, ok := visitor.(afterMapKey); ok {
		amk.AfterMapKey(key)
	}

	if bmv, ok := visitor.(beforeMapValue); ok {
		bmv.BeforeMapValue(val)
	}

	valueResult := visitArrowField(val, visitor)

	if amv, ok := visitor.(afterMapValue); ok {
		amv.AfterMapValue(val)
	}

	return visitor.Map(dt, keyResult, valueResult)
}

func visitArrowList[T any](dt arrow.ListLikeType, visitor ArrowSchemaVisitor[T]) T {
	type (
		beforeListElem interface {
			BeforeListElement(arrow.Field)
		}
		afterListElem interface {
			AfterListElement(arrow.Field)
		}
	)

	elemField := dt.ElemField()

	if bl, ok := visitor.(beforeListElem); ok {
		bl.BeforeListElement(elemField)
	}

	res := visitArrowField(elemField, visitor)

	if al, ok := visitor.(afterListElem); ok {
		al.AfterListElement(elemField)
	}

	return visitor.List(dt, res)
}

func getFieldID(f arrow.Field) *int {
	if !f.HasMetadata() {
		return nil
	}

	fieldIDStr, ok := f.Metadata.GetValue(ArrowParquetFieldIDKey)
	if !ok {
		return nil
	}

	id, err := strconv.Atoi(fieldIDStr)
	if err != nil {
		return nil
	}

	if id > 0 {
		return &id
	}

	return nil
}

type hasIDs struct{}

func (hasIDs) Schema(sc *arrow.Schema, result bool) bool {
	return result
}

func (hasIDs) Struct(st *arrow.StructType, results []bool) bool {
	return !slices.Contains(results, false)
}

func (hasIDs) Field(f arrow.Field, result bool) bool {
	return getFieldID(f) != nil
}

func (hasIDs) List(dt arrow.ListLikeType, elem bool) bool {
	elemField := dt.ElemField()

	return elem && getFieldID(elemField) != nil
}

func (hasIDs) Map(m *arrow.MapType, key, val bool) bool {
	return key && val &&
		getFieldID(m.KeyField()) != nil && getFieldID(m.ItemField()) != nil
}

func (hasIDs) Primitive(arrow.DataType) bool { return true }

type convertToIceberg struct {
	downcastTimestamp bool
	// tableSchema and tableProperties provide table context that Arrow schema
	// metadata does not carry. They are used to recover things like projjson:<property>
	//  CRS references from embedded PROJJSON metadata.
	tableSchema     *iceberg.Schema
	tableProperties iceberg.Properties

	fieldID func(arrow.Field) int
	// fields tracks the current Arrow traversal path. The top field's ID is used
	// to match GeoArrow PROJJSON metadata back to the corresponding table field.
	fields []arrow.Field
}

func (convertToIceberg) Schema(_ *arrow.Schema, result iceberg.NestedField) iceberg.NestedField {
	return result
}

func (convertToIceberg) Struct(_ *arrow.StructType, results []iceberg.NestedField) iceberg.NestedField {
	return iceberg.NestedField{
		Type: iceberg.NewStructType(results...),
	}
}

func (c convertToIceberg) Field(field arrow.Field, result iceberg.NestedField) iceberg.NestedField {
	result.ID = c.fieldID(field)
	if field.HasMetadata() {
		if doc, ok := field.Metadata.GetValue(ArrowFieldDocKey); ok {
			result.Doc = doc
		}
	}

	result.Required = !field.Nullable
	result.Name = field.Name

	return result
}

func (c convertToIceberg) List(dt arrow.ListLikeType, elemResult iceberg.NestedField) iceberg.NestedField {
	elemField := dt.ElemField()
	elemID := c.fieldID(elemField)

	return iceberg.NestedField{
		Type: iceberg.NewListType(elemID, elemResult.Type, !elemField.Nullable),
	}
}

func (c convertToIceberg) Map(m *arrow.MapType, keyResult, valueResult iceberg.NestedField) iceberg.NestedField {
	keyField, valField := m.KeyField(), m.ItemField()
	keyID, valID := c.fieldID(keyField), c.fieldID(valField)

	return iceberg.NestedField{
		Type: iceberg.NewMapType(keyID, keyResult.Type, valID, valueResult.Type, !valField.Nullable),
	}
}

func (c *convertToIceberg) pushField(field arrow.Field) {
	c.fields = append(c.fields, field)
}

func (c *convertToIceberg) popField() {
	c.fields = c.fields[:len(c.fields)-1]
}

func (c *convertToIceberg) BeforeField(field arrow.Field) {
	c.pushField(field)
}

func (c *convertToIceberg) AfterField(arrow.Field) {
	c.popField()
}

func (c *convertToIceberg) BeforeListElement(field arrow.Field) {
	c.pushField(field)
}

func (c *convertToIceberg) AfterListElement(arrow.Field) {
	c.popField()
}

func (c *convertToIceberg) BeforeMapKey(field arrow.Field) {
	c.pushField(field)
}

func (c *convertToIceberg) AfterMapKey(arrow.Field) {
	c.popField()
}

func (c *convertToIceberg) BeforeMapValue(field arrow.Field) {
	c.pushField(field)
}

func (c *convertToIceberg) AfterMapValue(arrow.Field) {
	c.popField()
}

func (c convertToIceberg) currentFieldID() (int, bool) {
	if len(c.fields) == 0 {
		return 0, false
	}

	id := getFieldID(c.fields[len(c.fields)-1])
	if id == nil {
		return 0, false
	}

	return *id, true
}

func (c convertToIceberg) Primitive(dt arrow.DataType) (result iceberg.NestedField) {
	switch dt := dt.(type) {
	case *arrow.DictionaryType:
		if _, ok := dt.ValueType.(arrow.NestedType); ok {
			panic(fmt.Errorf("%w: unsupported arrow type for conversion - %s", iceberg.ErrInvalidSchema, dt))
		}

		return c.Primitive(dt.ValueType)
	case *arrow.RunEndEncodedType:
		if _, ok := dt.Encoded().(arrow.NestedType); ok {
			panic(fmt.Errorf("%w: unsupported arrow type for conversion - %s", iceberg.ErrInvalidSchema, dt))
		}

		return c.Primitive(dt.Encoded())
	case *arrow.BooleanType:
		result.Type = iceberg.PrimitiveTypes.Bool
	case *arrow.NullType:
		result.Type = iceberg.PrimitiveTypes.Unknown
	case *arrow.Uint8Type, *arrow.Uint16Type, *arrow.Uint32Type,
		*arrow.Int8Type, *arrow.Int16Type, *arrow.Int32Type:
		result.Type = iceberg.PrimitiveTypes.Int32
	case *arrow.Uint64Type, *arrow.Int64Type:
		result.Type = iceberg.PrimitiveTypes.Int64
	case *arrow.Float16Type, *arrow.Float32Type:
		result.Type = iceberg.PrimitiveTypes.Float32
	case *arrow.Float64Type:
		result.Type = iceberg.PrimitiveTypes.Float64
	case *arrow.Decimal32Type, *arrow.Decimal64Type, *arrow.Decimal128Type:
		dec := dt.(arrow.DecimalType)
		result.Type = iceberg.MustDecimalTypeOf(int(dec.GetPrecision()), int(dec.GetScale()))
	case *arrow.StringType, *arrow.LargeStringType:
		result.Type = iceberg.PrimitiveTypes.String
	case *arrow.BinaryType, *arrow.LargeBinaryType:
		result.Type = iceberg.PrimitiveTypes.Binary
	case *arrow.Date32Type:
		result.Type = iceberg.PrimitiveTypes.Date
	case *arrow.Time64Type:
		if dt.Unit == arrow.Microsecond {
			result.Type = iceberg.PrimitiveTypes.Time
		} else {
			panic(fmt.Errorf("%w: unsupported arrow type for conversion - %s", iceberg.ErrInvalidSchema, dt))
		}
	case *arrow.TimestampType:
		if dt.Unit == arrow.Nanosecond {
			if !c.downcastTimestamp {
				switch {
				case tblutils.IsUTCAlias(dt.TimeZone):
					result.Type = iceberg.PrimitiveTypes.TimestampTzNs
				case dt.TimeZone == "":
					result.Type = iceberg.PrimitiveTypes.TimestampNs
				default:
					panic(fmt.Errorf("%w: unsupported arrow type for conversion - %s", iceberg.ErrInvalidSchema, dt))
				}

				return result
			}
			slog.Warn("downcasting nanosecond timestamp to microsecond, precision loss may occur")
		}

		if tblutils.IsUTCAlias(dt.TimeZone) {
			result.Type = iceberg.PrimitiveTypes.TimestampTz
		} else if dt.TimeZone == "" {
			result.Type = iceberg.PrimitiveTypes.Timestamp
		} else {
			panic(fmt.Errorf("%w: unsupported arrow type for conversion - %s", iceberg.ErrInvalidSchema, dt))
		}
	case *arrow.FixedSizeBinaryType:
		result.Type = iceberg.MustFixedTypeOf(dt.ByteWidth)
	case arrow.ExtensionType:
		switch dt.ExtensionName() {
		case "arrow.uuid":
			result.Type = iceberg.PrimitiveTypes.UUID
		case extensions.VariantExtensionName, extensions.LegacyVariantExtensionName:
			result.Type = iceberg.VariantType{}
		case "geoarrow.wkb":
			wkb, ok := dt.(*geoarrow.WKBType)
			if !ok {
				panic(fmt.Errorf("%w: unsupported arrow type for conversion - %s", iceberg.ErrInvalidSchema, dt))
			}

			iceType, err := c.geoArrowMetadataToIcebergType(wkb.Metadata())
			if err != nil {
				panic(fmt.Errorf("%w: converting geoarrow metadata: %w", iceberg.ErrInvalidSchema, err))
			}
			result.Type = iceType
		default:
			panic(fmt.Errorf("%w: unsupported arrow type for conversion - %s", iceberg.ErrInvalidSchema, dt))
		}
	default:
		panic(fmt.Errorf("%w: unsupported arrow type for conversion - %s", iceberg.ErrInvalidSchema, dt))
	}

	return result
}

func ArrowTypeToIceberg(dt arrow.DataType, downcastNsTimestamp bool) (iceberg.Type, error) {
	sc := arrow.NewSchema([]arrow.Field{{
		Type:     dt,
		Metadata: arrow.NewMetadata([]string{ArrowParquetFieldIDKey}, []string{"1"}),
	}}, nil)

	out, err := VisitArrowSchema(sc, &convertToIceberg{
		downcastTimestamp: downcastNsTimestamp,
		fieldID: func(field arrow.Field) int {
			if id := getFieldID(field); id != nil {
				return *id
			}

			panic(fmt.Errorf("%w: cannot convert %s to Iceberg field, missing field_id",
				iceberg.ErrInvalidSchema, field))
		},
	})
	if err != nil {
		return nil, err
	}

	return out.Type.(iceberg.StructType).Field(0).Type, nil
}

func ArrowSchemaToIceberg(sc *arrow.Schema, downcastNsTimestamp bool, nameMapping iceberg.NameMapping) (*iceberg.Schema, error) {
	return ArrowSchemaToIcebergWithOptions(sc, ArrowToIcebergOptions{
		DowncastNsTimestamp: downcastNsTimestamp,
		NameMapping:         nameMapping,
	})
}

// ArrowToIcebergOptions controls conversion from an Arrow schema to an Iceberg schema.
type ArrowToIcebergOptions struct {
	DowncastNsTimestamp bool
	NameMapping         iceberg.NameMapping
	TableSchema         *iceberg.Schema
	TableProperties     iceberg.Properties
}

// ArrowSchemaToIcebergWithOptions converts an Arrow schema to an Iceberg schema.
// Options carry conversion inputs that are not encoded in the Arrow schema
// itself, such as table metadata needed for exact CRS recovery.
// When TableSchema and TableProperties are provided, GeoArrow PROJJSON metadata
// can be matched back to the table schema's projjson:<property> CRS references.
func ArrowSchemaToIcebergWithOptions(sc *arrow.Schema, opts ArrowToIcebergOptions) (*iceberg.Schema, error) {
	hasIDs, _ := VisitArrowSchema(sc, hasIDs{})

	switch {
	case hasIDs:
		out, err := VisitArrowSchema(sc, &convertToIceberg{
			downcastTimestamp: opts.DowncastNsTimestamp,
			tableSchema:       opts.TableSchema,
			tableProperties:   opts.TableProperties,
			fieldID: func(field arrow.Field) int {
				if id := getFieldID(field); id != nil {
					return *id
				}

				panic(fmt.Errorf("%w: cannot convert %s to Iceberg field, missing field_id",
					iceberg.ErrInvalidSchema, field))
			},
		})
		if err != nil {
			return nil, err
		}

		return iceberg.NewSchema(0, out.Type.(iceberg.StructType).Fields()...), nil
	case opts.NameMapping != nil:
		schemaWithoutIDs, err := arrowToSchemaWithoutIDs(sc, opts.DowncastNsTimestamp)
		if err != nil {
			return nil, err
		}

		return iceberg.ApplyNameMapping(schemaWithoutIDs, opts.NameMapping)
	default:
		return nil, fmt.Errorf("%w: arrow schema does not have field-ids and no name mapping provided",
			iceberg.ErrInvalidSchema)
	}
}

// dataFileSchemaToIceberg converts the Arrow schema of a data or delete file
// that is being read. A file that has a field ID at any depth is resolved by
// ID only: its fields without an ID, its lists without an element ID and its
// maps without a key or value ID are absent, and the name mapping is not used.
// For a file with no field IDs, the name mapping is used and unmapped fields
// (including their children) are absent.
//
// ArrowSchemaToIcebergWithOptions keeps rejecting such a schema, because
// dropping a field is only correct for a file that is read, not for data that
// is written.
func dataFileSchemaToIceberg(sc *arrow.Schema, opts ArrowToIcebergOptions) (*iceberg.Schema, error) {
	if tblutils.HasAnyFieldID(sc) {
		sc = tblutils.DropFieldsWithoutIDs(sc)
		opts.NameMapping = nil
	} else if opts.NameMapping != nil {
		// An explicitly empty mapping also resolves no ID-less columns.
		sc = tblutils.DropUnmappedFields(sc, opts.NameMapping)
	}

	return ArrowSchemaToIcebergWithOptions(sc, opts)
}

func ArrowSchemaToIcebergWithFreshIDs(sc *arrow.Schema, downcastNsTimestamp bool) (*iceberg.Schema, error) {
	schemaWithoutIDs, err := arrowToSchemaWithoutIDs(sc, downcastNsTimestamp)
	if err != nil {
		return nil, err
	}

	return iceberg.AssignFreshSchemaIDs(schemaWithoutIDs, nil)
}

func arrowToSchemaWithoutIDs(sc *arrow.Schema, downcastNsTimestamp bool) (*iceberg.Schema, error) {
	withoutIDs, err := VisitArrowSchema(sc, &convertToIceberg{
		downcastTimestamp: downcastNsTimestamp,
		fieldID:           func(_ arrow.Field) int { return -1 },
	})
	if err != nil {
		return nil, err
	}

	schemaWithoutIDs := iceberg.NewSchema(0, withoutIDs.Type.(iceberg.StructType).Fields()...)

	return schemaWithoutIDs, nil
}

type convertToSmallTypes struct{}

func (convertToSmallTypes) Schema(_ *arrow.Schema, structResult arrow.Field) arrow.Field {
	return structResult
}

func (convertToSmallTypes) Struct(_ *arrow.StructType, results []arrow.Field) arrow.Field {
	return arrow.Field{Type: arrow.StructOf(results...)}
}

func (convertToSmallTypes) Field(field arrow.Field, fieldResult arrow.Field) arrow.Field {
	field.Type = fieldResult.Type

	return field
}

func (convertToSmallTypes) List(_ arrow.ListLikeType, elemResult arrow.Field) arrow.Field {
	return arrow.Field{Type: arrow.ListOfField(elemResult)}
}

func (convertToSmallTypes) Map(_ *arrow.MapType, keyResult, valueResult arrow.Field) arrow.Field {
	return arrow.Field{
		Type: arrow.MapOfWithMetadata(keyResult.Type, keyResult.Metadata,
			valueResult.Type, valueResult.Metadata),
	}
}

func (convertToSmallTypes) Primitive(dt arrow.DataType) arrow.Field {
	switch dt.ID() {
	case arrow.LARGE_STRING:
		dt = arrow.BinaryTypes.String
	case arrow.LARGE_BINARY:
		dt = arrow.BinaryTypes.Binary
	}

	return arrow.Field{Type: dt}
}

func ensureSmallArrowTypes(dt arrow.DataType) (arrow.DataType, error) {
	top, err := VisitArrowSchema(arrow.NewSchema([]arrow.Field{{Type: dt}}, nil), convertToSmallTypes{})
	if err != nil {
		return nil, err
	}

	return top.Type.(*arrow.StructType).Field(0).Type, nil
}

type convertToArrow struct {
	metadata           map[string]string
	includeFieldIDs    bool
	useLargeTypes      bool
	useNarrowDecimals  bool
	tableProperties    iceberg.Properties
	dictionaryFieldIDs set[int]
}

func (c convertToArrow) Schema(_ *iceberg.Schema, result arrow.Field) arrow.Field {
	result.Metadata = arrow.MetadataFrom(c.metadata)

	return result
}

func (c convertToArrow) Struct(_ iceberg.StructType, results []arrow.Field) arrow.Field {
	return arrow.Field{Type: arrow.StructOf(results...)}
}

func (c convertToArrow) Field(field iceberg.NestedField, result arrow.Field) arrow.Field {
	meta := map[string]string{}
	if len(field.Doc) > 0 {
		meta[ArrowFieldDocKey] = field.Doc
	}

	if c.includeFieldIDs {
		meta[ArrowParquetFieldIDKey] = strconv.Itoa(field.ID)
	}

	if len(meta) > 0 {
		result.Metadata = arrow.MetadataFrom(meta)
	}

	result.Name, result.Nullable = field.Name, !field.Required
	if _, ok := c.dictionaryFieldIDs[field.ID]; ok {
		result.Type = dictionaryArrowType(field.Type)
	}

	return result
}

// dictionaryArrowType requires t to be an Iceberg string or binary type.
func dictionaryArrowType(t iceberg.Type) *arrow.DictionaryType {
	valueType := arrow.BinaryTypes.String
	if _, ok := t.(iceberg.BinaryType); ok {
		valueType = arrow.BinaryTypes.Binary
	}

	return &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: valueType}
}

func (c convertToArrow) List(list iceberg.ListType, elemResult arrow.Field) arrow.Field {
	elemField := c.Field(list.ElementField(), elemResult)
	if c.useLargeTypes {
		return arrow.Field{Type: arrow.LargeListOfField(elemField)}
	}

	return arrow.Field{Type: arrow.ListOfField(elemField)}
}

func (c convertToArrow) Map(m iceberg.MapType, keyResult, valResult arrow.Field) arrow.Field {
	keyField := c.Field(m.KeyField(), keyResult)
	valField := c.Field(m.ValueField(), valResult)

	return arrow.Field{Type: arrow.MapOfFields(keyField, valField)}
}

func (c convertToArrow) Primitive(iceberg.PrimitiveType) arrow.Field { panic("shouldn't be called") }

func (c convertToArrow) Variant(iceberg.VariantType) arrow.Field { panic("shouldn't be called") }

func (c convertToArrow) VisitFixed(f iceberg.FixedType) arrow.Field {
	return arrow.Field{Type: &arrow.FixedSizeBinaryType{ByteWidth: f.Len()}}
}

func (c convertToArrow) VisitDecimal(d iceberg.DecimalType) arrow.Field {
	p, s := int32(d.Precision()), int32(d.Scale())
	if c.useNarrowDecimals {
		if p <= 9 {
			return arrow.Field{Type: &arrow.Decimal32Type{Precision: p, Scale: s}}
		}
		if p <= 18 {
			return arrow.Field{Type: &arrow.Decimal64Type{Precision: p, Scale: s}}
		}
	}

	return arrow.Field{Type: &arrow.Decimal128Type{Precision: p, Scale: s}}
}

func (c convertToArrow) VisitBoolean() arrow.Field {
	return arrow.Field{Type: arrow.FixedWidthTypes.Boolean}
}

func (c convertToArrow) VisitInt32() arrow.Field {
	return arrow.Field{Type: arrow.PrimitiveTypes.Int32}
}

func (c convertToArrow) VisitInt64() arrow.Field {
	return arrow.Field{Type: arrow.PrimitiveTypes.Int64}
}

func (c convertToArrow) VisitFloat32() arrow.Field {
	return arrow.Field{Type: arrow.PrimitiveTypes.Float32}
}

func (c convertToArrow) VisitFloat64() arrow.Field {
	return arrow.Field{Type: arrow.PrimitiveTypes.Float64}
}

func (c convertToArrow) VisitDate() arrow.Field {
	return arrow.Field{Type: arrow.FixedWidthTypes.Date32}
}

func (c convertToArrow) VisitTime() arrow.Field {
	return arrow.Field{Type: arrow.FixedWidthTypes.Time64us}
}

func (c convertToArrow) VisitTimestampTz() arrow.Field {
	return arrow.Field{Type: arrow.FixedWidthTypes.Timestamp_us}
}

func (c convertToArrow) VisitTimestamp() arrow.Field {
	return arrow.Field{Type: &arrow.TimestampType{Unit: arrow.Microsecond}}
}

func (c convertToArrow) VisitTimestampNs() arrow.Field {
	return arrow.Field{Type: &arrow.TimestampType{Unit: arrow.Nanosecond}}
}

func (c convertToArrow) VisitTimestampNsTz() arrow.Field {
	return arrow.Field{Type: arrow.FixedWidthTypes.Timestamp_ns}
}

func (c convertToArrow) VisitString() arrow.Field {
	if c.useLargeTypes {
		return arrow.Field{Type: arrow.BinaryTypes.LargeString}
	}

	return arrow.Field{Type: arrow.BinaryTypes.String}
}

func (c convertToArrow) VisitBinary() arrow.Field {
	if c.useLargeTypes {
		return arrow.Field{Type: arrow.BinaryTypes.LargeBinary}
	}

	return arrow.Field{Type: arrow.BinaryTypes.Binary}
}

func (c convertToArrow) VisitUUID() arrow.Field {
	return arrow.Field{Type: extensions.NewUUIDType()}
}

func (c convertToArrow) VisitUnknown() arrow.Field {
	return arrow.Field{Type: arrow.Null}
}

func (c convertToArrow) VisitVariant() arrow.Field {
	if c.useLargeTypes {
		vt, _ := extensions.NewVariantType(arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.LargeBinary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.LargeBinary, Nullable: false},
		))

		return arrow.Field{Type: vt}
	}

	return arrow.Field{Type: extensions.NewDefaultVariantType()}
}

func (c convertToArrow) VisitGeometry(g iceberg.GeometryType) arrow.Field {
	meta, err := icebergCRSToGeoArrowMetadata(g.CRS(), c.tableProperties)
	if err != nil {
		// Panic to thread the error through iceberg.Visit's recover, matching the
		// convention used by the other visitor methods.
		panic(err)
	}

	if c.useLargeTypes {
		return arrow.Field{Type: geoarrow.NewWKBType(geoarrow.WKBWithLargeBinaryStorage(), geoarrow.WKBWithMetadata(meta))}
	}

	return arrow.Field{Type: geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage(), geoarrow.WKBWithMetadata(meta))}
}

func (c convertToArrow) VisitGeography(g iceberg.GeographyType) arrow.Field {
	meta, err := icebergCRSToGeoArrowMetadata(g.CRS(), c.tableProperties)
	if err != nil {
		// Panic to thread the error through iceberg.Visit's recover, matching the
		// convention used by the other visitor methods.
		panic(err)
	}

	// Always write an edge algorithm so iceberg-go-authored Arrow metadata can
	// distinguish Geography from Geometry on round trip. Arrow-only reads from
	// clients that omit edges for geography are lossy.
	meta.Edges = geoarrow.EdgeInterpolation(g.Algorithm())

	if c.useLargeTypes {
		return arrow.Field{Type: geoarrow.NewWKBType(geoarrow.WKBWithLargeBinaryStorage(), geoarrow.WKBWithMetadata(meta))}
	}

	return arrow.Field{Type: geoarrow.NewWKBType(geoarrow.WKBWithBinaryStorage(), geoarrow.WKBWithMetadata(meta))}
}

var _ iceberg.SchemaVisitorPerPrimitiveType[arrow.Field] = convertToArrow{}

// ArrowSchemaOptions controls conversion from an Iceberg schema or type to Arrow.
type ArrowSchemaOptions struct {
	Metadata          map[string]string
	IncludeFieldIDs   bool
	UseLargeTypes     bool
	UseNarrowDecimals bool
	TableProperties   iceberg.Properties

	dictionaryFieldIDs set[int]
}

// SchemaToArrowSchema converts an Iceberg schema to an Arrow schema. If the metadata parameter
// is non-nil, it will be included as the top-level metadata in the schema. If includeFieldIDs
// is true, then each field of the schema will contain a metadata key PARQUET:field_id set to
// the field id from the iceberg schema.
func SchemaToArrowSchema(sc *iceberg.Schema, metadata map[string]string, includeFieldIDs, useLargeTypes bool) (*arrow.Schema, error) {
	return SchemaToArrowSchemaWithOptions(sc, ArrowSchemaOptions{
		Metadata:        metadata,
		IncludeFieldIDs: includeFieldIDs,
		UseLargeTypes:   useLargeTypes,
	})
}

// SchemaToArrowSchemaWithOptions converts an Iceberg schema to an Arrow schema.
// TableProperties are used to resolve references like projjson:<property> CRS which point to
// metadata in the table properties.
func SchemaToArrowSchemaWithOptions(sc *iceberg.Schema, opts ArrowSchemaOptions) (*arrow.Schema, error) {
	top, err := iceberg.Visit(sc, convertToArrow{
		metadata:           opts.Metadata,
		includeFieldIDs:    opts.IncludeFieldIDs,
		useLargeTypes:      opts.UseLargeTypes,
		useNarrowDecimals:  opts.UseNarrowDecimals,
		tableProperties:    opts.TableProperties,
		dictionaryFieldIDs: opts.dictionaryFieldIDs,
	})
	if err != nil {
		return nil, err
	}

	return arrow.NewSchema(top.Type.(*arrow.StructType).Fields(), &top.Metadata), nil
}

// TypeToArrowType converts a given iceberg type, into the equivalent Arrow data type.
// For dealing with nested fields (List, Struct, Map) if includeFieldIDs is true, then
// the child fields will contain a metadata key PARQUET:field_id set to the field id.
func TypeToArrowType(t iceberg.Type, includeFieldIDs bool, useLargeTypes bool) (arrow.DataType, error) {
	return TypeToArrowTypeWithOptions(t, ArrowSchemaOptions{
		IncludeFieldIDs: includeFieldIDs,
		UseLargeTypes:   useLargeTypes,
	})
}

// TypeToArrowTypeWithOptions converts a given Iceberg type into the equivalent Arrow data type.
// Options control representation details and provide table properties used to
// resolve metadata references such as CRS projjson:<property> which are stored as table properties.
func TypeToArrowTypeWithOptions(t iceberg.Type, opts ArrowSchemaOptions) (arrow.DataType, error) {
	top, err := iceberg.Visit(iceberg.NewSchema(0, iceberg.NestedField{Type: t}),
		convertToArrow{
			includeFieldIDs:    opts.IncludeFieldIDs,
			useLargeTypes:      opts.UseLargeTypes,
			useNarrowDecimals:  opts.UseNarrowDecimals,
			tableProperties:    opts.TableProperties,
			dictionaryFieldIDs: opts.dictionaryFieldIDs,
		})
	if err != nil {
		return nil, err
	}

	return top.Type.(*arrow.StructType).Field(0).Type, nil
}

type arrowAccessor struct {
	fileSchema *iceberg.Schema
}

func (a arrowAccessor) SchemaPartner(partner arrow.Array) arrow.Array {
	return partner
}

func (a arrowAccessor) FieldPartner(partnerStruct arrow.Array, fieldID int, _ string) arrow.Array {
	if partnerStruct == nil {
		return nil
	}

	field, ok := a.fileSchema.FindFieldByID(fieldID)
	if !ok {
		return nil
	}

	if st, ok := partnerStruct.(*array.Struct); ok {
		if idx, ok := st.DataType().(*arrow.StructType).FieldIdx(field.Name); ok {
			return st.Field(idx)
		}
	}

	panic(fmt.Errorf("cannot find %s in expected partner_struct type %s",
		field.Name, partnerStruct.DataType()))
}

func (a arrowAccessor) ListElementPartner(partnerList arrow.Array) arrow.Array {
	if l, ok := partnerList.(array.ListLike); ok {
		return l.ListValues()
	}

	return nil
}

func (a arrowAccessor) MapKeyPartner(partnerMap arrow.Array) arrow.Array {
	if m, ok := partnerMap.(*array.Map); ok {
		return m.Keys()
	}

	return nil
}

func (a arrowAccessor) MapValuePartner(partnerMap arrow.Array) arrow.Array {
	if m, ok := partnerMap.(*array.Map); ok {
		return m.Items()
	}

	return nil
}

func retOrPanic[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}

	return v
}

// numericDefault converts v to T, accepting the typed iceberg form, the
// float64 that encoding/json produces when deserializing into any, the int64
// that a numeric date, time or timestamp default decodes to, or the
// json.Number that a decoder configured with UseNumber() produces.
func numericDefault[T ~int32 | ~int64 | ~float32 | ~float64](v any) T {
	switch val := v.(type) {
	case T:
		return val
	case float64:
		return T(val)
	case int64:
		return T(val)
	case json.Number:
		f, err := val.Float64()
		if err != nil {
			panic(fmt.Errorf("unsupported json.Number %q for numeric iceberg type: %w", val, err))
		}

		return T(f)
	}
	panic(fmt.Errorf("unsupported write-default value type %T for numeric iceberg type", v))
}

// defaultToScalar converts an Iceberg default value to an Arrow scalar.
func defaultToScalar(v any, t iceberg.Type, dt arrow.DataType) scalar.Scalar {
	// Metadata JSON holds date, time and timestamp defaults as ISO-8601
	// strings, the spec's single-value form. Older iceberg-go versions wrote
	// numbers, which the cases below still accept.
	if s, ok := v.(string); ok {
		switch t.(type) {
		case iceberg.DateType, iceberg.TimeType, iceberg.TimestampType, iceberg.TimestampTzType,
			iceberg.TimestampNsType, iceberg.TimestampTzNsType:
			lit, err := iceberg.NewLiteral(s).To(t)
			if err != nil {
				panic(fmt.Errorf("default (iceberg type %s): cannot parse string %q: %w", t, s, err))
			}
			v = lit.Any()
		}
	}

	switch typ := t.(type) {
	case iceberg.Float32Type:
		s, err := scalar.MakeScalarParam(numericDefault[float32](v), dt)
		if err != nil {
			panic(fmt.Errorf("write-default float32 (iceberg type %s, value %v %T): %w", t, v, v, err))
		}

		return s
	case iceberg.DateType:
		return scalar.NewDate32Scalar(arrow.Date32(numericDefault[iceberg.Date](v)))
	case iceberg.TimeType:
		return scalar.NewTime64Scalar(arrow.Time64(numericDefault[iceberg.Time](v)), dt)
	case iceberg.TimestampType, iceberg.TimestampTzType:
		return scalar.NewTimestampScalar(arrow.Timestamp(numericDefault[iceberg.Timestamp](v)), dt)
	case iceberg.TimestampNsType, iceberg.TimestampTzNsType:
		return scalar.NewTimestampScalar(arrow.Timestamp(numericDefault[iceberg.TimestampNano](v)), dt)
	case iceberg.UUIDType:
		switch val := v.(type) {
		case uuid.UUID:
			s, err := scalar.MakeScalarParam(val[:], &arrow.FixedSizeBinaryType{ByteWidth: 16})
			if err != nil {
				panic(fmt.Errorf("write-default uuid (value %v): %w", val, err))
			}

			return s
		case string:
			u, err := uuid.Parse(val)
			if err != nil {
				panic(fmt.Errorf("write-default uuid: cannot parse string %q: %w", val, err))
			}
			s, err := scalar.MakeScalarParam(u[:], &arrow.FixedSizeBinaryType{ByteWidth: 16})
			if err != nil {
				panic(fmt.Errorf("write-default uuid (value %v): %w", val, err))
			}

			return s
		}
		panic(fmt.Errorf("write-default uuid: unsupported value type %T (%v)", v, v))
	case iceberg.DecimalType:
		var val128 decimal128.Num
		switch val := v.(type) {
		case iceberg.Decimal:
			val128 = val.Val
		case string:
			n, err := decimal128.FromString(val, int32(typ.Precision()), int32(typ.Scale()))
			if err != nil {
				panic(fmt.Errorf("write-default decimal(p=%d, s=%d): cannot parse string %q: %w", typ.Precision(), typ.Scale(), val, err))
			}
			val128 = n
		default:
			panic(fmt.Errorf("write-default decimal: unsupported value type %T (%v)", v, v))
		}
		switch dt.(type) {
		case *arrow.Decimal32Type:
			return scalar.NewDecimal32Scalar(decimal.Decimal32(int64(val128.LowBits())), dt)
		case *arrow.Decimal64Type:
			return scalar.NewDecimal64Scalar(decimal.Decimal64(int64(val128.LowBits())), dt)
		default:
			return scalar.NewDecimal128Scalar(val128, dt)
		}
	case iceberg.BinaryType, iceberg.FixedType:
		switch val := v.(type) {
		case []byte:
			s, err := scalar.MakeScalarParam(val, dt)
			if err != nil {
				panic(fmt.Errorf("write-default binary/fixed (iceberg type %s, value %v): %w", t, val, err))
			}

			return s
		case string:
			fixedLen := -1
			if fixed, ok := t.(iceberg.FixedType); ok {
				fixedLen = fixed.Len()
			}
			b, err := internal.DecodeDefaultBytes(val, fixedLen)
			if err != nil {
				panic(fmt.Errorf("write-default binary/fixed (iceberg type %s): cannot decode string %q: %w", t, val, err))
			}
			s, err := scalar.MakeScalarParam(b, dt)
			if err != nil {
				panic(fmt.Errorf("write-default binary/fixed (iceberg type %s, value %v): %w", t, b, err))
			}

			return s
		}
		panic(fmt.Errorf("write-default binary/fixed: unsupported value type %T (%v)", v, v))
	// Float64, Bool, and String cast normally.
	// Int32 and Int64 arrive as float64 from JSON and are handled by MakeScalarParam.
	default:
		s, err := scalar.MakeScalarParam(v, dt)
		if err != nil {
			panic(fmt.Errorf("write-default (iceberg type %s, value %v %T): %w", t, v, v, err))
		}

		return s
	}
}

// defaultToArray creates an Arrow array of length n filled with the given default value v.
func defaultToArray(v any, t iceberg.Type, dt arrow.DataType, n int, alloc memory.Allocator) arrow.Array {
	if dictType, ok := dt.(*arrow.DictionaryType); ok {
		plain := defaultToArray(v, t, dictType.ValueType, n, alloc)
		defer plain.Release()

		// defaultToArray has no context parameter, so the context only carries alloc.
		return retOrPanic(compute.DictionaryEncodeArray(compute.WithAllocator(context.Background(), alloc),
			compute.DictionaryEncodeOptions{}, plain))
	}

	sc := defaultToScalar(v, t, dt)
	out, err := scalar.MakeArrayFromScalar(sc, n, alloc)
	if err != nil {
		panic(fmt.Errorf("write-default (iceberg type %s, value %v %T): failed to create array: %w", t, v, v, err))
	}
	if _, ok := dt.(*extensions.UUIDType); ok {
		defer out.Release()

		data := array.NewData(dt, out.Len(), out.Data().Buffers(), nil, out.NullN(), 0)
		defer data.Release()

		return array.MakeFromData(data)
	}

	return out
}

type arrowProjectionVisitor struct {
	ctx                  context.Context
	fileSchema           *iceberg.Schema
	tableProperties      iceberg.Properties
	formatVersion        int
	includeFieldIDs      bool
	downcastNsTimestamp  bool
	useLargeTypes        bool
	useNarrowDecimals    bool
	useWriteDefault      bool
	allowMissingRequired bool
	dictionaryFieldIDs   set[int]
	// partitionConstants maps a field ID to the value of an identity partition
	// on it, for the data file being read. A field the file does not store is
	// filled from here first, per the spec's column projection rule 1.
	partitionConstants map[int]any
}

func (a *arrowProjectionVisitor) typeToArrowType(t iceberg.Type) arrow.DataType {
	return retOrPanic(TypeToArrowTypeWithOptions(t, ArrowSchemaOptions{
		IncludeFieldIDs:    a.includeFieldIDs,
		UseLargeTypes:      a.useLargeTypes,
		UseNarrowDecimals:  a.useNarrowDecimals,
		TableProperties:    a.tableProperties,
		dictionaryFieldIDs: a.dictionaryFieldIDs,
	}))
}

func (a *arrowProjectionVisitor) castIfNeeded(field iceberg.NestedField, vals arrow.Array) arrow.Array {
	fileField, ok := a.fileSchema.FindFieldByID(field.ID)
	if !ok {
		panic(fmt.Errorf("could not find field id %d in schema", field.ID))
	}

	typ, ok := fileField.Type.(iceberg.PrimitiveType)
	if !ok {
		vals.Retain()

		return vals
	}

	if _, ok := a.dictionaryFieldIDs[field.ID]; ok {
		if !field.Type.Equals(typ) {
			retOrPanic(iceberg.PromoteType(fileField.Type, field.Type))
		}

		return a.toDictionary(vals, dictionaryArrowType(field.Type))
	}

	if !field.Type.Equals(typ) {
		if !canDowncastTimestampPrecision(fileField.Type, field.Type, a.downcastNsTimestamp) {
			var targetType arrow.DataType
			if a.formatVersion >= 3 && canPromoteDateToTimestamp(fileField.Type, field.Type) {
				targetType = a.typeToArrowType(field.Type)
			} else {
				promoted := retOrPanic(iceberg.PromoteType(fileField.Type, field.Type))
				targetType = a.typeToArrowType(promoted)
			}
			if !a.useLargeTypes {
				targetType = retOrPanic(ensureSmallArrowTypes(targetType))
			}

			return retOrPanic(compute.CastArray(a.ctx, vals,
				compute.SafeCastOptions(targetType)))
		}
	}

	targetType := a.typeToArrowType(field.Type)
	if !arrow.TypeEqual(targetType, vals.DataType()) {
		if out, ok := a.rewrapExtension(targetType, vals); ok {
			return out
		}

		switch field.Type.(type) {
		case iceberg.TimestampType:
			tt, tgtok := targetType.(*arrow.TimestampType)
			vt, valok := vals.DataType().(*arrow.TimestampType)

			if tgtok && valok && tt.TimeZone == "" && vt.TimeZone == "" && tt.Unit == arrow.Microsecond {
				if vt.Unit == arrow.Nanosecond && a.downcastNsTimestamp {
					return floorTimestampNanosecondsToMicroseconds(
						compute.GetAllocator(a.ctx), vals.(*array.Timestamp), tt)
				} else if vt.Unit == arrow.Second || vt.Unit == arrow.Millisecond {
					return retOrPanic(compute.CastArray(a.ctx, vals, compute.SafeCastOptions(tt)))
				}
			}

			panic(fmt.Errorf("unsupported schema projection from %s to %s",
				vals.DataType(), targetType))
		case iceberg.TimestampTzType:
			tt, tgtok := targetType.(*arrow.TimestampType)
			vt, valok := vals.DataType().(*arrow.TimestampType)

			if tgtok && valok && tt.TimeZone == "UTC" &&
				tblutils.IsUTCAlias(vt.TimeZone) && tt.Unit == arrow.Microsecond {
				if vt.Unit == arrow.Nanosecond && a.downcastNsTimestamp {
					return floorTimestampNanosecondsToMicroseconds(
						compute.GetAllocator(a.ctx), vals.(*array.Timestamp), tt)
				} else if vt.Unit != arrow.Nanosecond {
					return retOrPanic(compute.CastArray(a.ctx, vals, compute.SafeCastOptions(tt)))
				}
			}

			panic(fmt.Errorf("unsupported schema projection from %s to %s",
				vals.DataType(), targetType))
		default:
			return retOrPanic(compute.CastArray(a.ctx, vals,
				compute.SafeCastOptions(targetType)))
		}
	}
	vals.Retain()

	return vals
}

// rewrapExtension re-wraps vals in targetType when both are extension types
// with the same extension name but differing extension parameters, returning
// false when the types are not such a pair. Arrow's compute layer has no
// extension-to-extension cast kernel, and the values are already in the
// extension's storage encoding, so only the storage array is cast and that only
// when the storage types differ. This is safe only because a shared extension
// name implies the storage payload is interpretation-compatible: parameters may
// differ, the encoded values do not.
func (a *arrowProjectionVisitor) rewrapExtension(targetType arrow.DataType, vals arrow.Array) (arrow.Array, bool) {
	tgtExt, ok := targetType.(arrow.ExtensionType)
	if !ok {
		return nil, false
	}

	srcExt, ok := vals.DataType().(arrow.ExtensionType)
	if !ok || srcExt.ExtensionName() != tgtExt.ExtensionName() {
		return nil, false
	}

	if arrow.TypeEqual(srcExt.StorageType(), tgtExt.StorageType()) {
		return array.NewExtensionArrayWithStorage(tgtExt,
			vals.(array.ExtensionArray).Storage()), true
	}

	storage := retOrPanic(compute.CastArray(a.ctx,
		vals.(array.ExtensionArray).Storage(),
		compute.SafeCastOptions(tgtExt.StorageType())))
	defer storage.Release()

	return array.NewExtensionArrayWithStorage(tgtExt, storage), true
}

// Parquet dictionary reads can return plain arrays when the stored Arrow
// schema gives the column a large type.
func (a *arrowProjectionVisitor) toDictionary(vals arrow.Array, target *arrow.DictionaryType) arrow.Array {
	if arrow.TypeEqual(vals.DataType(), target) {
		vals.Retain()

		return vals
	}

	if !arrow.TypeEqual(vals.DataType(), target.ValueType) {
		plain := retOrPanic(compute.CastArray(a.ctx, vals, compute.SafeCastOptions(target.ValueType)))
		defer plain.Release()
		vals = plain
	}

	return retOrPanic(compute.DictionaryEncodeArray(a.ctx, compute.DictionaryEncodeOptions{}, vals))
}

func canDowncastTimestampPrecision(fileType, readType iceberg.Type, enabled bool) bool {
	if !enabled {
		return false
	}

	switch fileType.(type) {
	case iceberg.TimestampNsType:
		_, ok := readType.(iceberg.TimestampType)

		return ok
	case iceberg.TimestampTzNsType:
		_, ok := readType.(iceberg.TimestampTzType)

		return ok
	default:
		return false
	}
}

func canPromoteDateToTimestamp(fileType, readType iceberg.Type) bool {
	if _, ok := fileType.(iceberg.DateType); !ok {
		return false
	}

	switch readType.(type) {
	case iceberg.TimestampType, iceberg.TimestampNsType:
		return true
	default:
		return false
	}
}

func floorTimestampNanosecondsToMicroseconds(
	mem memory.Allocator,
	vals *array.Timestamp,
	targetType *arrow.TimestampType,
) arrow.Array {
	bldr := array.NewTimestampBuilder(mem, targetType)
	defer bldr.Release()

	for i := range vals.Len() {
		if vals.IsNull(i) {
			bldr.AppendNull()

			continue
		}

		bldr.Append(arrow.Timestamp(internal.FloorDiv(int64(vals.Value(i)), int64(1_000))))
	}

	return bldr.NewArray()
}

func (a *arrowProjectionVisitor) constructField(field iceberg.NestedField, arrowType arrow.DataType) arrow.Field {
	metadata := map[string]string{}
	if field.Doc != "" {
		metadata[ArrowFieldDocKey] = field.Doc
	}

	if a.includeFieldIDs {
		metadata[ArrowParquetFieldIDKey] = strconv.Itoa(field.ID)
	}

	return arrow.Field{
		Name:     field.Name,
		Type:     arrowType,
		Nullable: !field.Required,
		Metadata: arrow.MetadataFrom(metadata),
	}
}

func (a *arrowProjectionVisitor) Schema(_ *iceberg.Schema, _ arrow.Array, result arrow.Array) arrow.Array {
	return result
}

func ownsChildResult(arr arrow.Array) bool {
	if arr == nil {
		return false
	}

	_, nested := arr.DataType().(arrow.NestedType)

	return nested
}

func (a *arrowProjectionVisitor) Struct(st iceberg.StructType, structArr arrow.Array, fieldResults []arrow.Array) arrow.Array {
	if structArr == nil {
		return nil
	}

	fieldArrs := make([]arrow.Array, st.NumFields())
	fields := make([]arrow.Field, st.NumFields())
	for i, field := range st.Fields() {
		arr := fieldResults[i]
		if arr != nil {
			if ownsChildResult(arr) {
				defer arr.Release()
			}

			arr = a.castIfNeeded(field, arr)
			defer arr.Release()
			fieldArrs[i] = arr
			fields[i] = a.constructField(field, arr.DataType())
		} else {
			dt := a.typeToArrowType(field.Type)
			if _, ok := a.dictionaryFieldIDs[field.ID]; ok {
				dt = dictionaryArrowType(field.Type)
			}
			alloc := compute.GetAllocator(a.ctx)

			constant, hasConstant := a.partitionConstants[field.ID]
			switch {
			case hasConstant && constant != nil:
				arr = defaultToArray(constant, field.Type, dt, structArr.Len(), alloc)
			case hasConstant && (!field.Required || a.allowMissingRequired):
				arr = array.MakeArrayOfNull(alloc, dt, structArr.Len())
			case field.WriteDefault != nil && a.useWriteDefault:
				arr = defaultToArray(field.WriteDefault, field.Type, dt, structArr.Len(), alloc)
			case field.InitialDefault != nil && !a.useWriteDefault:
				arr = defaultToArray(field.InitialDefault, field.Type, dt, structArr.Len(), alloc)
			case !field.Required || a.allowMissingRequired:
				arr = array.MakeArrayOfNull(alloc, dt, structArr.Len())
			default:
				panic(fmt.Errorf("%w: required field is missing and has no default value: %s",
					iceberg.ErrInvalidSchema, field))
			}

			defer arr.Release()
			fieldArrs[i] = arr
			fields[i] = a.constructField(field, arr.DataType())
		}
	}

	var nullBitmap *memory.Buffer
	if structArr.NullN() > 0 {
		if structArr.Data().Offset() > 0 {
			// the children already accounted for any offset because we used the `Field` method
			// on the struct array in the FieldPartner accessor. So we just need to adjust the
			// bitmap to account for the offset.
			nullBitmap = memory.NewResizableBuffer(compute.GetAllocator(a.ctx))
			defer nullBitmap.Release()
			nullBitmap.Resize(int(bitutil.BytesForBits(int64(structArr.Len()))))

			bitutil.CopyBitmap(structArr.NullBitmapBytes(), structArr.Data().Offset(), structArr.Len(),
				nullBitmap.Bytes(), 0)

		} else {
			nullBitmap = structArr.Data().Buffers()[0]
		}
	}

	if len(fieldArrs) == 0 {
		// A mapped struct may have no mapped physical children. Preserve its
		// length and validity: a nested initial-default depends on whether the
		// parent was present, even if none of its old children were resolved.
		// The convenience constructor cannot infer a length from zero children.
		data := array.NewData(arrow.StructOf(), structArr.Len(),
			[]*memory.Buffer{nullBitmap}, nil, structArr.NullN(), 0)
		defer data.Release()

		return array.NewStructData(data)
	}

	return retOrPanic(array.NewStructArrayWithFieldsAndNulls(fieldArrs, fields,
		nullBitmap, structArr.NullN(), 0))
}

func (a *arrowProjectionVisitor) Field(_ iceberg.NestedField, _ arrow.Array, fieldArr arrow.Array) arrow.Array {
	return fieldArr
}

func (a *arrowProjectionVisitor) List(listType iceberg.ListType, listArr arrow.Array, valArr arrow.Array) arrow.Array {
	if ownsChildResult(valArr) {
		defer valArr.Release()
	}

	arr, ok := listArr.(array.ListLike)
	if !ok || valArr == nil {
		return nil
	}

	valArr = a.castIfNeeded(listType.ElementField(), valArr)
	defer valArr.Release()

	var outType arrow.ListLikeType
	elemField := a.constructField(listType.ElementField(), valArr.DataType())
	switch arr.DataType().ID() {
	case arrow.LIST:
		outType = arrow.ListOfField(elemField)
	case arrow.LARGE_LIST:
		outType = arrow.LargeListOfField(elemField)
	case arrow.LIST_VIEW:
		outType = arrow.ListViewOfField(elemField)
	case arrow.LARGE_LIST_VIEW:
		outType = arrow.LargeListViewOfField(elemField)
	}

	data := array.NewData(outType, arr.Len(), arr.Data().Buffers(),
		[]arrow.ArrayData{valArr.Data()}, arr.NullN(), arr.Data().Offset())
	defer data.Release()

	out := array.MakeFromData(data)

	// The Parquet reader may return large_list offsets even when the schema
	// returned alongside the records (built with useLargeTypes) asks for small
	// list, or vice versa; coerce the offset width to match so the writer does
	// not reject the batch. A plain relabel would misread int64 offsets as int32.
	switch out.DataType().ID() {
	case arrow.LIST, arrow.LARGE_LIST:
		var want arrow.DataType = arrow.ListOfField(elemField)
		if a.useLargeTypes {
			want = arrow.LargeListOfField(elemField)
		}
		if !arrow.TypeEqual(out.DataType(), want) {
			defer out.Release()

			return retOrPanic(compute.CastArray(a.ctx, out, compute.SafeCastOptions(want)))
		}
	}

	return out
}

func (a *arrowProjectionVisitor) Map(m iceberg.MapType, mapArray, keyResult, valResult arrow.Array) arrow.Array {
	if ownsChildResult(keyResult) {
		defer keyResult.Release()
	}

	if ownsChildResult(valResult) {
		defer valResult.Release()
	}

	if keyResult == nil || valResult == nil {
		return nil
	}

	arr, ok := mapArray.(*array.Map)
	if !ok {
		return nil
	}

	keys := a.castIfNeeded(m.KeyField(), keyResult)
	defer keys.Release()
	vals := a.castIfNeeded(m.ValueField(), valResult)
	defer vals.Release()

	keyField := a.constructField(m.KeyField(), keys.DataType())
	valField := a.constructField(m.ValueField(), vals.DataType())

	mapType := arrow.MapOfFields(keyField, valField)
	childData := array.NewData(mapType.Elem(), arr.Data().Children()[0].Len(), []*memory.Buffer{nil},
		[]arrow.ArrayData{keys.Data(), vals.Data()}, 0, 0)
	defer childData.Release()
	newData := array.NewData(mapType, arr.Len(), arr.Data().Buffers(),
		[]arrow.ArrayData{childData}, arr.NullN(), arr.Offset())
	defer newData.Release()

	return array.NewMapData(newData)
}

func (a *arrowProjectionVisitor) Primitive(_ iceberg.PrimitiveType, arr arrow.Array) arrow.Array {
	return arr
}

// Variant reassembles a shredded variant back into the unshredded layout so the
// projected schema matches; without it the scanner fails to assemble the table.
func (a *arrowProjectionVisitor) Variant(_ iceberg.VariantType, arr arrow.Array) arrow.Array {
	if arr == nil {
		return arr
	}
	varr, ok := arr.(*extensions.VariantArray)
	if !ok || !varr.IsShredded() {
		return arr
	}
	// UnshredVariant returns a caller-owned array whose ref is balanced by
	// castIfNeeded's Retain/Release. This holds only because VariantType is not
	// an arrow.NestedType; if it were, ownsChildResult would report true and the
	// parent Struct/List/Map would Release and double-free.
	// The checked-allocator leak tests guard this invariant.
	out, err := extensions.UnshredVariant(varr, compute.GetAllocator(a.ctx))
	if err != nil {
		panic(fmt.Errorf("variant projection: %w", err))
	}

	return out
}

// SchemaOptions controls the behaviour of ToRequestedSchema.
type SchemaOptions struct {
	DowncastTimestamp bool
	// FormatVersion enables format-version-specific read promotions.
	FormatVersion        int
	IncludeFieldIDs      bool
	UseLargeTypes        bool
	UseNarrowDecimals    bool
	UseWriteDefault      bool
	AllowMissingRequired bool
	TableProperties      iceberg.Properties

	dictionaryFieldIDs set[int]
}

// ToRequestedSchema will construct a new record batch matching the requested iceberg schema
// casting columns if necessary as appropriate.
func ToRequestedSchema(ctx context.Context, requested, fileSchema *iceberg.Schema, batch arrow.RecordBatch, opts SchemaOptions) (arrow.RecordBatch, error) {
	return toRequestedSchema(ctx, requested, fileSchema, batch, opts, nil)
}

// toRequestedSchema is the internal write-path variant of ToRequestedSchema.
// When targetArrowSchema is provided, an exact Arrow schema match can reuse the
// input batch without walking the Iceberg schema or rebuilding any arrays.
func toRequestedSchema(ctx context.Context, requested, fileSchema *iceberg.Schema, batch arrow.RecordBatch, opts SchemaOptions, targetArrowSchema *arrow.Schema) (arrow.RecordBatch, error) {
	return projectToRequestedSchema(ctx, requested, fileSchema, batch, opts, targetArrowSchema, nil)
}

// projectToRequestedSchema is toRequestedSchema with the identity partition
// values of the data file being read, keyed by source field ID and already
// converted to requested by convertPartitionConstants. A requested field the
// file does not store takes its partition value before any default.
func projectToRequestedSchema(ctx context.Context, requested, fileSchema *iceberg.Schema, batch arrow.RecordBatch, opts SchemaOptions, targetArrowSchema *arrow.Schema, partitionConstants map[int]any) (arrow.RecordBatch, error) {
	if targetArrowSchema != nil && arrowSchemaEqual(batch.Schema(), targetArrowSchema) {
		if schemaMatches, oversized := inspectBatchColumns(batch, targetArrowSchema); schemaMatches && !oversized {
			batch.Retain()

			return batch, nil
		}
	}

	st := array.RecordToStructArray(batch)
	defer st.Release()

	result, err := iceberg.VisitSchemaWithPartner[arrow.Array, arrow.Array](requested, st,
		&arrowProjectionVisitor{
			ctx:                  ctx,
			fileSchema:           fileSchema,
			tableProperties:      opts.TableProperties,
			formatVersion:        opts.FormatVersion,
			includeFieldIDs:      opts.IncludeFieldIDs,
			downcastNsTimestamp:  opts.DowncastTimestamp,
			useLargeTypes:        opts.UseLargeTypes,
			useNarrowDecimals:    opts.UseNarrowDecimals,
			useWriteDefault:      opts.UseWriteDefault,
			allowMissingRequired: opts.AllowMissingRequired,
			dictionaryFieldIDs:   opts.dictionaryFieldIDs,
			partitionConstants:   partitionConstants,
		}, arrowAccessor{fileSchema: fileSchema})
	if err != nil {
		return nil, err
	}
	out := array.RecordFromStructArray(result.(*array.Struct), nil)
	result.Release()

	return out, nil
}

// convertPartitionConstants widens each constant to the type its field has in
// the requested schema: a manifest keeps the partition type the file was
// written with, so a field promoted since still carries the narrower value.
// It returns constants itself when there are none, and otherwise allocates a
// new map, so callers convert once per file task rather than per record batch.
func convertPartitionConstants(requested *iceberg.Schema, constants map[int]any) (map[int]any, error) {
	if len(constants) == 0 {
		return constants, nil
	}

	converted := make(map[int]any, len(constants))
	for id, value := range constants {
		field, ok := requested.FindFieldByID(id)
		if !ok || value == nil {
			converted[id] = value

			continue
		}
		v, err := identityPartitionValue(value, field.Type)
		if err != nil {
			return nil, fmt.Errorf("identity partition value for column %q: %w", field.Name, err)
		}
		converted[id] = v
	}

	return converted, nil
}

func arrowSchemaEqual(left, right *arrow.Schema) bool {
	if left == right {
		return true
	}
	if left == nil || right == nil {
		return false
	}

	// Schema.Equal ignores top-level metadata, nested list/map child names, and
	// extension storage metadata; full projection normalizes all of them.
	if !left.Equal(right) || !left.Metadata().Equal(right.Metadata()) {
		return false
	}
	for i := range left.NumFields() {
		if !arrowNestedFieldNamesEqual(left.Field(i).Type, right.Field(i).Type) {
			return false
		}
	}

	return true
}

type projectionTier uint8

const (
	projectionFull projectionTier = iota
	projectionIdentity
	projectionRelabel
)

// relabelNode describes a zero-copy structural relabel for an arrow.ArrayData.
// A nil node means the input ArrayData already matches the target type exactly
// (including nested field names, nullability, and metadata) and is retained as-is.
type relabelNode struct {
	targetType arrow.DataType
	children   []*relabelNode
}

// recordProjector caches schema classification for repeated projection of record
// batches against a fixed requested/file schema pair on a single goroutine.
type recordProjector struct {
	requested          *iceberg.Schema
	fileSchema         *iceberg.Schema
	opts               SchemaOptions
	targetArrowSchema  *arrow.Schema
	partitionConstants map[int]any

	lastInputSchema *arrow.Schema
	tier            projectionTier
	relabelNodes    []*relabelNode
}

// newRecordProjector constructs a projector for batches targeting requested.
// When non-nil, targetArrowSchema must have been derived from requested via
// SchemaToArrowSchemaWithOptions with options matching opts.
func newRecordProjector(requested, fileSchema *iceberg.Schema, opts SchemaOptions, targetArrowSchema *arrow.Schema) *recordProjector {
	return &recordProjector{
		requested:         requested,
		fileSchema:        fileSchema,
		opts:              opts,
		targetArrowSchema: targetArrowSchema,
	}
}

func (p *recordProjector) project(ctx context.Context, batch arrow.RecordBatch) (arrow.RecordBatch, error) {
	inSchema := batch.Schema()
	if inSchema != p.lastInputSchema {
		if !arrowSchemaEqual(inSchema, p.lastInputSchema) {
			p.classify(inSchema)
		} else {
			p.lastInputSchema = inSchema
		}
	}

	if p.tier == projectionFull {
		return projectToRequestedSchema(ctx, p.requested, p.fileSchema, batch, p.opts, nil, p.partitionConstants)
	}

	schemaMatches, oversized := inspectBatchColumns(batch, inSchema)
	if !schemaMatches {
		return projectToRequestedSchema(ctx, p.requested, p.fileSchema, batch, p.opts, nil, p.partitionConstants)
	}

	if p.tier == projectionIdentity {
		if oversized {
			return batch.NewSlice(0, batch.NumRows()), nil
		}
		batch.Retain()

		return batch, nil
	}

	return p.relabel(batch, oversized), nil
}

func (p *recordProjector) classify(inSchema *arrow.Schema) {
	p.lastInputSchema = inSchema
	p.relabelNodes = nil

	nodes, ok := p.buildRelabelPlan(inSchema)
	if !ok {
		p.tier = projectionFull

		return
	}

	if arrowSchemaEqual(inSchema, p.targetArrowSchema) {
		p.tier = projectionIdentity

		return
	}

	p.tier = projectionRelabel
	p.relabelNodes = nodes
}

func (p *recordProjector) buildRelabelPlan(inSchema *arrow.Schema) ([]*relabelNode, bool) {
	// Full projection strips top-level metadata via RecordFromStructArray(..., nil).
	if p.targetArrowSchema == nil || p.requested == nil || p.targetArrowSchema.HasMetadata() ||
		p.fileSchema == nil || inSchema == nil {
		return nil, false
	}

	numFields := inSchema.NumFields()
	if numFields != p.targetArrowSchema.NumFields() || numFields != p.requested.NumFields() ||
		numFields != p.fileSchema.NumFields() {
		return nil, false
	}

	var nodes []*relabelNode
	for i := range numFields {
		node, ok := buildFieldRelabelNode(inSchema.Field(i), p.targetArrowSchema.Field(i),
			p.requested.Field(i), p.fileSchema.Field(i))
		if !ok {
			return nil, false
		}
		if node != nil {
			if nodes == nil {
				nodes = make([]*relabelNode, numFields)
			}
			nodes[i] = node
		}
	}

	return nodes, true
}

func (p *recordProjector) relabel(batch arrow.RecordBatch, oversized bool) arrow.RecordBatch {
	numRows := batch.NumRows()
	if len(p.relabelNodes) == 0 {
		if oversized {
			batch = batch.NewSlice(0, numRows)
			defer batch.Release()
		}

		return array.NewRecordBatch(p.targetArrowSchema, batch.Columns(), numRows)
	}

	cols := make([]arrow.Array, len(p.relabelNodes))
	defer func() {
		for _, col := range cols {
			if col != nil {
				col.Release()
			}
		}
	}()

	for i, node := range p.relabelNodes {
		col := batch.Column(i)
		trimmed := false
		if oversized && int64(col.Len()) > numRows {
			col = array.NewSlice(col, 0, numRows)
			trimmed = true
		}
		if node == nil {
			if !trimmed {
				col.Retain()
			}
			cols[i] = col

			continue
		}
		data := relabelArrayData(col.Data(), node)
		if trimmed {
			col.Release()
		}
		cols[i] = array.MakeFromData(data)
		data.Release()
	}

	return array.NewRecordBatch(p.targetArrowSchema, cols, numRows)
}

func inspectBatchColumns(batch arrow.RecordBatch, sc *arrow.Schema) (schemaMatches, oversized bool) {
	cols := batch.Columns()
	if len(cols) != sc.NumFields() {
		return false, false
	}
	numRows := batch.NumRows()
	for i, col := range cols {
		colType := col.DataType()
		fieldType := sc.Field(i).Type
		if colType != fieldType && !arrowTypeExactEqual(colType, fieldType) {
			return false, false
		}
		if int64(col.Len()) > numRows {
			oversized = true
		}
	}

	return true, oversized
}

func relabelArrayData(data arrow.ArrayData, node *relabelNode) arrow.ArrayData {
	if node == nil {
		data.Retain()

		return data
	}

	children := data.Children()
	newChildren := make([]arrow.ArrayData, len(children))
	for i, child := range children {
		newChildren[i] = relabelArrayData(child, node.children[i])
	}

	out := array.NewData(node.targetType, data.Len(), data.Buffers(), newChildren, data.NullN(), data.Offset())
	for _, child := range newChildren {
		child.Release()
	}

	return out
}

func buildFieldRelabelNode(inField, tgtField arrow.Field, reqField, fileField iceberg.NestedField) (*relabelNode, bool) {
	if fileField.ID != reqField.ID || inField.Name != fileField.Name {
		return nil, false
	}
	if id := getFieldID(inField); id != nil && *id != reqField.ID {
		return nil, false
	}

	return buildTypeRelabelNode(inField.Type, tgtField.Type, reqField.Type, fileField.Type)
}

func buildTypeRelabelNode(inType, tgtType arrow.DataType, reqType, fileType iceberg.Type) (*relabelNode, bool) {
	switch reqT := reqType.(type) {
	case iceberg.StructType:
		fileT, ok := fileType.(iceberg.StructType)
		if !ok {
			return nil, false
		}
		inSt, ok := inType.(*arrow.StructType)
		if !ok {
			return nil, false
		}
		tgtSt, ok := tgtType.(*arrow.StructType)
		if !ok {
			return nil, false
		}
		inFields := inSt.Fields()
		tgtFields := tgtSt.Fields()
		reqFields := reqT.Fields()
		fileFields := fileT.Fields()
		if len(inFields) != len(tgtFields) || len(inFields) != len(reqFields) || len(inFields) != len(fileFields) {
			return nil, false
		}

		children := make([]*relabelNode, len(inFields))
		needsRelabel := false
		for i := range inFields {
			child, ok := buildFieldRelabelNode(inFields[i], tgtFields[i], reqFields[i], fileFields[i])
			if !ok {
				return nil, false
			}
			children[i] = child
			if child != nil || !arrowFieldHeaderEqual(inFields[i], tgtFields[i]) {
				needsRelabel = true
			}
		}
		if !needsRelabel {
			return nil, true
		}

		return &relabelNode{targetType: tgtSt, children: children}, true

	case iceberg.ListType:
		fileT, ok := fileType.(iceberg.ListType)
		if !ok || reqT.ElementID() != fileT.ElementID() {
			return nil, false
		}
		var inElem, tgtElem arrow.Field
		switch inL := inType.(type) {
		case *arrow.ListType:
			tgtL, ok := tgtType.(*arrow.ListType)
			if !ok {
				return nil, false
			}
			inElem, tgtElem = inL.ElemField(), tgtL.ElemField()
		case *arrow.LargeListType:
			tgtL, ok := tgtType.(*arrow.LargeListType)
			if !ok {
				return nil, false
			}
			inElem, tgtElem = inL.ElemField(), tgtL.ElemField()
		default:
			return nil, false
		}

		if id := getFieldID(inElem); id != nil && *id != reqT.ElementID() {
			return nil, false
		}

		elemNode, ok := buildTypeRelabelNode(inElem.Type, tgtElem.Type, reqT.Element(), fileT.Element())
		if !ok {
			return nil, false
		}
		if elemNode == nil && arrowFieldHeaderEqual(inElem, tgtElem) {
			return nil, true
		}

		return &relabelNode{targetType: tgtType, children: []*relabelNode{elemNode}}, true

	case iceberg.MapType:
		fileT, ok := fileType.(iceberg.MapType)
		if !ok || reqT.KeyID() != fileT.KeyID() || reqT.ValueID() != fileT.ValueID() {
			return nil, false
		}
		inM, ok := inType.(*arrow.MapType)
		if !ok {
			return nil, false
		}
		tgtM, ok := tgtType.(*arrow.MapType)
		if !ok || inM.KeysSorted != tgtM.KeysSorted {
			return nil, false
		}

		inKey, tgtKey := inM.KeyField(), tgtM.KeyField()
		inVal, tgtVal := inM.ItemField(), tgtM.ItemField()
		if id := getFieldID(inKey); id != nil && *id != reqT.KeyID() {
			return nil, false
		}
		if id := getFieldID(inVal); id != nil && *id != reqT.ValueID() {
			return nil, false
		}

		keyNode, ok := buildTypeRelabelNode(inKey.Type, tgtKey.Type, reqT.KeyType(), fileT.KeyType())
		if !ok {
			return nil, false
		}
		valNode, ok := buildTypeRelabelNode(inVal.Type, tgtVal.Type, reqT.ValueType(), fileT.ValueType())
		if !ok {
			return nil, false
		}

		entriesNeedRelabel := keyNode != nil || valNode != nil ||
			!arrowFieldHeaderEqual(inKey, tgtKey) || !arrowFieldHeaderEqual(inVal, tgtVal)
		mapNeedsRelabel := entriesNeedRelabel || !arrowFieldHeaderEqual(inM.ElemField(), tgtM.ElemField())
		if !mapNeedsRelabel {
			return nil, true
		}

		var entriesNode *relabelNode
		if entriesNeedRelabel {
			entriesNode = &relabelNode{
				targetType: tgtM.Elem(),
				children:   []*relabelNode{keyNode, valNode},
			}
		}

		return &relabelNode{targetType: tgtM, children: []*relabelNode{entriesNode}}, true

	default:
		if !reqType.Equals(fileType) || !arrowTypeExactEqual(inType, tgtType) {
			return nil, false
		}

		return nil, true
	}
}

func arrowFieldHeaderEqual(a, b arrow.Field) bool {
	return a.Name == b.Name && a.Nullable == b.Nullable && a.Metadata.Equal(b.Metadata)
}

func arrowTypeExactEqual(left, right arrow.DataType) bool {
	if left == right {
		return true
	}
	if !arrow.TypeEqual(left, right, arrow.CheckMetadata()) {
		return false
	}

	return arrowNestedFieldNamesEqual(left, right)
}

func arrowNestedFieldNamesEqual(left, right arrow.DataType) bool {
	if left == right {
		return true
	}
	switch l := left.(type) {
	case arrow.ExtensionType:
		r, ok := right.(arrow.ExtensionType)
		if !ok || l.ExtensionName() != r.ExtensionName() {
			return false
		}

		return arrowTypeExactEqual(l.StorageType(), r.StorageType())
	case *arrow.StructType:
		r := right.(*arrow.StructType)
		for i := range l.NumFields() {
			if !arrowNestedFieldNamesEqual(l.Field(i).Type, r.Field(i).Type) {
				return false
			}
		}
	case *arrow.MapType:
		r := right.(*arrow.MapType)
		if l.ElemField().Name != r.ElemField().Name ||
			l.KeyField().Name != r.KeyField().Name ||
			l.ItemField().Name != r.ItemField().Name {
			return false
		}

		return arrowNestedFieldNamesEqual(l.KeyType(), r.KeyType()) &&
			arrowNestedFieldNamesEqual(l.ItemType(), r.ItemType())
	case arrow.ListLikeType:
		r := right.(arrow.ListLikeType)
		if l.ElemField().Name != r.ElemField().Name {
			return false
		}

		return arrowNestedFieldNamesEqual(l.Elem(), r.Elem())
	}

	return true
}

// checkRequiredNulls returns an error if a required field in sc holds a null
// value while all of its parents are non-null. A required child of a null
// optional struct is fine. rec must already be projected to sc, as
// toRequestedSchema returns it. The check runs on the data rather than on
// the Arrow schema, because an Arrow field marked non-nullable can still
// hold nulls, and the Parquet writer would store them as zero values.
func checkRequiredNulls(sc *iceberg.Schema, rec arrow.RecordBatch) error {
	for i, field := range sc.Fields() {
		if err := checkFieldNulls(field, rec.Column(i), nil, field.Name); err != nil {
			return err
		}
	}

	return nil
}

// checkFieldNulls checks arr against field and its children. valid is nil
// when every parent slot is non-null; otherwise valid[i] reports whether all
// parents of slot i are non-null.
func checkFieldNulls(field iceberg.NestedField, arr arrow.Array, valid []bool, path string) error {
	if field.Required && hasVisibleNull(arr, valid) {
		return fmt.Errorf("%w: cannot write null values to required field %s",
			iceberg.ErrInvalidArgument, path)
	}

	switch typ := field.Type.(type) {
	case iceberg.StructType:
		st, ok := arr.(*array.Struct)
		if !ok {
			return nil
		}
		childValid := valid
		if st.NullN() > 0 {
			childValid = make([]bool, st.Len())
			for i := range childValid {
				childValid[i] = (valid == nil || valid[i]) && st.IsValid(i)
			}
		}
		for i, child := range typ.Fields() {
			if err := checkFieldNulls(child, st.Field(i), childValid, path+"."+child.Name); err != nil {
				return err
			}
		}
	case iceberg.ListType:
		list, ok := arr.(array.ListLike)
		if !ok {
			return nil
		}
		elems := list.ListValues()
		if !dataHasNulls(elems.Data()) {
			return nil
		}
		elemValid := listElementsValid(list, elems.Len(), valid)

		return checkFieldNulls(typ.ElementField(), elems, elemValid, path+".element")
	case iceberg.MapType:
		m, ok := arr.(*array.Map)
		if !ok {
			return nil
		}
		if !dataHasNulls(m.Keys().Data()) && !dataHasNulls(m.Items().Data()) {
			return nil
		}
		entryValid := listElementsValid(m, m.Keys().Len(), valid)
		if err := checkFieldNulls(typ.KeyField(), m.Keys(), entryValid, path+".key"); err != nil {
			return err
		}

		return checkFieldNulls(typ.ValueField(), m.Items(), entryValid, path+".value")
	}

	return nil
}

// listElementsValid marks the child values that belong to a non-null list
// slot whose parents are all non-null. Values outside those slots (for
// example under a null list, or outside a sliced list) are not checked.
func listElementsValid(list array.ListLike, n int, valid []bool) []bool {
	elemValid := make([]bool, n)
	for i := range list.Len() {
		if list.IsNull(i) || (valid != nil && !valid[i]) {
			continue
		}
		start, end := list.ValueOffsets(i)
		for j := start; j < end; j++ {
			elemValid[j] = true
		}
	}

	return elemValid
}

// dataHasNulls reports whether d or any of its children may hold a null. It
// looks at whole child buffers, so it may report nulls outside a slice. An
// unknown null count (array.UnknownNullCount, as left by array.NewSlice or a
// C Data import) counts as a possible null.
func dataHasNulls(d arrow.ArrayData) bool {
	if d.NullN() != 0 {
		return true
	}

	return slices.ContainsFunc(d.Children(), dataHasNulls)
}

func hasVisibleNull(arr arrow.Array, valid []bool) bool {
	if arr.NullN() == 0 {
		return false
	}
	if valid == nil {
		return true
	}
	for i := range arr.Len() {
		if valid[i] && arr.IsNull(i) {
			return true
		}
	}

	return false
}

type schemaCompatVisitor struct {
	provided *iceberg.Schema

	errorData [][]string
}

func checkSchemaCompat(requested, provided *iceberg.Schema) error {
	sc := &schemaCompatVisitor{
		provided:  provided,
		errorData: [][]string{{"", "Table Field", "Requested Field"}},
	}

	_, compat := iceberg.PreOrderVisit(requested, sc)

	return compat
}

func checkArrowSchemaCompatWithProperties(requested *iceberg.Schema, provided *arrow.Schema, downcastNanoToMicro bool, props iceberg.Properties) error {
	providedSchema, err := ArrowSchemaToIcebergWithOptions(provided, ArrowToIcebergOptions{
		DowncastNsTimestamp: downcastNanoToMicro,
		NameMapping:         requested.NameMapping(),
		TableSchema:         requested,
		TableProperties:     props,
	})
	if err != nil {
		return err
	}

	return checkSchemaCompat(requested, providedSchema)
}

func (sc *schemaCompatVisitor) isFieldCompat(lhs iceberg.NestedField) bool {
	rhs, ok := sc.provided.FindFieldByID(lhs.ID)
	if !ok {
		if lhs.Required && lhs.WriteDefault == nil && lhs.InitialDefault == nil {
			sc.errorData = append(sc.errorData,
				[]string{"❌", lhs.String(), "missing"})

			return false
		}
		sc.errorData = append(sc.errorData,
			[]string{"✅", lhs.String(), "missing"})

		return true
	}

	if lhs.Required && !rhs.Required {
		sc.errorData = append(sc.errorData,
			[]string{"❌", lhs.String(), rhs.String()})

		return false
	}

	if lhs.Type.Equals(rhs.Type) {
		sc.errorData = append(sc.errorData,
			[]string{"✅", lhs.String(), rhs.String()})

		return true
	}

	// we only check that parent node is also of the same type
	// we check the type of the child nodes as we traverse them later
	switch lhs.Type.(type) {
	case iceberg.StructType:
		if rhs, ok := rhs.Type.(iceberg.StructType); ok {
			sc.errorData = append(sc.errorData,
				[]string{"✅", lhs.String(), rhs.String()})

			return true
		}
	case iceberg.ListType:
		if rhs, ok := rhs.Type.(iceberg.ListType); ok {
			sc.errorData = append(sc.errorData,
				[]string{"✅", lhs.String(), rhs.String()})

			return true
		}
	case iceberg.MapType:
		if rhs, ok := rhs.Type.(iceberg.MapType); ok {
			sc.errorData = append(sc.errorData,
				[]string{"✅", lhs.String(), rhs.String()})

			return true
		}
	}

	if _, err := iceberg.PromoteType(rhs.Type, lhs.Type); err != nil {
		sc.errorData = append(sc.errorData,
			[]string{"❌", lhs.String(), rhs.String()})

		return false
	}

	sc.errorData = append(sc.errorData,
		[]string{"✅", lhs.String(), rhs.String()})

	return true
}

func (sc *schemaCompatVisitor) Schema(s *iceberg.Schema, v func() bool) bool {
	if !v() {
		// Render the collected mismatch rows into the error message with the
		// stdlib tabwriter. Unlike the former pterm renderer this writes only to
		// the returned error and has no stdout side effect. tabwriter measures
		// column width by rune count, so the leading status column (✅/❌) may be
		// off by one display cell in terminals that render those double-width;
		// the reported content is unaffected.
		var buf strings.Builder
		w := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		for _, row := range sc.errorData {
			fmt.Fprintln(w, strings.Join(row, "\t"))
		}
		_ = w.Flush()

		panic("mismatch in fields:\n" + buf.String())
	}

	return true
}

func (sc *schemaCompatVisitor) Struct(st iceberg.StructType, v []func() bool) bool {
	out := true
	for _, res := range v {
		out = res() && out
	}

	return out
}

func (sc *schemaCompatVisitor) Field(n iceberg.NestedField, v func() bool) bool {
	return sc.isFieldCompat(n) && v()
}

func (sc *schemaCompatVisitor) List(l iceberg.ListType, v func() bool) bool {
	return sc.isFieldCompat(l.ElementField()) && v()
}

func (sc *schemaCompatVisitor) Map(m iceberg.MapType, vk, vv func() bool) bool {
	return sc.isFieldCompat(m.KeyField()) && sc.isFieldCompat(m.ValueField()) && vk() && vv()
}

func (sc *schemaCompatVisitor) Primitive(p iceberg.PrimitiveType) bool {
	return true
}

func (sc *schemaCompatVisitor) Variant(v iceberg.VariantType) bool {
	return true
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}

	return v
}

type arrowStatsCollector struct {
	fieldID          int
	schema           *iceberg.Schema
	defaultMode      tblutils.MetricsMode
	defaultModeError error
	columnModes      map[string]tblutils.MetricsMode
	columnModeErrors map[string]error
}

func (a *arrowStatsCollector) resolveColumnMetricsMode(colName string) tblutils.MetricsMode {
	if a.defaultModeError != nil {
		panic(a.defaultModeError)
	}

	if metMode, ok := a.columnModes[colName]; ok {
		return metMode
	}
	if err, ok := a.columnModeErrors[colName]; ok {
		panic(err)
	}

	return a.defaultMode
}

func (a *arrowStatsCollector) primitiveCollector(dt iceberg.PrimitiveType, isNested bool) (tblutils.StatisticsCollector, bool) {
	colName, ok := a.schema.FindColumnName(a.fieldID)
	if !ok {
		return tblutils.StatisticsCollector{}, false
	}

	metMode := a.resolveColumnMetricsMode(colName)

	switch dt.(type) {
	case iceberg.StringType:
	case iceberg.BinaryType:
	default:
		if metMode.Typ == tblutils.MetricModeTruncate {
			metMode = tblutils.MetricsMode{Typ: tblutils.MetricModeFull, Len: 0}
		}
	}

	if isNested && (metMode.Typ == tblutils.MetricModeTruncate || metMode.Typ == tblutils.MetricModeFull) {
		metMode = tblutils.MetricsMode{Typ: tblutils.MetricModeCounts}
	}

	return tblutils.StatisticsCollector{
		FieldID:    a.fieldID,
		IcebergTyp: dt,
		ColName:    colName,
		Mode:       metMode,
	}, true
}

func (a *arrowStatsCollector) variantCollector() (tblutils.StatisticsCollector, bool) {
	colName, ok := a.schema.FindColumnName(a.fieldID)
	if !ok {
		return tblutils.StatisticsCollector{}, false
	}

	return tblutils.StatisticsCollector{
		FieldID: a.fieldID,
		ColName: colName,
		Mode:    a.resolveColumnMetricsMode(colName),
	}, true
}

func statsPlanFieldCount(field iceberg.NestedField) int {
	switch typ := field.Type.(type) {
	case iceberg.StructType:
		count := 0
		for _, nestedField := range typ.Fields() {
			count += statsPlanFieldCount(nestedField)
		}

		return count
	case iceberg.ListType:
		return statsPlanFieldCount(typ.ElementField())
	case iceberg.MapType:
		return statsPlanFieldCount(typ.KeyField()) + statsPlanFieldCount(typ.ValueField())
	default:
		return 1
	}
}

func collectStatsPlanField(visitor *arrowStatsCollector, result map[int]tblutils.StatisticsCollector, field iceberg.NestedField, isNested bool) {
	switch typ := field.Type.(type) {
	case iceberg.StructType:
		for _, nestedField := range typ.Fields() {
			collectStatsPlanField(visitor, result, nestedField, true)
		}
	case iceberg.ListType:
		collectStatsPlanField(visitor, result, typ.ElementField(), true)
	case iceberg.MapType:
		collectStatsPlanField(visitor, result, typ.KeyField(), true)
		collectStatsPlanField(visitor, result, typ.ValueField(), true)
	case iceberg.VariantType:
		visitor.fieldID = field.ID
		if collector, ok := visitor.variantCollector(); ok {
			result[collector.FieldID] = collector
		}
	default:
		visitor.fieldID = field.ID
		collector, ok := visitor.primitiveCollector(field.Type.(iceberg.PrimitiveType), isNested)
		if ok {
			result[collector.FieldID] = collector
		}
	}
}

// markPartitionSources flags the stats plan columns that partition inference
// reads, so their footer statistics are collected whatever their metrics mode.
func markPartitionSources(plan map[int]tblutils.StatisticsCollector, spec iceberg.PartitionSpec) {
	for _, field := range spec.Fields() {
		if !field.Transform.PreservesOrder() {
			continue
		}
		if col, ok := plan[field.FirstSourceID()]; ok {
			col.PartitionSource = true
			plan[field.FirstSourceID()] = col
		}
	}
}

func computeStatsPlan(sc *iceberg.Schema, props iceberg.Properties) (result map[int]tblutils.StatisticsCollector, err error) {
	defer func() {
		if r := recover(); r != nil {
			result = nil
			switch e := r.(type) {
			case string:
				err = fmt.Errorf("%w: %s", iceberg.ErrInvalidSchema, e)
			case error:
				err = fmt.Errorf("error encountered during schema visitor: %w", e)
			}
		}
	}()

	if sc == nil {
		return nil, fmt.Errorf("%w: cannot visit nil schema", iceberg.ErrInvalidArgument)
	}

	defaultMode, defaultModeErr := tblutils.MatchMetricsMode(
		props.Get(DefaultWriteMetricsModeKey, DefaultWriteMetricsModeDefault))
	overrideCount := 0
	for key := range props {
		if strings.HasPrefix(key, MetricsModeColumnConfPrefix+".") {
			overrideCount++
		}
	}

	var columnModes map[string]tblutils.MetricsMode
	var columnModeErrors map[string]error
	for key, rawMode := range props {
		colName, ok := strings.CutPrefix(key, MetricsModeColumnConfPrefix+".")
		if !ok {
			continue
		}

		mode, err := tblutils.MatchMetricsMode(rawMode)
		if err != nil {
			if columnModeErrors == nil {
				columnModeErrors = make(map[string]error, overrideCount)
			}

			columnModeErrors[colName] = err

			continue
		}
		if columnModes == nil {
			columnModes = make(map[string]tblutils.MetricsMode, overrideCount)
		}
		columnModes[colName] = mode
	}

	visitor := &arrowStatsCollector{
		schema:           sc,
		defaultMode:      defaultMode,
		defaultModeError: defaultModeErr,
		columnModes:      columnModes,
		columnModeErrors: columnModeErrors,
	}

	resultCount := 0
	for _, field := range sc.All() {
		resultCount += statsPlanFieldCount(field)
	}

	result = make(map[int]tblutils.StatisticsCollector, resultCount)
	for _, field := range sc.All() {
		collectStatsPlanField(visitor, result, field, strings.Contains(field.Name, "."))
	}

	return result, nil
}

func filesToDataFiles(ctx context.Context, fileIO iceio.IO, meta *MetadataBuilder, filePaths []string, concurrency int, partitionValuesByPath map[string]map[int]any) (_ []iceberg.DataFile, err error) {
	partitionSpec, err := meta.CurrentSpec()
	if err != nil || partitionSpec == nil {
		return nil, fmt.Errorf("%w: cannot add files without a current spec", err)
	}

	if err := checkNoUnknownTransform(partitionSpec); err != nil {
		return nil, err
	}

	currentSchema, currentSpec := meta.CurrentSchema(), *partitionSpec

	dataFiles := make([]iceberg.DataFile, len(filePaths))
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(concurrency)
	for i, filePath := range filePaths {
		eg.Go(func() (err error) {
			defer func() {
				if r := recover(); r != nil {
					switch e := r.(type) {
					case error:
						err = fmt.Errorf("error encountered during file conversion: %w", e)
					default:
						err = fmt.Errorf("error encountered during file conversion: %v", e)
					}
				}
			}()

			// Pass 0 so AddDataFilesByPath does not claim sort_order_id on files
			// it did not write (#1184). Callers that know the file's
			// sort layout use FileToDataFile with an explicit id.
			dataFiles[i] = fileToDataFile(ctx, fileIO, filePath, currentSchema, currentSpec, 0, meta.props, partitionValuesByPath[filePath])

			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	return dataFiles, nil
}

// FileToDataFileOption configures the conversion of an existing Parquet file.
type FileToDataFileOption func(*fileToDataFileConfig)

type fileToDataFileConfig struct {
	partitionValues map[int]any
}

// WithFilePartitionValues supplies the partition tuple of an existing data file,
// keyed by partition field ID (not source column ID). This is required for
// transforms such as bucket[N], which cannot be inferred from Parquet statistics.
// For a spec containing a bucket transform, all non-void fields must be supplied.
// Each supplied value must match the transform's result type. A nil value
// explicitly represents a null partition. Values for order-preserving
// transforms are checked against Parquet bounds when available. Callers remain
// responsible for ensuring that all rows agree with the partition values.
func WithFilePartitionValues(values map[int]any) FileToDataFileOption {
	partitionValues := cloneFilePartitionTuple(values)

	return func(cfg *fileToDataFileConfig) {
		cfg.partitionValues = partitionValues
	}
}

// cloneFilePartitionTuple prevents the caller from changing partition values
// while concurrently imported Parquet files are being inspected.
func cloneFilePartitionTuple(values map[int]any) map[int]any {
	if values == nil {
		return nil
	}
	cloned := make(map[int]any, len(values))
	for id, value := range values {
		if raw, ok := value.([]byte); ok {
			value = bytes.Clone(raw)
		}
		cloned[id] = value
	}

	return cloned
}

func validateFileBucketValue(field iceberg.PartitionField, value any, numBuckets int) error {
	if value == nil {
		return nil
	}

	bucket, ok := value.(int32)
	if !ok || bucket < 0 || int64(bucket) >= int64(numBuckets) {
		return fmt.Errorf("%w: partition field %q (id %d) requires an int32 bucket in [0, %d), got %v (%T)",
			iceberg.ErrInvalidArgument, field.Name, field.FieldID, numBuckets, value, value)
	}

	return nil
}

func validFilePartitionValueType(typ iceberg.Type, value any) bool {
	switch t := typ.(type) {
	case iceberg.BooleanType:
		_, ok := value.(bool)

		return ok
	case iceberg.Int32Type:
		_, ok := value.(int32)

		return ok
	case iceberg.Int64Type:
		_, ok := value.(int64)

		return ok
	case iceberg.Float32Type:
		_, ok := value.(float32)

		return ok
	case iceberg.Float64Type:
		_, ok := value.(float64)

		return ok
	case iceberg.StringType:
		_, ok := value.(string)

		return ok
	case iceberg.BinaryType:
		_, ok := value.([]byte)

		return ok
	case iceberg.FixedType:
		v, ok := value.([]byte)

		return ok && len(v) == t.Len()
	case iceberg.DateType:
		_, ok := value.(iceberg.Date)

		return ok
	case iceberg.TimeType:
		_, ok := value.(iceberg.Time)

		return ok
	case iceberg.TimestampType, iceberg.TimestampTzType:
		_, ok := value.(iceberg.Timestamp)

		return ok
	case iceberg.TimestampNsType, iceberg.TimestampTzNsType:
		_, ok := value.(iceberg.TimestampNano)

		return ok
	case iceberg.UUIDType:
		_, ok := value.(uuid.UUID)

		return ok
	case iceberg.DecimalType:
		v, ok := value.(iceberg.Decimal)

		return ok && v.Scale == t.Scale() && v.Val.FitsInPrecision(int32(t.Precision()))
	default:
		return false
	}
}

func validateFilePartitionValues(schema *iceberg.Schema, spec iceberg.PartitionSpec, values map[int]any) error {
	if err := validatePartitionValues(spec, values); err != nil {
		return fmt.Errorf("%w: %v", iceberg.ErrInvalidArgument, err)
	}

	for _, field := range spec.Fields() {
		value, supplied := values[field.FieldID]
		if !supplied {
			continue
		}

		switch transform := field.Transform.(type) {
		case iceberg.BucketTransform:
			if err := validateFileBucketValue(field, value, transform.NumBuckets); err != nil {
				return err
			}
		case iceberg.VoidTransform:
			if value != nil {
				return fmt.Errorf("%w: void partition field %q (id %d) must be null",
					iceberg.ErrInvalidArgument, field.Name, field.FieldID)
			}
		}
		if value != nil {
			source, ok := schema.FindFieldByID(field.FirstSourceID())
			if !ok {
				return fmt.Errorf("%w: source field for partition %q not found", iceberg.ErrInvalidSchema, field.Name)
			}
			resultType := field.Transform.ResultType(source.Type)
			if !validFilePartitionValueType(resultType, value) {
				return fmt.Errorf("%w: partition field %q expects %s, got %T", iceberg.ErrInvalidArgument, field.Name, resultType, value)
			}
		}
	}

	return nil
}

// FileToDataFile builds a DataFile for an existing parquet file at
// filePath, reading its footer to populate record count, file size,
// column sizes, value/null counts and lower/upper bounds, and to infer
// partition values for order-preserving transforms. sortOrderID is
// stamped onto the DataFile so callers converting foreign parquet
// footers can convey the file's sort layout (spec data-file field
// sort_order_id); pass 0 to make no claim. Panics from the unexported
// conversion are recovered into an error.
func FileToDataFile(ctx context.Context, fileIO iceio.IO, filePath string, currentSchema *iceberg.Schema, currentSpec iceberg.PartitionSpec, sortOrderID int, props iceberg.Properties) (iceberg.DataFile, error) {
	return FileToDataFileWithOptions(ctx, fileIO, filePath, currentSchema, currentSpec, sortOrderID, props)
}

// FileToDataFileWithOptions builds a DataFile like FileToDataFile, with options
// to supply partition values that cannot be inferred from Parquet statistics.
func FileToDataFileWithOptions(ctx context.Context, fileIO iceio.IO, filePath string, currentSchema *iceberg.Schema, currentSpec iceberg.PartitionSpec, sortOrderID int, props iceberg.Properties, opts ...FileToDataFileOption) (df iceberg.DataFile, err error) {
	defer func() {
		if r := recover(); r != nil {
			switch e := r.(type) {
			case error:
				err = fmt.Errorf("error encountered during file conversion: %w", e)
			default:
				err = fmt.Errorf("error encountered during file conversion: %v", e)
			}
		}
	}()

	cfg := fileToDataFileConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}

	return fileToDataFile(ctx, fileIO, filePath, currentSchema, currentSpec, sortOrderID, props, cfg.partitionValues), nil
}

func fileToDataFile(ctx context.Context, fileIO iceio.IO, filePath string, currentSchema *iceberg.Schema, currentSpec iceberg.PartitionSpec, sortOrderID int, props iceberg.Properties, supplied map[int]any) iceberg.DataFile {
	// Explicit partition tuples must not bypass the Iceberg requirement that
	// writers reject unknown partition transforms.
	if err := checkNoUnknownTransform(&currentSpec); err != nil {
		panic(err)
	}
	for _, field := range currentSpec.Fields() {
		if len(field.SourceIDs) > 1 {
			panic(fmt.Errorf("%w: cannot write partition transform %s with multiple source fields", iceberg.ErrInvalidTransform, field.Transform))
		}
		if err := checkPartitionSource(field, currentSchema); err != nil {
			panic(err)
		}
	}
	if err := validateFilePartitionValues(currentSchema, currentSpec, supplied); err != nil {
		panic(err)
	}

	format := tblutils.FormatFromFileName(filePath)
	rdr := must(format.Open(ctx, fileIO, filePath))
	defer rdr.Close()

	arrSchema := must(rdr.Schema())
	// A scan resolves a file that has a field ID at any depth by ID only, and
	// treats its fields without one as absent. Column metrics cannot be keyed
	// for such fields, and metrics keyed by name would prune rows that the
	// scan reads as null, so the file is rejected instead of registered.
	fileHasIDs := tblutils.HasAnyFieldID(arrSchema)
	if fileHasIDs && !tblutils.DropFieldsWithoutIDs(arrSchema).Equal(arrSchema) {
		panic(fmt.Errorf("%w: cannot add %s: only some of its fields have a field ID",
			iceberg.ErrInvalidSchema, filePath))
	}
	if err := checkArrowSchemaCompatWithProperties(currentSchema, arrSchema, false, props); err != nil {
		panic(err)
	}

	pathToIDSchema := currentSchema
	if fileHasIDs {
		pathToIDSchema = must(ArrowSchemaToIcebergWithOptions(arrSchema, ArrowToIcebergOptions{
			TableSchema:     currentSchema,
			TableProperties: props,
		}))
	}
	statsPlan := must(computeStatsPlan(currentSchema, props))
	markPartitionSources(statsPlan, currentSpec)
	statistics := format.DataFileStatsFromMeta(
		rdr.Metadata(),
		statsPlan,
		must(format.PathToIDMapping(pathToIDSchema)),
		tblutils.VariantFieldIDsFromSchema(currentSchema),
		arrSchema,
	)

	// For bucket specs, require the complete tuple instead of combining caller
	// values with footer inference, which cannot prove null partition values.
	hasBucket := false
	for _, field := range currentSpec.Fields() {
		switch field.Transform.(type) {
		case iceberg.BucketTransform:
			hasBucket = true
		}
	}
	partitionValues := make(map[int]any, currentSpec.NumFields())
	for _, field := range currentSpec.Fields() {
		if value, ok := supplied[field.FieldID]; ok {
			if field.Transform.PreservesOrder() {
				// Keep the same lower/upper bound checks as the inference path.
				inferred := statistics.PartitionValue(field, currentSchema)
				if inferred != nil && !reflect.DeepEqual(value, inferred) {
					panic(fmt.Errorf("%w: supplied partition value for field %q (id %d) does not match Parquet bounds: got %v, expected %v",
						iceberg.ErrInvalidArgument, field.Name, field.FieldID, value, inferred))
				}
			}
			partitionValues[field.FieldID] = value

			continue
		}
		switch field.Transform.(type) {
		case iceberg.VoidTransform:
			// Iceberg v1 uses void transforms to drop a partition field
			// without changing its field ID or position.
			partitionValues[field.FieldID] = nil

			continue
		}
		if hasBucket || !field.Transform.PreservesOrder() {
			panic(fmt.Errorf("%w: cannot infer partition field %q (id %d) with transform %s; supply WithFilePartitionValues",
				iceberg.ErrInvalidArgument, field.Name, field.FieldID, field.Transform))
		}
	}

	return statistics.ToDataFile(tblutils.DataFileOpts{
		Schema:                      currentSchema,
		Spec:                        currentSpec,
		Path:                        filePath,
		Format:                      iceberg.ParquetFile,
		Content:                     iceberg.EntryContentData,
		FileSize:                    rdr.SourceFileSize(),
		PartitionValues:             partitionValues,
		PreserveNullPartitionValues: true,
		SortOrderID:                 sortOrderID,
	})
}

func recordNBytes(rec arrow.RecordBatch) (total int64) {
	for _, c := range rec.Columns() {
		total += int64(c.Data().SizeInBytes())
	}

	return total
}

type recordWritingArgs struct {
	sc              *arrow.Schema
	itr             iter.Seq2[arrow.RecordBatch, error]
	fs              iceio.WriteFileIO
	writeUUID       *uuid.UUID
	counter         iter.Seq[int]
	maxWriteWorkers int
	clustered       bool
	factoryOpts     []writerFactoryOption

	// recordBatchBufferSize overrides the rolling writers' record
	// channel capacity; non-positive uses the default (see
	// rollingDataWriterQueueCapacity).
	recordBatchBufferSize int
	// existingDeletes maps a data file path to positions deleted by earlier
	// position-delete files or its current deletion vector. On v3 writes,
	// the seed is included only when a new position needs a replacement DV.
	// The caller then removes superseded file-scoped deletes and old DVs.
	existingDeletes map[string]*dv.RoaringPositionBitmap
}

func checkPartitionSourceType(field iceberg.PartitionField, sourceType iceberg.Type) error {
	if err := iceberg.ValidatePartitionTransformSourceType(field.Transform, sourceType); err != nil {
		return fmt.Errorf("%w: %v", iceberg.ErrInvalidTransform, err)
	}

	return nil
}

func checkPartitionSource(field iceberg.PartitionField, schema *iceberg.Schema) error {
	sourceID := field.FirstSourceID()
	sourceType, ok := schema.FindTypeByID(sourceID)
	if !ok {
		switch field.Transform.(type) {
		case iceberg.VoidTransform, *iceberg.VoidTransform:
			// A void partition field may refer to a column dropped from the schema.
			return nil
		default:
			return fmt.Errorf("%w: partition source field %d not found in schema", iceberg.ErrInvalidSchema, sourceID)
		}
	}

	return checkPartitionSourceType(field, sourceType)
}

// checkNoUnknownTransform rejects writes against a spec containing an unknown
// partition transform. We can't compute partition values for it, so writing
// would produce null values under a field=<transform-name> dir that Java and
// PyIceberg can't read. The spec forbids committing against such a spec.
func checkNoUnknownTransform(spec *iceberg.PartitionSpec) error {
	if spec == nil {
		return nil
	}
	for _, f := range spec.Fields() {
		if _, ok := f.Transform.(iceberg.UnknownTransform); ok {
			return fmt.Errorf("%w: cannot write to a partition spec with unknown transform: %s", iceberg.ErrInvalidTransform, f.Transform)
		}
	}

	return nil
}

// checkNoUnknownTransformInSpecs applies checkNoUnknownTransform to every spec
// the given data files were written under. Delete writes target existing files,
// so the relevant spec is each file's own, which may be an older one.
func checkNoUnknownTransformInSpecs(meta Metadata, partitionContextByFilePath map[string]partitionContext) error {
	seen := make(map[int32]struct{}, len(partitionContextByFilePath))
	for _, pCtx := range partitionContextByFilePath {
		if _, ok := seen[pCtx.specID]; ok {
			continue
		}
		seen[pCtx.specID] = struct{}{}
		if err := checkNoUnknownTransform(meta.PartitionSpecByID(int(pCtx.specID))); err != nil {
			return err
		}
	}

	currentSpec := meta.PartitionSpec()

	return checkNoUnknownTransform(&currentSpec)
}

func recordsToDataFiles(ctx context.Context, rootLocation string, meta *MetadataBuilder, args recordWritingArgs) (ret iter.Seq2[iceberg.DataFile, error]) {
	spec, err := meta.CurrentSpec()
	if err == nil {
		err = checkNoUnknownTransform(spec)
	}
	if err != nil {
		return func(yield func(iceberg.DataFile, error) bool) {
			yield(nil, err)
		}
	}

	if args.counter == nil {
		args.counter = internal.Counter(0)
	}

	defer func() {
		if r := recover(); r != nil {
			var err error
			switch e := r.(type) {
			case error:
				err = fmt.Errorf("error encountered during file writing: %w", e)
			default:
				err = fmt.Errorf("error encountered during position delete file writing: %v", e)
			}
			ret = func(yield func(iceberg.DataFile, error) bool) {
				yield(nil, err)
			}
		}
	}()

	if args.writeUUID == nil {
		u := uuid.New()
		args.writeUUID = &u
	}

	targetFileSize := int64(meta.props.GetInt(WriteTargetFileSizeBytesKey,
		WriteTargetFileSizeBytesDefault))

	nameMapping := meta.CurrentSchema().NameMapping()
	taskSchema, err := ArrowSchemaToIcebergWithOptions(args.sc, ArrowToIcebergOptions{
		NameMapping:     nameMapping,
		TableSchema:     meta.CurrentSchema(),
		TableProperties: meta.props,
	})
	if err != nil {
		return func(yield func(iceberg.DataFile, error) bool) {
			yield(nil, err)
		}
	}

	factory, err := newWriterFactory(rootLocation, args, meta, taskSchema, targetFileSize, args.factoryOpts...)
	if err != nil {
		return func(yield func(iceberg.DataFile, error) bool) {
			yield(nil, err)
		}
	}

	if factory.currentSpec.IsUnpartitioned() {
		return unpartitionedWrite(ctx, factory, args.itr)
	}

	if args.clustered {
		return clusteredPartitionedWrite(ctx, factory.currentSpec, meta.CurrentSchema(), factory, args.itr)
	}

	partitionWriter := newPartitionedFanoutWriter(factory.currentSpec, meta.CurrentSchema(), args.itr, factory)
	workers := config.EnvConfig.MaxWorkers
	if args.maxWriteWorkers > 0 {
		workers = args.maxWriteWorkers
	}

	return partitionWriter.Write(ctx, workers)
}

func unpartitionedWrite(ctx context.Context, factory *writerFactory, records iter.Seq2[arrow.RecordBatch, error]) iter.Seq2[iceberg.DataFile, error] {
	outputCh := make(chan iceberg.DataFile, 1)
	errCh := make(chan error, 1)
	writerCtx, cancel := context.WithCancel(ctx)

	go func() {
		defer close(outputCh)
		defer factory.stopCount()

		writer := factory.newRollingDataWriter(writerCtx, "", nil, outputCh, factory.currentSpec)
		for rec, err := range records {
			if err != nil {
				errCh <- err
				close(errCh)
				writer.abortAndWait()

				return
			}

			if err := writer.Add(rec); err != nil {
				errCh <- err
				close(errCh)
				writer.abortAndWait()

				return
			}
		}
		if err := writer.closeAndWait(); err != nil {
			errCh <- err
		}
		close(errCh)
	}()

	return func(yield func(iceberg.DataFile, error) bool) {
		defer func() {
			for range outputCh {
			}
		}()
		defer cancel()
		for df := range outputCh {
			if !yield(df, nil) {
				return
			}
		}
		if err := <-errCh; err != nil {
			yield(nil, err)
		}
	}
}

type partitionContext struct {
	partitionData map[int]any
	specID        int32
}

func positionDeleteRecordsToDataFiles(ctx context.Context, rootLocation string, meta *MetadataBuilder, partitionContextByFilePath map[string]partitionContext, args recordWritingArgs) (ret iter.Seq2[iceberg.DataFile, error]) {
	if args.counter == nil {
		args.counter = internal.Counter(0)
	}

	defer func() {
		if r := recover(); r != nil {
			var err error
			switch e := r.(type) {
			case error:
				err = fmt.Errorf("error encountered during position delete file writing: %w", e)
			default:
				err = fmt.Errorf("error encountered during position delete file writing: %v", e)
			}
			ret = func(yield func(iceberg.DataFile, error) bool) {
				yield(nil, err)
			}
		}
	}()

	latestMetadata, err := meta.Build()
	if err != nil {
		return func(yield func(iceberg.DataFile, error) bool) {
			yield(nil, err)
		}
	}

	// Check the specs the targeted data files were written under, not just the
	// current one: a table that has since evolved past the unknown transform
	// still reaches this path through its historic specs.
	if err := checkNoUnknownTransformInSpecs(latestMetadata, partitionContextByFilePath); err != nil {
		return func(yield func(iceberg.DataFile, error) bool) {
			yield(nil, err)
		}
	}

	// V3+ tables write deletion vectors via Puffin regardless of partitioning,
	// matching the Java reference implementation, which hardcodes DV for v3 and
	// does not expose a property to opt out. The DV path threads each data
	// file's spec id and partition record through DVWriter so partitioned
	// outputs carry the correct manifest-entry partition.
	if latestMetadata.FormatVersion() >= 3 {
		return positionDeleteRecordsToDataFilesDV(ctx, rootLocation, args, latestMetadata, partitionContextByFilePath)
	}

	if args.writeUUID == nil {
		u := uuid.New()
		args.writeUUID = &u
	}

	targetFileSize := int64(meta.props.GetInt(WriteDeleteTargetFileSizeBytesKey,
		WriteDeleteTargetFileSizeBytesDefault))

	currentSpec := latestMetadata.PartitionSpec()
	// The unpartitioned writer stamps the current spec on every file, so it is
	// safe only when every target file was written under that spec.
	useUnpartitionedWriter := currentSpec.IsUnpartitioned()
	for _, partition := range partitionContextByFilePath {
		if int(partition.specID) != currentSpec.ID() {
			useUnpartitionedWriter = false

			break
		}
	}
	if useUnpartitionedWriter {
		cw := newConcurrentDataFileWriter(func(rootLocation string, fs iceio.WriteFileIO, meta *MetadataBuilder, props iceberg.Properties, opts ...dataFileWriterOption) (dataFileWriter, error) {
			return newPositionDeleteWriter(rootLocation, fs, meta, props, opts...)
		}, withSchemaSanitization(false))

		return cw.writeDeleteRecords(ctx, rootLocation, meta, iceberg.PositionalDeleteSchema, args, targetFileSize)
	}
	factory, err := newWriterFactory(rootLocation, args, meta, iceberg.PositionalDeleteSchema, targetFileSize,
		withContentType(iceberg.EntryContentPosDeletes),
		withFactoryFileSchema(iceberg.PositionalDeleteSchema))
	if err != nil {
		return func(yield func(iceberg.DataFile, error) bool) {
			yield(nil, err)
		}
	}

	partitionWriter := newPositionDeletePartitionedFanoutWriter(latestMetadata, partitionContextByFilePath, args.itr, factory)

	return partitionWriter.Write(ctx)
}

// positionDeleteRecordsToDataFilesDV produces deletion-vector Puffin output
// for v3+ tables. Each row's data file path must have an entry in
// partitionContextByFilePath: the (specID, partitionData) is captured on
// DVWriter.Load/AddPosition and lands on the output DataFile manifest entry, mirroring
// Java's BaseDVFileWriter, which keys deletes by (path, spec, partition).
// A missing entry is a programming error (the caller failed to pre-register
// every data file targeted by the delete) and surfaces as an error rather
// than silently producing a default-partition entry.
func positionDeleteRecordsToDataFilesDV(ctx context.Context, rootLocation string, args recordWritingArgs, metadata Metadata, partitionContextByFilePath map[string]partitionContext) iter.Seq2[iceberg.DataFile, error] {
	return func(yield func(iceberg.DataFile, error) bool) {
		writer := dv.NewDVWriter(args.fs, func(id int32) *iceberg.PartitionSpec {
			return metadata.PartitionSpecByID(int(id))
		})

		// Seed a file's existing deletes only after a new position is found for
		// it. A filter can select files from their stats even when no live row
		// matches; seeding those files eagerly would turn an empty delete into a
		// DV rewrite. The scan does not apply existing DVs, so skip positions
		// already present in the seed before deciding that a replacement is
		// needed.
		seededPaths := make(map[string]struct{}, len(args.existingDeletes))

		for batch, err := range args.itr {
			if err != nil {
				yield(nil, err)

				return
			}

			pathColumn := batch.Column(0)
			filePaths, err := tblutils.FilePathValues(pathColumn)
			if err != nil {
				yield(nil, err)

				return
			}
			positions := batch.Column(1).(*array.Int64)

			for i := range int(batch.NumRows()) {
				if i%positionalDeleteCancellationCheckInterval == 0 {
					if err := ctx.Err(); err != nil {
						yield(nil, err)

						return
					}
				}
				filePath, err := positionDeletePathAt(filePaths, pathColumn, i)
				if err != nil {
					yield(nil, err)

					return
				}
				pCtx, ok := partitionContextByFilePath[filePath]
				if !ok {
					yield(nil, fmt.Errorf("unexpected missing partition context for path %s", filePath))

					return
				}
				position := positions.Value(i)
				if position < 0 {
					yield(nil, fmt.Errorf("%w: invalid deletion position %d for %q: positions must be >= 0",
						iceberg.ErrInvalidArgument, position, filePath))

					return
				}
				bitmap := args.existingDeletes[filePath]
				if bitmap != nil && bitmap.Contains(uint64(position)) {
					continue
				}
				if _, ok := seededPaths[filePath]; !ok {
					// The writer and seededPaths outlive the batch's string buffer.
					filePath = strings.Clone(filePath)
					if bitmap != nil {
						writer.Load(filePath, bitmap, pCtx.specID, pCtx.partitionData)
					}
					seededPaths[filePath] = struct{}{}
				}
				if err := writer.AddPosition(filePath, position, pCtx.specID, pCtx.partitionData); err != nil {
					yield(nil, err)

					return
				}
			}
		}

		if len(seededPaths) == 0 {
			return
		}

		if args.writeUUID == nil {
			u := uuid.New()
			args.writeUUID = &u
		}
		location := rootLocation + "/data/" + fmt.Sprintf("00000-0-%s-deletes.puffin", *args.writeUUID)

		dataFiles, err := writer.Flush(ctx, location)
		if err != nil {
			yield(nil, err)

			return
		}

		for _, df := range dataFiles {
			if !yield(df, nil) {
				return
			}
		}
	}
}

func checkCRSString(rawCrs json.RawMessage) bool {
	b := bytes.TrimSpace(rawCrs)

	return len(b) > 0 && b[0] == '"'
}

func checkCRSJSON(rawCrs json.RawMessage) bool {
	b := bytes.TrimSpace(rawCrs)

	return len(b) > 0 && b[0] == '{'
}

// errWKT2CRSNotSupported is returned for WKT2:2019 CRS definitions, which this
// package does not support yet.
var errWKT2CRSNotSupported = errors.New("CRS type wkt2:2019 not supported")

// errPROJJSONStringCRSNotSupported is returned for projjson-typed string CRS
// values, which this package does not support yet.
var errPROJJSONStringCRSNotSupported = errors.New("CRS type projjson not supported for string CRS")

// isWKT2CRSString reports whether crs looks like a WKT2 (ISO 19162) CRS
// definition. It is a best-effort heuristic used only to surface the clearer
// errWKT2CRSNotSupported message. The list covers the WKT2:2019 CRS keywords
// and their long forms.
func isWKT2CRSString(crs string) bool {
	upper := strings.ToUpper(strings.TrimSpace(crs))

	for _, prefix := range []string{
		"BOUNDCRS[",
		"COMPOUNDCRS[",
		"COORDINATEMETADATA[",
		"COORDINATEOPERATION[",
		"CRS[",
		"DERIVEDPROJCRS[",
		"ENGCRS[",
		"ENGINEERINGCRS[",
		"GEODCRS[",
		"GEODETICCRS[",
		"GEOGCRS[",
		"GEOGRAPHICCRS[",
		"PARAMETRICCRS[",
		"PROJCRS[",
		"PROJECTEDCRS[",
		"TIMECRS[",
		"VERTCRS[",
		"VERTICALCRS[",
	} {
		if strings.HasPrefix(upper, prefix) {
			return true
		}
	}

	return false
}

// geoArrowCRSToIcebergCRS maps GeoArrow CRS metadata to an Iceberg CRS string.
// Absent CRS metadata means the default CRS OGC:CRS84, matching the Parquet
// geospatial spec and Iceberg's default geometry/geography types.
func geoArrowCRSToIcebergCRS(meta geoarrow.Metadata) (string, error) {
	if len(meta.CRS) == 0 {
		return iceberg.DefaultGeoCRS, nil
	}

	switch {
	case checkCRSString(meta.CRS):
		var crs string

		if err := json.Unmarshal(meta.CRS, &crs); err != nil {
			return "", fmt.Errorf("invalid geoarrow CRS metadata: %w", err)
		}
		if crs == "" {
			return "", errors.New("unsupported CRS: empty string CRS")
		}

		if strings.EqualFold(crs, iceberg.DefaultGeoCRS) || strings.EqualFold(crs, "EPSG:4326") {
			return iceberg.DefaultGeoCRS, nil
		}

		switch meta.CRSType {
		case geoarrow.CRSTypePROJJSON:
			return "", errPROJJSONStringCRSNotSupported
		case geoarrow.CRSTypeWKT22019:
			return "", errWKT2CRSNotSupported
		default:
			// Unset, AuthorityCode, SRID, and future CRSType values continue to
			// the string-shape checks below.
		}

		if isWKT2CRSString(crs) {
			return "", errWKT2CRSNotSupported
		}
		if meta.CRSType == geoarrow.CRSTypeSRID {
			// Some writers store the identifier already prefixed; don't prefix twice.
			if strings.HasPrefix(strings.ToLower(crs), "srid:") {
				return crs, nil
			}

			return "srid:" + crs, nil
		}

		// Bare or unrecognized string CRS values are opaque identifiers per the
		// Iceberg type contract; preserve them for read/write compatibility.
		return crs, nil
	case checkCRSJSON(meta.CRS):
		if meta.CRSType == geoarrow.CRSTypePROJJSON {
			return "", errors.New("unsupported CRS: projjson metadata requires table schema and properties to recover the Iceberg CRS reference")
		}

		var crs map[string]json.RawMessage

		if err := json.Unmarshal(meta.CRS, &crs); err != nil {
			return "", fmt.Errorf("invalid geoarrow CRS metadata: %w", err)
		}

		idRaw, ok := crs["id"]
		if !ok || len(idRaw) == 0 {
			return "", errors.New("unsupported CRS: missing id")
		}

		var id map[string]json.RawMessage
		if err := json.Unmarshal(idRaw, &id); err != nil {
			return "", fmt.Errorf("unsupported CRS: invalid id: %w", err)
		}

		var authority string
		authorityRaw, ok := id["authority"]
		if !ok || len(authorityRaw) == 0 {
			return "", errors.New("unsupported CRS: missing id.authority")
		}
		if err := json.Unmarshal(authorityRaw, &authority); err != nil {
			return "", fmt.Errorf("unsupported CRS: invalid id.authority: %w", err)
		}
		if authority == "" {
			return "", errors.New("unsupported CRS: empty id.authority")
		}

		codeRaw := id["code"]
		if len(codeRaw) == 0 {
			return "", errors.New("unsupported CRS: missing id.code")
		}

		var code string
		if err := json.Unmarshal(codeRaw, &code); err != nil {
			var codeNum json.Number
			if err := json.Unmarshal(codeRaw, &codeNum); err != nil {
				return "", fmt.Errorf("unsupported CRS: invalid id.code: %w", err)
			}
			code = codeNum.String()
		}
		if code == "" {
			return "", errors.New("unsupported CRS: empty id.code")
		}

		authorityCode := authority + ":" + code
		if strings.EqualFold(authorityCode, iceberg.DefaultGeoCRS) || strings.EqualFold(authorityCode, "EPSG:4326") {
			return iceberg.DefaultGeoCRS, nil
		}

		return authorityCode, nil
	default:
		return "", errors.New("unsupported CRS: CRS must either be omitted, a string, or a JSON object")
	}
}

func (c convertToIceberg) geoArrowMetadataToIcebergType(meta geoarrow.Metadata) (iceberg.Type, error) {
	crs, err := c.geoArrowCRSToIcebergCRS(meta)
	if err != nil {
		return nil, err
	}

	return geoArrowMetadataToIcebergTypeWithCRS(meta, crs)
}

func (c convertToIceberg) geoArrowCRSToIcebergCRS(meta geoarrow.Metadata) (string, error) {
	if meta.CRSType != geoarrow.CRSTypePROJJSON || !checkCRSJSON(meta.CRS) {
		return geoArrowCRSToIcebergCRS(meta)
	}

	fieldID, ok := c.currentFieldID()
	if !ok {
		return "", errors.New("unsupported CRS: projjson metadata requires field IDs to recover the Iceberg CRS reference")
	}

	return projJSONCRSFromTable(fieldID, meta.CRS, c.tableSchema, c.tableProperties)
}

func geoArrowMetadataToIcebergTypeWithCRS(meta geoarrow.Metadata, crs string) (iceberg.Type, error) {
	// Missing GeoArrow edges use the planar default, matching arrow-rs
	// geoarrow.wkb reads. PyIceberg-authored geography files may omit edges,
	// which is an interop gap: Arrow metadata alone cannot distinguish those
	// geography columns from Geometry here.
	switch meta.Edges {
	case geoarrow.EdgePlanar:
		return iceberg.GeometryTypeOf(crs)
	case geoarrow.EdgeVincenty, geoarrow.EdgeKarney, geoarrow.EdgeThomas, geoarrow.EdgeAndoyer, geoarrow.EdgeSpherical:
		return iceberg.GeographyTypeOf(crs, string(meta.Edges))
	default:
		return nil, fmt.Errorf("unsupported geoarrow edges %q", meta.Edges)
	}
}

var authorityCodeCRS = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]*:[A-Za-z0-9_.-]+$`)

// icebergCRSToGeoArrowMetadata converts an Iceberg CRS string to GeoArrow
// metadata. props is used only for projjson:<property> references, where the
// property value supplies the PROJJSON document embedded into GeoArrow metadata.
func icebergCRSToGeoArrowMetadata(crs string, props iceberg.Properties) (geoarrow.Metadata, error) {
	lowerCRS := strings.ToLower(crs)
	if strings.HasPrefix(lowerCRS, "srid:") {
		id := crs[len("srid:"):]

		raw, _ := json.Marshal(id) //nolint:errcheck // Marshalling a string can't fail

		return geoarrow.Metadata{
			CRS:     raw,
			CRSType: geoarrow.CRSTypeSRID,
		}, nil
	}

	if strings.HasPrefix(lowerCRS, "projjson:") {
		// The scheme is case-insensitive, but the table property key is not.
		propKey := strings.TrimSpace(crs[len("projjson:"):])
		if propKey == "" {
			return geoarrow.Metadata{}, fmt.Errorf("%w: projjson CRS missing table property key", iceberg.ErrInvalidSchema)
		}
		if props == nil {
			return geoarrow.Metadata{}, fmt.Errorf("%w: projjson CRS %q could not be resolved from table properties", iceberg.ErrInvalidSchema, crs)
		}

		projjson, ok := props[propKey]
		if !ok || strings.TrimSpace(projjson) == "" {
			return geoarrow.Metadata{}, fmt.Errorf("%w: projjson CRS %q references missing table property %q", iceberg.ErrInvalidSchema, crs, propKey)
		}

		raw := json.RawMessage(projjson)
		if !json.Valid(raw) {
			return geoarrow.Metadata{}, fmt.Errorf("%w: projjson CRS table property %q is not valid JSON", iceberg.ErrInvalidSchema, propKey)
		}

		return geoarrow.Metadata{
			CRS:     raw,
			CRSType: geoarrow.CRSTypePROJJSON,
		}, nil
	}

	var raw []byte

	if lowerCRS == "epsg:4326" {
		// collapse EPSG:4326 to OGC:CRS84
		raw, _ = json.Marshal(iceberg.DefaultGeoCRS) //nolint:errcheck // Marshalling a string can't fail
	} else {
		raw, _ = json.Marshal(crs) //nolint:errcheck // Marshalling a string can't fail
	}

	meta := geoarrow.Metadata{CRS: raw}
	if authorityCodeCRS.MatchString(crs) {
		meta.CRSType = geoarrow.CRSTypeAuthorityCode
	}

	return meta, nil
}

func projJSONCRSFromTable(fieldID int, rawCRS json.RawMessage, tableSchema *iceberg.Schema, props iceberg.Properties) (string, error) {
	if tableSchema == nil || props == nil {
		return "", errors.New("unsupported CRS: projjson metadata requires table schema and properties to recover the Iceberg CRS reference")
	}

	field, ok := tableSchema.FindFieldByID(fieldID)
	if !ok {
		return "", fmt.Errorf("unsupported CRS: projjson field id %d not found in table schema", fieldID)
	}

	var crs string
	switch typ := field.Type.(type) {
	case iceberg.GeometryType:
		crs = typ.CRS()
	case iceberg.GeographyType:
		crs = typ.CRS()
	default:
		return "", fmt.Errorf("unsupported CRS: table field id %d is %s, not a geo type", fieldID, field.Type)
	}

	if !strings.HasPrefix(strings.ToLower(crs), "projjson:") {
		return "", fmt.Errorf("unsupported CRS: table field id %d has CRS %q, not a projjson reference", fieldID, crs)
	}

	propKey := strings.TrimSpace(crs[len("projjson:"):])
	if propKey == "" {
		return "", fmt.Errorf("%w: projjson CRS missing table property key", iceberg.ErrInvalidSchema)
	}

	projjson, ok := props[propKey]
	if !ok || strings.TrimSpace(projjson) == "" {
		return "", fmt.Errorf("%w: projjson CRS %q references missing table property %q", iceberg.ErrInvalidSchema, crs, propKey)
	}

	if !json.Valid([]byte(projjson)) {
		return "", fmt.Errorf("%w: projjson CRS table property %q is not valid JSON", iceberg.ErrInvalidSchema, propKey)
	}

	if !jsonEqual(rawCRS, []byte(projjson)) {
		return "", fmt.Errorf("unsupported CRS: projjson metadata for field id %d does not match table property %q", fieldID, propKey)
	}

	return crs, nil
}

func jsonEqual(lhs, rhs []byte) bool {
	var lhsCompact, rhsCompact bytes.Buffer
	if err := json.Compact(&lhsCompact, lhs); err != nil {
		return false
	}
	if err := json.Compact(&rhsCompact, rhs); err != nil {
		return false
	}

	return bytes.Equal(lhsCompact.Bytes(), rhsCompact.Bytes())
}
