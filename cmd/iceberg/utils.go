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

package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func parseProperties(propStr string) (iceberg.Properties, error) {
	if propStr == "" {
		return iceberg.Properties{}, nil
	}
	props := make(iceberg.Properties)
	pairs := strings.SplitSeq(propStr, ",")

	for pair := range pairs {
		parts := strings.SplitN(strings.TrimSpace(pair), "=", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid property pair: %s (expected key=value)", pair)
		}
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		if key == "" {
			return nil, fmt.Errorf("property key cannot be empty in: %s", pair)
		}
		props[key] = value
	}

	return props, nil
}

func parsePartitionSpec(specStr string, schema *iceberg.Schema) (*iceberg.PartitionSpec, error) {
	if schema == nil {
		return nil, errors.New("schema is required for partition spec parsing")
	}

	if specStr == "" {
		return iceberg.UnpartitionedSpec, nil
	}

	fields := strings.Split(specStr, ",")
	opts := make([]iceberg.PartitionOption, 0)
	nextFieldID := iceberg.PartitionDataIDStart

	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}

		fieldID := nextFieldID
		nextFieldID++
		opt, err := partitionFieldOption(field, schema, &fieldID)
		if err != nil {
			return nil, fmt.Errorf("partition field %q: %w", field, err)
		}
		opts = append(opts, func(p *iceberg.PartitionSpec) error {
			if err := opt(p); err != nil {
				return fmt.Errorf("partition field %q: %w", field, err)
			}

			return nil
		})
	}
	if len(opts) == 0 {
		return iceberg.UnpartitionedSpec, nil
	}
	spec, err := iceberg.NewPartitionSpecOpts(opts...)
	if err != nil {
		return nil, err
	}

	return &spec, nil
}

// partitionFieldOption parses one --partition-spec entry: a column name, or a
// transform wrapping one, such as day(ts) or bucket[16](id).
func partitionFieldOption(entry string, schema *iceberg.Schema, fieldID *int) (iceberg.PartitionOption, error) {
	name, rest, wrapped := strings.Cut(entry, "(")
	// A column may itself have parentheses in its name.
	if _, isColumn := schema.FindFieldByName(entry); isColumn || !wrapped {
		return iceberg.AddPartitionFieldByName(entry, entry, iceberg.IdentityTransform{}, schema, fieldID), nil
	}

	column, closed := strings.CutSuffix(rest, ")")
	if !closed {
		return nil, errors.New("missing closing parenthesis")
	}
	column = strings.TrimSpace(column)
	name = strings.TrimSpace(name)

	transform, err := iceberg.ParseTransform(name)
	if err != nil {
		return nil, err
	}
	if _, unknown := transform.(iceberg.UnknownTransform); unknown {
		return nil, fmt.Errorf("unknown transform %q", name)
	}
	// void partitions every row to null, so the column would not partition the table.
	if _, void := transform.(iceberg.VoidTransform); void {
		return nil, fmt.Errorf("unsupported transform %q", name)
	}

	source, ok := schema.FindFieldByName(column)
	if !ok {
		return nil, fmt.Errorf("cannot find source column with name: %s in schema", column)
	}
	target, err := iceberg.GeneratePartitionFieldName(schema, iceberg.PartitionField{
		SourceIDs: []int{source.ID},
		Transform: transform,
	})
	if err != nil {
		return nil, err
	}

	return iceberg.AddPartitionFieldByName(column, target, transform, schema, fieldID), nil
}

func parseSortOrder(sortStr string, schema *iceberg.Schema) (table.SortOrder, error) {
	if schema == nil {
		return table.UnsortedSortOrder, errors.New("schema is required for sort order parsing")
	}

	if sortStr == "" {
		return table.UnsortedSortOrder, nil
	}

	fields := strings.Split(sortStr, ",")
	var sortFields []table.SortField
	seenSourceIDs := make(map[int]struct{}, len(fields))

	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			return table.UnsortedSortOrder, errors.New("sort field name cannot be empty")
		}
		parts := strings.Split(field, ":")
		if len(parts) > 3 {
			return table.UnsortedSortOrder, fmt.Errorf(
				"invalid sort field %q: expected field[:direction[:null-order]]", field)
		}

		fieldName := strings.TrimSpace(parts[0])
		if fieldName == "" {
			return table.UnsortedSortOrder, errors.New("sort field name cannot be empty")
		}
		sourceField, ok := schema.FindFieldByName(fieldName)
		if !ok {
			return table.UnsortedSortOrder, fmt.Errorf("sort field %q not found in schema", fieldName)
		}
		if _, ok := seenSourceIDs[sourceField.ID]; ok {
			return table.UnsortedSortOrder, fmt.Errorf("duplicate sort field %q", fieldName)
		}
		seenSourceIDs[sourceField.ID] = struct{}{}

		direction := "asc" // default value
		var nullOrder table.NullOrder

		if len(parts) > 1 {
			direction = strings.TrimSpace(parts[1])
		}

		var sortDirection table.SortDirection

		switch strings.ToLower(direction) {
		case "asc":
			sortDirection = table.SortASC
		case "desc":
			sortDirection = table.SortDESC
		default:
			return table.UnsortedSortOrder, fmt.Errorf("invalid sort direction: %s", direction)
		}

		// Parse null order
		if len(parts) > 2 {
			nullOrderStr := strings.TrimSpace(parts[2])
			switch strings.ToLower(nullOrderStr) {
			case "nulls-first":
				nullOrder = table.NullsFirst
			case "nulls-last":
				nullOrder = table.NullsLast
			default:
				return table.UnsortedSortOrder, fmt.Errorf("invalid null order: %s", nullOrderStr)
			}
		} else {
			if sortDirection == table.SortDESC {
				nullOrder = table.NullsLast
			} else {
				nullOrder = table.NullsFirst
			}
		}
		sortFields = append(sortFields, table.SortField{
			SourceIDs: []int{sourceField.ID},
			Transform: iceberg.IdentityTransform{},
			Direction: sortDirection,
			NullOrder: nullOrder,
		})
	}
	if len(sortFields) == 0 {
		return table.UnsortedSortOrder, nil
	}

	sortOrder, err := table.NewSortOrder(
		table.InitialSortOrderID,
		sortFields,
	)
	if err != nil {
		return table.UnsortedSortOrder, err
	}
	if err := sortOrder.CheckCompatibility(schema); err != nil {
		return table.UnsortedSortOrder, err
	}

	return sortOrder, nil
}
