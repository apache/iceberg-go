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
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/davecgh/go-spew/spew"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func schema() iceberg.Schema {
	return *iceberg.NewSchema(
		0,
		iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "y", Type: iceberg.PrimitiveTypes.Int64, Required: true, Doc: "comment"},
		iceberg.NestedField{ID: 3, Name: "z", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
}

func sortOrder() SortOrder {
	// TODO: rust has a constructor for SortOrder which checks for compat to schema
	newSortOrder, err := NewSortOrder(
		1,
		[]SortField{
			{
				SourceIDs: []int{3},
				Direction: SortDESC,
				NullOrder: NullsFirst,
				Transform: iceberg.BucketTransform{NumBuckets: 4},
			},
		},
	)
	if err != nil {
		panic(err)
	}

	return newSortOrder
}

func partitionSpec() iceberg.PartitionSpec {
	return iceberg.NewPartitionSpecID(0,
		iceberg.PartitionField{
			SourceIDs: []int{2},
			Name:      "y",
			Transform: iceberg.IdentityTransform{},
		},
	)
}

func builderWithoutChanges(formatVersion int) MetadataBuilder {
	tableSchema := schema()
	partitionSpec := partitionSpec()
	sortOrder := sortOrder()

	builder, err := NewMetadataBuilder(formatVersion)
	if err != nil {
		panic(err)
	}
	if err = builder.SetLoc("s3://bucket/test/location"); err != nil {
		panic(err)
	}
	if err = builder.AddSchema(&tableSchema); err != nil {
		panic(err)
	}
	if err = builder.SetCurrentSchemaID(-1); err != nil {
		panic(err)
	}
	if err = builder.AddSortOrder(&sortOrder); err != nil {
		panic(err)
	}
	if err = builder.SetDefaultSortOrderID(-1); err != nil {
		panic(err)
	}
	if err = builder.AddPartitionSpec(&partitionSpec, true); err != nil {
		panic(err)
	}
	if err = builder.SetDefaultSpecID(-1); err != nil {
		panic(err)
	}

	meta, err := builder.Build()
	if err != nil {
		panic(err)
	}
	builder, err = MetadataBuilderFromBase(meta, "s3://bucket/test/location/metadata/metadata1.json")
	if err != nil {
		panic(err)
	}

	return *builder
}

func freshMetadataBuilder(t *testing.T, formatVersion int) *MetadataBuilder {
	t.Helper()

	tableSchema := schema()
	partitionSpec := partitionSpec()
	sortOrder := sortOrder()

	builder, err := NewMetadataBuilder(formatVersion)
	require.NoError(t, err)
	require.NoError(t, builder.SetLoc("s3://bucket/test/location"))
	require.NoError(t, builder.AddSchema(&tableSchema))
	require.NoError(t, builder.SetCurrentSchemaID(-1))
	require.NoError(t, builder.AddSortOrder(&sortOrder))
	require.NoError(t, builder.SetDefaultSortOrderID(-1))
	require.NoError(t, builder.AddPartitionSpec(&partitionSpec, true))
	require.NoError(t, builder.SetDefaultSpecID(-1))
	require.Nil(t, builder.base, "builder from NewMetadataBuilder must have no base metadata")

	return builder
}

func freshBuilderSnapshot(snapshotID int64, parentSnapshotID *int64, sequenceNumber, timestampMs int64) Snapshot {
	schemaID := 0

	return Snapshot{
		SnapshotID:       snapshotID,
		ParentSnapshotID: parentSnapshotID,
		SequenceNumber:   sequenceNumber,
		TimestampMs:      timestampMs,
		ManifestList:     fmt.Sprintf("/snap-%d.avro", snapshotID),
		Summary:          &Summary{Operation: OpAppend, Properties: map[string]string{}},
		SchemaID:         &schemaID,
	}
}

func TestBuildUnpartitionedUnsorted(t *testing.T) {
	TestLocation := "file:///tmp/iceberg-test"
	tableSchema := schema()
	partitionSpec := iceberg.NewPartitionSpecID(0)

	builder, err := NewMetadataBuilder(2)
	require.NoError(t, err)
	require.NoError(t, builder.SetFormatVersion(2))
	require.NoError(t, builder.AddSchema(&tableSchema))
	require.NoError(t, builder.SetCurrentSchemaID(-1))
	require.NoError(t, builder.AddSortOrder(&UnsortedSortOrder))
	require.NoError(t, builder.SetDefaultSortOrderID(-1))
	require.NoError(t, builder.AddPartitionSpec(&partitionSpec, true))
	require.NoError(t, builder.SetDefaultSpecID(-1))
	require.NoError(t, builder.SetLoc(TestLocation))

	meta, err := builder.Build()

	require.NoError(t, err)
	require.NotNil(t, meta)

	require.Equal(t, 2, meta.FormatVersion())
	require.Equal(t, TestLocation, meta.Location())
	require.Equal(t, 0, meta.CurrentSchema().ID)
	require.Equal(t, 0, meta.DefaultPartitionSpec())
	require.Equal(t, 0, meta.DefaultSortOrder())
	require.Equal(t, 999, *meta.LastPartitionSpecID())
	require.Equal(t, 3, meta.LastColumnID())
	require.Equal(t, 0, len(meta.Snapshots()))
	require.Nil(t, meta.CurrentSnapshot())
	for range meta.Refs() {
		t.Fatalf("refs should be empty.")
	}
	require.Equal(t, len(meta.Properties()), 0)
	for range meta.PreviousFiles() {
		t.Fatalf("metadata log should be empty.")
	}
	require.Equal(t, meta.LastSequenceNumber(), int64(0))
	require.Equal(t, meta.LastColumnID(), 3)
}

func TestReassignIds(t *testing.T) {
	TestLocation := "file:///tmp/iceberg-test"
	schema := iceberg.NewSchema(10, iceberg.NestedField{
		ID:       11,
		Name:     "a",
		Type:     iceberg.PrimitiveTypes.Int64,
		Required: true,
	}, iceberg.NestedField{
		ID:       12,
		Name:     "b",
		Type:     iceberg.PrimitiveTypes.Int64,
		Required: true,
	}, iceberg.NestedField{
		ID:   13,
		Name: "struct",
		Type: iceberg.NewStructType(
			iceberg.NestedField{
				Type:     iceberg.PrimitiveTypes.Int64,
				ID:       14,
				Name:     "nested",
				Required: true,
			},
		),
		Required: true,
	},
		iceberg.NestedField{
			ID:       15,
			Name:     "c",
			Type:     iceberg.PrimitiveTypes.Int64,
			Required: true,
		})

	spec, err := iceberg.NewPartitionSpecOpts(iceberg.WithSpecID(20),
		iceberg.AddPartitionFieldByName("a", "a", iceberg.IdentityTransform{}, schema, nil),
		iceberg.AddPartitionFieldByName("struct.nested", "nested_partition", iceberg.IdentityTransform{}, schema, nil))

	require.NoError(t, err)

	sortOrder, err := NewSortOrder(10, []SortField{
		{
			SourceIDs: []int{11},
			Transform: iceberg.IdentityTransform{},
			Direction: SortASC,
			NullOrder: NullsFirst,
		},
	})
	require.NoError(t, err)
	meta, err := NewMetadata(
		schema,
		&spec,
		sortOrder,
		TestLocation,
		map[string]string{})

	require.NoError(t, err)
	require.NotNil(t, meta)

	expectedSchema := iceberg.NewSchema(0, iceberg.NestedField{
		ID:       1,
		Name:     "a",
		Type:     iceberg.PrimitiveTypes.Int64,
		Required: true,
	}, iceberg.NestedField{
		ID:       2,
		Name:     "b",
		Type:     iceberg.PrimitiveTypes.Int64,
		Required: true,
	}, iceberg.NestedField{
		ID:   3,
		Name: "struct",
		Type: iceberg.NewStructType(
			iceberg.NestedField{
				Type:     iceberg.PrimitiveTypes.Int64,
				ID:       5,
				Name:     "nested",
				Required: true,
			},
		),
		Required: true,
	},
		iceberg.NestedField{
			ID:       4,
			Name:     "c",
			Type:     iceberg.PrimitiveTypes.Int64,
			Required: true,
		})
	id := 1000
	fieldID := 1001
	expectedSpec, err := iceberg.NewPartitionSpecOpts(iceberg.WithSpecID(0),
		iceberg.AddPartitionFieldByName("a", "a", iceberg.IdentityTransform{}, expectedSchema, &id),
		iceberg.AddPartitionFieldByName("struct.nested", "nested_partition", iceberg.IdentityTransform{}, expectedSchema, &fieldID))

	require.NoError(t, err)

	expectedSortOrder, err := NewSortOrder(1, []SortField{
		{
			SourceIDs: []int{1},
			Transform: iceberg.IdentityTransform{},
			Direction: SortASC,
			NullOrder: NullsFirst,
		},
	})
	require.NoError(t, err)

	require.True(t, expectedSchema.Equals(meta.Schemas()[0]))
	require.True(t, expectedSpec.Equals(meta.PartitionSpecs()[0]))
	require.True(t, expectedSortOrder.Equals(meta.SortOrders()[0]))
}

func TestAddRemovePartitionSpec(t *testing.T) {
	builder := builderWithoutChanges(2)
	builderRef := &builder
	i := 1000
	addedSpec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(10),
		iceberg.AddPartitionFieldBySourceID(2, "y", iceberg.IdentityTransform{}, builder.schemaList[0], &i),
		iceberg.AddPartitionFieldBySourceID(3, "z", iceberg.IdentityTransform{}, builder.schemaList[0], nil))
	require.NoError(t, err)

	err = builderRef.AddPartitionSpec(&addedSpec, false)
	require.NoError(t, err)
	metadata, err := builderRef.Build()
	require.NoError(t, err)
	require.NotNil(t, metadata)

	i2 := 1001
	expectedSpec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldBySourceID(2, "y", iceberg.IdentityTransform{}, builder.schemaList[0], &i),
		iceberg.AddPartitionFieldBySourceID(3, "z", iceberg.IdentityTransform{}, builder.schemaList[0], &i2))
	require.NoError(t, err)
	require.Equal(t, metadata.DefaultPartitionSpec(), 0)
	require.Equal(t, *metadata.LastPartitionSpecID(), i2)
	found := false
	for _, part := range metadata.PartitionSpecs() {
		if part.ID() == 1 {
			found = true
			require.True(t, part.Equals(expectedSpec), "expected partition spec to match added spec")
		}
	}
	require.True(t, found, "expected partition spec to be added")

	newBuilder, err := MetadataBuilderFromBase(metadata, "")
	require.NoError(t, err)
	// Remove the spec
	require.NoError(t, newBuilder.RemovePartitionSpecs([]int{1, 99}))
	newBuild, err := newBuilder.Build()
	require.NoError(t, err)
	require.NotNil(t, newBuild)
	require.Len(t, newBuilder.updates, 1)
	require.Equal(t, []int{1}, newBuilder.updates[0].(*removeSpecUpdate).SpecIds)
	require.Len(t, newBuild.PartitionSpecs(), 1)
	_, err = newBuilder.GetSpecByID(1)
	require.ErrorIs(t, err, ErrPartitionSpecNotFound)
	require.ErrorContains(t, err, "id 1")
}

func TestAddPartitionSpecAllocatesAfterHistoricalFieldID(t *testing.T) {
	data := strings.Replace(ExampleTableMetadataV2,
		`"last-partition-id": 1000`, `"last-partition-id": 999`, 1)
	require.Contains(t, data, `"last-partition-id": 999`)

	metadata, err := ParseMetadataBytes([]byte(data))
	require.NoError(t, err)

	for _, tt := range []struct {
		name        string
		dropCounter bool
	}{
		{name: "stale counter"},
		{name: "nil counter", dropCounter: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			builder, err := MetadataBuilderFromBase(metadata, "")
			require.NoError(t, err)
			if tt.dropCounter {
				builder.lastPartitionID = nil
			}

			addedSpec, err := iceberg.NewPartitionSpecOpts(
				iceberg.WithSpecID(1),
				iceberg.AddPartitionFieldBySourceID(1, "x_bucket", iceberg.BucketTransform{NumBuckets: 16}, builder.CurrentSchema(), nil),
			)
			require.NoError(t, err)
			require.NoError(t, builder.AddPartitionSpec(&addedSpec, false))

			rebuilt, err := builder.Build()
			require.NoError(t, err)
			added := rebuilt.PartitionSpecByID(1)
			require.NotNil(t, added)
			require.Equal(t, 1, added.NumFields())
			assert.Equal(t, 1001, added.Field(0).FieldID)
			require.NotNil(t, rebuilt.LastPartitionSpecID())
			assert.Equal(t, 1001, *rebuilt.LastPartitionSpecID())
		})
	}
}

func TestAddEmptyPartitionSpecRepairsStaleLastPartitionID(t *testing.T) {
	data := strings.Replace(ExampleTableMetadataV2,
		`"last-partition-id": 1000`, `"last-partition-id": 999`, 1)
	require.Contains(t, data, `"last-partition-id": 999`)

	metadata, err := ParseMetadataBytes([]byte(data))
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(metadata, "")
	require.NoError(t, err)

	emptySpec := iceberg.NewPartitionSpecID(1)
	require.NoError(t, builder.AddPartitionSpec(&emptySpec, false))

	rebuilt, err := builder.Build()
	require.NoError(t, err)
	require.NotNil(t, rebuilt.LastPartitionSpecID())
	assert.Equal(t, 1000, *rebuilt.LastPartitionSpecID())
}

func TestRemovePartitionSpecsNoMatchDoesNotUpdate(t *testing.T) {
	for _, count := range []int{1, 2, 8, 9, 16, 17, 32, 33, 64} {
		t.Run(fmt.Sprintf("requested=%d", count), func(t *testing.T) {
			builder := builderWithoutChanges(2)
			originalSpecs := slices.Clone(builder.specs)
			requested := make([]int, count)
			for i := range requested {
				requested[i] = 99 + i
			}

			require.NoError(t, builder.RemovePartitionSpecs(requested))
			require.Empty(t, builder.updates)
			require.Equal(t, originalSpecs, builder.specs)
		})
	}
}

func TestRemovePartitionSpecsSingleID(t *testing.T) {
	for _, id := range []int{1, 7} {
		t.Run(fmt.Sprintf("id=%d", id), func(t *testing.T) {
			builder := MetadataBuilder{
				specs: []iceberg.PartitionSpec{
					iceberg.NewPartitionSpecID(1),
					iceberg.NewPartitionSpecID(4),
					iceberg.NewPartitionSpecID(7),
				},
				defaultSpecID: 4,
			}

			require.NoError(t, builder.RemovePartitionSpecs([]int{id}))
			require.Len(t, builder.specs, 2)
			if id == 1 {
				require.Equal(t, []int{4, 7}, []int{builder.specs[0].ID(), builder.specs[1].ID()})
			} else {
				require.Equal(t, []int{1, 4}, []int{builder.specs[0].ID(), builder.specs[1].ID()})
			}
			require.Equal(t, 4, builder.defaultSpecID)
			require.Len(t, builder.updates, 1)
			require.Equal(t, []int{id}, builder.updates[0].(*removeSpecUpdate).SpecIds)
		})
	}
}

func TestRemovePartitionSpecsEmptyDoesNotUpdate(t *testing.T) {
	builder := builderWithoutChanges(2)

	require.NoError(t, builder.RemovePartitionSpecs(nil))
	require.Empty(t, builder.updates)
	require.Len(t, builder.specs, 1)
}

func TestRemovePartitionSpecsPreservesStoredOrderAndIgnoresDuplicates(t *testing.T) {
	for _, count := range []int{4, 8, 9, 16, 17, 32, 33, 64} {
		t.Run(fmt.Sprintf("requested=%d", count), func(t *testing.T) {
			builder := MetadataBuilder{
				specs: []iceberg.PartitionSpec{
					iceberg.NewPartitionSpecID(4),
					iceberg.NewPartitionSpecID(1),
					iceberg.NewPartitionSpecID(8),
					iceberg.NewPartitionSpecID(7),
					iceberg.NewPartitionSpecID(2),
				},
				defaultSpecID: 4,
			}
			requested := []int{7, 1, 7, 123}
			for len(requested) < count {
				requested = append(requested, 123+len(requested))
			}

			require.NoError(t, builder.RemovePartitionSpecs(requested))
			require.Len(t, builder.specs, 3)
			require.Equal(t, []int{4, 8, 2}, []int{builder.specs[0].ID(), builder.specs[1].ID(), builder.specs[2].ID()})
			require.Len(t, builder.updates, 1)
			// Preserve the existing Go payload: only IDs found in metadata, in stored order.
			require.Equal(t, []int{1, 7}, builder.updates[0].(*removeSpecUpdate).SpecIds)
		})
	}
}

func TestRemovePartitionSpecsProtectsDefaultSpecBeforeMutation(t *testing.T) {
	for _, count := range []int{3, 8, 9, 16, 17, 32, 33, 64} {
		t.Run(fmt.Sprintf("requested=%d", count), func(t *testing.T) {
			builder := MetadataBuilder{
				specs: []iceberg.PartitionSpec{
					iceberg.NewPartitionSpecID(1),
					iceberg.NewPartitionSpecID(2),
				},
				defaultSpecID: 2,
			}
			originalSpecs := slices.Clone(builder.specs)
			requested := make([]int, count)
			for i := range requested {
				requested[i] = 1
			}
			requested[len(requested)-1] = 2

			err := builder.RemovePartitionSpecs(requested)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, "can't remove default partition spec with id 2")
			require.Equal(t, originalSpecs, builder.specs)
			require.Empty(t, builder.updates)
		})
	}
}

func TestSetDefaultPartitionSpec(t *testing.T) {
	builder := builderWithoutChanges(2)
	curSchema, err := builder.GetSchemaByID(builder.currentSchemaID)
	require.NoError(t, err)
	// Add a partition spec
	addedSpec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(10),
		iceberg.AddPartitionFieldBySourceID(1, "y_bucket[2]", iceberg.BucketTransform{NumBuckets: 2}, curSchema, nil))
	require.NoError(t, err)
	require.NoError(t, builder.AddPartitionSpec(&addedSpec, false))
	require.NoError(t, builder.SetDefaultSpecID(-1))

	id := 1001
	expectedSpec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(1),
		iceberg.AddPartitionFieldBySourceID(1, "y_bucket[2]", iceberg.BucketTransform{NumBuckets: 2}, curSchema, &id))
	require.NoError(t, err)
	require.True(t, builder.HasChanges())
	require.Equal(t, len(builder.updates), 2)
	require.True(t, builder.updates[0].(*addPartitionSpecUpdate).Spec.Equals(expectedSpec))
	require.Equal(t, -1, builder.updates[1].(*setDefaultSpecUpdate).SpecID)
	metadata, err := builder.Build()
	require.NoError(t, err)
	require.NotNil(t, metadata)

	require.Equal(t, metadata.DefaultPartitionSpec(), 1)
	require.True(t, expectedSpec.Equals(metadata.PartitionSpec()), fmt.Sprintf("expected partition spec to match added spec %s, %s", spew.Sdump(expectedSpec), spew.Sdump(metadata.PartitionSpec())))
	require.Equal(t, *metadata.LastPartitionSpecID(), 1001)
}

func TestSetExistingDefaultPartitionSpec(t *testing.T) {
	builder := builderWithoutChanges(2)
	curSchema, err := builder.GetSchemaByID(builder.currentSchemaID)
	require.NoError(t, err)

	addedSpec, err := iceberg.NewPartitionSpecOpts(
		iceberg.WithSpecID(10),
		iceberg.AddPartitionFieldBySourceID(1, "y_bucket[2]", iceberg.BucketTransform{NumBuckets: 2}, curSchema, nil))
	require.NoError(t, err)

	id := 1001
	expectedSpec, err := iceberg.NewPartitionSpecOpts(iceberg.WithSpecID(1), iceberg.AddPartitionFieldBySourceID(1, "y_bucket[2]", iceberg.BucketTransform{NumBuckets: 2}, curSchema, &id))
	require.NoError(t, err)

	require.NoError(t, builder.AddPartitionSpec(&addedSpec, false))

	require.NoError(t, builder.SetDefaultSpecID(-1))

	require.True(t, builder.HasChanges())
	require.Len(t, builder.updates, 2)
	require.True(t, builder.updates[0].(*addPartitionSpecUpdate).Spec.Equals(expectedSpec))
	require.Equal(t, -1, builder.updates[1].(*setDefaultSpecUpdate).SpecID)

	metadata, err := builder.Build()
	require.NoError(t, err)
	require.NotNil(t, metadata)
	require.Equal(t, 1, metadata.DefaultPartitionSpec())

	require.True(t, expectedSpec.Equals(metadata.PartitionSpec()), "expected partition spec to match added spec")

	newBuilder, err := MetadataBuilderFromBase(metadata, "")
	require.NoError(t, err)
	require.NotNil(t, newBuilder)

	require.NoError(t, newBuilder.SetDefaultSpecID(0))

	require.True(t, newBuilder.HasChanges(), "expected changes after setting default spec")
	require.Len(t, newBuilder.updates, 1, "expected one update")
	require.Equal(t, 0, newBuilder.updates[0].(*setDefaultSpecUpdate).SpecID, "expected default partition spec to be set to 0")

	newBuild, err := newBuilder.Build()
	require.NoError(t, err)
	require.NotNil(t, newBuild)
	require.Equal(t, 0, newBuild.DefaultPartitionSpec(), "expected default partition spec to be set to 0")

	newWithoutChanges := builderWithoutChanges(2)
	require.True(t, newWithoutChanges.specs[0].Equals(newBuild.PartitionSpec()), "expected partition spec to match added spec")
}

func TestSetSortOrder(t *testing.T) {
	builder := builderWithoutChanges(2)
	added, err := NewSortOrder(10, []SortField{
		{
			SourceIDs: []int{1},
			Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst,
		},
	})
	require.NoError(t, err)
	schema := schema()
	require.NoError(t, added.CheckCompatibility(&schema))
	require.NoError(t, builder.AddSortOrder(&added))
	expected, err := NewSortOrder(2, []SortField{
		{
			SourceIDs: []int{1},
			Transform: iceberg.IdentityTransform{}, Direction: SortASC, NullOrder: NullsFirst,
		},
	})
	require.NoError(t, err)
	require.Len(t, builder.updates, 1)
	require.Equal(t, maxBy(builder.sortOrderList, func(e SortOrder) int {
		return e.OrderID()
	}), 2)
	order, err := builder.GetSortOrderByID(2)
	require.NoError(t, err)
	require.True(t, (*order).Equals(expected), "expected sort order to match added sort order")
	require.True(t, builder.updates[0].(*addSortOrderUpdate).SortOrder.Equals(expected), "expected sort order to match added sort order")
}

// TestAddSortOrderReuseDoesNotDuplicateUpdate: re-adding a sort order
// that already exists in the base metadata must not emit an
// add-sort-order update for the existing ID (REST catalogs reject
// those); the following set-default-sort-order must carry the concrete
// reused ID so the update payload stays self-contained.
func TestAddSortOrderReuseDoesNotDuplicateUpdate(t *testing.T) {
	tableSchema := schema()
	spec := iceberg.NewPartitionSpecID(0)

	buildBase := func(t *testing.T) Metadata {
		builder, err := NewMetadataBuilder(2)
		require.NoError(t, err)
		require.NoError(t, builder.SetLoc("s3://bucket/test/location"))
		require.NoError(t, builder.AddSchema(&tableSchema))
		require.NoError(t, builder.SetCurrentSchemaID(-1))
		unsorted := UnsortedSortOrder
		require.NoError(t, builder.AddSortOrder(&unsorted))
		require.NoError(t, builder.SetDefaultSortOrderID(-1))
		require.NoError(t, builder.AddPartitionSpec(&spec, true))
		require.NoError(t, builder.SetDefaultSpecID(-1))
		meta, err := builder.Build()
		require.NoError(t, err)

		return meta
	}

	// replace applies AddSortOrder+SetDefaultSortOrderID(-1) — the
	// ReplaceSortOrder update sequence — on a builder from base and
	// returns the new metadata plus the emitted updates.
	replace := func(t *testing.T, base Metadata, order SortOrder) (Metadata, []Update) {
		builder, err := MetadataBuilderFromBase(base, "")
		require.NoError(t, err)
		require.NoError(t, builder.AddSortOrder(&order))
		require.NoError(t, builder.SetDefaultSortOrderID(-1))
		meta, err := builder.Build()
		require.NoError(t, err)

		return meta, builder.updates
	}

	countAddSortOrder := func(updates []Update, orderID int) int {
		n := 0
		for _, u := range updates {
			if a, ok := u.(*addSortOrderUpdate); ok && a.SortOrder.OrderID() == orderID {
				n++
			}
		}

		return n
	}

	// replay proves the emitted updates are self-contained: applying
	// them to a fresh builder from the same base must reproduce the
	// same default sort order.
	replay := func(t *testing.T, base Metadata, updates []Update, wantDefault int) {
		builder, err := MetadataBuilderFromBase(base, "")
		require.NoError(t, err)
		for _, u := range updates {
			require.NoError(t, u.Apply(builder))
		}
		meta, err := builder.Build()
		require.NoError(t, err)
		require.Equal(t, wantDefault, meta.DefaultSortOrder())
	}

	orderA := sortOrder()
	orderB, err := NewSortOrder(1, []SortField{
		{SourceIDs: []int{1}, Direction: SortASC, NullOrder: NullsLast, Transform: iceberg.IdentityTransform{}},
	})
	require.NoError(t, err)

	t.Run("unsorted to A to unsorted", func(t *testing.T) {
		base := buildBase(t)

		withA, updates := replace(t, base, orderA)
		require.Equal(t, 1, countAddSortOrder(updates, withA.DefaultSortOrder()))
		require.NotEqual(t, UnsortedSortOrderID, withA.DefaultSortOrder())
		replay(t, base, updates, withA.DefaultSortOrder())

		backToUnsorted, updates := replace(t, withA, UnsortedSortOrder)
		require.Equal(t, UnsortedSortOrderID, backToUnsorted.DefaultSortOrder())
		require.Zero(t, countAddSortOrder(updates, UnsortedSortOrderID),
			"re-adding the existing unsorted order must not emit add-sort-order")
		require.Len(t, updates, 1)
		require.Equal(t, UnsortedSortOrderID, updates[0].(*setDefaultSortOrderUpdate).SortOrderID,
			"set-default-sort-order must carry the concrete reused ID, not -1")
		replay(t, withA, updates, UnsortedSortOrderID)
	})

	t.Run("A to B to A", func(t *testing.T) {
		base := buildBase(t)
		withA, _ := replace(t, base, orderA)
		aID := withA.DefaultSortOrder()

		withB, updates := replace(t, withA, orderB)
		bID := withB.DefaultSortOrder()
		require.NotEqual(t, aID, bID)
		require.Equal(t, 1, countAddSortOrder(updates, bID))
		replay(t, withA, updates, bID)

		backToA, updates := replace(t, withB, orderA)
		require.Equal(t, aID, backToA.DefaultSortOrder())
		require.Zero(t, countAddSortOrder(updates, aID),
			"re-adding existing order A must not emit add-sort-order")
		require.Len(t, updates, 1)
		require.Equal(t, aID, updates[0].(*setDefaultSortOrderUpdate).SortOrderID,
			"set-default-sort-order must carry the concrete reused ID, not -1")
		replay(t, withB, updates, aID)
	})
}

func TestAddSortOrderDoesNotAddDuplicateUpdate(t *testing.T) {
	builder := builderWithoutChanges(2)
	first := sortOrder()
	first.orderID = 10
	second := sortOrder()
	second.orderID = 20

	// sortOrder() is already in the base metadata of builderWithoutChanges.
	// Reuse must not emit add-sort-order (REST catalogs reject a second
	// add under an existing ID).
	require.NoError(t, builder.AddSortOrder(&first))
	require.NoError(t, builder.AddSortOrder(&second))
	require.Empty(t, builder.updates)
	require.Equal(t, 1, first.OrderID())
	require.Equal(t, 1, second.OrderID())

	// A new order added twice in this builder emits exactly one add.
	fresh, err := NewSortOrder(1, []SortField{
		{SourceIDs: []int{1}, Direction: SortASC, NullOrder: NullsLast, Transform: iceberg.IdentityTransform{}},
	})
	require.NoError(t, err)
	again := fresh
	require.NoError(t, builder.AddSortOrder(&fresh))
	require.NoError(t, builder.AddSortOrder(&again))
	require.Len(t, builder.updates, 1)
	require.Equal(t, fresh.OrderID(), again.OrderID())
}

func TestSetRef(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation: OpAppend,
			Properties: map[string]string{
				"spark.app.id":     "local-1662532784305",
				"added-data-files": "4",
				"added-records":    "4",
				"added-files-size": "6001",
			},
		},
		SchemaID: &schemaID,
	}

	require.NoError(t, builder.AddSnapshot(&snapshot))
	err := builder.SetSnapshotRef(MainBranch, 10, BranchRef, WithMinSnapshotsToKeep(10))
	require.ErrorIs(t, err, ErrSnapshotNotFound,
		"missing snapshot lookup must wrap ErrSnapshotNotFound so callers can detect via errors.Is")
	require.ErrorContains(t, err, "can't set snapshot ref main to unknown snapshot 10")
	require.NoError(t, builder.SetSnapshotRef(MainBranch, 1, BranchRef, WithMinSnapshotsToKeep(10)))
	require.Len(t, builder.snapshotList, 1)
	snap, err := builder.SnapshotByID(1)
	require.NoError(t, err)
	require.NotNil(t, snap)
	require.Equal(t, snap.SnapshotID, int64(1))
	require.True(t, snap.Equals(snapshot), "expected snapshot to match added snapshot")
	require.Len(t, builder.snapshotLog, 1)
}

func TestSetSnapshotRefUpdateApplyPreservesRetention(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot1 := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}
	parentID := int64(1)
	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: &parentID,
		SequenceNumber:   1,
		TimestampMs:      builder.base.LastUpdatedMillis() + 2,
		ManifestList:     "/snap-2.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}

	const (
		minKeep       = 5
		maxSnapAgeMs  = int64(172800000) // 2 days
		maxRefAgeMsIn = int64(604800000) // 7 days
	)

	require.NoError(t, builder.AddSnapshot(&snapshot1))
	require.NoError(t, builder.SetSnapshotRef(
		MainBranch, 1, BranchRef,
		WithMinSnapshotsToKeep(minKeep),
		WithMaxSnapshotAgeMs(maxSnapAgeMs),
		WithMaxRefAgeMs(maxRefAgeMsIn),
	))
	require.NoError(t, builder.AddSnapshot(&snapshot2))

	// build the update the way the commit/rollback producers do.
	upd := builder.NewRetainingSnapshotRefUpdate(MainBranch, 2, BranchRef)

	require.Equal(t, minKeep, upd.MinSnapshotsToKeep)
	require.Equal(t, maxSnapAgeMs, upd.MaxSnapshotAgeMs)
	require.Equal(t, maxRefAgeMsIn, upd.MaxRefAgeMs)

	require.NoError(t, upd.Apply(&builder))
	ref := builder.refs[MainBranch]
	require.Equal(t, int64(2), ref.SnapshotID, "snapshot pointer should advance")
	require.NotNil(t, ref.MinSnapshotsToKeep, "min-snapshots-to-keep must not be wiped out")
	require.Equal(t, minKeep, *ref.MinSnapshotsToKeep)
	require.NotNil(t, ref.MaxSnapshotAgeMs, "max-snapshot-age-ms must not be wiped out")
	require.Equal(t, maxSnapAgeMs, *ref.MaxSnapshotAgeMs)
	require.NotNil(t, ref.MaxRefAgeMs, "max-ref-age-ms must not be wiped out")
	require.Equal(t, maxRefAgeMsIn, *ref.MaxRefAgeMs)
}

func TestSetSnapshotRefUpdateApplyClearsRetentionWhenAbsent(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot1 := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}
	parentID := int64(1)
	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: &parentID,
		SequenceNumber:   1,
		TimestampMs:      builder.base.LastUpdatedMillis() + 2,
		ManifestList:     "/snap-2.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}
	require.NoError(t, builder.AddSnapshot(&snapshot1))
	require.NoError(t, builder.SetSnapshotRef(MainBranch, 1, BranchRef, WithMinSnapshotsToKeep(5)))
	require.NoError(t, builder.AddSnapshot(&snapshot2))

	require.NoError(t, NewSetSnapshotRefUpdate(MainBranch, 2, BranchRef, 0, 0, 0).Apply(&builder))
	ref := builder.refs[MainBranch]
	require.Equal(t, int64(2), ref.SnapshotID)
	require.Nil(t, ref.MinSnapshotsToKeep, "bare set-ref must clear retention (pure replace)")
	require.Nil(t, ref.MaxSnapshotAgeMs)
	require.Nil(t, ref.MaxRefAgeMs)
}

func TestSetSnapshotRefBranchToTagDropsAllRetention(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}
	require.NoError(t, builder.AddSnapshot(&snapshot))
	require.NoError(t, builder.SetSnapshotRef(MainBranch, 1, BranchRef))
	require.NoError(t, builder.SetSnapshotRef(
		"release", 1, BranchRef,
		WithMinSnapshotsToKeep(5),
		WithMaxSnapshotAgeMs(int64(172800000)),
		WithMaxRefAgeMs(int64(604800000)),
	))

	// The retaining helper must not carry retention across a type change.
	upd := builder.NewRetainingSnapshotRefUpdate("release", 1, TagRef)
	require.Zero(t, upd.MinSnapshotsToKeep)
	require.Zero(t, upd.MaxSnapshotAgeMs)
	require.Zero(t, upd.MaxRefAgeMs)

	require.NoError(t, builder.SetSnapshotRef("release", 1, TagRef))
	ref := builder.refs["release"]
	require.Equal(t, TagRef, ref.Type)
	require.Nil(t, ref.MinSnapshotsToKeep)
	require.Nil(t, ref.MaxSnapshotAgeMs)
	require.Nil(t, ref.MaxRefAgeMs)

	err := builder.SetSnapshotRef(MainBranch, 1, TagRef)
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.Equal(t, BranchRef, builder.refs[MainBranch].Type)
	_, err = builder.Build()
	require.NoError(t, err)
}

func TestNewRetainingSnapshotRefUpdateTagPreservesMaxRefAge(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot1 := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}
	parentID := int64(1)
	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: &parentID,
		SequenceNumber:   1,
		TimestampMs:      builder.base.LastUpdatedMillis() + 2,
		ManifestList:     "/snap-2.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}

	const maxRefAgeMsIn = int64(604800000)
	require.NoError(t, builder.AddSnapshot(&snapshot1))
	require.NoError(t, builder.SetSnapshotRef("release", 1, TagRef, WithMaxRefAgeMs(maxRefAgeMsIn)))
	require.NoError(t, builder.AddSnapshot(&snapshot2))

	upd := builder.NewRetainingSnapshotRefUpdate("release", 2, TagRef)
	require.Equal(t, maxRefAgeMsIn, upd.MaxRefAgeMs)
	require.Zero(t, upd.MinSnapshotsToKeep)
	require.Zero(t, upd.MaxSnapshotAgeMs)

	require.NoError(t, upd.Apply(&builder))
	ref := builder.refs["release"]
	require.Equal(t, int64(2), ref.SnapshotID)
	require.NotNil(t, ref.MaxRefAgeMs)
	require.Equal(t, maxRefAgeMsIn, *ref.MaxRefAgeMs)
	require.Nil(t, ref.MinSnapshotsToKeep)
	require.Nil(t, ref.MaxSnapshotAgeMs)
}

func TestSetRefRejectsInvalidTypeAndTagRetention(t *testing.T) {
	builder := builderWithoutChanges(2)

	err := builder.SetSnapshotRef("invalid", 1, RefType("invalid"))
	require.ErrorIs(t, err, ErrInvalidRefType)

	err = builder.SetSnapshotRef("tag", 1, TagRef, WithMinSnapshotsToKeep(1))
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "tags do not support setting min snapshots to keep")

	err = builder.SetSnapshotRef("tag", 1, TagRef, WithMaxSnapshotAgeMs(1))
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.ErrorContains(t, err, "tags do not support setting max snapshot age")
}

func TestAddPartitionSpecForV1RequiresSequentialIDs(t *testing.T) {
	builder := builderWithoutChanges(1)

	// Add a partition spec with non-sequential IDs
	id := 1000
	id2 := 1002
	addedSpec, err := iceberg.NewPartitionSpecOpts(iceberg.WithSpecID(10),
		iceberg.AddPartitionFieldBySourceID(2, "y", iceberg.IdentityTransform{}, builder.CurrentSchema(), &id),
		iceberg.AddPartitionFieldBySourceID(3, "z", iceberg.IdentityTransform{}, builder.CurrentSchema(), &id2))
	require.NoError(t, err)

	require.ErrorContains(t, builder.AddPartitionSpec(&addedSpec, false), "v1 constraint: partition field IDs are not sequential: expected 1001, got 1002")
}

func TestSnapshotLogSkipsIntermediate(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot1 := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation: OpAppend,
			Properties: map[string]string{
				"spark.app.id":     "local-1662532784305",
				"added-data-files": "4",
				"added-records":    "4",
				"added-files-size": "6001",
			},
		},
		SchemaID: &schemaID,
	}

	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 2,
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation: OpAppend,
			Properties: map[string]string{
				"spark.app.id":     "local-1662532784305",
				"added-data-files": "4",
				"added-records":    "4",
				"added-files-size": "6001",
			},
		},
		SchemaID: &schemaID,
	}
	err := builder.AddSnapshot(&snapshot1)
	require.NoError(t, err)
	err = builder.SetSnapshotRef(MainBranch, 1, BranchRef, WithMinSnapshotsToKeep(10))
	require.NoError(t, err)

	err = builder.AddSnapshot(&snapshot2)
	require.NoError(t, err)
	err = builder.SetSnapshotRef(MainBranch, 2, BranchRef, WithMinSnapshotsToKeep(10))
	require.NoError(t, err)

	require.NoError(t, err)

	res, err := builder.Build()
	require.NoError(t, err)
	require.NotNil(t, res)

	require.Len(t, res.(*metadataV2).SnapshotLog, 1)
	snap := res.(*metadataV2).SnapshotLog[0]
	require.NotNil(t, snap)
	require.Equal(t, snap, SnapshotLogEntry{
		SnapshotID:  2,
		TimestampMs: snapshot2.TimestampMs,
	}, "expected snapshot to match added snapshot")
	require.True(t, res.CurrentSnapshot().Equals(snapshot2))

	require.Len(t, builder.snapshotLog, 2, "Build must not prune the builder's own log")
	again, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, res.(*metadataV2).SnapshotLog, again.(*metadataV2).SnapshotLog)
}

func TestSnapshotLogAfterMovingMainBackAfterBuild(t *testing.T) {
	// add A, set main to A, add B, set main to B, build, set main back to A, build.
	// In the first build main moved from A to B, so A is the intermediate snapshot and
	// that build logs [B]. Moving main back to A makes B the intermediate one, while
	// both of A's entries stay, so the second build logs [A, A]. Before the fix, the
	// first build wrote its pruned [B] back to the builder and the second returned [A].
	builder := builderWithoutChanges(2)
	schemaID := 0
	newSnapshot := func(id int64) *Snapshot {
		return &Snapshot{
			SnapshotID:   id,
			TimestampMs:  builder.base.LastUpdatedMillis() + id,
			ManifestList: fmt.Sprintf("/snap-%d.avro", id),
			Summary:      &Summary{Operation: OpAppend},
			SchemaID:     &schemaID,
		}
	}

	require.NoError(t, builder.AddSnapshot(newSnapshot(1)))
	require.NoError(t, builder.SetSnapshotRef(MainBranch, 1, BranchRef))
	require.NoError(t, builder.AddSnapshot(newSnapshot(2)))
	require.NoError(t, builder.SetSnapshotRef(MainBranch, 2, BranchRef))
	_, err := builder.Build()
	require.NoError(t, err)

	require.NoError(t, builder.SetSnapshotRef(MainBranch, 1, BranchRef))
	res, err := builder.Build()
	require.NoError(t, err)

	ids := make([]int64, 0, 2)
	for entry := range res.SnapshotLogs() {
		ids = append(ids, entry.SnapshotID)
	}
	require.Equal(t, []int64{1, 1}, ids)

	// Committing the same updates gives the same log.
	committed, err := UpdateTableMetadata(builder.base, builder.updates, "")
	require.NoError(t, err)
	require.Equal(t, slices.Collect(committed.SnapshotLogs()), slices.Collect(res.SnapshotLogs()))
}

func TestRemoveSnapshotsPrunesSnapshotLogHistory(t *testing.T) {
	builder := builderWithoutChanges(2)
	baseTimestamp := builder.base.LastUpdatedMillis()
	const (
		snapshot1ID int64 = 1
		snapshot2ID int64 = 2
		snapshot3ID int64 = 3
	)

	builder.snapshotList = []Snapshot{
		{SnapshotID: snapshot1ID, TimestampMs: baseTimestamp + 1},
		{SnapshotID: snapshot2ID, TimestampMs: baseTimestamp + 2},
		{SnapshotID: snapshot3ID, TimestampMs: baseTimestamp + 3},
	}
	builder.snapshotLog = []SnapshotLogEntry{
		{SnapshotID: snapshot1ID, TimestampMs: baseTimestamp + 1},
		{SnapshotID: snapshot2ID, TimestampMs: baseTimestamp + 2},
		{SnapshotID: snapshot3ID, TimestampMs: baseTimestamp + 3},
	}
	builder.currentSnapshotID = new(snapshot3ID)
	builder.refs = map[string]SnapshotRef{
		MainBranch: {SnapshotID: snapshot3ID, Type: BranchRef},
	}

	meta, err := builder.Build()
	require.NoError(t, err)

	newBuilder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.NoError(t, newBuilder.RemoveSnapshots([]int64{snapshot2ID}, false))
	require.Equal(t, []SnapshotLogEntry{
		{SnapshotID: snapshot1ID, TimestampMs: baseTimestamp + 1},
		{SnapshotID: snapshot2ID, TimestampMs: baseTimestamp + 2},
		{SnapshotID: snapshot3ID, TimestampMs: baseTimestamp + 3},
	}, newBuilder.snapshotLog)

	rebuilt, err := newBuilder.Build()
	require.NoError(t, err)
	require.Equal(t, []SnapshotLogEntry{{
		SnapshotID:  snapshot3ID,
		TimestampMs: baseTimestamp + 3,
	}}, slices.Collect(rebuilt.SnapshotLogs()))

	// Building again prunes the same entries from the builder's log, which keeps them.
	again, err := newBuilder.Build()
	require.NoError(t, err)
	require.Equal(t, slices.Collect(rebuilt.SnapshotLogs()), slices.Collect(again.SnapshotLogs()))
	require.Len(t, newBuilder.snapshotLog, 3, "Build must not prune the builder's own log")
}

func TestSetBranchSnapshotCreatesBranchIfNotExists(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis(),
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation: OpAppend,
			Properties: map[string]string{
				"spark.app.id":     "local-1662532784305",
				"added-data-files": "4",
				"added-records":    "4",
				"added-files-size": "6001",
			},
		},
		SchemaID: &schemaID,
	}

	require.NoError(t, builder.AddSnapshot(&snapshot))
	require.NoError(t, builder.SetSnapshotRef("new_branch", 2, BranchRef))

	meta, err := builder.Build()
	require.NoError(t, err)
	require.NotNil(t, meta)
	// Check that the branch was created
	ref := meta.(*metadataV2).SnapshotRefs["new_branch"]
	require.Len(t, meta.(*metadataV2).SnapshotRefs, 1)
	require.Equal(t, int64(2), ref.SnapshotID)
	require.Equal(t, BranchRef, ref.Type)
	require.True(t, builder.updates[0].(*addSnapshotUpdate).Snapshot.Equals(snapshot))
	require.Equal(t, "new_branch", builder.updates[1].(*setSnapshotRefUpdate).RefName)
	require.Equal(t, BranchRef, builder.updates[1].(*setSnapshotRefUpdate).RefType)
	require.Equal(t, int64(2), builder.updates[1].(*setSnapshotRefUpdate).SnapshotID)
}

func TestRemoveSnapshotRemovesBranch(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation: OpAppend,
			Properties: map[string]string{
				"spark.app.id":     "local-1662532784305",
				"added-data-files": "4",
				"added-records":    "4",
				"added-files-size": "6001",
			},
		},
		SchemaID: &schemaID,
	}

	require.NoError(t, builder.AddSnapshot(&snapshot))
	require.NoError(t, builder.SetSnapshotRef("new_branch", 2, BranchRef))

	meta, err := builder.Build()
	require.NoError(t, err)
	require.NotNil(t, meta)
	// Check that the branch was created
	ref := meta.(*metadataV2).SnapshotRefs["new_branch"]
	require.Len(t, meta.(*metadataV2).SnapshotRefs, 1)
	require.Equal(t, int64(2), ref.SnapshotID)
	require.Equal(t, BranchRef, ref.Type)
	require.True(t, builder.updates[0].(*addSnapshotUpdate).Snapshot.Equals(snapshot))
	require.Equal(t, "new_branch", builder.updates[1].(*setSnapshotRefUpdate).RefName)
	require.Equal(t, BranchRef, builder.updates[1].(*setSnapshotRefUpdate).RefType)
	require.Equal(t, int64(2), builder.updates[1].(*setSnapshotRefUpdate).SnapshotID)

	newBuilder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.NoError(t, newBuilder.RemoveSnapshots([]int64{snapshot.SnapshotID}, false))
	newMeta, err := newBuilder.Build()
	require.NoError(t, err)
	require.NotNil(t, newMeta)
	require.Len(t, newMeta.(*metadataV2).SnapshotRefs, 0)
	require.Len(t, newBuilder.updates, 1)
	require.Equal(t, newBuilder.updates[0].(*removeSnapshotsUpdate).SnapshotIDs[0], snapshot.SnapshotID)
	for k, r := range newMeta.Refs() {
		require.NotEqual(t, r.SnapshotID, snapshot.SnapshotID)
		require.NotEqual(t, k, "new_branch")
	}
}

func TestRemoveSnapshotsWithCurrentSnapshotAndEmptyLog(t *testing.T) {
	const (
		removedID = int64(100)
		currentID = int64(200)
	)
	lastPartitionID := 999
	meta := &metadataV2{
		LastSeqNum: 0,
		commonMetadata: commonMetadata{
			FormatVersion:     2,
			UUID:              uuid.New(),
			Loc:               "s3://test/table",
			LastUpdatedMS:     1000,
			LastColumnId:      1,
			SchemaList:        []*iceberg.Schema{iceberg.NewSchema(0)},
			CurrentSchemaID:   0,
			Specs:             []iceberg.PartitionSpec{*iceberg.UnpartitionedSpec},
			DefaultSpecID:     0,
			LastPartitionID:   &lastPartitionID,
			Props:             iceberg.Properties{},
			SnapshotList:      []Snapshot{{SnapshotID: removedID}, {SnapshotID: currentID}},
			CurrentSnapshotID: new(currentID),
			SnapshotLog:       []SnapshotLogEntry{},
			SortOrderList:     []SortOrder{UnsortedSortOrder},
			SnapshotRefs: map[string]SnapshotRef{
				MainBranch: {SnapshotID: currentID, Type: BranchRef},
			},
		},
	}

	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.EqualError(t,
		builder.RemoveSnapshots([]int64{removedID, currentID}, false),
		"current snapshot cannot be removed")
	require.Len(t, builder.snapshotList, 2)
	require.Empty(t, builder.updates)
	require.NoError(t, builder.RemoveSnapshots([]int64{removedID}, false))

	rebuilt, err := builder.Build()
	require.NoError(t, err)
	require.Empty(t, slices.Collect(rebuilt.SnapshotLogs()))
	current := rebuilt.CurrentSnapshot()
	require.NotNil(t, current)
	require.Equal(t, currentID, current.SnapshotID)
}

func TestRemoveSnapshotsRemovesMultipleIDs(t *testing.T) {
	const (
		removedID1 = int64(100)
		removedID2 = int64(200)
		keptID     = int64(300)
	)
	currentID := int64(400)
	lastPartitionID := 999
	commonMeta := commonMetadata{
		FormatVersion:   2,
		UUID:            uuid.New(),
		Loc:             "s3://test/table",
		LastUpdatedMS:   1000,
		LastColumnId:    1,
		SchemaList:      []*iceberg.Schema{iceberg.NewSchema(0)},
		CurrentSchemaID: 0,
		Specs:           []iceberg.PartitionSpec{*iceberg.UnpartitionedSpec},
		DefaultSpecID:   0,
		LastPartitionID: &lastPartitionID,
		Props:           iceberg.Properties{},
		SnapshotList: []Snapshot{
			{SnapshotID: removedID1, TimestampMs: 1001, ManifestList: "/snap-100.avro"},
			{SnapshotID: removedID2, TimestampMs: 1002, ManifestList: "/snap-200.avro"},
			{SnapshotID: keptID, TimestampMs: 1003, ManifestList: "/snap-300.avro"},
			{SnapshotID: currentID, TimestampMs: 1004, ManifestList: "/snap-400.avro"},
		},
		CurrentSnapshotID: &currentID,
		SnapshotLog: []SnapshotLogEntry{
			{SnapshotID: removedID1, TimestampMs: 1001},
			{SnapshotID: removedID2, TimestampMs: 1002},
			{SnapshotID: keptID, TimestampMs: 1003},
			{SnapshotID: currentID, TimestampMs: 1004},
		},
		SortOrderList:      []SortOrder{UnsortedSortOrder},
		DefaultSortOrderID: 0,
		SnapshotRefs: map[string]SnapshotRef{
			MainBranch:       {SnapshotID: currentID, Type: BranchRef},
			"removed-branch": {SnapshotID: removedID2, Type: BranchRef},
			"kept-branch":    {SnapshotID: keptID, Type: BranchRef},
		},
		StatisticsList: []StatisticsFile{
			{SnapshotID: removedID1, StatisticsPath: "s3://stats/removed-1.puffin"},
			{SnapshotID: removedID2, StatisticsPath: "s3://stats/removed-2.puffin"},
			{SnapshotID: keptID, StatisticsPath: "s3://stats/kept.puffin"},
			{SnapshotID: currentID, StatisticsPath: "s3://stats/current.puffin"},
		},
		PartitionStatsList: []PartitionStatisticsFile{
			{SnapshotID: removedID1, StatisticsPath: "s3://partstats/removed-1.parquet"},
			{SnapshotID: removedID2, StatisticsPath: "s3://partstats/removed-2.parquet"},
			{SnapshotID: keptID, StatisticsPath: "s3://partstats/kept.parquet"},
			{SnapshotID: currentID, StatisticsPath: "s3://partstats/current.parquet"},
		},
	}

	builder, err := MetadataBuilderFromBase(&metadataV2{LastSeqNum: 0, commonMetadata: commonMeta}, "")
	require.NoError(t, err)

	removedIDs := []int64{removedID1, removedID2}
	require.NoError(t, builder.RemoveSnapshots(removedIDs, false))

	require.Equal(t, []int64{keptID, currentID}, []int64{
		builder.snapshotList[0].SnapshotID,
		builder.snapshotList[1].SnapshotID,
	})
	require.NotContains(t, builder.refs, "removed-branch")
	require.Contains(t, builder.refs, "kept-branch")
	require.Equal(t, currentID, builder.refs[MainBranch].SnapshotID)
	require.Equal(t, []int64{keptID, currentID}, []int64{
		builder.statisticsList[0].SnapshotID,
		builder.statisticsList[1].SnapshotID,
	})
	require.Equal(t, []int64{keptID, currentID}, []int64{
		builder.partitionStatsList[0].SnapshotID,
		builder.partitionStatsList[1].SnapshotID,
	})
	require.Len(t, builder.updates, 1)
	update, ok := builder.updates[0].(*removeSnapshotsUpdate)
	require.True(t, ok)
	require.Equal(t, removedIDs, update.SnapshotIDs)

	rebuilt, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, []SnapshotLogEntry{
		{SnapshotID: keptID, TimestampMs: 1003},
		{SnapshotID: currentID, TimestampMs: 1004},
	}, slices.Collect(rebuilt.SnapshotLogs()))
}

// TestRemoveSnapshotsPrunesStatistics verifies that RemoveSnapshots also
// prunes StatisticsList and PartitionStatsList entries whose SnapshotID
// matches a removed snapshot. See iceberg-go#836.
func TestRemoveSnapshotsPrunesStatistics(t *testing.T) {
	const (
		removedID = int64(100)
		keptID    = int64(200)
	)

	// Build minimal metadata directly so we can seed statistics and
	// snapshots without going through AddSnapshot's timestamp checks.
	currentID := int64(300)
	lastPartitionID := 999
	commonMeta := commonMetadata{
		FormatVersion:   2,
		UUID:            uuid.New(),
		Loc:             "s3://test/table",
		LastUpdatedMS:   1000,
		LastColumnId:    1,
		SchemaList:      []*iceberg.Schema{iceberg.NewSchema(0)},
		CurrentSchemaID: 0,
		Specs:           []iceberg.PartitionSpec{*iceberg.UnpartitionedSpec},
		DefaultSpecID:   0,
		LastPartitionID: &lastPartitionID,
		Props:           iceberg.Properties{},
		SnapshotList: []Snapshot{
			{SnapshotID: removedID, TimestampMs: 1001, ManifestList: "/snap-100.avro"},
			{SnapshotID: keptID, TimestampMs: 1002, ManifestList: "/snap-200.avro"},
			{SnapshotID: currentID, TimestampMs: 1003, ManifestList: "/snap-300.avro"},
		},
		CurrentSnapshotID:  &currentID,
		SnapshotLog:        []SnapshotLogEntry{{SnapshotID: currentID, TimestampMs: 1003}},
		SortOrderList:      []SortOrder{UnsortedSortOrder},
		DefaultSortOrderID: 0,
		SnapshotRefs:       map[string]SnapshotRef{MainBranch: {SnapshotID: currentID, Type: BranchRef}},
		StatisticsList: []StatisticsFile{
			{SnapshotID: removedID, StatisticsPath: "s3://stats/removed.puffin"},
			{SnapshotID: keptID, StatisticsPath: "s3://stats/kept.puffin"},
		},
		PartitionStatsList: []PartitionStatisticsFile{
			{SnapshotID: removedID, StatisticsPath: "s3://partstats/removed.parquet"},
			{SnapshotID: keptID, StatisticsPath: "s3://partstats/kept.parquet"},
		},
	}
	meta := &metadataV2{LastSeqNum: 0, commonMetadata: commonMeta}

	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	// Sanity: MetadataBuilderFromBase must load statistics from the base.
	require.Len(t, builder.statisticsList, 2,
		"MetadataBuilderFromBase should load StatisticsList from the base metadata")
	require.Len(t, builder.partitionStatsList, 2,
		"MetadataBuilderFromBase should load PartitionStatsList from the base metadata")

	require.NoError(t, builder.RemoveSnapshots([]int64{removedID}, false))

	require.Len(t, builder.statisticsList, 1, "statistics for removed snapshot should be pruned")
	require.Equal(t, keptID, builder.statisticsList[0].SnapshotID)

	require.Len(t, builder.partitionStatsList, 1, "partition statistics for removed snapshot should be pruned")
	require.Equal(t, keptID, builder.partitionStatsList[0].SnapshotID)

	// And the kept entries survive a Build round trip.
	rebuilt, err := builder.Build()
	require.NoError(t, err)
	require.Len(t, slices.Collect(rebuilt.Statistics()), 1)
	require.Len(t, slices.Collect(rebuilt.PartitionStatistics()), 1)
}

// TestBuildPreservesStatistics pins the buildCommonMetadata fix: a plain
// MetadataBuilderFromBase → Build() round-trip must preserve StatisticsList
// and PartitionStatsList without any RemoveSnapshots call.  Before the fix,
// Build() silently dropped all statistics on every builder operation.
func TestBuildPreservesStatistics(t *testing.T) {
	const snapID = int64(42)
	currentID := snapID
	lastPartitionID := 0
	commonMeta := commonMetadata{
		FormatVersion:   2,
		UUID:            uuid.New(),
		Loc:             "s3://test/table",
		LastUpdatedMS:   1000,
		LastColumnId:    1,
		SchemaList:      []*iceberg.Schema{iceberg.NewSchema(0)},
		CurrentSchemaID: 0,
		Specs:           []iceberg.PartitionSpec{*iceberg.UnpartitionedSpec},
		DefaultSpecID:   0,
		LastPartitionID: &lastPartitionID,
		Props:           iceberg.Properties{},
		SnapshotList: []Snapshot{
			{SnapshotID: snapID, TimestampMs: 1001, ManifestList: "/snap.avro"},
		},
		CurrentSnapshotID:  &currentID,
		SnapshotLog:        []SnapshotLogEntry{{SnapshotID: snapID, TimestampMs: 1001}},
		SortOrderList:      []SortOrder{UnsortedSortOrder},
		DefaultSortOrderID: 0,
		SnapshotRefs:       map[string]SnapshotRef{MainBranch: {SnapshotID: snapID, Type: BranchRef}},
		StatisticsList: []StatisticsFile{
			{SnapshotID: snapID, StatisticsPath: "s3://stats/snap.puffin"},
		},
		PartitionStatsList: []PartitionStatisticsFile{
			{SnapshotID: snapID, StatisticsPath: "s3://partstats/snap.parquet"},
		},
	}
	meta := &metadataV2{commonMetadata: commonMeta}

	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	// No mutations — just rebuild.
	rebuilt, err := builder.Build()
	require.NoError(t, err)

	require.Len(t, slices.Collect(rebuilt.Statistics()), 1,
		"Build() must not silently drop StatisticsList")
	require.Len(t, slices.Collect(rebuilt.PartitionStatistics()), 1,
		"Build() must not silently drop PartitionStatsList")
	require.Equal(t, snapID, slices.Collect(rebuilt.Statistics())[0].SnapshotID)
	require.Equal(t, snapID, slices.Collect(rebuilt.PartitionStatistics())[0].SnapshotID)
}

func TestExpireMetadataLog(t *testing.T) {
	builder1 := builderWithoutChanges(2)
	meta, err := builder1.Build()
	require.NoError(t, err)
	builder, err := MetadataBuilderFromBase(meta, "s3://bla")
	require.NoError(t, err)
	err = builder.SetProperties(map[string]string{
		MetadataPreviousVersionsMaxKey: "2",
	})
	require.NoError(t, err)
	meta, err = builder.Build()
	require.NoError(t, err)
	require.Len(t, meta.(*metadataV2).MetadataLog, 1)

	location := "p"
	newBuilder, err := MetadataBuilderFromBase(meta, location)
	require.NoError(t, err)
	err = newBuilder.SetProperties(map[string]string{
		"change_nr": "1",
	})
	require.NoError(t, err)
	meta, err = newBuilder.Build()
	require.NoError(t, err)
	require.Len(t, meta.(*metadataV2).MetadataLog, 2)

	newBuilder, err = MetadataBuilderFromBase(meta, location)
	require.NoError(t, err)
	err = newBuilder.SetProperties(map[string]string{
		"change_nr": "2",
	})
	require.NoError(t, err)
	meta, err = newBuilder.Build()
	require.NoError(t, err)
	require.Len(t, meta.(*metadataV2).MetadataLog, 2)
}

func TestBuildDoesNotGrowMetadataLog(t *testing.T) {
	builder := builderWithoutChanges(2)
	require.NoError(t, builder.SetProperties(map[string]string{"test.prop": "value"}))

	for range 3 {
		meta, err := builder.Build()
		require.NoError(t, err)
		require.Len(t, meta.(*metadataV2).MetadataLog, 1)
		require.Empty(t, builder.metadataLog, "Build must not append to the builder's own log")
	}
}

func TestBuildWithoutChangesAddsNoMetadataLogEntry(t *testing.T) {
	builder := builderWithoutChanges(2)
	require.NotNil(t, builder.previousFileEntry, "setup: the builder must have a previous file")

	for range 2 {
		meta, err := builder.Build()
		require.NoError(t, err)
		require.Empty(t, meta.(*metadataV2).MetadataLog)
	}
}

func TestBuildDoesNotTrimTheBuilderMetadataLog(t *testing.T) {
	base := builderWithoutChanges(2)
	require.NoError(t, base.SetProperties(map[string]string{MetadataPreviousVersionsMaxKey: "2"}))
	meta1, err := base.Build()
	require.NoError(t, err)

	builder2, err := MetadataBuilderFromBase(meta1, "s3://bucket/test/location/metadata/v2.json")
	require.NoError(t, err)
	require.NoError(t, builder2.SetProperties(map[string]string{"test.prop": "value1"}))
	meta2, err := builder2.Build()
	require.NoError(t, err)

	builder3, err := MetadataBuilderFromBase(meta2, "s3://bucket/test/location/metadata/v3.json")
	require.NoError(t, err)
	require.NoError(t, builder3.SetProperties(map[string]string{"test.prop": "value2"}))

	want := []string{
		"s3://bucket/test/location/metadata/v2.json",
		"s3://bucket/test/location/metadata/v3.json",
	}
	for range 2 {
		meta, err := builder3.Build()
		require.NoError(t, err)
		var got []string
		for entry := range meta.PreviousFiles() {
			got = append(got, entry.MetadataFile)
		}
		require.Equal(t, want, got)
	}
}

func TestMetadataLogTrimsWithUpdatedProperty(t *testing.T) {
	// This test validates that when write.metadata.previous-versions-max is
	// updated during a metadata build, the trimming logic uses the NEW value
	// from b.props, not the old value from b.base.Properties()

	// Create initial metadata with default retention (100)
	builder1 := builderWithoutChanges(2)
	meta1, err := builder1.Build()
	require.NoError(t, err)
	require.Empty(t, meta1.(*metadataV2).MetadataLog)

	// Build metadata #2 - this should create first metadata log entry
	builder2, err := MetadataBuilderFromBase(meta1, "s3://bucket/test/location/metadata/v2.json")
	require.NoError(t, err)
	err = builder2.SetProperties(map[string]string{
		"test.prop": "value1",
	})
	require.NoError(t, err)
	meta2, err := builder2.Build()
	require.NoError(t, err)
	require.Len(t, meta2.(*metadataV2).MetadataLog, 1)

	// Build metadata #3 - this should have 2 entries
	builder3, err := MetadataBuilderFromBase(meta2, "s3://bucket/test/location/metadata/v3.json")
	require.NoError(t, err)
	err = builder3.SetProperties(map[string]string{
		"test.prop": "value2",
	})
	require.NoError(t, err)
	meta3, err := builder3.Build()
	require.NoError(t, err)
	require.Len(t, meta3.(*metadataV2).MetadataLog, 2)

	// Build metadata #4 - this should have 3 entries
	builder4, err := MetadataBuilderFromBase(meta3, "s3://bucket/test/location/metadata/v4.json")
	require.NoError(t, err)
	err = builder4.SetProperties(map[string]string{
		"test.prop": "value3",
	})
	require.NoError(t, err)
	meta4, err := builder4.Build()
	require.NoError(t, err)
	require.Len(t, meta4.(*metadataV2).MetadataLog, 3)

	// Build metadata #5 - NOW set write.metadata.previous-versions-max=2
	// This is the key test: the trimming should happen immediately using the
	// NEW value (2), not the old/default value (100)
	builder5, err := MetadataBuilderFromBase(meta4, "s3://bucket/test/location/metadata/v5.json")
	require.NoError(t, err)
	err = builder5.SetProperties(map[string]string{
		MetadataPreviousVersionsMaxKey: "2",
		"test.prop":                    "value4",
	})
	require.NoError(t, err)
	meta5, err := builder5.Build()
	require.NoError(t, err)

	// The bug was that it would keep all 4 entries because it read the property
	// from base metadata (which didn't have it set). After the fix, it should
	// correctly trim to 2 entries immediately.
	require.Len(t, meta5.(*metadataV2).MetadataLog, 2,
		"metadata log should be trimmed to 2 entries based on updated property value")

	// Verify the property was actually set
	require.Equal(t, "2", meta5.Properties()[MetadataPreviousVersionsMaxKey])

	// Verify subsequent builds continue to respect the property
	builder6, err := MetadataBuilderFromBase(meta5, "s3://bucket/test/location/metadata/v6.json")
	require.NoError(t, err)
	err = builder6.SetProperties(map[string]string{
		"test.prop": "value5",
	})
	require.NoError(t, err)
	meta6, err := builder6.Build()
	require.NoError(t, err)
	require.Len(t, meta6.(*metadataV2).MetadataLog, 2,
		"subsequent builds should continue to respect the max versions limit")
}

func TestV2SequenceNumberCannotDecrease(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot1 := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   1,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation:  OpAppend,
			Properties: map[string]string{},
		},
		SchemaID: &schemaID,
	}

	err := builder.AddSnapshot(&snapshot1)
	require.NoError(t, err)

	err = builder.SetSnapshotRef(MainBranch, 1, BranchRef, WithMinSnapshotsToKeep(10))
	require.NoError(t, err)

	parentSnapshotID := int64(1)
	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: &parentSnapshotID,
		SequenceNumber:   0, // Lower sequence number than previous
		TimestampMs:      builder.lastUpdatedMS + 1,
		ManifestList:     "/snap-0.avro",
		Summary: &Summary{
			Operation:  OpAppend,
			Properties: map[string]string{},
		},
		SchemaID: &schemaID,
	}
	err = builder.AddSnapshot(&snapshot2)
	require.ErrorContains(t, err, "can't add snapshot with sequence number 0, must be > than last sequence number 1")
}

func TestV3SequenceNumberCannotDecrease(t *testing.T) {
	builder := builderWithoutChanges(3)
	schemaID := 0
	firstRowID1 := int64(0)
	addedRows := int64(10)

	snapshot1 := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID1,
		AddedRows:        &addedRows,
	}

	require.NoError(t, builder.AddSnapshot(&snapshot1))

	firstRowID2 := int64(10)
	parentSnapshotID := int64(1)
	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: &parentSnapshotID,
		SequenceNumber:   0,
		TimestampMs:      builder.lastUpdatedMS + 1,
		ManifestList:     "/snap-0.avro",
		Summary: &Summary{
			Operation:  OpAppend,
			Properties: map[string]string{},
		},
		SchemaID:   &schemaID,
		FirstRowID: &firstRowID2,
		AddedRows:  &addedRows,
	}

	err := builder.AddSnapshot(&snapshot2)
	require.ErrorContains(t, err, "can't add snapshot with sequence number 0, must be > than last sequence number 0")
}

func TestCannotAddDuplicateSnapshotID(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation: OpAppend,
			Properties: map[string]string{
				"spark.app.id":     "local-1662532784305",
				"added-data-files": "4",
				"added-records":    "4",
				"added-files-size": "6001",
			},
		},
		SchemaID: &schemaID,
	}
	require.NoError(t, builder.AddSnapshot(&snapshot))
	require.ErrorContains(t, builder.AddSnapshot(&snapshot), "can't add snapshot with id 2, already exists")
}

func TestLastUpdateIncreasedForPropertyOnlyUpdate(t *testing.T) {
	builder := builderWithoutChanges(2)
	meta, err := builder.Build()
	require.NoError(t, err)
	lastUpdatedMS := builder.lastUpdatedMS
	time.Sleep(5 * time.Millisecond)
	// Set a property

	location := "some-location"

	newBuilder, err := MetadataBuilderFromBase(meta, location)
	require.NoError(t, err)

	err = newBuilder.SetProperties(map[string]string{
		"foo": "bar",
	})
	require.NoError(t, err)
	newMeta, err := newBuilder.Build()
	require.NoError(t, err)
	require.NotNil(t, newMeta)

	// Check that the last updated timestamp has increased
	require.Greater(t, newMeta.LastUpdatedMillis(), lastUpdatedMS, "expected last updated timestamp to increase after property update")
}

func TestAddSnapshotRejectsInvalidTimestamp(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() - 61000,
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation:  OpAppend,
			Properties: map[string]string{},
		},
		SchemaID: &schemaID,
	}
	err := builder.AddSnapshot(&snapshot)
	require.ErrorContains(t, err, "before last updated timestamp")

	snapshot.TimestampMs = builder.base.LastUpdatedMillis() + (60000 * 2)

	err = builder.AddSnapshot(&snapshot)
	require.NoError(t, err)

	// cause an entry to snapshot log by setting the main branch ref
	err = builder.SetSnapshotRef(MainBranch, snapshot.SnapshotID, BranchRef, WithMinSnapshotsToKeep(10))
	require.NoError(t, err)

	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: nil,
		SequenceNumber:   1,
		TimestampMs:      snapshot.TimestampMs - 61000,
		ManifestList:     "/snap-1.avro",
		Summary: &Summary{
			Operation:  OpAppend,
			Properties: map[string]string{},
		},
		SchemaID: &schemaID,
	}

	err = builder.AddSnapshot(&snapshot2)
	require.ErrorContains(t, err, "before last snapshot timestamp")

	snapshot2.TimestampMs = snapshot.TimestampMs + (60000 * 2) + 1
	err = builder.AddSnapshot(&snapshot2)
	require.NoError(t, err)
}

func TestAddSnapshotOnBuilderWithoutBase(t *testing.T) {
	t.Run("parentless snapshot", func(t *testing.T) {
		builder := freshMetadataBuilder(t, 2)
		snapshot := freshBuilderSnapshot(1, nil, 0, time.Now().UnixMilli())

		require.NoError(t, builder.AddSnapshot(&snapshot))

		meta, err := builder.Build()
		require.NoError(t, err)
		require.Len(t, meta.Snapshots(), 1)
		require.Equal(t, snapshot.TimestampMs, meta.LastUpdatedMillis())
	})

	t.Run("snapshot with parent", func(t *testing.T) {
		builder := freshMetadataBuilder(t, 2)
		parentSnapshotID := int64(1)
		snapshot := freshBuilderSnapshot(2, &parentSnapshotID, 1, time.Now().UnixMilli())

		require.NoError(t, builder.AddSnapshot(&snapshot))

		meta, err := builder.Build()
		require.NoError(t, err)
		require.Len(t, meta.Snapshots(), 1)
		require.Equal(t, int64(1), meta.LastSequenceNumber())
	})

	t.Run("rejects sequence number at the initial value", func(t *testing.T) {
		builder := freshMetadataBuilder(t, 2)
		parentSnapshotID := int64(1)
		snapshot := freshBuilderSnapshot(2, &parentSnapshotID, 0, time.Now().UnixMilli())

		err := builder.AddSnapshot(&snapshot)
		require.ErrorContains(t, err, "can't add snapshot with sequence number 0, must be > than last sequence number 0")
	})

	t.Run("rejects timestamp before last update", func(t *testing.T) {
		builder := freshMetadataBuilder(t, 2)
		now := time.Now().UnixMilli()
		first := freshBuilderSnapshot(1, nil, 0, now)
		require.NoError(t, builder.AddSnapshot(&first))

		// No ref has been set, so the snapshot log is empty and this exercises the
		// last-updated bound rather than the last-snapshot bound.
		require.Empty(t, builder.snapshotLog)
		second := freshBuilderSnapshot(2, nil, 1, now-(2*oneMinuteInMs))

		err := builder.AddSnapshot(&second)
		require.ErrorContains(t, err, "before last updated timestamp")
	})
}

func TestAddSnapshotOnBuilderWithoutBaseV3(t *testing.T) {
	// v3 row lineage validation only became reachable for a builder without base
	// metadata once AddSnapshot stopped panicking before it.
	builder := freshMetadataBuilder(t, 3)
	firstRowID, addedRows := int64(0), int64(10)
	snapshot := freshBuilderSnapshot(1, nil, 0, time.Now().UnixMilli())
	snapshot.FirstRowID, snapshot.AddedRows = &firstRowID, &addedRows

	require.NoError(t, builder.AddSnapshot(&snapshot))
	require.Equal(t, addedRows, builder.NextRowID())

	behindFirstRowID := int64(5)
	parentSnapshotID := int64(1)
	stale := freshBuilderSnapshot(2, &parentSnapshotID, 1, time.Now().UnixMilli())
	stale.FirstRowID, stale.AddedRows = &behindFirstRowID, &addedRows

	err := builder.AddSnapshot(&stale)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.ErrorContains(t, err, "first-row-id 5 is behind table next-row-id 10")

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Len(t, meta.Snapshots(), 1)
	require.Equal(t, addedRows, meta.NextRowID())
}

func TestAddSnapshotStaleValuesAreCommitConflicts(t *testing.T) {
	now := time.Now().UnixMilli()
	parentID := int64(1)

	t.Run("sequence number taken by a peer", func(t *testing.T) {
		builder := freshMetadataBuilder(t, 2)
		peer := freshBuilderSnapshot(1, nil, 1, now)
		require.NoError(t, builder.AddSnapshot(&peer))
		stale := freshBuilderSnapshot(2, &parentID, 1, now)

		err := builder.AddSnapshot(&stale)
		require.ErrorIs(t, err, ErrCommitFailed)
		require.ErrorContains(t, err, "can't add snapshot with sequence number 1, must be > than last sequence number 1")
	})

	t.Run("first-row-id behind next-row-id", func(t *testing.T) {
		builder := freshMetadataBuilder(t, 3)
		firstRowID, addedRows := int64(0), int64(10)
		peer := freshBuilderSnapshot(1, nil, 1, now)
		peer.FirstRowID, peer.AddedRows = &firstRowID, &addedRows
		require.NoError(t, builder.AddSnapshot(&peer))
		stale := freshBuilderSnapshot(2, &parentID, 2, now)
		stale.FirstRowID, stale.AddedRows = &firstRowID, &addedRows

		err := builder.AddSnapshot(&stale)
		require.ErrorIs(t, err, ErrCommitFailed)
		require.ErrorIs(t, err, ErrInvalidRowLineage)
		require.ErrorContains(t, err, "first-row-id 0 is behind table next-row-id 10")
	})

	t.Run("timestamp before last update", func(t *testing.T) {
		builder := freshMetadataBuilder(t, 2)
		first := freshBuilderSnapshot(1, nil, 1, now)
		require.NoError(t, builder.AddSnapshot(&first))
		stale := freshBuilderSnapshot(2, &parentID, 2, now-2*oneMinuteInMs)

		err := builder.AddSnapshot(&stale)
		require.ErrorContains(t, err, "before last updated timestamp")
		require.NotErrorIs(t, err, ErrCommitFailed)
	})

	t.Run("missing first-row-id", func(t *testing.T) {
		builder := freshMetadataBuilder(t, 3)
		snap := freshBuilderSnapshot(1, nil, 1, now)

		err := builder.AddSnapshot(&snap)
		require.ErrorIs(t, err, ErrInvalidRowLineage)
		require.NotErrorIs(t, err, ErrCommitFailed)
	})
}

func TestAddSnapshotV3RejectsFirstRowIDAheadOfNextRowID(t *testing.T) {
	builder := freshMetadataBuilder(t, 3)
	firstRowID, addedRows := int64(1), int64(1)
	snapshot := freshBuilderSnapshot(1, nil, 0, time.Now().UnixMilli())
	snapshot.FirstRowID, snapshot.AddedRows = &firstRowID, &addedRows

	err := builder.AddSnapshot(&snapshot)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.ErrorContains(t, err, "first-row-id 1 is ahead of table next-row-id 0")
	require.Zero(t, builder.NextRowID())

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Empty(t, meta.Snapshots())
}

func TestAddSnapshotV3RejectsForwardRowIDAfterAllocation(t *testing.T) {
	builder := freshMetadataBuilder(t, 3)
	now := time.Now().UnixMilli()
	startRowID, addedRows := int64(0), int64(5)
	committed := freshBuilderSnapshot(1, nil, 1, now)
	committed.FirstRowID, committed.AddedRows = &startRowID, &addedRows
	require.NoError(t, builder.AddSnapshot(&committed))
	require.Equal(t, int64(5), builder.NextRowID())

	parentID := int64(1)
	forwardRowID, moreRows := int64(6), int64(1)
	invalid := freshBuilderSnapshot(2, &parentID, 2, now+1)
	invalid.FirstRowID, invalid.AddedRows = &forwardRowID, &moreRows
	updateCount := len(builder.updates)
	lastUpdated := builder.LastUpdatedMS()
	lastSequence := builder.currentLastSequenceNumber()
	err := builder.AddSnapshot(&invalid)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.NotErrorIs(t, err, ErrCommitFailed)
	require.Equal(t, int64(5), builder.NextRowID())
	require.Len(t, builder.updates, updateCount)
	require.Equal(t, lastUpdated, builder.LastUpdatedMS())
	require.Equal(t, lastSequence, builder.currentLastSequenceNumber())

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Len(t, meta.Snapshots(), 1)
	require.Equal(t, int64(1), meta.Snapshots()[0].SnapshotID)

	firstRowID := builder.NextRowID()
	invalid.FirstRowID = &firstRowID
	require.NoError(t, builder.AddSnapshot(&invalid))
	require.Equal(t, int64(6), builder.NextRowID())
	require.Len(t, builder.updates, updateCount+1)

	meta, err = builder.Build()
	require.NoError(t, err)
	require.Len(t, meta.Snapshots(), 2)
	require.Equal(t, int64(2), meta.Snapshots()[1].SnapshotID)
}

func TestAddSnapshotUpdateOnBuilderWithoutBase(t *testing.T) {
	builder := freshMetadataBuilder(t, 2)
	parentSnapshotID := int64(1)
	snapshot := freshBuilderSnapshot(2, &parentSnapshotID, 1, time.Now().UnixMilli())
	update := NewAddSnapshotUpdate(&snapshot)

	require.NoError(t, builder.AddSnapshotUpdate(update))

	// AddSnapshotUpdate must store the caller's update verbatim rather than
	// rebuilding it, so runtime-only fields survive the OCC retry path.
	require.NotEmpty(t, builder.updates)
	stored, ok := builder.updates[len(builder.updates)-1].(*addSnapshotUpdate)
	require.True(t, ok, "expected last update to be *addSnapshotUpdate, got %T", builder.updates[len(builder.updates)-1])
	require.Same(t, update, stored)

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Len(t, meta.Snapshots(), 1)
	require.Equal(t, int64(1), meta.LastSequenceNumber())
}

func TestConstructDefaultMainBranch(t *testing.T) {
	// TODO: Not sure what this test is supposed to do Rust: `test_construct_default_main_branch`
	meta, err := getTestTableMetadata("TableMetadataV2Valid.json")
	require.NoError(t, err)
	require.NotNil(t, meta)

	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	meta, err = builder.Build()
	require.NoError(t, err)
	require.NotNil(t, meta)

	require.Equal(t, meta.(*metadataV2).SnapshotRefs[MainBranch].SnapshotID, meta.CurrentSnapshot().SnapshotID)
}

func TestAddIncompatibleCurrentSchemaFails(t *testing.T) {
	builder := builderWithoutChanges(2)
	addedSchema := iceberg.NewSchema(1)
	err := builder.AddSchema(addedSchema)
	require.NoError(t, err)
	err = builder.SetCurrentSchemaID(1)
	require.NoError(t, err)
	_, err = builder.Build()
	require.ErrorContains(t, err, "with source id 3 not found in schema")
}

func TestRemoveMainSnapshotRef(t *testing.T) {
	meta, err := getTestTableMetadata("TableMetadataV2Valid.json")
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.NotNil(t, meta.CurrentSnapshot())
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.NotNil(t, builder.currentSnapshotID)
	if _, ok := builder.refs[MainBranch]; !ok {
		t.Fatal("expected main branch to exist")
	}
	err = builder.RemoveSnapshotRef(MainBranch)
	require.NoError(t, err)
	require.Nil(t, builder.currentSnapshotID)
	meta, err = builder.Build()
	require.NoError(t, err)
	require.NotNil(t, meta)
}

func TestActiveSchemaCannotBeRemoved(t *testing.T) {
	builder := builderWithoutChanges(2)
	// Try to remove the current schema
	require.ErrorContains(t, builder.RemoveSchemas([]int{0}), "can't remove current schema with id 0")
}

func TestRemoveSchemas(t *testing.T) {
	meta, err := getTestTableMetadata("TableMetadataV2Valid.json")
	require.NoError(t, err)
	require.Len(t, meta.Schemas(), 2, "expected 2 schemas in the metadata")
	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	err = builder.RemoveSchemas([]int{0, 99})
	require.NoError(t, err, "expected to remove schema with ID 1")
	newMeta, err := builder.Build()
	require.NoError(t, err)
	require.Len(t, newMeta.Schemas(), 1, "expected 1 schema in the metadata after removal")
	require.Equal(t, 1, newMeta.CurrentSchema().ID, "expected current schema to be 1")
	require.Equal(t, 1, newMeta.(*metadataV2).CurrentSchemaID)
	require.Len(t, builder.updates, 1, "expected one update for schema removal")
	require.Equal(t, builder.updates[0].Action(), UpdateRemoveSchemas)
	require.Equal(t, builder.updates[0].(*removeSchemasUpdate).SchemaIDs, []int{0}, "expected schema ID 0 to be removed")
}

func TestRemoveSchemasNoMatchDoesNotUpdate(t *testing.T) {
	for _, count := range []int{0, 1, 2, 8, 9, 16, 17, 32, 33, 64} {
		t.Run(fmt.Sprintf("requested=%d", count), func(t *testing.T) {
			builder := builderWithoutChanges(2)
			originalSchemas := slices.Clone(builder.schemaList)
			requested := make([]int, count)
			for i := range requested {
				requested[i] = 99 + i
			}

			require.NoError(t, builder.RemoveSchemas(requested))
			require.Empty(t, builder.updates)
			require.Equal(t, originalSchemas, builder.schemaList)
		})
	}
}

func TestRemoveSchemasSingleID(t *testing.T) {
	for _, id := range []int{1, 7} {
		t.Run(fmt.Sprintf("id=%d", id), func(t *testing.T) {
			builder := MetadataBuilder{
				schemaList: []*iceberg.Schema{
					iceberg.NewSchema(1),
					iceberg.NewSchema(4),
					iceberg.NewSchema(7),
				},
				currentSchemaID: 4,
			}

			require.NoError(t, builder.RemoveSchemas([]int{id}))
			require.Len(t, builder.schemaList, 2)
			if id == 1 {
				require.Equal(t, []int{4, 7}, []int{builder.schemaList[0].ID, builder.schemaList[1].ID})
			} else {
				require.Equal(t, []int{1, 4}, []int{builder.schemaList[0].ID, builder.schemaList[1].ID})
			}
			require.Equal(t, 4, builder.currentSchemaID)
			require.Len(t, builder.updates, 1)
			require.Equal(t, []int{id}, builder.updates[0].(*removeSchemasUpdate).SchemaIDs)
		})
	}
}

func TestRemoveSchemasPreservesStoredOrderAndIgnoresDuplicates(t *testing.T) {
	for _, count := range []int{4, 8, 9, 16, 17, 32, 33, 64} {
		t.Run(fmt.Sprintf("requested=%d", count), func(t *testing.T) {
			builder := MetadataBuilder{
				schemaList: []*iceberg.Schema{
					iceberg.NewSchema(4),
					iceberg.NewSchema(1),
					iceberg.NewSchema(8),
					iceberg.NewSchema(7),
					iceberg.NewSchema(2),
				},
				currentSchemaID: 4,
			}
			requested := []int{7, 1, 7, 123}
			for len(requested) < count {
				requested = append(requested, 123+len(requested))
			}

			require.NoError(t, builder.RemoveSchemas(requested))
			require.Len(t, builder.schemaList, 3)
			require.Equal(t, []int{4, 8, 2}, []int{builder.schemaList[0].ID, builder.schemaList[1].ID, builder.schemaList[2].ID})
			require.Len(t, builder.updates, 1)
			// Preserve the existing Go payload: only IDs found in metadata, in stored order.
			require.Equal(t, []int{1, 7}, builder.updates[0].(*removeSchemasUpdate).SchemaIDs)
		})
	}
}

func TestRemoveSchemasProtectsCurrentSchemaBeforeMutation(t *testing.T) {
	for _, count := range []int{3, 8, 9, 16, 17, 32, 33, 64} {
		t.Run(fmt.Sprintf("requested=%d", count), func(t *testing.T) {
			builder := MetadataBuilder{
				schemaList: []*iceberg.Schema{
					iceberg.NewSchema(1),
					iceberg.NewSchema(2),
				},
				currentSchemaID: 2,
			}
			originalSchemas := slices.Clone(builder.schemaList)
			requested := make([]int, count)
			for i := range requested {
				requested[i] = 1
			}
			requested[len(requested)-1] = 2

			err := builder.RemoveSchemas(requested)
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, "can't remove current schema with id 2")
			require.Equal(t, originalSchemas, builder.schemaList)
			require.Empty(t, builder.updates)
		})
	}
}

// Java: TestTableMetadata.testUpdateSchema
func TestUpdateSchema(t *testing.T) {
	// Test schema updates and evolution
	schema1 := iceberg.NewSchema(
		0,
		iceberg.NestedField{ID: 1, Name: "y", Type: iceberg.PrimitiveTypes.Int64, Required: true, Doc: "comment"},
	)

	meta, err := NewMetadata(
		schema1,
		iceberg.UnpartitionedSpec,
		UnsortedSortOrder,
		"s3://bucket/test/location",
		map[string]string{},
	)
	require.NoError(t, err)

	require.Equal(t, 0, meta.CurrentSchema().ID)
	require.Len(t, meta.Schemas(), 1)
	require.Equal(t, 1, meta.LastColumnID())

	// Update schema by adding a field
	schema2 := iceberg.NewSchema(
		1,
		iceberg.NestedField{ID: 1, Name: "y", Type: iceberg.PrimitiveTypes.Int64, Required: true, Doc: "comment"},
		iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.PrimitiveTypes.String, Required: true},
	)

	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	err = builder.AddSchema(schema2)
	require.NoError(t, err)

	err = builder.SetCurrentSchemaID(-1) // Use last added
	require.NoError(t, err)

	updatedMeta, err := builder.Build()
	require.NoError(t, err)

	require.Equal(t, 1, updatedMeta.CurrentSchema().ID)
	require.Len(t, updatedMeta.Schemas(), 2)
	require.Equal(t, 2, updatedMeta.LastColumnID())

	// Verify both schemas are preserved
	schemas := updatedMeta.Schemas()
	require.True(t, schemas[0].Equals(schema1))
	require.True(t, schemas[1].Equals(schema2))
}

func TestDefaultSpecCannotBeRemoved(t *testing.T) {
	builder := builderWithoutChanges(2)

	require.ErrorContains(t, builder.RemovePartitionSpecs([]int{0}), "can't remove default partition spec with id 0")
}

func TestReservedPropertiesCannotBeMutated(t *testing.T) {
	properties := ReservedProperties()
	index := slices.Index(properties, PropertyFormatVersion)
	require.NotEqual(t, -1, index)

	properties[index] = "not-reserved"
	require.Contains(t, ReservedProperties(), PropertyFormatVersion)
	require.NotContains(t, ReservedProperties(), "not-reserved")

	builder := builderWithoutChanges(2)
	require.ErrorContains(t,
		builder.SetProperties(iceberg.Properties{PropertyFormatVersion: "2"}),
		"can't set reserved property "+PropertyFormatVersion)
	require.ErrorContains(t,
		builder.RemoveProperties([]string{PropertyFormatVersion}),
		"can't remove reserved property "+PropertyFormatVersion)
	require.NoError(t, builder.SetProperties(iceberg.Properties{"not-reserved": "allowed"}))
}

func TestSetReservedPropertiesFails(t *testing.T) {
	builder := builderWithoutChanges(2)

	// Test that setting non-reserved properties works
	err := builder.SetProperties(iceberg.Properties{
		"custom-property":         "value1",
		"another-custom-property": "value2",
	})
	require.NoError(t, err)
	require.True(t, builder.HasChanges())

	// Test setting each reserved property individually
	for _, reserved := range ReservedProperties() {
		err := builder.SetProperties(iceberg.Properties{reserved: "some-value"})
		require.ErrorContains(t, err, "can't set reserved property "+reserved)
	}

	// Test setting multiple properties where one is reserved
	err = builder.SetProperties(iceberg.Properties{
		"custom-property":         "allowed",
		PropertyCurrentSnapshotID: "12345",
		"another-custom-property": "also-allowed",
	})
	require.ErrorContains(t, err, "can't set reserved property "+PropertyCurrentSnapshotID)
}

func TestSnapshotTimestampReservedPropertyKey(t *testing.T) {
	const canonical = "current-snapshot-timestamp-ms"
	const oldKey = "current-snapshot-timestamp"

	require.Equal(t, canonical, PropertyCurrentSnapshotTimestamp)

	builder := builderWithoutChanges(2)
	require.ErrorContains(t, builder.SetProperties(iceberg.Properties{canonical: "123"}), "can't set reserved property "+canonical)
	require.ErrorContains(t, builder.RemoveProperties([]string{canonical}), "can't remove reserved property "+canonical)
	require.False(t, builder.HasChanges())

	// The old spelling is not reserved by Iceberg.
	require.NoError(t, builder.SetProperties(iceberg.Properties{oldKey: "custom"}))
	require.Equal(t, "custom", builder.props[oldKey])
	require.NoError(t, builder.RemoveProperties([]string{oldKey}))
	require.NotContains(t, builder.props, oldKey)
}

func TestSetPropertiesClonesProperties(t *testing.T) {
	builder := builderWithoutChanges(2)

	props := iceberg.Properties{"property": "value"}
	require.NoError(t, builder.SetProperties(props))

	props["property"] = "mutated"
	props["added"] = "mutated"

	require.Equal(t, "value", builder.props["property"])
	require.NotContains(t, builder.props, "added")

	require.Len(t, builder.updates, 1)
	firstUpdate := builder.updates[0].(*setPropertiesUpdate)
	require.Equal(t, iceberg.Properties{"property": "value"}, firstUpdate.Updates)

	moreProps := iceberg.Properties{"another-property": "another-value"}
	require.NoError(t, builder.SetProperties(moreProps))
	moreProps["another-property"] = "mutated"

	require.Equal(t, iceberg.Properties{"property": "value"}, firstUpdate.Updates)
	require.Equal(t, "another-value", builder.props["another-property"])
	require.Equal(t, iceberg.Properties{"another-property": "another-value"}, builder.updates[1].(*setPropertiesUpdate).Updates)
}

func TestRemoveReservedPropertiesFails(t *testing.T) {
	builder := builderWithoutChanges(2)

	// Test removing each reserved property individually
	for _, reserved := range ReservedProperties() {
		err := builder.RemoveProperties([]string{reserved})
		require.ErrorContains(t, err, "can't remove reserved property "+reserved)
	}

	// Test removing multiple properties where one is reserved
	err := builder.RemoveProperties([]string{
		"custom-property",
		PropertyUUID,
		"another-custom-property",
	})
	require.ErrorContains(t, err, "can't remove reserved property "+PropertyUUID)

	// Add some custom properties first, then test that removing non-reserved properties works
	require.NoError(t, builder.SetProperties(iceberg.Properties{
		"custom-property":         "value1",
		"another-custom-property": "value2",
	}))

	err = builder.RemoveProperties([]string{"custom-property"})
	require.NoError(t, err)
	require.True(t, builder.HasChanges())
}

func TestIdsAreReassignedForNewMetadata(t *testing.T) {
	// Create schema with ID 10 (should be reassigned to 0)
	tableSchema := iceberg.NewSchema(
		10,
		iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "y", Type: iceberg.PrimitiveTypes.Int64, Required: true, Doc: "comment"},
		iceberg.NestedField{ID: 3, Name: "z", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	partitionSpec := partitionSpec()
	sortOrder := sortOrder()

	metadata, err := NewMetadata(
		tableSchema,
		&partitionSpec,
		sortOrder,
		"file:///tmp/iceberg-test",
		map[string]string{},
	)

	require.NoError(t, err)
	require.NotNil(t, metadata)

	require.Equal(t, 0, metadata.CurrentSchema().ID)
	require.Equal(t, 0, metadata.(*metadataV2).CurrentSchemaID)
}

func TestNewMetadataChanges(t *testing.T) {
	tableSchema := schema()
	partitionSpec := partitionSpec()
	sortOrder := sortOrder()
	properties := map[string]string{
		"property 1": "value 1",
	}

	builder, err := NewMetadataBuilder(1)
	require.NoError(t, err)
	require.NoError(t, builder.SetLoc("file:///tmp/iceberg-test"))
	require.NoError(t, builder.AddSchema(&tableSchema))
	require.NoError(t, builder.SetCurrentSchemaID(-1))
	require.NoError(t, builder.AddPartitionSpec(&partitionSpec, true))
	require.NoError(t, builder.SetDefaultSpecID(-1))
	require.NoError(t, builder.AddSortOrder(&sortOrder))
	require.NoError(t, builder.SetDefaultSortOrderID(-1))
	require.NoError(t, builder.SetProperties(properties))

	_, err = builder.Build()
	require.NoError(t, err)

	require.Len(t, builder.updates, 8)

	require.IsType(t, &setLocationUpdate{}, builder.updates[0])
	require.Equal(t, "file:///tmp/iceberg-test", builder.updates[0].(*setLocationUpdate).Location)

	require.IsType(t, &addSchemaUpdate{}, builder.updates[1])
	require.True(t, builder.updates[1].(*addSchemaUpdate).Schema.Equals(&tableSchema))

	require.IsType(t, &setCurrentSchemaUpdate{}, builder.updates[2])
	require.Equal(t, -1, builder.updates[2].(*setCurrentSchemaUpdate).SchemaID)

	require.IsType(t, &addPartitionSpecUpdate{}, builder.updates[3])
	// For new tables, field IDs should be assigned (1000 for first partition field)
	addedSpec := builder.updates[3].(*addPartitionSpecUpdate).Spec
	require.Equal(t, 0, addedSpec.ID())
	require.Equal(t, 1, addedSpec.Len())
	require.Equal(t, 1000, addedSpec.Field(0).FieldID)

	require.IsType(t, &setDefaultSpecUpdate{}, builder.updates[4])
	require.Equal(t, -1, builder.updates[4].(*setDefaultSpecUpdate).SpecID)

	require.IsType(t, &addSortOrderUpdate{}, builder.updates[5])
	require.True(t, builder.updates[5].(*addSortOrderUpdate).SortOrder.Equals(sortOrder))

	require.IsType(t, &setDefaultSortOrderUpdate{}, builder.updates[6])
	require.Equal(t, -1, builder.updates[6].(*setDefaultSortOrderUpdate).SortOrderID)

	require.IsType(t, &setPropertiesUpdate{}, builder.updates[7])
	require.Equal(t, iceberg.Properties{"property 1": "value 1"}, builder.updates[7].(*setPropertiesUpdate).Updates)
}

func TestNewMetadataChangesUnpartitionedUnsorted(t *testing.T) {
	tableSchema := *iceberg.NewSchema(0)
	partitionSpec := *iceberg.UnpartitionedSpec
	sortOrder := UnsortedSortOrder

	builder, err := NewMetadataBuilder(1)
	require.NoError(t, err)
	require.NoError(t, builder.SetLoc("file:///tmp/iceberg-test"))
	require.NoError(t, builder.AddSchema(&tableSchema))
	require.NoError(t, builder.SetCurrentSchemaID(-1))
	require.NoError(t, builder.AddPartitionSpec(&partitionSpec, true))
	require.NoError(t, builder.SetDefaultSpecID(-1))
	require.NoError(t, builder.AddSortOrder(&sortOrder))
	require.NoError(t, builder.SetDefaultSortOrderID(-1))

	_, err = builder.Build()
	require.NoError(t, err)

	// Verify the expected updates were created (7 updates, no properties)
	require.Len(t, builder.updates, 7)

	// Check each update type in order
	require.IsType(t, &setLocationUpdate{}, builder.updates[0])
	require.Equal(t, "file:///tmp/iceberg-test", builder.updates[0].(*setLocationUpdate).Location)

	require.IsType(t, &addSchemaUpdate{}, builder.updates[1])
	require.True(t, builder.updates[1].(*addSchemaUpdate).Schema.Equals(&tableSchema))

	require.IsType(t, &setCurrentSchemaUpdate{}, builder.updates[2])
	require.Equal(t, -1, builder.updates[2].(*setCurrentSchemaUpdate).SchemaID)

	require.IsType(t, &addPartitionSpecUpdate{}, builder.updates[3])

	addedSpec := builder.updates[3].(*addPartitionSpecUpdate).Spec
	require.Equal(t, 0, addedSpec.ID())
	require.Equal(t, 0, addedSpec.Len()) // Unpartitioned = no fields

	require.IsType(t, &setDefaultSpecUpdate{}, builder.updates[4])
	require.Equal(t, -1, builder.updates[4].(*setDefaultSpecUpdate).SpecID)

	require.IsType(t, &addSortOrderUpdate{}, builder.updates[5])
	require.True(t, builder.updates[5].(*addSortOrderUpdate).SortOrder.Equals(sortOrder))

	require.IsType(t, &setDefaultSortOrderUpdate{}, builder.updates[6])
	require.Equal(t, -1, builder.updates[6].(*setDefaultSortOrderUpdate).SortOrderID)
}

func TestSetCurrentSchemaChangeIsMinusOneIfSchemaWasAddedInThisChange(t *testing.T) {
	builder := builderWithoutChanges(2)

	addedSchema := iceberg.NewSchema(
		1,
		iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "y", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "z", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 4, Name: "a", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)

	err := builder.AddSchema(addedSchema)
	require.NoError(t, err)

	err = builder.SetCurrentSchemaID(1)
	require.NoError(t, err)

	_, err = builder.Build()
	require.NoError(t, err)

	// Should have 2 updates
	require.Len(t, builder.updates, 2)

	// First update should be AddSchema
	require.IsType(t, &addSchemaUpdate{}, builder.updates[0])
	require.True(t, builder.updates[0].(*addSchemaUpdate).Schema.Equals(addedSchema))

	// Second update should be SetCurrentSchema with schema_id = -1 (indicates last added)
	require.IsType(t, &setCurrentSchemaUpdate{}, builder.updates[1])
	require.Equal(t, -1, builder.updates[1].(*setCurrentSchemaUpdate).SchemaID)
}

func TestNoMetadataLogForCreateTable(t *testing.T) {
	tableSchema := schema()
	partitionSpec := partitionSpec()
	sortOrder := sortOrder()

	metadata, err := NewMetadata(
		&tableSchema,
		&partitionSpec,
		sortOrder,
		"file:///tmp/iceberg-test",
		map[string]string{},
	)

	require.NoError(t, err)
	require.NotNil(t, metadata)

	require.Len(t, metadata.(*metadataV2).MetadataLog, 0)
}

func TestNoMetadataLogEntryForNoPreviousLocation(t *testing.T) {
	builder := builderWithoutChanges(2)
	require.NoError(t, builder.SetLoc("file:///tmp/iceberg-test"))
	metadata, err := builder.Build()
	require.NoError(t, err)
	require.NotNil(t, metadata)
	require.Len(t, metadata.(*metadataV2).MetadataLog, 1)

	newBuilder, err := MetadataBuilderFromBase(metadata, "")
	require.NoError(t, err)

	err = newBuilder.SetProperties(map[string]string{
		"foo": "bar",
	})
	require.NoError(t, err)

	newMetadata, err := newBuilder.Build()
	require.NoError(t, err)

	require.Len(t, newMetadata.(*metadataV2).MetadataLog, 1)
}

func TestFromMetadataGeneratesMetadataLog(t *testing.T) {
	metadataPath := "s3://bucket/test/location/metadata/metadata1.json"

	tableSchema := schema()
	partitionSpec := partitionSpec()
	sortOrder := sortOrder()

	metadata, err := NewMetadata(
		&tableSchema,
		&partitionSpec,
		sortOrder,
		"file:///tmp/iceberg-test",
		map[string]string{},
	)
	require.NoError(t, err)
	require.NotNil(t, metadata)

	builder, err := MetadataBuilderFromBase(metadata, metadataPath)
	require.NoError(t, err)

	err = builder.AddSortOrder(&UnsortedSortOrder)
	require.NoError(t, err)

	newMetadata, err := builder.Build()
	require.NoError(t, err)

	require.Len(t, newMetadata.(*metadataV2).MetadataLog, 1)
	require.Equal(t, metadataPath, newMetadata.(*metadataV2).MetadataLog[0].MetadataFile)
}

func TestUnsupportedTypes(t *testing.T) {
	TestTypes := []iceberg.Type{
		iceberg.TimestampNsType{},
		iceberg.TimestampTzNsType{},
		iceberg.GeometryType{},
		iceberg.GeographyType{},
	}
	for _, typ := range TestTypes {
		for unsupportedVersion := 1; unsupportedVersion < minFormatVersionForType(typ); unsupportedVersion++ {
			t.Run(fmt.Sprintf("Unsupported type %s in version %d", typ.String(), unsupportedVersion), func(t *testing.T) {
				sc := generateTypeSchema(typ)
				err := checkSchemaCompatibility(sc, unsupportedVersion)
				minVersion := minFormatVersionForType(typ)
				getField := func(id int) iceberg.NestedField {
					if f, ok := sc.FindFieldByID(id); ok {
						return f
					}
					panic(fmt.Sprintf("Field with ID %d not found in schema", id))
				}
				getCol := func(id int) string {
					if f, ok := sc.FindColumnName(id); ok {
						return f
					}
					panic(fmt.Sprintf("Column with source ID %d not found in schema", id))
				}
				getErrField := func(id int) IncompatibleField {
					return IncompatibleField{
						Field:   getField(id),
						ColName: getCol(id),
						UnsupportedType: &UnsupportedType{
							minVersion,
						},
						InvalidDefault: nil,
					}
				}
				require.Equal(t, ErrIncompatibleSchema{
					fields: []IncompatibleField{
						getErrField(2),
						getErrField(4),
						getErrField(6),
						getErrField(7),
						getErrField(9),
					},
					formatVersion: unsupportedVersion,
				}, err)
				errorString := fmt.Sprintf(
					`invalid schema: for v%d:
- invalid type for top: %s is not supported until v%d
- invalid type for arr.element: %s is not supported until v%d
- invalid type for struct.inner_op: %s is not supported until v%d
- invalid type for struct.inner_req: %s is not supported until v%d
- invalid type for struct.struct_arr.deep: %s is not supported until v%d`, unsupportedVersion, typ, minVersion, typ, minVersion, typ, minVersion, typ, minVersion, typ, minVersion)
				require.ErrorContains(t, err, errorString)
				require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			})
		}
	}
}

func TestAddSnapshotV3RequiresRowLineage(t *testing.T) {
	builder := builderWithoutChanges(3)
	schemaID := 0
	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}

	err := builder.AddSnapshot(&snapshot)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.ErrorContains(t, err, "first-row-id is required for v3 snapshots")
}

func TestAddSnapshotV3RejectsFirstRowIDBehindNextRowID(t *testing.T) {
	builder := builderWithoutChanges(3)
	schemaID := 0
	firstRowID := int64(0)
	addedRows := int64(100)

	snapshot1 := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID,
		AddedRows:        &addedRows,
	}
	require.NoError(t, builder.AddSnapshot(&snapshot1))

	behindFirstRowID := int64(50)
	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: nil,
		SequenceNumber:   1,
		TimestampMs:      builder.base.LastUpdatedMillis() + 2,
		ManifestList:     "/snap-2.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &behindFirstRowID,
		AddedRows:        &addedRows,
	}

	err := builder.AddSnapshot(&snapshot2)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.ErrorContains(t, err, "first-row-id 50 is behind table next-row-id 100")
}

func TestAddSnapshotV3UpdatesNextRowID(t *testing.T) {
	builder := builderWithoutChanges(3)
	schemaID := 0

	firstRowID1 := int64(0)
	addedRows1 := int64(30)
	snapshot1 := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID1,
		AddedRows:        &addedRows1,
	}
	require.NoError(t, builder.AddSnapshot(&snapshot1))
	require.Equal(t, int64(30), *builder.nextRowID)

	firstRowID2 := int64(30)
	addedRows2 := int64(28)
	snapshot2 := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: nil,
		SequenceNumber:   1,
		TimestampMs:      builder.base.LastUpdatedMillis() + 2,
		ManifestList:     "/snap-2.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID2,
		AddedRows:        &addedRows2,
	}
	require.NoError(t, builder.AddSnapshot(&snapshot2))
	require.Equal(t, int64(58), *builder.nextRowID)

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, int64(58), meta.NextRowID())
}

func TestAddSnapshotV3ValidatesNegativeFirstRowID(t *testing.T) {
	builder := builderWithoutChanges(3)
	schemaID := 0
	negativeFirstRowID := int64(-1)
	addedRows := int64(100)

	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &negativeFirstRowID,
		AddedRows:        &addedRows,
	}

	err := builder.AddSnapshot(&snapshot)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.ErrorContains(t, err, "first-row-id cannot be negative")
}

func TestAddSnapshotV3ValidatesNegativeAddedRows(t *testing.T) {
	builder := builderWithoutChanges(3)
	schemaID := 0
	firstRowID := int64(0)
	negativeAddedRows := int64(-1)

	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID,
		AddedRows:        &negativeAddedRows,
	}

	err := builder.AddSnapshot(&snapshot)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.ErrorContains(t, err, "added-rows cannot be negative")
}

func TestAddSnapshotV3RequiresAddedRowsWhenFirstRowIDSet(t *testing.T) {
	builder := builderWithoutChanges(3)
	schemaID := 0
	firstRowID := int64(0)

	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID,
		AddedRows:        nil,
	}

	err := builder.AddSnapshot(&snapshot)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.ErrorContains(t, err, "added-rows is required when first-row-id is set")
}

func TestAddSnapshotV2DoesNotRequireRowLineage(t *testing.T) {
	builder := builderWithoutChanges(2)
	schemaID := 0
	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
	}

	err := builder.AddSnapshot(&snapshot)
	require.NoError(t, err)
}

func TestAddSnapshotV3AcceptsFirstRowIDEqualToNextRowID(t *testing.T) {
	builder := builderWithoutChanges(3)
	schemaID := 0
	firstRowID := int64(0)
	addedRows := int64(100)

	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID,
		AddedRows:        &addedRows,
	}

	err := builder.AddSnapshot(&snapshot)
	require.NoError(t, err)
	require.Equal(t, int64(100), *builder.nextRowID)
}

func TestAddSnapshotV3AcceptsZeroAddedRows(t *testing.T) {
	// Asserts spec-permitted no-op behavior: a zero-added-rows snapshot
	// (delete-only or metadata-only commit) leaves next-row-id unchanged. The
	// cursor is first advanced to a non-zero value so the assertion is
	// falsifiable — a regression that advanced the cursor on every commit would
	// be caught. This is NOT coverage of the overflow guard — see
	// TestAddSnapshotV3RejectsNextRowIDOverflow.
	builder := builderWithoutChanges(3)
	schemaID := 0

	appendFirstRowID := int64(0)
	appendAddedRows := int64(50)
	appendSnapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &appendFirstRowID,
		AddedRows:        &appendAddedRows,
	}
	require.NoError(t, builder.AddSnapshot(&appendSnapshot))
	require.Equal(t, int64(50), *builder.nextRowID)

	deleteFirstRowID := int64(50)
	deleteAddedRows := int64(0)
	deleteSnapshot := Snapshot{
		SnapshotID:       2,
		ParentSnapshotID: &appendSnapshot.SnapshotID,
		SequenceNumber:   1,
		TimestampMs:      builder.base.LastUpdatedMillis() + 2,
		ManifestList:     "/snap-2.avro",
		Summary:          &Summary{Operation: OpDelete},
		SchemaID:         &schemaID,
		FirstRowID:       &deleteFirstRowID,
		AddedRows:        &deleteAddedRows,
	}
	require.NoError(t, builder.AddSnapshot(&deleteSnapshot))
	require.Equal(t, int64(50), *builder.nextRowID)
}

func TestAddSnapshotV3RejectsNextRowIDOverflow(t *testing.T) {
	// next-row-id + added-rows must not overflow int64. Seed the cursor near
	// the maximum so a positive added-rows tips it over. This is the only input
	// that reaches the guard: negative added-rows is rejected earlier by
	// Snapshot.ValidateRowLineage.
	builder := builderWithoutChanges(3)
	nearMax := int64(math.MaxInt64 - 10)
	builder.nextRowID = &nearMax

	schemaID := 0
	firstRowID := nearMax
	addedRows := int64(20)
	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID,
		AddedRows:        &addedRows,
	}

	err := builder.AddSnapshot(&snapshot)
	require.ErrorIs(t, err, ErrInvalidRowLineage)
	require.ErrorContains(t, err, "overflows int64")
}

func TestAddSnapshotV3AcceptsMaxInt64NextRowID(t *testing.T) {
	// Boundary: added-rows that fills the cursor to exactly math.MaxInt64 (sum
	// == MaxInt64) must be accepted; the guard rejects only a strictly larger
	// sum. This pins the `>` boundary against an off-by-one to `>=`.
	builder := builderWithoutChanges(3)
	nearMax := int64(math.MaxInt64 - 10)
	builder.nextRowID = &nearMax

	schemaID := 0
	firstRowID := nearMax
	addedRows := int64(10)
	snapshot := Snapshot{
		SnapshotID:       1,
		ParentSnapshotID: nil,
		SequenceNumber:   0,
		TimestampMs:      builder.base.LastUpdatedMillis() + 1,
		ManifestList:     "/snap-1.avro",
		Summary:          &Summary{Operation: OpAppend},
		SchemaID:         &schemaID,
		FirstRowID:       &firstRowID,
		AddedRows:        &addedRows,
	}

	require.NoError(t, builder.AddSnapshot(&snapshot))
	require.Equal(t, int64(math.MaxInt64), *builder.nextRowID)
}

func generateTypeSchema(typ iceberg.Type) *iceberg.Schema {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{
			Type: iceberg.Int64Type{}, ID: 1, Name: "id", Required: true,
		},
		iceberg.NestedField{
			Type: typ, ID: 2, Name: "top",
		},
		iceberg.NestedField{
			Type: iceberg.NewListType(4, typ, true), ID: 3, Name: "arr",
		},
		iceberg.NestedField{
			Type: iceberg.NewStructType(
				iceberg.NestedField{
					Type: typ,
					ID:   6,
					Name: "inner_op",
				},
				iceberg.NestedField{
					Type:     typ,
					ID:       7,
					Name:     "inner_req",
					Required: true,
				},
				iceberg.NestedField{
					ID: 8,
					Type: iceberg.NewStructType(
						iceberg.NestedField{
							Type:     typ,
							ID:       9,
							Name:     "deep",
							Required: false,
						},
					),
					Name: "struct_arr",
				},
			),
			ID:       5,
			Name:     "struct",
			Required: true,
		},
	)

	return sc
}

func TestUnknownTypeValidation(t *testing.T) {
	t.Run("ValidUnknownTypeInFields", func(t *testing.T) {
		validSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
			iceberg.NestedField{ID: 2, Name: "unknown_field", Type: iceberg.UnknownType{}, Required: false},
		)
		err := checkSchemaCompatibility(validSchema, 3)
		require.NoError(t, err, "Valid unknown type schema should pass validation")
	})
	t.Run("InvalidRequiredUnknownType", func(t *testing.T) {
		invalidSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "invalid_unknown", Type: iceberg.UnknownType{}, Required: true},
		)
		err := checkSchemaCompatibility(invalidSchema, 3)
		require.Error(t, err, "should error when unknown type is required")
		require.ErrorContains(t, err, "must be optional")
	})
	t.Run("InvalidInitialDefaultUnknownType", func(t *testing.T) {
		invalidSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "invalid_unknown", Type: iceberg.UnknownType{}, Required: false, InitialDefault: "invalid"},
		)
		err := checkSchemaCompatibility(invalidSchema, 3)
		require.Error(t, err, "should error when unknown type has non-null initial-default")
		require.ErrorContains(t, err, "must have null initial-default")
	})
	t.Run("InvalidWriteDefaultUnknownType", func(t *testing.T) {
		invalidSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "invalid_unknown", Type: iceberg.UnknownType{}, Required: false, WriteDefault: "invalid"},
		)
		err := checkSchemaCompatibility(invalidSchema, 3)
		require.Error(t, err, "should error when unknown type has non-null write-default")
		require.ErrorContains(t, err, "must have null write-default")
	})

	t.Run("ValidNestedUnknownType", func(t *testing.T) {
		validSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
			iceberg.NestedField{ID: 2, Name: "nested", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 3, Name: "unknown_field", Type: iceberg.UnknownType{}, Required: false},
			), Required: false},
		)
		err := checkSchemaCompatibility(validSchema, 3)
		require.NoError(t, err, "Valid nested unknown type schema should pass validation")
	})

	t.Run("InvalidRequiredNestedUnknownType", func(t *testing.T) {
		invalidSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 2, Name: "nested", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 3, Name: "unknown_field", Type: iceberg.UnknownType{}, Required: true},
			), Required: false},
		)
		err := checkSchemaCompatibility(invalidSchema, 3)
		require.Error(t, err, "should error when unknown type is required")
		require.ErrorContains(t, err, "must be optional")
	})

	t.Run("ValidListWithUnknownType", func(t *testing.T) {
		validSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
			iceberg.NestedField{ID: 2, Name: "list", Type: iceberg.NewListType(3, iceberg.UnknownType{}, false), Required: false},
		)
		err := checkSchemaCompatibility(validSchema, 3)
		require.NoError(t, err, "Valid list with unknown type schema should pass validation")
	})

	t.Run("InvalidRequiredListElement", func(t *testing.T) {
		invalidSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
			iceberg.NestedField{ID: 2, Name: "list", Type: iceberg.NewListType(3, iceberg.UnknownType{}, true), Required: false},
		)
		err := checkSchemaCompatibility(invalidSchema, 3)
		require.Error(t, err, "should error when unknown type is required")
		require.ErrorContains(t, err, "must be optional")
	})

	t.Run("ValidMapWithUnknownType", func(t *testing.T) {
		validSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
			iceberg.NestedField{ID: 2, Name: "map", Type: iceberg.NewMapType(3, iceberg.StringType{}, 4, iceberg.UnknownType{}, false), Required: false},
		)
		err := checkSchemaCompatibility(validSchema, 3)
		require.NoError(t, err, "Valid map with unknown type schema should pass validation")
	})

	t.Run("InvalidUnknownMapKey", func(t *testing.T) {
		invalidSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 2, Name: "invalid_map", Type: iceberg.NewMapType(3, iceberg.UnknownType{}, 4, iceberg.StringType{}, false), Required: true},
		)
		err := checkSchemaCompatibility(invalidSchema, 3)
		require.Error(t, err, "should error when unknown type is used as map key")
		require.ErrorContains(t, err, "must be optional")
	})

	t.Run("InvalidUnknownMapValue", func(t *testing.T) {
		invalidSchema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 2, Name: "invalid_map", Type: iceberg.NewMapType(3, iceberg.StringType{}, 4, iceberg.UnknownType{}, true), Required: false},
		)
		err := checkSchemaCompatibility(invalidSchema, 3)
		require.Error(t, err, "should error when unknown type is used as map value")
		require.ErrorContains(t, err, "must be optional")
	})
}

// reservedNonLineageFieldID is a spec-reserved metadata column ID (_file) that
// is not one of the row-lineage columns, exercising the full reserved range
// rather than just iceberg.IsRowLineageColumn.
const reservedNonLineageFieldID = 2147483646

func TestValidateNoReservedFieldIDs(t *testing.T) {
	tests := []struct {
		name       string
		schema     *iceberg.Schema
		wantColumn string // schema path the error must name
		wantID     int
	}{
		{
			name: "top-level row-lineage id with non-canonical name",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: iceberg.RowIDFieldID, Name: "user_id", Type: iceberg.PrimitiveTypes.Int64},
			),
			wantColumn: "user_id",
			wantID:     iceberg.RowIDFieldID,
		},
		{
			name: "top-level non-lineage reserved id",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: reservedNonLineageFieldID, Name: "bad", Type: iceberg.PrimitiveTypes.Int64},
			),
			wantColumn: "bad",
			wantID:     reservedNonLineageFieldID,
		},
		{
			name: "reserved id inside struct child",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "outer", Required: true, Type: iceberg.NewStructType(
					iceberg.NestedField{ID: reservedNonLineageFieldID, Name: "inner", Type: iceberg.PrimitiveTypes.Int64},
				)},
			),
			wantColumn: "outer.inner",
			wantID:     reservedNonLineageFieldID,
		},
		{
			name: "reserved id on list element",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "arr", Required: true, Type: iceberg.NewListType(reservedNonLineageFieldID, iceberg.PrimitiveTypes.Int64, false)},
			),
			wantColumn: "arr.element",
			wantID:     reservedNonLineageFieldID,
		},
		{
			name: "reserved id on map key",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "m", Required: true, Type: iceberg.NewMapType(reservedNonLineageFieldID, iceberg.PrimitiveTypes.String, 2, iceberg.PrimitiveTypes.Int64, false)},
			),
			wantColumn: "m.key",
			wantID:     reservedNonLineageFieldID,
		},
		{
			name: "reserved id on map value",
			schema: iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "m", Required: true, Type: iceberg.NewMapType(2, iceberg.PrimitiveTypes.String, reservedNonLineageFieldID, iceberg.PrimitiveTypes.Int64, false)},
			),
			wantColumn: "m.value",
			wantID:     reservedNonLineageFieldID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateNoReservedFieldIDs(tt.schema)
			require.Error(t, err)
			assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			assert.Contains(t, err.Error(), "reserved metadata column ID")
			assert.Contains(t, err.Error(), tt.wantColumn, "error must report the schema path")
			assert.Contains(t, err.Error(), strconv.Itoa(tt.wantID))
		})
	}

	t.Run("boundary MaxStructFieldID is allowed", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: iceberg.MaxStructFieldID, Name: "ok", Type: iceberg.PrimitiveTypes.Int64},
		)
		require.NoError(t, validateNoReservedFieldIDs(schema))
	})
}

// TestNewMetadataRejectsReservedFieldIDsBeforeReassignment guards the #1107
// regression: reassignIDs would silently remap a user-supplied reserved ID to a
// fresh value, so NewMetadata must reject it up front instead.
func TestNewMetadataRejectsReservedFieldIDsBeforeReassignment(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field iceberg.NestedField
	}{
		{"row_id", iceberg.NestedField{ID: iceberg.RowIDFieldID, Name: "user_id", Type: iceberg.PrimitiveTypes.Int64}},
		{"last_updated_seq", iceberg.NestedField{ID: iceberg.LastUpdatedSequenceNumberFieldID, Name: "seq", Type: iceberg.PrimitiveTypes.Int64}},
		{"non_lineage_reserved", iceberg.NestedField{ID: reservedNonLineageFieldID, Name: "f", Type: iceberg.PrimitiveTypes.Int64}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema := iceberg.NewSchema(1,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				tc.field,
			)

			_, err := NewMetadata(schema, iceberg.UnpartitionedSpec, UnsortedSortOrder,
				"s3://bucket/table", iceberg.Properties{"format-version": "3"})
			require.Error(t, err)
			assert.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			assert.Contains(t, err.Error(), "reserved metadata column ID")
		})
	}
}

// With two fields at ID 0, day(created_at) could randomly become
// day(event) (#2393).
func TestNewMetadataRejectsDuplicateFieldIDs(t *testing.T) {
	newInput := func(createdAtID, eventID int) (*iceberg.Schema, iceberg.PartitionSpec) {
		sc := iceberg.NewSchema(0,
			iceberg.NestedField{ID: createdAtID, Name: "created_at", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
			iceberg.NestedField{ID: eventID, Name: "event", Type: iceberg.PrimitiveTypes.String, Required: true},
		)
		// Keep the spec unbound: the duplicate IDs are intentionally invalid and
		// must be detected when NewMetadata checks the submitted schema.
		spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
			SourceIDs: []int{createdAtID}, FieldID: 1000, Name: "created_day", Transform: iceberg.DayTransform{},
		})

		return sc, spec
	}

	t.Run("partitioned, both ids unset", func(t *testing.T) {
		sc, spec := newInput(0, 0)
		_, err := NewMetadata(sc, &spec, UnsortedSortOrder, "s3://bucket/table", nil)
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		assert.ErrorContains(t, err, "multiple fields for id 0: created_at and event")
	})

	t.Run("unpartitioned, both ids unset", func(t *testing.T) {
		sc, _ := newInput(0, 0)
		_, err := NewMetadata(sc, iceberg.UnpartitionedSpec, UnsortedSortOrder, "s3://bucket/table", nil)
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	})

	t.Run("single zero id keeps the partition on its column", func(t *testing.T) {
		sc, spec := newInput(0, 1)
		meta, err := NewMetadata(sc, &spec, UnsortedSortOrder, "s3://bucket/table", nil)
		require.NoError(t, err)

		gotSpec := meta.PartitionSpec()
		col, ok := meta.CurrentSchema().FindColumnName(gotSpec.Field(0).FirstSourceID())
		require.True(t, ok)
		assert.Equal(t, "created_at", col)
	})

	// Sort source IDs go through the same lookup. A REST create-table request
	// can carry source-id 0 (e.g. Spark numbers new columns from zero), so the
	// order is decoded unbound.
	sortOnFirstColumn := func(t *testing.T) SortOrder {
		var order UnboundSortOrder
		require.NoError(t, json.Unmarshal([]byte(`{"order-id": 1, "fields": [
			{"transform": "identity", "source-id": 0, "direction": "asc", "null-order": "nulls-first"}]}`), &order))

		return order.SortOrder
	}

	t.Run("sorted, both ids unset", func(t *testing.T) {
		sc, _ := newInput(0, 0)
		_, err := NewMetadata(sc, iceberg.UnpartitionedSpec, sortOnFirstColumn(t), "s3://bucket/table", nil)
		require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		assert.ErrorContains(t, err, "multiple fields for id 0: created_at and event")
	})

	t.Run("single zero id keeps the sort on its column", func(t *testing.T) {
		sc, _ := newInput(0, 1)
		meta, err := NewMetadata(sc, iceberg.UnpartitionedSpec, sortOnFirstColumn(t), "s3://bucket/table", nil)
		require.NoError(t, err)

		col, ok := meta.CurrentSchema().FindColumnName(meta.SortOrder().Field(0).SourceIDs[0])
		require.True(t, ok)
		assert.Equal(t, "created_at", col)
	})
}

// TestCheckSchemaCompatibilityReservedIDs locks in the deliberate asymmetry of
// the AddSchema gate: it rejects row-lineage metadata columns, but must permit
// the position-delete reserved IDs (file_path/pos), which internal writers add
// via AddSchema. Broadening it to the full reserved range breaks those writers.
func TestCheckSchemaCompatibilityReservedIDs(t *testing.T) {
	t.Run("rejects row-lineage column", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: iceberg.RowIDFieldID, Name: "bad", Type: iceberg.PrimitiveTypes.Int64},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err)
		assert.ErrorContains(t, err, "reserved metadata column ID")
	})

	t.Run("permits position-delete reserved IDs", func(t *testing.T) {
		schema := iceberg.NewSchema(0, iceberg.PositionalDeleteSchema.Fields()...)
		require.NoError(t, checkSchemaCompatibility(schema, 2))
	})
}

func TestMetadataBuilderNameMapping(t *testing.T) {
	idPtr := func(v int) *int { return &v }

	nested := iceberg.NameMapping{
		{FieldID: idPtr(1), Names: []string{"foo"}},
		{FieldID: idPtr(2), Names: []string{"bar", "bar_legacy"}},
		{FieldID: idPtr(3), Names: []string{"location"}, Fields: []iceberg.MappedField{
			{FieldID: idPtr(4), Names: []string{"element"}, Fields: []iceberg.MappedField{
				{FieldID: idPtr(5), Names: []string{"latitude"}},
				{FieldID: idPtr(6), Names: []string{"longitude"}},
			}},
		}},
		{FieldID: idPtr(7), Names: []string{"props"}, Fields: []iceberg.MappedField{
			{FieldID: idPtr(8), Names: []string{"key"}},
			{FieldID: idPtr(9), Names: []string{"value"}},
		}},
	}

	t.Run("ReturnsNilWhenPropertyMissing", func(t *testing.T) {
		builder := builderWithoutChanges(2)
		require.NotContains(t, builder.props, DefaultNameMappingKey)
		require.Nil(t, builder.NameMapping())
	})

	t.Run("ReturnsParsedMappingFromValidJSON", func(t *testing.T) {
		builder := builderWithoutChanges(2)
		mappingJSON, err := json.Marshal(nested)
		require.NoError(t, err)

		require.NoError(t, builder.SetProperties(iceberg.Properties{
			DefaultNameMappingKey: string(mappingJSON),
		}))

		got := builder.NameMapping()
		require.NotNil(t, got)
		require.Equal(t, nested, got)
	})

	t.Run("RoundTripsThroughBuildAndReload", func(t *testing.T) {
		builder := builderWithoutChanges(2)
		mappingJSON, err := json.Marshal(nested)
		require.NoError(t, err)

		require.NoError(t, builder.SetProperties(iceberg.Properties{
			DefaultNameMappingKey: string(mappingJSON),
		}))
		meta, err := builder.Build()
		require.NoError(t, err)

		reloaded, err := MetadataBuilderFromBase(meta, "s3://bucket/test/location/metadata/metadata2.json")
		require.NoError(t, err)
		require.Equal(t, nested, reloaded.NameMapping())
	})

	t.Run("ReturnsNilForNonJSONStringRepresentation", func(t *testing.T) {
		builder := builderWithoutChanges(2)
		require.NoError(t, builder.SetProperties(iceberg.Properties{
			DefaultNameMappingKey: nested.String(),
		}))
		require.Nil(t, builder.NameMapping())
	})

	t.Run("ReturnsNilForMalformedJSON", func(t *testing.T) {
		builder := builderWithoutChanges(2)
		require.NoError(t, builder.SetProperties(iceberg.Properties{
			DefaultNameMappingKey: "{not valid json",
		}))
		require.Nil(t, builder.NameMapping())
	})
}

func TestVariantTypeValidation(t *testing.T) {
	t.Run("ValidRequiredVariant", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
			iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.VariantType{}, Required: true},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err, "variant can be required per spec")
	})

	t.Run("ValidOptionalVariant", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
			iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.VariantType{}, Required: false},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err, "variant can be optional")
	})

	t.Run("InvalidVariantInitialDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "payload", Type: iceberg.VariantType{}, Required: false, InitialDefault: "invalid"},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err, "variant must have null initial-default")
		require.ErrorContains(t, err, "must have null initial-default")
	})

	t.Run("InvalidVariantWriteDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "payload", Type: iceberg.VariantType{}, Required: false, WriteDefault: "invalid"},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err, "variant must have null write-default")
		require.ErrorContains(t, err, "must have null write-default")
	})
}

func TestGeometryGeographyNullOnlyDefaults(t *testing.T) {
	testTypes := []struct {
		name string
		typ  iceberg.Type
	}{
		{"geometry", iceberg.GeometryType{}},
		{"geography", iceberg.GeographyType{}},
	}

	for _, tt := range testTypes {
		t.Run(tt.name+" with non-null initial default", func(t *testing.T) {
			defaultValue := "POINT(0 0)"
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:           tt.typ,
					ID:             1,
					Name:           "location",
					Required:       false,
					InitialDefault: &defaultValue,
				},
			)

			err := checkSchemaCompatibility(sc, 3)
			require.Error(t, err)
			require.ErrorContains(t, err, "columns must default to null")
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		})

		t.Run(tt.name+" with non-null write default", func(t *testing.T) {
			defaultValue := "POINT(0 0)"
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:         tt.typ,
					ID:           1,
					Name:         "location",
					Required:     false,
					WriteDefault: &defaultValue,
				},
			)

			err := checkSchemaCompatibility(sc, 3)
			require.Error(t, err)
			require.ErrorContains(t, err, "columns must default to null")
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		})

		t.Run(tt.name+" with null defaults", func(t *testing.T) {
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:     tt.typ,
					ID:       1,
					Name:     "location",
					Required: false,
				},
			)

			err := checkSchemaCompatibility(sc, 3)
			require.NoError(t, err)
		})

		t.Run(tt.name+" in v2 type unsupported", func(t *testing.T) {
			defaultValue := "POINT(0 0)"
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:           tt.typ,
					ID:             1,
					Name:           "location",
					Required:       false,
					InitialDefault: &defaultValue,
				},
			)

			err := checkSchemaCompatibility(sc, 2)
			require.Error(t, err)
			require.ErrorContains(t, err, "is not supported until v3")
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
		})

		t.Run(tt.name+" with v3 must default to null", func(t *testing.T) {
			defaultValue := "POINT(0 0)"
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:           tt.typ,
					ID:             1,
					Name:           "location",
					Required:       false,
					InitialDefault: &defaultValue,
					WriteDefault:   &defaultValue,
				},
			)

			err := checkSchemaCompatibility(sc, 3)
			require.Error(t, err)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)

			require.ErrorContains(t, err, "invalid initial default")
			require.ErrorContains(t, err, "invalid write default")
		})

		t.Run(tt.name+" with both non-null defaults produces exactly two error lines", func(t *testing.T) {
			defaultValue := "POINT(0 0)"
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:           tt.typ,
					ID:             1,
					Name:           "location",
					Required:       false,
					InitialDefault: &defaultValue,
					WriteDefault:   &defaultValue,
				},
			)

			err := checkSchemaCompatibility(sc, 3)
			require.Error(t, err)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)

			errStr := err.Error()
			initialCount := strings.Count(errStr, "invalid initial default")
			writeCount := strings.Count(errStr, "invalid write default")
			assert.Equal(t, 1, initialCount, "expected exactly one 'invalid initial default' line, got %d in: %s", initialCount, errStr)
			assert.Equal(t, 1, writeCount, "expected exactly one 'invalid write default' line, got %d in: %s", writeCount, errStr)
		})
	}
}

func TestNonSpecialDefaultsRequireV3(t *testing.T) {
	testTypes := []struct {
		name string
		typ  iceberg.Type
	}{
		{"int", iceberg.Int32Type{}},
		{"string", iceberg.StringType{}},
	}

	for _, tt := range testTypes {
		t.Run(tt.name+" v2 with initial default", func(t *testing.T) {
			defaultValue := 7
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:           tt.typ,
					ID:             1,
					Name:           "col",
					Required:       false,
					InitialDefault: &defaultValue,
				},
			)

			err := checkSchemaCompatibility(sc, 2)
			require.Error(t, err)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, "invalid initial default")
			require.ErrorContains(t, err, "non-null default")
			require.ErrorContains(t, err, "non-null default (7)")
			require.ErrorContains(t, err, "is not supported until v3")
		})

		t.Run(tt.name+" v2 with write default", func(t *testing.T) {
			defaultValue := 7
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:         tt.typ,
					ID:           1,
					Name:         "col",
					Required:     false,
					WriteDefault: &defaultValue,
				},
			)

			err := checkSchemaCompatibility(sc, 2)
			require.Error(t, err)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
			require.ErrorContains(t, err, "invalid write default")
			require.ErrorContains(t, err, "non-null default")
			require.ErrorContains(t, err, "non-null default (7)")
			require.ErrorContains(t, err, "is not supported until v3")
		})

		t.Run(tt.name+" v2 with initial and write defaults", func(t *testing.T) {
			initialValue := 7
			writeValue := 7
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{
					Type:           tt.typ,
					ID:             1,
					Name:           "col",
					Required:       false,
					InitialDefault: &initialValue,
					WriteDefault:   &writeValue,
				},
			)

			err := checkSchemaCompatibility(sc, 2)
			require.Error(t, err)
			require.ErrorIs(t, err, iceberg.ErrInvalidSchema)

			errStr := err.Error()
			assert.Equal(t, 1, strings.Count(errStr, "invalid initial default"), "expected exactly one initial-default line in: %s", errStr)
			assert.Equal(t, 1, strings.Count(errStr, "invalid write default"), "expected exactly one write-default line in: %s", errStr)
		})
	}
}

func TestComplexTypeDefaultValidation(t *testing.T) {
	t.Run("InvalidStructInitialDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.Int32Type{}, Required: false},
			), Required: false, InitialDefault: "not a struct"},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err)
		require.ErrorContains(t, err, "struct type field 's' (id: 1) must have null or empty JSON object initial-default")
	})

	t.Run("InvalidStructWriteDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.Int32Type{}, Required: false},
			), Required: false, WriteDefault: float64(42)},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err)
		require.ErrorContains(t, err, "struct type field 's' (id: 1) must have null or empty JSON object write-default")
	})

	t.Run("ValidStructNullDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.Int32Type{}, Required: false},
			), Required: false},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err)
	})

	t.Run("ValidStructEmptyObjectDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "s", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "x", Type: iceberg.Int32Type{}, Required: false},
			), Required: false, InitialDefault: map[string]any{}},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err)
	})

	t.Run("InvalidListInitialDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "l", Type: iceberg.NewListType(2, iceberg.StringType{}, false), Required: false, InitialDefault: "not a list"},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err)
		require.ErrorContains(t, err, "list type field 'l' (id: 1) must have null or JSON array initial-default")
	})

	t.Run("InvalidListWriteDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "l", Type: iceberg.NewListType(2, iceberg.StringType{}, false), Required: false, WriteDefault: map[string]any{"a": "b"}},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err)
		require.ErrorContains(t, err, "list type field 'l' (id: 1) must have null or JSON array write-default")
	})

	t.Run("ValidListNullDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "l", Type: iceberg.NewListType(2, iceberg.StringType{}, false), Required: false},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err)
	})

	t.Run("ValidListArrayDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "l", Type: iceberg.NewListType(2, iceberg.StringType{}, false), Required: false, InitialDefault: []any{"a", "b"}},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err)
	})

	t.Run("InvalidMapInitialDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.StringType{}, 3, iceberg.Int32Type{}, false), Required: false, InitialDefault: []any{"not", "a", "map"}},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err)
		require.ErrorContains(t, err, "map type field 'm' (id: 1) must have null or JSON object initial-default")
	})

	t.Run("InvalidMapWriteDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.StringType{}, 3, iceberg.Int32Type{}, false), Required: false, WriteDefault: "not a map"},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err)
		require.ErrorContains(t, err, "map type field 'm' (id: 1) must have null or JSON object write-default")
	})

	t.Run("ValidMapNullDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.StringType{}, 3, iceberg.Int32Type{}, false), Required: false},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err)
	})

	t.Run("ValidMapObjectDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "m", Type: iceberg.NewMapType(2, iceberg.StringType{}, 3, iceberg.Int32Type{}, false), Required: false, InitialDefault: map[string]any{"keys": []any{"a"}, "values": []any{float64(1)}}},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err)
	})

	t.Run("PrimitiveDefaultPassesThrough", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "n", Type: iceberg.Int64Type{}, Required: false, InitialDefault: float64(42)},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.NoError(t, err)
	})

	t.Run("InvalidNestedStructDefault", func(t *testing.T) {
		schema := iceberg.NewSchema(1,
			iceberg.NestedField{ID: 1, Name: "outer", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 2, Name: "inner", Type: iceberg.NewListType(3, iceberg.StringType{}, false), Required: false, InitialDefault: "not a list"},
			), Required: false},
		)
		err := checkSchemaCompatibility(schema, 3)
		require.Error(t, err)
		require.ErrorContains(t, err, "list type field 'inner' (id: 2) must have null or JSON array initial-default")
	})
}

func TestSetFormatVersionV1ToV2InitializesSequenceNumber(t *testing.T) {
	builder := builderWithoutChanges(1)
	require.NoError(t, builder.SetFormatVersion(2))

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, 2, meta.FormatVersion())
	require.Equal(t, int64(0), meta.LastSequenceNumber())
}

func TestSetFormatVersionV1ToV3InitializesSequenceNumberAndNextRowID(t *testing.T) {
	builder := builderWithoutChanges(1)
	require.NoError(t, builder.SetFormatVersion(3))

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, 3, meta.FormatVersion())
	require.Equal(t, int64(0), meta.LastSequenceNumber())
	require.Equal(t, int64(0), meta.NextRowID())
}

func TestSetFormatVersionV2ToV3InitializesNextRowID(t *testing.T) {
	builder := builderWithoutChanges(2)
	require.NoError(t, builder.SetFormatVersion(3))

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, 3, meta.FormatVersion())
	require.Equal(t, int64(0), meta.NextRowID())
}

func TestSetFormatVersionV1ToV2AssignsUUID(t *testing.T) {
	builder := builderWithoutChanges(1)
	require.NoError(t, builder.SetFormatVersion(2))

	meta, err := builder.Build()
	require.NoError(t, err)
	require.NotEqual(t, uuid.UUID{}, meta.TableUUID())
}

func TestSetFormatVersionPreservesExistingUUID(t *testing.T) {
	builder := builderWithoutChanges(1)
	existingUUID := uuid.New()
	require.NoError(t, builder.SetUUID(existingUUID))
	require.NoError(t, builder.SetFormatVersion(2))

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, existingUUID, meta.TableUUID())
}

func TestSetUUIDRejectsNil(t *testing.T) {
	builder := builderWithoutChanges(2)
	originalUUID := builder.uuid

	err := builder.SetUUID(uuid.UUID{})
	require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
	require.False(t, builder.HasChanges())
	require.Equal(t, originalUUID, builder.uuid)

	meta, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, originalUUID, meta.TableUUID())
}

func TestNewMetadataWithUUIDGeneratesUUIDForNil(t *testing.T) {
	tableSchema := schema()
	partSpec := partitionSpec()
	order := sortOrder()

	meta, err := NewMetadataWithUUID(&tableSchema, &partSpec, order, "s3://bucket/test/location", nil, uuid.UUID{})
	require.NoError(t, err)
	require.NotEqual(t, uuid.UUID{}, meta.TableUUID())
}

func TestSetFormatVersionDowngradeNotAllowed(t *testing.T) {
	builder := builderWithoutChanges(2)
	err := builder.SetFormatVersion(1)
	require.Error(t, err)
	require.ErrorContains(t, err, "downgrading format version from 2 to 1 is not allowed")
}

func TestSetFormatVersionRejectsUnsupportedVersion(t *testing.T) {
	builder := builderWithoutChanges(2)
	err := builder.SetFormatVersion(99)
	require.Error(t, err)
	require.ErrorIs(t, err, iceberg.ErrInvalidFormatVersion)
}

func TestSetFormatVersionNoOpWhenSameVersion(t *testing.T) {
	builder := builderWithoutChanges(2)
	require.NoError(t, builder.SetFormatVersion(2))
	require.False(t, builder.HasChanges())
}

func TestSetFormatVersionValidatesLastColumnID(t *testing.T) {
	tableSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "x", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "y", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 3, Name: "z", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	partSpec := iceberg.NewPartitionSpecID(0)

	builder, err := NewMetadataBuilder(1)
	require.NoError(t, err)
	require.NoError(t, builder.SetLoc("s3://bucket/test"))
	require.NoError(t, builder.AddSchema(tableSchema))
	require.NoError(t, builder.SetCurrentSchemaID(-1))
	require.NoError(t, builder.AddSortOrder(&UnsortedSortOrder))
	require.NoError(t, builder.SetDefaultSortOrderID(-1))
	require.NoError(t, builder.AddPartitionSpec(&partSpec, true))
	require.NoError(t, builder.SetDefaultSpecID(-1))

	// Corrupt lastColumnId to be less than the highest field ID in the schema
	builder.lastColumnId = 1

	err = builder.SetFormatVersion(2)
	require.Error(t, err)
	require.ErrorContains(t, err, "last-column-id 1 is less than the highest field ID 3")

	// Builder format version must remain unchanged after validation failure
	require.Equal(t, 1, builder.formatVersion)
}

func TestMetadataBuilderFromBaseRaisesStaleLastColumnID(t *testing.T) {
	// Field "z" has ID 3, but the stale counter says 2. The upgrade
	// must succeed and raise the counter to 3.
	data := strings.Replace(ExampleTableMetadataV2,
		`"last-column-id": 3`, `"last-column-id": 2`, 1)
	meta, err := ParseMetadataString(data)
	require.NoError(t, err)
	require.Equal(t, 2, meta.LastColumnID())

	tbl := New([]string{"id"}, meta, "", nil, nil)
	txn := tbl.NewTransaction()
	require.NoError(t, txn.UpgradeFormatVersion(3))

	b, err := txn.txnMeta()
	require.NoError(t, err)
	require.Equal(t, 3, b.LastColumnID())
}

func TestMetadataBuilderFromBaseRaisesStaleLastColumnIDWithoutSchemaChange(t *testing.T) {
	// A commit that doesn't touch the schema should also raise the stale
	// counter, not just a format upgrade.
	data := strings.Replace(ExampleTableMetadataV2,
		`"last-column-id": 3`, `"last-column-id": 2`, 1)
	meta, err := ParseMetadataString(data)
	require.NoError(t, err)
	require.Equal(t, 2, meta.LastColumnID())

	tbl := New([]string{"id"}, meta, "", nil, nil)
	txn := tbl.NewTransaction()
	require.NoError(t, txn.SetProperties(map[string]string{"k": "v"}))

	b, err := txn.txnMeta()
	require.NoError(t, err)
	require.Equal(t, 3, b.LastColumnID())
}

func TestSetFormatVersionV2ToV3PreservesSequenceNumber(t *testing.T) {
	builder := builderWithoutChanges(2)

	meta, err := builder.Build()
	require.NoError(t, err)

	builder2, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.NoError(t, builder2.SetFormatVersion(3))

	meta3, err := builder2.Build()
	require.NoError(t, err)
	require.Equal(t, int64(0), meta3.LastSequenceNumber())
}

func TestSetFormatVersionV1ToV3FromDeserializedMetadata(t *testing.T) {
	meta, err := ParseMetadataString(ExampleTableMetadataV1)
	require.NoError(t, err)
	require.Equal(t, 1, meta.FormatVersion())

	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.NoError(t, builder.SetFormatVersion(3))

	meta3, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, 3, meta3.FormatVersion())
	require.Equal(t, int64(0), meta3.LastSequenceNumber())
	require.Equal(t, int64(0), meta3.NextRowID())
	require.NotEqual(t, uuid.UUID{}, meta3.TableUUID())
}

func TestSetFormatVersionV2ToV3FromDeserializedMetadata(t *testing.T) {
	meta, err := ParseMetadataString(ExampleTableMetadataV2)
	require.NoError(t, err)
	require.Equal(t, 2, meta.FormatVersion())

	builder, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	require.NoError(t, builder.SetFormatVersion(3))

	meta3, err := builder.Build()
	require.NoError(t, err)
	require.Equal(t, 3, meta3.FormatVersion())
	require.Equal(t, int64(34), meta3.LastSequenceNumber())
	require.Equal(t, int64(0), meta3.NextRowID())
}

// sharedCloneFields names the MetadataBuilder fields that clone() intentionally
// shares with the original instead of copying. Keep this in sync with clone();
// both the drift guard and its filler consult it.
var sharedCloneFields = map[string]struct{}{
	"base":               {}, // immutable snapshot, shared by design.
	"deferredSnapshots":  {}, // immutable snapshot source with concurrency-safe caches.
	"schemaIndex":        {}, // immutable schema references, copied on schema mutation.
	"partitionSpecIndex": {}, // immutable index positions, copied on spec mutation.
	"snapshotIndex":      {}, // immutable index positions, copied on snapshot mutation.
}

// TestMetadataBuilderCloneCoversAllFields guards clone() against field drift:
// it fills every field of MetadataBuilder with non-zero data and asserts the
// clone is value-equal yet backed by independent storage. A field added to the
// struct but omitted from clone() fails the value-equal check; a field copied
// by reference instead of cloned fails the aliasing check. The filler recurses
// into pointers, slices, and maps to give their targets non-zero contents, so a
// clone() that allocates fresh storage but forgets to copy the underlying
// values is caught too; a field the filler leaves entirely zero fails the test,
// so a new field of an unhandled type cannot slip through as a vacuous pass.
//
// The aliasing check is one level deep: it verifies each slice/map/pointer
// field has its own backing storage, not that reference types nested inside
// elements are independent (clone() shares those by design). A future field
// nesting references inside an element would need its own dedicated coverage.
func TestMetadataBuilderCloneCoversAllFields(t *testing.T) {
	orig := &MetadataBuilder{}
	fillReferenceFields(t, reflect.ValueOf(orig).Elem())

	cloned := orig.clone()

	ov := reflect.ValueOf(orig).Elem()
	cv := reflect.ValueOf(cloned).Elem()
	typ := ov.Type()
	for i := range ov.NumField() {
		name := typ.Field(i).Name
		if _, shared := sharedCloneFields[name]; shared {
			continue
		}

		of := fieldValue(ov.Field(i))
		cf := fieldValue(cv.Field(i))

		require.Truef(t, reflect.DeepEqual(of.Interface(), cf.Interface()),
			"field %q not copied by clone()", name)

		switch of.Kind() {
		case reflect.Slice, reflect.Map, reflect.Pointer:
			require.NotEqualf(t, of.Pointer(), cf.Pointer(),
				"field %q shares backing storage with the original", name)
		}
	}
}

// fillReferenceFields populates every field of an addressable struct value with
// non-zero data so clone() has something observable to copy for each field. It
// recurses into pointer targets, slice/array elements, map keys+values, and
// nested structs so a clone() that allocates fresh storage but drops the
// underlying values is caught too. A top-level field of a kind it cannot fill
// fails the test, forcing the helper to grow alongside the struct rather than
// silently skipping a new field and turning the drift guard into a vacuous pass.
func fillReferenceFields(t *testing.T, sv reflect.Value) {
	t.Helper()
	typ := sv.Type()
	for i := range sv.NumField() {
		name := typ.Field(i).Name
		if _, shared := sharedCloneFields[name]; shared {
			continue
		}

		if !fillNonZero(fieldValue(sv.Field(i)), map[reflect.Type]bool{}) {
			t.Fatalf("fillReferenceFields: unhandled kind %v for field %q; extend the filler", sv.Field(i).Kind(), name)
		}
	}
}

// fillNonZero sets v to a non-zero value, recursing into the target of pointers,
// the first element of slices/arrays, and the key and value of maps so their
// contents are observable rather than left zero — a shallow clone that rebuilds
// the container but drops the underlying values then fails the value-equal
// check. seen guards against infinite recursion on self-referential pointer
// types. It reports whether it populated v: the top-level caller treats false as
// a drift failure, while nested callers tolerate it for kinds that cannot carry
// non-zero data (interfaces, funcs), which clone() shares by reference anyway.
func fillNonZero(v reflect.Value, seen map[reflect.Type]bool) bool {
	switch v.Kind() {
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		if !seen[v.Type()] {
			seen[v.Type()] = true
			fillNonZero(v.Elem(), seen)
		}

		return true
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fillNonZero(v.Index(0), seen)

		return true
	case reflect.Array:
		if v.Len() > 0 {
			fillNonZero(v.Index(0), seen)
		}

		return true
	case reflect.Map:
		// A populated map gives the aliasing check real bite (a shallow clone
		// yields a distinct backing map, a direct assignment does not) and,
		// with a non-zero key and value, also catches a clone that rebuilds the
		// map but drops its entries.
		m := reflect.MakeMap(v.Type())
		key := reflect.New(v.Type().Key()).Elem()
		val := reflect.New(v.Type().Elem()).Elem()
		fillNonZero(key, seen)
		fillNonZero(val, seen)
		m.SetMapIndex(key, val)
		v.Set(m)

		return true
	case reflect.Struct:
		filled := false
		for _, field := range v.Fields() {
			if fillNonZero(fieldValue(field), seen) {
				filled = true
			}
		}

		return filled
	case reflect.Bool:
		v.SetBool(true)

		return true
	case reflect.String:
		v.SetString("x")

		return true
	}

	switch {
	case v.CanInt():
		v.SetInt(7)
	case v.CanUint():
		v.SetUint(7)
	case v.CanFloat():
		v.SetFloat(1)
	default:
		return false
	}

	return true
}

// fieldValue returns an addressable, settable view of an unexported struct
// field. The field must belong to an addressable struct (e.g. obtained via
// reflect.ValueOf(ptr).Elem()); UnsafeAddr panics otherwise.
func fieldValue(f reflect.Value) reflect.Value {
	return reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem()
}

func TestAddSchemaRejectsDuplicateFieldIDs(t *testing.T) {
	// Reading metadata rejects a schema with duplicate IDs, so the builder
	// must not write one.
	meta, err := ParseMetadataString(ExampleTableMetadataV2)
	require.NoError(t, err)
	b, err := MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)

	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 0, Name: "a", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 0, Name: "b", Type: iceberg.PrimitiveTypes.String})

	err = b.AddSchema(sc)
	require.ErrorIs(t, err, iceberg.ErrInvalidSchema)
	assert.ErrorContains(t, err, "multiple fields for id 0: a and b")
}

func TestSetSnapshotRefMainSnapshotLogMonotonic(t *testing.T) {
	newBaseWithSnapshots := func(t *testing.T) Metadata {
		t.Helper()
		b := freshMetadataBuilder(t, 2)
		s1 := freshBuilderSnapshot(1, nil, 1, 1000)
		s2 := freshBuilderSnapshot(2, new(int64(1)), 2, 2000)
		s3 := freshBuilderSnapshot(3, new(int64(2)), 3, 3000)
		require.NoError(t, b.AddSnapshot(&s1))
		require.NoError(t, b.AddSnapshot(&s2))
		require.NoError(t, b.AddSnapshot(&s3))
		meta, err := b.Build()
		require.NoError(t, err)

		return meta
	}

	for _, tc := range []struct {
		name               string
		secondSnap         int64
		secondIsFutureSnap bool
	}{
		{"two moves to existing snapshots after future staged non-main snapshot", 2, false},
		{"move to existing snapshot then to future staged snapshot", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := newBaseWithSnapshots(t)
			b, err := MetadataBuilderFromBase(base, "")
			require.NoError(t, err)

			beforeTS := time.Now().UnixMilli()
			futureTS := beforeTS + 30_000
			staged := freshBuilderSnapshot(4, new(int64(1)), 4, futureTS)
			require.NoError(t, b.AddSnapshot(&staged))
			require.NoError(t, b.SetSnapshotRef("staging", staged.SnapshotID, BranchRef))
			require.NoError(t, b.SetSnapshotRef(MainBranch, 1, BranchRef))
			require.NoError(t, b.SetSnapshotRef(MainBranch, tc.secondSnap, BranchRef))

			meta, err := b.Build()
			require.NoError(t, err)

			logs := slices.Collect(meta.SnapshotLogs())
			require.Len(t, logs, 2)
			assert.GreaterOrEqual(t, logs[0].TimestampMs, beforeTS)
			assert.Less(t, logs[0].TimestampMs, futureTS)
			assert.Greater(t, logs[1].TimestampMs, logs[0].TimestampMs)
			if tc.secondIsFutureSnap {
				assert.Equal(t, futureTS, logs[1].TimestampMs)
			} else {
				assert.Less(t, logs[1].TimestampMs, futureTS)
			}
			assert.Equal(t, futureTS, meta.LastUpdatedMillis())

			got, ok := SnapshotLogEntryAsOf(meta.SnapshotLogs(), logs[1].TimestampMs, true)
			require.True(t, ok)
			assert.Equal(t, tc.secondSnap, got.SnapshotID)
		})
	}

	t.Run("subsequent non-main snapshot at earlier timestamp does not roll back lastUpdatedMS", func(t *testing.T) {
		base := newBaseWithSnapshots(t)
		b, err := MetadataBuilderFromBase(base, "")
		require.NoError(t, err)

		futureTS := time.Now().Add(30 * time.Second).UnixMilli()
		stagedA := freshBuilderSnapshot(4, new(int64(1)), 4, futureTS)
		require.NoError(t, b.AddSnapshot(&stagedA))
		require.NoError(t, b.SetSnapshotRef("staging-a", stagedA.SnapshotID, BranchRef))
		require.NoError(t, b.SetSnapshotRef(MainBranch, 1, BranchRef))
		require.NoError(t, b.SetSnapshotRef(MainBranch, 2, BranchRef))

		stagedC := freshBuilderSnapshot(5, new(int64(2)), 5, futureTS-10_000)
		require.NoError(t, b.AddSnapshot(&stagedC))
		require.NoError(t, b.SetSnapshotRef("staging-c", stagedC.SnapshotID, BranchRef))

		meta, err := b.Build()
		require.NoError(t, err)

		logs := slices.Collect(meta.SnapshotLogs())
		require.Len(t, logs, 2)
		assert.Equal(t, futureTS, meta.LastUpdatedMillis())
		got, ok := SnapshotLogEntryAsOf(meta.SnapshotLogs(), logs[1].TimestampMs, true)
		require.True(t, ok)
		assert.Equal(t, int64(2), got.SnapshotID)
	})

	t.Run("out-of-order base snapshot log advances past max prior timestamp", func(t *testing.T) {
		base := newBaseWithSnapshots(t)
		futureTS := time.Now().Add(30 * time.Second).UnixMilli()
		v2 := base.(*metadataV2)
		v2.SnapshotLog = []SnapshotLogEntry{
			{SnapshotID: 1, TimestampMs: futureTS + 10},
			{SnapshotID: 2, TimestampMs: futureTS},
		}
		v2.LastUpdatedMS = futureTS

		b, err := MetadataBuilderFromBase(v2, "")
		require.NoError(t, err)
		require.NoError(t, b.SetSnapshotRef(MainBranch, 3, BranchRef))

		meta, err := b.Build()
		require.NoError(t, err)

		logs := slices.Collect(meta.SnapshotLogs())
		require.Len(t, logs, 3)
		assert.GreaterOrEqual(t, logs[2].TimestampMs, futureTS+11)
		assert.Equal(t, logs[2].TimestampMs, meta.LastUpdatedMillis())

		got, ok := SnapshotLogEntryAsOf(meta.SnapshotLogs(), logs[2].TimestampMs, true)
		require.True(t, ok)
		assert.Equal(t, int64(3), got.SnapshotID)
	})
}
