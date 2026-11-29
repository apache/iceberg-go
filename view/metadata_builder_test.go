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

package view

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestBuilder() *MetadataBuilder {
	return NewMetadataBuilder()
}

func newTestVersion(versionID int64, schemaID int, opts ...VersionOpt) *Version {
	version, _ := NewVersion(
		versionID,
		schemaID,
		Representations{NewRepresentation(Representation{SQL: "select * from table", Dialect: "sql"})},
		table.Identifier{"defaultns"},
		opts...)

	return version
}

func newTestVersionWithSQL(versionID int64, schemaID int, sql string, opts ...VersionOpt) *Version {
	version, _ := NewVersion(
		versionID,
		schemaID,
		Representations{NewRepresentation(Representation{SQL: sql, Dialect: "spark"})},
		table.Identifier{"defaultns"},
		opts...)

	return version
}

func newTestSchema(schemaID int, optFieldName ...string) *iceberg.Schema {
	fieldName := "x"
	if len(optFieldName) > 0 {
		fieldName = optFieldName[0]
	}

	return iceberg.NewSchema(schemaID, iceberg.NestedField{ID: 1, Name: fieldName, Type: iceberg.PrimitiveTypes.Int64})
}

func stripErr[T any](v T, _ error) T {
	return v
}

func extractVersionID(v *Version) int64 {
	return v.VersionID
}

func TestBuild_NullAndMissingFields(t *testing.T) {
	// Empty location
	md, err := newTestBuilder().Build()
	assert.Nil(t, md)
	assert.ErrorContains(t, err, "location is required")

	// Missing Versions
	md, err = newTestBuilder().SetLoc("location").Build()
	assert.Nil(t, md)
	assert.ErrorContains(t, err, "at least one version is required")

	// Attempted setting to missing version ID
	_, err = newTestBuilder().SetLoc("location").SetCurrentVersionID(1).Build()
	assert.ErrorContains(t, err, "cannot set current version to unknown version with id 1")

	// Invalid UUID
	_, err = newTestBuilder().SetUUID(uuid.UUID{}).Build()
	assert.ErrorContains(t, err, "cannot set uuid to null")
}

func TestBuild_DoesNotGrowVersionLog(t *testing.T) {
	b := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(1)).
		AddVersion(newTestVersion(1, LastAddedID)).
		SetCurrentVersionID(LastAddedID)

	for range 3 {
		res, err := b.Build()
		require.NoError(t, err)
		require.Len(t, res.VersionLog(), 1)
		require.Empty(t, b.versionLog, "Build must not append to the builder's own log")
	}
}

func TestBuildSnapshotsProperties(t *testing.T) {
	initialProperties := iceberg.Properties{"comment": "daily report", "owner": "analytics"}
	builder := newTestBuilder().
		SetLoc("location").
		SetProperties(initialProperties).
		AddSchema(newTestSchema(1)).
		AddVersion(newTestVersion(1, LastAddedID)).
		SetCurrentVersionID(LastAddedID)

	first, err := builder.Build()
	require.NoError(t, err)

	builder.SetProperties(iceberg.Properties{"comment": "weekly report"}).
		RemoveProperties([]string{"owner"})
	second, err := builder.Build()
	require.NoError(t, err)

	assert.Equal(t, initialProperties, first.Properties())
	assert.Equal(t, iceberg.Properties{"comment": "weekly report"}, second.Properties())
}

func TestBuild_RepeatedBuildsWithVersionExpiry(t *testing.T) {
	// With a history size of 1, versions 1 and 2 are expired. The only history entry is
	// the one for version 3, which is retained, so updateHistory keeps it; its clear
	// branch is covered by TestBuild_FromBaseDoesNotGrowVersionLog. Repeated builds
	// return the same one-entry log.
	b := newTestBuilder().
		SetLoc("location").
		SetProperties(iceberg.Properties{VersionHistorySizeKey: "1"}).
		AddSchema(newTestSchema(1)).
		AddVersion(newTestVersionWithSQL(1, LastAddedID, "select 1")).
		AddVersion(newTestVersionWithSQL(2, LastAddedID, "select 2")).
		AddVersion(newTestVersionWithSQL(3, LastAddedID, "select 3")).
		SetCurrentVersionID(LastAddedID)

	first, err := b.Build()
	require.NoError(t, err)
	require.Len(t, first.VersionLog(), 1)
	require.Equal(t, int64(3), first.VersionLog()[0].VersionID)
	for range 2 {
		res, err := b.Build()
		require.NoError(t, err)
		require.Equal(t, first.VersionLog(), res.VersionLog())
		require.Empty(t, b.versionLog, "Build must not append to the builder's own log")
	}
}

func TestBuild_FromBaseDoesNotGrowVersionLog(t *testing.T) {
	// The commit-retry case: a builder from existing metadata with a three-entry version
	// log and a history size of 2, replacing the current version, built more than once.
	res, err := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(1)).
		AddVersion(newTestVersionWithSQL(1, LastAddedID, "select 1")).
		SetCurrentVersionID(LastAddedID).
		Build()
	require.NoError(t, err)
	for id := int64(2); id <= 3; id++ {
		b, err := MetadataBuilderFromBase(res.Metadata)
		require.NoError(t, err)
		schemaID := res.CurrentVersion().SchemaID
		res, err = b.AddVersion(newTestVersionWithSQL(id, schemaID, fmt.Sprintf("select %d", id))).
			SetCurrentVersionID(LastAddedID).
			Build()
		require.NoError(t, err)
	}
	baseLog := res.VersionLog()
	require.Len(t, baseLog, 3)

	b, err := MetadataBuilderFromBase(res.Metadata)
	require.NoError(t, err)
	schemaID := res.CurrentVersion().SchemaID
	b.SetProperties(iceberg.Properties{VersionHistorySizeKey: "2"}).
		AddVersion(newTestVersionWithSQL(4, schemaID, "select 4")).
		SetCurrentVersionID(LastAddedID)

	for range 3 {
		res, err := b.Build()
		require.NoError(t, err)
		ids := make([]int64, 0, 2)
		for _, entry := range res.VersionLog() {
			ids = append(ids, entry.VersionID)
		}
		require.Equal(t, []int64{3, 4}, ids)
		require.Equal(t, baseLog, b.versionLog, "Build must not append to the builder's own log")
	}
}

func TestNewVersion_RepresentationValidation(t *testing.T) {
	tests := []struct {
		name            string
		representations Representations
		wantErr         string
	}{
		{
			name: "valid",
			representations: Representations{
				{Type: "sql", SQL: "SELECT 1", Dialect: "spark"},
			},
		},
		{
			name: "invalid type",
			representations: Representations{
				{Type: "hive", SQL: "SELECT 1", Dialect: "spark"},
			},
			wantErr: "type should be \"sql\"",
		},
		{
			name: "missing sql",
			representations: Representations{
				{Type: "sql", SQL: "", Dialect: "spark"},
			},
			wantErr: "sql is required",
		},
		{
			name: "missing dialect",
			representations: Representations{
				{Type: "sql", SQL: "SELECT 1", Dialect: ""},
			},
			wantErr: "dialect is required",
		},
		{
			name: "duplicate dialect",
			representations: Representations{
				{Type: "sql", SQL: "SELECT 1", Dialect: "SpArK"},
				{Type: "sql", SQL: "SELECT 2", Dialect: " spark "},
			},
			wantErr: "Cannot add multiple queries for dialect  spark ",
		},
		{
			name: "valid then invalid type",
			representations: Representations{
				{Type: "sql", SQL: "SELECT 1", Dialect: "spark"},
				{Type: "hive", SQL: "SELECT 2", Dialect: "hive"},
			},
			wantErr: "type should be \"sql\"",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewVersion(1, 0, tc.representations, table.Identifier{"ns"})
			if tc.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidViewMetadata)
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestNewVersionCopiesInputSlices(t *testing.T) {
	representations := Representations{
		NewRepresentation(Representation{SQL: "SELECT 1", Dialect: "spark"}),
		NewRepresentation(Representation{SQL: "SELECT 2", Dialect: "trino"}),
	}
	defaultNS := table.Identifier{"analytics", "reporting"}

	version, err := NewVersion(1, 0, representations, defaultNS)
	require.NoError(t, err)

	// These mutations would otherwise change an already validated version,
	// including making the representation dialects duplicate.
	representations[0].SQL = "SELECT changed"
	representations[1].Dialect = "spark"
	defaultNS[0] = "other"
	defaultNS[1] = "schema"

	assert.Equal(t, []Representation{
		NewRepresentation(Representation{SQL: "SELECT 1", Dialect: "spark"}),
		NewRepresentation(Representation{SQL: "SELECT 2", Dialect: "trino"}),
	}, version.Representations)
	assert.Equal(t, table.Identifier{"analytics", "reporting"}, version.DefaultNamespace)

	// Neither side should share the backing storage with the other.
	version.Representations[0].SQL = "SELECT from version"
	version.DefaultNamespace[0] = "version"
	assert.Equal(t, "SELECT changed", representations[0].SQL)
	assert.Equal(t, "other", defaultNS[0])
}

func TestNewVersionFromSQLCopiesNamespace(t *testing.T) {
	defaultNS := table.Identifier{"analytics"}
	version, err := NewVersionFromSQL(1, 0, Representation{SQL: "SELECT 1", Dialect: "spark"}, defaultNS)
	require.NoError(t, err)

	defaultNS[0] = "other"
	assert.Equal(t, table.Identifier{"analytics"}, version.DefaultNamespace)
	assert.Equal(t, "spark", version.Representations[0].Dialect)
}

func TestNewVersionFromSQLRequiresDialect(t *testing.T) {
	_, err := NewVersionFromSQL(1, 0, Representation{SQL: "SELECT 1", Dialect: "  "}, table.Identifier{"analytics"})
	require.ErrorIs(t, err, ErrInvalidViewMetadata)
	require.ErrorContains(t, err, "dialect is required")
}

func TestAddVersion_InvalidRepresentation_Validation(t *testing.T) {
	invalidVersion := &Version{
		VersionID: 1,
		SchemaID:  0,
		Representations: []Representation{
			{Type: "hive", SQL: "SELECT 1", Dialect: "spark"},
		},
	}

	_, err := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(0)).
		AddVersion(invalidVersion).
		SetCurrentVersionID(1).
		Build()
	assert.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidViewMetadata)
	assert.ErrorContains(t, err, "type should be \"sql\"")

	invalidDuplicateVersion := &Version{
		VersionID: 2,
		SchemaID:  0,
		Representations: []Representation{
			{Type: "sql", SQL: "SELECT 1", Dialect: "spark"},
			{Type: "sql", SQL: "SELECT 2", Dialect: "spark "},
		},
	}

	_, err = newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(0)).
		AddVersion(invalidDuplicateVersion).
		SetCurrentVersionID(2).
		Build()
	assert.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidViewMetadata)
	assert.ErrorContains(t, err, "Cannot add multiple queries for dialect spark ")
}

func TestSetFormatVersion_Invalid(t *testing.T) {
	// Downgrade
	_, err := newTestBuilder().SetFormatVersion(0).Build()
	assert.ErrorContains(t, err, fmt.Sprintf("downgrading format version from %d to %d is not allowed", DefaultViewFormatVersion, 0))

	// Invalid upgrade
	_, err = newTestBuilder().SetFormatVersion(SupportedViewFormatVersion + 1).Build()
	assert.ErrorContains(t, err, fmt.Sprintf("unsupported format version %d", SupportedViewFormatVersion+1))
}

func TestAddVersion_EmptySchemas(t *testing.T) {
	_, err := newTestBuilder().AddVersion(newTestVersion(1, 1)).Build()
	assert.ErrorContains(t, err, "cannot add version with unknown schema")
}

func TestSetCurrentVersionID_LastAdded(t *testing.T) {
	testSchemaID := 1
	md, err := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(testSchemaID)).
		AddVersion(newTestVersion(1, LastAddedID)).
		SetCurrentVersionID(LastAddedID).
		Build()

	assert.NotNil(t, md)
	assert.NoError(t, err)
}

func TestSetCurrentVersionID_Invalid(t *testing.T) {
	_, err := newTestBuilder().
		AddSchema(newTestSchema(0)).
		AddVersion(newTestVersion(1, 0)).
		SetCurrentVersionID(23).
		Build()
	assert.ErrorContains(t, err, "cannot set current version to unknown version with id")
}

func TestAddVersion_InvalidSchemaID(t *testing.T) {
	testSchemaID := 1
	_, err := newTestBuilder().
		AddSchema(newTestSchema(testSchemaID)).
		AddVersion(newTestVersion(1, 23)).
		Build()
	assert.ErrorContains(t, err, "cannot add version with unknown schema: 23")
}

func TestViewVersionHistory_MaintainsCorrectTimeline(t *testing.T) {
	v1 := newTestVersion(1, 0, WithTimestampMS(1000))
	v2 := newTestVersion(2, 0, WithTimestampMS(2000))
	v2.Representations[0].Dialect = "differentdialect"

	// Build metadata for version V1 as current
	viewMD, err := newTestBuilder().
		SetLoc("location").
		SetProperties(iceberg.Properties{ReplaceDropDialectAllowedKey: "true"}).
		AddSchema(newTestSchema(0)).
		AddVersion(v1).
		AddVersion(v2).
		SetCurrentVersionID(1).
		Build()
	require.NoError(t, err)

	// Build updated for v2 as current
	builder, err := MetadataBuilderFromBase(viewMD)
	require.NoError(t, err)
	timeBeforeAdd := time.Now().UnixMilli()
	updatedMD, err := builder.SetCurrentVersionID(2).Build()
	require.NoError(t, err)

	require.Len(t, updatedMD.VersionLog(), 2)
	assert.Equal(t, VersionLogEntry{VersionID: 1, TimestampMS: 1000}, updatedMD.VersionLog()[0])
	// Since second build updated current version to a previously added version, it should have used
	// system time
	assert.EqualValues(t, 2, updatedMD.VersionLog()[1].VersionID)
	assert.GreaterOrEqual(t, updatedMD.VersionLog()[1].TimestampMS, timeBeforeAdd)

	// Add third version and set current version, it should use the latest timestamp
	v3 := newTestVersion(3, 0, WithTimestampMS(3000))
	v3.Representations[0].Dialect = "otherotherdialect"
	builder, err = MetadataBuilderFromBase(updatedMD)
	require.NoError(t, err)
	v3MD, err := builder.AddVersion(v3).SetCurrentVersionID(3).Build()
	require.NoError(t, err)
	// Should have final version history entry with timestamp 3000
	expectedLog := append(slices.Clone(updatedMD.VersionLog()), VersionLogEntry{VersionID: 3, TimestampMS: 3000})
	assert.Equal(t, expectedLog, v3MD.VersionLog())
}

func TestViewMetadataAndUpdates(t *testing.T) {
	// Test schemas
	s1 := newTestSchema(0, "x")
	s2 := newTestSchema(1, "y")

	// Test versions
	v1 := newTestVersionWithSQL(1, 0, "select * from ns.tbl")
	v2 := newTestVersionWithSQL(2, 0, "select count(*) from ns.tbl")
	v3 := newTestVersionWithSQL(3, 1, "select count(*) as count from ns.tbl")

	// Build metadata
	uuid_ := uuid.New()
	props := iceberg.Properties{"k1": "v1", "k2": "v2"}
	md, err := newTestBuilder().
		SetUUID(uuid_).
		SetLoc("location").
		SetProperties(props).
		AddSchema(s1).
		AddSchema(s2).
		AddVersion(v1).
		AddVersion(v2).
		AddVersion(v3).
		SetCurrentVersionID(3).
		Build()
	require.NoError(t, err)

	// Metadata properties
	assert.Len(t, md.Versions(), 3)
	assert.Equal(t, []*Version{v1, v2, v3}, md.Versions())
	assert.Len(t, md.VersionLog(), 1)
	assert.EqualValues(t, md.CurrentVersionID(), 3)
	assert.Equal(t, *md.CurrentVersion(), *v3)
	assert.Equal(t, props, md.Properties())
	assert.Equal(t, "location", md.Location())
	assert.True(t, s1.Equals(md.Schemas()[0]))
	assert.True(t, s2.Equals(md.Schemas()[1]))
	assert.Equal(t, s2.ID, md.CurrentSchemaID())

	// Updates
	require.Len(t, md.Changes, 9)

	assert.Equal(t, NewAssignUUIDUpdate(uuid_), md.Changes[0])
	assert.Equal(t, NewSetLocationUpdate("location"), md.Changes[1])
	assert.Equal(t, NewSetPropertiesUpdate(props), md.Changes[2])
	assert.Equal(t, NewAddSchemaUpdate(s1), md.Changes[3])
	assert.Equal(t, NewAddSchemaUpdate(s2), md.Changes[4])
	assert.Equal(t, NewAddViewVersionUpdate(v1), md.Changes[5])
	assert.Equal(t, NewAddViewVersionUpdate(v2), md.Changes[6])
	// We use last added ID (-1) where applicable
	expectedV3 := v3.Clone()
	expectedV3.SchemaID = LastAddedID
	assert.Equal(t, NewAddViewVersionUpdate(expectedV3), md.Changes[7])
	assert.Equal(t, NewSetCurrentVersionUpdate(LastAddedID), md.Changes[8])
}

func TestSetUUID(t *testing.T) {
	uuid_ := uuid.New()
	md, err := newTestBuilder().
		SetUUID(uuid_).
		SetLoc("location").
		AddSchema(newTestSchema(0)).
		AddVersion(newTestVersion(1, 0)).
		SetCurrentVersionID(1).
		Build()
	require.NoError(t, err)
	assert.Equal(t, uuid_, md.ViewUUID())

	// Should carry over to noop rebuild.
	updatedBuilder, err := MetadataBuilderFromBase(md)
	require.NoError(t, err)
	updatedMD, err := updatedBuilder.Build()
	require.NoError(t, err)
	assert.Equal(t, uuid_, updatedMD.ViewUUID())
	assert.Empty(t, updatedMD.Changes)

	// Reassignment to same UUID should be a noop with no changes
	updatedBuilder, err = MetadataBuilderFromBase(md)
	require.NoError(t, err)
	updatedMD, err = updatedBuilder.SetUUID(uuid_).Build()
	require.NoError(t, err)
	assert.Equal(t, uuid_, updatedMD.ViewUUID())
	assert.Empty(t, updatedMD.Changes)

	// Reassignment to different UUID should fail
	updatedBuilder, err = MetadataBuilderFromBase(md)
	require.NoError(t, err)
	_, err = updatedBuilder.SetUUID(uuid.New()).Build()
	require.ErrorContains(t, err, "cannot reassign uuid")
}

func TestAddVersion_IDReassignment(t *testing.T) {
	v1 := newTestVersionWithSQL(1, 0, "select * from ns.tbl")
	v2 := newTestVersionWithSQL(1, 0, "select count(*) from ns.tbl")
	v3 := newTestVersionWithSQL(1, 0, "select count(*) as count from ns.tbl")
	md, err := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(0)).
		AddVersion(v1).
		AddVersion(v2).
		AddVersion(v3).
		SetCurrentVersionID(3).
		Build()
	require.NoError(t, err)

	// IDs should be mutated
	expectedV2 := v2.Clone()
	expectedV2.VersionID++
	expectedV3 := v3.Clone()
	expectedV3.VersionID += 2
	assert.Equal(t, expectedV3, md.CurrentVersion())
	assert.Equal(t, []*Version{v1, expectedV2, expectedV3}, md.Versions())
}

func TestAddVersion_Deduplication(t *testing.T) {
	v1 := newTestVersionWithSQL(1, 0, "select * from ns.tbl")
	v2 := newTestVersionWithSQL(1, 0, "select count(*) from ns.tbl")
	v3 := newTestVersionWithSQL(1, 0, "select count(*) as count from ns.tbl")
	v1Updated := newTestVersionWithSQL(1, 0, "select * from ns.tbl", WithTimestampMS(1000))
	v2Updated := newTestVersionWithSQL(1, 0, "select count(*) from ns.tbl", WithTimestampMS(100))
	v3Updated := newTestVersionWithSQL(1, 0, "select count(*) as count from ns.tbl", WithTimestampMS(10))
	md, err := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(0)).
		AddVersion(v1).
		AddVersion(v2).
		AddVersion(v3).
		AddVersion(v1Updated).
		AddVersion(v2Updated).
		AddVersion(v3Updated).
		SetCurrentVersionID(3).
		Build()
	require.NoError(t, err)

	// Should retain original unique versions with updated IDs
	expectedV2 := v2.Clone()
	expectedV2.VersionID = 2
	expectedV3 := v3.Clone()
	expectedV3.VersionID = 3
	assert.Equal(t, expectedV3, md.CurrentVersion())
	assert.Equal(t, []*Version{v1, expectedV2, expectedV3}, md.Versions())
}

func TestAddVersion_DeduplicationCustomSummary(t *testing.T) {
	v1 := newTestVersionWithSQL(1, 0, "select * from ns.tbl", WithTimestampMS(0))
	v2 := newTestVersionWithSQL(1, 0, "select count(*) from ns.tbl", WithTimestampMS(0))
	v1Updated := newTestVersionWithSQL(1, 0, "select * from ns.tbl", WithTimestampMS(1000))
	v2Updated := newTestVersionWithSQL(1, 0, "select count(*) from ns.tbl",
		WithTimestampMS(0),
		WithVersionSummary(VersionSummary{"key": "val"}),
	)
	md, err := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(0)).
		AddVersion(v1).
		AddVersion(v2).
		AddVersion(v1Updated).
		AddVersion(v2Updated).
		SetCurrentVersionID(3).
		Build()
	require.NoError(t, err)

	// Should retain original unique versions with updated IDs
	expectedV2 := v2.Clone()
	expectedV2.VersionID = 2
	expectedUpdatedV2 := v2Updated.Clone()
	expectedUpdatedV2.VersionID = 3
	assert.Equal(t, expectedUpdatedV2, md.CurrentVersion())
	assert.Equal(t, []*Version{v1, expectedV2, expectedUpdatedV2}, md.Versions())
}

func TestAddVersion_ReuseVersionFromBase(t *testing.T) {
	v1 := newTestVersionWithSQL(1, 0, "select * from ns.tbl")
	v2 := newTestVersionWithSQL(2, 0, "select count(*) from ns.tbl")
	base, err := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(0)).
		AddVersion(v1).
		AddVersion(v2).
		SetCurrentVersionID(2).
		Build()
	require.NoError(t, err)

	// Replace the view with its first definition again. The new version has
	// a different ID and timestamp, but the same content as v1, so v1 is
	// reused instead of being added a second time.
	builder, err := MetadataBuilderFromBase(base.Metadata)
	require.NoError(t, err)
	md, err := builder.
		SetCurrentVersion(
			newTestVersionWithSQL(3, 0, "select * from ns.tbl", WithTimestampMS(1000)),
			newTestSchema(0),
		).
		Build()
	require.NoError(t, err)

	assert.Equal(t, []*Version{v1, v2}, md.Versions())
	assert.Equal(t, v1, md.CurrentVersion())
	assert.Equal(t, Updates{NewSetCurrentVersionUpdate(1)}, md.Changes)
}

func TestSchemaIDReassignment(t *testing.T) {
	s1 := newTestSchema(3, "x")
	s2 := newTestSchema(6, "y")
	s3 := newTestSchema(9, "z")

	version := newTestVersion(1, 0)
	md, err := newTestBuilder().
		SetLoc("location").
		AddSchema(s1).
		AddSchema(s2).
		AddSchema(s3).
		SetCurrentVersion(version, s3).
		Build()
	require.NoError(t, err)

	// Schema ID should be reassigned
	expectedVersion := version.Clone()
	expectedVersion.SchemaID = 2
	assert.Equal(t, []*Version{expectedVersion}, md.Versions())

	// All schema IDs should be re-assigned and start at 0
	assert.Equal(t,
		[]iceberg.StructType{s1.AsStruct(), s2.AsStruct(), s3.AsStruct()},
		internal.MapSlice(md.Schemas(), func(s *iceberg.Schema) iceberg.StructType { return s.AsStruct() }),
	)
	assert.Equal(t, slices.Sorted(maps.Keys(md.SchemasByID())), []int{0, 1, 2})
}

func TestSchemaDeduplication(t *testing.T) {
	// Initial unique schemas
	s1 := newTestSchema(3, "x")
	s2 := newTestSchema(6, "y")
	s3 := newTestSchema(9, "z")
	// Duplicates with different IDs
	s1Dupe := newTestSchema(4, "x")
	s2Dupe := newTestSchema(7, "y")
	s3Dupe := newTestSchema(10, "z")

	version := newTestVersion(1, 0)
	md, err := newTestBuilder().
		SetLoc("location").
		AddSchema(s1).
		AddSchema(s2).
		AddSchema(s3).
		AddSchema(s1Dupe).
		AddSchema(s2Dupe).
		AddSchema(s3Dupe).
		SetCurrentVersion(version, s3).
		Build()
	require.NoError(t, err)

	// Schema ID should be reassigned
	expectedVersion := version.Clone()
	expectedVersion.SchemaID = 2
	assert.Equal(t, []*Version{expectedVersion}, md.Versions())

	// All schema IDs should be re-assigned and start at 0
	assert.Equal(t,
		[]iceberg.StructType{s1.AsStruct(), s2.AsStruct(), s3.AsStruct()},
		internal.MapSlice(md.Schemas(), func(s *iceberg.Schema) iceberg.StructType { return s.AsStruct() }),
	)
	assert.Equal(t, slices.Sorted(maps.Keys(md.SchemasByID())), []int{0, 1, 2})
}

func TestViewVersionAndSchemaIDReassignment(t *testing.T) {
	s1 := newTestSchema(3, "x")
	s2 := newTestSchema(6, "y")
	s3 := newTestSchema(9, "z")

	v1 := newTestVersionWithSQL(1, 3, "select * from ns.tbl")
	v2 := newTestVersionWithSQL(1, 6, "select count(*) from ns.tbl")
	v3 := newTestVersionWithSQL(1, 9, "select count(*) as count from ns.tbl")
	md, err := newTestBuilder().
		SetLoc("location").
		AddSchema(s1).
		AddSchema(s2).
		AddSchema(s3).
		SetCurrentVersion(v1, s1).
		SetCurrentVersion(v2, s2).
		SetCurrentVersion(v3, s3).
		Build()
	require.NoError(t, err)

	// All versions should have reassigned IDs and use reassigned schema IDs
	expectedV1 := v1.Clone()
	expectedV1.SchemaID = 0
	expectedV2 := v2.Clone()
	expectedV2.VersionID = 2
	expectedV2.SchemaID = 1
	expectedV3 := v3.Clone()
	expectedV3.VersionID = 3
	expectedV3.SchemaID = 2

	assert.Equal(t, expectedV3, md.CurrentVersion())
	assert.Equal(t, []*Version{expectedV1, expectedV2, expectedV3}, md.Versions())

	// All schema IDs should be re-assigned and start at 0
	assert.Equal(t,
		[]iceberg.StructType{s1.AsStruct(), s2.AsStruct(), s3.AsStruct()},
		internal.MapSlice(md.Schemas(), func(s *iceberg.Schema) iceberg.StructType { return s.AsStruct() }),
	)
	assert.Equal(t, slices.Sorted(maps.Keys(md.SchemasByID())), []int{0, 1, 2})
}

func TestAddVersion_MultipleSQLForSameDialect(t *testing.T) {
	// NewVersion now validates representations, so this test exercises duplicate detection
	// in the builder path for versions coming from external metadata sources.
	version := &Version{
		VersionID: 1,
		SchemaID:  0,
		Representations: []Representation{
			{Type: "sql", SQL: "select * from ns.tbl", Dialect: "spark"},
			{Type: "sql", SQL: "select * from ns.tbl3", Dialect: "SpArK"},
		},
	}
	_, err := newTestBuilder().
		SetLoc("location").
		AddSchema(newTestSchema(0)).
		AddVersion(version).
		SetCurrentVersionID(1).
		Build()
	assert.ErrorContains(t, err, "Invalid view version: Cannot add multiple queries for dialect SpArK")
}

func TestSetCurrentVersionID_NoLastAddedSchema(t *testing.T) {
	_, err := newTestBuilder().
		AddVersion(newTestVersion(1, LastAddedID)).
		SetCurrentVersionID(1).
		Build()
	assert.ErrorContains(t, err, "cannot set last added schema: no schema has been added")
}

func TestDeduplicationViewVersionByIDAndSchemaID(t *testing.T) {
	s1 := newTestSchema(1, "x")
	s2 := newTestSchema(2, "y")

	v1 := newTestVersionWithSQL(1, 0, "select * from ns.tbl")
	v2 := newTestVersionWithSQL(2, 1, "select x from ns.tbl")
	v3 := newTestVersionWithSQL(2, -1, "select count(*) from ns.tbl")

	md, err := newTestBuilder().
		SetLoc("location").
		AddSchema(s1).
		AddSchema(s2).
		AddVersion(v1).
		AddVersion(v2).
		AddVersion(v3).
		SetCurrentVersionID(3).
		Build()
	require.NoError(t, err)

	assert.Len(t, md.Versions(), 3)
	assert.EqualValues(t, md.CurrentVersion().VersionID, 3)
	assert.Equal(t, md.CurrentSchema().ID, 1)
}

func TestDroppingDialectFailsByDefault(t *testing.T) {
	// Build initial metadata with two dialects
	schema := newTestSchema(0, "x")
	version, _ := NewVersion(1, 0,
		Representations{
			NewRepresentation(Representation{SQL: "select \"nested\".\"field\" from tbl", Dialect: "trino"}),
			NewRepresentation(Representation{SQL: "select `nested`.`field` from tbl", Dialect: "spark"}),
		},
		table.Identifier{"defaultns"},
	)
	builder := NewMetadataBuilder()
	md, err := builder.SetLoc("location").
		AddSchema(schema).
		SetCurrentVersion(version, schema).
		Build()
	require.NoError(t, err)

	builder, err = MetadataBuilderFromBase(md)
	require.NoError(t, err)
	_, err = builder.
		SetCurrentVersion(newTestVersionWithSQL(1, 0, "select `nested`.`field` from tbl"), schema).
		Build()
	assert.ErrorContains(t, err, "dropping dialects is not enabled for this view")
}

func TestDroppingDialectDoesNotFailWhenAllowed(t *testing.T) {
	// Build initial metadata with two dialects
	schema := newTestSchema(0, "x")
	version, _ := NewVersion(1, 0,
		Representations{
			NewRepresentation(Representation{SQL: "select \"nested\".\"field\" from tbl", Dialect: "trino"}),
			NewRepresentation(Representation{SQL: "select `nested`.`field` from tbl", Dialect: "spark"}),
		},
		table.Identifier{"defaultns"},
	)
	builder := NewMetadataBuilder()
	md, err := builder.SetLoc("location").
		AddSchema(schema).
		SetCurrentVersion(version, schema).
		SetProperties(iceberg.Properties{ReplaceDropDialectAllowedKey: "true"}).
		Build()
	require.NoError(t, err)

	builder, err = MetadataBuilderFromBase(md)
	require.NoError(t, err)
	_, err = builder.
		SetCurrentVersion(newTestVersionWithSQL(1, 0, "select `nested`.`field` from tbl"), schema).
		Build()
	require.NoError(t, err)
}

func TestUnknownRepresentationSurvivesBuilderRoundTrip(t *testing.T) {
	metadataJSON := `{
		"view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
		"format-version": 1,
		"location": "s3://bucket/warehouse/default.db/event_agg",
		"current-version-id": 1,
		"versions": [{"version-id": 1, "schema-id": 0, "timestamp-ms": 1234567890, "summary": {}, "default-namespace": [], "representations": [
			{"type": "hive", "sql": "SELECT 1", "dialect": "hive"},
			{"type": "sql", "sql": "SELECT 1", "dialect": "spark"}
		]}],
		"schemas": [{"schema-id": 0, "type": "struct", "fields": []}],
		"version-log": [{"timestamp-ms": 1234567890, "version-id": 1}]
	}`

	metadata, err := ParseMetadataString(metadataJSON)
	require.NoError(t, err)

	builder, err := MetadataBuilderFromBase(metadata)
	require.NoError(t, err)
	nextVersion, err := NewVersion(
		2,
		metadata.CurrentSchemaID(),
		Representations{NewRepresentation(Representation{SQL: "SELECT 2", Dialect: "spark"})},
		metadata.CurrentVersion().DefaultNamespace,
	)
	require.NoError(t, err)

	result, err := builder.SetCurrentVersion(nextVersion, metadata.CurrentSchema()).Build()
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Len(t, result.Versions(), 2)
	assert.Equal(t, "hive", result.Versions()[0].Representations[0].Type)
}

func TestCurrentViewVersionIsNeverExpired(t *testing.T) {
	props := iceberg.Properties{VersionHistorySizeKey: "1"}
	schema := newTestSchema(0)
	v1 := newTestVersionWithSQL(1, 0, "select * from ns.tbl")
	v2 := newTestVersionWithSQL(2, 0, "select count(*) from ns.tbl")
	v3 := newTestVersionWithSQL(3, 0, "select count(*) as count from ns.tbl")
	md, err := NewMetadataBuilder().
		SetLoc("location").
		SetProperties(props).
		AddSchema(schema).
		AddVersion(v1).
		AddVersion(v2).
		AddVersion(v3).
		SetCurrentVersionID(1).
		Build()
	require.NoError(t, err)

	// the first build will not expire versions that were added in the builder
	assert.Len(t, md.Versions(), 3)
	assert.Len(t, md.VersionLog(), 1)
	assert.EqualValues(t, 1, md.VersionLog()[0].VersionID)

	// rebuild the metadata to expire older versions
	updatedMD, err := stripErr(MetadataBuilderFromBase(md)).Build()
	require.NoError(t, err)
	assert.Len(t, updatedMD.Versions(), 1)

	// make sure history and current version are retained
	assert.EqualValues(t, 1, updatedMD.CurrentVersionID())
	assert.True(t, md.CurrentVersion().Equals(updatedMD.CurrentVersion()))
	assert.Len(t, updatedMD.VersionLog(), 1)
	assert.EqualValues(t, 1, updatedMD.VersionLog()[0].VersionID)
}

func TestViewVersionHistoryIsCorrectlyRetained(t *testing.T) {
	props := iceberg.Properties{VersionHistorySizeKey: "2"}
	schema := newTestSchema(0)
	v1 := newTestVersionWithSQL(1, 0, "select * from ns.tbl")
	v2 := newTestVersionWithSQL(2, 0, "select count(*) from ns.tbl")
	v3 := newTestVersionWithSQL(3, 0, "select count(*) as count from ns.tbl")
	md, err := NewMetadataBuilder().
		SetLoc("location").
		SetProperties(props).
		AddSchema(schema).
		AddVersion(v1).
		AddVersion(v2).
		AddVersion(v3).
		SetCurrentVersionID(3).
		Build()
	require.NoError(t, err)

	// the first build will not expire versions that were added in the builder
	assert.Len(t, md.Versions(), 3)
	assert.Len(t, md.VersionLog(), 1)
	assert.EqualValues(t, 3, md.VersionLog()[0].VersionID)

	// rebuild the metadata to expire older versions
	updatedMD, err := stripErr(MetadataBuilderFromBase(md)).Build()
	require.NoError(t, err)
	assert.Len(t, updatedMD.Versions(), 2)
	assert.Equal(t, internal.ToSet([]int64{2, 3}), internal.ToSet(internal.MapSlice(updatedMD.Versions(), extractVersionID)))

	// make sure history and current version are retained
	assert.EqualValues(t, 3, updatedMD.CurrentVersionID())
	assert.True(t, md.CurrentVersion().Equals(updatedMD.CurrentVersion()))
	assert.Len(t, updatedMD.VersionLog(), 1)
	assert.EqualValues(t, 3, updatedMD.VersionLog()[0].VersionID)

	// Rebuild and set version ID to 2
	updatedMD, err = stripErr(MetadataBuilderFromBase(md)).SetCurrentVersionID(2).Build()
	require.NoError(t, err)
	assert.Len(t, updatedMD.Versions(), 2)
	assert.Equal(t, internal.ToSet([]int64{2, 3}), internal.ToSet(internal.MapSlice(updatedMD.Versions(), extractVersionID)))
	assert.Len(t, updatedMD.VersionLog(), 2)
	assert.EqualValues(t, 3, updatedMD.VersionLog()[0].VersionID)
	assert.EqualValues(t, 2, updatedMD.VersionLog()[1].VersionID)

	// Rebuild and set version ID back to 3
	updatedMD, err = stripErr(MetadataBuilderFromBase(updatedMD)).SetCurrentVersionID(3).Build()
	require.NoError(t, err)
	assert.Len(t, updatedMD.Versions(), 2)
	assert.Equal(t, internal.ToSet([]int64{2, 3}), internal.ToSet(internal.MapSlice(updatedMD.Versions(), extractVersionID)))
	assert.Len(t, updatedMD.VersionLog(), 3)
	assert.EqualValues(t, 3, updatedMD.VersionLog()[0].VersionID)
	assert.EqualValues(t, 2, updatedMD.VersionLog()[1].VersionID)
	assert.EqualValues(t, 3, updatedMD.VersionLog()[2].VersionID)

	// This should now fail since we've expired out version 1
	_, err = stripErr(MetadataBuilderFromBase(updatedMD)).SetCurrentVersionID(1).Build()
	assert.ErrorContains(t, err, "cannot set current version to unknown version")
}
