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
	"encoding/json"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUpdatesUnmarshalJSON(t *testing.T) {
	jsonData := `[
		{
			"action": "assign-uuid",
			"uuid": "550e8400-e29b-41d4-a716-446655440000"
		},
		{
			"action": "upgrade-format-version",
			"format-version": 2
		},
		{
			"action": "set-location",
			"location": "s3://bucket/warehouse/view"
		},
		{
			"action": "set-properties",
			"updates": {
				"key1": "value1",
				"key2": "value2"
			}
		},
		{
			"action": "remove-properties",
			"removals": ["old-key"]
		}
	]`

	var updates Updates
	err := json.Unmarshal([]byte(jsonData), &updates)
	require.NoError(t, err)
	require.Len(t, updates, 5)

	assignUUID, ok := updates[0].(*assignUUIDUpdate)
	require.True(t, ok)
	assert.Equal(t, "assign-uuid", assignUUID.Action())
	expectedUUID, _ := uuid.Parse("550e8400-e29b-41d4-a716-446655440000")
	assert.Equal(t, expectedUUID, assignUUID.UUID)

	upgradeVersion, ok := updates[1].(*upgradeFormatVersionUpdate)
	require.True(t, ok)
	assert.Equal(t, "upgrade-format-version", upgradeVersion.Action())
	assert.Equal(t, 2, upgradeVersion.FormatVersion)

	setLocation, ok := updates[2].(*setLocationUpdate)
	require.True(t, ok)
	assert.Equal(t, "set-location", setLocation.Action())
	assert.Equal(t, "s3://bucket/warehouse/view", setLocation.Location)

	setProps, ok := updates[3].(*setPropertiesUpdate)
	require.True(t, ok)
	assert.Equal(t, "set-properties", setProps.Action())
	assert.Equal(t, iceberg.Properties{"key1": "value1", "key2": "value2"}, setProps.Updates)

	removeProps, ok := updates[4].(*removePropertiesUpdate)
	require.True(t, ok)
	assert.Equal(t, "remove-properties", removeProps.Action())
	assert.Equal(t, []string{"old-key"}, removeProps.Removals)
}

func TestUpdatesUnmarshalJSONUnknownAction(t *testing.T) {
	jsonData := `[
		{
			"action": "unknown-action",
			"field": "value"
		}
	]`

	var updates Updates
	err := json.Unmarshal([]byte(jsonData), &updates)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown update action: unknown-action")
}

func TestUpdatesUnmarshalJSONInvalidJSON(t *testing.T) {
	jsonData := `invalid json`

	var updates Updates
	err := json.Unmarshal([]byte(jsonData), &updates)
	require.Error(t, err)
}

func TestUpdatesUnmarshalJSONReplacesExistingSlice(t *testing.T) {
	var updates Updates
	require.NoError(t, json.Unmarshal([]byte(`[
		{"action": "set-location", "location": "s3://bucket/old-location"}
	]`), &updates))

	require.NoError(t, json.Unmarshal([]byte(`[
		{"action": "set-properties", "updates": {"key": "value"}}
	]`), &updates))
	require.Len(t, updates, 1)
	assert.Equal(t, UpdateSetProperties, updates[0].Action())

	previous := append(Updates(nil), updates...)
	err := json.Unmarshal([]byte(`[
		{"action": "set-location", "location": "s3://bucket/new-location"},
		{"action": "unknown-action"}
	]`), &updates)
	require.Error(t, err)
	assert.Equal(t, previous, updates)

	require.NoError(t, json.Unmarshal([]byte(`[]`), &updates))
	assert.Empty(t, updates)
}

func TestPropertyUpdateConstructorsCopyInputs(t *testing.T) {
	props := iceberg.Properties{"owner": "alice"}
	set := NewSetPropertiesUpdate(props)
	props["owner"] = "bob"
	props["team"] = "iceberg"
	assert.Equal(t, iceberg.Properties{"owner": "alice"}, set.Updates)

	removals := []string{"old-property"}
	remove := NewRemovePropertiesUpdate(removals)
	removals[0] = "new-property"
	assert.Equal(t, []string{"old-property"}, remove.Removals)
}

func TestPropertyUpdateConstructorsPreserveNilness(t *testing.T) {
	var nilProps iceberg.Properties
	emptyProps := iceberg.Properties{}
	assert.Nil(t, NewSetPropertiesUpdate(nilProps).Updates)
	assert.NotNil(t, NewSetPropertiesUpdate(emptyProps).Updates)

	var nilRemovals []string
	emptyRemovals := []string{}
	assert.Nil(t, NewRemovePropertiesUpdate(nilRemovals).Removals)
	assert.NotNil(t, NewRemovePropertiesUpdate(emptyRemovals).Removals)
}

func TestMetadataBuilderPropertyChangesCopyInputs(t *testing.T) {
	props := iceberg.Properties{"owner": "alice"}
	removals := []string{"old-property"}

	base, err := newTestBuilder().
		SetLoc("location").
		SetProperties(iceberg.Properties{"old-property": "value"}).
		AddSchema(newTestSchema(0)).
		AddVersion(newTestVersion(1, 0)).
		SetCurrentVersionID(1).
		Build()
	require.NoError(t, err)

	builder, err := MetadataBuilderFromBase(base)
	require.NoError(t, err)
	builder.SetProperties(props).RemoveProperties(removals)

	props["owner"] = "bob"
	removals[0] = "new-property"

	result, err := builder.Build()
	require.NoError(t, err)

	assert.Equal(t, iceberg.Properties{"owner": "alice"}, result.Properties())
	assert.Equal(t, iceberg.Properties{"owner": "alice"}, result.Changes[0].(*setPropertiesUpdate).Updates)
	assert.Equal(t, []string{"old-property"}, result.Changes[1].(*removePropertiesUpdate).Removals)
}
