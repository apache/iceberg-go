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
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/pterm/pterm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_textOutput_DescribeTable(t *testing.T) {
	type args struct {
		meta string
	}
	tests := []struct {
		name     string
		args     args
		expected string
	}{
		{
			name: "Describe a table",
			args: args{
				meta: `{
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://bucket/test/location",
    "last-sequence-number": 34,
    "last-updated-ms": 1602638573590,
    "last-column-id": 3,
    "current-schema-id": 1,
    "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]},
        {
            "type": "struct",
            "schema-id": 1,
            "identifier-field-ids": [1, 2],
            "fields": [
                {"id": 1, "name": "x", "required": true, "type": "long"},
                {"id": 2, "name": "y", "required": true, "type": "long", "doc": "comment"},
                {"id": 3, "name": "z", "required": true, "type": "long"}
            ]
        }
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": [{"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000}]}],
    "last-partition-id": 1000,
    "default-sort-order-id": 3,
    "sort-orders": [
        {
            "order-id": 3,
            "fields": [
                {"transform": "identity", "source-id": 2, "direction": "asc", "null-order": "nulls-first"},
                {"transform": "bucket[4]", "source-id": 3, "direction": "desc", "null-order": "nulls-last"}
            ]
        }
    ],
    "properties": {"read.split.target.size": "134217728"},
    "current-snapshot-id": 3055729675574597004,
    "snapshots": [
        {
            "snapshot-id": 3051729675574597004,
            "timestamp-ms": 1515100955770,
            "sequence-number": 0,
            "summary": {"operation": "append"},
            "manifest-list": "s3://a/b/1.avro",
	    "schema-id": 1
        },
        {
            "snapshot-id": 3055729675574597004,
            "parent-snapshot-id": 3051729675574597004,
            "timestamp-ms": 1555100955770,
            "sequence-number": 1,
            "summary": {"operation": "append"},
            "manifest-list": "s3://a/b/2.avro",
            "schema-id": 1
        }
    ],
    "snapshot-log": [
        {"snapshot-id": 3051729675574597004, "timestamp-ms": 1515100955770},
        {"snapshot-id": 3055729675574597004, "timestamp-ms": 1555100955770}
    ],
    "metadata-log": [{"metadata-file": "s3://bucket/.../v1.json", "timestamp-ms": 1515100}],
    "refs": {"test": {"snapshot-id": 3051729675574597004, "type": "tag", "max-ref-age-ms": 10000000}}
}`,
			},
			expected: `Table format version │ 2                                   
Metadata location    │                                     
Table UUID           │ 9c12d441-03fe-4693-9a96-a0705ddf69c1
Last updated         │ 2020-10-14T01:22:53.590Z` + strings.Repeat(" ", 12) + `
Sort Order           │ 3: [                                
                     │ 2 asc nulls-first                   
                     │ bucket[4](3) desc nulls-last        
                     │ ]                                   
Partition Spec       │ [                                   
                     │ 	1000: x: identity(1)                
                     │ ]                                   

Current Schema, id=1
├── 1: x: required long
├── 2: y: required long (comment)
└── 3: z: required long

Current Snapshot │ append, {}: id=3055729675574597004, parent_id=3051729675574597004, schema_id=1, sequence_number=1, timestamp_ms=1555100955770, manifest_list=s3://a/b/2.avro

Snapshots
├── Snapshot 3051729675574597004, schema 1: s3://a/b/1.avro
└── Snapshot 3055729675574597004, schema 1: s3://a/b/2.avro

Properties
key                    │ value    
----------------------------------
read.split.target.size │ 134217728

`,
		},
		{
			name: "Describe a table with empty objects",
			args: args{
				meta: `{
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://bucket/test/location",
    "last-sequence-number": 0,
    "last-updated-ms": 1602638573000,
    "last-column-id": 3,
    "current-schema-id": 0,
    "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]},
        {
            "type": "struct",
			"schema-id": 1,
            "fields": [
                {"id": 1, "name": "x", "required": true, "type": "long"}
            ]
        }
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "last-partition-id": 1000,
    "default-sort-order-id": 0,
    "sort-orders": [
        {
            "order-id": 0,
            "fields": [ ]
        }
    ],
    "properties": {"read.split.target.size": "134217728"},
    "current-snapshot-id": -1,
    "snapshots": [ ],
    "snapshot-log": [ ],
    "metadata-log": [ ],
    "refs": { }
}`,
			},
			expected: `Table format version │ 2                                   
Metadata location    │                                     
Table UUID           │ 9c12d441-03fe-4693-9a96-a0705ddf69c1
Last updated         │ 2020-10-14T01:22:53.000Z` + strings.Repeat(" ", 12) + `
Sort Order           │ 0: []                               
Partition Spec       │ []                                  

Current Schema, id=0
└── 1: x: required long

Current Snapshot │ 

Snapshots

Properties
key                    │ value    
----------------------------------
read.split.target.size │ 134217728

`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			pterm.SetDefaultOutput(&buf)
			pterm.DisableColor()

			meta, err := table.ParseMetadataBytes([]byte(tt.args.meta))
			require.NoError(t, err)
			tbl := table.New([]string{"t"}, meta, "", nil, nil)
			buf.Reset()

			textOutput{}.DescribeTable(tbl)

			assert.Equal(t, tt.expected, buf.String())
		})
	}
}

func Test_textOutput_DescribePropertiesSortsByKey(t *testing.T) {
	var buf bytes.Buffer
	pterm.SetDefaultOutput(&buf)
	pterm.DisableColor()

	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"}
	props := make(iceberg.Properties, len(keys))
	for _, k := range keys {
		props["key-"+k] = "value-" + k
	}

	textOutput{}.DescribeProperties(props)

	var got []string
	for field := range strings.FieldsSeq(buf.String()) {
		if key, ok := strings.CutPrefix(field, "key-"); ok {
			got = append(got, key)
		}
	}

	assert.Equal(t, keys, got)
}

func Test_jsonOutput_DescribeTable(t *testing.T) {
	type args struct {
		meta string
	}
	tests := []struct {
		name     string
		args     args
		expected string
	}{
		{
			name: "Describe a table",
			args: args{
				meta: `{
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://bucket/test/location",
    "last-sequence-number": 34,
    "last-updated-ms": 1602638573590,
    "last-column-id": 3,
    "current-schema-id": 1,
    "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [{
                "id": 1,
                "name": "x",
                "required": true,
                "type": "long"
            }]
        },
        {
            "type": "struct",
            "schema-id": 1,
            "identifier-field-ids": [1, 2],
            "fields": [{
                    "id": 1,
                    "name": "x",
                    "required": true,
                    "type": "long"
                },
                {
                    "id": 2,
                    "name": "y",
                    "required": true,
                    "type": "long",
                    "doc": "comment"
                },
                {
                    "id": 3,
                    "name": "z",
                    "required": true,
                    "type": "long"
                }
            ]
        }
    ],
    "default-spec-id": 0,
    "partition-specs": [{
        "spec-id": 0,
        "fields": [{
            "name": "x",
            "transform": "identity",
            "source-id": 1,
            "field-id": 1000
        }]
    }],
    "last-partition-id": 1000,
    "default-sort-order-id": 3,
    "sort-orders": [{
        "order-id": 3,
        "fields": [{
                "transform": "identity",
                "source-id": 2,
                "direction": "asc",
                "null-order": "nulls-first"
            },
            {
                "transform": "bucket[4]",
                "source-id": 3,
                "direction": "desc",
                "null-order": "nulls-last"
            }
        ]
    }],
    "properties": {
        "read.split.target.size": "134217728"
    },
    "current-snapshot-id": 3055729675574597004,
    "snapshots": [{
            "snapshot-id": 3051729675574597004,
            "timestamp-ms": 1515100955770,
            "sequence-number": 0,
            "summary": {
                "operation": "append"
            },
            "manifest-list": "s3://a/b/1.avro",
            "schema-id": 1
        },
        {
            "snapshot-id": 3055729675574597004,
            "parent-snapshot-id": 3051729675574597004,
            "timestamp-ms": 1555100955770,
            "sequence-number": 1,
            "summary": {
                "operation": "append"
            },
            "manifest-list": "s3://a/b/2.avro",
            "schema-id": 1
        }
    ],
    "snapshot-log": [{
            "snapshot-id": 3051729675574597004,
            "timestamp-ms": 1515100955770
        },
        {
            "snapshot-id": 3055729675574597004,
            "timestamp-ms": 1555100955770
        }
    ],
    "metadata-log": [{
        "metadata-file": "s3://bucket/.../v1.json",
        "timestamp-ms": 1515100
    }],
    "refs": {
        "test": {
            "snapshot-id": 3051729675574597004,
            "type": "tag",
            "max-ref-age-ms": 10000000
        }
    }
}`,
			},
			expected: `{"metadata":{"last-sequence-number":34,"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"s3://bucket/test/location","last-updated-ms":1602638573590,"last-column-id":3,"schemas":[{"type":"struct","fields":[{"type":"long","id":1,"name":"x","required":true}],"schema-id":0,"identifier-field-ids":[]},{"type":"struct","fields":[{"type":"long","id":1,"name":"x","required":true},{"type":"long","id":2,"name":"y","required":true,"doc":"comment"},{"type":"long","id":3,"name":"z","required":true}],"schema-id":1,"identifier-field-ids":[1,2]}],"current-schema-id":1,"partition-specs":[{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"x","transform":"identity"}]}],"default-spec-id":0,"last-partition-id":1000,"properties":{"read.split.target.size":"134217728"},"snapshots":[{"snapshot-id":3051729675574597004,"sequence-number":0,"timestamp-ms":1515100955770,"manifest-list":"s3://a/b/1.avro","summary":{"operation":"append"},"schema-id":1},{"snapshot-id":3055729675574597004,"parent-snapshot-id":3051729675574597004,"sequence-number":1,"timestamp-ms":1555100955770,"manifest-list":"s3://a/b/2.avro","summary":{"operation":"append"},"schema-id":1}],"current-snapshot-id":3055729675574597004,"snapshot-log":[{"snapshot-id":3051729675574597004,"timestamp-ms":1515100955770},{"snapshot-id":3055729675574597004,"timestamp-ms":1555100955770}],"metadata-log":[{"metadata-file":"s3://bucket/.../v1.json","timestamp-ms":1515100}],"sort-orders":[{"order-id":3,"fields":[{"source-id":2,"transform":"identity","direction":"asc","null-order":"nulls-first"},{"source-id":3,"transform":"bucket[4]","direction":"desc","null-order":"nulls-last"}]}],"default-sort-order-id":3,"refs":{"main":{"snapshot-id":3055729675574597004,"type":"branch"},"test":{"snapshot-id":3051729675574597004,"type":"tag","max-ref-age-ms":10000000}}},"sort-order":{"order-id":3,"fields":[{"source-id":2,"transform":"identity","direction":"asc","null-order":"nulls-first"},{"source-id":3,"transform":"bucket[4]","direction":"desc","null-order":"nulls-last"}]},"current-snapshot":{"snapshot-id":3055729675574597004,"parent-snapshot-id":3051729675574597004,"sequence-number":1,"timestamp-ms":1555100955770,"manifest-list":"s3://a/b/2.avro","summary":{"operation":"append"},"schema-id":1},"spec":{"spec-id":0,"fields":[{"source-id":1,"field-id":1000,"name":"x","transform":"identity"}]},"schema":{"type":"struct","fields":[{"type":"long","id":1,"name":"x","required":true},{"type":"long","id":2,"name":"y","required":true,"doc":"comment"},{"type":"long","id":3,"name":"z","required":true}],"schema-id":1,"identifier-field-ids":[1,2]}}`,
		},
		{
			name: "Describe a table with empty objects",
			args: args{
				meta: `{
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://bucket/test/location",
    "last-sequence-number": 0,
    "last-updated-ms": 1602638573590,
    "last-column-id": 3,
    "current-schema-id": 0,
    "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]},
        {
            "type": "struct",
			"schema-id": 1,
            "fields": [
                {"id": 1, "name": "x", "required": true, "type": "long"}
            ]
        }
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "last-partition-id": 1000,
    "default-sort-order-id": 0,
    "sort-orders": [
        {
            "order-id": 0,
            "fields": [ ]
        }
    ],
    "properties": {"read.split.target.size": "134217728"},
    "current-snapshot-id": -1,
    "snapshots": [ ],
    "snapshot-log": [ ],
    "metadata-log": [ ],
    "refs": { }
}`,
			},
			expected: `{"metadata":{"last-sequence-number":0,"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"s3://bucket/test/location","last-updated-ms":1602638573590,"last-column-id":3,"schemas":[{"type":"struct","fields":[{"type":"long","id":1,"name":"x","required":true}],"schema-id":0,"identifier-field-ids":[]},{"type":"struct","fields":[{"type":"long","id":1,"name":"x","required":true}],"schema-id":1,"identifier-field-ids":[]}],"current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":1000,"properties":{"read.split.target.size":"134217728"},"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0},"sort-order":{"order-id":0,"fields":[]},"spec":{"spec-id":0,"fields":[]},"schema":{"type":"struct","fields":[{"type":"long","id":1,"name":"x","required":true}],"schema-id":0,"identifier-field-ids":[]}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// redirect os.Stdout to test the output of the function
			oldStdout := os.Stdout
			r, w, _ := os.Pipe()
			os.Stdout = w
			defer func() {
				os.Stdout = oldStdout
			}()

			meta, err := table.ParseMetadataBytes([]byte(tt.args.meta))
			require.NoError(t, err)
			tbl := table.New([]string{"t"}, meta, "", nil, nil)

			jsonOutput{}.DescribeTable(tbl)

			w.Close()
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r)

			assert.JSONEq(t, tt.expected, buf.String())
		})
	}
}

func Test_textOutput_DescribeTableSnapshotWithoutSchemaID(t *testing.T) {
	meta := `{
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "mem://default/table",
    "last-sequence-number": 1,
    "last-updated-ms": 1602638573590,
    "last-column-id": 1,
    "current-schema-id": 0,
    "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]}
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "last-partition-id": 1000,
    "default-sort-order-id": 0,
    "sort-orders": [
        {"order-id": 0, "fields": []}
    ],
    "properties": {},
    "current-snapshot-id": 100,
    "snapshots": [
        {
            "snapshot-id": 100,
            "timestamp-ms": 1602638573590,
            "sequence-number": 1,
            "manifest-list": "mem://default/table/metadata/snap-100.avro",
            "summary": {"operation": "append"}
        }
    ],
    "snapshot-log": [],
    "refs": {}
}`

	var buf bytes.Buffer
	pterm.SetDefaultOutput(&buf)
	pterm.DisableColor()

	parsed, err := table.ParseMetadataBytes([]byte(meta))
	assert.NoError(t, err)
	tbl := table.New([]string{"t"}, parsed, "", nil, nil)

	textOutput{}.DescribeTable(tbl)

	assert.True(t, strings.Contains(buf.String(), "Snapshot 100, schema unknown"))
}

func Test_textOutput_FilesSnapshotWithoutSchemaID(t *testing.T) {
	meta := `{
    "format-version": 2,
    "table-uuid": "c8e7f6d4-03fe-4693-9a96-a0705ddf69c2",
    "location": "mem://default/table",
    "last-sequence-number": 1,
    "last-updated-ms": 1602638573590,
    "last-column-id": 1,
    "current-schema-id": 0,
    "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "int"}]}
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "last-partition-id": 1000,
    "default-sort-order-id": 0,
    "sort-orders": [
        {"order-id": 0, "fields": []}
    ],
    "properties": {},
    "current-snapshot-id": 100,
    "snapshots": [
        {
            "snapshot-id": 100,
            "timestamp-ms": 1602638573590,
            "sequence-number": 1,
            "manifest-list": "mem://default/table/metadata/snap-100-without-schema-id.avro",
            "summary": {"operation": "append"}
        }
    ],
    "snapshot-log": [],
    "refs": {}
}`

	var buf bytes.Buffer
	pterm.SetDefaultOutput(&buf)
	pterm.DisableColor()

	memFS, err := iceio.LoadFS(t.Context(), nil, "mem://default/table")
	require.NoError(t, err)
	parsed, err := table.ParseMetadataBytes([]byte(meta))
	require.NoError(t, err)

	// Write this test's own manifest list so it also works in isolation.
	wfs, ok := memFS.(iceio.WriteFileIO)
	require.True(t, ok)
	var manifestList bytes.Buffer
	sequenceNumber := int64(1)
	require.NoError(t, iceberg.WriteManifestList(2, &manifestList, 100, nil, &sequenceNumber, 0, nil))
	require.NoError(t, wfs.WriteFile(t.Context(), parsed.CurrentSnapshot().ManifestList, manifestList.Bytes()))

	tbl := table.New([]string{"db", "events"}, parsed, "", func(_ context.Context) (iceio.IO, error) {
		return memFS, nil
	}, nil)

	textOutput{}.Files(t.Context(), tbl, false)

	assert.True(t, strings.Contains(buf.String(), "Snapshot 100, schema unknown"))
}

func newOutputTestView(t *testing.T) *view.View {
	t.Helper()

	schema, err := iceberg.NewSchemaFromJSONFields(
		0,
		`[{"id":1,"name":"id","required":false,"type":"int"}]`,
	)
	require.NoError(t, err)

	version, err := view.NewVersionFromSQL(
		view.InitialVersionID,
		schema.ID,
		view.Representation{
			SQL:     "SELECT id FROM events",
			Dialect: "spark",
		},
		table.Identifier{"db"},
		view.WithDefaultViewCatalog("analytics"),
	)
	require.NoError(t, err)

	meta, err := view.NewMetadataBuilder().
		SetLoc("s3://warehouse/db/v").
		SetCurrentVersion(version, schema).
		SetProperties(iceberg.Properties{"owner": "analytics"}).
		Build()
	require.NoError(t, err)

	return view.New(
		table.Identifier{"db", "v"},
		meta.Metadata,
		"metadata/v.metadata.json",
	)
}

func Test_textOutput_DescribeView(t *testing.T) {
	var buf bytes.Buffer
	pterm.SetDefaultOutput(&buf)
	pterm.DisableColor()

	vw := newOutputTestView(t)

	textOutput{}.DescribeView(vw)

	output := buf.String()
	assert.Contains(t, output, "View format version")
	assert.Contains(t, output, "View UUID")
	assert.Contains(t, output, "Current version ID")
	assert.Contains(t, output, "Current version representations")
	assert.Contains(t, output, "SELECT id FROM events")
	assert.Contains(t, output, "spark")
	assert.Contains(t, output, "analytics")
	assert.Contains(t, output, "Default catalog")
	assert.Contains(t, output, "Default namespace")
	assert.Contains(t, output, "db")
}

func Test_jsonOutput_DescribeView(t *testing.T) {
	vw := newOutputTestView(t)

	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	require.NoError(t, err)

	os.Stdout = w
	defer func() {
		os.Stdout = oldStdout
	}()

	jsonOutput{}.DescribeView(vw)

	require.NoError(t, w.Close())
	os.Stdout = oldStdout

	var buf bytes.Buffer
	_, err = buf.ReadFrom(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())

	var result map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(buf.Bytes(), &result))

	assert.Contains(t, result, "metadata")
	assert.Contains(t, result, "metadata-location")
	assert.Contains(t, result, "current-version")
	assert.Contains(t, result, "schema")

	var version view.Version
	require.NoError(t, json.Unmarshal(result["current-version"], &version))

	assert.Equal(t, "SELECT id FROM events", version.Representations[0].SQL)
	assert.Equal(t, "spark", version.Representations[0].Dialect)
}
