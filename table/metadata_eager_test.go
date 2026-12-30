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
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestEagerMetadataV2Parity(t *testing.T) {
	fixture := benchmarkMetadataJSON(1, 1, 64, 16, 0)
	largeSummary := `"summary":{"operation":"append","note":"first","payload":"` +
		strings.Repeat("é", 512) + `","note":"last","other":"preserved"}`
	const metadataLog = `"metadata-log":[{"metadata-file":"s3://bucket/metadata/v1.json","timestamp-ms":0}]`
	const mixedMetadataLog = `"metadata-log":[{"metadata-file":"s3://bucket/metadata/v1.json","timestamp-ms":0},` +
		`{"timestamp-ms":1,"metadata-file":"s3://bucket/metadata/v\u0032.json"},` +
		`{"timestamp-ms":2,"metadata-file":"s3://bucket/metadata/v3.json"}]`
	for _, test := range []struct {
		name string
		old  string
		new  string
		fast bool
	}{
		{name: "canonical", fast: true},
		{name: "legacy empty manifests", old: `"manifest-list":"s3://bucket/manifests/1.avro"`, new: `"manifests":[]`, fast: true},
		{name: "escaped field", old: `"snapshots":`, new: `"snap\u0073hots":`},
		{name: "case folded field", old: `"snapshots":`, new: `"Snapshots":`},
		{name: "duplicate history", old: `"snapshots":`, new: `"snapshots":[], "snapshots":`},
		{name: "malformed overwritten history", old: `"snapshots":`, new: `"snapshots":[{}], "snapshots":`},
		{name: "leading zero", old: `"sequence-number":1,`, new: `"sequence-number":01,`},
		{name: "escaped summary value", old: `"append"`, new: `"a\u0070pend"`, fast: true},
		{name: "null summary", old: `"summary":{"operation":"append"}`, new: `"summary":null`, fast: true},
		{name: "duplicate summary", old: `"summary":{"operation":"append"}`, new: `"summary":{"a":"b"},"summary":{"operation":"append"}`, fast: true},
		{name: "duplicate operation", old: `"summary":{"operation":"append"}`, new: `"summary":{"operation":"","operation":"append"}`, fast: true},
		{name: "summary growth and repeated property", old: `"summary":{"operation":"append"}`, new: largeSummary, fast: true},
		{name: "empty operation", old: `"summary":{"operation":"append"}`, new: `"summary":{"operation":""}`},
		{name: "empty summary", old: `"summary":{"operation":"append"}`, new: `"summary":{}`, fast: true},
		{name: "integer overflow", old: `"sequence-number":1,`, new: `"sequence-number":9223372036854775808,`},
		{name: "root trailing comma", old: `"snapshots":`, new: `"unknown":{"value":1,},"snapshots":`},
		{name: "summary trailing comma", old: `"summary":{"operation":"append"}`, new: `"summary":{"operation":"append",}`},
		{name: "control character", old: `"append"`, new: "\"ap\x01pend\""},
		{name: "escaped metadata log filename", old: `"metadata-file":"s3://bucket/metadata/v1.json"`, new: `"metadata-file":"s3://bucket/metadata/v\u0031.json"`, fast: true},
		{name: "null metadata log", old: `"metadata-log":[{"metadata-file":"s3://bucket/metadata/v1.json","timestamp-ms":0}]`, new: `"metadata-log":null`, fast: true},
		{name: "empty metadata log", old: `"metadata-log":[{"metadata-file":"s3://bucket/metadata/v1.json","timestamp-ms":0}]`, new: `"metadata-log":[]`, fast: true},
		{name: "mixed metadata log entries", old: metadataLog, new: mixedMetadataLog, fast: true},
		{name: "invalid metadata log literal", old: `"metadata-log":[{"metadata-file":"s3://bucket/metadata/v1.json","timestamp-ms":0}]`, new: `"metadata-log":nullx`},
		{name: "unknown snapshot log field", old: `"snapshot-log":[{`, new: `"snapshot-log":[{"unknown":"value",`, fast: true},
		{name: "missing metadata log timestamp", old: `"metadata-log":[{"metadata-file":"s3://bucket/metadata/v1.json","timestamp-ms":0}]`, new: `"metadata-log":[{"metadata-file":"s3://bucket/metadata/v1.json"}]`},
		{name: "duplicate metadata log", old: `"metadata-log":`, new: `"metadata-log":[],"metadata-log":`},
		{name: "invalid utf8", old: `"append"`, new: "\"ap\xffpend\""},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := bytes.Clone(fixture)
			if test.old != "" {
				if !bytes.Contains(input, []byte(test.old)) {
					t.Fatalf("fixture lacks %q", test.old)
				}
				input = bytes.Replace(input, []byte(test.old), []byte(test.new), 1)
			}
			_, fast := parseEagerMetadataV2(input)
			if fast != test.fast {
				t.Fatalf("fast path = %v, want %v", fast, test.fast)
			}
			want, wantErr := parseMetadataBytes(input)
			got, gotErr := ParseMetadataBytes(input)
			if wantErr != nil || gotErr != nil {
				if wantErr == nil || gotErr == nil || wantErr.Error() != gotErr.Error() {
					t.Fatalf("got error %v, expected %v", gotErr, wantErr)
				}

				return
			}
			clear(input)
			checkEagerMetadataEqual(t, got, want)
		})
	}
}

func TestEagerMetadataV2RejectsMissingManifestSource(t *testing.T) {
	fixture := benchmarkMetadataJSON(1, 1, 64, 16, 0)
	manifestList := []byte(`"manifest-list":"s3://bucket/manifests/1.avro",`)
	if !bytes.Contains(fixture, manifestList) {
		t.Fatal("fixture lacks the first snapshot's manifest list")
	}
	if _, fast := parseEagerMetadataV2(fixture); !fast {
		t.Fatal("valid history did not take the fast path")
	}
	for _, tc := range []struct {
		name        string
		replacement string
	}{
		{name: "missing"},
		{name: "empty", replacement: `"manifest-list":"",`},
		{name: "null", replacement: `"manifest-list":null,`},
		{name: "null manifests", replacement: `"manifests":null,`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Snapshot 1 is historical; only the last snapshot is referenced.
			input := replaceSnapshotJSON(fixture, manifestList, []byte(tc.replacement))
			if len(input) < 4096 || bytes.Equal(input, fixture) {
				t.Fatal("expected a modified history above the fast-path size threshold")
			}
			if _, fast := parseEagerMetadataV2(input); fast {
				t.Fatal("fast path accepted a snapshot without a manifest source")
			}
			_, err := ParseMetadataBytes(input)
			if !errors.Is(err, ErrInvalidMetadata) || !strings.Contains(err.Error(), "snapshot 1 requires manifest-list or manifests") {
				t.Fatalf("got error %v, want invalid metadata for snapshot 1", err)
			}
			_, wantErr := parseMetadataBytes(input)
			if wantErr == nil || err.Error() != wantErr.Error() {
				t.Fatalf("got error %v, expected %v from general decoder", err, wantErr)
			}
		})
	}
}

func TestEagerMetadataV2FullyPopulatedSnapshotFastPath(t *testing.T) {
	fixture := benchmarkMetadataJSON(1, 1, 1, 0, 0)
	start := bytes.Index(fixture, []byte(`"snapshots":[{`))
	if start < 0 {
		t.Fatal("fixture has no snapshot history")
	}
	fixture = replaceSnapshotJSON(fixture, []byte(`"snapshot-id":1,`),
		[]byte(`"parent-snapshot-id":0,"schema-id":0,"snapshot-id":1,`))
	input := append([]byte(`{"future-annotation":"`), bytes.Repeat([]byte{'x'}, 4096)...)
	input = append(input, '"', ',')
	input = append(input, fixture[1:]...)

	got, fast := parseEagerMetadataV2(input)
	if !fast {
		t.Fatal("fully populated v2 snapshot did not take the fast path")
	}
	if len(got.SnapshotList) != 1 {
		t.Fatalf("got %d snapshots, want 1", len(got.SnapshotList))
	}
	snapshot := got.SnapshotList[0]
	if snapshot.SnapshotID != 1 || snapshot.TimestampMs != 60_000 ||
		snapshot.SequenceNumber != 1 || snapshot.ManifestList == "" ||
		snapshot.ParentSnapshotID == nil || *snapshot.ParentSnapshotID != 0 ||
		snapshot.SchemaID == nil || *snapshot.SchemaID != 0 ||
		snapshot.Summary == nil || snapshot.Summary.Operation != OpAppend {
		t.Fatalf("fast path did not retain the complete snapshot: %+v", snapshot)
	}
}

func checkEagerMetadataEqual(t *testing.T, got, want Metadata) {
	t.Helper()
	if !got.Equals(want) {
		t.Fatal("parsed metadata differs from general decoder")
	}
	gotJSON, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	wantJSON, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatal("serialized metadata differs from general decoder")
	}
}

func FuzzEagerMetadataV2Parity(f *testing.F) {
	base := benchmarkMetadataJSON(1, 1, 1, 0, 0)
	f.Add(metadataEagerFuzzSeed(base))
	withEscapedKey := replaceSnapshotJSON(base, []byte(`"snapshot-id":1,`), []byte(`"snapshot\u002did":1,`))
	f.Add(metadataEagerFuzzSeed(withEscapedKey))
	withNullParent := replaceSnapshotJSON(base, []byte(`"snapshot-id":1,`),
		[]byte(`"parent-snapshot-id":null,"snapshot-id":1,`))
	f.Add(metadataEagerFuzzSeed(withNullParent))
	withNestedField := replaceSnapshotJSON(base, []byte(`"timestamp-ms":60000`),
		[]byte(`"timestamp-ms":60000,"future":{"nested":[null,{"flag":true}]}`))
	f.Add(metadataEagerFuzzSeed(withNestedField))
	withNonStringSummary := replaceSnapshotJSON(base, []byte(`"summary":{"operation":"append"}`),
		[]byte(`"summary":{"operation":"append","metric":42}`))
	f.Add(metadataEagerFuzzSeed(withNonStringSummary))
	f.Fuzz(func(t *testing.T, input []byte) {
		want, wantErr := parseMetadataBytes(input)
		got, gotErr := ParseMetadataBytes(input)
		if wantErr != nil || gotErr != nil {
			if wantErr == nil || gotErr == nil || wantErr.Error() != gotErr.Error() {
				t.Fatalf("got error %v, expected %v", gotErr, wantErr)
			}

			return
		}
		checkEagerMetadataEqual(t, got, want)
	})
}

func metadataEagerFuzzSeed(data []byte) []byte {
	const minSeedSize = 4097
	prefix := []byte(`{"future-annotation":"`)
	const suffix = `",`
	padding := max(0, minSeedSize-len(prefix)-len(suffix)-(len(data)-1))
	seed := make([]byte, 0, len(prefix)+padding+len(suffix)+len(data)-1)
	seed = append(seed, prefix...)
	seed = append(seed, bytes.Repeat([]byte{'x'}, padding)...)
	seed = append(seed, suffix...)
	seed = append(seed, data[1:]...)

	return seed
}

func replaceSnapshotJSON(data, old, new []byte) []byte {
	start := bytes.Index(data, []byte(`"snapshots":[{`))
	if start < 0 {
		return data
	}

	return append(bytes.Clone(data[:start]), bytes.Replace(data[start:], old, new, 1)...)
}

func TestReplaceSnapshotJSONDoesNotMutateInput(t *testing.T) {
	base := benchmarkMetadataJSON(1, 1, 1, 0, 0)
	data := make([]byte, len(base), len(base)+128)
	copy(data, base)
	original := bytes.Clone(data)
	replaced := replaceSnapshotJSON(data, []byte(`"snapshot-id":1,`), []byte(`"snapshot-id":2,`))
	if !bytes.Equal(data, original) {
		t.Fatal("replacing snapshot JSON modified its input")
	}
	if bytes.Equal(replaced, original) {
		t.Fatal("snapshot JSON was not replaced")
	}
}

func TestEagerMetadataV2LargeDocumentOwnership(t *testing.T) {
	fixture := benchmarkMetadataJSON(1, 1, 64, 16, 0)
	input := append([]byte(`{"future-annotation":"`), bytes.Repeat([]byte{'x'}, 1<<20)...)
	input = append(input, '"', ',')
	input = append(input, fixture[1:]...)

	want, err := parseMetadataBytes(input)
	if err != nil {
		t.Fatal(err)
	}
	got, fast := parseEagerMetadataV2(input)
	if !fast {
		t.Fatal("large metadata did not take the fast path")
	}
	clear(input)
	checkEagerMetadataEqual(t, got, want)
}

func TestEagerMetadataV2HistoryDepth(t *testing.T) {
	fixture := benchmarkMetadataJSON(1, 1, 64, 16, 0)
	for _, field := range []string{"snapshots", "snapshot-log", "metadata-log"} {
		t.Run(field, func(t *testing.T) {
			entryStart := []byte(`"` + field + `":[{`)
			for _, depth := range []int{9997, 9998} {
				annotated := append(bytes.Clone(entryStart), `"annotation":`...)
				annotated = append(annotated, bytes.Repeat([]byte{'['}, depth)...)
				annotated = append(annotated, '0')
				annotated = append(annotated, bytes.Repeat([]byte{']'}, depth)...)
				annotated = append(annotated, ',')
				input := bytes.Replace(fixture, entryStart, annotated, 1)
				if bytes.Equal(input, fixture) {
					t.Fatal("missing history entry")
				}
				got, err := ParseMetadataBytes(input)
				if depth == 9998 {
					if _, ok := errors.AsType[*json.SyntaxError](err); !ok {
						t.Fatalf("got %v, want a JSON syntax error at excess depth", err)
					}

					continue
				}
				if err != nil {
					t.Fatalf("could not parse metadata at the depth limit: %v", err)
				}
				want, err := parseMetadataBytes(input)
				if err != nil {
					t.Fatal(err)
				}
				checkEagerMetadataEqual(t, got, want)
			}
		})
	}
}

func TestEagerMetadataV2LargeSnapshotFallback(t *testing.T) {
	fixture := benchmarkMetadataJSON(1, 1, 64, 16, 14)
	start := []byte(`"snapshots":[{`)
	annotated := append(bytes.Clone(start), `"annotation":"`...)
	annotated = append(annotated, bytes.Repeat([]byte{'x'}, 1<<20)...)
	annotated = append(annotated, '"', ',')
	input := bytes.Replace(fixture, start, annotated, 1)
	want, err := parseMetadataBytes(input)
	if err != nil {
		t.Fatal(err)
	}
	got, fast := parseEagerMetadataV2(input)
	if !fast {
		t.Fatal("one unusual snapshot prevented fast decoding of the history")
	}
	clear(input)
	checkEagerMetadataEqual(t, got, want)
}

func TestMetadataJSONCursorIntegerBoundaries(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  int64
		ok    bool
	}{
		{input: "0", want: 0, ok: true},
		{input: "-0", want: 0, ok: true},
		{input: "1", want: 1, ok: true},
		{input: " \t -42", want: -42, ok: true},
		{input: "9223372036854775807", want: 9223372036854775807, ok: true},
		{input: "-9223372036854775808", want: -9223372036854775808, ok: true},
		{input: "9223372036854775808"},
		{input: "-9223372036854775809"},
		{input: "18446744073709551616"},
		{input: "01"},
		{input: "-01"},
		{input: ""},
	} {
		cursor := metadataJSONCursor{data: []byte(tc.input)}
		got, ok := cursor.integer()
		if ok != tc.ok || (ok && got != tc.want) {
			t.Errorf("integer(%q) = (%d, %v), want (%d, %v)", tc.input, got, ok, tc.want, tc.ok)
		}
	}
}

func TestPlainMetadataStringChecksEachByteLane(t *testing.T) {
	for length := range 65 {
		plain := bytes.Repeat([]byte{'a'}, length)
		if !plainMetadataString(plain) {
			t.Fatalf("plain ASCII of length %d rejected", length)
		}
		for offset := range plain {
			for _, invalid := range []byte{'\\', 0, 0x1f} {
				mutated := bytes.Clone(plain)
				mutated[offset] = invalid
				if plainMetadataString(mutated) {
					t.Fatalf("string scanner accepted %x at offset %d of length %d",
						invalid, offset, length)
				}
			}
		}
	}
}
