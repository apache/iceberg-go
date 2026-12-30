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
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/avro/atype"
	"github.com/twmb/avro/ocf"
)

func testSchemaAndSpecForCache(t testing.TB) (*Schema, PartitionSpec, map[int]any, map[int]any) {
	t.Helper()
	decType, err := DecimalTypeOf(10, 2)
	require.NoError(t, err)
	fixedType, err := FixedTypeOf(4)
	require.NoError(t, err)

	schema := NewSchema(0,
		NestedField{ID: 1, Name: "d", Type: PrimitiveTypes.Date, Required: false},
		NestedField{ID: 2, Name: "ts", Type: PrimitiveTypes.Timestamp, Required: false},
		NestedField{ID: 3, Name: "dec", Type: decType, Required: false},
		NestedField{ID: 4, Name: "fx", Type: fixedType, Required: false},
		NestedField{ID: 5, Name: "id", Type: PrimitiveTypes.UUID, Required: false},
	)
	spec := NewPartitionSpec(
		PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "d_day", Transform: DayTransform{}},
		PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "ts_id", Transform: IdentityTransform{}},
		PartitionField{SourceIDs: []int{3}, FieldID: 1002, Name: "dec_id", Transform: IdentityTransform{}},
		PartitionField{SourceIDs: []int{4}, FieldID: 1003, Name: "fx_id", Transform: IdentityTransform{}},
		PartitionField{SourceIDs: []int{5}, FieldID: 1004, Name: "id_id", Transform: IdentityTransform{}},
	)
	u, err := uuid.Parse("12345678-1234-5678-1234-567812345678")
	require.NoError(t, err)
	writeVals := map[int]any{
		1000: Date(19500),
		1001: Timestamp(1_700_000_000_000_000),
		1002: Decimal{Val: decimal128.FromI64(12345), Scale: 2},
		1003: []byte{1, 2, 3, 4},
		1004: u[:],
	}
	wantVals := map[int]any{
		1000: Date(19500),
		1001: Timestamp(1_700_000_000_000_000),
		1002: DecimalLiteral{Val: decimal128.FromI64(12345), Scale: 2},
		1003: []byte{1, 2, 3, 4},
		1004: u,
	}

	return schema, spec, writeVals, wantVals
}

func writeTestManifestBytes(t testing.TB, version int, schema *Schema, spec PartitionSpec, partVals map[int]any) ([]byte, ManifestFile) {
	t.Helper()
	var buf bytes.Buffer
	w, err := NewManifestWriter(version, &buf, spec, schema, 42)
	require.NoError(t, err)

	b, err := NewDataFileBuilder(spec, EntryContentData, fmt.Sprintf("s3://bucket/data-v%d.parquet", version), ParquetFile, partVals, nil, nil, 10, 1024)
	require.NoError(t, err)
	require.NoError(t, w.Add(NewManifestEntry(EntryStatusADDED, nil, nil, nil, b.Build())))
	require.NoError(t, w.Close())

	mf, err := w.ToManifestFile("s3://bucket/m.avro", int64(buf.Len()))
	require.NoError(t, err)

	return buf.Bytes(), mf
}

func readFirstPartition(mf ManifestFile, raw []byte, proj *ManifestEntryProjection) (map[int]any, error) {
	r, err := newManifestReader(mf, bytes.NewReader(raw), proj)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	entry, err := r.ReadEntry()
	if err != nil {
		return nil, err
	}

	return entry.DataFile().Partition(), nil
}

func TestManifestWriterSchemaCacheConsistency(t *testing.T) {
	schema, spec, writeVals, wantVals := testSchemaAndSpecForCache(t)

	for _, version := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			dataFileSchemaCache.Purge()

			partSchema, err := partitionTypeToAvroSchema(spec.PartitionType(schema))
			require.NoError(t, err)
			wantSchema, err := internal.NewManifestEntrySchema(partSchema, version)
			require.NoError(t, err)

			first, mf1 := writeTestManifestBytes(t, version, schema, spec, writeVals)
			second, mf2 := writeTestManifestBytes(t, version, schema, spec, writeVals)
			require.Equal(t, 1, dataFileSchemaCache.Len())

			for _, raw := range [][]byte{first, second} {
				rd, err := ocf.NewReader(bytes.NewReader(raw))
				require.NoError(t, err)
				require.Equal(t, wantSchema.String(), rd.Schema().String())
				require.NoError(t, rd.Close())
			}

			p1, err := readFirstPartition(mf1, first, nil)
			require.NoError(t, err)
			p2, err := readFirstPartition(mf2, second, nil)
			require.NoError(t, err)
			require.Equal(t, wantVals, p1)
			require.Equal(t, p1, p2)
		})
	}
}

func TestManifestReaderFieldMapCacheConsistency(t *testing.T) {
	schema, spec, writeVals, wantVals := testSchemaAndSpecForCache(t)
	raw, mf := writeTestManifestBytes(t, 2, schema, spec, writeVals)
	manifestFieldMapCache.Purge()

	proj := &ManifestEntryProjection{IncludePruningStats: true}
	for _, p := range []*ManifestEntryProjection{nil, nil, proj, proj} {
		got, err := readFirstPartition(mf, raw, p)
		require.NoError(t, err)
		require.Equal(t, wantVals, got)
	}

	const workers = 8
	errs := make([]error, workers)
	parts := make([]map[int]any, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			for range 10 {
				if _, err := readFirstPartition(mf, raw, nil); err != nil {
					errs[i] = err

					return
				}
				got, err := readFirstPartition(mf, raw, proj)
				if err != nil {
					errs[i] = err

					return
				}
				parts[i] = got
			}
		})
	}
	wg.Wait()
	for i := range workers {
		require.NoError(t, errs[i])
		require.Equal(t, wantVals, parts[i])
	}
}

func TestManifestFieldMapCacheIsolationAndResize(t *testing.T) {
	t.Cleanup(func() {
		require.NoError(t, SetSchemaCacheSize(defaultSchemaCacheSize))
	})
	manifestFieldMapCache.Purge()

	intSchema := NewSchema(0, NestedField{ID: 1, Name: "p", Type: PrimitiveTypes.Int32, Required: false})
	intSpec := NewPartitionSpec(PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "p", Transform: IdentityTransform{}})
	partSchema, err := partitionTypeToAvroSchema(intSpec.PartitionType(intSchema))
	require.NoError(t, err)
	plainIntAvro, err := internal.NewManifestEntrySchema(partSchema, 2)
	require.NoError(t, err)

	daySpec := []byte(`[{"source-id":1,"field-id":1000,"name":"p","transform":"day"}]`)
	idSpec := []byte(`[{"source-id":1,"field-id":1000,"name":"p","transform":"identity"}]`)
	badSpec := []byte(`{not-json`)

	require.Equal(t, atype.Date, manifestReaderFieldMaps(plainIntAvro, daySpec).idToType[1000])
	require.Empty(t, manifestReaderFieldMaps(plainIntAvro, idSpec).idToType[1000])
	require.Empty(t, manifestReaderFieldMaps(plainIntAvro, nil).idToType[1000])
	require.Empty(t, manifestReaderFieldMaps(plainIntAvro, badSpec).idToType[1000])
	require.Equal(t, atype.Date, manifestReaderFieldMaps(plainIntAvro, daySpec).idToType[1000])
	require.Equal(t, 4, manifestFieldMapCache.Len())

	require.NoError(t, SetSchemaCacheSize(2))
	require.LessOrEqual(t, manifestFieldMapCache.Len(), 2)
}

func BenchmarkNewManifestWriter(b *testing.B) {
	schema, spec, writeVals, _ := testSchemaAndSpecForCache(b)
	dfBuilder, err := NewDataFileBuilder(spec, EntryContentData, "s3://bucket/data.parquet", ParquetFile, writeVals, nil, nil, 10, 1024)
	if err != nil {
		b.Fatal(err)
	}
	entry := NewManifestEntry(EntryStatusADDED, nil, nil, nil, dfBuilder.Build())

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w, err := NewManifestWriter(2, io.Discard, spec, schema, 42)
		if err != nil {
			b.Fatal(err)
		}
		if err := w.Add(entry); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadManifestEntries(b *testing.B) {
	schema, spec, writeVals, _ := testSchemaAndSpecForCache(b)
	raw, mf := writeTestManifestBytes(b, 2, schema, spec, writeVals)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r, err := NewManifestReader(mf, bytes.NewReader(raw))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := r.ReadEntry(); err != nil {
			b.Fatal(err)
		}
		if err := r.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
