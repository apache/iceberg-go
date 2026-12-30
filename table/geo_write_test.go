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
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/internal/uuid"
	"github.com/apache/iceberg-go/io"
	tblutils "github.com/apache/iceberg-go/table/internal"
	"github.com/geoarrow/geoarrow-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twpayne/go-geom/encoding/wkb"
	"github.com/twpayne/go-geom/encoding/wkt"
)

const (
	geoTestIDFieldID   = 1
	geoTestGeomFieldID = 2
	geoTestGeogFieldID = 3
)

// wktToWKB converts Well-Known Text into little-endian (NDR) Well-Known Binary,
// the on-disk encoding iceberg-go writes for geometry/geography columns.
func wktToWKB(t *testing.T, s string) geoarrow.WKBBytes {
	t.Helper()

	g, err := wkt.Unmarshal(s)
	require.NoError(t, err)
	b, err := wkb.Marshal(g, wkb.NDR)
	require.NoError(t, err)

	return geoarrow.WKBBytes(b)
}

// newGeoTestWriter builds an unpartitioned v3 table with an id/geom/geog schema
// and returns a data file writer over it. props feed the metrics-mode
// configuration (e.g. write.metadata.metrics.column.geom=none) so tests can
// exercise the stats-plan dispatch that decides whether geo bounds are recorded.
//
// The geo columns are all top-level; nested geo columns are still unhandled in
// the writer (see the TODO(#2158) in parquet_files.go), so nothing here covers
// them.
func newGeoTestWriter(t *testing.T, dir string, props iceberg.Properties) (*defaultDataFileWriter, *iceberg.Schema, *arrow.Schema) {
	t.Helper()

	geogType, err := iceberg.GeographyTypeOf("OGC:CRS84", "spherical")
	require.NoError(t, err)

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: geoTestIDFieldID, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: false},
		iceberg.NestedField{ID: geoTestGeomFieldID, Name: "geom", Type: iceberg.GeometryType{}, Required: false},
		iceberg.NestedField{ID: geoTestGeogFieldID, Name: "geog", Type: geogType, Required: false},
	)

	// Geometry/geography are v3 types.
	mb, err := NewMetadataBuilder(3)
	require.NoError(t, err)
	require.NoError(t, mb.AddSchema(schema))
	require.NoError(t, mb.SetCurrentSchemaID(0))
	unpartitioned := *iceberg.UnpartitionedSpec
	require.NoError(t, mb.AddPartitionSpec(&unpartitioned, true))
	require.NoError(t, mb.SetDefaultSpecID(0))
	// The stats plan is computed from the table properties on the builder (see
	// defaultDataFileWriter.writeFile), so metrics-mode config must live here.
	if len(props) > 0 {
		require.NoError(t, mb.SetProperties(props))
	}

	arrowSchema, err := SchemaToArrowSchema(schema, nil, true, false)
	require.NoError(t, err)

	writer, err := newDataFileWriter(dir, &io.LocalFS{}, mb, props)
	require.NoError(t, err)

	return writer, schema, arrowSchema
}

// TestWriteGeometryColumnPopulatesBounds writes a geometry and a geography
// column end-to-end through the data file writer and checks the manifest-level
// geo bounds that iceberg-go computes from the WKB values. arrow-go's Parquet
// writer emits native GeoStatistics for GEOMETRY chunks (used for row-group
// pruning), but those live in the Parquet footer; the manifest bounds are still
// derived by iceberg-go (see geoBoundsAccumulator) and threaded into the
// DataFile exactly as the manifest carries them. Geometry gets a planar XY bounding box;
// geography stays unbounded because a planar box over geodesic edges is unsafe.
//
// This is the public-path counterpart to internal.TestWriteDataFileGeoBounds:
// that test feeds hand-built StatsCols straight to WriteDataFile, whereas this
// one drives the full table writer (newDataFileWriter/writeFile/WriteTask over a
// MetadataBuilder), so it also covers geo stats-collector setup in the path a
// caller actually uses.
func TestWriteGeometryColumnPopulatesBounds(t *testing.T) {
	t.Parallel()

	writer, schema, arrowSchema := newGeoTestWriter(t, t.TempDir(), iceberg.Properties{})

	// Two geometry points spanning X in [0, 30] and Y in [-5, 10].
	geomLo := wktToWKB(t, "POINT (0 -5)")
	geomHi := wktToWKB(t, "POINT (30 10)")
	geog := wktToWKB(t, "POINT (12 4)")

	// The records below feed geoarrow's JSON parser the lowercase-hex WKB from
	// WKBBytes.String() and rely on it round-tripping back into WKB; if that ever
	// stopped, the accumulator would see no values and the geometry bound
	// assertions below would fail confusingly. parquet_files_test.go leans on the
	// same .String() hex pattern.
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(`[
		{"id": 1, "geom": "`+geomLo.String()+`", "geog": "`+geog.String()+`"},
		{"id": 2, "geom": "`+geomHi.String()+`", "geog": null}
	]`))
	require.NoError(t, err)

	df, err := writer.writeFile(t.Context(), nil, WriteTask{
		UUID:      uuid.New(),
		ID:        0,
		FileCount: 1,
		Schema:    schema,
		Batches:   []arrow.RecordBatch{rec},
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, df.Count())

	// Geometry column carries a planar XY bounding box in the manifest bounds.
	lower := df.LowerBoundValues()
	upper := df.UpperBoundValues()
	require.Contains(t, lower, geoTestGeomFieldID, "geometry column must record a lower bound")
	require.Contains(t, upper, geoTestGeomFieldID, "geometry column must record an upper bound")

	minX, minY, maxX, maxY, ok := tblutils.GeoBoundsXY(lower[geoTestGeomFieldID], upper[geoTestGeomFieldID])
	require.True(t, ok, "geometry bounds must decode to a planar XY box")
	assert.Equal(t, 0.0, minX)
	assert.Equal(t, -5.0, minY)
	assert.Equal(t, 30.0, maxX)
	assert.Equal(t, 10.0, maxY)

	// The non-geo id column still gets ordinary min/max bounds. The geo-type guard
	// in DataFileStatsFromMeta suppresses generic Parquet stats for geo columns;
	// pinning id here catches a regression that over-suppresses an adjacent
	// non-geo column.
	require.Contains(t, lower, geoTestIDFieldID, "non-geo id column must still record a lower bound")
	require.Contains(t, upper, geoTestIDFieldID, "non-geo id column must still record an upper bound")

	// Geography does not record bounds in the current implementation: the V3 spec
	// permits geography bounds (with the xmin > xmax antimeridian-wrapping
	// convention), but iceberg-go leaves them unbounded as a deliberate
	// conservative choice until geodesic/antimeridian-aware computation lands (see
	// geoBoundsAccumulator). This assertion should flip when that computation is
	// added.
	//
	// Note for whoever adds it: geography needs its own decode, not a reuse of
	// GeoBoundsXY. That helper rejects xmin > xmax as inverted (correct for planar
	// geometry), which would silently drop the valid antimeridian-crossing bounds
	// Java/PyIceberg emit for geography.
	assert.NotContains(t, lower, geoTestGeogFieldID, "geography column does not record bounds in the current implementation")
	assert.NotContains(t, upper, geoTestGeogFieldID, "geography column does not record bounds in the current implementation")
}

// TestWriteGeometryColumnAllNull writes a geometry column whose values are all
// null and asserts the field drops out of the manifest bounds map through the
// full write path. With no WKB values to accumulate, geoBoundsAccumulator has
// nothing to encode, so no bound must be emitted.
func TestWriteGeometryColumnAllNull(t *testing.T) {
	t.Parallel()

	writer, schema, arrowSchema := newGeoTestWriter(t, t.TempDir(), iceberg.Properties{})

	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(`[
		{"id": 1, "geom": null, "geog": null},
		{"id": 2, "geom": null, "geog": null}
	]`))
	require.NoError(t, err)

	df, err := writer.writeFile(t.Context(), nil, WriteTask{
		UUID:      uuid.New(),
		ID:        0,
		FileCount: 1,
		Schema:    schema,
		Batches:   []arrow.RecordBatch{rec},
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, df.Count())

	lower := df.LowerBoundValues()
	upper := df.UpperBoundValues()
	// This asserts absence, which also holds if the accumulator were never wired
	// up at all (e.g. collectGeoColumns stopped registering geo columns).
	// TestWriteGeometryColumnPopulatesBounds is the positive guard against that
	// bypass; this test pins the all-null case on top of it.
	assert.NotContains(t, lower, geoTestGeomFieldID, "all-null geometry column must not record a lower bound")
	assert.NotContains(t, upper, geoTestGeomFieldID, "all-null geometry column must not record an upper bound")

	// The non-geo id column is unaffected by the geometry column being all null.
	require.Contains(t, lower, geoTestIDFieldID, "non-geo id column must still record a lower bound")
	require.Contains(t, upper, geoTestIDFieldID, "non-geo id column must still record an upper bound")
}

// TestWriteGeometryColumnMetricsNone sets write.metadata.metrics.column.geom=none
// and asserts computeStatsPlan actually suppresses the geometry bounds. This
// exercises the stats-plan dispatch (arrowStatsCollector -> applyGeoBounds) that
// internal.TestWriteDataFileGeoBounds cannot reach, since that test feeds
// hand-built StatsCols straight to WriteDataFile. The adjacent non-geo id column
// keeps its ordinary bounds so the suppression is scoped to the geometry column.
func TestWriteGeometryColumnMetricsNone(t *testing.T) {
	t.Parallel()

	props := iceberg.Properties{
		MetricsModeColumnConfPrefix + ".geom": string(tblutils.MetricModeNone),
	}
	writer, schema, arrowSchema := newGeoTestWriter(t, t.TempDir(), props)

	geomLo := wktToWKB(t, "POINT (0 -5)")
	geomHi := wktToWKB(t, "POINT (30 10)")

	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(`[
		{"id": 1, "geom": "`+geomLo.String()+`", "geog": null},
		{"id": 2, "geom": "`+geomHi.String()+`", "geog": null}
	]`))
	require.NoError(t, err)

	df, err := writer.writeFile(t.Context(), nil, WriteTask{
		UUID:      uuid.New(),
		ID:        0,
		FileCount: 1,
		Schema:    schema,
		Batches:   []arrow.RecordBatch{rec},
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, df.Count())

	lower := df.LowerBoundValues()
	upper := df.UpperBoundValues()
	assert.NotContains(t, lower, geoTestGeomFieldID, "geometry column bounds must be suppressed under metrics mode none")
	assert.NotContains(t, upper, geoTestGeomFieldID, "geometry column bounds must be suppressed under metrics mode none")

	// Suppression is scoped to the geom column: id still gets ordinary bounds.
	require.Contains(t, lower, geoTestIDFieldID, "non-geo id column must keep bounds when only geom is set to none")
	require.Contains(t, upper, geoTestIDFieldID, "non-geo id column must keep bounds when only geom is set to none")
}

// TestWriteGeometryColumnCheckedAllocator runs the geometry write path on a
// checked allocator and asserts zero residual once the writer is done. The
// geo-bounds accumulator works on plain Go fields and returns []byte, so the
// checked allocator cannot see it; what this pins is that the Arrow write
// pipeline (ToRequestedSchema, the pqarrow writer) releases every buffer it
// allocates on the geo write path.
func TestWriteGeometryColumnCheckedAllocator(t *testing.T) {
	t.Parallel()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(t.Context(), mem)

	writer, schema, arrowSchema := newGeoTestWriter(t, t.TempDir(), iceberg.Properties{})

	geomLo := wktToWKB(t, "POINT (0 -5)")
	geomHi := wktToWKB(t, "POINT (30 10)")
	geog := wktToWKB(t, "POINT (12 4)")

	rec, _, err := array.RecordFromJSON(mem, arrowSchema, strings.NewReader(`[
		{"id": 1, "geom": "`+geomLo.String()+`", "geog": "`+geog.String()+`"},
		{"id": 2, "geom": "`+geomHi.String()+`", "geog": null}
	]`))
	require.NoError(t, err)

	df, err := writer.writeFile(ctx, nil, WriteTask{
		UUID:      uuid.New(),
		ID:        0,
		FileCount: 1,
		Schema:    schema,
		Batches:   []arrow.RecordBatch{rec},
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, df.Count())
	require.Contains(t, df.LowerBoundValues(), geoTestGeomFieldID, "geometry column must record a lower bound")
	require.Contains(t, df.UpperBoundValues(), geoTestGeomFieldID, "geometry column must record an upper bound")
}

// TestWriteGeoColumnMultiRowGroupStats writes geo columns across several row
// groups and batches. Parquet GEOMETRY/GEOGRAPHY column chunks omit the
// standard Statistics block (min, max, null count), so DataFileStatsFromMeta
// invalidates the column in the first row group; value counts and column sizes
// (which live outside that block) must still sum over every row group, and the
// null count (tallied from the Arrow data) must sum over every batch. A value
// count from row group 0 only, paired with the whole-file null count, would make
// the file look all-null and let NotNull/IsNull evaluators drop live rows.
func TestWriteGeoColumnMultiRowGroupStats(t *testing.T) {
	t.Parallel()

	writer, schema, arrowSchema := newGeoTestWriter(t, t.TempDir(), iceberg.Properties{
		tblutils.ParquetRowGroupLimitKey: "2",
	})

	pt := wktToWKB(t, "POINT (1 2)").String()
	// Nulls fill row group 0 only. The second batch has none, so a null tally
	// that overwrote rather than summed across batches would record 0.
	first, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(`[
		{"id": 1, "geom": null, "geog": null},
		{"id": 2, "geom": null, "geog": null},
		{"id": 3, "geom": "`+pt+`", "geog": "`+pt+`"}
	]`))
	require.NoError(t, err)
	defer first.Release()
	second, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(`[
		{"id": 4, "geom": "`+pt+`", "geog": "`+pt+`"},
		{"id": 5, "geom": "`+pt+`", "geog": "`+pt+`"},
		{"id": 6, "geom": "`+pt+`", "geog": "`+pt+`"}
	]`))
	require.NoError(t, err)
	defer second.Release()

	df, err := writer.writeFile(t.Context(), nil, WriteTask{
		UUID:      uuid.New(),
		ID:        0,
		FileCount: 1,
		Schema:    schema,
		Batches:   []arrow.RecordBatch{first, second},
	})
	require.NoError(t, err)
	require.EqualValues(t, 6, df.Count())
	require.Len(t, df.SplitOffsets(), 3, "row group limit of 2 must produce 3 row groups")

	for _, tt := range []struct {
		name    string
		fieldID int
	}{
		{"geom", geoTestGeomFieldID},
		{"geog", geoTestGeogFieldID},
	} {
		require.Contains(t, df.ValueCounts(), tt.fieldID)
		assert.EqualValues(t, 6, df.ValueCounts()[tt.fieldID], "value count must cover every row group")
		require.Contains(t, df.NullValueCounts(), tt.fieldID)
		assert.EqualValues(t, 2, df.NullValueCounts()[tt.fieldID], "null count must cover every batch")

		// Recompute the column's compressed size directly from the row groups
		// on disk, independently of DataFileStatsFromMeta, and require an exact
		// match. A regression that only summed row group 0 would still produce
		// a non-zero, Contains-passing size, so the independent total is the
		// only thing that actually pins the multi-row-group sum.
		require.Contains(t, df.ColumnSizes(), tt.fieldID)
		wantSize := sumColumnChunkCompressedSize(t, df.FilePath(), tt.name)
		assert.Greater(t, wantSize, int64(0), "sanity: the column must occupy some space across 3 row groups")
		assert.EqualValues(t, wantSize, df.ColumnSizes()[tt.fieldID], "column size must sum TotalCompressedSize over every row group")
	}

	for _, name := range []string{"geom", "geog"} {
		notNull, err := newInclusiveMetricsEvaluator(schema, iceberg.NotNull(iceberg.Reference(name)), true, true)
		require.NoError(t, err)
		mightMatch, err := notNull(df)
		require.NoError(t, err)
		assert.True(t, mightMatch, "NotNull(%s) must not prune a file with non-null rows", name)

		isNull, err := newStrictMetricsEvaluator(schema, iceberg.IsNull(iceberg.Reference(name)), true, true)
		require.NoError(t, err)
		mustMatch, err := isNull(df)
		require.NoError(t, err)
		assert.False(t, mustMatch, "IsNull(%s) must not match every row of a file with non-null rows", name)
	}
}

// sumColumnChunkCompressedSize opens the Parquet file at path and sums
// TotalCompressedSize for colName's column chunk across every row group, the
// same quantity DataFileStatsFromMeta accumulates into DataFile.ColumnSizes.
// Computing it independently here, straight from the file's row groups,
// catches a regression that only tallies row group 0.
func sumColumnChunkCompressedSize(t *testing.T, path, colName string) int64 {
	t.Helper()

	f, err := (io.LocalFS{}).Open(t.Context(), path)
	require.NoError(t, err)
	defer f.Close()

	rdr, err := file.NewParquetReader(f)
	require.NoError(t, err)
	defer rdr.Close()

	meta := rdr.MetaData()
	pos := meta.Schema.ColumnIndexByName(colName)
	require.GreaterOrEqual(t, pos, 0, "column %q not found in Parquet schema", colName)

	var total int64
	for rg := range meta.NumRowGroups() {
		colChunk, err := meta.RowGroup(rg).ColumnChunk(pos)
		require.NoError(t, err)
		total += colChunk.TotalCompressedSize()
	}

	return total
}

// TestRowGroupPruningBBoxIntersects writes a geometry/geography file with one
// row per row group and checks that BBoxIntersects prunes row groups from the
// GEOMETRY chunk's Parquet GeospatialStatistics. Geography has no bbox
// statistics yet, so its row groups are never pruned.
func TestRowGroupPruningBBoxIntersects(t *testing.T) {
	t.Parallel()

	writer, schema, arrowSchema := newGeoTestWriter(t, t.TempDir(),
		iceberg.Properties{"write.parquet.row-group-limit": "1"})

	west := wktToWKB(t, "POINT (-100 40)")
	east := wktToWKB(t, "POINT (50 -20)")
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, arrowSchema, strings.NewReader(`[
		{"id": 1, "geom": "`+west.String()+`", "geog": "`+west.String()+`"},
		{"id": 2, "geom": "`+east.String()+`", "geog": "`+east.String()+`"},
		{"id": 3, "geom": null, "geog": null}
	]`))
	require.NoError(t, err)

	df, err := writer.writeFile(t.Context(), nil, WriteTask{
		UUID: uuid.New(), Schema: schema, FileCount: 1, Batches: []arrow.RecordBatch{rec},
	})
	require.NoError(t, err)

	rdr, err := file.OpenParquetFile(df.FilePath(), false)
	require.NoError(t, err)
	defer rdr.Close()
	meta := rdr.MetaData()
	require.Equal(t, 3, meta.NumRowGroups(), "row-group-limit=1 must yield one group per row")

	keep := func(col string, bbox iceberg.BoundingBox, rg int) bool {
		t.Helper()
		// Compile through the scan's own plan so the test covers the translation
		// from the table-schema filter to the pruning filter, which previously
		// dropped bbox predicates before they reached the row-group evaluator.
		pred := iceberg.BBoxIntersects(iceberg.Reference(col), bbox)
		plan, err := compileFileFilterPlan(schema, mustBindGeo(t, schema, pred), true, false, true)
		require.NoError(t, err)
		eval := plan.statsEvaluator()
		require.NotNil(t, eval, "bbox predicate must survive into the row-group stats filter")
		ok, err := eval(meta, rg, []int{1, 2})
		require.NoError(t, err)

		return ok
	}

	// West of the antimeridian box [-110,30]-[-90,50] contains only row group 0.
	westBox := iceberg.BoundingBox{MinX: -110, MinY: 30, MaxX: -90, MaxY: 50}
	assert.True(t, keep("geom", westBox, 0))
	assert.False(t, keep("geom", westBox, 1), "row group 1 bbox is disjoint from the query box")
	// The all-null group has no bbox, and the footer carries no null count for geo
	// chunks, so it cannot be proven empty and is conservatively kept.
	assert.True(t, keep("geom", westBox, 2))

	// Touching edges still intersect (closed intervals).
	touching := iceberg.BoundingBox{MinX: 50, MinY: -30, MaxX: 60, MaxY: -20}
	assert.True(t, keep("geom", touching, 1))

	// Geography never prunes from row-group stats.
	for rg := range 3 {
		assert.True(t, keep("geog", westBox, rg), "geography row group %d must not be pruned", rg)
	}
}

func mustBindGeo(t *testing.T, schema *iceberg.Schema, e iceberg.BooleanExpression) iceberg.BooleanExpression {
	t.Helper()
	b, err := iceberg.BindExpr(schema, e, true)
	require.NoError(t, err)

	return b
}
