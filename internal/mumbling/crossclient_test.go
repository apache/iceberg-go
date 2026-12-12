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

package mumbling

import (
	"bufio"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCrossClientPFORJavaFixtures decodes Java-encoded descriptor arrays and
// re-encodes them to the same bytes.
func TestCrossClientPFORJavaFixtures(t *testing.T) {
	rows := readFixtures(t, "pfor-java-fixtures.tsv")
	require.Len(t, rows, 130)
	for i, row := range rows {
		want := parseInts(t, row[0])
		javaBytes, err := hex.DecodeString(row[1])
		require.NoError(t, err, "row %d", i)

		got, err := pforDecode(javaBytes, len(want))
		require.NoError(t, err, "row %d", i)
		require.Equal(t, want, got, "row %d: Go decode of Java bytes", i)
		require.Equal(t, row[1], hex.EncodeToString(pforEncode(want)), "row %d: Go encode vs Java", i)
	}
}

// TestCrossClientBitmapJavaFixtures reads Java-written bitmaps and checks every position.
func TestCrossClientBitmapJavaFixtures(t *testing.T) {
	rows := readFixtures(t, "bitmap-java-fixtures.tsv")
	require.Len(t, rows, 6)
	for i, row := range rows {
		buf, err := hex.DecodeString(row[0])
		require.NoError(t, err, "row %d", i)
		want := parseInts(t, row[1])

		bm, err := New(buf)
		require.NoError(t, err, "row %d", i)
		assert.Equal(t, len(want), bm.Cardinality(), "row %d", i)
		assertPositions(t, bm, want)
	}
}

// readFixtures returns the two tab-separated columns of each data line in testdata/name.
func readFixtures(tb testing.TB, name string) [][]string {
	tb.Helper()
	f, err := os.Open(filepath.Join("testdata", name))
	require.NoError(tb, err)
	defer f.Close()

	var rows [][]string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		cols := strings.SplitN(line, "\t", 2)
		require.Len(tb, cols, 2, "malformed fixture line %q", line)
		rows = append(rows, cols)
	}
	require.NoError(tb, sc.Err())

	return rows
}

func parseInts(tb testing.TB, csv string) []int {
	tb.Helper()
	fields := strings.Split(csv, ",")
	out := make([]int, len(fields))
	for i, s := range fields {
		v, err := strconv.Atoi(s)
		require.NoError(tb, err)
		out[i] = v
	}

	return out
}
