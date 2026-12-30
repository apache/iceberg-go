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

package catalogtest

import (
	"context"
	"errors"
	"testing"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertAlreadyExists asserts that err reports a name collision. The sentinel
// varies by catalog and operation, so either is accepted.
func assertAlreadyExists(t *testing.T, err error) {
	t.Helper()

	assert.True(t, errors.Is(err, catalog.ErrTableAlreadyExists) || errors.Is(err, catalog.ErrViewAlreadyExists),
		"expected ErrTableAlreadyExists or ErrViewAlreadyExists, got %v", err)
}

// testCreateViewOverExistingTable asserts that creating a view with the name
// of an existing table is rejected and leaves the table intact.
func testCreateViewOverExistingTable(t *testing.T, cfg Config) {
	ctx := context.Background()
	cat, views := newViewCatalog(t, cfg)
	namespace, ident := newIdentifiers()

	require.NoError(t, cat.CreateNamespace(ctx, namespace, nil))
	t.Cleanup(func() { _ = cat.DropNamespace(ctx, namespace) })

	_, err := cat.CreateTable(ctx, ident, Schema)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cat.DropTable(ctx, ident) })

	_, err = views.CreateView(ctx, ident, newViewVersion(t, namespace), TableSchema)
	assertAlreadyExists(t, err)

	tbl, err := cat.LoadTable(ctx, ident)
	require.NoError(t, err)
	assert.Equal(t, TableSchema.AsStruct(), tbl.Schema().AsStruct(), "table should keep its schema")
}

// testCreateTableOverExistingView asserts that creating a table with the name
// of an existing view is rejected and leaves the view intact.
func testCreateTableOverExistingView(t *testing.T, cfg Config) {
	ctx := context.Background()
	cat, views := newViewCatalog(t, cfg)
	namespace, ident := newIdentifiers()

	require.NoError(t, cat.CreateNamespace(ctx, namespace, nil))
	t.Cleanup(func() { _ = cat.DropNamespace(ctx, namespace) })

	createView(t, views, ident)

	_, err := cat.CreateTable(ctx, ident, OtherSchema)
	assertAlreadyExists(t, err)

	v, err := views.LoadView(ctx, ident)
	require.NoError(t, err)
	assertConformanceView(t, ident, v)
}

// testRenameTableOntoExistingView asserts that renaming a table onto the name
// of an existing view is rejected and leaves the view intact.
func testRenameTableOntoExistingView(t *testing.T, cfg Config) {
	ctx := context.Background()
	cat, views := newViewCatalog(t, cfg)
	namespace, from := newIdentifiers()
	to := table.Identifier{namespace[0], "other"}

	require.NoError(t, cat.CreateNamespace(ctx, namespace, nil))
	t.Cleanup(func() { _ = cat.DropNamespace(ctx, namespace) })

	_, err := cat.CreateTable(ctx, from, Schema)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cat.DropTable(ctx, from) })

	createView(t, views, to)

	_, err = cat.RenameTable(ctx, from, to)
	assertAlreadyExists(t, err)

	_, err = cat.LoadTable(ctx, from)
	require.NoError(t, err, "the source table should survive a rejected rename")

	v, err := views.LoadView(ctx, to)
	require.NoError(t, err)
	assertConformanceView(t, to, v)
}
