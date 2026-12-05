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

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// updateViewPropertyKey is the property the UpdateView tests set and remove.
const updateViewPropertyKey = "conformance.update-view"

// newUpdatableViewCatalog returns a fresh catalog from cfg with its view and
// view update capabilities. It skips the test when either is missing.
func newUpdatableViewCatalog(t *testing.T, cfg Config) (catalog.Catalog, catalog.ViewCatalog, catalog.UpdatableViewCatalog) {
	t.Helper()

	cat, views := newViewCatalog(t, cfg)
	updater, ok := catalog.As[catalog.UpdatableViewCatalog](cat)
	if !ok {
		t.Skip("catalog does not implement catalog.UpdatableViewCatalog")
	}

	// The namespace does not exist, so this updates nothing.
	_, ident := newIdentifiers()
	if _, err := updater.UpdateView(context.Background(), ident, nil, []view.Update{
		view.NewSetPropertiesUpdate(iceberg.Properties{updateViewPropertyKey: "probe"}),
	}); errors.Is(err, iceberg.ErrNotImplemented) {
		t.Skipf("catalog does not support view updates: %v", err)
	}

	return cat, views, updater
}

// testUpdateViewSetProperties asserts that a set-properties update is
// returned by UpdateView and persisted for later loads.
func testUpdateViewSetProperties(t *testing.T, cfg Config) {
	ctx := context.Background()
	cat, views, updater := newUpdatableViewCatalog(t, cfg)
	namespace, ident := newIdentifiers()

	require.NoError(t, cat.CreateNamespace(ctx, namespace, nil))
	t.Cleanup(func() { _ = cat.DropNamespace(ctx, namespace) })

	createView(t, views, ident)

	updated, err := updater.UpdateView(ctx, ident, nil, []view.Update{
		view.NewSetPropertiesUpdate(iceberg.Properties{updateViewPropertyKey: "v1"}),
	})
	require.NoError(t, err)
	assert.Equal(t, "v1", updated.Properties()[updateViewPropertyKey], "returned view should carry the new property")
	assertConformanceView(t, ident, updated)

	loaded, err := views.LoadView(ctx, ident)
	require.NoError(t, err)
	assert.Equal(t, "v1", loaded.Properties()[updateViewPropertyKey], "loaded view should carry the new property")
	assertConformanceView(t, ident, loaded)
}

// testUpdateViewRemoveProperties asserts that a remove-properties update
// drops a property from the returned and the reloaded view.
func testUpdateViewRemoveProperties(t *testing.T, cfg Config) {
	ctx := context.Background()
	cat, views, updater := newUpdatableViewCatalog(t, cfg)
	namespace, ident := newIdentifiers()

	require.NoError(t, cat.CreateNamespace(ctx, namespace, nil))
	t.Cleanup(func() { _ = cat.DropNamespace(ctx, namespace) })

	createView(t, views, ident)

	_, err := updater.UpdateView(ctx, ident, nil, []view.Update{
		view.NewSetPropertiesUpdate(iceberg.Properties{updateViewPropertyKey: "v1"}),
	})
	require.NoError(t, err)

	updated, err := updater.UpdateView(ctx, ident, nil, []view.Update{
		view.NewRemovePropertiesUpdate([]string{updateViewPropertyKey}),
	})
	require.NoError(t, err)
	assert.NotContains(t, updated.Properties(), updateViewPropertyKey, "returned view should not carry the removed property")

	loaded, err := views.LoadView(ctx, ident)
	require.NoError(t, err)
	assert.NotContains(t, loaded.Properties(), updateViewPropertyKey, "loaded view should not carry the removed property")
}

// testUpdateMissingView asserts that updating a view that was never created
// reports that the view does not exist.
func testUpdateMissingView(t *testing.T, cfg Config) {
	ctx := context.Background()
	cat, _, updater := newUpdatableViewCatalog(t, cfg)
	namespace, ident := newIdentifiers()

	require.NoError(t, cat.CreateNamespace(ctx, namespace, nil))
	t.Cleanup(func() { _ = cat.DropNamespace(ctx, namespace) })

	_, err := updater.UpdateView(ctx, ident, nil, []view.Update{
		view.NewSetPropertiesUpdate(iceberg.Properties{updateViewPropertyKey: "v1"}),
	})
	require.ErrorIs(t, err, catalog.ErrNoSuchView)
}

// testUpdateViewWithStaleRequirement asserts that an update whose requirement
// no longer holds is rejected as a failed commit and changes nothing.
func testUpdateViewWithStaleRequirement(t *testing.T, cfg Config) {
	ctx := context.Background()
	cat, views, updater := newUpdatableViewCatalog(t, cfg)
	namespace, ident := newIdentifiers()

	require.NoError(t, cat.CreateNamespace(ctx, namespace, nil))
	t.Cleanup(func() { _ = cat.DropNamespace(ctx, namespace) })

	original := createView(t, views, ident)
	other := createView(t, views, table.Identifier{namespace[0], "other"})

	_, err := updater.UpdateView(ctx, ident,
		[]view.Requirement{view.AssertViewUUID(other.Metadata().ViewUUID())},
		[]view.Update{view.NewSetPropertiesUpdate(iceberg.Properties{updateViewPropertyKey: "v1"})},
	)
	require.ErrorIs(t, err, table.ErrCommitFailed)

	loaded, err := views.LoadView(ctx, ident)
	require.NoError(t, err)
	assert.Equal(t, original.Properties(), loaded.Properties(), "rejected update should leave properties unchanged")
}
