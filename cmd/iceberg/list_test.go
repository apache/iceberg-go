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
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockViewCatalogForList struct {
	*mockCatalogForDrop

	viewIdentifiers []table.Identifier
	viewNamespace   table.Identifier
	listViewsErr    error
	listViewsCalled bool
}

func (m *mockViewCatalogForList) ListViews(
	_ context.Context,
	namespace table.Identifier,
) iter.Seq2[table.Identifier, error] {
	m.listViewsCalled = true
	m.viewNamespace = namespace

	return func(yield func(table.Identifier, error) bool) {
		for _, id := range m.viewIdentifiers {
			if !yield(id, nil) {
				return
			}
		}

		if m.listViewsErr != nil {
			yield(table.Identifier{}, m.listViewsErr)
		}
	}
}

func (m *mockViewCatalogForList) LoadView(
	context.Context, table.Identifier,
) (*view.View, error) {
	return nil, nil
}

func (m *mockViewCatalogForList) CreateView(
	context.Context,
	table.Identifier,
	*view.Version,
	*iceberg.Schema,
	...catalog.CreateViewOpt,
) (*view.View, error) {
	return nil, nil
}

func (m *mockViewCatalogForList) DropView(
	context.Context, table.Identifier,
) error {
	return nil
}

func (m *mockViewCatalogForList) CheckViewExists(
	context.Context, table.Identifier,
) (bool, error) {
	return false, nil
}

type listOutputCapture struct {
	errCapture
	identifiers []table.Identifier
}

func (o *listOutputCapture) Identifiers(ids []table.Identifier) {
	o.identifiers = ids
}

func TestListViews(t *testing.T) {
	cat := &mockViewCatalogForList{
		mockCatalogForDrop: &mockCatalogForDrop{
			catalogType: catalog.SQL,
		},
		viewIdentifiers: []table.Identifier{
			{"prod", "db", "view_a"},
			{"prod", "db", "view_b"},
		},
	}

	var out listOutputCapture

	list(context.Background(), &out, cat, "prod.db", 0, true)

	assert.True(t, cat.listViewsCalled)
	assert.Equal(t, table.Identifier{"prod", "db"}, cat.viewNamespace)
	assert.Equal(t, cat.viewIdentifiers, out.identifiers)
	assert.NoError(t, out.lastErr)
}

func TestListViewsRequiresNamespace(t *testing.T) {
	cat := &mockViewCatalogForList{
		mockCatalogForDrop: &mockCatalogForDrop{
			catalogType: catalog.SQL,
		},
	}

	var out listOutputCapture

	exitCode := captureExit(func() {
		list(context.Background(), &out, cat, "", 0, true)
	})

	assert.Equal(t, 1, exitCode)
	require.Error(t, out.lastErr)
	assert.Contains(t, out.lastErr.Error(), "namespace")
	assert.False(t, cat.listViewsCalled)
}

func TestListViewsCatalogDoesNotSupportViews(t *testing.T) {
	cat := &mockCatalogForDrop{
		catalogType: catalog.SQL,
	}

	var out listOutputCapture

	exitCode := captureExit(func() {
		list(context.Background(), &out, cat, "prod.db", 0, true)
	})

	assert.Equal(t, 1, exitCode)
	require.Error(t, out.lastErr)
	assert.Contains(t, out.lastErr.Error(), "does not support view operations")
}

func TestListViewsError(t *testing.T) {
	expectedErr := errors.New("view listing failed")
	cat := &mockViewCatalogForList{
		mockCatalogForDrop: &mockCatalogForDrop{
			catalogType: catalog.SQL,
		},
		listViewsErr: expectedErr,
	}

	var out listOutputCapture

	exitCode := captureExit(func() {
		list(context.Background(), &out, cat, "prod.db", 0, true)
	})

	assert.Equal(t, 1, exitCode)
	assert.ErrorIs(t, out.lastErr, expectedErr)
}
