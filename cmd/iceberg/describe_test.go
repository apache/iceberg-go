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
	"iter"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockCatalogForDescribe struct {
	mockCatalogForDrop

	nsErr  error
	tblErr error
}

type mockViewCatalogForDescribe struct {
	*mockCatalogForDescribe

	loadViewCalled bool
	loadViewIdent  table.Identifier
	loadedView     *view.View
	loadViewErr    error
}

func (m *mockViewCatalogForDescribe) ListViews(
	context.Context, table.Identifier,
) iter.Seq2[table.Identifier, error] {
	return nil
}

func (m *mockViewCatalogForDescribe) LoadView(
	_ context.Context,
	ident table.Identifier,
) (*view.View, error) {
	m.loadViewCalled = true
	m.loadViewIdent = ident

	return m.loadedView, m.loadViewErr
}

func (m *mockViewCatalogForDescribe) CreateView(
	context.Context,
	table.Identifier,
	*view.Version,
	*iceberg.Schema,
	...catalog.CreateViewOpt,
) (*view.View, error) {
	return nil, nil
}

func (m *mockViewCatalogForDescribe) DropView(
	context.Context, table.Identifier,
) error {
	return nil
}

func (m *mockViewCatalogForDescribe) CheckViewExists(
	context.Context, table.Identifier,
) (bool, error) {
	return false, nil
}

type describeViewOutput struct {
	errCapture
	describeViewCalled bool
	describedView      *view.View
}

func (o *describeViewOutput) DescribeView(v *view.View) {
	o.describeViewCalled = true
	o.describedView = v
}

func (m *mockCatalogForDescribe) LoadNamespaceProperties(ctx context.Context, namespace table.Identifier) (iceberg.Properties, error) {
	return nil, m.nsErr
}

func (m *mockCatalogForDescribe) LoadTable(ctx context.Context, identifier table.Identifier) (*table.Table, error) {
	return nil, m.tblErr
}

func TestDescribeMissingTableReportsNoSuchTable(t *testing.T) {
	const id = "demo.test"

	// Neither namespace "demo.test" nor table "test" exists.
	cat := &mockCatalogForDescribe{
		nsErr:  catalog.ErrNoSuchNamespace,
		tblErr: catalog.ErrNoSuchTable,
	}
	var out errCapture

	exitCode := captureBranchTagExit(func() {
		describe(context.Background(), &out, cat, id, "any")
	})

	assert.Equal(t, 1, exitCode)
	// The table lookup failed, so report a missing table
	assert.ErrorIs(t, out.lastErr, catalog.ErrNoSuchTable)
	assert.NotErrorIs(t, out.lastErr, catalog.ErrNoSuchNamespace)
	assert.ErrorContains(t, out.lastErr, id)
}

func TestRunDescribeView(t *testing.T) {
	ident := table.Identifier{"prod", "db", "v"}
	loadedView := view.New(ident, nil, "metadata-location")

	cat := &mockViewCatalogForDescribe{
		mockCatalogForDescribe: &mockCatalogForDescribe{
			mockCatalogForDrop: mockCatalogForDrop{
				catalogType: catalog.SQL,
			},
		},
		loadedView: loadedView,
	}

	cmd := &DescribeCmd{
		Identifier: "view",
		Target:     "prod.db.v",
	}

	var out describeViewOutput

	runDescribe(context.Background(), &out, cat, cmd)

	assert.True(t, cat.loadViewCalled)
	assert.Equal(t, ident, cat.loadViewIdent)
	assert.True(t, out.describeViewCalled)
	assert.Same(t, loadedView, out.describedView)
	assert.NoError(t, out.lastErr)
}

func TestRunDescribeFallsBackToView(t *testing.T) {
	loadedView := &view.View{}
	cat := &mockViewCatalogForDescribe{
		mockCatalogForDescribe: &mockCatalogForDescribe{
			mockCatalogForDrop: mockCatalogForDrop{catalogType: catalog.SQL},
			nsErr:              catalog.ErrNoSuchNamespace,
			tblErr:             catalog.ErrNoSuchTable,
		},
		loadedView: loadedView,
	}

	var out describeViewOutput
	runDescribe(context.Background(), &out, cat, &DescribeCmd{Identifier: "db.v"})

	assert.True(t, cat.loadViewCalled)
	assert.Same(t, loadedView, out.describedView)
	assert.NoError(t, out.lastErr)
}

func TestRunDescribeViewError(t *testing.T) {
	expectedErr := catalog.ErrNoSuchView

	cat := &mockViewCatalogForDescribe{
		mockCatalogForDescribe: &mockCatalogForDescribe{
			mockCatalogForDrop: mockCatalogForDrop{
				catalogType: catalog.SQL,
			},
		},
		loadViewErr: expectedErr,
	}

	cmd := &DescribeCmd{
		Identifier: "view",
		Target:     "prod.db.v",
	}

	var out describeViewOutput

	exitCode := captureExit(func() {
		runDescribe(context.Background(), &out, cat, cmd)
	})

	assert.Equal(t, 1, exitCode)
	assert.True(t, cat.loadViewCalled)
	assert.ErrorIs(t, out.lastErr, expectedErr)
	assert.False(t, out.describeViewCalled)
}

func TestRunDescribeViewUnsupportedCatalog(t *testing.T) {
	cat := &mockCatalogForDescribe{
		mockCatalogForDrop: mockCatalogForDrop{
			catalogType: catalog.SQL,
		},
	}

	cmd := &DescribeCmd{
		Identifier: "view",
		Target:     "prod.db.v",
	}

	var out describeViewOutput

	exitCode := captureExit(func() {
		runDescribe(context.Background(), &out, cat, cmd)
	})

	assert.Equal(t, 1, exitCode)
	require.Error(t, out.lastErr)
	assert.Contains(t, out.lastErr.Error(), "does not support view operations")
}
