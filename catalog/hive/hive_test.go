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

package hive

import (
	"context"
	"errors"
	"maps"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	cataloginternal "github.com/apache/iceberg-go/catalog/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/metrics"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/beltran/gohive/hive_metastore"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

var errHivePurgeRemove = errors.New("hive purge remove failed")

type mockHiveClient struct {
	mock.Mock
}

func (m *mockHiveClient) GetDatabase(ctx context.Context, name string) (*hive_metastore.Database, error) {
	args := m.Called(ctx, name)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	return args.Get(0).(*hive_metastore.Database), args.Error(1)
}

func (m *mockHiveClient) GetAllDatabases(ctx context.Context) ([]string, error) {
	args := m.Called(ctx)

	return args.Get(0).([]string), args.Error(1)
}

func (m *mockHiveClient) CreateDatabase(ctx context.Context, database *hive_metastore.Database) error {
	args := m.Called(ctx, database)

	return args.Error(0)
}

func (m *mockHiveClient) DropDatabase(ctx context.Context, name string, deleteData, cascade bool) error {
	args := m.Called(ctx, name, deleteData, cascade)

	return args.Error(0)
}

func (m *mockHiveClient) AlterDatabase(ctx context.Context, name string, database *hive_metastore.Database) error {
	args := m.Called(ctx, name, database)

	return args.Error(0)
}

func (m *mockHiveClient) GetTable(ctx context.Context, dbName, tableName string) (*hive_metastore.Table, error) {
	args := m.Called(ctx, dbName, tableName)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	return args.Get(0).(*hive_metastore.Table), args.Error(1)
}

func (m *mockHiveClient) GetTables(ctx context.Context, dbName, pattern string) ([]string, error) {
	args := m.Called(ctx, dbName, pattern)

	return args.Get(0).([]string), args.Error(1)
}

func (m *mockHiveClient) CreateTable(ctx context.Context, tbl *hive_metastore.Table) error {
	args := m.Called(ctx, tbl)

	return args.Error(0)
}

func (m *mockHiveClient) DropTable(ctx context.Context, dbName, tableName string, deleteData bool) error {
	args := m.Called(ctx, dbName, tableName, deleteData)

	return args.Error(0)
}

func (m *mockHiveClient) AlterTable(ctx context.Context, dbName, tableName string, newTable *hive_metastore.Table) error {
	args := m.Called(ctx, dbName, tableName, newTable)

	return args.Error(0)
}

func (m *mockHiveClient) Lock(ctx context.Context, request *hive_metastore.LockRequest) (*hive_metastore.LockResponse, error) {
	args := m.Called(ctx, request)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	return args.Get(0).(*hive_metastore.LockResponse), args.Error(1)
}

func (m *mockHiveClient) CheckLock(ctx context.Context, lockId int64) (*hive_metastore.LockResponse, error) {
	args := m.Called(ctx, lockId)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	return args.Get(0).(*hive_metastore.LockResponse), args.Error(1)
}

func (m *mockHiveClient) Heartbeat(ctx context.Context, lockId int64) error {
	args := m.Called(ctx, lockId)

	return args.Error(0)
}

func (m *mockHiveClient) Unlock(ctx context.Context, lockId int64) error {
	args := m.Called(ctx, lockId)

	return args.Error(0)
}

func (m *mockHiveClient) Close() error {
	args := m.Called()

	return args.Error(0)
}

func expectImmediateTableLock(mockClient *mockHiveClient, lockID int64) {
	mockClient.On("Lock", mock.Anything, mock.AnythingOfType("*hive_metastore.LockRequest")).
		Return(&hive_metastore.LockResponse{Lockid: lockID, State: hive_metastore.LockState_ACQUIRED}, nil).Once()
	mockClient.On("Unlock", mock.Anything, lockID).Return(nil).Once()
}

// Test data

var testIcebergHiveTable1 = &hive_metastore.Table{
	TableName: "test_table",
	DbName:    "test_database",
	TableType: TableTypeExternalTable,
	Parameters: map[string]string{
		TableTypeKey:        TableTypeIceberg,
		MetadataLocationKey: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json",
	},
	Sd: &hive_metastore.StorageDescriptor{
		Location: "s3://test-bucket/test_table",
	},
}

var testIcebergHiveTable2 = &hive_metastore.Table{
	TableName: "test_table2",
	DbName:    "test_database",
	TableType: TableTypeExternalTable,
	Parameters: map[string]string{
		TableTypeKey:        TableTypeIceberg,
		MetadataLocationKey: "s3://test-bucket/test_table2/metadata/abc456-456.metadata.json",
	},
	Sd: &hive_metastore.StorageDescriptor{
		Location: "s3://test-bucket/test_table2",
	},
}

var testNonIcebergHiveTable = &hive_metastore.Table{
	TableName: "other_table",
	DbName:    "test_database",
	TableType: TableTypeExternalTable,
	Parameters: map[string]string{
		"some_param": "some_value",
	},
}

var testSchema = iceberg.NewSchemaWithIdentifiers(0, []int{},
	iceberg.NestedField{ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	iceberg.NestedField{ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool})

var testIcebergHiveView = &hive_metastore.Table{
	TableName: "test_view",
	DbName:    "test_database",
	TableType: TableTypeVirtualView,
	Parameters: map[string]string{
		TableTypeKey:        TableTypeIcebergView,
		MetadataLocationKey: "s3://test-bucket/test_view/metadata/view-1234.metadata.json",
	},
	Sd: &hive_metastore.StorageDescriptor{
		Location: "s3://test-bucket/test_view",
	},
}

// Error helpers for mocking
var (
	errNoSuchObject     = &hive_metastore.NoSuchObjectException{}
	errAlreadyExists    = errors.New("AlreadyExistsException: object already exists")
	errInvalidOperation = errors.New("InvalidOperationException: Database is not empty")
)

// Tests

func TestHiveListTables(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetTables", mock.Anything, "test_database", "*").
		Return([]string{"test_table", "test_table2", "other_table"}, nil).Once()

	// Mock individual GetTable calls for each table
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(testIcebergHiveTable1, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table2").
		Return(testIcebergHiveTable2, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "other_table").
		Return(testNonIcebergHiveTable, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	var lastErr error
	tbls := make([]table.Identifier, 0)
	iter := hiveCatalog.ListTables(context.TODO(), DatabaseIdentifier("test_database"))

	for tbl, err := range iter {
		if err != nil {
			lastErr = err

			break
		}
		tbls = append(tbls, tbl)
	}

	assert.NoError(lastErr)
	assert.Len(tbls, 2) // Only Iceberg tables
	assert.Contains(tbls, table.Identifier{"test_database", "test_table"})
	assert.Contains(tbls, table.Identifier{"test_database", "test_table2"})

	mockClient.AssertExpectations(t)
}

func TestHiveListTablesEmpty(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetTables", mock.Anything, "empty_database", "*").
		Return([]string{}, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	var lastErr error
	tbls := make([]table.Identifier, 0)
	iter := hiveCatalog.ListTables(context.TODO(), DatabaseIdentifier("empty_database"))

	for tbl, err := range iter {
		if err != nil {
			lastErr = err

			break
		}
		tbls = append(tbls, tbl)
	}

	assert.NoError(lastErr)
	assert.Len(tbls, 0)

	mockClient.AssertExpectations(t)
}

func TestHiveListTablesHandlesObjectLoadingErrors(t *testing.T) {
	t.Run("skips concurrently deleted tables", func(t *testing.T) {
		mockClient := &mockHiveClient{}
		mockClient.On("GetTables", mock.Anything, "test_database", "*").Return([]string{"deleted", "test_table"}, nil).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", "deleted").Return(nil, errNoSuchObject).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", "test_table").Return(testIcebergHiveTable1, nil).Once()

		var tables []table.Identifier
		for identifier, err := range NewCatalogWithClient(mockClient, iceberg.Properties{}).ListTables(context.Background(), DatabaseIdentifier("test_database")) {
			require.NoError(t, err)
			tables = append(tables, identifier)
		}
		require.Equal(t, []table.Identifier{TableIdentifier("test_database", "test_table")}, tables)
		mockClient.AssertExpectations(t)
	})

	t.Run("propagates operational failures", func(t *testing.T) {
		loadErr := errors.New("metastore host not found")
		mockClient := &mockHiveClient{}
		mockClient.On("GetTables", mock.Anything, "test_database", "*").Return([]string{"deleted", "broken", "test_table"}, nil).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", "deleted").Return(nil, errNoSuchObject).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", "broken").Return(nil, loadErr).Once()

		var gotErr error
		for identifier, err := range NewCatalogWithClient(mockClient, iceberg.Properties{}).ListTables(context.Background(), DatabaseIdentifier("test_database")) {
			if err != nil {
				require.Equal(t, table.Identifier{}, identifier)
				gotErr = err

				break
			}
		}
		require.ErrorIs(t, gotErr, loadErr)
		require.ErrorContains(t, gotErr, "failed to load table test_database.broken while listing")
		mockClient.AssertNumberOfCalls(t, "GetTable", 2)
		mockClient.AssertExpectations(t)
	})
}

func TestIsNoSuchObjectError(t *testing.T) {
	t.Run("recognizes typed thrift exception", func(t *testing.T) {
		require.True(t, isNoSuchObjectError(&hive_metastore.NoSuchObjectException{}))
	})

	t.Run("recognizes wrapped thrift exception", func(t *testing.T) {
		err := errors.Join(errors.New("failed to load object"), &hive_metastore.NoSuchObjectException{})

		require.True(t, isNoSuchObjectError(err))
	})

	t.Run("recognizes narrow exception name fallback", func(t *testing.T) {
		require.True(t, isNoSuchObjectError(errors.New("NoSuchObjectException: object disappeared")))
	})

	t.Run("does not classify operational not-found message", func(t *testing.T) {
		require.False(t, isNoSuchObjectError(errors.New("metastore host not found")))
	})
}

func TestHiveListNamespaces(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetAllDatabases", mock.Anything).
		Return([]string{"database1", "database2", "database3"}, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	namespaces, err := hiveCatalog.ListNamespaces(context.TODO(), nil)
	assert.NoError(err)
	assert.Len(namespaces, 3)
	assert.Equal([]string{"database1"}, namespaces[0])
	assert.Equal([]string{"database2"}, namespaces[1])
	assert.Equal([]string{"database3"}, namespaces[2])

	mockClient.AssertExpectations(t)
}

func TestHiveListNamespacesHierarchicalError(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.ListNamespaces(context.TODO(), []string{"parent"})
	assert.Error(err)
	assert.Contains(err.Error(), "hierarchical namespace is not supported")
}

// TestHiveCreateTableInvalidReporterDoesNotMutate pins that an invalid
// metrics-reporter-impl fails CreateTable before any metastore mutation, so a
// bad reporter can't turn a successful create into a reported failure. The
// reporter is resolved at the top of CreateTable, so the client is never
// touched.
func TestHiveCreateTableInvalidReporterDoesNotMutate(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{
		metrics.ReporterImplKey: "does-not-exist",
	})

	_, err := hiveCatalog.CreateTable(context.TODO(), TableIdentifier("test_database", "test_table"), testSchema)
	assert.Error(err)

	// The create must fail before any metastore call, so nothing was mutated.
	mockClient.AssertNotCalled(t, "CreateTable", mock.Anything, mock.Anything)
}

// panicOnCloseClient is a HiveClient whose Close panics; the embedded interface
// is nil, so any other method call would panic too, but the Close-isolation test
// touches only Close.
type panicOnCloseClient struct{ HiveClient }

func (panicOnCloseClient) Close() error { panic("client close boom") }

// recordingReporter records that Close was called, so a test can assert the
// reporter was released even when a sibling close panics.
type recordingReporter struct{ closed *bool }

func (recordingReporter) Report(context.Context, metrics.MetricsReport) {}
func (r recordingReporter) Close() error {
	*r.closed = true

	return nil
}

// TestHiveCloseIsolatesClientPanicFromReporter pins that a panic in the client's
// Close does not skip the reporter's Close (which would leak the reporter): the
// panic is recovered and returned as an error, and the reporter is still closed.
func TestHiveCloseIsolatesClientPanicFromReporter(t *testing.T) {
	assert := require.New(t)

	var reporterClosed bool
	metrics.Register("hive-close-panic", func(map[string]string) (metrics.Reporter, error) {
		return recordingReporter{closed: &reporterClosed}, nil
	})
	t.Cleanup(func() { metrics.Deregister("hive-close-panic") })

	cat := NewCatalogWithClient(panicOnCloseClient{}, iceberg.Properties{
		metrics.ReporterImplKey: "hive-close-panic",
	})
	// Force the reporter to be built so Close has something to release.
	_, err := cat.reporter.Get(cat.opts.props)
	assert.NoError(err)

	assert.NotPanics(func() {
		err = cat.Close()
	})
	assert.Error(err, "the recovered client-close panic must surface as an error")
	assert.True(reporterClosed, "a client-close panic must not skip the reporter close")
}

func TestHiveCreateNamespace(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("CreateDatabase", mock.Anything, mock.MatchedBy(func(db *hive_metastore.Database) bool {
		return db.Name == "new_database" &&
			db.Description == "Test Description" &&
			db.LocationUri == "s3://test-location"
	})).Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	props := map[string]string{
		"comment":  "Test Description",
		"location": "s3://test-location",
	}

	err := hiveCatalog.CreateNamespace(context.TODO(), DatabaseIdentifier("new_database"), props)
	assert.NoError(err)

	mockClient.AssertExpectations(t)
}

func TestDefaultNamespaceLocation(t *testing.T) {
	tests := []struct {
		name      string
		warehouse string
		want      string
	}{
		{"s3 warehouse", "s3://warehouse", "s3://warehouse/db.db"},
		{"trailing slash", "s3://warehouse/", "s3://warehouse/db.db"},
		{"double trailing slash trims one", "s3://warehouse//", "s3://warehouse//db.db"},
		{"file scheme", "file:///wh", "file:///wh/db.db"},
		{"file root keeps scheme", "file:///", "file:///db.db"},
		{"no warehouse stays empty", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, defaultNamespaceLocation(tt.warehouse, "db"))
		})
	}
}

func TestHiveCreateNamespaceDerivesLocationFromWarehouse(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("CreateDatabase", mock.Anything, mock.MatchedBy(func(db *hive_metastore.Database) bool {
		return db.Name == "new_database" && db.LocationUri == "s3://warehouse/new_database.db"
	})).Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{Warehouse: "s3://warehouse/"})

	err := hiveCatalog.CreateNamespace(context.TODO(), DatabaseIdentifier("new_database"), nil)
	assert.NoError(err)

	mockClient.AssertExpectations(t)
}

func TestHiveCreateNamespaceExplicitLocationWinsOverWarehouse(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("CreateDatabase", mock.Anything, mock.MatchedBy(func(db *hive_metastore.Database) bool {
		return db.Name == "new_database" && db.LocationUri == "s3://explicit"
	})).Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{Warehouse: "s3://warehouse"})

	err := hiveCatalog.CreateNamespace(context.TODO(), DatabaseIdentifier("new_database"), map[string]string{"location": "s3://explicit"})
	assert.NoError(err)

	mockClient.AssertExpectations(t)
}

func TestHiveCreateNamespaceNoWarehouseKeepsEmptyLocation(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("CreateDatabase", mock.Anything, mock.MatchedBy(func(db *hive_metastore.Database) bool {
		return db.Name == "new_database" && db.LocationUri == ""
	})).Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.CreateNamespace(context.TODO(), DatabaseIdentifier("new_database"), nil)
	assert.NoError(err)

	mockClient.AssertExpectations(t)
}

func TestHiveCreateNamespaceAlreadyExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("CreateDatabase", mock.Anything, mock.Anything).
		Return(errAlreadyExists).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.CreateNamespace(context.TODO(), DatabaseIdentifier("existing_database"), nil)
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrNamespaceAlreadyExists))

	mockClient.AssertExpectations(t)
}

func TestHiveDropNamespace(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetDatabase", mock.Anything, "test_namespace").
		Return(&hive_metastore.Database{Name: "test_namespace"}, nil).Once()

	mockClient.On("DropDatabase", mock.Anything, "test_namespace", false, false).
		Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.DropNamespace(context.TODO(), DatabaseIdentifier("test_namespace"))
	assert.NoError(err)

	mockClient.AssertExpectations(t)
}

func TestHiveDropNamespaceNotExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetDatabase", mock.Anything, "nonexistent").
		Return(nil, errNoSuchObject).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.DropNamespace(context.TODO(), DatabaseIdentifier("nonexistent"))
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrNoSuchNamespace))

	mockClient.AssertExpectations(t)
}

func TestHiveDropNamespaceNotEmpty(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetDatabase", mock.Anything, "nonempty_db").
		Return(&hive_metastore.Database{Name: "nonempty_db"}, nil).Once()

	mockClient.On("DropDatabase", mock.Anything, "nonempty_db", false, false).
		Return(errInvalidOperation).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.DropNamespace(context.TODO(), DatabaseIdentifier("nonempty_db"))
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrNamespaceNotEmpty))

	mockClient.AssertExpectations(t)
}

func TestHiveCheckNamespaceExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetDatabase", mock.Anything, "existing_db").
		Return(&hive_metastore.Database{Name: "existing_db"}, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	exists, err := hiveCatalog.CheckNamespaceExists(context.TODO(), DatabaseIdentifier("existing_db"))
	assert.NoError(err)
	assert.True(exists)

	mockClient.AssertExpectations(t)
}

func TestHiveCheckNamespaceNotExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetDatabase", mock.Anything, "nonexistent_db").
		Return(nil, errNoSuchObject).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	exists, err := hiveCatalog.CheckNamespaceExists(context.TODO(), DatabaseIdentifier("nonexistent_db"))
	assert.NoError(err)
	assert.False(exists)

	mockClient.AssertExpectations(t)
}

func TestHiveLoadNamespaceProperties(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetDatabase", mock.Anything, "test_db").
		Return(&hive_metastore.Database{
			Name:        "test_db",
			Description: "Test database",
			LocationUri: "s3://test-bucket/test_db",
			Parameters: map[string]string{
				"custom_param": "custom_value",
			},
		}, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	props, err := hiveCatalog.LoadNamespaceProperties(context.TODO(), DatabaseIdentifier("test_db"))
	assert.NoError(err)
	assert.Equal("s3://test-bucket/test_db", props["location"])
	assert.Equal("Test database", props["comment"])
	assert.Equal("custom_value", props["custom_param"])

	mockClient.AssertExpectations(t)
}

func TestHiveCheckTableExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(testIcebergHiveTable1, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	exists, err := hiveCatalog.CheckTableExists(context.TODO(), TableIdentifier("test_database", "test_table"))
	assert.NoError(err)
	assert.True(exists)

	mockClient.AssertExpectations(t)
}

func TestHiveCheckTableNotExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetTable", mock.Anything, "test_database", "nonexistent").
		Return(nil, errNoSuchObject).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	exists, err := hiveCatalog.CheckTableExists(context.TODO(), TableIdentifier("test_database", "nonexistent"))
	assert.NoError(err)
	assert.False(exists)

	mockClient.AssertExpectations(t)
}

func TestHiveCheckTableExistsNonIceberg(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetTable", mock.Anything, "test_database", "other_table").
		Return(testNonIcebergHiveTable, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	exists, err := hiveCatalog.CheckTableExists(context.TODO(), TableIdentifier("test_database", "other_table"))
	assert.NoError(err)
	assert.False(exists) // Non-Iceberg table should return false

	mockClient.AssertExpectations(t)
}

func TestHiveDropTable(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	expectImmediateTableLock(mockClient, 1)

	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(testIcebergHiveTable1, nil).Once()

	mockClient.On("DropTable", mock.Anything, "test_database", "test_table", false).
		Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.DropTable(context.TODO(), TableIdentifier("test_database", "test_table"))
	assert.NoError(err)

	mockClient.AssertExpectations(t)
}

func TestHiveCommitTableValidatesRequirementsForMissingTable(t *testing.T) {
	assert := require.New(t)
	ctx := context.Background()
	snapshotID := int64(1)
	tests := []struct {
		name string
		req  table.Requirement
	}{
		{"table_uuid", table.AssertTableUUID(uuid.New())},
		{"current_schema_id", table.AssertCurrentSchemaID(0)},
		{"ref_snapshot_id", table.AssertRefSnapshotID(table.MainBranch, &snapshotID)},
	}

	newCatalog := func(tableName string) (*Catalog, *mockHiveClient) {
		mockClient := &mockHiveClient{}
		mockClient.On("Lock", mock.Anything, mock.AnythingOfType("*hive_metastore.LockRequest")).
			Return(&hive_metastore.LockResponse{Lockid: 1, State: hive_metastore.LockState_ACQUIRED}, nil).Once()
		mockClient.On("Unlock", mock.Anything, int64(1)).Return(nil).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", tableName).
			Return(nil, errNoSuchObject).Once()

		return NewCatalogWithClient(mockClient, iceberg.Properties{}), mockClient
	}

	for _, tt := range tests {
		tableName := "requirement_" + tt.name
		cat, mockClient := newCatalog(tableName)
		_, _, err := cat.CommitTable(ctx, TableIdentifier("test_database", tableName), []table.Requirement{tt.req}, []table.Update{
			table.NewSetLocationUpdate("file://" + filepath.Join(t.TempDir(), tableName)),
		})
		assert.Error(err)
		assert.Contains(err.Error(), "current table metadata does not exist")
		mockClient.AssertExpectations(t)
	}

	cat, mockClient := newCatalog("requirement_assert_create")
	mockClient.On("CreateTable", mock.Anything, mock.Anything).Return(nil).Once()
	_, _, err := cat.CommitTable(ctx, TableIdentifier("test_database", "requirement_assert_create"), []table.Requirement{table.AssertCreate()}, []table.Update{
		table.NewSetLocationUpdate("file://" + filepath.Join(t.TempDir(), "requirement_assert_create")),
	})
	assert.NoError(err)
	mockClient.AssertExpectations(t)
}

func TestHiveCommitTableSynchronizesHMSMetadata(t *testing.T) {
	ctx := context.Background()
	oldLocation := "file://" + filepath.Join(t.TempDir(), "old-location")
	newLocation := "file://" + filepath.Join(t.TempDir(), "new-location")
	oldMetadataLocation := oldLocation + "/metadata/v1.metadata.json"
	currentProps := iceberg.Properties{
		"changed":    "old",
		"removed":    "value",
		GCEnabledKey: "false",
	}
	current, err := table.NewMetadata(
		testSchema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		oldLocation, currentProps,
	)
	require.NoError(t, err)
	require.NoError(t, cataloginternal.WriteTableMetadata(
		context.Background(), current, iceio.LocalFS{}, oldMetadataLocation, table.MetadataCompressionCodecNone,
	))

	existing := constructHiveTable(
		"test_database", "test_table", oldLocation, oldMetadataLocation, testSchema, currentProps,
	)
	existing.Parameters["hms-owned"] = "keep"
	newSchema := iceberg.NewSchema(
		1,
		iceberg.NestedField{ID: 1, Name: "renamed", Type: iceberg.PrimitiveTypes.String},
	)
	mockClient := &mockHiveClient{}
	mockClient.On("Lock", mock.Anything, mock.AnythingOfType("*hive_metastore.LockRequest")).
		Return(&hive_metastore.LockResponse{Lockid: 1, State: hive_metastore.LockState_ACQUIRED}, nil).Once()
	mockClient.On("Unlock", mock.Anything, int64(1)).Return(errors.New("unlock failed")).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(existing, nil).Once()
	var altered *hive_metastore.Table
	mockClient.On("AlterTable", mock.Anything, "test_database", "test_table", mock.AnythingOfType("*hive_metastore.Table")).
		Run(func(args mock.Arguments) {
			altered = args.Get(3).(*hive_metastore.Table)
		}).Return(nil).Once()
	cat := NewCatalogWithClient(mockClient, iceberg.Properties{})

	metadata, metadataLocation, err := cat.CommitTable(
		ctx,
		TableIdentifier("test_database", "test_table"),
		nil,
		[]table.Update{
			table.NewAddSchemaUpdate(newSchema),
			table.NewSetCurrentSchemaUpdate(newSchema.ID),
			table.NewSetLocationUpdate(newLocation),
			table.NewSetPropertiesUpdate(iceberg.Properties{
				"changed":    "new",
				"added":      "value",
				GCEnabledKey: "true",
			}),
			table.NewRemovePropertiesUpdate([]string{"removed"}),
		},
	)

	require.NoError(t, err)
	require.NotNil(t, metadata)
	require.NotNil(t, altered)
	require.Equal(t, metadataLocation, altered.Parameters[MetadataLocationKey])
	require.Equal(t, oldMetadataLocation, altered.Parameters[PreviousMetadataLocationKey])
	require.Equal(t, "new", altered.Parameters["changed"])
	require.Equal(t, "value", altered.Parameters["added"])
	require.NotContains(t, altered.Parameters, "removed")
	require.Equal(t, "keep", altered.Parameters["hms-owned"])
	require.Equal(t, "true", altered.Parameters[ExternalTablePurgeKey])
	require.Equal(t, newLocation, altered.Sd.Location)
	require.Equal(t, schemaToHiveColumns(newSchema), altered.Sd.Cols)
	mockClient.AssertExpectations(t)
}

func TestHiveCommitTableRejectsOnlyFailuresBeforeMetadataWrite(t *testing.T) {
	ctx := context.Background()
	ident := TableIdentifier("test_database", "test_table")
	newCatalog := func(t *testing.T) (*Catalog, *mockHiveClient) {
		tableLocation := filepath.Join(t.TempDir(), "test_table")
		metadataLocation := filepath.Join(tableLocation, "metadata", "v1.metadata.json")
		writeHivePurgeTableMetadata(t, iceio.LocalFS{}, tableLocation, metadataLocation, nil)

		mockClient := &mockHiveClient{}
		expectImmediateTableLock(mockClient, 1)
		mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
			Return(hivePurgeTable(metadataLocation, tableLocation), nil).Once()

		return NewCatalogWithClient(mockClient, iceberg.Properties{}), mockClient
	}

	t.Run("staging failure", func(t *testing.T) {
		cat, mockClient := newCatalog(t)

		_, _, err := cat.CommitTable(ctx, ident, nil, []table.Update{table.NewSetCurrentSchemaUpdate(99)})
		require.ErrorIs(t, err, table.ErrCommitRejected)
		require.NotErrorIs(t, err, table.ErrCommitFailed)
		mockClient.AssertNotCalled(t, "AlterTable", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		mockClient.AssertExpectations(t)
	})

	t.Run("hms alter failure after metadata write", func(t *testing.T) {
		cat, mockClient := newCatalog(t)
		mockClient.On("AlterTable", mock.Anything, "test_database", "test_table", mock.AnythingOfType("*hive_metastore.Table")).
			Return(errors.New("metastore unavailable")).Once()

		_, _, err := cat.CommitTable(ctx, ident, nil, []table.Update{
			table.NewSetPropertiesUpdate(iceberg.Properties{"key": "value"}),
		})
		require.ErrorContains(t, err, "metastore unavailable")
		require.NotErrorIs(t, err, table.ErrCommitRejected)
		require.NotErrorIs(t, err, table.ErrCommitFailed)
		mockClient.AssertExpectations(t)
	})
}

func TestHiveDropTableLockFailureIsRetryable(t *testing.T) {
	mockClient := &mockHiveClient{}
	mockClient.On("Lock", mock.Anything, mock.AnythingOfType("*hive_metastore.LockRequest")).
		Return(nil, errors.New("lock conflict")).Once()
	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.DropTable(context.Background(), TableIdentifier("test_database", "test_table"))
	require.ErrorIs(t, err, table.ErrCommitFailed)
	mockClient.AssertNotCalled(t, "GetTable", mock.Anything, mock.Anything, mock.Anything)
	mockClient.AssertExpectations(t)
}

func TestHiveRenameTableRejectsChangedMetadataAfterLock(t *testing.T) {
	mockClient := &mockHiveClient{}
	before := *testIcebergHiveTable1
	before.Parameters = maps.Clone(testIcebergHiveTable1.Parameters)
	after := before
	after.Parameters = maps.Clone(before.Parameters)
	after.Parameters[MetadataLocationKey] = "s3://warehouse/db/table/metadata/v2.metadata.json"

	mockClient.On("GetDatabase", mock.Anything, "target_database").
		Return(&hive_metastore.Database{Name: "target_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(&before, nil).Once()
	mockClient.On("Lock", mock.Anything, mock.MatchedBy(func(request *hive_metastore.LockRequest) bool {
		return len(request.Component) == 2 &&
			request.Component[0].Dbname == "target_database" && *request.Component[0].Tablename == "renamed" &&
			request.Component[1].Dbname == "test_database" && *request.Component[1].Tablename == "test_table"
	})).Return(&hive_metastore.LockResponse{Lockid: 2, State: hive_metastore.LockState_ACQUIRED}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(&after, nil).Once()
	mockClient.On("Unlock", mock.Anything, int64(2)).Return(nil).Once()
	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.RenameTable(
		context.Background(),
		TableIdentifier("test_database", "test_table"),
		TableIdentifier("target_database", "renamed"),
	)
	require.ErrorIs(t, err, table.ErrCommitFailed)
	mockClient.AssertNotCalled(t, "AlterTable", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mockClient.AssertExpectations(t)
}

func TestHiveRenameTableToExistingTable(t *testing.T) {
	mockClient := &mockHiveClient{}
	destination := *testIcebergHiveTable1
	destination.TableName = "renamed"
	destination.DbName = "target_database"

	mockClient.On("GetDatabase", mock.Anything, "target_database").
		Return(&hive_metastore.Database{Name: "target_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(testIcebergHiveTable1, nil).Twice()
	mockClient.On("Lock", mock.Anything, mock.Anything).
		Return(&hive_metastore.LockResponse{Lockid: 2, State: hive_metastore.LockState_ACQUIRED}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "target_database", "renamed").
		Return(&destination, nil).Once()
	mockClient.On("Unlock", mock.Anything, int64(2)).Return(nil).Once()
	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.RenameTable(
		context.Background(),
		TableIdentifier("test_database", "test_table"),
		TableIdentifier("target_database", "renamed"),
	)
	require.ErrorIs(t, err, catalog.ErrTableAlreadyExists)
	mockClient.AssertNotCalled(t, "AlterTable", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mockClient.AssertExpectations(t)
}

// TestHiveRenameTableDestinationCreatedConcurrently covers a destination that
// appears after the pre-check, e.g. from Hive DDL that skips the HMS locks: the
// metastore rejects AlterTable, and that must surface as ErrTableAlreadyExists.
func TestHiveRenameTableDestinationCreatedConcurrently(t *testing.T) {
	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "target_database").
		Return(&hive_metastore.Database{Name: "target_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(testIcebergHiveTable1, nil).Twice()
	mockClient.On("Lock", mock.Anything, mock.Anything).
		Return(&hive_metastore.LockResponse{Lockid: 2, State: hive_metastore.LockState_ACQUIRED}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "target_database", "renamed").
		Return(nil, errNoSuchObject).Once()
	mockClient.On("AlterTable", mock.Anything, "test_database", "test_table", mock.Anything).
		// Verbatim HMS InvalidOperationException text; isAlreadyExistsError matches
		// on the "already exists" substring, which is what the metastore emits.
		Return(errors.New("InvalidOperationException: new table target_database.renamed already exists")).Once()
	mockClient.On("Unlock", mock.Anything, int64(2)).Return(nil).Once()
	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.RenameTable(
		context.Background(),
		TableIdentifier("test_database", "test_table"),
		TableIdentifier("target_database", "renamed"),
	)
	require.ErrorIs(t, err, catalog.ErrTableAlreadyExists)
	mockClient.AssertExpectations(t)
}

func TestHivePurgeTable(t *testing.T) {
	assert := require.New(t)
	ctx := context.Background()
	tableLocation := filepath.Join(t.TempDir(), "warehouse", "test_database", "test_table")
	metadataLocation, dataFile := writeHivePurgeTableFiles(t, tableLocation)
	hiveTable := hivePurgeTable(metadataLocation, tableLocation)

	mockClient := &mockHiveClient{}
	expectImmediateTableLock(mockClient, 1)
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(hiveTable, nil).Twice()
	mockClient.On("DropTable", mock.Anything, "test_database", "test_table", false).
		Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	assert.NoError(hiveCatalog.PurgeTable(ctx, TableIdentifier("test_database", "test_table")))
	assert.NoFileExists(metadataLocation)
	assert.NoFileExists(dataFile)
	mockClient.AssertExpectations(t)
}

func TestHivePurgeTableSwallowsPurgeFilesError(t *testing.T) {
	assert := require.New(t)
	ctx := context.Background()
	const scheme = "hivepurgefail"
	var (
		dropCalled       atomic.Bool
		removeBeforeDrop atomic.Bool
		removeCalls      atomic.Int64
	)
	failingFS := failRemoveIO{
		MemFS: iceio.NewMemFS(),
		err:   errHivePurgeRemove,
		onRemove: func() {
			removeCalls.Add(1)
			if !dropCalled.Load() {
				removeBeforeDrop.Store(true)
			}
		},
	}
	iceio.Unregister(scheme)
	iceio.Register(scheme, func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
		return failingFS, nil
	})
	t.Cleanup(func() { iceio.Unregister(scheme) })

	tableLocation := scheme + "://bucket/test_database/test_table"
	metadataLocation := tableLocation + "/metadata/v1.metadata.json"
	dataFile := tableLocation + "/data/file.parquet"
	writeHivePurgeTableMetadata(t, failingFS, tableLocation, metadataLocation, nil)
	assert.NoError(failingFS.WriteFile(context.Background(), dataFile, []byte("data")))
	hiveTable := hivePurgeTable(metadataLocation, tableLocation)

	mockClient := &mockHiveClient{}
	expectImmediateTableLock(mockClient, 1)
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(hiveTable, nil).Twice()
	mockClient.On("DropTable", mock.Anything, "test_database", "test_table", false).
		Run(func(mock.Arguments) {
			dropCalled.Store(true)
		}).Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	assert.NoError(hiveCatalog.PurgeTable(ctx, TableIdentifier("test_database", "test_table")))
	assert.True(dropCalled.Load())
	assert.Positive(removeCalls.Load())
	assert.False(removeBeforeDrop.Load(), "PurgeTable should drop the catalog entry before removing files")
	file, err := failingFS.Open(context.Background(), dataFile)
	assert.NoError(err, "data file should remain when FileIO remove fails")
	assert.NotNil(file)
	assert.NoError(file.Close())
	mockClient.AssertExpectations(t)
}

func TestHivePurgeTableRefusesRootManifest(t *testing.T) {
	metadata, err := os.ReadFile("../../table/testdata/TableMetadataV4RootManifest.json")
	require.NoError(t, err)
	metadataLocation := filepath.Join(t.TempDir(), "v1.metadata.json")
	require.NoError(t, os.WriteFile(metadataLocation, metadata, 0o644))

	// The mock has no lock or DropTable, so dropping the table fails the test.
	mockClient := &mockHiveClient{}
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(hivePurgeTable(metadataLocation, filepath.Dir(metadataLocation)), nil)
	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err = hiveCatalog.PurgeTable(t.Context(), TableIdentifier("test_database", "test_table"))
	require.ErrorIs(t, err, iceberg.ErrNotImplemented)
	require.FileExists(t, metadataLocation)
}

func TestHivePurgeTableWithGCDisabled(t *testing.T) {
	assert := require.New(t)
	ctx := context.Background()
	tableLocation := filepath.Join(t.TempDir(), "warehouse", "test_database", "test_table")
	metadataLocation, dataFile := writeHivePurgeTableFilesWithProperties(
		t, tableLocation, iceberg.Properties{"gc.enabled": "false"},
	)
	hiveTable := hivePurgeTable(metadataLocation, tableLocation)

	mockClient := &mockHiveClient{}
	expectImmediateTableLock(mockClient, 1)
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(hiveTable, nil).Twice()
	mockClient.On("DropTable", mock.Anything, "test_database", "test_table", false).
		Return(nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	assert.NoError(hiveCatalog.PurgeTable(ctx, TableIdentifier("test_database", "test_table")))
	assert.NoFileExists(metadataLocation)
	assert.FileExists(dataFile)
	mockClient.AssertExpectations(t)
}

type failRemoveIO struct {
	*iceio.MemFS
	err      error
	onRemove func()
}

func (f failRemoveIO) Remove(context.Context, string) error {
	if f.onRemove != nil {
		f.onRemove()
	}

	return f.err
}

func hivePurgeTable(metadataLocation, tableLocation string) *hive_metastore.Table {
	return &hive_metastore.Table{
		TableName: "test_table",
		DbName:    "test_database",
		TableType: TableTypeExternalTable,
		Parameters: map[string]string{
			TableTypeKey:        TableTypeIceberg,
			MetadataLocationKey: metadataLocation,
			ExternalKey:         "TRUE",
			"storage_handler":   "org.apache.iceberg.mr.hive.HiveIcebergStorageHandler",
		},
		Sd: &hive_metastore.StorageDescriptor{
			Location: tableLocation,
		},
	}
}

func writeHivePurgeTableFiles(t *testing.T, tableLocation string) (metadataLocation, dataFile string) {
	return writeHivePurgeTableFilesWithProperties(t, tableLocation, nil)
}

func writeHivePurgeTableFilesWithProperties(
	t *testing.T,
	tableLocation string,
	props iceberg.Properties,
) (metadataLocation, dataFile string) {
	t.Helper()
	metadataLocation = filepath.Join(tableLocation, "metadata", "v1.metadata.json")
	dataFile = filepath.Join(tableLocation, "data", "file.parquet")
	writeHivePurgeTableMetadata(t, iceio.LocalFS{}, tableLocation, metadataLocation, props)
	writer, err := iceio.LocalFS{}.Create(context.Background(), dataFile)
	require.NoError(t, err)
	_, err = writer.Write([]byte("data"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	return metadataLocation, dataFile
}

func writeHivePurgeTableMetadata(
	t *testing.T,
	fs iceio.WriteFileIO,
	tableLocation,
	metadataLocation string,
	props iceberg.Properties,
) {
	t.Helper()
	schema := iceberg.NewSchema(1, iceberg.NestedField{
		ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String, Required: true,
	})
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, tableLocation, props)
	require.NoError(t, err)
	require.NoError(t, cataloginternal.WriteTableMetadata(context.Background(), meta, fs, metadataLocation, table.MetadataCompressionCodecNone))
}

func TestHiveDropTableNotExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	expectImmediateTableLock(mockClient, 1)

	mockClient.On("GetTable", mock.Anything, "test_database", "nonexistent").
		Return(nil, errNoSuchObject).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.DropTable(context.TODO(), TableIdentifier("test_database", "nonexistent"))
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrNoSuchTable))

	mockClient.AssertExpectations(t)
}

func TestHiveDropTableNonIceberg(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	expectImmediateTableLock(mockClient, 1)

	mockClient.On("GetTable", mock.Anything, "test_database", "other_table").
		Return(testNonIcebergHiveTable, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	err := hiveCatalog.DropTable(context.TODO(), TableIdentifier("test_database", "other_table"))
	assert.Error(err)
	assert.Contains(err.Error(), "is not an Iceberg table")

	mockClient.AssertExpectations(t)
}

func TestHiveCatalogType(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	assert.Equal(catalog.Hive, hiveCatalog.CatalogType())
}

func TestHiveCreateTableConflictsWithView(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	// A view already exists with the same identifier.
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(testIcebergHiveView, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.CreateTable(
		context.TODO(),
		TableIdentifier("test_database", "test_table"),
		testSchema,
	)
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrViewAlreadyExists))

	mockClient.AssertExpectations(t)
}

func TestConstructHiveTablePreservesReservedParameters(t *testing.T) {
	assert := require.New(t)

	metadataLocation := "s3://bucket/test_table/metadata/v2.metadata.json"
	hiveTbl := constructHiveTable(
		"test_database",
		"test_table",
		"s3://bucket/test_table",
		metadataLocation,
		testSchema,
		map[string]string{
			TableTypeKey:                 "HIVE",
			MetadataLocationKey:          "s3://wrong-bucket/metadata.json",
			PreviousMetadataLocationKey:  "s3://wrong-bucket/previous.metadata.json",
			ExternalKey:                  "FALSE",
			StorageHandlerKey:            "wrong.StorageHandler",
			GCEnabledKey:                 "false",
			"write.metadata.compression": "gzip",
		},
	)

	assert.Equal(TableTypeExternalTable, hiveTbl.TableType)
	assert.Equal(TableTypeIceberg, hiveTbl.Parameters[TableTypeKey])
	assert.Equal(metadataLocation, hiveTbl.Parameters[MetadataLocationKey])
	assert.NotContains(hiveTbl.Parameters, PreviousMetadataLocationKey)
	assert.Equal("TRUE", hiveTbl.Parameters[ExternalKey])
	assert.Equal(IcebergStorageHandler, hiveTbl.Parameters[StorageHandlerKey])
	assert.Equal("false", hiveTbl.Parameters[ExternalTablePurgeKey])
	assert.Equal("gzip", hiveTbl.Parameters["write.metadata.compression"])
}

func TestUpdateHiveTableForCommitSynchronizesMetadata(t *testing.T) {
	currentProps := iceberg.Properties{
		"changed":    "old",
		"removed":    "value",
		GCEnabledKey: "false",
	}
	existing := constructHiveTable(
		"test_database",
		"test_table",
		"s3://bucket/old-location",
		"s3://bucket/old-location/metadata/v1.metadata.json",
		testSchema,
		currentProps,
	)
	existing.Parameters["hms-owned"] = "keep"
	existing.Sd.Parameters = map[string]string{"sd-owned": "keep"}
	existing.Sd.SerdeInfo.Parameters = map[string]string{"serde-owned": "keep"}
	originalParameters := maps.Clone(existing.Parameters)
	originalStorageDescriptor := *existing.Sd
	originalStorageDescriptor.Parameters = maps.Clone(existing.Sd.Parameters)
	originalSerdeParameters := maps.Clone(existing.Sd.SerdeInfo.Parameters)

	newSchema := iceberg.NewSchema(
		1,
		iceberg.NestedField{ID: 1, Name: "renamed", Type: iceberg.PrimitiveTypes.String},
	)
	newProps := iceberg.Properties{
		"changed":                   "new",
		"added":                     "value",
		GCEnabledKey:                "true",
		TableTypeKey:                "HIVE",
		MetadataLocationKey:         "s3://wrong/metadata.json",
		PreviousMetadataLocationKey: "s3://wrong/previous.json",
		ExternalKey:                 "FALSE",
		StorageHandlerKey:           "wrong.StorageHandler",
	}
	current, err := table.NewMetadata(
		testSchema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		"s3://bucket/old-location", currentProps,
	)
	require.NoError(t, err)
	staged, err := table.NewMetadata(
		newSchema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		"s3://bucket/new-location", newProps,
	)
	require.NoError(t, err)

	updated := updateHiveTableForCommit(
		existing,
		current,
		staged,
		"s3://bucket/new-location/metadata/v2.metadata.json",
	)

	require.Equal(t, "new", updated.Parameters["changed"])
	require.Equal(t, "value", updated.Parameters["added"])
	require.NotContains(t, updated.Parameters, "removed")
	require.Equal(t, "keep", updated.Parameters["hms-owned"])
	require.Equal(t, TableTypeIceberg, updated.Parameters[TableTypeKey])
	require.Equal(t, "TRUE", updated.Parameters[ExternalKey])
	require.Equal(t, IcebergStorageHandler, updated.Parameters[StorageHandlerKey])
	require.Equal(t, "true", updated.Parameters[ExternalTablePurgeKey])
	require.Equal(t, "s3://bucket/old-location/metadata/v1.metadata.json", updated.Parameters[PreviousMetadataLocationKey])
	require.Equal(t, "s3://bucket/new-location/metadata/v2.metadata.json", updated.Parameters[MetadataLocationKey])
	require.Equal(t, "s3://bucket/new-location", updated.Sd.Location)
	require.Equal(t, schemaToHiveColumns(newSchema), updated.Sd.Cols)
	require.Equal(t, originalStorageDescriptor.InputFormat, updated.Sd.InputFormat)
	require.Equal(t, originalStorageDescriptor.OutputFormat, updated.Sd.OutputFormat)
	require.Equal(t, originalStorageDescriptor.SerdeInfo, updated.Sd.SerdeInfo)
	require.NotSame(t, existing.Sd.SerdeInfo, updated.Sd.SerdeInfo)
	require.Equal(t, originalStorageDescriptor.Parameters, updated.Sd.Parameters)
	updated.Sd.Parameters["sd-owned"] = "updated"
	require.Equal(t, "keep", existing.Sd.Parameters["sd-owned"])
	updated.Sd.SerdeInfo.Parameters["serde-owned"] = "updated"
	require.Equal(t, "keep", existing.Sd.SerdeInfo.Parameters["serde-owned"])

	require.Equal(t, originalParameters, existing.Parameters)
	require.Equal(t, originalStorageDescriptor, *existing.Sd)
	require.Equal(t, originalSerdeParameters, existing.Sd.SerdeInfo.Parameters)
}

func TestUpdateHiveTableForCommitBuildsMissingStorageDescriptor(t *testing.T) {
	current, err := table.NewMetadata(
		testSchema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		"s3://bucket/old-location", nil,
	)
	require.NoError(t, err)
	staged, err := table.NewMetadata(
		testSchema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		"s3://bucket/new-location", nil,
	)
	require.NoError(t, err)
	existing := &hive_metastore.Table{
		DbName: "test_database", TableName: "test_table",
		Parameters: map[string]string{MetadataLocationKey: "old-metadata.json"},
	}

	updated := updateHiveTableForCommit(existing, current, staged, "new-metadata.json")

	require.Equal(t, buildIcebergStorageDescriptor(staged.Location(), staged.CurrentSchema()), updated.Sd)
	require.Nil(t, existing.Sd)
}

func TestSchemaToHiveColumnsHandlesNilSchema(t *testing.T) {
	require.Nil(t, schemaToHiveColumns(nil))
}

func TestConstructHiveViewTablePreservesReservedParameters(t *testing.T) {
	assert := require.New(t)

	metadataLocation := "s3://bucket/test_view/metadata/v2.metadata.json"
	hiveTbl := constructHiveViewTable(
		"test_database",
		"test_view",
		"s3://bucket/test_view",
		metadataLocation,
		testSchema,
		"SELECT 1 AS col",
		map[string]string{
			TableTypeKey:                TableTypeIceberg,
			MetadataLocationKey:         "s3://wrong-bucket/metadata.json",
			PreviousMetadataLocationKey: "s3://wrong-bucket/previous.metadata.json",
			ExternalKey:                 "FALSE",
			"owner":                     "alice",
		},
	)

	assert.Equal(TableTypeVirtualView, hiveTbl.TableType)
	assert.Equal(TableTypeIcebergView, hiveTbl.Parameters[TableTypeKey])
	assert.Equal(metadataLocation, hiveTbl.Parameters[MetadataLocationKey])
	assert.NotContains(hiveTbl.Parameters, PreviousMetadataLocationKey)
	assert.Equal("TRUE", hiveTbl.Parameters[ExternalKey])
	assert.Equal("alice", hiveTbl.Parameters["owner"])
}

func TestHiveRegisterTableNoSuchNamespace(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "missing_db").
		Return(nil, errNoSuchObject).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.RegisterTable(
		context.TODO(),
		TableIdentifier("missing_db", "t"),
		"s3://bucket/metadata/v1.metadata.json",
	)
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrNoSuchNamespace))

	mockClient.AssertExpectations(t)
}

func TestHiveRegisterTableConflictsWithView(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").
		Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(testIcebergHiveView, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.RegisterTable(
		context.TODO(),
		TableIdentifier("test_database", "test_table"),
		"s3://bucket/metadata/v1.metadata.json",
	)
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrViewAlreadyExists))

	mockClient.AssertExpectations(t)
}

func TestHiveRegisterTableAlreadyExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").
		Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(nil, errNoSuchObject).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").
		Return(testIcebergHiveTable1, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.RegisterTable(
		context.TODO(),
		TableIdentifier("test_database", "test_table"),
		"s3://bucket/metadata/v1.metadata.json",
	)
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrTableAlreadyExists))

	mockClient.AssertExpectations(t)
}

func TestHiveRegisterTableMetadataNotFound(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").
		Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "new_table").
		Return(nil, errNoSuchObject).Times(2)

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	_, err := hiveCatalog.RegisterTable(
		context.TODO(),
		TableIdentifier("test_database", "new_table"),
		"s3://nonexistent-bucket/metadata/metadata.json",
	)
	assert.Error(err)
	assert.Contains(err.Error(), "failed to read table metadata from s3://nonexistent-bucket/metadata/metadata.json")

	mockClient.AssertNotCalled(t, "CreateTable", mock.Anything, mock.Anything)
	mockClient.AssertExpectations(t)
}

func TestHiveRegisterTableSuccess(t *testing.T) {
	assert := require.New(t)

	metaPath, err := filepath.Abs(filepath.Join("..", "..", "table", "testdata", "TableMetadataV2Valid.json"))
	assert.NoError(err)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").
		Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "reg_table").
		Return(nil, errNoSuchObject).Times(2)

	mockClient.On("CreateTable", mock.Anything, mock.MatchedBy(func(ht *hive_metastore.Table) bool {
		return ht.DbName == "test_database" && ht.TableName == "reg_table" &&
			ht.Parameters[MetadataLocationKey] == metaPath &&
			strings.EqualFold(ht.Parameters[TableTypeKey], TableTypeIceberg)
	})).Return(nil).Once()

	hiveTblForLoad := &hive_metastore.Table{
		TableName: "reg_table",
		DbName:    "test_database",
		TableType: TableTypeExternalTable,
		Parameters: map[string]string{
			TableTypeKey:        TableTypeIceberg,
			MetadataLocationKey: metaPath,
		},
		Sd: &hive_metastore.StorageDescriptor{
			Location: "s3://bucket/test/location",
		},
	}

	mockClient.On("GetTable", mock.Anything, "test_database", "reg_table").
		Return(hiveTblForLoad, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	// TODO: should we drop table here

	tbl, err := hiveCatalog.RegisterTable(
		context.TODO(),
		TableIdentifier("test_database", "reg_table"),
		metaPath,
	)
	assert.NoError(err)
	assert.NotNil(tbl)
	assert.Equal(metaPath, tbl.MetadataLocation())

	mockClient.AssertExpectations(t)
}

func TestHiveRegisterTablePreservesCreateError(t *testing.T) {
	metaPath, err := filepath.Abs(filepath.Join("..", "..", "table", "testdata", "TableMetadataV2Valid.json"))
	require.NoError(t, err)

	tests := []struct {
		name      string
		createErr error
	}{
		{name: "metastore failure", createErr: errors.New("metastore unavailable")},
		{name: "canceled context", createErr: context.Canceled},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mockClient := &mockHiveClient{}
			mockClient.On("GetDatabase", mock.Anything, "test_database").
				Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
			mockClient.On("GetTable", mock.Anything, "test_database", "reg_table").
				Return(nil, errNoSuchObject).Times(2)
			mockClient.On("CreateTable", mock.Anything, mock.AnythingOfType("*hive_metastore.Table")).
				Return(test.createErr).Once()

			hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})
			_, err := hiveCatalog.RegisterTable(context.Background(), TableIdentifier("test_database", "reg_table"), metaPath)
			require.ErrorContains(t, err, "failed to register table test_database.reg_table")
			require.ErrorIs(t, err, test.createErr)
			mockClient.AssertExpectations(t)
		})
	}
}

func TestHiveCheckViewExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetTable", mock.Anything, "test_database", "test_view").
		Return(testIcebergHiveView, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	exists, err := hiveCatalog.CheckViewExists(context.TODO(), TableIdentifier("test_database", "test_view"))
	assert.NoError(err)
	assert.True(exists)

	mockClient.AssertExpectations(t)
}

func TestHiveCheckViewNotExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetTable", mock.Anything, "test_database", "nonexistent_view").
		Return(nil, errNoSuchObject).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	exists, err := hiveCatalog.CheckViewExists(context.TODO(), TableIdentifier("test_database", "nonexistent_view"))
	assert.NoError(err)
	assert.False(exists)

	mockClient.AssertExpectations(t)
}

func TestHiveListViews(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	// One Iceberg view and one non-Iceberg table.
	mockClient.On("GetTables", mock.Anything, "test_database", "*").
		Return([]string{"test_view", "other_table"}, nil).Once()

	mockClient.On("GetDatabase", mock.Anything, "test_database").
		Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()

	mockClient.On("GetTable", mock.Anything, "test_database", "test_view").
		Return(testIcebergHiveView, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "other_table").
		Return(testNonIcebergHiveTable, nil).Once()

	hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

	iter := hiveCatalog.ListViews(context.TODO(), DatabaseIdentifier("test_database"))

	var (
		lastErr error
		views   []table.Identifier
	)

	for v, err := range iter {
		if err != nil {
			lastErr = err

			break
		}
		views = append(views, v)
	}

	assert.NoError(lastErr)
	assert.Len(views, 1)
	assert.Equal(TableIdentifier("test_database", "test_view"), views[0])

	mockClient.AssertExpectations(t)
}

func TestHiveListViewsHandlesObjectLoadingErrors(t *testing.T) {
	t.Run("skips concurrently deleted views", func(t *testing.T) {
		mockClient := &mockHiveClient{}
		mockClient.On("GetTables", mock.Anything, "test_database", "*").Return([]string{"deleted", "test_view"}, nil).Once()
		mockClient.On("GetDatabase", mock.Anything, "test_database").Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", "deleted").Return(nil, errNoSuchObject).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", "test_view").Return(testIcebergHiveView, nil).Once()

		var views []table.Identifier
		for identifier, err := range NewCatalogWithClient(mockClient, iceberg.Properties{}).ListViews(context.Background(), DatabaseIdentifier("test_database")) {
			require.NoError(t, err)
			views = append(views, identifier)
		}
		require.Equal(t, []table.Identifier{TableIdentifier("test_database", "test_view")}, views)
		mockClient.AssertExpectations(t)
	})

	t.Run("propagates operational failures", func(t *testing.T) {
		loadErr := errors.New("metastore host not found")
		mockClient := &mockHiveClient{}
		mockClient.On("GetTables", mock.Anything, "test_database", "*").Return([]string{"deleted", "broken", "test_view"}, nil).Once()
		mockClient.On("GetDatabase", mock.Anything, "test_database").Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", "deleted").Return(nil, errNoSuchObject).Once()
		mockClient.On("GetTable", mock.Anything, "test_database", "broken").Return(nil, loadErr).Once()

		var gotErr error
		for identifier, err := range NewCatalogWithClient(mockClient, iceberg.Properties{}).ListViews(context.Background(), DatabaseIdentifier("test_database")) {
			if err != nil {
				require.Equal(t, table.Identifier{}, identifier)
				gotErr = err

				break
			}
		}
		require.ErrorIs(t, gotErr, loadErr)
		require.ErrorContains(t, gotErr, "failed to load view test_database.broken while listing")
		mockClient.AssertNumberOfCalls(t, "GetTable", 2)
		mockClient.AssertExpectations(t)
	})
}

func TestHiveLoadView(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}

	mockClient.On("GetTable", mock.Anything, "test_database", "test_view").
		Return(testIcebergHiveView, nil).Once()

	// Metadata location in the fixture is s3://... which we cannot load in unit tests.
	// We only assert that LoadView returns an error when the metadata is unreachable.
	props := iceberg.Properties{
		"warehouse": "file:///tmp",
	}
	hiveCatalog := NewCatalogWithClient(mockClient, props)

	_, err := hiveCatalog.LoadView(context.TODO(), TableIdentifier("test_database", "test_view"))
	assert.Error(err)

	mockClient.AssertExpectations(t)
}

func TestIsIcebergTable(t *testing.T) {
	tests := []struct {
		name     string
		table    *hive_metastore.Table
		expected bool
	}{
		{
			name:     "iceberg table uppercase",
			table:    testIcebergHiveTable1,
			expected: true,
		},
		{
			name: "iceberg table lowercase",
			table: &hive_metastore.Table{
				Parameters: map[string]string{TableTypeKey: "iceberg"},
			},
			expected: true,
		},
		{
			name: "iceberg table mixed case",
			table: &hive_metastore.Table{
				Parameters: map[string]string{TableTypeKey: "IcEbErG"},
			},
			expected: true,
		},
		{
			name:     "non-iceberg table",
			table:    testNonIcebergHiveTable,
			expected: false,
		},
		{
			name:     "nil table",
			table:    nil,
			expected: false,
		},
		{
			name:     "table without parameters",
			table:    &hive_metastore.Table{},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert := require.New(t)
			assert.Equal(tt.expected, isIcebergTable(tt.table))
		})
	}
}

func TestIsIcebergView(t *testing.T) {
	tests := []struct {
		name     string
		table    *hive_metastore.Table
		expected bool
	}{
		{
			name:     "iceberg view",
			table:    testIcebergHiveView,
			expected: true,
		},
		{
			name: "iceberg view mixed case",
			table: &hive_metastore.Table{
				TableName: "test_view_mixed",
				DbName:    "test_database",
				TableType: "virtual_view",
				Parameters: map[string]string{
					TableTypeKey: "IcEbErG_ViEw",
				},
			},
			expected: true,
		},
		{
			name: "non-virtual-table-type",
			table: &hive_metastore.Table{
				TableName: "not_view",
				DbName:    "test_database",
				TableType: TableTypeExternalTable,
				Parameters: map[string]string{
					TableTypeKey: TableTypeIcebergView,
				},
			},
			expected: false,
		},
		{
			name:     "nil table",
			table:    nil,
			expected: false,
		},
		{
			name:     "no parameters",
			table:    &hive_metastore.Table{TableType: TableTypeVirtualView},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert := require.New(t)
			assert.Equal(tt.expected, isIcebergView(tt.table))
		})
	}
}

func TestIcebergTypeToHiveType(t *testing.T) {
	tests := []struct {
		name         string
		icebergType  iceberg.Type
		expectedHive string
	}{
		{"boolean", iceberg.PrimitiveTypes.Bool, "boolean"},
		{"int32", iceberg.PrimitiveTypes.Int32, "int"},
		{"int64", iceberg.PrimitiveTypes.Int64, "bigint"},
		{"float32", iceberg.PrimitiveTypes.Float32, "float"},
		{"float64", iceberg.PrimitiveTypes.Float64, "double"},
		{"date", iceberg.PrimitiveTypes.Date, "date"},
		{"time", iceberg.PrimitiveTypes.Time, "string"},
		{"timestamp", iceberg.PrimitiveTypes.Timestamp, "timestamp"},
		{"timestamptz", iceberg.PrimitiveTypes.TimestampTz, "timestamp"},
		{"string", iceberg.PrimitiveTypes.String, "string"},
		{"uuid", iceberg.PrimitiveTypes.UUID, "string"},
		{"binary", iceberg.PrimitiveTypes.Binary, "binary"},
		{"decimal", iceberg.MustDecimalTypeOf(10, 2), "decimal(10,2)"},
		{"fixed", iceberg.MustFixedTypeOf(16), "binary(16)"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert := require.New(t)
			assert.Equal(tt.expectedHive, icebergTypeToHiveType(tt.icebergType))
		})
	}
}

func TestSchemaToHiveColumns(t *testing.T) {
	assert := require.New(t)

	columns := schemaToHiveColumns(testSchema)
	assert.Len(columns, 3)

	// Check first column
	assert.Equal("foo", columns[0].Name)
	assert.Equal("string", columns[0].Type)

	// Check second column
	assert.Equal("bar", columns[1].Name)
	assert.Equal("int", columns[1].Type)

	// Check third column
	assert.Equal("baz", columns[2].Name)
	assert.Equal("boolean", columns[2].Type)
}

func TestUpdateNamespaceProperties(t *testing.T) {
	tests := []struct {
		name        string
		initial     map[string]string
		updates     map[string]string
		removals    []string
		expected    catalog.PropertiesUpdateSummary
		shouldError bool
	}{
		{
			name: "Overlapping removals and updates",
			initial: map[string]string{
				"key1": "value1",
				"key2": "value2",
			},
			updates: map[string]string{
				"key1": "new_value1",
			},
			removals:    []string{"key1"},
			shouldError: true,
		},
		{
			name: "Happy path with updates and removals",
			initial: map[string]string{
				"key1": "value1",
				"key2": "value2",
				"key4": "value4",
			},
			updates: map[string]string{
				"key2": "new_value2",
			},
			removals: []string{"key4"},
			expected: catalog.PropertiesUpdateSummary{
				Removed: []string{"key4"},
				Updated: []string{"key2"},
				Missing: []string{},
			},
			shouldError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert := require.New(t)

			mockClient := &mockHiveClient{}

			mockClient.On("GetDatabase", mock.Anything, "test_namespace").
				Return(&hive_metastore.Database{
					Name:       "test_namespace",
					Parameters: tt.initial,
				}, nil).Once()

			if !tt.shouldError {
				mockClient.On("AlterDatabase", mock.Anything, "test_namespace", mock.Anything).
					Return(nil).Once()
			}

			hiveCatalog := NewCatalogWithClient(mockClient, iceberg.Properties{})

			summary, err := hiveCatalog.UpdateNamespaceProperties(context.TODO(), DatabaseIdentifier("test_namespace"), tt.removals, tt.updates)
			if tt.shouldError {
				assert.Error(err)
			} else {
				assert.NoError(err)
				assert.ElementsMatch(tt.expected.Removed, summary.Removed)
				assert.ElementsMatch(tt.expected.Updated, summary.Updated)
				assert.ElementsMatch(tt.expected.Missing, summary.Missing)
			}
		})
	}
}

func TestIdentifierValidation(t *testing.T) {
	t.Run("valid table identifier", func(t *testing.T) {
		assert := require.New(t)
		db, tbl, err := identifierToTableName([]string{"database", "table"})
		assert.NoError(err)
		assert.Equal("database", db)
		assert.Equal("table", tbl)
	})

	t.Run("invalid table identifier - too short", func(t *testing.T) {
		assert := require.New(t)
		_, _, err := identifierToTableName([]string{"database"})
		assert.Error(err)
	})

	t.Run("invalid table identifier - too long", func(t *testing.T) {
		assert := require.New(t)
		_, _, err := identifierToTableName([]string{"a", "b", "c"})
		assert.Error(err)
	})

	t.Run("valid database identifier", func(t *testing.T) {
		assert := require.New(t)
		db, err := identifierToDatabase([]string{"database"})
		assert.NoError(err)
		assert.Equal("database", db)
	})

	t.Run("invalid database identifier", func(t *testing.T) {
		assert := require.New(t)
		_, err := identifierToDatabase([]string{"a", "b"})
		assert.Error(err)
	})
}

func TestCreateView_NamespaceNotFound(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "missing_db").
		Return(nil, errNoSuchObject).Once()

	cat := NewCatalogWithClient(mockClient, iceberg.Properties{})

	ver, _ := view.NewVersionFromSQL(1, 0, view.Representation{SQL: "SELECT 1", Dialect: "hive"}, table.Identifier{"missing_db"})
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	_, err := cat.CreateView(context.Background(), TableIdentifier("missing_db", "v1"), ver, schema, catalog.WithViewLocation("file:///tmp/loc"))
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrNoSuchNamespace))

	mockClient.AssertExpectations(t)
}

func TestCreateView_ViewAlreadyExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "test_view").Return(testIcebergHiveView, nil).Once()

	cat := NewCatalogWithClient(mockClient, iceberg.Properties{})

	ver, _ := view.NewVersionFromSQL(1, 0, view.Representation{SQL: "SELECT 1", Dialect: "hive"}, table.Identifier{"test_database"})
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	_, err := cat.CreateView(context.Background(), TableIdentifier("test_database", "test_view"), ver, schema, catalog.WithViewLocation("file:///tmp/loc"))
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrViewAlreadyExists))

	mockClient.AssertExpectations(t)
}

func TestCreateView_TableAlreadyExists(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	// Called twice: once for CheckViewExists and once for CheckTableExists.
	mockClient.On("GetTable", mock.Anything, "test_database", "test_table").Return(testIcebergHiveTable1, nil).Twice()

	cat := NewCatalogWithClient(mockClient, iceberg.Properties{})

	ver, _ := view.NewVersionFromSQL(1, 0, view.Representation{SQL: "SELECT 1", Dialect: "hive"}, table.Identifier{"test_database"})
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	_, err := cat.CreateView(context.Background(), TableIdentifier("test_database", "test_table"), ver, schema, catalog.WithViewLocation("file:///tmp/loc"))
	assert.Error(err)
	assert.True(errors.Is(err, catalog.ErrTableAlreadyExists))

	mockClient.AssertExpectations(t)
}

func TestCreateView_InvalidIdentifier(t *testing.T) {
	cat := NewCatalogWithClient(&mockHiveClient{}, iceberg.Properties{})
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	for _, ident := range []table.Identifier{nil, {}, {"only_db"}} {
		ver, err := view.NewVersionFromSQL(1, 0, view.Representation{SQL: "SELECT 1", Dialect: "hive"}, table.Identifier{"db"})
		require.NoError(t, err)
		_, err = cat.CreateView(context.Background(), ident, ver, schema)
		require.ErrorIs(t, err, catalog.ErrNoSuchView)
		require.NotErrorIs(t, err, catalog.ErrNoSuchTable)
		_, err = cat.LoadView(context.Background(), ident)
		require.ErrorIs(t, err, catalog.ErrNoSuchView)
		require.NotErrorIs(t, err, catalog.ErrNoSuchTable)
		require.ErrorIs(t, cat.DropView(context.Background(), ident), catalog.ErrNoSuchView)
		_, err = cat.CheckViewExists(context.Background(), ident)
		require.ErrorIs(t, err, catalog.ErrNoSuchView)
		require.NotErrorIs(t, err, catalog.ErrNoSuchTable)
	}
}

func TestCreateView_Success(t *testing.T) {
	assert := require.New(t)

	dir := t.TempDir()
	loc := "file://" + filepath.ToSlash(dir) + "/view_loc"

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "new_view").Return(nil, errNoSuchObject).Twice() // CheckViewExists and CheckTableExists
	mockClient.On("CreateTable", mock.Anything, mock.MatchedBy(func(tbl *hive_metastore.Table) bool {
		return tbl != nil && tbl.TableType == TableTypeVirtualView &&
			tbl.Parameters != nil && tbl.Parameters[TableTypeKey] == TableTypeIcebergView &&
			tbl.Parameters[MetadataLocationKey] != "" &&
			tbl.ViewOriginalText == "SELECT 1 AS col" && tbl.ViewExpandedText == "SELECT 1 AS col"
	})).Return(nil).Once()

	cat := NewCatalogWithClient(mockClient, iceberg.Properties{})

	ver, err := view.NewVersionFromSQL(1, 0, view.Representation{SQL: "SELECT 1 AS col", Dialect: "hive"}, table.Identifier{"test_database"})
	assert.NoError(err)
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	v, err := cat.CreateView(context.Background(), TableIdentifier("test_database", "new_view"), ver, schema, catalog.WithViewLocation(loc))
	assert.NoError(err)
	assert.NotNil(v)
	assert.Equal(table.Identifier{"test_database", "new_view"}, v.Identifier())

	mockClient.AssertExpectations(t)
}

func TestCreateViewDoesNotPersistCatalogProperties(t *testing.T) {
	assert := require.New(t)

	dir := t.TempDir()
	loc := "file://" + filepath.ToSlash(filepath.Join(dir, "view_loc"))
	catalogProps := iceberg.Properties{
		"uri":                  "thrift://hive.example:9083",
		"s3.secret-access-key": "catalog-secret",
		"s3.session-token":     "catalog-session-token",
		"s3.endpoint":          "https://storage.example",
	}
	viewProps := iceberg.Properties{"custom.view.property": "visible"}

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "safe_view").Return(nil, errNoSuchObject).Twice()
	mockClient.On("CreateTable", mock.Anything, mock.Anything).Return(nil).Once()

	cat := NewCatalogWithClient(mockClient, catalogProps)
	ver, err := view.NewVersionFromSQL(1, 0, view.Representation{SQL: "SELECT 1 AS col", Dialect: "hive"}, table.Identifier{"test_database"})
	assert.NoError(err)
	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	created, err := cat.CreateView(context.Background(), TableIdentifier("test_database", "safe_view"), ver, schema,
		catalog.WithViewLocation(loc), catalog.WithViewProperties(viewProps))
	assert.NoError(err)

	metadata, err := os.ReadFile(strings.TrimPrefix(created.MetadataLocation(), "file://"))
	assert.NoError(err)
	metadataJSON := string(metadata)
	assert.Contains(metadataJSON, "custom.view.property")
	assert.Contains(metadataJSON, "visible")
	for _, value := range []string{
		catalogProps["uri"],
		catalogProps["s3.secret-access-key"],
		catalogProps["s3.session-token"],
		catalogProps["s3.endpoint"],
	} {
		assert.NotContains(metadataJSON, value)
	}
	for _, key := range []string{"uri", "s3.secret-access-key", "s3.session-token", "s3.endpoint"} {
		assert.NotContains(metadataJSON, key)
	}

	mockClient.AssertExpectations(t)
}

func TestCreateViewKeepsCallerVersion(t *testing.T) {
	for _, tt := range []struct {
		name           string
		defaultCatalog string
	}{
		{name: "default catalog set", defaultCatalog: "prod"},
		{name: "default catalog unset"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert := require.New(t)

			loc := "file://" + filepath.ToSlash(filepath.Join(t.TempDir(), "view_loc"))
			mockClient := &mockHiveClient{}
			mockClient.On("GetDatabase", mock.Anything, "test_database").Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
			mockClient.On("GetTable", mock.Anything, "test_database", "multi_view").Return(nil, errNoSuchObject).Twice()
			mockClient.On("CreateTable", mock.Anything, mock.MatchedBy(func(tbl *hive_metastore.Table) bool {
				return tbl.ViewOriginalText == "SELECT hive_sql" && tbl.ViewExpandedText == "SELECT hive_sql"
			})).Return(nil).Once()

			opts := []view.VersionOpt{view.WithVersionSummary(view.VersionSummary{"engine-version": "1.0"})}
			if tt.defaultCatalog != "" {
				opts = append(opts, view.WithDefaultViewCatalog(tt.defaultCatalog))
			}
			ver, err := view.NewVersion(1, 0, []view.Representation{
				view.NewRepresentation(view.Representation{SQL: "SELECT trino_sql", Dialect: "trino"}),
				view.NewRepresentation(view.Representation{SQL: "SELECT hive_sql", Dialect: "hive"}),
			}, table.Identifier{"other_db"}, opts...)
			assert.NoError(err)
			schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Int32, Required: true})

			cat := NewCatalogWithClient(mockClient, iceberg.Properties{})
			created, err := cat.CreateView(context.Background(), TableIdentifier("test_database", "multi_view"), ver, schema,
				catalog.WithViewLocation(loc))
			assert.NoError(err)

			f, err := os.Open(strings.TrimPrefix(created.MetadataLocation(), "file://"))
			assert.NoError(err)
			defer f.Close()
			md, err := view.ParseMetadata(f)
			assert.NoError(err)

			got := md.CurrentVersion()
			assert.Equal(ver.Representations, got.Representations)
			assert.Equal(table.Identifier{"other_db"}, got.DefaultNamespace)
			assert.Equal(tt.defaultCatalog, got.DefaultCatalog)
			assert.Equal("1.0", got.Summary["engine-version"])

			mockClient.AssertExpectations(t)
		})
	}
}

func TestCreateView_VersionNoSQLRepresentation(t *testing.T) {
	assert := require.New(t)

	mockClient := &mockHiveClient{}
	mockClient.On("GetDatabase", mock.Anything, "test_database").Return(&hive_metastore.Database{Name: "test_database"}, nil).Once()
	mockClient.On("GetTable", mock.Anything, "test_database", "v1").Return(nil, errNoSuchObject).Twice()

	cat := NewCatalogWithClient(mockClient, iceberg.Properties{})

	ver, err := view.NewVersionFromSQL(1, 0, view.Representation{SQL: "SELECT 1", Dialect: "hive"}, table.Identifier{"test_database"})
	assert.NoError(err)
	ver.Representations = nil // no SQL representation

	schema := iceberg.NewSchema(1, iceberg.NestedField{ID: 1, Name: "col", Type: iceberg.PrimitiveTypes.Int32, Required: true})

	_, err = cat.CreateView(context.Background(), TableIdentifier("test_database", "v1"), ver, schema, catalog.WithViewLocation("file:///tmp/loc"))
	assert.Error(err)
	assert.Contains(err.Error(), "no representations")

	mockClient.AssertExpectations(t)
}

func TestTableOperationsRejectEmptyIdentifiers(t *testing.T) {
	ctx := context.Background()
	cat := NewCatalogWithClient(&mockHiveClient{}, iceberg.Properties{})
	valid := table.Identifier{"db", "table"}

	for _, ident := range []table.Identifier{nil, {}, {"table"}} {
		_, err := cat.CreateTable(ctx, ident, testSchema)
		require.ErrorIs(t, err, catalog.ErrNoSuchTable)
		_, err = cat.LoadTable(ctx, ident)
		require.ErrorIs(t, err, catalog.ErrNoSuchTable)
		_, _, err = cat.CommitTable(ctx, ident, nil, nil)
		require.ErrorIs(t, err, catalog.ErrNoSuchTable)
		require.ErrorIs(t, cat.DropTable(ctx, ident), catalog.ErrNoSuchTable)
		require.ErrorIs(t, cat.PurgeTable(ctx, ident), catalog.ErrNoSuchTable)
		_, err = cat.RenameTable(ctx, ident, valid)
		require.ErrorIs(t, err, catalog.ErrNoSuchTable)
		_, err = cat.RenameTable(ctx, valid, ident)
		require.ErrorIs(t, err, catalog.ErrNoSuchTable)
		_, err = cat.CheckTableExists(ctx, ident)
		require.ErrorIs(t, err, catalog.ErrNoSuchTable)
	}
}

func TestNewCatalogCancelledContext(t *testing.T) {
	// A reachable listener, so construction that ignores ctx succeeds.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	uri := "thrift://" + ln.Addr().String()

	_, err = NewCatalog(ctx, iceberg.Properties{URI: uri})
	require.ErrorIs(t, err, context.Canceled)

	_, err = catalog.Load(ctx, "hive", iceberg.Properties{"type": "hive", URI: uri})
	require.ErrorIs(t, err, context.Canceled)
}
