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

package glue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/awsconfig"
	"github.com/apache/iceberg-go/catalog"
	cataloginternal "github.com/apache/iceberg-go/catalog/internal"
	"github.com/apache/iceberg-go/internal/uuid"
	iceio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/awsdocs/aws-doc-sdk-examples/gov2/testtools"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

var errGluePurgeRemove = errors.New("glue purge remove failed")

func TestLoadAWSConfigRejectsIncompleteStaticCredentials(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		props iceberg.Properties
		err   string
	}{
		{"access key only", iceberg.Properties{AccessKeyID: "access"}, "glue.access-key-id and glue.secret-access-key must be configured together"},
		{"secret key only", iceberg.Properties{SecretAccessKey: "secret"}, "glue.access-key-id and glue.secret-access-key must be configured together"},
		{"session token only", iceberg.Properties{SessionToken: "token"}, "glue.session-token requires glue.access-key-id and glue.secret-access-key"},
		{"access key and token", iceberg.Properties{AccessKeyID: "access", SessionToken: "token"}, "glue.access-key-id and glue.secret-access-key must be configured together"},
		{"secret key and token", iceberg.Properties{SecretAccessKey: "secret", SessionToken: "token"}, "glue.access-key-id and glue.secret-access-key must be configured together"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := toAwsConfig(context.Background(), tt.props)
			require.ErrorContains(t, err, tt.err)
		})
	}

	cfg, err := toAwsConfig(context.Background(), iceberg.Properties{
		AccessKeyID: "access", SecretAccessKey: "secret", SessionToken: "token",
	})
	require.NoError(t, err)
	creds, err := cfg.Credentials.Retrieve(context.Background())
	require.NoError(t, err)
	require.Equal(t, "access", creds.AccessKeyID)
	require.Equal(t, "secret", creds.SecretAccessKey)
	require.Equal(t, "token", creds.SessionToken)
}

type mockGlueClient struct {
	mock.Mock
}

func (m *mockGlueClient) CreateTable(ctx context.Context, params *glue.CreateTableInput, optFns ...func(*glue.Options)) (*glue.CreateTableOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.CreateTableOutput), args.Error(1)
}

func (m *mockGlueClient) GetTable(ctx context.Context, params *glue.GetTableInput, optFns ...func(*glue.Options)) (*glue.GetTableOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.GetTableOutput), args.Error(1)
}

func (m *mockGlueClient) GetTables(ctx context.Context, params *glue.GetTablesInput, optFns ...func(*glue.Options)) (*glue.GetTablesOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.GetTablesOutput), args.Error(1)
}

func (m *mockGlueClient) DeleteTable(ctx context.Context, params *glue.DeleteTableInput, optFns ...func(*glue.Options)) (*glue.DeleteTableOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.DeleteTableOutput), args.Error(1)
}

func (m *mockGlueClient) GetDatabase(ctx context.Context, params *glue.GetDatabaseInput, optFns ...func(*glue.Options)) (*glue.GetDatabaseOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.GetDatabaseOutput), args.Error(1)
}

func (m *mockGlueClient) GetDatabases(ctx context.Context, params *glue.GetDatabasesInput, optFns ...func(*glue.Options)) (*glue.GetDatabasesOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.GetDatabasesOutput), args.Error(1)
}

func (m *mockGlueClient) CreateDatabase(ctx context.Context, params *glue.CreateDatabaseInput, optFns ...func(*glue.Options)) (*glue.CreateDatabaseOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.CreateDatabaseOutput), args.Error(1)
}

func (m *mockGlueClient) DeleteDatabase(ctx context.Context, params *glue.DeleteDatabaseInput, optFns ...func(*glue.Options)) (*glue.DeleteDatabaseOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.DeleteDatabaseOutput), args.Error(1)
}

func (m *mockGlueClient) UpdateDatabase(ctx context.Context, params *glue.UpdateDatabaseInput, optFns ...func(*glue.Options)) (*glue.UpdateDatabaseOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.UpdateDatabaseOutput), args.Error(1)
}

func (m *mockGlueClient) UpdateTable(ctx context.Context, params *glue.UpdateTableInput, optFns ...func(*glue.Options)) (*glue.UpdateTableOutput, error) {
	args := m.Called(ctx, params, optFns)

	return args.Get(0).(*glue.UpdateTableOutput), args.Error(1)
}

var testIcebergGlueTable1 = types.Table{
	Name:         aws.String("test_table"),
	DatabaseName: aws.String("test_database"),
	TableType:    aws.String("EXTERNAL_TABLE"),
	Parameters: map[string]string{
		tableParamTableType:        "ICEBERG",
		tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json",
	},
}

var testIcebergGlueTable2 = types.Table{
	Name:         aws.String("test_table2"),
	DatabaseName: aws.String("test_database"),
	TableType:    aws.String("EXTERNAL_TABLE"),
	Parameters: map[string]string{
		tableParamTableType:        "ICEBERG",
		tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc456-456.metadata.json",
	},
}

var testIcebergGlueTable3 = types.Table{
	Name:         aws.String("test_table3"),
	DatabaseName: aws.String("test_database"),
	TableType:    aws.String("EXTERNAL_TABLE"),
	Parameters: map[string]string{
		tableParamTableType:        "ICEBERG",
		tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc789-789.metadata.json",
	},
}

var testIcebergGlueTable4 = types.Table{
	Name:         aws.String("test_table4"),
	DatabaseName: aws.String("test_database"),
	TableType:    aws.String("EXTERNAL_TABLE"),
	Parameters: map[string]string{
		tableParamTableType:        "ICEBERG",
		tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-789.metadata.json",
	},
}

var testIcebergGlueTable5 = types.Table{
	Name:         aws.String("test_table5"),
	DatabaseName: aws.String("test_database"),
	TableType:    aws.String("EXTERNAL_TABLE"),
	Parameters: map[string]string{
		tableParamTableType:        "ICEBERG",
		tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc12345-789.metadata.json",
	},
}

var testIcebergGlueTable6 = types.Table{
	Name:         aws.String("test_table6"),
	DatabaseName: aws.String("test_database"),
	Parameters: map[string]string{
		tableParamTableType:        "iceberg",
		tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123456-789.metadata.json",
	},
}

var testNonIcebergGlueTable = types.Table{
	Name: aws.String("other_table"),
	Parameters: map[string]string{
		tableParamMetadataLocation: "s3://test-bucket/other_table/",
	},
}

var testSchema = iceberg.NewSchemaWithIdentifiers(0, []int{},
	iceberg.NestedField{ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	iceberg.NestedField{ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool})

var testPartitionSpec = iceberg.NewPartitionSpec(
	iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Transform: iceberg.IdentityTransform{}, Name: "bar"})

var testSortOrder, _ = table.NewSortOrder(1, []table.SortField{
	{
		SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{},
		Direction: table.SortASC, NullOrder: table.NullsLast,
	},
})

func TestGlueGetTable(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &testIcebergGlueTable1}, nil)

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	tbl, err := glueCatalog.getTable(context.TODO(), "test_database", "test_table")
	assert.NoError(err)
	assert.Equal("s3://test-bucket/test_table/metadata/abc123-123.metadata.json", tbl.Parameters[tableParamMetadataLocation])
}

func TestGlueGetTableRenameClaimIsRetryable(t *testing.T) {
	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:      aws.String("test_table"),
			TableType: aws.String(glueTableType),
			Parameters: map[string]string{
				tableParamTableType:   glueTypeIcebergRenaming,
				tableParamRenameToken: "new_database.new_table@v1",
			},
		},
	}, nil).Once()

	_, err := (&Catalog{glueSvc: mockGlueSvc}).getTable(context.Background(), "test_database", "test_table")

	require.ErrorIs(t, err, table.ErrCommitFailed)
	require.ErrorContains(t, err, "is being renamed")
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueConstructParametersPreservesReservedParameters(t *testing.T) {
	assert := require.New(t)

	metadataLocation := "s3://test-bucket/test_table/metadata/v2.metadata.json"
	previousMetadataLocation := "s3://test-bucket/test_table/metadata/v1.metadata.json"

	metadata, err := table.NewMetadata(testSchema, nil, table.UnsortedSortOrder, "s3://test-bucket/test_table", iceberg.Properties{
		tableParamTableType:                "HIVE",
		tableParamMetadataLocation:         "s3://malicious-bucket/table/metadata.json",
		tableParamPreviousMetadataLocation: "s3://malicious-bucket/table/previous.metadata.json",
		"custom":                           "value",
	})
	assert.NoError(err)

	staged := table.New(
		TableIdentifier("test_database", "test_table"),
		metadata,
		metadataLocation,
		nil,
		nil,
	)

	params := constructParameters(staged, &types.Table{
		Parameters: map[string]string{
			tableParamTableType:                glueTypeIceberg,
			tableParamMetadataLocation:         previousMetadataLocation,
			tableParamPreviousMetadataLocation: "s3://test-bucket/test_table/metadata/v0.metadata.json",
		},
	})

	assert.Equal(glueTypeIceberg, params[tableParamTableType])
	assert.Equal(metadataLocation, params[tableParamMetadataLocation])
	assert.Equal(previousMetadataLocation, params[tableParamPreviousMetadataLocation])
	assert.Equal("value", params["custom"])

	params = constructParameters(staged, nil)

	assert.Equal(glueTypeIceberg, params[tableParamTableType])
	assert.Equal(metadataLocation, params[tableParamMetadataLocation])
	assert.NotContains(params, tableParamPreviousMetadataLocation)
	assert.Equal("value", params["custom"])
}

func TestGlueConstructDescriptionCompatibility(t *testing.T) {
	tests := []struct {
		name     string
		props    iceberg.Properties
		expected string
	}{
		{
			name:     "canonical comment",
			props:    iceberg.Properties{PropsKeyDescription: "canonical"},
			expected: "canonical",
		},
		{
			name:     "legacy description",
			props:    iceberg.Properties{legacyPropsKeyDescription: "legacy"},
			expected: "legacy",
		},
		{
			name: "canonical comment wins",
			props: iceberg.Properties{
				PropsKeyDescription:       "canonical",
				legacyPropsKeyDescription: "legacy",
			},
			expected: "canonical",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			databaseInput := constructDatabaseInput("test_namespace", tt.props)
			require.Equal(t, tt.expected, aws.ToString(databaseInput.Description))
			require.NotContains(t, databaseInput.Parameters, PropsKeyDescription)
			require.NotContains(t, databaseInput.Parameters, legacyPropsKeyDescription)

			metadata, err := table.NewMetadata(
				testSchema,
				iceberg.UnpartitionedSpec,
				table.UnsortedSortOrder,
				"s3://test-bucket/test_table",
				tt.props,
			)
			require.NoError(t, err)
			staged := table.New(
				TableIdentifier("test_database", "test_table"),
				metadata,
				"s3://test-bucket/test_table/metadata/v1.metadata.json",
				nil,
				nil,
			)

			tableInput := constructTableInput("test_table", staged, nil)
			require.Equal(t, tt.expected, aws.ToString(tableInput.Description))
			require.NotContains(t, tableInput.Parameters, PropsKeyDescription)
			require.NotContains(t, tableInput.Parameters, legacyPropsKeyDescription)
		})
	}
}

func TestGlueConstructTableInputPreservesExistingColumnComments(t *testing.T) {
	metadata, err := table.NewMetadata(
		testSchema,
		nil,
		table.UnsortedSortOrder,
		"s3://test-bucket/test_table",
		nil,
	)
	require.NoError(t, err)
	staged := table.New(
		TableIdentifier("test_database", "test_table"),
		metadata,
		"s3://test-bucket/test_table/metadata/v2.metadata.json",
		nil,
		nil,
	)
	previous := &types.Table{
		StorageDescriptor: &types.StorageDescriptor{
			Columns: []types.Column{
				{
					Name:       aws.String("foo"),
					Comment:    aws.String("existing comment"),
					Parameters: map[string]string{icebergFieldIDKey: "1"},
				},
			},
		},
	}

	input := constructTableInput("test_table", staged, previous)
	columns := make(map[string]types.Column, len(input.StorageDescriptor.Columns))
	for _, column := range input.StorageDescriptor.Columns {
		columns[aws.ToString(column.Name)] = column
	}

	require.Equal(t, "existing comment", aws.ToString(columns["foo"].Comment))
	require.Nil(t, columns["bar"].Comment)
	require.Nil(t, columns["baz"].Comment)

	withoutStorageDescriptor := &types.Table{}
	for _, previous := range []*types.Table{nil, withoutStorageDescriptor} {
		input := constructTableInput("test_table", staged, previous)
		for _, column := range input.StorageDescriptor.Columns {
			require.Nil(t, column.Comment)
		}
	}
}

func TestGlueGetTableCaseInsensitive(t *testing.T) {
	assert := require.New(t)

	testCases := []struct {
		name      string
		tableType string
		shouldErr bool
	}{
		{"uppercase", "ICEBERG", false},
		{"lowercase", "iceberg", false},
		{"mixed case", "IcEbErG", false},
		{"non-iceberg", "HIVE", true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mockGlueSvc := &mockGlueClient{}

			testTable := types.Table{
				Name: aws.String("test_table"),
				Parameters: map[string]string{
					tableParamTableType:        tc.tableType,
					tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json",
				},
				TableType: aws.String("EXTERNAL_TABLE"),
			}

			mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
				DatabaseName: aws.String("test_database"),
				Name:         aws.String("test_table"),
			}, mock.Anything).Return(&glue.GetTableOutput{Table: &testTable}, nil)

			glueCatalog := &Catalog{
				glueSvc: mockGlueSvc,
			}

			tbl, err := glueCatalog.getTable(context.TODO(), "test_database", "test_table")
			if tc.shouldErr {
				assert.Error(err)
				assert.Contains(err.Error(), "is not an iceberg table")
			} else {
				assert.NoError(err)
				assert.Equal("s3://test-bucket/test_table/metadata/abc123-123.metadata.json", tbl.Parameters[tableParamMetadataLocation])
			}
		})
	}
}

func TestGlueConvertGlueToIcebergCaseInsensitive(t *testing.T) {
	// Minimal valid v2 table metadata so NewFromLocation can succeed on the
	// iceberg cases. Mirrors table/testdata/TableMetadataV2ValidMinimal.json.
	const metadataJSON = `{"current-schema-id":0,"current-snapshot-id":-1,"default-sort-order-id":0,"default-spec-id":0,"format-version":2,"last-column-id":3,"last-partition-id":999,"last-sequence-number":0,"last-updated-ms":1602638573590,"location":"s3://bucket/test/location","metadata-log":[],"partition-specs":[{"fields":[],"spec-id":0}],"properties":{},"refs":{},"schemas":[{"fields":[{"id":1,"name":"x","required":true,"type":"long"},{"doc":"comment","id":2,"name":"y","required":true,"type":"long"},{"id":3,"name":"z","required":true,"type":"long"}],"schema-id":0,"type":"struct"}],"snapshot-log":[],"snapshots":[],"sort-orders":[{"fields":[],"order-id":0}],"statistics":[],"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1"}`

	metaPath := filepath.Join(t.TempDir(), "metadata.json")
	require.NoError(t, os.WriteFile(metaPath, []byte(metadataJSON), 0o644))
	metadataLocation := "file://" + metaPath

	testCases := []struct {
		name      string
		tableType string
		omitType  bool
		shouldErr bool
	}{
		{"uppercase", "ICEBERG", false, false},
		{"lowercase", "iceberg", false, false},
		{"mixed case", "IcEbErG", false, false},
		{"non-iceberg", "HIVE", false, true},
		{"empty", "", false, true},
		{"absent", "", true, true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert := require.New(t)

			params := map[string]string{
				tableParamMetadataLocation: metadataLocation,
			}
			if !tc.omitType {
				params[tableParamTableType] = tc.tableType
			}
			glueTable := &types.Table{
				Name:         aws.String("test_table"),
				DatabaseName: aws.String("test_database"),
				Parameters:   params,
			}

			glueCatalog := &Catalog{}

			tbl, err := glueCatalog.convertGlueToIceberg(context.TODO(), glueTable)
			if tc.shouldErr {
				assert.Error(err)
				assert.Contains(err.Error(), "is not an iceberg table")
			} else {
				assert.NoError(err)
				assert.NotNil(tbl)
				assert.Equal([]string{"test_database", "test_table"}, tbl.Identifier())
			}
		})
	}
}

func TestGlueMetadataLoadsUseCatalogProperties(t *testing.T) {
	const scheme = "gluecatalogprops"
	const propertyKey = "custom.io.token"
	const propertyValue = "configured"

	memFS := iceio.NewMemFS()
	metadataLocation := scheme + "://bucket/test_table/metadata/v1.metadata.json"
	writeGluePurgeTableMetadata(
		t,
		memFS,
		scheme+"://bucket/test_table",
		metadataLocation,
		nil,
	)

	iceio.Unregister(scheme)
	iceio.Register(scheme, func(_ context.Context, _ *url.URL, props map[string]string) (iceio.IO, error) {
		if props[propertyKey] != propertyValue {
			return nil, errors.New("catalog properties were not passed to IO factory")
		}

		return memFS, nil
	})
	t.Cleanup(func() { iceio.Unregister(scheme) })

	glueTable := gluePurgeTable(metadataLocation)
	t.Run("load table", func(t *testing.T) {
		cat := &Catalog{props: iceberg.Properties{propertyKey: propertyValue}}
		loaded, err := cat.convertGlueToIceberg(context.Background(), &glueTable)
		require.NoError(t, err)
		require.Equal(t, metadataLocation, loaded.MetadataLocation())
	})

	t.Run("register table", func(t *testing.T) {
		mockGlueSvc := &mockGlueClient{}
		mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
			Return(&glue.CreateTableOutput{}, nil).Once()
		mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
			DatabaseName: aws.String("test_database"),
			Name:         aws.String("test_table"),
		}, mock.Anything).Return(&glue.GetTableOutput{Table: &glueTable}, nil).Once()

		cat := &Catalog{
			glueSvc: mockGlueSvc,
			awsCfg:  &aws.Config{},
			props:   iceberg.Properties{propertyKey: propertyValue},
		}
		loaded, err := cat.RegisterTable(
			context.Background(),
			TableIdentifier("test_database", "test_table"),
			metadataLocation,
		)
		require.NoError(t, err)
		require.Equal(t, metadataLocation, loaded.MetadataLocation())
		mockGlueSvc.AssertExpectations(t)
	})
}

func TestGlueListTables(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
		DatabaseName: aws.String("test_database"),
	}, mock.Anything).Return(&glue.GetTablesOutput{
		TableList: []types.Table{testIcebergGlueTable1, testIcebergGlueTable6, testNonIcebergGlueTable},
	}, nil).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	var lastErr error
	tbls := make([]table.Identifier, 0)
	iter := glueCatalog.ListTables(context.TODO(), DatabaseIdentifier("test_database"))

	for tbl, err := range iter {
		tbls = append(tbls, tbl)
		if err != nil {
			lastErr = err
		}
	}
	assert.NoError(lastErr)
	assert.Len(tbls, 2)
	assert.Equal([]string{"test_database", "test_table"}, tbls[0])
	assert.Equal([]string{"test_database", "test_table6"}, tbls[1])
}

func TestGlueListTablesPagination(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	// First page
	mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
		DatabaseName: aws.String("test_database"),
	}, mock.Anything).Return(&glue.GetTablesOutput{
		TableList: []types.Table{
			testIcebergGlueTable1,
			testIcebergGlueTable2,
		},
		NextToken: aws.String("token1"),
	}, nil).Once()

	// Second page
	mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
		DatabaseName: aws.String("test_database"),
		NextToken:    aws.String("token1"),
	}, mock.Anything).Return(&glue.GetTablesOutput{
		TableList: []types.Table{
			testIcebergGlueTable3,
			testIcebergGlueTable4,
		},
		NextToken: aws.String("token2"),
	}, nil).Once()

	// Third page
	mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
		DatabaseName: aws.String("test_database"),
		NextToken:    aws.String("token2"),
	}, mock.Anything).Return(&glue.GetTablesOutput{
		TableList: []types.Table{
			testIcebergGlueTable5,
			testNonIcebergGlueTable,
		},
	}, nil).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	var lastErr error
	tbls := make([]table.Identifier, 0)
	iter := glueCatalog.ListTables(context.TODO(), DatabaseIdentifier("test_database"))

	for tbl, err := range iter {
		tbls = append(tbls, tbl)
		if err != nil {
			lastErr = err
		}
	}

	assert.NoError(lastErr)
	assert.Len(tbls, 5) // Only Iceberg tables should be included
	assert.Equal([]string{"test_database", "test_table"}, tbls[0])
	assert.Equal([]string{"test_database", "test_table2"}, tbls[1])
	assert.Equal([]string{"test_database", "test_table3"}, tbls[2])
	assert.Equal([]string{"test_database", "test_table4"}, tbls[3])
	assert.Equal([]string{"test_database", "test_table5"}, tbls[4])

	mockGlueSvc.AssertExpectations(t)
}

func TestGlueListTablesError(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	// First page succeeds
	mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
		DatabaseName: aws.String("test_database"),
	}, mock.Anything).Return(&glue.GetTablesOutput{
		TableList: []types.Table{
			testIcebergGlueTable1,
		},
		NextToken: aws.String("token1"),
	}, nil).Once()

	mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
		DatabaseName: aws.String("test_database"),
		NextToken:    aws.String("token1"),
	}, mock.Anything).Return(&glue.GetTablesOutput{}, errors.New("token expired")).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	var lastErr error
	tbls := make([]table.Identifier, 0)
	iter := glueCatalog.ListTables(context.TODO(), DatabaseIdentifier("test_database"))

	for tbl, err := range iter {
		if err != nil {
			lastErr = err

			break
		}
		tbls = append(tbls, tbl)
	}

	assert.Error(lastErr)
	assert.Contains(lastErr.Error(), "token expired")
	assert.Len(tbls, 1)
	assert.Equal([]string{"test_database", "test_table"}, tbls[0])

	mockGlueSvc.AssertExpectations(t)
}

func TestGlueListNamespaces(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("GetDatabases", mock.Anything, &glue.GetDatabasesInput{}, mock.Anything).Return(&glue.GetDatabasesOutput{
		DatabaseList: []types.Database{
			{
				Name: aws.String("test_database"),
				Parameters: map[string]string{
					"database_type": "ICEBERG",
				},
			},
			{
				Name:       aws.String("other_database"),
				Parameters: map[string]string{},
			},
		},
	}, nil).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	databases, err := glueCatalog.ListNamespaces(context.TODO(), nil)
	assert.NoError(err)
	assert.Len(databases, 2)
	assert.Equal([]string{"test_database"}, databases[0])
}

func TestGlueListNamespacesAcceptsEmptyRootIdentifier(t *testing.T) {
	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabases", mock.Anything, &glue.GetDatabasesInput{}, mock.Anything).
		Return(&glue.GetDatabasesOutput{}, nil).Once()

	glueCatalog := &Catalog{glueSvc: mockGlueSvc}
	databases, err := glueCatalog.ListNamespaces(context.Background(), table.Identifier{})

	require.NoError(t, err)
	require.Empty(t, databases)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueDropTable(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &testIcebergGlueTable1,
	}, nil).Once()

	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	err := glueCatalog.DropTable(context.TODO(), TableIdentifier("test_database", "test_table"))
	assert.NoError(err)
}

func TestGlueDropTableAllowsOrphanedRenameClaim(t *testing.T) {
	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:      aws.String("test_table"),
			TableType: aws.String(glueTableType),
			Parameters: map[string]string{
				tableParamTableType:   glueTypeIcebergRenaming,
				tableParamRenameToken: "new_database.new_table@v1",
			},
		},
	}, nil).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	err := (&Catalog{glueSvc: mockGlueSvc}).DropTable(
		context.Background(), TableIdentifier("test_database", "test_table"))

	require.NoError(t, err)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueDropTableRejectsNonIcebergTable(t *testing.T) {
	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:       aws.String("test_table"),
			TableType:  aws.String(glueTableType),
			Parameters: map[string]string{tableParamTableType: "HIVE"},
		},
	}, nil).Once()

	err := (&Catalog{glueSvc: mockGlueSvc}).DropTable(
		context.Background(), TableIdentifier("test_database", "test_table"))

	require.ErrorContains(t, err, "is not an iceberg table")
	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

func TestGluePurgeTable(t *testing.T) {
	assert := require.New(t)
	ctx := context.Background()
	tableLocation := filepath.Join(t.TempDir(), "warehouse", "test_database", "test_table")
	metadataLocation, dataFile := writeGluePurgeTableFiles(t, tableLocation)
	glueTable := gluePurgeTable(metadataLocation)

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &glueTable}, nil).Twice()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	glueCatalog := &Catalog{glueSvc: mockGlueSvc}

	assert.NoError(glueCatalog.PurgeTable(ctx, TableIdentifier("test_database", "test_table")))
	assert.NoFileExists(metadataLocation)
	assert.NoFileExists(dataFile)
	mockGlueSvc.AssertExpectations(t)
}

func TestGluePurgeTableSwallowsPurgeFilesError(t *testing.T) {
	assert := require.New(t)
	ctx := context.Background()
	const scheme = "gluepurgefail"
	var (
		dropCalled       atomic.Bool
		removeBeforeDrop atomic.Bool
		removeCalls      atomic.Int64
	)
	failingFS := failRemoveIO{
		MemFS: iceio.NewMemFS(),
		err:   errGluePurgeRemove,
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
	writeGluePurgeTableMetadata(t, failingFS, tableLocation, metadataLocation, nil)
	assert.NoError(failingFS.WriteFile(context.Background(), dataFile, []byte("data")))
	glueTable := gluePurgeTable(metadataLocation)

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &glueTable}, nil).Twice()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Run(func(mock.Arguments) {
		dropCalled.Store(true)
	}).Return(&glue.DeleteTableOutput{}, nil).Once()

	glueCatalog := &Catalog{glueSvc: mockGlueSvc}

	assert.NoError(glueCatalog.PurgeTable(ctx, TableIdentifier("test_database", "test_table")))
	assert.True(dropCalled.Load())
	assert.Positive(removeCalls.Load())
	assert.False(removeBeforeDrop.Load(), "PurgeTable should drop the catalog entry before removing files")
	file, err := failingFS.Open(context.Background(), dataFile)
	assert.NoError(err, "data file should remain when FileIO remove fails")
	assert.NotNil(file)
	assert.NoError(file.Close())
	mockGlueSvc.AssertExpectations(t)
}

func TestGluePurgeTableWithGCDisabled(t *testing.T) {
	assert := require.New(t)
	ctx := context.Background()
	tableLocation := filepath.Join(t.TempDir(), "warehouse", "test_database", "test_table")
	metadataLocation, dataFile := writeGluePurgeTableFilesWithProperties(
		t, tableLocation, iceberg.Properties{"gc.enabled": "false"})
	glueTable := gluePurgeTable(metadataLocation)

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &glueTable}, nil).Twice()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	glueCatalog := &Catalog{glueSvc: mockGlueSvc}

	assert.NoError(glueCatalog.PurgeTable(ctx, TableIdentifier("test_database", "test_table")))
	assert.NoFileExists(metadataLocation)
	assert.FileExists(dataFile)
	mockGlueSvc.AssertExpectations(t)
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

func gluePurgeTable(metadataLocation string) types.Table {
	return types.Table{
		Name:         aws.String("test_table"),
		DatabaseName: aws.String("test_database"),
		TableType:    aws.String("EXTERNAL_TABLE"),
		Parameters: map[string]string{
			tableParamTableType:        glueTypeIceberg,
			tableParamMetadataLocation: metadataLocation,
		},
	}
}

func writeGluePurgeTableFiles(t *testing.T, tableLocation string) (metadataLocation, dataFile string) {
	return writeGluePurgeTableFilesWithProperties(t, tableLocation, nil)
}

func writeGluePurgeTableFilesWithProperties(
	t *testing.T,
	tableLocation string,
	props iceberg.Properties,
) (metadataLocation, dataFile string) {
	t.Helper()
	metadataLocation = filepath.Join(tableLocation, "metadata", "v1.metadata.json")
	dataFile = filepath.Join(tableLocation, "data", "file.parquet")
	writeGluePurgeTableMetadata(t, iceio.LocalFS{}, tableLocation, metadataLocation, props)
	require.NoError(t, os.MkdirAll(filepath.Dir(dataFile), 0o755))
	require.NoError(t, os.WriteFile(dataFile, []byte("data"), 0o644))

	return metadataLocation, dataFile
}

func writeGluePurgeTableMetadata(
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

func TestGlueCreateNamespace(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("CreateDatabase", mock.Anything, &glue.CreateDatabaseInput{
		DatabaseInput: &types.DatabaseInput{
			Name:        aws.String("test_namespace"),
			Description: aws.String("Test Description"),
			LocationUri: aws.String("s3://test-location"),
			Parameters:  map[string]string{},
		},
	}, mock.Anything).Return(&glue.CreateDatabaseOutput{}, nil).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	props := map[string]string{
		"comment":        "Test Description",
		PropsKeyLocation: "s3://test-location",
	}

	err := glueCatalog.CreateNamespace(context.TODO(), DatabaseIdentifier("test_namespace"), props)
	assert.NoError(err)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueCreateNamespaceAlreadyExists(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("CreateDatabase", mock.Anything, &glue.CreateDatabaseInput{
		DatabaseInput: &types.DatabaseInput{
			Name:        aws.String("test_namespace"),
			Description: aws.String("Test Description"),
			LocationUri: aws.String("s3://test-location"),
			Parameters:  map[string]string{},
		},
	}, mock.Anything).Return(&glue.CreateDatabaseOutput{}, &types.AlreadyExistsException{
		Message: aws.String("Database already exists"),
	}).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	props := map[string]string{
		"comment":        "Test Description",
		PropsKeyLocation: "s3://test-location",
	}

	err := glueCatalog.CreateNamespace(context.TODO(), DatabaseIdentifier("test_namespace"), props)
	assert.ErrorIs(err, catalog.ErrNamespaceAlreadyExists)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueCreateNamespacePassesThroughNonAlreadyExistsError(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}
	expectedErr := errors.New("access denied")

	mockGlueSvc.On("CreateDatabase", mock.Anything, &glue.CreateDatabaseInput{
		DatabaseInput: &types.DatabaseInput{
			Name:        aws.String("test_namespace"),
			Description: aws.String("Test Description"),
			LocationUri: aws.String("s3://test-location"),
			Parameters:  map[string]string{},
		},
	}, mock.Anything).Return(&glue.CreateDatabaseOutput{}, expectedErr).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	props := map[string]string{
		"comment":        "Test Description",
		PropsKeyLocation: "s3://test-location",
	}

	err := glueCatalog.CreateNamespace(context.TODO(), DatabaseIdentifier("test_namespace"), props)
	assert.Error(err)
	assert.False(errors.Is(err, catalog.ErrNamespaceAlreadyExists))
	assert.ErrorIs(err, expectedErr)
	assert.ErrorContains(err, "test_namespace")
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueLoadNamespacePropertiesNormalizesDescription(t *testing.T) {
	tests := []struct {
		name        string
		parameters  map[string]string
		description *string
		expected    iceberg.Properties
	}{
		{
			name:       "legacy parameter",
			parameters: map[string]string{legacyPropsKeyDescription: "legacy", "key": "value"},
			expected:   iceberg.Properties{PropsKeyDescription: "legacy", "key": "value"},
		},
		{
			name:       "canonical parameter",
			parameters: map[string]string{PropsKeyDescription: "canonical", "key": "value"},
			expected:   iceberg.Properties{PropsKeyDescription: "canonical", "key": "value"},
		},
		{
			name: "native description wins",
			parameters: map[string]string{
				legacyPropsKeyDescription: "legacy",
				PropsKeyDescription:       "parameter",
				"key":                     "value",
			},
			description: aws.String("native"),
			expected:    iceberg.Properties{PropsKeyDescription: "native", "key": "value"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockGlueSvc := &mockGlueClient{}
			mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
				Name: aws.String("test_namespace"),
			}, mock.Anything).Return(&glue.GetDatabaseOutput{
				Database: &types.Database{
					Name:        aws.String("test_namespace"),
					Parameters:  tt.parameters,
					Description: tt.description,
				},
			}, nil).Once()

			glueCatalog := &Catalog{glueSvc: mockGlueSvc}
			props, err := glueCatalog.LoadNamespaceProperties(
				context.Background(), DatabaseIdentifier("test_namespace"))

			require.NoError(t, err)
			require.Equal(t, tt.expected, props)
			mockGlueSvc.AssertExpectations(t)
		})
	}
}

func TestGlueDropNamespace(t *testing.T) {
	mockGlueSvc := &mockGlueClient{}
	catalogID := aws.String("test_catalog")

	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		CatalogId: catalogID,
		Name:      aws.String("test_namespace"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{
		Database: &types.Database{
			Name: aws.String("test_namespace"),
			Parameters: map[string]string{
				"database_type": "ICEBERG",
			},
		},
	}, nil).Once()

	mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
		CatalogId:    catalogID,
		DatabaseName: aws.String("test_namespace"),
		MaxResults:   aws.Int32(1),
	}, mock.Anything).Return(&glue.GetTablesOutput{}, nil).Once()

	mockGlueSvc.On("DeleteDatabase", mock.Anything, &glue.DeleteDatabaseInput{
		CatalogId: catalogID,
		Name:      aws.String("test_namespace"),
	}, mock.Anything).Return(&glue.DeleteDatabaseOutput{}, nil).Once()

	glueCatalog := &Catalog{
		glueSvc:   mockGlueSvc,
		catalogId: catalogID,
	}

	err := glueCatalog.DropNamespace(context.TODO(), DatabaseIdentifier("test_namespace"))
	require.NoError(t, err)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueDropNamespaceNotEmpty(t *testing.T) {
	tests := []struct {
		name            string
		tableType       string
		expectedMessage string
	}{
		{name: "iceberg table", tableType: glueTypeIceberg, expectedMessage: "still contains Iceberg tables"},
		{name: "non-Iceberg table", tableType: glueTableType, expectedMessage: "still contains non-Iceberg tables"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockGlueSvc := &mockGlueClient{}

			mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
				Name: aws.String("test_namespace"),
			}, mock.Anything).Return(&glue.GetDatabaseOutput{
				Database: &types.Database{Name: aws.String("test_namespace")},
			}, nil).Once()
			mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
				DatabaseName: aws.String("test_namespace"),
				MaxResults:   aws.Int32(1),
			}, mock.Anything).Return(&glue.GetTablesOutput{
				TableList: []types.Table{{
					Name:       aws.String("test_table"),
					Parameters: map[string]string{tableParamTableType: tt.tableType},
				}},
			}, nil).Once()

			glueCatalog := &Catalog{glueSvc: mockGlueSvc}
			err := glueCatalog.DropNamespace(context.TODO(), DatabaseIdentifier("test_namespace"))

			require.ErrorIs(t, err, catalog.ErrNamespaceNotEmpty)
			require.ErrorContains(t, err, tt.expectedMessage)
			mockGlueSvc.AssertNotCalled(t, "DeleteDatabase", mock.Anything, mock.Anything, mock.Anything)
			mockGlueSvc.AssertExpectations(t)
		})
	}
}

func TestGlueDropNamespaceGetTablesError(t *testing.T) {
	mockGlueSvc := &mockGlueClient{}
	errGetTables := errors.New("get tables failed")

	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_namespace"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{
		Database: &types.Database{Name: aws.String("test_namespace")},
	}, nil).Once()
	mockGlueSvc.On("GetTables", mock.Anything, &glue.GetTablesInput{
		DatabaseName: aws.String("test_namespace"),
		MaxResults:   aws.Int32(1),
	}, mock.Anything).Return(&glue.GetTablesOutput{}, errGetTables).Once()

	glueCatalog := &Catalog{glueSvc: mockGlueSvc}
	err := glueCatalog.DropNamespace(context.TODO(), DatabaseIdentifier("test_namespace"))

	require.ErrorIs(t, err, errGetTables)
	require.ErrorContains(t, err, "failed to list tables in namespace test_namespace")
	mockGlueSvc.AssertNotCalled(t, "DeleteDatabase", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueCheckNamespaceExists(t *testing.T) {
	assert := require.New(t)
	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_namespace"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{
		Database: &types.Database{
			Name: aws.String("test_namespace"),
			Parameters: map[string]string{
				"database_type": "ICEBERG",
			},
		},
	}, nil).Once()
	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}
	exists, err := glueCatalog.CheckNamespaceExists(context.TODO(), DatabaseIdentifier("test_namespace"))
	assert.NoError(err)
	assert.True(exists)
}

func TestGlueCheckNamespaceNotExists(t *testing.T) {
	assert := require.New(t)
	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("nonexistent_namespace"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{},
		&types.EntityNotFoundException{Message: aws.String("Database not found")}).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	exists, err := glueCatalog.CheckNamespaceExists(context.TODO(), DatabaseIdentifier("nonexistent_namespace"))
	assert.Nil(err)
	assert.False(exists)
}

func TestGlueUpdateNamespaceProperties(t *testing.T) {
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
				"key3": "value3",
			},
			removals:    []string{"key1"},
			shouldError: true,
		},
		{
			name: "Some keys in removals are missing",
			initial: map[string]string{
				"key1": "value1",
				"key2": "value2",
			},
			updates: map[string]string{
				"key3": "value3",
			},
			removals: []string{"key4"},
			expected: catalog.PropertiesUpdateSummary{
				Removed: []string{},
				Updated: []string{"key3"},
				Missing: []string{"key4"},
			},
			shouldError: false,
		},
		{
			name: "No changes to some properties",
			initial: map[string]string{
				"key1": "value1",
				"key2": "value2",
			},
			updates: map[string]string{
				"key1": "value1",
				"key3": "value3",
			},
			removals: []string{},
			expected: catalog.PropertiesUpdateSummary{
				Removed: []string{},
				Updated: []string{"key3"},
				Missing: []string{},
			},
			shouldError: false,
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
		{
			name: "Happy path with only updates",
			initial: map[string]string{
				"key1": "value1",
				"key2": "value2",
			},
			updates: map[string]string{
				"key2": "new_value2",
			},
			removals: []string{},
			expected: catalog.PropertiesUpdateSummary{
				Removed: []string{},
				Updated: []string{"key2"},
				Missing: []string{},
			},
			shouldError: false,
		},
		{
			name: "Happy path with only removals",
			initial: map[string]string{
				"key1": "value1",
				"key2": "value2",
				"key3": "value3",
			},
			updates:  map[string]string{},
			removals: []string{"key2", "key3"},
			expected: catalog.PropertiesUpdateSummary{
				Removed: []string{"key2", "key3"},
				Updated: []string{},
				Missing: []string{},
			},
			shouldError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert := require.New(t)

			mockGlueSvc := &mockGlueClient{}

			mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
				Name: aws.String("test_namespace"),
			}, mock.Anything).Return(&glue.GetDatabaseOutput{
				Database: &types.Database{
					Name:       aws.String("test_namespace"),
					Parameters: tt.initial,
				},
			}, nil).Once()

			if !tt.shouldError {
				mockGlueSvc.On("UpdateDatabase", mock.Anything, mock.Anything, mock.Anything).Return(&glue.UpdateDatabaseOutput{}, nil).Once()
			}

			glueCatalog := &Catalog{
				glueSvc: mockGlueSvc,
			}

			summary, err := glueCatalog.UpdateNamespaceProperties(context.TODO(), DatabaseIdentifier("test_namespace"), tt.removals, tt.updates)
			if tt.shouldError {
				assert.Error(err)
			} else {
				assert.NoError(err)
				assert.EqualValues(tt.expected.Removed, summary.Removed)
				assert.EqualValues(tt.expected.Updated, summary.Updated)
				assert.EqualValues(tt.expected.Missing, summary.Missing)
			}
		})
	}
}

func TestGlueRenameTable(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	// Mock GetDatabase response for CheckNamespaceExists
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("new_test_database"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{
		Database: &types.Database{
			Name: aws.String("new_test_database"),
		},
	}, nil).Once()

	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:         aws.String("test_table"),
			DatabaseName: aws.String("test_database"),
			VersionId:    aws.String("v1"),
			Parameters: map[string]string{
				tableParamTableType:        glueTypeIceberg,
				tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json",
			},
			TableType:         aws.String("EXTERNAL_TABLE"),
			Owner:             aws.String("owner"),
			Description:       aws.String("description"),
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, nil).Once()

	// Mock CreateTable response
	mockGlueSvc.On("CreateTable", mock.Anything, &glue.CreateTableInput{
		DatabaseName: aws.String("new_test_database"),
		TableInput: &types.TableInput{
			Name:        aws.String("new_test_table"),
			Owner:       aws.String("owner"),
			TableType:   aws.String("EXTERNAL_TABLE"),
			Description: aws.String("description"),
			Parameters: map[string]string{
				tableParamTableType:        glueTypeIceberg,
				tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json",
			},
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, mock.Anything).Return(&glue.CreateTableOutput{}, nil).Once()

	mockGlueSvc.On("UpdateTable", mock.Anything, mock.MatchedBy(func(input *glue.UpdateTableInput) bool {
		return aws.ToString(input.DatabaseName) == "test_database" &&
			aws.ToString(input.VersionId) == "v1" &&
			aws.ToString(input.TableInput.Name) == "test_table" &&
			input.TableInput.Parameters[tableParamTableType] == glueTypeIcebergRenaming &&
			input.TableInput.Parameters[tableParamRenameToken] == "new_test_database.new_test_table@v1"
	}), mock.Anything).Return(&glue.UpdateTableOutput{}, nil).Once()

	// Mock DeleteTable response for old table
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("new_test_database"),
		Name:         aws.String("new_test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:         aws.String("new_test_table"),
			DatabaseName: aws.String("new_test_database"),
			Parameters: map[string]string{
				tableParamTableType:        glueTypeIceberg,
				tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json",
			},
			TableType:         aws.String("EXTERNAL_TABLE"),
			Owner:             aws.String("owner"),
			Description:       aws.String("description"),
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, nil).Once()

	// Setup S3 FS stubs to mimic reading json metadata file
	stubber := testtools.NewStubber()
	testMetadata, err := table.NewMetadata(
		testSchema, &testPartitionSpec, testSortOrder, "s3://test-bucket/test_table/", nil)
	assert.NoError(err)
	strMeta, err := json.Marshal(testMetadata)
	assert.NoError(err)

	stubber.Add(testtools.Stub{
		OperationName: "GetObject",
		Input: &s3.GetObjectInput{
			Bucket:       aws.String("test-bucket"),
			Key:          aws.String("test_table/metadata/abc123-123.metadata.json"),
			ChecksumMode: "ENABLED",
		},
		Output: &s3.GetObjectOutput{
			Body: io.NopCloser(strings.NewReader(string(strMeta))),
		},
	})

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
		awsCfg:  stubber.SdkConfig,
	}

	renamedTable, err := glueCatalog.RenameTable(context.TODO(), TableIdentifier("test_database", "test_table"), TableIdentifier("new_test_database", "new_test_table"))
	assert.NoError(err)
	assert.Equal("new_test_table", renamedTable.Identifier()[1])
	assert.True(testSchema.Equals(renamedTable.Schema()))
}

func TestGlueRenameTable_CreateTableFailureUsesDestinationName(t *testing.T) {
	assert := require.New(t)

	mockGluesvc := &mockGlueClient{}

	mockGluesvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("new_test_database"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{
		Database: &types.Database{
			Name: aws.String("new_test_database"),
		},
	}, nil).Once()

	mockGluesvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:      aws.String("test_table"),
			TableType: aws.String("EXTERNAL_TABLE"),
			VersionId: aws.String("v1"),
			Parameters: map[string]string{
				tableParamTableType:        glueTypeIceberg,
				tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abvc123-123.metadata.json",
			},
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, nil).Once()

	mockGluesvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, errors.New("create table failed")).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGluesvc,
	}

	renamedTable, err := glueCatalog.RenameTable(
		context.TODO(),
		TableIdentifier("test_database", "test_table"),
		TableIdentifier("new_test_database", "new_test_table"),
	)

	assert.ErrorContains(err, "failed to create the table new_test_database.new_test_table")
	assert.Nil(renamedTable)
	mockGluesvc.AssertExpectations(t)
}

func TestGlueRenameTable_DeleteTableFailureRollback(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	// Mock GetDatabase response for CheckNamespaceExists
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{
		Database: &types.Database{
			Name: aws.String("test_database"),
		},
	}, nil).Once()

	// Mock GetTable response
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:      aws.String("test_table"),
			TableType: aws.String("EXTERNAL_TABLE"),
			VersionId: aws.String("v1"),
			Parameters: map[string]string{
				tableParamTableType:        glueTypeIceberg,
				tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json",
			},
			Owner:             aws.String("owner"),
			Description:       aws.String("description"),
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, nil).Once()

	// Mock CreateTable response
	mockGlueSvc.On("CreateTable", mock.Anything, &glue.CreateTableInput{
		DatabaseName: aws.String("test_database"),
		TableInput: &types.TableInput{
			Name:              aws.String("new_test_table"),
			TableType:         aws.String("EXTERNAL_TABLE"),
			Owner:             aws.String("owner"),
			Description:       aws.String("description"),
			Parameters:        map[string]string{tableParamTableType: glueTypeIceberg, tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json"},
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, mock.Anything).Return(&glue.CreateTableOutput{}, nil).Once()

	mockGlueSvc.On("UpdateTable", mock.Anything, mock.MatchedBy(func(input *glue.UpdateTableInput) bool {
		return aws.ToString(input.VersionId) == "v1" &&
			input.TableInput.Parameters[tableParamTableType] == glueTypeIcebergRenaming &&
			input.TableInput.Parameters[tableParamRenameToken] == "test_database.new_test_table@v1"
	}), mock.Anything).Return(&glue.UpdateTableOutput{}, nil).Once()

	// Mock DeleteTable response for old table (fail)
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, errors.New("delete table failed")).Once()

	// Reload and conditionally restore the claimed source before removing the destination.
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:      aws.String("test_table"),
			TableType: aws.String("EXTERNAL_TABLE"),
			VersionId: aws.String("v2"),
			Parameters: map[string]string{
				tableParamTableType:        glueTypeIcebergRenaming,
				tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/abc123-123.metadata.json",
				tableParamRenameToken:      "test_database.new_test_table@v1",
			},
			Owner:             aws.String("owner"),
			Description:       aws.String("description"),
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, nil).Once()

	mockGlueSvc.On("UpdateTable", mock.Anything, mock.MatchedBy(func(input *glue.UpdateTableInput) bool {
		_, hasRenameToken := input.TableInput.Parameters[tableParamRenameToken]

		return aws.ToString(input.VersionId) == "v2" &&
			input.TableInput.Parameters[tableParamTableType] == glueTypeIceberg &&
			!hasRenameToken
	}), mock.Anything).Return(&glue.UpdateTableOutput{}, nil).Once()

	// Mock DeleteTable response for rollback (new table)
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("new_test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	renamedTable, err := glueCatalog.RenameTable(context.TODO(), TableIdentifier("test_database", "test_table"), TableIdentifier("test_database", "new_test_table"))
	assert.Error(err)
	assert.Nil(renamedTable)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueRenameTable_AmbiguousClaimFailureRestoresSource(t *testing.T) {
	assert := require.New(t)
	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{
		Database: &types.Database{Name: aws.String("test_database")},
	}, nil).Once()

	originalParameters := map[string]string{
		tableParamTableType:        glueTypeIceberg,
		tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/v1.metadata.json",
		tableParamRenameToken:      "preexisting-value",
	}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:              aws.String("test_table"),
			TableType:         aws.String("EXTERNAL_TABLE"),
			VersionId:         aws.String("v1"),
			Parameters:        originalParameters,
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, nil).Once()

	mockGlueSvc.On("CreateTable", mock.Anything, &glue.CreateTableInput{
		DatabaseName: aws.String("test_database"),
		TableInput: &types.TableInput{
			Name:              aws.String("new_test_table"),
			TableType:         aws.String("EXTERNAL_TABLE"),
			Parameters:        originalParameters,
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, mock.Anything).Return(&glue.CreateTableOutput{}, nil).Once()

	claimErr := errors.New("connection reset after update")
	mockGlueSvc.On("UpdateTable", mock.Anything, mock.MatchedBy(func(input *glue.UpdateTableInput) bool {
		return aws.ToString(input.VersionId) == "v1" &&
			input.TableInput.Parameters[tableParamTableType] == glueTypeIcebergRenaming &&
			input.TableInput.Parameters[tableParamRenameToken] == "test_database.new_test_table@v1"
	}), mock.Anything).Return(&glue.UpdateTableOutput{}, claimErr).Once()

	// Glue accepted the claim but the client observed a transport error.
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:      aws.String("test_table"),
			TableType: aws.String("EXTERNAL_TABLE"),
			VersionId: aws.String("v2"),
			Parameters: map[string]string{
				tableParamTableType:        glueTypeIcebergRenaming,
				tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/v1.metadata.json",
				tableParamRenameToken:      "test_database.new_test_table@v1",
			},
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, nil).Once()

	mockGlueSvc.On("UpdateTable", mock.Anything, mock.MatchedBy(func(input *glue.UpdateTableInput) bool {
		return aws.ToString(input.VersionId) == "v2" &&
			input.TableInput.Parameters[tableParamTableType] == glueTypeIceberg &&
			input.TableInput.Parameters[tableParamRenameToken] == "preexisting-value"
	}), mock.Anything).Return(&glue.UpdateTableOutput{}, nil).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("new_test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	glueCatalog := &Catalog{glueSvc: mockGlueSvc}
	renamedTable, err := glueCatalog.RenameTable(
		context.Background(),
		TableIdentifier("test_database", "test_table"),
		TableIdentifier("test_database", "new_test_table"),
	)

	assert.ErrorIs(err, claimErr)
	assert.Nil(renamedTable)
	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueRenameTable_ConcurrentCommitRollback(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(&glue.GetDatabaseOutput{
		Database: &types.Database{
			Name: aws.String("test_database"),
		},
	}, nil).Once()

	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name:      aws.String("test_table"),
			TableType: aws.String("EXTERNAL_TABLE"),
			VersionId: aws.String("v1"),
			Parameters: map[string]string{
				tableParamTableType:        glueTypeIceberg,
				tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/v1.metadata.json",
			},
			Owner:             aws.String("owner"),
			Description:       aws.String("description"),
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, nil).Once()

	mockGlueSvc.On("CreateTable", mock.Anything, &glue.CreateTableInput{
		DatabaseName: aws.String("test_database"),
		TableInput: &types.TableInput{
			Name:              aws.String("new_test_table"),
			TableType:         aws.String("EXTERNAL_TABLE"),
			Owner:             aws.String("owner"),
			Description:       aws.String("description"),
			Parameters:        map[string]string{tableParamTableType: glueTypeIceberg, tableParamMetadataLocation: "s3://test-bucket/test_table/metadata/v1.metadata.json"},
			StorageDescriptor: &types.StorageDescriptor{},
		},
	}, mock.Anything).Return(&glue.CreateTableOutput{}, nil).Once()

	mockGlueSvc.On("UpdateTable", mock.Anything, mock.MatchedBy(func(input *glue.UpdateTableInput) bool {
		return aws.ToString(input.VersionId) == "v1" &&
			input.TableInput.Parameters[tableParamTableType] == glueTypeIcebergRenaming
	}), mock.Anything).Return(&glue.UpdateTableOutput{}, &types.ConcurrentModificationException{}).Once()

	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("new_test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	renamedTable, err := glueCatalog.RenameTable(
		context.TODO(),
		TableIdentifier("test_database", "test_table"),
		TableIdentifier("test_database", "new_test_table"),
	)
	assert.ErrorContains(err, "source table changed during rename")
	assert.ErrorIs(err, table.ErrCommitFailed)
	assert.Nil(renamedTable)

	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything)
	mockGlueSvc.AssertCalled(t, "DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("new_test_table"),
	}, mock.Anything)
}

func TestGlueListTablesIntegration(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" {
		t.Skip()
	}
	if os.Getenv("TEST_TABLE_NAME") == "" {
		t.Skip()
	}
	assert := require.New(t)

	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)

	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)

	iter := ctlg.ListTables(context.TODO(), DatabaseIdentifier(os.Getenv("TEST_DATABASE_NAME")))

	found := false
	for tbl, err := range iter {
		assert.NoError(err)
		if tbl[1] == os.Getenv("TEST_TABLE_NAME") {
			found = true

			break
		}
	}
	assert.True(found, "expect test table name exists to be part of the list table results")
}

func TestGlueLoadTableIntegration(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" {
		t.Skip()
	}
	if os.Getenv("TEST_TABLE_NAME") == "" {
		t.Skip()
	}
	if os.Getenv("TEST_TABLE_LOCATION") == "" {
		t.Skip()
	}

	assert := require.New(t)

	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)

	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)

	tbl, err := ctlg.LoadTable(context.TODO(), []string{os.Getenv("TEST_DATABASE_NAME"), os.Getenv("TEST_TABLE_NAME")})
	assert.NoError(err)
	assert.Equal([]string{os.Getenv("TEST_DATABASE_NAME"), os.Getenv("TEST_TABLE_NAME")}, tbl.Identifier())
}

func TestGlueListNamespacesIntegration(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" {
		t.Skip()
	}
	assert := require.New(t)

	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)

	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)

	namespaces, err := ctlg.ListNamespaces(context.TODO(), nil)
	assert.NoError(err)
	assert.Contains(namespaces, []string{os.Getenv("TEST_DATABASE_NAME")})
}

func TestGlueCreateTableSuccessIntegration(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" {
		t.Skip()
	}
	if os.Getenv("TEST_TABLE_NAME") == "" {
		t.Skip()
	}
	if os.Getenv("TEST_TABLE_LOCATION") == "" {
		t.Skip()
	}
	assert := require.New(t)
	sourceTableName := os.Getenv("TEST_TABLE_NAME")
	dbName := os.Getenv("TEST_DATABASE_NAME")
	metadataLocation := os.Getenv("TEST_TABLE_LOCATION")
	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)
	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)
	sourceTable, err := ctlg.LoadTable(context.TODO(), []string{dbName, sourceTableName})
	assert.NoError(err)
	assert.Equal([]string{dbName, sourceTableName}, sourceTable.Identifier())
	newTableName := fmt.Sprintf("%d_%s", time.Now().UnixNano(), sourceTableName)
	createOpts := []catalog.CreateTableOpt{
		catalog.WithLocation(metadataLocation),
	}
	newTable, err := ctlg.CreateTable(context.TODO(), TableIdentifier(dbName, newTableName), sourceTable.Schema(), createOpts...)
	defer cleanupTable(t, ctlg, TableIdentifier(dbName, newTableName), awsCfg)
	assert.NoError(err)
	assert.Equal([]string{dbName, newTableName}, newTable.Identifier())
	assert.Equal(sourceTable.Schema().Fields(), newTable.Schema().Fields())
	assert.Contains(newTable.MetadataLocation(), metadataLocation)
}

func TestGlueCreateTableInvalidMetadataRollback(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" {
		t.Skip()
	}
	if os.Getenv("TEST_TABLE_NAME") == "" {
		t.Skip()
	}
	assert := require.New(t)
	// Use a non-existent S3 location for metadata
	invalidMetadataLocation := "s3://nonexistent-test-bucket"
	dbName := os.Getenv("TEST_DATABASE_NAME")
	sourceTableName := os.Getenv("TEST_TABLE_NAME")
	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)
	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)
	sourceTable, err := ctlg.LoadTable(context.TODO(), []string{dbName, sourceTableName})
	assert.NoError(err)
	newTableName := fmt.Sprintf("%d_%s", time.Now().UnixNano(), sourceTableName)
	createOpts := []catalog.CreateTableOpt{
		catalog.WithLocation(invalidMetadataLocation),
	}
	_, err = ctlg.CreateTable(context.TODO(), TableIdentifier(dbName, newTableName), sourceTable.Schema(), createOpts...)
	assert.Error(err, "expected error when creating table with invalid metadata location")
	_, err = ctlg.LoadTable(context.TODO(), []string{dbName, newTableName})
	assert.Error(err, "expected table to not exist after failed creation")
	assert.True(strings.Contains(err.Error(), "table does not exist"), "expected EntityNotFoundException error")
	// Verify that the table was not left in the catalog
	tablesIter := ctlg.ListTables(context.TODO(), DatabaseIdentifier(dbName)) // TODO: Implement CheckTableExists
	found := false
	for tbl, err := range tablesIter {
		if tbl[1] == newTableName {
			found = true

			break
		}
		assert.NoError(err)
	}
	assert.False(found, "expected table to be rolled back and not exist in the catalog")
}

func TestGlueCreateTableAlreadyExists(t *testing.T) {
	assert := require.New(t)

	mockGlueSvc := &mockGlueClient{}
	// An explicit-location create consults the database to reject federated S3
	// Tables up front; a non-federated database takes the generic create path.
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput(""), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, &types.AlreadyExistsException{
			Message: aws.String("Table already exists"),
		}).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	_, err := glueCatalog.CreateTable(
		context.Background(),
		TableIdentifier("test_database", "test_table"),
		testSchema,
		catalog.WithLocation("file://"+filepath.Join(t.TempDir(), "test_table")),
	)
	assert.ErrorIs(err, catalog.ErrTableAlreadyExists)
	assert.ErrorContains(err, "failed to create table test_database.test_table")
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueCreateTableRollbackOnInvalidMetadata(t *testing.T) {
	assert := require.New(t)
	mockGlueSvc := &mockGlueClient{}
	schema := iceberg.NewSchemaWithIdentifiers(1, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.StringType{}, Required: true},
	)
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput(""), nil)
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).Return(&glue.CreateTableOutput{}, nil)
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_rollback_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{
		Table: &types.Table{
			Name: aws.String("test_rollback_table"),
		},
	}, nil)
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_rollback_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil)
	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
		awsCfg:  &aws.Config{},
	}
	_, err := glueCatalog.CreateTable(context.TODO(),
		TableIdentifier("test_database", "test_rollback_table"),
		schema,
		catalog.WithLocation("s3://non-existent-test-bucket"))
	// Should fail because LoadTable will fail to load the nonexistent metadata
	assert.Error(err)
	mockGlueSvc.AssertNotCalled(t, "CreateTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertNotCalled(t, "GetTable", mock.Anything, mock.Anything, mock.Anything)
}

func TestGlueRegisterTableAlreadyExists(t *testing.T) {
	assert := require.New(t)

	const scheme = "glueregisteralreadyexists"
	tableLocation := scheme + "://bucket/test_table"
	metadataLocation := tableLocation + "/metadata/v1.metadata.json"

	memFS := iceio.NewMemFS()
	writeGluePurgeTableMetadata(t, memFS, tableLocation, metadataLocation, nil)

	iceio.Unregister(scheme)
	iceio.Register(scheme, func(_ context.Context, _ *url.URL, _ map[string]string) (iceio.IO, error) {
		return memFS, nil
	})
	t.Cleanup(func() { iceio.Unregister(scheme) })

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, &types.AlreadyExistsException{
			Message: aws.String("Table already exists"),
		}).Once()

	cat := &Catalog{
		glueSvc: mockGlueSvc,
		awsCfg:  &aws.Config{},
	}

	_, err := cat.RegisterTable(
		context.Background(),
		TableIdentifier("test_database", "test_table"),
		metadataLocation,
	)
	assert.ErrorIs(err, catalog.ErrTableAlreadyExists)
	assert.ErrorContains(err, "failed to register table test_database.test_table")
	mockGlueSvc.AssertExpectations(t)
}

func TestRegisterTableMetadataNotFound(t *testing.T) {
	assert := require.New(t)
	mockGlueSvc := &mockGlueClient{}
	awsCfg, err := config.LoadDefaultConfig(context.TODO())
	assert.NoError(err)
	cat := &Catalog{
		glueSvc: mockGlueSvc,
		awsCfg:  &awsCfg,
	}
	_, err = cat.RegisterTable(context.Background(), catalog.ToIdentifier("test_db", "test_table"), "s3://nonexistent-bucket/metadata/metadata.json")
	assert.Error(err)
	assert.Contains(err.Error(), "failed to read table metadata from s3://nonexistent-bucket/metadata/metadata.json")
}

func TestRegisterTableIntegration(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" {
		t.Skip()
	}
	if os.Getenv("TEST_TABLE_LOCATION") == "" {
		t.Skip()
	}
	assert := require.New(t)
	dbName := os.Getenv("TEST_DATABASE_NAME")
	tableName := "test_register_table_integration"
	// Metadata location example s3://test-bucket/metadata/0000-0000-0000.metadata.json
	metadataLocation := os.Getenv("TEST_TABLE_LOCATION")

	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)
	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)

	// Drop table if it exists
	_ = ctlg.DropTable(context.TODO(), TableIdentifier(dbName, tableName))

	tbl, err := ctlg.RegisterTable(context.TODO(), TableIdentifier(dbName, tableName), metadataLocation)
	defer func() {
		err = ctlg.DropTable(context.TODO(), TableIdentifier(dbName, tableName))
		assert.NoError(err)
	}()
	assert.NoError(err)
	assert.Equal([]string{dbName, tableName}, tbl.Identifier())
	assert.Equal(metadataLocation, tbl.MetadataLocation())
}

func TestAlterTableIntegration(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" {
		t.Skip()
	}
	if os.Getenv("TEST_TABLE_LOCATION") == "" {
		t.Skip()
	}

	assert := require.New(t)
	dbName := os.Getenv("TEST_DATABASE_NAME")
	metadataLocation := os.Getenv("TEST_TABLE_LOCATION")
	tbName := fmt.Sprintf("table_%d", time.Now().UnixNano())
	tbIdent := TableIdentifier(dbName, tbName)
	schema := iceberg.NewSchemaWithIdentifiers(0, []int{},
		iceberg.NestedField{ID: 1, Name: "foo", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 2, Name: "bar", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 3, Name: "baz", Type: iceberg.PrimitiveTypes.Bool})

	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)
	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)

	// Create a table within the input database and location
	testProps := iceberg.Properties{
		"write.parquet.compression-codec": "zstd",
	}
	createOpts := []catalog.CreateTableOpt{
		catalog.WithLocation(metadataLocation),
		catalog.WithProperties(testProps),
	}
	_, err = ctlg.CreateTable(context.TODO(), tbIdent, schema, createOpts...)
	assert.NoError(err)

	testTable, err := ctlg.LoadTable(context.TODO(), tbIdent)
	assert.NoError(err)
	assert.Equal(testProps, testTable.Properties())
	assert.True(schema.Equals(testTable.Schema()))

	// Clean up table and table location after tests
	defer cleanupTable(t, ctlg, tbIdent, awsCfg)

	// Test set table properties
	updateProps := table.NewSetPropertiesUpdate(map[string]string{
		"read.split.target-size": "134217728",
		"key":                    "val",
	})
	_, _, err = ctlg.CommitTable(
		context.TODO(),
		testTable.Identifier(),
		nil,
		[]table.Update{updateProps},
	)
	assert.NoError(err)
	testTable, err = ctlg.LoadTable(context.TODO(), tbIdent)
	assert.NoError(err)
	assert.Equal(iceberg.Properties{
		"write.parquet.compression-codec": "zstd",
		"read.split.target-size":          "134217728",
		"key":                             "val",
	}, testTable.Properties())

	// Test unset table properties
	removeProps := table.NewRemovePropertiesUpdate([]string{"key"})
	_, _, err = ctlg.CommitTable(
		context.TODO(),
		testTable.Identifier(),
		nil,
		[]table.Update{removeProps},
	)
	assert.NoError(err)
	testTable, err = ctlg.LoadTable(context.TODO(), tbIdent)
	assert.NoError(err)
	assert.Equal(iceberg.Properties{
		"write.parquet.compression-codec": "zstd",
		"read.split.target-size":          "134217728",
	}, testTable.Properties())

	// Test Alter Table Add / Drop Column
	currentSchema := testTable.Schema()
	newSchemaId := currentSchema.ID + 1
	addField := iceberg.NestedField{
		ID:       currentSchema.HighestFieldID() + 1,
		Name:     "new_col",
		Type:     iceberg.PrimitiveTypes.String,
		Required: false,
	}
	newFields := append(currentSchema.Fields(), addField) // add column 'new_col'
	newFields = append(newFields[:1], newFields[2:]...)   // drop column 'bar'
	updateColumns := table.NewAddSchemaUpdate(iceberg.NewSchemaWithIdentifiers(newSchemaId, currentSchema.IdentifierFieldIDs(), newFields...))
	setSchema := table.NewSetCurrentSchemaUpdate(newSchemaId)

	_, _, err = ctlg.CommitTable(
		context.TODO(),
		testTable.Identifier(),
		nil,
		[]table.Update{updateColumns, setSchema},
	)
	assert.NoError(err)
	testTable, err = ctlg.LoadTable(context.TODO(), tbIdent)
	assert.NoError(err)
	assert.Equal(newFields, testTable.Schema().Fields())
}

func TestSnapshotManagementIntegration(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" || os.Getenv("TEST_TABLE_LOCATION") == "" {
		t.Skip()
	}

	assert := require.New(t)
	dbName := os.Getenv("TEST_DATABASE_NAME")
	tbLocation := os.Getenv("TEST_TABLE_LOCATION")
	tbName := fmt.Sprintf("table_%d", time.Now().UnixNano())
	tbIdent := TableIdentifier(dbName, tbName)

	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)
	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)

	// clean up table after test
	defer cleanupTable(t, ctlg, tbIdent, awsCfg)

	createOpts := []catalog.CreateTableOpt{
		catalog.WithLocation(tbLocation),
	}
	_, err = ctlg.CreateTable(context.TODO(), tbIdent, testSchema, createOpts...)
	assert.NoError(err)

	testTable, err := ctlg.LoadTable(context.TODO(), tbIdent)
	assert.NoError(err)

	// Test add new snapshot
	manifest, schemaid := "s3:/a/b/c.avro", 3
	newSnap := table.Snapshot{
		SnapshotID:     25,
		SequenceNumber: 200,
		TimestampMs:    1602638573590,
		ManifestList:   manifest,
		SchemaID:       &schemaid,
		Summary: &table.Summary{
			Operation: table.OpAppend,
		},
	}

	_, _, err = ctlg.CommitTable(context.TODO(), testTable.Identifier(), nil, []table.Update{
		table.NewAddSnapshotUpdate(&newSnap),
	})
	assert.NoError(err)

	testTable, err = ctlg.LoadTable(context.TODO(), tbIdent)
	assert.NoError(err)

	actualSnap := testTable.SnapshotByID(25)
	assert.Equal(newSnap.SnapshotID, actualSnap.SnapshotID)
	assert.Equal(newSnap.ParentSnapshotID, actualSnap.ParentSnapshotID)
	assert.Equal(newSnap.SequenceNumber, actualSnap.SequenceNumber)
	assert.Equal(newSnap.ManifestList, actualSnap.ManifestList)
	assert.Equal(newSnap.TimestampMs, actualSnap.TimestampMs)
	assert.Equal(*newSnap.SchemaID, *actualSnap.SchemaID)
	assert.Equal(newSnap.Summary.Operation, actualSnap.Summary.Operation)

	// Test update current snapshot
	_, _, err = ctlg.CommitTable(context.TODO(), testTable.Identifier(), nil, []table.Update{
		table.NewSetSnapshotRefUpdate(table.MainBranch, 25, table.BranchRef,
			-1, -1, -1),
	})
	assert.NoError(err)

	testTable, err = ctlg.LoadTable(context.TODO(), tbIdent)
	assert.NoError(err)

	currSnap := testTable.CurrentSnapshot()
	assert.Equal(newSnap.SnapshotID, currSnap.SnapshotID)
	assert.Equal(newSnap.ParentSnapshotID, actualSnap.ParentSnapshotID)
	assert.Equal(newSnap.SequenceNumber, currSnap.SequenceNumber)
	assert.Equal(newSnap.ManifestList, currSnap.ManifestList)
	assert.Equal(newSnap.TimestampMs, currSnap.TimestampMs)
	assert.Equal(*newSnap.SchemaID, *currSnap.SchemaID)
	assert.Equal(newSnap.Summary.Operation, currSnap.Summary.Operation)
}

func TestGlueCheckTableExists(t *testing.T) {
	assert := require.New(t)
	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &testIcebergGlueTable1}, nil).Once()
	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}
	exists, err := glueCatalog.CheckTableExists(context.TODO(), TableIdentifier("test_database", "test_table"))
	assert.NoError(err)
	assert.True(exists)
}

func TestGlueCheckTableNotExists(t *testing.T) {
	assert := require.New(t)
	mockGlueSvc := &mockGlueClient{}

	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("nonexistent_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{},
		&types.EntityNotFoundException{}).Once()

	glueCatalog := &Catalog{
		glueSvc: mockGlueSvc,
	}

	exists, err := glueCatalog.CheckTableExists(context.TODO(), TableIdentifier("test_database", "nonexistent_table"))
	assert.Nil(err)
	assert.False(exists)
}

func TestGlueCommitTableCreateAlreadyExists(t *testing.T) {
	assert := require.New(t)
	ctx := context.Background()
	ident := TableIdentifier("test_database", "test_table")

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{}, &types.EntityNotFoundException{}).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, &types.AlreadyExistsException{
			Message: aws.String("Table already exists"),
		}).Once()

	glueCatalog := &Catalog{glueSvc: mockGlueSvc}
	_, _, err := glueCatalog.CommitTable(ctx, ident, []table.Requirement{table.AssertCreate()}, []table.Update{
		table.NewSetLocationUpdate("file://" + filepath.Join(t.TempDir(), "test_table")),
	})

	assert.ErrorIs(err, catalog.ErrTableAlreadyExists)
	assert.ErrorContains(err, "failed to create table test_database.test_table")
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueCommitTableValidatesRequirementsForMissingTable(t *testing.T) {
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

	for _, tt := range tests {
		ident := TableIdentifier("test_database", "requirement_"+tt.name)
		mockGlueSvc := &mockGlueClient{}
		mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
			DatabaseName: aws.String("test_database"),
			Name:         aws.String(ident[1]),
		}, mock.Anything).Return(&glue.GetTableOutput{}, &types.EntityNotFoundException{}).Once()

		glueCatalog := &Catalog{glueSvc: mockGlueSvc}
		_, _, err := glueCatalog.CommitTable(ctx, ident, []table.Requirement{tt.req}, []table.Update{
			table.NewSetLocationUpdate("file://" + filepath.Join(t.TempDir(), ident[1])),
		})
		assert.Error(err)
		assert.Contains(err.Error(), "current table metadata does not exist")
		mockGlueSvc.AssertExpectations(t)
	}

	ident := TableIdentifier("test_database", "requirement_assert_create")
	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String(ident[1]),
	}, mock.Anything).Return(&glue.GetTableOutput{}, &types.EntityNotFoundException{}).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()

	glueCatalog := &Catalog{glueSvc: mockGlueSvc}
	_, _, err := glueCatalog.CommitTable(ctx, ident, []table.Requirement{table.AssertCreate()}, []table.Update{
		table.NewSetLocationUpdate("file://" + filepath.Join(t.TempDir(), ident[1])),
	})
	assert.NoError(err)
	mockGlueSvc.AssertExpectations(t)
}

func TestGlueCommitTableRejectsOnlyFailuresBeforeMetadataWrite(t *testing.T) {
	ctx := context.Background()
	ident := TableIdentifier("test_database", "test_table")
	newCatalog := func(t *testing.T) (*Catalog, *mockGlueClient) {
		tableLocation := filepath.Join(t.TempDir(), "test_table")
		metadataLocation := filepath.Join(tableLocation, "metadata", "v1.metadata.json")
		writeGluePurgeTableMetadata(t, iceio.LocalFS{}, tableLocation, metadataLocation, nil)
		glueTable := gluePurgeTable(metadataLocation)
		glueTable.VersionId = aws.String("v1")

		mockGlueSvc := &mockGlueClient{}
		mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
			DatabaseName: aws.String("test_database"),
			Name:         aws.String("test_table"),
		}, mock.Anything).Return(&glue.GetTableOutput{Table: &glueTable}, nil).Once()

		return &Catalog{glueSvc: mockGlueSvc}, mockGlueSvc
	}

	t.Run("staging failure", func(t *testing.T) {
		glueCatalog, mockGlueSvc := newCatalog(t)

		_, _, err := glueCatalog.CommitTable(ctx, ident, nil, []table.Update{table.NewSetCurrentSchemaUpdate(99)})
		require.ErrorIs(t, err, table.ErrCommitRejected)
		require.NotErrorIs(t, err, table.ErrCommitFailed)
		mockGlueSvc.AssertNotCalled(t, "UpdateTable", mock.Anything, mock.Anything, mock.Anything)
		mockGlueSvc.AssertExpectations(t)
	})

	t.Run("glue update failure after metadata write", func(t *testing.T) {
		glueCatalog, mockGlueSvc := newCatalog(t)
		mockGlueSvc.On("UpdateTable", mock.Anything, mock.Anything, mock.Anything).
			Return(&glue.UpdateTableOutput{}, errors.New("glue unavailable")).Once()

		_, _, err := glueCatalog.CommitTable(ctx, ident, nil, []table.Update{
			table.NewSetPropertiesUpdate(iceberg.Properties{"key": "value"}),
		})
		require.ErrorContains(t, err, "glue unavailable")
		require.NotErrorIs(t, err, table.ErrCommitRejected)
		require.NotErrorIs(t, err, table.ErrCommitFailed)
		mockGlueSvc.AssertExpectations(t)
	})
}

func cleanupTable(t *testing.T, ctlg catalog.Catalog, tbIdent table.Identifier, awsCfg aws.Config) {
	t.Helper()

	testTable, err := ctlg.LoadTable(context.TODO(), tbIdent)
	if err != nil {
		t.Logf("Warning: Failed to load table %s: %v", tbIdent, err)
	}

	cleanupErr := ctlg.DropTable(context.TODO(), tbIdent)
	if cleanupErr != nil {
		t.Logf("Warning: Failed to clean up table %s: %v", tbIdent, cleanupErr)
	}

	if testTable != nil {
		s3Client := s3.NewFromConfig(awsCfg)
		metadataLoc := testTable.MetadataLocation()
		if after, ok := strings.CutPrefix(metadataLoc, "s3://"); ok {
			parts := strings.SplitN(after, "/", 2)
			if len(parts) == 2 {
				bucket := parts[0]
				key := parts[1]
				_, deleteErr := s3Client.DeleteObject(context.TODO(), &s3.DeleteObjectInput{
					Bucket: aws.String(bucket),
					Key:    aws.String(key),
				})
				if deleteErr != nil {
					t.Logf("Warning: Failed to delete metadata file at %s: %v", metadataLoc, deleteErr)
				}
			}
		}
	}
}

func TestCommitTableOptimisticLockingIntegration(t *testing.T) {
	if os.Getenv("TEST_DATABASE_NAME") == "" {
		t.Skip("Skipping integration test: TEST_DATABASE_NAME not set")
	}
	if os.Getenv("TEST_TABLE_LOCATION") == "" {
		t.Skip("Skipping integration test: TEST_TABLE_LOCATION not set")
	}

	assert := require.New(t)
	dbName := os.Getenv("TEST_DATABASE_NAME")
	metadataLocation := os.Getenv("TEST_TABLE_LOCATION")
	tbName := fmt.Sprintf("optimistic_lock_test_%d", time.Now().UnixNano())
	tbIdent := TableIdentifier(dbName, tbName)

	schema := iceberg.NewSchemaWithIdentifiers(0, []int{},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "data", Type: iceberg.PrimitiveTypes.String})

	awsCfg, err := config.LoadDefaultConfig(context.TODO(), config.WithClientLogMode(aws.LogRequest|aws.LogResponse))
	assert.NoError(err)

	ctlg, err := NewCatalog(WithAWSConfig(awsCfg))
	assert.NoError(err)

	createOpts := []catalog.CreateTableOpt{
		catalog.WithLocation(metadataLocation),
		catalog.WithProperties(iceberg.Properties{
			"test.created": "true",
		}),
	}
	_, err = ctlg.CreateTable(context.TODO(), tbIdent, schema, createOpts...)
	assert.NoError(err)

	defer cleanupTable(t, ctlg, tbIdent, awsCfg)

	testTable, err := ctlg.LoadTable(context.TODO(), tbIdent)
	assert.NoError(err)

	t.Run("successful_commit_with_optimistic_locking", func(t *testing.T) {
		updateProps := table.NewSetPropertiesUpdate(map[string]string{
			"test.optimistic.lock": "success",
			"test.timestamp":       strconv.FormatInt(time.Now().Unix(), 10),
		})

		metadata, metadataLoc, err := ctlg.CommitTable(
			context.TODO(),
			testTable.Identifier(),
			nil,
			[]table.Update{updateProps},
		)
		assert.NoError(err, "First commit should succeed with optimistic locking")
		assert.NotNil(metadata, "Metadata should be returned")
		assert.NotEmpty(metadataLoc, "Metadata location should be returned")

		assert.Equal("success", metadata.Properties()["test.optimistic.lock"])
	})

	t.Run("concurrent_commit_optimistic_locking", func(t *testing.T) {
		initialTable, err := ctlg.LoadTable(context.TODO(), tbIdent)
		assert.NoError(err, "Should load initial table successfully")

		numGoroutines := 3
		results := make(chan error, numGoroutines)

		for i := range numGoroutines {
			go func(id int) {
				update := table.NewSetPropertiesUpdate(map[string]string{
					fmt.Sprintf("test.concurrent.%d", id): fmt.Sprintf("goroutine_%d", id),
					"test.timestamp":                      strconv.FormatInt(time.Now().UnixNano(), 10),
				})

				_, _, err := ctlg.CommitTable(
					context.TODO(),
					initialTable.Identifier(), // Using the same initial table state across all goroutines
					nil,
					[]table.Update{update},
				)

				results <- err
			}(i)
		}

		successCount := 0
		failCount := 0
		var errors []error

		for range numGoroutines {
			err := <-results
			if err != nil {
				failCount++
				errors = append(errors, err)
			} else {
				successCount++
			}
		}

		assert.True(successCount == 1, "At least one concurrent commit should succeed")

		if failCount == numGoroutines-1 {
			t.Logf("✅ Optimistic locking is working: %d commits failed as expected", failCount)
			for i, err := range errors {
				t.Logf("  Error %d: %v", i+1, err)
			}
		} else {
			t.Logf("⚠️  All concurrent commits succeeded - this suggests optimistic locking may not be as strict as expected")
		}
	})
}

func TestIsConcurrentModificationException(t *testing.T) {
	sdkErr := &types.ConcurrentModificationException{Message: aws.String("oops")}
	require.True(t, isConcurrentModificationException(sdkErr))

	wrapped := fmt.Errorf("during update: %w", sdkErr)
	require.True(t, isConcurrentModificationException(wrapped), "must walk the wrap chain")

	require.False(t, isConcurrentModificationException(errors.New("network timeout")))
	require.False(t, isConcurrentModificationException(nil))
}

func TestTableOperationsRejectEmptyIdentifiers(t *testing.T) {
	ctx := context.Background()
	cat := &Catalog{glueSvc: &mockGlueClient{}, props: iceberg.Properties{}}
	valid := table.Identifier{"db", "table"}

	for _, ident := range []table.Identifier{nil, {}, {"table"}} {
		_, err := cat.CreateTable(ctx, ident, testSchema)
		require.ErrorIs(t, err, catalog.ErrNoSuchNamespace)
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

func s3TablesTestSchema() *iceberg.Schema {
	return iceberg.NewSchemaWithIdentifiers(1, []int{1},
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.Int64Type{}, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.StringType{}, Required: false},
	)
}

func federatedDatabaseOutput(connectionType string) *glue.GetDatabaseOutput {
	db := &types.Database{Name: aws.String("test_database")}
	if connectionType != "" {
		db.FederatedDatabase = &types.FederatedDatabase{ConnectionType: aws.String(connectionType)}
	}

	return &glue.GetDatabaseOutput{Database: db}
}

func TestGlueLookupDatabase(t *testing.T) {
	tests := []struct {
		name           string
		connectionType string
		getErr         error
		wantNil        bool
		wantFederated  bool
		wantErr        bool
	}{
		{name: "federated to s3 tables", connectionType: "aws:s3tables", wantFederated: true},
		{name: "federated case insensitive", connectionType: "AWS:S3Tables", wantFederated: true},
		{name: "federated to another source", connectionType: "aws:redshift"},
		{name: "not federated", connectionType: ""},
		{name: "missing database tolerated", getErr: &types.EntityNotFoundException{}, wantNil: true},
		{name: "access denied tolerated", getErr: &smithy.GenericAPIError{Code: "AccessDeniedException"}, wantNil: true},
		{name: "get database error", getErr: errors.New("boom"), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockGlueSvc := &mockGlueClient{}
			if tt.getErr != nil {
				mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
					Name: aws.String("test_database"),
				}, mock.Anything).Return((*glue.GetDatabaseOutput)(nil), tt.getErr).Once()
			} else {
				mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
					Name: aws.String("test_database"),
				}, mock.Anything).Return(federatedDatabaseOutput(tt.connectionType), nil).Once()
			}

			cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
			db, err := cat.lookupDatabase(context.Background(), "test_database")
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				if tt.wantNil {
					require.Nil(t, db)
				} else {
					require.NotNil(t, db)
					require.Equal(t, tt.wantFederated, isS3TablesFederatedDatabase(db))
				}
			}
			mockGlueSvc.AssertExpectations(t)
		})
	}
}

// TestGlueCreateTableS3TablesFederated exercises the full two-phase create.
func TestGlueCreateTableS3TablesFederated(t *testing.T) {
	ctx := context.Background()
	managedLocation := "file://" + t.TempDir()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()

	mockGlueSvc.On("CreateTable", mock.Anything, mock.MatchedBy(func(in *glue.CreateTableInput) bool {
		return aws.ToString(in.TableInput.Name) == "test_table" &&
			in.TableInput.Parameters[glueParamFormat] == glueTypeIceberg &&
			in.TableInput.StorageDescriptor == nil
	}), mock.Anything).Return(&glue.CreateTableOutput{}, nil).Once()

	allocated := &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		VersionId:         aws.String("1"),
		TableType:         aws.String("customer"),
		Parameters:        map[string]string{glueParamFormat: glueTypeIceberg},
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
	}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: allocated}, nil).Once()

	// LoadTable at the end reads this entry; UpdateTable's Run below fills in the
	// iceberg parameters (including the metadata pointer) before it is read.
	loaded := &types.Table{
		Name:         aws.String("test_table"),
		DatabaseName: aws.String("test_database"),
		// S3 Tables reports its own service TableType plus a FederatedTable marker,
		// exercising the relaxed getRawTable gate on the create success path.
		TableType:         aws.String("customer"),
		FederatedTable:    &types.FederatedTable{ConnectionType: aws.String(s3TablesConnectionType)},
		Parameters:        map[string]string{},
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
	}
	var capturedMetadataLocation string
	mockGlueSvc.On("UpdateTable", mock.Anything, mock.MatchedBy(func(in *glue.UpdateTableInput) bool {
		// The repoint sends EXTERNAL_TABLE even though the allocated entry reports
		// the service type "customer"; live testing confirmed S3 Tables accepts it.
		return in.TableInput != nil && aws.ToString(in.VersionId) == "1" &&
			in.TableInput.Parameters[tableParamTableType] == glueTypeIceberg &&
			aws.ToString(in.TableInput.TableType) == glueTableType
	}), mock.Anything).Run(func(args mock.Arguments) {
		in := args.Get(1).(*glue.UpdateTableInput)
		capturedMetadataLocation = in.TableInput.Parameters[tableParamMetadataLocation]
		loaded.Parameters[tableParamTableType] = glueTypeIceberg
		loaded.Parameters[tableParamMetadataLocation] = capturedMetadataLocation
	}).Return(&glue.UpdateTableOutput{}, nil).Once()

	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: loaded}, nil)

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	tbl, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.NoError(t, err)
	require.Equal(t, TableIdentifier("test_database", "test_table"), tbl.Identifier())
	require.Equal(t, schema.Fields(), tbl.Schema().Fields())
	require.Contains(t, tbl.MetadataLocation(), managedLocation)
	require.Equal(t, capturedMetadataLocation, tbl.MetadataLocation())
	require.FileExists(t, strings.TrimPrefix(capturedMetadataLocation, "file://"))
	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesCleanupOnFailure verifies the allocated entry is
// deleted when the second phase fails, leaving no half-created table behind.
func TestGlueCreateTableS3TablesCleanupOnFailure(t *testing.T) {
	ctx := context.Background()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String("")},
	}}, nil).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "did not assign a storage location")
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesCleanupErrorWrapped surfaces both the original
// failure and the cleanup failure when deleting the allocated entry also fails.
func TestGlueCreateTableS3TablesCleanupErrorWrapped(t *testing.T) {
	ctx := context.Background()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
		Return((*glue.GetTableOutput)(nil), errors.New("get boom")).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, mock.Anything, mock.Anything).
		Return((*glue.DeleteTableOutput)(nil), errors.New("delete boom")).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "get boom")
	require.ErrorContains(t, err, "failed to clean up allocated table")
	require.ErrorContains(t, err, "delete boom")
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesAllocateError returns early without cleanup when
// the initial allocation call itself fails.
func TestGlueCreateTableS3TablesAllocateError(t *testing.T) {
	ctx := context.Background()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return((*glue.CreateTableOutput)(nil), errors.New("allocate boom")).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "failed to allocate S3 Tables storage")
	mockGlueSvc.AssertNotCalled(t, "GetTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesRejectsExplicitLocation verifies an explicit location
// is refused for a federated database and nothing is created.
func TestGlueCreateTableS3TablesRejectsExplicitLocation(t *testing.T) {
	ctx := context.Background()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema,
		catalog.WithLocation("file:///tmp/whatever"))
	require.ErrorContains(t, err, "S3 Tables manages storage automatically")
	mockGlueSvc.AssertNotCalled(t, "CreateTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableExplicitLocationNonFederated confirms an explicit location
// on a non-federated database still takes the generic path.
func TestGlueCreateTableExplicitLocationNonFederated(t *testing.T) {
	ctx := context.Background()
	location := "file://" + t.TempDir()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput(""), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	// The trailing reload is not the point here; fail it fast to avoid a full
	// metadata round-trip. What matters is that the generic create path runs.
	mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
		Return((*glue.GetTableOutput)(nil), errors.New("load boom")).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema,
		catalog.WithLocation(location))
	require.ErrorContains(t, err, "load boom")
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesMissingVersionId fails and rolls back when the
// allocated entry has no Glue version id to commit against.
func TestGlueCreateTableS3TablesMissingVersionId(t *testing.T) {
	ctx := context.Background()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String("file:///tmp/whatever")},
	}}, nil).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "Glue table version id is missing")
	mockGlueSvc.AssertNotCalled(t, "UpdateTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableNonFederatedFallsThrough confirms a non-federated database
// with no location still hits the generic path (and its "no default path" error).
func TestGlueCreateTableNonFederatedFallsThrough(t *testing.T) {
	ctx := context.Background()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput(""), nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "no default path set")
	mockGlueSvc.AssertNotCalled(t, "CreateTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesFederatedIntegration is gated by TEST_S3TABLES_CATALOG_ID
// (<account-id>:s3tablescatalog/<bucket>) and TEST_S3TABLES_DATABASE.
func TestGlueCreateTableS3TablesFederatedIntegration(t *testing.T) {
	catalogID := os.Getenv("TEST_S3TABLES_CATALOG_ID")
	dbName := os.Getenv("TEST_S3TABLES_DATABASE")
	if catalogID == "" || dbName == "" {
		t.Skip()
	}
	assert := require.New(t)
	ctx := context.Background()
	awsCfg, err := config.LoadDefaultConfig(ctx)
	assert.NoError(err)
	ctlg, err := NewCatalog(WithAWSConfig(awsCfg), WithAWSProperties(AWSProperties{CatalogIDKey: catalogID}))
	assert.NoError(err)

	tableName := fmt.Sprintf("it_%d", time.Now().UnixNano())
	ident := TableIdentifier(dbName, tableName)
	schema := s3TablesTestSchema()

	tbl, err := ctlg.CreateTable(ctx, ident, schema)
	assert.NoError(err)
	defer func() { assert.NoError(ctlg.DropTable(ctx, ident)) }()

	assert.Equal(ident, tbl.Identifier())
	assert.Equal(schema.Fields(), tbl.Schema().Fields())
	assert.Contains(tbl.MetadataLocation(), "--table-s3", "metadata must land in the S3 Tables managed location")

	reloaded, err := ctlg.LoadTable(ctx, ident)
	assert.NoError(err)
	assert.Equal(schema.Fields(), reloaded.Schema().Fields())
	assert.Equal(tbl.MetadataLocation(), reloaded.MetadataLocation())
}

// TestGlueGetRawTableTableType covers the TableType gate: EXTERNAL_TABLE and
// federated iceberg entries pass, anything else is rejected.
func TestGlueGetRawTableTableType(t *testing.T) {
	tests := []struct {
		name      string
		tableType string
		params    map[string]string
		federated bool
		wantErr   bool
	}{
		{
			name:      "standard external table",
			tableType: glueTableType,
			params:    map[string]string{tableParamTableType: glueTypeIceberg},
		},
		{
			name:      "s3 tables federated iceberg",
			tableType: "customer",
			params:    map[string]string{tableParamTableType: glueTypeIceberg},
			federated: true,
		},
		{
			name:      "s3 tables federated renaming",
			tableType: "customer",
			params:    map[string]string{tableParamTableType: glueTypeIcebergRenaming},
			federated: true,
		},
		{
			name:      "non-federated iceberg param unexpected type rejected",
			tableType: "customer",
			params:    map[string]string{tableParamTableType: glueTypeIceberg},
			wantErr:   true,
		},
		{
			name:      "non-iceberg unexpected type rejected",
			tableType: "VIRTUAL_VIEW",
			params:    map[string]string{},
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockGlueSvc := &mockGlueClient{}
			glueTable := &types.Table{
				Name:         aws.String("test_table"),
				DatabaseName: aws.String("test_database"),
				TableType:    aws.String(tt.tableType),
				Parameters:   tt.params,
			}
			if tt.federated {
				glueTable.FederatedTable = &types.FederatedTable{ConnectionType: aws.String(s3TablesConnectionType)}
			}
			mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
				DatabaseName: aws.String("test_database"),
				Name:         aws.String("test_table"),
			}, mock.Anything).Return(&glue.GetTableOutput{Table: glueTable}, nil).Once()

			cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
			tbl, err := cat.getRawTable(context.Background(), "test_database", "test_table")
			if tt.wantErr {
				require.ErrorContains(t, err, "is not an EXTERNAL_TABLE")
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.tableType, aws.ToString(tbl.TableType))
			}
			mockGlueSvc.AssertExpectations(t)
		})
	}
}

// TestGlueCreateTableS3TablesRollbackOnMetadataWriteFailure verifies a failed
// metadata write rolls back the allocated entry without issuing UpdateTable.
func TestGlueCreateTableS3TablesRollbackOnMetadataWriteFailure(t *testing.T) {
	ctx := context.Background()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &types.Table{
		Name:         aws.String("test_table"),
		DatabaseName: aws.String("test_database"),
		VersionId:    aws.String("1"),
		// An unregistered IO scheme fails deterministically at metadata write,
		// proving the rollback is triggered by the write and not by a later step.
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String("unregisteredfs://bucket/table")},
	}}, nil).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "scheme not registered")
	mockGlueSvc.AssertNotCalled(t, "UpdateTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesRollbackOnUpdateFailure verifies a rejected repoint
// rolls back the allocated entry.
func TestGlueCreateTableS3TablesRollbackOnUpdateFailure(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	managedLocation := "file://" + dir
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		VersionId:         aws.String("1"),
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
	}}, nil).Once()
	mockGlueSvc.On("UpdateTable", mock.Anything, mock.Anything, mock.Anything).
		Return((*glue.UpdateTableOutput)(nil), errors.New("update rejected")).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "failed to commit S3 Tables table")
	mockGlueSvc.AssertExpectations(t)

	// The best-effort cleanup should have removed the metadata object it wrote.
	leftover, _ := filepath.Glob(filepath.Join(dir, "metadata", "*.metadata.json"))
	require.Empty(t, leftover)
}

// TestGlueCreateTableS3TablesNoRollbackOnLoadFailure verifies that a transient
// failure of the final reload does not delete an already-committed table.
func TestGlueCreateTableS3TablesNoRollbackOnLoadFailure(t *testing.T) {
	ctx := context.Background()
	managedLocation := "file://" + t.TempDir()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		VersionId:         aws.String("1"),
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
	}}, nil).Once()
	mockGlueSvc.On("UpdateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.UpdateTableOutput{}, nil).Once()
	// The trailing reload (LoadTable -> GetTable) fails transiently.
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return((*glue.GetTableOutput)(nil), errors.New("load boom")).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "load boom")
	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesRollbackDetachesContext verifies rollback still runs
// on a detached context when the create is cancelled.
func TestGlueCreateTableS3TablesRollbackDetachesContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, mock.Anything, mock.Anything).
		Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	// The commit load fails and the create is cancelled at the same moment.
	mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
		Run(func(mock.Arguments) { cancel() }).
		Return((*glue.GetTableOutput)(nil), errors.New("commit boom")).Once()
	// The rollback must still see a live (detached) context, not the cancelled one.
	mockGlueSvc.On("DeleteTable",
		mock.MatchedBy(func(c context.Context) bool { return c.Err() == nil }),
		mock.Anything, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorContains(t, err, "commit boom")
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueDropTableRemovesStrandedS3TablesEntry verifies DropTable removes a
// minimal entry (format=ICEBERG, no table_type) left by a failed create.
func TestGlueDropTableRemovesStrandedS3TablesEntry(t *testing.T) {
	ctx := context.Background()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &types.Table{
		Name:           aws.String("test_table"),
		DatabaseName:   aws.String("test_database"),
		TableType:      aws.String("customer"),
		FederatedTable: &types.FederatedTable{ConnectionType: aws.String(s3TablesConnectionType)},
		Parameters:     map[string]string{glueParamFormat: glueTypeIceberg},
	}}, nil).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, &glue.DeleteTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("test_table"),
	}, mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	require.NoError(t, cat.DropTable(ctx, TableIdentifier("test_database", "test_table")))
	mockGlueSvc.AssertExpectations(t)
}

// recordingMemFS registers an in-memory FileIO that records the context's AWS
// config on every resolution.
func recordingMemFS(t *testing.T, scheme string) (*iceio.MemFS, *[]*aws.Config) {
	t.Helper()
	memFS := iceio.NewMemFS()
	recorded := new([]*aws.Config)
	iceio.Unregister(scheme)
	iceio.Register(scheme, func(ctx context.Context, _ *url.URL, _ map[string]string) (iceio.IO, error) {
		*recorded = append(*recorded, awsconfig.FromContext(ctx))

		return memFS, nil
	})
	t.Cleanup(func() { iceio.Unregister(scheme) })

	return memFS, recorded
}

func assertRecordedConfig(t *testing.T, want *aws.Config, recorded *[]*aws.Config) {
	t.Helper()
	require.NotEmpty(t, *recorded, "expected the FileIO to be resolved at least once")
	for _, got := range *recorded {
		require.Same(t, want, got, "metadata IO must use the catalog's configured AWS config")
	}
}

// TestGlueCreateTableS3TablesAllocateAlreadyExists verifies AlreadyExists maps to
// ErrTableAlreadyExists without rolling back a table this call did not create.
func TestGlueCreateTableS3TablesAllocateAlreadyExists(t *testing.T) {
	ctx := context.Background()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, &types.AlreadyExistsException{
			Message: aws.String("Table already exists"),
		}).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.ErrorIs(t, err, catalog.ErrTableAlreadyExists)
	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesWarehouseSet verifies a `warehouse` property does not
// bypass federation: the create still goes through the minimal-entry allocate.
func TestGlueCreateTableS3TablesWarehouseSet(t *testing.T) {
	ctx := context.Background()
	managedLocation := "file://" + t.TempDir()
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	// The minimal allocate entry carries no StorageDescriptor; a warehouse-located
	// create would send one. Matching on that pins the two-phase path.
	mockGlueSvc.On("CreateTable", mock.Anything, mock.MatchedBy(func(in *glue.CreateTableInput) bool {
		return in.TableInput.Parameters[glueParamFormat] == glueTypeIceberg &&
			in.TableInput.StorageDescriptor == nil
	}), mock.Anything).Return(&glue.CreateTableOutput{}, nil).Once()

	allocated := &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		VersionId:         aws.String("1"),
		TableType:         aws.String("customer"),
		Parameters:        map[string]string{glueParamFormat: glueTypeIceberg},
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
	}
	mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.GetTableOutput{Table: allocated}, nil).Once()

	loaded := &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		TableType:         aws.String("customer"),
		FederatedTable:    &types.FederatedTable{ConnectionType: aws.String(s3TablesConnectionType)},
		Parameters:        map[string]string{},
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
	}
	mockGlueSvc.On("UpdateTable", mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			in := args.Get(1).(*glue.UpdateTableInput)
			loaded.Parameters[tableParamTableType] = glueTypeIceberg
			loaded.Parameters[tableParamMetadataLocation] = in.TableInput.Parameters[tableParamMetadataLocation]
		}).Return(&glue.UpdateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.GetTableOutput{Table: loaded}, nil)

	cat := &Catalog{
		glueSvc: mockGlueSvc,
		awsCfg:  &aws.Config{},
		props:   iceberg.Properties{"warehouse": "file:///tmp/warehouse"},
	}
	tbl, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.NoError(t, err)
	require.Contains(t, tbl.MetadataLocation(), managedLocation)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableS3TablesPassesCatalogID pins that every Glue call on the
// two-phase create path carries the federated catalog id.
func TestGlueCreateTableS3TablesPassesCatalogID(t *testing.T) {
	ctx := context.Background()
	managedLocation := "file://" + t.TempDir()
	catalogID := "123456789012:s3tablescatalog/bucket"
	schema := s3TablesTestSchema()

	matchID := func(id *string) bool { return aws.ToString(id) == catalogID }
	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.MatchedBy(func(context.Context) bool { return true }),
		mock.MatchedBy(func(in *glue.GetDatabaseInput) bool { return matchID(in.CatalogId) }),
		mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything,
		mock.MatchedBy(func(in *glue.CreateTableInput) bool { return matchID(in.CatalogId) }),
		mock.Anything).Return(&glue.CreateTableOutput{}, nil).Once()

	allocated := &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		VersionId:         aws.String("1"),
		Parameters:        map[string]string{glueParamFormat: glueTypeIceberg},
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
	}
	mockGlueSvc.On("GetTable", mock.Anything,
		mock.MatchedBy(func(in *glue.GetTableInput) bool { return matchID(in.CatalogId) }),
		mock.Anything).Return(&glue.GetTableOutput{Table: allocated}, nil).Once()

	loaded := &types.Table{
		Name:              aws.String("test_table"),
		DatabaseName:      aws.String("test_database"),
		TableType:         aws.String("customer"),
		FederatedTable:    &types.FederatedTable{ConnectionType: aws.String(s3TablesConnectionType)},
		Parameters:        map[string]string{},
		StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
	}
	mockGlueSvc.On("UpdateTable", mock.Anything,
		mock.MatchedBy(func(in *glue.UpdateTableInput) bool { return matchID(in.CatalogId) }),
		mock.Anything).Run(func(args mock.Arguments) {
		in := args.Get(1).(*glue.UpdateTableInput)
		loaded.Parameters[tableParamTableType] = glueTypeIceberg
		loaded.Parameters[tableParamMetadataLocation] = in.TableInput.Parameters[tableParamMetadataLocation]
	}).Return(&glue.UpdateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything,
		mock.MatchedBy(func(in *glue.GetTableInput) bool { return matchID(in.CatalogId) }),
		mock.Anything).Return(&glue.GetTableOutput{Table: loaded}, nil)

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}, catalogId: aws.String(catalogID)}
	tbl, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.NoError(t, err)
	require.Contains(t, tbl.MetadataLocation(), managedLocation)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueRenameTableS3TablesRejected verifies rename is refused for a federated
// S3 Tables table, which owns its managed storage, before any write.
func TestGlueRenameTableS3TablesRejected(t *testing.T) {
	ctx := context.Background()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, &glue.GetDatabaseInput{
		Name: aws.String("test_database"),
	}, mock.Anything).Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, &glue.GetTableInput{
		DatabaseName: aws.String("test_database"),
		Name:         aws.String("from_table"),
	}, mock.Anything).Return(&glue.GetTableOutput{Table: &types.Table{
		Name:           aws.String("from_table"),
		DatabaseName:   aws.String("test_database"),
		VersionId:      aws.String("1"),
		TableType:      aws.String("customer"),
		FederatedTable: &types.FederatedTable{ConnectionType: aws.String(s3TablesConnectionType)},
		Parameters:     map[string]string{tableParamTableType: glueTypeIceberg},
	}}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: &aws.Config{}}
	_, err := cat.RenameTable(ctx,
		TableIdentifier("test_database", "from_table"),
		TableIdentifier("test_database", "to_table"))
	require.ErrorContains(t, err, "renaming is not supported for S3 Tables managed tables")
	mockGlueSvc.AssertNotCalled(t, "CreateTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertNotCalled(t, "DeleteTable", mock.Anything, mock.Anything, mock.Anything)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCreateTableUsesCatalogAwsConfig pins that the generic create path writes
// and reads metadata with the catalog's configured AWS config.
func TestGlueCreateTableUsesCatalogAwsConfig(t *testing.T) {
	ctx := context.Background()
	const scheme = "gluecreatecredcfg"
	_, recorded := recordingMemFS(t, scheme)
	awsCfg := &aws.Config{Region: "cred-regression"}
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, mock.Anything, mock.Anything).
		Return(federatedDatabaseOutput(""), nil).Once()
	var metadataLoc string
	mockGlueSvc.On("CreateTable", mock.Anything, mock.MatchedBy(func(in *glue.CreateTableInput) bool {
		metadataLoc = in.TableInput.Parameters[tableParamMetadataLocation]

		return true
	}), mock.Anything).Return(&glue.CreateTableOutput{}, nil).Once()

	loaded := &types.Table{
		Name:         aws.String("test_table"),
		DatabaseName: aws.String("test_database"),
		TableType:    aws.String(glueTableType),
		Parameters:   map[string]string{},
	}
	mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
		Run(func(mock.Arguments) {
			loaded.Parameters[tableParamTableType] = glueTypeIceberg
			loaded.Parameters[tableParamMetadataLocation] = metadataLoc
		}).Return(&glue.GetTableOutput{Table: loaded}, nil)

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: awsCfg, props: iceberg.Properties{"warehouse": scheme + "://bucket"}}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.NoError(t, err)
	assertRecordedConfig(t, awsCfg, recorded)
}

// TestGlueCommitS3TablesTableUsesCatalogAwsConfig pins the catalog AWS config on
// the metadata write and the fs.Remove cleanup after a failed UpdateTable.
func TestGlueCommitS3TablesTableUsesCatalogAwsConfig(t *testing.T) {
	ctx := context.Background()
	const scheme = "gluecommits3credcfg"
	const catalogID = "123456789012:s3tablescatalog/bucket"
	_, recorded := recordingMemFS(t, scheme)
	managedLocation := scheme + "://bucket/test_table"
	awsCfg := &aws.Config{Region: "cred-regression"}
	schema := s3TablesTestSchema()

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetDatabase", mock.Anything, mock.Anything, mock.Anything).
		Return(federatedDatabaseOutput("aws:s3tables"), nil).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()
	mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.GetTableOutput{Table: &types.Table{
			Name:              aws.String("test_table"),
			DatabaseName:      aws.String("test_database"),
			VersionId:         aws.String("1"),
			StorageDescriptor: &types.StorageDescriptor{Location: aws.String(managedLocation)},
		}}, nil).Once()
	// Fail the repoint so the fs.Remove cleanup runs; the entry is then rolled back.
	mockGlueSvc.On("UpdateTable", mock.Anything, mock.Anything, mock.Anything).
		Return((*glue.UpdateTableOutput)(nil), errors.New("update boom")).Once()
	mockGlueSvc.On("DeleteTable", mock.Anything, mock.MatchedBy(func(in *glue.DeleteTableInput) bool {
		return aws.ToString(in.CatalogId) == catalogID
	}), mock.Anything).Return(&glue.DeleteTableOutput{}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: awsCfg, catalogId: aws.String(catalogID)}
	_, err := cat.CreateTable(ctx, TableIdentifier("test_database", "test_table"), schema)
	require.Error(t, err)
	assertRecordedConfig(t, awsCfg, recorded)
	mockGlueSvc.AssertExpectations(t)
}

// TestGlueCommitTableUsesCatalogAwsConfig pins that CommitTable writes metadata
// with the catalog's configured AWS config.
func TestGlueCommitTableUsesCatalogAwsConfig(t *testing.T) {
	ctx := context.Background()
	const scheme = "gluecommitcredcfg"
	_, recorded := recordingMemFS(t, scheme)
	awsCfg := &aws.Config{Region: "cred-regression"}
	ident := TableIdentifier("test_database", "test_table")

	mockGlueSvc := &mockGlueClient{}
	mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.GetTableOutput{}, &types.EntityNotFoundException{}).Once()
	mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
		Return(&glue.CreateTableOutput{}, nil).Once()

	cat := &Catalog{glueSvc: mockGlueSvc, awsCfg: awsCfg}
	_, _, err := cat.CommitTable(ctx, ident, []table.Requirement{table.AssertCreate()}, []table.Update{
		table.NewSetLocationUpdate(scheme + "://bucket/test_table"),
	})
	require.NoError(t, err)
	assertRecordedConfig(t, awsCfg, recorded)
	mockGlueSvc.AssertExpectations(t)
}

type openRecordingFS struct {
	*iceio.MemFS
	factoryConfigs []*aws.Config
	openConfigs    []*aws.Config
}

func (f *openRecordingFS) Open(ctx context.Context, name string) (iceio.File, error) {
	f.openConfigs = append(f.openConfigs, awsconfig.FromContext(ctx))

	return f.MemFS.Open(ctx, name)
}

func TestGlueTableFSUsesCatalogAwsConfig(t *testing.T) {
	const scheme = "gluetablefsaws"
	const tableLoc = scheme + "://bucket/test_table"
	const metadataLoc = tableLoc + "/metadata/00000-00000000-0000-0000-0000-000000000000.metadata.json"

	newRecordingRegistry := func(t *testing.T) (*iceio.Registry, *openRecordingFS) {
		t.Helper()
		recFS := &openRecordingFS{MemFS: iceio.NewMemFS()}
		writeGluePurgeTableMetadata(t, recFS.MemFS, tableLoc, metadataLoc, nil)
		reg := &iceio.Registry{}
		require.NoError(t, reg.Register(scheme, func(ctx context.Context, _ *url.URL, _ map[string]string) (iceio.IO, error) {
			recFS.factoryConfigs = append(recFS.factoryConfigs, awsconfig.FromContext(ctx))

			return recFS, nil
		}))

		return reg, recFS
	}

	t.Run("load_fs_refresh_commit_and_register_preserve_catalog_aws_config", func(t *testing.T) {
		reg, recFS := newRecordingRegistry(t)
		cat, err := NewCatalog(
			WithAWSConfig(aws.Config{Region: "cred-regression"}),
			WithIORegistry(reg),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })

		glueTbl := gluePurgeTable(metadataLoc)
		glueTbl.VersionId = aws.String("1")
		mockGlueSvc := &mockGlueClient{}
		mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
			Return(&glue.GetTableOutput{Table: &glueTbl}, nil)
		mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
			Return(&glue.CreateTableOutput{}, nil).Once()
		mockGlueSvc.On("UpdateTable", mock.Anything, mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) {
				in := args.Get(1).(*glue.UpdateTableInput)
				glueTbl.Parameters = in.TableInput.Parameters
				glueTbl.VersionId = aws.String("2")
			}).Return(&glue.UpdateTableOutput{}, nil).Once()
		cat.glueSvc = mockGlueSvc

		tbl, err := cat.LoadTable(t.Context(), TableIdentifier("test_database", "test_table"))
		require.NoError(t, err)
		require.Len(t, recFS.factoryConfigs, 1)

		// Subsequent table.FS calls with a bare context must still see the catalog AWS config.
		_, err = tbl.FS(t.Context())
		require.NoError(t, err)
		require.Len(t, recFS.factoryConfigs, 2)

		// Catalog AWS config also takes precedence over an unrelated caller context config.
		callerCtx := awsconfig.NewContext(t.Context(), &aws.Config{Region: "caller-other"})
		_, err = tbl.FS(callerCtx)
		require.NoError(t, err)
		require.Len(t, recFS.factoryConfigs, 3)

		require.NoError(t, tbl.Refresh(t.Context()))
		require.Len(t, recFS.factoryConfigs, 4)
		_, err = tbl.FS(t.Context())
		require.NoError(t, err)
		require.Len(t, recFS.factoryConfigs, 5)

		txn := tbl.NewTransaction()
		require.NoError(t, txn.SetProperties(iceberg.Properties{"k": "v"}))
		committed, err := txn.Commit(t.Context())
		require.NoError(t, err)
		beforeCommittedFS := len(recFS.factoryConfigs)
		_, err = committed.FS(t.Context())
		require.NoError(t, err)
		require.Equal(t, beforeCommittedFS+1, len(recFS.factoryConfigs))

		registered, err := cat.RegisterTable(t.Context(), TableIdentifier("test_database", "test_table"), metadataLoc)
		require.NoError(t, err)
		beforeRegisteredFS := len(recFS.factoryConfigs)
		_, err = registered.FS(t.Context())
		require.NoError(t, err)
		require.Equal(t, beforeRegisteredFS+1, len(recFS.factoryConfigs))

		assertRecordedConfig(t, cat.awsCfg, &recFS.factoryConfigs)
		assertRecordedConfig(t, cat.awsCfg, &recFS.openConfigs)
		mockGlueSvc.AssertExpectations(t)
	})

	t.Run("purge_table_uses_catalog_aws_config", func(t *testing.T) {
		reg, recFS := newRecordingRegistry(t)
		cat, err := NewCatalog(
			WithAWSConfig(aws.Config{Region: "cred-regression"}),
			WithIORegistry(reg),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })

		glueTbl := gluePurgeTable(metadataLoc)
		mockGlueSvc := &mockGlueClient{}
		mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
			Return(&glue.GetTableOutput{Table: &glueTbl}, nil)
		mockGlueSvc.On("DeleteTable", mock.Anything, mock.Anything, mock.Anything).
			Return(&glue.DeleteTableOutput{}, nil).Once()
		cat.glueSvc = mockGlueSvc

		require.NoError(t, cat.PurgeTable(t.Context(), TableIdentifier("test_database", "test_table")))
		// LoadTable (initial metadata read) + maintenance.PurgeFiles (tbl.FS).
		require.GreaterOrEqual(t, len(recFS.factoryConfigs), 2)
		assertRecordedConfig(t, cat.awsCfg, &recFS.factoryConfigs)
		assertRecordedConfig(t, cat.awsCfg, &recFS.openConfigs)
		_, openErr := recFS.MemFS.Open(t.Context(), metadataLoc)
		require.Error(t, openErr)
		mockGlueSvc.AssertExpectations(t)
	})

	t.Run("without_catalog_aws_config_preserves_caller_context", func(t *testing.T) {
		reg, recFS := newRecordingRegistry(t)
		callerCfg := &aws.Config{Region: "caller-supplied"}
		callerCtx := awsconfig.NewContext(t.Context(), callerCfg)

		cat, err := NewCatalog(
			WithAWSProperties(AWSProperties{"warehouse": scheme + "://bucket"}),
			WithIORegistry(reg),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, cat.Close()) })
		require.Nil(t, cat.awsCfg)

		glueTbl := gluePurgeTable(metadataLoc)
		glueTbl.VersionId = aws.String("1")
		mockGlueSvc := &mockGlueClient{}
		mockGlueSvc.On("GetDatabase", mock.Anything, mock.Anything, mock.Anything).
			Return(federatedDatabaseOutput(""), nil).Once()
		mockGlueSvc.On("GetTable", mock.Anything, mock.Anything, mock.Anything).
			Return(&glue.GetTableOutput{Table: &glueTbl}, nil)
		mockGlueSvc.On("CreateTable", mock.Anything, mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) {
				in := args.Get(1).(*glue.CreateTableInput)
				glueTbl.Parameters = in.TableInput.Parameters
			}).Return(&glue.CreateTableOutput{}, nil).Twice()
		mockGlueSvc.On("UpdateTable", mock.Anything, mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) {
				in := args.Get(1).(*glue.UpdateTableInput)
				glueTbl.Parameters = in.TableInput.Parameters
				glueTbl.VersionId = aws.String("2")
			}).Return(&glue.UpdateTableOutput{}, nil).Once()
		cat.glueSvc = mockGlueSvc

		created, err := cat.CreateTable(callerCtx, TableIdentifier("test_database", "test_table"), s3TablesTestSchema())
		require.NoError(t, err)
		_, err = created.FS(callerCtx)
		require.NoError(t, err)

		_, _, err = cat.CommitTable(callerCtx, TableIdentifier("test_database", "test_table"), nil, []table.Update{
			table.NewSetPropertiesUpdate(iceberg.Properties{"k": "v"}),
		})
		require.NoError(t, err)

		registered, err := cat.RegisterTable(callerCtx, TableIdentifier("test_database", "test_table"), metadataLoc)
		require.NoError(t, err)
		_, err = registered.FS(callerCtx)
		require.NoError(t, err)

		require.GreaterOrEqual(t, len(recFS.factoryConfigs), 6)
		assertRecordedConfig(t, callerCfg, &recFS.factoryConfigs)
		assertRecordedConfig(t, callerCfg, &recFS.openConfigs)
		mockGlueSvc.AssertExpectations(t)
	})
}
