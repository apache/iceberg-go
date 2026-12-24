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

package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadConfig(t *testing.T) {
	t.Run("explicit file contents", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		contents := []byte("default-catalog: test\n")
		require.NoError(t, os.WriteFile(path, contents, 0o600))

		data, err := LoadConfig(path)
		require.NoError(t, err)
		assert.Equal(t, contents, data)
	})

	t.Run("explicit relative config path", func(t *testing.T) {
		t.Chdir(t.TempDir())
		contents := []byte("max-workers: 7\n")
		require.NoError(t, os.WriteFile("relative.yaml", contents, 0o600))

		data, err := LoadConfig("relative.yaml")
		require.NoError(t, err)
		assert.Equal(t, contents, data)
	})

	t.Run("implicit home directory config", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		contents := []byte("max-workers: 3\n")
		require.NoError(t, os.WriteFile(filepath.Join(home, cfgFile), contents, 0o600))

		data, err := LoadConfig("")
		require.NoError(t, err)
		assert.Equal(t, contents, data)
	})

	t.Run("implicit missing config", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		data, err := LoadConfig("")
		require.NoError(t, err)
		assert.Nil(t, data)
	})

	t.Run("implicit config ignores GOICEBERG_HOME", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		alternateHome := t.TempDir()
		t.Setenv("GOICEBERG_HOME", alternateHome)
		require.NoError(t, os.WriteFile(filepath.Join(alternateHome, cfgFile), []byte("max-workers: 7\n"), 0o600))

		data, err := LoadConfig("")
		require.NoError(t, err)
		assert.Nil(t, data)
	})

	t.Run("implicit config with unavailable home", func(t *testing.T) {
		t.Setenv("HOME", "")
		if _, err := os.UserHomeDir(); err == nil {
			t.Skip("this platform still resolves a home directory without HOME")
		}
		_, err := LoadConfig("")
		require.Error(t, err)
		assert.ErrorContains(t, err, "resolve home directory")
	})

	t.Run("explicit missing config", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "missing.yaml")
		_, err := LoadConfig(path)
		require.Error(t, err)
		assert.ErrorIs(t, err, os.ErrNotExist)
		assert.ErrorContains(t, err, path)
	})

	t.Run("explicit path is directory", func(t *testing.T) {
		path := t.TempDir()
		_, err := LoadConfig(path)
		require.Error(t, err)
		assert.ErrorContains(t, err, path)
	})
}

// An unreadable explicit file remains best-effort for the EnvConfig helper.
func TestFromConfigFilesIgnoresReadErrors(t *testing.T) {
	configHome := t.TempDir()
	t.Setenv("GOICEBERG_HOME", configHome)
	require.NoError(t, os.Mkdir(filepath.Join(configHome, cfgFile), 0o700))

	cfg := fromConfigFiles()
	assert.Equal(t, "default", cfg.DefaultCatalog)
	assert.Equal(t, defaultMaxWorkers, cfg.MaxWorkers)
}

var testArgs = []struct {
	file     []byte
	catName  string
	expected *CatalogConfig
}{
	// config file does not exist; empty name falls back to built-in "default"
	{nil, "", nil},
	// config does not have requested catalog
	{[]byte(`
catalog:
  custom-catalog:
    type: rest
    uri: http://localhost:8181/
    output: text
    credential: client-id:client-secret
    warehouse: catalog_name
`), "default", nil},
	// default catalog
	{
		[]byte(`
catalog:
  default:
    type: rest
    uri: http://localhost:8181/
    output: text
    credential: client-id:client-secret
    warehouse: catalog_name
`), "default",
		&CatalogConfig{
			CatalogType: "rest",
			URI:         "http://localhost:8181/",
			Output:      "text",
			Credential:  "client-id:client-secret",
			Warehouse:   "catalog_name",
		},
	},
	// custom catalog
	{
		[]byte(`
catalog:
  custom-catalog:
    type: rest
    uri: http://localhost:8181/
    output: text
    credential: client-id:client-secret
    warehouse: catalog_name
`), "custom-catalog",
		&CatalogConfig{
			CatalogType: "rest",
			URI:         "http://localhost:8181/",
			Output:      "text",
			Credential:  "client-id:client-secret",
			Warehouse:   "catalog_name",
		},
	},
	// include rest options
	{
		[]byte(`
catalog:
  default:
    type: rest
    warehouse: "arn:aws:s3tables:us-east-1:account-id:bucket/bucketname"
    uri: "https://s3tables.us-east-1.amazonaws.com/iceberg"
    rest:
      sigv4-enabled: true
      signing-name: "s3tables"
      signing-region: "us-east-1"
`), "default",
		&CatalogConfig{
			CatalogType: "rest",
			URI:         "https://s3tables.us-east-1.amazonaws.com/iceberg",
			Warehouse:   "arn:aws:s3tables:us-east-1:account-id:bucket/bucketname",
			RestOptions: &RestOptions{
				SigV4Enabled:  true,
				SigningName:   "s3tables",
				SigningRegion: "us-east-1",
			},
		},
	},
	// glue catalog with aws-profile
	{
		[]byte(`
catalog:
  default:
    type: glue
    aws-profile: my-aws-profile
`), "default",
		&CatalogConfig{
			CatalogType: "glue",
			AWSProfile:  "my-aws-profile",
		},
	},
	// sql catalog with driver/dialect
	{
		[]byte(`
catalog:
  default:
    type: sql
    uri: file:iceberg-catalog.db
    warehouse: file:///tmp/warehouse
    sql-driver: sqliteshim
    sql-dialect: sqlite
`), "default",
		&CatalogConfig{
			CatalogType: "sql",
			URI:         "file:iceberg-catalog.db",
			Warehouse:   "file:///tmp/warehouse",
			SQLDriver:   "sqliteshim",
			SQLDialect:  "sqlite",
		},
	},
	// empty name resolves via the file's default-catalog field
	{
		[]byte(`
default-catalog: custom-catalog
catalog:
  custom-catalog:
    type: rest
    uri: http://localhost:8181/
    warehouse: my_wh
`), "",
		&CatalogConfig{
			CatalogType: "rest",
			URI:         "http://localhost:8181/",
			Warehouse:   "my_wh",
		},
	},
	// properties map passed through to the REST catalog
	{
		[]byte(`
catalog:
  default:
    type: rest
    uri: http://localhost:8181/
    properties:
      rest.auth.type: google
      header.x-goog-user-project: my-project
`), "default",
		&CatalogConfig{
			CatalogType: "rest",
			URI:         "http://localhost:8181/",
			Properties: &CatalogProperties{
				"rest.auth.type":             "google",
				"header.x-goog-user-project": "my-project",
			},
		},
	},
	// explicit name takes precedence over the file's default-catalog
	{
		[]byte(`
default-catalog: custom-catalog
catalog:
  custom-catalog:
    type: rest
    uri: http://localhost:8181/
  other:
    type: rest
    uri: http://other:8181/
`), "other",
		&CatalogConfig{
			CatalogType: "rest",
			URI:         "http://other:8181/",
		},
	},
}

func TestParseConfig(t *testing.T) {
	for _, tt := range testArgs {
		actual, err := ParseConfig(tt.file, tt.catName)
		require.NoError(t, err)
		assert.Equal(t, tt.expected, actual)
	}
}

func TestParseConfigMalformed(t *testing.T) {
	_, err := ParseConfig([]byte(":\t[broken yaml"), "default")
	assert.Error(t, err)
}
