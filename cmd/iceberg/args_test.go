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
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/alexflint/go-arg"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArgsParsing(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		check   func(t *testing.T, a Args)
		wantErr bool
	}{
		{
			name: "list without parent",
			args: []string{"list"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.List)
				assert.Equal(t, "", a.List.Parent)
			},
		},
		{
			name: "list with parent namespace",
			args: []string{"list", "prod.db"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.List)
				assert.Equal(t, "prod.db", a.List.Parent)
			},
		},
		{
			name: "list with page-size",
			args: []string{"list", "prod.db", "--page-size", "100"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.List)
				assert.Equal(t, "prod.db", a.List.Parent)
				assert.Equal(t, 100, a.List.PageSize)
			},
		},
		{
			name: "list defaults page-size to zero",
			args: []string{"list"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.List)
				assert.Equal(t, 0, a.List.PageSize)
			},
		},
		{
			name: "describe direct identifier",
			args: []string{"describe", "prod.db.events"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Describe)
				assert.Equal(t, "prod.db.events", a.Describe.Identifier)
				assert.Equal(t, "", a.Describe.Target)
			},
		},
		{
			name: "describe namespace with identifier",
			args: []string{"describe", "namespace", "prod.db"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Describe)
				assert.Equal(t, "namespace", a.Describe.Identifier)
				assert.Equal(t, "prod.db", a.Describe.Target)
			},
		},
		{
			name: "describe table with identifier",
			args: []string{"describe", "table", "prod.db.events"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Describe)
				assert.Equal(t, "table", a.Describe.Identifier)
				assert.Equal(t, "prod.db.events", a.Describe.Target)
			},
		},
		{
			name: "schema",
			args: []string{"schema", "prod.db.events"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Schema)
				assert.Equal(t, "prod.db.events", a.Schema.TableID)
			},
		},
		{
			name: "uuid",
			args: []string{"uuid", "prod.db.events"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Uuid)
				assert.Equal(t, "prod.db.events", a.Uuid.TableID)
			},
		},
		{
			name: "location",
			args: []string{"location", "prod.db.events"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Location)
				assert.Equal(t, "prod.db.events", a.Location.TableID)
			},
		},
		{
			name: "files with history",
			args: []string{"files", "--history", "prod.db.events"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Files)
				assert.Equal(t, "prod.db.events", a.Files.TableID)
				assert.True(t, a.Files.History)
			},
		},
		{
			name: "rename",
			args: []string{"rename", "ns.old_table", "ns.new_table"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Rename)
				assert.Equal(t, "ns.old_table", a.Rename.From)
				assert.Equal(t, "ns.new_table", a.Rename.To)
			},
		},
		{
			name: "create namespace",
			args: []string{"create", "namespace", "prod.db"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Create)
				require.NotNil(t, a.Create.Namespace)
				assert.Equal(t, "prod.db", a.Create.Namespace.Identifier)
			},
		},
		{
			name: "create table with schema",
			args: []string{"create", "table", "prod.db.t", "--schema", `[{"name":"id","type":"int"}]`},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Create)
				require.NotNil(t, a.Create.Table)
				assert.Equal(t, "prod.db.t", a.Create.Table.Identifier)
				assert.Equal(t, `[{"name":"id","type":"int"}]`, a.Create.Table.Schema)
			},
		},
		{
			name: "drop table",
			args: []string{"drop", "table", "prod.db.events"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Drop)
				require.NotNil(t, a.Drop.Table)
				assert.Equal(t, "prod.db.events", a.Drop.Table.Identifier)
				assert.False(t, a.Drop.Table.Purge)
			},
		},
		{
			name: "drop table with --purge",
			args: []string{"drop", "table", "prod.db.events", "--purge"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Drop)
				require.NotNil(t, a.Drop.Table)
				assert.Equal(t, "prod.db.events", a.Drop.Table.Identifier)
				assert.True(t, a.Drop.Table.Purge)
			},
		},
		{
			name: "properties get",
			args: []string{"properties", "get", "table", "prod.db.t", "write.format.default"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Properties)
				require.NotNil(t, a.Properties.Get)
				assert.Equal(t, "table", a.Properties.Get.Type)
				assert.Equal(t, "prod.db.t", a.Properties.Get.Identifier)
				assert.Equal(t, "write.format.default", a.Properties.Get.PropName)
			},
		},
		{
			name: "properties set",
			args: []string{"properties", "set", "namespace", "prod.db", "location", "s3://bucket/path"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Properties)
				require.NotNil(t, a.Properties.Set)
				assert.Equal(t, "namespace", a.Properties.Set.Type)
				assert.Equal(t, "prod.db", a.Properties.Set.Identifier)
				assert.Equal(t, "location", a.Properties.Set.PropName)
				assert.Equal(t, "s3://bucket/path", a.Properties.Set.Value)
			},
		},
		{
			name: "compact analyze",
			args: []string{"compact", "analyze", "prod.db.events", "--target-file-size", "134217728", "--rewrite-all"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Compact)
				require.NotNil(t, a.Compact.Analyze)
				assert.Equal(t, "prod.db.events", a.Compact.Analyze.TableID)
				assert.Equal(t, int64(134217728), a.Compact.Analyze.TargetFileSize)
				assert.True(t, a.Compact.Analyze.RewriteAll)
			},
		},
		{
			name: "compact run with all flags",
			args: []string{"compact", "run", "prod.db.events", "--partial-progress", "--preserve-dead-equality-deletes", "--sort", "--rewrite-all", "--max-group-size", "10737418240"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Compact)
				require.NotNil(t, a.Compact.Run)
				assert.Equal(t, "prod.db.events", a.Compact.Run.TableID)
				assert.True(t, a.Compact.Run.PartialProgress)
				assert.True(t, a.Compact.Run.PreserveDeadEqualityDeletes)
				assert.True(t, a.Compact.Run.Sort)
				assert.True(t, a.Compact.Run.RewriteAll)
				assert.Equal(t, int64(10737418240), a.Compact.Run.MaxGroupSize)
			},
		},
		{
			name: "rewrite-manifests with flags",
			args: []string{"rewrite-manifests", "prod.db.events", "--target-manifest-size", "8388608", "--spec-id", "2"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.RewriteManifests)
				assert.Equal(t, "prod.db.events", a.RewriteManifests.TableID)
				assert.Equal(t, int64(8388608), a.RewriteManifests.TargetManifestSize)
				assert.Equal(t, 2, a.RewriteManifests.SpecID)
			},
		},
		{
			name: "rewrite-manifests defaults",
			args: []string{"rewrite-manifests", "prod.db.events"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.RewriteManifests)
				assert.Equal(t, int64(0), a.RewriteManifests.TargetManifestSize)
				assert.Equal(t, -1, a.RewriteManifests.SpecID)
			},
		},
		{
			name: "global flags",
			args: []string{"--catalog", "glue", "--output", "json", "--warehouse", "s3://wh", "list"},
			check: func(t *testing.T, a Args) {
				assert.Equal(t, "glue", a.Catalog)
				assert.Equal(t, "json", a.Output)
				assert.Equal(t, "s3://wh", a.Warehouse)
				require.NotNil(t, a.List)
			},
		},
		{
			name: "aws-profile flag",
			args: []string{"--catalog", "glue", "--aws-profile", "my-profile", "list"},
			check: func(t *testing.T, a Args) {
				assert.Equal(t, "my-profile", a.AWSProfile)
			},
		},
		{
			name: "repeatable catalog property flag",
			args: []string{
				"--catalog-property", "header.Accept=a,b",
				"--catalog-property", "rest.auth.type=google",
				"list",
			},
			check: func(t *testing.T, a Args) {
				assert.Equal(t, []string{
					"header.Accept=a,b",
					"rest.auth.type=google",
				}, a.CatalogProperty)
			},
		},
		{
			name: "rollback with snapshot id",
			args: []string{"rollback", "prod.db.events", "--snapshot-id", "123", "--yes"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Rollback)
				assert.Equal(t, "prod.db.events", a.Rollback.TableID)
				require.NotNil(t, a.Rollback.SnapshotID)
				assert.Equal(t, int64(123), *a.Rollback.SnapshotID)
				assert.Equal(t, "", a.Rollback.Timestamp)
				assert.True(t, a.Rollback.Yes)
			},
		},
		{
			name: "rollback with timestamp",
			args: []string{"rollback", "prod.db.events", "--timestamp", "2026-01-15T03:00:00Z"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Rollback)
				assert.Equal(t, "prod.db.events", a.Rollback.TableID)
				assert.Nil(t, a.Rollback.SnapshotID)
				assert.Equal(t, "2026-01-15T03:00:00Z", a.Rollback.Timestamp)
			},
		},
		{
			name:    "describe without identifier errors",
			args:    []string{"describe"},
			wantErr: true,
		},
		{
			name:    "schema without table errors",
			args:    []string{"schema"},
			wantErr: true,
		},
		{
			name: "list views",
			args: []string{"list", "--views", "prod.db"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.List)
				assert.True(t, a.List.Views)
				assert.Equal(t, "prod.db", a.List.Parent)
			},
		},
		{
			name: "create view",
			args: []string{
				"create", "view", "prod.db.v",
				"--schema", `[{"name":"id","type":"int"}]`,
				"--sql", "SELECT id FROM prod.db.events",
				"--dialect", "spark",
				"--default-namespace", "prod.db",
				"--properties", "owner=analytics",
				"--location-uri", "s3://warehouse/views/v",
				"--default-catalog", "analytics",
			},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Create)
				require.NotNil(t, a.Create.View)

				v := a.Create.View
				assert.Equal(t, "prod.db.v", v.Identifier)
				assert.Equal(t, `[{"name":"id","type":"int"}]`, v.Schema)
				assert.Equal(t, "SELECT id FROM prod.db.events", v.SQL)
				assert.Equal(t, "spark", v.Dialect)
				assert.Equal(t, "prod.db", v.DefaultNamespace)
				assert.Equal(t, "owner=analytics", v.Properties)
				assert.Equal(t, "s3://warehouse/views/v", v.LocationURI)
				assert.Equal(t, "analytics", v.DefaultCatalog)
			},
		},
		{
			name: "describe view",
			args: []string{"describe", "view", "prod.db.v"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Describe)
				assert.Equal(t, "view", a.Describe.Identifier)
				assert.Equal(t, "prod.db.v", a.Describe.Target)
			},
		},
		{
			name: "drop view",
			args: []string{"drop", "view", "prod.db.v"},
			check: func(t *testing.T, a Args) {
				require.NotNil(t, a.Drop)
				require.NotNil(t, a.Drop.View)
				assert.Equal(t, "prod.db.v", a.Drop.View.Identifier)
			},
		},
		{
			name: "create view requires dialect",
			args: []string{
				"create", "view", "prod.db.v",
				"--schema", `[{"name":"id","type":"int"}]`,
				"--sql", "SELECT id FROM prod.db.events",
			},
			wantErr: true,
		},
		{
			name: "create view requires schema",
			args: []string{
				"create", "view", "prod.db.v",
				"--sql", "SELECT id FROM prod.db.events",
				"--dialect", "spark",
			},
			wantErr: true,
		},
		{
			name: "create view requires sql",
			args: []string{
				"create", "view", "prod.db.v",
				"--schema", `[{"name":"id","type":"int"}]`,
				"--dialect", "spark",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var a Args
			p, err := arg.NewParser(arg.Config{}, &a)
			require.NoError(t, err)

			err = p.Parse(tt.args)
			if tt.wantErr {
				assert.Error(t, err)

				return
			}

			require.NoError(t, err)
			tt.check(t, a)
		})
	}
}

func TestResolveCatalogName(t *testing.T) {
	tests := []struct {
		name          string
		explicitFlags map[string]bool
		flagValue     string
		want          string
	}{
		// explicit --catalog-name wins and is passed through
		{"explicit flag wins", map[string]bool{"catalog-name": true}, "prod", "prod"},
		// no flag: return "" so ParseConfig falls back to default-catalog / "default"
		{"no flag returns empty string", map[string]bool{}, "default", ""},
		// other flags set but not catalog-name: still falls back
		{"other flags set only", map[string]bool{"uri": true}, "default", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, resolveCatalogName(tt.explicitFlags, tt.flagValue))
		})
	}
}

func TestApplyConfigFileFailsClosed(t *testing.T) {
	t.Run("explicit missing file", func(t *testing.T) {
		args := Args{Config: filepath.Join(t.TempDir(), "missing.yaml")}
		err := applyConfigFile(&args, map[string]bool{"config": true})
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("malformed file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		require.NoError(t, os.WriteFile(path, []byte(":\t[broken yaml"), 0o600))
		args := Args{Config: path}
		err := applyConfigFile(&args, map[string]bool{"config": true})
		require.ErrorContains(t, err, "parse config file")
		require.ErrorContains(t, err, path)
	})

	t.Run("missing selected catalog", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		require.NoError(t, os.WriteFile(path, []byte("catalog:\n  available:\n    type: rest\n"), 0o600))
		args := Args{Config: path, CatalogName: "missing"}
		err := applyConfigFile(&args, map[string]bool{"config": true, "catalog-name": true})
		require.EqualError(t, err, `catalog "missing" not found in config file `+path)
	})

	t.Run("valid selected catalog", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		require.NoError(t, os.WriteFile(path, []byte("catalog:\n  selected:\n    type: rest\n    uri: http://catalog.example\n"), 0o600))
		args := Args{Config: path, CatalogName: "selected"}
		err := applyConfigFile(&args, map[string]bool{"config": true, "catalog-name": true})
		require.NoError(t, err)
		require.Equal(t, "http://catalog.example", args.URI)
	})
}

func TestCLIExplicitMissingConfigFailsBeforeCatalogInit(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a subprocess")
	}

	path := filepath.Join(t.TempDir(), "missing.yaml")
	cmd := exec.Command(os.Args[0], "list", "--config", path)
	cmd.Env = append(os.Environ(), icebergCLISubprocessEnv+"=1")
	out, err := cmd.CombinedOutput()

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "expected non-zero exit; output: %s", out)
	assert.Equal(t, 1, exitErr.ExitCode())
	assert.Contains(t, string(out), "configuration error")
	assert.Contains(t, string(out), path)
}

func TestCLIRejectsUnknownOutput(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a subprocess")
	}

	home := t.TempDir()
	cmd := exec.Command(os.Args[0], "--output", "yaml", "list")
	cmd.Env = append(os.Environ(), icebergCLISubprocessEnv+"=1", "HOME="+home, "USERPROFILE="+home)
	_, err := cmd.Output()

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	assert.Equal(t, 1, exitErr.ExitCode())
	assert.Contains(t, string(exitErr.Stderr),
		`unsupported output value "yaml" (supported values: json, text)`)
}

func TestCLIRejectsUnknownOutputFromConfig(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a subprocess")
	}

	path := filepath.Join(t.TempDir(), "config.yaml")
	config := `catalog:
  default:
    type: rest
    uri: http://catalog.example
    output: yaml
`
	require.NoError(t, os.WriteFile(path, []byte(config), 0o600))

	cmd := exec.Command(os.Args[0], "list", "--config", path)
	cmd.Env = append(os.Environ(), icebergCLISubprocessEnv+"=1")
	out, err := cmd.CombinedOutput()

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "expected non-zero exit; output: %s", out)
	assert.Equal(t, 1, exitErr.ExitCode())
	assert.Contains(t, string(out),
		`unsupported output value "yaml" (supported values: json, text)`)
}

func TestCLIAcceptsMixedCaseCatalogType(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a subprocess")
	}

	restMux := http.NewServeMux()
	restMux.HandleFunc("/v1/config", func(w http.ResponseWriter, req *http.Request) {
		require.Equal(t, http.MethodGet, req.Method)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"defaults":{},"overrides":{},"endpoints":["GET /v1/{prefix}/namespaces"]}`))
	})
	restMux.HandleFunc("/v1/namespaces", func(w http.ResponseWriter, req *http.Request) {
		require.Equal(t, http.MethodGet, req.Method)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"namespaces":[]}`))
	})
	restSrv := httptest.NewServer(restMux)
	defer restSrv.Close()

	glueMux := http.NewServeMux()
	glueMux.HandleFunc("/", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		_, _ = w.Write([]byte(`{"DatabaseList":[]}`))
	})
	glueSrv := httptest.NewServer(glueMux)
	defer glueSrv.Close()

	hadoopWarehouse := t.TempDir()

	sqlWarehouse := t.TempDir()
	sqlDB := filepath.Join(t.TempDir(), "catalog.db")
	sqlURI := "file:" + sqlDB
	sqlWarehouseURI := "file://" + sqlWarehouse

	// A raw TCP listener stands in for a Hive metastore: the CLI only needs to
	// get far enough to open a connection to prove "HIVE"/"Hive" were recognized
	// as the Hive catalog type. It has no Thrift handshake, so the command still
	// fails, but with an EOF/protocol error rather than "unrecognized catalog type".
	hiveLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer hiveLn.Close()
	go func() {
		for {
			conn, err := hiveLn.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()
	hiveURI := "thrift://" + hiveLn.Addr().String()

	tests := []struct {
		name string
		args []string
		env  []string
		// wantErr is set for cases where the catalog type is recognized but the
		// backend call itself is expected to fail (e.g. no real Hive metastore
		// behind the raw TCP listener).
		wantErr bool
		// wantUnrecognized is set only for catalog type values that must still be
		// rejected outright, to keep that failure mode distinguishable from
		// wantErr above.
		wantUnrecognized bool
		// wantContains, when set with wantErr, asserts a substring of stderr/stdout
		// so "not implemented" failures stay distinguishable from other errors.
		wantContains string
	}{
		{
			name: "rest lowercase",
			args: []string{"list", "--catalog", "rest", "--uri", restSrv.URL},
		},
		{
			name: "rest uppercase",
			args: []string{"list", "--catalog", "REST", "--uri", restSrv.URL},
		},
		{
			name: "rest mixed case",
			args: []string{"list", "--catalog", "Rest", "--uri", restSrv.URL},
		},
		{
			name: "glue uppercase",
			args: []string{"list", "--catalog", "GLUE"},
			env: []string{
				"AWS_ENDPOINT_URL=" + glueSrv.URL,
				"AWS_ACCESS_KEY_ID=test",
				"AWS_SECRET_ACCESS_KEY=test",
				"AWS_REGION=us-east-1",
			},
		},
		{
			name: "glue mixed case",
			args: []string{"list", "--catalog", "Glue"},
			env: []string{
				"AWS_ENDPOINT_URL=" + glueSrv.URL,
				"AWS_ACCESS_KEY_ID=test",
				"AWS_SECRET_ACCESS_KEY=test",
				"AWS_REGION=us-east-1",
			},
		},
		{
			name: "hadoop uppercase",
			args: []string{"list", "--catalog", "HADOOP", "--warehouse", hadoopWarehouse},
		},
		{
			name: "hadoop mixed case",
			args: []string{"list", "--catalog", "Hadoop", "--warehouse", hadoopWarehouse},
		},
		{
			name:    "hive uppercase",
			args:    []string{"list", "--catalog", "HIVE", "--uri", hiveURI},
			wantErr: true,
		},
		{
			name:    "hive mixed case",
			args:    []string{"list", "--catalog", "Hive", "--uri", hiveURI},
			wantErr: true,
		},
		{
			name: "sql lowercase",
			args: []string{
				"list", "--catalog", "sql",
				"--uri", sqlURI,
				"--sql-driver", "sqliteshim",
				"--sql-dialect", "sqlite",
				"--warehouse", sqlWarehouseURI,
			},
		},
		{
			name: "sql uppercase",
			args: []string{
				"list", "--catalog", "SQL",
				"--uri", sqlURI,
				"--sql-driver", "sqliteshim",
				"--sql-dialect", "sqlite",
				"--warehouse", sqlWarehouseURI,
			},
		},
		{
			name: "sql mixed case",
			args: []string{
				"list", "--catalog", "Sql",
				"--uri", sqlURI,
				"--sql-driver", "sqliteshim",
				"--sql-dialect", "sqlite",
				"--warehouse", sqlWarehouseURI,
			},
		},
		{
			// Missing --sql-driver must reach the SQL registrar (catalog.Load),
			// not fail as an unrecognized catalog type.
			name: "sql without sql-driver reaches registrar",
			args: []string{
				"list", "--catalog", "sql",
				"--uri", sqlURI,
				"--sql-dialect", "sqlite",
				"--warehouse", sqlWarehouseURI,
			},
			wantErr:      true,
			wantContains: "must provide driver",
		},
		{
			name:         "dynamodb requires a warehouse",
			args:         []string{"list", "--catalog", "dynamodb"},
			wantErr:      true,
			wantContains: "DynamoDB catalog requires a warehouse",
		},
		{
			name:         "dynamodb uppercase requires a warehouse",
			args:         []string{"list", "--catalog", "DYNAMODB"},
			wantErr:      true,
			wantContains: "DynamoDB catalog requires a warehouse",
		},
		{
			name:             "unknown catalog type is still rejected",
			args:             []string{"list", "--catalog", "RESTX", "--uri", restSrv.URL},
			wantUnrecognized: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], tt.args...)
			cmd.Env = append(os.Environ(), icebergCLISubprocessEnv+"=1")
			cmd.Env = append(cmd.Env, tt.env...)
			out, err := cmd.CombinedOutput()

			if tt.wantUnrecognized {
				require.Error(t, err, "output: %s", out)
				require.Contains(t, string(out), "unrecognized catalog type")

				return
			}

			if tt.wantErr {
				require.Error(t, err, "output: %s", out)
				require.NotContains(t, string(out), "unrecognized catalog type")
				if tt.wantContains != "" {
					require.Contains(t, string(out), tt.wantContains)
				}

				return
			}

			require.NoError(t, err, "output: %s", out)
		})
	}
}

func TestMergeConfSQLOptions(t *testing.T) {
	fileCfg := &config.CatalogConfig{
		CatalogType: "sql",
		URI:         "file:from-config.db",
		Warehouse:   "file:///tmp/from-config-wh",
		Credential:  "config-credential",
		SQLDriver:   "sqliteshim",
		SQLDialect:  "sqlite",
	}

	t.Run("file values applied when flags absent", func(t *testing.T) {
		var a Args
		mergeConf(fileCfg, &a, map[string]bool{})
		assert.Equal(t, "sql", a.Catalog)
		assert.Equal(t, "file:from-config.db", a.URI)
		assert.Equal(t, "file:///tmp/from-config-wh", a.Warehouse)
		assert.Equal(t, "config-credential", a.Credential)
		assert.Equal(t, "sqliteshim", a.SQLDriver)
		assert.Equal(t, "sqlite", a.SQLDialect)
	})

	t.Run("explicit flags win over file", func(t *testing.T) {
		a := Args{
			Catalog:    "rest",
			URI:        "file:cli.db",
			Warehouse:  "file:///tmp/cli-wh",
			Credential: "cli-credential",
			SQLDriver:  "mysql",
			SQLDialect: "mysql",
		}
		mergeConf(fileCfg, &a, map[string]bool{
			"catalog": true, "uri": true, "warehouse": true, "credential": true,
			"sql-driver": true, "sql-dialect": true,
		})
		assert.Equal(t, "rest", a.Catalog)
		assert.Equal(t, "file:cli.db", a.URI)
		assert.Equal(t, "file:///tmp/cli-wh", a.Warehouse)
		assert.Equal(t, "cli-credential", a.Credential)
		assert.Equal(t, "mysql", a.SQLDriver)
		assert.Equal(t, "mysql", a.SQLDialect)
	})
}

func TestMergeConfAWSProfile(t *testing.T) {
	fileCfg := &config.CatalogConfig{AWSProfile: "file-profile"}

	t.Run("file value applied when flag absent", func(t *testing.T) {
		var a Args
		mergeConf(fileCfg, &a, map[string]bool{})
		assert.Equal(t, "file-profile", a.AWSProfile)
	})

	t.Run("cli value preserved when flag explicit", func(t *testing.T) {
		a := Args{AWSProfile: "cli-profile"}
		mergeConf(fileCfg, &a, map[string]bool{"aws-profile": true})
		assert.Equal(t, "cli-profile", a.AWSProfile)
	})
}

func TestMergeConfCatalogProperties(t *testing.T) {
	fileCfg := &config.CatalogConfig{
		CatalogType: "rest",
		Properties: &config.CatalogProperties{
			"rest.auth.type":             "google",
			"header.x-goog-user-project": "file-project",
		},
	}

	t.Run("file properties applied when catalog flag absent", func(t *testing.T) {
		var a Args
		mergeConf(fileCfg, &a, map[string]bool{})
		assert.Equal(t, map[string]string{
			"rest.auth.type":             "google",
			"header.x-goog-user-project": "file-project",
		}, a.CatalogProps)
	})

	t.Run("file properties skipped when catalog flag changes type", func(t *testing.T) {
		a := Args{Catalog: "hadoop"}
		mergeConf(fileCfg, &a, map[string]bool{"catalog": true})
		assert.Nil(t, a.CatalogProps)
	})

	t.Run("file properties kept when catalog flag repeats file type", func(t *testing.T) {
		a := Args{Catalog: "rest"}
		mergeConf(fileCfg, &a, map[string]bool{"catalog": true})
		assert.Equal(t, map[string]string{
			"rest.auth.type":             "google",
			"header.x-goog-user-project": "file-project",
		}, a.CatalogProps)
	})

	t.Run("file properties kept when file catalog type is omitted", func(t *testing.T) {
		omitted := &config.CatalogConfig{Properties: fileCfg.Properties}
		a := Args{Catalog: "rest"}
		mergeConf(omitted, &a, map[string]bool{"catalog": true})
		assert.Equal(t, map[string]string{
			"rest.auth.type":             "google",
			"header.x-goog-user-project": "file-project",
		}, a.CatalogProps)
	})

	t.Run("omitted file catalog type defaults to rest and skips other types", func(t *testing.T) {
		omitted := &config.CatalogConfig{Properties: fileCfg.Properties}
		a := Args{Catalog: "hadoop"}
		mergeConf(omitted, &a, map[string]bool{"catalog": true})
		assert.Nil(t, a.CatalogProps)
	})
}

func TestCatalogProperties(t *testing.T) {
	props, err := catalogProperties(Args{
		CatalogProps: map[string]string{
			"rest.auth.type":             "basic",
			"header.x-goog-user-project": "file-project",
		},
		CatalogProperty: []string{
			"rest.auth.type=google",
			"header.Accept=a,b",
			"header.x-extra=value",
		},
	})
	require.NoError(t, err)

	assert.Equal(t, iceberg.Properties{
		"rest.auth.type":             "google",
		"header.x-goog-user-project": "file-project",
		"header.Accept":              "a,b",
		"header.x-extra":             "value",
	}, props)

	_, err = catalogProperties(Args{CatalogProperty: []string{"missing-equals"}})
	require.ErrorContains(t, err, "expected key=value")

	_, err = catalogProperties(Args{CatalogProperty: []string{"=value"}})
	require.ErrorContains(t, err, "key cannot be empty")
}

func TestInitCatalogRESTCatalogProperties(t *testing.T) {
	var googProject, accept string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		googProject = r.Header.Get("X-Goog-User-Project")
		accept = r.Header.Get("Accept")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
	}))
	defer srv.Close()

	cat := initCatalog(context.Background(), Args{
		Catalog:      "rest",
		URI:          srv.URL,
		CatalogProps: map[string]string{"header.x-goog-user-project": "my-project"},
		CatalogProperty: []string{
			"header.Accept=a,b",
		},
	}, nil)
	defer cat.Close()

	assert.Equal(t, "my-project", googProject)
	assert.Equal(t, "a,b", accept)
}

func TestInitCatalogURIFlagOverridesURIProperty(t *testing.T) {
	var aRequests, bRequests []string

	makeServer := func(requests *[]string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			*requests = append(*requests, r.URL.Path)
			switch r.URL.Path {
			case "/v1/config":
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
			case "/v1/namespaces":
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"namespaces":[]}`))
			default:
				http.NotFound(w, r)
			}
		}))
	}
	serverA := makeServer(&aRequests)
	defer serverA.Close()
	serverB := makeServer(&bRequests)
	defer serverB.Close()

	cat := initCatalog(context.Background(), Args{
		Catalog:      "rest",
		URI:          serverA.URL,
		CatalogProps: map[string]string{"uri": serverB.URL},
	}, nil)
	defer cat.Close()

	_, err := cat.ListNamespaces(context.Background(), nil)
	require.NoError(t, err)
	assert.Contains(t, aRequests, "/v1/config")
	assert.Contains(t, aRequests, "/v1/namespaces")
	assert.Empty(t, bRequests)
}

func TestInitCatalogDedicatedFlagsOverrideProperties(t *testing.T) {
	var warehouse, authorization string
	var scopes []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/oauth/tokens":
			if err := r.ParseForm(); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)

				return
			}
			scopes = append(scopes, r.PostForm.Get("scope"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"session-token","token_type":"Bearer","expires_in":3600}`))
		case "/v1/config":
			warehouse = r.URL.Query().Get("warehouse")
			authorization = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
		case "/v1/namespaces":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"namespaces":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cat := initCatalog(context.Background(), Args{
		Catalog:    "rest",
		URI:        srv.URL,
		Warehouse:  "s3://cli-warehouse",
		Credential: "client:secret",
		Scope:      "cli-scope",
		CatalogProps: map[string]string{
			"warehouse":  "s3://property-warehouse",
			"credential": "client:wrong-secret",
			"scope":      "property-scope",
		},
	}, map[string]bool{"scope": true})
	defer cat.Close()

	_, err := cat.ListNamespaces(context.Background(), nil)
	require.NoError(t, err)
	assert.Equal(t, "s3://cli-warehouse", warehouse)
	assert.Equal(t, "Bearer session-token", authorization)
	assert.Equal(t, []string{"cli-scope", "cli-scope"}, scopes)
}

func TestInitCatalogPropertyScopeWhenFlagNotExplicit(t *testing.T) {
	var scopes []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/oauth/tokens":
			if err := r.ParseForm(); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)

				return
			}
			scopes = append(scopes, r.PostForm.Get("scope"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"session-token","token_type":"Bearer","expires_in":3600}`))
		case "/v1/config":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
		case "/v1/namespaces":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"namespaces":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cat := initCatalog(context.Background(), Args{
		Catalog:         "rest",
		URI:             srv.URL,
		Credential:      "client:secret",
		Scope:           "catalog",
		CatalogProps:    map[string]string{"scope": "property-scope"},
		CatalogProperty: []string{"scope=property-scope"},
	}, nil)
	defer cat.Close()

	_, err := cat.ListNamespaces(context.Background(), nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"property-scope", "property-scope"}, scopes)
}

func TestCLIRejectsCatalogPropertiesForNonRESTCatalog(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns a subprocess")
	}

	t.Run("flag", func(t *testing.T) {
		cmd := exec.Command(os.Args[0],
			"list", "--catalog", "hadoop",
			"--warehouse", t.TempDir(),
			"--catalog-property", "rest.auth.type=google")
		cmd.Env = append(os.Environ(), icebergCLISubprocessEnv+"=1")
		out, err := cmd.CombinedOutput()

		var exitErr *exec.ExitError
		require.ErrorAs(t, err, &exitErr, "output: %s", out)
		assert.Equal(t, 1, exitErr.ExitCode())
		assert.Contains(t, string(out), "only supported for REST catalogs")
	})

	t.Run("config file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.yaml")
		cfg := `catalog:
  default:
    type: hadoop
    warehouse: file:///tmp/warehouse
    properties:
      rest.auth.type: google
`
		require.NoError(t, os.WriteFile(path, []byte(cfg), 0o600))

		cmd := exec.Command(os.Args[0], "list", "--config", path)
		cmd.Env = append(os.Environ(), icebergCLISubprocessEnv+"=1")
		out, err := cmd.CombinedOutput()

		var exitErr *exec.ExitError
		require.ErrorAs(t, err, &exitErr, "output: %s", out)
		assert.Equal(t, 1, exitErr.ExitCode())
		assert.Contains(t, string(out), "only supported for REST catalogs")
	})
}
