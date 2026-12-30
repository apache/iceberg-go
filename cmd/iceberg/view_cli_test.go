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
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func runViewCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()

	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), icebergCLISubprocessEnv+"=1")

	out, err := cmd.CombinedOutput()

	return string(out), err
}

func TestViewCommandsThroughMain(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns CLI subprocesses")
	}

	dir := t.TempDir()

	catalogArgs := []string{
		"--catalog", "sql",
		"--catalog-name", "cli-view-test",
		"--uri", "file:" + filepath.Join(dir, "catalog.db"),
		"--warehouse", "file://" + filepath.ToSlash(filepath.Join(dir, "warehouse")),
		"--sql-driver", "sqliteshim",
		"--sql-dialect", "sqlite",
	}

	run := func(args ...string) string {
		out, err := runViewCLI(t, append(catalogArgs, args...)...)
		require.NoError(t, err, "CLI output: %s", out)

		return out
	}

	run("create", "namespace", "db")
	run("create", "namespace", "other")

	createOutput := run(
		"create", "view", "db.v",
		"--schema", `[{"id":1,"name":"id","required":false,"type":"int"}]`,
		"--sql", "SELECT 1 AS id",
		"--dialect", "spark",
		"--default-namespace", "other",
		"--default-catalog", "analytics",
	)
	assert.Contains(t, createOutput, "View db.v created successfully")

	listOutput := run("list", "--views", "db")
	assert.Contains(t, listOutput, "db.v")

	describeOutput := run("describe", "view", "db.v")
	assert.Contains(t, describeOutput, "SELECT 1 AS id")
	assert.Contains(t, describeOutput, "spark")
	assert.Contains(t, describeOutput, "Default catalog")
	assert.Contains(t, describeOutput, "analytics")
	assert.Regexp(t, `Default namespace[^\n]*other`, describeOutput)

	// describe without the "view" keyword falls back to views.
	assert.Contains(t, run("describe", "db.v"), "SELECT 1 AS id")

	dropOutput := run("drop", "view", "db.v")
	assert.Contains(t, dropOutput, "View db.v dropped successfully")
}

func TestViewCommandsUnsupportedCatalogThroughMain(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns CLI subprocess")
	}

	warehouse := filepath.Join(t.TempDir(), "warehouse")

	out, err := runViewCLI(
		t,
		"--catalog", "hadoop",
		"--warehouse", warehouse,
		"create", "view", "db.v",
		"--schema", `[{"id":1,"name":"id","required":false,"type":"int"}]`,
		"--sql", "SELECT 1 AS id",
		"--dialect", "spark",
	)

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "CLI output: %s", out)
	assert.Equal(t, 1, exitErr.ExitCode())
	assert.Contains(t, out, "does not support view operations")
}
