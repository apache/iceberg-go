<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# CLI

Install the latest released CLI:

```sh
go install github.com/apache/iceberg-go/cmd/iceberg@latest
```

This page follows `main`. To run the examples against that branch, use:

```sh
go install github.com/apache/iceberg-go/cmd/iceberg@main
iceberg --version
```

Go installs the binary in `GOBIN` or, by default, in `$(go env GOPATH)/bin`.
Add that directory to `PATH` to use the examples below. From a source
checkout, `go build ./cmd/iceberg` builds a local binary. For v0.8.0, see
[the CLI guide at that tag](https://github.com/apache/iceberg-go/blob/v0.8.0/website/src/cli.md).

## Connecting to a catalog

Start a local REST catalog (the default `--catalog` type):
```
docker pull apache/iceberg-rest-fixture:latest
docker run -p 8181:8181 apache/iceberg-rest-fixture:latest
```
and run the `iceberg` CLI pointing to the REST API server:
```
iceberg --uri http://localhost:8181 list
┌─────┐
| IDs |
| --- |
└─────┘
```

Catalog connection flags are global and apply to every subcommand:

| Flag | Description |
| ---- | ----------- |
| `--catalog` | Catalog type: `rest` (default), `glue`, `hive`, `hadoop`, `sql`, `dynamodb`. |
| `--uri` | Catalog URI (REST/Hive), SQL DSN, or DynamoDB endpoint override |
| `--warehouse` | Warehouse location |
| `--catalog-property` | Extra catalog property as `key=value` (repeatable; REST catalogs only) |
| `--dynamodb-table-name` | DynamoDB backing table name (default `iceberg`) |
| `--credential` | Credentials for the catalog |
| `--token` | OAuth token (skips OAuth flow) |
| `--scope` | OAuth scope (default `catalog`) |
| `--catalog-name` | Catalog name to load from config file (default `default`) |
| `--config` | Path to a config file |
| `--aws-profile` | AWS named profile to use (Glue/DynamoDB catalogs); overrides `aws-profile` in the config file |
| `--sql-driver` | `database/sql` driver name for the SQL catalog. The default CLI binary only compiles in `sqliteshim`; other drivers require a custom build. |
| `--sql-dialect` | SQL dialect for the SQL catalog. The SQL catalog library supports `postgres`, `mysql`, `sqlite`, `mssql`, and `oracle`, but the default CLI binary only ships the `sqlite` dialect via `sqliteshim`. Other dialects need a custom build that blank-imports their `database/sql` drivers. |

To avoid passing flags every time, define a config file at `~/.iceberg-go.yaml`:
```yaml
default-catalog: default
catalog:
  default:
    type: rest
    uri: http://localhost:8181
    warehouse: s3://my-warehouse
```

SQL catalog example:
```yaml
catalog:
  local:
    type: sql
    uri: file:iceberg-catalog.db
    warehouse: file:///tmp/warehouse
    sql-driver: sqliteshim
    sql-dialect: sqlite
```

Flags on the command line override values from the config file.

## Output format

All commands accept `--output text` (default, human-readable) or `--output json` (machine-readable, suitable for piping into `jq` or scripts).

## Catalog and namespace commands

**Create namespace**
```
iceberg --uri http://localhost:8181 create namespace taxitrips
```

**List namespaces**
```
iceberg --uri http://localhost:8181 list
┌───────────┐
| IDs       |
| --------- |
| taxitrips |
└───────────┘
```

**Create table**

Note: only the identity transform is supported for `--partition-spec` at this moment.
```shell
# Create a simple table with REST catalog and object store
iceberg create table default.table-1 \
        --properties write.format.default=parquet \
        --partition-spec foo \
        --sort-order foo:desc:nulls-last \
        --schema '[{"id":1,"name":"foo","type":"string","required":false},{"id":2,"name":"bar","type":"int","required":true}]' \
        --catalog rest \
        --uri http://localhost:8181
Table default.table-1 created successfully

# Describe the newly created table
iceberg describe --catalog rest --uri http://localhost:8181 default.table-1
Table format version │ 2
Metadata location    │ s3://warehouse/default/table-1/metadata/00000-f0ccaadd-d988-482e-99da-3a37870288fe.metadata.json
Table UUID           │ 33fa3fac-e638-4335-a085-343c6d9e7de5
Last updated         │ 2025-07-21T21:31:52.562Z
Sort Order           │ 1: [
                     │ 1 desc nulls-last
                     │ ]
Partition Spec       │ [
                     │  1000: foo: identity(1)
                     │ ]

Current Schema, id=0
├── 1: foo: optional string
└── 2: bar: required int

Current Snapshot │

Snapshots

Properties
key                             │ value
-----------------------------------------
write.format.default            │ parquet
write.parquet.compression-codec │ zstd
```

Drop a table or namespace with `iceberg drop table` or
`iceberg drop namespace`. Use `iceberg rename` to rename a table and
`iceberg properties get|set|remove` to work with table or namespace
properties. Each command accepts `--help`.

### Views

The CLI supports creating, listing, describing, and dropping views on catalogs that implement the optional `ViewCatalog` capability.

**Create a view**

```sh
iceberg create view my_db.daily_events \
  --schema '[{"id":1,"name":"event_date","type":"date","required":false}]' \
  --sql 'SELECT event_date FROM my_db.events' \
  --dialect spark \
  --default-namespace my_db
```

The following options are available:

| Flag | Description |
|---|---|
| `--schema` | View schema as a JSON array of fields (required) |
| `--sql` | SQL query defining the view (required) |
| `--dialect` | SQL dialect of the view definition (required) |
| `--default-namespace` | Default namespace for resolving references; defaults to the view's own namespace |
| `--default-catalog` | Default catalog for resolving references in the view SQL. Unset by default, which per the view spec means the view's own catalog. Set it for Trino if the SQL has table names without a catalog. |
| `--properties` | View properties as key=value pairs |
| `--location-uri` | Location URI for the view |

The CLI configuration key `default-catalog` selects the catalog used by the CLI itself. The `--default-catalog` flag above instead sets the view's default catalog for resolving SQL references.

**List views**

```sh
iceberg list --views my_db
```

**Describe a view**

```sh
iceberg describe view my_db.daily_events
```

The `view` keyword is optional: `iceberg describe my_db.daily_events` also finds a view when no table or namespace has that name.

**Drop a view**

```sh
iceberg drop view my_db.daily_events
```

View descriptions support both text and JSON output through `--output text` and `--output json`.

Catalogs that do not implement `ViewCatalog` return an explicit unsupported-operation error.

## Inspecting tables

### `info` — single-screen summary

```shell
iceberg info my_db.events
```
Reports format version, location, current snapshot, schema, partition spec, sort order, snapshot count, ref count, and property count for a table.

### `snapshots` — snapshot history

```shell
iceberg snapshots my_db.events
```
Lists all snapshots with timestamp, parent snapshot, operation (`append`, `overwrite`, `delete`, `replace`), and added/deleted data file counts.

### `refs` — branches and tags

```shell
iceberg refs my_db.events
iceberg refs --type branch my_db.events
iceberg refs --type tag    my_db.events
```
Lists snapshot refs along with their retention settings (`max-ref-age`, `max-snapshot-age`, `min-snapshots-to-keep`).

### `partition-stats` — partition statistics files

```shell
iceberg partition-stats my_db.events                          # current snapshot
iceberg partition-stats --snapshot-id 7234981023498 my_db.events
iceberg partition-stats --all my_db.events                    # all snapshots
```

### `files` — data files

```shell
iceberg files my_db.events                              # current snapshot
iceberg files --history my_db.events                    # all snapshots
iceberg files --scan-planning-mode remote my_db.events  # from a server-side scan plan
```
By default `files` reads the manifest list and manifests itself and prints them as a tree: snapshot, manifest, then each manifest entry.

With `--scan-planning-mode remote` or `auto`, or when a REST catalog sets `scan-planning-mode=server` for the table, `files` plans a scan of the current snapshot instead and lists the data files it returns, each with its delete files. A scan plan carries no manifests, so the tree has no manifest level, and it only shows live files. `--history` needs every snapshot's manifests and fails in this mode, as does `--scan-planning-mode local` on a `server` table.

`compact` plans its input with a table scan, so it follows the catalog's `scan-planning-mode` as well. Every other command reads table metadata directly.

### `schema --show-defaults`

```shell
iceberg schema --show-defaults my_db.events
```
Prints the schema and surfaces each field's `initial-default` and `write-default` — useful when debugging schema-evolution behavior.

## Snapshot maintenance

### `expire-snapshots`

Drop old snapshots so their unreferenced data files become eligible for cleanup.

| Flag | Description |
| ---- | ----------- |
| `--older-than DURATION` | Expire snapshots older than the given duration (`7d`, `168h`) |
| `--retain-last N` | Always keep at least N snapshots, regardless of age |
| `--dry-run` | List what would be expired without committing |
| `--yes` | Skip the confirmation prompt |

```shell
# Preview
iceberg expire-snapshots --older-than 7d --dry-run my_db.events

# Commit, retaining at least 5 snapshots
iceberg expire-snapshots --older-than 7d --retain-last 5 my_db.events
```

For REST catalogs, expiration and `--dry-run` load full snapshot history.
The catalog's snapshot loading mode still applies to other commands.

### `clean-orphan-files`

Remove data files in the table location that are not referenced by any snapshot's manifests (e.g. left behind by failed writes).

| Flag | Description |
| ---- | ----------- |
| `--older-than DURATION` | Only consider files older than this (default `72h`, gives in-flight writes time to finish) |
| `--location PATH` | Scan a different directory (e.g. an old warehouse path after migration) |
| `--dry-run` | List orphan files without deleting |
| `--yes` | Skip the confirmation prompt |

```shell
iceberg clean-orphan-files --dry-run my_db.events
iceberg clean-orphan-files --older-than 5d my_db.events
iceberg clean-orphan-files --location s3://old-warehouse/my_db/events my_db.events
```

Orphan cleanup, including `--dry-run`, requires complete snapshot history and
`gc.enabled=true`. For REST catalogs, cleanup and `--dry-run` load full
snapshot history, even with `snapshot-loading-mode=refs`.

## File maintenance

### Data-file compaction

Preview the groups that compaction would rewrite with `compact analyze`.
Use `compact run` to write replacements. By default it bin-packs each group.
Both commands accept `--target-file-size` for output files.

```sh
iceberg compact analyze --target-file-size 268435456 my_db.events
iceberg compact run --target-file-size 268435456 my_db.events
```

`--max-group-size` caps input bytes per group for either command.
`compact run --sort` sorts each group by the table's default sort order.

```sh
iceberg compact run --sort --max-group-size 536870912 my_db.events
```

See [compaction](./api.md#compaction-rewrite-data-files) for sort strategy
tradeoffs and `iceberg compact run --help` for additional options.

### Manifest rewrites

`rewrite-manifests` reorganizes the table's manifests. Use `--spec-id`
to select a partition spec and `--target-manifest-size` to override the
table's target size in bytes.

```sh
iceberg rewrite-manifests --spec-id 0 my_db.events
```

### `remove-dangling-deletes`

Remove position and equality delete files, and deletion vectors, that no
longer apply to any data file, for example after compaction rewrote the data
files they pointed at. The command commits one snapshot that drops their
manifest references. It does not delete physical files, which older snapshots
may still reference; `expire-snapshots` and `clean-orphan-files` reclaim them.
Install the [`@main` build](#cli) to try it.

| Flag | Description |
| ---- | ----------- |
| `--branch NAME` | Clean a branch other than `main` |
| `--dry-run` | List dangling delete files without committing |
| `--yes` | Skip the confirmation prompt |

```sh
iceberg remove-dangling-deletes --dry-run my_db.events
iceberg remove-dangling-deletes --branch audit my_db.events
```

## Rollback

Reset the current snapshot pointer to a previous snapshot. The target must be an ancestor of the current snapshot.

| Flag | Description |
| ---- | ----------- |
| `--snapshot-id ID` | Snapshot to roll back to (required) |
| `--yes` | Skip the confirmation prompt |

```shell
iceberg rollback --snapshot-id 6891234567890 my_db.events
```

## Format upgrade

Upgrade the table format version (metadata-only operation; no data files are rewritten). Refuses downgrades and same-version "upgrades".

| Flag | Description |
| ---- | ----------- |
| `--dry-run` | Show what would change without committing |
| `--yes` | Skip the confirmation prompt |

```shell
iceberg upgrade --dry-run my_db.events 2
iceberg upgrade my_db.events 2
```

## Branches and tags

### `branch create`

```shell
iceberg branch create my_db.events ml-experiment-v3
```

| Flag | Description |
| ---- | ----------- |
| `--snapshot-id ID` | Snapshot the branch points at (default: current snapshot) |
| `--max-ref-age DURATION` | Branch itself expires after this age |
| `--max-snapshot-age DURATION` | Snapshots on the branch older than this can be expired |
| `--min-snapshots-to-keep N` | Always retain at least N snapshots on the branch |
| `--yes` | Skip the confirmation prompt |

```shell
iceberg branch create \
  --snapshot-id 7234981023498 \
  --max-ref-age 30d \
  --max-snapshot-age 7d \
  --min-snapshots-to-keep 10 \
  my_db.events audit-2026-q2
```

### `branch fast-forward`

```shell
iceberg branch fast-forward my_db.events main audit
```

Advance the target branch to the source branch or tag. The command checks
ancestry and fails if histories have diverged. If the target does not exist,
it creates a branch at the source snapshot. The confirmation prompt shows the
previous and next snapshot IDs, or explicitly says a new branch will be created.
Use `--yes` to skip confirmation.

### `branch replace`

```shell
iceberg branch replace my_db.events main 7234981023498
```

Move an existing branch to any known snapshot, without an ancestry check.
This can discard the branch's current history from the branch head. The prompt
shows both the previous and next snapshot IDs. Retention settings are preserved.
Use `--yes` to skip confirmation.

For both commands, the REST server's `snapshot-loading-mode=refs` setting may omit
historical snapshots needed for ancestry checks or replacement. The CLI cannot
override this setting; configure the REST server with `snapshot-loading-mode=all`.

### `tag create`

```shell
iceberg tag create my_db.events pre-migration-v4
```

| Flag | Description |
| ---- | ----------- |
| `--snapshot-id ID` | Snapshot the tag points at (default: current snapshot) |
| `--max-ref-age DURATION` | Tag is auto-cleaned after this age |
| `--yes` | Skip the confirmation prompt |

```shell
iceberg tag create \
  --snapshot-id 7234981023498 \
  --max-ref-age 90d \
  my_db.events monthly-backup-may
```

### Delete a branch or tag

```sh
iceberg branch delete my_db.events audit-2026-q2
iceberg tag delete my_db.events monthly-backup-may
```

## Automation

Two flags make these commands safe to run from cron jobs or CI:

- `--yes` skips the interactive prompt. Without it in a non-interactive environment, the CLI exits with `stdin is not a terminal: use --yes to confirm in non-interactive mode` rather than hanging.
- `--output json` emits structured output that can be consumed by `jq` and downstream tooling.

Daily maintenance over every table in a namespace:
```bash
#!/bin/bash
TABLES=$(iceberg list my_db --output json | jq -r '.identifiers[].name')
for table in $TABLES; do
  iceberg expire-snapshots --older-than 7d --retain-last 3 --yes \
    --output json "my_db.$table"
  iceberg clean-orphan-files --older-than 3d --yes \
    --output json "my_db.$table"
done
```

Tag tables before a deploy:
```bash
iceberg tag create --yes my_db.events "pre-deploy-$VERSION"
iceberg tag create --yes my_db.users  "pre-deploy-$VERSION"
```

Audit-only report (no commits):
```bash
iceberg expire-snapshots --older-than 7d --dry-run --output json my_db.events \
  | jq '{table, would_expire: .expired_snapshot_count}'
```

## Safety features

Every write command has multiple layers of protection:

- **`--dry-run`** — shows the would-be effect without committing. Look for `[DRY RUN]` in text output or `"dry_run": true` in JSON.
- **`--yes`** — required to skip the prompt; without it, non-interactive shells get an explicit error rather than hanging.
- **TTY detection** — interactive prompts are only shown when stdout is a terminal.
- **Ancestor validation** — `rollback` rejects target snapshots that are not in the current branch's history.
- **Version check** — `upgrade` refuses same-version or downgrade requests.
