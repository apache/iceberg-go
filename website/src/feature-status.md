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

# Feature Status

This page tracks Apache Iceberg Go on `main` and mirrors the support tables in
the project [README](https://github.com/apache/iceberg-go/blob/main/README.md).
For released behavior, see the feature matrix in the corresponding Git tag,
such as [v0.8.0](https://github.com/apache/iceberg-go/blob/v0.8.0/website/src/feature-status.md).

## Spec format version coverage

Apache Iceberg Go reads and writes table format versions 1, 2, and 3. The maximum supported version is enforced at [`table/metadata.go`](https://github.com/apache/iceberg-go/blob/main/table/metadata.go) (`supportedTableFormatVersion = 3`). For active tracking, see issues [#589 (V3)](https://github.com/apache/iceberg-go/issues/589) and [#829 (V2 completion)](https://github.com/apache/iceberg-go/issues/829).

### V1

V1 tables support Parquet reads and writes and Avro reads. See
[data file formats](#read--write-data) for details.

Data-file reads support Parquet and a subset of ORC files. The ORC reader
preserves Iceberg field IDs from ORC type attributes and streams Arrow batches
for supported primitive types, nested structs, and lists. It currently supports ORC
NONE, ZLIB, and SNAPPY compression. Timestamp values without a timezone support
microsecond and nanosecond units when the stripe writer zone is UTC/GMT or
absent (interpreted as UTC). Row-lineage metadata fields retain their reserved IDs.
Unsupported encodings (including ZSTD), variant, geometry/geography,
timestamp-instant values, non-UTC timestamp writer zones, maps, decimals above 18 digits,
dates with presence streams or before 1582-10-15,
dotted top-level field names, and partial ORC scan task
ranges return errors. ORC data-file writing is not implemented.

### V2

| Feature | Status |
|---|---|
| Sequence numbers | Supported |
| Manifest entry status (added / existing / deleted) | Supported |
| Positional deletes | Supported (read + write) |
| Equality deletes | Supported (read + write). Write via `Transaction.WriteEqualityDeletes`; row-level commits via `Transaction.NewRowDelta`; delete-only CDC via `Transaction.CommitEqualityDeletes` |
| Partition spec evolution | Supported |
| Sort order enforcement on write | Supported (PR [#1157](https://github.com/apache/iceberg-go/pull/1157), closes [#833](https://github.com/apache/iceberg-go/issues/833)) |
| Path-based replace snapshots | [`StageRewrittenDataFilesByPath`](./api.md#stage-externally-rewritten-parquet-files) stages prewritten Parquet replacements for unpartitioned v1 and v2 tables. Source files must have no applicable deletes. The caller preserves the rows and physical row count and commits the transaction. |
| Position-delete file compaction | [`RewritePositionDeleteFiles`](./api.md#delete-file-maintenance) rewrites compatible v2 Parquet position deletes. |

### V3

| Feature | Status |
|---|---|
| Nanosecond timestamps (`timestamp_ns`, `timestamptz_ns`) | Supported |
| Default values (`initial-default`, `write-default`) | Supported |
| Row lineage (`_row_id`, `_last_updated_sequence_number`) | Supported |
| Encryption keys in metadata | Supported. See [file encryption](#file-encryption-puffin-and-statistics) for file-level support. |
| Variant type, non-shredded | Supported (PR [#932](https://github.com/apache/iceberg-go/pull/932); umbrella [#929](https://github.com/apache/iceberg-go/issues/929)) |
| Variant type, shredded reader / writer | Supported (reader [#1238](https://github.com/apache/iceberg-go/pull/1238), writer [#1351](https://github.com/apache/iceberg-go/pull/1351)) |
| Variant predicate pushdown / field extract | Supported (PR [#1607](https://github.com/apache/iceberg-go/pull/1607)) |
| Deletion vectors, read | Supported |
| Deletion vectors, write (unpartitioned) | Supported |
| Deletion vectors, write (partitioned) | Supported (PR [#1151](https://github.com/apache/iceberg-go/pull/1151)) |
| Convert equality deletes to deletion vectors | [Supported](./api.md#delete-file-maintenance) on v3 tables. |
| Geometry / Geography types (schema) | Supported |
| Geometry: statistics and pruning | Supported |
| Geography: read, write, and schema | Supported (bounds/pruning intentionally omitted for geodesic safety) |
| Geometry / Geography: nested-geo null counts | Supported (like other nested fields, no bounds are written) |
| Multi-argument transforms | Infrastructure present; no concrete implementations exercised yet |
| Statistics files (read / round-trip / register / remove) | Supported |

## File encryption, Puffin, and statistics

| Feature | Status |
|:--------|:-------|
| File envelope encryption | Available through the explicit [`StandardEncryptionManager` API](./configuration.md#file-encryption-and-key-management). Callers handle encryption and decryption separately from table scans and writes. |
| AWS KMS key wrapping | Available through the optional [AWS KMS provider](./configuration.md#file-encryption-and-key-management). |
| Puffin blob compression | LZ4 and Zstandard reads and writes. Deletion vectors use uncompressed blobs. |
| Partition statistics | [Computation](./api.md#partition-statistics-v1-v3) for v1–v3 tables with a snapshot and at least one partition field in spec history. |
| Snapshot-wide distinct value counts | [`Table.ComputeNDVs`](./api.md#puffin-statistics) estimates distinct counts and builds Theta sketches for supported top-level primitive columns. |
| Theta sketches | [Helpers](./api.md#puffin-statistics) to build, merge, and read distinct-value sketches. |

## FileSystem support

| Filesystem Type      | Supported |
| :------------------: | :-------: |
| S3                   |    X      |
| Google Cloud Storage |    X      |
| Azure Blob Storage   |    X      |
| Local Filesystem     |    X      |

S3, GCS, and Azure each require a blank import of their backend package, for example `_ "github.com/apache/iceberg-go/io/gocloud/s3"`. See [Configuration](./configuration.md).

## Metadata operations

| Operation                | Supported |
| :----------------------- | :-------: |
| Get Schema               |     X     |
| Get Snapshots            |     X     |
| Get Sort Orders          |     X     |
| Get Partition Specs      |     X     |
| Get Manifests            |     X     |
| Create New Manifests     |     X     |
| Plan Scan                |     X     |
| Plan Scan for Snapshot   |     X     |
| Diff Snapshot Files      |     X     |

## Catalog support

| Operation                   | REST | Hive |  Glue  | SQL  | Hadoop | DynamoDB |
|:----------------------------|:----:|:----:|:------:|:----:|:------:|:--------:|
| Load Table                  |  X   |  X   |   X    |  X   |   X    |    X     |
| List Tables                 |  X   |  X   |   X    |  X   |   X    |    X     |
| Create Table                |  X   |  X   |   X    |  X   |   X    |    X     |
| Register Table              |  X   |  X   |   X    |      |        |    X     |
| Update Current Snapshot     |  X   |  X   |   X    |  X   |   X    |    X     |
| Create New Snapshot         |  X   |  X   |   X    |  X   |   X    |    X     |
| Rename Table                |  X   |  X   |   X    |  X   |        |    X     |
| Drop Table                  |  X   |  X   |   X    |  X   |   X    |    X     |
| Alter Table                 |  X   |  X   |   X    |  X   |   X    |    X     |
| Check Table Exists          |  X   |  X   |   X    |  X   |   X    |    X     |
| Set Table Properties        |  X   |  X   |   X    |  X   |   X    |    X     |
| List Namespaces             |  X   |  X   |   X    |  X   |   X    |    X     |
| Create Namespace            |  X   |  X   |   X    |  X   |   X    |    X     |
| Check Namespace Exists      |  X   |  X   |   X    |  X   |   X    |    X     |
| Drop Namespace              |  X   |  X   |   X    |  X   |   X    |    X     |
| Update Namespace Properties |  X   |  X   |   X    |  X   |        |    X     |
| Create View                 |  X   |  X   |        |  X   |        |          |
| Load View                   |  X   |  X   |        |  X   |        |          |
| List View                   |  X   |  X   |        |  X   |        |          |
| Drop View                   |  X   |  X   |        |  X   |        |          |
| Rename View                 |  X   |  X   |        |  X   |        |          |
| Update View                 |  X   |  X   |        |  X   |        |          |
| Check View Exists           |  X   |  X   |        |  X   |        |          |

REST operations depend on the server's available endpoints. SQL view operations
require the V1 JDBC catalog schema. See the
[configuration guide](./configuration.md#dynamodb-catalogdynamodb) for DynamoDB setup.

## Read / write data

Data can be read as an Arrow `Table` or as a stream of Arrow record batches via `iter.Seq2`. See [API Reference](./api.md).

| Data file format | Reads | Writes |
|:-----------------|:-----:|:------:|
| Parquet          | X     | X      |
| Avro             | X     |        |

Avro reads whole files, with projection after decoding. Nullable unions
contain `null` and one value type.

### Supported write operations

As long as the FileSystem is supported and the Catalog supports altering the table:

| Operation            | Supported |
|:---------------------|:---------:|
| Append Stream        |     X     |
| Append Data Files    |     X     |
| Rewrite Files        |     X     |
| Rewrite manifests    |     X     |
| Overwrite Files      |     X     |
| Copy-On-Write Delete |     X     |
| Write Pos Delete     |     X     |
| Write Eq Delete      |     X     |
| Row Delta            |     X     |

## Metrics reporting

Iceberg's Metrics Reporting API is supported. Reporting is opt-in (default no-op). See [Metrics Reporting](./metrics-reporting.md).

| Feature | Status |
|---|---|
| `ScanReport` (scan-planning metrics) | Supported |
| `CommitReport` (commit metrics) | Supported |
| Built-in reporters (nop, logging, in-memory, combine) | Supported |
| Reporter selection via `metrics-reporter-impl` + registry | Supported |
| REST `/metrics` reporter (opt-in POST to catalog) | Supported |
| OpenTelemetry reporter (`metrics/otel`) | Supported (experimental; tracks Java [apache/iceberg#16250](https://github.com/apache/iceberg/pull/16250)) |
| `ScanReport.filter` as structured Expression JSON | Supported (sanitized; falls back to always-true) |
