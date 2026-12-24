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

# Download

Each Apache Iceberg Go release is a signed source tarball. To use Iceberg Go in
a Go module, run `go get` as shown in [Install](./install.md).

## Latest release

<!-- The Website workflow fills in the version from https://downloads.apache.org/iceberg/ at build time. -->

The latest release is [ICEBERG_GO_VERSION](https://github.com/apache/iceberg-go/releases/tag/vICEBERG_GO_VERSION).

- [ICEBERG_GO_VERSION source tar.gz](https://www.apache.org/dyn/closer.lua/iceberg/apache-iceberg-go-ICEBERG_GO_VERSION/apache-iceberg-go-ICEBERG_GO_VERSION.tar.gz) -- [signature](https://downloads.apache.org/iceberg/apache-iceberg-go-ICEBERG_GO_VERSION/apache-iceberg-go-ICEBERG_GO_VERSION.tar.gz.asc) -- [sha512](https://downloads.apache.org/iceberg/apache-iceberg-go-ICEBERG_GO_VERSION/apache-iceberg-go-ICEBERG_GO_VERSION.tar.gz.sha512)

Older releases are in the [Apache archive](https://archive.apache.org/dist/iceberg/).

## Verify a download

Download the [KEYS](https://downloads.apache.org/iceberg/KEYS) file, the source
tarball, and its signature and checksum files. Then run:

```sh
gpg --import KEYS
gpg --verify apache-iceberg-go-ICEBERG_GO_VERSION.tar.gz.asc apache-iceberg-go-ICEBERG_GO_VERSION.tar.gz
shasum -a 512 --check apache-iceberg-go-ICEBERG_GO_VERSION.tar.gz.sha512
```

On systems without `shasum`, run `sha512sum -c apache-iceberg-go-ICEBERG_GO_VERSION.tar.gz.sha512`.
See [Verifying Apache Software Foundation Releases](https://www.apache.org/info/verification.html)
for details.
