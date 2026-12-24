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

// Package azure provides the FileIO backend for Azure Data Lake Storage and Blob Storage.
// Import it for its side effects to register the abfs, abfss, wasb and wasbs schemes without linking the other clouds'
// SDKs:
//
//	import _ "github.com/apache/iceberg-go/io/gocloud/azure"
package azure

import (
	"context"
	"net/url"

	"github.com/apache/iceberg-go/internal/schemes"
	"github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
)

func init() {
	factory := func(ctx context.Context, parsed *url.URL, props map[string]string) (io.IO, error) {
		bucket, containerURL, err := createAzureBucket(ctx, parsed, props)
		if err != nil {
			return nil, err
		}

		return blobfs.NewWithOptions(
			ctx,
			bucket,
			adlsObjectLocationExtractor(parsed),
			blobfs.WithStorageIdentity(azureStorageIdentity(containerURL)),
		), nil
	}

	for _, scheme := range schemes.Azure {
		io.MustRegister(scheme, factory)
	}
}
