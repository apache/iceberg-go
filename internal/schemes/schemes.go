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

package schemes

import (
	"net/url"
	"path/filepath"
	"slices"
	"strings"
)

// S3 covers oss because Alibaba OSS is reached through its S3-compatible API and the AWS SDK.
// Unlike Java, which has a dedicated OSSFileIO.
// OSS users here configure s3.* credential keys, not oss.*.
var (
	S3    = []string{"s3", "s3a", "s3n", "oss"}
	GCS   = []string{"gs"}
	Azure = []string{"abfs", "abfss", "wasb", "wasbs"}
)

// BackendFor returns the io/gocloud subpackage that registers scheme, or
// an empty string if no backend claims it.
func BackendFor(scheme string) string {
	switch {
	case slices.Contains(S3, scheme):
		return "s3"
	case slices.Contains(GCS, scheme):
		return "gcs"
	case slices.Contains(Azure, scheme):
		return "azure"
	default:
		return ""
	}
}

// ParseLocation parses path into a URL when it carries a valid URI scheme and
// is not a native volume path; otherwise it returns a scheme-less URL carrying
// the original path unchanged so literal percent escapes, question marks, and
// fragments are preserved.
func ParseLocation(path string) (*url.URL, error) {
	colon := strings.IndexByte(path, ':')
	separator := strings.IndexAny(path, `/\`)
	hasURIScheme := colon >= 0 &&
		(separator < 0 || colon < separator) &&
		isValidURIScheme(path[:colon])
	// A relative name such as `partition:2026/x` is ambiguous because its
	// prefix is a valid URI scheme. Prefix it with `./` to select a local path.
	// On Windows, a drive prefix is also valid URI scheme text. Keep volume
	// paths on the native-path branch.
	if filepath.VolumeName(path) == "" && hasURIScheme {
		return url.Parse(path)
	}

	return &url.URL{Path: path}, nil
}

func isValidURIScheme(scheme string) bool {
	if len(scheme) == 0 || !isASCIILetter(scheme[0]) {
		return false
	}
	for i := 1; i < len(scheme); i++ {
		c := scheme[i]
		if !isASCIILetter(c) && (c < '0' || c > '9') && c != '+' && c != '-' && c != '.' {
			return false
		}
	}

	return true
}

func isASCIILetter(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}
