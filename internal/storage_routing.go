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

package internal

import (
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"slices"
	"strings"

	"github.com/apache/iceberg-go/internal/remotesigning"
	"github.com/apache/iceberg-go/internal/schemes"
	iceio "github.com/apache/iceberg-go/io"
)

const defaultNameMappingKey = "schema.name-mapping.default"

func isIgnoredStorageRoutingKey(key string) bool {
	switch key {
	case defaultNameMappingKey,
		iceio.S3AccessKeyID,
		iceio.S3SecretAccessKey,
		iceio.S3SessionToken,
		iceio.GCSOAuthToken,
		iceio.GCSOAuthExpiresAt,
		iceio.ADLSToken,
		iceio.ADLSSharedKeyAccountName,
		iceio.ADLSSharedKeyAccountKey,
		"token",
		"expiration-time",
		remotesigning.TokenProperty:
		return true
	}

	return strings.HasPrefix(key, "adls.sas-token-expires-at-ms.") ||
		strings.HasSuffix(key, "-expires-at") ||
		strings.HasSuffix(key, "-expires-at-ms")
}

// projectADLSConnectionString mirrors azblob's exact-case, last-value-wins
// connection-string parser and keeps only non-secret Azure routing segments.
func projectADLSConnectionString(raw string) string {
	trimmed := strings.TrimRight(raw, ";")
	var (
		parsed    map[string]string
		malformed bool
	)
	if trimmed != "" {
		for seg := range strings.SplitSeq(trimmed, ";") {
			k, v, ok := strings.Cut(seg, "=")
			if !ok {
				malformed = true

				continue
			}
			switch k {
			case "DefaultEndpointsProtocol",
				"AccountName",
				"EndpointSuffix",
				"BlobEndpoint",
				"UseDevelopmentStorage",
				"DevelopmentStorageProxyUri":
				if parsed == nil {
					parsed = make(map[string]string)
				}
				parsed[k] = v
			}
		}
	}

	keys := make([]string, 0, len(parsed))
	for k := range parsed {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var b strings.Builder
	if malformed {
		b.WriteString("malformed;")
	}
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(parsed[k])
	}

	return b.String()
}

// StorageRoutingFingerprint hashes the backend scheme and authority/container
// selected from location (falling back to warehouse when empty, excluding the
// metadata path/filename), merges propMaps in order (later maps override
// earlier keys), excludes rotating credentials, expiries, and automatic name
// mapping, projects ADLS connection strings to their non-secret routing
// segments (including ADLS auth-selector precedence when a connection string is
// present), and returns a canonical SHA-256 digest.
func StorageRoutingFingerprint[M ~map[string]string](location string, propMaps ...M) [32]byte {
	total := 0
	for _, m := range propMaps {
		total += len(m)
	}
	mergedRaw := make(map[string]string, total)
	for _, m := range propMaps {
		maps.Copy(mergedRaw, m)
	}

	h := sha256.New()
	var lenBuf [8]byte
	writeString := func(s string) {
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(s)))
		h.Write(lenBuf[:])
		h.Write([]byte(s))
	}

	if location == "" {
		location = mergedRaw["warehouse"]
	}
	parsed, err := schemes.ParseLocation(location)
	if err != nil || (parsed.Opaque != "" && parsed.Scheme != "file") {
		h.Write([]byte{0x01})
		writeString(location)
	} else {
		var user string
		if parsed.User != nil {
			user = parsed.User.String()
		}
		host := parsed.Host
		if parsed.Scheme == "file" && user == "" && strings.EqualFold(host, "localhost") {
			host = ""
		}
		h.Write([]byte{0x00})
		writeString(parsed.Scheme)
		writeString(user)
		writeString(host)
	}

	var (
		hasConnStr bool
		sasHosts   []string
	)
	for _, k := range slices.Sorted(maps.Keys(mergedRaw)) {
		if strings.HasPrefix(k, iceio.ADLSSASTokenPrefix) {
			sasHosts = append(sasHosts, k)

			continue
		}
		if isIgnoredStorageRoutingKey(k) {
			continue
		}
		v := mergedRaw[k]
		if strings.HasPrefix(k, iceio.ADLSConnectionStringPrefix) {
			hasConnStr = true
			v = projectADLSConnectionString(v)
		}
		writeString(k)
		writeString(v)
	}
	if hasConnStr {
		// Domain-separated ADLS auth-selector section: shared-key and SAS auth
		// outrank connection-string BlobEndpoint in Azure FileIO.
		h.Write([]byte{0xff})
		if mergedRaw[iceio.ADLSSharedKeyAccountName] != "" {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(sasHosts)))
		h.Write(lenBuf[:])
		for _, hostKey := range sasHosts {
			writeString(hostKey)
		}
	}

	var out [32]byte
	h.Sum(out[:0])

	return out
}
