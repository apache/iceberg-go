// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Package credcache lets FileIO backends share cloud credentials, and so the
// tokens they hold, between the FileIOs they build.
package credcache

import (
	"crypto/sha256"
	"encoding/binary"
	"os"
	"slices"
	"strings"

	lru "github.com/hashicorp/golang-lru/v2"
)

// maxEntries bounds each cache, since properties such as an inline key can
// differ on every load.
const maxEntries = 128

// Cache is a bounded cache of credentials, safe for concurrent use. K must
// cover everything that decides which identity the credentials authenticate as.
type Cache[K comparable, V any] struct {
	entries *lru.Cache[K, V]
}

func New[K comparable, V any]() *Cache[K, V] {
	entries, err := lru.New[K, V](maxEntries)
	if err != nil {
		panic(err) // only for a size that is not positive
	}

	return &Cache[K, V]{entries: entries}
}

func (c *Cache[K, V]) Get(key K) (V, bool) {
	return c.entries.Get(key)
}

// GetOrAdd returns the credentials cached under key, adding v if there are none.
func (c *Cache[K, V]) GetOrAdd(key K, v V) V {
	if cached, ok := c.entries.Get(key); ok {
		return cached
	}
	if cached, ok, _ := c.entries.PeekOrAdd(key, v); ok {
		return cached
	}

	return v
}

func (c *Cache[K, V]) Remove(key K) {
	c.entries.Remove(key)
}

// Fingerprint identifies a list of values. It is a hash so that cache keys do
// not hold the secrets among them.
type Fingerprint [sha256.Size]byte

func NewFingerprint(values ...string) Fingerprint {
	h := sha256.New()
	for _, v := range values {
		// The length keeps ("ab", "c") and ("a", "bc") apart.
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(v)))
		h.Write(size[:])
		h.Write([]byte(v))
	}

	return Fingerprint(h.Sum(nil))
}

// Environ returns the sorted environment entries whose name has one of the prefixes.
func Environ(prefixes ...string) []string {
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return !slices.ContainsFunc(prefixes, func(prefix string) bool {
			return strings.HasPrefix(entry, prefix)
		})
	})
	slices.Sort(env)

	return env
}
