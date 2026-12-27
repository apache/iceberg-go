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

package credcache

import (
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCacheIsBounded(t *testing.T) {
	cache := New[string, int]()
	for i := range 2 * maxEntries {
		cache.GetOrAdd("kept", -1) // recently used, so never evicted
		cache.GetOrAdd(strconv.Itoa(i), i)
	}

	assert.Equal(t, maxEntries, cache.entries.Len())
	_, ok := cache.Get("kept")
	assert.True(t, ok)
	_, ok = cache.Get("0")
	assert.False(t, ok)
}

func TestCacheGetOrAddConcurrent(t *testing.T) {
	cache := New[string, int]()
	got := make([]int, 32)

	var wg sync.WaitGroup
	for i := range got {
		wg.Go(func() { got[i] = cache.GetOrAdd("key", i) })
	}
	wg.Wait()

	for _, v := range got {
		assert.Equal(t, got[0], v)
	}
}

func TestFingerprint(t *testing.T) {
	assert.Equal(t, NewFingerprint("a", "b"), NewFingerprint("a", "b"))
	assert.NotEqual(t, NewFingerprint("ab", "c"), NewFingerprint("a", "bc"))
	assert.NotEqual(t, NewFingerprint("a"), NewFingerprint("a", ""))
}

func TestEnviron(t *testing.T) {
	t.Setenv("CREDCACHE_B", "2")
	t.Setenv("CREDCACHE_A", "1")
	t.Setenv("OTHER_CREDCACHE_C", "3")

	assert.Equal(t, []string{"CREDCACHE_A=1", "CREDCACHE_B=2"}, Environ("CREDCACHE_"))
}
