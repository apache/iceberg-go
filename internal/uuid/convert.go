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

// Package uuid wraps the UUID implementation so it can be swapped for the
// standard library without touching callers, which should use this package
// instead of naming the implementation. Only API that both
// google/uuid and the standard library uuid package can provide
// belongs here.
//
// uuid_google.go builds on google/uuid before Go 1.27 and
// uuid_std.go on the standard library from Go 1.27 on.
package uuid

import "reflect"

// PassTo calls f with u converted to f's 16-byte UUID type, for APIs such
// as arrow-go's that name a specific UUID implementation.
func PassTo[T ~[16]byte](f func(T) error, u UUID) error { return f(T(u)) }

// FromArray converts v, a value of any 16-byte UUID type such as the one
// arrow-go's variant values hold, to UUID.
func FromArray(v any) (UUID, bool) {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Array || !rv.CanConvert(reflect.TypeFor[UUID]()) {
		return UUID{}, false
	}

	return rv.Convert(reflect.TypeFor[UUID]()).Interface().(UUID), true
}
