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

package iceberg

import (
	"errors"
	"math"
	"time"
)

var (
	errInvalidISODate    = errors.New("invalid ISO date")
	errISODateOutOfRange = errors.New("date is outside the int32 day range")
)

// parseISODate follows Java's ISO_LOCAL_DATE year sign rules and checks the
// Iceberg date range before converting to a 32-bit day count.
func parseISODate(s string) (Date, error) {
	if len(s) < 10 || len(s) > 17 || s[len(s)-6] != '-' || s[len(s)-3] != '-' {
		return 0, errInvalidISODate
	}

	yearPart := s[:len(s)-6]
	var sign byte
	if yearPart[0] == '+' || yearPart[0] == '-' {
		sign, yearPart = yearPart[0], yearPart[1:]
	}
	if len(yearPart) < 4 || len(yearPart) > 10 ||
		(sign == 0 && len(yearPart) != 4) || (sign == '+' && len(yearPart) == 4) {
		return 0, errInvalidISODate
	}

	year, yearOK := isoDateDigits(yearPart)
	month, monthOK := isoDateDigits(s[len(s)-5 : len(s)-3])
	day, dayOK := isoDateDigits(s[len(s)-2:])
	if !yearOK || !monthOK || !dayOK || month < 1 || month > 12 || day < 1 || day > 31 || (sign == '-' && year == 0) {
		return 0, errInvalidISODate
	}
	if sign == '-' {
		year = -year
	}
	// Every int32 epoch day lies within six million years of the epoch.
	// Bound the year before converting it to int on 32-bit platforms.
	if year < -6_000_000 || year > 6_000_000 {
		return 0, errISODateOutOfRange
	}

	t := time.Date(int(year), time.Month(month), int(day), 0, 0, 0, 0, time.UTC)
	if t.Year() != int(year) || int(t.Month()) != int(month) || t.Day() != int(day) {
		return 0, errInvalidISODate
	}
	days := t.Unix() / 86400
	if days < math.MinInt32 || days > math.MaxInt32 {
		return 0, errISODateOutOfRange
	}

	return Date(days), nil
}

// isoDateDigits reads at most ten ASCII digits.
func isoDateDigits(s string) (int64, bool) {
	var n int64
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		n = n*10 + int64(s[i]-'0')
	}

	return n, true
}

func formatISODate(d Date) string {
	t := d.ToTime()
	s := t.Format("2006-01-02")
	if t.Year() > 9999 {
		return "+" + s
	}

	return s
}
