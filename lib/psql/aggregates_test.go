/*
 * Copyright 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package psql

import "testing"

func TestParseBucket(t *testing.T) {
	tests := []struct {
		name, view, definition, bucket, timezone string
		ok                                       bool
	}{
		{"definition with zone", "x_ld", " SELECT time_bucket('1 day'::interval, \"time\", 'Europe/Berlin'::text) AS \"time\",\n    last(\"a.b\", \"time\") AS \"a.b\"", "1 day", "Europe/Berlin", true},
		{"definition without zone", "x_lm", " SELECT time_bucket('1 mon'::interval, \"time\") AS \"time\"", "1 mon", "", true},
		{"suffix", "x_ly", "unreadable", "1 year", "", true},
		{"unknown", "x_other", "unreadable", "", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bucket, timezone, ok := parseBucket(tc.view, tc.definition)
			if bucket != tc.bucket || timezone != tc.timezone || ok != tc.ok {
				t.Errorf("got %q %q %v, want %q %q %v", bucket, timezone, ok, tc.bucket, tc.timezone, tc.ok)
			}
		})
	}
}
