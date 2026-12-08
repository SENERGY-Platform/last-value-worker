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

package meta

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestEnvelopeCorrection(t *testing.T) {
	tests := map[string]struct {
		json     string
		wantCorr *Correction
		deletion bool
	}{
		"plain":       {json: `{"device_id":"d","service_id":"s","value":{"a":1}}`},
		"replacement": {json: `{"device_id":"d","service_id":"s","value":{"a":1},"correction":{"previous":{"value":{"a":2}},"source":"x"}}`, wantCorr: &Correction{Previous: map[string]interface{}{"value": map[string]interface{}{"a": float64(2)}}, Source: "x"}},
		"deletion":    {json: `{"device_id":"d","service_id":"s","value":null,"correction":{}}`, wantCorr: &Correction{}, deletion: true},
		"plain null":  {json: `{"device_id":"d","service_id":"s","value":null}`},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var e Envelope
			if err := json.Unmarshal([]byte(tc.json), &e); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(e.Correction, tc.wantCorr) {
				t.Errorf("correction: got %+v, want %+v", e.Correction, tc.wantCorr)
			}
			if e.IsDeletion() != tc.deletion {
				t.Errorf("IsDeletion: got %v, want %v", e.IsDeletion(), tc.deletion)
			}
		})
	}
}

func TestPreviousFields(t *testing.T) {
	withPath := Service{Attributes: []Attribute{{Key: TimeAttributeKey, Value: "m.time"}}}
	tests := map[string]struct {
		correction *Correction
		service    Service
		want       map[string]interface{}
	}{
		"no correction":          {correction: nil, want: map[string]interface{}{}},
		"no previous":            {correction: &Correction{}, want: map[string]interface{}{}},
		"empty previous":         {correction: &Correction{Previous: map[string]interface{}{}}, want: map[string]interface{}{}},
		"previous value null":    {correction: &Correction{Previous: map[string]interface{}{"value": nil}}, want: map[string]interface{}{}},
		"old form without value": {correction: &Correction{Previous: map[string]interface{}{"m": map[string]interface{}{"level": 1.5}}}, want: map[string]interface{}{}},
		"nested, null and list": {
			correction: &Correction{Previous: map[string]interface{}{"value": map[string]interface{}{"m": map[string]interface{}{"level": 1.5, "unit": nil, "list": []interface{}{1.0}}}}},
			want:       map[string]interface{}{"m.level": 1.5, "m.list": []interface{}{1.0}},
		},
		"time path left out": {
			correction: &Correction{Previous: map[string]interface{}{"value": map[string]interface{}{"m": map[string]interface{}{"level": 1.5, "time": "2026-12-07T10:00:00+01:00"}}}},
			service:    withPath,
			want:       map[string]interface{}{"m.level": 1.5},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if got := tc.correction.PreviousFields(tc.service); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}
