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

package memcached

import (
	"errors"
	"testing"
	"time"

	"github.com/SENERGY-Platform/last-value-worker/lib/config"
	"github.com/SENERGY-Platform/last-value-worker/lib/log"
	"github.com/SENERGY-Platform/last-value-worker/lib/meta"
	"github.com/bradfitz/gomemcache/memcache"
)

func TestGetEnvelopeTimestamp(t *testing.T) {
	record := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	mc := &Memcached{}
	plain := meta.Service{}
	withPath := meta.Service{Attributes: []meta.Attribute{{Key: meta.TimeAttributeKey, Value: "t"}}}

	got, err := mc.GetEnvelopeTimestamp(meta.Envelope{Value: map[string]interface{}{"a": 1}}, record, plain)
	if err != nil || !got.Equal(record) {
		t.Errorf("plain value: got %v, %v", got, err)
	}
	got, err = mc.GetEnvelopeTimestamp(meta.Envelope{Correction: &meta.Correction{}}, record, plain)
	if err != nil || !got.Equal(record) {
		t.Errorf("deletion without time path: got %v, %v", got, err)
	}
	_, err = mc.GetEnvelopeTimestamp(meta.Envelope{Correction: &meta.Correction{}}, record, withPath)
	if !errors.Is(err, ErrNoCorrectionTime) {
		t.Errorf("deletion with time path and no previous: got %v", err)
	}
}

func TestHoldsPrevious(t *testing.T) {
	item, err := marshalEntry(time.Now(), map[string]interface{}{"m": map[string]interface{}{"level": 2, "unit": "kWh"}})
	if err != nil {
		t.Fatal(err)
	}
	entry := &memcache.Item{Value: item}
	tests := map[string]struct {
		fields map[string]interface{}
		want   bool
	}{
		"no fields":           {fields: map[string]interface{}{}, want: true},
		"same value":          {fields: map[string]interface{}{"m.level": 2.0}, want: true},
		"all fields":          {fields: map[string]interface{}{"m.level": 2.0, "m.unit": "kWh"}, want: true},
		"other value":         {fields: map[string]interface{}{"m.level": 3.0}, want: false},
		"field not in cached": {fields: map[string]interface{}{"m.other": 1.0}, want: false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if got := holdsPrevious(entry, tc.fields); got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPublishSkipsMessageWithoutTimestamp(t *testing.T) {
	log.InitForTest()
	mc := &Memcached{mc: memcache.New("127.0.0.1:1"), config: &config.Config{}}
	service := meta.Service{Id: "s", Attributes: []meta.Attribute{{Key: meta.TimeAttributeKey, Value: "energy.time"}}}
	envelopes := []meta.Envelope{{ServiceId: "s", Value: map[string]interface{}{"energy": map[string]interface{}{"value": 1}}}}
	_, err := mc.Publish(envelopes, []time.Time{time.Now()}, service, nil)
	if err != nil {
		t.Errorf("a message without its time field must be skipped, got %v", err)
	}
}
