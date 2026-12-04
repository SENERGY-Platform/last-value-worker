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

	"github.com/SENERGY-Platform/last-value-worker/lib/meta"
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
