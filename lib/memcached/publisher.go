/*
 * Copyright 2022 InfAI (CC SES)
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
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/SENERGY-Platform/go-service-base/struct-logger/attributes"
	"github.com/SENERGY-Platform/last-value-worker/lib/log"
	"github.com/SENERGY-Platform/last-value-worker/lib/meta"
	"github.com/bradfitz/gomemcache/memcache"
)

// LatestReader reads the youngest point of the table of a device and service, which is the source of truth for the
// cache. found is false if the table holds no point.
type LatestReader func(envelope meta.Envelope, service meta.Service) (t time.Time, value map[string]interface{}, found bool, err error)

const casAttempts = 5

func cacheKey(envelope meta.Envelope) string {
	return "device_" + envelope.DeviceId[:57] + "_service_" + envelope.ServiceId
}

// Publish writes the cache entries of each device and service in the order of the envelopes.
//   - A plain value is set unconditionally: the message processed last wins. Its time is not compared with the cached
//     one, so an entry with a time in the future (wrong device clock) never blocks later values.
//   - A correction with a value replaces the entry only if its time is the time of the cached point. For any other
//     time the cache is left alone, even if the corrected time is younger than the cached one.
//   - A deletion of the cached point sets the youngest point that remains, read through latest, or removes the entry
//     if there is none. A deletion of any other time leaves the cache alone, and so does one whose previous value the
//     cached point doesn't hold: the table deleted other rows at that time, if any.
//
// latest is only called for such a deletion and must read what the table holds after the correction was written.
func (this *Memcached) Publish(envelopes []meta.Envelope, timestamps []time.Time, service meta.Service, latest LatestReader) (sizes []int, err error) {
	if len(envelopes) != len(timestamps) {
		err = errors.New("expect same length envelopes and timestamps")
		log.Logger.Error("invalid publish input", attributes.ErrorKey, err)
		panic(err)
	}
	sizes = make([]int, len(envelopes))
	start := time.Now()
	for i := range envelopes {
		t, sErr := this.GetEnvelopeTimestamp(envelopes[i], timestamps[i], service)
		if sErr != nil {
			if envelopes[i].Correction != nil {
				log.Logger.Warn("Could not get timestamp of correction, message ignored", attributes.ErrorKey, sErr)
				continue
			}
			err = sErr
			return
		}
		if envelopes[i].IsDeletion() {
			if sErr = this.handleDeletion(envelopes[i], t, service, latest); sErr != nil {
				err = sErr
			}
			continue
		}
		bytes, sErr := marshalEntry(t, envelopes[i].Value)
		if sErr != nil {
			err = sErr
			return
		}
		sizes[i] = len(bytes)
		if envelopes[i].Correction != nil {
			sErr = this.replaceIfSameTime(cacheKey(envelopes[i]), t, bytes)
		} else {
			sErr = this.mc.Set(&memcache.Item{Key: cacheKey(envelopes[i]), Value: bytes, Expiration: 0})
		}
		if sErr != nil {
			err = sErr
		}
	}
	if this.config.Debug {
		log.Logger.Debug("Memcached publishing took", "duration", time.Since(start))
	}

	return sizes, err
}

func marshalEntry(t time.Time, value map[string]interface{}) ([]byte, error) {
	return json.Marshal(map[string]interface{}{
		"time":  t.UTC().Format(time.RFC3339Nano),
		"value": value,
	})
}

// cachedTime returns the time of a cache entry; ok is false if it can't be read.
func cachedTime(item *memcache.Item) (t time.Time, ok bool) {
	var entry struct {
		Time string `json:"time"`
	}
	if err := json.Unmarshal(item.Value, &entry); err != nil {
		return t, false
	}
	t, err := time.Parse(time.RFC3339Nano, entry.Time)
	return t, err == nil
}

// holdsPrevious reports whether the cached value holds each of fields (see meta.Correction.PreviousFields). An entry
// that can't be read counts as holding them, like one with a time that can't be read counts as the deleted point.
func holdsPrevious(item *memcache.Item, fields map[string]interface{}) bool {
	if len(fields) == 0 {
		return true
	}
	var entry struct {
		Value map[string]interface{} `json:"value"`
	}
	if err := json.Unmarshal(item.Value, &entry); err != nil {
		return true
	}
	cached := (&meta.Correction{Previous: entry.Value}).PreviousFields(meta.Service{})
	for path, want := range fields {
		if !sameJSON(cached[path], want) {
			return false
		}
	}
	return true
}

// sameJSON compares two decoded JSON values; numbers compare by value, whatever their Go type.
func sameJSON(a interface{}, b interface{}) bool {
	aj, aErr := json.Marshal(a)
	bj, bErr := json.Marshal(b)
	if aErr != nil || bErr != nil {
		return false
	}
	var an, bn interface{}
	if json.Unmarshal(aj, &an) != nil || json.Unmarshal(bj, &bn) != nil {
		return false
	}
	return reflect.DeepEqual(an, bn)
}

// sameCachedTime compares at the precision of the table, which keeps microseconds.
func sameCachedTime(cached time.Time, t time.Time) bool {
	return cached.Round(time.Microsecond).Equal(t.Round(time.Microsecond))
}

// replaceIfSameTime stores value if the entry holds the point at time t and leaves the cache alone otherwise, also for
// a missing entry. Check and write are one compare-and-swap, so a plain value set by another worker in between is not
// undone.
func (this *Memcached) replaceIfSameTime(key string, t time.Time, value []byte) error {
	for range casAttempts {
		item, err := this.mc.Get(key)
		if errors.Is(err, memcache.ErrCacheMiss) {
			return nil
		}
		if err != nil {
			return err
		}
		if cached, ok := cachedTime(item); !ok || !sameCachedTime(cached, t) {
			return nil
		}
		item.Value = value
		err = this.mc.CompareAndSwap(item)
		if errors.Is(err, memcache.ErrCASConflict) || errors.Is(err, memcache.ErrNotStored) {
			continue
		}
		return err
	}
	return fmt.Errorf("could not update cache entry %s: concurrent writes", key)
}

// handleDeletion refreshes the entry if the deleted point is the one it holds. Any other point is not cached, and a
// missing entry is answered from the table by the readers.
func (this *Memcached) handleDeletion(envelope meta.Envelope, t time.Time, service meta.Service, latest LatestReader) error {
	key := cacheKey(envelope)
	item, err := this.mc.Get(key)
	if errors.Is(err, memcache.ErrCacheMiss) {
		return nil
	}
	if err != nil {
		return err
	}
	if cached, ok := cachedTime(item); ok && !sameCachedTime(cached, t) {
		return nil
	}
	if !holdsPrevious(item, envelope.Correction.PreviousFields(service)) {
		return nil
	}
	if latest == nil {
		return this.mc.Delete(key)
	}
	remaining, value, found, err := latest(envelope, service)
	if err != nil {
		// better no entry, which readers answer from the table, than a deleted point
		log.Logger.Warn("Could not read latest point after deletion, removing cache entry", attributes.ErrorKey, err)
		return deleteEntry(this.mc, key)
	}
	if !found {
		return deleteEntry(this.mc, key)
	}
	bytes, err := marshalEntry(remaining, value)
	if err != nil {
		return err
	}
	return this.mc.Set(&memcache.Item{Key: key, Value: bytes, Expiration: 0})
}

func deleteEntry(mc *memcache.Client, key string) error {
	err := mc.Delete(key)
	if errors.Is(err, memcache.ErrCacheMiss) {
		return nil
	}
	return err
}
