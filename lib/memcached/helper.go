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
	"net/http"
	"strings"
	"time"

	"github.com/SENERGY-Platform/converter/lib/converter/characteristics"
	"github.com/SENERGY-Platform/go-service-base/struct-logger/attributes"
	"github.com/SENERGY-Platform/last-value-worker/lib/log"
	"github.com/SENERGY-Platform/last-value-worker/lib/meta"
	"github.com/bradfitz/gomemcache/memcache"
)

func (this *Memcached) GetTimestampFromMessage(message map[string]interface{}, service meta.Service) (t *time.Time, err error) {
	for _, attr := range service.Attributes {
		if attr.Key == meta.TimeAttributeKey && len(attr.Value) > 0 {
			cachedItem, err := this.mc.Get("time_characteristic_id" + service.Id)
			timeCharacteristicId := ""
			if err != nil {
				pathParts := strings.Split(attr.Value, ".")
				for _, output := range service.Outputs {
					if output.ContentVariable.Name != pathParts[0] {
						continue
					}
					timeContentVariable := meta.GetDeepContentVariable(output.ContentVariable, pathParts[1:])
					if timeContentVariable == nil {
						return nil, errors.New("Can't find content variable with path " + attr.Value)
					}
					timeCharacteristicId = timeContentVariable.CharacteristicId
					err = this.mc.Set(&memcache.Item{
						Key:        "time_characteristic_id" + service.Id,
						Value:      []byte(timeCharacteristicId),
						Expiration: 5 * 60,
					})
					if err != nil {
						log.Logger.Warn("Could not write to memcached", attributes.ErrorKey, err)
					}
				}
			} else {
				timeCharacteristicId = string(cachedItem.Value)
			}
			timeVal := meta.GetDeepValue(message, strings.Split(attr.Value, "."))
			if timeVal == nil {
				return nil, errors.New("Can't find value with path " + attr.Value + " in message")
			}
			timeVal, err = this.conv.Cast(timeVal, timeCharacteristicId, characteristics.UnixNanoSeconds)
			if err != nil {
				return nil, err
			}
			t := time.Unix(0, timeVal.(int64))
			return &t, nil
		}
	}
	return nil, nil
}

func (this *Memcached) GetService(serviceId string) (service meta.Service, code int, err error) {
	cachedItem, err := this.mc.Get("service_" + serviceId)
	if err == nil {
		err = json.Unmarshal(cachedItem.Value, &service)
		if err != nil {
			return service, http.StatusInternalServerError, err
		}
	} else {
		service, code, err = meta.GetService(serviceId, this.config.DeviceRepoUrl)
		if err != nil {
			return service, code, err
		}
		bytes, err := json.Marshal(service)
		if err != nil {
			return service, http.StatusInternalServerError, err
		}
		err = this.mc.Set(&memcache.Item{
			Key:        "service_" + service.Id,
			Value:      bytes,
			Expiration: 5 * 60,
		})
		if err != nil {
			log.Logger.Warn("Could not cache service", attributes.ErrorKey, err)
			err = nil
		}
	}
	return service, http.StatusOK, err
}

// ErrNoCorrectionTime is returned for a deletion of a service with a time path: the time of the point is part of the
// value, which a deletion does not carry, and the correction names no previous value to take it from.
var ErrNoCorrectionTime = errors.New("can't determine time of point to delete: service has a time path and the correction has no previous value")

// GetEnvelopeTimestamp returns the time of the point an envelope writes or, for a correction, replaces or deletes.
// It is senergy/time_path of the value or, without one, the record time. A deletion has no value, so the time path is
// read from the previous value of the correction.
func (this *Memcached) GetEnvelopeTimestamp(envelope meta.Envelope, recordTime time.Time, service meta.Service) (time.Time, error) {
	source := envelope.Value
	if envelope.IsDeletion() {
		source = envelope.Correction.PreviousValue()
		if source == nil {
			for _, attr := range service.Attributes {
				if attr.Key == meta.TimeAttributeKey && len(attr.Value) > 0 {
					return recordTime, ErrNoCorrectionTime
				}
			}
			return recordTime, nil
		}
	}
	t, err := this.GetTimestampFromMessage(source, service)
	if err != nil {
		return recordTime, err
	}
	if t != nil {
		return *t, nil
	}
	return recordTime, nil
}
