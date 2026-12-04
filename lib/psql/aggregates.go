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

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/SENERGY-Platform/go-service-base/struct-logger/attributes"
	"github.com/SENERGY-Platform/last-value-worker/lib/log"
	"github.com/SENERGY-Platform/last-value-worker/lib/meta"
	util "github.com/SENERGY-Platform/timescale-tableworker/pkg/lib/handler"
)

const refreshTimeout = 30 * time.Second

type continuousAggregate struct {
	identifier string // quoted schema and name, for the regclass cast
	bucket     string // interval of time_bucket
	timezone   string
}

// A continuous aggregate of the timescale-rule-manager is defined as
// time_bucket('1 day'::interval, "time", 'Europe/Berlin'::text) AS "time", ...
var timeBucketPattern = regexp.MustCompile(`time_bucket\(\s*'([^']+)'::interval\s*,\s*"?time"?\s*(?:,\s*'([^']*)'::text)?`)

// bucketSuffixes are the buckets of the views the rule-manager creates, by the suffix of the view name
var bucketSuffixes = map[string]string{"_ld": "1 day", "_lm": "1 month", "_ly": "1 year"}

func parseBucket(viewName string, viewDefinition string) (bucket string, timezone string, ok bool) {
	if m := timeBucketPattern.FindStringSubmatch(viewDefinition); m != nil {
		return m[1], m[2], true
	}
	for suffix, width := range bucketSuffixes {
		if strings.HasSuffix(viewName, suffix) {
			return width, "", true
		}
	}
	return "", "", false
}

func quoteIdentifier(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func (publisher *Publisher) continuousAggregates(ctx context.Context, table string) (result []continuousAggregate, err error) {
	rows, err := publisher.db.Query(ctx, "SELECT view_schema, view_name, view_definition FROM timescaledb_information.continuous_aggregates WHERE hypertable_name = $1", table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var schema, name, definition string
		if err = rows.Scan(&schema, &name, &definition); err != nil {
			return nil, err
		}
		bucket, timezone, ok := parseBucket(name, definition)
		if !ok {
			log.Logger.Warn("Unknown bucket of continuous aggregate, not refreshed", "view", name)
			continue
		}
		if timezone == "" {
			timezone = "UTC"
		}
		result = append(result, continuousAggregate{identifier: quoteIdentifier(schema) + "." + quoteIdentifier(name), bucket: bucket, timezone: timezone})
	}
	return result, rows.Err()
}

// refreshContinuousAggregates recomputes the buckets of every continuous aggregate of the table that hold one of
// the times. The DELETE or INSERT of a correction invalidates them, but the policy only refreshes after up to three
// days. A failure is logged and not retried: the scheduled refresh processes the invalidation too.
func (publisher *Publisher) refreshContinuousAggregates(table string, times []time.Time) {
	if len(times) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), refreshTimeout)
	defer cancel()
	views, err := publisher.continuousAggregates(ctx, table)
	if err != nil {
		log.Logger.Warn("Could not list continuous aggregates, left to the scheduled refresh", "table", table, attributes.ErrorKey, err)
		return
	}
	done := map[string]struct{}{}
	for _, view := range views {
		for _, t := range times {
			var start, end time.Time
			// bucket start and end in the time zone of the view, so a month or a day of a daylight saving change is whole
			err = publisher.db.QueryRow(ctx, `SELECT s, ((s AT TIME ZONE $3::text) + $2::text::interval) AT TIME ZONE $3::text
				FROM (SELECT time_bucket($2::text::interval, $1::text::timestamptz, $3::text) AS s) b`,
				t.UTC().Format(time.RFC3339Nano), view.bucket, view.timezone).Scan(&start, &end)
			if err != nil {
				log.Logger.Warn("Could not compute bucket, left to the scheduled refresh", "view", view.identifier, attributes.ErrorKey, err)
				continue
			}
			key := view.identifier + start.String()
			if _, ok := done[key]; ok {
				continue
			}
			done[key] = struct{}{}
			if publisher.debug {
				log.Logger.Debug("Refreshing continuous aggregate", "view", view.identifier, "start", start, "end", end)
			}
			_, err = publisher.db.Exec(ctx, "CALL refresh_continuous_aggregate($1::text::regclass, $2::timestamptz, $3::timestamptz)", view.identifier, start, end)
			if err != nil {
				log.Logger.Warn("Could not refresh continuous aggregate, left to the scheduled refresh", "view", view.identifier, attributes.ErrorKey, err)
			}
		}
	}
}

// ReadLatest reads the youngest point of the table of the envelope's device and service, in the form of a device
// message, as timescale-wrapper does for a cache miss. found is false if the table is empty or does not exist.
func (publisher *Publisher) ReadLatest(envelope meta.Envelope, service meta.Service) (t time.Time, value map[string]interface{}, found bool, err error) {
	shortDeviceId, err := ShortenId(envelope.DeviceId)
	if err != nil {
		return t, nil, false, err
	}
	shortServiceId, err := ShortenId(service.Id)
	if err != nil {
		return t, nil, false, err
	}
	table := "device:" + shortDeviceId + "_" + "service:" + shortServiceId
	ctx, cancel := context.WithTimeout(context.Background(), refreshTimeout)
	defer cancel()
	var raw string
	rows, err := publisher.db.Query(ctx, "select to_json(r) from (select * from "+quoteIdentifier(table)+" order by time desc limit 1) r")
	if err != nil {
		return t, nil, false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return t, nil, false, rows.Err()
	}
	if err = rows.Scan(&raw); err != nil {
		return t, nil, false, err
	}
	var columns map[string]interface{}
	if err = json.Unmarshal([]byte(raw), &columns); err != nil {
		return t, nil, false, err
	}
	timeString, ok := columns["time"].(string)
	if !ok {
		return t, nil, false, fmt.Errorf("point has no time: %s", raw)
	}
	t, err = time.Parse(time.RFC3339Nano, timeString)
	if err != nil {
		return t, nil, false, err
	}
	value = map[string]interface{}{}
	for _, output := range service.Outputs {
		m, err := buildOutput(output.ContentVariable, columns, "")
		if err != nil {
			return t, nil, false, err
		}
		value[output.ContentVariable.Name] = m[output.ContentVariable.Name]
	}
	return t, value, true, nil
}

// buildOutput is the inverse of the column naming of ParseContentVariable
func buildOutput(cv meta.ContentVariable, columns map[string]interface{}, path string) (map[string]interface{}, error) {
	result := map[string]interface{}{}
	if len(path) > 0 {
		path += "."
	}
	path += cv.Name
	column := strings.ReplaceAll(util.HashFieldNameIfNeeded(path), "\"", "")
	switch cv.Type {
	case meta.String, meta.Boolean, meta.Float, meta.Integer:
		result[cv.Name] = columns[column]
	case meta.Structure:
		m := map[string]interface{}{}
		for _, sub := range cv.SubContentVariables {
			subMap, err := buildOutput(sub, columns, path)
			if err != nil {
				return nil, err
			}
			m[sub.Name] = subMap[sub.Name]
		}
		result[cv.Name] = m
	case meta.List:
		if len(cv.SubContentVariables) > 0 && cv.SubContentVariables[0].Name == "*" {
			result[cv.Name] = columns[column]
			return result, nil
		}
		l := make([]interface{}, len(cv.SubContentVariables))
		for _, sub := range cv.SubContentVariables {
			i, err := strconv.Atoi(sub.Name)
			if err != nil {
				return nil, err
			}
			if i < 0 || i > len(l)-1 {
				return nil, fmt.Errorf("index out of range %d", i)
			}
			subMap, err := buildOutput(sub, columns, path)
			if err != nil {
				return nil, err
			}
			l[i] = subMap[sub.Name]
		}
		result[cv.Name] = l
	default:
		return nil, errors.New("unsupported content variable type " + string(cv.Type))
	}
	return result, nil
}
