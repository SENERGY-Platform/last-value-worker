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
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SENERGY-Platform/last-value-worker/lib/config"
	"github.com/SENERGY-Platform/last-value-worker/lib/log"
	"github.com/SENERGY-Platform/last-value-worker/lib/memcached"
	"github.com/SENERGY-Platform/last-value-worker/lib/meta"
	"github.com/SENERGY-Platform/last-value-worker/lib/test/docker"
	"github.com/bradfitz/gomemcache/memcache"
)

const timescaleImage = "timescale/timescaledb:2.32.0-pg17" // DML on compressed chunks, as in the clusters

const serviceId = "urn:infai:ses:service:00000000-0000-4000-8000-000000000001"

var testService = meta.Service{
	Id: serviceId,
	Outputs: []meta.Content{{ContentVariable: meta.ContentVariable{
		Id: "m", Name: "metrics", Type: meta.Structure,
		SubContentVariables: []meta.ContentVariable{{Id: "l", Name: "level", Type: meta.Float}},
	}}},
}

type env struct {
	pub  *Publisher
	mc   *memcached.Memcached
	mcc  *memcache.Client
	ctx  context.Context
	test *testing.T
	n    int
}

func setup(t *testing.T) *env {
	if testing.Short() {
		t.Skip("needs docker")
	}
	log.InitForTest()
	wg := &sync.WaitGroup{}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	host, port, user, pw, db, err := docker.TimescaleImage(ctx, wg, timescaleImage)
	if err != nil {
		t.Fatal(err)
	}
	mcPort, mcHost, err := docker.Memcached(ctx, wg)
	if err != nil {
		t.Fatal(err)
	}
	mcAddr := mcHost + ":" + mcPort
	mc, err := memcached.New(&config.Config{MemcachedUrls: []string{mcAddr}})
	if err != nil {
		t.Fatal(err)
	}
	var pub *Publisher
	for range 30 { // the server may still be restarting
		pub, err = New(host, port, user, pw, db, true, mc, wg, ctx)
		if err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		t.Fatal(err)
	}
	return &env{pub: pub, mc: mc, mcc: memcache.New(mcAddr), ctx: ctx, test: t}
}

// device creates a compressible hypertable with the continuous aggregates of the rule-manager and returns its id and table
func (e *env) device() (deviceId string, table string) {
	e.n++
	deviceId = fmt.Sprintf("urn:infai:ses:device:00000000-0000-4000-8000-%012d", e.n)
	short, _ := ShortenId(deviceId)
	shortService, _ := ShortenId(serviceId)
	table = "device:" + short + "_service:" + shortService
	q := quoteIdentifier(table)
	e.exec(`CREATE TABLE ` + q + ` ("time" timestamptz NOT NULL, "metrics.level" double precision)`)
	e.exec(`SELECT create_hypertable('` + strings.ReplaceAll(q, "'", "''") + `', 'time', chunk_time_interval => INTERVAL '1 day')`)
	e.exec(`ALTER TABLE ` + q + ` SET (timescaledb.compress)`)
	for suffix, width := range map[string]string{"_ld": "1 day", "_lm": "1 month"} {
		v := quoteIdentifier(table + suffix)
		e.exec(`CREATE MATERIALIZED VIEW ` + v + ` WITH (timescaledb.continuous) AS SELECT time_bucket(INTERVAL '` + width + `', time, 'Europe/Berlin') AS time, last("metrics.level", time) AS "metrics.level" FROM ` + q + ` GROUP BY 1 WITH NO DATA`)
		e.exec(`ALTER MATERIALIZED VIEW ` + v + ` SET (timescaledb.materialized_only = false)`)
	}
	return
}

func (e *env) exec(query string, args ...interface{}) {
	e.test.Helper()
	if _, err := e.pub.db.Exec(e.ctx, query, args...); err != nil {
		e.test.Fatalf("%s: %v", query, err)
	}
}

func (e *env) refreshAll(table string) {
	for _, suffix := range []string{"_ld", "_lm"} {
		e.exec(`CALL refresh_continuous_aggregate($1::text::regclass, NULL, NULL)`, quoteIdentifier(table+suffix))
	}
}

func (e *env) compress(table string) int {
	e.test.Helper()
	e.exec(`SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks($1::text::regclass) c`, quoteIdentifier(table))
	var n int
	err := e.pub.db.QueryRow(e.ctx, `SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = $1 AND is_compressed`, table).Scan(&n)
	if err != nil {
		e.test.Fatal(err)
	}
	return n
}

// level reads the value of the table at a time, and the number of rows there
func (e *env) level(table string, at time.Time) (v float64, count int) {
	e.test.Helper()
	var f *float64
	err := e.pub.db.QueryRow(e.ctx, `SELECT count(*), max("metrics.level") FROM `+quoteIdentifier(table)+` WHERE time = $1::text::timestamptz`, at.UTC().Format(time.RFC3339Nano)).Scan(&count, &f)
	if err != nil {
		e.test.Fatal(err)
	}
	if f == nil {
		return -1, count
	}
	return *f, count
}

// levelOfBucket reads the value of the aggregate's bucket that holds a time, and the number of buckets
func (e *env) levelOfBucket(view string, at time.Time) (v float64, count int) {
	e.test.Helper()
	width := "1 month"
	if strings.HasSuffix(view, "_ld") {
		width = "1 day"
	}
	var f *float64
	err := e.pub.db.QueryRow(e.ctx, `SELECT count(*), max("metrics.level") FROM `+quoteIdentifier(view)+` WHERE time = time_bucket($2::text::interval, $1::text::timestamptz, 'Europe/Berlin')`,
		at.UTC().Format(time.RFC3339Nano), width).Scan(&count, &f)
	if err != nil {
		e.test.Fatal(err)
	}
	if f == nil {
		return -1, count
	}
	return *f, count
}

func envelope(deviceId string, level *float64, correction *meta.Correction) meta.Envelope {
	e := meta.Envelope{DeviceId: deviceId, ServiceId: serviceId, Correction: correction}
	if level != nil {
		e.Value = map[string]interface{}{"metrics": map[string]interface{}{"level": *level}}
	}
	return e
}

func f(v float64) *float64 { return &v }

// publish does what the manager does for a batch with corrections: table first, then the cache
func (e *env) publish(envelopes []meta.Envelope, times []time.Time) {
	e.test.Helper()
	if err := e.pub.Publish(envelopes, times, testService); err != nil {
		e.test.Fatal(err)
	}
	if _, err := e.mc.Publish(envelopes, times, testService, e.pub.ReadLatest); err != nil {
		e.test.Fatal(err)
	}
}

func day(d int) time.Time { return time.Date(2026, 10, d, 12, 0, 0, 0, time.UTC) }

// TestCorrectionInCompressedChunk covers the DELETE+INSERT in compressed chunks and the refresh of the continuous aggregates.
func TestCorrectionInCompressedChunk(t *testing.T) {
	e := setup(t)

	t.Run("a DELETE in a compressed chunk invalidates the aggregate", func(t *testing.T) {
		deviceId, table := e.device()
		e.publish([]meta.Envelope{envelope(deviceId, f(1), nil), envelope(deviceId, f(2), nil), envelope(deviceId, f(3), nil)}, []time.Time{day(1), day(2), day(3)})
		e.refreshAll(table)
		if n := e.compress(table); n < 3 {
			t.Fatalf("expected 3 compressed chunks, got %d", n)
		}
		e.exec(`DELETE FROM `+quoteIdentifier(table)+` WHERE time = $1::text::timestamptz`, day(2).Format(time.RFC3339Nano))
		if _, n := e.level(table, day(2)); n != 0 {
			t.Fatalf("row still there")
		}
		if _, n := e.levelOfBucket(table+"_ld", day(2)); n != 1 {
			t.Fatalf("expected the aggregate to be stale before its refresh")
		}
		e.refreshAll(table)
		if v, n := e.levelOfBucket(table+"_ld", day(2)); n != 0 {
			t.Fatalf("a manual refresh did not remove the bucket (%v): the DELETE was not invalidated", v)
		}
	})

	t.Run("replacement and deletion in compressed chunks refresh the aggregates", func(t *testing.T) {
		deviceId, table := e.device()
		e.publish([]meta.Envelope{envelope(deviceId, f(1), nil), envelope(deviceId, f(2), nil), envelope(deviceId, f(3), nil)}, []time.Time{day(1), day(2), day(3)})
		e.refreshAll(table)
		if n := e.compress(table); n < 3 {
			t.Fatalf("expected 3 compressed chunks, got %d", n)
		}

		e.publish([]meta.Envelope{envelope(deviceId, f(20), &meta.Correction{Source: "test"})}, []time.Time{day(2)})
		if v, n := e.level(table, day(2)); v != 20 || n != 1 {
			t.Errorf("replacement: got %v in %d rows", v, n)
		}
		if v, _ := e.levelOfBucket(table+"_ld", day(2)); v != 20 {
			t.Errorf("daily aggregate after replacement: got %v", v)
		}

		e.publish([]meta.Envelope{envelope(deviceId, nil, &meta.Correction{Previous: map[string]interface{}{}})}, []time.Time{day(3)})
		if _, n := e.level(table, day(3)); n != 0 {
			t.Errorf("deletion left %d rows", n)
		}
		if _, n := e.levelOfBucket(table+"_ld", day(3)); n != 0 {
			t.Errorf("daily aggregate still holds the deleted point")
		}
		if v, _ := e.levelOfBucket(table+"_lm", day(1)); v != 20 {
			t.Errorf("monthly aggregate after deletion of the last point: got %v, want 20", v)
		}
		if v, n := e.level(table, day(1)); v != 1 || n != 1 {
			t.Errorf("untouched point: got %v in %d rows", v, n)
		}
	})

	t.Run("a correction replaces duplicate rows and a batch keeps its order", func(t *testing.T) {
		deviceId, table := e.device()
		e.exec(`INSERT INTO ` + quoteIdentifier(table) + ` ("time", "metrics.level") VALUES ('` + day(1).Format(time.RFC3339) + `', 1), ('` + day(1).Format(time.RFC3339) + `', 2)`)
		e.publish([]meta.Envelope{
			envelope(deviceId, f(5), nil),
			envelope(deviceId, f(6), &meta.Correction{}), // same time as the line before, replaces it
			envelope(deviceId, f(7), nil),
		}, []time.Time{day(2), day(2), day(3)})
		if _, n := e.level(table, day(1)); n != 2 {
			t.Errorf("rows of an untouched time: %d", n)
		}
		if v, n := e.level(table, day(2)); v != 6 || n != 1 {
			t.Errorf("got %v in %d rows, want 6 in 1", v, n)
		}
		if v, n := e.level(table, day(3)); v != 7 || n != 1 {
			t.Errorf("got %v in %d rows, want 7 in 1", v, n)
		}
		e.publish([]meta.Envelope{envelope(deviceId, nil, &meta.Correction{})}, []time.Time{day(1)})
		if _, n := e.level(table, day(1)); n != 0 {
			t.Errorf("duplicates after deletion: %d", n)
		}
	})

	t.Run("a correction of a deleted device is ignored", func(t *testing.T) {
		deviceId, table := e.device()
		e.exec(`DROP MATERIALIZED VIEW ` + quoteIdentifier(table+"_ld"))
		e.exec(`DROP MATERIALIZED VIEW ` + quoteIdentifier(table+"_lm"))
		e.exec(`DROP TABLE ` + quoteIdentifier(table))
		if err := e.pub.Publish([]meta.Envelope{envelope(deviceId, nil, &meta.Correction{})}, []time.Time{day(1)}, testService); err != nil {
			t.Fatal(err)
		}
	})
}

func (e *env) cached(deviceId string) (v float64, at time.Time, ok bool) {
	e.test.Helper()
	item, err := e.mcc.Get("device_" + deviceId[:57] + "_service_" + serviceId)
	if err == memcache.ErrCacheMiss {
		return 0, at, false
	}
	if err != nil {
		e.test.Fatal(err)
	}
	var entry struct {
		Time  time.Time
		Value map[string]map[string]float64
	}
	if err = json.Unmarshal(item.Value, &entry); err != nil {
		e.test.Fatal(err)
	}
	return entry.Value["metrics"]["level"], entry.Time, true
}

func TestCorrectionCache(t *testing.T) {
	e := setup(t)
	deviceId, _ := e.device()

	e.publish([]meta.Envelope{envelope(deviceId, f(1), nil), envelope(deviceId, f(2), nil)}, []time.Time{day(1), day(2)})
	if v, at, _ := e.cached(deviceId); v != 2 || !at.Equal(day(2)) {
		t.Fatalf("latest point: got %v at %v", v, at)
	}

	// a plain value is set whatever its time: the message processed last wins
	e.publish([]meta.Envelope{envelope(deviceId, f(9), nil)}, []time.Time{day(1).Add(time.Hour)})
	if v, at, _ := e.cached(deviceId); v != 9 || !at.Equal(day(1).Add(time.Hour)) {
		t.Errorf("older plain value did not replace the cache: %v at %v", v, at)
	}
	// so an entry in the future blocks nothing
	e.publish([]meta.Envelope{envelope(deviceId, f(99), nil)}, []time.Time{day(20)})
	e.publish([]meta.Envelope{envelope(deviceId, f(2), nil)}, []time.Time{day(2)})
	if v, at, _ := e.cached(deviceId); v != 2 || !at.Equal(day(2)) {
		t.Fatalf("plain value after an entry in the future: got %v at %v", v, at)
	}
	// a correction of an older time leaves the cache alone
	e.publish([]meta.Envelope{envelope(deviceId, f(10), &meta.Correction{})}, []time.Time{day(1)})
	if v, _, _ := e.cached(deviceId); v != 2 {
		t.Errorf("correction of an older point replaced the cache: %v", v)
	}
	// and so does one of a newer time
	e.publish([]meta.Envelope{envelope(deviceId, f(30), &meta.Correction{})}, []time.Time{day(5)})
	if v, at, _ := e.cached(deviceId); v != 2 || !at.Equal(day(2)) {
		t.Errorf("correction of a newer point changed the cache: %v at %v", v, at)
	}
	// the correction of the cached time replaces it
	e.publish([]meta.Envelope{envelope(deviceId, f(20), &meta.Correction{})}, []time.Time{day(2)})
	if v, _, _ := e.cached(deviceId); v != 20 {
		t.Errorf("replacement of the cached point: got %v", v)
	}
	// within a batch the order of the messages decides
	e.publish([]meta.Envelope{envelope(deviceId, f(3), nil), envelope(deviceId, f(4), &meta.Correction{})}, []time.Time{day(3), day(3)})
	if v, at, _ := e.cached(deviceId); v != 4 || !at.Equal(day(3)) {
		t.Errorf("plain value then correction of its time in one batch: got %v at %v", v, at)
	}
	e.publish([]meta.Envelope{envelope(deviceId, f(5), &meta.Correction{}), envelope(deviceId, f(6), nil)}, []time.Time{day(2), day(2)})
	if v, at, _ := e.cached(deviceId); v != 6 || !at.Equal(day(2)) {
		t.Errorf("correction then plain value in one batch: got %v at %v", v, at)
	}
}

func TestDeletionCache(t *testing.T) {
	e := setup(t)
	deviceId, _ := e.device()

	e.publish([]meta.Envelope{envelope(deviceId, f(1), nil), envelope(deviceId, f(2), nil)}, []time.Time{day(1), day(2)})
	e.publish([]meta.Envelope{envelope(deviceId, f(10), &meta.Correction{})}, []time.Time{day(1)})
	e.publish([]meta.Envelope{envelope(deviceId, f(20), &meta.Correction{})}, []time.Time{day(2)})
	if v, at, _ := e.cached(deviceId); v != 20 || !at.Equal(day(2)) {
		t.Fatalf("cache before the deletions: got %v at %v", v, at)
	}
	// deleting an older point leaves it
	e.publish([]meta.Envelope{envelope(deviceId, nil, &meta.Correction{})}, []time.Time{day(1).Add(time.Hour)})
	if v, _, _ := e.cached(deviceId); v != 20 {
		t.Errorf("deletion of an older point changed the cache: %v", v)
	}
	// deleting the cached point reads the youngest one that remains from the table
	e.publish([]meta.Envelope{envelope(deviceId, nil, &meta.Correction{})}, []time.Time{day(2)})
	if v, at, ok := e.cached(deviceId); !ok || v != 10 || !at.Equal(day(1)) {
		t.Errorf("after deleting the latest point: got %v at %v (%v), want 10 at %v", v, at, ok, day(1))
	}
	// deleting the last point removes the entry
	e.publish([]meta.Envelope{envelope(deviceId, nil, &meta.Correction{})}, []time.Time{day(1)})
	if _, _, ok := e.cached(deviceId); ok {
		t.Errorf("entry of an empty table is still cached")
	}
}

func previous(level *float64) *meta.Correction {
	var v interface{}
	if level != nil {
		v = *level
	}
	return wrapped(map[string]interface{}{"level": v})
}

// wrapped is a correction whose previous holds the metrics given, in the form the senders write
func wrapped(metrics map[string]interface{}) *meta.Correction {
	return &meta.Correction{Previous: map[string]interface{}{"value": map[string]interface{}{"metrics": metrics}}}
}

// rows reads the values of the table at a time, ascending
func (e *env) rows(table string, at time.Time) (result []float64) {
	e.test.Helper()
	rows, err := e.pub.db.Query(e.ctx, `SELECT "metrics.level" FROM `+quoteIdentifier(table)+` WHERE time = $1::text::timestamptz ORDER BY 1`, at.UTC().Format(time.RFC3339Nano))
	if err != nil {
		e.test.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var v float64
		if err = rows.Scan(&v); err != nil {
			e.test.Fatal(err)
		}
		result = append(result, v)
	}
	return result
}

func TestCorrectionWithPrevious(t *testing.T) {
	e := setup(t)
	deviceId, table := e.device()
	insertAt := func(at time.Time, levels ...float64) {
		for _, l := range levels {
			e.exec(`INSERT INTO `+quoteIdentifier(table)+` ("time", "metrics.level") VALUES ($1::text::timestamptz, $2)`, at.Format(time.RFC3339Nano), l)
		}
	}
	check := func(label string, at time.Time, want ...float64) {
		t.Helper()
		if got := e.rows(table, at); !slices.Equal(got, want) {
			t.Errorf("%s: got %v, want %v", label, got, want)
		}
	}

	insertAt(day(1), 1, 2)
	insertAt(day(2), 3, 4)
	insertAt(day(3), 0.1, 5)
	e.refreshAll(table)
	if n := e.compress(table); n < 3 {
		t.Fatalf("expected 3 compressed chunks, got %d", n)
	}

	e.publish([]meta.Envelope{envelope(deviceId, f(20), previous(f(2)))}, []time.Time{day(1)})
	check("replacement of one of two rows", day(1), 1, 20)

	e.publish([]meta.Envelope{envelope(deviceId, nil, previous(f(1)))}, []time.Time{day(1)})
	check("deletion of one of two rows", day(1), 20)

	e.publish([]meta.Envelope{envelope(deviceId, f(30), previous(f(99)))}, []time.Time{day(2)})
	check("replacement without a matching row writes the value", day(2), 3, 4, 30)

	e.publish([]meta.Envelope{envelope(deviceId, nil, previous(f(99)))}, []time.Time{day(2)})
	check("deletion without a matching row", day(2), 3, 4, 30)

	e.publish([]meta.Envelope{envelope(deviceId, f(0.2), previous(f(0.1)))}, []time.Time{day(3)})
	check("a fraction matches the stored double", day(3), 0.2, 5)

	mismatch := wrapped(map[string]interface{}{"level": "abc"})
	e.publish([]meta.Envelope{envelope(deviceId, nil, mismatch)}, []time.Time{day(3)})
	check("a previous value of another type matches no row", day(3), 0.2, 5)
	e.publish([]meta.Envelope{envelope(deviceId, f(6), mismatch)}, []time.Time{day(3)})
	check("a replacement with a previous value of another type writes the value", day(3), 0.2, 5, 6)

	noColumn := wrapped(map[string]interface{}{"level": 0.2, "gone": 1})
	e.publish([]meta.Envelope{envelope(deviceId, nil, noColumn)}, []time.Time{day(3)})
	check("a previous field without a column matches no row", day(3), 0.2, 5, 6)

	oldForm := &meta.Correction{Previous: map[string]interface{}{"metrics": map[string]interface{}{"level": 0.2}}}
	e.publish([]meta.Envelope{envelope(deviceId, f(7), oldForm)}, []time.Time{day(3)})
	check("previous without value names no previous value, so the time alone decides", day(3), 7)

	e.publish([]meta.Envelope{envelope(deviceId, nil, previous(nil))}, []time.Time{day(2)})
	check("null in previous compares the time only", day(2))
}

func TestDeletionCacheWithPrevious(t *testing.T) {
	e := setup(t)
	deviceId, table := e.device()

	e.publish([]meta.Envelope{envelope(deviceId, f(1), nil), envelope(deviceId, f(2), nil)}, []time.Time{day(1), day(2)})
	e.exec(`INSERT INTO `+quoteIdentifier(table)+` ("time", "metrics.level") VALUES ($1::text::timestamptz, 3)`, day(2).Format(time.RFC3339Nano))

	// another row at the cached time is deleted, the cached one stays
	e.publish([]meta.Envelope{envelope(deviceId, nil, previous(f(3)))}, []time.Time{day(2)})
	if v, at, ok := e.cached(deviceId); !ok || v != 2 || !at.Equal(day(2)) {
		t.Errorf("deletion of another row at the cached time: got %v at %v (%v)", v, at, ok)
	}
	// the cached row is deleted, the youngest remaining one is read from the table
	e.publish([]meta.Envelope{envelope(deviceId, nil, previous(f(2)))}, []time.Time{day(2)})
	if v, at, ok := e.cached(deviceId); !ok || v != 1 || !at.Equal(day(1)) {
		t.Errorf("deletion of the cached row: got %v at %v (%v), want 1 at %v", v, at, ok, day(1))
	}
}
