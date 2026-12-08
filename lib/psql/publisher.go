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

package psql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/SENERGY-Platform/converter/lib/converter"
	"github.com/SENERGY-Platform/go-service-base/struct-logger/attributes"
	"github.com/SENERGY-Platform/last-value-worker/lib/log"
	"github.com/SENERGY-Platform/last-value-worker/lib/memcached"
	"github.com/SENERGY-Platform/last-value-worker/lib/meta"
	tableworker "github.com/SENERGY-Platform/timescale-tableworker/pkg/lib/handler"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/pgxpool"
	_ "github.com/lib/pq"
)

type Publisher struct {
	db                               *pgxpool.Pool
	debug                            bool
	serviceIdTimeCharacteristicCache map[string]characteristicIdTimestamp
	conv                             *converter.Converter
	memcached                        *memcached.Memcached
}

type characteristicIdTimestamp struct {
	CharacteristicId string
	Timestamp        time.Time
}

var ConnectionTimeout = 10 * time.Second

func New(postgresHost string, postgresPort int, postgresUser string, postgresPw string, postgresDb string, debugLog bool, memcached *memcached.Memcached, wg *sync.WaitGroup, basectx context.Context) (*Publisher, error) {
	psqlconn := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable", postgresHost,
		postgresPort, postgresUser, postgresPw, postgresDb)

	config, err := pgxpool.ParseConfig(psqlconn)
	if err != nil {
		return nil, err
	}
	config.MaxConns = 50

	conv, err := converter.New()
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(basectx)
	timeout, timeoutcancel := context.WithTimeout(basectx, ConnectionTimeout)
	defer timeoutcancel()
	go func() {
		<-timeout.Done()
		if timeout.Err() != context.Canceled {
			log.Logger.Error("psql publisher connection timeout", attributes.ErrorKey, timeout.Err())
			cancel()
		}
	}()

	db, err := pgxpool.ConnectConfig(ctx, config)
	if err != nil {
		return nil, err
	}

	err = db.Ping(ctx)
	if err != nil {
		db.Close()
		return nil, err
	}

	wg.Add(1)
	go func() {
		<-ctx.Done()
		db.Close()
		wg.Done()
	}()
	return &Publisher{
		db:                               db,
		debug:                            debugLog,
		serviceIdTimeCharacteristicCache: map[string]characteristicIdTimestamp{},
		conv:                             conv,
		memcached:                        memcached,
	}, nil
}

var slowProducerTimeout = 2 * time.Second

func (publisher *Publisher) Publish(mixedEnvelopes []meta.Envelope, mixedTimestamps []time.Time, service meta.Service) (err error) {
	if len(mixedEnvelopes) != len(mixedTimestamps) {
		err = errors.New("expect same length envelopes and timestamps")
		log.Logger.Error("invalid publish input", attributes.ErrorKey, err)
		panic(err)
	}
	start := time.Now()

	deviceEnvelopes := make(map[string][]meta.Envelope)
	deviceTimestamps := make(map[string][]time.Time)

	for i, envelope := range mixedEnvelopes {
		envelopes, ok := deviceEnvelopes[envelope.DeviceId]
		if !ok {
			envelopes = []meta.Envelope{}
		}
		envelopes = append(envelopes, envelope)
		deviceEnvelopes[envelope.DeviceId] = envelopes

		timestamps, ok := deviceTimestamps[envelope.DeviceId]
		if !ok {
			timestamps = []time.Time{}
		}
		timestamps = append(timestamps, mixedTimestamps[i])
		deviceTimestamps[envelope.DeviceId] = timestamps
	}

	shortServiceId, err := ShortenId(service.Id)
	if err != nil {
		return err
	}

	fieldNames := []string{"time"}

	for _, output := range service.Outputs {
		fieldNames = append(fieldNames, meta.ParseContentVariable(output.ContentVariable, "")...)
	}

	for deviceId, envelopes := range deviceEnvelopes {
		shortDeviceId, err := ShortenId(deviceId)
		if err != nil {
			return err
		}
		table := "device:" + shortDeviceId + "_" + "service:" + shortServiceId
		err = publisher.publishDevice(table, deviceId, envelopes, deviceTimestamps[deviceId], fieldNames, service)
		if err != nil {
			return err
		}
		if publisher.debug {
			log.Logger.Debug("Postgres publishing took", "duration", time.Since(start))
		}
		if slowProducerTimeout > 0 && time.Since(start) >= slowProducerTimeout {
			log.Logger.Warn("finished slow timescale publisher call", "duration", time.Since(start), "device_id", deviceId, "service_id", service.Id)
		}
	}
	return nil
}

// publishDevice writes the envelopes of one device in order. Consecutive plain values are one INSERT; a correction
// writes what is pending first and then runs in a transaction of its own.
func (publisher *Publisher) publishDevice(table string, deviceId string, envelopes []meta.Envelope, timestamps []time.Time, fieldNames []string, service meta.Service) error {
	rows := []string{}
	correctedTimes := []time.Time{}
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		query := insertQuery(table, fieldNames, rows)
		rows = []string{}
		if publisher.debug {
			log.Logger.Debug("Executing query", "query", query)
		}
		_, err := publisher.db.Exec(context.Background(), query)
		return ignoreKnownError(query, err)
	}
	for i, envelope := range envelopes {
		m, err := flatten(deviceId, envelope.Value, fieldNames, "")
		if err != nil {
			log.Logger.Warn("Could not flatten message, message ignored", attributes.ErrorKey, err)
			continue
		}
		t, err := publisher.memcached.GetEnvelopeTimestamp(envelope, timestamps[i], service)
		if err != nil {
			log.Logger.Warn("Could not get timestamp, message ignored", attributes.ErrorKey, err)
			continue
		}
		if envelope.Correction == nil {
			rows = append(rows, buildRow(fieldNames, m, t))
			continue
		}
		if err = flush(); err != nil {
			return err
		}
		row := ""
		if !envelope.IsDeletion() {
			row = buildRow(fieldNames, m, t)
		}
		var previous map[string]interface{}
		if previousValue := envelope.Correction.PreviousValue(); previousValue != nil {
			previous, err = flatten(deviceId, previousValue, fieldNames, "")
			if err != nil {
				log.Logger.Warn("Could not flatten previous value of correction, message ignored", attributes.ErrorKey, err)
				continue
			}
		}
		if err = publisher.correct(table, fieldNames, t, row, previous, meta.TimePath(service), envelope.Correction.Source); err != nil {
			return err
		}
		correctedTimes = append(correctedTimes, t)
	}
	if err := flush(); err != nil {
		return err
	}
	// outside of the transactions: refresh_continuous_aggregate can't run in one
	publisher.refreshContinuousAggregates(table, correctedTimes)
	return nil
}

func insertQuery(table string, fieldNames []string, rows []string) string {
	return "INSERT INTO \"" + table + "\" (\"" + strings.Join(fieldNames, "\", \"") + "\") VALUES " + strings.Join(rows, ", ") + ";"
}

func buildRow(fieldNames []string, m map[string]interface{}, t time.Time) string {
	values := make([]string, len(fieldNames))
	for j, fieldName := range fieldNames {
		if j == 0 {
			values[j] = "'" + t.UTC().Format(time.RFC3339Nano) + "'"
		} else {
			v, ok := m[fieldName]
			if !ok || v == nil {
				values[j] = "NULL"
			} else {
				values[j] = literal(v)
			}
		}
	}
	return "(" + strings.Join(values, ", ") + ")"
}

// literal writes a flattened value as SQL; flatten quotes strings already
func literal(v interface{}) string {
	return strings.ReplaceAll(fmt.Sprintf("%v", v), "\u0000", "")
}

// ignoreKnownError drops the errors of messages that can't be written and never will be, e.g. of deleted devices.
func ignoreKnownError(query string, err error) error {
	if err == nil {
		return nil
	}
	if strings.Contains(err.Error(), "SQLSTATE 42P01") {
		log.Logger.Warn("Device deleted?", attributes.ErrorKey, err)
		return nil
	} else if strings.Contains(err.Error(), "SQLSTATE 42703") {
		log.Logger.Warn("Device message outdated?", attributes.ErrorKey, err)
		return nil
	} else if strings.Contains(err.Error(), "SQLSTATE 22003") {
		log.Logger.Warn("Integer too big, message ignored", attributes.ErrorKey, err)
		return nil
	}
	return errors.Join(errors.New(query), err)
}

// correct deletes the rows at t and then writes row, in one transaction; without row it only deletes.
// With previous (flattened like a value) only the rows that hold it are deleted, see previousCondition. row is written
// even if none does.
// The delete takes t as text like the insert does, so both round to the same microsecond.
func (publisher *Publisher) correct(table string, fieldNames []string, t time.Time, row string, previous map[string]interface{}, timePath string, source string) (err error) {
	ctx := context.Background()
	at := t.UTC().Format(time.RFC3339Nano)
	deleteQuery := "DELETE FROM \"" + table + "\" WHERE \"time\" = $1::text::timestamptz"
	query := deleteQuery
	if row != "" {
		query = insertQuery(table, fieldNames, []string{row})
	}
	log.Logger.Info("Applying correction", "table", table, "time", at, "delete_only", row == "", "with_previous", previous != nil, "source", source)
	tx, err := publisher.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(ctx) // no-op after commit
	}()
	condition := ""
	if len(previous) > 0 {
		condition, err = previousCondition(ctx, tx, table, previous, timePath)
		if err != nil {
			return ignoreKnownError(query, err)
		}
	}
	deleted, err := deleteRows(ctx, tx, deleteQuery+condition+";", at)
	if err != nil && condition != "" && isMismatchError(err) {
		// previous can't be compared with the columns, so no row holds it
		log.Logger.Warn("Previous value of correction does not fit the columns", "table", table, "time", at, attributes.ErrorKey, err)
		deleted, err = 0, nil
	}
	if publisher.debug {
		log.Logger.Debug("Executing correction", "delete", deleteQuery+condition, "query", query)
	}
	if err == nil && row != "" {
		_, err = tx.Exec(ctx, query)
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	if err == nil && condition != "" && deleted == 0 {
		log.Logger.Warn("No point at the time of the correction holds its previous value", "table", table, "time", at, "source", source)
	}
	return ignoreKnownError(query, err)
}

// deleteRows runs query in a savepoint, so that an error leaves tx usable.
func deleteRows(ctx context.Context, tx pgx.Tx, query string, at string) (int64, error) {
	savepoint, err := tx.Begin(ctx)
	if err != nil {
		return 0, err
	}
	tag, err := savepoint.Exec(ctx, query, at)
	if err != nil {
		_ = savepoint.Rollback(ctx)
		return 0, err
	}
	return tag.RowsAffected(), savepoint.Commit(ctx)
}

// isMismatchError reports the errors of a value that can't be cast to or compared with the type of its column.
func isMismatchError(err error) bool {
	for _, code := range []string{"22P02", "22003", "22007", "22008", "42846", "42883"} {
		if strings.Contains(err.Error(), "SQLSTATE "+code) {
			return true
		}
	}
	return false
}

// previousCondition returns the part of the WHERE clause that selects the rows holding previous: each column that
// previous carries a value for must equal it. Fields previous sets to null are not compared, and neither is the field
// of senergy/time_path, which the time column compares already. A field without a column matches no row. A value is
// written as the insert writes it and cast to the type of its column, so it compares equal to what the insert stored.
// The fields are the ones meta.Correction.PreviousFields names, which the cache compares.
func previousCondition(ctx context.Context, tx pgx.Tx, table string, previous map[string]interface{}, timePath string) (string, error) {
	rows, err := tx.Query(ctx, "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = $1::text::regclass AND attnum > 0 AND NOT attisdropped", quoteIdentifier(table))
	if err != nil {
		return "", err
	}
	types := map[string]string{}
	for rows.Next() {
		var name, typ string
		if err = rows.Scan(&name, &typ); err != nil {
			rows.Close()
			return "", err
		}
		types[name] = typ
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return "", err
	}
	condition := ""
	for _, path := range slices.Sorted(maps.Keys(previous)) {
		v := previous[path]
		if v == nil || path == timePath {
			continue
		}
		column := columnName(path)
		typ, ok := types[column]
		if !ok {
			return " AND FALSE", nil
		}
		condition += " AND " + quoteIdentifier(column) + " = (" + literal(v) + ")::" + typ
	}
	return condition, nil
}

// columnName is the column of a field path, as the table worker names it.
func columnName(path string) string {
	return strings.ReplaceAll(tableworker.HashFieldNameIfNeeded(path), "\"", "")
}

func flatten(deviceId string, m map[string]interface{}, fieldNames []string, prefix string) (values map[string]interface{}, err error) {
	values = make(map[string]interface{})
	if len(prefix) > 0 {
		prefix += "."
	}
	for k, v := range m {
		name := prefix + k
		switch child := v.(type) {
		case map[string]interface{}:
			nm, err := flatten(deviceId, child, fieldNames, name)
			if err != nil {
				return nil, err
			}
			for nk, nv := range nm {
				values[k+"."+nk] = nv
			}
		case []interface{}:
			if slices.Contains(fieldNames, name) { // -> should be used as is
				bytes, err := json.Marshal(v)
				if err != nil {
					return nil, err
				}
				str := string(bytes)
				str = strings.ReplaceAll(str, "'", "''")
				values[k] = "'" + str + "'"
			} else {
				for i, nv := range child {
					subChild, isMap := nv.(map[string]interface{})
					prefix := k
					if !isMap {
						subChild = map[string]interface{}{strconv.Itoa(i): nv}
					} else {
						// if the child is a map, add the index to the prefix here
						prefix = k + "." + strconv.Itoa(i)
					}
					nm, err := flatten(deviceId, subChild, fieldNames, name)
					if err != nil {
						return nil, err
					}
					for nk, nv := range nm {
						values[prefix+"."+nk] = nv
					}
				}
			}
		case string:
			str := v.(string)
			str = strings.ReplaceAll(str, "'", "''")
			values[k] = "'" + str + "'"
		default:
			values[k] = v
		}
	}
	return values, nil
}
