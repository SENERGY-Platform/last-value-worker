/*
 * Copyright 2023 InfAI (CC SES)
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

package docker

import (
	"context"
	"sync"

	"github.com/SENERGY-Platform/go-service-base/struct-logger/attributes"
	"github.com/SENERGY-Platform/last-value-worker/lib/log"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func Timescale(ctx context.Context, wg *sync.WaitGroup) (host string, port int, user string, pw string, db string, err error) {
	return timescale(ctx, wg, "timescale/timescaledb:2.3.0-pg13")
}

// TimescaleImage starts the given timescaledb image.
func TimescaleImage(ctx context.Context, wg *sync.WaitGroup, image string) (host string, port int, user string, pw string, db string, err error) {
	return timescale(ctx, wg, image)
}

func timescale(ctx context.Context, wg *sync.WaitGroup, image string) (host string, port int, user string, pw string, db string, err error) {
	log.Logger.Info("start timescale", "image", image)
	pw = "postgrespw"
	user = "postgres"
	db = "postgres"
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: image,
			Tmpfs: map[string]string{},
			WaitingFor: wait.ForAll(
				wait.ForListeningPort("5432/tcp"),
				// the image starts a temporary server for its init scripts first
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
			),
			ExposedPorts:    []string{"5432/tcp"},
			AlwaysPullImage: false,
			Env: map[string]string{
				"POSTGRES_PASSWORD": pw,
			},
		},
		Started: true,
	})
	if err != nil {
		return host, port, user, pw, db, err
	}
	host, err = GetHostIp(ctx)
	if err != nil {
		return host, port, user, pw, db, err
	}
	natPort, err := c.MappedPort(ctx, "5432/tcp")
	if err != nil {
		return host, port, user, pw, db, err
	}
	port = int(natPort.Num())
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-ctx.Done()
		if tErr := c.Terminate(context.Background()); tErr != nil {
			log.Logger.Debug("remove container timescale", attributes.ErrorKey, tErr)
		}
	}()

	return host, port, user, pw, db, err
}
