// Copyright © 2026 Meroxa, Inc. & Gophers Lab Technologies Pvt. Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package redis

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/gomodule/redigo/redis"
)

// Helpers for the stream source tests that run against a real Redis server.

// openStreamSource configures and opens the stream source (as Conduit does,
// through the SDK middleware) on key, at pos, with extra settings.
func openStreamSource(t *testing.T, key string, pos opencdc.Position, extra map[string]string) sdk.Source {
	t.Helper()
	host, port := test.RedisAddr(t)
	cfg := map[string]string{
		config.KeyHost: host, config.KeyPort: port, config.KeyRedisKey: key,
		config.KeyMode: string(config.ModeStream), config.KeyPollingPeriod: "10ms",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	src := Connector.NewSource()
	ctx := context.Background()
	if err := test.ConfigureSource(ctx, src, cfg); err != nil {
		t.Fatalf("configure source: %v", err)
	}
	if err := src.Open(ctx, pos); err != nil {
		t.Fatalf("open source: %v", err)
	}
	return src
}

// readStream reads until it has n records, Read fails, or timeout passes, and
// returns the positions read and the error (nil when it got n records).
func readStream(src sdk.Source, n int, timeout time.Duration) ([]string, error) {
	var got []string
	deadline := time.Now().Add(timeout)
	for len(got) < n {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		rec, err := src.Read(ctx)
		cancel()
		if err != nil {
			return got, err
		}
		id, _, _ := strings.Cut(string(rec.Position), "@") // entry ID, without the replication ID
		got = append(got, id)
	}
	return got, nil
}

// stopStreamSource tears the source down the way Conduit does on a stop.
func stopStreamSource(t *testing.T, src sdk.Source) {
	t.Helper()
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}
}

// streamIDs returns the entry IDs from-0 ... to-0.
func streamIDs(from, to int) []string {
	ids := make([]string, 0, to-from+1)
	for i := from; i <= to; i++ {
		ids = append(ids, fmt.Sprintf("%d-0", i))
	}
	return ids
}

// xaddAtomically adds entries with the given IDs in one MULTI/EXEC, so a
// source polling the stream sees all of them or none. extraArgs go between
// the key and the ID (for example MAXLEN 5).
func xaddAtomically(t *testing.T, conn redis.Conn, key string, ids []string, extraArgs ...interface{}) {
	t.Helper()
	if err := conn.Send("MULTI"); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		args := append([]interface{}{key}, extraArgs...)
		args = append(args, id, "n", id)
		if err := conn.Send("XADD", args...); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.Do("EXEC"); err != nil {
		t.Fatalf("XADD: %v", err)
	}
}
