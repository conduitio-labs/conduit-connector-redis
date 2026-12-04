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
	"fmt"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/gomodule/redigo/redis"
)

// When the stream behind the position is gone or replaced, the entries the
// source had not read are gone and the position no longer means anything in
// the stream. The source must stop with a coded error, not wait silently or
// skip the new stream's entries up to the old position (invariant 3). These
// tests run against a real Redis server.

func TestStreamReset_DeletedWhileRunning(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(10, 12))

	src := openStreamSource(t, key, nil, nil)
	defer stopStreamSource(t, src)
	if got, err := readStream(src, 3, 5*time.Second); err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}
	if _, err := conn.Do("DEL", key); err != nil {
		t.Fatal(err)
	}

	got, err := readStream(src, 1, 2*time.Second)
	t.Logf("after DEL: read %v, err %v", got, err)
	requireCode(t, err, codes.StreamMissing)
}

func TestStreamReset_RecreatedWhileRunning(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(10, 12))

	src := openStreamSource(t, key, nil, nil)
	defer stopStreamSource(t, src)
	if got, err := readStream(src, 3, 5*time.Second); err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}
	// Deleted and recreated between two polls; the new stream has entries
	// below and above the position 12-0.
	recreate(t, conn, key, append(streamIDs(1, 5), "20-0", "21-0"))

	got, err := readStream(src, 7, 2*time.Second)
	t.Logf("after DEL and XADD 1-0..5-0 20-0 21-0: read %v, err %v", got, err)
	if len(got) != 0 {
		t.Errorf("read %v from the new stream after the old position, skipping 1-0..5-0", got)
	}
	requireCode(t, err, codes.StreamReset)
}

// The stream is older than the position: what a failover to a replica that
// had not received the last entries looks like (verified with a real
// REPLICAOF NO ONE promotion in the audit in #201), and what a restore from
// an older snapshot looks like.
func TestStreamReset_Rewound(t *testing.T) {
	for _, tc := range []struct {
		name string
		// rewind leaves the stream as the lagging replica or old snapshot
		// has it, with new writes on it.
		rewind func(t *testing.T, conn redis.Conn, key string)
	}{{
		name: "older entries",
		rewind: func(t *testing.T, conn redis.Conn, key string) {
			recreate(t, conn, key, streamIDs(1, 5))
			xaddAtomically(t, conn, key, streamIDs(6, 9))
		},
	}, {
		// No entry is left to compare with the position: only the last
		// generated ID shows the stream is behind it.
		name: "trimmed to empty",
		rewind: func(t *testing.T, conn redis.Conn, key string) {
			recreate(t, conn, key, streamIDs(1, 9))
			if _, err := conn.Do("XTRIM", key, "MAXLEN", 0); err != nil {
				t.Fatal(err)
			}
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			conn := test.RedisConn(t)
			key := test.UniqueKey(t)
			_, _ = conn.Do("DEL", key)
			xaddAtomically(t, conn, key, streamIDs(1, 10))

			src := openStreamSource(t, key, nil, nil)
			if got, err := readStream(src, 10, 5*time.Second); err != nil {
				t.Fatalf("got %v, err %v", got, err)
			}
			stopStreamSource(t, src)

			tc.rewind(t, conn, key)

			src = openStreamSource(t, key, opencdc.Position("10-0"), nil)
			defer stopStreamSource(t, src)
			got, err := readStream(src, 4, 2*time.Second)
			t.Logf("resumed at 10-0 on a stream whose last ID is 9-0: read %v, err %v", got, err)
			requireCode(t, err, codes.StreamReset)
		})
	}
}

func TestStreamReset_RestartWithoutPersistence(t *testing.T) {
	container := test.RedisContainer(t)
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 10))

	src := openStreamSource(t, key, nil, nil)
	got, err := readStream(src, 5, 5*time.Second)
	stopStreamSource(t, src)
	if err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}

	// No RDB snapshot on shutdown (appendonly is off in the image), so the
	// restart loses every key. The configuration is back to the image's
	// default after the restart.
	if _, err := conn.Do("CONFIG", "SET", "save", ""); err != nil {
		t.Fatal(err)
	}
	restartRedis(t, container)

	src = openStreamSource(t, key, opencdc.Position("5-0"), nil)
	defer stopStreamSource(t, src)
	got, err = readStream(src, 5, 2*time.Second)
	t.Logf("resumed at 5-0 after a restart without persistence: read %v, err %v", got, err)
	requireCode(t, err, codes.StreamMissing)
}

func TestStreamReset_Evicted(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 5))

	src := openStreamSource(t, key, nil, nil)
	defer stopStreamSource(t, src)
	if got, err := readStream(src, 5, 5*time.Second); err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}

	evict(t, conn, key)

	got, err := readStream(src, 1, 2*time.Second)
	t.Logf("after the stream was evicted: read %v, err %v", got, err)
	requireCode(t, err, codes.StreamMissing)
}

func TestStreamReset_AllowReset(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(10, 12))

	src := openStreamSource(t, key, nil, map[string]string{"stream.allowReset": "true"})
	defer stopStreamSource(t, src)
	if got, err := readStream(src, 3, 5*time.Second); err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}
	want := append(streamIDs(1, 5), "20-0", "21-0")
	recreate(t, conn, key, want)

	got, err := readStream(src, len(want), 5*time.Second)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("with stream.allowReset: got %v, err %v; want the new stream from its start %v", got, err, want)
	}
}

// recreate deletes key and adds the entries ids in one transaction.
func recreate(t *testing.T, conn redis.Conn, key string, ids []string) {
	t.Helper()
	if err := conn.Send("MULTI"); err != nil {
		t.Fatal(err)
	}
	_ = conn.Send("DEL", key)
	for _, id := range ids {
		_ = conn.Send("XADD", key, id, "n", id)
	}
	if _, err := conn.Do("EXEC"); err != nil {
		t.Fatal(err)
	}
}

// restartRedis restarts the Redis container and waits until it answers.
func restartRedis(t *testing.T, container string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "docker", "restart", container)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("docker restart %s: %v: %s", container, err, out)
	}
	host, port := test.RedisAddr(t)
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := redis.Dial("tcp", host+":"+port); err == nil {
			_, err = c.Do("PING")
			_ = c.Close()
			if err == nil {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("redis did not come back after the restart")
}

// evict makes Redis evict key under maxmemory-policy allkeys-random, by
// filling memory, and restores the server's settings afterwards.
func evict(t *testing.T, conn redis.Conn, key string) {
	t.Helper()
	policy, _ := redis.Strings(conn.Do("CONFIG", "GET", "maxmemory-policy"))
	maxmemory, _ := redis.Strings(conn.Do("CONFIG", "GET", "maxmemory"))
	filler := key + ":fill:"
	t.Cleanup(func() {
		c := test.RedisConn(t)
		_, _ = c.Do("CONFIG", "SET", "maxmemory", maxmemory[1])
		_, _ = c.Do("CONFIG", "SET", "maxmemory-policy", policy[1])
		keys, _ := redis.Strings(c.Do("KEYS", filler+"*"))
		for _, k := range keys {
			_, _ = c.Do("DEL", k)
		}
	})

	info, err := redis.String(conn.Do("INFO", "memory"))
	if err != nil {
		t.Fatal(err)
	}
	var used int64
	for _, line := range splitLines(info) {
		if _, err := fmt.Sscanf(line, "used_memory:%d", &used); err == nil {
			break
		}
	}
	if used == 0 {
		t.Fatal("could not read used_memory")
	}
	if _, err := conn.Do("CONFIG", "SET", "maxmemory-policy", "allkeys-random"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Do("CONFIG", "SET", "maxmemory", used+2<<20); err != nil {
		t.Fatal(err)
	}
	value := make([]byte, 10_000)
	for i := 0; i < 5000; i++ {
		if _, err := conn.Do("SET", fmt.Sprintf("%s%d", filler, i), value); err != nil {
			t.Fatalf("SET: %v", err)
		}
		if typ, _ := redis.String(conn.Do("TYPE", key)); typ == "none" {
			return
		}
	}
	t.Fatal("the stream was not evicted")
}

func splitLines(s string) []string {
	var lines []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			lines = append(lines, s[start:i])
			start = i + 1
		}
	}
	return append(lines, s[start:])
}

// A stream deleted and recreated with entries ABOVE the position: the IDs
// alone look like the old stream continuing. 13-0 and 14-0 were written after
// the source's last poll and are gone.
func TestStreamReset_RecreatedAbovePositionWhileRunning(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(10, 12))

	src := openStreamSource(t, key, nil, nil)
	defer stopStreamSource(t, src)
	if got, err := readStream(src, 3, 5*time.Second); err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}
	// One transaction, so the source sees the stream before or after it:
	// 13-0 and 14-0 are added and deleted with the old stream.
	if err := conn.Send("MULTI"); err != nil {
		t.Fatal(err)
	}
	_ = conn.Send("XADD", key, "13-0", "n", "13")
	_ = conn.Send("XADD", key, "14-0", "n", "14")
	_ = conn.Send("DEL", key)
	for _, id := range streamIDs(20, 25) {
		_ = conn.Send("XADD", key, id, "n", id)
	}
	if _, err := conn.Do("EXEC"); err != nil {
		t.Fatal(err)
	}

	got, err := readStream(src, 6, 2*time.Second)
	t.Logf("stream recreated as 20-0..25-0: read %v, err %v", got, err)
	if len(got) != 0 {
		t.Errorf("read %v from the recreated stream; 13-0 and 14-0 were lost", got)
	}
	requireCode(t, err, codes.StreamReset)
}

// Same replacement while the source is stopped. stream.allowGap must not
// waive it: it names trimmed or deleted entries, not a replaced stream.
func TestStreamReset_RecreatedAbovePositionWhileStopped(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	recreate(t, conn, key, streamIDs(20, 25))

	for _, extra := range []map[string]string{nil, {"stream.allowGap": "true"}} {
		src := openStreamSource(t, key, opencdc.Position("12-0"), extra)
		got, err := readStream(src, 6, 2*time.Second)
		stopStreamSource(t, src)
		t.Logf("resumed at 12-0 on a stream recreated as 20-0..25-0 (extra %v): read %v, err %v", extra, got, err)
		if len(got) != 0 {
			t.Errorf("read %v from the recreated stream", got)
		}
		requireCode(t, err, codes.StreamReset)
	}

	// stream.allowReset waives it, from the first entry.
	src := openStreamSource(t, key, opencdc.Position("12-0"), map[string]string{"stream.allowReset": "true"})
	defer stopStreamSource(t, src)
	got, err := readStream(src, 6, 5*time.Second)
	if err != nil || len(got) != 6 || got[0] != "20-0" {
		t.Errorf("with stream.allowReset: read %v, err %v", got, err)
	}
}
