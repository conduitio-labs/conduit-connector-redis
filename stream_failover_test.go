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
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/test"
	"github.com/conduitio/conduit-commons/opencdc"
)

// Failover with entries the old primary had not replicated: the promoted
// replica's stream is a consistent prefix of the primary's, so the stream
// data cannot show the loss, only the replication ID can. These tests use a
// real primary and replica in containers and promote the replica with
// REPLICAOF NO ONE, as Sentinel does.

func nodeCfg(n test.Node, extra map[string]string) map[string]string {
	cfg := map[string]string{config.KeyHost: n.Host, config.KeyPort: n.Port}
	for k, v := range extra {
		cfg[k] = v
	}
	return cfg
}

// failoverWithLoss reads 1-0..5-0 from the primary, then leaves the replica
// without 6-0 and 7-0 (they are written to the primary after the replica was
// promoted), and writes 100-0 on the promoted replica. It returns the last
// position the source emitted.
func failoverWithLoss(t *testing.T, key string, primary, replica test.Node, stopSource bool) opencdc.Position {
	t.Helper()
	pc := primary.Conn(t)
	xaddAtomically(t, pc, key, streamIDs(1, 5))
	test.WaitReplicated(t, primary)

	src := openStreamSource(t, key, nil, nodeCfg(primary, nil))
	var last opencdc.Position
	for n := 0; n < 5; n++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		rec, err := src.Read(ctx)
		cancel()
		if err != nil {
			t.Fatalf("read %d: %v", n, err)
		}
		last = rec.Position
	}
	if stopSource {
		stopStreamSource(t, src)
	} else {
		t.Cleanup(func() { stopStreamSource(t, src) })
	}

	rc := replica.Conn(t)
	if _, err := rc.Do("REPLICAOF", "NO", "ONE"); err != nil {
		t.Fatal(err)
	}
	xaddAtomically(t, pc, key, streamIDs(6, 7)) // never reaches the replica
	xaddAtomically(t, rc, key, []string{"100-0"})
	return last
}

func TestStreamFailover_PositionNamesReplicationID(t *testing.T) {
	primary, _ := test.RedisPair(t)
	key := test.UniqueKey(t)
	xaddAtomically(t, primary.Conn(t), key, streamIDs(1, 2))
	src := openStreamSource(t, key, nil, nodeCfg(primary, nil))
	defer stopStreamSource(t, src)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec, err := src.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := "1-0@" + primary.ReplID(t); string(rec.Position) != want {
		t.Errorf("position %q, want %q", rec.Position, want)
	}
}

func TestStreamFailover_StoppedSource(t *testing.T) {
	primary, replica := test.RedisPair(t)
	key := test.UniqueKey(t)
	last := failoverWithLoss(t, key, primary, replica, true)
	if !strings.HasPrefix(string(last), "5-0@") {
		t.Fatalf("last position %q", last)
	}

	// The failover is reported, and neither allowGap nor allowReset waives it.
	for _, extra := range []map[string]string{nil, {"stream.allowGap": "true", "stream.allowReset": "true"}} {
		src := openStreamSource(t, key, last, nodeCfg(replica, extra))
		got, err := readStream(src, 1, 2*time.Second)
		stopStreamSource(t, src)
		t.Logf("resumed at %s on the promoted replica (extra %v): read %v, err %v", last, extra, got, err)
		if len(got) != 0 {
			t.Errorf("read %v on the promoted replica; 6-0 and 7-0 are lost", got)
		}
		requireCode(t, err, codes.StreamFailover)
	}

	// The opt-in continues on the promoted server.
	src := openStreamSource(t, key, last, nodeCfg(replica, map[string]string{"stream.allowFailover": "true"}))
	defer stopStreamSource(t, src)
	got, err := readStream(src, 1, 5*time.Second)
	if err != nil || len(got) != 1 || got[0] != "100-0" {
		t.Errorf("with stream.allowFailover: read %v, err %v", got, err)
	}
}

// The source stays connected to the old primary, which is demoted to a
// replica of the promoted server and resynchronizes: 6-0 and 7-0 vanish.
func TestStreamFailover_WhileRunning(t *testing.T) {
	primary, replica := test.RedisPair(t)
	key := test.UniqueKey(t)
	pc, rc := primary.Conn(t), replica.Conn(t)
	xaddAtomically(t, pc, key, streamIDs(1, 5))
	test.WaitReplicated(t, primary)

	src := openStreamSource(t, key, nil, nodeCfg(primary, nil))
	defer stopStreamSource(t, src)
	if got, err := readStream(src, 5, 5*time.Second); err != nil {
		t.Fatalf("got %v, err %v", got, err)
	}

	if _, err := rc.Do("REPLICAOF", "NO", "ONE"); err != nil {
		t.Fatal(err)
	}
	xaddAtomically(t, pc, key, streamIDs(6, 7)) // never reaches the promoted replica
	xaddAtomically(t, rc, key, []string{"100-0"})
	if _, err := pc.Do("REPLICAOF", replica.Name, "6379"); err != nil {
		t.Fatal(err)
	}

	// The source may still read 6-0 and 7-0 from the old primary before it
	// resynchronizes; after that it must stop with the failover error.
	got, err := readStream(src, 20, 10*time.Second)
	t.Logf("source connected to the demoted primary: read %v, err %v", got, err)
	for _, id := range got {
		if id == "100-0" {
			t.Errorf("read 100-0 from the new history without a failover error")
		}
	}
	requireCode(t, err, codes.StreamFailover)
}

// A replication ID that links to nothing the position knows is a state the
// source cannot verify: it stops, and only stream.allowFailover continues.
// Neither stream.allowGap nor stream.allowReset waives it.
func TestStreamFailover_UnlinkedReplicationID(t *testing.T) {
	primary, _ := test.RedisPair(t)
	key := test.UniqueKey(t)
	xaddAtomically(t, primary.Conn(t), key, streamIDs(1, 3))
	xaddAtomically(t, primary.Conn(t), key, streamIDs(4, 5))

	// A position recorded under another replication ID, with no link to the
	// server's.
	pos := opencdc.Position("3-0@" + strings.Repeat("a", 40))
	for _, extra := range []map[string]string{nil, {"stream.allowGap": "true", "stream.allowReset": "true"}} {
		src := openStreamSource(t, key, pos, nodeCfg(primary, extra))
		got, err := readStream(src, 2, 2*time.Second)
		stopStreamSource(t, src)
		if len(got) != 0 {
			t.Errorf("read %v under an unlinked replication ID (extra %v)", got, extra)
		}
		requireCode(t, err, codes.StreamFailoverUnverifiable)
	}

	src := openStreamSource(t, key, pos, nodeCfg(primary, map[string]string{"stream.allowFailover": "true"}))
	defer stopStreamSource(t, src)
	got, err := readStream(src, 2, 5*time.Second)
	if err != nil || len(got) != 2 || got[0] != "4-0" {
		t.Fatalf("with stream.allowFailover: read %v, err %v", got, err)
	}
}

// A standalone server that crashes and restarts from an RDB older than the
// position loses the entries written after the snapshot. It comes back with a
// new replication ID and nothing in master_replid2, and its stream is a
// consistent prefix of the old one, so only the replication ID shows it.
func TestStreamFailover_CrashRestartOlderRDB(t *testing.T) {
	node := test.RedisStandalone(t)
	key := test.UniqueKey(t)
	conn := node.Conn(t)
	xaddAtomically(t, conn, key, streamIDs(1, 5))

	src := openStreamSource(t, key, nil, nodeCfg(node, nil))
	if got, err := readStream(src, 5, 5*time.Second); err != nil || len(got) != 5 {
		t.Fatalf("got %v, err %v", got, err)
	}
	// the position of the last record read, as Conduit would have acked it
	last := opencdc.Position("5-0@" + node.ReplID(t))
	stopStreamSource(t, src)

	if _, err := conn.Do("SAVE"); err != nil {
		t.Fatal(err)
	}
	xaddAtomically(t, conn, key, streamIDs(6, 7)) // after the snapshot: lost in the crash
	oldID := node.ReplID(t)
	node.Kill(t)
	node.Start(t)
	repl := node.Replication(t)
	t.Logf("after the restart: master_replid %s (was %s), master_replid2 %s, role %s",
		repl["master_replid"], oldID, repl["master_replid2"], repl["role"])
	if repl["master_replid"] == oldID {
		t.Fatalf("the restarted server kept its replication ID; the case this test needs did not happen")
	}
	xaddAtomically(t, node.Conn(t), key, []string{"100-0"})

	for _, extra := range []map[string]string{nil, {"stream.allowGap": "true", "stream.allowReset": "true"}} {
		src := openStreamSource(t, key, last, nodeCfg(node, extra))
		got, err := readStream(src, 1, 2*time.Second)
		stopStreamSource(t, src)
		t.Logf("resumed at %s after the crash restart (extra %v): read %v, err %v", last, extra, got, err)
		if len(got) != 0 {
			t.Errorf("read %v after a crash restart from an older RDB; 6-0 and 7-0 are lost", got)
		}
		requireCode(t, err, codes.StreamFailoverUnverifiable)
	}

	// The unsafe continuation is the named opt-in.
	src = openStreamSource(t, key, last, nodeCfg(node, map[string]string{"stream.allowFailover": "true"}))
	defer stopStreamSource(t, src)
	got, err := readStream(src, 1, 5*time.Second)
	if err != nil || len(got) != 1 || got[0] != "100-0" {
		t.Errorf("with stream.allowFailover: read %v, err %v", got, err)
	}
}

// Two failovers while the source is stopped: the replica is promoted, the old
// primary resynchronizes from it, and is promoted back. The server the source
// resumes on has a replication ID that is neither the position's nor linked
// to it through master_replid2, and 6-0 and 7-0 (written to the old primary
// after the replica was cut off) are gone.
func TestStreamFailover_DoubleFailover(t *testing.T) {
	primary, replica := test.RedisPair(t)
	key := test.UniqueKey(t)
	last := failoverWithLoss(t, key, primary, replica, true)
	original := strings.TrimPrefix(string(last), "5-0@")

	pc := primary.Conn(t)
	if _, err := pc.Do("REPLICAOF", replica.Name, "6379"); err != nil {
		t.Fatal(err)
	}
	waitForSync(t, primary)
	if _, err := pc.Do("REPLICAOF", "NO", "ONE"); err != nil {
		t.Fatal(err)
	}
	repl := primary.Replication(t)
	t.Logf("after two failovers: master_replid %s, master_replid2 %s, role %s (position's: %s)",
		repl["master_replid"], repl["master_replid2"], repl["role"], original)
	if repl["master_replid"] == original || repl["master_replid2"] == original || repl["role"] != "master" {
		t.Fatalf("the replication history still links to the position's; the case this test needs did not happen")
	}

	for _, extra := range []map[string]string{nil, {"stream.allowGap": "true", "stream.allowReset": "true"}} {
		src := openStreamSource(t, key, last, nodeCfg(primary, extra))
		got, err := readStream(src, 1, 2*time.Second)
		stopStreamSource(t, src)
		t.Logf("resumed at %s after two failovers (extra %v): read %v, err %v", last, extra, got, err)
		if len(got) != 0 {
			t.Errorf("read %v after two failovers; 6-0 and 7-0 are lost", got)
		}
		requireCode(t, err, codes.StreamFailoverUnverifiable)
	}

	src := openStreamSource(t, key, last, nodeCfg(primary, map[string]string{"stream.allowFailover": "true"}))
	defer stopStreamSource(t, src)
	got, err := readStream(src, 1, 5*time.Second)
	if err != nil || len(got) != 1 || got[0] != "100-0" {
		t.Errorf("with stream.allowFailover: read %v, err %v", got, err)
	}
}

func waitForSync(t *testing.T, replica test.Node) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		repl := replica.Replication(t)
		if repl["master_link_status"] == "up" && repl["master_sync_in_progress"] == "0" {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("the replica did not sync")
}

// A position written before v0.4.0 has no replication ID: it is accepted
// (upgrade path), and the positions the source emits afterwards carry one.
func TestStreamFailover_LegacyPositionResumes(t *testing.T) {
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	xaddAtomically(t, conn, key, streamIDs(1, 5))

	src := openStreamSource(t, key, opencdc.Position("3-0"), nil)
	defer stopStreamSource(t, src)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec, err := src.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id, replID, _ := strings.Cut(string(rec.Position), "@")
	if id != "4-0" || len(replID) != 40 {
		t.Errorf("position %q after a legacy position 3-0", rec.Position)
	}
}
