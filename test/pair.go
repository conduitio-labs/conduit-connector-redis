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

package test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/gomodule/redigo/redis"
)

// Node is a Redis server in a container the test started.
type Node struct {
	// Name is the container name; it resolves on the pair's Docker network.
	Name string
	// Host and Port are the address the test (and the connector) dials.
	Host, Port string
}

// Conn dials the node and closes the connection when the test ends.
func (n Node) Conn(t testing.TB) redis.Conn {
	t.Helper()
	c, err := redis.Dial("tcp", n.Host+":"+n.Port)
	if err != nil {
		t.Fatalf("dial %s: %v", n.Name, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// RedisPair starts two redis:7 containers on a private Docker network, the
// second replicating the first, and waits until the replica is in sync. It
// removes them when the test ends. Like RedisAddr, it fails when Docker is
// not available, unless REDIS_SKIP_REAL=1.
//
// The tests that use it promote the replica by hand (REPLICAOF NO ONE), which
// is what Sentinel or a managed service does on a failover.
func RedisPair(t testing.TB) (primary, replica Node) {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		if os.Getenv("REDIS_SKIP_REAL") == "1" {
			t.Skip("REDIS_SKIP_REAL=1: skipping test that needs Docker")
		}
		t.Fatalf("docker is not available: this test starts a primary and a replica (set REDIS_SKIP_REAL=1 to skip)")
	}
	suffix := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()%1e9)
	network := "redis-pair-" + suffix
	docker(t, "network", "create", network)
	t.Cleanup(func() {
		_ = dockerCmd(context.Background(), "rm", "-f", "redis-primary-"+suffix, "redis-replica-"+suffix).Run()
		_ = dockerCmd(context.Background(), "network", "rm", network).Run()
	})
	start := func(name string, extra ...string) Node {
		args := append([]string{"run", "-d", "--name", name, "--network", network, "-p", "127.0.0.1::6379", "redis:7", "redis-server"}, extra...)
		docker(t, args...)
		port := docker(t, "port", name, "6379/tcp")
		port = port[strings.LastIndex(port, ":")+1:]
		n := Node{Name: name, Host: "127.0.0.1", Port: port}
		waitFor(t, 30*time.Second, name+" to answer", func() bool {
			c, err := redis.Dial("tcp", n.Host+":"+n.Port)
			if err != nil {
				return false
			}
			defer c.Close()
			_, err = c.Do("PING")
			return err == nil
		})
		return n
	}
	primary = start("redis-primary-" + suffix)
	replica = start("redis-replica-"+suffix, "--replicaof", primary.Name, "6379")
	waitFor(t, 30*time.Second, "the replica to sync", func() bool {
		c, err := redis.Dial("tcp", replica.Host+":"+replica.Port)
		if err != nil {
			return false
		}
		defer c.Close()
		info, _ := redis.String(c.Do("INFO", "replication"))
		return strings.Contains(info, "master_link_status:up")
	})
	return primary, replica
}

// ReplID returns the node's master_replid (INFO replication).
func (n Node) ReplID(t testing.TB) string {
	t.Helper()
	info, err := redis.String(n.Conn(t).Do("INFO", "replication"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(info, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "master_replid:"); ok {
			return v
		}
	}
	t.Fatalf("no master_replid in %q", info)
	return ""
}

// WaitReplicated waits until the replica has applied everything the primary
// has written (WAIT 1 on the primary).
func WaitReplicated(t testing.TB, primary Node) {
	t.Helper()
	n, err := redis.Int(primary.Conn(t).Do("WAIT", 1, 5000))
	if err != nil || n < 1 {
		t.Fatalf("WAIT 1: replicas %d, err %v", n, err)
	}
}

// dockerCmd builds a docker command. The arguments come from the tests in this
// repository (container names they generate), never from outside input.
func dockerCmd(ctx context.Context, args ...string) *exec.Cmd {
	return exec.CommandContext(ctx, "docker", args...)
}

func docker(t testing.TB, args ...string) string {
	t.Helper()
	out, err := dockerCmd(context.Background(), args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func waitFor(t testing.TB, d time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// RedisStandalone starts one redis:7 container, no replica, on a host port
// that stays the same across Kill and Start, and removes it when the test
// ends. The returned node is what a standalone production server looks like.
func RedisStandalone(t testing.TB) Node {
	t.Helper()
	requireDocker(t)
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := fmt.Sprint(l.Addr().(*net.TCPAddr).Port)
	_ = l.Close()
	name := fmt.Sprintf("redis-standalone-%d-%d", os.Getpid(), time.Now().UnixNano()%1e9)
	t.Cleanup(func() { _ = dockerCmd(context.Background(), "rm", "-f", "-v", name).Run() })
	docker(t, "run", "-d", "--name", name, "-p", "127.0.0.1:"+port+":6379", "redis:7", "redis-server")
	n := Node{Name: name, Host: "127.0.0.1", Port: port}
	n.WaitReady(t)
	return n
}

// Kill sends SIGKILL to the node's container (a crash: no shutdown save).
func (n Node) Kill(t testing.TB) {
	t.Helper()
	docker(t, "kill", "-s", "KILL", n.Name)
}

// Start starts the node's stopped container again, on the same port and with
// the same data directory, and waits until it answers.
func (n Node) Start(t testing.TB) {
	t.Helper()
	docker(t, "start", n.Name)
	n.WaitReady(t)
}

// WaitReady waits until the node answers PING.
func (n Node) WaitReady(t testing.TB) {
	t.Helper()
	waitFor(t, 30*time.Second, n.Name+" to answer", func() bool {
		c, err := redis.Dial("tcp", n.Host+":"+n.Port)
		if err != nil {
			return false
		}
		defer c.Close()
		_, err = c.Do("PING")
		return err == nil
	})
}

// Replication returns the node's INFO replication as a map.
func (n Node) Replication(t testing.TB) map[string]string {
	t.Helper()
	info, err := redis.String(n.Conn(t).Do("INFO", "replication"))
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]string{}
	for _, line := range strings.Split(info, "\n") {
		if k, v, ok := strings.Cut(strings.TrimSpace(line), ":"); ok {
			m[k] = v
		}
	}
	return m
}

func requireDocker(t testing.TB) {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		if os.Getenv("REDIS_SKIP_REAL") == "1" {
			t.Skip("REDIS_SKIP_REAL=1: skipping test that needs Docker")
		}
		t.Fatalf("docker is not available: this test starts Redis containers (set REDIS_SKIP_REAL=1 to skip)")
	}
}
