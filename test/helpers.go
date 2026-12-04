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

// Package test holds helpers shared by the connector's tests.
package test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	commonscfg "github.com/conduitio/conduit-commons/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/gomodule/redigo/redis"
)

// RedisAddrEnv names the environment variable with the address (host:port)
// of a real Redis server for the tests that need one. CI sets it to the
// redis:7 service container; locally `make test` starts one with docker
// compose.
const RedisAddrEnv = "REDIS_ADDR"

// RedisAddr returns the host and port of the real Redis server the tests run
// against. The test fails when REDIS_ADDR is not set: a test that needs real
// Redis must not pass silently by skipping. Set REDIS_SKIP_REAL=1 to skip
// these tests explicitly (for example on a machine without Docker).
func RedisAddr(t testing.TB) (host, port string) {
	t.Helper()
	addr := os.Getenv(RedisAddrEnv)
	if addr == "" {
		if os.Getenv("REDIS_SKIP_REAL") == "1" {
			t.Skip("REDIS_SKIP_REAL=1: skipping test against real Redis")
		}
		t.Fatalf("%s is not set: these tests need a real Redis server (run `make up` or set REDIS_SKIP_REAL=1 to skip)", RedisAddrEnv)
	}
	host, port, ok := cutLast(addr, ':')
	if !ok {
		t.Fatalf("%s=%q is not host:port", RedisAddrEnv, addr)
	}
	return host, port
}

// RedisContainerEnv names the environment variable with the Docker
// container ID or name of the Redis server at REDIS_ADDR. Tests that restart
// the server need it; CI sets it to the service container's ID and
// `make test` to the docker compose container.
const RedisContainerEnv = "REDIS_CONTAINER"

// RedisContainer returns the Docker container of the real Redis server, for
// tests that restart it. Like RedisAddr, it fails when the variable is not
// set, unless REDIS_SKIP_REAL=1.
func RedisContainer(t testing.TB) string {
	t.Helper()
	c := os.Getenv(RedisContainerEnv)
	if c == "" {
		if os.Getenv("REDIS_SKIP_REAL") == "1" {
			t.Skip("REDIS_SKIP_REAL=1: skipping test that restarts the real Redis server")
		}
		t.Fatalf("%s is not set: this test restarts the Redis server at %s and needs its Docker container", RedisContainerEnv, RedisAddrEnv)
	}
	return c
}

// RedisConn dials the real Redis server and closes the connection when the
// test ends.
func RedisConn(t testing.TB) redis.Conn {
	t.Helper()
	host, port := RedisAddr(t)
	conn, err := redis.Dial("tcp", host+":"+port)
	if err != nil {
		t.Fatalf("dial redis: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// UniqueKey returns a key name no other test uses, so tests can share one
// Redis server without flushing it.
func UniqueKey(t testing.TB) string {
	t.Helper()
	return fmt.Sprintf("test:%s:%d", t.Name(), os.Getpid())
}

func cutLast(s string, sep byte) (string, string, bool) {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == sep {
			return s[:i], s[i+1:], true
		}
	}
	return "", "", false
}

// Specification parses the connector.yaml at the module root, so tests in
// sub-packages parse configurations with the parameters, defaults and
// validations Conduit uses, without importing the root package.
func Specification() (sdk.Specification, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return sdk.Specification{}, fmt.Errorf("locate test helpers")
	}
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "connector.yaml"))
	if err != nil {
		return sdk.Specification{}, fmt.Errorf("read connector.yaml: %w", err)
	}
	spec, err := sdk.ParseYAMLSpecification(context.Background(), string(raw), "")
	if err != nil {
		return sdk.Specification{}, fmt.Errorf("parse connector.yaml: %w", err)
	}
	return spec, nil
}

// ConfigureSource parses cfg into the source's configuration the way the SDK
// does when Conduit calls Configure.
func ConfigureSource(ctx context.Context, src sdk.Source, cfg commonscfg.Config) error {
	spec, err := Specification()
	if err != nil {
		return err
	}
	return sdk.Util.ParseConfig(ctx, cfg, src.Config(), spec.SourceParams)
}

// ConfigureDestination parses cfg into the destination's configuration the
// way the SDK does when Conduit calls Configure.
func ConfigureDestination(ctx context.Context, dst sdk.Destination, cfg commonscfg.Config) error {
	spec, err := Specification()
	if err != nil {
		return err
	}
	return sdk.Util.ParseConfig(ctx, cfg, dst.Config(), spec.DestinationParams)
}
