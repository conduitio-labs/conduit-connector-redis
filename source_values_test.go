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
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio-labs/conduit-connector-redis/test"
)

// A stream entry must reach Conduit unchanged, or the source must stop with
// a coded error (invariant 6). XADD keeps repeated field names and any bytes;
// the record's payload is a JSON object, which can hold neither. These tests
// add the entries to a real Redis server.

// readEntry adds one entry with the given field/value arguments to a new
// stream and reads it with the source. It returns the payload and the error.
func readEntry(t *testing.T, extra map[string]string, fieldsAndValues ...interface{}) (string, error) {
	t.Helper()
	conn := test.RedisConn(t)
	key := test.UniqueKey(t)
	_, _ = conn.Do("DEL", key)
	args := append([]interface{}{key, "1-0"}, fieldsAndValues...)
	if _, err := conn.Do("XADD", args...); err != nil {
		t.Fatal(err)
	}
	src := openStreamSource(t, key, nil, extra)
	defer stopStreamSource(t, src)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec, err := src.Read(ctx)
	if err != nil {
		return "", err
	}
	return string(rec.Payload.After.Bytes()), nil
}

func TestSourceValues_DuplicateField(t *testing.T) {
	payload, err := readEntry(t, nil, "a", "1", "a", "2")
	t.Logf("XADD 1-0 a 1 a 2: payload %q, err %v", payload, err)
	requireCode(t, err, codes.EntryUnrepresentable)
}

func TestSourceValues_BinaryValue(t *testing.T) {
	payload, err := readEntry(t, nil, "bin", []byte{0xff, 0xfe, 'x'})
	t.Logf("XADD 1-0 bin \\xff\\xfex: payload %q, err %v", payload, err)
	requireCode(t, err, codes.EntryUnrepresentable)
}

func TestSourceValues_BinaryFieldName(t *testing.T) {
	payload, err := readEntry(t, nil, []byte{0xc3, 0x28}, "v")
	t.Logf("XADD 1-0 \\xc3( v: payload %q, err %v", payload, err)
	requireCode(t, err, codes.EntryUnrepresentable)
}

func TestSourceValues_ValidEntry(t *testing.T) {
	payload, err := readEntry(t, nil, "name", "Zoë", "n", "12345678901234567890")
	if err != nil || payload != `{"n":"12345678901234567890","name":"Zoë"}` {
		t.Fatalf("payload %q, err %v", payload, err)
	}
}

func TestSourceValues_AllowLossyValues(t *testing.T) {
	payload, err := readEntry(t, map[string]string{"stream.allowLossyValues": "true"},
		"a", "1", "a", "2", "bin", []byte{0xff, 'x'})
	if err != nil || payload != `{"a":"2","bin":"\ufffdx"}` {
		t.Fatalf("with stream.allowLossyValues: payload %q, err %v", payload, err)
	}
}
