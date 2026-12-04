// Copyright © 2022 Meroxa, Inc. & Gophers Lab Technologies Pvt. Ltd.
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

package iterator

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/gomodule/redigo/redis"
	"github.com/rafaeljusto/redigomock"
	"github.com/stretchr/testify/assert"
	"gopkg.in/tomb.v2"
)

func TestNewStreamIterator(t *testing.T) {
	tests := []struct {
		name           string
		pos            opencdc.Position
		fn             func(conn *redigomock.Conn)
		pollingPeriod  time.Duration
		err            error
		expectedLastID string
	}{
		{
			name:          "NewCDCIterator with lastModifiedTime=0",
			pos:           []byte(""),
			pollingPeriod: time.Second,
			fn: func(conn *redigomock.Conn) {
				conn.Command("TYPE", "dummy_key").Expect("none")
			},
			err:            nil,
			expectedLastID: "0-0",
		}, {
			name:          "NewCDCIterator with a position",
			pos:           []byte("1652107432000-3"),
			pollingPeriod: time.Second,
			fn: func(conn *redigomock.Conn) {
				conn.Command("TYPE", "dummy_key").Expect("none")
			},
			err:            nil,
			expectedLastID: "1652107432000-3",
		}, {
			name:          "position that is not a stream ID",
			pos:           []byte("dummy_id"),
			pollingPeriod: time.Second,
			fn: func(conn *redigomock.Conn) {
				conn.Command("TYPE", "dummy_key").Expect("none")
			},
			err: errors.New("[REDIS_POSITION_INVALID]"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := "dummy_key"
			client := redigomock.NewConn()
			tt.fn(client)
			res, err := NewStreamIterator(context.Background(), client, key, tt.pollingPeriod, tt.pos, StreamOptions{})
			if tt.err != nil {
				assert.ErrorContains(t, err, tt.err.Error())
			} else {
				assert.NotNil(t, res)
				assert.NotNil(t, res.caches)
				assert.NotNil(t, res.buffer)
				assert.NotNil(t, res.tomb)
				assert.NotNil(t, res.ticker)
				assert.Equal(t, tt.pollingPeriod, res.pollingInterval)
				assert.Equal(t, client, res.client)
				assert.Equal(t, tt.expectedLastID, res.lastID)
				assert.True(t, res.tomb.Alive())
				res.tomb.Kill(fmt.Errorf("stop"))
			}
		})
	}
}

func TestStreamIterator_Next(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	tmbWithCtx, _ := tomb.WithContext(ctx)
	cdc := &StreamIterator{
		buffer: make(chan opencdc.Record, 1),
		caches: make(chan []opencdc.Record, 1),
		tomb:   tmbWithCtx,
	}
	cdc.tomb.Go(cdc.flush)

	in := opencdc.Record{Position: []byte("some_position")}
	cdc.caches <- []opencdc.Record{in}
	out, err := cdc.Next(ctx)
	assert.NoError(t, err)
	assert.Equal(t, in, out)
	cancel()
	out, err = cdc.Next(ctx)
	assert.EqualError(t, err, ctx.Err().Error())
	assert.Empty(t, out)
}

func TestFlush(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	tmbWithCtx, _ := tomb.WithContext(ctx)
	cdc := &StreamIterator{
		buffer: make(chan opencdc.Record, 1),
		caches: make(chan []opencdc.Record, 1),
		tomb:   tmbWithCtx,
	}
	randomErr := errors.New("random error")
	cdc.tomb.Go(cdc.flush)

	in := opencdc.Record{Position: []byte("some_position")}
	cdc.caches <- []opencdc.Record{in}
	for {
		select {
		case <-cdc.tomb.Dying():
			assert.EqualError(t, cdc.tomb.Err(), randomErr.Error())
			cancel()
			return
		case out := <-cdc.buffer:
			assert.Equal(t, in, out)
			cdc.tomb.Kill(randomErr)
		}
	}
}

// expectPoll mocks one poll: MULTI, XINFO STREAM, XREAD (after 0-0), XRANGE and
// the EXEC reply, with xread as the XREAD reply and the key missing for
// XINFO.
const testReplID = "1111111111111111111111111111111111111111"

var testReplication = []byte("# Replication\r\nrole:master\r\nmaster_replid:" + testReplID + "\r\nmaster_replid2:0000000000000000000000000000000000000000\r\n")

func expectPoll(conn *redigomock.Conn, key string, xread interface{}) {
	conn.Command("MULTI").Expect("OK")
	conn.Command("XINFO", "STREAM", key).Expect("QUEUED")
	conn.Command("XREAD", "COUNT", 10, "STREAMS", key, "0-0").Expect("QUEUED")
	conn.Command("XRANGE", key, "0-0", "0-0", "COUNT", 1).Expect("QUEUED")
	conn.Command("INFO", "replication").Expect("QUEUED")
	conn.Command("EXEC").Expect([]interface{}{redis.Error("ERR no such key"), xread, []interface{}{}, testReplication})
}

func TestStartIterator(t *testing.T) {
	key := "dummy_key"
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn := redigomock.NewConn()
	tmbWithCtx, _ := tomb.WithContext(ctx)
	expectPoll(conn, key, []interface{}{[]interface{}{[]byte(key), []interface{}{[]interface{}{[]byte("1652107432000-0"), []interface{}{[]byte("key"), []byte("value")}}}}})
	cdc := &StreamIterator{key: key, caches: make(chan []opencdc.Record, 1), ticker: time.NewTicker(time.Millisecond), recordsPerCall: 10, lastID: "0-0", tomb: tmbWithCtx, client: conn}
	_ = cdc.startIterator(ctx)()
	select {
	case cache := <-cdc.caches:
		cancel()
		assert.Len(t, cache, 1)
		createdAt, err := cache[0].Metadata.GetCreatedAt()
		assert.NoError(t, err)
		assert.Equal(t, opencdc.Position("1652107432000-0@"+testReplID), cache[0].Position)
		assert.Equal(t, opencdc.OperationCreate, cache[0].Operation)
		assert.Equal(t, key, cache[0].Metadata["key"])
		assert.Equal(t, time.UnixMilli(1652107432000), createdAt)
		assert.Equal(t, cache[0].Key, opencdc.RawData(key))
		assert.Equal(t, cache[0].Payload, opencdc.Change{After: opencdc.RawData(`{"key":"value"}`)})
	case <-ctx.Done():
		t.Error("no data received in cache channel")
	}
}

func TestStartIterator_Err(t *testing.T) {
	key := "dummy_key"
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn := redigomock.NewConn()
	tmbWithCtx, _ := tomb.WithContext(ctx)
	expectPoll(conn, key, []interface{}{[]interface{}{[]byte(key), []interface{}{[]interface{}{[]byte("1652107432000-0"), []interface{}{[]byte("key")}}}}})
	cdc := &StreamIterator{key: key, caches: make(chan []opencdc.Record, 1), ticker: time.NewTicker(time.Millisecond), recordsPerCall: 10, lastID: "0-0", tomb: tmbWithCtx, client: conn}
	err := cdc.startIterator(ctx)()
	assert.EqualError(t, err, "error converting stream data to records: error converting the []interface{} to map: arrInterfaceToMap expects even number of values result, got 1")
}

func TestStreamIterator_Stop(t *testing.T) {
	tb := &tomb.Tomb{}
	tb.Go(func() error { <-tb.Dying(); return nil })
	cdc := StreamIterator{
		tomb:   tb,
		ticker: time.NewTicker(time.Second),
		client: redigomock.NewConn(),
	}
	err := cdc.Stop()
	assert.Nil(t, err)
	assert.Nil(t, cdc.client)
	assert.False(t, cdc.tomb.Alive())
}
