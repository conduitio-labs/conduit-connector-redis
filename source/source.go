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

//go:generate mockery --name=Iterator --outpkg mocks

package source

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/conduitio-labs/conduit-connector-redis/config"
	"github.com/conduitio-labs/conduit-connector-redis/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// Config is the source configuration.
type Config struct {
	sdk.DefaultSourceMiddleware
	config.Config

	// PollingPeriod is the time between two reads of the stream (mode stream
	// only).
	PollingPeriod time.Duration `json:"pollingPeriod" default:"1s"`
	// StreamAllowGap continues past entries that were removed from the
	// stream (trimmed by MAXLEN/MINID or XTRIM, or deleted by XDEL) before
	// the source read them, with a warning, instead of stopping with
	// REDIS_STREAM_GAP or REDIS_STREAM_GAP_UNVERIFIABLE. Those entries are
	// never delivered. Mode stream only.
	StreamAllowGap bool `json:"stream.allowGap" default:"false"`
	// StreamAllowReset reads the stream from its first entry, with a
	// warning, when the stream behind the position is gone (deleted,
	// evicted, lost in a restart without persistence or a failover:
	// REDIS_STREAM_MISSING) or was replaced (recreated, restored, failed
	// over to a replica that is behind: REDIS_STREAM_RESET), instead of
	// stopping. Entries of the old stream the source had not read are lost.
	// Mode stream only.
	StreamAllowReset bool `json:"stream.allowReset" default:"false"`
	// StreamAllowLossyValues produces a record, with a warning, for a stream
	// entry whose fields cannot be held unchanged in the record's JSON
	// payload (a field name repeated in the entry, or bytes that are not
	// valid UTF-8), instead of stopping with REDIS_ENTRY_UNREPRESENTABLE. The
	// last value of a repeated field wins and invalid bytes become U+FFFD.
	// Mode stream only.
	StreamAllowLossyValues bool `json:"stream.allowLossyValues" default:"false"`
	// StreamAllowFailover makes the source continue, with a warning, when it
	// cannot prove the server holds everything the position was read from: the
	// server was promoted from a replica (REDIS_STREAM_FAILOVER), its replication
	// ID changed and links to nothing the source recorded, as after a restart from
	// an older snapshot or more than one failover
	// (REDIS_STREAM_FAILOVER_UNVERIFIABLE), or it does not report one, instead of
	// stopping. Entries written to the previous server that had not reached this
	// one are lost. Off by default. Mode stream only.
	StreamAllowFailover bool `json:"stream.allowFailover" default:"false"`
}

// Validate is called by the SDK after the configuration is decoded.
func (c *Config) Validate(ctx context.Context) error {
	var errs []error
	errs = append(errs, c.DefaultSourceMiddleware.Validate(ctx), c.Config.Validate())
	if c.PollingPeriod <= 0 {
		errs = append(errs, fmt.Errorf("%q must be positive, got %v", config.KeyPollingPeriod, c.PollingPeriod))
	}
	return errors.Join(errs...)
}

type Source struct {
	sdk.UnimplementedSource

	config Config

	// mu guards iterator. The SDK's read goroutine calls Read while Conduit
	// calls Teardown, and in SDK v0.18.1 Teardown does not wait for that
	// goroutine before it reaches this connector, so the two overlap.
	mu       sync.RWMutex
	iterator Iterator
}

// errNotOpen is returned by Read when the source was never opened or was torn
// down while the SDK's read goroutine was still running.
var errNotOpen = errors.New("source is not open or was torn down")

// Iterator produces the records of one source mode.
type Iterator interface {
	// Next blocks until the next record is available, the iterator fails or
	// ctx is cancelled.
	Next(ctx context.Context) (opencdc.Record, error)
	Stop() error
}

// NewSource returns an instance of sdk.Source
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{})
}

// Config returns the source configuration the SDK decodes into.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open prepare the plugin to start reading records from the given position
func (s *Source) Open(ctx context.Context, position opencdc.Position) error {
	redisClient, err := s.config.Dial(ctx)
	if err != nil {
		return err
	}

	var it Iterator
	switch s.config.Mode {
	case config.ModePubSub:
		it, err = iterator.NewPubSubIterator(ctx, redisClient, s.config.RedisKey)
		if err != nil {
			err = fmt.Errorf("couldn't create a pubsub iterator: %w", err)
		}
	case config.ModeStream:
		it, err = iterator.NewStreamIterator(ctx, redisClient, s.config.RedisKey, s.config.PollingPeriod, position,
			iterator.StreamOptions{
				AllowGap:         s.config.StreamAllowGap,
				AllowReset:       s.config.StreamAllowReset,
				AllowFailover:    s.config.StreamAllowFailover,
				AllowLossyValues: s.config.StreamAllowLossyValues,
			})
		if err != nil {
			err = fmt.Errorf("couldn't create a stream iterator: %w", err)
		}
	default:
		err = fmt.Errorf("invalid mode(%v) encountered", s.config.Mode)
	}
	if err != nil {
		// Teardown is called after a failed Open; it must not see a typed
		// nil iterator, and nothing else closes the connection.
		_ = redisClient.Close()
		return err
	}
	s.mu.Lock()
	s.iterator = it
	s.mu.Unlock()
	return nil
}

// current returns the open iterator, or nil after Teardown.
func (s *Source) current() Iterator {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.iterator
}

// Read blocks until the iterator has the next record, the iterator fails or
// ctx is cancelled. It does not return ErrBackoffRetry while waiting: the
// SDK's read loop (v0.18.1) never resets its backoff after a successful read,
// so a source that returns ErrBackoffRetry whenever its buffer is momentarily
// empty is slowed to one wake-up every 5s.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	it := s.current()
	if it == nil {
		return opencdc.Record{}, errNotOpen
	}
	// Next runs outside the lock: it blocks, and Teardown must be able to
	// take the lock and stop the iterator, which is what wakes Next up. A Next
	// that races with Stop returns the iterator's error, never a record.
	rec, err := it.Next(ctx)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("error fetching next record: %w", err)
	}
	return rec, nil
}

// Ack is called by the conduit server after the record has been successfully processed by all destination connectors
func (s *Source) Ack(ctx context.Context, position opencdc.Position) error {
	sdk.Logger(ctx).Debug().
		Str("position", string(position)).
		Str("mode", string(s.config.Mode)).
		Msg("position ack received")
	return nil
}

// Teardown is called by the conduit server to stop the source connector
// all the cleanup should be done in this function
func (s *Source) Teardown(_ context.Context) error {
	s.mu.Lock()
	it := s.iterator
	s.iterator = nil
	s.mu.Unlock()
	if it == nil {
		return nil
	}
	return it.Stop()
}
