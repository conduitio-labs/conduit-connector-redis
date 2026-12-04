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
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/gomodule/redigo/redis"
	"gopkg.in/tomb.v2"
)

const (
	keyTypeNone   = "none"
	keyTypeStream = "stream"
	// roleReplica is the role INFO replication reports for a replica.
	roleReplica = "slave"
	// startID is the ID XREAD reads after when there is no position: every
	// entry ID is greater than it.
	startID = "0-0"
	// paramAllowGap is the source parameter that turns a gap into a warning.
	paramAllowGap = "stream.allowGap"
	// paramAllowReset is the source parameter that reads a missing or
	// replaced stream from its first entry instead of stopping.
	paramAllowReset = "stream.allowReset"
	// paramAllowFailover is the source parameter that continues after a
	// failover to a promoted replica, or when continuity across a replication
	// ID change cannot be verified.
	paramAllowFailover = "stream.allowFailover"
	fixStreamReset     = "check what happened to the stream; set stream.allowReset: true to read it from its first entry"
)

// StreamOptions are the stream source settings that decide what happens when
// the stream does not hold what the position says it should.
type StreamOptions struct {
	// AllowGap continues, with a warning, when entries after the position
	// were removed before they were read (REDIS_STREAM_GAP) or that cannot
	// be ruled out (REDIS_STREAM_GAP_UNVERIFIABLE). Off by default: the
	// source stops with the error.
	AllowGap bool
	// AllowReset reads the stream from its first entry, with a warning, when
	// the stream behind the position is gone (REDIS_STREAM_MISSING) or was
	// replaced (REDIS_STREAM_RESET). Off by default: the source stops with
	// the error.
	AllowReset bool
	// AllowLossyValues turns an entry whose fields cannot be represented in
	// the record's JSON payload (REDIS_ENTRY_UNREPRESENTABLE: a repeated
	// field name, or bytes that are not valid UTF-8) into a warning, and
	// produces the record anyway: the last value of a repeated field wins
	// and invalid bytes become U+FFFD. Off by default: the source stops with
	// the error.
	AllowLossyValues bool

	// AllowFailover continues, with a warning, when the server is a replica
	// promoted since the position was recorded (REDIS_STREAM_FAILOVER), or
	// when its replication ID changed and links to nothing the position
	// knows (a restart from an older snapshot, more than one failover), or it
	// does not report one (REDIS_STREAM_FAILOVER_UNVERIFIABLE). Entries the
	// previous server had not replicated are lost. Off by default.
	AllowFailover bool
}

type StreamIterator struct {
	key             string
	client          redis.Conn
	tomb            *tomb.Tomb
	lastID          string
	recordsPerCall  int
	pollingInterval time.Duration
	ticker          *time.Ticker
	caches          chan []opencdc.Record
	buffer          chan opencdc.Record
	opts            StreamOptions

	// replID is the master_replid the entries up to lastID were read under;
	// "" for a position from before v0.4.0, or before the first poll.
	replID string

	// added is the stream's entries-added counter as of the entry at lastID:
	// how many entries were ever added up to and including it. It is known
	// (addedKnown) once the iterator has read to the end of the stream, or
	// has read from the oldest entry with nothing deleted after it. It is
	// what tells a trim that removed only entries the source has read from
	// one that removed unread entries.
	added      int64
	addedKnown bool
}

// NewStreamIterator creates a new instance of redis stream iterator and starts polling redis stream for new changes
// using the last record id of last successful row read, in a separate go routine
func NewStreamIterator(ctx context.Context,
	client redis.Conn,
	key string,
	pollingInterval time.Duration,
	position opencdc.Position,
	opts StreamOptions,
) (*StreamIterator, error) {
	keyType, err := redis.String(client.Do("TYPE", key))
	if err != nil {
		return nil, fmt.Errorf("error fetching type of key(%s): %w", key, err)
	}
	if keyType != keyTypeNone && keyType != keyTypeStream {
		return nil, &codes.Error{
			Code:  codes.KeyWrongType,
			Param: "redis.key",
			Msg:   fmt.Sprintf("key %q is of type %s, expected a stream or no key", key, keyType),
			Fix:   "point redis.key at a stream or an unused key name",
		}
	}

	tmbWithCtx, _ := tomb.WithContext(ctx)
	ticker := time.NewTicker(pollingInterval)

	lastID, replID := splitPosition(string(position))
	if lastID == "" {
		// if position is empty, start from 0 record
		lastID = startID
	}
	if _, err := parseStreamID(lastID); err != nil {
		return nil, &codes.Error{
			Code: codes.PositionInvalid,
			Msg:  fmt.Sprintf("position %q is not a stream entry ID", lastID),
			Fix:  "the position was not written by the stream source; reset the pipeline's position to read the stream from its start",
			Err:  err,
		}
	}

	cdc := &StreamIterator{
		key:             key,
		client:          client,
		tomb:            tmbWithCtx,
		recordsPerCall:  1000, // move this to config?
		lastID:          lastID,
		replID:          replID,
		pollingInterval: pollingInterval,
		ticker:          ticker,
		opts:            opts,
		// keeping the buffer length as 1, so that we are not blocked by one cache
		// we have other batch of records ready once first batch is read
		caches: make(chan []opencdc.Record, 1),
		buffer: make(chan opencdc.Record, 1),
	}

	cdc.tomb.Go(cdc.startIterator(ctx))
	cdc.tomb.Go(cdc.flush)

	return cdc, nil
}

// Next blocks until the next record is in the buffer, the iterator fails (the
// tomb is dying) or ctx is cancelled.
func (i *StreamIterator) Next(ctx context.Context) (opencdc.Record, error) {
	select {
	case rec, ok := <-i.buffer:
		if !ok {
			// Invariant 6: a closed buffer is the end of the iterator, not a
			// record. Returning the zero Record with a nil error would emit
			// an empty Create (empty position) that, once acked, restarts the
			// source from 0-0.
			// guard: stream-next-closed-buffer tests=TestStreamIterator_ConnectionDropped
			return opencdc.Record{}, i.closedErr()
		}
		return rec, nil
	case <-i.tomb.Dying():
		return opencdc.Record{}, i.closedErr()
	case <-ctx.Done():
		return opencdc.Record{}, ctx.Err()
	}
}

// closedErr returns the error the iterator stopped with. It is never nil, so
// a caller can not mistake a stopped iterator for an empty read.
func (i *StreamIterator) closedErr() error {
	if err := i.tomb.Err(); err != nil && !errors.Is(err, tomb.ErrStillAlive) {
		return err
	}
	return errors.New("stream iterator stopped")
}

// Stop stops the go routines
//
// It waits for both goroutines to return before it closes the connection:
// redigo does not support Close concurrently with Do.
func (i *StreamIterator) Stop() error {
	i.ticker.Stop()
	i.tomb.Kill(errors.New("iterator stopped"))
	<-i.tomb.Dead()
	if err := i.client.Close(); err != nil {
		return fmt.Errorf("error closing the redis client: %w", err)
	}
	i.client = nil
	return nil
}

// startIterator is the go routine function used to poll the redis stream for new changes at regular intervals
func (i *StreamIterator) startIterator(ctx context.Context) func() error {
	return func() error {
		defer close(i.caches)
		for {
			select {
			case <-i.tomb.Dying():
				return i.tomb.Err()
			case <-i.ticker.C:
				records, err := i.poll(ctx)
				if err != nil {
					return err
				}
				if len(records) == 0 {
					continue
				}

				// ensure we don't fetch and keep a lot of records in memory
				// block till flush reads current array of records
				select {
				case i.caches <- records:
					i.lastID, _ = splitPosition(string(records[len(records)-1].Position))

				case <-i.tomb.Dying():
					return i.tomb.Err()
				}
			}
		}
	}
}

// poll reads the next entries after lastID together with the stream's
// metadata, checks that the server and the stream are the ones the position
// was read from, and returns the entries.
func (i *StreamIterator) poll(ctx context.Context) ([]opencdc.Record, error) {
	info, records, err := i.fetch(ctx)
	if err != nil {
		return nil, err
	}
	restart, err := i.verify(ctx, info)
	if err != nil {
		return nil, err
	}
	if restart {
		// stream.allowReset: the entries read in this poll came after a
		// position that means nothing in this stream; they are dropped and
		// the next poll reads from the start.
		return nil, nil
	}
	i.track(info, records)
	if i.replID != "" {
		// The position names the replication history the entry was read
		// under, so a restart can tell a failover from a restart.
		for n := range records {
			records[n].Position = opencdc.Position(string(records[n].Position) + positionSep + i.replID)
		}
	}
	return records, nil
}

// fetch reads the next entries after lastID together with the stream's
// metadata, in one MULTI/EXEC so both describe the same state.
func (i *StreamIterator) fetch(ctx context.Context) (streamInfo, []opencdc.Record, error) {
	if err := i.client.Send("MULTI"); err != nil {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
	}
	if err := i.client.Send("XINFO", "STREAM", i.key); err != nil {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
	}
	if err := i.client.Send("XREAD", "COUNT", i.recordsPerCall, "STREAMS", i.key, i.lastID); err != nil {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
	}
	// Is the entry at the position still there? (Empty for 0-0.)
	if err := i.client.Send("XRANGE", i.key, i.lastID, i.lastID, "COUNT", 1); err != nil {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
	}
	// Which replication history is this server in? (See checkFailover.)
	if err := i.client.Send("INFO", "replication"); err != nil {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
	}
	replies, err := redis.Values(i.client.Do("EXEC"))
	if err != nil {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
	}
	if len(replies) != 4 {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: EXEC returned %d replies, want 4", len(replies))
	}
	info, err := parseStreamInfo(replies[0])
	if err != nil {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
	}
	if err := parseReplication(replies[3], &info); err != nil {
		return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
	}
	if info.exists {
		posEntry, err := redis.Values(replies[2], nil)
		if err != nil {
			return streamInfo{}, nil, fmt.Errorf("error reading data from stream: XRANGE: %w", err)
		}
		info.hasPositionEntry = len(posEntry) > 0
	}
	var records []opencdc.Record
	if replies[1] != nil {
		resp, err := redis.Values(replies[1], nil)
		if err != nil {
			return streamInfo{}, nil, fmt.Errorf("error reading data from stream: %w", err)
		}
		records, err = toRecords(resp, i.lossyValueHandler(ctx))
		if err != nil {
			return streamInfo{}, nil, fmt.Errorf("error converting stream data to records: %w", err)
		}
	}
	return info, records, nil
}

// verify runs the failover and continuity checks. Each refusal is waived only
// by the opt-in that names its code. It reports restart when stream.allowReset
// told the iterator to read the stream from its first entry.
func (i *StreamIterator) verify(ctx context.Context, info streamInfo) (restart bool, err error) {
	if err := i.checkFailover(info); err != nil {
		code := codes.Of(err)
		if (code != codes.StreamFailover && code != codes.StreamFailoverUnverifiable) || !i.opts.AllowFailover {
			return false, err
		}
		sdk.Logger(ctx).Warn().
			Str("code", code).
			Str("key", i.key).
			Str("position", i.lastID).
			Msg("stream.allowFailover is set, continuing; entries the old primary had not replicated are lost: " + err.Error())
		i.replID, i.addedKnown = info.replID, false
	}
	err = i.checkContinuity(info)
	if err == nil {
		return false, nil
	}
	switch code := codes.Of(err); {
	case (code == codes.StreamMissing || code == codes.StreamReset) && i.opts.AllowReset:
		sdk.Logger(ctx).Warn().
			Str("code", code).
			Str("key", i.key).
			Str("position", i.lastID).
			Msg("stream.allowReset is set, reading the stream from its first entry; unread entries of the old stream are lost: " + err.Error())
		i.lastID, i.addedKnown = startID, false
		if info.replID != "" {
			i.replID = info.replID
		}
		return true, nil
	case (code == codes.StreamGap || code == codes.StreamGapUnverifiable) && i.opts.AllowGap:
		sdk.Logger(ctx).Warn().
			Str("code", code).
			Str("key", i.key).
			Str("position", i.lastID).
			Msg("stream.allowGap is set, continuing past entries that may never be delivered: " + err.Error())
		i.addedKnown = false
		return false, nil
	default:
		return false, err
	}
}

// positionSep separates the entry ID from the replication ID in a record
// position: "<ms>-<seq>@<master_replid>". A position without it (written
// before v0.4.0) is still accepted; it cannot be checked for a failover.
const positionSep = "@"

// splitPosition splits a record position into the stream entry ID and the
// replication ID ("" for a position without one).
func splitPosition(p string) (id, replID string) {
	id, replID, _ = strings.Cut(p, positionSep)
	return id, replID
}

// checkFailover returns an error when the replication history behind the
// server changed in a way that means a failover since the position was
// recorded.
//
// A promoted replica starts a new replication history (master_replid) and
// keeps the old one as master_replid2. An old primary that is demoted and
// resynchronizes from the new primary takes the new master_replid and keeps
// no link to the old one, but reports role:slave. Either way, entries written
// to the old primary that had not reached the replica are gone, and the
// stream data cannot show it (the replica's stream is a consistent prefix of
// the primary's). The replication ID can.
//
// A restart of a standalone server also changes master_replid and leaves
// master_replid2 empty and the role "master". That looks like nothing, and it
// is what a crash restart from an older RDB looks like, which loses entries
// the stream cannot show. So does a second failover, which breaks the
// master_replid2 link. Any replication ID change the position cannot be linked
// to is REDIS_STREAM_FAILOVER_UNVERIFIABLE; only stream.allowFailover waives
// it.
func (i *StreamIterator) checkFailover(info streamInfo) error {
	// Invariant 3: entries written to the old primary and not yet replicated
	// are never delivered; continuing past the failover would skip them.
	// guard: stream-failover tests=TestStreamFailover_
	if info.replID == "" {
		if i.lastID == startID {
			return nil // nothing read yet: nothing to lose
		}
		return &codes.Error{
			Code:  codes.StreamFailoverUnverifiable,
			Param: paramAllowFailover,
			Msg: fmt.Sprintf("stream %q: the server does not report a replication ID (INFO replication master_replid), "+
				"so the source cannot tell whether it failed over to a replica that was behind", i.key),
			Fix: "use a server that reports master_replid, or set stream.allowFailover: true to accept undetected failovers",
		}
	}
	switch {
	case i.replID == "":
		// A position from before v0.4.0, or the first poll: adopt the
		// server's history. This one resume cannot be checked.
		i.replID = info.replID
	case info.replID == i.replID:
	case (info.replID2 == i.replID && info.replID2 != zeroReplID) || info.role == roleReplica:
		return &codes.Error{
			Code:  codes.StreamFailover,
			Param: paramAllowFailover,
			Msg: fmt.Sprintf("stream %q: the server was promoted from a replica since position %s was recorded "+
				"(replication ID %s continues %s). Entries written to the old primary that had not reached "+
				"the replica are gone, and the stream cannot show which", i.key, i.lastID, info.replID, i.replID),
			Fix: "compare the stream with the old primary's and replay what is missing; " +
				"set stream.allowFailover: true to continue on the promoted server",
		}
	default:
		// Invariant 3: a new replication ID that continues nothing the
		// position knows. The server restarted from an RDB (possibly an older
		// one than the position), or failed over more than once since the
		// position was recorded (the link through master_replid2 only reaches
		// back one promotion). In both, entries written after the position's
		// replication history had its last sync may be gone, and neither the
		// stream nor the counters can show it. A source that cannot prove
		// continuity stops.
		// guard: stream-failover-unlinked tests=TestStreamFailover_(UnlinkedReplicationID|CrashRestartOlderRDB|DoubleFailover)
		return &codes.Error{
			Code:  codes.StreamFailoverUnverifiable,
			Param: paramAllowFailover,
			Msg: fmt.Sprintf("stream %q: the server's replication ID is %s, not the %s that position %s was read under, "+
				"and nothing links them (master_replid2 is %s, role %s). The server restarted from a snapshot or "+
				"failed over more than once since then; entries written after the last time the old history "+
				"reached this server may be gone, and the stream cannot show which",
				i.key, info.replID, i.replID, i.lastID, info.replID2, info.role),
			Fix: "compare the stream with the previous server's data and replay what is missing; " +
				"set stream.allowFailover: true to continue on this server and accept entries that may be lost",
		}
	}
	return nil
}

// checkContinuity returns an error when entries after lastID were removed
// from the stream before the source read them, or when that cannot be ruled
// out.
//
// Trimming removes the oldest entries first and does not update
// max-deleted-entry-id; XDEL removes any entry and does. So:
//   - an XDEL of an unread entry shows as max-deleted-entry-id > lastID;
//   - while the entry at lastID (or an older one) is still in the stream,
//     nothing after it can have been trimmed;
//   - once it is gone, the entries added after lastID (entries-added minus
//     the count as of lastID) must all still be there, which needs that
//     count; without it the gap cannot be ruled out.
func (i *StreamIterator) checkContinuity(info streamInfo) error {
	if i.lastID == startID {
		// Nothing read yet: the source starts at the oldest entry that
		// exists, and waits while the key does not exist.
		return nil
	}
	pos, err := parseStreamID(i.lastID)
	if err != nil {
		return fmt.Errorf("error parsing position: %w", err)
	}
	if err := i.checkSameStream(pos, info); err != nil {
		return err
	}
	if !info.counters {
		// guard: stream-gap-needs-counters tests=TestCheckContinuity_NoCounters
		return &codes.Error{
			Code:  codes.StreamGapUnverifiable,
			Param: paramAllowGap,
			Msg: fmt.Sprintf("stream %q: the server does not report entries-added and max-deleted-entry-id "+
				"(Redis before 7.0), so the source cannot detect entries removed after position %s before they were read", i.key, pos),
			Fix: "upgrade to Redis 7.0 or later, or set stream.allowGap: true to accept undetected gaps",
		}
	}
	// Invariant 3: an entry removed before the source read it was never
	// delivered; continuing past it would skip it without a trace.
	// guard: stream-gap-xdel tests=TestStreamGap_XDELUnreadEntry
	if pos.less(info.maxDeletedID) {
		return &codes.Error{
			Code:  codes.StreamGap,
			Param: paramAllowGap,
			Msg: fmt.Sprintf("stream %q: entries after position %s were deleted (XDEL) before the source read them; "+
				"the greatest deleted ID is %s", i.key, pos, info.maxDeletedID),
			Fix: "find out what deleted the entries and replay them if needed; set stream.allowGap: true to skip them and continue",
		}
	}
	if info.hasFirst && !pos.less(info.firstID) {
		// The entry at the position, or an older one, is still there: no
		// entry after the position has been trimmed.
		return nil
	}
	if !pos.less(info.lastGeneratedID) {
		// No entry was ever added after the position, so none can have
		// been removed (for example the stream was trimmed to empty after
		// the source had read all of it).
		return nil
	}
	// guard: stream-gap-unverifiable tests=TestStreamGap_TrimmedWhileStopped
	if !i.addedKnown {
		return &codes.Error{
			Code:  codes.StreamGapUnverifiable,
			Param: paramAllowGap,
			Msg: fmt.Sprintf("stream %q: the entry at position %s was trimmed and the source cannot tell whether "+
				"entries it had not read were trimmed with it, or whether the stream was deleted and recreated and trimmed since "+
				"(it has not read to the end of the stream since it started)", i.key, pos),
			Fix: "check the producer's MAXLEN/MINID against how far the source is behind; " +
				"set stream.allowGap: true to continue from the oldest entry still in the stream",
		}
	}
	// guard: stream-gap-trim tests=TestStreamGap_TrimmedWhileRunning
	if unread := info.entriesAdded - i.added; unread > info.length {
		return &codes.Error{
			Code:  codes.StreamGap,
			Param: paramAllowGap,
			Msg: fmt.Sprintf("stream %q: %d entries were added after position %s and only %d are still in the stream: "+
				"%d were trimmed (MAXLEN/MINID) before the source read them", i.key, unread, pos, info.length, unread-info.length),
			Fix: "raise the stream's MAXLEN/MINID or speed up the pipeline; set stream.allowGap: true to skip the trimmed entries and continue",
		}
	}
	return nil
}

// checkSameStream returns an error when the stream behind the position is
// gone or is not the stream the position was read from.
func (i *StreamIterator) checkSameStream(pos streamID, info streamInfo) error {
	// Invariant 3: the source has read up to pos from this key; if the key
	// is gone, so are the entries it had not read.
	// guard: stream-missing tests=TestStreamReset_(DeletedWhileRunning|Evicted|RestartWithoutPersistence)
	if !info.exists {
		return &codes.Error{
			Code:  codes.StreamMissing,
			Param: paramAllowReset,
			Msg: fmt.Sprintf("stream %q does not exist, but the source has read it up to %s: it was deleted, evicted "+
				"(maxmemory-policy allkeys-*), or lost in a restart without persistence or a failover, "+
				"and entries the source had not read are gone", i.key, pos),
			Fix: "find out what removed the stream and replay what was lost; set stream.allowReset: true " +
				"to wait for the stream and read it from its first entry",
		}
	}
	// Stream IDs only grow. A stream whose greatest ID ever is before the
	// position is an older or a new stream; entries added to it with IDs up
	// to the position would be skipped.
	// guard: stream-rewound tests=TestStreamReset_Rewound
	if info.lastGeneratedID.less(pos) {
		return &codes.Error{
			Code:  codes.StreamReset,
			Param: paramAllowReset,
			Msg: fmt.Sprintf("stream %q: its last generated ID %s is before the position %s: the stream was recreated, "+
				"restored from an older snapshot, or the server failed over to a replica that is behind", i.key, info.lastGeneratedID, pos),
			Fix: fixStreamReset,
		}
	}
	// guard: stream-counter-reset tests=TestCheckSameStream
	if info.counters && i.addedKnown && info.entriesAdded < i.added {
		return &codes.Error{
			Code:  codes.StreamReset,
			Param: paramAllowReset,
			Msg: fmt.Sprintf("stream %q: entries-added went down from %d to %d since the source read %s: "+
				"the stream was recreated or restored", i.key, i.added, info.entriesAdded, pos),
			Fix: fixStreamReset,
		}
	}
	// The position is before every entry in the stream, so every entry in it
	// was added after the position: there cannot be more of them than the
	// stream gained since the source read the position. A stream recreated
	// with IDs above the position fails this (the IDs alone cannot tell it
	// from the original: `DEL`, then new entries with larger IDs).
	// guard: stream-recreated-above tests=TestStreamReset_RecreatedAbovePosition
	if info.counters && info.hasFirst && pos.less(info.firstID) {
		neverRemoved := info.entriesAdded == info.length && info.maxDeletedID == (streamID{})
		if neverRemoved || (i.addedKnown && info.length > info.entriesAdded-i.added) {
			return &codes.Error{
				Code:  codes.StreamReset,
				Param: paramAllowReset,
				Msg: fmt.Sprintf("stream %q: its oldest entry is %s, after the position %s, and it holds %d entries "+
					"(entries-added %d): the stream the source read %s from was deleted and recreated, so entries "+
					"the source had not read are gone", i.key, info.firstID, pos, info.length, info.entriesAdded, pos),
				Fix: fixStreamReset,
			}
		}
	}
	// Older entries are there but the position's own entry is not, and it
	// was not deleted with XDEL: the stream was replaced.
	// guard: stream-position-entry-replaced tests=TestStreamReset_RecreatedWhileRunning
	if info.counters && info.hasFirst && !pos.less(info.firstID) && !info.hasPositionEntry && info.maxDeletedID.less(pos) {
		return &codes.Error{
			Code:  codes.StreamReset,
			Param: paramAllowReset,
			Msg: fmt.Sprintf("stream %q: the entry at the position %s is gone although older entries are still there "+
				"and it was not deleted with XDEL: the stream was recreated or restored", i.key, pos),
			Fix: fixStreamReset,
		}
	}
	return nil
}

// track updates the entries-added count as of the last entry read.
func (i *StreamIterator) track(info streamInfo, records []opencdc.Record) {
	if !info.counters {
		i.addedKnown = false
		return
	}
	k := int64(len(records))
	switch {
	case len(records) < i.recordsPerCall:
		// The read reached the end of the stream as of the snapshot: every
		// entry ever added is at or before the last one read.
		i.added, i.addedKnown = info.entriesAdded, true
	case info.hasFirst && string(records[0].Position) == info.firstID.String() && info.maxDeletedID.less(info.firstID):
		// The batch starts at the oldest entry and nothing after it was
		// deleted: every removed entry was older than the batch.
		i.added, i.addedKnown = info.entriesAdded-info.length+k, true
	case i.addedKnown:
		i.added += k
	}
}

// flush is the go routine, responsible for getting the array of records in caches channel
// and pushing them into read buffer to be returned by Next function
func (i *StreamIterator) flush() error {
	defer close(i.buffer)
	for {
		select {
		case <-i.tomb.Dying():
			return i.tomb.Err()
		case cache := <-i.caches:
			for _, record := range cache {
				select {
				case <-i.tomb.Dying():
					return i.tomb.Err()
				case i.buffer <- record:
				}
			}
		}
	}
}

// lossyValueHandler returns what toRecords calls for an entry it cannot
// represent faithfully: without stream.allowLossyValues it returns the error,
// which stops the source; with it, it logs the error as a warning and lets
// the record be produced.
func (i *StreamIterator) lossyValueHandler(ctx context.Context) func(error) error {
	return func(err error) error {
		if !i.opts.AllowLossyValues {
			return err
		}
		sdk.Logger(ctx).Warn().
			Str("code", codes.Of(err)).
			Str("key", i.key).
			Msg("stream.allowLossyValues is set, producing a record that differs from the stream entry: " + err.Error())
		return nil
	}
}

// toRecords parses the XREAD command's response and returns a slice of
// opencdc.Record. onLossy is called for an entry that cannot be represented
// without changing it; if it returns an error, toRecords returns it.
func toRecords(resp []interface{}, onLossy func(error) error) ([]opencdc.Record, error) {
	records := make([]opencdc.Record, 0)
	for _, iKey := range resp {
		key, idList, err := parseKeyData(iKey)
		if err != nil {
			return nil, err
		}

		metadata := opencdc.Metadata{
			"key": string(key),
		}

		for _, iID := range idList {
			position, fieldList, err := parsePositionData(iID)
			if err != nil {
				return nil, err
			}
			rMap, err := arrInterfaceToMap(fieldList)
			if err != nil {
				return records, fmt.Errorf("error converting the []interface{} to map: %w", err)
			}
			// Invariant 6: the payload holds the entry's fields and values
			// unchanged, or the source stops.
			// guard: source-entry-representable tests=TestSourceValues_
			if err := checkRepresentable(string(key), string(position), fieldList); err != nil {
				if err := onLossy(err); err != nil {
					return nil, err
				}
			}
			payload, err := json.Marshal(rMap)
			if err != nil {
				return records, fmt.Errorf("error marshaling the map: %w", err)
			}

			metadata.SetCreatedAt(getTimeFromPosition(string(position)))

			records = append(records, sdk.Util.Source.NewRecordCreate(
				position,
				metadata,
				opencdc.RawData(key),
				opencdc.RawData(payload),
			))
		}
	}
	return records, nil
}

// parseKeyData parses the data for each key received in the XREAD response
func parseKeyData(d interface{}) ([]byte, []interface{}, error) {
	keyInfo, ok := d.([]interface{})
	if !ok {
		return nil, nil, fmt.Errorf("iKey: invalid data type encountered, expected:%T, got:%T", keyInfo, d)
	}
	key, ok := keyInfo[0].([]byte)
	if !ok {
		return nil, nil, fmt.Errorf("keyInfo[0]: invalid data type encountered, expected:%T, got:%T", key, keyInfo[0])
	}
	idList, ok := keyInfo[1].([]interface{})
	if !ok {
		return nil, nil, fmt.Errorf("keyInfo[0]:invalid data type encountered, expected:%T, got:%T", idList, keyInfo[1])
	}
	return key, idList, nil
}

// parsePositionData parses the id array (multiple messages) of a key
func parsePositionData(i interface{}) ([]byte, []interface{}, error) {
	idInfo, ok := i.([]interface{})
	if !ok {
		return nil, nil, fmt.Errorf("iID:invalid data type encountered, expected:%T, got:%T", idInfo, i)
	}
	position, ok := idInfo[0].([]byte)
	if !ok {
		return nil, nil, fmt.Errorf("idInfo[0]:error invalid id type received %T expected: %T", idInfo[0], position)
	}
	fieldList, ok := idInfo[1].([]interface{})
	if !ok {
		return nil, nil, fmt.Errorf("idInfo[1]:invalid data type encountered, expected:%T, got:%T", idInfo[1], fieldList)
	}
	return position, fieldList, nil
}

// getTimeFromPosition parses the id of a stream message to retrieve the creation time, if available,
// otherwise return current time.
// Message pushed to stream with auto generated id have the following format for id: <current_time_ms-int>
func getTimeFromPosition(pos string) time.Time {
	posParts := strings.Split(pos, "-")
	ts, err := strconv.ParseInt(posParts[0], 10, 64)
	if err != nil || ts == 0 {
		// ignore the error, in case of custom id, we will use time.Now()
		ts = time.Now().UnixMilli()
	}
	return time.UnixMilli(ts)
}

// checkRepresentable returns an error when the entry's fields cannot be put
// in a JSON object unchanged: a field name that appears twice would keep
// only its last value, and bytes that are not valid UTF-8 would become
// U+FFFD. fields is the entry's field/value list, already checked to hold
// bulk strings.
func checkRepresentable(key, id string, fields []interface{}) error {
	seen := make(map[string]bool, len(fields)/2)
	for j := 0; j < len(fields); j += 2 {
		name, _ := fields[j].([]byte)
		value, _ := fields[j+1].([]byte)
		var problem string
		switch {
		case seen[string(name)]:
			problem = fmt.Sprintf("field %q appears more than once", name)
		case !utf8.Valid(name):
			problem = fmt.Sprintf("field name %q is not valid UTF-8", name)
		case !utf8.Valid(value):
			problem = fmt.Sprintf("the value of field %q is not valid UTF-8", name)
		}
		if problem != "" {
			return &codes.Error{
				Code:  codes.EntryUnrepresentable,
				Param: "stream.allowLossyValues",
				Msg:   fmt.Sprintf("stream %q, entry %s: %s, which the record's JSON payload cannot hold unchanged", key, id, problem),
				Fix: "fix the producer (unique field names, UTF-8 text; encode binary data, for example as base64), " +
					"or set stream.allowLossyValues: true to keep the last value of a repeated field and replace invalid bytes with U+FFFD",
			}
		}
		seen[string(name)] = true
	}
	return nil
}

// arrInterfaceToMap converts the stream key-val response to map[string]string
func arrInterfaceToMap(values []interface{}) (map[string]string, error) {
	if len(values)%2 != 0 {
		return nil, fmt.Errorf("arrInterfaceToMap expects even number of values result, got %d", len(values))
	}

	m := make(map[string]string, len(values)/2)
	for i := 0; i < len(values); i += 2 {
		key, ok := values[i].([]byte)
		if !ok {
			return nil, fmt.Errorf("arrInterfaceToMap key[%d] not a bulk string value, got %T", i, values[i])
		}

		value, ok := values[i+1].([]byte)
		if !ok {
			return nil, fmt.Errorf("arrInterfaceToMap value[%d] not a bulk string value, got %T", i+1, values[i+1])
		}

		m[string(key)] = string(value)
	}
	return m, nil
}
