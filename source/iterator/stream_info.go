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

package iterator

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/gomodule/redigo/redis"
)

// streamID is a parsed stream entry ID (<ms>-<seq>).
type streamID struct {
	ms, seq uint64
}

func parseStreamID(s string) (streamID, error) {
	msPart, seqPart, ok := strings.Cut(s, "-")
	if !ok {
		return streamID{}, fmt.Errorf("stream ID %q is not <ms>-<seq>", s)
	}
	ms, err := strconv.ParseUint(msPart, 10, 64)
	if err != nil {
		return streamID{}, fmt.Errorf("stream ID %q: %w", s, err)
	}
	seq, err := strconv.ParseUint(seqPart, 10, 64)
	if err != nil {
		return streamID{}, fmt.Errorf("stream ID %q: %w", s, err)
	}
	return streamID{ms: ms, seq: seq}, nil
}

func (a streamID) less(b streamID) bool {
	return a.ms < b.ms || (a.ms == b.ms && a.seq < b.seq)
}

func (a streamID) String() string {
	return strconv.FormatUint(a.ms, 10) + "-" + strconv.FormatUint(a.seq, 10)
}

// streamInfo is the part of XINFO STREAM the continuity checks use. It is
// read in the same MULTI/EXEC as the XREAD it describes, so both see the
// same state of the stream.
type streamInfo struct {
	// exists is false when the key does not exist.
	exists bool
	// length is the number of entries in the stream (XLEN).
	length int64
	// lastGeneratedID is the greatest ID ever added to the stream.
	lastGeneratedID streamID
	// hasFirst is false when the stream is empty.
	hasFirst bool
	// firstID is the ID of the oldest entry still in the stream.
	firstID streamID
	// counters is false when the server does not report entries-added and
	// max-deleted-entry-id (Redis before 7.0).
	counters bool
	// entriesAdded counts every entry ever added to the stream, including
	// entries since trimmed or deleted.
	entriesAdded int64
	// maxDeletedID is the greatest ID removed by XDEL. Trimming (XTRIM,
	// XADD MAXLEN/MINID) does not update it (verified on redis 7.4.12).
	maxDeletedID streamID
	// hasPositionEntry is true when the entry at the iterator's position is
	// in the stream (XRANGE <pos> <pos> in the same transaction).
	hasPositionEntry bool
	// replID is the server's master_replid (INFO replication), read in the
	// same transaction; "" when the server does not report one. replID2 is
	// master_replid2: the replication ID this server's history continues
	// after it was promoted from a replica, or all zeros.
	replID, replID2 string
	// role is "master" or "slave" (INFO replication role).
	role string
}

const zeroReplID = "0000000000000000000000000000000000000000"

// parseReplication reads master_replid and master_replid2 from the reply of
// INFO replication.
func parseReplication(reply interface{}, info *streamInfo) error {
	if e, ok := reply.(redis.Error); ok {
		return fmt.Errorf("INFO replication: %w", e)
	}
	text, err := redis.String(reply, nil)
	if err != nil {
		return fmt.Errorf("INFO replication: %w", err)
	}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "role:"):
			info.role = strings.TrimPrefix(line, "role:")
		case strings.HasPrefix(line, "master_replid:"):
			info.replID = strings.TrimPrefix(line, "master_replid:")
		case strings.HasPrefix(line, "master_replid2:"):
			info.replID2 = strings.TrimPrefix(line, "master_replid2:")
		}
	}
	return nil
}

// parseStreamInfo parses the reply of XINFO STREAM <key> (RESP2: a flat list
// of field names and values).
func parseStreamInfo(reply interface{}) (streamInfo, error) {
	if e, ok := reply.(redis.Error); ok {
		if strings.Contains(strings.ToLower(e.Error()), "no such key") {
			return streamInfo{}, nil
		}
		return streamInfo{}, fmt.Errorf("XINFO STREAM: %w", e)
	}
	vals, err := redis.Values(reply, nil)
	if err != nil {
		return streamInfo{}, fmt.Errorf("XINFO STREAM: %w", err)
	}
	if len(vals)%2 != 0 {
		return streamInfo{}, fmt.Errorf("XINFO STREAM: odd number of elements (%d)", len(vals))
	}
	info := streamInfo{exists: true}
	var haveAdded, haveMaxDeleted bool
	for i := 0; i < len(vals); i += 2 {
		name, err := redis.String(vals[i], nil)
		if err != nil {
			return streamInfo{}, fmt.Errorf("XINFO STREAM field name: %w", err)
		}
		v := vals[i+1]
		switch name {
		case "length":
			info.length, err = redis.Int64(v, nil)
		case "last-generated-id":
			info.lastGeneratedID, err = parseIDReply(v)
		case "entries-added":
			info.entriesAdded, err = redis.Int64(v, nil)
			haveAdded = true
		case "max-deleted-entry-id":
			info.maxDeletedID, err = parseIDReply(v)
			haveMaxDeleted = true
		case "first-entry":
			if v == nil {
				continue
			}
			var entry []interface{}
			entry, err = redis.Values(v, nil)
			if err == nil && len(entry) > 0 {
				info.firstID, err = parseIDReply(entry[0])
				info.hasFirst = err == nil
			}
		}
		if err != nil {
			return streamInfo{}, fmt.Errorf("XINFO STREAM field %q: %w", name, err)
		}
	}
	info.counters = haveAdded && haveMaxDeleted
	return info, nil
}

func parseIDReply(v interface{}) (streamID, error) {
	s, err := redis.String(v, nil)
	if err != nil {
		return streamID{}, err
	}
	return parseStreamID(s)
}
