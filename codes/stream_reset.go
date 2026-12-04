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

package codes

const (
	// StreamMissing: the stream key does not exist although the source has
	// read entries from it. It was deleted, evicted (maxmemory-policy
	// allkeys-*), or lost in a restart without persistence or a failover;
	// entries the source had not read are gone.
	StreamMissing = "REDIS_STREAM_MISSING"
	// StreamReset: the stream is not the one the position was read from: it
	// was deleted and recreated, restored from an older snapshot, or the
	// server failed over to a replica that is behind. Its IDs no longer line
	// up with the position, so reading after the position would skip entries.
	StreamReset = "REDIS_STREAM_RESET"
	// StreamFailover: the server the source reads from is a replica that was
	// promoted since the position was recorded (its replication history
	// continues the recorded one). Entries the old primary had not replicated
	// to it before the failover are gone, and the stream data cannot show
	// which.
	StreamFailover = "REDIS_STREAM_FAILOVER"
	// StreamFailoverUnverifiable: the source cannot prove the server holds
	// everything the position was read from. Either the server's replication
	// ID changed and links to nothing the position records (a restart from an
	// RDB older than the position, or more than one failover since), or the
	// server does not report a replication ID. Entries written to the previous
	// server after its last sync may be gone, and the stream cannot show it.
	StreamFailoverUnverifiable = "REDIS_STREAM_FAILOVER_UNVERIFIABLE"
)
