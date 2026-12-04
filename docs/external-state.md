# External-state failures

What can happen to Redis while Conduit is not looking, what the connector did
about it in v0.x on SDK v0.12, and which change makes it fail closed. Audited on
2026-12-03 against redis 7.4.12 (`redis:7`): the connector was driven through
the SDK against real servers, one with persistence off, a primary/replica pair
promoted with `REPLICAOF NO ONE`, and one with `maxmemory 4mb` and
`allkeys-random`. Each case has a test against a real Redis server in the
linked change.

| Case | Before | Now | Test |
|---|---|---|---|
| Stream trimmed (`XTRIM`, `MAXLEN`, `MINID`) past the position while stopped | silent skip (resumed at `3-0` after `MAXLEN 2`, read `9-0 10-0`) | `REDIS_STREAM_GAP_UNVERIFIABLE`; opt-in `stream.allowGap` (#203) | `TestStreamGap_TrimmedWhileStopped` |
| Trimmed while running, producer outruns the source | silent skip (read `1..3`, then `16..20`) | `REDIS_STREAM_GAP` with the count (#203) | `TestStreamGap_TrimmedWhileRunning` |
| Position points at a trimmed entry, nothing unread trimmed | resumes correctly | unchanged (#203) | `TestStreamGap_TrimmedReadEntries*` |
| Unread entry deleted with `XDEL` | silent skip | `REDIS_STREAM_GAP` (#203) | `TestStreamGap_XDELUnreadEntry` |
| Stream key deleted (`DEL`) while running | waits without error | `REDIS_STREAM_MISSING`; opt-in `stream.allowReset` (#204) | `TestStreamReset_DeletedWhileRunning` |
| Deleted and recreated | IDs up to the old position skipped | `REDIS_STREAM_RESET` (#204) | `TestStreamReset_RecreatedWhileRunning` |
| Deleted and recreated with IDs above the position, while running or stopped | entries added before the `DEL` lost, new entries read silently | `REDIS_STREAM_RESET`, from the stream counters; `stream.allowGap` does not waive it (#204) | `TestStreamReset_RecreatedAbovePositionWhileRunning`, `...WhileStopped` |
| Restart without persistence | Open succeeds, waits forever, unread entries gone | `REDIS_STREAM_MISSING` (#204) | `TestStreamReset_RestartWithoutPersistence` |
| Failover to a replica that is behind, new writes below the position | entries written on the new primary below the position skipped | `REDIS_STREAM_RESET` (#204) | `TestStreamReset_Rewound` |
| Failover with entries the old primary had not replicated (the replica holds a prefix) | silent: the replica's stream looks like the primary's up to the position (real primary and replica, resume at `5-0`, `6-0` and `7-0` lost, read `100-0` with no error) | `REDIS_STREAM_FAILOVER` from the replication ID in the position; opt-in `stream.allowFailover`. Positions from before v0.4.0 resume unchecked once (#204) | `TestStreamFailover_StoppedSource`, `TestStreamFailover_WhileRunning`, `TestStreamFailover_LegacyPositionResumes` |
| Standalone server crash (`SIGKILL`) and restart from an RDB older than the position (new `master_replid`, `master_replid2` empty, role master) | silent: read `1..5`, `SAVE`, `XADD 6-0 7-0`, kill, restart, `XADD 100-0`, resume at `5-0`: `100-0` read with no error, `6-0` and `7-0` lost | `REDIS_STREAM_FAILOVER_UNVERIFIABLE`; the only way through is the opt-in `stream.allowFailover`. Every standalone restart that changes `master_replid` stops the source (#204) | `TestStreamFailover_CrashRestartOlderRDB` |
| Two failovers while the source is stopped (promote, resync the old primary from the new one, promote it back: neither `master_replid` nor `master_replid2` is the position's) | silent: `6-0` and `7-0` lost, `100-0` read with no error | `REDIS_STREAM_FAILOVER_UNVERIFIABLE`; opt-in `stream.allowFailover` (#204) | `TestStreamFailover_DoubleFailover` |
| Any replication ID with no link to the position's | continued | `REDIS_STREAM_FAILOVER_UNVERIFIABLE`; `stream.allowGap` and `stream.allowReset` do not waive it (#204) | `TestStreamFailover_UnlinkedReplicationID` |
| Restore from an older snapshot | same as failover | `REDIS_STREAM_RESET` (#204) | `TestStreamReset_Rewound` |
| Stream key evicted (`allkeys-*`) | waits without error | `REDIS_STREAM_MISSING` (#204) | `TestStreamReset_Evicted` |
| Consumer group deleted | not applicable: the source uses `XREAD` with a Conduit-held position, no consumer group, no `XACK` | — | — |
| Pub/sub source: anything published while it is stopped, restarting or reconnecting; its in-memory queue on a crash; disconnect for a slow subscriber (`client-output-buffer-limit pubsub`) | lost silently; `pubsub` is the default mode | refuses to start without `pubsub.allowMessageLoss: true`, `REDIS_PUBSUB_LOSS_NOT_ACCEPTED` (#202) | `TestPubSub_Source_RequiresOptIn` |
| Pub/sub destination, no subscriber | `Write` reports success, `PUBLISH` reached 0 receivers | same opt-in (#202) | `TestPubSub_Destination_RequiresOptIn` |
| Destination: numbers, booleans, objects, arrays, null, duplicate fields, invalid UTF-8 | rewritten silently (`1.2345678901234567e+19`, `1e+07`, `1`, `map[a:1]`, empty string, last wins, U+FFFD); delete records panicked | written exactly, or `REDIS_VALUE_UNSUPPORTED`; opt-in `stream.writeNestedAsJSON` for objects, arrays, null (#205) | `TestDestinationValues_*` |
| Source: repeated field names, non-UTF-8 field names or values | last wins, U+FFFD | `REDIS_ENTRY_UNREPRESENTABLE`; opt-in `stream.allowLossyValues` (#206) | `TestSourceValues_*` |
| Connection dropped (restart, network) | the source emitted zero-value records with a nil error (31 of 40 drops) after the stream iterator's closed buffer won the `select` against `Dying()`; acked, the empty position restarts the source at `0-0` | `Next` returns only an error; the source stops and resumes from the acked position (#201) | `TestStreamIterator_ConnectionDropped` |
| Wrong key type at `redis.key` | error at Open | `REDIS_KEY_WRONG_TYPE` (#201) | `TestValidateKey` |

Facts about Redis these rely on, checked on redis 7.4.12 with `redis-cli`:

- Trimming does not update `max-deleted-entry-id` (stays `0-0` after `XTRIM MAXLEN 1` and `XADD MAXLEN ~ 10`); `XDEL` does. `entries-added` counts every entry ever added.
- `XREAD` after an ID that no longer exists returns the entries after it.
- `XREAD` on a missing key returns nil; `XINFO STREAM` returns `ERR no such key`.
- `PUBLISH` with no subscriber returns 0.
- `XADD` keeps a field name given twice.
- Redis 6.2 `XINFO STREAM` reports neither `entries-added` nor `max-deleted-entry-id`.

The failover check fails closed: a replication ID change it cannot link to the position is an error, not a restart, because a crash restart from an older snapshot and a second failover look identical to a harmless restart in `INFO replication`. A position written before v0.4.0 has no replication ID, so the first resume from one cannot be checked (decision pending, see the PR). Sentinel was not run: the connector connects to one address and Sentinel automates the `REPLICAOF NO ONE` the tests run by hand.

Not covered: Sentinel and Cluster discovery (the connector connects to one
address), and entries Redis itself loses (an unreplicated failover, a restart
without AOF): the source cannot recover those. It reports that the server's history changed and stops; it does not know which entries were lost.
