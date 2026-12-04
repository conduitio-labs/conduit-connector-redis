# Changelog

## v0.4.0 (planned; next minor over v0.3.1)

This is the release plan and migration guide for the Redis certification
stack: #201, #202, #203, #204, #205, #206. They ship together as **one
release, v0.4.0**. The version is a minor bump over v0.3.1 because the
connector is pre-1.0 and every breaking change below is a fail-closed change:
a configuration or condition that used to lose or rewrite data now stops with
a coded error (`[REDIS_...] message (parameter "x"). Fix: ...`).

Release plan:

- Owner: DeVaris. Merge in order #201, #202, #203, #204, #205, #206 (each
  child already contains its parent).
- After the last merge: set `specification.version` in `connector.yaml` to
  `v0.4.0` (the connector release gate deletes a tag whose version does not
  match), then tag `v0.4.0`. The release notes are this section.
- Do not tag a partial stack. #202, #205 and #206 are fail-closed changes that
  assume the read-loop fix in #201.

### What changes for existing configurations

| Change | PR | Who is affected | What to do | Opt back in |
|---|---|---|---|---|
| Unknown parameters are rejected at Configure. The destination never declared `pollingPeriod`; a destination that sets it now fails. `pollingPeriod <= 0` and a negative `redis.database` are rejected (before: a panic, an Open failure). | #201 | Configs with extra keys | Remove the key | none |
| The source stops with an error when its connection drops. It no longer returns an empty record. | #201 | Everyone (bug fix) | Nothing; Conduit restarts the pipeline and the source resumes from the acked position | none |
| `mode: pubsub` (also the default when `mode` is unset) refuses to start: `REDIS_PUBSUB_LOSS_NOT_ACCEPTED`. Pub/sub is at-most-once. | #202 | Every pub/sub source and destination | Set `mode: stream` (the key becomes a stream key, not a channel name), or set `pubsub.allowMessageLoss: true`. Set `mode` explicitly either way. | `pubsub.allowMessageLoss: true` |
| Stream trimmed or entries deleted past the position: `REDIS_STREAM_GAP`, `REDIS_STREAM_GAP_UNVERIFIABLE`. Before: silent skip. | #203 | Streams with `MAXLEN`/`MINID` trimming or `XDEL` | Read faster than the trim, or raise `MAXLEN` | `stream.allowGap: true` |
| Stream deleted, recreated (also with IDs above the position), evicted, restored or failed over to a behind replica: `REDIS_STREAM_MISSING`, `REDIS_STREAM_RESET`. Before: silent skip or wait. | #204 | Redis without persistence, failover setups | Enable AOF, or fix the cause | `stream.allowReset: true` |
| Failover to a promoted replica: `REDIS_STREAM_FAILOVER`; a replication ID change that links to nothing the position records (crash restart of a standalone server from an older RDB, a second failover): `REDIS_STREAM_FAILOVER_UNVERIFIABLE`, so **a standalone server restart that changes `master_replid` stops the source until `stream.allowFailover` is set**. Record positions become `<ms>-<seq>@<master_replid>`; plain positions from v0.3.x still resume (checked from the next poll on). v0.3.x cannot read the new positions, so reset the position to downgrade. | #204 | Sentinel or managed failover setups | Replay what the old primary had not replicated | `stream.allowFailover: true` |
| Destination (stream mode) writes JSON numbers and booleans as their raw text. Booleans change from `1`/`0` to `true`/`false`; large and small numbers stop being rewritten (`1e+07`). | #205 | Destinations that wrote booleans or floats | Update readers of the stream | none (exact text is the new behavior) |
| Destination refuses values it cannot write exactly, with `REDIS_VALUE_UNSUPPORTED`: nested objects and arrays, null, duplicate field names, invalid UTF-8 or invalid `\u` escapes in names or values, and records without a payload (deletes). Before: rewritten silently, and deletes panicked. | #205 | Payloads with nested values, null, or delete records | Flatten the payload, or drop delete records upstream | `stream.writeNestedAsJSON: true` for objects, arrays and null only. Duplicates, invalid UTF-8/escapes and deletes have no opt-in. |
| Source refuses entries it cannot turn into JSON exactly (repeated field names, non-UTF-8 names or values): `REDIS_ENTRY_UNREPRESENTABLE`. Before: last wins, U+FFFD. | #206 | Streams written by other producers | Fix the producer | `stream.allowLossyValues: true` |

Notes:

- Pub/sub delete records (no payload) are refused with `REDIS_VALUE_UNSUPPORTED`
  in the pub/sub destination too (before: nil-pointer panic). There is no
  opt-in.
- Redis acknowledges `XADD` from memory. Without `appendonly yes` and
  `appendfsync always`, a Redis crash can lose entries the destination already
  acked. See `docs/external-state.md`.
