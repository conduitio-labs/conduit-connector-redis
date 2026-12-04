# Conduit Connector Redis

### General

The Redis connector is one of [Conduit](https://github.com/ConduitIO/conduit) custom plugins. It provides both, a source
and a destination Redis connectors.

### How to build it

Run `make`.

### Testing

The acceptance suite and the integration tests run against a real Redis
server (`redis:7`), not an in-memory fake. Start one with Docker and run the
tests:

```sh
make up     # redis:7 on localhost:6379 (test/docker-compose.yml)
make test   # REDIS_ADDR defaults to localhost:6379, REDIS_CONTAINER to the compose container
make down
```

Tests that need Redis fail when `REDIS_ADDR` is not set; the tests that
restart the server also need `REDIS_CONTAINER` (its Docker container). Set
`REDIS_SKIP_REAL=1` to skip them explicitly. Unit tests that only need a
protocol-level stand-in still use `miniredis`.

## Redis Source

The redis connector watches for new data being added in a *single* redis key supplied in `redis.key`. 
Currently, the connector supports two type of Redis Data structures(DS): `pubsub` & `stream`.
To decide which type of DS the redis key holds, the `mode` setting is used. 
The connector by default starts in `pubsub` mode and subscribes to the channel provided in `redis.key` settings using `SUBSCRIBE <redis.key>`
To start stream iterator pass `stream` as mode value.

**Q. Why can't we use `TYPE <key>` command to decide which iterator to start?**
A. There are 2 reasons for that:
- The pubsub channel names can conflict with existing keys of other DS types. 
For ex: there can be an existing key named `mystream` which holds stream DS and still the same name can be used as channel name
- `TYPE` command on channel name returns `none`


### Mode: pubsub

**Pub/sub mode is at-most-once: it loses messages, and the connector refuses to start in it unless
`pubsub.allowMessageLoss: true` is set** (error `REDIS_PUBSUB_LOSS_NOT_ACCEPTED`).
Redis delivers a pub/sub message only to the clients subscribed when it is
published. Messages published while the source is stopped, restarting,
reconnecting or disconnected by Redis for being slow
(`client-output-buffer-limit pubsub`) never reach it, messages it received but
had not handed to Conduit are lost if it crashes, and a message the destination
publishes while nobody is subscribed is dropped by Redis. Use `mode: stream`
for at-least-once delivery. `mode` defaults to `pubsub`, so set it explicitly.
This is a breaking change for existing pub/sub pipelines; the migration steps
and release plan (v0.4.0) are in [CHANGELOG.md](CHANGELOG.md).

In this mode the source subscribes to the channel provided in `redis.key` setting, during configuration, and starts listening for new messages published on the channel.
The listener will stop only when the pipeline is paused or any error is encountered.
**NOTE:** The connector doesn't support pattern based channel subscription, it only subscribes to a single channel using `SUBSCRIBE <key>`
Whenever a new message is received, a new sdk.Record is created with received message as `payload`. The resulting sdk.Record has the following format:
```json
{
  "operation": "create",
  "metadata": {
    "type": "message",
    "channel": "<channel>",
    "opencdc.createdAt": "<current_time in RFC3339 format>"
  },
  "position": "<channel>_<current_ns_timestamp>",
  "key": "<channel>",
  "payload": {
    "before": null,
    "after": "<message received from channel>"
  }
}
```
Where `position` value is an arbitrary position to satisfy the conduit server and same value is used in `key` to uniquely identify the messages

**Note:** The ([subscription messages](https://redis.io/docs/manual/pubsub/)) sent to the channel are not sent back to server, it is only logged as a trace level log.
Subscription messages are the messages confirming the successful subscription to the channel. 

### Mode: stream

While starting the iterator, the connector first checks the type of the key, the valid redis key is of type `none` (key doesn't exist) or `stream`,
Only then the iterator is initialized.
The stream iterator starts polling for new data every `pollingPeriod`. The new data slice is then inserted into a buffer that is checked on each Read request.
The resulting sdk.Record has the following format:
```json
{
  "metadata": {
    "key": "<key>",
    "opencdc.createdAt": "<time from message id>"
  },
  "position": "<stream_msg_id>",
  "key": "<key>",
  "payload": {
    "before": null,
    "after": "<JSON of key-val pair from stream>"
  }
}
```

#### Entries the payload cannot hold

The record's payload is a JSON object of the entry's fields and values. An
entry that a JSON object cannot hold unchanged stops the source with
`REDIS_ENTRY_UNREPRESENTABLE`: a field name that appears twice in the entry
(`XADD` keeps both), or a field name or value that is not valid UTF-8 (binary
data). Set `stream.allowLossyValues: true` to produce the record anyway, with a
warning: the last value of a repeated field wins and invalid bytes become
U+FFFD. Producers that store binary data should encode it (for example as
base64).

#### Entries removed before they were read

The source never skips stream entries silently. Each poll reads the stream's
metadata (`XINFO STREAM`) and the next entries (`XREAD`) in one `MULTI`/`EXEC`
and stops with a coded error when entries after the position were removed
before the source read them:

* `REDIS_STREAM_GAP`: an unread entry was deleted with `XDEL`, or the stream
  was trimmed (`XTRIM`, `XADD ... MAXLEN`/`MINID`) past entries the source had
  not read yet. The message says how many.
* `REDIS_STREAM_GAP_UNVERIFIABLE`: the entry at the position was trimmed and
  the source cannot tell whether unread entries went with it. This happens
  after a restart, until the source has read to the end of the stream once,
  and always on Redis before 7.0, which does not report `entries-added` and
  `max-deleted-entry-id`.

Trimming entries the source has already read is normal and does not stop it.
To skip removed entries and continue, set `stream.allowGap: true`: the source
logs the same code as a warning and continues from the oldest entry still in
the stream. The skipped entries are never delivered. A new pipeline (no
position) starts at the oldest entry that exists and is not checked against
entries removed before it started.

`REDIS_POSITION_INVALID`: the saved position is not a stream entry ID (for
example a position written in pubsub mode).

#### Stream deleted, evicted, recreated or rewound

The source also stops when the stream behind its position is gone or is not
the stream the position was read from. Entries it had not read are gone, and
reading after the old position in a new stream would skip that stream's
entries up to the position:

* `REDIS_STREAM_MISSING`: the key does not exist although the source has read
  from it: deleted (`DEL`), evicted (`maxmemory-policy allkeys-*`), or lost in a
  restart without persistence or a failover.
* `REDIS_STREAM_RESET`: the stream was replaced: its last generated ID is
  before the position, its `entries-added` counter went down, or the entry at
  the position is gone while older entries are still there and it was not
  deleted with `XDEL`, or the stream's oldest entry is after the position but
  the stream holds more entries than it gained since the source read the
  position (or nothing was ever removed from it): it was deleted and recreated
  with IDs above the position. This is what a recreated stream, a restore from
  an older snapshot, or a failover to a replica that had not received the last
  entries look like. `stream.allowGap` does not waive it.

To continue anyway, set `stream.allowReset: true`: the source logs the code as
a warning, waits for the stream if it is missing, and reads the new stream from
its first entry. Run Redis with persistence (AOF) and replicas that are in
sync (`min-replicas-to-write`) to make these cases rare; the source cannot
recover entries Redis itself lost.

#### Failover

A replica that is promoted keeps only what the old primary replicated to it, and
its stream is a consistent prefix of the primary's, so the stream alone cannot
show what is missing. The source therefore reads the server's replication ID
(`INFO replication`, `master_replid`) in the same transaction as each read, and
every record position carries it: `<ms>-<seq>@<master_replid>`. It stops with:

* `REDIS_STREAM_FAILOVER`: the replication ID changed and the new one continues
  the old one (`master_replid2`), or the server is now a replica
  (`role:slave`) under a different replication ID.
* `REDIS_STREAM_FAILOVER_UNVERIFIABLE`: the replication ID changed and links to
  nothing the position records, or the server does not report one. This is what
  a standalone server looks like after a crash restart from an RDB older than
  the position (new `master_replid`, empty `master_replid2`, role master), and
  what a second failover looks like (the `master_replid2` link reaches back only
  one promotion). In both, entries written after the last snapshot or sync are
  gone and neither the stream nor its counters show it, so the source stops.
  **Every restart of a standalone server that changes `master_replid` stops the
  source until `stream.allowFailover` is set.** A restart of a server that has
  a replica attached keeps the link and is reported as
  `REDIS_STREAM_FAILOVER`.

Set `stream.allowFailover: true` to continue on the new server, with a
warning; entries the previous server had not replicated are lost. Positions
written before v0.4.0 (plain entry IDs) still resume; the one poll after such
a resume cannot be checked, and the position after it is. v0.3.x cannot read
the new positions: a downgrade stops with Redis's `Invalid stream ID` error on the first read
(it fails closed), so reset the pipeline's position to downgrade.

#### Position Handling

The connector goes through two modes.

* Pub/Sub mode: The pub/sub channels work in a fire and forget manner, so there is no scope of retrieving the message once lost.
So no position handling is required for pub-sub mode. 

* Stream mode: In stream mode, we iterate over the messages added in the stream using the message id as position. The message id of 
last successfully read message is used as the offset id for the subsequent XREAD requests.

### Record Keys

* Pub/Sub mode: The redis channel name is used as the record key

* Stream mode: The redis key name is used as the record key 


### Configuration

The config passed to `Configure` can contain the following fields.

| name             | description                                                                           | required | example            |
|------------------|---------------------------------------------------------------------------------------|----------|--------------------|
| `redis.key`      | the redis key to iterate over/subscribe(pattern subscription not supported)           | yes      | "mystream"         |
| `redis.host`     | Redis Host. default is "localhost"                                                    | no       | "localhost"        |
| `redis.port`     | Redis Port. default is "6379"                                                         | no       | "6379"             |
| `redis.database` | the redis database to use. default is "0"                                             | no       | "0"                |
| `redis.username` | the username to use for redis connection                                              | no       | "sample_user"      |
| `redis.password` | the password to use for redis connection                                              | no       | "sample_password"  |
| `mode`           | the mode of running the connector. default is pubsub                                  | no       | "pubsub", "stream" |
| `pollingPeriod`  | polling period for the CDC mode, formatted as a time.Duration string. default is "1s" | no       | "2s", "500ms"      |
| `stream.allowGap` | continue, with a warning, past stream entries removed before they were read (see above). default is false | no | "true" |
| `stream.allowFailover` | continue, with a warning, after a failover to a promoted replica, when the replication ID changed and cannot be linked to the position, or when the server reports no replication ID (see Failover). default is false | no | "true" |
| `stream.allowReset` | read the stream from its first entry, with a warning, when it was deleted, evicted, recreated or rewound (see above). default is false | no | "true" |
| `stream.allowLossyValues` | produce a record, with a warning, for an entry with a repeated field name or non-UTF-8 bytes (see above). default is false | no | "true" |
| `pubsub.allowMessageLoss` | must be `true` to run in `pubsub` mode, which loses messages (see above). default is false | in pubsub mode | "true" |

### Known Limitations

* If a PUB/SUB message is lost due to system crash, it can not be retrieved back. Also, the messages published during the down-time will not be received.
* The connector doesn't support pattern/multiple channel subscription, it only subscribes to a single channel.
* The connector doesn't support multiple stream keys iteration, it only iterates over a single stream key.

### Planned for next phase
* Support pattern/multiple channel subscription
* Support multiple stream DS keys

## Redis Destination

The Redis Destination Connector connects to a PUB/SUB channel or Redis stream key with the provided configurations, using the required
`key`, `mode` and other provided optional configs. Then will call `Configure` to parse the
configurations, If parsing was not successful, then an error will occur. After that, the `Open` method is called to
validate the key type. In case of Stream mode, the key should be either of type `none`(key doesn't exist) or `stream`.
In case of Pub/Sub mode there is no validation on channel type, as the channel name can coincide with existing keys of having different type. 

### Writer

The Redis destination implements Write function, whenever a new messages are received, it is pushed to redis key.
In case of Stream Mode, the message should be of valid type `map[string]string`, an odd number of arguments will result in an error.

### Configuration

The config passed to `Configure` can contain the following fields.

| name             | description                                                                 | required | example            |
|------------------|-----------------------------------------------------------------------------|----------|--------------------|
| `redis.key`      | the redis key to iterate over/subscribe(pattern subscription not supported) | yes      | "mystream"         |
| `redis.host`     | Redis Host. default is "localhost"                                          | no       | "localhost"        |
| `redis.port`     | Redis Port. default is "6379"                                               | no       | "6379"             |
| `redis.database` | the redis database to use. default is "0"                                   | no       | "0"                |
| `redis.username` | the username to use for redis connection                                    | no       | "sample_user"      |
| `redis.password` | the password to use for redis connection                                    | no       | "sample_password"  |
| `mode`           | the mode of running the connector. default is pubsub                        | no       | "pubsub", "stream" |
| `pubsub.allowMessageLoss` | must be `true` to run in `pubsub` mode: a message published while nobody is subscribed is dropped by Redis. default is false | in pubsub mode | "true" |
