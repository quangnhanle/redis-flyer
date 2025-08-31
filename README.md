# redis-go

A Redis server implementation written in Go, inspired by the [CodeCrafters "Build Your Own Redis" challenge](https://codecrafters.io/challenges/redis). It is an in-memory data store that speaks the [Redis Serialization Protocol (RESP)](https://redis.io/docs/latest/develop/reference/protocol-spec/), so standard clients such as `redis-cli` can talk to it.

## Features

- **RESP protocol** - incremental, buffered parsing of client commands and encoding of every reply type used (simple strings, errors, integers, bulk strings, arrays, nulls).
- **Strings & keyspace** - `GET`, `SET` (with `EX`/`PX` expiration), `DEL`, `INCR`, `KEYS`, `TYPE`, `ECHO`, `PING`. Keys expire passively upon access.
- **Lists** - `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP` (with optional count), and blocking `BLPOP` across multiple keys with a float timeout.
- **Streams** - `XADD` (explicit, `ms-*`, and fully auto-generated `*` entry IDs), `XRANGE` (including `-`/`+`), `XREAD` (multiple streams, optional `BLOCK`).
- **Sorted sets** - `ZADD`, `ZRANGE` (negative indexes supported), `ZRANK`, `ZSCORE`, `ZCARD`, `ZREM`, backed by a skip list.
- **Transactions** - `MULTI`, `EXEC`, `DISCARD` with command queueing and per-command captured replies.
- **Pub/Sub** - `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`, with subscribed-mode command restriction.
- **Persistence** - `SAVE` dumps string keys to an RDB file which is reloaded on startup (`CONFIG GET dir|dbfilename` supported). Uses a simple line-based format (see `redis-data/example.rdb`) rather than the official binary RDB format.
- **Replication** - master/replica with the `PSYNC` handshake, full resync via RDB transfer, command propagation, `REPLCONF GETACK`/`ACK` offset accounting, `WAIT`, and `INFO replication`. Replicas serve read commands from ordinary clients and reject writes with `-READONLY`.

## Getting started

Requires Go 1.22+.

```sh
# Run a master on the default port 6379
./run.sh

# Or build a binary
go build -o redis-go ./app

# Options
./run.sh --port 6380
./run.sh --port 6380 --replicaof "localhost 6379"   # run as a replica
./run.sh --dir /redis-data --dbfilename dump.rdb    # RDB location (relative to CWD)
```

Then connect with any Redis client:

```sh
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
```

## Development

Common tasks are wired up in the `Makefile`:

```sh
make build   # build the ./redis-go binary
make run     # run the server on the default port
make test    # go test ./...
make vet     # go vet ./...
```

To try replication locally, start a master and point a replica at it:

```sh
make run                                        # master on 6379
make run-replica PORT=6380 MASTER="localhost 6379"
```

## Architecture

```text
app/
├── server.go        # Entrypoint: flags, replication bootstrap, TCP accept loop
├── protocol/        # RESP encoding and buffered, incremental decoding
├── store/           # Key-value store + lists, streams, sorted sets (skip list)
├── commands/        # Connection handling, command dispatch, all command handlers
├── persistence/     # RDB dump/load (custom line-based format)
├── replication/     # Master/replica config, handshake, propagation, offsets
└── pubsub/          # Channel subscription bookkeeping and message delivery
```

A few design notes:

- All store operations are serialized behind a single mutex, mirroring Redis's single-threaded execution model; blocking commands (`BLPOP`) wait on notification channels outside the lock, registered atomically with the emptiness check so wakeups cannot be missed.
- Commands whose effects are non-deterministic are rewritten before propagation to replicas: `XADD` is propagated with its resolved entry ID and a successful `BLPOP` is propagated as an `LPOP`, so master and replicas stay consistent.
- A replica adopts the master's replication ID and offset from the `+FULLRESYNC` response and counts every command byte received on the master connection, which is what `REPLCONF ACK` reports and `WAIT` polls against.
- The RDB transfer during full resync is length-prefixed (`$<len>\r\n<bytes>`), so the replica reads it reliably off the same buffered connection used for the handshake and subsequent propagated commands.

## Known limitations

- Only string keys are persisted to RDB files; lists, streams, and sorted sets are not.
- Key expiration is passive only (checked on access), and RDB expirations have second precision.
- `XREAD BLOCK` sleeps for the full block duration instead of waking as soon as an entry arrives, and `BLOCK 0` returns immediately rather than blocking forever.
- Writes propagated between a full resync snapshot and replica registration can be lost (real Redis buffers these).
- No RESP3, no `EXPIRE`/`TTL` commands, no eviction policies, no AOF.
