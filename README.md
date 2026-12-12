# Sky Picture Pipeline — Phase 2

Five simulated sensors send about 500 detections per second in total over TCP.
The Resource Exchange Manager (REM) validates each frame and publishes one
JSON Track per valid, finite detection to NATS JetStream. The Sky Picture
Manager (SPM) consumes those tracks and maintains a Redis hash per sensor
and target. Five sensors with twenty targets each produce about 100 live keys.

## Run from the repository root

Use Docker Compose v2 and the NATS CLI. If host port 4222 is busy, run
`export NATS_PORT=14222` first. Only NATS is exposed on host loopback.

```sh
docker compose up --build -d
docker compose ps
docker compose logs --tail=30 rem spm
nats --server "nats://127.0.0.1:${NATS_PORT:-4222}" stream info TRACKS
nats --server "nats://127.0.0.1:${NATS_PORT:-4222}" sub 'tracks.*' --count=5
```

Wait for `TRACKS ready` in REM logs, then repeat the stream info command to
check that the message count grows. Every five seconds REM logs cumulative
detection, heartbeat, CRC failure, nonfinite and acknowledged publish counts.
SPM retries while REM provisions the stream. Once SPM logs
`TRACKS consumer ready`, repeat these commands a few seconds apart.

```sh
nats --server "nats://127.0.0.1:${NATS_PORT:-4222}" consumer info TRACKS sky-picture-manager
docker compose exec -T redis redis-cli --scan --pattern 'track:*' | wc -l
docker compose exec -T redis redis-cli HGETALL track:1:1
docker compose exec -T redis redis-cli TTL track:1:1
```

Look for advancing `seq` and `timestamp_us`, a positive TTL up to 30 seconds,
and an advancing acknowledgement floor with bounded pending counts. The
floor shows which contiguous deliveries JetStream has settled. SPM queues
individual ACKs without waiting for a broker round trip per message.
A gap can hold the floor back until redelivery. Terminal dispositions also
settle deliveries, so check the hashes and warnings alongside the floor.

On a disposable stack, stop Redis for a few seconds with
`docker compose stop redis`, then run `docker compose start redis`. Watch
pending counts fall and hashes advance again. Separately run
`docker compose restart nats`. Compare `docker compose ps -q spm` before and
after each outage. To check expiry, run `docker compose stop sensor`, let
pending work drain, wait 31 seconds from the last write and repeat the scan.
Resume with `docker compose start sensor`. Use `docker compose down` to
stop this project and keep its JetStream volume.

| Setting | Default outside Compose | Compose |
| --- | --- | --- |
| REM `LISTEN_ADDR` | `0.0.0.0:7000` | `0.0.0.0:7000` |
| REM `NATS_URL` | `nats://127.0.0.1:4222` | `nats://nats:4222` |
| Sensor `REM_ADDR` | `127.0.0.1:7000` | `rem:7000` |
| SPM `NATS_URL` | `nats://127.0.0.1:4222` | `nats://nats:4222` |
| SPM `REDIS_URL` | `redis://127.0.0.1:6379` | `redis://redis:6379` |

## How a detection moves through REM

1. **transport-accessor** polls one nonblocking listener and runs up to 32
   client threads. It closes excess connections and reaps finished threads.
   Each reader reuses a 50-byte buffer, keeps partial reads across 100 ms
   socket timeouts and disconnects idle peers after 10 seconds since the
   last byte. It records Unix microseconds immediately after CRC validation,
   before waiting for queue space.
2. **common** defines the owned 38-byte Detection payload with its receipt
   time, the serializable Track and shared atomic counters.
3. **transform-engine** runs two standard Rust worker threads. They decode
   big-endian fields, reject NaN and infinity, and keep every original field
   plus `received_at_us`. Parallel decoding can reorder tracks. Use
   `sensor_id` and `seq` to follow one sensor.
4. **resource-exchange-manager** wires the stages together and uses Tokio
   for signals, reporting and one publisher. Each queue holds 1,024 items.
   A slow broker fills the output queue, then the input queue, then stalls
   TCP reads. A prolonged stall can cause a sensor write timeout and reconnect.

When the input queue stays full, the reader peeks for one byte at the idle
deadline, using the same 100 ms socket timeout. EOF or timeout closes only
that peer. A final enqueue attempt can still lose one validated detection
if the queue remains full. Unread bytes stay in the kernel buffer and can
hide silence or EOF until reads resume. REM repeats the peek every 10 seconds
while data remains buffered and the queue stays full.

### Wire rules

The eight-byte header contains magic `0x5350` (u16), version 1 (u8), type
(u8) and payload length (u32). All multibyte values are big-endian.
REM closes only the offending connection for bad magic, unsupported version,
unknown type, lengths over 65,536 or a length inconsistent with the type.
It checks the header before reading the body and never allocates from the
declared length. A bad trailing IEEE CRC32 (u32 over header and payload)
discards just that frame and reading continues on the same socket.

- Type 1 carries 38 bytes in order — `sensor_id` (u16), `seq` (u32),
  `timestamp_us` (u64), `target_id` (u32), then five f32 values
  `range_m`, `azimuth_deg`, `elevation_deg`, `radial_velocity_mps` and `rcs_dbsm`.
- Type 2 carries 10 bytes — `sensor_id` (u16) and `timestamp_us` (u64).
  REM counts heartbeats and never publishes them.

## Delivery and shutdown

REM gets or creates the file-backed `TRACKS` stream for `tracks.*`.
New streams retain up to one hour or 1 GiB, whichever comes first.
Compose stores JetStream data in the named `jetstream` volume. REM reuses
the existing stream and its settings after a restart.

The publisher sends to `tracks.<sensor_id>` and waits for both the send and
the JetStream acknowledgement before incrementing `acked`. Connect, stream
setup and the complete publish attempt each have a three-second timeout.
REM waits one second between retries and retains the pending Track through
broker outages. It checks the stream again when establishing a new session.
Retries use the same `Nats-Msg-Id` derived from sensor ID, sequence and
sensor timestamp. Delivery attempts are at least once while REM stays up.
An ambiguous acknowledgement can still cause duplicates outside JetStream's
deduplication window.

SIGTERM or Ctrl-C cancels the publisher even during setup, retry or an
outstanding acknowledgement. Closing the output receiver wakes blocked
workers. The stop flag ends accepts, reads and input queue waits, and REM
joins the client threads and workers. Tokio then waits up to 500 ms for
remaining work. A library DNS lookup already running can continue until it
finishes or the process exits. Shutdown targets under five seconds.
Queued and in-flight data may be lost on exit. There is no durable local spool.

## Maintaining the live picture

SPM looks up REM’s existing `TRACKS` stream. On first use it creates the
durable pull consumer `sky-picture-manager` for `tracks.*`, starting at
SPM wall time minus 30 seconds (JetStream publication time). Restarts
reuse the stored configuration and cursor. SPM refuses to pull if the
durable lacks explicit ACKs or its single subject filter differs from
`tracks.*`. It leaves the durable unchanged. One consumer processes up to
64 messages per pull sequentially. Pulls expire after one second. JetStream
allows 128 outstanding explicit ACKs and retries after five seconds.

SPM terminates malformed JSON tracks, nonfinite measurements and subjects
that disagree with `tracks.<sensor_id>` using `Term`, logging a reason and
payload size. Valid tracks go through one atomic Lua script.

1. Redis compares its `TIME` to REM’s `received_at_us`. At 30 seconds old
   or more, the delivery is discarded even if the key is missing. Keep
   REM, Redis, SPM and NATS clocks synchronized. A receipt slightly ahead
   of Redis is treated as fresh. Clock skew can admit old data or drop
   recent data.
2. For `track:<sensor_id>:<target_id>`, only a strictly greater sensor
   `timestamp_us` replaces an existing hash. Comparing decimal digit counts
   then lexicographic order preserves the full unsigned 64-bit range.
   Sensor time orders updates independently of receipt time and sequence.
3. An accepted write stores all ten fields and sets a fresh 30-second TTL
   from the write. Older, equal and expired deliveries leave TTL untouched.

Only a confirmed applied, unchanged or expired result permits a success
ACK. On a Redis error or one-second script timeout, SPM abandons the batch
without acknowledging the failed or remaining deliveries. Setup, pull and
ACK operations have three-second bounds. Failures retry after one second.
SPM allows one NATS reconnect attempt per disconnect. After DNS lookup,
each resolved address has a one-second deadline for TCP, TLS and the NATS
handshake together, even if SPM has already dropped the client.
SIGTERM and Ctrl-C cancel processing and bound runtime cleanup to 500 ms.
A timeout or lost ACK can replay a completed write. Timestamps handle
out-of-order redelivery while the hash exists.

Redis is an expendable cache with no published port or required AOF.
After expiry or data loss there is no separate timestamp history. A still
fresh replay may populate a missing key, and an already acknowledged value
may be unavailable until new traffic arrives. Recovery depends on pending
deliveries, stream retention and fresh traffic. Losing JetStream state
also loses its durable cursor.

## Local checks

Use a current stable Rust toolchain on Linux or macOS. Unit tests use the
simulator's wire fixtures and run without Docker or a broker.

```sh
cargo fmt --all -- --check
cargo test --workspace --locked
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo build --workspace --locked --release
```

### Opt-in integration tests

To check that a stalled reconnect closes after SPM drops the client,
run this loopback-only test without Redis or a NATS server.

```sh
cargo test --locked -p sky-picture-manager stalled_reconnect_closes_after_client_drop -- --ignored
```

Use fresh disposable instances of Redis 7 and NATS 2 with JetStream.
Run these foreground commands in separate terminals on unused loopback
ports with `redis-server` and `nats-server` installed.

```sh
redis-server --bind 127.0.0.1 --port 16379 --dir "$(mktemp -d)" --save "" --appendonly no
```

```sh
nats-server -a 127.0.0.1 -p 14223 -js -sd "$(mktemp -d)"
```

From the repository root in a third terminal run

```sh
SPM_TEST_REDIS_URL=redis://127.0.0.1:16379 SPM_TEST_NATS_URL=nats://127.0.0.1:14223 \
  cargo test --locked -p sky-picture-manager -- --ignored --nocapture
```

The tests create a test stream and durable, write `track:7:42` and
`track:7:43`, and replace and delete a test value to force a Redis error.
They check pre-start delivery, cursor reuse, the ACK floor during failure,
lost ACK replay, Term advisories, timestamp precision, duplicate TTLs and real
expiry (allow at least 31 seconds). Stop both servers with Ctrl-C and use
fresh directories for each run. Never point these tests at a shared stack.

## Review checkpoints and AI use

The assignment tags are `phase-1` and `phase-2`. The Phase 1 checkpoint
is `cc46698`. A separate preparation commit, `e15f0b5`, added JSON
deserialization for `Track` ahead of Phase 2.

Codex assisted with Phase 1 and wrote the Phase 2 manager, tests,
Compose changes, Dockerfile and documentation.
