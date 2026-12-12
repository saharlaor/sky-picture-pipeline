# Sky Picture Pipeline — Phase 1

Five simulated sensors send about 500 detections per second in total over TCP.
The Resource Exchange Manager (REM) validates each frame and publishes one
JSON Track per valid, finite detection to NATS JetStream.

## Run from the repository root

Use Docker Compose v2 and the NATS CLI. If host port 4222 is busy, run
`export NATS_PORT=14222` first. Only NATS is exposed on host loopback.

```sh
docker compose up --build -d
docker compose logs --tail=30 rem
nats --server "nats://127.0.0.1:${NATS_PORT:-4222}" stream info TRACKS
nats --server "nats://127.0.0.1:${NATS_PORT:-4222}" sub 'tracks.*' --count=5
```

Wait for `TRACKS ready` in REM logs, then repeat the stream info command to
check that the message count grows. Every five seconds REM logs cumulative
detection, heartbeat, CRC failure, nonfinite and acknowledged publish counts.
Use `docker compose down` to stop this project and keep its JetStream volume.

| Setting | Default outside Compose | Compose |
| --- | --- | --- |
| REM `LISTEN_ADDR` | `0.0.0.0:7000` | `0.0.0.0:7000` |
| REM `NATS_URL` | `nats://127.0.0.1:4222` | `nats://nats:4222` |
| Sensor `REM_ADDR` | `127.0.0.1:7000` | `rem:7000` |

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

## Local checks

Use a current stable Rust toolchain on Linux or macOS. Unit tests use the
simulator's wire fixtures and run without Docker or a broker.

```sh
cargo fmt --all -- --check
cargo test --workspace --locked
cargo clippy --workspace --locked --all-targets -- -D warnings
cargo build --workspace --locked --release
```

Codex assisted with the Phase 1 implementation, tests, Compose setup and
documentation. Live broker recovery, throughput and shutdown timing require
a separate integration run.
