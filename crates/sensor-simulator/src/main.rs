mod protocol;

use protocol::{Detection, heartbeat};
use std::{
    env,
    io::{self, Write},
    net::{TcpStream, ToSocketAddrs},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tracing::{info, warn};

const INITIAL_DELAY: Duration = Duration::from_millis(100);
const DETECTION_INTERVAL: Duration = Duration::from_millis(10);
const MAX_LATENESS: Duration = Duration::from_millis(100);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
const TCP_TIMEOUT: Duration = Duration::from_secs(2);

fn main() -> io::Result<()> {
    tracing_subscriber::fmt().init();
    let addr = env::var("REM_ADDR").unwrap_or_else(|_| "127.0.0.1:7000".into());
    let mut workers = Vec::new();
    for sensor_id in 1..=5 {
        let addr = addr.clone();
        workers.push(thread::Builder::new().spawn(move || run_sensor(sensor_id, &addr))?);
    }
    for worker in workers {
        worker
            .join()
            .map_err(|_| io::Error::other("sensor thread panicked"))?;
    }
    Ok(())
}

fn connect(addr: &str) -> io::Result<TcpStream> {
    let mut last_error = io::Error::other("no addresses resolved");
    for endpoint in addr.to_socket_addrs()? {
        match TcpStream::connect_timeout(&endpoint, TCP_TIMEOUT) {
            Ok(stream) => {
                stream.set_write_timeout(Some(TCP_TIMEOUT))?;
                stream.set_nodelay(true)?;
                return Ok(stream);
            }
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

fn next_delay(delay: Duration) -> Duration {
    (delay * 2).min(Duration::from_secs(5))
}

fn run_sensor(sensor_id: u16, addr: &str) {
    let mut seq = 1;
    let mut delay = INITIAL_DELAY;
    loop {
        match connect(addr) {
            Ok(mut stream) => {
                info!(sensor_id, addr, "connected");
                let started = Instant::now();
                if let Err(error) = produce(&mut stream, sensor_id, &mut seq) {
                    warn!(sensor_id, %error, "disconnected");
                }
                // A peer that immediately closes should still trigger backoff.
                if started.elapsed() >= HEARTBEAT_INTERVAL {
                    delay = INITIAL_DELAY;
                }
            }
            Err(error) => warn!(sensor_id, addr, %error, "connection failed"),
        }
        info!(sensor_id, ?delay, "retrying after delay");
        thread::sleep(delay);
        delay = next_delay(delay);
    }
}

fn timestamp_us() -> io::Result<u64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?;
    Ok(elapsed.as_micros() as u64)
}

fn target_id(seq: u32) -> u32 {
    seq.wrapping_sub(1) % 20 + 1
}

fn detection_deadline(previous: Instant, sent: Instant) -> Instant {
    // Keep the original cadence through timer jitter, but drop stale ticks after a stall.
    if sent.duration_since(previous) >= MAX_LATENESS {
        sent + DETECTION_INTERVAL
    } else {
        previous + DETECTION_INTERVAL
    }
}

fn produce(stream: &mut TcpStream, sensor_id: u16, seq: &mut u32) -> io::Result<()> {
    let mut next_detection = Instant::now();
    let mut next_heartbeat = next_detection + HEARTBEAT_INTERVAL;
    loop {
        let now = Instant::now();
        if now >= next_heartbeat {
            stream.write_all(&heartbeat(sensor_id, timestamp_us()?))?;
            next_heartbeat = now + HEARTBEAT_INTERVAL;
        }
        if now >= next_detection {
            let target_id = target_id(*seq);
            let target = target_id as f32;
            let detection = Detection {
                sensor_id,
                seq: *seq,
                timestamp_us: timestamp_us()?,
                target_id,
                range_m: 1000.0 + 100.0 * target + f32::from(sensor_id),
                azimuth_deg: 17.0 * target,
                elevation_deg: 2.0 + target,
                radial_velocity_mps: target - 10.0,
                rcs_dbsm: 0.5 * target,
            };
            stream.write_all(&detection.encode())?;
            *seq = seq.wrapping_add(1);
            next_detection = detection_deadline(next_detection, Instant::now());
        }
        let wake = next_detection.min(next_heartbeat);
        if let Some(wait) = wake.checked_duration_since(Instant::now()) {
            thread::sleep(wait);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catches_up_after_jitter_but_discards_long_stalls() {
        let start = Instant::now();
        let mut now = start;
        let mut next = start + DETECTION_INTERVAL;
        let mut count = 0;
        for millis in [31, 49, 37, 43, 40].repeat(8) {
            now += Duration::from_millis(millis);
            while next <= now {
                count += 1;
                next = detection_deadline(next, now);
            }
        }
        assert_eq!(count, 160); // 1.6 seconds at 100 Hz

        now += Duration::from_secs(10);
        assert_eq!(detection_deadline(next, now), now + DETECTION_INTERVAL);
    }

    #[test]
    fn cycles_through_twenty_targets() {
        for seq in 1..=40 {
            assert_eq!(target_id(seq), (seq - 1) % 20 + 1);
        }
    }

    #[test]
    fn retry_delay_doubles_then_stays_capped() {
        let mut delay = INITIAL_DELAY;
        for millis in [100, 200, 400, 800, 1600, 3200, 5000, 5000] {
            assert_eq!(delay, Duration::from_millis(millis));
            delay = next_delay(delay);
        }
    }
}
