use common::State;
use common::{Detection, Track};
use crossbeam_channel::{Receiver, RecvTimeoutError};
use std::{
    io,
    sync::{Arc, atomic::Ordering::Relaxed},
    thread,
    time::Duration,
};
use tokio::sync::mpsc::Sender;

pub fn start_workers(
    count: usize,
    input: Receiver<Detection>,
    output: Sender<Track>,
    state: Arc<State>,
) -> io::Result<Vec<thread::JoinHandle<()>>> {
    let mut workers = Vec::new();
    for _ in 0..count {
        let rx = input.clone();
        let tx = output.clone();
        let shared = state.clone();
        match thread::Builder::new().spawn(move || work(rx, tx, shared)) {
            Ok(worker) => workers.push(worker),
            Err(error) => {
                // The listener hasn't started yet, so no workers can be sending.
                state.stopping.store(true, Relaxed);
                for worker in workers {
                    let _ = worker.join();
                }
                return Err(error);
            }
        }
    }
    Ok(workers)
}

fn work(input: Receiver<Detection>, output: Sender<Track>, state: Arc<State>) {
    while !state.stopping.load(Relaxed) {
        let frame = match input.recv_timeout(Duration::from_millis(100)) {
            Ok(frame) => frame,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        };
        let Some(track) = decode(frame) else {
            state.stats.nonfinite.fetch_add(1, Relaxed);
            continue;
        };
        // Dropping the publisher's receiver wakes every blocked sender.
        if output.blocking_send(track).is_err() {
            break;
        }
    }
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (field, rest) = bytes.split_first_chunk()?;
    *bytes = rest;
    Some(*field)
}

fn decode(frame: Detection) -> Option<Track> {
    let mut bytes = frame.payload.as_slice();
    let track = Track {
        sensor_id: u16::from_be_bytes(take(&mut bytes)?),
        seq: u32::from_be_bytes(take(&mut bytes)?),
        timestamp_us: u64::from_be_bytes(take(&mut bytes)?),
        target_id: u32::from_be_bytes(take(&mut bytes)?),
        range_m: f32::from_be_bytes(take(&mut bytes)?),
        azimuth_deg: f32::from_be_bytes(take(&mut bytes)?),
        elevation_deg: f32::from_be_bytes(take(&mut bytes)?),
        radial_velocity_mps: f32::from_be_bytes(take(&mut bytes)?),
        rcs_dbsm: f32::from_be_bytes(take(&mut bytes)?),
        received_at_us: frame.received_at_us,
    };
    [
        track.range_m,
        track.azimuth_deg,
        track.elevation_deg,
        track.radial_velocity_mps,
        track.rcs_dbsm,
    ]
    .into_iter()
    .all(f32::is_finite)
    .then_some(track)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_sensor_fixture() {
        // Payload from sensor-simulator's independently checked Python fixture.
        let payload = [
            0x00, 0x03, 0x12, 0x34, 0x56, 0x78, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
            0x00, 0x00, 0x00, 0x11, 0x44, 0x9a, 0x50, 0x00, 0x42, 0x86, 0x80, 0x00, 0xc1, 0x08,
            0x00, 0x00, 0xc2, 0x2b, 0x00, 0x00, 0x41, 0x42, 0x00, 0x00,
        ];
        assert_eq!(
            decode(Detection {
                payload,
                received_at_us: 987
            }),
            Some(Track {
                sensor_id: 3,
                seq: 0x12345678,
                timestamp_us: 0x0102030405060708,
                target_id: 17,
                range_m: 1234.5,
                azimuth_deg: 67.25,
                elevation_deg: -8.5,
                radial_velocity_mps: -42.75,
                rcs_dbsm: 12.125,
                received_at_us: 987,
            })
        );
    }
}

#[cfg(test)]
mod worker_tests {
    use super::*;

    fn frame() -> Detection {
        Detection {
            payload: [0; 38],
            received_at_us: 1,
        }
    }

    #[test]
    fn rejects_nonfinite_fields() {
        for offset in (18..38).step_by(4) {
            for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
                let mut bad = frame();
                bad.payload[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
                assert!(decode(bad).is_none());
            }
        }
    }

    #[test]
    fn closing_full_output_releases_worker() {
        let (tx, rx) = crossbeam_channel::bounded(0);
        let (out, tracks) = tokio::sync::mpsc::channel(1);
        let workers = start_workers(1, rx, out, Arc::default()).unwrap();
        tx.send_timeout(frame(), Duration::from_secs(1)).unwrap();
        tx.send_timeout(frame(), Duration::from_secs(1)).unwrap();
        assert_eq!(tracks.len(), 1);
        drop(tracks);
        for worker in workers {
            worker.join().unwrap();
        }
    }
}
