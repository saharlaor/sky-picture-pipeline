use super::*;

// Compile the real encoder only in tests.
#[path = "../../sensor-simulator/src/protocol.rs"]
mod sensor;

fn detection() -> [u8; 50] {
    sensor::Detection {
        sensor_id: 17,
        seq: 32,
        timestamp_us: 99,
        target_id: 4,
        range_m: 1.,
        azimuth_deg: 2.,
        elevation_deg: 3.,
        radial_velocity_mps: -4.,
        rcs_dbsm: 5.,
    }
    .encode()
}

struct Fragmented<'a>(&'a [u8], bool);
impl Read for Fragmented<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.1 = !self.1;
        if !self.1 {
            return Err(ErrorKind::WouldBlock.into());
        }
        self.0.read(&mut buf[..1])
    }
}

#[test]
fn preserves_partial_reads_across_timeouts() {
    let bytes = detection();
    let mut reader = Fragmented(&bytes, false);
    let frame = read_frame(
        &mut reader,
        &mut [0; 50],
        &mut Instant::now(),
        &State::default(),
    )
    .unwrap();
    let Frame::Detection(frame) = frame else {
        panic!("expected detection")
    };
    assert_eq!(frame.payload, bytes[8..46]);
    assert!(frame.received_at_us > 0);
}

#[test]
fn coalesced_frames_survive_bad_crc() {
    let mut bad = detection();
    bad[9] ^= 1;
    let bytes = [bad.as_slice(), &sensor::heartbeat(1, 2), &detection()].concat();
    let mut reader = bytes.as_slice();
    let mut buf = [0; 50];
    let mut last = Instant::now();
    let mut next = || read_frame(&mut reader, &mut buf, &mut last, &State::default()).unwrap();
    assert!(matches!(next(), Frame::BadCrc));
    assert!(matches!(next(), Frame::Heartbeat));
    assert!(matches!(next(), Frame::Detection(_)));
    assert!(reader.is_empty());
}

#[test]
fn rejects_invalid_headers_before_reading_body() {
    for (index, value) in [(0, 0), (2, 2), (3, 3), (3, 2), (7, 37), (5, 1)] {
        let mut bytes = detection();
        bytes[index] = value;
        let mut reader = bytes.as_slice();
        let result = read_frame(
            &mut reader,
            &mut [0; 50],
            &mut Instant::now(),
            &State::default(),
        );
        assert!(matches!(result, Err(e) if e.kind()==ErrorKind::InvalidData));
        assert_eq!(reader.len(), 42);
    }
}

#[test]
fn idle_deadline_uses_last_byte() {
    let mut last = Instant::now() - IDLE;
    let mut reader = Fragmented(&[], true);
    let result = fill(&mut reader, &mut [0], &mut last, &State::default());
    assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
}

#[test]
fn stop_releases_reader_with_full_input_queue() {
    let (tx, rx) = crossbeam_channel::bounded(1);
    let state = Arc::new(State::default());
    let shared = state.clone();
    let reader = thread::spawn(move || {
        let bytes = [
            sensor::heartbeat(1, 2).as_slice(),
            &detection(),
            &detection(),
        ]
        .concat();
        receive(bytes.as_slice(), tx, &shared, IDLE, || panic!("early peek"))
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while state.stats.detections.load(Relaxed) < 2 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    state.stopping.store(true, Relaxed);
    reader.join().unwrap().unwrap();
    assert_eq!(state.stats.heartbeats.load(Relaxed), 1);
    assert_eq!(state.stats.detections.load(Relaxed), 2);
    assert_eq!(rx.len(), 1);
    assert_eq!(rx.recv().unwrap().payload, detection()[8..46]);
}

#[test]
fn full_queue_closes_silent_or_closed_peer() {
    for (peek, expected) in [
        (Ok(0), ErrorKind::UnexpectedEof),
        (Err(ErrorKind::WouldBlock.into()), ErrorKind::TimedOut),
        (Err(ErrorKind::TimedOut.into()), ErrorKind::TimedOut),
    ] {
        let (tx, rx) = crossbeam_channel::bounded(0);
        let (done, result) = crossbeam_channel::bounded(1);
        let reader = thread::spawn(move || {
            let mut peek = Some(peek);
            done.send(receive(
                detection().as_slice(),
                tx,
                &State::default(),
                Duration::ZERO,
                || peek.take().unwrap(),
            ))
            .unwrap();
        });
        let outcome = result.recv_timeout(Duration::from_secs(2));
        drop(rx);
        reader.join().unwrap();
        assert_eq!(
            outcome.expect("reader stalled").unwrap_err().kind(),
            expected
        );
    }
}

#[test]
fn full_queue_keeps_pending_detection_and_unread_bytes() {
    let (tx, rx) = crossbeam_channel::bounded(1);
    let (observed, peeked) = crossbeam_channel::bounded(1);
    let state = State::default();
    thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let bytes = [
                detection().as_slice(),
                &detection(),
                &sensor::heartbeat(1, 2),
            ]
            .concat();
            receive(bytes.as_slice(), tx, &state, Duration::ZERO, || {
                let _ = observed.try_send(());
                Ok(1)
            })
        });
        let probe = peeked.recv_timeout(Duration::from_secs(2));
        assert_eq!(state.stats.heartbeats.load(Relaxed), 0);
        rx.recv().unwrap();
        assert_eq!(
            reader.join().unwrap().unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        probe.expect("reader never checked for buffered data");
        assert_eq!(rx.recv().unwrap().payload, detection()[8..46]);
        assert_eq!(state.stats.heartbeats.load(Relaxed), 1);
    });
}
