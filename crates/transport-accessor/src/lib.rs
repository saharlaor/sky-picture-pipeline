use common::{Detection, State};
use crossbeam_channel::{SendTimeoutError, Sender};
use std::{
    io::{self, ErrorKind, Read},
    net::{TcpListener, TcpStream},
    sync::{Arc, atomic::Ordering::Relaxed},
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tracing::warn;

const MAX_CLIENTS: usize = 32;
const POLL: Duration = Duration::from_millis(100);
const IDLE: Duration = Duration::from_secs(10);

pub fn serve(
    listener: TcpListener,
    output: Sender<Detection>,
    state: Arc<State>,
) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    let mut clients: Vec<JoinHandle<()>> = Vec::new();
    let result = loop {
        if state.stopping.load(Relaxed) {
            break Ok(());
        }
        for i in (0..clients.len()).rev() {
            if clients[i].is_finished() {
                join_client(clients.swap_remove(i));
            }
        }
        match listener.accept() {
            Ok((socket, peer)) => {
                if clients.len() >= MAX_CLIENTS {
                    continue;
                }
                let tx = output.clone();
                let shared = state.clone();
                match thread::Builder::new().spawn(move || {
                    if let Err(error) = handle(socket, tx, &shared) {
                        warn!(%peer, %error, "client disconnected");
                    }
                }) {
                    Ok(client) => clients.push(client),
                    Err(error) => warn!(%error, "cannot start client"),
                }
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => thread::sleep(POLL),
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::Interrupted | ErrorKind::ConnectionAborted
                ) =>
            {
                continue;
            }
            Err(error) => break Err(error),
        }
    };
    drop(listener);
    state.stopping.store(true, Relaxed);
    for client in clients {
        join_client(client);
    }
    result
}

fn join_client(client: JoinHandle<()>) {
    if client.join().is_err() {
        warn!("client thread panicked");
    }
}

fn handle(socket: TcpStream, output: Sender<Detection>, state: &State) -> io::Result<()> {
    socket.set_read_timeout(Some(POLL))?;
    receive(&socket, output, state, IDLE, || socket.peek(&mut [0]))
}

fn receive(
    mut reader: impl Read,
    output: Sender<Detection>,
    state: &State,
    idle: Duration,
    mut peek: impl FnMut() -> io::Result<usize>,
) -> io::Result<()> {
    let mut buffer = [0; 50];
    let mut last_byte = Instant::now();
    while !state.stopping.load(Relaxed) {
        match read_frame(&mut reader, &mut buffer, &mut last_byte, state)? {
            Frame::BadCrc => {
                state.stats.bad_crc.fetch_add(1, Relaxed);
            }
            Frame::Heartbeat => {
                state.stats.heartbeats.fetch_add(1, Relaxed);
            }
            Frame::Detection(mut detection) => {
                state.stats.detections.fetch_add(1, Relaxed);
                let mut next_peek = last_byte + idle;
                while !state.stopping.load(Relaxed) {
                    match output.send_timeout(detection, POLL) {
                        Ok(()) => break,
                        Err(SendTimeoutError::Timeout(pending)) => detection = pending,
                        Err(SendTimeoutError::Disconnected(_)) => return Ok(()),
                    }
                    if state.stopping.load(Relaxed) || Instant::now() < next_peek {
                        continue;
                    }
                    // A buffered byte can hide FIN. Leave it in TCP until the queue drains.
                    let error = match peek() {
                        Ok(0) => ErrorKind::UnexpectedEof.into(),
                        Ok(_) => {
                            next_peek = Instant::now() + idle;
                            continue;
                        }
                        Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(e)
                            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
                        {
                            ErrorKind::TimedOut.into()
                        }
                        Err(e) => e,
                    };
                    // Space may have opened during the bounded peek.
                    let _ = output.try_send(detection);
                    return Err(error);
                }
            }
        }
    }
    Ok(())
}

enum Frame {
    Detection(Detection),
    Heartbeat,
    BadCrc,
}

fn read_frame(
    reader: &mut impl Read,
    buffer: &mut [u8; 50],
    last_byte: &mut Instant,
    state: &State,
) -> io::Result<Frame> {
    fill(reader, &mut buffer[..8], last_byte, state)?;
    let [hi, lo, version, kind, a, b, c, d, ..] = *buffer;
    let len = u32::from_be_bytes([a, b, c, d]);
    if u16::from_be_bytes([hi, lo]) != 0x5350
        || version != 1
        || len > 65_536
        || !matches!((kind, len), (1, 38) | (2, 10))
    {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid frame header",
        ));
    }
    let end = 8 + len as usize;
    fill(reader, &mut buffer[8..end + 4], last_byte, state)?;
    if crc32fast::hash(&buffer[..end]).to_be_bytes() != buffer[end..end + 4] {
        return Ok(Frame::BadCrc);
    }
    if kind == 2 {
        return Ok(Frame::Heartbeat);
    }
    let received_at_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_micros() as u64;
    let mut payload = [0; 38];
    payload.copy_from_slice(&buffer[8..end]);
    Ok(Frame::Detection(Detection {
        payload,
        received_at_us,
    }))
}

// read_exact loses the offset on a timeout. Advance only on successful reads.
fn fill(
    reader: &mut impl Read,
    mut remaining: &mut [u8],
    last_byte: &mut Instant,
    state: &State,
) -> io::Result<()> {
    while !remaining.is_empty() {
        if state.stopping.load(Relaxed) {
            return Err(ErrorKind::Interrupted.into());
        }
        match reader.read(remaining) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                *last_byte = Instant::now();
                remaining = &mut remaining[n..];
            }
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                if last_byte.elapsed() >= IDLE {
                    return Err(ErrorKind::TimedOut.into());
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
