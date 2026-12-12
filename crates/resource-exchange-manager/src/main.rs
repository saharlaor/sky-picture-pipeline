mod publisher;

use common::{State, Stats};
use std::{
    env, io,
    net::TcpListener,
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::mpsc,
    time::sleep,
};
use tracing::info;

fn main() -> Result<(), async_nats::Error> {
    run_runtime(run())?
}

fn run_runtime<F: Future>(future: F) -> io::Result<F::Output> {
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(future);
    // run() has joined the application threads. Bound the wait for library
    // work such as a DNS lookup that cannot be cancelled once started.
    runtime.shutdown_timeout(Duration::from_millis(500));
    Ok(result)
}

async fn run() -> Result<(), async_nats::Error> {
    tracing_subscriber::fmt().init();
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let addr = env::var("LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:7000".into());
    let url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let listener = TcpListener::bind(&addr)?;
    let state = Arc::new(State::default());
    let (input, detections) = crossbeam_channel::bounded(1024);
    let (output, tracks) = mpsc::channel(1024);
    let workers = transform_engine::start_workers(2, detections, output, state.clone())?;
    let shared = state.clone();
    let mut server =
        tokio::task::spawn_blocking(move || transport_accessor::serve(listener, input, shared));
    info!(addr, "listening");

    // Leaving select drops the publisher (including its receiver) even mid-ack.
    let mut server_result = None;
    let result = tokio::select! {
        _ = term.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
        done = &mut server => { server_result = Some(done); Ok(()) }
        result = publisher::run(&url, tracks, &state.stats) => result,
        _ = report(&state.stats) => unreachable!(),
    };
    state.stopping.store(true, Relaxed);
    let stopped = match server_result {
        Some(done) => done,
        None => server.await,
    };
    let mut panicked = false;
    for worker in workers {
        panicked |= worker.join().is_err();
    }
    info!("stopped");
    stopped??;
    if panicked {
        return Err(io::Error::other("worker panicked").into());
    }
    result
}

async fn report(stats: &Stats) {
    loop {
        sleep(Duration::from_secs(5)).await;
        info!(
            detections = stats.detections.load(Relaxed),
            heartbeats = stats.heartbeats.load(Relaxed),
            bad_crc = stats.bad_crc.load(Relaxed),
            nonfinite = stats.nonfinite.load(Relaxed),
            acked = stats.acked.load(Relaxed),
            "pipeline totals"
        );
    }
}

#[test]
fn shutdown_returns_while_blocking_dependency_is_still_running() {
    use std::{sync::mpsc, thread};

    let (release, gate) = mpsc::channel();
    let (exited, exit) = mpsc::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let runtime = thread::spawn(move || {
        run_runtime(async {
            tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                gate.recv().unwrap();
            });
            ready.await.unwrap();
        })
        .unwrap();
        exited.send(()).unwrap();
    });
    let result = exit.recv_timeout(Duration::from_secs(3));
    release.send(()).unwrap();
    runtime.join().unwrap();
    result.expect("runtime waited for the blocked dependency");
}
