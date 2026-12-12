mod store;
#[cfg(test)]
mod tests;

use async_nats::{
    ConnectOptions, Error,
    jetstream::{
        self, AckKind,
        consumer::{AckPolicy, DeliverPolicy, PullConsumer, pull},
    },
};
use common::Track;
use futures_util::StreamExt;
use std::{env, time::Duration};
use store::Store;
use time::OffsetDateTime;
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{sleep, timeout},
};
use tracing::{info, warn};

const NAME: &str = "sky-picture-manager";
const FILTER: &str = "tracks.*";
const LIMIT: Duration = Duration::from_secs(3);
const ACK_WAIT: Duration = Duration::from_secs(5);

fn main() -> Result<(), Error> {
    tracing_subscriber::fmt().init();
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(async {
        let mut term = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let nats = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
        let redis = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
        tokio::select! {
            _ = term.recv() => (),
            _ = interrupt.recv() => (),
            _ = run(nats, redis) => (),
        }
        Ok(())
    });
    // A blocking DNS lookup can outlive cancellation.
    runtime.shutdown_timeout(Duration::from_millis(500));
    result
}

async fn run(nats: String, redis: String) {
    loop {
        if let Err(error) = session(&nats, &redis).await {
            warn!(?error, "manager session failed, retrying in one second");
        }
        sleep(Duration::from_secs(1)).await;
    }
}

fn nats_options() -> ConnectOptions {
    ConnectOptions::new()
        .connection_timeout(Duration::from_secs(1))
        .max_reconnects(1)
}

async fn attach(url: &str) -> Result<PullConsumer, Error> {
    let client = nats_options().connect(url).await?;
    let stream = jetstream::new(client).get_stream("TRACKS").await?;
    let consumer = stream
        .get_or_create_consumer(
            NAME,
            pull::Config {
                durable_name: Some(NAME.into()),
                filter_subject: FILTER.into(),
                ack_policy: AckPolicy::Explicit,
                ack_wait: ACK_WAIT,
                max_ack_pending: 128,
                deliver_policy: DeliverPolicy::ByStartTime {
                    start_time: OffsetDateTime::now_utc() - Duration::from_secs(30),
                },
                ..Default::default()
            },
        )
        .await?;
    // get_or_create returns an existing durable without reconciling its settings.
    let config = &consumer.cached_info().config;
    if config.ack_policy != AckPolicy::Explicit
        || config.filter_subject != FILTER
        || !config.filter_subjects.is_empty()
    {
        return Err("expected explicit ACKs and a single tracks.* filter on the durable".into());
    }
    Ok(consumer)
}

async fn session(nats: &str, redis: &str) -> Result<(), Error> {
    let mut consumer = timeout(LIMIT, attach(nats))
        .await
        .map_err(|_| "JetStream setup timed out")??;
    let db = timeout(
        LIMIT,
        redis::Client::open(redis)?.get_multiplexed_async_connection(),
    )
    .await
    .map_err(|_| "Redis connection timed out")??;
    let mut store = Store::new(db);
    info!("TRACKS consumer ready");
    loop {
        let pull = consumer
            .batch()
            .max_messages(64)
            .expires(Duration::from_secs(1))
            .messages();
        let mut batch = timeout(LIMIT, pull)
            .await
            .map_err(|_| "pull request timed out")??;
        let mut empty = true;
        while let Some(message) = timeout(LIMIT, batch.next())
            .await
            .map_err(|_| "pull response timed out")?
        {
            empty = false;
            let message = message?;
            let ack = match decode(&message.subject, &message.payload) {
                Ok(track) => {
                    timeout(Duration::from_secs(1), store.write(&track))
                        .await
                        .map_err(|_| "Redis script timed out")??;
                    AckKind::Ack
                }
                Err(reason) => {
                    warn!(
                        reason,
                        bytes = message.payload.len(),
                        "terminating invalid track"
                    );
                    AckKind::Term
                }
            };
            timeout(LIMIT, message.ack_with(ack))
                .await
                .map_err(|_| "JetStream ACK timed out")??;
        }
        // A closed subscription and an idle pull can both end without an error.
        if empty {
            timeout(LIMIT, consumer.info())
                .await
                .map_err(|_| "consumer check timed out")??;
        }
    }
}

fn decode(subject: &str, payload: &[u8]) -> Result<Track, &'static str> {
    // Serde also accepts positional arrays for structs. REM sends named fields.
    if !payload.trim_ascii_start().starts_with(b"{") {
        return Err("expected track object");
    }
    let track: Track = serde_json::from_slice(payload).map_err(|_| "invalid JSON track")?;
    if subject != format!("tracks.{}", track.sensor_id) {
        return Err("sensor mismatch");
    }
    if ![
        track.range_m,
        track.azimuth_deg,
        track.elevation_deg,
        track.radial_velocity_mps,
        track.rcs_dbsm,
    ]
    .into_iter()
    .all(f32::is_finite)
    {
        return Err("nonfinite measurement");
    }
    Ok(track)
}
