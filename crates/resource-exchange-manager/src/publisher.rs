use async_nats::{
    ConnectOptions, Error, HeaderMap,
    jetstream::{
        self,
        stream::{Config, StorageType},
    },
};
use common::{Stats, Track};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};
use tokio::{
    sync::mpsc::Receiver,
    time::{sleep, timeout},
};
use tracing::{info, warn};

const LIMIT: Duration = Duration::from_secs(3);

async fn try_connect(url: &str) -> Result<jetstream::Context, Error> {
    // Let the outer loop own retries and recheck the stream after reconnect.
    let client = timeout(LIMIT, ConnectOptions::new().max_reconnects(1).connect(url)).await??;
    let context = jetstream::new(client);
    timeout(
        LIMIT,
        context.get_or_create_stream(Config {
            name: "TRACKS".into(),
            subjects: vec!["tracks.*".into()],
            storage: StorageType::File,
            max_age: Duration::from_secs(3600),
            max_bytes: 1024 * 1024 * 1024,
            ..Default::default()
        }),
    )
    .await??;
    info!("TRACKS ready");
    Ok(context)
}

async fn publish(context: &jetstream::Context, track: &Track, json: &[u8]) -> Result<(), Error> {
    let mut headers = HeaderMap::new();
    let id = format!("{}-{}-{}", track.sensor_id, track.seq, track.timestamp_us);
    headers.insert("Nats-Msg-Id", id.as_str());
    let subject = format!("tracks.{}", track.sensor_id);
    let ack = context
        .publish_with_headers(subject, headers, json.to_vec().into())
        .await?;
    ack.await?;
    Ok(())
}

async fn connect(url: &str) -> jetstream::Context {
    loop {
        match try_connect(url).await {
            Ok(context) => return context,
            Err(error) => warn!(%error, "JetStream unavailable, retrying"),
        }
        sleep(Duration::from_secs(1)).await;
    }
}

pub async fn run(url: &str, mut tracks: Receiver<Track>, stats: &Stats) -> Result<(), Error> {
    let mut context = connect(url).await;
    while let Some(track) = tracks.recv().await {
        let json = serde_json::to_vec(&track)?;
        loop {
            match timeout(LIMIT, publish(&context, &track, &json)).await {
                Ok(Ok(())) => break,
                Ok(Err(error)) => warn!(%error, "publish failed, retrying"),
                Err(_) => warn!("publish timed out, retrying"),
            }
            drop(context);
            sleep(Duration::from_secs(1)).await;
            context = connect(url).await;
        }
        stats.acked.fetch_add(1, Relaxed);
    }
    Ok(())
}
