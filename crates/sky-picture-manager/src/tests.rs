use super::*;
use async_nats::jetstream::consumer::Info;
use redis::AsyncCommands;
use std::collections::HashMap;
use store::Outcome;

fn sample() -> common::Track {
    common::Track {
        sensor_id: 7,
        target_id: 42,
        seq: 1,
        timestamp_us: 1 << 53,
        range_m: 123.5,
        azimuth_deg: 10.5,
        elevation_deg: 4.0,
        radial_velocity_mps: -10.0,
        rcs_dbsm: -2.25,
        received_at_us: (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1000) as u64,
    }
}

#[test]
fn unexpected_script_reply_is_an_error() {
    assert!(Outcome::try_from(redis::Value::Double(1.5)).is_err());
    assert!(Outcome::try_from(redis::Value::Nil).is_err());
    assert!(Outcome::try_from(redis::Value::Int(3)).is_err());
    assert!(Outcome::try_from(redis::Value::Int(-1)).is_err());
}

#[tokio::test]
#[ignore = "requires a loopback TCP listener"]
async fn stalled_reconnect_closes_after_client_drop() {
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    let handshake = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket
            .write_all(b"INFO {\"version\":\"2.10.0\"}\r\n")
            .await
            .unwrap();
        let mut lines = BufReader::new(&mut socket).lines();
        assert!(
            lines
                .next_line()
                .await
                .unwrap()
                .unwrap()
                .starts_with("CONNECT ")
        );
        assert_eq!(lines.next_line().await.unwrap().as_deref(), Some("PING"));
        socket.write_all(b"PONG\r\n").await.unwrap();
        socket
    };
    let (client, socket) = timeout(LIMIT, async {
        tokio::join!(nats_options().connect(url), handshake)
    })
    .await
    .expect("initial handshake stalled");
    let client = client.unwrap();
    drop(socket);

    // Accept the reconnect but withhold INFO. The handler now owns the
    // socket even if the application abandons its session.
    let (mut stalled, _) = timeout(LIMIT, listener.accept())
        .await
        .expect("no reconnect")
        .unwrap();
    drop(client);
    let mut byte = [0];
    let count = timeout(LIMIT, stalled.read(&mut byte))
        .await
        .expect("reconnect socket outlived the handshake deadline")
        .unwrap();
    assert_eq!(count, 0, "expected EOF before any client data");
}

async fn disposable(key: &str) -> redis::aio::MultiplexedConnection {
    let mut db = redis::Client::open(std::env::var("SPM_TEST_REDIS_URL").unwrap())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    assert!(
        !db.exists::<_, bool>(key).await.unwrap(),
        "use a fresh test Redis"
    );
    db
}

#[tokio::test]
#[ignore = "requires disposable Redis"]
async fn redis_contract() {
    let key = "track:7:42";
    let mut db = disposable(key).await;
    let mut store = Store::new(db.clone());
    let mut t = sample();
    assert_eq!(store.write(&t).await.unwrap(), Outcome::Applied);
    t.timestamp_us += 1;
    t.seq += 1;
    assert_eq!(store.write(&t).await.unwrap(), Outcome::Applied);
    let fields: HashMap<String, String> = db.hgetall(key).await.unwrap();
    let json = serde_json::to_value(&t).unwrap();
    assert_eq!(fields.len(), 10);
    for (name, value) in json.as_object().unwrap() {
        if value.is_f64() {
            assert_eq!(
                fields[name].parse::<f32>().unwrap(),
                value.as_f64().unwrap() as f32
            );
        } else {
            assert_eq!(fields[name], value.to_string());
        }
    }
    db.expire::<_, bool>(key, 10).await.unwrap();
    t.seq += 1;
    for timestamp in [t.timestamp_us, t.timestamp_us - 1, 999] {
        t.timestamp_us = timestamp;
        assert_eq!(store.write(&t).await.unwrap(), Outcome::Unchanged);
        assert!(db.pttl::<_, i64>(key).await.unwrap() <= 10000);
        assert_eq!(
            db.hgetall::<_, HashMap<String, String>>(key).await.unwrap(),
            fields
        );
    }
    t.timestamp_us = u64::MAX;
    assert_eq!(store.write(&t).await.unwrap(), Outcome::Applied);
    assert!((29000..=30000).contains(&db.pttl::<_, i64>(key).await.unwrap()));
    tokio::time::sleep(std::time::Duration::from_secs(31)).await;
    assert!(!db.exists::<_, bool>(key).await.unwrap());
    assert_eq!(store.write(&t).await.unwrap(), Outcome::Expired);
    assert!(!db.exists::<_, bool>(key).await.unwrap());
}

#[test]
fn reject_positional_json_instead_of_track_object() {
    assert!(decode("tracks.7", b"[7,1,123,42,1,2,3,4,5,456]").is_err());
}

#[test]
fn validate_payload_and_subject() {
    let t = sample();
    let bytes = serde_json::to_vec(&t).unwrap();
    assert_eq!(decode("tracks.7", &bytes).unwrap(), t);
    for subject in ["tracks.8", "tracks.07", "tracks.7.extra", "other.7"] {
        assert!(decode(subject, &bytes).is_err());
    }
    assert!(decode("tracks.7", b"{}").is_err());
    let mut invalid = serde_json::to_value(t).unwrap();
    invalid["range_m"] = serde_json::json!(1e100);
    assert!(decode("tracks.7", &serde_json::to_vec(&invalid).unwrap()).is_err());
}

async fn observe(consumer: &mut PullConsumer, ready: impl Fn(&Info) -> bool) -> Info {
    timeout(Duration::from_secs(12), async {
        loop {
            let info = consumer.info().await.unwrap();
            if ready(info) {
                return info.clone();
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("consumer did not reach expected state")
}

#[tokio::test]
#[ignore = "requires empty disposable JetStream and Redis"]
async fn durable_delivery() {
    let key = "track:7:43";
    let mut db = disposable(key).await;
    let url = env::var("SPM_TEST_NATS_URL").unwrap();
    let redis_url = env::var("SPM_TEST_REDIS_URL").unwrap();
    let client = async_nats::connect(&url).await.unwrap();
    let mut terminated = client
        .subscribe("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.TRACKS.sky-picture-manager")
        .await
        .unwrap();
    let js = jetstream::new(client);
    assert!(
        js.stream_names().next().await.is_none(),
        "use an empty test JetStream"
    );
    let stream = js
        .create_stream(jetstream::stream::Config {
            name: "TRACKS".into(),
            subjects: vec!["tracks.*".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let mut t = sample();
    t.target_id = 43;
    let publish =
        |track: &common::Track| js.publish("tracks.7", serde_json::to_vec(track).unwrap().into());
    publish(&t).await.unwrap().await.unwrap();
    let first = tokio::spawn(run(url.clone(), redis_url.clone()));
    let mut consumer: PullConsumer = timeout(Duration::from_secs(6), async {
        loop {
            if let Ok(c) = stream.get_consumer("sky-picture-manager").await {
                break c;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let initial = observe(&mut consumer, |i| i.ack_floor.stream_sequence == 1).await;
    assert_eq!(
        db.hget::<_, _, u64>(key, "timestamp_us").await.unwrap(),
        t.timestamp_us
    );
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    // Let any previous one-second pull expire. Simulate a crash between
    // committing the hash and sending its ACK, then restart the manager.
    sleep(Duration::from_millis(1100)).await;
    t.timestamp_us += 1;
    publish(&t).await.unwrap().await.unwrap();
    let mut batch = consumer
        .batch()
        .max_messages(1)
        .expires(Duration::from_secs(1))
        .messages()
        .await
        .unwrap();
    let delivery = batch.next().await.unwrap().unwrap();
    let replay = decode(&delivery.subject, &delivery.payload).unwrap();
    assert_eq!(replay, t);
    assert_eq!(
        Store::new(db.clone()).write(&replay).await.unwrap(),
        Outcome::Applied
    );
    drop(delivery);
    db.expire::<_, bool>(key, 20).await.unwrap();
    let second = tokio::spawn(run(url, redis_url));
    let resumed = observe(&mut consumer, |i| i.ack_floor.stream_sequence == 2).await;
    assert_eq!(resumed.created, initial.created);
    assert_eq!(resumed.delivered.consumer_sequence, 3);
    assert!((1..=20000).contains(&db.pttl::<_, i64>(key).await.unwrap()));

    // A wrong-type key forces HGET to fail until we remove our test value.
    db.set_ex::<_, _, ()>(key, "wrong type", 60).await.unwrap();
    t.timestamp_us += 1;
    publish(&t).await.unwrap().await.unwrap();
    let pending = observe(&mut consumer, |i| i.delivered.consumer_sequence >= 5).await;
    assert_eq!(pending.created, initial.created);
    assert_eq!(pending.ack_floor.stream_sequence, 2);
    assert_eq!(pending.num_ack_pending, 1);
    assert_eq!(pending.num_redelivered, 1);
    db.del::<_, ()>(key).await.unwrap();
    observe(&mut consumer, |i| i.ack_floor.stream_sequence == 3).await;
    assert_eq!(
        db.hget::<_, _, u64>(key, "timestamp_us").await.unwrap(),
        t.timestamp_us
    );
    js.publish("tracks.7", "bad".into())
        .await
        .unwrap()
        .await
        .unwrap();
    js.publish("tracks.8", serde_json::to_vec(&t).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    observe(&mut consumer, |i| i.ack_floor.stream_sequence == 5).await;
    for _ in 0..2 {
        timeout(Duration::from_secs(3), terminated.next())
            .await
            .unwrap()
            .expect("missing Term advisory");
    }
    second.abort();
}
