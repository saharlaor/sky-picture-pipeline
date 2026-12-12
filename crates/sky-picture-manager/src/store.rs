use async_nats::Error;
use common::Track;
use redis::{Script, Value, aio::MultiplexedConnection};

#[derive(Debug, PartialEq)]
pub enum Outcome {
    Applied,
    Unchanged,
    Expired,
}

impl TryFrom<Value> for Outcome {
    type Error = Error;

    fn try_from(code: Value) -> Result<Self, Error> {
        match code {
            Value::Int(0) => Ok(Self::Unchanged),
            Value::Int(1) => Ok(Self::Applied),
            Value::Int(2) => Ok(Self::Expired),
            _ => Err("unexpected Redis script result".into()),
        }
    }
}

pub struct Store {
    db: MultiplexedConnection,
    script: Script,
}

impl Store {
    pub fn new(db: MultiplexedConnection) -> Self {
        Self {
            db,
            script: Script::new(include_str!("store.lua")),
        }
    }

    pub async fn write(&mut self, t: &Track) -> Result<Outcome, Error> {
        let result = self
            .script
            .key(format!("track:{}:{}", t.sensor_id, t.target_id))
            .arg(t.sensor_id)
            .arg(t.seq)
            .arg(t.timestamp_us)
            .arg(t.target_id)
            .arg(t.range_m)
            .arg(t.azimuth_deg)
            .arg(t.elevation_deg)
            .arg(t.radial_velocity_mps)
            .arg(t.rcs_dbsm)
            .arg(t.received_at_us)
            .invoke_async::<Value>(&mut self.db)
            .await?;
        Outcome::try_from(result)
    }
}
