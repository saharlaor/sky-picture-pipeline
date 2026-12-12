use std::sync::atomic::{AtomicBool, AtomicU64};

#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Track {
    pub sensor_id: u16,
    pub seq: u32,
    pub timestamp_us: u64,
    pub target_id: u32,
    pub range_m: f32,
    pub azimuth_deg: f32,
    pub elevation_deg: f32,
    pub radial_velocity_mps: f32,
    pub rcs_dbsm: f32,
    pub received_at_us: u64,
}

pub struct Detection {
    pub payload: [u8; 38],
    pub received_at_us: u64,
}

#[derive(Default)]
pub struct Stats {
    pub detections: AtomicU64,
    pub heartbeats: AtomicU64,
    pub bad_crc: AtomicU64,
    pub nonfinite: AtomicU64,
    pub acked: AtomicU64,
}

#[derive(Default)]
pub struct State {
    pub stopping: AtomicBool,
    pub stats: Stats,
}

#[cfg(test)]
mod tests {
    use super::Track;

    #[test]
    fn track_round_trips_phase_1_json() {
        let json = serde_json::json!({
            "sensor_id": 7,
            "seq": 123456,
            "timestamp_us": 1700000000123456_u64,
            "target_id": 42,
            "range_m": 1250.5,
            "azimuth_deg": 90.25,
            "elevation_deg": 12.75,
            "radial_velocity_mps": -35.5,
            "rcs_dbsm": -3.25,
            "received_at_us": 1700000000123789_u64
        });
        let expected = Track {
            sensor_id: 7,
            seq: 123456,
            timestamp_us: 1700000000123456,
            target_id: 42,
            range_m: 1250.5,
            azimuth_deg: 90.25,
            elevation_deg: 12.75,
            radial_velocity_mps: -35.5,
            rcs_dbsm: -3.25,
            received_at_us: 1700000000123789,
        };

        let track: Track = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(track, expected);
        assert_eq!(serde_json::to_value(track).unwrap(), json);
    }
}
