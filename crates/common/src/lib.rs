use std::sync::atomic::{AtomicBool, AtomicU64};

#[derive(Debug, PartialEq, serde::Serialize)]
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
