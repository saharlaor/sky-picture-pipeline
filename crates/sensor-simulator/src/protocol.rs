pub struct Detection {
    pub sensor_id: u16,
    pub seq: u32,
    pub timestamp_us: u64,
    pub target_id: u32,
    pub range_m: f32,
    pub azimuth_deg: f32,
    pub elevation_deg: f32,
    pub radial_velocity_mps: f32,
    pub rcs_dbsm: f32,
}

impl Detection {
    pub fn encode(&self) -> [u8; 50] {
        let mut frame = [0; 50];
        frame[..8].copy_from_slice(&[0x53, 0x50, 1, 1, 0, 0, 0, 38]);
        frame[8..10].copy_from_slice(&self.sensor_id.to_be_bytes());
        frame[10..14].copy_from_slice(&self.seq.to_be_bytes());
        frame[14..22].copy_from_slice(&self.timestamp_us.to_be_bytes());
        frame[22..26].copy_from_slice(&self.target_id.to_be_bytes());
        frame[26..30].copy_from_slice(&self.range_m.to_be_bytes());
        frame[30..34].copy_from_slice(&self.azimuth_deg.to_be_bytes());
        frame[34..38].copy_from_slice(&self.elevation_deg.to_be_bytes());
        frame[38..42].copy_from_slice(&self.radial_velocity_mps.to_be_bytes());
        frame[42..46].copy_from_slice(&self.rcs_dbsm.to_be_bytes());
        let crc = crc32fast::hash(&frame[..46]);
        frame[46..].copy_from_slice(&crc.to_be_bytes());
        frame
    }
}

pub fn heartbeat(sensor_id: u16, timestamp_us: u64) -> [u8; 22] {
    let mut frame = [0; 22];
    frame[..8].copy_from_slice(&[0x53, 0x50, 1, 2, 0, 0, 0, 10]);
    frame[8..10].copy_from_slice(&sensor_id.to_be_bytes());
    frame[10..18].copy_from_slice(&timestamp_us.to_be_bytes());
    let crc = crc32fast::hash(&frame[..18]);
    frame[18..].copy_from_slice(&crc.to_be_bytes());
    frame
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_python_frames() {
        // Python struct.pack(">HBBI", ...) + payload (">HIQIfffff" or ">HQ"),
        // followed by struct.pack(">I", zlib.crc32(header + payload)).
        let timestamp_us = 0x0102030405060708;
        let detection = Detection {
            sensor_id: 3,
            seq: 0x12345678,
            timestamp_us,
            target_id: 17,
            range_m: 1234.5,
            azimuth_deg: 67.25,
            elevation_deg: -8.5,
            radial_velocity_mps: -42.75,
            rcs_dbsm: 12.125,
        };
        assert_eq!(
            detection.encode(),
            [
                0x53, 0x50, 0x01, 0x01, 0x00, 0x00, 0x00, 0x26, 0x00, 0x03, 0x12, 0x34, 0x56, 0x78,
                0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x00, 0x00, 0x00, 0x11, 0x44, 0x9a,
                0x50, 0x00, 0x42, 0x86, 0x80, 0x00, 0xc1, 0x08, 0x00, 0x00, 0xc2, 0x2b, 0x00, 0x00,
                0x41, 0x42, 0x00, 0x00, 0x09, 0xc5, 0x7d, 0xfd,
            ]
        );
        assert_eq!(
            heartbeat(5, timestamp_us),
            [
                0x53, 0x50, 0x01, 0x02, 0x00, 0x00, 0x00, 0x0a, 0x00, 0x05, 0x01, 0x02, 0x03, 0x04,
                0x05, 0x06, 0x07, 0x08, 0xa7, 0x9a, 0xa8, 0xb9,
            ]
        );
    }
}
