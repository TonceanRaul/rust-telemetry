//! The telemetry event contract shared by the producer (simulator) and the consumer (sink).
//!
//! Events are JSON on the wire (easy to inspect with any Kafka tool) and columnar Parquet at rest.
//! Unknown fields are ignored on read so producers can add fields without breaking older sinks;
//! breaking changes bump `schema_version`, which the sink rejects into the error path.

use serde::{Deserialize, Serialize};

pub const SCHEMA_VERSION: u16 = 1;
pub const DEFAULT_TOPIC: &str = "telemetry.vehicles";

/// How far in the future an event timestamp may be before we treat the device clock as broken.
pub const MAX_CLOCK_SKEW_MS: i64 = 5 * 60 * 1000;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VehicleStatus {
    Idle,
    Riding,
    Charging,
}

impl VehicleStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Riding => "riding",
            Self::Charging => "charging",
        }
    }
}

/// One reading from one vehicle.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VehicleTelemetry {
    pub schema_version: u16,
    /// Unique per reading; lets consumers de-duplicate (delivery is at-least-once end to end).
    pub event_id: String,
    pub vehicle_id: String,
    /// Event time: when the reading was taken on the vehicle (epoch millis, UTC).
    /// Not the Kafka timestamp, which is when it reached the broker.
    pub ts_ms: i64,
    pub lat: f64,
    pub lon: f64,
    pub speed_kmh: f32,
    pub battery_pct: f32,
    pub motor_temp_c: f32,
    pub odometer_km: f64,
    pub status: VehicleStatus,
}

impl VehicleTelemetry {
    /// Semantic checks beyond "it parsed". `now_ms` is passed in so this stays pure and testable.
    pub fn validate(&self, now_ms: i64) -> Result<(), String> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(format!("unsupported schema_version {}", self.schema_version));
        }
        if self.event_id.is_empty() || self.vehicle_id.is_empty() {
            return Err("event_id and vehicle_id must be non-empty".into());
        }
        if !(self.lat.is_finite() && (-90.0..=90.0).contains(&self.lat))
            || !(self.lon.is_finite() && (-180.0..=180.0).contains(&self.lon))
        {
            return Err(format!("invalid coordinates ({}, {})", self.lat, self.lon));
        }
        if !(self.battery_pct.is_finite() && (0.0..=100.0).contains(&self.battery_pct)) {
            return Err(format!("battery_pct out of range: {}", self.battery_pct));
        }
        if !(self.speed_kmh.is_finite() && (0.0..=150.0).contains(&self.speed_kmh)) {
            return Err(format!("speed_kmh out of range: {}", self.speed_kmh));
        }
        if !(self.motor_temp_c.is_finite() && (-40.0..=150.0).contains(&self.motor_temp_c)) {
            return Err(format!("motor_temp_c out of range: {}", self.motor_temp_c));
        }
        if !(self.odometer_km.is_finite() && self.odometer_km >= 0.0) {
            return Err(format!("odometer_km invalid: {}", self.odometer_km));
        }
        if self.ts_ms <= 0 || self.ts_ms > now_ms + MAX_CLOCK_SKEW_MS {
            return Err(format!("event time {} is invalid or in the future", self.ts_ms));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_766_000_000_000;

    fn sample() -> VehicleTelemetry {
        VehicleTelemetry {
            schema_version: SCHEMA_VERSION,
            event_id: "e1".into(),
            vehicle_id: "scooter-0001".into(),
            ts_ms: NOW,
            lat: 44.43,
            lon: 26.10,
            speed_kmh: 18.5,
            battery_pct: 77.0,
            motor_temp_c: 41.0,
            odometer_km: 1234.5,
            status: VehicleStatus::Riding,
        }
    }

    #[test]
    fn json_round_trip_and_unknown_fields_are_ignored() {
        let ev = sample();
        let mut v: serde_json::Value = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["status"], "riding");
        v["firmware"] = "2.1.0".into(); // a field added by a newer producer
        let back: VehicleTelemetry = serde_json::from_value(v).unwrap();
        assert_eq!(back, ev);
    }

    #[test]
    fn validation_rejects_bad_values() {
        assert!(sample().validate(NOW).is_ok());
        let mut e = sample();
        e.battery_pct = 250.0;
        assert!(e.validate(NOW).is_err());
        let mut e = sample();
        e.schema_version = 99;
        assert!(e.validate(NOW).is_err());
        let mut e = sample();
        e.ts_ms = NOW + MAX_CLOCK_SKEW_MS + 1;
        assert!(e.validate(NOW).is_err());
        let mut e = sample();
        e.ts_ms = NOW - 3 * 3_600_000; // late but valid
        assert!(e.validate(NOW).is_ok());
    }
}
