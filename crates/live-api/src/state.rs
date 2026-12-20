//! In-memory fleet state: the latest valid reading per vehicle, plus a few running counters.
//! Pure (no Kafka, no HTTP) so it is unit-tested directly.

use std::collections::HashMap;

use serde::Serialize;
use telemetry_model::{VehicleStatus, VehicleTelemetry};

/// Battery below this is "low" on the dashboard.
pub const LOW_BATTERY_PCT: f32 = 20.0;
/// Same threshold as the "hot motors" Athena query.
pub const HOT_MOTOR_C: f32 = 55.0;
/// Hard cap so a misbehaving producer (millions of vehicle ids) cannot exhaust memory.
pub const MAX_VEHICLES: usize = 50_000;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Vehicle {
    pub id: String,
    pub lat: f64,
    pub lon: f64,
    pub status: &'static str,
    // f64 after rounding: an f32 like 98.6 would serialize as 98.5999984741211.
    pub speed_kmh: f64,
    pub battery_pct: f64,
    pub motor_temp_c: f64,
    pub ts_ms: i64,
}

#[derive(Debug, Default, Serialize, PartialEq)]
pub struct Stats {
    pub vehicles: usize,
    pub riding: usize,
    pub idle: usize,
    pub charging: usize,
    pub low_battery: usize,
    pub hot_motors: usize,
    pub avg_battery_pct: f64,
    pub avg_riding_speed_kmh: f64,
    pub events_per_sec: f64,
    pub events_total: u64,
    pub rejected_total: u64,
    pub out_of_order_total: u64,
    /// Age of the newest reading; large = the simulator (or Kafka) is not running.
    pub last_event_age_ms: Option<i64>,
}

#[derive(Default)]
pub struct Fleet {
    latest: HashMap<String, VehicleTelemetry>,
    events_total: u64,
    rejected_total: u64,
    out_of_order_total: u64,
    newest_ts_ms: Option<i64>,
    events_per_sec: f64,
    rate_base: Option<(i64, u64)>,
}

impl Fleet {
    /// Apply one Kafka message payload.
    pub fn apply(&mut self, payload: &[u8], now_ms: i64) {
        let event = match serde_json::from_slice::<VehicleTelemetry>(payload) {
            Ok(e) if e.validate(now_ms).is_ok() => e,
            _ => {
                self.rejected_total += 1;
                return;
            }
        };
        self.events_total += 1;
        self.newest_ts_ms = Some(self.newest_ts_ms.map_or(event.ts_ms, |t| t.max(event.ts_ms)));
        match self.latest.get(&event.vehicle_id) {
            // Late or duplicate reading: keep the newer one we already have.
            Some(current) if current.ts_ms >= event.ts_ms => self.out_of_order_total += 1,
            Some(_) => {
                self.latest.insert(event.vehicle_id.clone(), event);
            }
            None if self.latest.len() < MAX_VEHICLES => {
                self.latest.insert(event.vehicle_id.clone(), event);
            }
            None => self.rejected_total += 1,
        }
    }

    /// Called on a timer: events/s since the previous call.
    pub fn tick_rate(&mut self, now_ms: i64) {
        if let Some((t0, n0)) = self.rate_base {
            let secs = (now_ms - t0) as f64 / 1000.0;
            if secs > 0.0 {
                self.events_per_sec = (self.events_total - n0) as f64 / secs;
            }
        }
        self.rate_base = Some((now_ms, self.events_total));
    }

    /// Vehicles that reported within `stale_ms`, sorted by id (stable order for the client).
    pub fn vehicles(&self, now_ms: i64, stale_ms: i64) -> Vec<Vehicle> {
        let mut out: Vec<Vehicle> = self
            .latest
            .values()
            .filter(|v| now_ms - v.ts_ms <= stale_ms)
            .map(|v| Vehicle {
                id: v.vehicle_id.clone(),
                // 5 decimals is ~1 m: plenty for a map, and a smaller payload.
                lat: round_to(v.lat, 5),
                lon: round_to(v.lon, 5),
                status: v.status.as_str(),
                speed_kmh: round_to(v.speed_kmh.into(), 1),
                battery_pct: round_to(v.battery_pct.into(), 1),
                motor_temp_c: round_to(v.motor_temp_c.into(), 1),
                ts_ms: v.ts_ms,
            })
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    pub fn stats(&self, now_ms: i64, stale_ms: i64) -> Stats {
        let mut s = Stats {
            events_per_sec: (self.events_per_sec * 10.0).round() / 10.0,
            events_total: self.events_total,
            rejected_total: self.rejected_total,
            out_of_order_total: self.out_of_order_total,
            last_event_age_ms: self.newest_ts_ms.map(|t| (now_ms - t).max(0)),
            ..Stats::default()
        };
        let (mut battery_sum, mut speed_sum) = (0.0f64, 0.0f64);
        for v in self.latest.values().filter(|v| now_ms - v.ts_ms <= stale_ms) {
            s.vehicles += 1;
            battery_sum += f64::from(v.battery_pct);
            match v.status {
                VehicleStatus::Riding => {
                    s.riding += 1;
                    speed_sum += f64::from(v.speed_kmh);
                }
                VehicleStatus::Idle => s.idle += 1,
                VehicleStatus::Charging => s.charging += 1,
            }
            s.low_battery += usize::from(v.battery_pct < LOW_BATTERY_PCT);
            s.hot_motors += usize::from(v.motor_temp_c > HOT_MOTOR_C);
        }
        if s.vehicles > 0 {
            s.avg_battery_pct = round_to(battery_sum / s.vehicles as f64, 1);
        }
        if s.riding > 0 {
            s.avg_riding_speed_kmh = round_to(speed_sum / s.riding as f64, 1);
        }
        s
    }
}

fn round_to(x: f64, decimals: i32) -> f64 {
    let f = 10f64.powi(decimals);
    (x * f).round() / f
}

#[cfg(test)]
mod tests {
    use super::*;
    use telemetry_model::SCHEMA_VERSION;

    fn reading(id: &str, ts_ms: i64, status: VehicleStatus, battery: f32, temp: f32) -> Vec<u8> {
        serde_json::to_vec(&VehicleTelemetry {
            schema_version: SCHEMA_VERSION,
            event_id: format!("{id}-{ts_ms}"),
            vehicle_id: id.into(),
            ts_ms,
            lat: 44.43,
            lon: 26.10,
            speed_kmh: if status == VehicleStatus::Riding { 20.0 } else { 0.0 },
            battery_pct: battery,
            motor_temp_c: temp,
            odometer_km: 1.0,
            status,
        })
        .unwrap()
    }

    #[test]
    fn keeps_newest_reading_and_ignores_late_ones() {
        let mut f = Fleet::default();
        let now = 1_000_000;
        f.apply(&reading("a", now - 1000, VehicleStatus::Idle, 50.0, 30.0), now);
        f.apply(&reading("a", now - 5000, VehicleStatus::Riding, 90.0, 30.0), now); // late
        f.apply(&reading("a", now - 1000, VehicleStatus::Riding, 90.0, 30.0), now); // duplicate time
        let v = f.vehicles(now, 60_000);
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].status, "idle");
        assert_eq!(f.stats(now, 60_000).out_of_order_total, 2);
    }

    #[test]
    fn rejects_garbage_and_counts_it() {
        let mut f = Fleet::default();
        f.apply(b"not json", 1_000_000);
        f.apply(
            &reading("a", 1_000_000 + 10 * 60 * 1000, VehicleStatus::Idle, 50.0, 30.0),
            1_000_000,
        ); // future
        assert_eq!(f.stats(1_000_000, 60_000).rejected_total, 2);
        assert!(f.vehicles(1_000_000, 60_000).is_empty());
    }

    #[test]
    fn stats_count_statuses_and_alerts_and_drop_stale_vehicles() {
        let mut f = Fleet::default();
        let now = 10_000_000;
        f.apply(&reading("a", now - 1000, VehicleStatus::Riding, 10.0, 60.0), now);
        f.apply(&reading("b", now - 1000, VehicleStatus::Charging, 30.0, 25.0), now);
        f.apply(&reading("c", now - 120_000, VehicleStatus::Idle, 80.0, 25.0), now); // stale
        let s = f.stats(now, 60_000);
        assert_eq!((s.vehicles, s.riding, s.charging, s.idle), (2, 1, 1, 0));
        assert_eq!((s.low_battery, s.hot_motors), (1, 1));
        assert_eq!(s.avg_battery_pct, 20.0);
        assert_eq!(s.avg_riding_speed_kmh, 20.0);
        assert_eq!(s.last_event_age_ms, Some(1000));
    }

    #[test]
    fn numbers_are_rounded_for_clean_json() {
        let mut f = Fleet::default();
        f.apply(&reading("a", 1_000, VehicleStatus::Idle, 98.6, 30.0), 2_000);
        let json = serde_json::to_string(&f.vehicles(2_000, 60_000)).unwrap();
        assert!(json.contains("\"battery_pct\":98.6,"), "{json}");
    }

    #[test]
    fn rate_is_events_per_second_between_ticks() {
        let mut f = Fleet::default();
        f.tick_rate(0);
        for i in 0..10 {
            f.apply(
                &reading(&format!("v{i}"), 1_000, VehicleStatus::Idle, 50.0, 30.0),
                2_000,
            );
        }
        f.tick_rate(2_000);
        assert_eq!(f.stats(2_000, 60_000).events_per_sec, 5.0);
    }
}
