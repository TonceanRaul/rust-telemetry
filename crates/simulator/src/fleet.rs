//! A simple but believable scooter fleet: vehicles idle, ride around the city, drain their
//! battery, go charging, and heat up while riding. Good enough that charts look real.

use rand::Rng;
use telemetry_model::{VehicleStatus, VehicleTelemetry, SCHEMA_VERSION};

/// Bucharest city centre; vehicles stay within RADIUS_M of it.
const CENTER: (f64, f64) = (44.4268, 26.1025);
const RADIUS_M: f64 = 8_000.0;
const M_PER_DEG_LAT: f64 = 111_320.0;

struct Vehicle {
    id: String,
    lat: f64,
    lon: f64,
    heading: f64,
    speed: f32,
    battery: f32,
    temp: f32,
    odo: f64,
    status: VehicleStatus,
    last_ms: i64,
}

pub struct Fleet {
    vehicles: Vec<Vehicle>,
    cursor: usize,
}

impl Fleet {
    pub fn new(n: usize, now_ms: i64, rng: &mut impl Rng) -> Self {
        let vehicles = (0..n.max(1))
            .map(|i| {
                let r = RADIUS_M * rng.gen::<f64>().sqrt();
                let a = rng.gen_range(0.0..std::f64::consts::TAU);
                let (lat, lon) = offset(CENTER.0, CENTER.1, r * a.cos(), r * a.sin());
                Vehicle {
                    id: format!("scooter-{i:04}"),
                    lat,
                    lon,
                    heading: rng.gen_range(0.0..std::f64::consts::TAU),
                    speed: 0.0,
                    battery: rng.gen_range(30.0..100.0),
                    temp: 22.0,
                    odo: rng.gen_range(0.0..5_000.0),
                    status: VehicleStatus::Idle,
                    last_ms: now_ms,
                }
            })
            .collect();
        Self { vehicles, cursor: 0 }
    }

    /// Round-robin over vehicles so each one reports at roughly rate / vehicles Hz.
    pub fn next_event(&mut self, now_ms: i64, rng: &mut impl Rng) -> VehicleTelemetry {
        let i = self.cursor;
        self.cursor = (i + 1) % self.vehicles.len();
        let v = &mut self.vehicles[i];
        v.step(now_ms, rng);
        VehicleTelemetry {
            schema_version: SCHEMA_VERSION,
            event_id: uuid::Uuid::new_v4().to_string(),
            vehicle_id: v.id.clone(),
            ts_ms: now_ms,
            lat: v.lat,
            lon: v.lon,
            speed_kmh: v.speed,
            battery_pct: v.battery,
            motor_temp_c: v.temp,
            odometer_km: v.odo,
            status: v.status,
        }
    }
}

impl Vehicle {
    fn step(&mut self, now_ms: i64, rng: &mut impl Rng) {
        let dt = ((now_ms - self.last_ms).max(0) as f64 / 1000.0).min(60.0);
        self.last_ms = now_ms;
        let chance = |per_sec: f64| (per_sec * dt).clamp(0.0, 1.0);

        match self.status {
            VehicleStatus::Idle => {
                self.speed = 0.0;
                if self.battery < 20.0 {
                    self.status = VehicleStatus::Charging;
                } else if rng.gen_bool(chance(0.05)) {
                    self.status = VehicleStatus::Riding;
                    self.heading = rng.gen_range(0.0..std::f64::consts::TAU);
                    self.speed = rng.gen_range(8.0..15.0);
                }
            }
            VehicleStatus::Riding => {
                self.speed = (self.speed + rng.gen_range(-3.0f32..3.0)).clamp(5.0, 28.0);
                self.heading += rng.gen_range(-0.3..0.3);
                self.drive(dt);
                self.battery -= 0.08 * dt as f32;
                if self.battery <= 15.0 || rng.gen_bool(chance(0.02)) {
                    self.status = VehicleStatus::Idle;
                    self.speed = 0.0;
                }
            }
            VehicleStatus::Charging => {
                self.speed = 0.0;
                self.battery += 0.5 * dt as f32;
                if self.battery >= 95.0 {
                    self.status = VehicleStatus::Idle;
                }
            }
        }
        self.battery = self.battery.clamp(0.0, 100.0);

        // Motor temperature drifts towards a target with a ~30 s time constant.
        let target = match self.status {
            VehicleStatus::Riding => 30.0 + self.speed * 1.2,
            VehicleStatus::Charging => 35.0,
            VehicleStatus::Idle => 22.0,
        };
        let k = 1.0 - (-dt / 30.0).exp() as f32;
        self.temp += (target - self.temp) * k + rng.gen_range(-0.2f32..0.2);
    }

    fn drive(&mut self, dt: f64) {
        let d = self.speed as f64 / 3.6 * dt; // metres
        let (lat, lon) = offset(self.lat, self.lon, d * self.heading.cos(), d * self.heading.sin());
        self.lat = lat;
        self.lon = lon;
        self.odo += d / 1000.0;
        // Keep the fleet in town: if we drift too far, head back to the centre.
        let north = (CENTER.0 - self.lat) * M_PER_DEG_LAT;
        let east = (CENTER.1 - self.lon) * M_PER_DEG_LAT * self.lat.to_radians().cos();
        if north.hypot(east) > RADIUS_M {
            self.heading = east.atan2(north);
        }
    }
}

/// Move a point by (north, east) metres. Flat-earth approximation, fine at city scale.
fn offset(lat: f64, lon: f64, north_m: f64, east_m: f64) -> (f64, f64) {
    let lat2 = lat + north_m / M_PER_DEG_LAT;
    let lon2 = lon + east_m / (M_PER_DEG_LAT * lat.to_radians().cos());
    (lat2, lon2)
}
