-- Glue Data Catalog definitions for the telemetry lake. Run each statement separately in the
-- Athena query editor, workgroup "rust-telemetry". Column names/types mirror crates/sink/src/writer.rs.
--
-- Partition projection: instead of registering every dt/hour folder in Glue (with a crawler or
-- MSCK REPAIR), Athena computes the possible partitions from these rules at query time.
-- New data is queryable the moment the sink writes it, with no crawler cost or delay.

-- 1) Database (a namespace in the Glue Data Catalog)
CREATE DATABASE IF NOT EXISTS telemetry
COMMENT 'Vehicle telemetry lake written by the Rust sink';

-- 2) Valid readings: Parquet, partitioned by EVENT time
CREATE EXTERNAL TABLE IF NOT EXISTS telemetry.vehicles (
  event_id        string,
  vehicle_id      string,
  event_time      timestamp,
  lat             double,
  lon             double,
  speed_kmh       float,
  battery_pct     float,
  motor_temp_c    float,
  odometer_km     double,
  status          string,
  schema_version  int,
  kafka_partition int,
  kafka_offset    bigint,
  kafka_time      timestamp,
  ingest_time     timestamp
)
COMMENT 'One row per vehicle reading (at-least-once: dedupe on event_id)'
PARTITIONED BY (dt string, hour string)
STORED AS PARQUET
LOCATION 's3://rust-telemetry-lake-<ACCOUNT_ID>/vehicles/'
TBLPROPERTIES (
  'projection.enabled'          = 'true',
  'projection.dt.type'          = 'date',
  'projection.dt.format'        = 'yyyy-MM-dd',
  'projection.dt.range'         = '2026-12-01,NOW',
  'projection.dt.interval'      = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'projection.hour.type'        = 'integer',
  'projection.hour.range'       = '0,23',
  'projection.hour.digits'      = '2',
  'storage.location.template'   = 's3://rust-telemetry-lake-<ACCOUNT_ID>/vehicles/dt=${dt}/hour=${hour}/'
);

-- 3) Rejected messages: JSON lines, partitioned by arrival day
CREATE EXTERNAL TABLE IF NOT EXISTS telemetry.errors (
  kafka_partition int,
  kafka_offset    bigint,
  kafka_time_ms   bigint,
  `key`           string,
  error           string,
  raw             string,
  ingest_time_ms  bigint
)
COMMENT 'Messages the sink could not accept, with the reason and the raw payload'
PARTITIONED BY (dt string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://rust-telemetry-lake-<ACCOUNT_ID>/errors/'
TBLPROPERTIES (
  'projection.enabled'          = 'true',
  'projection.dt.type'          = 'date',
  'projection.dt.format'        = 'yyyy-MM-dd',
  'projection.dt.range'         = '2026-12-01,NOW',
  'projection.dt.interval'      = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template'   = 's3://rust-telemetry-lake-<ACCOUNT_ID>/errors/dt=${dt}/'
);
