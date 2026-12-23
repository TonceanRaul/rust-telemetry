-- Example analytics over the telemetry lake (Athena, workgroup "rust-telemetry", database "telemetry").
-- Run one at a time. After each, look at "Data scanned" under the results: that is what you pay for.

-- 1) Data overview per event hour. Rows vs unique events shows the at-least-once duplicates.
SELECT dt, hour,
       count(*)                   AS rows,
       count(DISTINCT event_id)   AS unique_events,
       count(DISTINCT vehicle_id) AS vehicles
FROM telemetry.vehicles
GROUP BY dt, hour
ORDER BY dt, hour;

-- 2) Partition pruning: same question, but only today. Compare "Data scanned" with query 1.
SELECT status, count(*) AS readings, round(avg(speed_kmh), 1) AS avg_kmh
FROM telemetry.vehicles
WHERE dt = cast(current_date AS varchar)
GROUP BY status;

-- 3) A de-duplicated view: one row per event_id (keeps the first copy written).
--    Views live in the Glue Data Catalog like tables; dashboards should query this, not the raw table.
CREATE OR REPLACE VIEW telemetry.vehicles_dedup AS
SELECT event_id, vehicle_id, event_time, lat, lon, speed_kmh, battery_pct, motor_temp_c,
       odometer_km, status, kafka_time, ingest_time, dt, hour
FROM (
  SELECT v.*, row_number() OVER (PARTITION BY event_id ORDER BY ingest_time, kafka_offset) AS rn
  FROM telemetry.vehicles v
)
WHERE rn = 1;

-- 4) Fleet "right now": the latest reading per scooter, lowest battery first.
SELECT vehicle_id,
       max(event_time)                     AS last_seen,
       max_by(status, event_time)          AS status,
       round(max_by(battery_pct, event_time), 1) AS battery_pct,
       round(max_by(lat, event_time), 5)   AS lat,
       round(max_by(lon, event_time), 5)   AS lon
FROM telemetry.vehicles_dedup
WHERE dt = cast(current_date AS varchar)
GROUP BY vehicle_id
ORDER BY battery_pct
LIMIT 20;

-- 5) Fleet activity in 5-minute buckets (a time series you could chart).
SELECT from_unixtime(floor(to_unixtime(event_time) / 300) * 300) AS bucket_utc,
       count_if(status = 'riding')   AS riding,
       count_if(status = 'idle')     AS idle,
       count_if(status = 'charging') AS charging,
       round(avg(motor_temp_c), 1)   AS avg_motor_temp
FROM telemetry.vehicles_dedup
WHERE dt = cast(current_date AS varchar)
GROUP BY 1
ORDER BY 1 DESC
LIMIT 24;

-- 6) Health alert candidates: motors running hot while riding.
SELECT vehicle_id, count(*) AS hot_readings, round(max(motor_temp_c), 1) AS max_temp_c
FROM telemetry.vehicles_dedup
WHERE dt = cast(current_date AS varchar) AND status = 'riding' AND motor_temp_c > 55
GROUP BY vehicle_id
ORDER BY hot_readings DESC
LIMIT 20;

-- 7) How late is late? Delay between the reading (event time) and arrival in Kafka.
SELECT CASE
         WHEN delay_s < 1     THEN 'a: < 1 s'
         WHEN delay_s < 60    THEN 'b: 1 s - 1 min'
         WHEN delay_s < 3600  THEN 'c: 1 min - 1 h'
         ELSE                      'd: > 1 h'
       END AS arrival_delay,
       count(*) AS readings
FROM (
  SELECT date_diff('second', event_time, kafka_time) AS delay_s
  FROM telemetry.vehicles
  WHERE dt = cast(current_date AS varchar)
)
GROUP BY 1
ORDER BY 1;

-- 8) Why were messages rejected? (the dead-letter data)
SELECT regexp_extract(error, '^[^:(]+') AS error_kind,
       count(*)                         AS messages,
       min(from_unixtime(kafka_time_ms / 1000)) AS first_seen,
       max(from_unixtime(kafka_time_ms / 1000)) AS last_seen
FROM telemetry.errors
WHERE dt = cast(current_date AS varchar)
GROUP BY 1
ORDER BY messages DESC;

-- 9) Replay check: does a replay (deploy/fleet.ps1 replay) match the live lake exactly?
--    Replace demo-1 with your replay id. Rows are matched on Kafka partition + offset + event id,
--    within the replay's offset and time range. Expect only_in_replay = 0 and only_in_live = 0.
WITH r AS (
  SELECT kafka_partition AS p, kafka_offset AS o, event_id, kafka_time AS t
  FROM telemetry.replays
  WHERE replay_id = 'demo-1'
),
b AS (
  SELECT p, min(o) AS lo, max(o) AS hi, min(t) AS t_lo, max(t) AS t_hi FROM r GROUP BY p
),
l AS (
  SELECT v.kafka_partition AS p, v.kafka_offset AS o, v.event_id
  FROM telemetry.vehicles v
  JOIN b ON v.kafka_partition = b.p AND v.kafka_offset BETWEEN b.lo AND b.hi
        AND v.kafka_time BETWEEN b.t_lo AND b.t_hi
  WHERE v.dt >= cast(current_date - interval '1' day AS varchar)
    AND "$path" LIKE '%/ecs-p%'
)
SELECT
  (SELECT count(*) FROM r) AS replay_rows,
  (SELECT count(*) FROM l) AS live_rows,
  (SELECT count(*) FROM r LEFT JOIN l ON r.p = l.p AND r.o = l.o AND r.event_id = l.event_id
    WHERE l.o IS NULL) AS only_in_replay,
  (SELECT count(*) FROM l LEFT JOIN r ON r.p = l.p AND r.o = l.o AND r.event_id = l.event_id
    WHERE r.o IS NULL) AS only_in_live;

-- 10) Compaction check: raw lake vs Iceberg table, per hour. Expect missing = 0 for every hour.
--     (raw_rows is higher than raw_events: at-least-once duplicates, which compaction removes.)
WITH raw AS (
  SELECT dt, hour, count(*) AS raw_rows, count(DISTINCT event_id) AS raw_events, count(DISTINCT "$path") AS raw_files
  FROM telemetry.vehicles
  WHERE dt >= cast(current_date - interval '1' day AS varchar)
  GROUP BY dt, hour
),
compacted AS (
  SELECT dt, hour, count(*) AS rows, count(DISTINCT "$path") AS files
  FROM telemetry.vehicles_compacted
  WHERE dt >= cast(current_date - interval '1' day AS varchar)
  GROUP BY dt, hour
)
SELECT c.dt, c.hour, r.raw_files, c.files, r.raw_rows, r.raw_events, c.rows, r.raw_events - c.rows AS missing
FROM compacted c JOIN raw r ON r.dt = c.dt AND r.hour = c.hour
ORDER BY c.dt, c.hour;
