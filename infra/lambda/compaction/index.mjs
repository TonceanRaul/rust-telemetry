// Hourly compaction: copies each finished hour of the raw lake (about 1,400 small Parquet files)
// into the Iceberg table telemetry.vehicles_compacted as one or two large files.
//
// Athena does the work; this function only decides which hours are due and checks the result.
//   - MERGE on event_id makes it idempotent: running an hour twice, or after a crash half-way, adds
//     nothing twice. It also drops the duplicates of at-least-once delivery.
//   - Iceberg commits are atomic: a query sees an hour before or after compaction, never in between.
//   - The raw files are only read. Nothing here deletes data.
import { AthenaClient, GetQueryExecutionCommand, GetQueryResultsCommand, StartQueryExecutionCommand } from '@aws-sdk/client-athena';
import { paginateListObjectsV2, S3Client } from '@aws-sdk/client-s3';
import { keyOf, parseHourPrefix, plan } from './plan.mjs';

const athena = new AthenaClient({});
const s3 = new S3Client({});
const { WORKGROUP, BUCKET } = process.env;
const RAW = 'telemetry.vehicles';
const COMPACTED = 'telemetry.vehicles_compacted';
/** Do not start another hour with less time than this left; the next run continues. */
const MIN_REMAINING_MS = 120_000;

const COLUMNS = [
  'event_id', 'vehicle_id', 'event_time', 'lat', 'lon', 'speed_kmh', 'battery_pct', 'motor_temp_c', 'odometer_km',
  'status', 'schema_version', 'kafka_partition', 'kafka_offset', 'kafka_time', 'ingest_time', 'source', 'dt', 'hour',
];

export const handler = async (_event, context) => {
  const compacted = await compactedHours();
  const { due, recheck } = plan(await rawHours(), compacted, Date.now());

  const late = [];
  for (const h of recheck) {
    if (await hasFilesNewerThan(h, compacted.get(keyOf(h)))) late.push(h);
  }

  // Oldest first, one at a time. Any failure stops the run, so no gap is left behind.
  const todo = [...late, ...due];
  let done = 0;
  for (const h of todo) {
    if (context.getRemainingTimeInMillis() < MIN_REMAINING_MS) break;
    await compact(h);
    done += 1;
  }
  const summary = { compacted: done, late: late.length, remaining: todo.length - done };
  console.log(JSON.stringify(summary));
  return summary;
};

/** Hours already in the Iceberg table, with the time (ms) of their last compaction. */
async function compactedHours() {
  const rows = await query(
    `SELECT dt, hour, cast(floor(to_unixtime(max(compacted_at)) * 1000) AS bigint) FROM ${COMPACTED} GROUP BY dt, hour`,
  );
  return new Map(rows.map(([dt, hour, ms]) => [keyOf({ dt, hour }), Number(ms)]));
}

/** Lists only the dt=/hour= folders, not the tens of thousands of files in them. */
async function rawHours() {
  const days = await folders('vehicles/');
  const hours = (await Promise.all(days.map(folders))).flat();
  return hours.map(parseHourPrefix).filter((h) => h !== undefined);
}

async function folders(prefix) {
  const out = [];
  for await (const page of paginateListObjectsV2({ client: s3 }, { Bucket: BUCKET, Prefix: prefix, Delimiter: '/' })) {
    for (const p of page.CommonPrefixes ?? []) out.push(p.Prefix);
  }
  return out;
}

async function hasFilesNewerThan({ dt, hour }, ms) {
  const input = { Bucket: BUCKET, Prefix: `vehicles/dt=${dt}/hour=${hour}/` };
  for await (const page of paginateListObjectsV2({ client: s3 }, input)) {
    if (page.Contents?.some((o) => o.LastModified.getTime() >= ms)) return true;
  }
  return false;
}

async function compact({ dt, hour }) {
  const started = Date.now();
  // dt and hour come from parseHourPrefix, so they are only digits and dashes.
  const inHour = (t) => `${t}.dt = '${dt}' AND ${t}.hour = '${hour}'`;
  await query(`
    MERGE INTO ${COMPACTED} t
    USING (
      SELECT * FROM (
        SELECT v.*,
               regexp_extract("$path", '([^/]+)-p[0-9]+-[0-9]+-[0-9]+\\.parquet$', 1) AS source,
               row_number() OVER (PARTITION BY event_id ORDER BY ingest_time, kafka_offset) AS rn
        FROM ${RAW} v WHERE ${inHour('v')}
      ) WHERE rn = 1
    ) s
    ON ${inHour('t')} AND t.event_id = s.event_id
    WHEN NOT MATCHED THEN INSERT (${COLUMNS.join(', ')}, compacted_at)
    VALUES (${COLUMNS.map((c) => `s.${c}`).join(', ')}, cast(current_timestamp AS timestamp(6)))`);

  // Prove it: every distinct raw event is in the compacted hour exactly once.
  const [[rawEvents, rows, events]] = await query(`
    SELECT (SELECT count(DISTINCT event_id) FROM ${RAW} v WHERE ${inHour('v')}),
           count(*), count(DISTINCT event_id)
    FROM ${COMPACTED} t WHERE ${inHour('t')}`);
  const result = { dt, hour, rawEvents: Number(rawEvents), rows: Number(rows), ms: Date.now() - started };
  if (rawEvents !== rows || rows !== events) {
    throw new Error(`compaction check failed: ${JSON.stringify({ ...result, distinctEvents: Number(events) })}`);
  }
  console.log(JSON.stringify(result));
}

/** Runs one statement; returns the rows (without the header) as arrays of strings. */
async function query(sql) {
  const { QueryExecutionId: id } = await athena.send(new StartQueryExecutionCommand({ QueryString: sql, WorkGroup: WORKGROUP }));
  for (;;) {
    const { QueryExecution: q } = await athena.send(new GetQueryExecutionCommand({ QueryExecutionId: id }));
    const { State: state, StateChangeReason: reason } = q.Status;
    if (state === 'FAILED' || state === 'CANCELLED') throw new Error(`query ${id} ${state}: ${reason}`);
    if (state === 'SUCCEEDED') break;
    await new Promise((r) => setTimeout(r, 1000));
  }
  if (!/^\s*SELECT/i.test(sql)) return [];
  const rows = [];
  let NextToken;
  do {
    const page = await athena.send(new GetQueryResultsCommand({ QueryExecutionId: id, NextToken }));
    rows.push(...page.ResultSet.Rows.map((r) => r.Data.map((d) => d.VarCharValue)));
    NextToken = page.NextToken;
  } while (NextToken);
  return rows.slice(1);
}
