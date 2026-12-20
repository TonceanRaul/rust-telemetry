// GET /api/history/{view}: fixed Athena queries over the data lake for the web app's History tab.
//
// Only the predefined queries below can run: the browser picks a name, never SQL. Cost guards on top
// of the workgroup's 1 GiB scan limit: CloudFront caches each answer for 5 minutes for all viewers,
// and this function caches it in memory as well. (Athena "result reuse" would be a third layer, but
// it is not supported in workgroups with managed query results.)
import {
  AthenaClient,
  GetQueryExecutionCommand,
  GetQueryResultsCommand,
  StartQueryExecutionCommand,
} from '@aws-sdk/client-athena';

const athena = new AthenaClient({});
const WORKGROUP = process.env.WORKGROUP;
const CACHE_MS = 5 * 60 * 1000;
const TIMEOUT_MS = 25_000; // API Gateway gives up at 30 s

// Partition filter: only the last 7 days of dt= folders are read (partition projection).
const LAST_7_DAYS = "dt >= cast(current_date - interval '7' day AS varchar)";
const LOCAL_HOUR = "hour(event_time AT TIME ZONE 'Europe/Bucharest')";

const QUERIES = {
  summary: `
    SELECT count(*) AS readings,
           count(DISTINCT vehicle_id) AS vehicles,
           count(DISTINCT dt) AS days_with_data,
           cast(min(event_time) AS varchar) AS first_reading,
           cast(max(event_time) AS varchar) AS last_reading,
           count_if("$path" LIKE '%/ecs-%') AS from_ecs,
           count_if("$path" NOT LIKE '%/ecs-%') AS from_local
    FROM telemetry.vehicles WHERE ${LAST_7_DAYS}`,
  hourly: `
    SELECT ${LOCAL_HOUR} AS hour,
           count(*) AS readings,
           count(DISTINCT vehicle_id) AS vehicles,
           round(avg(CASE WHEN status = 'riding' THEN speed_kmh END), 1) AS avg_riding_speed_kmh,
           round(avg(battery_pct), 1) AS avg_battery_pct
    FROM telemetry.vehicles WHERE ${LAST_7_DAYS}
    GROUP BY 1 ORDER BY 1`,
  status: `
    SELECT status, count(*) AS readings,
           round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct,
           round(avg(battery_pct), 1) AS avg_battery_pct
    FROM telemetry.vehicles WHERE ${LAST_7_DAYS}
    GROUP BY 1 ORDER BY 2 DESC`,
  hot_motors: `
    SELECT vehicle_id,
           count(*) AS hot_readings,
           round(max(motor_temp_c), 1) AS max_temp_c,
           cast(max(event_time) AS varchar) AS last_hot
    FROM telemetry.vehicles WHERE ${LAST_7_DAYS} AND motor_temp_c > 55
    GROUP BY 1 ORDER BY 2 DESC LIMIT 10`,
};

const cache = new Map(); // view -> { at, body }

export const handler = async (event) => {
  const view = event.pathParameters?.view;
  if (!Object.hasOwn(QUERIES, view)) {
    return json(404, { error: `unknown view; use one of: ${Object.keys(QUERIES).join(', ')}` });
  }
  const hit = cache.get(view);
  if (hit && Date.now() - hit.at < CACHE_MS) return json(200, { ...hit.body, cache: 'lambda' });

  try {
    const body = await run(view, QUERIES[view]);
    cache.set(view, { at: Date.now(), body });
    return json(200, body);
  } catch (err) {
    console.error(JSON.stringify({ view, error: String(err) }));
    return json(502, { error: 'query failed', detail: String(err.message ?? err).slice(0, 300) });
  }
};

async function run(view, sql) {
  const started = Date.now();
  const { QueryExecutionId: id } = await athena.send(
    new StartQueryExecutionCommand({
      QueryString: sql,
      WorkGroup: WORKGROUP,
    }),
  );
  for (;;) {
    const { QueryExecution: q } = await athena.send(new GetQueryExecutionCommand({ QueryExecutionId: id }));
    const state = q.Status.State;
    if (state === 'SUCCEEDED') {
      const rows = await results(id);
      console.log(JSON.stringify({ view, ms: Date.now() - started, scannedBytes: q.Statistics?.DataScannedInBytes }));
      return {
        view,
        rows,
        scanned_bytes: q.Statistics?.DataScannedInBytes ?? 0,
        cache: 'none',
        generated_at: new Date().toISOString(),
      };
    }
    if (state === 'FAILED' || state === 'CANCELLED') throw new Error(q.Status.StateChangeReason ?? state);
    if (Date.now() - started > TIMEOUT_MS) throw new Error('query timed out');
    await new Promise((r) => setTimeout(r, 400));
  }
}

async function results(id) {
  const out = await athena.send(new GetQueryResultsCommand({ QueryExecutionId: id, MaxResults: 100 }));
  const [header, ...data] = out.ResultSet.Rows;
  const cols = header.Data.map((d) => d.VarCharValue);
  const types = out.ResultSet.ResultSetMetadata.ColumnInfo.map((c) => c.Type);
  const numeric = new Set(['tinyint', 'smallint', 'integer', 'bigint', 'float', 'real', 'double', 'decimal']);
  return data.map((r) =>
    Object.fromEntries(
      r.Data.map((d, i) => {
        const v = d.VarCharValue;
        return [cols[i], v === undefined ? null : numeric.has(types[i]) ? Number(v) : v];
      }),
    ),
  );
}

function json(statusCode, body) {
  return {
    statusCode,
    headers: {
      'content-type': 'application/json',
      // CloudFront keeps successful answers for 5 minutes; errors are not cached.
      'cache-control': statusCode === 200 ? 'public, max-age=300' : 'no-store',
    },
    body: JSON.stringify(body),
  };
}
