import { card, el, fmt, table } from './dom';

interface HistoryResponse {
  view: string;
  rows: Record<string, unknown>[];
  scanned_bytes: number;
  cache: 'none' | 'lambda';
  generated_at: string;
}

let loaded = false;
let loading = false;

export async function loadHistory(force = false): Promise<void> {
  if ((loaded && !force) || loading) return;
  loading = true;
  const footer = document.getElementById('hist-footer')!;
  footer.textContent = 'Running Athena queries…';
  try {
    const [summary, hourly, status, hot] = await Promise.all(
      ['summary', 'hourly', 'status', 'hot_motors'].map(fetchView),
    );
    renderSummary(summary.rows[0] ?? {});
    renderHourly(hourly.rows);
    document.getElementById('hist-status')!.replaceChildren(
      table(status.rows, [
        ['status', 'status'],
        ['readings', 'readings'],
        ['pct', '%'],
        ['avg_battery_pct', 'avg battery %'],
      ]),
    );
    document.getElementById('hist-hot')!.replaceChildren(
      table(hot.rows, [
        ['vehicle_id', 'vehicle'],
        ['hot_readings', 'readings > 55 °C'],
        ['max_temp_c', 'max °C'],
      ]),
    );
    const all = [summary, hourly, status, hot];
    const scanned = all.reduce((s, r) => s + r.scanned_bytes, 0);
    footer.textContent =
      `Athena scanned ${(scanned / 1e6).toFixed(1)} MB for these 4 queries · ` +
      `cache: ${all.map((r) => r.cache).join(', ')} · generated ${new Date(all[0].generated_at).toLocaleTimeString()}`;
    loaded = true;
  } catch (e) {
    footer.textContent = `Could not load history: ${String(e)}`;
  } finally {
    loading = false;
  }
}

async function fetchView(view: string): Promise<HistoryResponse> {
  const r = await fetch(`/api/history/${view}`);
  if (!r.ok) throw new Error(`${view}: HTTP ${r.status}`);
  return (await r.json()) as HistoryResponse;
}

function renderSummary(s: Record<string, unknown>): void {
  document.getElementById('hist-summary')!.replaceChildren(
    card('readings stored', fmt(s.readings)),
    card('vehicles', fmt(s.vehicles)),
    card('days with data', fmt(s.days_with_data)),
    card('from ECS / local', `${fmt(s.from_ecs)} / ${fmt(s.from_local)}`),
    card('latest reading (UTC)', String(s.last_reading ?? '–').slice(0, 19)),
  );
}

/** Simple SVG bar chart: readings per hour of day, with the riding speed as a label on hover. */
function renderHourly(rows: Record<string, unknown>[]): void {
  const box = document.getElementById('hist-hourly')!;
  if (rows.length === 0) {
    box.replaceChildren(el('p', { class: 'muted' }, 'No data yet.'));
    return;
  }
  const byHour = new Map(rows.map((r) => [Number(r.hour), r]));
  const max = Math.max(...rows.map((r) => Number(r.readings)));
  const W = 24 * 26;
  const H = 180;
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', `0 0 ${W} ${H + 24}`);
  svg.setAttribute('role', 'img');
  svg.setAttribute('aria-label', 'Readings per hour of day');
  for (let h = 0; h < 24; h++) {
    const r = byHour.get(h);
    const n = r ? Number(r.readings) : 0;
    const bh = max > 0 ? Math.max(n > 0 ? 2 : 0, (n / max) * H) : 0;
    const rect = document.createElementNS(ns, 'rect');
    rect.setAttribute('x', String(h * 26 + 3));
    rect.setAttribute('y', String(H - bh));
    rect.setAttribute('width', '20');
    rect.setAttribute('height', String(bh));
    rect.setAttribute('rx', '2');
    rect.setAttribute('class', 'bar');
    const title = document.createElementNS(ns, 'title');
    title.textContent = r
      ? `${h}:00 · ${fmt(n)} readings · ${fmt(r.vehicles)} vehicles · ` +
        `${fmt(r.avg_riding_speed_kmh)} km/h riding · battery ${fmt(r.avg_battery_pct)} %`
      : `${h}:00 · no data`;
    rect.append(title);
    svg.append(rect);
    if (h % 3 === 0) {
      const t = document.createElementNS(ns, 'text');
      t.setAttribute('x', String(h * 26 + 13));
      t.setAttribute('y', String(H + 16));
      t.setAttribute('text-anchor', 'middle');
      t.setAttribute('class', 'axis');
      t.textContent = `${h}h`;
      svg.append(t);
    }
  }
  box.replaceChildren(svg);
}
