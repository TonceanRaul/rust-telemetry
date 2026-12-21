// Backpressure tab: what the sink is doing right now, and a button that makes storage slow on
// purpose so anyone can watch backpressure engage. Data: GET /api/pipeline (live-api samples the
// sink's own metrics every 2 s and keeps 10 minutes). All text is set with textContent.
import { el, fmt } from './dom';

interface Sample {
  t_ms: number;
  arriving_per_sec: number;
  read_per_sec: number | null;
  written_per_sec: number | null;
  lag: number;
  unread: number;
  paused: boolean;
  inflight: number;
  waiting: number;
  memory_mb: number | null;
  demo: boolean;
}

interface PipelineResponse {
  available: boolean;
  error?: string | null;
  sample_every_secs?: number;
  samples?: Sample[];
  limits?: { max_inflight: number | null; max_waiting: number | null };
  demo?: {
    controllable: boolean;
    active: boolean | null;
    remaining_secs: number | null;
    duration_secs: number;
    upload_delay_ms: number | null;
    batch_records: number | null;
    next_allowed_in_secs: number;
  };
}

const POLL_MS = 2000;
// Categorical slots 1 and 2 of the validated default palette; status colors only with icon + label.
const C_ARRIVING = '#257de0';
const C_READ = '#f47230';
const SVG = 'http://www.w3.org/2000/svg';

let timer: number | undefined;
let wired = false;
let last: PipelineResponse | null = null;

export function startBackpressure(): void {
  if (!wired) wire();
  if (timer === undefined) {
    void poll();
    timer = window.setInterval(() => {
      if (!document.hidden) void poll();
    }, POLL_MS);
  }
}

export function stopBackpressure(): void {
  window.clearInterval(timer);
  timer = undefined;
}

function wire(): void {
  wired = true;
  document.getElementById('bp-trigger')!.addEventListener('click', () => void trigger());
}

async function poll(): Promise<void> {
  try {
    const r = await fetch('/api/pipeline');
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    last = (await r.json()) as PipelineResponse;
  } catch (e) {
    last = { available: false, error: `Could not reach the API (${String(e)})` };
  }
  render(last);
}

async function trigger(): Promise<void> {
  const button = document.getElementById('bp-trigger') as HTMLButtonElement;
  const note = document.getElementById('bp-trigger-note')!;
  button.disabled = true;
  note.textContent = 'Asking the sink to slow its storage down…';
  try {
    const r = await fetch('/api/demo/slow-storage', { method: 'POST' });
    const body = (await r.json().catch(() => ({}))) as { error?: string; retry_after_secs?: number };
    if (r.status === 202) note.textContent = 'Started. Watch the queue fill up and the sink pause within ~10 s.';
    else if (r.status === 429)
      note.textContent = `${body.error ?? 'Cooling down.'} Try again in ${duration(body.retry_after_secs ?? 0)}.`;
    else note.textContent = body.error ?? `Could not start (HTTP ${r.status}).`;
  } catch (e) {
    note.textContent = `Could not start: ${String(e)}`;
  }
  void poll();
}

function render(p: PipelineResponse): void {
  const samples = p.samples ?? [];
  const now = samples.at(-1);
  const off = document.getElementById('bp-offline')!;
  const body = document.getElementById('bp-body')!;
  off.hidden = p.available && now !== undefined;
  body.hidden = !off.hidden;
  if (!p.available || !now) {
    off.textContent =
      'The pipeline is not running right now, so there is nothing live to show. ' +
      'This view comes alive when the fleet runs (deploy/fleet.ps1 up). ' +
      (p.error ? `(${p.error})` : '');
    renderButton(p);
    return;
  }
  const maxInflight = p.limits?.max_inflight ?? 4;
  const maxWaiting = p.limits?.max_waiting ?? 4;
  renderStatus(now, p);
  renderDiagram(now, samples, maxInflight, maxWaiting, p.demo?.upload_delay_ms ?? 3000);
  renderStory(now, samples, p);
  renderButton(p);
  const every = p.sample_every_secs ?? 2;
  lineChart('bp-chart-rate', samples, every, {
    label: 'Events per second: arriving in Kafka vs read by the sink',
    unit: 'events/s',
    series: [
      { name: 'arriving', color: C_ARRIVING, value: (s) => s.arriving_per_sec },
      { name: 'read by sink', color: C_READ, value: (s) => s.read_per_sec },
    ],
  });
  lineChart('bp-chart-lag', samples, every, {
    label: 'Backlog: events waiting in Kafka, not yet read by the sink',
    unit: 'events',
    series: [{ name: 'waiting', color: C_ARRIVING, value: (s) => s.unread }],
  });
  lineChart('bp-chart-mem', samples, every, {
    label: 'Sink memory (resident)',
    unit: 'MB',
    series: [{ name: 'sink memory', color: C_ARRIVING, value: (s) => s.memory_mb }],
  });
  renderTable(samples);
}

function renderStatus(s: Sample, p: PipelineResponse): void {
  const box = document.getElementById('bp-status')!;
  box.className = `bp-status ${s.paused ? 'paused' : 'flowing'}`;
  box.replaceChildren(
    el('span', { class: 'bp-icon', 'aria-hidden': 'true' }, s.paused ? '⏸' : '▶'),
    el('strong', {}, s.paused ? 'PAUSED' : 'FLOWING'),
    el('span', { class: 'muted' }, s.paused ? 'the sink stopped reading from Kafka' : 'the sink reads as events arrive'),
  );
  if (s.demo || p.demo?.active)
    box.append(el('span', { class: 'bp-chip' }, `slow storage on · ${duration(p.demo?.remaining_secs ?? 0)} left`));
}

/** `max` boxes, plus extra ones when `n` goes past it (batches sealed by age while paused). */
function slots(n: number, max: number, cls: string): HTMLElement {
  const row = el('div', { class: 'bp-slots' });
  for (let i = 0; i < Math.max(n, max); i++)
    row.append(el('span', { class: `bp-slot${i < n ? ` ${cls}` : ''}${i >= max ? ' extra' : ''}` }));
  return row;
}

function renderDiagram(s: Sample, samples: Sample[], maxInflight: number, maxWaiting: number, delayMs: number): void {
  const full = s.waiting >= maxWaiting;
  // Writes happen in bursts (one upload per batch), so show the average over the last minute.
  const recent = samples.slice(-30).map((x) => x.written_per_sec).filter((v): v is number => v !== null);
  const written = recent.length ? recent.reduce((a, b) => a + b, 0) / recent.length : null;
  document.getElementById('bp-diagram')!.replaceChildren(
    stage('Kafka', `${compact(s.unread)} waiting`, 'Events wait here safely, on disk, when the sink pauses.'),
    el('div', { class: `bp-arrow${s.paused ? ' stopped' : ''}` }, s.paused ? 'paused' : 'reading'),
    stage(
      'Waiting batches',
      s.waiting > maxWaiting ? `${s.waiting} (pauses at ${maxWaiting})` : `${s.waiting} of ${maxWaiting}`,
      full
        ? 'Full: this is what pauses reading. Open batches still seal on time, so it can briefly go past the limit.'
        : 'Sealed batches queue for an upload slot.',
      slots(s.waiting, maxWaiting, full ? 'full' : 'on'),
      full,
    ),
    el('div', { class: 'bp-arrow' }, 'upload'),
    stage(
      'Uploading',
      `${s.inflight} of ${maxInflight}`,
      'At most this many uploads at once.',
      slots(s.inflight, maxInflight, 'on'),
    ),
    el('div', { class: 'bp-arrow' }, written === null ? 'write' : `${compact(written)}/s avg`),
    stage(
      'S3 data lake',
      s.demo ? 'slow on purpose' : 'normal speed',
      s.demo ? `Every upload waits ${fmt(delayMs / 1000)} s.` : 'Uploads take well under a second; each batch is one upload.',
    ),
  );
}

function stage(title: string, value: string, hint: string, extra?: HTMLElement, warn = false): HTMLElement {
  return el(
    'div',
    { class: `bp-stage${warn ? ' warn' : ''}` },
    el('div', { class: 'label' }, title),
    el('div', { class: 'value' }, value),
    extra ?? null,
    el('div', { class: 'hint' }, hint),
  );
}

function renderStory(s: Sample, samples: Sample[], p: PipelineResponse): void {
  const memory = samples.map((x) => x.memory_mb).filter((m): m is number => m !== null);
  const memRange = memory.length ? `${fmt(Math.min(...memory))}–${fmt(Math.max(...memory))} MB` : 'n/a';
  const delay = fmt((p.demo?.upload_delay_ms ?? 3000) / 1000);
  let text: string;
  if (s.demo && s.paused) {
    text =
      `Storage is slow on purpose (${delay} s per upload). All upload slots are busy ` +
      `and the waiting queue is full, so the sink paused reading. New events pile up in Kafka ` +
      `(${compact(s.unread)} waiting) instead of in the sink's memory, which stays bounded (${memRange} over this window).`;
  } else if (s.demo) {
    text =
      'Storage is slow on purpose. A slot just freed up, so the sink reads again until the queue fills ' +
      'and it pauses once more. It keeps alternating like this: that is backpressure.';
  } else if (s.unread > 5 * Math.max(s.arriving_per_sec, 100)) {
    text =
      `Storage is fast again. The sink is catching up on the backlog (${compact(s.unread)} events), ` +
      'writing faster than events arrive. Nothing was lost: every event waited in Kafka.';
  } else {
    text =
      'Normal operation: uploads keep up, so the sink reads events as fast as they arrive and the lag stays small. ' +
      'Press the button to make storage slow and watch what the sink does.';
  }
  document.getElementById('bp-story')!.textContent = text;
}

function renderButton(p: PipelineResponse): void {
  const button = document.getElementById('bp-trigger') as HTMLButtonElement;
  const note = document.getElementById('bp-trigger-note')!;
  const d = p.demo;
  if (!p.available || !d?.controllable) {
    button.disabled = true;
    return;
  }
  if (d.active) {
    button.disabled = true;
    note.textContent = `Slow storage is on: ${duration(d.remaining_secs ?? 0)} left. It switches off by itself.`;
  } else if (d.next_allowed_in_secs > 0) {
    button.disabled = true;
    note.textContent = `Recovering from the last slowdown. The button is available again in ${duration(d.next_allowed_in_secs)}.`;
  } else {
    button.disabled = false;
    if (!note.textContent || note.textContent.startsWith('Recovering') || note.textContent.startsWith('Slow storage is on'))
      note.textContent = `Makes every upload take ${fmt((d.upload_delay_ms ?? 3000) / 1000)} s for ${duration(d.duration_secs)}. Safe: no data is lost.`;
  }
}

function renderTable(samples: Sample[]): void {
  const rows = samples.slice(-15).reverse();
  const head = ['time', 'arriving/s', 'read/s', 'written/s', 'unread', 'uncommitted', 'paused', 'uploading', 'waiting', 'memory MB', 'slow storage'];
  document.getElementById('bp-table')!.replaceChildren(
    el(
      'table',
      {},
      el('thead', {}, el('tr', {}, ...head.map((h) => el('th', {}, h)))),
      el(
        'tbody',
        {},
        ...rows.map((s) =>
          el(
            'tr',
            {},
            el('td', {}, new Date(s.t_ms).toLocaleTimeString()),
            el('td', {}, fmt(s.arriving_per_sec)),
            el('td', {}, fmt(s.read_per_sec)),
            el('td', {}, fmt(s.written_per_sec)),
            el('td', {}, fmt(s.unread)),
            el('td', {}, fmt(s.lag)),
            el('td', {}, s.paused ? 'yes' : 'no'),
            el('td', {}, fmt(s.inflight)),
            el('td', {}, fmt(s.waiting)),
            el('td', {}, fmt(s.memory_mb)),
            el('td', {}, s.demo ? 'on' : 'off'),
          ),
        ),
      ),
    ),
  );
}

// ---------- line chart: one y-axis, 2px lines, paused periods shaded, crosshair + tooltip ----------

interface Series {
  name: string;
  color: string;
  value: (s: Sample) => number | null;
}

interface ChartOptions {
  label: string;
  unit: string;
  series: Series[];
}

// Drawn at roughly its on-screen size, so 11px text stays 11px.
const W = 1100;
const H = 190;
const M = { top: 10, right: 170, bottom: 22, left: 52 };

function lineChart(id: string, samples: Sample[], everySecs: number, o: ChartOptions): void {
  const box = document.getElementById(id)!;
  const pw = W - M.left - M.right;
  const ph = H - M.top - M.bottom;
  const t0 = samples[0].t_ms;
  const t1 = Math.max(samples.at(-1)!.t_ms, t0 + 1);
  const x = (t: number) => M.left + ((t - t0) / (t1 - t0)) * pw;
  const values = samples.flatMap((s) => o.series.map((se) => se.value(s))).filter((v): v is number => v !== null);
  const step = niceStep(Math.max(1, ...values) / 3);
  const top = step * Math.max(1, Math.ceil(Math.max(1, ...values) / step));
  const y = (v: number) => M.top + ph - (v / top) * ph;

  const svg = svgEl('svg', { viewBox: `0 0 ${W} ${H}`, role: 'img', 'aria-label': o.label });

  // Paused periods and the slow-storage window, behind everything.
  const half = (everySecs * 1000) / 2;
  for (const [flag, cls] of [
    [(s: Sample) => s.demo, 'bp-band-demo'],
    [(s: Sample) => s.paused, 'bp-band-paused'],
  ] as const) {
    for (const [a, b] of runs(samples, flag)) {
      const xa = Math.max(M.left, x(a - half));
      const xb = Math.min(M.left + pw, x(b + half));
      const band = cls === 'bp-band-demo' ? { y: M.top, h: 4 } : { y: M.top, h: ph };
      svg.append(svgEl('rect', { x: xa, y: band.y, width: Math.max(1, xb - xa), height: band.h, class: cls }));
    }
  }

  // Recessive grid + y labels.
  for (let v = 0; v <= top + step / 2; v += step) {
    svg.append(svgEl('line', { x1: M.left, x2: M.left + pw, y1: y(v), y2: y(v), class: 'bp-grid' }));
    svg.append(svgText(compact(v), M.left - 6, y(v) + 4, 'end'));
  }
  // x labels: start, middle, end.
  for (const t of [t0, (t0 + t1) / 2, t1]) {
    svg.append(svgText(new Date(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }), x(t), H - 6, 'middle'));
  }

  // Lines (gaps where a value is missing) + end labels.
  const ends: { y: number; text: string; color: string }[] = [];
  for (const se of o.series) {
    let d = '';
    let pen = false;
    for (const s of samples) {
      const v = se.value(s);
      if (v === null) {
        pen = false;
        continue;
      }
      d += `${pen ? 'L' : 'M'}${x(s.t_ms).toFixed(1)},${y(v).toFixed(1)}`;
      pen = true;
    }
    svg.append(svgEl('path', { d, fill: 'none', stroke: se.color, 'stroke-width': 2, 'stroke-linejoin': 'round' }));
    const lastV = [...samples].reverse().map(se.value).find((v) => v !== null);
    if (lastV !== undefined && lastV !== null) ends.push({ y: y(lastV), text: `${se.name} ${compact(lastV)}`, color: se.color });
  }
  // Direct labels at the right end, nudged apart so they never overlap.
  ends.sort((a, b) => a.y - b.y);
  for (let i = 1; i < ends.length; i++) ends[i].y = Math.max(ends[i].y, ends[i - 1].y + 13);
  for (const e of ends) {
    svg.append(svgEl('circle', { cx: M.left + pw + 6, cy: e.y - 4, r: 3, fill: e.color }));
    svg.append(svgText(e.text, M.left + pw + 12, e.y, 'start', 'bp-end'));
  }

  // Crosshair + tooltip.
  const cross = svgEl('line', { y1: M.top, y2: M.top + ph, class: 'bp-cross', visibility: 'hidden' });
  svg.append(cross);
  const hit = svgEl('rect', { x: M.left, y: M.top, width: pw, height: ph, fill: 'transparent' });
  svg.append(hit);
  const tip = el('div', { class: 'bp-tip', hidden: '' });
  hit.addEventListener('pointermove', (ev) => {
    const r = svg.getBoundingClientRect();
    const px = ((ev.clientX - r.left) / r.width) * W;
    const t = t0 + ((px - M.left) / pw) * (t1 - t0);
    let best = samples[0];
    for (const s of samples) if (Math.abs(s.t_ms - t) < Math.abs(best.t_ms - t)) best = s;
    cross.setAttribute('x1', String(x(best.t_ms)));
    cross.setAttribute('x2', String(x(best.t_ms)));
    cross.setAttribute('visibility', 'visible');
    tip.replaceChildren(
      el('div', { class: 'muted' }, new Date(best.t_ms).toLocaleTimeString()),
      ...o.series.map((se) =>
        el('div', {}, el('i', { class: 'bp-key', style: `background:${se.color}` }), `${se.name}: ${fmt(se.value(best))} ${o.unit}`),
      ),
      el('div', { class: 'muted' }, best.paused ? '⏸ sink paused' : '▶ sink reading', best.demo ? ' · slow storage on' : ''),
    );
    tip.hidden = false;
    const left = ((x(best.t_ms) / W) * r.width) as number;
    tip.style.left = `${Math.min(left + 12, r.width - 230)}px`;
  });
  hit.addEventListener('pointerleave', () => {
    cross.setAttribute('visibility', 'hidden');
    tip.hidden = true;
  });

  const legend = el(
    'div',
    { class: 'legend bp-legend' },
    ...(o.series.length > 1
      ? o.series.map((se) => el('span', {}, el('i', { class: 'bp-key', style: `background:${se.color}` }), se.name))
      : []),
    el('span', {}, el('i', { class: 'bp-key bp-key-paused' }), 'sink paused'),
    el('span', {}, el('i', { class: 'bp-key bp-key-demo' }), 'slow storage on'),
  );
  box.replaceChildren(el('h3', {}, o.label), legend, el('div', { class: 'bp-plot' }, svg, tip));
}

/** Consecutive runs of samples where `flag` holds, as [first t_ms, last t_ms]. */
function runs(samples: Sample[], flag: (s: Sample) => boolean): [number, number][] {
  const out: [number, number][] = [];
  let start: number | null = null;
  let prev = 0;
  for (const s of samples) {
    if (flag(s)) {
      start ??= s.t_ms;
      prev = s.t_ms;
    } else if (start !== null) {
      out.push([start, prev]);
      start = null;
    }
  }
  if (start !== null) out.push([start, prev]);
  return out;
}

/** A round tick step (1, 2, 2.5 or 5 × a power of ten) of at least `v`. */
function niceStep(v: number): number {
  const p = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 2, 2.5, 5, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}

function compact(v: number): string {
  return new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 }).format(v);
}

function duration(secs: number): string {
  const m = Math.floor(secs / 60);
  const s = Math.round(secs % 60);
  return m > 0 ? `${m} min ${s.toString().padStart(2, '0')} s` : `${s} s`;
}

function svgEl(tag: string, attrs: Record<string, string | number>): SVGElement {
  const n = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, String(v));
  return n;
}

function svgText(text: string, x: number, y: number, anchor: string, cls = 'axis'): SVGElement {
  const t = svgEl('text', { x, y, 'text-anchor': anchor, class: cls });
  t.textContent = text;
  return t;
}
