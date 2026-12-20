import L from 'leaflet';
import { banner, card, el, fmt } from './dom';

interface Vehicle {
  id: string;
  lat: number;
  lon: number;
  status: 'riding' | 'idle' | 'charging';
  speed_kmh: number;
  battery_pct: number;
  motor_temp_c: number;
  ts_ms: number;
}

interface Stats {
  vehicles: number;
  riding: number;
  idle: number;
  charging: number;
  low_battery: number;
  hot_motors: number;
  avg_battery_pct: number;
  avg_riding_speed_kmh: number;
  events_per_sec: number;
  events_total: number;
  rejected_total: number;
  out_of_order_total: number;
  last_event_age_ms: number | null;
}

const POLL_MS = 2000;
const HOT_C = 55;
const COLORS: Record<Vehicle['status'], string> = { riding: '#2563eb', idle: '#6b7280', charging: '#d97706' };

let map: L.Map | null = null;
const markers = new Map<string, L.CircleMarker>();
const latest = new Map<string, Vehicle>();
let selected: string | null = null;
let timer: number | undefined;
let firstFit = true;

export function startLive(): void {
  if (!map) initMap();
  else map.invalidateSize();
  if (timer === undefined) {
    void poll();
    timer = window.setInterval(() => {
      if (!document.hidden) void poll();
    }, POLL_MS);
  }
}

export function stopLive(): void {
  window.clearInterval(timer);
  timer = undefined;
}

function initMap(): void {
  map = L.map('map', { preferCanvas: true, zoomControl: true }).setView([44.4325, 26.1039], 13);
  L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
    maxZoom: 19,
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
  }).addTo(map);
}

async function poll(): Promise<void> {
  try {
    const [vr, sr] = await Promise.all([fetch('/api/vehicles'), fetch('/api/stats')]);
    if (!vr.ok || !sr.ok) throw new Error(String(vr.ok ? sr.status : vr.status));
    const { vehicles } = (await vr.json()) as { vehicles: Vehicle[] };
    const stats = (await sr.json()) as Stats;
    render(vehicles, stats);
    const age = stats.last_event_age_ms;
    banner(
      age === null || age > 30_000
        ? 'No live data: the simulator is not sending events. The map shows the last known positions, if any.'
        : null,
    );
  } catch {
    banner(
      'The fleet is stopped (no live-api task is running). Start it with ./deploy/fleet.ps1 up; ' +
        'the History tab still works from the data lake.',
    );
    renderCards(null);
  }
}

function render(vehicles: Vehicle[], stats: Stats): void {
  const seen = new Set<string>();
  for (const v of vehicles) {
    seen.add(v.id);
    latest.set(v.id, v);
    const style = markerStyle(v);
    const m = markers.get(v.id);
    if (m) {
      m.setLatLng([v.lat, v.lon]).setStyle(style);
    } else {
      const nm = L.circleMarker([v.lat, v.lon], { radius: 5, ...style }).addTo(map!);
      nm.on('click', () => {
        selected = v.id;
        renderSelected();
      });
      markers.set(v.id, nm);
    }
  }
  for (const [id, m] of markers) {
    if (!seen.has(id)) {
      m.remove();
      markers.delete(id);
      latest.delete(id);
    }
  }
  if (firstFit && vehicles.length > 0) {
    map!.fitBounds(L.latLngBounds(vehicles.map((v) => [v.lat, v.lon] as [number, number])), { padding: [20, 20] });
    firstFit = false;
  }
  renderCards(stats);
  renderSelected();
  document.getElementById('live-footer')!.textContent =
    `Updated ${new Date().toLocaleTimeString()} · ${fmt(stats.events_total)} events seen by live-api · ` +
    `${fmt(stats.rejected_total)} rejected (malformed/invalid) · ${fmt(stats.out_of_order_total)} late or duplicate`;
}

function markerStyle(v: Vehicle): L.CircleMarkerOptions {
  const hot = v.motor_temp_c > HOT_C;
  return {
    color: hot ? '#dc2626' : '#ffffff',
    weight: hot ? 3 : 1,
    fillColor: COLORS[v.status],
    fillOpacity: 0.9,
  };
}

function renderCards(s: Stats | null): void {
  const box = document.getElementById('live-cards')!;
  if (!s) {
    box.replaceChildren(card('vehicles reporting', '–'), card('events / s', '–'));
    return;
  }
  box.replaceChildren(
    card('vehicles reporting', s.vehicles),
    card('events / s', fmt(s.events_per_sec)),
    card('riding', s.riding, `${fmt(s.avg_riding_speed_kmh)} km/h avg`),
    card('idle', s.idle),
    card('charging', s.charging),
    card('avg battery', `${fmt(s.avg_battery_pct)} %`),
    card('low battery', s.low_battery, '< 20 %', s.low_battery > 0 ? 'warn' : 'ok'),
    card('hot motors', s.hot_motors, `> ${HOT_C} °C`, s.hot_motors > 0 ? 'warn' : 'ok'),
  );
}

function renderSelected(): void {
  const box = document.getElementById('selected')!;
  const v = selected ? latest.get(selected) : undefined;
  if (!v) {
    box.className = 'selected muted';
    box.replaceChildren('Click a scooter for details.');
    return;
  }
  box.className = 'selected';
  box.replaceChildren(
    el('h3', {}, v.id),
    el(
      'dl',
      {},
      ...(
        [
          ['status', v.status],
          ['speed', `${fmt(v.speed_kmh)} km/h`],
          ['battery', `${fmt(v.battery_pct)} %`],
          ['motor', `${fmt(v.motor_temp_c)} °C`],
          ['position', `${v.lat.toFixed(5)}, ${v.lon.toFixed(5)}`],
          ['reading', new Date(v.ts_ms).toLocaleTimeString()],
        ] as const
      ).flatMap(([k, val]) => [el('dt', {}, k), el('dd', {}, val)]),
    ),
  );
}
