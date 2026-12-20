// Tiny DOM helpers. Text is always set with textContent (never innerHTML): vehicle ids and other
// values come from Kafka producers and are treated as untrusted.

type Child = Node | string | number | null | undefined;

export function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  attrs: Record<string, string> = {},
  ...children: Child[]
): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  for (const c of children) {
    if (c === null || c === undefined) continue;
    node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return node;
}

export function card(label: string, value: string | number, hint?: string, tone?: 'warn' | 'ok'): HTMLElement {
  return el(
    'div',
    { class: `card${tone ? ` ${tone}` : ''}` },
    el('div', { class: 'value' }, value),
    el('div', { class: 'label' }, label),
    hint ? el('div', { class: 'hint' }, hint) : null,
  );
}

export function table(rows: Record<string, unknown>[], columns: [key: string, title: string][]): HTMLElement {
  if (rows.length === 0) return el('p', { class: 'muted' }, 'No data yet.');
  return el(
    'table',
    {},
    el('thead', {}, el('tr', {}, ...columns.map(([, t]) => el('th', {}, t)))),
    el('tbody', {}, ...rows.map((r) => el('tr', {}, ...columns.map(([k]) => el('td', {}, fmt(r[k])))))),
  );
}

export function fmt(v: unknown): string {
  if (v === null || v === undefined) return '–';
  if (typeof v === 'number') return Number.isInteger(v) ? v.toLocaleString('en-US') : v.toFixed(1);
  return String(v);
}

export function banner(message: string | null): void {
  const b = document.getElementById('banner')!;
  b.hidden = message === null;
  b.textContent = message ?? '';
}
