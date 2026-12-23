import assert from 'node:assert/strict';
import { test } from 'node:test';
import { hourStart, keyOf, parseHourPrefix, plan } from '../lambda/compaction/plan.mjs';

const now = Date.parse('2026-12-23T12:30:00Z');
const h = (dt, hour) => ({ dt, hour });

test('waits until late readings have arrived, then goes oldest first', () => {
  const raw = [h('2026-12-23', '08'), h('2026-12-23', '07'), h('2026-12-22', '23'), h('2026-12-23', '12')];
  // 07 ended at 08:00 and settled at 12:00; 08 settles at 13:00, after now.
  assert.deepEqual(plan(raw, new Map(), now).due.map(keyOf), ['2026-12-22 23', '2026-12-23 07']);
});

test('a compacted hour is never due again, only rechecked while recent', () => {
  const raw = [h('2026-12-20', '10'), h('2026-12-23', '06')];
  const compacted = new Map(raw.map((x) => [keyOf(x), hourStart(x)]));
  const p = plan(raw, compacted, now);
  assert.deepEqual(p.due, []);
  assert.deepEqual(p.recheck.map(keyOf), ['2026-12-23 06']);
});

test('only well-formed hour folders are accepted', () => {
  assert.deepEqual(parseHourPrefix('vehicles/dt=2026-12-22/hour=00/'), h('2026-12-22', '00'));
  for (const bad of ["vehicles/dt=2026-12-22/hour=0'/", 'vehicles/dt=2026-12-22/hour=24/', 'vehicles/x/']) {
    assert.equal(parseHourPrefix(bad), undefined);
  }
});
