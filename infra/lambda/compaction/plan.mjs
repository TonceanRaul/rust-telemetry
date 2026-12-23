// Which event hours need compacting? Pure functions, tested in test/compaction-plan.test.mjs.

const HOUR_MS = 3_600_000;

/** Readings can arrive about 3 h after they happened, so an hour is left alone until then. */
export const SETTLE_HOURS = 4;
/** Compacted hours this recent are checked again for files that arrived even later. */
export const RECHECK_HOURS = 24;

export const hourStart = ({ dt, hour }) => Date.parse(`${dt}T${hour}:00:00Z`);
export const keyOf = ({ dt, hour }) => `${dt} ${hour}`;

/**
 * Splits the hours that exist in the raw lake into:
 *   due      finished, settled and not compacted yet, oldest first. The order matters: it means
 *            everything up to the newest compacted hour is compacted, which readers rely on;
 *   recheck  already compacted, but recent enough to look for late files.
 */
export function plan(rawHours, compacted, now) {
  const settled = rawHours
    .filter((h) => hourStart(h) + (1 + SETTLE_HOURS) * HOUR_MS <= now)
    .sort((a, b) => hourStart(a) - hourStart(b));
  return {
    due: settled.filter((h) => !compacted.has(keyOf(h))),
    recheck: settled.filter((h) => compacted.has(keyOf(h)) && hourStart(h) + RECHECK_HOURS * HOUR_MS > now),
  };
}

/** Accepts only real dt=/hour= folder names, so nothing else can reach the SQL text. */
export function parseHourPrefix(prefix) {
  const m = /^vehicles\/dt=(\d{4}-\d{2}-\d{2})\/hour=([01]\d|2[0-3])\/$/.exec(prefix);
  return m ? { dt: m[1], hour: m[2] } : undefined;
}
