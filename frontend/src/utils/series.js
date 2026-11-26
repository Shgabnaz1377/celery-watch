// Client-side queue depth series and the geometry for the hand-rolled SVG chart.

/**
 * Append a snapshot sample to a series of `{ ts, queues }` points, dropping points older
 * than `maxAgeSeconds` relative to the new sample and ignoring duplicate or out-of-order
 * timestamps (a reconnect can replay the latest snapshot). Returns a new array.
 */
export function appendSample(series, sample, maxAgeSeconds) {
  const last = series[series.length - 1]
  if (last && sample.ts <= last.ts) return series
  const cutoff = sample.ts - maxAgeSeconds
  const kept = series.filter((p) => p.ts >= cutoff)
  kept.push({ ts: sample.ts, queues: { ...sample.queues } })
  return kept
}

/** Every queue name seen in the series, in first-seen order (colour follows the entity). */
export function queueNames(series) {
  const names = []
  for (const point of series) {
    for (const name of Object.keys(point.queues)) {
      if (!names.includes(name)) names.push(name)
    }
  }
  return names
}

/** Round up to a "nice" axis maximum: 1, 2, 2.5, 5 or 10 times a power of ten. */
export function niceMax(value) {
  if (!(value > 0)) return 1
  const exp = Math.floor(Math.log10(value))
  const base = 10 ** exp
  for (const step of [1, 2, 2.5, 5, 10]) {
    if (value <= step * base) return step * base
  }
  return 10 * base
}

/**
 * Evenly spaced tick values from 0 to max inclusive. Without an explicit count, picks
 * 4, 5, 2 or 1 intervals, whichever first gives whole-number steps (250 -> steps of 50).
 */
export function ticks(max, count) {
  const n = count ?? [4, 5, 2, 1].find((c) => Number.isInteger(max / c)) ?? 4
  return Array.from({ length: n + 1 }, (_, i) => (max * i) / n)
}

/**
 * Turn a series into SVG paths. Returns the y-axis max, the scale functions and one
 * `{ name, d, last }` entry per queue, where `d` is the path and `last` the final point.
 */
export function buildChart(series, { width, height, pad, tMin, tMax }) {
  const names = queueNames(series)
  const peak = Math.max(0, ...series.flatMap((p) => Object.values(p.queues)))
  const yMax = niceMax(peak)
  const span = Math.max(1, tMax - tMin)
  const innerW = width - pad.left - pad.right
  const innerH = height - pad.top - pad.bottom
  const x = (ts) => pad.left + ((ts - tMin) / span) * innerW
  const y = (v) => pad.top + innerH - (v / yMax) * innerH

  const lines = names.map((name) => {
    const points = series
      .filter((p) => name in p.queues && p.ts >= tMin)
      .map((p) => [x(p.ts), y(p.queues[name])])
    const d = points
      .map(([px, py], i) => `${i === 0 ? 'M' : 'L'}${px.toFixed(1)},${py.toFixed(1)}`)
      .join(' ')
    return { name, d, last: points[points.length - 1] || null }
  })
  return { yMax, x, y, lines }
}

/** Index of the point whose timestamp is closest to `ts` (for the hover crosshair). */
export function nearestIndex(series, ts) {
  if (!series.length) return -1
  let lo = 0
  let hi = series.length - 1
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (series[mid].ts < ts) lo = mid + 1
    else hi = mid
  }
  if (lo > 0 && Math.abs(series[lo - 1].ts - ts) <= Math.abs(series[lo].ts - ts)) return lo - 1
  return lo
}
