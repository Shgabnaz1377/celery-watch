import { describe, expect, it } from 'vitest'
import { appendSample, buildChart, nearestIndex, niceMax, queueNames, ticks } from './series.js'

describe('appendSample', () => {
  it('appends, trims old points and ignores replays', () => {
    let s = []
    s = appendSample(s, { ts: 0, queues: { a: 1 } }, 10)
    s = appendSample(s, { ts: 5, queues: { a: 2 } }, 10)
    s = appendSample(s, { ts: 5, queues: { a: 99 } }, 10) // duplicate timestamp
    s = appendSample(s, { ts: 3, queues: { a: 99 } }, 10) // out of order
    s = appendSample(s, { ts: 12, queues: { a: 3 } }, 10)
    expect(s.map((p) => p.ts)).toEqual([5, 12])
    expect(s[0].queues.a).toBe(2)
  })

  it('does not mutate the input', () => {
    const original = [{ ts: 1, queues: { a: 1 } }]
    const next = appendSample(original, { ts: 2, queues: { a: 2 } }, 60)
    expect(original).toHaveLength(1)
    expect(next).toHaveLength(2)
  })
})

describe('queueNames', () => {
  it('keeps first-seen order so colours stay stable', () => {
    const s = [
      { ts: 1, queues: { celery: 1 } },
      { ts: 2, queues: { reports: 1, celery: 2 } },
    ]
    expect(queueNames(s)).toEqual(['celery', 'reports'])
  })
})

describe('niceMax and ticks', () => {
  it.each([
    [0, 1],
    [0.7, 1],
    [3, 5],
    [17, 20],
    [21, 25],
    [130, 200],
    [1000, 1000],
  ])('niceMax(%s) = %s', (value, expected) => {
    expect(niceMax(value)).toBe(expected)
  })

  it('produces evenly spaced ticks', () => {
    expect(ticks(20, 4)).toEqual([0, 5, 10, 15, 20])
  })

  it('picks whole-number steps when no count is given', () => {
    expect(ticks(250)).toEqual([0, 50, 100, 150, 200, 250])
    expect(ticks(20)).toEqual([0, 5, 10, 15, 20])
    expect(ticks(1)).toEqual([0, 1])
  })
})

describe('buildChart', () => {
  const pad = { top: 10, right: 10, bottom: 10, left: 10 }
  const series = [
    { ts: 100, queues: { a: 0, b: 10 } },
    { ts: 150, queues: { a: 5, b: 0 } },
    { ts: 200, queues: { a: 10 } },
  ]

  it('scales points into the padded area', () => {
    const chart = buildChart(series, { width: 120, height: 120, pad, tMin: 100, tMax: 200 })
    expect(chart.yMax).toBe(10)
    expect(chart.x(100)).toBe(10)
    expect(chart.x(200)).toBe(110)
    expect(chart.y(0)).toBe(110)
    expect(chart.y(10)).toBe(10)
    const a = chart.lines.find((l) => l.name === 'a')
    expect(a.d).toBe('M10.0,110.0 L60.0,60.0 L110.0,10.0')
    expect(a.last).toEqual([110, 10])
  })

  it('skips points where a queue is missing', () => {
    const chart = buildChart(series, { width: 120, height: 120, pad, tMin: 100, tMax: 200 })
    const b = chart.lines.find((l) => l.name === 'b')
    expect(b.d.split(' ')).toHaveLength(2)
  })

  it('handles an empty series', () => {
    const chart = buildChart([], { width: 120, height: 120, pad, tMin: 0, tMax: 10 })
    expect(chart.lines).toEqual([])
    expect(chart.yMax).toBe(1)
  })
})

describe('nearestIndex', () => {
  const s = [{ ts: 0 }, { ts: 10 }, { ts: 20 }]
  it.each([
    [-5, 0],
    [4, 0],
    [6, 1],
    [15, 1],
    [16, 2],
    [99, 2],
  ])('ts %s -> index %s', (ts, expected) => {
    expect(nearestIndex(s, ts)).toBe(expected)
  })

  it('returns -1 for an empty series', () => {
    expect(nearestIndex([], 5)).toBe(-1)
  })
})
