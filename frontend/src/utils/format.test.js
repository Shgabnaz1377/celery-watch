import { describe, expect, it } from 'vitest'
import {
  formatAgo,
  formatCount,
  formatDuration,
  formatPercent,
  splitHostname,
} from './format.js'

describe('formatDuration', () => {
  it.each([
    [null, '—'],
    [0.0423, '42 ms'],
    [0.9996, '1000 ms'],
    [2.44, '2.4 s'],
    [42.4, '42 s'],
    [185, '3m 05s'],
    [7800, '2h 10m'],
    [-3, '0 ms'],
  ])('%s -> %s', (input, expected) => {
    expect(formatDuration(input)).toBe(expected)
  })
})

describe('formatPercent', () => {
  it('formats ratios and handles missing values', () => {
    expect(formatPercent(0.125)).toBe('12.5%')
    expect(formatPercent(1, 0)).toBe('100%')
    expect(formatPercent(null)).toBe('—')
  })
})

describe('formatAgo', () => {
  const now = 1_000_000
  it.each([
    [now - 1, 'just now'],
    [now - 42, '42s ago'],
    [now - 300, '5m ago'],
    [now - 3 * 3600, '3h ago'],
    [now - 2 * 86400, '2d ago'],
    [now + 30, 'just now'],
    [0, '—'],
  ])('%s -> %s', (ts, expected) => {
    expect(formatAgo(ts, now)).toBe(expected)
  })
})

describe('formatCount', () => {
  it('abbreviates large numbers only', () => {
    expect(formatCount(1234)).toBe('1,234')
    expect(formatCount(12345)).toBe('12.3k')
    expect(formatCount(undefined)).toBe('—')
  })
})

describe('splitHostname', () => {
  it('splits node name from host', () => {
    expect(splitHostname('worker-a@box-1')).toEqual({ name: 'worker-a', host: 'box-1' })
    expect(splitHostname('plain')).toEqual({ name: 'plain', host: '' })
  })
})
