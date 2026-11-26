import { describe, expect, it } from 'vitest'
import { alertBadge, sortAlerts } from './alerts.js'

describe('alertBadge', () => {
  it('maps firing severity to tone and always has an icon and label', () => {
    expect(alertBadge({ status: 'firing', severity: 'critical' })).toEqual({
      label: 'Firing',
      icon: '!',
      tone: '--critical',
    })
    expect(alertBadge({ status: 'firing', severity: 'info' }).tone).toBe('--warning')
    for (const status of ['ok', 'pending', 'resolving', 'weird']) {
      const badge = alertBadge({ status, severity: 'warning' })
      expect(badge.icon).toBeTruthy()
      expect(badge.label).toBeTruthy()
    }
  })
})

describe('sortAlerts', () => {
  it('puts firing critical rules first and does not mutate input', () => {
    const input = [
      { name: 'b', status: 'ok', severity: 'critical' },
      { name: 'a', status: 'firing', severity: 'warning' },
      { name: 'c', status: 'firing', severity: 'critical' },
      { name: 'd', status: 'pending', severity: 'info' },
    ]
    expect(sortAlerts(input).map((a) => a.name)).toEqual(['c', 'a', 'd', 'b'])
    expect(input[0].name).toBe('b')
  })
})
