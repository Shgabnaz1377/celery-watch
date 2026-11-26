// How an alert rule's state is shown: always an icon + a label, never colour alone.

const BADGES = {
  ok: { label: 'OK', icon: '✓', tone: '--good' },
  pending: { label: 'Pending', icon: '…', tone: '--warning' },
  resolving: { label: 'Clearing', icon: '↓', tone: '--serious' },
}

const FIRING_TONE = { info: '--warning', warning: '--serious', critical: '--critical' }

export function alertBadge(alert) {
  if (alert.status === 'firing') {
    return { label: 'Firing', icon: '!', tone: FIRING_TONE[alert.severity] || '--critical' }
  }
  return BADGES[alert.status] || { label: alert.status, icon: '?', tone: '--axis' }
}

/** Firing first (critical before warning before info), then pending, clearing, ok. */
export function sortAlerts(alerts) {
  const statusRank = { firing: 0, resolving: 1, pending: 2, ok: 3 }
  const severityRank = { critical: 0, warning: 1, info: 2 }
  return [...alerts].sort(
    (a, b) =>
      (statusRank[a.status] ?? 9) - (statusRank[b.status] ?? 9) ||
      (severityRank[a.severity] ?? 9) - (severityRank[b.severity] ?? 9) ||
      a.name.localeCompare(b.name),
  )
}
