// Small, pure formatting helpers used across the dashboard.

const DASH = '—'

/** Seconds -> "180 ms", "2.4 s", "3m 05s", "2h 10m". */
export function formatDuration(seconds) {
  if (seconds === null || seconds === undefined || Number.isNaN(seconds)) return DASH
  if (seconds < 0) seconds = 0
  if (seconds < 1) return `${Math.round(seconds * 1000)} ms`
  if (seconds < 60) return `${seconds < 10 ? seconds.toFixed(1) : Math.round(seconds)} s`
  const total = Math.round(seconds)
  if (total < 3600) {
    const m = Math.floor(total / 60)
    const s = total % 60
    return `${m}m ${String(s).padStart(2, '0')}s`
  }
  const h = Math.floor(total / 3600)
  const m = Math.floor((total % 3600) / 60)
  return `${h}h ${String(m).padStart(2, '0')}m`
}

/** Ratio in [0, 1] -> "12.5%". */
export function formatPercent(ratio, digits = 1) {
  if (ratio === null || ratio === undefined || Number.isNaN(ratio)) return DASH
  return `${(ratio * 100).toFixed(digits)}%`
}

/** Unix timestamps (seconds) -> "just now", "42s ago", "5m ago", "3h ago", "2d ago". */
export function formatAgo(ts, now = Date.now() / 1000) {
  if (!ts) return DASH
  const diff = Math.max(0, now - ts)
  if (diff < 2) return 'just now'
  if (diff < 60) return `${Math.floor(diff)}s ago`
  if (diff < 3600) return `${Math.floor(diff / 60)}m ago`
  if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`
  return `${Math.floor(diff / 86400)}d ago`
}

/** Unix timestamp (seconds) -> local "HH:MM:SS". */
export function formatClock(ts) {
  if (!ts) return DASH
  return new Date(ts * 1000).toLocaleTimeString([], { hour12: false })
}

/** 1234 -> "1,234"; 12345 -> "12.3k". */
export function formatCount(n) {
  if (n === null || n === undefined) return DASH
  if (Math.abs(n) >= 10000) return `${(n / 1000).toFixed(1)}k`
  return n.toLocaleString('en-US')
}

/** "celery@host-1.example" -> { name: "celery", host: "host-1.example" } */
export function splitHostname(hostname) {
  const at = hostname.indexOf('@')
  if (at === -1) return { name: hostname, host: '' }
  return { name: hostname.slice(0, at), host: hostname.slice(at + 1) }
}
