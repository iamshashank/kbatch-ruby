const compact = new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 1 })
const full = new Intl.NumberFormat()

export function fmtNum(n: number | null | undefined): string {
  if (n == null || Number.isNaN(n)) return '—'
  return Math.abs(n) >= 100_000 ? compact.format(n) : full.format(n)
}

export function fmtExact(n: number | null | undefined): string {
  if (n == null || Number.isNaN(n)) return '—'
  return full.format(n)
}

export function fmtPct(ratio: number | null | undefined, digits = 1): string {
  if (ratio == null || Number.isNaN(ratio)) return '—'
  return `${(ratio * 100).toFixed(digits)}%`
}

export function fmtDuration(ms: number | null | undefined): string {
  if (ms == null || Number.isNaN(ms)) return '—'
  if (ms < 1) return '<1 ms'
  if (ms < 1000) return `${Math.round(ms)} ms`
  const s = ms / 1000
  if (s < 60) return `${s.toFixed(s < 10 ? 2 : 1)} s`
  const m = Math.floor(s / 60)
  if (m < 60) return `${m}m ${Math.round(s % 60)}s`
  const h = Math.floor(m / 60)
  if (h < 48) return `${h}h ${m % 60}m`
  return `${Math.floor(h / 24)}d ${h % 24}h`
}

export function fmtAgo(ms: number | null | undefined): string {
  if (!ms) return '—'
  const d = Date.now() - ms
  if (d < 0) return `in ${fmtDuration(-d)}`
  if (d < 5000) return 'just now'
  return `${fmtDuration(d)} ago`
}

export function fmtIn(ms: number | null | undefined): string {
  if (!ms) return '—'
  const d = ms - Date.now()
  if (d <= 0) return d > -60_000 ? 'due now' : `overdue ${fmtDuration(-d)}`
  return `in ${fmtDuration(d)}`
}

export function fmtTime(ms: number | null | undefined): string {
  if (!ms) return '—'
  return new Date(ms).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' })
}

export function fmtClock(ms: number): string {
  return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
}

export function fmtRetention(ms: number | null | undefined): string {
  if (ms == null) return '—'
  if (ms < 0) return 'infinite'
  return fmtDuration(ms)
}

export function truncate(s: string, n: number): string {
  return s.length > n ? `${s.slice(0, n - 1)}…` : s
}

export function shortId(id: string | undefined | null, n = 14): string {
  if (!id) return '—'
  return id.length > n ? `${id.slice(0, n)}…` : id
}
