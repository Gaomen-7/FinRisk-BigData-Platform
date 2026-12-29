// Pure formatting helpers shared by all dashboard views (unit-tested with Vitest).

export const DASH = '—'

export function isBlank(v) {
  return v === null || v === undefined || v === ''
}

function trimFixed(n, maxDecimals) {
  const fixed = n.toFixed(maxDecimals)
  if (!fixed.includes('.')) return fixed
  return fixed.replace(/0+$/, '').replace(/\.$/, '')
}

export function formatInt(v) {
  if (isBlank(v)) return DASH
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  return Math.round(n).toLocaleString('en-US')
}

export function formatNumber(v, maxDecimals = 4) {
  if (isBlank(v)) return DASH
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  const trimmed = trimFixed(n, maxDecimals)
  const negative = trimmed.startsWith('-')
  const body = negative ? trimmed.slice(1) : trimmed
  const [intPart, fracPart] = body.split('.')
  const grouped = Number(intPart).toLocaleString('en-US')
  const out = fracPart ? `${grouped}.${fracPart}` : grouped
  return negative ? `-${out}` : out
}

export function formatFixed(v, decimals = 2) {
  if (isBlank(v)) return DASH
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  const negative = n < 0
  const body = Math.abs(n).toFixed(decimals)
  const [intPart, fracPart] = body.split('.')
  const grouped = Number(intPart).toLocaleString('en-US')
  const out = fracPart ? `${grouped}.${fracPart}` : grouped
  return negative ? `-${out}` : out
}

export function formatRatio(v) {
  if (isBlank(v)) return DASH
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  return `${trimFixed(n * 100, 4)}%`
}

export function formatAmount(v) {
  return formatNumber(v, 2)
}

// Backend metric contract: ratio metrics carry unit="ratio" with value_type="float".
export function isRatioMetric(metric) {
  return !!metric && (metric.unit === 'ratio' || metric.value_type === 'ratio')
}

export function formatMetricValue(metric) {
  if (!metric) return DASH
  const v = metric.value
  if (isRatioMetric(metric)) return formatRatio(v)
  if (metric.value_type === 'int') return formatInt(v)
  if (isBlank(v)) return DASH
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  const decimals = metric.unit === '元' ? 2 : 4
  return formatNumber(n, decimals)
}

export function formatMetricUnit(metric) {
  if (!metric) return ''
  if (isRatioMetric(metric)) return '比率'
  return metric.unit || ''
}

export function formatDateTime(iso) {
  if (isBlank(iso)) return DASH
  const s = String(iso)
  const m = s.match(/^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})/)
  if (!m) return s
  let tz = ''
  if (s.endsWith('Z')) tz = 'UTC'
  else {
    const z = s.match(/([+-]\d{2}:\d{2})$/)
    if (z) tz = `UTC${z[1]}`
  }
  return tz ? `${m[1]} ${m[2]} (${tz})` : `${m[1]} ${m[2]}`
}

export function shortHash(h, n = 12) {
  if (isBlank(h)) return DASH
  const s = String(h)
  return s.length <= n ? s : s.slice(0, n)
}

export function stringifyObserved(v) {
  if (v === null || v === undefined) return DASH
  if (typeof v !== 'object') return String(v)
  try {
    if (Array.isArray(v)) return JSON.stringify(v)
    const sorted = {}
    Object.keys(v).sort().forEach((k) => { sorted[k] = v[k] })
    return JSON.stringify(sorted)
  } catch (e) {
    return String(v)
  }
}

export function formatCell(v) {
  if (v === null || v === undefined) return DASH
  if (typeof v === 'object') {
    try { return JSON.stringify(v) } catch (e) { return String(v) }
  }
  return String(v)
}

export function percentWidth(value, max) {
  const n = Number(value)
  const m = Number(max)
  if (!Number.isFinite(n) || !Number.isFinite(m) || m <= 0) return 0
  const pct = (n / m) * 100
  if (!Number.isFinite(pct)) return 0
  return Math.max(0, Math.min(100, pct))
}