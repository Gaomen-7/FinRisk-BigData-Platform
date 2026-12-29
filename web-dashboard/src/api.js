// Same-origin API client. Every path is relative ("/api/v1/..."): the browser
// talks only to the Nginx origin that served the page, which reverse-proxies /api/
// to fin-api:8000. No external host and no mock fallback exists here.

export const DEFAULT_TIMEOUT_MS = 25000

export function buildQuery(params) {
  const usp = new URLSearchParams()
  Object.keys(params || {}).forEach((k) => {
    const v = params[k]
    if (v !== undefined && v !== null && v !== '') usp.append(k, String(v))
  })
  const q = usp.toString()
  return q ? `?${q}` : ''
}

export async function apiRequest(path, options = {}) {
  const {
    method = 'GET',
    body,
    timeoutMs = DEFAULT_TIMEOUT_MS,
    fetchImpl,
  } = options
  const doFetch = fetchImpl || (typeof fetch === 'function' ? fetch.bind(globalThis) : null)
  if (!doFetch) {
    return { ok: false, status: 0, data: null, error: 'FETCH_UNAVAILABLE' }
  }
  const controller = typeof AbortController === 'function' ? new AbortController() : null
  const timer = controller ? setTimeout(() => controller.abort(), timeoutMs) : null
  try {
    const res = await doFetch(path, {
      method,
      headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: controller ? controller.signal : undefined,
    })
    const text = await res.text()
    let data = null
    let parseError = false
    try {
      data = text ? JSON.parse(text) : null
    } catch (e) {
      parseError = true
    }
    const fallbackMsg = parseError ? 'INVALID_JSON_RESPONSE' : `HTTP ${res.status}`
    const serverMsg = data && (data.message || data.answer_summary)
    const error = res.ok && !parseError ? null : (serverMsg || fallbackMsg)
    return { ok: res.ok && !parseError, status: res.status, data, error }
  } catch (e) {
    const aborted = e && e.name === 'AbortError'
    return { ok: false, status: 0, data: null, error: aborted ? 'REQUEST_TIMEOUT' : 'NETWORK_ERROR' }
  } finally {
    if (timer) clearTimeout(timer)
  }
}

export function apiGet(path, options = {}) {
  return apiRequest(path, { ...options, method: 'GET' })
}

export function apiPost(path, body, options = {}) {
  return apiRequest(path, { ...options, method: 'POST', body })
}