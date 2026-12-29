import { describe, expect, it } from 'vitest'
import { apiGet, apiPost, apiRequest, buildQuery } from '../api.js'

function jsonResponse(status, payload) {
  const text = typeof payload === 'string' ? payload : JSON.stringify(payload)
  return {
    ok: status >= 200 && status < 300,
    status,
    text: async () => text,
  }
}

describe('buildQuery', () => {
  it('omits empty values', () => {
    expect(buildQuery({ segment_type: undefined, stat_date: null, limit: 10 })).toBe('?limit=10')
  })
  it('returns empty string when nothing to add', () => {
    expect(buildQuery({})).toBe('')
    expect(buildQuery()).toBe('')
  })
  it('encodes values', () => {
    expect(buildQuery({ table: 'risk_mart.ads_portfolio_risk_d' })).toBe('?table=risk_mart.ads_portfolio_risk_d')
  })
})

describe('apiRequest', () => {
  it('uses relative same-origin paths only', async () => {
    const calls = []
    const fetchImpl = async (path) => {
      calls.push(path)
      return jsonResponse(200, { ok: true })
    }
    const res = await apiGet('/api/v1/overview', { fetchImpl })
    expect(res.ok).toBe(true)
    expect(res.status).toBe(200)
    expect(calls).toEqual(['/api/v1/overview'])
  })

  it('returns parsed error payload for HTTP errors', async () => {
    const fetchImpl = async () => jsonResponse(403, { message: 'blocked by AST', guard_status: 'REJECTED_POLICY' })
    const res = await apiPost('/api/v1/text2sql', { question: 'x' }, { fetchImpl })
    expect(res.ok).toBe(false)
    expect(res.status).toBe(403)
    expect(res.error).toBe('blocked by AST')
    expect(res.data.guard_status).toBe('REJECTED_POLICY')
  })

  it('flags invalid JSON', async () => {
    const fetchImpl = async () => jsonResponse(200, 'not-json')
    const res = await apiRequest('/api/health', { fetchImpl })
    expect(res.ok).toBe(false)
    expect(res.error).toBe('INVALID_JSON_RESPONSE')
  })

  it('maps thrown network errors', async () => {
    const fetchImpl = async () => { throw new Error('boom') }
    const res = await apiGet('/api/v1/overview', { fetchImpl })
    expect(res.ok).toBe(false)
    expect(res.status).toBe(0)
    expect(res.error).toBe('NETWORK_ERROR')
  })

  it('maps AbortError to REQUEST_TIMEOUT', async () => {
    const fetchImpl = async () => { const e = new Error('aborted'); e.name = 'AbortError'; throw e }
    const res = await apiRequest('/api/v1/overview', { fetchImpl, timeoutMs: 1 })
    expect(res.error).toBe('REQUEST_TIMEOUT')
  })

  it('sends JSON body with content-type on POST', async () => {
    let captured = null
    const fetchImpl = async (path, init) => {
      captured = { path, init }
      return jsonResponse(200, { answer_summary: 'ok' })
    }
    await apiPost('/api/v1/text2sql', { question: '违约率', execute: true }, { fetchImpl })
    expect(captured.path).toBe('/api/v1/text2sql')
    expect(captured.init.method).toBe('POST')
    expect(captured.init.headers['Content-Type']).toBe('application/json')
    expect(JSON.parse(captured.init.body)).toEqual({ question: '违约率', execute: true })
  })
})