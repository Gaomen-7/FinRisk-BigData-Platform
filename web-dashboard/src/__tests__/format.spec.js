import { describe, expect, it } from 'vitest'
import {
  formatAmount,
  formatCell,
  formatDateTime,
  formatFixed,
  formatInt,
  formatMetricUnit,
  formatMetricValue,
  formatNumber,
  formatRatio,
  isRatioMetric,
  percentWidth,
  shortHash,
  stringifyObserved,
} from '../format.js'

describe('formatInt / formatNumber', () => {
  it('groups thousands', () => {
    expect(formatInt(100000)).toBe('100,000')
    expect(formatInt('8488')).toBe('8,488')
    expect(formatInt(0)).toBe('0')
  })
  it('returns dash for blank values', () => {
    expect(formatInt(null)).toBe('—')
    expect(formatInt(undefined)).toBe('—')
    expect(formatInt('')).toBe('—')
  })
  it('formats decimals with grouping and trimming', () => {
    expect(formatNumber(7019708.9945, 2)).toBe('7,019,708.99')
    expect(formatNumber(1.28229, 4)).toBe('1.2823')
    expect(formatNumber(1000, 2)).toBe('1,000')
    expect(formatNumber(-1234.5, 2)).toBe('-1,234.5')
  })
  it('formats fixed decimals', () => {
    expect(formatFixed(701970899450, 2)).toBe('701,970,899,450.00')
    expect(formatFixed(0, 2)).toBe('0.00')
    expect(formatAmount(7019708.9945)).toBe('7,019,708.99')
  })
})

describe('formatRatio', () => {
  it('renders backend ratios as percentages', () => {
    expect(formatRatio(0.08488)).toBe('8.488%')
    expect(formatRatio(0.8799)).toBe('87.99%')
    expect(formatRatio(0)).toBe('0%')
    expect(formatRatio(null)).toBe('—')
  })
})

describe('formatMetricValue', () => {
  const cases = [
    { value_type: 'int', unit: '户', value: 100000, expect: '100,000' },
    { value_type: 'int', unit: '户', value: 8488, expect: '8,488' },
    // real API shape: ratio metrics are value_type=float + unit=ratio
    { value_type: 'float', unit: 'ratio', value: 0.08488, expect: '8.488%' },
    { value_type: 'float', unit: 'ratio', value: 0, expect: '0%' },
    { value_type: 'float', unit: '元', value: 7019708.9945, expect: '7,019,708.99' },
    { value_type: 'float', unit: '个/户', value: 1.28229, expect: '1.2823' },
  ]
  cases.forEach((c) => {
    it(`formats ${c.value_type}/${c.unit}`, () => {
      expect(formatMetricValue(c)).toBe(c.expect)
    })
  })
  it('describes units', () => {
    expect(formatMetricUnit({ value_type: 'float', unit: 'ratio' })).toBe('比率')
    expect(isRatioMetric({ value_type: 'float', unit: 'ratio' })).toBe(true)
    expect(isRatioMetric({ value_type: 'int', unit: '户' })).toBe(false)
    expect(formatMetricUnit({ value_type: 'int', unit: '户' })).toBe('户')
  })
})

describe('formatDateTime / shortHash / cells', () => {
  it('formats ISO timestamps with UTC offset', () => {
    expect(formatDateTime('2026-12-28T15:27:06.936895+00:00')).toBe('2026-12-28 15:27:06 (UTC+00:00)')
    expect(formatDateTime('2026-12-29T03:29:37Z')).toBe('2026-12-29 03:29:37 (UTC)')
    expect(formatDateTime(null)).toBe('—')
  })
  it('shortens hashes', () => {
    expect(shortHash('46064fdd5d5e9cdd23d3', 12)).toBe('46064fdd5d5e')
    expect(shortHash('abc', 12)).toBe('abc')
  })
  it('renders cells safely as strings', () => {
    expect(formatCell(1)).toBe('1')
    expect(formatCell(null)).toBe('—')
    expect(formatCell({ a: 1 })).toBe('{"a":1}')
    expect(formatCell('<img src=x onerror=alert(1)>')).toBe('<img src=x onerror=alert(1)>')
  })
  it('stringifies observed values with sorted keys', () => {
    expect(stringifyObserved({ b: 1, a: 2 })).toBe('{"a":2,"b":1}')
    expect(stringifyObserved([1, 2])).toBe('[1,2]')
    expect(stringifyObserved(null)).toBe('—')
  })
  it('clamps bar widths', () => {
    expect(percentWidth(1, 2)).toBe(50)
    expect(percentWidth(5, 2)).toBe(100)
    expect(percentWidth(1, 0)).toBe(0)
  })
})