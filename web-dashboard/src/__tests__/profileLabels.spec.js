import { describe, expect, it } from 'vitest'
import { PROFILE_FIELD_LABELS, PROFILE_FIELD_ORDER, profileFieldLabel } from '../profileLabels.js'

describe('profileLabels', () => {
  it('covers the 21 HBase profile fields', () => {
    expect(PROFILE_FIELD_ORDER).toHaveLength(21)
    expect(new Set(PROFILE_FIELD_ORDER).size).toBe(21)
    PROFILE_FIELD_ORDER.forEach((k) => {
      expect(typeof PROFILE_FIELD_LABELS[k]).toBe('string')
      expect(PROFILE_FIELD_LABELS[k].length).toBeGreaterThan(0)
    })
  })
  it('falls back to raw key for unknown fields', () => {
    expect(profileFieldLabel('unknown_field')).toBe('unknown_field')
    expect(profileFieldLabel('amt_credit')).toBe('授信金额（元）')
  })
})