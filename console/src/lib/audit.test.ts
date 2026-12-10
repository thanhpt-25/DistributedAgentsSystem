import { describe, expect, it } from 'vitest'
import { actor, auditParams, parseAuditFilters, splitAction, statusTone } from './audit'

const entry = { id: '1-0', at: '2026-12-10T12:00:00Z', action: 'POST /v1/admin/keys', target: null, http_status: 201, error_code: null, tenant: 'acme' }

describe('audit helpers', () => {
  it('reads filters from the URL and drops an unknown status', () => {
    expect(parseAuditFilters(new URLSearchParams('status=4xx&action=replay'))).toEqual({
      action: 'replay', status: '4xx', fingerprint: '', target: '', since: '', until: '',
    })
    expect(parseAuditFilters(new URLSearchParams('status=403')).status).toBe('403')
    expect(parseAuditFilters(new URLSearchParams('status=9xx')).status).toBe('')
  })

  it('writes only the filters that are set', () => {
    const filters = { action: '', status: '5xx', fingerprint: 'abc', target: '', since: '', until: '' }
    expect(auditParams(filters).toString()).toBe('status=5xx&fingerprint=abc')
  })

  it('colors refusals and server errors as danger', () => {
    expect(statusTone(403)).toBe('danger')
    expect(statusTone(401)).toBe('danger')
    expect(statusTone(503)).toBe('danger')
    expect(statusTone(404)).toBe('warning')
    expect(statusTone(202)).toBe('success')
    expect(statusTone(302)).toBe('secondary')
  })

  it('splits an action and drops the admin prefix', () => {
    expect(splitAction('POST /v1/admin/dlq/{dead_letter_id}/replay')).toEqual({ method: 'POST', path: '/dlq/{dead_letter_id}/replay' })
    expect(splitAction('GET /v1/admin')).toEqual({ method: 'GET', path: '/' })
    expect(splitAction('GET _unmatched')).toEqual({ method: 'GET', path: '_unmatched' })
    expect(splitAction('odd')).toEqual({ method: '', path: 'odd' })
  })

  it('names the key and marks an Operator', () => {
    expect(actor({ ...entry, key_fingerprint: 'abc', operator: true })).toBe('abc (operator)')
    expect(actor({ ...entry, key_fingerprint: 'abc', operator: false })).toBe('abc')
    expect(actor({ ...entry, key_fingerprint: null, operator: null })).toBe('unknown key')
  })
})
