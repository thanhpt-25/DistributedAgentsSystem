// Pure helpers of the Audit log page (Console v2 Phase D1).
import type { AuditEntry } from '../api/types'
import type { Tone } from '../ui/parts'

export const AUDIT_STATUSES = ['2xx', '4xx', '5xx'] as const

export interface AuditFilters {
  action: string
  status: string
  fingerprint: string
  target: string
  since: string
  until: string
}

const FIELDS: (keyof AuditFilters)[] = ['action', 'status', 'fingerprint', 'target', 'since', 'until']

/** Filters from the URL; an unknown status is dropped. */
export function parseAuditFilters(p: URLSearchParams): AuditFilters {
  const read = (k: keyof AuditFilters) => p.get(k) ?? ''
  const status = read('status')
  return {
    action: read('action'),
    status: (AUDIT_STATUSES as readonly string[]).includes(status) || /^[1-5][0-9]{2}$/.test(status) ? status : '',
    fingerprint: read('fingerprint'),
    target: read('target'),
    since: read('since'),
    until: read('until'),
  }
}

/** The URL search params of `filters`: empty values are left out. */
export function auditParams(filters: AuditFilters): URLSearchParams {
  return new URLSearchParams(FIELDS.filter((k) => filters[k]).map((k) => [k, filters[k]]))
}

/** Badge color of an HTTP status: refusals stand out from other client errors. */
export function statusTone(status: number): Tone {
  if (status === 401 || status === 403) return 'danger'
  if (status >= 500) return 'danger'
  if (status >= 400) return 'warning'
  if (status >= 200 && status < 300) return 'success'
  return 'secondary'
}

/** "POST /v1/admin/dlq/{id}/replay" → { method: "POST", path: "/dlq/{id}/replay" } (the admin prefix dropped). */
export function splitAction(action: string): { method: string; path: string } {
  const space = action.indexOf(' ')
  if (space < 0) return { method: '', path: action }
  const path = action.slice(space + 1)
  return { method: action.slice(0, space), path: path.replace(/^\/v1\/admin(?=\/|$)/, '') || '/' }
}

/** Who made the call, for the table. */
export function actor(e: AuditEntry): string {
  if (!e.key_fingerprint) return 'unknown key'
  return e.operator ? `${e.key_fingerprint} (operator)` : e.key_fingerprint
}
