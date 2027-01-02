import { render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import type { LiveEvent } from '../api/types'
import { VirtualLiveTable } from './LiveTable'

const KEPT = 2000
const MAX_ROWS = 100

const events: LiveEvent[] = Array.from({ length: KEPT }, (_, i) => ({
  event_id: `${i}-0`, request_id: `req-${i}`, tenant: 'acme', type: 'job.transition', capabilities: ['research'],
  data: { job_id: `j${i}`, from: 'Ready', to: 'Dispatched', attempt: 1, worker_id: null },
}) as unknown as LiveEvent)

describe('VirtualLiveTable', () => {
  it('holds a few dozen row elements for 2,000 events, and draws the first ones', () => {
    render(<MemoryRouter><VirtualLiveTable rows={events} showTenant={false} /></MemoryRouter>)
    const rows = screen.getAllByRole('row')
    expect(rows.length).toBeGreaterThan(10)
    expect(rows.length).toBeLessThanOrEqual(MAX_ROWS)
    expect(screen.getByText('req-0')).toBeInTheDocument()
    expect(screen.queryByText('req-1999')).toBeNull()
    expect(screen.getByRole('region', { name: 'The feed, newest first' })).toBeInTheDocument()
  })

  it('says so when there is no event', () => {
    render(<MemoryRouter><VirtualLiveTable rows={[]} showTenant /></MemoryRouter>)
    expect(screen.getByText(/No events yet/)).toBeInTheDocument()
  })
})
