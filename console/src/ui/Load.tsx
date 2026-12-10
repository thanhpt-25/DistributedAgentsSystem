// In-flight work against a concurrency limit, as a bar that turns red when nearly full.
import { CProgress } from '@coreui/react'
import { num } from '../lib/format'

const HOT_PCT = 80

export default function Load({ inFlight, limit }: { inFlight: number; limit: number | null | undefined }) {
  if (!limit) return <span className="text-body-secondary">{num(inFlight)}</span>
  const pct = Math.min(100, Math.round((inFlight / limit) * 100))
  return (
    <div className="d-flex align-items-center gap-2" title={`${inFlight} of ${limit}`}>
      <CProgress className="flex-grow-1" style={{ minWidth: 60 }} value={pct} color={pct >= HOT_PCT ? 'danger' : 'success'} />
      <span className="mono small">{inFlight}/{limit}</span>
    </div>
  )
}
