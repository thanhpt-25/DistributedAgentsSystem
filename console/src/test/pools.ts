import type { WorkerPool } from '../api/types'

/** A stable pool of two Workers, for tests. */
export const pool = (over: Partial<WorkerPool> = {}, observed: Partial<NonNullable<WorkerPool['observed']>> = {}): WorkerPool => ({
  name: 'research', capabilities: ['research'], mode: 'replicas', version: 3, default: { replicas: 2 }, desired: { replicas: null, concurrency_limit: null },
  observed: { phase: 'stable', replicas: 2, ready: 2, min_replicas: null, max_replicas: null, error: null, at: '2026-12-24T10:00:00Z', restart: null, ...observed },
  members: [
    { agent_id: 'das-worker-research-7d9f8c6b5-aaaa1', status: 'Available', in_flight: 2, concurrency_limit: 4 },
    { agent_id: 'das-worker-research-7d9f8c6b5-aaaa2', status: 'Available', in_flight: 0, concurrency_limit: 4 },
  ],
  ...over,
})
