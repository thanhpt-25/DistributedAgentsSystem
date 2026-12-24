# Requirements Document: DAS Console v2 Phase E, Fleet Control

## Introduction

Phase E of `docs/plans/admin-console-v2.md` (decision Q1: the console controls the fleet) lets an Operator change what
the running agents do. It ships in two parts:

- **E1** needs no orchestrator and works on Compose and Kubernetes alike: concurrency of a running Worker, pausing a
  Capability, a soft restart. PRs: E1a backend, E1b console.
- **E2** is the `das controller` role that reconciles worker pools to Kubernetes (scale, pool CRUD, rolling restart).
  It depends on Q8 of the plan (Kubernetes only, or Compose too), so its requirements are written when E2 starts.

Everything here is optional state in Redis: with none of the keys below the system behaves exactly as before Phase E.
Agents read this state themselves; the Gateway only writes it, so a Gateway needs no new privilege and no new RPC.
Request, Job, codec and event formats do not change.

## Glossary

- **Concurrency_Override**: an Operator's in-flight Job limit for one Worker, used instead of
  `worker.concurrency_limit` while it is set.
- **Restart_Request**: an Operator's request that one agent drain and exit with code 0, so that its orchestrator
  starts it again.
- **Paused_Capability**: a Capability for which Managers dispatch no new Job.
- **Fleet_Watcher**: the task in a Manager or Worker that applies the Concurrency_Override and Restart_Request.

## Requirements

### Requirement 1: Concurrency of a running Worker (E1, AG-8)

1. `PUT /v1/admin/agents/{agent_id}/concurrency` with `{"concurrency_limit": 1..100}` SHALL store the
   Concurrency_Override; `{"concurrency_limit": null}` SHALL remove it, which returns the Worker to its configured limit.
2. THE Worker SHALL apply a change within one heartbeat interval, without a restart.
3. WHEN the new limit is below the Jobs in flight, THE Worker SHALL finish them all and pull nothing new until fewer
   than the limit remain; no Job is cancelled or requeued.
4. THE Agent_Registry record and `das_worker_concurrency_limit` SHALL show the limit in force.
5. An override belongs to an agent id. A Worker that starts again with the same id (a Helm pod whose container
   restarts) SHALL start with it; a Worker that draws a new id starts with its configured limit. The key expires 30 days
   after the agent last checked in.
6. An agent that is not a Worker answers `409 agent_state`; an unknown one `404`; a bad value `400 invalid_request`.

### Requirement 2: Soft restart (E1, AG-9)

1. `POST /v1/admin/agents/{agent_id}/restart` with an optional `{"timeout_seconds": 1..3600}` (default 300) SHALL store
   a Restart_Request and answer `202`. A second call while one is pending changes nothing and answers the pending one.
2. WITHIN one heartbeat interval THE agent SHALL drain (a Manager also releases its Leases, so another Manager takes
   its Requests over), wait until nothing is in flight or the timeout passes, then shut down gracefully with exit code 0.
   Jobs still running after the timeout go through the normal shutdown (Req 11.3 of Phase 1): requeued, not lost.
3. An undrain while the agent waits SHALL cancel the restart.
4. A Restart_Request SHALL never restart an agent twice: a process that starts deletes a request made to its id before.
5. A Gateway answers `409 agent_state`, as does an Unavailable agent; an unknown one answers `404`.
6. An agent that never picks the request up (an older version) SHALL not find it later: it expires after 5 minutes.

### Requirement 3: Pausing a Capability (E1, AG-10)

1. `POST /v1/admin/capabilities/{capability}/pause` with an optional `{"note"}` (at most 500 characters) SHALL mark the
   Capability paused with the time and the caller's fingerprint; `.../resume` SHALL remove the mark. Both are
   idempotent. Pausing a Capability no registered Worker advertises answers `404`; resuming never does.
2. WHILE any Capability a Job requires is paused, THE Manager SHALL not dispatch it: a first attempt, a retry and a
   Replay all wait in Ready. A Job waiting for a pause never fails with `no capable worker`.
3. WHEN the Capability is resumed, waiting Jobs SHALL be dispatched on the Manager's next tick.
4. A Job already dispatched is not recalled: Jobs in the queue and in flight finish, and a Manager that takes a Request
   over may publish an already dispatched Job again, as at any takeover.
5. THE Manager SHALL read the marks in the same atomic registry snapshot it already takes on every tick, with no
   additional round trip.
6. Cancel and budget stop SHALL treat a Job waiting for a pause like one waiting for a Worker.
7. `GET /v1/admin/capabilities` SHALL show each mark, and list a paused Capability even when no Worker advertises it.

### Requirement 4: Access, audit and visibility (E1)

1. Every route of Req 1 to 3 SHALL be Operator-only, in `ROUTE_SCOPES`, rate limited and audited like other admin calls.
2. `GET /v1/admin/agents/{agent_id}/controls` SHALL show the limit in force, the Concurrency_Override and the pending
   Restart_Request with its state (`requested`, `draining`).
3. A Redis failure while an agent reads its controls SHALL be logged and SHALL not stop the agent.

### Requirement 5: Console (E1b)

1. The agent page SHALL offer an Operator "Concurrency" (Worker) and "Restart", each with a confirmation that names the
   Jobs in flight, and show an override and a restart in progress.
2. The Capabilities page SHALL offer Pause and Resume with a confirmation, and show who paused it, when and why.
3. The Overview SHALL show a warning while any Capability is paused.
