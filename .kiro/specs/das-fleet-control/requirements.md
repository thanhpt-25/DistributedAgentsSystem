# Requirements Document: DAS Console v2 Phase E, Fleet Control

## Introduction

Phase E of `docs/plans/admin-console-v2.md` (decision Q1: the console controls the fleet) lets an Operator change what
the running agents do. It ships in two parts:

- **E1** needs no orchestrator and works on Compose and Kubernetes alike: concurrency of a running Worker, pausing a
  Capability, a soft restart. PRs: E1a backend, E1b console.
- **E2** is the `das controller` role that changes the size of worker pools on Kubernetes. Q8 of the plan was decided on
  2026-12-24: Kubernetes only, because on Compose it would need the Docker socket, which is root on the host. PRs: E2a
  controller, chart and API; E2b console; E2c creating and deleting pools, decided against (Req 12).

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
- **Pool**: one entry of `workers:` in the Helm values, which is one worker Deployment. Its members are the Workers whose
  agent id is the name of a pod of that Deployment.
- **Fleet_Controller**: the `das controller` process, the only DAS process that calls the Kubernetes API.
- **Desired_Pool** / **Observed_Pool**: what an Operator asked of a Pool / what the Fleet_Controller last saw and did.
- **Retire_Request**: the Fleet_Controller's request that one Worker drain because the Pool is about to shrink.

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

### Requirement 6: Fleet_Controller (E2a)

1. THE chart SHALL deploy the Fleet_Controller only with `controller.enabled: true`; the default is false, and the rendered
   chart is then the same as before E2.
2. THE Gateway SHALL never call Kubernetes. It writes the Desired_Pool to Redis; the Fleet_Controller reconciles it.
3. WHEN several Fleet_Controllers run, only the holder of a lease in Redis SHALL act. WHEN the holder dies, another SHALL
   take over within the lease duration (default 15 s) and continue from the state in Redis and Kubernetes alone.
4. WHILE no Fleet_Controller runs, Requests, Jobs, and the controls of E1 SHALL work as before.
5. A failure of Redis or of the Kubernetes API SHALL be logged, shown in the Observed_Pool and retried with backoff; it
   SHALL never make the Fleet_Controller change a Pool it could not read.

### Requirement 7: Scaling a Pool (E2a, AG-7)

1. `PUT /v1/admin/pools/{name}` with `{"replicas": 1..controller.maxReplicas}` (default maximum 20) SHALL store the
   Desired_Pool; `{"replicas": null}` SHALL return the Pool to the replicas of the Helm values. Zero is refused with
   `400`: Jobs of a Capability without a Worker fail after `limits.capability_wait`, and a pause (Req 3) does not.
2. THE body SHALL carry the version it read (`If-Match`), as the Config_Store does; a stale one answers `409`.
3. WHEN a Pool grows, THE Fleet_Controller SHALL set the replicas at once.
4. WHEN a Pool shrinks, THE Fleet_Controller SHALL first send a Retire_Request to the Workers with the fewest Jobs in
   flight, wait until each is drained or `controller.drainTimeout` (default 600 s) passes, wait until Kubernetes reports
   them not ready, and only then lower the replicas, so that Kubernetes removes those pods.
5. No Job SHALL be lost, fail or reach the dead-letter queue because a Pool changed size, also when the timeout passes.
6. WHEN the Desired_Pool changes during a shrink, THE Fleet_Controller SHALL withdraw the Retire_Requests no longer
   needed, and those Workers SHALL take Jobs again. A Worker an Operator drained SHALL stay drained.
7. WHEN the Fleet_Controller stops renewing a Retire_Request, it SHALL expire within 60 s and the Worker SHALL take Jobs
   again.
8. `helm upgrade` SHALL not undo the Desired_Pool: with the controller enabled the chart leaves `replicas` out.

### Requirement 8: Pools that KEDA scales (E2a)

1. WHERE `keda.enabled`, a Pool SHALL take `{"min_replicas", "max_replicas"}` instead of `replicas`, with
   `1 <= min <= max <= controller.maxReplicas`; the other form answers `409 pool_mode`.
2. THE Fleet_Controller SHALL patch only these two fields of the ScaledObject and SHALL never set the replicas itself.
3. A shrink that KEDA decides is not drained by the Fleet_Controller; it ends through the graceful shutdown, as today.

### Requirement 9: Concurrency and rolling restart of a Pool (E2a, AG-8, AG-9)

1. `PUT /v1/admin/pools/{name}` SHALL accept `{"concurrency_limit": 1..100 | null}` for every member, including Workers
   that join later. The Concurrency_Override of one agent (Req 1) wins over the Pool's.
2. `POST /v1/admin/pools/{name}/restart` SHALL restart the members one at a time with Restart_Requests (Req 2), waiting
   until each is Available again before the next.
3. IF a member does not return within `controller.drainTimeout` plus 120 s (its drain, then its start), THEN the restart SHALL stop there and the Observed_Pool
   SHALL name the member. A new restart or a resize replaces a stopped one.

### Requirement 10: What an Operator sees (E2a)

1. `GET /v1/admin/pools` and `GET /v1/admin/pools/{name}` SHALL show, per Pool, its Capabilities, mode (`replicas` or
   `keda`), Desired_Pool, Observed_Pool (replicas, ready, phase, last error, time) and members.
2. The phase SHALL be one of `stable`, `growing`, `draining`, `restarting`, `failed`.
3. WHERE no Fleet_Controller has reported within three lease durations, THE answer SHALL say so (`"controller": null`),
   and a write SHALL answer `409 controller_unavailable` instead of storing something nobody will apply. On Compose this
   is always the case.
4. Every route SHALL be Operator-only, in `ROUTE_SCOPES`, rate limited and audited.

### Requirement 11: Least privilege (E2a)

1. THE Fleet_Controller SHALL have its own ServiceAccount; every other pod keeps running without a token.
2. Its Role SHALL be namespaced and name each object: `get` on the Pool Deployments, `patch` on their `scale`
   subresource, and, only with KEDA, `get` and `patch` on their ScaledObjects. It SHALL have no access to Secrets, pods,
   or the Deployments' own spec, and no `create` or `delete`.
3. THE Fleet_Controller SHALL hold no API key, no LLM key and no RabbitMQ credential; it needs only Redis.
4. A test SHALL compare the rendered Role with this list, so that a wider grant fails CI.

### Requirement 12: Creating and deleting Pools (E2c, AG-11; decided against)

Creating a Deployment lets the creator run any image with any Secret of the namespace, and Kubernetes RBAC cannot narrow
`create` by name or label. E2a therefore controls only the Pools of the Helm values.
Decided on 2026-12-24: the console does not create or delete Pools. They are added and removed through the Helm values.

### Requirement 13: Proof on a cluster (E2a)

THE kind suite SHALL show, with Requests running: a Pool growing and shrinking with every Job succeeding on its first
attempt and an empty dead-letter queue; a second Fleet_Controller taking over from a killed one during a shrink; the
system completing Requests with no Fleet_Controller; a `helm upgrade` that keeps the Desired_Pool; and the Fleet_Controller
being refused when it reads a Secret or patches another Deployment.
