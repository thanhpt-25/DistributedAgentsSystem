# Design Document: DAS Console v2 Phase E, Fleet Control

## E1: controls without an orchestrator

### Redis keys

| Key | Type | Content | Written by |
|---|---|---|---|
| `das:fleet:concurrency:{agent_id}` | string, TTL 30 d | the Concurrency_Override, an integer | Gateway; the agent restarts the TTL |
| `das:fleet:restart:{agent_id}` | string, TTL 5 min, then timeout + 60 s | `{"state", "requested_at", "timeout_seconds", "fingerprint"}` | Gateway (`SET NX`), agent (state, delete) |
| `das:fleet:paused` | hash | Capability to `{"at", "fingerprint", "note"}` | Gateway |

Each write is one Redis command on one key, so no Lua script is needed. None of these keys takes part in a Request's
state, which still changes only through the fenced scripts.

### Why agents read, rather than the Gateway calling them

Drain uses `agent_control` over the RPC transport. The controls of E1 are desired state instead: an override has to
survive a restart and a missed message, and E2's controller will write the same keys for a whole pool. A new
`agent_control` command would also change the codec, which the wire-format baselines pin.

### Fleet_Watcher (`das/state/fleet_watch.py`)

One per Manager and Worker, started by `run_agent` next to the ConfigWatcher, checking once per heartbeat interval.

1. `prepare()` before the agent starts: delete a leftover Restart_Request (Req 2.4) and apply the override, so the
   Worker registers with the right limit.
2. `check()`: apply an override that changed (`Worker.set_concurrency`); then, if a Restart_Request is `requested`, set
   it `draining` and run the restart.
3. Restart: `drain`, poll `in_flight` until 0 or the timeout, stop early if the agent was undrained (delete the request),
   else set the process's stop event. `run_agent` returns exit code 0 by its normal path.

`InFlightLimiter.resize` changes the capacity in place: lowering it leaves slots taken and hands out none until
`in_use < capacity`; raising it wakes waiters at once.

### Pause in the Manager

`RegistrySnapshot.paused` comes from the snapshot script (one more key read in the same call). The driver passes it in
`StepContext.paused`, and the pure reducer decides:

- `try_dispatch` refuses a Job that requires a Paused_Capability, so the Job takes the existing capability-wait path;
- the capability-wait pass never fails a paused Job. When the wait runs out it starts again, which costs one write per
  `capability_wait`, not one per tick.

A direct Job (Phase 8 Req 17) requires no Capability and is never paused.

## E2: `das controller`

```text
Console -> Gateway --writes--> Redis: desired pool --reads--> Fleet_Controller --> Kubernetes: scale, ScaledObject
                                 ^                                 |
                                 +---- observed pool, lease -------+
                                 +---- Retire_Request, Restart_Request, pool concurrency --> Workers (Fleet_Watcher)
```

### What differs from section 5.5 of the plan, and why

| Plan | Here | Why |
|---|---|---|
| Role limited by the label `part-of=das` | Role limited by object names | RBAC has no label selector; `resourceNames` is what it offers |
| Mark the pods to remove with `pod-deletion-cost` | Rely on readiness | A drained Worker already fails `/readyz` (`not_draining`), and a ReplicaSet removes pods that are not ready before it looks at the cost. This needs no right to patch pods |
| Rolling restart by a Deployment annotation | Restart_Requests of E1, one member at a time | Patching a Deployment allows changing its image and its Secrets |
| Pool CRUD in the same step | Split off as E2c | `create` on Deployments cannot be narrowed (Req 12) |

### Redis keys

| Key | Type | Content | Written by |
|---|---|---|---|
| `das:fleet:pool:{name}` | string | Desired_Pool: `version`, `replicas` or `min_replicas`/`max_replicas`, `concurrency_limit`, `restart` | Gateway (Lua, compares the version) |
| `das:fleet:pool:{name}:observed` | string, TTL | Observed_Pool | Fleet_Controller |
| `das:fleet:pools` | string, TTL | the Pools the chart declares, and the time of the last report | Fleet_Controller |
| `das:fleet:controller` | string, TTL 15 s | id of the lease holder | Fleet_Controller (Lua: renew or release only its own) |
| `das:fleet:retire:{agent_id}` | string, TTL 60 s | Retire_Request | Fleet_Controller, renewed each cycle |
| `das:fleet:pool-concurrency:{agent_id}` | string, TTL | limit from the Pool, for one member | Fleet_Controller |
| `das:fleet:started:{agent_id}` | string, TTL | when a member last started after a Restart_Request, so the controller knows it returned | Worker (Fleet_Watcher) |

### Reconcile loop

`das/controller/plan.py` is pure: `plan(desired, observed Deployment, members, clock) -> actions`. The driver reads,
calls it, and applies the actions; it keeps no state of its own, so a new leader continues a shrink from what it reads. Each
action is idempotent, so two leaders for a moment (a paused process) can repeat an action but not contradict one another.

Shrinking from 4 to 2:

1. Choose 2 members: already retiring first, then not Available, then fewest Jobs in flight, then the newest.
2. Write their Retire_Requests. The Fleet_Watcher drains; it undrains when the request goes away, but only if it was the one
   that drained.
3. When both are drained (or timed out) and the Deployment reports `readyReplicas <= 2`, patch `scale` to 2.
4. Kubernetes removes the two pods that are not ready. If a third pod was not ready and went instead, a retired Worker is
   left: its request expires and it takes Jobs again.

A Worker that timed out still holds Jobs when its pod stops. They take the normal shutdown: finished within
`shutdown_timeout`, else requeued (Phase 1 Req 11.3).

### Membership

In the chart the agent id is the pod name, so a member of Deployment `D` matches `D-<hash>-<5 characters>`. No read access to
pods is needed. Kubernetes shortens long pod names, so with the controller enabled the chart refuses a Deployment name over 47
characters.

### Kubernetes client

Four calls over `httpx`, which is already a dependency, with the token and CA that Kubernetes mounts; the token is read again
for each call, because it rotates. No Kubernetes library is added.

### Chart

`controller.enabled`, `replicas` (default 1), `maxReplicas`, `drainTimeout`, `resources`. It adds a Deployment (the manager
image, `das controller`), a ServiceAccount, a Role and a RoleBinding. A ConfigMap lists the Pools with the replicas of the values,
which the controller uses while no Desired_Pool exists.

### Open risks, to settle in E2a on kind

- Settled: turning the controller on in an existing release removed `replicas` from the manifest, and on kind Kubernetes set
  the count to 1 at once, which stopped a Worker without a drain. The chart now writes back the count of the running
  Deployment (`lookup`). Tools that render with `helm template` cannot look it up: see the chart README.
- A container that exits is restarted with a growing delay when it exits often. Rolling restarts within 10 minutes of
  each other are slower; Req 9.3 then reports a member that is late.
