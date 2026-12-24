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

Section 5.5 of the plan. Not designed here yet; see Q8.
