# Upgrading

Upgrade notes up to Phase 5, and for Console v2 Phase C. The Phase 6 and 7 notes are in [agents.md](agents.md#upgrading-to-phase-6). Back to the [README](../README.md).

## Upgrading from v1

With `tracing.enabled` set to `false` everywhere, upgraded agents and v1 agents can run side by side during a rolling upgrade: messages stay byte-identical to v1. Admin actions are the exception. Replay writes request transitions and a `replay` inbox kind, and drain introduces the `Draining` status, which v1 agents do not understand. **Only use Replay and drain after every Gateway, Manager, and Worker has been upgraded.**

## Upgrading to Phase 4

Phase 4 adds idempotency keys, budgets, per-key limits, event streams, and webhooks. A client that sends no `Idempotency-Key` and no `budget`, and stays within the default limits, sees the same responses as before, except that `GET /v1/requests/{id}` has two more fields, `budget` and `webhook` (both `null` for such a Request).

- **Upgrade order.** Gateways and Managers can be upgraded in any order. **Events are complete only after every Manager runs Phase 4:** a Manager that has not been upgraded writes no events and does not enforce budgets, so a stream of a Request it handles shows a gap. Upgrade every Manager before you rely on event streams or budgets.
- **Requests created before the upgrade** have no budget, no webhook, and do not count towards any key's quota. A stream of one sends its snapshot followed by whatever events exist.
- **The limits are on by default.** After the upgrade each API key is limited to 60 requests per second (burst 120), 100 unfinished Requests, and 10 open event streams. A client that ran faster or wider before will see `429` responses until the limits are raised or set to `0`; see [Client API settings](configuration.md#client-api-settings). Clients that retry should wait for `Retry-After`.
- The new metrics are listed under [Ops_Port endpoints](operations.md#ops_port-endpoints-metrics-liveness-readiness).

## Upgrading to Phase 5

Phase 5 adds [tenants and scopes](tenancy.md#tenants-and-scopes), [priority](tenancy.md#priority), [usage reports](tenancy.md#usage-reports) and a [Helm chart](operations.md#kubernetes-helm-chart). A client of the default tenant that sends no `priority` and uses no new endpoint sees the same responses as in Phase 4, except that `GET /v1/requests/{id}` has one more field, `priority` (`normal` for a Request that has none), a 403 on an admin route names its Scope, and the Audit_Entry has the fields `tenant` and `operator`.

1. **Upgrade every Gateway, Manager and Worker, in any order.** The keys Phase 5 adds are additive and ignored by Phase 4 instances, so a rollback loses no Phase 4 data.
2. **Wait for the Tenant_Backfill.** The first Manager that starts files every existing Request and dead letter under the default tenant, then sets `das:tenant:index:ready` in Redis and logs `tenant_index_backfilled`. Until then a listing for the default tenant reads the global index and a listing for any other tenant answers `503 {"error": "index_not_ready"}`.
3. **Then add `tenants`** to the Gateway configuration and redeploy the Gateways. Configure tenants only after the flag is set.

What does not carry over: **usage from before the upgrade is not in any report**, and **idempotency records stay per key**, so a rotated key starts new ones. Requests created before the upgrade belong to the default tenant. Replay, drain and the other admin actions still need every instance upgraded, as in [Upgrading from v1](#upgrading-from-v1).

### Not in Phase 5

Redis replication, Sentinel or Cluster; a key-management API, or keys stored in Redis (keys and tenants come from the configuration); per-tenant worker pools or queues; SSO or OAuth; billing integration; tool use or code execution; HTTP or Kafka transports; and per-tenant token or cost metrics in Prometheus (use the usage reports).

## Upgrading to Console v2 Phase C

Phase C stores what the Console shows about each Job: the reviewer's verdicts, the brief each dispatch was sent and,
with `worker.report_debug` (on by default), the Worker's report of how it was handed its dependency results. The new
data goes to new keys, so Job records, Job_Results and dispatches keep their earlier shape.

1. **Upgrade every Gateway and Manager first, in any order.** A Gateway of an earlier version ignores the new keys; a
   Phase C Gateway shows `null` where a Request has none.
2. **Then upgrade the Workers.** A Job_Result with a report fails to parse in a Manager of an earlier version, so a
   Phase C Worker must only send one once every Manager runs Phase C. Where every Deployment rolls at once, as with
   `helm upgrade`, set `worker.report_debug` to `false` for the rollout and turn it on with the Config_Store
   afterwards (it is a `hot` field).

## Upgrading to Console v2 Phase F

`das_review_verdicts_total` gains the label `capability` (the routing Capability of the reviewed Job, `none` for a Job
without one). The series without it stop at the upgrade and new ones start, so a dashboard that selects the old series
by their exact labels shows a break there; a query that sums by `verdict`, such as
`sum by (verdict) (rate(das_review_verdicts_total[5m]))`, keeps working across it. The Compose Prometheus now keeps 35
days of data (`--storage.tsdb.retention.time=35d`, about twice the disk of the 15-day default), so the console's
30-day range is whole; a Prometheus of your own keeps whatever it is configured to.
