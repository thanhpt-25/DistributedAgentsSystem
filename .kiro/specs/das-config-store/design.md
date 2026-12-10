# Design Document: DAS Console v2 Phase D

## Overview

| PR | Adds | State |
| -- | ---- | ----- |
| D1 | Audit_Stream, `GET /v1/admin/audit`, console Audit page | `das:audit`, `das:tenant:{t}:audit` |
| D2 | Config_Store, loader layer, Field_Mode, hot apply, config endpoints, `das config import/export` | `das:config:*` |
| D3 | Tenants and keys in Redis, key cache with invalidation | `das:tenants`, `das:keys:*`, `das:tenant:{t}:keys` |
| D4 | Console Configuration and Tenants & keys pages | none |

All new keys are written only by Lua scripts in `das/state/lua/`, each prefixed with `_common.lua` like the others.

## D1: Audit

### Write path

`AuditMiddleware` (pure ASGI, `das/gateway/audit.py`) gains an optional `sink: AuditSink`:

```python
AuditSink = Callable[[Mapping[str, Any]], Awaitable[None]]
```

`emit` builds the Audit_Entry once, logs it as before, then, when `should_store(method, http_status)` (Req 1.2), awaits
`sink(entry)` inside `asyncio.wait_for(..., AUDIT_WRITE_TIMEOUT=0.5)`. Any exception is logged as `audit store failed`
with `action` and `reason` (the exception's class name) and swallowed. The entry is stored before the buffered response
is sent, so a client that sees a 2xx for a change can already find it in the log (unless the write failed).

`install_admin(app, router, now=None, sink=None)` passes the sink. `create_app` builds it as
`partial(store.append_audit, retention_days=gateway.audit_retention_days)`.

### `append_audit.lua`

```
KEYS[1] = das:audit
KEYS[2] = das:tenant:{t}:audit       (absent when the entry has no tenant)
ARGV[1] = retention in ms (integer > 0)
ARGV[2..] = field, value, field, value, ...   (only fields whose value is not null)
```

1. `now_ms` from `TIME`; `cutoff = now_ms - ARGV[1]`, floored at 0.
2. For each key: `XADD key MINID <cutoff> * <fields>` (exact trimming: an admin change is rare, so the cost is small and
   the 90 days are kept exactly).
3. Returns `{"OK", <id of the global entry>}`.

`MINID` alone is used (Redis 6.2+); it cannot be combined with `MAXLEN` in one `XADD`. Fields are stored as text:
`operator` is `"1"`/`"0"`, `http_status` decimal, null fields are left out.

### Read path

`das/gateway/audit_log.py`:

- `parse_audit_query(params, principal) -> AuditQuery` (pure): validates Req 2.2, picks the stream (Req 2.1), turns
  `since`/`until` into stream id bounds (`<ms>-0`), and `cursor` (`\d{1,20}-\d{1,20}`) into an exclusive upper bound.
- `matches(query, fields) -> bool` and `audit_item(id, fields) -> dict | None` (pure; a malformed entry is skipped).
- `scan(store, query)`: `XREVRANGE stream <upper> <lower> COUNT 200` in batches until `limit` items match or 2000
  entries were scanned (Req 2.4). `next_cursor` is the id of the last scanned entry when more may remain.

Upper bound: `(<cursor>` when a cursor is given, else `(<until ms>-0` or `+`. Lower bound: `<since ms>-0` or `-`.

### Console

`console/src/pages/Audit.tsx` (route `/audit`, `adminOnly` in the nav), `useAudit` with `useInfiniteQuery`, filters in
the URL search params, a status badge colored by class, the tenant filter shown to Operators only.

## D2: Config_Store

D2 ships in two pull requests. **D2a** (this design, implemented): storage, validation, the loader layer read at
start, the endpoints, `das config import/export` and the per-agent report. **D2b**: applying `hot` fields to a running
agent within one heartbeat (Req 5.3), reporting the running version on every heartbeat.

### What a version may hold (`das/config/storable.py`, pure)

`STORABLE` maps a dotted path (a field, or a section meaning every leaf below it) to its Field_Mode. It is an
allowlist: the role, every address, transport, port, key and secret, tenants, metrics, tracing, the sandbox and a
Worker's capabilities and concurrency stay in env and file (Req 4.5, 5.2). `split_document` keeps the storable leaves
and names the rest; `document_errors(scope, doc)` refuses non-storable paths, then validates the document with
`validate_config` over a minimal valid configuration of every role the scope reaches (`probe_file`), so range checks
and cross-field rules (`base_backoff <= max_backoff`) answer before anything is stored. `ROLE_SECTIONS` drops `llm`
(Manager, Worker), `worker` and `tools` (Worker) from a layer for the other roles, so one `global` document can serve
the whole fleet.

The Field_Mode table lives beside the allowlist rather than on each pydantic field, so the schema module is unchanged
and the static test `test_every_storable_path_exists_in_the_schema` keeps the two in step.

### Keys and `config_put.lua`

```
das:config:{scope}:active    string, the active version (absent = 0)
das:config:{scope}:history   list of JSON {version, parent, at, fingerprint, note, action, from_version}, newest first
das:config:{scope}:v{n}      string, the JSON document
das:config:changed           pub/sub channel, {"scope", "version"}
das:agentconfig:{agent_id}   string, JSON report of an agent's effective configuration (30 days)
```

```
KEYS = {active, history, version prefix}
ARGV = {scope, expected, document, keep (100), meta JSON, channel}
```

1. `current = GET active or 0`; `expected ~= current` returns `{"VERSION_CONFLICT", current}`.
2. `n = current + 1` (the active version is always the newest: a rollback is a new version); `SET v{n}`, `SET active n`.
3. `LPUSH history meta + {version n, parent current, at (TIME)}`, `LTRIM` to `keep`, `DEL v{n - keep}`.
4. `PUBLISH channel {"scope", "version": n}`; returns `{"OK", n}`.

An empty document (`{}`) is a valid version that overrides nothing; it is how a scope is cleared.

### Loading

`load_config(path, env, layers)` resolves `deep_merge(file, overlay(layers, role))`, then env, then validates. With no
layers it is exactly the Phase 7 loader (property test). At start `das run` calls `apply_config_store` before the
agent is built: one Redis ping bounded by 5 s (the Ops server is not up yet), the `global` and `role:{role}` active
versions, a reload with them, and the report of `effective_view` (value, source `env|redis|file|default`, Field_Mode;
secrets, URL passwords and any configured credential masked). Fail-open (Req 5.4): Redis unreachable, or a version the
agent cannot validate with its own file and env, leaves the agent on env and file with a warning. The agent ID is
kept across the reload.

### Endpoints (Operator)

| Route | Answers |
| ----- | ------- |
| `GET /v1/admin/config/schema` | `{scopes, keep, storable: {path: mode}, schema}` |
| `GET /v1/admin/config/{scope}` `?version=` | `{scope, version, active, document}`, `ETag: "<active>"`; 404 for a version not kept |
| `PUT /v1/admin/config/{scope}` | `If-Match` required (428); `{document, note?}`; 200 `{scope, version}`, 409 `version_conflict` with `current`, 422 `invalid_document` with `errors[{field, reason}]` |
| `GET /v1/admin/config/{scope}/history` | `{scope, active, items}` |
| `POST /v1/admin/config/{scope}/rollback` | `{version, note?}`, optional `If-Match`; the old document re-validated and stored as a new version |
| `GET /v1/admin/agents/{agent_id}/config` | the agent's report; 404 when it has none |

`das config export --config F --scope S [--version N]` and `das config import --config F --scope S --from FILE`
(the file's storable part; skipped paths listed on stderr) use the Redis of the Agent_Config `F`.

### D2b: hot apply

`das/state/config_watch.py` `ConfigWatcher` runs beside every agent started by `das run`. It waits on
`das:config:changed` (a pub/sub connection of its own) for at most `limits.heartbeat_interval`, then compares the
active versions of its scopes with the ones it runs. When they moved it reloads with `load_config_detailed` (the same
path as at start), computes `changed_fields(running, new)` (`hot` and `restart` storable leaves whose value differs),
calls the role's hook with the new configuration when a `hot` field changed, logs the `restart` ones, and rewrites
its report with `config_versions` and `pending_restart` (restart fields that differ from the configuration it started
with). A version it cannot validate, or a hook that raises, leaves the running configuration as it is. A broken
pub/sub connection falls back to the periodic check alone.

| Role | Hook | Reaches |
| ---- | ---- | ------- |
| Manager | `ManagerAgent.apply_config`: new `planner_config`, `machine_config` (limits, `review.policy`), `full_goal_chars` and Reviewer on `RequestDrivers.deps` | Requests whose driver starts after the change |
| Worker | `JobExecutor.retune(job_timeout, handoff_bytes)` | Jobs started after the change |
| Manager, Worker | `LLMProvider.retune(temperature, max_output_tokens)` | the next LLM call |
| Gateway | `Live[ClientLimitsConfig].set`: the auth dependencies and submit read it per call | the next call |

## D3: Tenants and keys

### Storage

| Key | Type | Written by |
|---|---|---|
| `das:tenants` | set of run-time tenant ids | `tenant_create.lua` |
| `das:config:tenant:{t}:*` | the tenant's settings, a Config_Scope (`TenantDocument`) | `config_put.lua` |
| `das:keys:{sha256}` | hash: `fingerprint, tenant, scopes, created_at, created_by, expires_at?, revoked_at?, revoked_by?` | `key_put.lua`, `key_revoke.lua` |
| `das:keys:fingerprints` | hash: fingerprint -> sha256, every Managed_Key | `key_put.lua` |
| `das:tenant:{t}:keys` | set of the tenant's Managed_Key fingerprints | `key_put.lua` |

`key_put.lua` refuses a fingerprint already taken (the Gateway draws another key, at most 5 times; it also skips a
fingerprint of a configured key), a run-time tenant that does not exist (`NO_TENANT`), and on a rotation a missing or
revoked old key; a rotation revokes the old key in the same script. Times come from Redis `TIME`, the expiry from a
lifetime in ms. Every change publishes on `das:keys:changed`. Records are never deleted (the audit trail needs them).

`TenantDocument` is `TenantConfig` without `id` and `keys`; `as_tenant(id)` gives the `TenantConfig` that
`resolve_settings` layers, so a run-time tenant's settings, quota and priorities apply exactly like a configured one's.

### Lookup

`das/gateway/keyring.py` `Keyring.identify(key) -> (Principal, TenantConfig | None) | None` replaces the synchronous
directory call in `auth.py`:

1. The static `KeyDirectory` (configured keys, constant time, as before). Its tenant is the configured one.
2. Only for a key of Managed_Key shape (`das_` + 43 characters): the record by `sha256(key)`, cached 5 s (with
   `None` cached too, the cache dropped whole past 4096 entries). Revoked or expired (by the Gateway's clock at each
   call) is `None`. The tenant: configured first (Req 7.1), else the run-time document cached 5 s; the Default_Tenant
   has none.

`Keyring.run` subscribes to `das:keys:changed` and `das:config:changed` for the app's lifespan and drops the cache on
any message; the TTL alone bounds staleness when the channel is lost. `can_administer` still looks at the
configuration only: a Managed_Key with Scope `admin` can only be issued by a configured admin to begin with.

### Routes

`das/gateway/tenant_routes.py`; route scopes in `ROUTE_SCOPES`. The handlers apply `can_see` (another tenant's
tenant or key answers 404) and `may_issue(principal, tenant, scopes)` (403 `forbidden` with `parameter: scopes`). A
configured key is listed with `source: "config"` and answers 409 `key_not_managed` to revoke and rotate. A response
carrying a key value has `Cache-Control: no-store`; the AuditMiddleware stores only the error code of a response
body, so the value never reaches the Audit_Stream.

## Testing

- D1: unit tests for the query parser, matcher and item view; fakeredis tests for `append_audit` (twin, retention,
  fields) and the scan (paging, budget); middleware tests (stored vs not stored, sink failure and timeout keep the
  response); a contract test of the route (Operator, tenant admin, other tenant, invalid query); Vitest for the page;
  the Playwright mock gains the route.
