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

## D2: Config_Store (outline, detailed before D2 starts)

- Keys: `das:config:{scope}:v{n}` (string, JSON), `:active` (string, integer), `:history` (list of JSON, newest first).
- `config_put.lua`: `KEYS = {active, history}`, `ARGV = {scope, expected_version, document, meta_json, keep=100}`;
  returns `{"OK", n}` or `{"VERSION_CONFLICT", current}`; publishes `das:config:changed`; deletes `v{k}` for versions
  older than the newest `keep` except the active one.
- Field_Mode is `json_schema_extra={"mode": "hot"}` on the pydantic field; unmarked fields are `restart`.
- The loader layer is a pure merge `merge(env, redis_docs, file, defaults)`, property-tested so that an empty Redis
  layer reproduces today's result exactly (Req 5.5).

## D3: Tenants and keys (outline)

- `das:keys:{sha256}` hash and `das:tenant:{t}:keys` set; `key_put.lua` / `key_revoke.lua` publish `das:keys:changed`.
- `RedisKeyDirectory` implements the existing `KeyDirectory` protocol (`das/tenancy/directory.py`) behind the static
  one, with a 5 s TTL cache cleared on the invalidation message.
- A tenant admin's key request is checked by a pure `may_issue(principal, tenant, scopes)`.

## Testing

- D1: unit tests for the query parser, matcher and item view; fakeredis tests for `append_audit` (twin, retention,
  fields) and the scan (paging, budget); middleware tests (stored vs not stored, sink failure and timeout keep the
  response); a contract test of the route (Operator, tenant admin, other tenant, invalid query); Vitest for the page;
  the Playwright mock gains the route.
