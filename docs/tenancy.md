# Tenants, priority and usage

Multi-tenant keys and scopes, request priority, and usage reports (Phase 5). Back to the [README](../README.md).

## Tenants and scopes

Without a `tenants` section, every key in `DAS__API_KEYS` belongs to the **default tenant** with the Scopes `submit` and `read`, and every key in `DAS__ADMIN_API_KEYS` is an **Operator**: the single-team behaviour of earlier phases. A `tenants` section gives a team its own keys, Scopes, quota and priority. Its Requests, dead letters and usage are then invisible to every other tenant.

```yaml
# deploy/config/gateway.yaml
tenants:
  - id: team-a                     # lowercase letters, digits and hyphens, up to 32; not "default"
    keys:
      - fingerprint: "484857e0"    # the placeholder key `change-me-api-key`
        scopes: [submit, read]
      - fingerprint: "ee978a75"    # a second key of the same tenant that may also administer its dead letters
        scopes: [read, admin]
    max_active_requests: 200       # unfinished Requests the whole tenant may have
    default_priority: normal
    max_priority: high
    settings:
      rate: 120.0
      burst: 240
      default_budget:
        max_total_tokens: 100000
  - id: team-b
    keys:
      - fingerprint: "0d41cb3f"
        scopes: [submit, read]
```

A key is named by its fingerprint, never by its value (`printf %s "$KEY" | shasum -a 256 | cut -c1-8`), and must also be one of `DAS__API_KEYS`. A fingerprint that matches no key, an Admin_API_Key, a fingerprint named twice or by two tenants, or a `default` tenant is refused when the Gateway starts, and the message names the field, never a key. A key that no tenant names stays in the default tenant. Configure `tenants` only after the upgrade has finished: see [Upgrading to Phase 5](upgrading.md#upgrading-to-phase-5).

### Scopes

| Scope | What it allows |
|---|---|
| `submit` | `POST /v1/requests` and `POST /v1/requests/{id}/cancel` |
| `read` | `GET /v1/requests` (the listing), `GET /v1/requests/{id}`, `GET /v1/requests/{id}/events`, `GET /v1/agents`, `GET /v1/agents/{id}` (the default tenant only, like agent ids in the list), `GET /v1/usage`, `GET /v1/openapi.json` |
| `admin` | the dead-letter routes of the key's own tenant: `GET /v1/admin/dlq`, `GET /v1/admin/dlq/{id}`, `POST /v1/admin/dlq/{id}/replay`, `POST /v1/admin/dlq/{id}/discard`; the Live feed of its tenant, `GET /v1/admin/events`; its tenant's Audit log, `GET /v1/admin/audit`; its own tenant, `GET /v1/admin/tenants` and `GET /v1/admin/tenants/{id}/settings`; and its tenant's keys, `GET /v1/admin/keys`, `POST /v1/admin/keys`, `POST /v1/admin/keys/{id}/revoke`, `POST /v1/admin/keys/{id}/rotate`, never with a Scope the caller lacks |
| Operator | an Admin_API_Key: every Scope on every tenant, and the platform routes `POST /v1/admin/agents/{id}/drain`, `POST /v1/admin/agents/{id}/undrain`, `GET /v1/admin/usage`, `GET /v1/admin/agents/{id}/jobs`, `GET /v1/admin/capabilities`, `GET /v1/admin/metrics`, the fleet controls `GET /v1/admin/agents/{id}/controls`, `PUT /v1/admin/agents/{id}/concurrency`, `POST /v1/admin/agents/{id}/restart`, `POST /v1/admin/capabilities/{id}/pause` and `POST /v1/admin/capabilities/{id}/resume`, the Worker pools `GET /v1/admin/pools`, `GET /v1/admin/pools/{id}`, `PUT /v1/admin/pools/{id}` and `POST /v1/admin/pools/{id}/restart`, the Eval_Runs of the Quality page `POST /v1/admin/eval-runs`, `GET /v1/admin/eval-runs`, `GET /v1/admin/eval-runs/{id}` and `DELETE /v1/admin/eval-runs/{id}`, and the Config_Store routes `GET /v1/admin/config/schema`, `GET /v1/admin/config/agents`, `GET /v1/admin/config/{id}`, `PUT /v1/admin/config/{id}`, `GET /v1/admin/config/{id}/history`, `POST /v1/admin/config/{id}/rollback` and `GET /v1/admin/agents/{id}/config`, and creating tenants and changing their settings, `POST /v1/admin/tenants` and `PUT /v1/admin/tenants/{id}/settings` |

A call without the Scope its route needs answers `403 {"error": "forbidden", "scope": "submit"}`, naming the Scope (or `operator`). The check comes before anything is read or written and before the rate limit, so a refused call costs no token and creates nothing. `GET /healthz` needs no key. When nothing in the configuration can administer (no Admin_API_Key and no key with `admin`), the admin routes keep answering `403 {"error": "admin_disabled"}` as before.

### What a tenant sees

- **Requests.** Another tenant's Request, by `GET`, cancel or events, answers `404 {"error": "not_found"}`, exactly as a Request that does not exist, so a Request_ID reveals nothing. A cancel of another tenant's Request writes nothing.
- **The listing.** `GET /v1/requests` returns only the caller's tenant. A `next_cursor` belongs to the caller's scope: used by another tenant, or by an Operator, it answers `400 {"error": "invalid_query", "parameter": "cursor"}`. The `tenant` parameter is for Operators (`GET /v1/requests?tenant=team-a`); from anyone else it answers `400 {"error": "invalid_query", "parameter": "tenant"}`.
- **Dead letters.** A key with `admin` lists, reads, replays and discards the dead letters of its own tenant. A record of another tenant, or a record whose Request no longer exists, answers `404`. An Operator sees every record and may filter with `tenant`.
- **Agents.** `GET /v1/agents` shows a tenant key the Capabilities, status and load of the agents, without their `agent_id` and `host`. The default tenant and Operators see them.
- **Quota.** `max_active_requests` directly under a tenant is a limit for the whole tenant, on top of the per-key one. At the limit a submit answers `429 {"error": "quota_exceeded", "limit": 200, "limit_scope": "tenant"}` and creates nothing; the per-key body is unchanged and is reported first when both limits are reached. The tenant's `settings` sit between `client_limits.default` and a per-key override: a field a layer leaves out is inherited from the layer below.
- **The Operator** sees every tenant. Only the Operator may use `tenant` and the platform routes.

Every Audit_Entry of an admin call carries the caller's `tenant` and whether it was an Operator, next to its key fingerprint; key values are never logged.

### Tenant settings

| Setting | Default | Meaning |
|---|---|---|
| `tenants[].id` | none | The tenant's name: lowercase letters, digits and hyphens, up to 32, not `default` |
| `tenants[].keys[].fingerprint` | none | An API key of this tenant, by fingerprint (8 hex characters) |
| `tenants[].keys[].scopes` | none | Any of `submit`, `read`, `admin` |
| `tenants[].max_active_requests` | 0 | Unfinished Requests the whole tenant may have; `0` means no tenant limit |
| `tenants[].default_priority` | `normal` | The priority of a submit that names none; not above `max_priority` |
| `tenants[].max_priority` | `normal` | The highest priority a submit may ask for (`normal` or `high`) |
| `tenants[].settings` | none | The per-key settings of [Client API settings](configuration.md#client-api-settings) for every key of the tenant |
| `usage.retention_days` | 400 | Days a tenant's daily usage rollup is kept (30 to 3650) |
| `metrics.label_limits.tenant` | 100 | Distinct tenant values of the `tenant` metric label (1 to 500) |

### Rotating a key

Add the new key to `DAS__API_KEYS` and its fingerprint to the tenant, redeploy the Gateways, move the clients to the new key, then remove the old key and its fingerprint. Both keys work during the overlap. Idempotency records are per key, so the new key starts with none: a retry sent with the new key after the move is a new submit.

### Tenants and keys created at run time

An Operator can add tenants, and an Operator or a tenant admin can issue keys, without editing the configuration or
redeploying (Console v2 Phase D3). They are kept in Redis; the configured `tenants`, `api_keys` and `admin_api_keys`
keep working exactly as before and are checked first.

```bash
# A tenant, with the settings of the table above except id and keys (optional)
curl -s -X POST $GW/v1/admin/tenants -H "X-API-Key: $ADMIN_KEY" \
  -d '{"id": "acme", "document": {"max_priority": "high", "settings": {"rate": 5}}}'
# Its settings: read them for the version, then replace them
curl -s $GW/v1/admin/tenants/acme/settings -H "X-API-Key: $ADMIN_KEY"
curl -s -X PUT $GW/v1/admin/tenants/acme/settings -H "X-API-Key: $ADMIN_KEY" -H 'If-Match: "1"' \
  -d '{"document": {"max_active_requests": 20}}'
# A key: the response is the only time the key is shown
curl -s -X POST $GW/v1/admin/keys -H "X-API-Key: $ADMIN_KEY" \
  -d '{"tenant": "acme", "scopes": ["submit", "read"], "expires_in_days": 90}'
curl -s "$GW/v1/admin/keys?tenant=acme" -H "X-API-Key: $ADMIN_KEY"
curl -s -X POST $GW/v1/admin/keys/1a2b3c4d/rotate -H "X-API-Key: $ADMIN_KEY"   # new key, old one revoked
curl -s -X POST $GW/v1/admin/keys/1a2b3c4d/revoke -H "X-API-Key: $ADMIN_KEY"
```

- A key is `das_` followed by 256 random bits. Redis keeps only its SHA-256 and its record (tenant, Scopes, creation,
  expiry, revocation and who did each, by fingerprint), never the key itself.
- A tenant admin (Scope `admin`) issues, rotates and revokes keys of its own tenant only, and never with a Scope it
  does not hold. It can read its own tenant's settings but not change them. Revoking the key used for the call works.
- Every Gateway caches a key's record for at most 5 seconds and drops its cache on each change, so a revoked key is
  refused everywhere within 5 seconds.
- A configured tenant wins over a run-time tenant of the same id, and its settings are changed in the configuration
  (`PUT` answers `409 tenant_not_managed`). A configured key is listed with `"source": "config"` but cannot be revoked
  or rotated through the API (`409 key_not_managed`).
- Rotating revokes the old key at once; to keep an overlap, issue a second key, move the clients, then revoke the old
  one. Every change is in the Audit log.

## Priority

A submit may carry `"priority": "high"` (or `"normal"`). Without it the tenant's `default_priority` applies. A value above the tenant's `max_priority` answers `400 {"error": "priority_above_limit", "limit": "normal"}` and creates nothing; any other value answers `400 {"error": "invalid_request", "parameter": "priority"}`. The default tenant may use `high`. The Request view shows its `priority`, `normal` for a Request that has none.

Priority is a **weighting, not a strict order**. With both classes queued, `high` Jobs are delivered about two for every `normal` one, and `normal` Jobs are never starved. Every dispatch of a `high` Request, a retry or a re-dispatch after a takeover or a Replay included, is published with the header `das-priority: high`; the RabbitMQ transport turns it into AMQP priority 9 on the quorum queues, which RabbitMQ serves as a second class. Queue declarations, the `das-jobs` policy and the message payload are unchanged.

## Usage reports

`GET /v1/usage` is the report of the caller's own tenant (Scope `read`); `GET /v1/admin/usage` is the Operator's, for one tenant (`?tenant=team-a`) or for every tenant (`{"tenants": [...]}`).

```bash
curl -s "$GW/v1/usage?from=2026-11-01&to=2026-11-07" -H "X-API-Key: $KEY"
```

- The range is UTC days, `from` and `to` inclusive, `YYYY-MM-DD`. Without them the report covers the last seven days up to today by the State_Store clock. A malformed, inverted or longer than 92 days range answers `400 {"error": "invalid_query", "parameter": "from"}` (or `"to"`).
- The body has one entry per day with the Requests `submitted` and `finished` (`Completed`, `Failed`, `Cancelled`), the tokens in and out per `{provider}/{model}`, and `totals` for the range.
- `estimated_cost` is computed when the report is read, from the [Price_Table](configuration.md#price_table): `null` without one.
- **Usage recorded before the upgrade is not in any report.** Requests written by Phase 4 never wrote the daily rollup, and no report is back-filled.
- Tokens and cost per tenant are served by these reports, not by Prometheus. The only per-tenant metrics are the `tenant` label of `das_requests_submitted_total` and `das_requests_finished_total` (and the Grafana panel of them); `das_client_rejections_total` gains the reasons `forbidden`, `tenant_quota_exceeded` and `priority_above_limit`.
