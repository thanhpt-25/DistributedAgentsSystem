# Requirements Document: DAS Console v2 Phase D, Config_Store, Tenants, Keys and Audit

## Introduction

Phase D of `docs/plans/admin-console-v2.md` moves the settings an operator changes at run time out of env and YAML and
into Redis, where the console can edit them with a version history, and makes every admin call queryable. It ships as
four pull requests, in order: D1 audit, D2 Config_Store, D3 tenants and keys, D4 console screens. D1 comes first
because every new write path of D2 and D3 must leave an audit entry.

Decisions taken by the owner (2026-12-10, open questions Q9 to Q11 of the plan):

- Q9: a tenant admin creates and revokes keys inside their own tenant, never with a Scope they do not hold; tenant
  settings (quota, budget, rate limits) are edited by an Operator only.
- Q10: configuration precedence is env > Redis (the active version) > file > default. Env stays the emergency exit.
- Q11: the Config_Store keeps 100 versions per scope; the Audit_Stream keeps 90 days.

Everything Phase D adds is optional state: with no Config_Store, no key records and an empty Audit_Stream the system
behaves exactly as Phase 7 did, so rolling back the DAS version loses nothing. Wire-format baselines stay byte-identical.

## Glossary

- **Audit_Entry**: the record of one Admin_API call (Phase 1 Req 11.8): `at`, `action` (`"<METHOD> <route template>"`),
  `target`, `http_status`, `error_code`, `key_fingerprint`, `tenant`, `operator`.
- **Audit_Stream**: the Redis stream `das:audit`, with the per-tenant twin `das:tenant:{t}:audit`.
- **Config_Store**: the versioned configuration documents in Redis, one series per Config_Scope.
- **Config_Scope**: `global`, `role:{gateway|manager|worker}` or `tenant:{t}`.
- **Config_Version**: one immutable, validated document of a Config_Scope, numbered from 1.
- **Field_Mode**: `hot` (applied by a running agent within one heartbeat) or `restart` (applied at the next start).
- **Key_Record**: a client or admin key stored in Redis by the SHA-256 of its value, never the value itself.

## Requirements

### Requirement 1: Store Audit_Entries (D1)

**User Story:** As an operator, I want admin changes recorded in Redis, so that I can see who changed what without
reading every Gateway's logs.

#### Acceptance Criteria

1. THE AuditMiddleware SHALL keep emitting the `audit` log line for every Admin_API call, unchanged.
2. WHEN an Admin_API call's method is not `GET` or `HEAD`, or its status is 401 or 403, THE Gateway SHALL also append
   its Audit_Entry to the Audit_Stream, and to the tenant twin when the matched key has a tenant. Other reads are not
   stored.
3. THE append SHALL go through one Lua script (`append_audit`), so the global stream and the twin never disagree.
4. THE script SHALL trim both streams by Redis `TIME`: entries older than `gateway.audit_retention_days` (default 90,
   1 to 3650) are removed (`MINID`, exact, since audit volume is low) on every append.
5. THE append SHALL be best effort: it is bounded by 0.5 s, a failure or timeout logs a warning `audit store failed`
   (with no key value) and the call's response is unchanged.
6. An Audit_Entry SHALL never contain a key value, a request body or a query string.

### Requirement 2: Query the Audit_Stream (D1)

**User Story:** As an operator or a tenant admin, I want to search the audit log, so that I can answer "who did this".

#### Acceptance Criteria

1. `GET /v1/admin/audit` SHALL need Scope `admin`. An Operator reads `das:audit`, or one tenant's twin with
   `?tenant=`; a tenant admin always reads their own tenant's twin and `?tenant=` from them is `400 invalid_query`.
2. Filters, all optional and combined with AND: `action` (substring, 1 to 128 characters), `status` (`2xx`, `3xx`,
   `4xx`, `5xx` or a three-digit code), `fingerprint` (exact), `target` (exact, 1 to 256 characters), `since` and `until`
   (RFC 3339 times; `since` inclusive, `until` exclusive). `limit` is 1 to 200, default 50.
3. Items SHALL be newest first, each `{"id", "at", "action", "target", "http_status", "error_code", "key_fingerprint",
   "tenant", "operator"}`. `next_cursor` is the stream id to pass as `cursor` for the next page, or null at the end.
4. One call SHALL scan at most 2000 entries; when the scan budget runs out before the page is full, the page is returned
   short with a `next_cursor`, so a narrow filter never makes one call slow.
5. An invalid parameter SHALL answer `400 {"error": "invalid_query", "parameter": <name>}`; a store failure `503`.
6. THE route SHALL be in `ROUTE_SCOPES`, rate limited like every admin call, and itself not stored (it is a `GET`).

### Requirement 3: Audit page in the console (D1)

**User Story:** As an admin, I want an Audit page, so that I can filter the log without curl.

#### Acceptance Criteria

1. THE console SHALL have an "Audit log" page for admin keys, with the filters of Req 2.2 kept in the URL, a "Load more"
   button that follows `next_cursor`, and the Operator-only tenant filter.
2. A row SHALL show time, action, target, status (colored by class), fingerprint and tenant; an Operator call is marked.

### Requirement 4: Config_Store (D2)

**User Story:** As an operator, I want configuration versions in Redis, so that a change is validated, recorded and
can be rolled back.

#### Acceptance Criteria

1. `das:config:{scope}:v{n}` SHALL hold a validated JSON document, `das:config:{scope}:active` its active version and
   `das:config:{scope}:history` (a list) `{version, at, fingerprint, note, parent}` per version, newest first.
2. A write SHALL go through the Lua script `config_put`, which takes the expected active version (`If-Match`) and
   answers `VERSION_CONFLICT` with the current one when it differs, writes `v{n+1}`, moves `active`, publishes
   `das:config:changed` with `{scope, version}` and drops versions beyond the newest 100 (never the active one).
3. Rollback SHALL write the old document as a new version; history is never rewritten.
4. THE Gateway SHALL validate a document with the same schema the agents load (`validate_config` for the role or the
   tenant settings model) before the script runs; an invalid document answers `422` with the field errors.
5. Secrets SHALL never be accepted in a Config_Version: a `SecretStr` field is refused with `422 secret_field`; only a
   `secret_ref` name may be stored.

### Requirement 5: Loading and applying configuration (D2)

1. THE loader SHALL merge env > Config_Store (`role:{role}` over `global`) > file > default, field by field.
2. Only an allowlist of fields SHALL be storable, each with a Field_Mode; bootstrap fields (Redis, transport, role,
   ports, keys, secrets, tenants) are not storable and are refused in a Config_Version.
3. An agent SHALL apply a new active version's `hot` fields within one heartbeat (pub/sub, plus a check of `active` on
   each heartbeat so a lost message only delays it), report the versions it runs in its configuration report
   (`das:agentconfig:{id}`, rather than the registry record, so the registry's wire format is unchanged), and log
   and list as `pending_restart` the `restart` fields that changed without applying them. A hot change reaches work
   started after it; work already running keeps the settings it started with.
4. A version an agent cannot validate SHALL be ignored with a warning; the agent keeps running its current config.
5. WITH an empty Config_Store the effective configuration SHALL equal today's env > file > default exactly.
6. `das config import --role R --from FILE` and `das config export --scope S` SHALL seed and dump a scope.

### Requirement 6: Config endpoints (D2)

1. `GET /v1/admin/config/schema` (Operator): JSON Schema per role and for tenant settings, with Field_Mode per field.
2. `GET /v1/admin/config/{scope}` (`?version=`) and `PUT` with `If-Match` (Operator; a tenant admin may read
   `tenant:{own}`); `GET .../history`, `POST .../rollback` with `{"version"}` (Operator).
3. `GET /v1/admin/agents/{id}/config` (Operator): the effective value and source (`env`, `redis`, `file`, `default`) of
   each field, and the agent's running `config_version`; secret fields show only whether they are set.

### Requirement 7: Tenants in Redis (D3)

1. `das:tenants` (a set) and the `tenant:{t}` Config_Scope SHALL hold tenants created at run time; a tenant in YAML
   stays valid and wins where both exist, so an existing deployment keeps working.
2. `GET/POST /v1/admin/tenants` and `GET/PUT /v1/admin/tenants/{t}/settings` SHALL be Operator-only, except that a
   tenant admin may read their own tenant.

### Requirement 8: Keys in Redis (D3)

1. `das:keys:{sha256}` SHALL hold `{fingerprint, tenant, scopes, created_at, expires_at, revoked_at, created_by}` and
   `das:tenant:{t}:keys` index fingerprints. The key value SHALL never be stored or logged; it is returned once, on
   creation or rotation.
2. A new key SHALL be 256 random bits, prefixed `das_`.
3. THE Gateway SHALL resolve a presented key from YAML/env keys first, then from Redis, with an in-memory cache of at
   most 5 s and an invalidation message on `das:keys:changed`, so a revoked key is refused by every Gateway within 5 s.
4. `GET/POST /v1/admin/keys`, `POST /v1/admin/keys/{fingerprint}/revoke` and `.../rotate`: an Operator for any tenant;
   a tenant admin only in their own tenant and only with Scopes they hold (Q9). Revoking the key used for the call is
   allowed. Each change is audited by Req 1.
5. A key from env (`api_keys`, `admin_api_keys`, a break-glass Operator key) SHALL keep working and cannot be revoked
   through the API.

### Requirement 9: Phase exit (D3)

1. An e2e test SHALL show a `hot` field changed through the API reaching every agent within one heartbeat, a revoked
   key refused by both Gateways within 5 s, and an emptied Config_Store returning the system to env/file behavior.
2. THE tenancy e2e SHALL gain broken variants for key resolution and tenant settings.

### Requirement 10: Console screens (D4)

1. Configuration: a form generated from the schema, Field_Mode badges, values overridden by env marked read-only, a
   diff before saving, history with rollback, and which agents still run an older version.
2. Tenants & keys: list and create tenants (Operator), list, create, revoke and rotate keys, with the new value shown
   once and never again.
3. Audit log: Req 3.
