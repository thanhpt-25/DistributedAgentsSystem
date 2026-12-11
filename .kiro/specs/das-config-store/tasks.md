# Implementation Plan: DAS Console v2 Phase D

Each task cites the requirements it implements. A test is written first and seen failing.

## Tasks

- [x] 1. D1: audit in Redis
  - [x] 1.1 `append_audit.lua`, `keys.audit()` / `keys.tenant_audit(t)`, `StateStore.append_audit` (Req 1.3, 1.4)
  - [x] 1.2 `AuditMiddleware` sink: `should_store`, timeout, warning; `gateway.audit_retention_days` (Req 1.1, 1.2, 1.5, 1.6)
  - [x] 1.3 `GET /v1/admin/audit`: parser, matcher, scan with budget, route scope (Req 2)
  - [x] 1.4 Console Audit log page, hook, nav item, Playwright mock (Req 3)
  - [x] 1.5 Docs (operations, tenancy scope table, api) and checkpoint: ruff, mypy, lint-imports, unit, property,
    contract, console lint/test
- [x] 2. D2: Config_Store (Req 4 to 6)
  - [x] 2.1 `das/config/storable.py`: allowlist with Field_Mode, `split_document`, `overlay`, `document_errors`,
    `effective_view` (Req 4.4, 4.5, 5.2)
  - [x] 2.2 `config_put.lua`, keys, `StateStore.config_*` (Req 4.1 to 4.3)
  - [x] 2.3 Loader layer and `apply_config_store` at `das run` (Req 5.1, 5.4, 5.5)
  - [x] 2.4 Config endpoints and the agent report (Req 6)
  - [x] 2.5 `das config export` / `import` (Req 5.6)
  - [x] 2.6 D2b: apply `hot` fields to a running agent within one heartbeat, report the running version (Req 5.3)
- [x] 3. D3: tenants and keys (Req 7 to 9)
  - [x] 3.1 `tenant_create.lua`, `key_put.lua` (create and rotate), `key_revoke.lua`, keys, `StateStore` methods
    (Req 7.1, 8.1)
  - [x] 3.2 Pure core `das/tenancy/managed.py`: `new_key`, `key_digest`, `KeyRecord`, `may_issue`, `parse_scopes`
    (Req 8.2, 8.4)
  - [x] 3.3 Gateway `Keyring`: configured keys first, then Redis, 5 s cache dropped on `das:keys:changed` and
    `das:config:changed`; run-time tenant settings from `tenant:{t}` (Req 7.1, 8.3, 8.5)
  - [x] 3.4 Tenants and keys routes, route scopes, docs (Req 7.2, 8.4)
  - [x] 3.5 D3b: the Phase exit e2e and the tenancy e2e broken variants (Req 9); a stored `client_limits.overrides`
    entry is no longer required to match a configured key (it may name a Managed_Key)
- [x] 4. D4: console Configuration and Tenants & keys pages (Req 10)
  - [x] 4.1 `GET /v1/admin/config/agents`: every agent's config report with how long ago it was last seen (Req 10.1)
  - [x] 4.2 Configuration page: schema form, Field_Mode badges, env-overridden fields read-only, diff before save,
    history with rollback, agents on an older version (Req 10.1)
  - [x] 4.3 Tenants & keys page: tenants (create: Operator), settings, keys (issue, rotate, revoke), the new key shown
    once (Req 10.2)
