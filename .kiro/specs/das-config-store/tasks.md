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
- [ ] 2. D2: Config_Store (Req 4 to 6)
  - [x] 2.1 `das/config/storable.py`: allowlist with Field_Mode, `split_document`, `overlay`, `document_errors`,
    `effective_view` (Req 4.4, 4.5, 5.2)
  - [x] 2.2 `config_put.lua`, keys, `StateStore.config_*` (Req 4.1 to 4.3)
  - [x] 2.3 Loader layer and `apply_config_store` at `das run` (Req 5.1, 5.4, 5.5)
  - [x] 2.4 Config endpoints and the agent report (Req 6)
  - [x] 2.5 `das config export` / `import` (Req 5.6)
  - [ ] 2.6 D2b: apply `hot` fields to a running agent within one heartbeat, report the running version (Req 5.3)
- [ ] 3. D3: tenants and keys (Req 7 to 9)
- [ ] 4. D4: console Configuration and Tenants & keys pages (Req 10)
