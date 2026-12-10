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
- [ ] 2. D2: Config_Store (Req 4 to 6), planned in detail after task 1
- [ ] 3. D3: tenants and keys (Req 7 to 9)
- [ ] 4. D4: console Configuration and Tenants & keys pages (Req 10)
