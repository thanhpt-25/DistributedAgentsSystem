# Implementation Plan: DAS Console v2 Phase E

## Tasks

- [x] 1. E1a: backend
  - [x] 1.1 `InFlightLimiter.resize`, `Worker.set_concurrency`, `AgentRegistry.set_concurrency` (Req 1.2 to 1.4)
  - [x] 1.2 Keys, `StateStore.fleet_*`, Fleet_Watcher, wiring in `run_agent` (Req 1.5, 2, 4.3)
  - [x] 1.3 `RegistrySnapshot.paused`, `StepContext.paused`, the capability-wait rule (Req 3.2 to 3.6)
  - [x] 1.4 Routes, route scopes, catalog (Req 1.1, 1.6, 2.1, 2.5, 3.1, 3.7, 4.1, 4.2)
  - [x] 1.5 Docs: operations, tenancy
- [x] 2. E1b: console (Req 5)
- [x] 3. E2a: `das controller` on Kubernetes (Req 6 to 11, 13)
  - [x] 3.1 Keys and `StateStore.fleet_pool_*`, lease, Lua scripts (Req 6.3, 7.2)
  - [x] 3.2 Pure `plan`, with property tests: never below the desired size, never more than one restart at a time (Req 7, 9)
  - [x] 3.3 Retire_Request and Pool concurrency in the Fleet_Watcher (Req 7.4 to 7.7, 9.1)
  - [x] 3.4 Kubernetes client, driver, `das controller` command (Req 6, 8)
  - [x] 3.5 Routes, route scopes, audit (Req 10)
  - [x] 3.6 Chart: controller, Role, values schema; test of the rendered Role (Req 6.1, 7.8, 11)
  - [x] 3.7 kind scenarios, docs (Req 13)
- [x] 4. E2b: console page Worker pools (section 7.7 of the plan)
- 5. E2c: create and delete Pools: not built, decided on 2026-12-24 (Req 12)
