# Implementation Plan: DAS Console v2 Phase E

## Tasks

- [x] 1. E1a: backend
  - [x] 1.1 `InFlightLimiter.resize`, `Worker.set_concurrency`, `AgentRegistry.set_concurrency` (Req 1.2 to 1.4)
  - [x] 1.2 Keys, `StateStore.fleet_*`, Fleet_Watcher, wiring in `run_agent` (Req 1.5, 2, 4.3)
  - [x] 1.3 `RegistrySnapshot.paused`, `StepContext.paused`, the capability-wait rule (Req 3.2 to 3.6)
  - [x] 1.4 Routes, route scopes, catalog (Req 1.1, 1.6, 2.1, 2.5, 3.1, 3.7, 4.1, 4.2)
  - [x] 1.5 Docs: operations, tenancy
- [ ] 2. E1b: console (Req 5)
- [ ] 3. E2: `das controller` (requirements first, after Q8)
