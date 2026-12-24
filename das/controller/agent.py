"""The Fleet_Controller loop: take the lease, read, plan, act (das-fleet-control Req 6 to 9)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Final, Protocol

from das.clock import Clock, SystemClock
from das.controller.config import ControllerConfig, PoolSpec
from das.controller.kube import KubeError
from das.controller.plan import Member, Plan, Workload, member_pattern, plan
from das.observability import get_logger
from das.registry import AgentRegistry
from das.registry.registry import RegistrySnapshot
from das.state.fleet_watch import REQUESTED
from das.state.store import StateStore

log = get_logger(__name__)

#: Shown as the author of the Restart_Requests a rolling restart makes; the audit log names the Operator.
CONTROLLER_FINGERPRINT: Final = "das-controller"
#: The report of the Pools expires after this many lease durations without a pass (Req 10.3).
REPORT_LEASES: Final = 3


class Orchestrator(Protocol):
    async def workload(self, pool: PoolSpec) -> Workload: ...
    async def scale(self, pool: PoolSpec, replicas: int) -> None: ...
    async def set_bounds(self, pool: PoolSpec, low: int, high: int) -> None: ...


class LeaseLost(Exception):
    """The lease may have expired: stop before the next action."""


class FleetController:
    def __init__(
        self, config: ControllerConfig, store: StateStore, registry: AgentRegistry, kube: Orchestrator,
        *, clock: Clock | None = None,
    ) -> None:
        self._config = config
        self._store = store
        self._registry = registry
        self._kube = kube
        self._clock: Clock = clock or SystemClock()
        self._owner = f"{config.agent_id}:{uuid.uuid4().hex[:8]}"  # a restarted process is a new holder
        self._deadline = 0.0
        self.leading = False

    async def run(self, stop: asyncio.Event) -> None:
        try:
            while not stop.is_set():
                try:
                    await self.check()
                except Exception as exc:  # noqa: BLE001 - Redis down: try again next time (Req 6.5)
                    log.warning("fleet pass failed", error=type(exc).__name__)
                try:
                    await asyncio.wait_for(stop.wait(), self._config.interval)
                except TimeoutError:
                    pass
        finally:
            if self.leading:  # a graceful stop hands over at once
                try:
                    await asyncio.wait_for(self._store.fleet_release_lease(self._owner), 2)
                except Exception as exc:  # noqa: BLE001 - it expires on its own
                    log.warning("lease not released", error=type(exc).__name__)

    async def _hold(self) -> bool:
        """Take or renew the lease. The deadline counts from before the call, so it never ends later than in Redis."""
        before = self._clock.monotonic()
        held = await self._store.fleet_lease(self._owner, int(self._config.lease_duration * 1000))
        if held:
            self._deadline = before + self._config.lease_duration
        if held != self.leading:
            log.info("fleet controller lease", leading=held)
        self.leading = held
        return held

    def _still_leading(self) -> None:
        if self._clock.monotonic() >= self._deadline:
            raise LeaseLost

    async def check(self) -> None:
        """One pass over every Pool; does nothing while another controller leads (Req 6.3)."""
        if not await self._hold():
            return
        await self._report()
        snapshot = await self._registry.snapshot()
        now_ms = await self._store.server_time_ms()
        for pool in self._config.pools:
            if not await self._hold():
                return
            try:
                await self._reconcile(pool, snapshot, now_ms)
            except LeaseLost:
                log.warning("lease ran out during a pass", pool=pool.name)
                return
            except Exception as exc:  # noqa: BLE001 - one Pool's failure must not stop the others
                await self._failed(pool, exc)

    async def _report(self) -> None:
        pools = [
            {"name": p.name, "deployment": p.deployment, "capabilities": sorted(p.capabilities), "mode": p.mode,
             "default": {"replicas": p.replicas} if p.mode == "replicas"
             else {"min_replicas": p.min_replicas, "max_replicas": p.max_replicas}}
            for p in self._config.pools
        ]
        report = {"controller": self._config.agent_id, "max_replicas": self._config.max_replicas, "pools": pools}
        await self._store.fleet_set_pools(report, int(REPORT_LEASES * self._config.lease_duration))

    async def _members(self, pool: PoolSpec, snapshot: RegistrySnapshot) -> list[Member]:
        pattern = member_pattern(pool.deployment)
        members = []
        for a in snapshot.agents:
            if a.role != "worker" or pattern.fullmatch(a.agent_id) is None:
                continue
            retiring, restart, started, limit = await self._store.fleet_member_state(a.agent_id)
            members.append(Member(a.agent_id, a.status, a.in_flight, retiring, restart is not None, started, limit))
        return members

    async def _reconcile(self, pool: PoolSpec, snapshot: RegistrySnapshot, now_ms: int) -> None:
        workload = await self._kube.workload(pool)  # nothing changes when this cannot be read
        desired = await self._store.fleet_pool(pool.name)
        last = await self._store.fleet_pool_observed(pool.name)
        members = await self._members(pool, snapshot)
        result = plan(pool, desired, workload, members, last, now_ms=now_ms,
                      drain_timeout=self._config.drain_timeout)
        await self._apply(pool, result, now_ms)

    async def _apply(self, pool: PoolSpec, result: Plan, now_ms: int) -> None:
        self._still_leading()
        if result.restart is not None:  # first, or a crash here would leave a restart that was never sent
            log.info("restarting a pool member", pool=pool.name, member=result.restart)
            await self._store.fleet_request_restart(result.restart, self._restart_request(now_ms))
        # Before the size changes: a controller that takes over must know that these Workers are leaving.
        await self._store.fleet_set_pool_observed(pool.name, result.observed)
        for agent_id in sorted(result.retire):
            await self._store.fleet_retire(agent_id)
        for agent_id in sorted(result.release):
            await self._store.fleet_unretire(agent_id)
        for agent_id, limit in result.limits.items():
            await self._store.fleet_set_pool_concurrency(agent_id, limit)
        self._still_leading()
        if result.scale_to is not None:
            log.info("scaling", pool=pool.name, replicas=result.scale_to)
            await self._kube.scale(pool, result.scale_to)
        if result.bounds is not None:
            log.info("setting keda bounds", pool=pool.name, bounds=result.bounds)
            await self._kube.set_bounds(pool, *result.bounds)

    def _restart_request(self, now_ms: int) -> Mapping[str, Any]:
        at = datetime.fromtimestamp(now_ms / 1000, tz=UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        return {"state": REQUESTED, "requested_at": at, "timeout_seconds": self._config.drain_timeout,
                "fingerprint": CONTROLLER_FINGERPRINT}

    async def _failed(self, pool: PoolSpec, exc: Exception) -> None:
        """Show the failure and keep the progress of the last pass (Req 6.5). The interval is the backoff."""
        reason = str(exc) if isinstance(exc, KubeError) else type(exc).__name__
        log.warning("pool not reconciled", pool=pool.name, error=reason)
        last = await self._store.fleet_pool_observed(pool.name) or {"phase": "failed"}
        await self._store.fleet_set_pool_observed(pool.name, {**last, "error": reason})


__all__ = ["CONTROLLER_FINGERPRINT", "FleetController", "LeaseLost", "Orchestrator"]
