"""FleetWatcher: apply an Operator's controls to a running agent (Console v2 Phase E1, das-fleet-control Req 1, 2).

The Gateway stores desired state in Redis and each Manager and Worker applies its own, once per heartbeat interval:

- the Concurrency_Override of a Worker, through ``set_concurrency``;
- a Restart_Request: drain, wait until nothing is in flight or the request's timeout passes, then set the process's
  stop event, so the agent shuts down gracefully with exit code 0 and its orchestrator starts it again. An undrain
  while it waits cancels the restart;
- a Retire_Request of the Fleet_Controller (Req 7.4): drain while it is there, take Jobs again when it goes away.

A failure to read or apply is logged and retried at the next check; it never stops the agent (Req 4.3).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, Final, Protocol

from das.clock import Clock, SystemClock
from das.observability import get_logger
from das.state.store import StateStore

log = get_logger(__name__)

REQUESTED: Final = "requested"
STATE_DRAINING: Final = "draining"
#: Seconds between two looks at the Jobs in flight of an agent that is about to restart.
RESTART_POLL: Final = 0.5
#: Kept past the timeout, so the console shows the restart until the process is gone.
RESTART_GRACE: Final = 60


class Controlled(Protocol):
    """What the watcher needs from a Manager or a Worker."""

    @property
    def in_flight(self) -> int: ...
    @property
    def draining(self) -> bool: ...


class FleetWatcher:
    def __init__(
        self,
        store: StateStore,
        agent_id: str,
        agent: Controlled,
        *,
        drain: Callable[[], Awaitable[Any]],
        interval: float,
        set_concurrency: Callable[[int | None], Awaitable[None]] | None = None,
        undrain: Callable[[], Awaitable[Any]] | None = None,
        started: Callable[[], bool] = lambda: True,
        clock: Clock | None = None,
    ) -> None:
        if not interval > 0:
            raise ValueError("interval must be positive")
        self._store = store
        self._agent_id = agent_id
        self._agent = agent
        self._drain = drain
        self._interval = float(interval)
        self._set_concurrency = set_concurrency
        self._undrain = undrain
        self._retired = False  # drained by a Retire_Request, not by an Operator
        self._started = started
        self._clock: Clock = clock or SystemClock()

    async def prepare(self) -> None:
        """Before the agent starts: this process already is the restart that was asked for (Req 2.4), and the Worker
        registers with its override (Req 1.5). The start is noted first, so a rolling restart that sees the request
        gone also sees that a new process took it (Req 9.2)."""
        try:
            await self._store.fleet_mark_started(self._agent_id)
            await self._store.fleet_clear_restart(self._agent_id)
            await self._apply_concurrency()
        except Exception as exc:  # noqa: BLE001 - the periodic check applies it later
            log.warning("fleet controls unavailable at start", error=type(exc).__name__)

    async def check(self, stop: asyncio.Event) -> None:
        await self._apply_concurrency()
        if not self._started():
            return
        request = await self._store.fleet_restart(self._agent_id)
        if request is not None and request.get("state") == REQUESTED:
            await self._restart(request, stop)
        elif self._undrain is not None:
            await self._apply_retire(self._undrain)

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            await self._clock.sleep(self._interval)
            if stop.is_set():
                return
            try:
                await self.check(stop)
            except Exception as exc:  # noqa: BLE001 - Redis down: try again next time
                log.warning("fleet control check failed", error=type(exc).__name__)

    async def _apply_concurrency(self) -> None:
        if self._set_concurrency is not None:
            limit = await self._store.fleet_concurrency(self._agent_id, touch=True)
            if limit is None:  # an agent's own override wins over its Pool's (Req 9.1)
                limit = await self._store.fleet_pool_concurrency(self._agent_id)
            await self._set_concurrency(limit)

    async def _apply_retire(self, undrain: Callable[[], Awaitable[Any]]) -> None:
        retire = await self._store.fleet_retiring(self._agent_id)
        if retire and not self._agent.draining:
            log.info("pool is shrinking; draining")
            self._retired = True
            await self._drain()
        elif not retire and self._retired:
            self._retired = False
            if self._agent.draining:
                log.info("pool no longer shrinks; taking jobs again")
                await undrain()

    async def _restart(self, request: dict[str, Any], stop: asyncio.Event) -> None:
        timeout = float(request["timeout_seconds"])
        await self._store.fleet_update_restart(
            self._agent_id, {**request, "state": STATE_DRAINING}, int(timeout) + RESTART_GRACE
        )
        log.info("restart requested; draining", timeout=timeout, in_flight=self._agent.in_flight)
        await self._drain()
        deadline = self._clock.monotonic() + timeout
        while self._agent.in_flight > 0 and self._clock.monotonic() < deadline:
            await self._clock.sleep(RESTART_POLL)
            if stop.is_set():
                return
            if not self._agent.draining:
                log.info("restart cancelled by an undrain")
                await self._store.fleet_clear_restart(self._agent_id)
                return
        log.info("restarting", in_flight=self._agent.in_flight)
        stop.set()


__all__ = ["REQUESTED", "STATE_DRAINING", "Controlled", "FleetWatcher"]
