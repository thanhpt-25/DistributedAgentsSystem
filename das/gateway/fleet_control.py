"""Fleet control endpoints (Console v2 Phase E1, das-fleet-control Req 1 to 4). Operators only.

- ``GET  /v1/admin/agents/{agent_id}/controls``: the limit in force, the Concurrency_Override, the Restart_Request
- ``PUT  /v1/admin/agents/{agent_id}/concurrency``: ``{"concurrency_limit": 1..100 | null}``
- ``POST /v1/admin/agents/{agent_id}/restart``: ``{"timeout_seconds"?: 1..3600}``, 202
- ``POST /v1/admin/capabilities/{capability}/pause``: ``{"note"?}``
- ``POST /v1/admin/capabilities/{capability}/resume``

The Gateway only writes desired state to Redis: each agent's FleetWatcher applies its own controls within a heartbeat,
and Managers read the paused Capabilities with the registry. ``das.gateway.audit`` audits every write.
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from typing import Any, Final

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse

from das.config.schema import CAPABILITY_PATTERN
from das.gateway.fleet import iso_ms
from das.models.agent import AgentRecord
from das.registry import AgentRegistry
from das.state.fleet_watch import REQUESTED
from das.state.store import StateStore
from das.tenancy.scopes import Principal

Bounded = Callable[..., Awaitable[Any]]

MAX_CONCURRENCY: Final = 100
DEFAULT_RESTART_TIMEOUT: Final = 300
MAX_RESTART_TIMEOUT: Final = 3600
MAX_NOTE_LENGTH: Final = 500
_CAPABILITY_RE: Final = re.compile(CAPABILITY_PATTERN)


class InvalidRequest(ValueError):
    """A body field is invalid; ``parameter`` names it."""

    def __init__(self, parameter: str) -> None:
        super().__init__(parameter)
        self.parameter = parameter


def _object(raw: bytes) -> dict[str, Any]:
    """The JSON object of a body; an empty body is an empty object."""
    try:
        body = json.loads(raw) if raw.strip() else {}
    except ValueError:
        raise InvalidRequest("body") from None
    if not isinstance(body, dict):
        raise InvalidRequest("body")
    return body


def _int_in(value: Any, high: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= high:
        raise InvalidRequest(name)
    return value


def parse_concurrency(raw: bytes) -> int | None:
    """``concurrency_limit`` of the body, which must be there; ``None`` removes the override (pure)."""
    body = _object(raw)
    if "concurrency_limit" not in body:
        raise InvalidRequest("concurrency_limit")
    value = body["concurrency_limit"]
    return None if value is None else _int_in(value, MAX_CONCURRENCY, "concurrency_limit")


def parse_restart(raw: bytes) -> int:
    return _int_in(_object(raw).get("timeout_seconds", DEFAULT_RESTART_TIMEOUT), MAX_RESTART_TIMEOUT,
                   "timeout_seconds")


def parse_pause(raw: bytes) -> str | None:
    note = _object(raw).get("note")
    if note is not None and (not isinstance(note, str) or len(note) > MAX_NOTE_LENGTH):
        raise InvalidRequest("note")
    return note or None


def _invalid(parameter: str) -> JSONResponse:
    return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST,
                        content={"error": "invalid_request", "parameter": parameter})


def _not_found() -> JSONResponse:
    return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content={"error": "not_found"})


def _agent_state(current: str) -> JSONResponse:
    return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"error": "agent_state", "status": current})


def register_fleet_control_routes(
    router: APIRouter,
    *,
    store: StateStore,
    registry: AgentRegistry,
    gateway_agent_id: str | None,
    bounded: Bounded,
) -> None:
    """The control routes on the ``/v1/admin`` router."""

    async def now() -> str:
        return iso_ms(await bounded(store.server_time_ms()))

    async def find(agent_id: str) -> AgentRecord | JSONResponse:
        """The agent, or the answer for one that cannot be controlled: a Gateway (409) or an unknown one (404)."""
        if agent_id == gateway_agent_id:
            return _agent_state("gateway")
        record = (await bounded(registry.snapshot())).get(agent_id)
        if record is None:
            return _not_found()
        return _agent_state("gateway") if record.role == "gateway" else record

    async def controls(record: AgentRecord) -> dict[str, Any]:
        return {
            "agent_id": record.agent_id,
            "concurrency_limit": record.concurrency_limit,
            "concurrency_override": await bounded(store.fleet_concurrency(record.agent_id)),
            "restart": await bounded(store.fleet_restart(record.agent_id)),
        }

    @router.get("/agents/{agent_id}/controls")
    async def agent_controls(agent_id: str) -> Any:
        record = await find(agent_id)
        return record if isinstance(record, JSONResponse) else await controls(record)

    @router.put("/agents/{agent_id}/concurrency")
    async def set_concurrency(request: Request, agent_id: str) -> Any:
        try:
            limit = parse_concurrency(await request.body())
        except InvalidRequest as exc:
            return _invalid(exc.parameter)
        record = await find(agent_id)
        if isinstance(record, JSONResponse):
            return record
        if record.role != "worker":
            return _agent_state(record.role)
        await bounded(store.fleet_set_concurrency(agent_id, limit))
        return await controls(record)

    @router.post("/agents/{agent_id}/restart")
    async def restart_agent(request: Request, agent_id: str) -> Any:
        try:
            timeout = parse_restart(await request.body())
        except InvalidRequest as exc:
            return _invalid(exc.parameter)
        record = await find(agent_id)
        if isinstance(record, JSONResponse):
            return record
        if record.status == "Unavailable":  # nobody would pick the request up
            return _agent_state(record.status)
        principal: Principal = request.state.principal
        pending = await bounded(store.fleet_request_restart(agent_id, {
            "state": REQUESTED, "requested_at": await now(), "timeout_seconds": timeout,
            "fingerprint": principal.fingerprint,
        }))
        return JSONResponse(status_code=status.HTTP_202_ACCEPTED, content={"agent_id": agent_id, "restart": pending})

    @router.post("/capabilities/{capability}/pause")
    async def pause_capability(request: Request, capability: str) -> Any:
        try:
            note = parse_pause(await request.body())
        except InvalidRequest as exc:
            return _invalid(exc.parameter)
        snap = await bounded(registry.snapshot())
        known = any(a.role == "worker" and capability in a.capabilities for a in snap.agents)
        if not known and capability not in snap.paused:
            return _not_found()
        principal: Principal = request.state.principal
        await bounded(store.fleet_pause(
            capability, {"at": await now(), "fingerprint": principal.fingerprint, "note": note}
        ))
        return {"capability": capability, "paused": (await bounded(store.fleet_paused())).get(capability)}

    @router.post("/capabilities/{capability}/resume")
    async def resume_capability(capability: str) -> Any:
        if _CAPABILITY_RE.fullmatch(capability) is None:
            return _invalid("capability")
        await bounded(store.fleet_resume(capability))
        return {"capability": capability, "paused": None}


__all__ = ["InvalidRequest", "parse_concurrency", "parse_pause", "parse_restart", "register_fleet_control_routes"]
