"""Worker pool endpoints (Console v2 Phase E2, das-fleet-control Req 7 to 10). Operators only.

- ``GET  /v1/admin/pools``: ``{"controller", "max_replicas", "pools": [...]}``; ``controller`` is null when none runs
- ``GET  /v1/admin/pools/{name}``: one Pool, with ``ETag: "<version>"``
- ``PUT  /v1/admin/pools/{name}``: ``If-Match: "<version>"`` and any of ``replicas``, or ``min_replicas`` and
  ``max_replicas`` for a KEDA Pool, and ``concurrency_limit``. A field left out keeps its value; ``null`` returns it to
  the Helm values. 409 ``version_conflict``, ``pool_mode`` or ``controller_unavailable``
- ``POST /v1/admin/pools/{name}/restart``: restart the members one at a time, 202

The Gateway writes the Desired_Pool to Redis and never calls Kubernetes; ``das controller`` applies it.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Final

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse

from das.controller.plan import member_pattern
from das.gateway.config_routes import parse_if_match
from das.gateway.fleet import iso_ms
from das.gateway.fleet_control import MAX_CONCURRENCY, InvalidRequest, _int_in, _invalid, _not_found, _object
from das.registry import AgentRegistry
from das.state.store import StateStore

Bounded = Callable[..., Awaitable[Any]]

_SIZE_FIELDS: Final = {"replicas": ("replicas",), "keda": ("min_replicas", "max_replicas")}


class WrongMode(ValueError):
    """``replicas`` for a KEDA Pool, or bounds for one without KEDA (Req 8.1)."""


def parse_pool(raw: bytes, pool: Mapping[str, Any], current: Mapping[str, Any], max_replicas: int) -> dict[str, Any]:
    """The Desired_Pool after a PUT (pure): the fields of the body over the ones stored."""
    body = _object(raw)
    mine = _SIZE_FIELDS[pool["mode"]]
    others = {f for fields in _SIZE_FIELDS.values() for f in fields} - set(mine)
    if others & set(body):
        raise WrongMode
    known = {*mine, "concurrency_limit"}
    if not body or set(body) - known:
        raise InvalidRequest(min(set(body) - known, default="body"))
    desired = {k: v for k, v in current.items() if k != "version"}
    for name, value in body.items():
        high = MAX_CONCURRENCY if name == "concurrency_limit" else max_replicas
        desired[name] = None if value is None else _int_in(value, high, name)
    if pool["mode"] == "keda":
        low, high = (desired.get(f) or pool["default"][f] for f in mine)
        if low > high:
            raise InvalidRequest("min_replicas")
    return {k: v for k, v in desired.items() if v is not None}


def _iso(ms: Any) -> str | None:
    return None if ms is None else iso_ms(int(ms))


def _observed(raw: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    restart = raw.get("restart")
    return {
        "phase": raw.get("phase"), "replicas": raw.get("replicas"), "ready": raw.get("ready"),
        "min_replicas": raw.get("min_replicas"), "max_replicas": raw.get("max_replicas"),
        "error": raw.get("error"), "at": _iso(raw.get("at_ms")),
        "restart": None if not restart else {
            "requested_at": _iso(restart["asked_at"]), "done": restart.get("done"), "total": restart.get("total"),
            "current": restart.get("current"),
        },
    }


def register_fleet_pool_routes(
    router: APIRouter, *, store: StateStore, registry: AgentRegistry, bounded: Bounded
) -> None:
    async def view(pool: Mapping[str, Any], agents: Any) -> dict[str, Any]:
        desired = await bounded(store.fleet_pool(pool["name"])) or {}
        pattern = member_pattern(pool["deployment"])
        members = [a for a in agents if a.role == "worker" and pattern.fullmatch(a.agent_id)]
        return {
            "name": pool["name"], "capabilities": pool["capabilities"], "mode": pool["mode"],
            "version": desired.get("version", 0), "default": pool["default"],
            "desired": {f: desired.get(f) for f in (*_SIZE_FIELDS[pool["mode"]], "concurrency_limit")},
            "observed": _observed(await bounded(store.fleet_pool_observed(pool["name"]))),
            "members": [
                {"agent_id": a.agent_id, "status": a.status, "in_flight": a.in_flight,
                 "concurrency_limit": a.concurrency_limit}
                for a in sorted(members, key=lambda a: a.agent_id)
            ],
        }

    async def find(name: str) -> tuple[dict[str, Any], dict[str, Any]] | JSONResponse:
        """``(report, pool)``, or the answer when no controller runs or it does not manage ``name``."""
        report = await bounded(store.fleet_pools())
        if report is None:
            return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"error": "controller_unavailable"})
        pool = next((p for p in report["pools"] if p["name"] == name), None)
        return _not_found() if pool is None else (report, pool)

    async def answer(pool: Mapping[str, Any], code: int = 200) -> JSONResponse:
        body = await view(pool, (await bounded(registry.snapshot())).agents)
        return JSONResponse(status_code=code, content=body, headers={"ETag": f'"{body["version"]}"'})

    async def write(pool: Mapping[str, Any], expected: int, desired: Mapping[str, Any], code: int = 200) -> Any:
        stored, version = await bounded(store.fleet_pool_put(pool["name"], expected, desired))
        if not stored:
            return JSONResponse(status_code=status.HTTP_409_CONFLICT,
                                content={"error": "version_conflict", "current": version})
        return await answer(pool, code)

    @router.get("/pools")
    async def pools() -> Any:
        report = await bounded(store.fleet_pools())
        if report is None:
            return {"controller": None, "max_replicas": None, "pools": []}
        agents = (await bounded(registry.snapshot())).agents
        return {"controller": report["controller"], "max_replicas": report["max_replicas"],
                "pools": [await view(p, agents) for p in report["pools"]]}

    @router.get("/pools/{name}")
    async def pool_get(name: str) -> Any:
        found = await find(name)
        return found if isinstance(found, JSONResponse) else await answer(found[1])

    @router.put("/pools/{name}")
    async def pool_put(request: Request, name: str) -> Any:
        expected = parse_if_match(request.headers.get("if-match"))
        if expected is None:
            return JSONResponse(status_code=status.HTTP_428_PRECONDITION_REQUIRED,
                                content={"error": "precondition_required", "parameter": "If-Match"})
        found = await find(name)
        if isinstance(found, JSONResponse):
            return found
        report, pool = found
        current = await bounded(store.fleet_pool(name)) or {}
        try:
            desired = parse_pool(await request.body(), pool, current, report["max_replicas"])
        except WrongMode:
            return JSONResponse(status_code=status.HTTP_409_CONFLICT,
                                content={"error": "pool_mode", "mode": pool["mode"]})
        except InvalidRequest as exc:
            return _invalid(exc.parameter)
        observed = await bounded(store.fleet_pool_observed(name)) or {}
        if (observed.get("restart") or {}).get("error"):  # a resize replaces a restart that stopped (Req 9.3)
            desired.pop("restart_at", None)
        return await write(pool, expected, desired)

    @router.post("/pools/{name}/restart")
    async def pool_restart(name: str) -> Any:
        found = await find(name)
        if isinstance(found, JSONResponse):
            return found
        current = await bounded(store.fleet_pool(name)) or {}
        restart = (await bounded(store.fleet_pool_observed(name)) or {}).get("restart") or {}
        if restart.get("current") and not restart.get("error"):  # one is running: a second click changes nothing
            return await answer(found[1], status.HTTP_202_ACCEPTED)
        desired = {k: v for k, v in current.items() if k != "version"}
        desired["restart_at"] = await bounded(store.server_time_ms())
        return await write(found[1], int(current.get("version", 0)), desired, status.HTTP_202_ACCEPTED)


__all__ = ["WrongMode", "parse_pool", "register_fleet_pool_routes"]
