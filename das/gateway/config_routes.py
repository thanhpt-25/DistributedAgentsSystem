"""Config_Store endpoints (Console v2 Phase D2, das-config-store Req 4, 6). Operators only.

- ``GET  /v1/admin/config/schema``: the Agent_Config JSON Schema and the storable paths with their Field_Mode
- ``GET  /v1/admin/config/{scope}``: the active (or ``?version=``) document, ``ETag: "<version>"``
- ``PUT  /v1/admin/config/{scope}``: ``If-Match: "<active version>"``, ``{"document", "note"?}``, a new version
- ``GET  /v1/admin/config/{scope}/history``: newest first
- ``POST /v1/admin/config/{scope}/rollback``: ``{"version", "note"?}``, the old document as a new version
- ``GET  /v1/admin/agents/{agent_id}/config``: the effective configuration an agent reported at start
- ``GET  /v1/admin/config/agents``: every agent's report, with ``seen_seconds_ago`` (Console v2 Phase D4)

A scope is ``global`` or ``role:{gateway|manager|worker}``. A document is validated on every role it reaches before
``config_put.lua`` runs (Req 4.4, 4.5); the script refuses a stale ``If-Match`` (Req 4.2). Every write is audited by
the AuditMiddleware like any other admin change.
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Final

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse

from das.config.schema import AgentConfig
from das.config.storable import MAX_DOCUMENT_BYTES, MAX_NOTE_LENGTH, SCOPES, STORABLE, document_errors, is_scope
from das.state import keys
from das.state.config_watch import REPORT_TTL
from das.state.store import StateStore
from das.tenancy.scopes import Principal

Bounded = Callable[..., Awaitable[Any]]

_VERSION_RE: Final = re.compile(r"[1-9][0-9]{0,8}")
_IF_MATCH_RE: Final = re.compile(r'(?:W/)?"?(0|[1-9][0-9]{0,8})"?')
NOT_FOUND: Final = {"error": "not_found"}


def _bad(error: str, parameter: str, code: int = status.HTTP_400_BAD_REQUEST) -> JSONResponse:
    return JSONResponse(status_code=code, content={"error": error, "parameter": parameter})


def parse_if_match(raw: str | None) -> int | None:
    """The version an ``If-Match`` header names (``"3"``, ``3`` or ``W/"3"``), or ``None`` when absent or malformed."""
    if raw is None:
        return None
    match = _IF_MATCH_RE.fullmatch(raw.strip())
    return int(match.group(1)) if match else None


def parse_body(raw: bytes, required: str) -> tuple[dict[str, Any] | None, JSONResponse | None]:
    """The JSON object body with a ``required`` field and an optional ``note`` (pure)."""
    if len(raw) > MAX_DOCUMENT_BYTES:
        return None, _bad("invalid_request", required)
    try:
        body = json.loads(raw or b"null")
    except ValueError:
        return None, _bad("invalid_request", "body")
    if not isinstance(body, dict) or required not in body:
        return None, _bad("invalid_request", required)
    note = body.get("note")
    if note is not None and (not isinstance(note, str) or len(note) > MAX_NOTE_LENGTH):
        return None, _bad("invalid_request", "note")
    return body, None


def invalid_document(errors: list[Any]) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={"error": "invalid_document", "errors": [{"field": e.field, "reason": e.reason} for e in errors]},
    )


def schema_view() -> dict[str, Any]:
    return {
        "scopes": list(SCOPES),
        "keep": keys.CONFIG_KEEP,
        "storable": dict(STORABLE),
        "schema": AgentConfig.model_json_schema(),
    }


async def _write(
    store: StateStore, bounded: Bounded, request: Request, scope: str, expected: int, document: Mapping[str, Any],
    meta: Mapping[str, Any],
) -> JSONResponse:
    principal: Principal = request.state.principal
    ok, version = await bounded(store.config_put(scope, expected, document, {"fingerprint": principal.fingerprint,
                                                                             **meta}))
    if not ok:
        return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"error": "version_conflict",
                                                                           "current": version})
    return JSONResponse(content={"scope": scope, "version": version}, headers={"ETag": f'"{version}"'})


def register_config_routes(router: APIRouter, *, store: StateStore, bounded: Bounded) -> None:
    """The Config_Store routes on the ``/v1/admin`` router (Req 6.1 to 6.3)."""

    @router.get("/config/schema")
    async def config_schema() -> Any:
        return schema_view()

    @router.get("/config/agents")
    async def config_agents() -> Any:
        """Every agent's report (Gateways included, which the registry does not list), with how long ago it last
        checked in: the console's view of which agents still run an older version (das-config-store Req 10.1)."""
        reports = await bounded(store.agent_configs())
        items = [{**report, "seen_seconds_ago": max(0, REPORT_TTL - ttl) if ttl >= 0 else None}
                 for report, ttl in reports]
        items.sort(key=lambda r: (str(r.get("role")), str(r.get("agent_id"))))
        return {"items": items}

    @router.get("/config/{scope}")
    async def config_get(request: Request, scope: str) -> Any:
        if not is_scope(scope):
            return _bad("invalid_query", "scope")
        active = await bounded(store.config_active(scope))
        raw = request.query_params.get("version")
        if raw is not None and _VERSION_RE.fullmatch(raw) is None:
            return _bad("invalid_query", "version")
        version = int(raw) if raw is not None else active
        document = await bounded(store.config_document(scope, version))
        if document is None and version != 0:
            return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=NOT_FOUND)
        body = {"scope": scope, "version": version, "active": active, "document": document or {}}
        return JSONResponse(content=body, headers={"ETag": f'"{active}"'})

    @router.put("/config/{scope}")
    async def config_put(request: Request, scope: str) -> Any:
        if not is_scope(scope):
            return _bad("invalid_query", "scope")
        expected = parse_if_match(request.headers.get("if-match"))
        if expected is None:
            return _bad("precondition_required", "If-Match", status.HTTP_428_PRECONDITION_REQUIRED)
        body, error = parse_body(await request.body(), "document")
        if error is not None or body is None:
            return error
        document = body["document"]
        if not isinstance(document, dict):
            return _bad("invalid_request", "document")
        errors = document_errors(scope, document)
        if errors:
            return invalid_document(errors)
        return await _write(store, bounded, request, scope, expected, document,
                            {"note": body.get("note"), "action": "put", "from_version": None})

    @router.get("/config/{scope}/history")
    async def config_history(scope: str) -> Any:
        if not is_scope(scope):
            return _bad("invalid_query", "scope")
        active = await bounded(store.config_active(scope))
        return {"scope": scope, "active": active, "items": await bounded(store.config_history(scope))}

    @router.post("/config/{scope}/rollback")
    async def config_rollback(request: Request, scope: str) -> Any:
        if not is_scope(scope):
            return _bad("invalid_query", "scope")
        body, error = parse_body(await request.body(), "version")
        if error is not None or body is None:
            return error
        target = body["version"]
        if not isinstance(target, int) or isinstance(target, bool) or target < 1:
            return _bad("invalid_request", "version")
        document = await bounded(store.config_document(scope, target))
        if document is None:
            return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=NOT_FOUND)
        errors = document_errors(scope, document)  # the schema may have moved on since it was stored
        if errors:
            return invalid_document(errors)
        header = request.headers.get("if-match")
        expected = parse_if_match(header) if header is not None else await bounded(store.config_active(scope))
        if expected is None:
            return _bad("invalid_request", "If-Match")
        return await _write(store, bounded, request, scope, expected, document,
                            {"note": body.get("note"), "action": "rollback", "from_version": target})

    @router.get("/agents/{agent_id}/config")
    async def agent_config(agent_id: str) -> Any:
        report = await bounded(store.agent_config(agent_id))
        if report is None:
            return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content=NOT_FOUND)
        return report


__all__ = ["invalid_document", "parse_body", "parse_if_match", "register_config_routes", "schema_view"]
