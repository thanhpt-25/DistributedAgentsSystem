"""Audit log: ``GET /v1/admin/audit`` (Console v2 Phase D1, das-config-store Req 2).

Reads the Audit_Stream written by :class:`das.gateway.audit.AuditMiddleware` through ``append_audit.lua``: an
Operator reads ``das:audit`` or, with ``?tenant=``, one tenant's twin; a tenant admin always reads their own tenant's
twin. Items are newest first; filters are ANDed; one call scans at most :data:`SCAN_BUDGET` entries, so a narrow
filter returns a short page with a ``next_cursor`` instead of a slow call (Req 2.4).

Answers: 200 ``{"items": [...], "next_cursor": str | null}`` | 400 ``invalid_query`` | 503.
"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Final

from fastapi import APIRouter, Request, status
from fastapi.responses import JSONResponse

from das.config.schema import TENANT_ID_PATTERN
from das.gateway.listing import parse_timestamp_ms
from das.state import keys
from das.state.store import StateStore
from das.tenancy.scopes import Principal

Bounded = Callable[..., Awaitable[Any]]

DEFAULT_LIMIT: Final = 50
MAX_LIMIT: Final = 200
#: Most entries one call reads, whatever the filters (Req 2.4).
SCAN_BUDGET: Final = 2000
#: Entries read per ``XREVRANGE``.
BATCH: Final = 200
MAX_ACTION_LENGTH: Final = 128
MAX_TARGET_LENGTH: Final = 256

_TENANT_RE: Final = re.compile(TENANT_ID_PATTERN)
_LIMIT_RE: Final = re.compile(r"[1-9][0-9]{0,2}")
_STATUS_RE: Final = re.compile(r"[1-5]xx|[1-5][0-9]{2}")
_CURSOR_RE: Final = re.compile(r"[0-9]{1,20}-[0-9]{1,20}")
_FINGERPRINT_RE: Final = re.compile(r"[A-Za-z0-9_:.-]{1,128}")


class InvalidQuery(ValueError):
    def __init__(self, parameter: str) -> None:
        super().__init__(parameter)
        self.parameter = parameter

    def body(self) -> dict[str, str]:
        return {"error": "invalid_query", "parameter": self.parameter}


@dataclass(frozen=True, slots=True)
class AuditQuery:
    """A validated ``GET /v1/admin/audit`` query: the stream, its bounds and the filters."""

    stream: str
    upper: str = "+"
    lower: str = "-"
    limit: int = DEFAULT_LIMIT
    action: str | None = None
    status: str | None = None
    fingerprint: str | None = None
    target: str | None = None


def _text(params: Mapping[str, str], name: str, max_len: int, pattern: re.Pattern[str] | None = None) -> str | None:
    raw = params.get(name)
    if raw is None:
        return None
    if not 1 <= len(raw) <= max_len or (pattern is not None and pattern.fullmatch(raw) is None):
        raise InvalidQuery(name)
    return raw


def _ms(params: Mapping[str, str], name: str) -> int | None:
    raw = params.get(name)
    if raw is None:
        return None
    try:
        return parse_timestamp_ms(raw)
    except (ValueError, OverflowError) as exc:
        raise InvalidQuery(name) from exc


def _stream(params: Mapping[str, str], principal: Principal) -> str:
    tenant = params.get("tenant")
    if tenant is not None and (not principal.operator or _TENANT_RE.fullmatch(tenant) is None):
        raise InvalidQuery("tenant")
    if principal.operator:
        return keys.tenant_audit(tenant) if tenant else keys.audit()
    return keys.tenant_audit(principal.tenant)


def _bounds(params: Mapping[str, str]) -> tuple[str, str]:
    since, until = _ms(params, "since"), _ms(params, "until")
    cursor = params.get("cursor")
    if cursor is not None and _CURSOR_RE.fullmatch(cursor) is None:
        raise InvalidQuery("cursor")
    if cursor is not None:
        upper = f"({cursor}"
    elif until is not None:
        upper = f"({max(until, 0)}-0"
    else:
        upper = "+"
    lower = f"{max(since, 0)}-0" if since is not None else "-"
    return upper, lower


def parse_audit_query(params: Mapping[str, str], principal: Principal) -> AuditQuery:
    """Validate the query (pure; Req 2.1, 2.2). Raises :class:`InvalidQuery` naming the first bad parameter."""
    stream = _stream(params, principal)
    raw_limit = params.get("limit")
    if raw_limit is not None and (_LIMIT_RE.fullmatch(raw_limit) is None or int(raw_limit) > MAX_LIMIT):
        raise InvalidQuery("limit")
    upper, lower = _bounds(params)
    return AuditQuery(
        stream=stream,
        upper=upper,
        lower=lower,
        limit=int(raw_limit) if raw_limit is not None else DEFAULT_LIMIT,
        action=_text(params, "action", MAX_ACTION_LENGTH),
        status=_text(params, "status", 3, _STATUS_RE),
        fingerprint=_text(params, "fingerprint", 128, _FINGERPRINT_RE),
        target=_text(params, "target", MAX_TARGET_LENGTH),
    )


def audit_item(entry_id: str, fields: Mapping[str, str]) -> dict[str, Any] | None:
    """One stored entry as an API item, or ``None`` for a malformed entry (skipped)."""
    raw_status = fields.get("http_status", "")
    action = fields.get("action")
    if not raw_status.isdigit() or not action or "at" not in fields:
        return None
    operator = fields.get("operator")
    return {
        "id": entry_id,
        "at": fields["at"],
        "action": action,
        "target": fields.get("target"),
        "http_status": int(raw_status),
        "error_code": fields.get("error_code"),
        "key_fingerprint": fields.get("key_fingerprint"),
        "tenant": fields.get("tenant"),
        "operator": None if operator is None else operator == "1",
    }


def _status_matches(wanted: str, http_status: int) -> bool:
    if wanted.endswith("xx"):
        return http_status // 100 == int(wanted[0])
    return http_status == int(wanted)


def matches(query: AuditQuery, item: Mapping[str, Any]) -> bool:
    """Whether an item passes every filter of ``query`` (pure)."""
    if query.action is not None and query.action not in item["action"]:
        return False
    if query.status is not None and not _status_matches(query.status, item["http_status"]):
        return False
    if query.fingerprint is not None and item["key_fingerprint"] != query.fingerprint:
        return False
    return query.target is None or item["target"] == query.target


async def scan(store: StateStore, query: AuditQuery, bounded: Bounded) -> dict[str, Any]:
    """Read newest first until ``limit`` items match or :data:`SCAN_BUDGET` entries were read (Req 2.3, 2.4)."""
    items: list[dict[str, Any]] = []
    upper, scanned = query.upper, 0
    while scanned < SCAN_BUDGET:
        want = min(BATCH, SCAN_BUDGET - scanned)
        entries = await bounded(store.stream_page(query.stream, upper, query.lower, want))
        for entry_id, fields in entries:
            scanned += 1
            upper = f"({entry_id}"
            item = audit_item(entry_id, fields)
            if item is not None and matches(query, item):
                items.append(item)
                if len(items) == query.limit:
                    return {"items": items, "next_cursor": entry_id}
        if len(entries) < want:
            return {"items": items, "next_cursor": None}
    return {"items": items, "next_cursor": upper[1:] if upper.startswith("(") else None}


def register_audit_route(router: APIRouter, *, store: StateStore, bounded: Bounded) -> None:
    """``GET /v1/admin/audit`` on the ``/v1/admin`` router (Scope ``admin``, Req 2.1)."""

    @router.get("/audit")
    async def audit_log(request: Request) -> Any:
        principal: Principal = request.state.principal
        try:
            query = parse_audit_query(request.query_params, principal)
        except InvalidQuery as exc:
            return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST, content=exc.body())
        return await scan(store, query, bounded)


__all__ = [
    "DEFAULT_LIMIT",
    "MAX_LIMIT",
    "SCAN_BUDGET",
    "AuditQuery",
    "InvalidQuery",
    "audit_item",
    "matches",
    "parse_audit_query",
    "register_audit_route",
    "scan",
]
