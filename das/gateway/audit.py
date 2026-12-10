"""Audit_Entry emission for Admin_API calls (Requirement 11.8).

:class:`AuditMiddleware` is a pure ASGI middleware that only acts on HTTP calls
under the admin prefix (``/v1/admin``). It buffers the response produced by the
handler or by the authorization dependency, emits exactly one ``audit`` log
entry at info level, and only then forwards the response to the client.

Fields: ``at`` (UTC, millisecond precision), ``action`` (``"<METHOD> <route
template>"``), ``target`` (the endpoint's path parameter, e.g. Dead_Letter_ID or
agent ID, or null), ``http_status``, ``error_code`` (the ``error`` of the JSON
body, or null), ``key_fingerprint`` (set by
:func:`das.gateway.auth.admin_key_auth` when the presented key matched, else null) and, from Phase 5, ``tenant`` and
``operator`` (the matched key's tenant and whether it is an Operator; null when no key matched). A key value is never
logged.

Console v2 Phase D1 (das-config-store Req 1): with a ``sink``, an entry whose method is not ``GET``/``HEAD`` or whose
status is 401/403 is also stored in the Audit_Stream, before the response is sent. The store is best effort: bounded
by :data:`AUDIT_WRITE_TIMEOUT`, and a failure only logs ``audit store failed``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Final

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from das.gateway.auth import AUDIT_SCOPE_KEY
from das.observability import get_logger
from das.observability.logging import format_timestamp

log = get_logger(__name__)

ADMIN_PREFIX: Final = "/v1/admin"
#: Route template used when no route matched the path.
UNMATCHED_ROUTE: Final = "_unmatched"
#: Bound on storing one Audit_Entry (das-config-store Req 1.5).
AUDIT_WRITE_TIMEOUT: Final = 0.5
_READ_METHODS: Final = frozenset({"GET", "HEAD"})
_REFUSED: Final = frozenset({401, 403})

#: Stores one Audit_Entry (``StateStore.append_audit`` with the configured retention).
AuditSink = Callable[[Mapping[str, Any]], Awaitable[Any]]


def _now() -> datetime:
    return datetime.now(UTC)


def is_admin_path(path: str, prefix: str = ADMIN_PREFIX) -> bool:
    return path == prefix or path.startswith(prefix + "/")


def _error_code(body: bytes) -> str | None:
    try:
        parsed = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return None
    if isinstance(parsed, dict):
        code = parsed.get("error")
        if isinstance(code, str):
            return code
    return None


def _route_template(scope: Scope) -> str:
    route = scope.get("route")
    path = getattr(route, "path", None)
    return path if isinstance(path, str) else UNMATCHED_ROUTE


def _target(scope: Scope) -> str | None:
    params = scope.get("path_params") or {}
    for value in params.values():
        return str(value)
    return None


def should_store(method: str, http_status: int) -> bool:
    """A change (any method but GET/HEAD) or a refused call is stored; other reads only logged (Req 1.2)."""
    return method.upper() not in _READ_METHODS or http_status in _REFUSED


async def store_entry(sink: AuditSink, entry: Mapping[str, Any], timeout: float = AUDIT_WRITE_TIMEOUT) -> None:
    """Best-effort store of one entry: a failure or timeout is logged, never raised (Req 1.5)."""
    try:
        await asyncio.wait_for(sink(entry), timeout)
    except Exception as exc:  # noqa: BLE001 - the response must not depend on the Audit_Stream
        log.warning("audit store failed", action=entry.get("action"), reason=type(exc).__name__)


def _is_stream(start: Message) -> bool:
    for name, value in start.get("headers") or ():
        if bytes(name).lower() == b"content-type":
            return bytes(value).split(b";")[0].strip().lower() == b"text/event-stream"
    return False


class AuditMiddleware:
    """Emit one Audit_Entry per Admin_API call, before the response is sent."""

    def __init__(
        self,
        app: ASGIApp,
        prefix: str = ADMIN_PREFIX,
        now: Callable[[], datetime] = _now,
        sink: AuditSink | None = None,
    ) -> None:
        self.app = app
        self.prefix = prefix
        self.now = now
        self.sink = sink

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or not is_admin_path(scope.get("path", ""), self.prefix):
            await self.app(scope, receive, send)
            return

        ctx: dict[str, Any] = {}
        scope[AUDIT_SCOPE_KEY] = ctx
        start: Message | None = None
        chunks: list[bytes] = []
        sent = False

        async def emit(http_status: int, error_code: str | None) -> None:
            method = str(scope.get("method", ""))
            entry = {
                "at": format_timestamp(self.now()),
                "action": f"{method} {_route_template(scope)}",
                "target": _target(scope),
                "http_status": http_status,
                "error_code": error_code,
                "key_fingerprint": ctx.get("key_fingerprint"),
                "tenant": ctx.get("tenant"),  # null when no key matched (Phase 5 Req 2.7)
                "operator": ctx.get("operator"),
            }
            log.info("audit", **entry)
            if self.sink is not None and should_store(method, http_status):
                await store_entry(self.sink, entry)

        async def flush() -> None:
            nonlocal sent
            assert start is not None
            body = b"".join(chunks)
            await emit(int(start["status"]), _error_code(body))
            sent = True
            await send(start)
            await send({"type": "http.response.body", "body": body, "more_body": False})

        async def audited_send(message: Message) -> None:
            nonlocal start, sent
            if sent:
                await send(message)
            elif message["type"] == "http.response.start":
                start = message
                if _is_stream(message):
                    # An event stream (the Live feed, Console v2 Phase B) never ends on its own: audit it when it
                    # opens and pass it through unbuffered.
                    await emit(int(message["status"]), None)
                    sent = True
                    await send(message)
            elif message["type"] == "http.response.body":
                chunks.append(message.get("body", b""))
                if not message.get("more_body", False):
                    await flush()
            else:
                await send(message)

        try:
            await self.app(scope, receive, audited_send)
        except Exception:
            if not sent:
                # The outer ServerErrorMiddleware turns this into a plain 500.
                await emit(500, None)
                sent = True
            raise
        if not sent and start is not None:
            await flush()


__all__ = [
    "ADMIN_PREFIX",
    "AUDIT_WRITE_TIMEOUT",
    "UNMATCHED_ROUTE",
    "AuditMiddleware",
    "AuditSink",
    "is_admin_path",
    "should_store",
    "store_entry",
]
