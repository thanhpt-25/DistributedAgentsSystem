"""Live feed: ``GET /v1/admin/events`` (Console v2 Phase B, story CM-5).

An SSE stream of every Request's Events, read from the Global_Event_Stream ``das:events:global`` (an Operator
without ``tenant``) or its tenant twin ``das:tenant:{t}:events`` (an Operator with ``tenant=``, or a tenant admin,
always bound to their own tenant). Both are written by ``append_event`` in ``_common.lua``, in the same script as
the Request's own stream, so the feed never shows an Event the Request did not record.

A new connection first sends up to ``backlog`` (0-500, default 100) of the newest Events, then follows. With a
``Last-Event-ID`` still retained it resumes right after it instead. A frame is::

    event: <type>
    id: <stream id>
    data: {"event_id", "request_id", "tenant", "type", "capabilities": [...] | null, "data": {...}}

The stream never ends on its own; ``: keepalive`` comments keep it open while idle. It takes the same replica
gate and per-key stream slot as the per-Request stream (Phase 4 Req 7.7).
"""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import Any, Final, Protocol

import anyio
from fastapi import APIRouter, Header, Request, status
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.background import BackgroundTask

from das.client.settings import ClientSettings
from das.clock import Clock
from das.config.schema import TENANT_ID_PATTERN, EventsConfig
from das.gateway.events import BLOCK_MS, KEEPALIVE_FRAME, MEDIA_TYPE, READ_COUNT, StreamGate, parse_stream_id, slot_ttl
from das.observability import get_logger
from das.observability.metrics import GatewayMetrics
from das.state import keys
from das.state.store import StateStore
from das.tenancy.scopes import Principal

log = get_logger(__name__)

Bounded = Callable[..., Awaitable[Any]]

DEFAULT_BACKLOG: Final = 100
MAX_BACKLOG: Final = 500
_EVENT_TYPE: Final = re.compile(r"[a-z0-9_.]{1,64}", re.ASCII)
_TENANT_RE: Final = re.compile(TENANT_ID_PATTERN)
_BACKLOG_RE: Final = re.compile(r"0|[1-9][0-9]{0,2}")
_READ_SLACK: Final = 5.0
_RELEASE_TIMEOUT: Final = 2.0
TOO_MANY_STREAMS: Final = {"error": "too_many_streams"}


# --------------------------------------------------------------------------- pure helpers


class InvalidQuery(ValueError):
    def __init__(self, parameter: str) -> None:
        super().__init__(parameter)
        self.parameter = parameter

    def body(self) -> dict[str, str]:
        return {"error": "invalid_query", "parameter": self.parameter}


def parse_live_query(params: Mapping[str, str], principal: Principal) -> tuple[str, int]:
    """The stream to read and the backlog size (pure). ``tenant`` only from an Operator; a tenant admin always reads
    their own tenant's twin. Raises :class:`InvalidQuery`."""
    tenant = params.get("tenant")
    if tenant is not None and (not principal.operator or _TENANT_RE.fullmatch(tenant) is None):
        raise InvalidQuery("tenant")
    raw = params.get("backlog")
    if raw is not None and (_BACKLOG_RE.fullmatch(raw) is None or int(raw) > MAX_BACKLOG):
        raise InvalidQuery("backlog")
    backlog = DEFAULT_BACKLOG if raw is None else int(raw)
    if principal.operator:
        return (keys.tenant_events(tenant) if tenant else keys.events_global()), backlog
    return keys.tenant_events(principal.tenant), backlog


def live_frame(event_id: str, fields: Mapping[str, str]) -> str | None:
    """One Global_Event_Stream entry as an SSE frame, or ``None`` for an entry to skip (bad type or data)."""
    event_type = fields.get("type")
    raw = fields.get("data")
    if not event_type or raw is None or _EVENT_TYPE.fullmatch(event_type) is None:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    caps = fields.get("capabilities")
    envelope = {
        "event_id": event_id,
        "request_id": fields.get("request_id"),
        "tenant": fields.get("tenant"),
        "type": event_type,
        "capabilities": caps.split(",") if caps else None,
        "data": data,
    }
    return f"event: {event_type}\nid: {event_id}\ndata: {json.dumps(envelope, separators=(',', ':'))}\n\n"


class LiveSource(Protocol):
    async def read(self, after: str, block_ms: int) -> Sequence[tuple[str, Mapping[str, str]]]: ...

    async def renew(self) -> None: ...


async def live_frames(
    *,
    backlog: Sequence[tuple[str, Mapping[str, str]]],
    cursor: str,
    source: LiveSource,
    clock: Clock,
    keepalive: float,
    renew_every: float,
    is_disconnected: Callable[[], Awaitable[bool]],
) -> AsyncIterator[str]:
    """Frames of one Live feed: the backlog, then every entry after ``cursor``, with keepalives while idle."""
    for event_id, fields in backlog:
        frame = live_frame(event_id, fields)
        if frame is not None:
            yield frame
    block_ms = max(1, min(BLOCK_MS, int(keepalive * 1000)))
    last_sent = last_renew = clock.now()
    while True:
        if await is_disconnected():
            return
        entries = await source.read(cursor, block_ms)
        for event_id, fields in entries:
            cursor = event_id
            frame = live_frame(event_id, fields)
            if frame is not None:
                yield frame
                last_sent = clock.now()
        now = clock.now()
        if not entries and now - last_sent >= keepalive:
            yield KEEPALIVE_FRAME
            last_sent = now
        if now - last_renew >= renew_every:
            await source.renew()
            last_renew = now


class StoreLiveSource:
    def __init__(self, store: StateStore, stream: str, *, client: Any, fingerprint: str, member: str | None,
                 ttl: float) -> None:
        self._store = store
        self._stream = stream
        self._client = client
        self._fingerprint = fingerprint
        self._member = member
        self._ttl = ttl

    async def read(self, after: str, block_ms: int) -> list[tuple[str, dict[str, str]]]:
        async with asyncio.timeout(block_ms / 1000 + _READ_SLACK):
            return await self._store.read_stream(
                self._stream, after, block_ms=block_ms, count=READ_COUNT, client=self._client
            )

    async def renew(self) -> None:
        if self._member is not None:
            async with asyncio.timeout(_READ_SLACK):
                await self._store.renew_stream(self._fingerprint, self._member, self._ttl)


# --------------------------------------------------------------------------- the route


def register_live_route(
    router: APIRouter,
    *,
    store: StateStore,
    bounded: Bounded,
    metrics: Callable[[], GatewayMetrics],
    clock: Clock,
    config: EventsConfig,
    gate: StreamGate,
    events_client: Any = None,
) -> None:
    """Add ``GET /events`` to the ``/v1/admin`` router; ``gate`` is the replica gate of the per-Request stream."""
    ttl = slot_ttl(config.keepalive)

    async def start(stream: str, backlog: int, last_event_id: str | None) -> tuple[list[Any], str]:
        """Backlog to send first and the cursor to follow from."""
        wanted = parse_stream_id(last_event_id) if last_event_id else None
        if wanted is not None:
            first = await bounded(store.first_stream_id(stream))
            oldest = parse_stream_id(first) if first else None
            if oldest is None or wanted >= oldest:
                return [], last_event_id or "0-0"
        recent = await bounded(store.recent_stream(stream, backlog)) if backlog else []
        if recent:
            return recent, recent[-1][0]
        newest = await bounded(store.last_stream_id(stream))
        return [], newest or "0-0"

    @router.get("/events")
    async def live_events(
        request: Request,
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    ) -> Any:
        principal: Principal = request.state.principal
        settings: ClientSettings = request.state.client_settings
        try:
            stream, backlog = parse_live_query(request.query_params, principal)
        except InvalidQuery as exc:
            return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST, content=exc.body())
        backlog_entries, cursor = await start(stream, backlog, last_event_id)

        if not gate.try_acquire():
            metrics().client_rejected("too_many_streams")
            return JSONResponse(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, content=dict(TOO_MANY_STREAMS))
        member = uuid.uuid4().hex if settings.max_streams > 0 else None
        if member is not None:
            try:
                granted = await bounded(store.acquire_stream(settings.fingerprint, member, settings.max_streams, ttl))
            except BaseException:
                gate.release()
                raise
            if not granted:
                gate.release()
                metrics().client_rejected("too_many_streams")
                return JSONResponse(status_code=status.HTTP_429_TOO_MANY_REQUESTS, content=dict(TOO_MANY_STREAMS))

        released = False

        async def release() -> None:
            nonlocal released
            if released:
                return
            released = True
            gate.release()
            if member is None:
                return
            with anyio.CancelScope(shield=True):
                try:
                    async with asyncio.timeout(_RELEASE_TIMEOUT):
                        await store.release_stream(settings.fingerprint, member)
                except Exception as exc:  # the slot then expires on its own
                    log.warning("live feed slot not released", error=type(exc).__name__)

        source = StoreLiveSource(store, stream, client=events_client or store.client,
                                 fingerprint=settings.fingerprint, member=member, ttl=ttl)

        async def frames() -> AsyncIterator[str]:
            try:
                async for frame in live_frames(
                    backlog=backlog_entries, cursor=cursor, source=source, clock=clock,
                    keepalive=config.keepalive, renew_every=ttl / 3, is_disconnected=request.is_disconnected,
                ):
                    yield frame
            except Exception as exc:
                log.warning("live feed ended by a store error", error=type(exc).__name__)
            finally:
                await release()

        return StreamingResponse(
            frames(),
            media_type=MEDIA_TYPE,
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            background=BackgroundTask(release),
        )


__all__ = ["DEFAULT_BACKLOG", "MAX_BACKLOG", "InvalidQuery", "live_frame", "live_frames", "parse_live_query",
           "register_live_route"]
