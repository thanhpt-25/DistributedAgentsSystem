"""Gateway_API FastAPI application (Requirements 1, 11.4, 11.8, 13.9).

``create_app`` wires the endpoints to injected dependencies so tests and the CLI
can supply a State_Store, Agent_Registry, and control Transport:

- ``POST /v1/requests``            202 ``{request_id}`` | 400 | 401 | 503
- ``GET /v1/requests``             200 page | 400 ``invalid_query`` | 401 | 503 (Req 15)
- ``GET /v1/requests/{id}``        200 snapshot | 401 | 404 | 503
- ``POST /v1/requests/{id}/cancel`` 202 ``{status: "Cancelled"}`` | 401 | 404 | 409 | 503
- ``GET /v1/agents``               200 agent list | 401 | 503
- ``GET /healthz``                 200 / 503 health report

API_Key authentication is a router-level dependency, so it is evaluated before
any handler code touches the State_Store (1.3, 11.8). Every State_Store call is
bounded by :data:`STORE_TIMEOUT` and any failure maps to 503
``service_unavailable`` without a ``request_id`` (1.9). Error bodies are always
flat ``{"error": ...}`` objects.

Phase 2: submit opens the ``gateway.submit`` Span and persists its Trace_Context
with the Request (Req 6.1); ``das_requests_submitted_total`` and the Cancelled
finish metrics only change after a successful write (Req 2.1, 2.3, 2.13); the
Request snapshot gains ``token_usage``, ``estimated_cost`` and ``replay_history``
(Req 9.8, 10.3, 13.2); agents gain ``in_flight`` and ``drained`` (Req 17.7); and
:class:`~das.gateway.http_metrics.HttpMetricsMiddleware` wraps this app (Req 2.10).
"""

from __future__ import annotations

import asyncio
import contextlib
import heapq
from decimal import Decimal
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any, Final, TypeVar

from fastapi import APIRouter, BackgroundTasks, Depends, FastAPI, Header, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, SecretStr
from redis.asyncio import Redis
from starlette.exceptions import HTTPException as StarletteHTTPException

from das.client.budget import BudgetError, budget_status, budget_view, resolve_budget
from das.client.settings import ClientSettings
from das.config.live import Live, live
from das.clock import Clock, SystemClock
from das.codec import new_message
from das.config.schema import ClientLimitsConfig, EventsConfig, TenantConfig, WebhookConfig
from das.gateway.admin import (
    create_admin_router,
    install_admin,
    register_agent_routes,
    register_dlq_routes,
)
from das.gateway.auth import api_key_auth
from das.gateway.authz import authorize_route
from das.gateway.usage import register_admin_usage_route, register_usage_route
from das.tenancy.scopes import DEFAULT_TENANT, Principal, can_see
from das.gateway.cursor_key import CursorKeyProvider
from das.gateway.events import register_events_route
from das.gateway.fleet import Prometheus, register_agent_detail_route, register_fleet_admin_routes
from das.gateway.fleet_control import register_fleet_control_routes
from das.gateway.evalruns import register_eval_run_routes
from das.gateway.fleet_pools import register_fleet_pool_routes
from das.gateway.audit_log import register_audit_route
from das.gateway.config_routes import register_config_routes
from das.gateway.keyring import Keyring
from das.gateway.tenant_routes import register_tenant_routes
from das.tenancy.directory import StaticKeyDirectory
from das.gateway.live import register_live_route
from das.gateway.http_metrics import HttpMetricsMiddleware, route_templates
from das.gateway.limits import rate_limit
from das.gateway.listing import register_list_route
from das.gateway.openapi import (
    CANCEL_RESPONSES,
    QUERY_RESPONSES,
    SUBMIT_RESPONSES,
    V1_RESPONSES,
    published_schema,
)
from das.gateway.submit import (
    InvalidRequest,
    PriorityAboveLimit,
    above_limit_body,
    client_spec,
    parse_budget,
    parse_idempotency_key,
    parse_priority,
    parse_review,
)
from das.gateway.validation import validate_prompt
from das.gateway.webhooks import webhook_senders
from das.manager.brief import job_requirements
from das.models import ControlPayload, RequestStatus
from das.models.agent import AgentRecord
from das.models.debug import BriefRecord, JobDebugRecord
from das.models.review import ReviewRecord
from das.observability import bind_request, get_logger
from das.observability.metrics import GatewayMetrics, MetricsRecorder, NoopRecorder
from das.observability.trace_context import TraceContext
from das.observability.tracing import NoopTracer, Tracer
from das.ops.cost import PriceTable, call_cost, estimate_cost, format_amount
from das.ops.usage import summarize_usage
from das.registry import AgentRegistry
from das.state.redisclient import client_from_url
from das.state.store import IndexNotReady, StateStore, StoredRequest, StoreStatus
from das.transport.base import Transport

log = get_logger(__name__)

#: Redis socket and connect timeout in seconds (design: Gateway_API).
REDIS_SOCKET_TIMEOUT: Final = 2.0
#: Overall bound on one State_Store / Agent_Registry operation, keeping 503 under 5 s (1.9).
STORE_TIMEOUT: Final = 4.5
#: Bound on the best-effort ``cancel_request`` control command to the lease owner.
CANCEL_NOTIFY_TIMEOUT: Final = 2.0

SERVICE_UNAVAILABLE: Final = {"error": "service_unavailable"}
NOT_FOUND: Final = {"error": "not_found"}
REQUEST_TERMINAL: Final = {"error": "request_terminal"}
INVALID_BODY: Final = {"error": "invalid_body"}

#: Returns a health report; ``report["overall"] == "healthy"`` means HTTP 200.
HealthCheck = Callable[[], Awaitable[Mapping[str, Any]]]
#: Builds the Gateway's metrics recorder from the registered route templates (Req 5.2).
MetricsFactory = Callable[[Sequence[str]], MetricsRecorder]

T = TypeVar("T")


def build_redis_client(url: str, **kwargs: Any) -> Redis:
    """Redis client for the Gateway with the 2 s socket and connect timeouts (1.9)."""
    kwargs.setdefault("socket_timeout", REDIS_SOCKET_TIMEOUT)
    kwargs.setdefault("socket_connect_timeout", REDIS_SOCKET_TIMEOUT)
    kwargs.setdefault("decode_responses", True)
    return client_from_url(url, **kwargs)


class StoreUnavailable(Exception):
    """A State_Store or Agent_Registry call failed or timed out."""


class SubmitBody(BaseModel):
    prompt: str
    #: Raw ``budget`` value: parsed by ``parse_budget`` so a bad field is a 400 naming it (Phase 4 Req 5.1).
    budget: Any = None
    #: Raw ``priority`` value, ``normal`` or ``high``: parsed by ``parse_priority`` so a bad one is a 400 naming it
    #: (Phase 5 Req 7.1).
    priority: Any = Field(
        default=None,
        description=(
            "`normal` or `high`. When absent, the tenant's `default_priority` applies. A value above the tenant's "
            "`max_priority` is refused. `high` Jobs are dispatched ahead of `normal` ones, as a weighting."
        ),
        json_schema_extra={"type": "string", "enum": ["normal", "high"]},
    )
    #: Raw ``review`` value: parsed by ``parse_review`` so a bad one is a 400 naming it (Phase 8 Req 9.7).
    review: Any = Field(
        default=None,
        description=(
            "`off`, `final` or `all`: which Job results a reviewer checks before they are accepted. When absent, "
            "the Manager's `review.policy` applies."
        ),
        json_schema_extra={"type": "string", "enum": ["off", "final", "all"]},
    )


async def _bounded(op: Awaitable[T], timeout: float = STORE_TIMEOUT) -> T:
    """Await a store operation within ``timeout`` seconds, normalizing failures."""
    try:
        async with asyncio.timeout(timeout):
            return await op
    except IndexNotReady:  # an answer the caller maps (503 index_not_ready), not a failure of the store
        raise
    except Exception as exc:  # redis errors, timeouts, StoreError, decode errors
        raise StoreUnavailable(type(exc).__name__) from exc


def format_heartbeat(ts: float) -> str:
    """UTC ISO 8601 timestamp with second precision, e.g. ``2025-01-01T00:00:00Z`` (11.4)."""
    return datetime.fromtimestamp(int(ts), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def agent_view(record: AgentRecord, *, hide_identity: bool = False) -> dict[str, Any]:
    """One agent as ``GET /v1/agents`` shows it. ``hide_identity`` drops ``agent_id`` and ``host`` (Phase 5 Req 2.6)."""
    view = {
        "agent_id": record.agent_id,
        "role": record.role,
        "host": record.host,
        "capabilities": sorted(record.capabilities),
        "status": record.status,
        "last_heartbeat": format_heartbeat(record.last_heartbeat),
        # Phase 2 (Req 17.7): Jobs executing (Worker) or Leases held (Manager) per
        # the latest heartbeat; ``drained`` iff Draining with nothing in flight.
        "in_flight": record.in_flight,
        "drained": record.status == "Draining" and record.in_flight == 0,
        # Console v2 Phase B (AG-1): the load bar's denominator; null for a role without one.
        "concurrency_limit": record.concurrency_limit,
    }
    if hide_identity:
        del view["agent_id"], view["host"]
    return view


def _transition_views(snap: StoredRequest) -> list[dict[str, Any]]:
    """Job entries (v1 shape) merged with request-level entries (``scope: "request"``).

    Both lists are already in append order; merging by ``at`` keeps each list's own
    order and places the request entries (Replay ``Failed -> Pending``) in time.
    """
    jobs = [(t.at, t.model_dump(mode="json")) for t in (snap.transitions or [])]
    reqs = [(t.at, t.model_dump(mode="json")) for t in (snap.request_transitions or [])]
    if not reqs:
        return [view for _, view in jobs]
    return [view for _, view in heapq.merge(jobs, reqs, key=lambda item: item[0])]


def review_views(
    reviews: Mapping[tuple[str, int], ReviewRecord], job_id: str, *, operator: bool
) -> list[dict[str, Any]]:
    """The Review_Records of one Job, oldest attempt first (das-trace-debug Req 2.4); the review ``model`` only for an
    Operator (Req 8.1)."""
    views = []
    for (jid, _), record in sorted(reviews.items(), key=lambda item: item[0][1]):
        if jid != job_id:
            continue
        view = record.model_dump(mode="json", exclude={"job_id"})
        view.setdefault("at", None)
        if not operator:
            view.pop("model", None)
        views.append(view)
    return views


#: Characters of the goal the Job detail shows (das-trace-debug Req 4.2).
BRIEF_GOAL_LIMIT: Final = 2_000


def brief_view(snap: StoredRequest, job_id: str, record: BriefRecord | None) -> dict[str, Any] | None:
    """The brief of the Job's current attempt, rebuilt from the stored Request and its Brief_Record (das-trace-debug
    Req 4.2); ``None`` without a record: before the first dispatch, for a direct Job and for a dispatch written by a
    Manager of an earlier version (Req 4.4)."""
    if record is None:
        return None
    rec = snap.jobs[job_id]
    requirements = job_requirements(snap.plan, job_id) if snap.plan is not None else None
    return {
        "role": record.role,
        "now": record.now,
        "goal": snap.prompt[: min(record.goal_chars, BRIEF_GOAL_LIMIT)],
        "goal_chars": record.goal_chars,
        "goal_cut": record.goal_chars < len(snap.prompt),
        "request_text_sent": record.request_text_sent,
        "done_when": list(rec.job.done_when) if rec.job.done_when is not None else None,
        "requirements": list(requirements) if requirements else None,
        "review_feedback": rec.review_feedback if record.review_feedback else None,
        "retry_after_truncation": record.retry_after_truncation,
    }


def handoff_view(record: JobDebugRecord | None) -> dict[str, Any] | None:
    """The Worker's Handoff_Report of the Job's current attempt (das-trace-debug Req 5.4), ``None`` without one."""
    if record is None or record.handoff is None:
        return None
    view: dict[str, Any] = record.handoff.model_dump(mode="json")
    return view


#: Operations of the Manager's own calls for one attempt of a Job (das-trace-debug Req 6.4).
MANAGER_CALL_OPERATIONS: Final = ("review", "answer")


def llm_call_views(
    snap: StoredRequest,
    job_id: str,
    attempt: int,
    record: JobDebugRecord | None,
    price_table: PriceTable | None,
    *,
    operator: bool,
) -> tuple[list[dict[str, Any]], dict[str, Any], int]:
    """``llm_calls``, ``llm_totals`` and ``llm_calls_dropped`` of one attempt (das-trace-debug Req 6.4, 6.5): the
    Worker's LLM_Call_Summaries, then the Manager's calls from the stored Usage_Records (tokens only). Each call is
    priced with the Price_Table, ``cost`` ``null`` without a price; the model of a Manager call only for an Operator
    (Req 8.1). ``snap`` must be loaded with its usage."""
    calls: list[dict[str, Any]] = []
    costs: list[Decimal | None] = []
    provider = record.provider if record is not None else None
    for summary in (record.llm_calls or []) if record is not None else []:
        cost = call_cost(price_table, provider, summary.model, summary.input_tokens, summary.output_tokens)
        costs.append(cost)
        calls.append({**summary.model_dump(mode="json"), "cost": format_amount(cost) if cost is not None else None})
    for usage in snap.usage or []:
        if usage.operation not in MANAGER_CALL_OPERATIONS or (usage.job_id, usage.attempt) != (job_id, attempt):
            continue
        tokens = usage.usage
        cost = call_cost(price_table, usage.provider, usage.model, tokens.input_tokens, tokens.output_tokens)
        costs.append(cost)
        calls.append({
            "kind": usage.operation, "model": usage.model if operator else None, "fallback": None,
            "duration_ms": None, "input_tokens": tokens.input_tokens, "output_tokens": tokens.output_tokens,
            "retries": None, "outcome": None, "tool_calls": None,
            "cost": format_amount(cost) if cost is not None else None,
        })
    priced = [c for c in costs if c is not None]
    totals = {
        "calls": len(calls),
        "input_tokens": sum(c["input_tokens"] for c in calls),
        "output_tokens": sum(c["output_tokens"] for c in calls),
        "duration_ms": sum(c["duration_ms"] or 0 for c in calls),
        # The total only when every call has a price, so a partial sum never reads as the whole.
        "cost": format_amount(sum(priced, Decimal(0))) if calls and len(priced) == len(costs) else None,
    }
    return calls, totals, record.llm_calls_dropped if record is not None else 0


def _job_detail(
    snap: StoredRequest,
    job_id: str,
    reviews: Mapping[tuple[str, int], ReviewRecord] | None = None,
    *,
    operator: bool = False,
    briefs: Mapping[tuple[str, int], BriefRecord] | None = None,
    debug: Mapping[tuple[str, int], JobDebugRecord] | None = None,
    price_table: PriceTable | None = None,
) -> dict[str, Any]:
    """What one Job was asked and what its Worker answered, for ``?detail=true``.

    ``result`` is the Job_Result of the Job's current attempt, ``None`` until a Worker has answered. ``reviews``
    (Console v2 Phase C) are the reviewer's verdicts on its attempts; ``brief`` and ``handoff`` what its current
    attempt was told and handed."""
    rec = snap.jobs[job_id]
    res = snap.results.get((job_id, rec.attempt)) if rec.attempt >= 1 else None
    current = (job_id, rec.attempt)
    record = (debug or {}).get(current)
    calls, totals, dropped = llm_call_views(snap, job_id, rec.attempt, record, price_table, operator=operator)
    return {
        "instruction": rec.job.instruction,
        "capabilities": list(rec.job.capabilities),
        "depends_on": list(rec.job.depends_on),
        "attempt": rec.attempt,
        "worker_id": rec.worker_id,
        "reason": rec.reason,
        "result": res.model_dump(mode="json", exclude={"request_id", "job_id", "worker_id"}) if res else None,
        "reviews": review_views(reviews or {}, job_id, operator=operator),
        "brief": brief_view(snap, job_id, (briefs or {}).get(current)),  # das-trace-debug Req 4.2
        "handoff": handoff_view(record),  # das-trace-debug Req 5.4
        "llm_calls": calls,  # das-trace-debug Req 6.4, 6.5
        "llm_totals": totals,
        "llm_calls_dropped": dropped,
    }


#: Placeholder of ``gateway.trace_url`` (Console v2 Phase C, das-trace-debug Req 1.4).
TRACE_ID_PLACEHOLDER: Final = "{trace_id}"


def trace_view(ctx: TraceContext | None, trace_url: str | None) -> dict[str, Any]:
    """``trace_id``, ``trace_sampled`` and ``trace_url`` of a Request view (das-trace-debug Req 1.1 to 1.3).

    ``trace_url`` is the ``gateway.trace_url`` template the caller may use (``None`` for a caller that is not an
    Operator); a link is built only for a sampled trace, because an unsampled one exists in no trace backend."""
    if ctx is None:
        return {"trace_id": None, "trace_sampled": False, "trace_url": None}
    link = trace_url.replace(TRACE_ID_PLACEHOLDER, ctx.trace_id) if trace_url and ctx.sampled else None
    return {"trace_id": ctx.trace_id, "trace_sampled": ctx.sampled, "trace_url": link}


def request_view(
    snap: StoredRequest,
    price_table: PriceTable | None = None,
    *,
    detail: bool = False,
    trace_url: str | None = None,
    reviews: Mapping[tuple[str, int], ReviewRecord] | None = None,
    operator: bool = False,
    briefs: Mapping[tuple[str, int], BriefRecord] | None = None,
    debug: Mapping[tuple[str, int], JobDebugRecord] | None = None,
) -> dict[str, Any]:
    """Status body for ``GET /v1/requests/{id}`` (1.2, 13.9; Phase 2 Req 9.8, 10.3, 13.2).

    Every v1 field keeps its name, type and meaning (Req 9.13, 19.6); Phase 2 adds
    ``token_usage``, ``estimated_cost`` (null without a Price_Table, Req 10.7) and
    ``replay_history``. Phase 4 adds ``budget`` (Req 5.9) and ``webhook`` (Req 8.9), both ``null``
    when the Request has none. ``snap`` must be loaded with ``include_usage=True`` and
    ``include_client=True``.

    ``detail=True`` (``?detail=true``) adds the instruction, attempt, Worker and Job_Result to each ``jobs`` entry;
    the default body is unchanged because the status endpoint is polled and a result can be long.

    Console v2 Phase C adds ``trace_id``, ``trace_sampled`` and ``trace_url`` (das-trace-debug Req 1); ``trace_url``
    is the ``gateway.trace_url`` template when the caller may have the link, else ``None``.
    """
    body: dict[str, Any] = {
        "request_id": snap.request_id,
        "status": snap.status.value,
        "priority": snap.priority,  # Phase 5 Req 7.3: ``normal`` when none is stored
        "replans": snap.replans,  # Phase 6 Req 3.6: 0 for a Request never replanned
        **trace_view(snap.trace_context, trace_url),  # das-trace-debug Req 1.1 to 1.3
        "jobs": [
            {
                "job_id": jid,
                "state": rec.state.value,
                **(
                    _job_detail(snap, jid, reviews, operator=operator, briefs=briefs, debug=debug,
                                price_table=price_table)
                    if detail
                    else {}
                ),
            }
            for jid, rec in snap.jobs.items()
        ],
        "transitions": _transition_views(snap),
    }
    if snap.status is RequestStatus.COMPLETED and snap.final_result is not None:
        body["final_result"] = snap.final_result.model_dump(mode="json")
    if snap.error:
        body["error"] = snap.error
    records = snap.usage or []
    job_ids: Sequence[str] = snap.plan.job_ids() if snap.plan is not None else list(snap.jobs)
    body["token_usage"] = summarize_usage(records, job_ids).model_dump(mode="json")
    body["estimated_cost"] = (
        estimate_cost(records, price_table).model_dump(mode="json")
        if price_table is not None
        else None
    )
    body["replay_history"] = [e.model_dump(mode="json") for e in snap.replay_history]
    body["budget"] = (
        budget_view(snap.budget, budget_status(records, snap.budget, price_table))
        if snap.budget is not None
        else None
    )
    body["webhook"] = (
        {
            "state": snap.webhook.state,
            "attempts": snap.webhook.attempts,
            "last_status": snap.webhook.last_status,
        }
        if snap.webhook is not None
        else None
    )
    return body


def _duration_seconds(finished_at_ms: int | None, created_at_ms: int | None) -> float:
    """``max(0, Finished_At - created_at)`` in seconds, from script-returned values."""
    if finished_at_ms is None or created_at_ms is None:
        return 0.0
    return max(0, finished_at_ms - created_at_ms) / 1000.0


def _wants_detail(request: Request) -> bool:
    """``?detail=true`` on ``GET /v1/requests/{id}``."""
    return request.query_params.get("detail") == "true"


def _store_context(tracer: Tracer) -> TraceContext | None:
    """Trace_Context of the active ``gateway.submit`` Span, sampled or not (Req 6.1)."""
    current = tracer.current_context()
    if current is None:
        return None
    return TraceContext.parse(current.traceparent, current.tracestate)


def _error(code: int, body: Mapping[str, Any], headers: Mapping[str, str] | None = None) -> JSONResponse:
    return JSONResponse(status_code=code, content=dict(body), headers=dict(headers or {}))


def create_app(
    store: StateStore,
    registry: AgentRegistry,
    control_transport: Transport | None,
    api_keys: Iterable[SecretStr | str],
    max_prompt_length: int,
    health_check: HealthCheck | None = None,
    admin_api_keys: Iterable[SecretStr | str] = (),
    *,
    metrics_factory: MetricsFactory | None = None,
    tracer: Tracer | None = None,
    price_table: PriceTable | None = None,
    clock: Clock | None = None,
    cursor_secret: SecretStr | str | None = None,
    agent_id: str | None = None,
    client_limits: ClientLimitsConfig | Live[ClientLimitsConfig] | None = None,
    events: EventsConfig | None = None,
    events_client: Redis | None = None,
    webhook: WebhookConfig | None = None,
    webhook_secrets: Mapping[str, SecretStr] | None = None,
    tenants: Sequence[TenantConfig] = (),
    prometheus: Prometheus | None = None,
    audit_retention_days: int = 90,
    trace_url: str | None = None,
) -> FastAPI:
    """Build the Gateway_API with injected dependencies.

    ``metrics_factory`` receives the registered route templates (known only once
    every route is registered) and returns the recorder backing ``das_*`` Gateway
    metrics; it is exposed as ``app.state.metrics_recorder`` for the Ops server.
    Without a factory, metrics go to a :class:`NoopRecorder`. ``tracer`` defaults
    to :class:`NoopTracer` (no Span, no persisted Trace_Context, Req 6.13).
    ``price_table`` is ``None`` when the Gateway has no Price_Table (Req 10.7).
    ``cursor_secret`` (``gateway.cursor_secret``) keys the Page_Cursor HMAC; without
    it the key shared at ``das:gateway:cursor_key`` is used (design D10). The
    provider is exposed as ``app.state.cursor_keys``. ``agent_id`` is the Gateway's
    own agent ID: drain/undrain naming it is rejected with 409 (Req 17.11).
    ``client_limits`` (``client_limits`` config, Phase 4 Req 1) sets each key's rate limit; without
    it the defaults apply. Every ``/v1`` and admin call takes one token after key auth (Req 2.1, 2.5).
    ``events`` (``events`` config) sets the Event_Stream length stored with each new Request (Req 6.5)
    and the SSE limits (Req 7.5, 7.7). ``events_client`` is the dedicated Redis client for the SSE
    endpoint's blocking reads (its socket timeout must exceed the block time); without one the
    store's client is used. The replica's open-stream gate is ``app.state.event_gate``.
    ``webhook`` and ``webhook_secrets`` (``webhook`` config and ``webhook_secrets``, Phase 4 Req 8)
    configure the Webhook_Sender, whose ``webhook.workers`` tasks run for the app's lifespan, so the
    server must run ASGI lifespan events for deliveries to be sent; secrets are looked up by name at
    send time (Req 8.8). ``audit_retention_days`` (``gateway.audit_retention_days``) is how long a stored
    Audit_Entry is kept (Console v2 Phase D1, das-config-store Req 1). ``trace_url`` (``gateway.trace_url``) is the
    template of the Trace_Link an Operator gets in the Request view (Console v2 Phase C, das-trace-debug Req 1.3).
    """
    tracer = tracer or NoopTracer()

    def operator_trace_url(principal: Principal) -> str | None:
        """The ``gateway.trace_url`` template for an Operator, ``None`` for anyone else: a trace backend is not split
        by tenant (das-trace-debug Req 1.3, 8.1)."""
        return trace_url if principal.operator else None

    clock = clock or SystemClock()
    cursor_keys = CursorKeyProvider(lambda: store.client, cursor_secret)
    # Bound at the end of this function, once the route templates are known; the
    # handlers below only read it while serving requests.
    metrics: GatewayMetrics

    async def default_health() -> Mapping[str, Any]:
        try:
            async with asyncio.timeout(REDIS_SOCKET_TIMEOUT):
                await store.client.ping()
            redis_state = "connected"
        except Exception:
            redis_state = "disconnected"
        healthy = redis_state == "connected"
        return {"overall": "healthy" if healthy else "unhealthy", "redis": redis_state}

    check = health_check or default_health
    api_keys = tuple(api_keys)
    admin_api_keys = tuple(admin_api_keys)
    webhook_config = webhook if webhook is not None else WebhookConfig()
    senders_secrets = webhook_secrets if webhook_secrets is not None else {}

    # Console v2 Phase D3: configured keys first, then Managed_Keys in Redis, cached 5 s (das-config-store Req 8.3).
    keyring = Keyring(StaticKeyDirectory(api_keys, admin_api_keys, tenants), tenants, store, bounded=_bounded,
                      clock=clock)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        stop = asyncio.Event()
        watcher = asyncio.create_task(keyring.run(stop), name="das-keyring")
        try:
            async with webhook_senders(
                store=store,
                secrets=senders_secrets,
                config=webhook_config,
                clock=clock,
                metrics=lambda: metrics,
            ):
                yield
        finally:
            stop.set()
            watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await watcher

    app = FastAPI(
        title="das-gateway", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan
    )

    @app.exception_handler(StarletteHTTPException)
    async def _http_error(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        body = exc.detail if isinstance(exc.detail, Mapping) else {"error": str(exc.detail)}
        return _error(exc.status_code, body, exc.headers)

    @app.exception_handler(RequestValidationError)
    async def _invalid_body(_: Request, __: RequestValidationError) -> JSONResponse:
        return _error(status.HTTP_400_BAD_REQUEST, INVALID_BODY)

    @app.exception_handler(StoreUnavailable)
    async def _unavailable(_: Request, exc: StoreUnavailable) -> JSONResponse:
        log.warning("state store unavailable", reason=str(exc))
        return _error(status.HTTP_503_SERVICE_UNAVAILABLE, SERVICE_UNAVAILABLE)

    async def notify_owner(rid: str) -> None:
        """Best-effort ``cancel_request`` to the lease owner; failures are logged only."""
        if control_transport is None:
            return
        with bind_request(rid):
            try:
                async with asyncio.timeout(CANCEL_NOTIFY_TIMEOUT):
                    lease = await store.get_lease(rid)
                    if lease is None:
                        return
                    msg = new_message(
                        ControlPayload(command="cancel_request", request_id=rid),
                        correlation_id=rid,
                    )
                    await control_transport.publish(lease.owner, msg)
            except Exception as exc:
                log.warning("cancel_request notify failed", error=type(exc).__name__)

    # Console v2 Phase D2b: a Live client_limits is read on every call, so a hot change applies to the next one.
    limits_live = live(client_limits if client_limits is not None else ClientLimitsConfig())
    events_config = events if events is not None else EventsConfig()
    enforce_rate = rate_limit(store=store, bounded=_bounded, metrics=lambda: metrics)
    v1 = APIRouter(
        prefix="/v1",
        dependencies=[
            Depends(api_key_auth(api_keys, admin_api_keys, limits_live, tenants=tenants, keyring=keyring)),
            Depends(authorize_route(metrics=lambda: metrics)),  # after authentication, before the rate limit (Req 2.3)
            Depends(enforce_rate),
        ],
        responses=V1_RESPONSES,
    )

    @v1.post("/requests", status_code=status.HTTP_202_ACCEPTED, responses=SUBMIT_RESPONSES)
    async def submit(
        request: Request,
        body: SubmitBody,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> Any:
        settings: ClientSettings = request.state.client_settings
        with tracer.span("gateway.submit", attributes={"das.tenant": settings.tenant}) as span:
            problem = validate_prompt(body.prompt, max_prompt_length)
            if problem is not None:
                span.fail(problem.error)
                return _error(status.HTTP_400_BAD_REQUEST, problem.to_body())
            try:
                key = parse_idempotency_key(idempotency_key)
                client_budget = parse_budget(body.budget)
                effective_budget = resolve_budget(client_budget, settings.default_budget)
                priority = parse_priority(body.priority, settings)
                review = parse_review(body.review)
            except InvalidRequest as exc:
                span.fail("invalid_request")
                return _error(status.HTTP_400_BAD_REQUEST, exc.to_body())
            except PriorityAboveLimit as exc:
                metrics.client_rejected("priority_above_limit")
                span.fail("priority_above_limit")
                return _error(status.HTTP_400_BAD_REQUEST, exc.to_body())
            except BudgetError as exc:
                metrics.client_rejected("budget_above_limit")
                span.fail("budget_above_limit")
                return _error(status.HTTP_400_BAD_REQUEST, above_limit_body(exc))
            spec = client_spec(
                settings,
                prompt=body.prompt,
                effective_budget=effective_budget,
                client_budget=client_budget,
                idempotency_key=key,
                limits=limits_live.get(),
                events=events_config,
                priority=priority,
                review=review,
            )
            # Persisted in the same atomic write that creates the Request (Req 6.1); the same
            # script answers a replay or a quota rejection without writing (Req 4.2-4.5, 3.2).
            result = await _bounded(
                store.submit_request(body.prompt, spec, trace_context=_store_context(tracer))
            )
            if result.outcome == "quota_exceeded":
                metrics.client_rejected("quota_exceeded")
                span.fail("quota_exceeded")
                return _error(
                    status.HTTP_429_TOO_MANY_REQUESTS,
                    {"error": "quota_exceeded", "limit": result.limit},
                )
            if result.outcome == "tenant_quota_exceeded":
                # The per-key body above is unchanged from Phase 4; only this one names its scope (Phase 5 Req 3.7).
                metrics.client_rejected("tenant_quota_exceeded")  # its own reason (Phase 5 Req 8.2)
                span.fail("quota_exceeded")
                return _error(
                    status.HTTP_429_TOO_MANY_REQUESTS,
                    {"error": "quota_exceeded", "limit": result.limit, "limit_scope": "tenant"},
                )
            if result.outcome == "idempotency_conflict":
                metrics.client_rejected("idempotency_key_reused")
                span.fail("idempotency_key_reused")
                return _error(
                    status.HTTP_422_UNPROCESSABLE_CONTENT, {"error": "idempotency_key_reused"}
                )
            rid = result.request_id
            assert rid is not None  # created and replayed always carry the Request_ID
            span.set_attributes({"das.request_id": rid})
        if result.outcome == "replayed":
            metrics.idempotent_replay()  # not a new Request: no das_requests_submitted_total (Req 4.3)
            with bind_request(rid):
                log.info("request replayed")
            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={"request_id": rid},
                headers={"Idempotent-Replayed": "true"},
            )
        metrics.request_submitted(request.state.principal.tenant)  # only after the Request was created (Req 2.1)
        with bind_request(rid):
            log.info("request created")
        return {"request_id": rid}

    @v1.get("/requests/{request_id}", responses=QUERY_RESPONSES)
    async def get_request(request: Request, request_id: str) -> Any:
        # One MULTI/EXEC including every UsageRecord, the Webhook_Delivery and the budget: a
        # failed or partial read is a 503, never a summary of partial records (Req 9.12).
        snap = await _bounded(
            store.load_snapshot(
                request_id, include_transitions=True, include_usage=True, include_client=True
            )
        )
        # A Request of another tenant answers exactly like one that does not exist (Phase 5 Req 3.2).
        if snap is None or not can_see(request.state.principal, snap.tenant):
            return _error(status.HTTP_404_NOT_FOUND, NOT_FOUND)
        return request_view(
            snap,
            price_table,
            detail=_wants_detail(request),
            trace_url=operator_trace_url(request.state.principal),
            # das-trace-debug Req 2.4: the Review_Records, read after the snapshot; only the detail view shows them.
            reviews=await _bounded(store.load_reviews(request_id)) if _wants_detail(request) else None,
            operator=request.state.principal.operator,
            # das-trace-debug Req 4.2, 5.4: the Brief_Records and Job_Debug_Records, read the same way.
            briefs=await _bounded(store.load_briefs(request_id)) if _wants_detail(request) else None,
            debug=await _bounded(store.load_debug(request_id)) if _wants_detail(request) else None,
        )

    @v1.post(
        "/requests/{request_id}/cancel", status_code=status.HTTP_202_ACCEPTED, responses=CANCEL_RESPONSES
    )
    async def cancel(request: Request, request_id: str, background: BackgroundTasks) -> Any:
        # Compare tenants before writing: a Request of another tenant is a 404 and nothing is written (Phase 5
        # Req 3.2). A missing Request falls through to cancel_request, which answers 404 as before.
        owner = await _bounded(store.request_tenant(request_id))
        if owner is not None and not can_see(request.state.principal, owner):
            return _error(status.HTTP_404_NOT_FOUND, NOT_FOUND)
        # The Price_Table lets a budgeted Request's request.cancelled carry its Budget_Used (Req 5.9).
        result = await _bounded(store.cancel_request(request_id, prices=price_table))
        if result.status is StoreStatus.NOT_FOUND:
            return _error(status.HTTP_404_NOT_FOUND, NOT_FOUND)
        if result.status is StoreStatus.TERMINAL:
            body = dict(REQUEST_TERMINAL)
            if result.request_status is not None:
                body["status"] = result.request_status.value
            return _error(status.HTTP_409_CONFLICT, body)
        # Only a successful Cancelled write counts; TERMINAL above leaves it (Req 2.3, 2.13).
        metrics.request_finished(
            RequestStatus.CANCELLED,
            _duration_seconds(result.finished_at_ms, result.created_at_ms),
            owner or DEFAULT_TENANT,  # the pre-read above found the Request; the fallback is a creation race
        )
        background.add_task(notify_owner, request_id)
        return {"status": RequestStatus.CANCELLED.value}

    @v1.get("/agents")
    async def agents(request: Request) -> Any:
        snap = await _bounded(registry.snapshot())
        principal: Principal = request.state.principal
        # A tenant other than the default one learns what runs, not where: no agent id, no host (Phase 5 Req 2.6).
        hidden = not principal.operator and principal.tenant != DEFAULT_TENANT
        return [agent_view(a, hide_identity=hidden) for a in snap.agents]

    # GET /v1/agents/{agent_id} (Console v2 Phase B, AG-2): one agent with its capability cards.
    register_agent_detail_route(v1, registry=registry, bounded=_bounded, view=agent_view)

    # GET /v1/requests (Req 15): same API_Key / Admin_API_Key auth as the rest of /v1.
    register_list_route(v1, store=store, cursor_keys=cursor_keys, bounded=_bounded)

    # GET /v1/usage (Phase 5 Req 6.3): the caller's own tenant, behind the same auth, scope and rate limit.
    register_usage_route(v1, store=store, bounded=_bounded, price_table=price_table)

    # GET /v1/requests/{id}/events (Phase 4 Req 7): same auth and rate limit as the rest of /v1.
    event_gate = register_events_route(
        v1,
        store=store,
        bounded=_bounded,
        metrics=lambda: metrics,
        clock=clock,
        config=events_config,
        view=lambda snap, principal: request_view(snap, price_table, trace_url=operator_trace_url(principal)),
        events_client=events_client,
    )
    app.state.event_gate = event_gate

    @v1.get("/openapi.json", include_in_schema=False)
    async def openapi_document() -> Any:
        """The client API's OpenAPI schema, behind the same key check and rate limit (Phase 4 Req 11.4)."""
        if getattr(app.state, "published_schema", None) is None:
            app.state.published_schema = published_schema(app)  # every route is registered by now
        return JSONResponse(app.state.published_schema)

    app.include_router(v1)

    # Admin_API (Req 11): router-level Admin_API_Key auth plus Audit_Entry middleware.
    admin = create_admin_router(
        api_keys, admin_api_keys, client_limits=limits_live, rate_limit=enforce_rate, tenants=tenants,
        metrics=lambda: metrics, keyring=keyring,
    )
    register_dlq_routes(
        admin,
        store=store,
        cursor_keys=cursor_keys,
        metrics=lambda: metrics,
        bounded=_bounded,
    )
    register_agent_routes(
        admin,
        registry=registry,
        control_transport=control_transport,
        gateway_agent_id=agent_id,
        bounded=_bounded,
    )
    register_admin_usage_route(  # Phase 5 Req 6.4: Operators only, one tenant or all of them
        admin, store=store, bounded=_bounded, price_table=price_table, tenants=[t.id for t in tenants],
        runtime_tenants=lambda: store.tenant_ids(),  # Console v2 Phase D3: tenants created at run time too
    )
    # Console v2 Phase B: agent Jobs, capability catalog, named Prometheus queries (Operators), Live feed (admin).
    register_fleet_admin_routes(
        admin, store=store, registry=registry, bounded=_bounded, prometheus=prometheus or Prometheus(None)
    )
    register_fleet_control_routes(  # Console v2 Phase E1: concurrency, restart, paused Capabilities (Operators)
        admin, store=store, registry=registry, gateway_agent_id=agent_id, bounded=_bounded
    )
    register_fleet_pool_routes(admin, store=store, registry=registry, bounded=_bounded)  # Phase E2: worker pools
    register_eval_run_routes(admin, store=store, bounded=_bounded)  # Phase F2: eval runs (das-quality Req 3, 4)
    register_live_route(
        admin,
        store=store,
        bounded=_bounded,
        metrics=lambda: metrics,
        clock=clock,
        config=events_config,
        gate=event_gate,
        events_client=events_client,
    )
    register_audit_route(admin, store=store, bounded=_bounded)  # Console v2 Phase D1: the Audit log
    register_config_routes(admin, store=store, bounded=_bounded)  # Console v2 Phase D2: the Config_Store
    register_tenant_routes(  # Console v2 Phase D3: tenants and Managed_Keys
        admin, store=store, bounded=_bounded, keyring=keyring, api_keys=api_keys, admin_keys=admin_api_keys,
        clock=clock,
    )

    async def audit_sink(entry: Mapping[str, Any]) -> None:
        await store.append_audit(entry, retention_days=audit_retention_days)

    install_admin(app, admin, sink=audit_sink)

    @app.get("/healthz")
    async def healthz() -> JSONResponse:
        try:
            report = dict(await check())
        except Exception:
            report = {"overall": "unhealthy"}
        code = 200 if report.get("overall") == "healthy" else 503
        return JSONResponse(status_code=code, content=report)

    # HTTP metrics (Req 2.10): built after every route is registered so ``route`` is
    # bounded to the real templates plus ``_unmatched`` (Req 5.2). Added last, so it
    # is the outermost user middleware and times the whole call, audit included.
    templates = route_templates(app.routes)
    recorder = metrics_factory(templates) if metrics_factory is not None else NoopRecorder()
    metrics = GatewayMetrics(recorder)
    metrics.sse_streams(lambda: event_gate.open)
    app.state.metrics_recorder = recorder
    app.state.gateway_metrics = metrics
    app.state.route_templates = templates
    app.state.cursor_keys = cursor_keys
    app.add_middleware(HttpMetricsMiddleware, metrics=metrics, clock=clock)

    return app


__all__ = [
    "CANCEL_NOTIFY_TIMEOUT",
    "REDIS_SOCKET_TIMEOUT",
    "STORE_TIMEOUT",
    "HealthCheck",
    "MetricsFactory",
    "StoreUnavailable",
    "agent_view",
    "build_redis_client",
    "create_app",
    "format_heartbeat",
    "request_view",
]
