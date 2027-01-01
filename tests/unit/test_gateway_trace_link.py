"""The trace of a Request in its view (Console v2 Phase C, das-trace-debug task 1; Req 1, 8.1).

``trace_id`` and ``trace_sampled`` come from the Trace_Context stored since Phase 2; ``trace_url`` is built from
``gateway.trace_url`` for an Operator and a sampled trace only."""

from __future__ import annotations

from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from das.config.schema import GatewayConfig
from das.config.storable import STORABLE
from das.gateway.app import create_app, trace_view
from das.observability.trace_context import TraceContext
from das.registry import AgentRegistry
from das.state import StateStore
from tests.unit.test_gateway_fleet import A_READ, DEFAULT, OP, TENANTS, h

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
SAMPLED = TraceContext.parse(f"00-{TRACE_ID}-00f067aa0ba902b7-01")
UNSAMPLED = TraceContext.parse(f"00-{TRACE_ID}-00f067aa0ba902b7-00")
TEMPLATE = "http://localhost:16686/trace/{trace_id}"
LINK = f"http://localhost:16686/trace/{TRACE_ID}"


def test_no_trace_context_gives_empty_fields() -> None:
    assert trace_view(None, TEMPLATE) == {"trace_id": None, "trace_sampled": False, "trace_url": None}


def test_a_sampled_trace_gets_the_link_only_with_a_template() -> None:
    assert trace_view(SAMPLED, TEMPLATE) == {"trace_id": TRACE_ID, "trace_sampled": True, "trace_url": LINK}
    assert trace_view(SAMPLED, None) == {"trace_id": TRACE_ID, "trace_sampled": True, "trace_url": None}


def test_an_unsampled_trace_gets_no_link() -> None:
    """An unsampled trace exists in no trace backend (Req 1.2, 1.3)."""
    assert trace_view(UNSAMPLED, TEMPLATE) == {"trace_id": TRACE_ID, "trace_sampled": False, "trace_url": None}


@pytest.mark.parametrize("url", [TEMPLATE, "https://jaeger.example.com/trace/{trace_id}?uiEmbed=v0"])
def test_trace_url_accepts_an_http_template(url: str) -> None:
    assert GatewayConfig(trace_url=url).trace_url == url


@pytest.mark.parametrize("url", [
    "http://localhost:16686/trace/",  # no placeholder
    "http://localhost:16686/{trace_id}/{trace_id}",  # twice
    "ftp://localhost/{trace_id}",  # another scheme
    "localhost:16686/trace/{trace_id}",  # no scheme
])
def test_trace_url_refuses_anything_else(url: str) -> None:
    """Req 1.4: refused at startup; the Config_Store validates with the same schema."""
    with pytest.raises(ValidationError):
        GatewayConfig(trace_url=url)


def test_trace_url_is_a_restart_field_of_the_config_store() -> None:
    assert STORABLE["gateway.trace_url"] == "restart"


def client_for(store: StateStore, redis: Any, trace_url: str | None = TEMPLATE) -> httpx.AsyncClient:
    app = create_app(store, AgentRegistry(redis), None, [DEFAULT, A_READ], 1000, admin_api_keys=[OP],
                     tenants=TENANTS, trace_url=trace_url)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


async def test_an_operator_gets_the_link_and_a_tenant_key_only_the_id(state_store: StateStore, fake_redis) -> None:
    """Req 1.1, 1.3, 8.1: a trace backend is not split by tenant, so only an Operator gets the link."""
    rid = await state_store.create_request("hello", trace_context=SAMPLED)
    async with client_for(state_store, fake_redis) as c:
        operator = (await c.get(f"/v1/requests/{rid}", headers=h(OP))).json()
        tenant = (await c.get(f"/v1/requests/{rid}", headers=h(DEFAULT))).json()
    assert (operator["trace_id"], operator["trace_sampled"], operator["trace_url"]) == (TRACE_ID, True, LINK)
    assert (tenant["trace_id"], tenant["trace_sampled"], tenant["trace_url"]) == (TRACE_ID, True, None)


async def test_no_template_means_no_link_even_for_an_operator(state_store: StateStore, fake_redis) -> None:
    rid = await state_store.create_request("hello", trace_context=SAMPLED)
    async with client_for(state_store, fake_redis, trace_url=None) as c:
        body = (await c.get(f"/v1/requests/{rid}", headers=h(OP))).json()
    assert (body["trace_id"], body["trace_url"]) == (TRACE_ID, None)


async def test_a_request_without_a_trace_context(state_store: StateStore, fake_redis) -> None:
    """Req 1.6: a Request written with tracing off reads as no trace."""
    rid = await state_store.create_request("hello")
    async with client_for(state_store, fake_redis) as c:
        body = (await c.get(f"/v1/requests/{rid}", headers=h(OP))).json()
    assert (body["trace_id"], body["trace_sampled"], body["trace_url"]) == (None, False, None)

