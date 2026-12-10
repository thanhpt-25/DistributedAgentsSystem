"""Console v2 Phase D1: the Audit_Stream and ``GET /v1/admin/audit`` (das-config-store Req 1, 2)."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

import httpx
import pytest

from das.config.schema import GatewayConfig
from das.gateway import audit_log
from das.gateway.audit import should_store, store_entry
from das.gateway.audit_log import AuditQuery, InvalidQuery, audit_item, matches, parse_audit_query, scan
from das.registry import AgentRegistry
from das.gateway.app import create_app
from das.state import StateStore, keys
from das.tenancy.scopes import Principal, Scope
from tests.unit.test_gateway_fleet import A_ADMIN, A_READ, DEFAULT, OP, TENANTS, fp, h

OPERATOR = Principal(tenant="default", scopes=frozenset(Scope), fingerprint="op", operator=True)
TEAM_ADMIN = Principal(tenant="team-a", scopes=frozenset({Scope.ADMIN}), fingerprint="ta", operator=False)


def entry(**over: Any) -> dict[str, Any]:
    base = {
        "at": "2026-12-10T12:00:00.000Z", "action": "POST /v1/admin/dlq/{dead_letter_id}/replay", "target": "dl-1",
        "http_status": 202, "error_code": None, "key_fingerprint": "abc", "tenant": "team-a", "operator": False,
    }
    return base | over


async def build(store: StateStore, redis: Any, retention: int = 90) -> httpx.AsyncClient:
    app = create_app(
        store, AgentRegistry(redis), None, [DEFAULT, A_ADMIN, A_READ], 1000,
        admin_api_keys=[OP], tenants=TENANTS, audit_retention_days=retention,
    )
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


async def entries(store: StateStore, key: str) -> list[dict[str, str]]:
    return [f for _, f in await store.client.xrange(key)]


# --------------------------------------------------------------------------- write path (Req 1)


def test_only_changes_and_refused_calls_are_stored():
    assert should_store("POST", 202) and should_store("delete", 404)
    assert should_store("GET", 401) and should_store("GET", 403)
    assert not should_store("GET", 200) and not should_store("HEAD", 404) and not should_store("GET", 429)


async def test_append_audit_writes_the_global_stream_and_the_tenant_twin(state_store):
    sid = await state_store.append_audit(entry(), retention_days=90)
    glob = await entries(state_store, keys.audit())
    twin = await entries(state_store, keys.tenant_audit("team-a"))
    assert glob == twin and len(glob) == 1
    assert glob[0]["operator"] == "0" and glob[0]["http_status"] == "202"
    assert "error_code" not in glob[0]  # null fields are left out
    assert (await state_store.client.xrange(keys.audit()))[0][0] == sid


async def test_an_entry_without_a_tenant_goes_only_to_the_global_stream(state_store):
    await state_store.append_audit(entry(tenant=None, key_fingerprint=None, http_status=401), retention_days=90)
    assert len(await entries(state_store, keys.audit())) == 1
    assert [k async for k in state_store.client.scan_iter("das:tenant:*")] == []


async def test_append_audit_drops_entries_older_than_the_retention(state_store):
    await state_store.client.xadd(keys.audit(), {"at": "old", "action": "x", "http_status": "200"}, id="1000-0")
    await state_store.append_audit(entry(tenant=None), retention_days=1)
    ids = [i for i, _ in await state_store.client.xrange(keys.audit())]
    assert "1000-0" not in ids and len(ids) == 1


async def test_a_failing_or_slow_sink_never_raises():
    async def broken(_: Mapping[str, Any]) -> None:
        raise ConnectionError("down")

    async def slow(_: Mapping[str, Any]) -> None:
        await asyncio.sleep(5)

    await store_entry(broken, entry())
    await store_entry(slow, entry(), timeout=0.01)


async def test_admin_changes_and_refusals_are_stored_by_the_gateway(state_store, fake_redis):
    async with await build(state_store, fake_redis) as client:
        assert (await client.post("/v1/admin/dlq/dl-x/discard", headers=h(A_ADMIN))).status_code == 404
        assert (await client.get("/v1/admin/dlq", headers=h(A_READ))).status_code == 403
        assert (await client.get("/v1/admin/dlq", headers=h("wrong-key-000000001"))).status_code == 401
        assert (await client.get("/v1/admin/dlq", headers=h(OP))).status_code == 200  # a read: log only
    stored = await entries(state_store, keys.audit())
    assert [(e["action"], e["http_status"]) for e in stored] == [
        ("POST /v1/admin/dlq/{dead_letter_id}/discard", "404"),
        ("GET /v1/admin/dlq", "403"),
        ("GET /v1/admin/dlq", "401"),
    ]
    assert stored[0]["key_fingerprint"] == fp(A_ADMIN) and stored[0]["target"] == "dl-x"
    assert "key_fingerprint" not in stored[2] and "tenant" not in stored[2]
    assert all(A_ADMIN not in v and A_READ not in v for e in stored for v in e.values())
    assert len(await entries(state_store, keys.tenant_audit("team-a"))) == 2


async def test_the_response_is_unchanged_when_the_audit_store_fails(state_store, fake_redis, monkeypatch):
    async def down(*_: Any, **__: Any) -> str:
        raise ConnectionError("redis down")

    monkeypatch.setattr(state_store, "append_audit", down)
    async with await build(state_store, fake_redis) as client:
        assert (await client.post("/v1/admin/dlq/dl-x/discard", headers=h(OP))).status_code == 404


def test_retention_is_configurable_within_bounds():
    assert GatewayConfig().audit_retention_days == 90
    with pytest.raises(ValueError):
        GatewayConfig(audit_retention_days=0)


# --------------------------------------------------------------------------- query (Req 2)


def test_an_operator_reads_everything_or_one_tenant():
    assert parse_audit_query({}, OPERATOR).stream == keys.audit()
    assert parse_audit_query({"tenant": "team-a"}, OPERATOR).stream == keys.tenant_audit("team-a")


def test_a_tenant_admin_reads_only_their_own_tenant():
    assert parse_audit_query({}, TEAM_ADMIN).stream == keys.tenant_audit("team-a")
    with pytest.raises(InvalidQuery) as err:
        parse_audit_query({"tenant": "team-a"}, TEAM_ADMIN)
    assert err.value.parameter == "tenant"


@pytest.mark.parametrize(("name", "value"), [
    ("limit", "0"), ("limit", "201"), ("limit", "x"), ("status", "6xx"), ("status", "20"), ("status", "abc"),
    ("since", "yesterday"), ("until", "2026-12-10T00:00:00"), ("cursor", "abc"), ("action", ""),
    ("action", "x" * 129), ("target", "t" * 257), ("fingerprint", "bad fp"), ("tenant", "Bad Tenant"),
])
def test_invalid_parameters_are_named(name, value):
    with pytest.raises(InvalidQuery) as err:
        parse_audit_query({name: value}, OPERATOR)
    assert err.value.parameter == name


def test_bounds_come_from_since_until_and_cursor():
    q = parse_audit_query({"since": "1970-01-01T00:00:01Z", "until": "1970-01-01T00:00:02Z"}, OPERATOR)
    assert (q.lower, q.upper) == ("1000-0", "(2000-0")
    q = parse_audit_query({"until": "1970-01-01T00:00:02Z", "cursor": "1500-3"}, OPERATOR)
    assert q.upper == "(1500-3"
    assert parse_audit_query({"limit": "200"}, OPERATOR).limit == 200


def test_items_and_filters():
    item = audit_item("5-0", {"at": "t", "action": "POST /v1/admin/keys", "http_status": "403", "operator": "1",
                              "key_fingerprint": "fp1", "target": "k1"})
    assert item is not None and item["operator"] is True and item["error_code"] is None
    assert audit_item("5-0", {"at": "t", "action": "x", "http_status": "oops"}) is None
    assert audit_item("5-0", {"action": "x", "http_status": "200"}) is None
    q = AuditQuery(stream="s")
    assert matches(q, item)
    assert matches(AuditQuery(stream="s", status="4xx", action="keys", fingerprint="fp1", target="k1"), item)
    assert not matches(AuditQuery(stream="s", status="2xx"), item)
    assert not matches(AuditQuery(stream="s", status="404"), item)
    assert not matches(AuditQuery(stream="s", action="dlq"), item)
    assert not matches(AuditQuery(stream="s", fingerprint="other"), item)
    assert not matches(AuditQuery(stream="s", target="k2"), item)


async def _direct(awaitable: Any) -> Any:
    return await awaitable


async def fill(store: StateStore, n: int, **over: Any) -> None:
    for i in range(n):
        await store.append_audit(entry(target=f"dl-{i}", **over), retention_days=90)


async def test_scan_pages_newest_first_with_a_cursor(state_store):
    await fill(state_store, 5)
    first = await scan(state_store, AuditQuery(stream=keys.audit(), limit=2), _direct)
    assert [i["target"] for i in first["items"]] == ["dl-4", "dl-3"]
    second = await scan(state_store, parse_audit_query({"limit": "2", "cursor": first["next_cursor"]}, OPERATOR),
                        _direct)
    assert [i["target"] for i in second["items"]] == ["dl-2", "dl-1"]
    last = await scan(state_store, parse_audit_query({"limit": "2", "cursor": second["next_cursor"]}, OPERATOR),
                      _direct)
    assert [i["target"] for i in last["items"]] == ["dl-0"] and last["next_cursor"] is None


async def test_scan_stops_at_its_budget_with_a_cursor(state_store, monkeypatch):
    monkeypatch.setattr(audit_log, "SCAN_BUDGET", 4)
    monkeypatch.setattr(audit_log, "BATCH", 3)
    await fill(state_store, 6)
    page = await scan(state_store, AuditQuery(stream=keys.audit(), target="dl-0"), _direct)
    assert page["items"] == [] and page["next_cursor"] is not None
    rest = await scan(state_store, AuditQuery(stream=keys.audit(), target="dl-0", upper=f"({page['next_cursor']}"),
                      _direct)
    assert [i["target"] for i in rest["items"]] == ["dl-0"] and rest["next_cursor"] is None


async def test_the_route_scopes_reads_by_tenant(state_store, fake_redis):
    await fill(state_store, 2)
    await fill(state_store, 1, tenant="default")
    async with await build(state_store, fake_redis) as client:
        everything = (await client.get("/v1/admin/audit", headers=h(OP))).json()
        team = (await client.get("/v1/admin/audit", headers=h(A_ADMIN))).json()
        bad = await client.get("/v1/admin/audit?tenant=default", headers=h(A_ADMIN))
        refused = await client.get("/v1/admin/audit", headers=h(A_READ))
        filtered = (await client.get("/v1/admin/audit?status=2xx&target=dl-1", headers=h(OP))).json()
    assert len(everything["items"]) == 3 and everything["next_cursor"] is None
    assert {i["tenant"] for i in team["items"]} == {"team-a"} and len(team["items"]) == 2
    assert bad.status_code == 400 and bad.json() == {"error": "invalid_query", "parameter": "tenant"}
    assert refused.status_code == 403
    assert [i["target"] for i in filtered["items"]] == ["dl-1"]
