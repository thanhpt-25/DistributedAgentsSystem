"""Console v2 Phase D3: tenants and Managed_Keys in Redis (das-config-store Req 7, 8)."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

from das.clock import FakeClock
from das.gateway.app import create_app
from das.gateway.keyring import CACHE_TTL, Keyring
from das.gateway.tenant_routes import configured_keys
from das.registry import AgentRegistry
from das.state import StateStore, keys
from das.tenancy.directory import StaticKeyDirectory
from das.tenancy.managed import KEY_LENGTH, KeyRecord, is_managed_key, key_digest, may_issue, new_key, parse_scopes
from das.tenancy.scopes import Principal, Scope
from tests.unit.test_gateway_fleet import A_ADMIN, A_READ, DEFAULT, OP, TENANTS, fp, h


def app_for(store: StateStore, redis: Any, clock: FakeClock | None = None) -> Any:
    return create_app(store, AgentRegistry(redis), None, [DEFAULT, A_ADMIN, A_READ], 1000,
                      admin_api_keys=[OP], tenants=TENANTS, clock=clock or FakeClock())


def client(app: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


# --------------------------------------------------------------------------- pure (Req 8.2, 8.4)


def test_a_new_key_is_256_random_bits_prefixed_das():
    key = new_key(lambda n: b"\xff" * n)
    assert key.startswith("das_") and len(key) == KEY_LENGTH and is_managed_key(key)
    assert new_key() != new_key()
    assert not is_managed_key("das_short") and not is_managed_key(None) and not is_managed_key(DEFAULT)
    assert key_digest(key)[:8] == fp(key)


def test_may_issue_keeps_a_tenant_admin_in_its_tenant_and_scopes():
    admin = Principal("team-a", frozenset({Scope.ADMIN, Scope.READ}), False, "aaaaaaaa")
    reader = Principal("team-a", frozenset({Scope.READ}), False, "bbbbbbbb")
    operator = Principal("default", frozenset(Scope), True, "cccccccc")
    assert may_issue(admin, "team-a", {Scope.READ}) and may_issue(admin, "team-a", {Scope.ADMIN, Scope.READ})
    assert not may_issue(admin, "team-a", {Scope.SUBMIT}) and not may_issue(admin, "team-b", {Scope.READ})
    assert not may_issue(reader, "team-a", {Scope.READ})
    assert may_issue(operator, "anyone", set(Scope))


def test_parse_scopes_and_records():
    assert parse_scopes(["read", "submit"]) == {Scope.READ, Scope.SUBMIT}
    for bad in ([], ["read", "read"], ["operator"], "read", [1]):
        assert parse_scopes(bad) is None
    assert KeyRecord.from_hash({"fingerprint": "abcd1234", "tenant": "t"}) is None
    record = KeyRecord.from_hash({"fingerprint": "abcd1234", "tenant": "t", "scopes": "read",
                                  "created_at": "2026-01-01T00:00:00.000Z", "expires_at": "2026-02-01T00:00:00.000Z"})
    assert record is not None and record.scopes == {Scope.READ}
    from datetime import UTC, datetime
    assert record.usable(datetime(2026, 1, 15, tzinfo=UTC)) and not record.usable(datetime(2026, 3, 1, tzinfo=UTC))
    assert record.view(datetime(2026, 3, 1, tzinfo=UTC))["state"] == "expired"


def test_configured_keys_name_every_configured_key_by_fingerprint():
    found = configured_keys([DEFAULT, A_ADMIN], [OP], TENANTS)
    assert found[fp(DEFAULT)].tenant == "default" and found[fp(DEFAULT)].scopes == ("read", "submit")
    assert found[fp(A_ADMIN)].tenant == "team-a" and found[fp(A_READ)].scopes == ("read",)
    assert found[fp(OP)].operator and found[fp(OP)].tenant is None
    assert DEFAULT not in json.dumps([k.view() for k in found.values()])


# --------------------------------------------------------------------------- store (Req 8.1)


async def test_key_put_stores_a_digest_never_the_value_and_rotates_in_one_step(state_store):
    key = new_key()
    digest = key_digest(key)
    code, created, expires = await state_store.key_put(
        digest=digest, fingerprint=digest[:8], tenant="default", scopes=["read"], lifetime_ms=86_400_000,
        created_by="cccccccc", require_tenant=False)
    assert code == "OK" and created and expires and expires > created
    dump = json.dumps({str(k): str(await _dump(state_store, k)) for k in await state_store.client.keys("das:*")})
    assert key not in dump and digest in dump
    again = await state_store.key_put(digest=digest, fingerprint=digest[:8], tenant="default", scopes=["read"],
                                      lifetime_ms=0, created_by="c", require_tenant=False)
    assert again[0] == "FINGERPRINT_TAKEN"
    missing_tenant = await state_store.key_put(digest="0" * 64, fingerprint="00000000", tenant="nobody",
                                               scopes=["read"], lifetime_ms=0, created_by="c", require_tenant=True)
    assert missing_tenant[0] == "NO_TENANT"
    other = key_digest(new_key())
    rotated = await state_store.key_put(digest=other, fingerprint=other[:8], tenant="default", scopes=["read"],
                                        lifetime_ms=0, created_by="c", require_tenant=False, rotate_digest=digest)
    assert rotated[0] == "OK" and rotated[2] is None
    assert (await state_store.key_record(digest))["revoked_by"] == "c"
    third = key_digest(new_key())
    stale = await state_store.key_put(digest=third, fingerprint=third[:8], tenant="default", scopes=["read"],
                                      lifetime_ms=0, created_by="c", require_tenant=False, rotate_digest=digest)
    assert stale[0] == "KEY_REVOKED"
    assert await state_store.key_digest_of(other[:8]) == other
    assert len(await state_store.key_records("default")) == 2 and len(await state_store.key_records(None)) == 2


async def _dump(store: StateStore, key: Any) -> Any:
    kind = await store.client.type(key)
    kind = kind.decode() if isinstance(kind, bytes) else kind
    read = {"hash": store.client.hgetall, "set": store.client.smembers, "string": store.client.get}.get(kind)
    return await read(key) if read is not None else None


async def test_revoke_is_idempotent_and_publishes(state_store):
    pubsub = state_store.client.pubsub()
    await pubsub.subscribe(keys.KEYS_CHANGED)
    digest = key_digest(new_key())
    await state_store.key_put(digest=digest, fingerprint=digest[:8], tenant="default", scopes=["read"],
                              lifetime_ms=0, created_by="c", require_tenant=False)
    first = await state_store.key_revoke(digest, digest[:8], "dddddddd")
    second = await state_store.key_revoke(digest, digest[:8], "eeeeeeee")
    assert first and first == second and await state_store.key_revoke("1" * 64, "11111111", "d") is None
    seen = []
    for _ in range(8):
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1)
        if message is not None:
            seen.append(json.loads(message["data"])["action"])
    await pubsub.aclose()
    assert seen == ["create", "revoke"]


# --------------------------------------------------------------------------- routes (Req 7.2, 8.4, 8.5)


async def test_an_operator_creates_a_tenant_and_a_key_that_then_authenticates(state_store, fake_redis):
    async with client(app_for(state_store, fake_redis)) as c:
        made = await c.post("/v1/admin/tenants", headers=h(OP),
                            json={"id": "acme", "document": {"max_priority": "high", "max_active_requests": 3}})
        dup = await c.post("/v1/admin/tenants", headers=h(OP), json={"id": "team-a"})
        bad = await c.post("/v1/admin/tenants", headers=h(OP), json={"id": "acme2", "document": {"x": 1}})
        issued = await c.post("/v1/admin/keys", headers=h(OP), json={"tenant": "acme", "scopes": ["submit", "read"],
                                                                     "expires_in_days": 30})
        key = issued.json()["key"]
        usage = await c.get("/v1/usage", headers=h(key))
        listed = (await c.get("/v1/admin/keys?tenant=acme", headers=h(OP))).json()
        tenants = (await c.get("/v1/admin/tenants", headers=h(OP))).json()
        settings = await c.get("/v1/admin/tenants/acme/settings", headers=h(OP))
        nobody = await c.post("/v1/admin/keys", headers=h(OP), json={"tenant": "nobody", "scopes": ["read"]})
    assert made.status_code == 201 and made.json() == {"id": "acme", "source": "store", "version": 1}
    assert dup.status_code == 409 and bad.status_code == 422 and bad.json()["errors"][0]["field"] == "x"
    assert issued.status_code == 201 and issued.headers["cache-control"] == "no-store"
    assert issued.json()["fingerprint"] == fp(key) and issued.json()["expires_at"]
    assert usage.status_code == 200
    assert [i["fingerprint"] for i in listed["items"]] == [fp(key)] and "key" not in listed["items"][0]
    assert {"id": "acme", "source": "store"} in tenants["items"]
    assert settings.json()["document"] == {"max_active_requests": 3, "max_priority": "high"}
    assert settings.headers["etag"] == '"1"' and nobody.status_code == 404
    audit = [e for _, e in await state_store.client.xrange(keys.audit())]
    assert key not in str(audit) and len(audit) >= 2


async def test_a_run_time_tenants_settings_apply_to_its_keys(state_store, fake_redis):
    clock = FakeClock()
    async with client(app_for(state_store, fake_redis, clock)) as c:
        await c.post("/v1/admin/tenants", headers=h(OP), json={"id": "acme"})
        key = (await c.post("/v1/admin/keys", headers=h(OP), json={"tenant": "acme", "scopes": ["submit"]})).json()[
            "key"]
        high = await c.post("/v1/requests", headers=h(key), json={"prompt": "hi", "priority": "high"})
        put = await c.put("/v1/admin/tenants/acme/settings", headers=h(OP) | {"If-Match": '"0"'},
                          json={"document": {"max_priority": "high"}})
        stale = await c.put("/v1/admin/tenants/acme/settings", headers=h(OP) | {"If-Match": '"0"'},
                            json={"document": {}})
        configured = await c.put("/v1/admin/tenants/team-a/settings", headers=h(OP) | {"If-Match": '"0"'},
                                 json={"document": {}})
        allowed = await c.post("/v1/requests", headers=h(key), json={"prompt": "hi", "priority": "high"})
    assert high.status_code == 400 and high.json()["error"] == "priority_above_limit"
    assert put.json() == {"tenant": "acme", "version": 1} and stale.status_code == 409
    assert configured.status_code == 409 and configured.json() == {"error": "tenant_not_managed"}
    assert allowed.status_code == 202
    request_id = allowed.json()["request_id"]
    assert (await state_store.client.hget(keys.request(request_id), "tenant")) in ("acme", b"acme")


async def test_a_tenant_admin_issues_only_in_its_tenant_and_within_its_scopes(state_store, fake_redis):
    async with client(app_for(state_store, fake_redis)) as c:
        own = await c.post("/v1/admin/keys", headers=h(A_ADMIN), json={"scopes": ["read"]})
        other = await c.post("/v1/admin/keys", headers=h(A_ADMIN), json={"tenant": "default", "scopes": ["read"]})
        reader = await c.post("/v1/admin/keys", headers=h(A_READ), json={"scopes": ["read"]})
        made = await c.post("/v1/admin/keys", headers=h(OP), json={"tenant": "default", "scopes": ["read"]})
        foreign = await c.post(f"/v1/admin/keys/{made.json()['fingerprint']}/revoke", headers=h(A_ADMIN))
        listed = (await c.get("/v1/admin/keys", headers=h(A_ADMIN))).json()
        tenant_query = await c.get("/v1/admin/keys?tenant=default", headers=h(A_ADMIN))
        tenants = (await c.get("/v1/admin/tenants", headers=h(A_ADMIN))).json()
        settings = await c.get("/v1/admin/tenants/team-a/settings", headers=h(A_ADMIN))
        hidden = await c.get("/v1/admin/tenants/default/settings", headers=h(A_ADMIN))
        create = await c.post("/v1/admin/tenants", headers=h(A_ADMIN), json={"id": "x"})
    assert own.status_code == 201 and own.json()["tenant"] == "team-a" and own.json()["created_by"] == fp(A_ADMIN)
    assert other.status_code == 404 and reader.status_code == 403 and foreign.status_code == 404
    assert listed["tenant"] == "team-a"
    assert {i["fingerprint"] for i in listed["items"]} == {fp(A_ADMIN), fp(A_READ), own.json()["fingerprint"]}
    assert tenant_query.status_code == 400 and tenants == {"items": [{"id": "team-a", "source": "config"}]}
    assert settings.json()["source"] == "config" and hidden.status_code == 404 and create.status_code == 403


async def test_scopes_beyond_the_issuer_are_refused(state_store, fake_redis):
    async with client(app_for(state_store, fake_redis)) as c:
        reader_key = (await c.post("/v1/admin/keys", headers=h(A_ADMIN), json={"scopes": ["admin"]})).json()["key"]
        wider = await c.post("/v1/admin/keys", headers=h(reader_key), json={"scopes": ["submit"]})
        same = await c.post("/v1/admin/keys", headers=h(reader_key), json={"scopes": ["admin"]})
    assert wider.status_code == 403 and wider.json()["parameter"] == "scopes" and same.status_code == 201


async def test_revoke_and_rotate(state_store, fake_redis):
    async with client(app_for(state_store, fake_redis)) as c:
        issued = (await c.post("/v1/admin/keys", headers=h(A_ADMIN), json={"scopes": ["read", "admin"]})).json()
        key, fingerprint = issued["key"], issued["fingerprint"]
        rotated = await c.post(f"/v1/admin/keys/{fingerprint}/rotate", headers=h(key), json={"expires_in_days": 7})
        old = await c.get("/v1/usage", headers=h(key))
        new = rotated.json()["key"]
        again = await c.post(f"/v1/admin/keys/{fingerprint}/rotate", headers=h(new))
        revoked = await c.post(f"/v1/admin/keys/{rotated.json()['fingerprint']}/revoke", headers=h(new))
        self_revoked = await c.get("/v1/usage", headers=h(new))
        static = await c.post(f"/v1/admin/keys/{fp(A_READ)}/revoke", headers=h(OP))
        static_rotate = await c.post(f"/v1/admin/keys/{fp(OP)}/rotate", headers=h(OP))
        bad = await c.post("/v1/admin/keys/zz/revoke", headers=h(OP))
        listed = (await c.get("/v1/admin/keys?tenant=team-a", headers=h(OP))).json()
    assert rotated.status_code == 201 and rotated.json()["tenant"] == "team-a"
    assert rotated.json()["scopes"] == ["admin", "read"] and rotated.json()["expires_at"]
    assert old.status_code == 401
    assert again.status_code == 409 and again.json() == {"error": "key_revoked"}
    assert revoked.status_code == 200 and revoked.json()["state"] == "revoked"
    assert revoked.json()["revoked_by"] == rotated.json()["fingerprint"]
    assert self_revoked.status_code == 401
    assert static.status_code == 409 and static.json() == {"error": "key_not_managed"}
    assert static_rotate.status_code == 409 and bad.status_code == 404
    states = {i["fingerprint"]: i["state"] for i in listed["items"]}
    assert states[fingerprint] == "revoked" and states[fp(A_ADMIN)] == "active"


async def test_bad_key_requests(state_store, fake_redis):
    async with client(app_for(state_store, fake_redis)) as c:
        post = lambda body: c.post("/v1/admin/keys", headers=h(OP), json=body)  # noqa: E731
        answers = [await post(b) for b in (
            {"scopes": []}, {"scopes": ["read"], "tenant": "Bad!"}, {"scopes": ["read"], "expires_in_days": 0},
            {"scopes": ["read"], "expires_in_days": True}, {"tenant": "default"})]
    assert [a.json().get("parameter") for a in answers] == ["scopes", "tenant", "expires_in_days",
                                                            "expires_in_days", "scopes"]


# --------------------------------------------------------------------------- the cache (Req 8.3)


async def test_a_revoked_key_is_refused_by_another_gateway_within_the_cache_ttl(state_store, fake_redis):
    clock = FakeClock()
    first, second = app_for(state_store, fake_redis), app_for(state_store, fake_redis, clock)
    async with client(first) as a, client(second) as b:
        key = (await a.post("/v1/admin/keys", headers=h(OP), json={"scopes": ["read"]})).json()["key"]
        assert (await b.get("/v1/usage", headers=h(key))).status_code == 200
        await a.post(f"/v1/admin/keys/{fp(key)}/revoke", headers=h(OP))
        cached = await b.get("/v1/usage", headers=h(key))
        clock.advance(CACHE_TTL + 0.01)
        refused = await b.get("/v1/usage", headers=h(key))
    assert cached.status_code == 200 and refused.status_code == 401


async def test_a_change_message_drops_the_cache_at_once(state_store):
    clock = FakeClock()
    ring = Keyring(StaticKeyDirectory([], [], []), [], state_store, clock=clock)
    key = new_key()
    digest = key_digest(key)
    await state_store.key_put(digest=digest, fingerprint=digest[:8], tenant="default", scopes=["read"],
                              lifetime_ms=0, created_by="c", require_tenant=False)
    assert await ring.identify(key) is not None
    stop = asyncio.Event()
    task = asyncio.create_task(ring.run(stop))
    await asyncio.sleep(0.05)
    await state_store.key_revoke(digest, digest[:8], "d")
    for _ in range(50):
        if await ring.identify(key) is None:
            break
        await asyncio.sleep(0.02)
    stop.set()
    await asyncio.wait_for(task, 3)
    assert await ring.identify(key) is None


async def test_expiry_is_checked_on_every_call(state_store):
    clock = FakeClock(start=1_700_000_000.0)
    ring = Keyring(StaticKeyDirectory([], [], []), [], state_store, clock=clock, ttl=3600)
    key = new_key()
    digest = key_digest(key)
    await state_store.client.hset(keys.managed_key(digest), mapping={
        "fingerprint": digest[:8], "tenant": "default", "scopes": "read", "created_at": "2023-11-14T00:00:00.000Z",
        "expires_at": "2023-11-14T22:14:00.000Z"})  # 1_700_000_040
    assert await ring.identify(key) is not None
    clock.advance(60)
    assert await ring.identify(key) is None


@pytest.mark.parametrize("value", ["", "das_" + "x" * 43, DEFAULT])
async def test_unknown_keys_are_unauthorized(state_store, value):
    ring = Keyring(StaticKeyDirectory([], [], []), [], state_store)
    assert await ring.identify(value) is None


async def test_the_admin_usage_report_includes_run_time_tenants(state_store, fake_redis):
    async with client(app_for(state_store, fake_redis)) as c:
        await c.post("/v1/admin/tenants", headers=h(OP), json={"id": "acme"})
        report = await c.get("/v1/admin/usage", headers=h(OP))
    assert [t["tenant"] for t in report.json()["tenants"]] == ["default", "team-a", "acme"]
