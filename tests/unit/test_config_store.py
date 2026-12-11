"""Console v2 Phase D2: the Config_Store (das-config-store Req 4 to 6)."""

from __future__ import annotations

import argparse
import io
import json
from pathlib import Path
from typing import Any

import httpx
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st

from das import cli
from das.config import load_config
from das.config.storable import (
    STORABLE,
    document_errors,
    leaves,
    mode_of,
    overlay,
    split_document,
    storable_root,
)
from das.config.schema import AgentConfig
from das.gateway.app import create_app
from das.ops.config_command import config_main
from das.registry import AgentRegistry
from das.state import StateStore, keys
from tests.unit.test_gateway_fleet import A_ADMIN, A_READ, DEFAULT, OP, TENANTS, h

WORKER: dict[str, Any] = {
    "role": "worker",
    "agent_id": "worker-1",
    "transports": {"jobs": "rabbitmq", "control": "grpc"},
    "rabbitmq": {"url": "amqp://guest:hunter2pass@mq:5672/"},
    "redis": {"url": "redis://127.0.0.1:1/0"},
    "grpc": {"bind": "0.0.0.0:50051", "advertise_host": "w1", "advertise_port": 50051},
    "llm": {"provider": "ollama", "model": "gemma", "base_url": "http://llm:11434"},
    "worker": {"capabilities": ["research"]},
    "limits": {"max_attempts": 2, "startup_timeout": 1, "startup_retry_interval": 0.1},
}
GATEWAY: dict[str, Any] = {"role": "gateway", "redis": {"url": "redis://127.0.0.1:1/0"}}
GW_ENV = {"DAS__API_KEYS": "client-key-00000001"}


def write(tmp_path: Path, data: dict[str, Any], name: str = "config.yaml") -> Path:
    path = tmp_path / name
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


# --------------------------------------------------------------------------- what can be stored (Req 4.5, 5.2)


def test_every_storable_path_exists_in_the_schema():
    for path in STORABLE:
        model: Any = AgentConfig
        for part in path.split("."):
            field = model.model_fields[part]
            annotation = field.annotation
            inner = [a for a in getattr(annotation, "__args__", (annotation,)) if isinstance(a, type)]
            model = next((a for a in inner if hasattr(a, "model_fields")), None)
            if model is None:
                break


def test_bootstrap_and_secret_paths_are_not_storable():
    for path in ("role", "redis.url", "transports.jobs", "rabbitmq.url", "llm.api_key", "llm.provider",
                 "api_keys", "admin_api_keys", "tenants", "http_port", "gateway.cursor_secret", "webhook_secrets",
                 "worker.capabilities", "worker.concurrency_limit", "tracing.otlp_headers", "sandbox.enabled"):
        assert storable_root(path) is None, path
    assert mode_of("client_limits.default.rate") == "hot" and mode_of("llm.model") == "restart"


def test_split_document_keeps_storable_leaves_and_names_the_rest():
    kept, refused = split_document({"limits": {"max_attempts": 4, "startup_timeout": 9}, "redis": {"url": "x"},
                                    "planner": {"triage": False}})
    assert kept == {"limits": {"max_attempts": 4}, "planner": {"triage": False}}
    assert sorted(refused) == ["limits.startup_timeout", "redis.url"]
    assert dict(leaves({"pricing": {"currency": "EUR"}})) == {"pricing": {"currency": "EUR"}}


def test_overlay_applies_later_layers_last_and_drops_sections_a_role_lacks():
    layers = [{"limits": {"max_attempts": 4, "max_jobs": 5}, "llm": {"temperature": 0.9}},
              {"limits": {"max_attempts": 6}, "tools": {"max_rounds": 2}}]
    assert overlay(layers, "worker") == {"limits": {"max_attempts": 6, "max_jobs": 5}, "llm": {"temperature": 0.9},
                                         "tools": {"max_rounds": 2}}
    assert overlay(layers, "gateway") == {"limits": {"max_attempts": 6, "max_jobs": 5}}


def test_document_errors_validate_on_every_role_the_scope_reaches():
    assert document_errors("global", {"limits": {"max_attempts": 5}, "llm": {"temperature": 0.4}}) == []
    assert [e.field for e in document_errors("role:worker", {"limits": {"max_attempts": 50}})] == [
        "limits.max_attempts"]
    assert [e.field for e in document_errors("global", {"llm": {"api_key": "sk-x"}})] == ["llm.api_key"]
    assert [e.field for e in document_errors("tenant:x", {})] == ["scope"]
    crossed = document_errors("global", {"limits": {"base_backoff": 50, "max_backoff": 10}})
    assert [e.field for e in crossed] == ["limits.base_backoff"]


# --------------------------------------------------------------------------- precedence (Req 5.1, 5.5)


def test_env_beats_role_beats_global_beats_file(tmp_path):
    path = write(tmp_path, WORKER | {"limits": {**WORKER["limits"], "max_jobs": 3, "max_replans": 1}})
    layers = [{"limits": {"max_attempts": 4, "max_jobs": 7}}, {"limits": {"max_attempts": 5}}]
    config = load_config(path, {"DAS__LIMITS__MAX_REPLANS": "2"}, layers)
    assert (config.limits.max_attempts, config.limits.max_jobs, config.limits.max_replans) == (5, 7, 2)
    env_wins = load_config(path, {"DAS__LIMITS__MAX_ATTEMPTS": "9"}, layers)
    assert env_wins.limits.max_attempts == 9


def test_a_layer_never_reaches_bootstrap_fields_or_a_section_the_role_lacks(tmp_path):
    path = write(tmp_path, GATEWAY)
    config = load_config(path, GW_ENV, [{"redis": {"url": "redis://evil:6379/0"}, "llm": {"temperature": 1.0},
                                          "client_limits": {"default": {"rate": 5}}}])
    assert config.redis is not None and config.redis.url == "redis://127.0.0.1:1/0"
    assert config.llm is None and config.client_limits.default.rate == 5


limit_values = st.fixed_dictionaries({}, optional={
    "max_attempts": st.integers(1, 10), "max_jobs": st.integers(1, 100), "max_replans": st.integers(0, 3),
})


@settings(max_examples=40, deadline=None)
@given(file_limits=limit_values, global_limits=limit_values, role_limits=limit_values, env_limits=limit_values)
def test_precedence_property(tmp_path_factory, file_limits, global_limits, role_limits, env_limits):
    path = write(tmp_path_factory.mktemp("cfg"), WORKER | {"limits": {**WORKER["limits"], **file_limits}})
    env = {f"DAS__LIMITS__{k.upper()}": str(v) for k, v in env_limits.items()}
    layers = [{"limits": global_limits}, {"limits": role_limits}] if global_limits or role_limits else []
    config = load_config(path, env, layers)
    defaults = AgentConfig.model_fields["limits"].get_default(call_default_factory=True)
    for name in ("max_attempts", "max_jobs", "max_replans"):
        sources = (env_limits, role_limits, global_limits, file_limits, WORKER["limits"])
        expected = next((src[name] for src in sources if name in src), getattr(defaults, name))
        assert getattr(config.limits, name) == expected
    if not layers:  # an empty Config_Store changes nothing (Req 5.5)
        assert config.model_dump() == load_config(path, env).model_dump()


# --------------------------------------------------------------------------- config_put.lua (Req 4.2, 4.3)


async def test_config_put_numbers_versions_and_refuses_a_stale_expected_version(state_store):
    channel = state_store.client.pubsub()
    await channel.subscribe(keys.CONFIG_CHANGED)
    assert await state_store.config_put("global", 0, {"limits": {"max_attempts": 4}}, {"note": "a"}) == (True, 1)
    assert await state_store.config_put("global", 0, {"limits": {"max_attempts": 5}}, {}) == (False, 1)
    assert await state_store.config_put("global", 1, {"limits": {"max_attempts": 5}}, {"note": "b"}) == (True, 2)
    assert await state_store.config_active("global") == 2
    assert await state_store.config_document("global", 1) == {"limits": {"max_attempts": 4}}
    history = await state_store.config_history("global")
    assert [(e["version"], e["parent"], e["note"]) for e in history] == [(2, 1, "b"), (1, 0, "a")]
    assert history[0]["at"].endswith("Z")
    messages = []
    for _ in range(6):  # fakeredis may answer None before the first queued message
        msg = await channel.get_message(ignore_subscribe_messages=True, timeout=0.2)
        if msg is not None:
            messages.append(json.loads(msg["data"]))
    assert messages == [{"scope": "global", "version": 1}, {"scope": "global", "version": 2}]
    await channel.aclose()


async def test_config_put_keeps_only_the_newest_versions(state_store, monkeypatch):
    monkeypatch.setattr(keys, "CONFIG_KEEP", 2)
    for v in range(4):
        await state_store.config_put("role:worker", v, {"limits": {"max_jobs": v + 1}}, {})
    assert [e["version"] for e in await state_store.config_history("role:worker")] == [4, 3]
    assert await state_store.config_document("role:worker", 2) is None
    assert await state_store.config_document("role:worker", 3) == {"limits": {"max_jobs": 3}}
    layers, versions = await state_store.config_layers(["global", "role:worker"])
    assert layers == [{"limits": {"max_jobs": 4}}] and versions == {"role:worker": 4}


# --------------------------------------------------------------------------- endpoints (Req 6)


async def client_for(store: StateStore, redis: Any) -> httpx.AsyncClient:
    app = create_app(store, AgentRegistry(redis), None, [DEFAULT, A_ADMIN, A_READ], 1000,
                     admin_api_keys=[OP], tenants=TENANTS)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


async def test_put_get_history_and_rollback(state_store, fake_redis):
    async with await client_for(state_store, fake_redis) as c:
        empty = await c.get("/v1/admin/config/global", headers=h(OP))
        assert empty.json() == {"scope": "global", "version": 0, "active": 0, "document": {}}
        assert empty.headers["etag"] == '"0"'
        missing = await c.put("/v1/admin/config/global", headers=h(OP), json={"document": {}})
        assert missing.status_code == 428
        first = await c.put("/v1/admin/config/global", headers=h(OP) | {"If-Match": '"0"'},
                            json={"document": {"limits": {"max_attempts": 4}}, "note": "fewer retries"})
        assert first.json() == {"scope": "global", "version": 1}
        stale = await c.put("/v1/admin/config/global", headers=h(OP) | {"If-Match": "0"},
                            json={"document": {"limits": {"max_attempts": 5}}})
        assert stale.status_code == 409 and stale.json() == {"error": "version_conflict", "current": 1}
        await c.put("/v1/admin/config/global", headers=h(OP) | {"If-Match": "1"},
                    json={"document": {"limits": {"max_attempts": 6}}})
        back = await c.post("/v1/admin/config/global/rollback", headers=h(OP), json={"version": 1, "note": "undo"})
        assert back.json() == {"scope": "global", "version": 3}
        now = (await c.get("/v1/admin/config/global", headers=h(OP))).json()
        old = (await c.get("/v1/admin/config/global?version=2", headers=h(OP))).json()
        history = (await c.get("/v1/admin/config/global/history", headers=h(OP))).json()
        gone = await c.get("/v1/admin/config/global?version=9", headers=h(OP))
    assert now["document"] == {"limits": {"max_attempts": 4}} and now["version"] == 3
    assert old["document"] == {"limits": {"max_attempts": 6}} and old["active"] == 3
    assert [(i["version"], i["action"], i["from_version"]) for i in history["items"]] == [
        (3, "rollback", 1), (2, "put", None), (1, "put", None)]
    assert history["items"][2]["note"] == "fewer retries" and history["items"][0]["fingerprint"]
    assert gone.status_code == 404
    stored = [e["action"] for _, e in await state_store.client.xrange(keys.audit())]
    assert stored.count("PUT /v1/admin/config/{scope}") == 4 and "POST /v1/admin/config/{scope}/rollback" in stored


async def test_bad_documents_are_refused_with_every_field(state_store, fake_redis):
    async with await client_for(state_store, fake_redis) as c:
        put = lambda doc, scope="global": c.put(  # noqa: E731
            f"/v1/admin/config/{scope}", headers=h(OP) | {"If-Match": "0"}, json={"document": doc})
        secret = await put({"llm": {"api_key": "sk-123"}, "redis": {"url": "redis://x"}})
        out_of_range = await put({"limits": {"max_attempts": 99}})
        scope = await put({}, "tenant:acme")
        not_object = await put([1])
        note = await c.put("/v1/admin/config/global", headers=h(OP) | {"If-Match": "0"},
                           json={"document": {}, "note": "x" * 501})
        roll = await c.post("/v1/admin/config/global/rollback", headers=h(OP), json={"version": True})
    assert secret.status_code == 422
    assert sorted(e["field"] for e in secret.json()["errors"]) == ["llm.api_key", "redis.url"]
    assert "sk-123" not in secret.text
    assert out_of_range.json()["errors"][0]["field"] == "limits.max_attempts"
    assert scope.status_code == 400 and scope.json()["parameter"] == "scope"
    assert not_object.status_code == 400 and note.json()["parameter"] == "note"
    assert roll.json() == {"error": "invalid_request", "parameter": "version"}
    assert await state_store.config_active("global") == 0


async def test_only_operators_reach_the_config_routes(state_store, fake_redis):
    async with await client_for(state_store, fake_redis) as c:
        schema = await c.get("/v1/admin/config/schema", headers=h(OP))
        refused = [await c.get(p, headers=h(A_ADMIN)) for p in (
            "/v1/admin/config/schema", "/v1/admin/config/global", "/v1/admin/agents/w1/config")]
        put = await c.put("/v1/admin/config/global", headers=h(A_ADMIN) | {"If-Match": "0"}, json={"document": {}})
    assert schema.status_code == 200 and schema.json()["storable"]["client_limits"] == "hot"
    assert "properties" in schema.json()["schema"]
    assert all(r.status_code == 403 for r in [*refused, put])


# --------------------------------------------------------------------------- agent start (Req 5.1, 5.4, 6.3)


async def test_an_agent_starts_with_the_active_versions_and_reports_its_sources(tmp_path, state_store, fake_redis):
    path = write(tmp_path, WORKER)
    await state_store.config_put("global", 0, {"limits": {"max_jobs": 7}, "llm": {"temperature": 0.9}}, {})
    await state_store.config_put("role:worker", 0, {"limits": {"max_attempts": 5}}, {})
    env = {"DAS__LLM__TEMPERATURE": "0.1"}
    base = load_config(path, env)
    config, versions = await cli.apply_config_store(str(path), env, base, redis=fake_redis)
    assert versions == {"global": 1, "role:worker": 1}
    assert (config.limits.max_jobs, config.limits.max_attempts, config.llm.temperature) == (7, 5, 0.1)
    assert config.agent_id == "worker-1"
    report = await state_store.agent_config("worker-1")
    assert report["config_versions"] == {"global": 1, "role:worker": 1}
    fields = {f["path"]: f for f in report["fields"]}
    assert fields["limits.max_jobs"]["source"] == "redis" and fields["limits.max_jobs"]["mode"] == "hot"
    assert fields["llm.temperature"]["source"] == "env"
    assert fields["limits.startup_timeout"]["source"] == "file"
    assert fields["limits.job_timeout"]["source"] == "default"
    assert fields["rabbitmq.url"]["value"] == "amqp://guest:**********@mq:5672/"
    assert "hunter2pass" not in json.dumps(report)
    async with await client_for(state_store, fake_redis) as c:
        seen = await c.get("/v1/admin/agents/worker-1/config", headers=h(OP))
        absent = await c.get("/v1/admin/agents/nobody/config", headers=h(OP))
    assert seen.json()["config_versions"] == report["config_versions"] and absent.status_code == 404


async def test_a_version_the_agent_cannot_load_is_ignored(tmp_path, state_store, fake_redis):
    path = write(tmp_path, WORKER | {"limits": {**WORKER["limits"], "max_backoff": 5}})
    await state_store.config_put("role:worker", 0, {"limits": {"base_backoff": 30}}, {})  # above this file's max
    base = load_config(path, {})
    config, versions = await cli.apply_config_store(str(path), {}, base, redis=fake_redis)
    assert versions == {}
    assert config.limits.base_backoff == base.limits.base_backoff
    assert (await state_store.agent_config("worker-1"))["config_versions"] == {}


async def test_an_unreachable_store_leaves_env_and_file(tmp_path):
    path = write(tmp_path, WORKER)
    base = load_config(path, {})

    class Down:
        async def ping(self) -> None:
            raise ConnectionError("refused")

        def register_script(self, _: str) -> Any:
            return None

    config, versions = await cli.apply_config_store(str(path), {}, base, redis=Down())
    assert config is base and versions == {}


# --------------------------------------------------------------------------- das config import / export (Req 5.6)


def _args(**kw: Any) -> argparse.Namespace:
    return argparse.Namespace(**({"version": None, "note": "seed"} | kw))


def test_import_then_export(tmp_path, fake_redis, capsys):
    path = write(tmp_path, GATEWAY)
    source = write(tmp_path, WORKER | {"limits": {"max_attempts": 4}, "review": {"policy": "final"}}, "worker.yaml")

    class Unclosed:
        def __getattr__(self, name: str) -> Any:
            return getattr(fake_redis, name)

        async def aclose(self) -> None:
            return None

    factory = lambda _cfg: Unclosed()  # noqa: E731
    out = io.StringIO()
    code = config_main(_args(config_action="import", config=str(path), scope="role:worker", source=str(source)),
                       GW_ENV, fail=lambda exc: 2, redis_factory=factory, out=out)
    assert code == 0 and json.loads(out.getvalue()) == {"scope": "role:worker", "version": 1}
    assert "skipped (not storable): redis.url" in capsys.readouterr().err
    out = io.StringIO()
    code = config_main(_args(config_action="export", config=str(path), scope="role:worker"),
                       GW_ENV, fail=lambda exc: 2, redis_factory=factory, out=out)
    exported = json.loads(out.getvalue())
    assert code == 0 and exported["document"] == {"limits": {"max_attempts": 4}, "review": {"policy": "final"},
                                                   "llm": {"model": "gemma"}}


def test_import_refuses_an_invalid_file(tmp_path, fake_redis):
    path = write(tmp_path, GATEWAY)
    source = write(tmp_path, {"limits": {"max_attempts": 99}}, "bad.yaml")
    failures: list[BaseException] = []
    code = config_main(_args(config_action="import", config=str(path), scope="global", source=str(source)),
                       GW_ENV, fail=lambda exc: failures.append(exc) or 2, redis_factory=lambda _c: fake_redis)
    assert code == 2 and "limits.max_attempts" in str(failures[0])


def test_a_stored_override_may_name_a_key_the_file_does_not_hold(tmp_path):
    """A Managed_Key, or a key another Gateway holds, has no entry in this file (Console v2 Phase D3)."""
    doc = {"client_limits": {"overrides": [{"fingerprint": "0badf00d", "rate": 1.0}]}}
    assert document_errors("global", doc) == []
    config = load_config(write(tmp_path, GATEWAY), GW_ENV, layers=[doc])
    assert config.client_limits.override_for("0badf00d").rate == 1.0
    in_file = {**GATEWAY, "client_limits": {"overrides": [{"fingerprint": "0badf00d", "rate": 1.0}]}}
    try:
        load_config(write(tmp_path, in_file, "file.yaml"), GW_ENV)
    except Exception as exc:  # noqa: BLE001
        assert "client_limits.overrides[0].fingerprint" in str(exc.errors)  # type: ignore[attr-defined]
    else:
        raise AssertionError("a configured override must still match a configured key")


async def test_config_agents_lists_every_report_with_when_it_was_last_seen(state_store, fake_redis):
    from das.state.config_watch import REPORT_TTL

    gateway = {"agent_id": "gw-1", "role": "gateway", "config_versions": {}}
    await state_store.put_agent_config("gw-1", gateway, REPORT_TTL)
    await state_store.put_agent_config("w-1", {"agent_id": "w-1", "role": "worker", "config_versions": {"global": 2}},
                                       REPORT_TTL - 60)
    async with await client_for(state_store, fake_redis) as c:
        listed = await c.get("/v1/admin/config/agents", headers=h(OP))
        refused = await c.get("/v1/admin/config/agents", headers=h(A_ADMIN))
    items = listed.json()["items"]
    assert [(i["agent_id"], i["role"]) for i in items] == [("gw-1", "gateway"), ("w-1", "worker")]
    assert items[0]["seen_seconds_ago"] <= 1 and 59 <= items[1]["seen_seconds_ago"] <= 61
    assert refused.status_code == 403
    await state_store.touch_agent_config("w-1", REPORT_TTL)
    assert await state_store.client.ttl(keys.agent_config("w-1")) > REPORT_TTL - 5
