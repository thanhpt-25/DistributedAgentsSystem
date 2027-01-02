"""Eval_Runs (Console v2 Phase F2, das-quality Req 3, 4, 5, 11.4, 12.5, F-D1): the pure checks, the Lua script on
fakeredis, the routes through the real Gateway app, and ``das eval-runs import``."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

import das.cli as cli
from das.errors import EXIT_CONFIG_ERROR, EXIT_DEPENDENCY_UNREACHABLE, EXIT_GENERIC_FAILURE, EXIT_OK
from das.eval import runs_command
from das.gateway.evalruns import parse_list_query
from das.ops.evalruns import (
    KEEP,
    MAX_REPORT_BYTES,
    SUMMARY_TOTALS,
    InvalidRun,
    ReportTooLarge,
    is_answer_report,
    is_run_id,
    new_run_id,
    prepare,
    summary_view,
)
from das.state import StateStore, keys
from das.tenancy.scopes import ROUTE_SCOPES
from tests.unit.test_gateway_fleet import A_ADMIN, A_READ, OP, build, h

BENCHMARKS = Path(__file__).resolve().parents[2] / "docs" / "benchmarks"


def report(mode: str = "das", score: float = 0.8333333333333334, reason: str = "cites <b>two</b> sources") -> dict:
    return {
        "tasks": [{"id": "t1", "kind": "simple", "status": "Completed", "score": score,
                   "checks": [{"id": "c", "weight": 1, "score": score, "reason": reason}]}],
        "totals": {"mode": mode, "tasks": 1, "graded": 1, "judge_failures": 0, "answer_failures": 0,
                   "mean_score": score, "mean_score_by_kind": {"simple": score}, "p50_latency_ms": 1200.5,
                   "p95_latency_ms": 1200.5, "total_tokens": 900, "mean_tokens": 900.0, "mean_llm_calls": 4.0,
                   "judge_total_tokens": 300},
    }


def body(**labels: Any) -> dict:
    return {"report": report(), "labels": {"task_set": "eval-hard", **labels}}


# --------------------------------------------------------------------------- pure (Req 3.2 to 3.4, 3.6, 4.2)


def test_prepare_keeps_the_report_and_builds_the_summary() -> None:
    prepared = prepare(body(commit="abc1234", note="first run"), "er_0123456789abcdef")
    assert json.loads(prepared.report) == report()  # Req 3.7: every float reads back as it was
    assert prepared.labels == {"task_set": "eval-hard", "mode": "das", "commit": "abc1234", "note": "first run"}
    assert prepared.meta["id"] == "er_0123456789abcdef" and prepared.meta["bytes"] == len(prepared.report.encode())
    assert {k: prepared.meta[k] for k in ("tasks", "mean_score", "p95_latency_ms")} == {
        "tasks": 1, "mean_score": 0.8333333333333334, "p95_latency_ms": 1200.5}


def test_the_digest_covers_report_and_labels() -> None:
    a = prepare(body(), new_run_id()).digest
    assert a == prepare(body(), new_run_id()).digest  # Req 3.6: the same run twice has one digest
    assert a != prepare(body(note="x"), new_run_id()).digest
    assert a != prepare({"report": report(score=0.5), "labels": {"task_set": "eval-hard"}}, new_run_id()).digest


@pytest.mark.parametrize(("bad", "path"), [
    (None, "body"),
    ({"labels": {"task_set": "x"}}, "report"),
    ({"report": {"tasks": [], "totals": {"mode": "das"}}, "labels": {"task_set": "x"}}, "report.tasks"),
    ({"report": {"tasks": ["x"], "totals": {"mode": "das"}}, "labels": {"task_set": "x"}}, "report.tasks[0]"),
    ({"report": {"tasks": [{"id": "a"}], "totals": {"mode": "das"}}, "labels": {"task_set": "x"}},
     "report.tasks[0].kind"),
    ({"report": {"tasks": [{"id": "a", "kind": "k"}], "totals": {"mode": "other"}}, "labels": {"task_set": "x"}},
     "report.totals.mode"),
    ({"report": report()}, "labels.task_set"),
    ({"report": report(), "labels": {"task_set": "Eval Hard"}}, "labels.task_set"),
    ({"report": report(), "labels": {"task_set": "x", "mode": "single"}}, "labels.mode"),
    ({"report": report(), "labels": {"task_set": "x", "commit": "nothex!"}}, "labels.commit"),
    ({"report": report(), "labels": {"task_set": "x", "note": "n" * 201}}, "labels.note"),
])
def test_a_bad_body_names_its_first_problem_never_a_value(bad: Any, path: str) -> None:
    with pytest.raises(InvalidRun) as info:
        prepare(bad, new_run_id())
    assert info.value.path == path


def test_other_labels_are_ignored_and_a_large_report_is_refused() -> None:
    assert prepare(body(owner="me"), new_run_id()).labels == {"task_set": "eval-hard", "mode": "das"}
    big = report(reason="x" * MAX_REPORT_BYTES)
    with pytest.raises(ReportTooLarge):
        prepare({"report": big, "labels": {"task_set": "x"}}, new_run_id())


def test_summary_of_an_older_report_has_nulls() -> None:
    old = report()
    del old["totals"]["p95_latency_ms"]
    prepared = prepare({"report": old, "labels": {"task_set": "eval-baseline"}}, "er_0123456789abcdef")
    view = summary_view(json.dumps(prepared.meta), 1_767_225_600_123)
    assert view["recorded_at"] == "2026-01-01T00:00:00.123Z" and view["p95_latency_ms"] is None
    assert set(view) == {"id", "labels", "recorded_at", "bytes", *SUMMARY_TOTALS}


def test_run_ids() -> None:
    assert is_run_id(new_run_id()) and not is_run_id("er_x") and not is_run_id("../das:req")


def test_the_reports_in_docs_benchmarks_are_the_ones_to_import() -> None:
    # Req 5.6: 19 Answer_Reports; the two files of gemma-local are other reports.
    files = sorted(BENCHMARKS.rglob("*.json"))
    answer_reports = [f for f in files if is_answer_report(json.loads(f.read_text(encoding="utf-8")))]
    assert len(answer_reports) == 19
    assert {f.parent.name for f in answer_reports} == {"eval-baseline", "eval-hard"}
    assert {f.name for f in files} - {f.name for f in answer_reports} == {"concurrent-3.json", "single-request.json"}
    for f in answer_reports:  # every one fits the size limit and its labels
        data = json.loads(f.read_text(encoding="utf-8"))
        prepare({"report": data, "labels": {"task_set": f.parent.name}}, new_run_id())


# --------------------------------------------------------------------------- the script (Req 3.5 to 3.7, F-D1)


async def put(store: StateStore, b: dict, keep: int = KEEP) -> tuple[bool, str, int]:
    run_id = new_run_id()
    p = prepare(b, run_id)
    return await store.put_eval_run(run_id, p.digest, p.meta, p.report, keep)


async def test_a_run_is_stored_once_with_the_redis_time(state_store: StateStore, fake_redis_time) -> None:
    fake_redis_time.set_ms(1_767_225_600_500)
    new, run_id, at = await put(state_store, body())
    assert new and at == 1_767_225_600_500
    fake_redis_time.advance(10)
    again, same_id, same_at = await put(state_store, body())
    assert (again, same_id, same_at) == (False, run_id, at)
    meta, stored, _ = await state_store.eval_run(run_id)  # type: ignore[misc]
    assert json.loads(stored) == report() and json.loads(meta)["labels"]["task_set"] == "eval-hard"


async def test_only_the_newest_runs_are_kept(state_store: StateStore, fake_redis_time) -> None:
    ids = []
    for i in range(5):
        fake_redis_time.advance(1)
        _, run_id, _ = await put(state_store, body(note=f"run {i}"), keep=3)
        ids.append(run_id)
    assert [json.loads(m)["id"] for m, _ in await state_store.eval_runs(10)] == ids[:1:-1]
    assert await state_store.eval_run(ids[0]) is None
    digests = await state_store.client.hgetall(keys.EVAL_RUN_DIGESTS)
    assert sorted(digests.values()) == sorted(ids[2:])  # the removed runs took their digests along
    # A trimmed run can be recorded again as a new run.
    fake_redis_time.advance(1)
    new, _, _ = await put(state_store, body(note="run 0"), keep=3)
    assert new


async def test_a_deleted_run_takes_its_digest(state_store: StateStore, fake_redis_time) -> None:
    _, run_id, _ = await put(state_store, body())
    assert await state_store.delete_eval_run(run_id)
    assert not await state_store.delete_eval_run(run_id)
    assert await state_store.eval_runs(10) == [] and await state_store.client.hlen(keys.EVAL_RUN_DIGESTS) == 0
    new, other_id, _ = await put(state_store, body())
    assert new and other_id != run_id


# --------------------------------------------------------------------------- routes (Req 3, 4, 11.3, 12.5)


def test_every_route_is_for_operators() -> None:
    from das.tenancy.scopes import OPERATOR

    for route in (("POST", "/v1/admin/eval-runs"), ("GET", "/v1/admin/eval-runs"),
                  ("GET", "/v1/admin/eval-runs/{run_id}"), ("DELETE", "/v1/admin/eval-runs/{run_id}")):
        assert ROUTE_SCOPES[route] == OPERATOR


def test_list_query() -> None:
    assert parse_list_query({}) == (50, None, None)
    assert parse_list_query({"limit": "200", "task_set": "eval-hard", "mode": "single"}) == (200, "eval-hard", "single")
    for bad in ({"limit": "0"}, {"limit": "201"}, {"limit": "x"}, {"mode": "both"}, {"task_set": ""}):
        answer = parse_list_query(bad)
        assert not isinstance(answer, tuple) and answer.status_code == 400


async def test_record_list_read_and_delete(state_store, fake_redis, fake_redis_time) -> None:
    fake_redis_time.set_ms(1_767_225_600_000)
    async with await build(state_store, fake_redis) as c:
        r = await c.post("/v1/admin/eval-runs", json=body(), headers=h(OP))
        assert r.status_code == 201 and r.json()["recorded_at"] == "2026-01-01T00:00:00.000Z"
        run_id = r.json()["id"]
        again = await c.post("/v1/admin/eval-runs", json=body(), headers=h(OP))
        assert again.status_code == 200 and again.json()["id"] == run_id
        fake_redis_time.advance(60)
        single = {"report": report(mode="single", score=0.5), "labels": {"task_set": "eval-hard"}}
        other = (await c.post("/v1/admin/eval-runs", json=single, headers=h(OP))).json()["id"]

        listed = (await c.get("/v1/admin/eval-runs", headers=h(OP))).json()["runs"]
        assert [x["id"] for x in listed] == [other, run_id]
        assert "report" not in listed[0] and listed[0]["labels"] == {"task_set": "eval-hard", "mode": "single"}
        only = (await c.get("/v1/admin/eval-runs", params={"mode": "das"}, headers=h(OP))).json()["runs"]
        assert [x["id"] for x in only] == [run_id]
        none = (await c.get("/v1/admin/eval-runs", params={"task_set": "other"}, headers=h(OP))).json()["runs"]
        assert none == []
        assert len((await c.get("/v1/admin/eval-runs?limit=1", headers=h(OP))).json()["runs"]) == 1

        one = (await c.get(f"/v1/admin/eval-runs/{run_id}", headers=h(OP))).json()
        assert one["report"] == report() and one["mean_score"] == 0.8333333333333334
        assert (await c.delete(f"/v1/admin/eval-runs/{run_id}", headers=h(OP))).status_code == 204
        for path in (f"/v1/admin/eval-runs/{run_id}", "/v1/admin/eval-runs/not-an-id"):
            assert (await c.get(path, headers=h(OP))).status_code == 404
            assert (await c.delete(path, headers=h(OP))).status_code == 404


async def test_bad_bodies(state_store, fake_redis, fake_redis_time) -> None:
    async with await build(state_store, fake_redis) as c:
        r = await c.post("/v1/admin/eval-runs", content=b"{not json", headers=h(OP))
        assert r.status_code == 422 and r.json() == {"error": "invalid_document", "path": "body"}
        r = await c.post("/v1/admin/eval-runs", json={"report": report(), "labels": {"task_set": "A B"}},
                         headers=h(OP))
        assert r.status_code == 422 and r.json()["path"] == "labels.task_set" and "A B" not in r.text
        huge = {"report": report(reason="x" * (MAX_REPORT_BYTES + 10)), "labels": {"task_set": "x"}}
        r = await c.post("/v1/admin/eval-runs", json=huge, headers=h(OP))
        assert r.status_code == 413 and r.json() == {"error": "report_too_large"}
        r = await c.get("/v1/admin/eval-runs?limit=500", headers=h(OP))
        assert r.status_code == 400 and r.json()["parameter"] == "limit"


async def test_a_tenant_key_is_refused_on_every_route(state_store, fake_redis, fake_redis_time) -> None:
    # Req 3.8, 12.5: Eval_Runs are platform data; a tenant admin and a read key get 403.
    async with await build(state_store, fake_redis) as c:
        run_id = (await c.post("/v1/admin/eval-runs", json=body(), headers=h(OP))).json()["id"]
        for key in (A_ADMIN, A_READ):
            assert (await c.post("/v1/admin/eval-runs", json=body(note="t"), headers=h(key))).status_code == 403
            assert (await c.get("/v1/admin/eval-runs", headers=h(key))).status_code == 403
            assert (await c.get(f"/v1/admin/eval-runs/{run_id}", headers=h(key))).status_code == 403
            assert (await c.delete(f"/v1/admin/eval-runs/{run_id}", headers=h(key))).status_code == 403
            for name in ("review_verdicts", "llm_retries"):
                r = await c.get("/v1/admin/metrics", params={"name": name, "range": "7d"}, headers=h(key))
                assert r.status_code == 403


# --------------------------------------------------------------------------- das eval-runs import (Req 5.4 to 5.6)


class FakeGateway:
    """Stores posted runs by their report and labels, as the Gateway's digest does."""

    def __init__(self, refuse: int | None = None) -> None:
        self.posts: list[dict] = []
        self.keys: list[str] = []
        self.seen: dict[str, str] = {}
        self.refuse = refuse

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.keys.append(request.headers["X-API-Key"])
        if self.refuse is not None:
            return httpx.Response(self.refuse, json={"error": "forbidden"})
        payload = json.loads(request.content)
        self.posts.append(payload)
        digest = json.dumps(payload, sort_keys=True)
        if digest in self.seen:
            return httpx.Response(200, json={"id": self.seen[digest], "recorded_at": "x"})
        self.seen[digest] = f"er_{len(self.seen):016x}"
        return httpx.Response(201, json={"id": self.seen[digest], "recorded_at": "x"})


def run_import(files: list[str], gateway: FakeGateway | None, *extra: str, env: dict | None = None,
               transport: httpx.AsyncBaseTransport | None = None) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    args = cli.build_parser().parse_args(["eval-runs", "import", *files, "--gateway", "http://gw:8080", *extra])
    if transport is None and gateway is not None:
        transport = httpx.MockTransport(gateway.handler)
    code = runs_command.eval_runs_main(args, env if env is not None else {"DAS_EVAL_RECORD_KEY": "op-key"},
                                       transport=transport, out=out, err=err)
    return code, out.getvalue(), err.getvalue()


def test_import_records_reports_in_order_and_skips_others(tmp_path: Path) -> None:
    hard = sorted(str(p) for p in (BENCHMARKS / "eval-hard").glob("*.json"))[:2]
    other = str(BENCHMARKS / "gemma-local" / "single-request.json")
    gw = FakeGateway()
    code, out, err = run_import([hard[0], other, hard[1]], gw)
    assert code == EXIT_GENERIC_FAILURE and "skipped" in err and "single-request.json" in err
    assert [p["labels"]["task_set"] for p in gw.posts] == ["eval-hard", "eval-hard"]
    assert [p["labels"]["note"] for p in gw.posts] == [Path(h_).name for h_ in hard]
    assert gw.posts[0]["labels"]["mode"] == gw.posts[0]["report"]["totals"]["mode"]
    assert set(gw.keys) == {"op-key"} and "op-key" not in out + err
    code, out, _ = run_import(hard, gw, "--task-set", "hard", "--commit", "abcdef1")
    assert code == EXIT_OK and gw.posts[-1]["labels"]["commit"] == "abcdef1"
    code, out, _ = run_import(hard, gw, "--task-set", "hard", "--commit", "abcdef1")
    assert code == EXIT_OK and out.count("already stored") == 2  # Req 5.5: an import run twice adds nothing


def test_import_exit_codes(tmp_path: Path) -> None:
    good = str(next((BENCHMARKS / "eval-baseline").glob("*.json")))
    assert run_import([good], FakeGateway(refuse=403))[0] == EXIT_CONFIG_ERROR

    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    code, _, err = run_import([good], None, transport=httpx.MockTransport(down))
    assert code == EXIT_DEPENDENCY_UNREACHABLE and "cannot be reached" in err
    code, _, err = run_import([good], FakeGateway(), env={})
    assert code == EXIT_CONFIG_ERROR and "DAS_EVAL_RECORD_KEY" in err
    bad = tmp_path / "broken.json"
    bad.write_text("{", encoding="utf-8")
    assert run_import([str(bad)], FakeGateway())[0] == EXIT_GENERIC_FAILURE


def test_default_task_set() -> None:
    assert runs_command.default_task_set("docs/benchmarks/eval-hard") == "eval-hard"
    assert runs_command.default_task_set("/data/Answers Set.jsonl") == "answers-set"
    assert runs_command.default_task_set("/data/__") == "eval"
