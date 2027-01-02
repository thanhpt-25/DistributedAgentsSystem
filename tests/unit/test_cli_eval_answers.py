"""``das eval-answers`` in-process (das-agent-collaboration task 2.4; Phase 8 Req 2.1 to 2.4, 2.9, 4.2): both modes
with a FakeAdapter as the answering model and the Judge, a fake Gateway on ``httpx.MockTransport``, and the exit
codes."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

import das.cli as cli
from das.clock import FakeClock
from das.errors import EXIT_CONFIG_ERROR, EXIT_DEPENDENCY_UNREACHABLE
from das.eval import answers_command as command
from das.llm.base import ModelParams
from das.llm.errors import PermanentLLMError
from das.llm.retry import LLMProvider
from tests.fakes.llm_adapter import FakeAdapter, completion

ENV = {"DAS__LLM__API_KEY": "sk-test-0123456789abcdef"}
KEY = "eval-test-key-0123456789"
PARAMS = ModelParams(model="m-1", temperature=0.0, max_output_tokens=256)
GOOD = json.dumps({"checks": [{"id": "value", "score": 1, "reason": "right"}, {"id": "brief", "score": 0.5}]})
#: 2026-12-03T00:00:00Z: the run's date, so {today} renders as 2026-12-03.
DEC_3 = 1_796_256_000.0


def config(tmp_path: Path) -> Path:
    cfg = {
        "role": "manager", "host": "127.0.0.1",
        "transports": {"jobs": "rabbitmq", "control": "grpc"},
        "rabbitmq": {"url": "amqp://127.0.0.1:1/", "management_url": "http://127.0.0.1:1"},
        "redis": {"url": "redis://127.0.0.1:1/0"},
        "grpc": {"bind": "0.0.0.0:50051", "advertise_host": "127.0.0.1", "advertise_port": 50051},
        "llm": {"provider": "anthropic", "model": "m-1"},
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return path


def dataset(tmp_path: Path, *ids: str) -> Path:
    rows = [{
        "id": i, "kind": "time" if i.startswith("time") else "simple", "prompt": f"prompt of {i}",
        "capabilities": ["research"], "must_include": ["{today}"],
        "rubric": [
            {"id": "value", "check": "Gives {today}", "weight": 3}, {"id": "brief", "check": "Brief", "weight": 1},
        ],
    } for i in ids]
    path = tmp_path / "tasks.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    return path


def llm(*outcomes: object) -> tuple[LLMProvider, FakeAdapter]:
    adapter = FakeAdapter(list(outcomes))  # type: ignore[arg-type]
    return LLMProvider(adapter, PARAMS, retry_count=0, timeout=1), adapter


def run(
    tmp_path: Path, provider: LLMProvider, data: Path, *extra: str,
    transport: httpx.MockTransport | None = None, env: dict[str, str] | None = None,
) -> tuple[int, Any, str]:
    out, err = io.StringIO(), io.StringIO()
    argv = ["eval-answers", "--config", str(config(tmp_path)), "--dataset", str(data), "--log-level", "error", *extra]
    code = command.eval_answers_main(
        cli.build_parser().parse_args(argv), {**ENV, **(env or {})}, fail=cli._fail, llm=provider,
        clock=FakeClock(start=DEC_3), transport=transport, out=out, err=err,
    )
    return code, (json.loads(out.getvalue()) if out.getvalue() else None), err.getvalue()


# --------------------------------------------------------------------------- Single_Mode (Req 2.3)


def test_single_mode_answers_with_one_completion_and_grades_it(tmp_path: Path) -> None:
    provider, adapter = llm(completion("It is 2026-12-03.", 7, 5), completion(GOOD, 30, 10))
    code, report, _ = run(tmp_path, provider, dataset(tmp_path, "time-a"), "--mode", "single")
    assert code == 0
    answer_call, judge_call = adapter.calls
    assert answer_call.system == "Today's date is 2026-12-03 (UTC)."  # Phase 8 Req 15.1, on by default
    assert [m.content for m in answer_call.messages] == ["prompt of time-a"]
    assert "2026-12-03" in judge_call.system and "- value: Gives 2026-12-03" in judge_call.messages[0].content
    task = report["tasks"][0]
    assert task["score"] == pytest.approx((3 * 1 + 0.5 + 1) / 5)  # the string check {today} passes
    assert (task["tokens"], task["llm_calls"], task["judge_tokens"]["total"]) == (
        {"input": 7, "output": 5, "total": 12}, 1, 40)
    assert report["totals"]["mode"] == "single" and report["totals"]["graded"] == 1


def test_no_single_date_gives_the_p0_prompt(tmp_path: Path) -> None:
    provider, adapter = llm(completion("It is 2026-12-03.", 7, 5), completion(GOOD, 30, 10))
    code, _, _ = run(tmp_path, provider, dataset(tmp_path, "time-a"), "--mode", "single", "--no-single-date")
    assert code == 0 and adapter.calls[0].system == ""


def test_the_judge_is_asked_once_more_then_counted_as_failed(tmp_path: Path) -> None:
    provider, adapter = llm("answer", "not json", GOOD, "answer", "nope", '{"checks": []}')
    code, report, _ = run(tmp_path, provider, dataset(tmp_path, "a", "b"), "--mode", "single")
    first, second = report["tasks"]
    assert first["score"] is not None and first["error"] is None
    assert "cannot be used" in adapter.calls[2].messages[-1].content  # the re-ask names the problem
    assert second["score"] is None and second["error"].startswith("judge failed: no score for check 'value'")
    assert report["totals"]["judge_failures"] == 1 and code == 0


def test_a_failed_completion_scores_zero_without_the_judge(tmp_path: Path) -> None:
    provider, adapter = llm(PermanentLLMError("bad model"))
    code, report, _ = run(tmp_path, provider, dataset(tmp_path, "a"), "--mode", "single", "--min-score", "0.1")
    assert len(adapter.calls) == 1 and report["tasks"][0]["score"] == 0.0
    assert "completion failed" in report["tasks"][0]["error"] and code == 1


def test_only_selects_tasks_and_min_score_sets_the_exit_code(tmp_path: Path) -> None:
    provider, adapter = llm("2026-12-03", GOOD)
    data = dataset(tmp_path, "a", "b", "c")
    code, report, _ = run(tmp_path, provider, data, "--mode", "single", "--only", "b", "--min-score", "0.99")
    assert [t["id"] for t in report["tasks"]] == ["b"] and len(adapter.calls) == 2
    assert code == 1


# --------------------------------------------------------------------------- DAS_Mode (Req 2.2)


def gateway(views: list[dict[str, Any]], seen: list[httpx.Request], submit_status: int = 202) -> httpx.MockTransport:
    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/healthz":
            return httpx.Response(200, json={"status": "ok"})
        if request.method == "POST":
            return httpx.Response(submit_status, json={"request_id": "r-1"})
        return httpx.Response(200, json=views.pop(0) if len(views) > 1 else views[0])
    return httpx.MockTransport(handle)


DONE: dict[str, Any] = {
    "status": "Completed", "replans": 0,
    "transitions": [{"to_state": "Dispatched"}, {"to_state": "Dispatched"}],
    "final_result": {"summary": "Today is 2026-12-03", "summarizer_usage": {"total_tokens": 9}},
    "token_usage": {"total": {"input_tokens": 100, "output_tokens": 50, "total_tokens": 150}},
}


def test_das_mode_submits_polls_and_grades_the_final_result(tmp_path: Path) -> None:
    seen: list[httpx.Request] = []
    provider, adapter = llm(GOOD)
    transport = gateway([{"status": "Running"}, DONE], seen)
    code, report, err = run(tmp_path, provider, dataset(tmp_path, "time-a"), "--gateway", "http://gw:8080",
                            "--poll-interval", "1", transport=transport, env={"DAS_EVAL_KEY": KEY})
    assert code == 0, err
    submit = next(r for r in seen if r.method == "POST")
    assert json.loads(submit.content) == {"prompt": "prompt of time-a"} and submit.headers["X-API-Key"] == KEY
    assert len(adapter.calls) == 1  # only the Judge: the answer came from DAS
    task = report["tasks"][0]
    assert (task["status"], task["llm_calls"], task["tokens"]["total"]) == ("Completed", 4, 150)
    assert task["latency_ms"] == 2000.0  # two polls one second apart on the fake clock
    assert report["totals"]["mode"] == "das" and KEY not in json.dumps(report) + err


def test_review_is_sent_in_the_submit_body(tmp_path: Path) -> None:
    seen: list[httpx.Request] = []
    provider, _ = llm(GOOD)
    run(tmp_path, provider, dataset(tmp_path, "time-a"), "--gateway", "http://gw", "--key", KEY, "--review", "final",
        "--poll-interval", "1", transport=gateway([DONE], seen))
    submit = next(r for r in seen if r.method == "POST")
    assert json.loads(submit.content) == {"prompt": "prompt of time-a", "review": "final"}  # Phase 8 Req 12


def test_das_mode_records_timeouts_and_failed_requests(tmp_path: Path) -> None:
    seen: list[httpx.Request] = []
    provider, adapter = llm()
    code, report, _ = run(tmp_path, provider, dataset(tmp_path, "a"), "--gateway", "http://gw", "--key", KEY,
                          "--timeout", "3", "--poll-interval", "1", transport=gateway([{"status": "Running"}], seen))
    assert report["tasks"][0]["status"] == "timeout" and report["tasks"][0]["score"] == 0.0
    assert adapter.calls == [] and code == 0  # 0 is a score; no --min-score was given
    failed = {**DONE, "status": "Failed", "final_result": {"error": "all jobs failed"}}
    _, report, _ = run(tmp_path, provider, dataset(tmp_path, "a"), "--gateway", "http://gw", "--key", KEY,
                       transport=gateway([failed], seen))
    assert report["tasks"][0]["error"] == "all jobs failed"


# --------------------------------------------------------------------------- exit codes (Req 2.9)


def test_a_refused_key_is_exit_2_without_printing_it(tmp_path: Path) -> None:
    provider, _ = llm()
    code, report, err = run(tmp_path, provider, dataset(tmp_path, "a"), "--gateway", "http://gw", "--key", KEY,
                            transport=gateway([DONE], [], submit_status=401))
    assert code == EXIT_CONFIG_ERROR and report is None and "refused the API key" in err and KEY not in err


def test_an_unreachable_gateway_is_exit_4(tmp_path: Path) -> None:
    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    provider, _ = llm()
    code, _, err = run(tmp_path, provider, dataset(tmp_path, "a"), "--gateway", "http://gw", "--key", KEY,
                       transport=httpx.MockTransport(down))
    assert code == EXIT_DEPENDENCY_UNREACHABLE and "cannot be reached" in err


@pytest.mark.parametrize(
    ("extra", "message"),
    [
        (["--gateway", "http://gw"], "no API key"),
        ([], "needs --gateway"),
        (["--mode", "single", "--only", "zz"], "'zz'"),
    ],
)
def test_unusable_options_are_exit_2_before_any_call(tmp_path: Path, extra: list[str], message: str) -> None:
    provider, adapter = llm()
    code, _, err = run(tmp_path, provider, dataset(tmp_path, "a"), *extra)
    assert code == EXIT_CONFIG_ERROR and message in err and adapter.calls == []


def test_a_bad_dataset_is_exit_2(tmp_path: Path) -> None:
    bad = tmp_path / "bad.jsonl"
    bad.write_text("{}\n", encoding="utf-8")
    provider, _ = llm()
    code, _, err = run(tmp_path, provider, bad, "--mode", "single")
    assert code == EXIT_CONFIG_ERROR and "line 1" in err


def test_the_cli_routes_eval_answers(tmp_path: Path) -> None:
    provider, _ = llm("2026-12-03", GOOD)
    argv = ["eval-answers", "--config", str(config(tmp_path)), "--dataset", str(dataset(tmp_path, "a")),
            "--mode", "single", "--log-level", "error"]
    assert cli.main(argv, ENV, clock=FakeClock(start=DEC_3), eval_llm=provider) == 0


# --------------------------------------------------------------------------- --record (das-quality Req 5.1 to 5.3)


def test_record_sends_the_printed_report_with_its_labels(tmp_path: Path) -> None:
    posts: list[dict[str, Any]] = []
    keys: list[str] = []

    def gateway(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/admin/eval-runs"
        keys.append(request.headers["X-API-Key"])
        posts.append(json.loads(request.content))
        return httpx.Response(201, json={"id": "er_0000000000000001", "recorded_at": "x"})

    provider, _ = llm(completion("It is 2026-12-03.", 7, 5), completion(GOOD, 30, 10))
    code, report, err = run(tmp_path, provider, dataset(tmp_path, "time-a"), "--mode", "single", "--record",
                            "--gateway", "http://gw:8080", "--commit", "abcdef1", "--note", "nightly",
                            transport=httpx.MockTransport(gateway), env={"DAS_EVAL_RECORD_KEY": "op-key"})
    assert code == 0 and "er_0000000000000001" in err and "op-key" not in err
    (post,) = posts
    assert post["report"] == report and keys == ["op-key"]
    assert post["labels"] == {"task_set": "tasks", "mode": "single", "commit": "abcdef1", "note": "nightly"}


def test_a_failed_record_sets_the_exit_code_after_printing_the_report(tmp_path: Path) -> None:
    def refused(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, json={"error": "forbidden"})

    provider, _ = llm(completion("It is 2026-12-03.", 7, 5), completion(GOOD, 30, 10))
    code, report, err = run(tmp_path, provider, dataset(tmp_path, "time-a"), "--mode", "single", "--record",
                            "--gateway", "http://gw:8080", "--record-key", "op-key",
                            transport=httpx.MockTransport(refused))
    assert code == EXIT_CONFIG_ERROR and report is not None and "403 forbidden" in err

    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    provider, _ = llm(completion("It is 2026-12-03.", 7, 5), completion(GOOD, 30, 10))
    code, report, _ = run(tmp_path, provider, dataset(tmp_path, "time-a"), "--mode", "single", "--record",
                          "--gateway", "http://gw:8080", "--record-key", "op-key", transport=httpx.MockTransport(down))
    assert code == EXIT_DEPENDENCY_UNREACHABLE and report is not None


def test_record_needs_a_gateway(tmp_path: Path) -> None:
    provider, adapter = llm()
    code, report, err = run(tmp_path, provider, dataset(tmp_path, "time-a"), "--mode", "single", "--record")
    assert code == EXIT_CONFIG_ERROR and report is None and "--record needs --gateway" in err and not adapter.calls
