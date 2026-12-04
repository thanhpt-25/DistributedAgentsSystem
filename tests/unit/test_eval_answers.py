"""The pure core of ``das eval-answers`` (das-agent-collaboration tasks 1.1, 1.2, 2.1, 2.2; Phase 8 Req 1, 2.4 to 2.8,
4.1, 4.3): reading tasks, placeholders, the Judge's prompt and reply, scoring, the Request view and the totals."""

from __future__ import annotations

import json
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from das.eval.answers import (
    KINDS,
    MAX_JUDGED_CHARS,
    Answer,
    Grade,
    Tokens,
    from_request_view,
    graded,
    judge_messages,
    load_tasks,
    parse_task,
    percentile,
    read_verdict,
    render,
    score_task,
    select,
    string_failures,
    summarize,
    unanswered,
)
from das.eval.plans import DatasetError

ROOT = Path(__file__).resolve().parents[2]
DATASET = ROOT / "tests" / "eval" / "answers.jsonl"
TODAY = date(2026, 12, 3)


def line(**over: Any) -> str:
    row: dict[str, Any] = {
        "id": "t-1", "kind": "simple", "prompt": "What is 2 + 2?", "capabilities": ["research"],
        "rubric": [{"id": "value", "check": "Gives 4", "weight": 3}, {"id": "brief", "check": "Is brief", "weight": 1}],
    }
    row.update(over)
    return json.dumps(row)


# --------------------------------------------------------------------------- reading (Req 1.2, 1.5)


def test_parses_a_full_task() -> None:
    task = parse_task(line(must_include=["4"], must_not_include=["5"]), 3)
    assert (task.line, task.id, task.kind, task.capabilities) == (3, "t-1", "simple", frozenset({"research"}))
    assert [(c.id, c.weight) for c in task.rubric] == [("value", 3.0), ("brief", 1.0)]
    assert (task.must_include, task.must_not_include) == (("4",), ("5",))


@pytest.mark.parametrize(
    ("over", "reason"),
    [
        ({"extra": 1}, "unknown field 'extra'"),
        ({"id": "Bad Id"}, "id must match"),
        ({"kind": "hard"}, "kind must be one of"),
        ({"prompt": "  "}, "prompt must be"),
        ({"capabilities": []}, "capabilities must be"),
        ({"capabilities": ["research", "research"]}, "capabilities must be"),
        ({"rubric": []}, "rubric must be a list of 1 to 20"),
        ({"rubric": [{"id": "a", "check": "x", "weight": 1}] * 2}, "unique"),
        ({"rubric": [{"id": "a", "check": "x", "weight": 0}]}, "weight above 0"),
        ({"rubric": [{"id": "a", "check": "x", "weight": 11}]}, "at most 10"),
        ({"rubric": [{"id": "a", "check": "x", "weight": True}]}, "weight above 0"),
        ({"rubric": [{"id": "a", "check": "", "weight": 1}]}, "non-empty check"),
        ({"rubric": [{"id": "a", "check": "x", "weight": 1, "note": 1}]}, "unknown rubric field"),
        ({"must_include": [""]}, "must_include must be"),
        ({"must_not_include": "x"}, "must_not_include must be"),
    ],
)
def test_refuses_a_bad_task_naming_the_line(over: dict[str, Any], reason: str) -> None:
    with pytest.raises(DatasetError) as caught:
        parse_task(line(**over), 7)
    assert caught.value.line == 7 and reason in caught.value.reason


def test_refuses_text_that_is_not_a_json_object() -> None:
    for text in ("{", "[1]"):
        with pytest.raises(DatasetError):
            parse_task(text, 1)


def test_load_skips_blank_lines_and_refuses_duplicates_and_empty_files(tmp_path: Path) -> None:
    path = tmp_path / "set.jsonl"
    path.write_text(line() + "\n\n" + line(id="t-2") + "\n", encoding="utf-8")
    assert [(t.id, t.line) for t in load_tasks(path)] == [("t-1", 1), ("t-2", 3)]
    path.write_text(line() + "\n" + line() + "\n", encoding="utf-8")
    with pytest.raises(DatasetError, match="duplicate id"):
        load_tasks(path)
    path.write_text("\n", encoding="utf-8")
    with pytest.raises(DatasetError, match="no tasks"):
        load_tasks(path)
    with pytest.raises(DatasetError, match="cannot read"):
        load_tasks(tmp_path / "missing.jsonl")


def test_select_keeps_dataset_order_and_refuses_unknown_ids() -> None:
    tasks = [parse_task(line(id=i), n) for n, i in enumerate(["a", "b", "c"], start=1)]
    assert [t.id for t in select(tasks, ["c", "a"])] == ["a", "c"]
    assert select(tasks, []) == tasks
    with pytest.raises(DatasetError, match="'z'"):
        select(tasks, ["z"])


def test_render_replaces_today_and_year_in_checks_and_strings_only() -> None:
    task = parse_task(line(
        prompt="What is {today}?", must_include=["{today}"], must_not_include=["{year}x"],
        rubric=[{"id": "d", "check": "Says {today} in {year}", "weight": 1}],
    ), 1)
    done = render(task, TODAY)
    assert done.rubric[0].check == "Says 2026-12-03 in 2026"
    assert (done.must_include, done.must_not_include) == (("2026-12-03",), ("2026x",))
    assert done.prompt == "What is {today}?"  # the prompt goes to DAS untouched


# --------------------------------------------------------------------------- the checked-in set (Req 1.1, 1.3, 4.3)


def test_the_checked_in_set_parses_and_has_the_planned_mix() -> None:
    tasks = load_tasks(DATASET)
    kinds = Counter(t.kind for t in tasks)
    assert 30 <= len(tasks) <= 50
    assert set(kinds) == set(KINDS[:4])  # the hard set (tests/eval/hard.jsonl) has the other four
    assert 8 <= kinds["simple"] <= 12 and 12 <= kinds["multi"] <= 18
    assert 8 <= kinds["analysis"] <= 12 and 4 <= kinds["time"] <= 6
    assert all(3 <= len(t.rubric) <= 6 for t in tasks)  # the brief's 3 to 6 checks
    for task in (t for t in tasks if t.kind == "time"):  # graded against the run's date
        assert any("{today}" in c.check or "{year}" in c.check for c in task.rubric), task.id
    assert not any("http://" in t.prompt or "https://" in t.prompt for t in tasks)  # no live web access


# --------------------------------------------------------------------------- the Judge (Req 2.4)


def test_judge_prompt_carries_task_rubric_date_and_answer() -> None:
    task = render(parse_task(line(), 1), TODAY)
    system, messages = judge_messages(task, "It is 4.", TODAY)
    assert "2026-12-03" in system and "JSON only" in system
    assert len(messages) == 1 and messages[0].role == "user"
    text = messages[0].content
    assert "What is 2 + 2?" in text and "- value: Gives 4" in text and "It is 4." in text


def test_judge_prompt_cuts_a_long_answer_and_says_so() -> None:
    task = parse_task(line(), 1)
    _, messages = judge_messages(task, "x" * (MAX_JUDGED_CHARS + 50), TODAY)
    assert "x" * MAX_JUDGED_CHARS + "\n[The answer was cut" in messages[0].content
    assert "x" * (MAX_JUDGED_CHARS + 1) not in messages[0].content


def test_read_verdict_accepts_a_fenced_reply_and_ignores_extra_ids() -> None:
    task = parse_task(line(), 1)
    reply = '```json\n{"checks": [{"id": "value", "score": 1, "reason": "ok"}, {"id": "brief", "score": 0.5},' \
            ' {"id": "value", "score": 0}, {"id": "other", "score": 0}]}\n```'
    assert read_verdict(reply, task) == {"value": Grade(1.0, "ok"), "brief": Grade(0.5, "")}


@pytest.mark.parametrize(
    ("reply", "problem"),
    [
        ("not json", "not valid JSON"),
        ('{"checks": [{"id": "value", "score": 2}, {"id": "brief", "score": 1}]}', "maximum"),
        ('{"checks": [{"id": "value", "score": 1}]}', "no score for check 'brief'"),
        ('{"grades": []}', "checks"),
    ],
)
def test_read_verdict_names_why_a_reply_cannot_be_used(reply: str, problem: str) -> None:
    verdict = read_verdict(reply, parse_task(line(), 1))
    assert isinstance(verdict, str) and problem in verdict


# --------------------------------------------------------------------------- scoring (Req 2.5, 2.6)


def test_string_checks_ignore_case() -> None:
    assert string_failures("Canberra is it", ["canberra", "ACT"], ["sydney", "IS IT"]) == (
        "include: ACT", "exclude: IS IT")


def test_score_is_the_weighted_mean_with_string_checks_at_weight_one() -> None:
    task = parse_task(line(must_include=["4"], must_not_include=["5"]), 1)
    grades = {"value": Grade(1.0, ""), "brief": Grade(0.0, "")}
    assert score_task(task, grades, ()) == pytest.approx((3 + 0 + 2) / 6)
    assert score_task(task, grades, ("include: 4",)) == pytest.approx((3 + 0 + 1) / 6)


def test_graded_and_unanswered_results() -> None:
    task = parse_task(line(must_include=["4"]), 1)
    answer = Answer("It is 4", "Completed", Tokens(1, 2, 3), 1, 10.0)
    full = {"value": Grade(1.0, "right"), "brief": Grade(1.0, "")}
    result = graded(task, answer, full, Tokens(5, 5, 10))
    assert result.score == 1.0 and result.to_dict()["checks"][0] == {
        "id": "value", "weight": 3.0, "score": 1.0, "reason": "right"}
    failed = graded(task, answer, "no score for check 'brief'", Tokens(5, 5, 10))
    assert failed.score is None and failed.to_dict()["error"] == "judge failed: no score for check 'brief'"
    none = unanswered(task, Answer(None, "Failed", Tokens(), 3, None, "boom"))
    assert none.score == 0.0 and none.to_dict()["error"] == "boom"


# --------------------------------------------------------------------------- the Request view (Req 2.2, 2.7)

VIEW: dict[str, Any] = {
    "status": "Completed",
    "replans": 1,
    "transitions": [
        {"job_id": "a", "to_state": "Ready"}, {"job_id": "a", "to_state": "Dispatched"},
        {"job_id": "b", "to_state": "Dispatched"}, {"job_id": "b", "to_state": "Dispatched"},
    ],
    "final_result": {"summary": "the memo", "summarizer_usage": {"input_tokens": 3, "output_tokens": 1,
                                                                 "total_tokens": 4}},
    "token_usage": {"total": {"input_tokens": 10, "output_tokens": 20, "total_tokens": 30}},
}


def test_request_view_gives_answer_tokens_and_a_lower_bound_of_calls() -> None:
    answer = from_request_view(VIEW, 1234.0)
    assert (answer.text, answer.status, answer.tokens, answer.latency_ms) == (
        "the memo", "Completed", Tokens(10, 20, 30), 1234.0)
    assert answer.llm_calls == 1 + 1 + 3 + 1  # planning, replan, 3 dispatches, summarize
    assert answer.error is None


def test_request_view_without_an_answer() -> None:
    failed = from_request_view({**VIEW, "status": "Failed", "final_result": {"error": "all jobs failed"}}, 9.0)
    assert failed.text is None and failed.error == "all jobs failed"
    blank = from_request_view({"status": "Completed", "final_result": {"summary": " "}}, None)
    assert blank.text is None and blank.llm_calls == 1 and blank.tokens == Tokens()
    junk = from_request_view({"replans": True, "transitions": "x", "token_usage": [], "final_result": 3}, None)
    assert (junk.status, junk.llm_calls) == ("Unknown", 1)


# --------------------------------------------------------------------------- the report (Req 2.8)


def test_percentile_is_nearest_rank() -> None:
    assert percentile([], 50) is None
    assert percentile([5.0], 95) == 5.0
    assert percentile([float(v) for v in range(1, 21)], 50) == 10.0
    assert percentile([float(v) for v in range(1, 21)], 95) == 19.0


def test_summarize_totals() -> None:
    simple = parse_task(line(id="s"), 1)
    multi = parse_task(line(id="m", kind="multi"), 2)
    full = {"value": Grade(1.0, ""), "brief": Grade(1.0, "")}
    half = {"value": Grade(0.5, ""), "brief": Grade(0.5, "")}
    rows = [
        graded(simple, Answer("4", "Completed", Tokens(1, 1, 2), 1, 100.0), full, Tokens(1, 1, 2)),
        graded(multi, Answer("4", "Completed", Tokens(2, 2, 4), 5, 300.0), half, Tokens(1, 1, 2)),
        graded(multi, Answer("4", "Completed", Tokens(0, 0, 0), 2, 200.0), "bad", Tokens(1, 1, 2)),
        unanswered(simple, Answer(None, "timeout", Tokens(0, 0, 6), 0, None, "slow")),
    ]
    totals = summarize(rows, "das").totals
    assert totals["mode"] == "das" and totals["tasks"] == 4 and totals["graded"] == 3
    assert (totals["judge_failures"], totals["answer_failures"]) == (1, 1)
    assert totals["mean_score"] == pytest.approx(0.5)
    assert totals["mean_score_by_kind"] == {"simple": 0.5, "multi": 0.5}
    assert (totals["p50_latency_ms"], totals["p95_latency_ms"]) == (200.0, 300.0)
    assert (totals["total_tokens"], totals["mean_tokens"], totals["mean_llm_calls"]) == (12, 3.0, 2.0)
    assert totals["judge_total_tokens"] == 6


def test_a_run_that_graded_nothing_never_passes() -> None:
    task = parse_task(line(), 1)
    report = summarize([graded(task, Answer("x", "Completed", Tokens(), 1, 1.0), "bad", Tokens())], "single")
    assert report.totals["mean_score"] is None and not report.passes(0.0)
    with pytest.raises(ValueError):
        summarize([], "das")
