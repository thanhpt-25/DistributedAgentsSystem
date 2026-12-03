"""Scoring and the report of ``das eval-answers``, for all inputs (das-agent-collaboration task 2.1; Phase 8 Req 2.5,
2.6, 2.8, 4.1).

The score is restated independently (an oracle over the raw weights); the totals' invariants hold whatever the
results."""

from __future__ import annotations

from hypothesis import given
from hypothesis import strategies as st

from das.eval.answers import (
    KINDS,
    Answer,
    Check,
    EvalTask,
    Grade,
    TaskResult,
    Tokens,
    graded,
    percentile,
    score_task,
    string_failures,
    summarize,
    unanswered,
)

WORDS = st.text(alphabet="abcXYZ ", min_size=1, max_size=4).filter(str.strip)


@st.composite
def tasks(draw: st.DrawFn) -> EvalTask:
    weights = draw(st.lists(st.floats(0.01, 10), min_size=1, max_size=8))
    rubric = tuple(Check(f"c{i}", "x", w) for i, w in enumerate(weights))
    return EvalTask(
        1, "t", draw(st.sampled_from(KINDS)), "p", frozenset({"research"}), rubric,
        tuple(draw(st.lists(WORDS, max_size=3))), tuple(draw(st.lists(WORDS, max_size=3))),
    )


@given(tasks(), st.data(), st.text(alphabet="abcxyzABC ", max_size=20))
def test_score_is_in_bounds_and_matches_the_oracle(task: EvalTask, data: st.DataObject, answer: str) -> None:
    scores = {c.id: data.draw(st.floats(0, 1)) for c in task.rubric}
    grades = {k: Grade(v, "") for k, v in scores.items()}
    failures = string_failures(answer, task.must_include, task.must_not_include)
    got = score_task(task, grades, failures)
    passed = sum(s.casefold() in answer.casefold() for s in task.must_include) + sum(
        s.casefold() not in answer.casefold() for s in task.must_not_include)
    strings = len(task.must_include) + len(task.must_not_include)
    earned = sum(c.weight * scores[c.id] for c in task.rubric) + passed
    oracle = earned / (sum(c.weight for c in task.rubric) + strings)
    assert 0.0 <= got <= 1.0
    assert abs(got - oracle) < 1e-9


@given(tasks())
def test_full_marks_and_no_string_failures_score_one(task: EvalTask) -> None:
    assert abs(score_task(task, {c.id: Grade(1.0, "") for c in task.rubric}, ()) - 1.0) < 1e-9


@st.composite
def results(draw: st.DrawFn) -> TaskResult:
    task = draw(tasks())
    tokens = Tokens(*[draw(st.integers(0, 1000))] * 3)
    if draw(st.booleans()):
        return unanswered(task, Answer(None, "Failed", tokens, draw(st.integers(0, 9)), None, "x"))
    answer = Answer("a", "Completed", tokens, draw(st.integers(1, 9)), draw(st.floats(0, 1e6)))
    verdict: dict[str, Grade] | str = draw(
        st.sampled_from(["bad", {c.id: Grade(draw(st.floats(0, 1)), "") for c in task.rubric}])
    )
    return graded(task, answer, verdict, Tokens())


@given(st.lists(results(), min_size=1, max_size=12))
def test_totals_are_consistent(rows: list[TaskResult]) -> None:
    totals = summarize(rows, "das").totals
    scored = [r.score for r in rows if r.score is not None]
    assert totals["tasks"] == len(rows) and totals["graded"] == len(scored)
    assert totals["graded"] + totals["judge_failures"] == len(rows)  # an unanswered task is graded 0
    assert totals["total_tokens"] == sum(r.answer.tokens.total for r in rows)
    if scored:
        assert min(scored) - 1e-9 <= totals["mean_score"] <= max(scored) + 1e-9
    else:
        assert totals["mean_score"] is None
    for mean in totals["mean_score_by_kind"].values():
        assert mean is None or 0.0 <= mean <= 1.0
    p50, p95 = totals["p50_latency_ms"], totals["p95_latency_ms"]
    assert (p50 is None) == (p95 is None) and (p50 is None or p50 <= p95)


@given(st.lists(st.floats(0, 1e6), min_size=1, max_size=30), st.floats(1, 100))
def test_percentile_is_one_of_the_values_and_monotone(values: list[float], p: float) -> None:
    got = percentile(values, p)
    top = percentile(values, 100)
    assert got is not None and top is not None
    assert got in values and got <= top
