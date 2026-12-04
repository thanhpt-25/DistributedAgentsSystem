"""The hard eval set (Phase 8 Req 18.1 to 18.3): ``tests/eval/gen_hard.py`` reproduces the checked-in set, its prompts
inline their files for the answerer but not for the Judge, and the report breaks scores down by kind."""

from __future__ import annotations

import importlib.util
from collections import Counter
from datetime import date
from pathlib import Path

import pytest

from das.eval.answers import (
    Answer,
    Grade,
    Tokens,
    graded,
    inline_files,
    judge_messages,
    load_tasks,
    summarize,
    unanswered,
)
from das.eval.answers_run import single_answerer
from das.eval.plans import DatasetError
from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from tests.fakes.llm_adapter import FakeAdapter

EVAL = Path(__file__).resolve().parents[1] / "eval"
HARD = EVAL / "hard.jsonl"


def gen_hard():
    spec = importlib.util.spec_from_file_location("gen_hard", EVAL / "gen_hard.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_generator_reproduces_the_checked_in_set(tmp_path: Path) -> None:
    gen_hard().generate(tmp_path)
    assert (tmp_path / "hard.jsonl").read_bytes() == HARD.read_bytes()
    made = sorted(p.name for p in (tmp_path / "fixtures").iterdir())
    assert made == sorted(p.name for p in (EVAL / "fixtures").iterdir())
    for name in made:
        assert (tmp_path / "fixtures" / name).read_bytes() == (EVAL / "fixtures" / name).read_bytes(), name


def test_the_hard_set_has_six_tasks_of_each_kind_and_inlines_every_file() -> None:
    tasks = load_tasks(HARD)
    assert Counter(t.kind for t in tasks) == {"long": 6, "fanout": 6, "compute": 6, "synth": 6}
    for task in tasks:
        assert "{file:" in task.prompt and task.answer_prompt is not None and "{file:" not in task.answer_prompt
        assert '<file name="fixtures/' in task.sent_prompt
        if task.kind in ("long", "synth"):
            assert 60_000 <= len(task.sent_prompt) - len(task.prompt) <= 151_000, task.id
        if task.kind == "fanout":
            assert 10 <= len(task.rubric) <= 20, task.id
    assert not any("http://" in t.sent_prompt or "https://" in t.sent_prompt for t in tasks)


def test_inlining_wraps_the_file_and_refuses_a_path_outside_the_dataset(tmp_path: Path) -> None:
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "a.txt").write_text("alpha\n", encoding="utf-8")
    assert inline_files("see {file:data/a.txt}.", tmp_path) == 'see <file name="data/a.txt">\nalpha\n</file>.'
    (tmp_path / "secret.txt").write_text("no", encoding="utf-8")
    for bad in ("{file:../secret.txt}", f"{{file:{tmp_path / 'secret.txt'}}}", "{file:missing.txt}"):
        with pytest.raises(DatasetError):
            inline_files(bad, tmp_path / "data", 3)


def test_a_bad_file_reference_is_a_dataset_error_naming_the_line(tmp_path: Path) -> None:
    line = ('{"id": "t", "kind": "long", "prompt": "read {file:../x.txt}", "capabilities": ["research"], '
            '"rubric": [{"id": "a", "check": "x", "weight": 1}]}')
    (tmp_path / "set.jsonl").write_text(line + "\n", encoding="utf-8")
    with pytest.raises(DatasetError, match="outside"):
        load_tasks(tmp_path / "set.jsonl")


class _Clock:
    def monotonic(self) -> float:
        return 0.0


async def test_the_answerer_gets_the_file_and_the_judge_gets_the_placeholder() -> None:
    task = load_tasks(HARD)[0]
    adapter = FakeAdapter(["an answer"])
    provider = LLMProvider(adapter, ModelParams(model="m", temperature=0.0, max_output_tokens=64), retry_count=0)
    await single_answerer(provider, _Clock(), date(2026, 12, 4))(task)  # type: ignore[arg-type]
    assert adapter.calls[0].messages[0].content == task.sent_prompt
    _, messages = judge_messages(task, "an answer", date(2026, 12, 4))
    assert task.prompt in messages[0].content and "<file name=" not in messages[0].content


def test_the_report_breaks_scores_down_by_kind() -> None:
    tasks = load_tasks(HARD)
    long_task, fan = tasks[0], tasks[6]
    full = {c.id: Grade(1.0, "") for c in long_task.rubric}
    text = " ".join(long_task.must_include)  # every string check passes
    rows = [graded(long_task, Answer(text, "Completed", Tokens(1, 1, 2), 3, 100.0), full, Tokens()),
            unanswered(long_task, Answer(None, "Failed", Tokens(0, 0, 0), 1, None, "context length exceeded")),
            graded(fan, Answer("b", "Completed", Tokens(2, 2, 4), 1, 50.0), {c.id: Grade(0.5, "") for c in fan.rubric},
                   Tokens())]
    by_kind = summarize(rows, "das").totals["by_kind"]
    assert set(by_kind) == {"long", "fanout"}
    assert by_kind["long"] == {"tasks": 2, "answer_failures": 1, "mean_score": 0.5, "mean_tokens": 1.0,
                               "mean_llm_calls": 2.0, "p50_latency_ms": 100.0, "p95_latency_ms": 100.0}
    assert by_kind["fanout"]["mean_score"] == pytest.approx(0.5) and by_kind["fanout"]["mean_llm_calls"] == 1.0
