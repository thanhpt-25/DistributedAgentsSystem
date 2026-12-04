"""Answer evaluation (Phase 8 Req 1, 2): the pure core of ``das eval-answers``.

A dataset is JSON Lines. Each line is an Eval_Task::

    {"id": "simple-multiply", "kind": "simple", "prompt": "What is 17 multiplied by 23?",
     "capabilities": ["research"],
     "rubric": [{"id": "value", "check": "Gives 391", "weight": 4}],
     "must_include": ["391"], "must_not_include": []}

Reading tasks, building the Judge prompt, checking the Judge's reply, scoring, reading a Request view and summarizing
are pure; only :mod:`das.eval.answers_run` does I/O. ``{today}`` and ``{year}`` in a check or a string check are
replaced with the run's date by :func:`render` (Req 1.4), so the file stays the same every day.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Any, Final

from das.config.schema import CAPABILITY_PATTERN
from das.eval.plans import MAX_PROMPT_LENGTH, DatasetError
from das.llm.base import ChatMessage
from das.structured.validate import Valid, parse_and_validate

#: ``long``, ``fanout``, ``compute`` and ``synth`` are the kinds of the hard set (Phase 8 Req 18.3).
KINDS: Final = ("simple", "multi", "analysis", "time", "long", "fanout", "compute", "synth")
MAX_CHECKS: Final = 20
MAX_WEIGHT: Final = 10.0
#: An answer longer than this is cut before it reaches the Judge (the Judge is told so).
MAX_JUDGED_CHARS: Final = 24_000
_ID: Final = re.compile(r"[a-z0-9-]{1,64}")
_CAPABILITY: Final = re.compile(CAPABILITY_PATTERN)
_TASK_FIELDS: Final = frozenset({"id", "kind", "prompt", "capabilities", "rubric", "must_include", "must_not_include"})
_CHECK_FIELDS: Final = frozenset({"id", "check", "weight"})
_TERMINAL: Final = frozenset({"Completed", "Failed", "Cancelled"})
#: ``{file:<path relative to the dataset>}`` in a prompt (Phase 8 Req 18.2).
_FILE_REF: Final = re.compile(r"\{file:([^{}]+)\}")


@dataclass(frozen=True, slots=True)
class Check:
    id: str
    check: str
    weight: float


@dataclass(frozen=True, slots=True)
class EvalTask:
    line: int
    id: str
    kind: str
    prompt: str
    capabilities: frozenset[str]
    rubric: tuple[Check, ...]
    must_include: tuple[str, ...] = ()
    must_not_include: tuple[str, ...] = ()
    #: The prompt with its ``{file:...}`` placeholders inlined, sent in both modes (Phase 8 Req 18.2); ``None`` when
    #: it has none. ``prompt`` keeps the placeholders: it is what the Judge sees.
    answer_prompt: str | None = None

    @property
    def sent_prompt(self) -> str:
        return self.answer_prompt if self.answer_prompt is not None else self.prompt


# --------------------------------------------------------------------------- reading (Req 1.2, 1.5)


def _strings(raw: dict[str, Any], name: str, line: int) -> tuple[str, ...]:
    value = raw.get(name, [])
    if not isinstance(value, list) or not all(isinstance(s, str) and s.strip() for s in value):
        raise DatasetError(line, f"{name} must be a list of non-empty strings")
    return tuple(value)


def _check(raw: Any, line: int) -> Check:
    if not isinstance(raw, dict):
        raise DatasetError(line, "each rubric check must be an object")
    unknown = sorted(set(raw) - _CHECK_FIELDS)
    if unknown:
        raise DatasetError(line, f"unknown rubric field {unknown[0]!r}")
    check_id, text, weight = raw.get("id"), raw.get("check"), raw.get("weight")
    if not isinstance(check_id, str) or not _ID.fullmatch(check_id):
        raise DatasetError(line, "a rubric check id must match [a-z0-9-]{1,64}")
    if not isinstance(text, str) or not text.strip():
        raise DatasetError(line, f"rubric check {check_id!r} needs a non-empty check")
    if isinstance(weight, bool) or not isinstance(weight, int | float) or not 0 < weight <= MAX_WEIGHT:
        raise DatasetError(line, f"rubric check {check_id!r} needs a weight above 0 and at most {MAX_WEIGHT:g}")
    return Check(check_id, text, float(weight))


def _rubric(raw: Any, line: int) -> tuple[Check, ...]:
    if not isinstance(raw, list) or not 1 <= len(raw) <= MAX_CHECKS:
        raise DatasetError(line, f"rubric must be a list of 1 to {MAX_CHECKS} checks")
    checks = tuple(_check(item, line) for item in raw)
    if len({c.id for c in checks}) != len(checks):
        raise DatasetError(line, "rubric check ids must be unique")
    return checks


def parse_task(text: str, line: int) -> EvalTask:
    """One dataset line as an :class:`EvalTask`; :class:`DatasetError` names the line and the problem (Req 1.5)."""
    try:
        raw = json.loads(text)
    except (json.JSONDecodeError, RecursionError) as exc:
        reason = exc.msg if isinstance(exc, json.JSONDecodeError) else "nested too deeply"
        raise DatasetError(line, f"not valid JSON: {reason}") from None
    if not isinstance(raw, dict):
        raise DatasetError(line, "a task must be a JSON object")
    unknown = sorted(set(raw) - _TASK_FIELDS)
    if unknown:
        raise DatasetError(line, f"unknown field {unknown[0]!r}")
    task_id = raw.get("id")
    if not isinstance(task_id, str) or not _ID.fullmatch(task_id):
        raise DatasetError(line, "id must match [a-z0-9-]{1,64}")
    if raw.get("kind") not in KINDS:
        raise DatasetError(line, f"kind must be one of {', '.join(KINDS)}")
    prompt = raw.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > MAX_PROMPT_LENGTH:
        raise DatasetError(line, f"prompt must be a non-empty string of at most {MAX_PROMPT_LENGTH} characters")
    caps = raw.get("capabilities")
    if (
        not isinstance(caps, list) or not caps
        or not all(isinstance(c, str) and _CAPABILITY.fullmatch(c) for c in caps) or len(set(caps)) != len(caps)
    ):
        raise DatasetError(line, "capabilities must be a non-empty list of distinct capability names")
    return EvalTask(
        line, task_id, raw["kind"], prompt, frozenset(caps), _rubric(raw.get("rubric"), line),
        _strings(raw, "must_include", line), _strings(raw, "must_not_include", line),
    )


def inline_files(prompt: str, base: Path, line: int = 0) -> str:
    """``prompt`` with each ``{file:<path>}`` replaced by ``<file name="<path>">`` + the file + ``</file>``; a path that
    resolves outside ``base`` or cannot be read is a :class:`DatasetError` (Phase 8 Req 18.2)."""
    root = base.resolve()

    def contents(match: re.Match[str]) -> str:
        rel = match.group(1).strip()
        path = (root / rel).resolve()
        if not path.is_relative_to(root):
            raise DatasetError(line, f"the file {rel!r} is outside the dataset's directory")
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            raise DatasetError(line, f"cannot read the file {rel!r}") from None
        return f'<file name="{rel}">\n{text.rstrip(chr(10))}\n</file>'

    return _FILE_REF.sub(contents, prompt)


def load_tasks(path: Path | str) -> list[EvalTask]:
    """Every task of a JSON Lines file, in order, its ``{file:...}`` placeholders read from the dataset's directory;
    refuses duplicate ids and an empty file."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        detail = exc.strerror if isinstance(exc, OSError) and exc.strerror else "not valid UTF-8 text"
        raise DatasetError(0, f"cannot read the dataset {path}: {detail}") from None
    tasks = [parse_task(raw, number) for number, raw in enumerate(text.splitlines(), start=1) if raw.strip()]
    base = Path(path).parent
    tasks = [replace(t, answer_prompt=inline_files(t.prompt, base, t.line)) if _FILE_REF.search(t.prompt) else t
             for t in tasks]
    if not tasks:
        raise DatasetError(0, f"the dataset {path} has no tasks")
    seen: set[str] = set()
    for task in tasks:
        if task.id in seen:
            raise DatasetError(task.line, f"duplicate id {task.id!r}")
        seen.add(task.id)
    return tasks


def select(tasks: Sequence[EvalTask], only: Sequence[str]) -> list[EvalTask]:
    """The tasks named by ``--only``, in dataset order; every name must exist."""
    if not only:
        return list(tasks)
    missing = sorted(set(only) - {t.id for t in tasks})
    if missing:
        raise DatasetError(0, f"--only names a task that is not in the dataset: {missing[0]!r}")
    return [t for t in tasks if t.id in set(only)]


def _fill(text: str, today: date) -> str:
    return text.replace("{today}", today.isoformat()).replace("{year}", str(today.year))


def render(task: EvalTask, today: date) -> EvalTask:
    """The task with ``{today}`` and ``{year}`` replaced in its checks and string checks (Req 1.4)."""
    return replace(
        task,
        rubric=tuple(replace(c, check=_fill(c.check, today)) for c in task.rubric),
        must_include=tuple(_fill(s, today) for s in task.must_include),
        must_not_include=tuple(_fill(s, today) for s in task.must_not_include),
    )


# --------------------------------------------------------------------------- the Judge (Req 2.4)

JUDGE_SYSTEM: Final = (
    "You are an impartial grader. You grade one answer to one task against a rubric. Use only the answer as written: "
    "do not reward what it should have said, and do not penalise style that the rubric does not ask about. For each "
    "check give a score from 0 (not met) to 1 (fully met); partial credit such as 0.5 is allowed. Today's date is "
    "{today}. Reply with JSON only, no prose and no code fence, in exactly this shape: "
    '{{"checks": [{{"id": "<check id>", "score": <0..1>, "reason": "<one short sentence>"}}]}} '
    "with one entry for every check id."
)

JUDGE_SCHEMA: Final[dict[str, Any]] = {
    "type": "object",
    "required": ["checks"],
    "properties": {
        "checks": {
            "type": "array",
            "items": {
                "type": "object",
                "required": ["id", "score"],
                "properties": {
                    "id": {"type": "string"},
                    "score": {"type": "number", "minimum": 0, "maximum": 1},
                    "reason": {"type": "string"},
                },
            },
        }
    },
}


def judge_messages(task: EvalTask, answer: str, today: date) -> tuple[str, list[ChatMessage]]:
    """The Judge's system prompt and user message for a rendered task and its answer."""
    shown = answer[:MAX_JUDGED_CHARS]
    cut = "\n[The answer was cut here for length.]" if len(answer) > MAX_JUDGED_CHARS else ""
    checks = "\n".join(f"- {c.id}: {c.check}" for c in task.rubric)
    user = (
        f"TASK:\n{task.prompt}\n\nRUBRIC (check id: what to look for):\n{checks}\n\n"
        f"ANSWER:\n<<<\n{shown}{cut}\n>>>"
    )
    return JUDGE_SYSTEM.format(today=today.isoformat()), [ChatMessage("user", user)]


@dataclass(frozen=True, slots=True)
class Grade:
    score: float
    reason: str


def read_verdict(text: str, task: EvalTask) -> dict[str, Grade] | str:
    """The Judge's grade per check id, or the reason the reply cannot be used. Extra ids are ignored; the first of a
    repeated id counts."""
    parsed = parse_and_validate(text, JUDGE_SCHEMA)
    if not isinstance(parsed, Valid):
        return f"{parsed.path}: {parsed.message}"
    grades: dict[str, Grade] = {}
    for item in parsed.value["checks"]:
        grades.setdefault(item["id"], Grade(float(item["score"]), str(item.get("reason", ""))))
    missing = [c.id for c in task.rubric if c.id not in grades]
    if missing:
        return f"no score for check {missing[0]!r}"
    return {c.id: grades[c.id] for c in task.rubric}


# --------------------------------------------------------------------------- scoring (Req 2.5, 2.6)


def string_failures(answer: str, must_include: Iterable[str], must_not_include: Iterable[str]) -> tuple[str, ...]:
    """The string checks the answer fails, each as ``include: X`` or ``exclude: X``; case is ignored."""
    low = answer.casefold()
    return tuple(
        [f"include: {s}" for s in must_include if s.casefold() not in low]
        + [f"exclude: {s}" for s in must_not_include if s.casefold() in low]
    )


def score_task(task: EvalTask, grades: Mapping[str, Grade], failures: Sequence[str]) -> float:
    """``sum(weight * score) / sum(weight)`` over the rubric and the string checks (weight 1 each, scored 0 or 1)."""
    strings = len(task.must_include) + len(task.must_not_include)
    earned = sum(c.weight * grades[c.id].score for c in task.rubric) + (strings - len(failures))
    total = sum(c.weight for c in task.rubric) + strings
    return min(1.0, max(0.0, earned / total))


# --------------------------------------------------------------------------- results


@dataclass(frozen=True, slots=True)
class Tokens:
    input: int = 0
    output: int = 0
    total: int = 0

    def __add__(self, other: Tokens) -> Tokens:
        return Tokens(self.input + other.input, self.output + other.output, self.total + other.total)

    def to_dict(self) -> dict[str, int]:
        return {"input": self.input, "output": self.output, "total": self.total}


@dataclass(frozen=True, slots=True)
class Answer:
    """What a run produced for one task, before grading: the text (``None`` when there is none), status and cost."""

    text: str | None
    status: str
    tokens: Tokens
    llm_calls: int
    latency_ms: float | None
    error: str | None = None


def _int(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0


def _tokens(raw: Any) -> Tokens:
    if not isinstance(raw, dict):
        return Tokens()
    return Tokens(_int(raw.get("input_tokens")), _int(raw.get("output_tokens")), _int(raw.get("total_tokens")))


def is_terminal(body: Mapping[str, Any]) -> bool:
    return body.get("status") in _TERMINAL


def from_request_view(body: Mapping[str, Any], latency_ms: float | None) -> Answer:
    """An :class:`Answer` from the JSON of ``GET /v1/requests/{id}`` (Req 2.2, 2.7). Missing pieces count as 0.

    ``llm_calls`` is a lower bound: planning (1 plus ``replans``), each dispatched Job attempt, and the summarize call.
    """
    status = str(body.get("status", "Unknown"))
    final_raw = body.get("final_result")
    final: dict[str, Any] = final_raw if isinstance(final_raw, dict) else {}
    usage = body.get("token_usage")
    tokens = _tokens(usage.get("total") if isinstance(usage, dict) else None)
    transitions_raw = body.get("transitions")
    transitions: list[Any] = transitions_raw if isinstance(transitions_raw, list) else []
    dispatched = sum(1 for t in transitions if isinstance(t, dict) and t.get("to_state") == "Dispatched")
    summarized = 1 if _tokens(final.get("summarizer_usage")).total > 0 else 0
    calls = 1 + _int(body.get("replans")) + dispatched + summarized
    summary = final.get("summary")
    text = summary if status == "Completed" and isinstance(summary, str) and summary.strip() else None
    error = None if text is not None else str(final.get("error") or f"the Request ended {status} without an answer")
    return Answer(text, status, tokens, calls, latency_ms, error)


@dataclass(frozen=True, slots=True)
class TaskResult:
    task: EvalTask
    answer: Answer
    #: ``None`` when the Judge failed (Req 2.6).
    score: float | None
    grades: Mapping[str, Grade]
    failures: tuple[str, ...]
    judge_tokens: Tokens
    judge_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.task.id,
            "kind": self.task.kind,
            "status": self.answer.status,
            "score": self.score,
            "checks": [
                {"id": c.id, "weight": c.weight,
                 "score": self.grades[c.id].score if c.id in self.grades else None,
                 "reason": self.grades[c.id].reason if c.id in self.grades else None}
                for c in self.task.rubric
            ],
            "string_failures": list(self.failures),
            "tokens": self.answer.tokens.to_dict(),
            "llm_calls": self.answer.llm_calls,
            "latency_ms": self.answer.latency_ms,
            "judge_tokens": self.judge_tokens.to_dict(),
            "error": self.answer.error or self.judge_error,
        }


def unanswered(task: EvalTask, answer: Answer) -> TaskResult:
    """A task with no answer scores 0 without the Judge (Req 2.6)."""
    return TaskResult(task, answer, 0.0, {}, (), Tokens())


def graded(task: EvalTask, answer: Answer, verdict: dict[str, Grade] | str, judge_tokens: Tokens) -> TaskResult:
    """Combine an answer and the Judge's verdict (or its error) into a :class:`TaskResult`."""
    if isinstance(verdict, str) or answer.text is None:
        reason = verdict if isinstance(verdict, str) else "no answer"
        return TaskResult(task, answer, None, {}, (), judge_tokens, f"judge failed: {reason}")
    failures = string_failures(answer.text, task.must_include, task.must_not_include)
    return TaskResult(task, answer, score_task(task, verdict, failures), verdict, failures, judge_tokens)


# --------------------------------------------------------------------------- the report (Req 2.8)


def percentile(values: Sequence[float], p: float) -> float | None:
    """Nearest-rank percentile; ``None`` for no values."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p / 100 * len(ordered)) - 1)]


def _mean(values: Sequence[float]) -> float | None:
    return sum(values) / len(values) if values else None


@dataclass(frozen=True, slots=True)
class AnswerReport:
    results: tuple[TaskResult, ...]
    totals: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {"tasks": [r.to_dict() for r in self.results], "totals": dict(self.totals)}

    def passes(self, min_score: float) -> bool:
        """``mean_score`` reaches ``min_score``; a run that graded nothing never passes (Req 2.9)."""
        mean = self.totals["mean_score"]
        return mean is not None and mean >= min_score


def kind_totals(rows: Sequence[TaskResult]) -> dict[str, Any]:
    """The breakdown of one kind's rows (Phase 8 Req 18.3): score (an unanswered task scores 0), tokens, calls and
    latency."""
    scores = [r.score for r in rows if r.score is not None]
    latencies = [r.answer.latency_ms for r in rows if r.answer.text is not None and r.answer.latency_ms is not None]
    return {
        "tasks": len(rows),
        "answer_failures": sum(1 for r in rows if r.answer.text is None),
        "mean_score": _mean(scores),
        "mean_tokens": sum((r.answer.tokens for r in rows), Tokens()).total / len(rows),
        "mean_llm_calls": sum(r.answer.llm_calls for r in rows) / len(rows),
        "p50_latency_ms": percentile(latencies, 50),
        "p95_latency_ms": percentile(latencies, 95),
    }


def summarize(results: Iterable[TaskResult], mode: str) -> AnswerReport:
    """The totals of a run (Req 2.8). Refuses an empty run."""
    rows = tuple(results)
    if not rows:
        raise ValueError("cannot summarize an empty evaluation")
    scores = [r.score for r in rows if r.score is not None]
    by_kind = {
        kind: _mean([r.score for r in rows if r.task.kind == kind and r.score is not None])
        for kind in KINDS if any(r.task.kind == kind for r in rows)
    }
    latencies = [r.answer.latency_ms for r in rows if r.answer.text is not None and r.answer.latency_ms is not None]
    tokens = sum((r.answer.tokens for r in rows), Tokens())
    totals = {
        "mode": mode,
        "tasks": len(rows),
        "graded": len(scores),
        "judge_failures": sum(1 for r in rows if r.judge_error is not None),
        "answer_failures": sum(1 for r in rows if r.answer.text is None),
        "mean_score": _mean(scores),
        "mean_score_by_kind": by_kind,
        "by_kind": {kind: kind_totals([r for r in rows if r.task.kind == kind]) for kind in by_kind},
        "p50_latency_ms": percentile(latencies, 50),
        "p95_latency_ms": percentile(latencies, 95),
        "total_tokens": tokens.total,
        "mean_tokens": tokens.total / len(rows),
        "mean_llm_calls": sum(r.answer.llm_calls for r in rows) / len(rows),
        "judge_total_tokens": sum((r.judge_tokens for r in rows), Tokens()).total,
    }
    return AnswerReport(rows, totals)


__all__ = [
    "JUDGE_SCHEMA",
    "JUDGE_SYSTEM",
    "KINDS",
    "MAX_JUDGED_CHARS",
    "Answer",
    "AnswerReport",
    "Check",
    "EvalTask",
    "Grade",
    "TaskResult",
    "Tokens",
    "from_request_view",
    "graded",
    "is_terminal",
    "judge_messages",
    "inline_files",
    "kind_totals",
    "load_tasks",
    "parse_task",
    "percentile",
    "read_verdict",
    "render",
    "score_task",
    "select",
    "string_failures",
    "summarize",
    "unanswered",
]
