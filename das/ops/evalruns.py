"""Eval_Runs (Console v2 Phase F2, das-quality Req 3 and 4): the pure part.

An Eval_Run is one Answer_Report of ``das eval-answers`` (das-agent-collaboration Req 2.7, 2.8) with its Run_Labels.
This module checks a body, serializes the report once, computes its digest and the summary the list shows. It does no
I/O and never logs: a report holds the Judge's reasons, which are model text (Req 11.4).
"""

from __future__ import annotations

import hashlib
import json
import re
import secrets
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

__all__ = [
    "KEEP",
    "MAX_BODY_BYTES",
    "MAX_REPORT_BYTES",
    "SUMMARY_TOTALS",
    "InvalidRun",
    "PreparedRun",
    "ReportTooLarge",
    "MODES",
    "is_answer_report",
    "iso_ms",
    "is_run_id",
    "new_run_id",
    "prepare",
    "summary_view",
]

#: Req 3.4: a report over 128 KB as stored is refused (the largest in docs/benchmarks/ is 47 KB).
MAX_REPORT_BYTES: Final = 128 * 1024
#: The body is the report plus a few labels.
MAX_BODY_BYTES: Final = MAX_REPORT_BYTES + 4 * 1024
#: Req 3.5: at most this many Eval_Runs are kept.
KEEP: Final = 200
MODES: Final = ("das", "single")
#: Req 4.2: the totals an Eval_Run_Summary carries; one missing from an older report is ``null``.
SUMMARY_TOTALS: Final = (
    "tasks", "graded", "answer_failures", "judge_failures", "mean_score", "mean_score_by_kind", "total_tokens",
    "mean_llm_calls", "p50_latency_ms", "p95_latency_ms",
)
MAX_NOTE_CHARS: Final = 200
_TASK_SET_RE: Final = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
_COMMIT_RE: Final = re.compile(r"[0-9a-f]{7,40}")
_RUN_ID_RE: Final = re.compile(r"er_[0-9a-f]{16}")


class InvalidRun(ValueError):
    """The body is not a report with valid labels; ``path`` names the first problem, never a value (Req 3.2)."""

    def __init__(self, path: str) -> None:
        super().__init__(path)
        self.path = path


class ReportTooLarge(ValueError):
    """The report is over :data:`MAX_REPORT_BYTES` as stored (Req 3.4)."""


@dataclass(frozen=True)
class PreparedRun:
    """What the Gateway stores: the report bytes as the script keeps them, the digest and the meta JSON."""

    report: str
    digest: str
    labels: dict[str, str]
    meta: dict[str, Any]


def new_run_id() -> str:
    return "er_" + secrets.token_hex(8)


def is_run_id(value: str) -> bool:
    return _RUN_ID_RE.fullmatch(value) is not None


def is_answer_report(report: Any) -> bool:
    """A non-empty ``tasks`` list of objects with ``id`` and ``kind``, and ``totals.mode`` of ``das`` or ``single``."""
    try:
        _check_report(report)
    except InvalidRun:
        return False
    return True


def _check_report(report: Any) -> None:
    if not isinstance(report, dict):
        raise InvalidRun("report")
    tasks = report.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        raise InvalidRun("report.tasks")
    for i, task in enumerate(tasks):
        if not isinstance(task, dict):
            raise InvalidRun(f"report.tasks[{i}]")
        for field in ("id", "kind"):
            if not isinstance(task.get(field), str) or not task[field]:
                raise InvalidRun(f"report.tasks[{i}].{field}")
    totals = report.get("totals")
    if not isinstance(totals, dict):
        raise InvalidRun("report.totals")
    if totals.get("mode") not in MODES:
        raise InvalidRun("report.totals.mode")


def _labels(raw: Any, mode: str) -> dict[str, str]:
    """Req 3.3: ``task_set``, ``mode`` (equal to the report's), optional ``commit`` and ``note``; others ignored."""
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise InvalidRun("labels")
    task_set = raw.get("task_set")
    if not isinstance(task_set, str) or _TASK_SET_RE.fullmatch(task_set) is None:
        raise InvalidRun("labels.task_set")
    given_mode = raw.get("mode", mode)
    if given_mode != mode:
        raise InvalidRun("labels.mode")
    labels = {"task_set": task_set, "mode": mode}
    commit = raw.get("commit")
    if commit is not None:
        if not isinstance(commit, str) or _COMMIT_RE.fullmatch(commit) is None:
            raise InvalidRun("labels.commit")
        labels["commit"] = commit
    note = raw.get("note")
    if note is not None:
        if not isinstance(note, str) or len(note) > MAX_NOTE_CHARS:
            raise InvalidRun("labels.note")
        if note:
            labels["note"] = note
    return labels


def _summary(totals: Mapping[str, Any]) -> dict[str, Any]:
    return {name: totals.get(name) for name in SUMMARY_TOTALS}


def prepare(body: Any, run_id: str) -> PreparedRun:
    """Check ``{report, labels}`` and build what the script stores (Req 3.2 to 3.4, 3.6, 4.2).

    The report is serialized once, compactly; Python keeps every float as it was parsed, so the stored bytes read back
    with the same scores (Req 3.7). The digest covers the report and the labels, so the same run recorded twice has
    one digest.
    """
    if not isinstance(body, dict):
        raise InvalidRun("body")
    report = body.get("report")
    _check_report(report)
    assert isinstance(report, dict)
    labels = _labels(body.get("labels"), report["totals"]["mode"])
    text = json.dumps(report, ensure_ascii=False, separators=(",", ":"))
    size = len(text.encode("utf-8"))
    if size > MAX_REPORT_BYTES:
        raise ReportTooLarge(str(size))
    canonical = json.dumps(labels, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(text.encode("utf-8") + b"\n" + canonical.encode("utf-8")).hexdigest()
    meta = {"id": run_id, "labels": labels, "bytes": size, **_summary(report["totals"])}
    return PreparedRun(report=text, digest=digest, labels=labels, meta=meta)


def iso_ms(ms: int) -> str:
    """Epoch ms as ISO 8601 UTC with milliseconds, as the other admin routes write times."""
    return datetime.fromtimestamp(ms / 1000, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def summary_view(meta_json: str, at_ms: int) -> dict[str, Any]:
    """The Eval_Run_Summary of a stored run (Req 4.2): the meta with ``recorded_at``."""
    meta = json.loads(meta_json)
    view = {"id": meta.get("id"), "labels": meta.get("labels") or {}, "recorded_at": iso_ms(int(at_ms)),
            "bytes": meta.get("bytes")}
    view.update({name: meta.get(name) for name in SUMMARY_TOTALS})
    return view
