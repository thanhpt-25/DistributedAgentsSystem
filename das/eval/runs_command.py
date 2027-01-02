"""Recording Answer_Reports as Eval_Runs (Console v2 Phase F2, das-quality Req 5).

``record_run`` sends one report to ``POST /v1/admin/eval-runs``; ``das eval-answers --record`` calls it after printing
the report, and ``das eval-runs import FILE...`` calls it for reports already on disk. The key is never printed, and
neither is anything of a report: only file names, run ids and the Gateway's error codes.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, TextIO

import httpx

from das.errors import EXIT_CONFIG_ERROR, EXIT_DEPENDENCY_UNREACHABLE, EXIT_GENERIC_FAILURE, EXIT_OK
from das.ops.evalruns import is_answer_report

RECORD_KEY_ENV: Final = "DAS_EVAL_RECORD_KEY"
RECORD_TIMEOUT: Final = 30.0
EVAL_RUNS_PATH: Final = "/v1/admin/eval-runs"


@dataclass(frozen=True)
class Recorded:
    """The outcome of one record: ``code`` is an exit code (0 stored or known, 2 refused, 4 unreachable)."""

    code: int
    run_id: str | None = None
    new: bool = False
    reason: str | None = None


def labels_of(report: Mapping[str, Any], task_set: str, commit: str | None, note: str | None) -> dict[str, str]:
    """The Run_Labels sent with a report (Req 5.1): the mode comes from the report itself."""
    labels = {"task_set": task_set, "mode": str(report["totals"]["mode"])}
    if commit:
        labels["commit"] = commit
    if note:
        labels["note"] = note
    return labels


def default_task_set(path: str) -> str:
    """A file name as a task set: lower case, and anything but letters, digits, ``.``, ``_`` and ``-`` as ``-``."""
    stem = "".join(c if c.isascii() and (c.isalnum() or c in "._-") else "-" for c in Path(path).stem.lower())
    stem = stem.lstrip("._-") or "eval"
    return stem[:64]


async def record_run(
    client: httpx.AsyncClient, report: Mapping[str, Any], labels: Mapping[str, str]
) -> Recorded:
    """POST one report; a refusal carries the Gateway's error code and path, never the body."""
    try:
        reply = await client.post(EVAL_RUNS_PATH, json={"report": dict(report), "labels": dict(labels)})
    except httpx.HTTPError as exc:
        return Recorded(EXIT_DEPENDENCY_UNREACHABLE, reason=f"the Gateway cannot be reached ({type(exc).__name__})")
    if reply.status_code in (200, 201):
        body = reply.json()
        return Recorded(EXIT_OK, run_id=str(body.get("id")), new=reply.status_code == 201)
    try:
        detail = reply.json()
    except ValueError:
        detail = {}
    code = detail.get("error") if isinstance(detail, dict) else None
    where = detail.get("path") if isinstance(detail, dict) else None
    reason = f"the Gateway refused the run: {reply.status_code}" + (f" {code}" if code else "")
    if where:
        reason += f" at {where}"
    return Recorded(EXIT_CONFIG_ERROR, reason=reason)


def gateway_client(
    gateway: str, key: str, transport: httpx.AsyncBaseTransport | None = None
) -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url=gateway, headers={"X-API-Key": key}, timeout=RECORD_TIMEOUT,
                             transport=transport)


def _gateway_url(value: str) -> str:
    from das.loadtest.command import _gateway_url as check

    return check(value)


def add_eval_runs_parser(sub: Any) -> None:
    """Register ``das eval-runs import`` on the CLI's subparsers."""
    runs = sub.add_parser("eval-runs", help="record Answer_Reports as Eval_Runs for the console's Quality page")
    actions = runs.add_subparsers(dest="eval_runs_action", required=True)
    imp = actions.add_parser(
        "import", help="record Answer_Report files in the order given",
        description=f"The Operator key comes from --key or ${RECORD_KEY_ENV}. Exit 0 when every Answer_Report was "
        "stored or already there, 1 when a file was skipped, 2 when the Gateway refused a run, 4 when it cannot be "
        "reached.",
    )
    imp.add_argument("files", nargs="+", metavar="FILE", help="Answer_Report JSON files")
    imp.add_argument("--gateway", required=True, type=_gateway_url, help="Gateway_API base URL")
    imp.add_argument("--key", help=f"Operator API key (default ${RECORD_KEY_ENV})")
    imp.add_argument("--task-set", help="task set of every file (default: the name of the file's directory)")
    imp.add_argument("--commit", help="commit the runs were made at (7 to 40 hexadecimal characters)")


def _load(path: str) -> dict[str, Any] | None:
    try:
        report = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return report if is_answer_report(report) else None


async def _import(
    args: argparse.Namespace, key: str, transport: httpx.AsyncBaseTransport | None, out: TextIO, err: TextIO
) -> int:
    code = EXIT_OK
    async with gateway_client(args.gateway, key, transport) as client:
        for path in args.files:
            report = _load(path)
            if report is None:
                print(f"das: skipped {path}: not an Answer_Report", file=err)
                code = max(code, EXIT_GENERIC_FAILURE)
                continue
            task_set = args.task_set or default_task_set(str(Path(path).resolve().parent))
            labels = labels_of(report, task_set, args.commit, Path(path).name[:200])
            done = await record_run(client, report, labels)
            if done.code != EXIT_OK:
                print(f"das: error: {path}: {done.reason}", file=err)
                return done.code
            print(f"{path}: {'stored' if done.new else 'already stored'} as {done.run_id}", file=out)
    return code


def eval_runs_main(
    args: argparse.Namespace,
    environ: Mapping[str, str],
    *,
    transport: httpx.AsyncBaseTransport | None = None,
    out: TextIO | None = None,
    err: TextIO | None = None,
) -> int:
    """Run ``das eval-runs import`` (Req 5.4 to 5.6)."""
    out = out if out is not None else sys.stdout
    err = err if err is not None else sys.stderr
    key = args.key or environ.get(RECORD_KEY_ENV)
    if not key:
        print(f"das: error: no API key: pass --key or set {RECORD_KEY_ENV}", file=err)
        return EXIT_CONFIG_ERROR
    return asyncio.run(_import(args, key, transport, out, err))


def record_after_answers(
    report: Mapping[str, Any], args: argparse.Namespace, key: str,
    transport: httpx.AsyncBaseTransport | None, err: TextIO,
) -> int:
    """``das eval-answers --record``: send the report just printed (Req 5.1 to 5.3); an exit code."""
    labels = labels_of(report, args.task_set or default_task_set(args.dataset), args.commit, args.note)

    async def go() -> Recorded:
        async with gateway_client(args.gateway, key, transport) as client:
            return await record_run(client, report, labels)

    done = asyncio.run(go())
    if done.code != EXIT_OK:
        print(f"das: error: the run was not recorded: {done.reason}", file=err)
        return done.code
    print(f"das: recorded as {done.run_id}" + ("" if done.new else " (already stored)"), file=err)
    return EXIT_OK


__all__ = [
    "RECORD_KEY_ENV",
    "Recorded",
    "add_eval_runs_parser",
    "default_task_set",
    "eval_runs_main",
    "labels_of",
    "record_after_answers",
    "record_run",
]
