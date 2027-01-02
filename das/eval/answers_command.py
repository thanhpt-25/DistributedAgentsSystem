"""``das eval-answers`` (Phase 8 Req 2.1, 2.9): answer a task set and grade the answers.

Each task is answered through a running DAS (``--mode das``) or by one direct completion (``--mode single``), and graded
with the configured provider as the Judge. The report is JSON on stdout and nothing else: logs go to stderr. Exit 0 when
``mean_score`` reaches ``--min-score``, 1 when it falls short or nothing was graded, 2 for a dataset, option, key or
configuration that cannot be used, 4 when the Gateway cannot be reached.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any, TextIO

import httpx

from das.clock import Clock, SystemClock
from das.config import load_config
from das.errors import EXIT_CONFIG_ERROR, EXIT_DEPENDENCY_UNREACHABLE, EXIT_OK
from das.eval.answers import AnswerReport, EvalTask, load_tasks, select
from das.eval.answers import summarize as summarize_answers
from das.eval.answers_run import (
    DEFAULT_POLL_INTERVAL,
    DEFAULT_REQUEST_TIMEOUT,
    GatewayRefusedKey,
    das_answerer,
    evaluate,
    gateway_reachable,
    single_answerer,
)
from das.eval.command import EXIT_BELOW_THRESHOLD, min_pass_argument
from das.eval.plans import DatasetError
from das.eval.runs_command import RECORD_KEY_ENV, record_after_answers
from das.llm.factory import build_llm_provider
from das.llm.retry import LLMProvider
from das.observability import configure_logging

KEY_ENV = "DAS_EVAL_KEY"
ANSWERS_LOG_AGENT_ID = "eval-answers"


def _positive(value: str) -> float:
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("must be a number above 0") from None
    if not number > 0:  # also false for NaN
        raise argparse.ArgumentTypeError("must be a number above 0")
    return number


def _gateway_url(value: str) -> str:
    from das.loadtest.command import _gateway_url as check

    return check(value)


def add_eval_answers_parser(sub: Any, log_levels: Sequence[str]) -> None:
    """Register ``das eval-answers`` on the CLI's subparsers."""
    parser = sub.add_parser(
        "eval-answers",
        help="answer a dataset of tasks through DAS or one direct completion, and grade the answers",
        description=f"Prints a JSON report on stdout. The API key (--mode das) comes from --key or ${KEY_ENV}. Exit 0 "
        "when mean_score reaches --min-score, 1 when it falls short or nothing was graded, 2 for a dataset, option, "
        "key or configuration that cannot be used, 4 when the Gateway cannot be reached.",
    )
    parser.add_argument("--config", required=True, help="Agent_Config YAML whose llm section is the Judge (and the "
                        "answering model in --mode single)")
    parser.add_argument("--dataset", required=True, help="path to the JSON Lines task set")
    parser.add_argument("--mode", choices=("das", "single"), default="das", help="das (default) or single")
    parser.add_argument("--gateway", type=_gateway_url, help="Gateway_API base URL (--mode das)")
    parser.add_argument("--key", help=f"client API key (--mode das; default ${KEY_ENV})")
    parser.add_argument("--review", choices=("off", "final", "all"),
                        help="the Requests' review policy (--mode das; default: the Manager's)")
    parser.add_argument("--single-date", action=argparse.BooleanOptionalAction, default=True,
                        help="give today's date in the system prompt (--mode single; default on)")
    parser.add_argument("--only", action="append", default=[], metavar="ID", help="run only this task (repeatable)")
    parser.add_argument("--timeout", type=_positive, default=DEFAULT_REQUEST_TIMEOUT,
                        help=f"seconds to wait for one Request (default {DEFAULT_REQUEST_TIMEOUT:g})")
    parser.add_argument("--poll-interval", type=_positive, default=DEFAULT_POLL_INTERVAL,
                        help=f"seconds between polls (default {DEFAULT_POLL_INTERVAL:g})")
    parser.add_argument("--min-score", type=min_pass_argument, default=0.0,
                        help="mean score from 0 to 1 the run must reach (default 0)")
    parser.add_argument("--log-level", default="info", choices=log_levels, help="log level (logs go to stderr)")
    # Console v2 Phase F2 (das-quality Req 5.1 to 5.3): store the report as an Eval_Run for the Quality page.
    parser.add_argument("--record", action="store_true",
                        help="after printing the report, record it on --gateway (needs an Operator key)")
    parser.add_argument("--record-key",
                        help=f"Operator key for --record (default ${RECORD_KEY_ENV}, else the run's key)")
    parser.add_argument("--task-set", help="task set label for --record (default: the dataset's file name)")
    parser.add_argument("--commit", help="commit label for --record (7 to 40 hexadecimal characters)")
    parser.add_argument("--note", help="note for --record (at most 200 characters)")


def _today(clock: Clock) -> date:
    return datetime.fromtimestamp(clock.now(), UTC).date()


async def _run_answers(
    args: argparse.Namespace, tasks: Sequence[EvalTask], provider: LLMProvider, key: str | None, clock: Clock,
    transport: httpx.AsyncBaseTransport | None, today: date, err: TextIO,
) -> AnswerReport | int:
    if args.mode == "single":
        single = single_answerer(provider, clock, today if args.single_date else None)  # Phase 8 Req 15.1
        return summarize_answers(await evaluate(tasks, single, provider, today), "single")
    async with httpx.AsyncClient(
        base_url=args.gateway, headers={"X-API-Key": key or ""}, timeout=30, transport=transport
    ) as client:
        if not await gateway_reachable(client):
            print(f"das: error: the Gateway at {args.gateway} cannot be reached", file=err)
            return EXIT_DEPENDENCY_UNREACHABLE
        answer = das_answerer(client, clock, poll_interval=args.poll_interval, timeout=args.timeout,
                              review=args.review)
        try:
            return summarize_answers(await evaluate(tasks, answer, provider, today), "das")
        except GatewayRefusedKey as exc:
            print(f"das: error: {exc}", file=err)
            return EXIT_CONFIG_ERROR


def eval_answers_main(
    args: argparse.Namespace,
    environ: Mapping[str, str],
    *,
    fail: Callable[[BaseException], int],
    llm: LLMProvider | None = None,
    clock: Clock | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    out: TextIO | None = None,
    err: TextIO | None = None,
) -> int:
    """Run ``das eval-answers``. ``llm``, ``clock`` and ``transport`` are test seams; the key is never printed."""
    out = out if out is not None else sys.stdout
    err = err if err is not None else sys.stderr
    configure_logging(ANSWERS_LOG_AGENT_ID, level=args.log_level, stream=err)
    clock = clock if clock is not None else SystemClock()

    try:
        tasks = select(load_tasks(args.dataset), args.only)
    except DatasetError as exc:
        print(f"das: error: {exc}", file=err)
        return EXIT_CONFIG_ERROR
    key = args.key or environ.get(KEY_ENV)
    if args.mode == "das" and not args.gateway:
        print("das: error: --mode das needs --gateway", file=err)
        return EXIT_CONFIG_ERROR
    if args.mode == "das" and not key:
        print(f"das: error: no API key: pass --key or set {KEY_ENV}", file=err)
        return EXIT_CONFIG_ERROR
    record_key = args.record_key or environ.get(RECORD_KEY_ENV) or key
    if args.record and not args.gateway:
        print("das: error: --record needs --gateway", file=err)
        return EXIT_CONFIG_ERROR
    if args.record and not record_key:
        print(f"das: error: no key to record with: pass --record-key or set {RECORD_KEY_ENV}", file=err)
        return EXIT_CONFIG_ERROR
    try:
        provider = llm if llm is not None else build_llm_provider(load_config(args.config, environ))
    except Exception as exc:  # noqa: BLE001 - mapped to an exit code
        return fail(exc)

    async def go() -> AnswerReport | int:
        try:
            return await _run_answers(args, tasks, provider, key, clock, transport, _today(clock), err)
        finally:
            if llm is None:
                await provider.aclose()

    outcome = asyncio.run(go())
    if isinstance(outcome, int):
        return outcome
    report = outcome.to_dict()
    print(json.dumps(report, indent=2), file=out)
    if args.record and record_key:  # Req 5.3: the report is printed first; a failed record decides the exit code
        recorded = record_after_answers(report, args, record_key, transport, err)
        if recorded != EXIT_OK:
            return recorded
    return EXIT_OK if outcome.passes(args.min_score) else EXIT_BELOW_THRESHOLD


__all__ = ["KEY_ENV", "add_eval_answers_parser", "eval_answers_main"]
