"""``das eval-plans`` (Phase 6 Req 4.1, 4.3, 4.4) and ``das eval-answers`` (Phase 8 Req 2.1, 2.9).

``eval-plans`` runs the real Planner over a dataset and reports how it did. The exit code is 0 when the valid ratio and
the expectation ratio both reach ``--min-pass`` (default 0, so a run without a threshold never fails on quality), 1 when
either falls short, and 2 for a dataset or configuration that cannot be used, before a single LLM call is made.

``eval-answers`` gets an answer per task, through a running DAS (``--mode das``) or one direct completion
(``--mode single``), and grades it with the configured provider as the Judge. Exit 0 when ``mean_score`` reaches
``--min-score``, 1 when it falls short or nothing was graded, 2 for a dataset, option, key or configuration that cannot
be used, 4 when the Gateway cannot be reached. Both commands print their report as JSON on stdout and nothing else:
logs go to stderr.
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
from das.eval.plans import Case, CaseScore, DatasetError, load_dataset, run, summarize
from das.llm.factory import build_llm_provider
from das.llm.retry import LLMProvider
from das.manager.planner import Planner, PlannerConfig
from das.observability import configure_logging

#: The ratios did not reach ``--min-pass``.
EXIT_BELOW_THRESHOLD = 1
LOG_AGENT_ID = "eval-plans"


def min_pass_argument(value: str) -> float:
    """``--min-pass``: a ratio from 0 to 1."""
    try:
        ratio = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("must be a number from 0 to 1") from None
    if not 0.0 <= ratio <= 1.0:  # also false for NaN
        raise argparse.ArgumentTypeError("must be a number from 0 to 1")
    return ratio


async def _evaluate(
    provider: LLMProvider, cfg: PlannerConfig, cases: Sequence[Case], *, close: bool
) -> list[CaseScore]:
    try:
        return await run(Planner(provider), cfg, cases)
    finally:
        if close:  # only what this command opened; a provider handed in stays the caller's
            await provider.aclose()


def eval_plans_main(
    args: argparse.Namespace,
    environ: Mapping[str, str],
    *,
    fail: Callable[[BaseException], int],
    llm: LLMProvider | None = None,
    out: TextIO | None = None,
    err: TextIO | None = None,
) -> int:
    """Run the command; ``fail`` maps a configuration or provider-setup error to its exit code, as startup does."""
    out = out if out is not None else sys.stdout
    err = err if err is not None else sys.stderr
    configure_logging(LOG_AGENT_ID, level=args.log_level, stream=err)

    try:
        cases = load_dataset(args.dataset)
    except DatasetError as exc:
        print(f"das: error: {exc}", file=err)
        return EXIT_CONFIG_ERROR
    try:
        config = load_config(args.config, environ)
        provider = llm if llm is not None else build_llm_provider(config)
    except Exception as exc:  # noqa: BLE001 - mapped to an exit code
        return fail(exc)

    limits: Any = config.limits
    cfg = PlannerConfig(max_jobs=int(limits.max_jobs), planning_retries=int(limits.planning_retries))
    report = summarize(asyncio.run(_evaluate(provider, cfg, cases, close=llm is None)))
    print(json.dumps(report.to_dict(), indent=2), file=out)
    return EXIT_OK if report.passes(args.min_pass) else EXIT_BELOW_THRESHOLD


# --------------------------------------------------------------------------- eval-answers (Phase 8 Req 2)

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
    parser.add_argument("--only", action="append", default=[], metavar="ID", help="run only this task (repeatable)")
    parser.add_argument("--timeout", type=_positive, default=DEFAULT_REQUEST_TIMEOUT,
                        help=f"seconds to wait for one Request (default {DEFAULT_REQUEST_TIMEOUT:g})")
    parser.add_argument("--poll-interval", type=_positive, default=DEFAULT_POLL_INTERVAL,
                        help=f"seconds between polls (default {DEFAULT_POLL_INTERVAL:g})")
    parser.add_argument("--min-score", type=min_pass_argument, default=0.0,
                        help="mean score from 0 to 1 the run must reach (default 0)")
    parser.add_argument("--log-level", default="info", choices=log_levels, help="log level (logs go to stderr)")


def _today(clock: Clock) -> date:
    return datetime.fromtimestamp(clock.now(), UTC).date()


async def _run_answers(
    args: argparse.Namespace, tasks: Sequence[EvalTask], provider: LLMProvider, key: str | None, clock: Clock,
    transport: httpx.AsyncBaseTransport | None, today: date, err: TextIO,
) -> AnswerReport | int:
    if args.mode == "single":
        return summarize_answers(await evaluate(tasks, single_answerer(provider, clock), provider, today), "single")
    async with httpx.AsyncClient(
        base_url=args.gateway, headers={"X-API-Key": key or ""}, timeout=30, transport=transport
    ) as client:
        if not await gateway_reachable(client):
            print(f"das: error: the Gateway at {args.gateway} cannot be reached", file=err)
            return EXIT_DEPENDENCY_UNREACHABLE
        answer = das_answerer(client, clock, poll_interval=args.poll_interval, timeout=args.timeout)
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
    print(json.dumps(outcome.to_dict(), indent=2), file=out)
    return EXIT_OK if outcome.passes(args.min_score) else EXIT_BELOW_THRESHOLD


__all__ = [
    "EXIT_BELOW_THRESHOLD",
    "KEY_ENV",
    "add_eval_answers_parser",
    "eval_answers_main",
    "eval_plans_main",
    "min_pass_argument",
]
