"""Triage (das-agent-collaboration P2.3; Phase 8 Req 10, 14): the Planner may answer a one-step request with
``{"mode": "single", "capability": "<advertised>"}`` or ``{"mode": "direct", "answer": "<the answer>"}`` instead of a
Job_Plan.

Pure. Either reply becomes a plan of one final Job, ``answer``, whose instruction is the Request prompt, so the Request
runs like any other plan and no Summarizer is called. A ``direct`` reply also carries the answer, which the Manager
applies as that Job's result (Req 14.2).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Final

from das.models.plan import MAX_INSTRUCTION_LENGTH, JobPlan, PlannedJob
from das.plan.codec import strip_code_fences
from das.plan.validate import CheckFailure, CheckIssue

SINGLE_MODE: Final = "single"
#: The Job_ID of the one Job of a triaged plan.
DIRECT_MODE: Final = "direct"
SINGLE_JOB_ID: Final = "answer"


@dataclass(frozen=True, slots=True)
class Triaged:
    """A ``direct`` reply (Req 14.2): the one-Job plan, and the answer to apply as its result."""

    plan: JobPlan
    answer: str


def _shape_problems(obj: dict[str, Any], advertised: frozenset[str]) -> list[str]:
    mode = obj.get("mode")
    if mode == DIRECT_MODE:
        extra = sorted(set(obj) - {"mode", "answer"})
        answer = obj.get("answer")
        return ([f"a direct reply has only mode and answer, not {extra}"] if extra else []) + (
            [] if isinstance(answer, str) and answer.strip() else ["a direct reply needs a non-empty answer"]
        )
    if mode != SINGLE_MODE:
        return [f'mode must be "{SINGLE_MODE}" or "{DIRECT_MODE}", not {json.dumps(mode)}']
    extra = sorted(set(obj) - {"mode", "capability"})
    cap = obj.get("capability")
    return ([f"a single reply has only mode and capability, not {extra}"] if extra else []) + (
        [] if isinstance(cap, str) and cap in advertised
        else [f"capability {json.dumps(cap)} is not advertised (advertised: {sorted(advertised)})"]
    )


def single_plan(
    text: str, prompt: str, advertised: frozenset[str]
) -> JobPlan | Triaged | tuple[CheckIssue, ...] | None:
    """The one-Job plan of a ``single`` reply, the plan and answer of a ``direct`` one, the ``triage`` issues of a bad
    one, or ``None`` for any other reply (a JSON object without a ``mode`` key, or not JSON at all), which is then
    validated as a Job_Plan."""
    try:
        obj = json.loads(strip_code_fences(text))
    except (json.JSONDecodeError, RecursionError):
        return None
    if not isinstance(obj, dict) or "mode" not in obj:
        return None
    problems = _shape_problems(obj, advertised)
    if not prompt.strip() or len(prompt) > MAX_INSTRUCTION_LENGTH:
        problems.append(
            f"the request is longer than a job instruction may be ({MAX_INSTRUCTION_LENGTH} characters); plan it"
        )
    if problems:
        return tuple(CheckIssue(CheckFailure.TRIAGE, p) for p in problems)
    # A direct answer's Job runs on a Worker only after a rework verdict (Req 14.3); any advertised Capability does.
    cap = obj["capability"] if obj["mode"] == SINGLE_MODE else min(advertised)
    plan = JobPlan(jobs=[PlannedJob(job_id=SINGLE_JOB_ID, instruction=prompt, capabilities=[cap], final=True)])
    return Triaged(plan, obj["answer"]) if obj["mode"] == DIRECT_MODE else plan


__all__ = ["DIRECT_MODE", "SINGLE_JOB_ID", "SINGLE_MODE", "Triaged", "single_plan"]
