"""Triage (das-agent-collaboration P2.3; Phase 8 Req 10, 17): the Planner may answer a one-step request with
``{"mode": "single", "capability": "<advertised>"}`` or ``{"mode": "direct"}`` instead of a Job_Plan.

Pure. Either reply becomes a plan of one final Job, ``answer``, so the Request runs like any other plan and no
Summarizer is called. A ``single`` Job's instruction is the Request prompt and a Worker runs it. A ``direct`` Job
(Req 17.1) carries a fixed instruction and ``direct=True``: the Manager answers it with one plain completion over the
Request prompt, so a ``direct`` reply has no length limit and carries no answer of the Planner's.
"""

from __future__ import annotations

import json
from typing import Any, Final

from das.models.plan import MAX_INSTRUCTION_LENGTH, JobPlan, PlannedJob
from das.plan.codec import strip_code_fences
from das.plan.validate import CheckFailure, CheckIssue

SINGLE_MODE: Final = "single"
DIRECT_MODE: Final = "direct"
#: The Job_ID of the one Job of a triaged plan.
SINGLE_JOB_ID: Final = "answer"
#: The instruction of a direct Job (Req 17.1); the Answerer reads the Request prompt, not this line.
DIRECT_INSTRUCTION: Final = "Answer the request directly and completely."


def direct_plan(advertised: frozenset[str]) -> JobPlan:
    """The one-Job plan of a ``direct`` reply (Req 17.1), also used by ``triage_fast`` (Req 17.5). Its Capability is
    any advertised one: it is recorded on the Job, but no Worker runs a direct Job."""
    job = PlannedJob(job_id=SINGLE_JOB_ID, instruction=DIRECT_INSTRUCTION, capabilities=[min(advertised)],
                     final=True, direct=True)
    return JobPlan(jobs=[job])


def _shape_problems(obj: dict[str, Any], prompt: str, advertised: frozenset[str]) -> list[str]:
    mode = obj.get("mode")
    if mode == DIRECT_MODE:
        extra = sorted(set(obj) - {"mode"})
        return [f"a direct reply is exactly {{\"mode\": \"direct\"}}, with no {extra}"] if extra else []
    if mode != SINGLE_MODE:
        return [f'mode must be "{SINGLE_MODE}" or "{DIRECT_MODE}", not {json.dumps(mode)}']
    extra = sorted(set(obj) - {"mode", "capability"})
    cap = obj.get("capability")
    problems = ([f"a single reply has only mode and capability, not {extra}"] if extra else []) + (
        [] if isinstance(cap, str) and cap in advertised
        else [f"capability {json.dumps(cap)} is not advertised (advertised: {sorted(advertised)})"]
    )
    if not prompt.strip() or len(prompt) > MAX_INSTRUCTION_LENGTH:
        problems.append(
            f"the request is longer than a job instruction may be ({MAX_INSTRUCTION_LENGTH} characters); plan it"
        )
    return problems


def single_plan(text: str, prompt: str, advertised: frozenset[str]) -> JobPlan | tuple[CheckIssue, ...] | None:
    """The one-Job plan of a ``single`` or ``direct`` reply, the ``triage`` issues of a bad one, or ``None`` for any
    other reply (a JSON object without a ``mode`` key, or not JSON at all), which is then validated as a Job_Plan."""
    try:
        obj = json.loads(strip_code_fences(text))
    except (json.JSONDecodeError, RecursionError):
        return None
    if not isinstance(obj, dict) or "mode" not in obj:
        return None
    problems = _shape_problems(obj, prompt, advertised)
    if problems:
        return tuple(CheckIssue(CheckFailure.TRIAGE, p) for p in problems)
    if obj["mode"] == DIRECT_MODE:
        return direct_plan(advertised)
    return JobPlan(jobs=[PlannedJob(job_id=SINGLE_JOB_ID, instruction=prompt, capabilities=[obj["capability"]],
                                    final=True)])


__all__ = ["DIRECT_INSTRUCTION", "DIRECT_MODE", "SINGLE_JOB_ID", "SINGLE_MODE", "direct_plan", "single_plan"]
