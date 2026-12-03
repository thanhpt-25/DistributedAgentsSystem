"""Triage (das-agent-collaboration P2.3; Phase 8 Req 10): the Planner may answer a one-step request with
``{"mode": "single", "capability": "<advertised>"}`` instead of a Job_Plan.

Pure. Such a reply becomes a plan of one final Job, ``answer``, whose instruction is the Request prompt, so the Request
runs like any other plan and no Summarizer is called.
"""

from __future__ import annotations

import json
from typing import Final

from das.models.plan import MAX_INSTRUCTION_LENGTH, JobPlan, PlannedJob
from das.plan.codec import strip_code_fences
from das.plan.validate import CheckFailure, CheckIssue

SINGLE_MODE: Final = "single"
#: The Job_ID of the one Job of a triaged plan.
SINGLE_JOB_ID: Final = "answer"


def single_plan(text: str, prompt: str, advertised: frozenset[str]) -> JobPlan | tuple[CheckIssue, ...] | None:
    """The one-Job plan of a ``single`` reply, the ``triage`` issues of a bad one, or ``None`` for any other reply
    (a JSON object without a ``mode`` key, or not JSON at all), which is then validated as a Job_Plan."""
    try:
        obj = json.loads(strip_code_fences(text))
    except (json.JSONDecodeError, RecursionError):
        return None
    if not isinstance(obj, dict) or "mode" not in obj:
        return None
    problems: list[str] = []
    if obj.get("mode") != SINGLE_MODE:
        problems.append(f'mode must be "{SINGLE_MODE}", not {json.dumps(obj.get("mode"))}')
    extra = sorted(set(obj) - {"mode", "capability"})
    if extra:
        problems.append(f"a single reply has only mode and capability, not {extra}")
    cap = obj.get("capability")
    if not isinstance(cap, str) or cap not in advertised:
        problems.append(f"capability {json.dumps(cap)} is not advertised (advertised: {sorted(advertised)})")
    if not prompt.strip() or len(prompt) > MAX_INSTRUCTION_LENGTH:
        problems.append(
            f"the request is longer than a job instruction may be ({MAX_INSTRUCTION_LENGTH} characters); plan it"
        )
    if problems:
        return tuple(CheckIssue(CheckFailure.TRIAGE, p) for p in problems)
    assert isinstance(cap, str)
    return JobPlan(jobs=[PlannedJob(job_id=SINGLE_JOB_ID, instruction=prompt, capabilities=[cap], final=True)])


__all__ = ["SINGLE_JOB_ID", "SINGLE_MODE", "single_plan"]
