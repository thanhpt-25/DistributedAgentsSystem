"""Phase 8 Req 20.1, Worker escalation: a replan after ``tool_rounds_exceeded`` names where to send the work."""

from __future__ import annotations

from das.manager.planner import build_replan_prompt, escalation_rule
from das.models.plan import PlannedJob
from das.plan.replan import FailedJob, ReplanContext

JOB = PlannedJob(job_id="loan", instruction="amortize", capabilities=["research"])


def _context(error: str | None) -> ReplanContext:
    return ReplanContext(succeeded=(), failed=(FailedJob(job=JOB, error=error),))


def test_code_execution_is_named_when_a_job_ran_out_of_tool_rounds_and_it_is_advertised() -> None:
    caps = frozenset({"research", "code-execution"})
    rule = escalation_rule(caps, _context("tool_rounds_exceeded"))
    assert "requires code-execution" in rule
    assert rule in build_replan_prompt("x", caps, 5, _context("tool_rounds_exceeded"))


def test_without_code_execution_the_work_is_split() -> None:
    assert "Split its work" in escalation_rule(frozenset({"research"}), _context("tool_rounds_exceeded"))


def test_other_failures_add_nothing() -> None:
    caps = frozenset({"research", "code-execution"})
    for error in (None, "job_timeout", "llm_error: rate limited"):
        assert escalation_rule(caps, _context(error)) == ""
    assert escalation_rule(caps, ReplanContext(succeeded=(), failed=())) == ""
