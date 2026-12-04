"""Reviewer properties (das-agent-collaboration P2.1; Phase 8 Req 9.11 to 9.13).

For any sequence of verdicts (pass, rework, fail, error) on a two-Job chain reviewed under policy ``all``, with
duplicate and stale verdicts mixed in and every in-flight attempt answered by its Worker:

- at most one rework: no Job is ever dispatched past attempt 2;
- a verdict applied a second time writes nothing;
- review usage is counted once per reviewed (job, attempt) and lands in the usage the budget is computed from.
"""

from __future__ import annotations

import dataclasses

from hypothesis import given
from hypothesis import strategies as st

from das.manager.machine import JobResultReceived, ReviewVerdict, RunReview
from das.models import JobState, TokenUsage
from das.models.usage import UsageRecord
from tests.unit.test_manager_machine import CFG, ctx, make_plan, of, res, run, snap

ALL = dataclasses.replace(CFG, review="all")
verdicts = st.lists(
    st.tuples(st.sampled_from(["pass", "rework", "fail", "error"]), st.sampled_from(["a", "b"]),
              st.sampled_from([0, 0, -1]), st.booleans(), st.integers(min_value=1, max_value=50)),
    max_size=12,
)


def review(job_id: str, attempt: int, kind: str, tokens: int) -> ReviewVerdict:
    rec = UsageRecord(operation="review", provider="p", model="m",
                      usage=TokenUsage(input_tokens=tokens, output_tokens=0, total_tokens=tokens))
    return ReviewVerdict(job_id, attempt, kind, f"fix {job_id}", rec)  # type: ignore[arg-type]


@given(verdicts)
def test_reviews_rework_at_most_once_are_idempotent_and_are_counted(steps) -> None:
    s = snap(make_plan(a=[], b=["a"]), {"a": JobState.DISPATCHED})
    accepted = 0
    max_attempt = 1
    for kind, job_id, delta, dup, tokens in steps:
        for jid, record in s.jobs.items():  # Workers answer every attempt that is out
            if record.state in (JobState.READY, JobState.DISPATCHED) and record.attempt >= 1 and (
                    (jid, record.attempt) not in s.results):
                max_attempt = max(max_attempt, record.attempt)
                s, _ = run(s, JobResultReceived(res(jid, record.attempt)), ctx(config=ALL))
        attempt = max(1, s.jobs[job_id].attempt + delta)
        event = review(job_id, attempt, kind, tokens)
        s, d = run(s, event, ctx(config=ALL))
        accepted += len(d.updates.usage)
        if dup:
            s, again = run(s, event, ctx(config=ALL))
            u = again.updates
            assert not (u.jobs or u.usage or u.timers_add or u.timers_remove or again.changes or of(again, RunReview))
    max_attempt = max([max_attempt, *(r.attempt for r in s.jobs.values())])
    assert max_attempt <= 2
    reviews = [u for u in s.usage if u.operation == "review"]
    assert len(reviews) == accepted
    assert len({(u.job_id, u.attempt) for u in reviews}) == len(reviews)
