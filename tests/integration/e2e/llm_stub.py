"""Ollama-compatible fake LLM server for the end-to-end tests (task 19.4).

Runs inside a plain ``python:3.12-slim`` container (standard library only) and
answers the two endpoints the ``ollama`` Provider_Adapter uses:

- ``GET /api/tags``  -> 200, used by the agents' LLM health check.
- ``POST /api/chat`` -> a non-streaming chat reply.

Replies depend on the system prompt the agent sends:

- Planner: a valid Job_Plan JSON built from the "Advertised capabilities" list
  in the planning prompt. One job per advertised Capability; a ``summarize``
  job (when advertised) depends on every other job, so plans form a real DAG.
  Each instruction carries the original request text, so markers in the
  prompt reach the workers.
- Worker: plain text. A ``[[delay=N]]`` marker in the instruction makes the
  reply wait N seconds, which keeps a Job in flight for the cancel and
  takeover tests. A ``[[long=N]]`` marker makes the reply N characters long,
  ended by a ``<summary>`` block, so a Job that depends on it is handed the
  summary (Console v2 Phase C, das-trace-debug Req 10.1). A reply to a rework
  dispatch (one that carries the reviewer's feedback) says it was reworked.
- Reviewer: a pass, except for the first result of a ``[research]`` Job whose
  instruction carries ``[[rework-once]]``, which it sends back once.
- Anything else (the Summarizer): plain text naming the request.

Load tests: ``STUB_LATENCY_MS`` makes every chat answer take that long and ``STUB_FAILURE_RATE`` (0 to 1) turns that
fraction of them into an HTTP 500 (see ``Chaos``), so a load run measures DAS and not a provider. Both default to none,
and the health check is never affected.

No production code knows about this server: the agents just run the real
``ollama`` adapter against ``DAS__LLM__BASE_URL=http://llm-stub:11434``.
"""

from __future__ import annotations

import json
import os
import random
import re
import time
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LATENCY_ENV = "STUB_LATENCY_MS"
FAILURE_ENV = "STUB_FAILURE_RATE"
MAX_LATENCY_MS = 600_000.0

PLANNER_MARK = "You are the planner"
WORKER_MARK = "You are a worker agent"
REVIEWER_MARK = "You review one result"
DELAY_RE = re.compile(r"\[\[delay=(\d+(?:\.\d+)?)\]\]")
MAX_DELAY = 120.0
LONG_RE = re.compile(r"\[\[long=(\d+)\]\]")
MAX_LONG = 200_000
REWORK_ONCE = "[[rework-once]]"
#: The start of the part of a Worker prompt that carries the reviewer's feedback (das.worker.executor).
FEEDBACK_MARK = "A reviewer sent your previous result for this job back"
REWORKED = "(reworked after review)"
STUB_FEEDBACK = "stub reviewer: say that the result was checked again"


class Chaos:
    """What makes the stub behave like a provider under load (Phase 7 Req 4.5): every chat answer takes
    ``latency_ms`` first, and a fraction ``failure_rate`` of them is an HTTP 500 instead of an answer, which the ollama
    adapter treats as transient and retries. Both default to none. The health check (``/api/tags``) is never touched."""

    def __init__(self, latency_ms: float = 0.0, failure_rate: float = 0.0, rng: random.Random | None = None) -> None:
        if not 0 <= latency_ms <= MAX_LATENCY_MS:
            raise ValueError(f"{LATENCY_ENV} must be from 0 to {MAX_LATENCY_MS:g} milliseconds")
        if not 0 <= failure_rate <= 1:
            raise ValueError(f"{FAILURE_ENV} must be from 0 to 1")
        self.latency_s = latency_ms / 1000.0
        self.failure_rate = failure_rate
        self._rng = rng or random.Random()

    @classmethod
    def from_environment(cls, environ: Mapping[str, str]) -> Chaos:
        def number(name: str) -> float:
            raw = environ.get(name, "").strip()
            try:
                return float(raw) if raw else 0.0
            except ValueError:
                raise ValueError(f"{name} must be a number, not {raw!r}") from None

        return cls(number(LATENCY_ENV), number(FAILURE_ENV))

    def fails(self) -> bool:
        return self.failure_rate > 0 and self._rng.random() < self.failure_rate


def advertised_capabilities(text: str) -> list[str]:
    """Capabilities listed under "Advertised capabilities:" in the planning prompt."""
    m = re.search(r"Advertised capabilities:\n((?:- [^\n]+\n?)+)", text)
    if not m:
        return []
    # Phase 8 Req 8: a line may carry a Capability card, "- name: description"; the name never has a colon.
    return [line[2:].split(":", 1)[0].strip() for line in m.group(1).splitlines() if line.startswith("- ")]


def request_text(text: str) -> str:
    _, sep, rest = text.rpartition("\nRequest:\n")
    return rest.strip() if sep else ""


def build_plan(planning_prompt: str) -> dict:
    caps = advertised_capabilities(planning_prompt)
    req = request_text(planning_prompt) or "the request"
    jobs = []
    others = [c for c in caps if c != "summarize"]
    for i, cap in enumerate(others, start=1):
        jobs.append({"job_id": f"j{i}", "instruction": f"[{cap}] {req}", "capabilities": [cap]})
    if "summarize" in caps:
        jobs.append(
            {
                "job_id": f"j{len(jobs) + 1}",
                "instruction": f"[summarize] {req}",
                "capabilities": ["summarize"],
                "depends_on": [j["job_id"] for j in jobs],
            }
        )
    return {"jobs": jobs}


def review_reply(prompt: str) -> str:
    """A verdict for the reviewer's one user message (das.manager.reviewer.build_review_prompt)."""
    _, _, rest = prompt.partition("Instruction:\n")
    instruction, _, _ = rest.partition("\n\nChecks:")
    _, _, result = prompt.rpartition("Result:\n<<<\n")
    if instruction.startswith("[research]") and REWORK_ONCE in instruction and REWORKED not in result:
        return json.dumps({"verdict": "rework", "feedback": STUB_FEEDBACK})
    return json.dumps({"verdict": "pass", "feedback": ""})


def worker_reply(prompt: str) -> str:
    m = DELAY_RE.search(prompt)
    if m:
        time.sleep(min(float(m.group(1)), MAX_DELAY))
    first_line = prompt.splitlines()[1] if len(prompt.splitlines()) > 1 else prompt
    text = f"fake-llm worker output for: {first_line[:200]}"
    if FEEDBACK_MARK in prompt:
        text += f" {REWORKED}"
    long = LONG_RE.search(prompt)
    if long:
        size = min(int(long.group(1)), MAX_LONG)
        text = (text + "\n" + "lorem ipsum " * (size // 12 + 1))[:size]
        text += "\n<summary>A long stub result, shortened for the Jobs that depend on it.</summary>"
    return text


def reply_for(messages: list[dict]) -> str:
    system = next((m.get("content", "") for m in messages if m.get("role") == "system"), "")
    users = [m.get("content", "") for m in messages if m.get("role") == "user"]
    if system.startswith(PLANNER_MARK):
        # The first user message is the planning prompt; corrections reuse it.
        return json.dumps(build_plan(users[0] if users else ""))
    last = users[-1] if users else ""
    if system.startswith(WORKER_MARK):
        return worker_reply(last)
    if system.startswith(REVIEWER_MARK):
        return review_reply(last)
    return "fake-llm final answer combining the job results."


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    chaos = Chaos()  # replaced from the environment when the server starts

    def _send(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        if self.path == "/api/tags":
            self._send(200, {"models": [{"name": "fake-llm"}]})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        if self.path != "/api/chat":
            self._send(404, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length") or 0)
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            self._send(400, {"error": "invalid json"})
            return
        messages = body.get("messages") or []
        if self.chaos.latency_s:
            time.sleep(self.chaos.latency_s)
        if self.chaos.fails():  # a failing provider takes its time first, like a real one
            self._send(500, {"error": "stub failure (STUB_FAILURE_RATE)"})
            return
        content = reply_for(messages)
        prompt_chars = sum(len(m.get("content", "")) for m in messages)
        self._send(
            200,
            {
                "model": body.get("model", "fake-llm"),
                "message": {"role": "assistant", "content": content},
                "done": True,
                "prompt_eval_count": max(1, prompt_chars // 4),
                "eval_count": max(1, len(content) // 4),
            },
        )

    def log_message(self, fmt: str, *args: object) -> None:
        print(f"llm-stub {self.command} {self.path}", flush=True)


if __name__ == "__main__":
    Handler.chaos = Chaos.from_environment(os.environ)  # a bad value stops the stub, naming the variable
    ThreadingHTTPServer.daemon_threads = True
    ThreadingHTTPServer(("0.0.0.0", 11434), Handler).serve_forever()
