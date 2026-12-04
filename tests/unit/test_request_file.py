"""The request as a file for sandboxed code (Phase 8 Req 19.6): ``run_python`` of a Job with the request text gets it
on standard input with the code, and a few lines write it to ``/scratch/request.txt`` (read-only) before the code runs.
Nothing is mounted and the container command is the one without it."""

from __future__ import annotations

import asyncio
import os
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from das.clock import FakeClock
from das.config.schema import ToolsConfig
from das.llm.base import ModelParams
from das.llm.retry import LLMProvider
from das.models.results import JobDispatchPayload
from das.sandbox.runner import MAX_DATA_BYTES, REQUEST_FILE, RunResult, program
from das.sandbox.tool import RUN_PYTHON_WITH_REQUEST
from das.tools.registry import build_registry
from das.tools.types import ToolCall
from das.worker.executor import JobExecutor, build_brief
from tests.unit.test_sandbox_runner import FakeProcess, Spawner, make
from tests.unit.test_worker_tools import ToolAdapter, turn

PARAMS = ModelParams(model="m", temperature=0.0, max_output_tokens=64)
REQUEST = "id,amount\n" + "".join(f"{n},{n * 3}\n" for n in range(20_000)) + "Ünïcode tail ✓\n"


def run_locally(code: str, data: str | None, path: Path) -> subprocess.CompletedProcess[bytes]:
    """Run :func:`program` with a real interpreter, the file redirected to ``path`` (no container here)."""
    stdin = program(code, data).replace(REQUEST_FILE.encode(), str(path).encode())
    return subprocess.run([sys.executable, "-I", "-"], input=stdin, capture_output=True, timeout=30)


def test_the_program_writes_the_request_read_only_and_runs_the_code_unchanged(tmp_path: Path) -> None:
    path = tmp_path / "request.txt"
    code = f"print(len(open({str(path)!r}, encoding='utf-8').read()), __name__)\n"
    done = run_locally(code, REQUEST, path)
    assert done.returncode == 0 and done.stdout.decode().split() == [str(len(REQUEST)), "__main__"]
    assert path.read_text(encoding="utf-8") == REQUEST
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o444


def test_without_request_text_the_program_is_the_code() -> None:
    assert program("print(1)") == program("print(1)", None) == b"print(1)"


def test_an_error_in_the_code_is_still_reported(tmp_path: Path) -> None:
    done = run_locally("x = 1\n1/0\n", "data", tmp_path / "request.txt")
    assert done.returncode == 1 and b"ZeroDivisionError" in done.stderr


async def test_the_runner_sends_it_on_stdin_with_exactly_the_same_container_command() -> None:
    plain, with_text = Spawner(FakeProcess(b"", 0)), Spawner(FakeProcess(b"", 0))
    await make(plain).run("print(1)")
    await make(with_text).run("print(1)", REQUEST)

    def strip(argv: tuple[str, ...]) -> list[str]:
        return [a for a in argv if not a.startswith("das-sbx-")]  # the container name is random

    assert strip(with_text.argv_of("run")) == strip(plain.argv_of("run"))
    assert not {"--mount", "-v", "--volume"} & set(with_text.argv_of("run"))
    assert with_text.run_process.stdin.data == program("print(1)", REQUEST)


async def test_a_request_over_the_cap_is_refused() -> None:
    with pytest.raises(ValueError, match="too large"):
        await make(Spawner(FakeProcess(b"", 0))).run("print(1)", "x" * (MAX_DATA_BYTES + 1))
    assert MAX_DATA_BYTES * 4 // 3 < 16 * 1024 * 1024  # what is written fits the 16m scratch


class TextRunner:
    def __init__(self) -> None:
        self.runs: list[tuple[str, Any]] = []

    async def run(self, code: str, request_text: str | None = None) -> RunResult:
        self.runs.append((code, request_text))
        return RunResult("ok", 0, "60000\n", False, 0.1)


def code_job(goal: str | None, request_text: str | None) -> JobDispatchPayload:
    return JobDispatchPayload(request_id="r", job_id="a", attempt=1, instruction="sum the amounts",
                              required_capabilities=["code-execution"], goal=goal, request_text=request_text)


async def execute(job: JobDispatchPayload, runner: TextRunner, adapter: ToolAdapter) -> Any:
    tools = build_registry(ToolsConfig(), FakeClock(), sandbox=runner)  # type: ignore[arg-type]
    executor = JobExecutor(LLMProvider(adapter, PARAMS, retry_count=0), "w", tools=tools)
    return await executor.execute(job, asyncio.Event())


async def test_a_code_job_runs_with_the_whole_request_and_its_brief_says_where_it_is() -> None:
    runner = TextRunner()
    adapter = ToolAdapter(turn("", ToolCall("c1", "run_python", {"code": "print(1)"})), turn("the sum is 60000"))
    result = await execute(code_job(REQUEST[:4_096], REQUEST), runner, adapter)
    assert result.status == "Succeeded" and result.content == "the sum is 60000"
    assert runner.runs == [("print(1)", REQUEST)]
    (first, offered, _), _ = adapter.tool_calls
    assert offered.count("run_python") == 1 and "read_request" in offered
    assert REQUEST_FILE in first[0].content  # type: ignore[union-attr]


async def test_when_the_goal_is_the_whole_request_the_file_is_the_goal() -> None:
    runner = TextRunner()
    adapter = ToolAdapter(turn("", ToolCall("c1", "run_python", {"code": "print(1)"})), turn("done"))
    await execute(code_job("a,b\n1,2\n", None), runner, adapter)
    assert runner.runs == [("print(1)", "a,b\n1,2\n")]


async def test_a_job_without_a_goal_gets_no_file() -> None:
    runner = TextRunner()
    adapter = ToolAdapter(turn("", ToolCall("c1", "run_python", {"code": "print(1)"})), turn("done"))
    await execute(code_job(None, None), runner, adapter)
    assert runner.runs == [("print(1)", None)]
    assert REQUEST_FILE not in (build_brief(code_job("g", None)) or "")
    assert REQUEST_FILE in RUN_PYTHON_WITH_REQUEST.description and "no network" in RUN_PYTHON_WITH_REQUEST.description
