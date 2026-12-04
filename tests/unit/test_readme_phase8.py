"""The README documents ``das eval-answers`` truthfully (das-agent-collaboration task 2.5; Phase 8 Req 4.4).

Mechanical checks only, like the Phase 6 and 7 README tests: the command examples parse with the real CLI parser, the
dataset example parses with the real task parser, the numbers and paths it names match the repository, and the exit
codes and key variable are the ones the code uses."""

from __future__ import annotations

import re
import shlex
from collections import Counter
from pathlib import Path

from das.cli import build_parser
from das.errors import EXIT_CONFIG_ERROR, EXIT_DEPENDENCY_UNREACHABLE
from das.eval.answers import KINDS, load_tasks, parse_task
from das.eval.answers_command import KEY_ENV
from das.eval.command import EXIT_BELOW_THRESHOLD
from tests.unit.docs_text import user_docs

ROOT = Path(__file__).resolve().parents[2]
README = user_docs()  # README.md plus the guides under docs/ (see tests/unit/docs_text.py)
FENCE = re.compile(r"^```(?P<lang>[\w-]*)[^\n]*\n(?P<body>.*?)^```", re.MULTILINE | re.DOTALL)


def phase8() -> str:
    heading = r"^## Agents that work together \(Phase 8[^\n]*\n"
    match = re.search(heading + r"(.*?)(?=^#{1,2} |\Z)", README, re.MULTILINE | re.DOTALL)
    return match.group(1) if match else ""


PHASE8 = phase8()


def blocks(language: str) -> list[str]:
    return [m["body"] for m in FENCE.finditer(PHASE8) if m["lang"] == language]


def test_the_section_exists_and_names_the_spec_and_dataset() -> None:
    assert PHASE8, "README has no 'Agents that work together (Phase 8' section"
    for path in (".kiro/specs/das-agent-collaboration/", "tests/eval/answers.jsonl"):
        assert f"`{path}`" in PHASE8 and (ROOT / path).exists()


def test_every_command_example_parses() -> None:
    commands = [line for body in blocks("bash") for line in body.splitlines() if "das eval-answers" in line]
    assert len(commands) >= 2
    for line in commands:
        argv = shlex.split(line)
        argv = argv[argv.index("das") + 1:]
        assert build_parser().parse_args(argv).command == "eval-answers"


def test_the_dataset_example_parses() -> None:
    lines = [line for body in blocks("jsonl") for line in body.splitlines() if line.strip()]
    assert lines
    for number, line in enumerate(lines, start=1):
        parse_task(line, number)


def test_the_task_count_and_kinds_match_the_checked_in_set() -> None:
    tasks = load_tasks(ROOT / "tests" / "eval" / "answers.jsonl")
    assert f"has {len(tasks)} tasks" in PHASE8
    hard = load_tasks(ROOT / "tests" / "eval" / "hard.jsonl")  # Phase 8 Req 18
    assert f"`tests/eval/hard.jsonl` ({len(hard)} tasks)" in PHASE8
    assert set(Counter(t.kind for t in tasks)) | set(Counter(t.kind for t in hard)) == set(KINDS)
    for kind in KINDS:
        assert f"`{kind}`" in PHASE8


def test_exit_codes_and_key_variable_match_the_code() -> None:
    for code in (0, EXIT_BELOW_THRESHOLD, EXIT_CONFIG_ERROR, EXIT_DEPENDENCY_UNREACHABLE):
        assert f"**{code}**" in PHASE8
    assert f"`{KEY_ENV}`" in PHASE8 and "never printed" in PHASE8
