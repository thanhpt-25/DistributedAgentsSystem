"""The settings of Phase 8 Req 19 (long inputs reach every step): each loads from YAML or the environment, is checked
for range, and reaches the Manager."""

from __future__ import annotations

from pathlib import Path

import pytest

from das.errors import ConfigError
from das.manager.agent import ManagerSettings
from tests.unit.test_config_max_replans import load, manager_cfg


def with_section(section: str, **values: object) -> dict:
    return {**manager_cfg(), section: values}


def test_review_max_request_chars_defaults_to_400_000_and_reaches_the_manager(tmp_path: Path) -> None:
    assert ManagerSettings.from_config(load(tmp_path, manager_cfg())).review_request_chars == 400_000
    cfg = load(tmp_path, with_section("review", policy="final", max_request_chars=50_000))
    assert ManagerSettings.from_config(cfg).review_request_chars == 50_000
    env = load(tmp_path, manager_cfg(), {"DAS__REVIEW__MAX_REQUEST_CHARS": "120000"})
    assert ManagerSettings.from_config(env).review_request_chars == 120_000


@pytest.mark.parametrize("value", [999, 1_000_001])
def test_review_max_request_chars_out_of_range_names_the_field(tmp_path: Path, value: int) -> None:
    with pytest.raises(ConfigError) as info:
        load(tmp_path, with_section("review", max_request_chars=value))
    assert "review.max_request_chars" in info.value.fields
