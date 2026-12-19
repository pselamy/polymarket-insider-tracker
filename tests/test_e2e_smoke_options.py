"""Offline command-line authorization checks."""

import pytest
from scripts.e2e_smoke.options import parse_authorization


@pytest.mark.parametrize(
    "args", [[], ["--request-budget", "3500"], ["--authorization-reference", "approval"]]
)
def test_missing_arguments_are_refused(args: list[str]) -> None:
    with pytest.raises(SystemExit):
        parse_authorization(args)


def test_other_budget_is_refused() -> None:
    with pytest.raises(ValueError, match="3500"):
        parse_authorization(["--authorization-reference", "approval", "--request-budget", "3199"])


def test_authorized_default_duration() -> None:
    result = parse_authorization(
        ["--authorization-reference", "approval", "--request-budget", "3500"]
    )

    assert result.minutes == 30
