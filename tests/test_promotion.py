import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ml" / "claim_severity"))
from promotion import is_alias_not_found, should_promote  # noqa: E402


def test_promotes_when_no_champion():
    assert should_promote(9.0, None, False) is True


def test_promotes_when_strictly_better_than_champion():
    assert should_promote(4.0, 5.0, True, baseline_cv_mae=8.0) is True


def test_does_not_replace_better_champion():
    assert should_promote(6.0, 5.0, True, baseline_cv_mae=8.0) is False


def test_equal_to_champion_is_not_promoted():
    assert should_promote(5.0, 5.0, True) is False


def test_must_beat_baseline_even_if_better_than_champion():
    assert should_promote(9.0, 10.0, True, baseline_cv_mae=8.0) is False


@pytest.mark.parametrize("bad", [float("nan"), float("inf")])
def test_non_finite_candidate_is_never_promoted(bad):
    assert should_promote(bad, None, False) is False
    assert should_promote(bad, 5.0, True, baseline_cv_mae=8.0) is False
    assert should_promote(bad, float("nan"), True) is False


@pytest.mark.parametrize("bad", [float("nan"), float("inf")])
def test_non_finite_champion_counts_as_no_usable_champion(bad):
    assert should_promote(4.0, bad, True, baseline_cv_mae=8.0) is True
    assert should_promote(9.0, bad, True, baseline_cv_mae=8.0) is False


def test_same_recipe_tie_promotes_when_it_beats_baseline():
    assert should_promote(5.0, 5.0, True, baseline_cv_mae=8.0, same_recipe=True) is True
    assert should_promote(5.0, 5.0, True, baseline_cv_mae=4.0, same_recipe=True) is False
    assert should_promote(float("nan"), 5.0, True, same_recipe=True) is False


def test_champion_without_mae_is_an_error():
    with pytest.raises(ValueError):
        should_promote(4.0, None, True)


class _Err(Exception):
    def __init__(self, code):
        self.error_code = code


def test_only_not_found_counts_as_missing_alias():
    assert is_alias_not_found(_Err("RESOURCE_DOES_NOT_EXIST")) is True
    assert is_alias_not_found(_Err("PERMISSION_DENIED")) is False
    assert is_alias_not_found(RuntimeError("network")) is False
