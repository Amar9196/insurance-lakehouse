"""Champion promotion rules for the claim severity model. Pure functions, no MLflow or Spark."""
from __future__ import annotations


def is_alias_not_found(exc: Exception) -> bool:
    """True only for MLflow's 'alias or model not found' error (RESOURCE_DOES_NOT_EXIST).

    Any other failure (auth, network, throttling) must propagate instead of being read as
    'no champion exists'.
    """
    return getattr(exc, "error_code", None) == "RESOURCE_DOES_NOT_EXIST"


def should_promote(
    new_cv_mae: float,
    champion_cv_mae: float | None,
    has_champion: bool,
    baseline_cv_mae: float | None = None,
) -> bool:
    """Promote when no champion exists, or when the candidate is strictly better.

    With a champion, the candidate must have a lower cv_mae than the champion's own cv_mae and,
    when a baseline is given, a lower cv_mae than the baseline.
    """
    if not has_champion:
        return True
    if champion_cv_mae is None:
        raise ValueError("champion_cv_mae is required when a champion exists")
    if baseline_cv_mae is not None and new_cv_mae >= baseline_cv_mae:
        return False
    return new_cv_mae < champion_cv_mae
