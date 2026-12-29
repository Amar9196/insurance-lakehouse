"""Champion promotion rules for the claim severity model. Pure functions, no MLflow or Spark."""
from __future__ import annotations

import math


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
    same_recipe: bool = False,
) -> bool:
    """Promote when the candidate is usable and better than the champion (or there is none).

    A non-finite candidate MAE (NaN or inf) is never promoted. A non-finite champion MAE counts as
    "no usable champion". A candidate must beat the baseline when one is given. With a champion
    the candidate needs a strictly lower cv_mae, except when `same_recipe` is True: the champion
    was re-scored on the same folds with the same hyperparameters, so the two tie by construction
    and the candidate is promoted to refresh the model on newer data.
    """
    if has_champion and champion_cv_mae is None:
        raise ValueError("champion_cv_mae is required when a champion exists")
    if not math.isfinite(new_cv_mae):
        return False
    if baseline_cv_mae is not None and new_cv_mae >= baseline_cv_mae:
        return False
    if not has_champion or not math.isfinite(champion_cv_mae):
        return True
    if same_recipe:
        return True
    return new_cv_mae < champion_cv_mae
