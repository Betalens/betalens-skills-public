from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest


PATH = Path(__file__).parents[1] / "scripts/database_acceptance/review_image_trend_training.py"
SPEC = importlib.util.spec_from_file_location("image_trend_review", PATH)
review = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(review)


def test_binary_diagnostics_use_observed_labels_and_correct_auc():
    frame = pd.DataFrame({"label": [0., 0., 1., 1., np.nan], "probability": [.1, .4, .35, .8, .99]})
    result = review.classification_metrics(frame)
    assert result["observations"] == 4
    assert result["auc"] == pytest.approx(.75)
    assert result["accuracy_at_0_5"] == pytest.approx(.75)
    expected = -np.mean(np.log([.9, .6, .35, .8]))
    assert result["log_loss"] == pytest.approx(expected)
    assert review.classification_metrics(frame.assign(probability=.5))["auc"] == pytest.approx(.5)


def fixture_section():
    return pd.DataFrame({"signal_date": pd.Timestamp("2026-11-06"),
        "execution_date": pd.Timestamp("2026-11-09"), "available_at": pd.Timestamp("2026-11-07"),
        "model_year": 2026, "code": [f"{600000 + i:06d}.SH" for i in range(21)],
        "probability": .5, "label": np.arange(21) % 2, "return_20": np.linspace(-.2, .2, 21)})


def test_target_weights_follow_native_tie_and_equal_count_contract_without_labels():
    frame = fixture_section()
    result = review.target_section(frame)
    selected = result[result.target_weight.gt(0)]
    assert set(selected.code) == {"600019.SH", "600020.SH"}
    np.testing.assert_allclose(selected.target_weight, .5)
    assert result.target_weight.sum() == pytest.approx(1.)
    assert set(result.decile) == set(range(1, 11))
    changed = frame.assign(label=1 - frame.label, return_20=-frame.return_20)
    pd.testing.assert_frame_equal(result, review.target_section(changed.sample(frac=1, random_state=7)))


def test_target_section_rejects_late_inputs():
    frame = fixture_section()
    frame.loc[0, "available_at"] = pd.Timestamp("2026-11-10")
    with pytest.raises(ValueError, match="unavailable"):
        review.target_section(frame)


def test_daily_rank_diagnostics_preserve_dates_without_future_labels():
    frame = pd.DataFrame({"signal_date": [pd.Timestamp("2026-10-01")] * 3 + [pd.Timestamp("2026-11-06")] * 3,
        "model_year": 2026, "probability": [.1, .2, .3, .1, .2, .3],
        "return_20": [.1, .3, .2, np.nan, np.nan, np.nan]})
    result = review.daily_diagnostics(frame)
    assert result.loc[0, "rank_ic"] == pytest.approx(.5)
    assert result.loc[1, "n"] == 0
    assert pd.isna(result.loc[1, "rank_ic"])
