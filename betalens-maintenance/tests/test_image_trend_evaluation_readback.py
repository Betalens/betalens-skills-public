"""Archive readback must match executed NAV and retain the zero-cost contract."""
import importlib.util
from pathlib import Path
import sys

import pandas as pd
import pytest

from factor_runtime.image_trend.artifacts import manifest

TOOLS = Path(__file__).parents[1] / "scripts/database_acceptance"
sys.path.insert(0, str(TOOLS))
spec = importlib.util.spec_from_file_location("image_trend_evaluation_readback", TOOLS / "verify_image_trend_evaluation.py")
readback = importlib.util.module_from_spec(spec)
spec.loader.exec_module(readback)


def sample(tmp_path):
    nav = pd.Series([1., 1.05, 1.01], index=pd.bdate_range("2020-01-01", periods=3), name="nav")
    nav.to_frame().to_parquet(tmp_path / "executed_nav.parquet")
    export = {"status": "saved", "experiment_id": "archived"}
    frozen = manifest(tmp_path, "experiment", experiment_export=export)
    portfolio = {"output_dir": str(tmp_path), "artifact_hash": frozen["hash"],
        "experiment_export": export, "single_sided_cost_bps": 0,
        "factor": "probability", "universe": "all_eligible"}
    record = {"factor_id": "cnn", "config": {"run": {"ftc": 0., "ptc": 0.}},
        "metadata": {"data_sources": {"image_trend_execution_audit": {
            "prices_match": True, "daily_statuses_match": True}}}, "metrics": {"total_return": .01}}
    class Store:
        def get(self, identity):
            assert identity == "archived"
            return record
        def read_table(self, identity, name):
            assert identity == "archived" and name == "nav"
            return nav
    return Store(), portfolio, record, nav


def test_archived_nav_matches_executed_artifact(tmp_path):
    store, portfolio, _, _ = sample(tmp_path)
    result = readback.verify_portfolio(store, portfolio)
    assert result["nav_readback_matches"] and result["nav_rows"] == 3
    assert result["final_nav"] == pytest.approx(1.01)


def test_readback_rejects_nonzero_cost_and_changed_nav(tmp_path):
    store, portfolio, record, nav = sample(tmp_path)
    record["config"]["run"]["ptc"] = .001
    with pytest.raises(ValueError, match="not zero cost"):
        readback.verify_portfolio(store, portfolio)
    record["config"]["run"]["ptc"] = 0.
    nav.iloc[-1] = 1.02
    with pytest.raises(AssertionError):
        readback.verify_portfolio(store, portfolio)


def test_readback_requires_successful_execution_audit(tmp_path):
    store, portfolio, record, _ = sample(tmp_path)
    record["metadata"]["data_sources"]["image_trend_execution_audit"]["prices_match"] = False
    with pytest.raises(ValueError, match="execution audit"):
        readback.verify_portfolio(store, portfolio)
