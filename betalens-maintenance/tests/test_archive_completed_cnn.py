from pathlib import Path
import copy
import sys

import pandas as pd
import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts/core"))
from archive_completed_cnn import execute, preview
from betalens.experiments import ExperimentStore
from factor_runtime.image_trend.artifacts import manifest, write_json


def fixture_request(tmp_path):
    archive = tmp_path / "archive.lmdb"
    key = "image_trend:CNN:cross_sectional"
    with ExperimentStore(archive) as store:
        identity = store.register_factor(key=key, name="原名称", category="image_trend")
    config = {"meta": {"class": "image_trend", "name": "CNN"},
              "research": {"training": {"protocol": "fixed_random"}},
              "factor_spec": {"compute_kwargs": {"score_column": "probability"}},
              "run": {"ptc": 0., "initial_amount": 100000000,
                      "start_date": "2018-01-01", "end_date": "2018-01-04"}}
    source = tmp_path / "factor.yaml"
    source.write_text(yaml.safe_dump(config))
    book = tmp_path / "book"
    book.mkdir()
    (book / "run_config.yaml").write_text(yaml.safe_dump(config))
    nav = pd.Series([1., 1.01, .99, 1.02], name="nav", index=pd.date_range("2018-01-01", periods=4))
    nav.to_frame().to_parquet(book / "executed_nav.parquet")
    pd.DataFrame(columns=["datetime", "code", "direction", "price", "shares", "value"]).to_parquet(book / "executions.parquet")
    nav.to_frame("G1").to_parquet(book / "ideal_quantile_nav.parquet")
    pd.DataFrame({"指标": ["年化收益"], "数值": [.1]}).to_csv(book / "summary.csv", index=False)
    write_json(book / "snapshot_execution_audit.json", dict(prices_match=True, daily_statuses_match=True,
                                                            suspension_references_match=True))
    manifest(book, "fixture")
    request = {"catalogs": [{"key": key, "factor_name": "CNN", "name": "固定训练 CNN",
                            "description": "固定训练说明", "category": "image_trend", "source_config": str(source)}],
               "runs": [{"factor_key": key, "portfolio_dir": str(book), "training_protocol": "fixed_random", "cost_bps": 0}]}
    return archive, request, identity


def test_import_readback_and_retry_are_idempotent(tmp_path):
    archive, request, identity = fixture_request(tmp_path)
    plan = preview(archive, request)
    result = execute(plan)
    again = execute(plan)
    assert result == again
    assert result["experiments"][0]["has_raw"]
    with ExperimentStore(archive, readonly=True) as store:
        assert store.get_factor(identity)["name"] == "固定训练 CNN"
        assert store.query(factor_id=identity)["total"] == 1
        doc = store.get(result["experiments"][0]["id"])
        assert doc["metadata"]["raw_tables_not_retained"]
        assert store.read_extras(doc["id"])["executed_config"]["meta"]["name"] == "CNN"


def test_altered_input_or_catalog_rejected_before_mutation(tmp_path):
    archive, request, identity = fixture_request(tmp_path)
    plan = preview(archive, request)
    source = Path(request["catalogs"][0]["source_config"])
    source.write_text(source.read_text() + "\n# changed\n")
    with pytest.raises(ValueError, match="input changed"):
        execute(plan)
    with ExperimentStore(archive, readonly=True) as store:
        assert store.get_factor(identity)["name"] == "原名称"
        assert store.query(factor_id=identity)["total"] == 0
    plan = preview(archive, request)
    with ExperimentStore(archive) as store:
        store.update_factor(identity, name="另一项修改")
    with pytest.raises(ValueError, match="catalog entry changed"):
        execute(plan)


def test_protocol_and_cost_cannot_be_mislabelled(tmp_path):
    archive, request, identity = fixture_request(tmp_path)
    wrong = copy.deepcopy(request)
    wrong["runs"][0]["training_protocol"] = "rolling"
    with pytest.raises(ValueError, match="Training protocol"):
        preview(archive, wrong)
    wrong = copy.deepcopy(request)
    wrong["runs"][0]["cost_bps"] = 10
    with pytest.raises(ValueError, match="Cost differs"):
        preview(archive, wrong)
