"""Archive regrouping preserves original results, retry identities and rollback."""
import copy

import pandas as pd
import pytest

from betalens.experiments import ExperimentStore
from betalens.experiments.index import ArchiveIndex
from betalens.experiments.snapshot import Snapshot
from core import regroup_experiment_factors as repair


@pytest.fixture
def archive(tmp_path):
    with ExperimentStore(tmp_path / "archive", map_size=32 * 1024**2) as store:
        target = store.register_factor(key="image_trend:CNN:cross_sectional", name="图像价格趋势", category="image_trend")
        unrelated = store.register_factor(key="unrelated", name="其他因子")
        snapshot = Snapshot(tables={"nav": pd.Series([1., 1.1], index=pd.date_range("2020-01-01", periods=2))},
                            metrics={"sharpe": .7}, extras={"calculation": "original"})
        baseline = store._save_snapshot(snapshot, factor_id=target, source_id="cnn_all", parameters={"common": False})
        control = store._save_snapshot(snapshot, factor_id=unrelated, source_id="control")
        moves, inputs = {}, {}
        for name in ("probability", "reversal20", "momentum12_2"):
            factor = store.register_factor(key=f"image_trend:CNN_{name}:cross_sectional", name=name, category="image_trend")
            config = {"meta": {"name": "legacy_" + name}, "factor_spec": {"compute_kwargs": {"score_column": name, "common": True}}}
            identity = store._save_snapshot(snapshot, factor_id=factor, source_id=name, config=config)
            moves[factor] = [identity]
            inputs[identity] = (name, config)
        yield store, target, moves, snapshot, inputs, baseline, control


def test_grouping_rebuilds_warm_viewer_and_preserves_payload_ids_and_retry(archive):
    store, target, moves, snapshot, inputs, baseline, control = archive
    index = ArchiveIndex(store)
    original = {d["id"]: d for d in store.query()["items"]}
    before = len(store.factors())
    plan = repair.preview(store, target, moves)
    assert len(store.factors()) == before
    receipt = repair.apply(store, plan)
    assert receipt["payload_hashes_verified"]
    assert receipt["artifact_bytes_rewritten"] == 0
    assert len(store.factors()) == before - 3
    assert store.query(factor_id=target)["total"] == 4
    assert index.query(factor_id=target)["total"] == 4
    assert {f["id"] for f in index.factors()} == {f["id"] for f in store.factors()}
    for identity, (source, config) in inputs.items():
        updated = store.get(identity)
        expected = {**original[identity], "factor_id": target, "content_hash": updated["content_hash"]}
        assert updated == expected
        pd.testing.assert_series_equal(store.read_table(identity, "nav"), snapshot.tables["nav"])
        assert store._save_snapshot(snapshot, factor_id=target, source_id=source, config=config) == identity
    assert store.get(baseline) == original[baseline]
    assert store.get(control) == original[control]
    # Rollback is still possible after harmless retry journals and restores
    # original membership, source hashes, aliases and document bytes.
    repair.apply(store, plan, rollback=True)
    assert len(store.factors()) == before
    assert store.query(factor_id=target)["total"] == 1
    assert index.query(factor_id=target)["total"] == 1
    assert {d["id"]: d for d in store.query()["items"]} == original
    for factor, identities in moves.items():
        identity = identities[0]
        source, config = inputs[identity]
        assert store._save_snapshot(snapshot, factor_id=factor, source_id=source, config=config) == identity


def test_preview_refuses_incomplete_scope_and_source_collision(archive):
    store, target, moves, snapshot, inputs, _, _ = archive
    wrong = copy.deepcopy(moves)
    wrong[next(iter(wrong))] = ["missing"]
    with pytest.raises(ValueError, match="membership differs"):
        repair.preview(store, target, wrong)
    identity, (source, config) = next(iter(inputs.items()))
    store._save_snapshot(snapshot, factor_id=target, source_id=source, config=config)
    with pytest.raises(ValueError, match="Target source identity already exists"):
        repair.preview(store, target, moves)
    assert store.get(identity)["factor_id"] != target


def test_changed_archive_and_tampered_plan_refuse_mutation(archive):
    store, target, moves, _, _, _, _ = archive
    plan = repair.preview(store, target, moves)
    tampered = copy.deepcopy(plan)
    tampered["target_factor_id"] = "different"
    with pytest.raises(ValueError, match="hash differs"):
        repair.apply(store, tampered)
    store.update_factor(target, description="concurrent edit")
    with pytest.raises(ValueError, match="Archive changed after preview"):
        repair.apply(store, plan)
    assert store.query(factor_id=target)["total"] == 1


def test_failed_verification_aborts_transaction_and_rollback_has_cas(archive, monkeypatch):
    store, target, moves, _, _, _, _ = archive
    plan = repair.preview(store, target, moves)
    verify = repair._verify_records
    def fail(*args):
        raise ValueError("verification failed")
    monkeypatch.setattr(repair, "_verify_records", fail)
    with pytest.raises(ValueError, match="verification failed"):
        repair.apply(store, plan)
    assert store.query(factor_id=target)["total"] == 1
    monkeypatch.setattr(repair, "_verify_records", verify)
    repair.apply(store, plan)
    env, dbs = store._ensure()
    with env.begin(write=True) as txn:
        # Change an affected legacy alias to simulate a later catalog edit.
        affected = next(c for c in plan["changes"] if c["database"] == "aliases")
        txn.put(bytes.fromhex(affected["key"]), b"changed", db=dbs["aliases"])
    with pytest.raises(ValueError, match="row changed"):
        repair.apply(store, plan, rollback=True)
    assert store.query(factor_id=target)["total"] == 4
