"""Offline archive cleanup preserves data, canonical identities, and retry behavior."""
import json

import numpy as np
import pandas as pd
import pytest

from betalens.experiments import ExperimentStore
from betalens.experiments.codec import encode_table
from betalens.experiments.index import ArchiveIndex
from betalens.experiments.models import dumps, loads
from betalens.experiments.snapshot import Snapshot
from betalens.experiments.store import _journal
from core import purge_experiment_price_audit as cleanup


@pytest.fixture
def legacy(tmp_path):
    path = tmp_path / "archive"
    nav = pd.Series([1., 1.1], name="nav")
    with ExperimentStore(path, map_size=32 * 1024**2, chunk_rows=1024) as store:
        factor = store.register_factor(key="factor", name="因子")
        identity = store._save_snapshot(Snapshot(tables={"nav": nav}, metrics={"sharpe": 1.},
                                                extras={"type": {"nested": "metadata"}}),
                                        factor_id=factor, source_id="original")
        other = store._save_snapshot(Snapshot(tables={"nav": nav}), factor_id=factor)
        doc = store.get(identity)
        expected = json.loads(json.dumps(doc))
        index = ArchiveIndex(store)
        env, dbs = store._ensure()
        data = pd.DataFrame(np.random.default_rng(2).normal(size=(20_000, 8)))
        meta, chunks = encode_table(data, chunk_rows=1024)
        # Recreate the previous writer's schema, which captured price_audit.
        with env.begin(write=True) as txn:
            for name in ("price_audit", "scopes/long/price_audit"):
                doc["tables"][name] = meta
                for i, chunk in enumerate(chunks):
                    txn.put(store._artifact_key(identity, name, i), chunk, db=dbs["artifacts"])
                txn.put(store._artifact_key(identity, "@attributes/" + name, 0),
                        dumps({"type": "dict", "items": {}}), db=dbs["artifacts"])
            doc["content_hash"] = cleanup.hash_document(txn, dbs, doc)
            txn.put(identity.encode(), dumps(doc), db=dbs["records"])
            for key, value in list(txn.cursor(dbs["sources"])):
                source = loads(value)
                source["content_hash"] = doc["content_hash"]
                txn.put(key, dumps(source), db=dbs["sources"])
            _journal(txn, dbs, ("records", identity))
        index.refresh()
        with env.begin() as txn:
            before = cleanup.inspect(txn, dbs)
    return path, factor, identity, other, nav, expected, before


def test_preview_is_readonly_and_compaction_preserves_identity_and_remaining_data(legacy, tmp_path):
    path, factor, identity, other, nav, expected, before = legacy
    audit = tmp_path / "audit"
    inode = (path / "data.mdb").stat().st_ino
    assert cleanup.main(["--archive", str(path), "--audit-dir", str(audit)]) == 0
    preview = json.loads((audit / "preview.json").read_text())
    assert preview["transaction"] == before["transaction"]
    assert preview["record_count"] == 2
    assert preview["affected_records"] == 1
    with ExperimentStore(path, readonly=True) as store:
        assert "price_audit" in store.get(identity)["tables"]
    assert cleanup.main(["--archive", str(path), "--audit-dir", str(audit), "--execute",
                         "--expected-transaction", str(preview["transaction"]), "--compact"]) == 0
    receipt = json.loads((audit / "receipt.json").read_text())
    assert receipt["reclaimed_file_bytes"] > 1024**2
    assert receipt["verification"]["all_content_hashes_valid"]
    assert receipt["verification"]["orphan_artifacts"] == 0
    assert (path / "data.mdb").stat().st_ino != inode
    with ExperimentStore(path, chunk_rows=1024) as store:
        assert store.get(identity) == expected
        assert set(store.get(other)["tables"]) == {"nav"}
        pd.testing.assert_series_equal(nav, store.read_table(identity, "nav"))
        assert store._save_snapshot(Snapshot(tables={"nav": nav}, metrics={"sharpe": 1.},
                                            extras={"type": {"nested": "metadata"}}),
                                    factor_id=factor, source_id="original") == identity
        assert ArchiveIndex(store).query()["total"] == 2
        env, dbs = store._ensure()
        with env.begin() as txn:
            assert cleanup.inspect(txn, dbs)["affected_records"] == 0
            journal = [bytes(key) for key in txn.cursor(dbs["indexes"]).iternext(values=False)
                       if bytes(key).startswith(b"sql:")]
            assert journal == [f"sql:{number:020d}".encode() for number in range(2, txn.id() + 1)]


def test_changed_transaction_refuses_all_writes(legacy, tmp_path):
    path, _, identity, _, _, _, before = legacy
    audit = tmp_path / "audit"
    audit.mkdir()
    with ExperimentStore(path) as store:
        original = store.get(identity)
        with pytest.raises(RuntimeError, match="Archive changed"):
            cleanup.purge(store, before["transaction"] - 1, audit)
        assert store.get(identity) == original
        assert store._ensure()[0].info()["last_txnid"] == before["transaction"]


def test_corrupted_source_hash_rolls_back_artifact_deletion(legacy, tmp_path):
    path, _, identity, _, _, _, _ = legacy
    audit = tmp_path / "audit"
    audit.mkdir()
    with ExperimentStore(path) as store:
        env, dbs = store._ensure()
        with env.begin(write=True) as txn:
            cursor = txn.cursor(dbs["sources"])
            assert cursor.first()
            txn.put(cursor.key(), dumps({"id": identity, "content_hash": "bad"}), db=dbs["sources"])
        with env.begin() as txn:
            before = cleanup.inspect(txn, dbs)
        original = store.get(identity)
        with pytest.raises(RuntimeError, match="Source hash differs"):
            cleanup.purge(store, before["transaction"], audit)
        assert store.get(identity) == original
        assert env.info()["last_txnid"] == before["transaction"]
        with env.begin() as txn:
            assert txn.stat(dbs["artifacts"])["entries"] == before["database_entries"]["artifacts"]
            assert txn.get(store._artifact_key(identity, "price_audit", 0), db=dbs["artifacts"])
