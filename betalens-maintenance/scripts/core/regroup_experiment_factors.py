"""Repair bounded archive catalog identities without rewriting result artifacts.

The archive has no public move API. This schema-v1 maintenance migration changes
only catalog membership and its indexes, using the writer's exact hash contract.
An external signed preview contains every original byte for guarded rollback.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
from pathlib import Path

from betalens.experiments import ExperimentStore
from betalens.experiments.models import digest, dumps, loads
from core.purge_experiment_price_audit import hash_document


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("xb") as stream:
        stream.write(dumps(value))
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def check_plan(plan):
    if plan.get("kind") != "regroup-experiment-factors-v1":
        raise ValueError("Unsupported grouping preview")
    if digest({k: v for k, v in plan.items() if k != "hash"}) != plan["hash"]:
        raise ValueError("Grouping preview hash differs")


def preview(store, target_id, moves):
    """moves maps each obsolete root ID to its complete, exact experiment list."""
    if not moves or target_id in moves or any(not ids for ids in moves.values()):
        raise ValueError("Specify nonempty obsolete roots distinct from the target")
    env, dbs = store._ensure()
    with env.begin(buffers=True) as txn:
        if loads(txn.get(b"schema_version")) != 1:
            raise ValueError("Only archive schema 1 is supported")
        factors = {bytes(k).decode(): loads(v) for k, v in txn.cursor(dbs["factors"])}
        target = factors[target_id]
        if target["parent_id"] or target["locks"]:
            raise ValueError("Target must be an unlocked mother factor")
        for identity in moves:
            factor = factors[identity]
            if factor["parent_id"] or factor["locks"]:
                raise ValueError("Obsolete factors must be unlocked mother factors")
            if any(f.get("parent_id") == identity for f in factors.values()):
                raise ValueError("Obsolete factor still has derived children")
            if any(factor[key] != target[key] for key in ("category", "strategy_type")):
                raise ValueError("Factor category or strategy type differs")
        docs = {bytes(k).decode(): loads(v) for k, v in txn.cursor(dbs["records"])}
        for identity, expected in moves.items():
            actual = sorted(d["id"] for d in docs.values() if d["factor_id"] == identity)
            if sorted(expected) != actual:
                raise ValueError("Experiment membership differs from the requested scope")
        changes, proofs = [], []
        keys = set()

        def change(database, key, value):
            if (database, key) in keys:
                raise ValueError("Duplicate migration key")
            keys.add((database, key))
            original = txn.get(key, db=dbs[database])
            changes.append({"database": database, "key": key.hex(),
                            "before": bytes(original).hex() if original is not None else None,
                            "after": value.hex() if value is not None else None})

        aliases = {bytes(k): bytes(v) for k, v in txn.cursor(dbs["aliases"])}
        if aliases.get(digest(target["key"]).encode()) != target_id.encode():
            raise ValueError("Target factor alias differs")
        all_sources = {bytes(k): loads(v) for k, v in txn.cursor(dbs["sources"])}
        for identity, expected in moves.items():
            factor_aliases = [k for k, v in aliases.items() if v == identity.encode()]
            if factor_aliases != [digest(factors[identity]["key"]).encode()]:
                raise ValueError("Unexpected obsolete factor aliases")
            change("factors", identity.encode(), None)
            # Keep old symbolic keys reserved, preventing recreation of the
            # accidental split by a legacy producer. URLs use the mother ID.
            change("aliases", factor_aliases[0], target_id.encode())
            for experiment_id in expected:
                original = docs[experiment_id]
                if original["batch_id"] is not None or not original["source_id"]:
                    raise ValueError("This repair supports source-identified nonbatch runs only")
                if hash_document(txn, dbs, original) != original["content_hash"]:
                    raise ValueError("Original experiment content hash differs")
                old_source = digest([identity, None, str(original["source_id"])]).encode()
                source_keys = [k for k, v in all_sources.items() if v["id"] == experiment_id]
                if source_keys != [old_source]:
                    raise ValueError("Unexpected experiment source aliases")
                if all_sources[old_source]["content_hash"] != original["content_hash"]:
                    raise ValueError("Original source hash differs")
                new_source = digest([target_id, None, str(original["source_id"])]).encode()
                if txn.get(new_source, db=dbs["sources"]) is not None:
                    raise ValueError("Target source identity already exists")
                updated = copy.deepcopy(original)
                updated["factor_id"] = target_id
                # Original config, factor snapshot, parameters, times and
                # calculation provenance remain the evidence of the actual run.
                updated["content_hash"] = hash_document(txn, dbs, updated)
                change("records", experiment_id.encode(), dumps(updated))
                change("sources", old_source, None)
                change("sources", new_source, dumps({"id": experiment_id, "content_hash": updated["content_hash"]}))
                old_index = f"f:{identity}:{original['created_at']}:{experiment_id}".encode()
                new_index = f"f:{target_id}:{original['created_at']}:{experiment_id}".encode()
                if txn.get(old_index, db=dbs["indexes"]) != experiment_id.encode():
                    raise ValueError("Original factor index differs")
                if txn.get(new_index, db=dbs["indexes"]) is not None:
                    raise ValueError("Target factor index already exists")
                change("indexes", old_index, None)
                change("indexes", new_index, experiment_id.encode())
                proofs.append({"id": experiment_id, "original_hash": original["content_hash"],
                               "grouped_hash": updated["content_hash"],
                               "artifact_bytes": sum(t["bytes"] for t in original["tables"].values())})
        plan = {"kind": "regroup-experiment-factors-v1", "archive": str(store.path),
                "transaction": txn.id(), "target_factor_id": target_id, "moves": moves,
                "changes": changes, "proofs": proofs,
                "counts": {name: txn.stat(db)["entries"] for name, db in dbs.items()}}
    return {**plan, "hash": digest(plan)}


def _verify_records(txn, dbs, plan, rollback):
    for item in plan["changes"]:
        if item["database"] != "records":
            continue
        original, grouped = loads(bytes.fromhex(item["before"])), loads(bytes.fromhex(item["after"]))
        current = loads(txn.get(bytes.fromhex(item["key"]), db=dbs["records"]))
        expected = original if rollback else grouped
        if current != expected:
            raise ValueError("Experiment document readback differs")
        # Both hashes include every original artifact byte, table attribute and
        # extra. Rechecking the original proves the result payload is untouched.
        for doc in (original, grouped):
            if hash_document(txn, dbs, doc) != doc["content_hash"]:
                raise ValueError("Experiment payload or content hash differs")


def apply(store, plan, *, rollback=False):
    check_plan(plan)
    if str(store.path) != plan["archive"]:
        raise ValueError("Grouping preview belongs to another archive")
    env, dbs = store._ensure(write=True)
    with env.begin(write=True, buffers=True) as txn:
        if not rollback and txn.id() - 1 != plan["transaction"]:
            raise ValueError("Archive changed after preview")
        for item in plan["changes"]:
            expected = item["after" if rollback else "before"]
            actual = txn.get(bytes.fromhex(item["key"]), db=dbs[item["database"]])
            if (bytes(actual).hex() if actual is not None else None) != expected:
                raise ValueError("Archive row changed after preview; no mutation applied")
        for item in plan["changes"]:
            key, value, db = bytes.fromhex(item["key"]), item["before" if rollback else "after"], dbs[item["database"]]
            if value is None:
                txn.delete(key, db=db)
            else:
                txn.put(key, bytes.fromhex(value), db=db)
        _verify_records(txn, dbs, plan, rollback)
        counts = {name: txn.stat(db)["entries"] for name, db in dbs.items()}
        expected_counts = {**plan["counts"], "factors": plan["counts"]["factors"] - (0 if rollback else len(plan["moves"]))}
        # Concurrent unrelated writes are allowed before rollback. Exact CAS
        # checks still protect every affected row and artifact.
        if not rollback and counts != expected_counts:
            raise ValueError("Unexpected archive entry count change")
        # Deliberately leave a journal gap: ArchiveIndex's supported gap
        # recovery rebuilds all summaries, including deleted catalog roots.
        # Its incremental journal only handles upserts, so deletion entries
        # alone would leave obsolete factors visible in an existing viewer.
        if txn.get(f"sql:{txn.id():020d}".encode(), db=dbs["indexes"]) is not None:
            raise ValueError("Unexpected future SQL journal entry")
        transaction = txn.id()
    env.sync(True)
    return {"state": "rolled_back" if rollback else "complete", "preview_hash": plan["hash"],
            "transaction": transaction, "target_factor_id": plan["target_factor_id"],
            "experiment_ids": [p["id"] for p in plan["proofs"]],
            "counts": counts, "payload_hashes_verified": True,
            "artifact_bytes_rewritten": 0}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--request", type=Path, help="JSON target_factor_id and moves, for preview")
    parser.add_argument("--preview", type=Path, help="Saved preview for execute/rollback")
    parser.add_argument("--preview-hash")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true")
    mode.add_argument("--rollback", action="store_true")
    args = parser.parse_args(argv)
    mutation = args.execute or args.rollback
    if mutation:
        if not args.preview or not args.preview_hash:
            parser.error("execute/rollback requires --preview and --preview-hash")
        plan = json.loads(args.preview.read_text())
        check_plan(plan)
        if plan["hash"] != args.preview_hash:
            raise ValueError("Explicit preview hash differs")
        with ExperimentStore(args.archive) as store:
            result = apply(store, plan, rollback=args.rollback)
    else:
        if not args.request:
            parser.error("preview requires --request")
        request = json.loads(args.request.read_text())
        with ExperimentStore(args.archive, readonly=True) as store:
            result = preview(store, request["target_factor_id"], request["moves"])
    write_json(args.output, result)
    print(json.dumps({k: v for k, v in result.items() if k not in {"changes", "moves"}}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
