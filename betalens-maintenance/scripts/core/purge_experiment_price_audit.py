"""Remove archived price_audit tables, repair content identities, and compact offline."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import time
import uuid

from betalens.experiments import ExperimentStore
from betalens.experiments.models import dumps, loads
from betalens.experiments.store import _journal


GIB = 1024**3
GENERATED_FIELDS = {"id", "created_at", "content_hash", "factor_snapshot", "source_id"}


def excluded(name):
    return name.rsplit("/", 1)[-1] == "price_audit"


def emit(event, **fields):
    print(json.dumps({"at": datetime.now(timezone.utc).isoformat(), "event": event,
                      **fields}, ensure_ascii=False), flush=True)


def save_json(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(path)


def archive_users(path):
    """Check mappings as well as open FDs: LMDB can close its original FD."""
    names = {str(path / "data.mdb"), str(path / "lock.mdb")}
    users = []
    for process in Path("/proc").iterdir():
        if not process.name.isdigit() or int(process.name) == os.getpid():
            continue
        try:
            mapped = any(line.split(maxsplit=5)[-1].strip().removesuffix(" (deleted)") in names
                         for line in (process / "maps").read_text().splitlines())
            if mapped or any(os.readlink(fd).removesuffix(" (deleted)") in names
                             for fd in (process / "fd").iterdir()):
                users.append(int(process.name))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            # Kernel and nondumpable system processes are not inspectable by
            # an unprivileged user; application readers/writers remain visible.
            continue
    return sorted(users)


def require_exclusive(path):
    users = archive_users(path)
    if users:
        raise RuntimeError(f"Stop archive readers and writers before maintenance; PIDs: {users}")


def documents(txn, dbs):
    return [loads(value) for _, value in txn.cursor(dbs["records"])]


def inspect(txn, dbs):
    docs = documents(txn, dbs)
    removed = {doc["id"]: {name: meta for name, meta in doc["tables"].items() if excluded(name)}
               for doc in docs if any(excluded(name) for name in doc["tables"])}
    return {"transaction": txn.id(), "record_count": len(docs),
            "affected_records": len(removed),
            "removed_table_bytes": sum(meta["bytes"] for tables in removed.values() for meta in tables.values()),
            "removed_chunks": sum(meta["chunks"] for tables in removed.values() for meta in tables.values()),
            "tables_by_record": removed,
            "database_entries": {name: txn.stat(db)["entries"] for name, db in dbs.items()}}


def hash_document(txn, dbs, doc, *, strip=False):
    """Use exactly the archive writer's canonical hash, without decoding Arrow."""
    retained = {name: meta for name, meta in doc["tables"].items() if not (strip and excluded(name))}
    fields = {key: value for key, value in doc.items() if key not in GENERATED_FIELDS}
    fields["tables"] = retained
    checksum = hashlib.sha256(dumps(fields))

    def artifact(name, index=0):
        key = ExperimentStore._artifact_key(doc["id"], name, index)
        value = txn.get(key, db=dbs["artifacts"])
        if value is None:
            raise RuntimeError(f"Missing artifact: {doc['id']} {name} {index}")
        return value

    checksum.update(artifact("@extras"))
    for name, meta in sorted(retained.items()):
        checksum.update(name.encode())
        checksum.update(artifact("@attributes/" + name))
        total = 0
        for index in range(meta["chunks"]):
            value = artifact(name, index)
            total += len(value)
            checksum.update(value)
        if total != meta["bytes"]:
            raise RuntimeError(f"Artifact byte count differs: {doc['id']} {name}")
    return checksum.hexdigest()


def check_references(txn, dbs, doc, removed):
    def visit(node):
        if isinstance(node, dict):
            if (node.get("type") in ("table", "ndarray")
                    and isinstance(node.get("name"), str) and node["name"] in removed):
                raise RuntimeError(f"Retained artifact references a removed table: {doc['id']} {node['name']}")
            for item in node.values():
                visit(item)
        elif isinstance(node, list):
            for item in node:
                visit(item)
    names = ["@extras", *("@attributes/" + name for name in doc["tables"] if name not in removed)]
    for name in names:
        visit(loads(txn.get(ExperimentStore._artifact_key(doc["id"], name, 0), db=dbs["artifacts"])))


def purge(store, expected_transaction, audit_dir):
    env, dbs = store._ensure(write=True)
    changed = {}
    removed_bytes = removed_chunks = source_updates = 0
    with env.begin(write=True) as txn:
        # A write transaction reserves the next ID before the first mutation.
        if txn.id() - 1 != expected_transaction:
            raise RuntimeError(f"Archive changed: expected {expected_transaction}, found {txn.id() - 1}")
        docs = documents(txn, dbs)
        sources = [(bytes(key), loads(value)) for key, value in txn.cursor(dbs["sources"])]
        with (audit_dir / "records-before.jsonl").open("xb") as backup:
            for doc in docs:
                removed = {name: meta for name, meta in doc["tables"].items() if excluded(name)}
                if not removed:
                    continue
                original_hash = hash_document(txn, dbs, doc)
                if original_hash != doc["content_hash"]:
                    raise RuntimeError(f"Original content hash differs: {doc['id']}")
                check_references(txn, dbs, doc, removed)
                new_hash = hash_document(txn, dbs, doc, strip=True)
                backup.write(dumps(doc) + b"\n")
                for name, meta in removed.items():
                    for index in range(meta["chunks"]):
                        key = ExperimentStore._artifact_key(doc["id"], name, index)
                        removed_bytes += len(txn.get(key, db=dbs["artifacts"]))
                        if not txn.delete(key, db=dbs["artifacts"]):
                            raise RuntimeError(f"Cannot remove {key!r}")
                        removed_chunks += 1
                    key = ExperimentStore._artifact_key(doc["id"], "@attributes/" + name, 0)
                    if not txn.delete(key, db=dbs["artifacts"]):
                        raise RuntimeError(f"Missing attributes for {doc['id']} {name}")
                    del doc["tables"][name]
                changed[doc["id"]] = {"old_hash": original_hash, "new_hash": new_hash}
                doc["content_hash"] = new_hash
                txn.put(doc["id"].encode(), dumps(doc), db=dbs["records"])
                if len(changed) % 20 == 0:
                    emit("purge_progress", changed_records=len(changed), removed_table_bytes=removed_bytes)
            backup.flush()
            os.fsync(backup.fileno())
        with (audit_dir / "sources-before.jsonl").open("xb") as backup:
            for key, source in sources:
                change = changed.get(source["id"])
                if change is None:
                    continue
                if source["content_hash"] != change["old_hash"]:
                    raise RuntimeError(f"Source hash differs: {key.decode()}")
                backup.write(dumps({"key": key.decode(), "value": source}) + b"\n")
                source["content_hash"] = change["new_hash"]
                txn.put(key, dumps(source), db=dbs["sources"])
                source_updates += 1
            backup.flush()
            os.fsync(backup.fileno())
        if changed:
            _journal(txn, dbs, *(("records", identity) for identity in changed))
    env.sync(True)
    return {"transaction": env.info()["last_txnid"], "affected_records": len(changed), "removed_table_bytes": removed_bytes,
            "removed_chunks": removed_chunks, "updated_sources": source_updates, "hash_changes": changed}


def verify(store, before, changes):
    env, dbs = store._ensure()
    with env.begin(buffers=True) as txn:
        docs = documents(txn, dbs)
        if len(docs) != before["record_count"]:
            raise RuntimeError("Experiment count changed")
        expected_keys = set()
        docmap = {doc["id"]: doc for doc in docs}
        for number, doc in enumerate(docs, 1):
            if any(excluded(name) for name in doc["tables"]):
                raise RuntimeError(f"price_audit remains in {doc['id']}")
            if hash_document(txn, dbs, doc) != doc["content_hash"]:
                raise RuntimeError(f"Retained content hash differs: {doc['id']}")
            change = changes.get(doc["id"])
            if change and doc["content_hash"] != change["new_hash"]:
                raise RuntimeError(f"Unexpected migrated identity: {doc['id']}")
            expected_keys.add(ExperimentStore._artifact_key(doc["id"], "@extras", 0))
            for name, meta in doc["tables"].items():
                expected_keys.add(ExperimentStore._artifact_key(doc["id"], "@attributes/" + name, 0))
                expected_keys.update(ExperimentStore._artifact_key(doc["id"], name, i) for i in range(meta["chunks"]))
            if number % 50 == 0:
                emit("verify_progress", verified_records=number, total_records=len(docs))
        actual_keys = {bytes(key) for key in txn.cursor(dbs["artifacts"]).iternext(values=False)}
        if actual_keys != expected_keys:
            raise RuntimeError(f"Artifact key mismatch: missing={len(expected_keys - actual_keys)}, extra={len(actual_keys - expected_keys)}")
        for key, value in txn.cursor(dbs["sources"]):
            source = loads(value)
            if source["content_hash"] != docmap[source["id"]]["content_hash"]:
                raise RuntimeError(f"Source identity differs: {bytes(key).decode()}")
        for name in ("factors", "aliases", "records", "sources", "batches"):
            if txn.stat(dbs[name])["entries"] != before["database_entries"][name]:
                raise RuntimeError(f"Entry count differs: {name}")
        return {"transaction": txn.id(), "verified_records": len(docs), "verified_artifacts": len(actual_keys),
                "price_audit_tables": 0, "orphan_artifacts": 0, "all_content_hashes_valid": True,
                "all_source_hashes_valid": True}


def compact(archive, map_size, before, changes, audit_dir):
    require_exclusive(archive)
    temporary = archive.with_name("." + archive.name + ".compact-" + uuid.uuid4().hex)
    temporary.mkdir()
    emit("compact_started", destination=str(temporary))
    with ExperimentStore(archive, readonly=True, map_size=map_size) as store:
        env, _ = store._ensure()
        sequence = env.info()["last_txnid"]
        env.copy(str(temporary), compact=True)
    # LMDB compact copies reset the transaction counter to 1. Old SQL journal
    # keys would appear to be future writes and force every refresh to rebuild.
    # The new file inode already forces one full SQLite projection rebuild.
    with ExperimentStore(temporary, map_size=map_size) as candidate:
        env, dbs = candidate._ensure(write=True)
        with env.begin(write=True) as txn:
            keys = [bytes(key) for key in txn.cursor(dbs["indexes"]).iternext(values=False)
                    if bytes(key).startswith(b"sql:")]
            for key in keys:
                txn.delete(key, db=dbs["indexes"])
            _journal(txn, dbs)
        env.sync(True)
    with ExperimentStore(temporary, readonly=True, map_size=map_size) as candidate:
        verified = verify(candidate, before, changes)
    emit("compact_verified", **verified)
    require_exclusive(archive)
    with ExperimentStore(archive, readonly=True, map_size=map_size) as store:
        env, _ = store._ensure()
        if env.info()["last_txnid"] != sequence:
            raise RuntimeError("Archive changed during compaction; keep candidate without replacing source")
    # Readers/writers must remain stopped until replacement completes.
    os.replace(temporary / "data.mdb", archive / "data.mdb")
    directory_fd = os.open(archive, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    shutil.rmtree(temporary)
    save_json(audit_dir / "compact-verification.json", verified)
    return verified


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--audit-dir", required=True, type=Path)
    parser.add_argument("--map-gib", type=int, default=512)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--expected-transaction", type=int)
    parser.add_argument("--compact", action="store_true")
    args = parser.parse_args(argv)
    if args.map_gib <= 0:
        parser.error("--map-gib must be positive")
    archive = args.archive.expanduser().resolve()
    audit_dir = args.audit_dir.expanduser().resolve()
    if audit_dir == archive or archive in audit_dir.parents:
        parser.error("--audit-dir must be outside the LMDB directory")
    if args.execute and args.expected_transaction is None:
        parser.error("--execute requires --expected-transaction from the preview")
    if args.compact and not args.execute:
        parser.error("--compact requires --execute")
    audit_dir.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    original_size = (archive / "data.mdb").stat().st_size
    with ExperimentStore(archive, readonly=True, map_size=args.map_gib * GIB) as store:
        env, dbs = store._ensure()
        with env.begin() as txn:
            before = inspect(txn, dbs)
    save_json(audit_dir / ("before.json" if args.execute else "preview.json"), before)
    emit("preview", **{k: v for k, v in before.items() if k != "tables_by_record"})
    if not args.execute:
        return 0
    require_exclusive(archive)
    if args.compact and shutil.disk_usage(archive).free < original_size + GIB:
        raise RuntimeError("Insufficient free space for a conservative compact-copy allowance")
    with ExperimentStore(archive, map_size=args.map_gib * GIB) as store:
        applied = purge(store, args.expected_transaction, audit_dir)
    save_json(audit_dir / "applied.json", applied)
    emit("purge_committed", **{k: v for k, v in applied.items() if k != "hash_changes"})
    if args.compact:
        verified = compact(archive, args.map_gib * GIB, before, applied["hash_changes"], audit_dir)
    else:
        with ExperimentStore(archive, readonly=True, map_size=args.map_gib * GIB) as store:
            verified = verify(store, before, applied["hash_changes"])
    final_size = (archive / "data.mdb").stat().st_size
    receipt = {"archive": str(archive), "before_file_bytes": original_size,
               "after_file_bytes": final_size, "reclaimed_file_bytes": original_size - final_size,
               "affected_records": applied["affected_records"], "removed_table_bytes": applied["removed_table_bytes"],
               "verification": verified, "elapsed_seconds": round(time.monotonic() - started, 2)}
    save_json(audit_dir / "receipt.json", receipt)
    emit("complete", **receipt)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
