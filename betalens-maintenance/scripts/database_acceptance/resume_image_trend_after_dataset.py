"""Hand off an in-flight immutable dataset to a reviewed image-trend workflow."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
import time

from common import FACTOR_ROOT, process_alive, process_identity


def wait_for_dataset(dataset_dir, producer_status, producer_identity, *, check, heartbeat,
                     poll_seconds=15, max_wait_seconds=172800, sleep=time.sleep,
                     alive=process_alive):
    """Never rebuild incomplete data or treat a stale status file as a live job."""
    from factor_runtime.image_trend.artifacts import read_json
    started = time.monotonic()
    initial = read_json(producer_status)
    producer_run = {key: initial.get(key) for key in ("pid", "started_at", "source_hash")}
    while True:
        check()
        current = read_json(producer_status)
        if any(current.get(key) != value for key, value in producer_run.items()):
            raise RuntimeError("Dataset producer identity changed while waiting")
        # Publication is an atomic directory rename; the business API below
        # verifies every manifest entry and the expected dataset identity.
        if Path(dataset_dir).exists():
            return
        if current.get("state") == "failed":
            raise RuntimeError("Dataset producer failed before publication")
        if not alive(producer_identity):
            raise RuntimeError("Dataset producer exited before publication")
        if time.monotonic() - started >= max_wait_seconds:
            raise TimeoutError("Dataset publication wait timed out")
        heartbeat()
        sleep(poll_seconds)


def resume(args):
    if str(FACTOR_ROOT) not in sys.path:
        sys.path.insert(0, str(FACTOR_ROOT))
    from factor_runtime.image_trend.artifacts import (
        exclusive_lock, file_hash, load_config, read_json, source_hash, write_json,
    )
    from factor_runtime.image_trend.data import run_dataset
    from factor_runtime.image_trend.workflow import run_workflow
    import yaml

    config_path = Path(args.config).absolute()
    config = load_config(config_path, "workflow")
    root = Path(config["research"]["checkpoint_dir"]).parent
    producer_status = Path(args.producer_status).absolute()
    producer = read_json(producer_status)
    producer_config = yaml.safe_load((producer_status.parent / "workflow_config.yaml").read_text())
    producer_dataset = Path(producer_config["research"]["dataset_dir"])
    if not producer_dataset.is_absolute() or producer_dataset != Path(config["research"]["dataset_dir"]):
        raise ValueError("Continuation dataset_dir differs from the producer's frozen config")
    identity = process_identity(producer["pid"])
    receipt_path = root / "handoff_status.json"
    status = {"state": "waiting_for_dataset", "pid": os.getpid(),
              "process": process_identity(), "producer_process": identity,
              "producer_status": str(producer_status), "config_path": str(config_path),
              "source_hash": args.expected_source_hash,
              "config_hash": args.expected_config_hash,
              "dataset_source_hash": args.expected_dataset_source_hash,
              "dataset_dir": config["research"]["dataset_dir"],
              "started_at": datetime.now(timezone.utc).isoformat()}

    def check():
        if source_hash() != args.expected_source_hash:
            raise RuntimeError("Reviewed image-trend source changed; refusing continuation")
        if source_hash("data", "render", "artifacts") != args.expected_dataset_source_hash:
            raise RuntimeError("Dataset source changed; refusing continuation")
        if file_hash(config_path) != args.expected_config_hash:
            raise RuntimeError("Reviewed workflow config changed; refusing continuation")

    def heartbeat():
        status["updated_at"] = datetime.now(timezone.utc).isoformat()
        write_json(receipt_path, status)

    # Separate from the native workflow lock; reject duplicate waiters too.
    with exclusive_lock(root / "handoff"):
        try:
            check()
            heartbeat()
            wait_for_dataset(config["research"]["dataset_dir"], producer_status, identity,
                             check=check, heartbeat=heartbeat,
                             poll_seconds=args.poll_seconds,
                             max_wait_seconds=args.max_wait_hours * 3600)
            check()
            status["state"] = "verifying_dataset"
            heartbeat()
            dataset = run_dataset(config, config_path)
            check()
            status.update(state="running_workflow", dataset_hash=dataset["hash"])
            heartbeat()
            result = run_workflow(config, config_path)
            status.update(state="complete", finished_at=datetime.now(timezone.utc).isoformat(),
                          workflow_state=result["state"])
            heartbeat()
            return status
        except BaseException as exc:
            status.update(state="failed", error=f"{type(exc).__name__}: {exc}")
            heartbeat()
            raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--producer-status", required=True)
    parser.add_argument("--expected-source-hash", required=True)
    parser.add_argument("--expected-config-hash", required=True)
    parser.add_argument("--expected-dataset-source-hash", required=True)
    parser.add_argument("--poll-seconds", type=float, default=15)
    parser.add_argument("--max-wait-hours", type=float, default=48)
    args = parser.parse_args(argv)
    if args.poll_seconds <= 0 or args.max_wait_hours <= 0:
        parser.error("Poll interval and wait limit must be positive")
    resume(args)


if __name__ == "__main__":
    main()
