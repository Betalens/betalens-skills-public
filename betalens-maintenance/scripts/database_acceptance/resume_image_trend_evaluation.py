"""Freeze revised governed statuses, then evaluate unchanged OOS CNN scores."""
from __future__ import annotations

import argparse
import copy
from datetime import datetime, timezone
import os
from pathlib import Path
import sys

from common import FACTOR_ROOT, process_identity, versions


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def capture_status(config, destination, progress):
    import pandas as pd
    from betalens.datafeed import Datafeed
    from factor_runtime.image_trend.artifacts import (atomic_directory, digest,
        manifest, read_json, verify, write_json)
    from factor_runtime.image_trend.pipeline import IMPORT_VALIDATED_STATUS_CONTRACT, reference_versions

    dataset = verify(config["research"]["dataset_dir"])
    scores = verify(config["research"]["scores_dir"])
    if scores["dataset_hash"] != dataset["hash"]:
        raise ValueError("Frozen training data and predictions differ")
    identity = digest({"dataset_hash": dataset["hash"], "scores_hash": scores["hash"],
                       "run": config["run"], "table": "trade_status_daily",
                       "query_contract": IMPORT_VALIDATED_STATUS_CONTRACT})
    destination = Path(destination)
    if destination.exists():
        frozen = verify(destination)
        if frozen["identity"] != identity:
            raise ValueError("Existing execution snapshot belongs to another experiment")
        return frozen
    codes = scores["securities"]
    source = Path(config["research"]["scores_dir"])
    calendar = pd.DatetimeIndex(pd.read_parquet(source / "calendar.parquet").trade_date)
    dates = calendar[(calendar >= pd.Timestamp(config["run"]["start_date"]))
                     & (calendar <= pd.Timestamp(config["run"]["end_date"]))]
    months = dates.to_period("M").unique()
    references, lifecycle, events = set(), {}, {}
    counts = {"normal": 0, "suspended": 0, "not_listed": 0, "unknown": 0}
    with atomic_directory(destination) as out:
        pd.DataFrame({"trade_date": dates}).to_parquet(out / "calendar.parquet", index=False)
        with Datafeed("trade_status_daily", backend="postgres", pit_policy="research") as feed:
            with feed._reader.snapshot():
                for number, month in enumerate(months, 1):
                    wanted = dates[dates.to_period("M") == month]
                    matrix = feed.query_trade_status_matrix(codes, list(wanted), granularity="day")
                    attrs = matrix.attrs
                    if attrs.get("pit_semantics") != "governed_historical_effective_date":
                        raise ValueError("Expected governed historical-effective status facts")
                    if attrs.get("query_contract") != IMPORT_VALIDATED_STATUS_CONTRACT:
                        raise ValueError("Expected current import-validated daily status query contract")
                    references.update(reference_versions(attrs.get("reference_versions", [])))
                    lifecycle.update(attrs.get("suspension_lifecycle", {}))
                    for event in attrs.get("listing_pause_events", []):
                        events[digest(event)] = event
                    values = matrix.to_numpy(dtype="int8", na_value=-128)
                    counts["normal"] += int((values == 1).sum())
                    counts["suspended"] += int((values == 0).sum())
                    counts["not_listed"] += int((values == -1).sum())
                    counts["unknown"] += int((values == -128).sum())
                    if matrix.isna().any().any():
                        bad = matrix.isna().stack()
                        missing = [str(k) for k in bad[bad].index[:10]]
                        raise ValueError(f"Revised status coverage still has gaps: {missing}")
                    if not matrix.isin([-1, 0, 1]).all().all():
                        raise ValueError("Revised status contains invalid daily facts")
                    # Per-cell tuple keys in governed_reasons are audit internals,
                    # not serializable parquet metadata. Facts and evidence stay separate.
                    matrix.attrs = {}
                    matrix.to_parquet(out / f"status_{month}.parquet")
                    progress.update(state="capturing_execution_status", month=str(month),
                                    months_complete=number, months_total=len(months), status_counts=counts)
                    print(f"status snapshot {number}/{len(months)} months: {month}", flush=True)
        write_json(out / "evidence.json", {
            "pit_semantics": "governed_historical_effective_date",
            "query_contract": IMPORT_VALIDATED_STATUS_CONTRACT,
            "reference_versions": sorted(references), "suspension_lifecycle": lifecycle,
            "listing_pause_events": list(events.values()),
        })
        frozen = manifest(out, identity, kind="image-trend-execution-status-v1",
            dataset_hash=dataset["hash"], scores_hash=scores["hash"],
            securities=codes, status_counts=counts, table_name="trade_status_daily",
            query_contract=IMPORT_VALIDATED_STATUS_CONTRACT,
            start_date=str(dates.min().date()), end_date=str(dates.max().date()),
            captured_at=utc_now(), code_versions=versions(),
            pricing_contract="Actual bars must still match the original immutable training snapshot",
            signal_contract="Original OOS probabilities and original dated signal eligibility remain frozen")
    return frozen


class Progress:
    def __init__(self, output):
        self.output = Path(output)
        self.value = {"started_at": utc_now(), "process": process_identity()}

    def update(self, **values):
        from factor_runtime.image_trend.artifacts import write_json
        self.value.update(values, updated_at=utc_now())
        write_json(self.output / "status.json", self.value)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--capture-only", action="store_true")
    args = parser.parse_args()
    sys.path.insert(0, str(FACTOR_ROOT))
    from betalens.factor.config import write_yaml_config
    from factor_runtime.image_trend.artifacts import core_contract_hash, load_config, source_hash
    from factor_runtime.image_trend.evaluate import run_evaluation

    args.output.mkdir(parents=True, exist_ok=True)
    progress = Progress(args.output)
    progress.update(state="verifying_frozen_inputs", original_config=str(args.config.absolute()))
    try:
        config = load_config(args.config)
        config["research"]["evaluation"]["cost_bps"] = [0]
        config["run"].update(ftc=0.0, ptc=0.0)
        write_yaml_config(args.output / "requested_config.yaml", config)
        frozen = capture_status(config, args.output / "execution_status", progress)
        effective = copy.deepcopy(config)
        effective["research"]["stage"] = "evaluate"
        effective["research"]["evaluation_dir"] = str(args.output.absolute() / "evaluation")
        effective["research"]["evaluation"]["execution_status_snapshot"] = {
            "path": str(args.output.absolute() / "execution_status"), "hash": frozen["hash"]}
        effective["experiment_export"]["enabled"] = True
        effective["meta"]["description"] += (
            " Frozen training/OOS signals; execution uses separately frozen corrected governed historical status facts."
            " Execution prices must match the original dataset; historical-effective research, not strict PIT.")
        config_path = write_yaml_config(args.output / "evaluate.yaml", effective)
        progress.update(state="status_snapshot_complete", status_snapshot_hash=frozen["hash"],
                        evaluation_config=str(config_path), source_hash=source_hash(),
                        core_contract_hash=core_contract_hash())
        if args.capture_only:
            return
        progress.update(state="evaluating_and_archiving")
        result = run_evaluation(effective, config_path)
        progress.update(state="complete", finished_at=utc_now(),
                        evaluation_hash=result["hash"], portfolios=result["portfolios"])
    except BaseException as exc:
        progress.update(state="failed", error=f"{type(exc).__name__}: {exc}", failed_at=utc_now())
        raise


if __name__ == "__main__":
    main()
