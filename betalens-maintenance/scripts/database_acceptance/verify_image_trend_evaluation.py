"""Read back zero-cost image-trend experiments and verify immutable NAV outputs."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

from common import FACTOR_ROOT


def verify_portfolio(store, portfolio):
    import pandas as pd
    from factor_runtime.image_trend.artifacts import verify

    root = Path(portfolio["output_dir"])
    frozen = verify(root)
    if frozen["hash"] != portfolio["artifact_hash"]:
        raise ValueError("Portfolio hash differs from evaluation receipt")
    export = portfolio["experiment_export"]
    if export.get("status") != "saved" or frozen["experiment_export"] != export:
        raise ValueError("Portfolio lacks matching successful archive receipt")
    record = store.get(export["experiment_id"])
    run = record["config"]["run"]
    if run["ftc"] != 0 or run["ptc"] != 0 or portfolio["single_sided_cost_bps"] != 0:
        raise ValueError("Archived experiment is not zero cost")
    audit = record["metadata"]["data_sources"]["image_trend_execution_audit"]
    if not audit["prices_match"] or not audit["daily_statuses_match"]:
        raise ValueError("Archived experiment lacks successful execution audit")
    source = pd.read_parquet(root / "executed_nav.parquet")
    archived = store.read_table(export["experiment_id"], "nav")
    archived = archived.to_frame() if isinstance(archived, pd.Series) else archived
    pd.testing.assert_frame_equal(source, archived, check_freq=False)
    if source.empty or source.isna().any().any():
        raise ValueError("Archived experiment NAV is empty or missing")
    return {"factor": portfolio["factor"], "universe": portfolio["universe"],
            "experiment_id": export["experiment_id"], "factor_id": record["factor_id"],
            "nav_rows": len(source), "start": str(source.index.min()),
            "end": str(source.index.max()), "final_nav": float(source.iloc[-1, 0]),
            "metrics": record["metrics"], "execution_audit": audit,
            "nav_readback_matches": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evaluation", required=True, type=Path)
    parser.add_argument("--store", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(FACTOR_ROOT))
    from betalens.experiments import ExperimentStore
    from factor_runtime.image_trend.artifacts import verify, write_json

    if args.output.absolute().is_relative_to(args.evaluation.absolute()):
        raise ValueError("Readback receipt must be outside the immutable evaluation")
    evaluated = verify(args.evaluation)
    portfolios = evaluated["portfolios"]
    expected = {("probability", "all_eligible"), ("probability", "common_baseline_history"),
                ("reversal20", "common_baseline_history"), ("momentum12_2", "common_baseline_history")}
    if (not evaluated["execution_validated"] or len(portfolios) != 4
            or {(p["factor"], p["universe"]) for p in portfolios} != expected):
        raise ValueError("Evaluation lacks the four required native portfolios")
    with ExperimentStore(args.store, readonly=True) as store:
        readbacks = [verify_portfolio(store, p) for p in portfolios]
    write_json(args.output, {"state": "complete", "evaluation_hash": evaluated["hash"],
                            "zero_cost": True, "portfolios": readbacks})
    print(f"Verified {len(readbacks)} zero-cost archived portfolios: {args.output}")


if __name__ == "__main__":
    main()
