"""Import retained CNN results and rename their catalog entries without rerunning.

The request, preview and receipts are external. Original portfolio directories
remain immutable. Only the public ExperimentStore catalog and batch APIs write
the archive; absent position and price matrices are explicitly documented.
"""
from __future__ import annotations

import argparse
import copy
import json
from pathlib import Path

import pandas as pd

from betalens.experiments import ExperimentInput, ExperimentStore
from betalens.experiments.models import digest
from betalens.experiments.snapshot import Snapshot
from factor_runtime.image_trend.artifacts import file_hash, read_json, verify, write_json


def input_files(request):
    files = set()
    for catalog in request["catalogs"]:
        files.add(Path(catalog["source_config"]))
    for job in request["runs"]:
        directory = Path(job["portfolio_dir"])
        proof = verify(directory)
        files.add(directory / "manifest.json")
        files.update(directory / name for name in proof["files"])
        config = read_config(directory / "run_config.yaml")
        protocol = config["research"]["training"].get("protocol", "rolling")
        if protocol != job["training_protocol"]:
            raise ValueError("Training protocol differs from executed configuration")
        if config["factor_spec"]["compute_kwargs"]["score_column"] != "probability":
            raise ValueError("Only CNN probability books belong in this import")
        if abs(config["run"]["ptc"] * 10000 - job["cost_bps"]) > 1e-9:
            raise ValueError("Cost differs from executed configuration")
        audit = read_json(directory / "snapshot_execution_audit.json")
        if not all(audit.get(k) is True for k in (
            "prices_match", "daily_statuses_match", "suspension_references_match",
        )):
            raise ValueError("A completed execution audit is required")
        files.update(Path(p) for p in job.get("tables", {}).values())
        files.update(Path(p) for p in job.get("evidence", {}).values())
        for raw in job.get("fit_receipts", []):
            path = Path(raw)
            fit = read_json(path)
            if not fit.get("complete") or file_hash(path.parent / "best.pt") != fit["checkpoint_hash"]:
                raise ValueError("Incomplete or altered fitted checkpoint")
            files.update((path, path.parent / "best.pt"))
    return {str(p.absolute()): file_hash(p) for p in sorted(files)}


def read_config(path):
    import yaml
    return yaml.safe_load(Path(path).read_text(encoding="utf-8"))


def preview(archive, request):
    files = input_files(request)
    with ExperimentStore(archive, readonly=True) as store:
        factors = {f["key"]: f for f in store.factors()}
        affected = {c["key"]: factors.get(c["key"]) for c in request["catalogs"]}
        records = {d["id"]: d["content_hash"] for f in affected.values() if f
                   for d in store.query(factor_id=f["id"], page_size=1000)["items"]}
    plan = {"kind": "completed-cnn-archive-v1", "archive": str(Path(archive).resolve()),
            "request": request, "input_hashes": files,
            "factors_before": affected, "original_record_hashes": records}
    return {**plan, "hash": digest(plan)}


def read_table(path):
    path = Path(path)
    return pd.read_parquet(path) if path.suffix == ".parquet" else pd.read_csv(path)


def snapshot(job, catalog):
    directory = Path(job["portfolio_dir"])
    original = read_config(directory / "run_config.yaml")
    config = copy.deepcopy(original)
    # Archive identity is separate from the calculation; retain the exact
    # executed configuration in extras and its original hash in metadata.
    config["meta"].update(name=catalog["factor_name"], display_name=catalog["name"],
                          description=catalog["description"])
    nav = pd.read_parquet(directory / "executed_nav.parquet").iloc[:, 0]
    trades = pd.read_parquet(directory / "executions.parquet")
    groups = pd.read_parquet(directory / "ideal_quantile_nav.parquet")
    summary = pd.read_csv(directory / "summary.csv")
    metrics = {}
    for row in summary.itertuples():
        value = getattr(row, "数值")
        number = pd.to_numeric(value, errors="coerce")
        metrics[getattr(row, "指标")] = float(number) if pd.notna(number) else str(value)
    tables = {"nav": nav, "rebalance_log": trades, "research_group_nav": groups,
              "research/original_summary": summary,
              **{name: read_table(path) for name, path in job.get("tables", {}).items()}}
    reports = list(directory.glob("*_report.xlsx"))
    if len(reports) == 1:
        with pd.ExcelFile(reports[0]) as report:
            for sheet, name in {"逐笔盈亏": "trade_cycles", "月度收益": "research/monthly_returns",
                                "最频繁持仓": "research/original_top_holdings",
                                "收益贡献": "research/original_contribution"}.items():
                if sheet in report.sheet_names:
                    tables[name] = pd.read_excel(report, sheet_name=sheet, index_col=0)
    if "research/common_ic_summary" in tables:
        rows = tables["research/common_ic_summary"]
        selected = rows[(rows.period == "complete_years") & (rows.horizon == 20) & (rows.metric == "rank_ic")]
        if len(selected) != 1:
            raise ValueError("Ambiguous complete-year common-pool Rank IC")
        metrics["mean_rank_ic"] = float(selected.iloc[0]["mean"])
    metadata = {
        "name": catalog["name"], "snapshot_kind": "retained_completed_cnn_outputs",
        "analysis": {"annualizer": 252, "risk_free_rate": 0., "window": 30},
        "initial_amount": original["run"]["initial_amount"],
        "start": original["run"]["start_date"], "end": original["run"]["end_date"],
        "training_protocol": job["training_protocol"], "cost_bps": job["cost_bps"],
        "source_config": catalog["source_config"], "original_output_dir": str(directory),
        "original_portfolio_manifest": read_json(directory / "manifest.json"),
        "execution_audit": read_json(directory / "snapshot_execution_audit.json"),
        "metric_basis": "Original native summary.csv; Rank IC uses complete-year common pool",
        "retained_output_import": True, "backtest_rerun": False,
        "raw_tables_not_retained": ["daily_weight", "daily_position_value", "daily_price", "daily_pnl"],
        "run_started_at_available": False,
        "archive_identity_overlay": {"executed_name": original["meta"]["name"],
                                     "archive_name": catalog["factor_name"]},
    }
    evidence = {k: read_json(p) for k, p in job.get("evidence", {}).items()}
    fits = [read_json(p) for p in job.get("fit_receipts", [])]
    snap = Snapshot(tables=tables, metrics=metrics, metadata=metadata,
                    extras={"executed_config": original, "research_evidence": evidence, "model_fits": fits})
    return snap, config


def execute(plan):
    if plan.get("kind") != "completed-cnn-archive-v1" or digest({k: v for k, v in plan.items() if k != "hash"}) != plan["hash"]:
        raise ValueError("Invalid archive import preview")
    request = plan["request"]
    if input_files(request) != plan["input_hashes"]:
        raise ValueError("An input changed after preview")
    catalogs = {c["key"]: c for c in request["catalogs"]}
    with ExperimentStore(plan["archive"]) as store:
        factors = {f["key"]: f for f in store.factors()}
        for key, before in plan["factors_before"].items():
            desired = {**(before or {}), "name": catalogs[key]["name"], "description": catalogs[key]["description"]}
            if before is not None and factors.get(key) not in (before, desired):
                raise ValueError("Existing catalog entry changed after preview")
        for identity, checksum in plan["original_record_hashes"].items():
            if store.get(identity)["content_hash"] != checksum:
                raise ValueError("An existing experiment changed after preview")
        ids = {}
        for key, item in catalogs.items():
            old = factors.get(key)
            if old:
                ids[key] = old["id"]
                store.update_factor(old["id"], name=item["name"], description=item["description"])
            else:
                ids[key] = store.register_factor(key=key, name=item["name"], category=item["category"],
                                                description=item["description"])

        def entries():
            for job in request["runs"]:
                item = catalogs[job["factor_key"]]
                snap, config = snapshot(job, item)
                proof = snap.metadata["original_portfolio_manifest"]
                yield ExperimentInput(result=snap, factor_id=ids[job["factor_key"]], config=config,
                    parameters={"training_protocol": job["training_protocol"], "cost_bps": job["cost_bps"],
                                **config["factor_spec"]["compute_kwargs"]},
                    source_id="retained-cnn:" + proof["hash"], tags=["CNN", job["training_protocol"], "2018-2026", "共同池"])

        batch = store.save_batch(entries(), source_id="completed-cnn:" + plan["hash"],
                                 metadata={"import_preview_hash": plan["hash"], "retained_outputs_only": True})
        if batch["status"] != "complete" or len(batch["experiment_ids"]) != len(request["runs"]):
            raise RuntimeError(f"Incomplete import: {batch}")
        source_jobs = {read_json(Path(j["portfolio_dir"]) / "manifest.json")["hash"]: j for j in request["runs"]}
        readback = []
        for identity in batch["experiment_ids"]:
            doc = store.get(identity)
            job = source_jobs[doc["metadata"]["original_portfolio_manifest"]["hash"]]
            directory = Path(job["portfolio_dir"])
            pd.testing.assert_series_equal(store.read_table(identity, "nav"),
                                           pd.read_parquet(directory / "executed_nav.parquet").iloc[:, 0])
            pd.testing.assert_frame_equal(store.read_table(identity, "rebalance_log"),
                                          pd.read_parquet(directory / "executions.parquet"))
            analyst = store.to_analyst(identity)
            pd.testing.assert_series_equal(analyst.an.nav, store.read_table(identity, "nav"))
            readback.append({"id": identity, "factor_id": doc["factor_id"],
                             "training_protocol": job["training_protocol"], "cost_bps": job["cost_bps"],
                             "annual_return": doc["metrics"].get("年化收益"),
                             "tables": len(doc["tables"]), "has_raw": doc["has_raw"]})
        assert all(store.get(i)["content_hash"] == h for i, h in plan["original_record_hashes"].items())
    return {"state": "complete", "preview_hash": plan["hash"], "batch_id": batch["id"],
            "factor_ids": ids, "experiments": readback, "original_experiments_unchanged": True,
            "raw_tables_not_retained": ["daily_weight", "daily_position_value", "daily_price", "daily_pnl"]}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive", type=Path)
    p.add_argument("--request", type=Path)
    p.add_argument("--preview", type=Path)
    p.add_argument("--preview-hash")
    p.add_argument("--execute", action="store_true")
    p.add_argument("--output", required=True, type=Path)
    args = p.parse_args()
    if args.execute:
        if not args.preview or not args.preview_hash:
            p.error("execute requires --preview and --preview-hash")
        plan = read_json(args.preview)
        if plan["hash"] != args.preview_hash:
            raise ValueError("Explicit preview hash differs")
        result = execute(plan)
    else:
        if not args.request or not args.archive:
            p.error("preview requires --request and --archive")
        result = preview(args.archive, read_json(args.request))
    write_json(args.output, result)
    print(json.dumps({k: v for k, v in result.items() if k not in {"request", "input_hashes", "factors_before", "original_record_hashes"}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
