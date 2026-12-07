"""Bounded FP32/layout/BF16 acceptance using native image-trend stages."""
from __future__ import annotations

import argparse
import copy
from pathlib import Path
import sys

from common import FACTOR_ROOT


def run(args):
    if str(FACTOR_ROOT) not in sys.path:
        sys.path.insert(0, str(FACTOR_ROOT))
    import numpy as np
    import pandas as pd
    import torch
    import yaml
    from factor_runtime.image_trend.artifacts import load_config, read_json, source_hash, write_json
    from factor_runtime.image_trend.infer import load_scores
    from factor_runtime.image_trend.workflow import run_workflow

    base = load_config(args.config, "workflow")
    output = Path(args.output).absolute()
    output.mkdir(parents=True, exist_ok=True)
    initial_source = source_hash()
    report = {"source_hash": initial_source, "dataset_dir": base["research"]["dataset_dir"],
              "limitations": "Bounded cached universe and partial OOS year; not evidence of full-universe equivalence.",
              "cases": {}}
    scores = {}
    for name, memory_format, precision, interval, epochs, seeds in [
        ("control_fp32", "contiguous", "float32", 1, 2, [args.seeds[0]]),
        ("optimized_fp32", "channels_last", "float32", 32, args.max_epochs, args.seeds),
        ("comparison_bf16", "channels_last", "bfloat16", 32, args.max_epochs, args.seeds),
    ]:
        if source_hash() != initial_source:
            raise RuntimeError("Image-trend source changed during comparison")
        config = copy.deepcopy(base)
        root = output / name
        r = config["research"]
        for key, directory in [("checkpoint_dir", "checkpoints"), ("scores_dir", "scores"), ("evaluation_dir", "evaluation")]:
            r[key] = str(root / directory)
        r["training"].update(memory_format=memory_format, precision=precision,
                             loss_check_interval=interval, max_epochs=epochs, seeds=seeds)
        # The control checks the old numerical trajectory, rather than rerunning
        # identical native books. Both optimized candidates execute all books.
        if name == "control_fp32":
            r["evaluation"]["run_backtests"] = False
        config["factor_spec"]["compute_kwargs"]["scores_dir"] = r["scores_dir"]
        config_path = output / f"{name}.yaml"
        serialized = yaml.safe_dump(config, sort_keys=False, allow_unicode=True)
        if config_path.exists() and config_path.read_text() != serialized:
            raise ValueError("Comparison config changed; choose a fresh output")
        config_path.write_text(serialized, encoding="utf-8")
        print(f"COMPARISON {name}", flush=True)
        run_workflow(config, config_path)
        frame, _ = load_scores(r["scores_dir"])
        scores[name] = frame
        known = frame.dropna(subset=["label"])
        p = np.clip(known.probability.to_numpy(), 1e-7, 1 - 1e-7)
        y = known.label.to_numpy()
        fits = [read_json(path) for path in sorted((root / "checkpoints").glob("*/seed_*/fit.json"))]
        histories = [h for fit in fits for h in fit["history"]]
        report["cases"][name] = {
            "precision": precision, "memory_format": memory_format, "batch_size": r["training"]["batch_size"],
            "seeds": seeds, "oos_observations": len(frame), "observed_oos_labels": len(known),
            "oos_log_loss": float(-(y * np.log(p) + (1-y) * np.log1p(-p)).mean()),
            "oos_brier": float(np.square(p-y).mean()),
            "best_validation_losses": [fit["best_validation_loss"] for fit in fits],
            "epochs": [fit["epochs"] for fit in fits],
            "train_images_per_second": sum(fit["train_samples"] * fit["epochs"] for fit in fits) / sum(h["train_seconds"] for h in histories),
            "validation_images_per_second": sum(fit["validation_samples"] * fit["epochs"] for fit in fits) / sum(h["validation_seconds"] for h in histories),
            "peak_allocated_gib": max(fit["peak_cuda_bytes"] for fit in fits) / 2**30,
            "evaluation_manifest": str(root / "evaluation/manifest.json"),
        }
        if name == "control_fp32" and args.reference_checkpoint:
            old = torch.load(args.reference_checkpoint, map_location="cpu", weights_only=False)["model"]
            new = torch.load(root / f"checkpoints/{r['training']['test_years'][0]}/seed_{seeds[0]}/best.pt", map_location="cpu", weights_only=False)["model"]
            report["control_reproduces_original_weights_exactly"] = all(torch.equal(old[k], new[k]) for k in old)
        write_json(output / "comparison.json", report)
    keys = ["signal_date", "code", "model_year", "execution_date"]
    left = scores["optimized_fp32"][keys + ["probability"]]
    right = scores["comparison_bf16"][keys + ["probability"]]
    paired = left.merge(right, on=keys, how="outer", validate="one_to_one", indicator=True, suffixes=("_fp32", "_bf16"))
    if not paired._merge.eq("both").all():
        raise ValueError("Precision comparisons do not cover identical OOS observations")
    a, b = paired.probability_fp32, paired.probability_bf16
    report["bf16_vs_fp32"] = {"probability_mae": float((a-b).abs().mean()),
        "probability_max_abs_difference": float((a-b).abs().max()),
        "probability_pearson": float(a.corr(b)), "probability_spearman": float(a.rank().corr(b.rank())),
        "note": "Predictive and native backtest differences require review; BF16 is not automatically promoted."}
    for name in ("optimized_fp32", "comparison_bf16"):
        path = output / name / "evaluation/portfolios/probability_all_eligible/0bps/executed_nav.parquet"
        nav = pd.read_parquet(path).iloc[:, 0]
        report["cases"][name]["native_long_book_return_zero_cost"] = float(nav.iloc[-1] / nav.iloc[0] - 1)
    write_json(output / "comparison.json", report)
    print(report, flush=True)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--max-epochs", type=int, default=10)
    parser.add_argument("--seeds", nargs="+", type=int, default=[0, 1])
    parser.add_argument("--reference-checkpoint")
    args = parser.parse_args(argv)
    if not 2 <= args.max_epochs <= 100 or len(set(args.seeds)) != len(args.seeds):
        parser.error("Expected 2..100 epochs and unique seeds")
    run(args)


if __name__ == "__main__":
    main()
