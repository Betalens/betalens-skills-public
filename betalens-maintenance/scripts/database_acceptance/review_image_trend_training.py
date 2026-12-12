"""Export a read-only review of completed image-trend fits and target signals.

Run through scripts/run.py acceptance. Inputs are frozen research artifacts;
this tool never queries a database, trains a model, or runs a backtest.
"""
from __future__ import annotations

import argparse
import base64
from datetime import datetime
import html
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from betalens.factor.factor import get_single_factor_weight, single_characteristic
from factor_runtime.image_trend.artifacts import (
    atomic_directory, digest, file_hash, load_config, manifest, read_json, verify, write_json,
)


def classification_metrics(frame):
    observed = frame.label.notna()
    y = frame.loc[observed, "label"].to_numpy(dtype=float)
    p = frame.loc[observed, "probability"].to_numpy(dtype=float)
    if not len(y):
        return {"observations": 0}
    if not np.isin(y, [0., 1.]).all() or not np.isfinite(p).all() or ((p < 0) | (p > 1)).any():
        raise ValueError("Invalid observed binary labels or probabilities")
    positive = y == 1
    n1, n0 = int(positive.sum()), int((~positive).sum())
    ranks = pd.Series(p).rank(method="average").to_numpy()
    auc = ((ranks[positive].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)) if n1 and n0 else None
    clipped = np.clip(p, 1e-12, 1 - 1e-12)
    return {"observations": len(y), "positive_rate": float(y.mean()),
            "accuracy_at_0_5": float(((p >= .5) == y).mean()),
            "retrospective_majority_accuracy": float(max(y.mean(), 1 - y.mean())),
            "auc": None if auc is None else float(auc),
            "log_loss": float((-y * np.log(clipped) - (1 - y) * np.log1p(-clipped)).mean()),
            "brier": float(((p - y) ** 2).mean()), "mean_probability": float(p.mean())}


def target_section(frame, n_quantiles=10):
    """Delegate grouping and equal-weight allocation to the native factor API."""
    required = ["signal_date", "execution_date", "code", "probability", "available_at", "model_year"]
    f = frame[required].copy()
    if f.empty or f.signal_date.nunique() != 1 or f.execution_date.nunique() != 1:
        raise ValueError("A target section must contain exactly one signal/execution pair")
    if f.code.duplicated().any() or not np.isfinite(f.probability).all() or not f.probability.between(0, 1).all():
        raise ValueError("Duplicate codes or invalid probabilities")
    if (f.available_at > f.execution_date + pd.Timedelta(minutes=10)).any():
        raise ValueError("Signal inputs were unavailable at the target time")
    prequery = f[["signal_date", "code", "probability"]].rename(columns={"signal_date": "input_ts"})
    labeled = single_characteristic(prequery, "probability", {"probability": n_quantiles}, grouping_mode="equal_count")
    weights = get_single_factor_weight(labeled, {"factor_key": "probability", "mode": "freeplay",
        "long": ["max"], "short": [], "grouping_mode": "equal_count",
        "group_weights": {}, "intra_group_allocation": {}})
    labels = labeled.reset_index().set_index("code")["probability_label"]
    f["decile"] = f.code.map(labels).astype(int) + 1
    f["target_weight"] = f.code.map(weights.iloc[0]).fillna(0.)
    if not np.isclose(f.target_weight.sum(), 1.) or (f.target_weight < 0).any():
        raise ValueError("Invalid long-book target weights")
    # Reverse the core's ascending (probability, code) order, including ties.
    f = f.sort_values(["probability", "code"], ascending=[False, False], kind="stable").reset_index(drop=True)
    f.insert(0, "rank", np.arange(1, len(f) + 1))
    return f


def daily_diagnostics(frame):
    pairs = frame[["signal_date", "probability", "return_20"]].replace([np.inf, -np.inf], np.nan).dropna()
    columns = ["probability", "return_20"]
    groups = pairs.groupby("signal_date")
    pearson = groups[columns].corr().xs("probability", level=1)["return_20"]
    ranked = groups[columns].rank(method="average")
    ranked["signal_date"] = pairs.signal_date
    spearman = ranked.groupby("signal_date")[columns].corr().xs("probability", level=1)["return_20"]
    all_dates = pd.DatetimeIndex(sorted(frame.signal_date.unique()), name="signal_date")
    result = pd.DataFrame({"ic": pearson, "rank_ic": spearman, "n": groups.size()}).reindex(all_dates)
    result["n"] = result.n.fillna(0).astype(int)
    result.loc[result.n < 3, ["ic", "rank_ic"]] = np.nan
    result["model_year"] = int(frame.model_year.iloc[0])
    return result.reset_index()


def load_name_history(snapshot):
    from betalens.datafeed.query import historical_name
    rows = {}
    for path in sorted(snapshot.glob("names_*.parquet")):
        for row in pd.read_parquet(path).to_dict("records"):
            for key in ("start_date", "end_date"):
                row[key] = None if pd.isna(row[key]) else pd.Timestamp(row[key]).date()
            rows.setdefault(row["security_code"], []).append(row)
    def lookup(code, day):
        return historical_name(rows, code, pd.Timestamp(day) + pd.Timedelta(hours=23, minutes=59), "research") or ""
    return lookup


def latest_validation_baseline(dataset, receipt):
    b = receipt["boundaries"]
    train_start, val_start, test_start, as_of = [pd.Timestamp(b[k]) for k in
        ("train_start", "validation_start", "test_signal_start", "model_as_of")]
    counts = {"training": [0, 0.], "validation": [0, 0.]}
    cols = ["signal_date", "label", "label_end", "label_available_at"]
    for year in range(train_start.year, test_start.year + 1):
        path = dataset / "images" / f"{year}.parquet"
        if not path.exists():
            continue
        f = pd.read_parquet(path, columns=cols)
        known = f.label.notna() & f.label_end.notna() & f.label_available_at.notna()
        masks = {
            "training": known & f.signal_date.ge(train_start) & f.signal_date.lt(val_start)
                & f.label_end.lt(val_start) & f.label_available_at.lt(val_start),
            "validation": known & f.signal_date.ge(val_start) & f.signal_date.lt(test_start)
                & f.label_end.lt(test_start) & f.label_available_at.le(as_of),
        }
        for key, mask in masks.items():
            counts[key][0] += int(mask.sum())
            counts[key][1] += float(f.loc[mask, "label"].sum())
    assert counts["training"][0] == receipt["train_samples"]
    assert counts["validation"][0] == receipt["validation_samples"]
    prior = counts["training"][1] / counts["training"][0]
    val_rate = counts["validation"][1] / counts["validation"][0]
    return {"training_samples": counts["training"][0], "validation_samples": counts["validation"][0],
            "training_positive_rate": prior, "validation_positive_rate": val_rate,
            "training_prior_validation_log_loss": -val_rate * np.log(prior) - (1 - val_rate) * np.log1p(-prior),
            "half_probability_log_loss": float(np.log(2.))}


def make_plots(output, fits, history, annual, latest):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    years = sorted(fits.year.unique())
    fig, axes = plt.subplots(3, 6, figsize=(19, 9), sharex=True)
    colors = plt.get_cmap("tab10").colors
    for ax, year in zip(axes.flat, years):
        for seed, g in history[history.year.eq(year)].groupby("seed"):
            ax.plot(g.epoch, g.validation_loss, color=colors[int(seed)], alpha=.85, linewidth=1, label=f"seed {seed}")
            best = g.loc[g.validation_loss.idxmin()]
            ax.scatter(best.epoch, best.validation_loss, color=colors[int(seed)], s=12)
        mean_train = history[history.year.eq(year)].groupby("epoch").train_loss.mean()
        ax.plot(mean_train.index, mean_train, "--", color="gray", linewidth=1, label="mean training")
        ax.axhline(np.log(2), color="black", alpha=.35, linewidth=.7)
        ax.set_title(str(year)); ax.grid(alpha=.15)
    axes[0, 0].legend(fontsize=7)
    fig.suptitle("Validation loss by seed; dots mark selected best epochs; dashed gray: mean training loss", fontsize=13)
    fig.supxlabel("Epoch"); fig.supylabel("Cross entropy")
    fig.tight_layout(); fig.savefig(output / "training_curves.png", dpi=160); plt.close(fig)
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    axes[0].bar(annual.model_year.astype(str), annual.rank_ic, color="#287a98")
    axes[0].axhline(0, color="black", linewidth=.7)
    axes[0].tick_params(axis="x", labelrotation=75)
    axes[0].set_title("OOS daily 20-session Rank IC (2026 partial)")
    axes[1].plot(annual.model_year, annual.auc, marker="o", label="AUC")
    axes[1].axhline(.5, color="gray", linestyle="--"); axes[1].set_title("OOS binary AUC by execution year")
    axes[2].hist(latest.probability, bins=40, color="#287a98")
    axes[2].axvline(latest.loc[latest.target_weight.gt(0), "probability"].min(), color="#c64c30", label="Top-decile cutoff")
    axes[2].set_title(f"Latest scores: {latest.signal_date.iloc[0]:%Y-%m-%d}")
    axes[2].legend(fontsize=8)
    fig.tight_layout(); fig.savefig(output / "oos_diagnostics.png", dpi=160); plt.close(fig)


def _json_scalar(value):
    if isinstance(value, np.generic):
        return value.item()
    return value


def build_review(config_path, output_dir):
    from common import FACTOR_ROOT
    if str(FACTOR_ROOT) not in sys.path:
        sys.path.insert(0, str(FACTOR_ROOT))
    from factor_runtime.image_trend.evaluate import hac_mean
    from factor_runtime.image_trend.pipeline import rebalance_sessions

    config_path, output_dir = Path(config_path).absolute(), Path(output_dir).absolute()
    config = load_config(config_path, "workflow")
    r, t = config["research"], config["research"]["training"]
    dataset, checkpoints, scores = [Path(r[k]) for k in ("dataset_dir", "checkpoint_dir", "scores_dir")]
    dm = verify(dataset)
    sm = verify(scores)
    if sm["dataset_hash"] != dm["hash"]:
        raise ValueError("Scores and dataset identities differ")
    fits, histories, receipts = [], [], []
    for year in t["test_years"]:
        for seed in t["seeds"]:
            path = checkpoints / str(year) / f"seed_{seed}"
            f = read_json(path / "fit.json")
            ref = sm["checkpoints"][f"{year}/{seed}"]
            if not f["complete"] or f["dataset_hash"] != dm["hash"] or f["identity"] != ref["identity"]:
                raise ValueError(f"Invalid fit receipt: {path}")
            if file_hash(path / "best.pt") != f["checkpoint_hash"] or f["checkpoint_hash"] != ref["hash"]:
                raise ValueError(f"Damaged or different selected checkpoint: {path}")
            h = f["history"]
            values = np.array([x["validation_loss"] for x in h])
            if not np.isfinite(values).all() or not all(np.isfinite(x["train_loss"]) for x in h):
                raise ValueError("Non-finite fit history")
            best = int(np.argmin(values))
            if len(h) != f["epochs"] or not np.isclose(values[best], f["best_validation_loss"]):
                raise ValueError("Fit history disagrees with selected checkpoint")
            fits.append({"year": year, "seed": seed, "epochs": len(h), "best_epoch": best + 1,
                "first_train_loss": h[0]["train_loss"], "last_train_loss": h[-1]["train_loss"],
                "first_validation_loss": values[0], "best_validation_loss": values[best],
                "last_validation_loss": values[-1], "tail_without_improvement": len(h) - 1 - best,
                "early_stopped": len(h) < f["fit_options"]["max_epochs"], "fit_seconds": f["fit_seconds"],
                "train_samples": f["train_samples"], "validation_samples": f["validation_samples"]})
            histories.extend({"year": year, "seed": seed, **x} for x in h)
            receipts.append(f)
    fits, histories = pd.DataFrame(fits), pd.DataFrame(histories)
    calendar = pd.read_parquet(scores / "calendar.parquet").trade_date
    schedule = pd.DatetimeIndex(rebalance_sessions(calendar, r["evaluation"]["rebalance_anchor"], config["run"]["start_date"], config["run"]["end_date"]))
    last_scheduled = schedule.max()
    annual, daily, calibration, targets = [], [], [], []
    latest_frame = last_scheduled_frame = None
    score_observations = 0
    wanted = ["signal_date", "execution_date", "available_at", "code", "model_year", "probability", "label", "return_20"]
    for year in t["test_years"]:
        f = pd.read_parquet(scores / f"{year}.parquet", columns=wanted)
        if f.duplicated(["signal_date", "code"]).any() or not f.model_year.eq(year).all() or not f.execution_date.dt.year.eq(year).all():
            raise ValueError("Invalid OOS score identity")
        score_observations += len(f)
        d = daily_diagnostics(f)
        daily.append(d)
        annual.append({"model_year": year, **classification_metrics(f), "ic": d.ic.mean(), "rank_ic": d.rank_ic.mean(),
                       "observed_ic_days": int(d.rank_ic.notna().sum())})
        observed = f[f.label.notna()].copy()
        observed["probability_bin"] = np.minimum((observed.probability * 10).astype(int), 9)
        c = observed.groupby("probability_bin").agg(n=("label", "size"), mean_probability=("probability", "mean"), observed_positive_rate=("label", "mean")).reset_index()
        c["model_year"] = year
        calibration.append(c)
        for _, section in f[f.execution_date.isin(schedule)].groupby("signal_date"):
            ranked = target_section(section, config["run"]["n_quantiles"])
            targets.append(ranked[ranked.target_weight.gt(0)].copy())
        if f.execution_date.eq(last_scheduled).any():
            last_scheduled_frame = target_section(f[f.execution_date.eq(last_scheduled)], config["run"]["n_quantiles"])
        if latest_frame is None or f.signal_date.max() > latest_frame.signal_date.max():
            latest_frame = target_section(f[f.signal_date.eq(f.signal_date.max())], config["run"]["n_quantiles"])
        print(f"review year={year}: {len(f)} scores, {int(d.rank_ic.notna().sum())} labeled IC days", flush=True)
    annual, daily = pd.DataFrame(annual), pd.concat(daily, ignore_index=True)
    targets, calibration = pd.concat(targets, ignore_index=True), pd.concat(calibration, ignore_index=True)
    sums = targets.groupby("execution_date").target_weight.sum()
    if len(sums) != len(schedule) or not np.allclose(sums, 1.):
        raise ValueError("Historical target signals do not cover the configured schedule")
    lookup = load_name_history(dataset / "snapshot")
    for section in (latest_frame, last_scheduled_frame):
        section.insert(2, "name", [lookup(code, day) for code, day in zip(section.code, section.signal_date)])
    latest_targets = latest_frame[latest_frame.target_weight.gt(0)].copy()
    scheduled_targets = last_scheduled_frame[last_scheduled_frame.target_weight.gt(0)].copy()
    periods = {"complete_years": daily[daily.model_year.le(r["evaluation"]["complete_through_year"])],
               "all_available": daily, "latest_partial": daily[daily.model_year.eq(max(t["test_years"]))]}
    ic_summary = []
    for name, data in periods.items():
        days = pd.DatetimeIndex(calendar)
        days = days[(days >= data.signal_date.min()) & (days <= data.signal_date.max())]
        for key in ("ic", "rank_ic"):
            ic_summary.append({"period": name, "metric": key, **hac_mean(data.set_index("signal_date")[key].reindex(days), 19)})
    ic_summary = pd.DataFrame(ic_summary)
    baseline = latest_validation_baseline(dataset, receipts[-1])
    summary = {"generated_at": datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
        "complete_models": len(fits), "early_stopped_models": int(fits.early_stopped.sum()),
        "min_epochs": int(fits.epochs.min()), "median_epochs": float(fits.epochs.median()), "max_epochs": int(fits.epochs.max()),
        "mean_epochs": float(fits.epochs.mean()), "best_epoch_one_models": int(fits.best_epoch.eq(1).sum()),
        "mean_first_train_loss": float(fits.first_train_loss.mean()), "mean_last_train_loss": float(fits.last_train_loss.mean()),
        "mean_best_validation_loss": float(fits.best_validation_loss.mean()),
        "score_observations": score_observations, "latest_signal_date": str(latest_frame.signal_date.iloc[0].date()),
        "latest_candidate_execution_date": str(latest_frame.execution_date.iloc[0].date()),
        "latest_scored_securities": len(latest_frame), "latest_candidate_securities": len(latest_targets),
        "latest_candidate_weight_each": float(latest_targets.target_weight.iloc[0]),
        "latest_candidate_is_scheduled": bool(latest_frame.execution_date.iloc[0] in schedule),
        "last_scheduled_signal_date": str(last_scheduled_frame.signal_date.iloc[0].date()),
        "last_scheduled_execution_date": str(last_scheduled.date()), "last_scheduled_target_securities": len(scheduled_targets),
        "historical_target_dates": len(schedule), "historical_target_rows": len(targets),
        "latest_validation_baseline": baseline,
        "latest_oos_classification": {k: _json_scalar(v) for k, v in annual.iloc[-1].to_dict().items()},
        "ic_summary": ic_summary.where(pd.notna(ic_summary), None).to_dict("records"),
        "signal_contract": "Top decile by native equal-count grouping; equal-weight long targets; 20-session scheduled rebalances. Latest daily candidate is separate from scheduled targets.",
        "scope": "Historical research targets; no fills, current positions or live December signals inferred. Raw model probabilities are not calibrated confidence estimates.",
        "dataset_hash": dm["hash"], "scores_hash": sm["hash"], "frozen_config_hash": file_hash(config_path),
        "review_script_hash": file_hash(__file__)}
    with atomic_directory(output_dir) as output:
        tables = {"training_summary": fits, "training_history": histories, "annual_oos_diagnostics": annual,
            "daily_ic20": daily, "ic_summary": ic_summary, "calibration_bins": calibration,
            "latest_scores": latest_frame, "latest_candidate_targets": latest_targets,
            "last_scheduled_scores": last_scheduled_frame, "last_scheduled_targets": scheduled_targets,
            "historical_target_signals": targets}
        for name, table in tables.items():
            table.to_csv(output / f"{name}.csv", index=False, encoding="utf-8-sig")
        with pd.ExcelWriter(output / "training_and_signals.xlsx", engine="openpyxl") as writer:
            pd.DataFrame({"item": list(summary), "value": [str(v) for v in summary.values()]}).to_excel(writer, sheet_name="overview", index=False)
            for name, table in tables.items():
                table.to_excel(writer, sheet_name=name[:31], index=False)
            for sheet in writer.book.worksheets:
                sheet.freeze_panes = "A2"
                sheet.auto_filter.ref = sheet.dimensions
                for col in sheet.columns:
                    width = min(42, max(14, max(len(str(c.value or "")) for c in list(col)[:40]) + 2))
                    sheet.column_dimensions[col[0].column_letter].width = width
        make_plots(output, fits, histories, annual, latest_frame)
        write_json(output / "review_summary.json", summary)
        _write_html(output, summary, fits, annual, ic_summary, latest_frame, latest_targets, scheduled_targets)
        manifest(output, digest({"scores": sm["hash"], "config": summary["frozen_config_hash"], "script": summary["review_script_hash"]}),
                 dataset_hash=dm["hash"], scores_hash=sm["hash"], scope="training and target-signal review only")
    print(f"Review published: {output_dir}", flush=True)
    print(summary, flush=True)
    return summary


def _write_html(output, summary, fits, annual, ic_summary, latest, candidate, scheduled):
    def table(frame, fmt="%.6f"):
        return frame.to_html(index=False, border=0, float_format=lambda x: fmt % x, escape=True)
    def plot(name):
        encoded = base64.b64encode((output / name).read_bytes()).decode()
        return f'<img src="data:image/png;base64,{encoded}" alt="{name}">'
    year = int(annual.model_year.max())
    year_fits = fits[fits.year.eq(year)][["seed", "epochs", "best_epoch", "best_validation_loss", "last_validation_loss"]]
    shown = candidate[["rank", "code", "name", "probability", "target_weight"]].head(20).copy()
    links = ["training_and_signals.xlsx", "latest_scores.csv", "latest_candidate_targets.csv", "last_scheduled_targets.csv", "historical_target_signals.csv", "training_summary.csv", "training_history.csv"]
    links_html = " · ".join(f'<a href="{name}">{name}</a>' for name in links)
    text = f'''<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>图像趋势模型训练与信号审阅</title>
<style>body{{font:16px/1.65 system-ui,sans-serif;color:#182b3a;margin:32px auto;max-width:1400px;padding:0 22px}}h1,h2{{color:#12394a}}table{{border-collapse:collapse;width:100%;font-size:14px}}th,td{{padding:8px 10px;border-bottom:1px solid #dce4e8;text-align:right}}th{{background:#edf4f7;position:sticky;top:0}}img{{width:100%;height:auto}}.note{{background:#fff3d5;padding:14px 18px;border-left:4px solid #d59122}}.scroll{{overflow:auto;max-height:650px}}a{{color:#126a8b}}</style>
<h1>图像趋势模型训练与信号审阅</h1><p>生成时间：{html.escape(summary['generated_at'])}</p>
<p class="note">评分截至 <b>{summary['latest_signal_date']}</b>；没有 2026-12-08 实时信号。下表给出历史模型评分和目标权重，尚未通过成交验证，也不代表实际账户持仓。模型原始概率未经校准。</p>
<h2>训练是否结束、是否收敛</h2><p>{summary['complete_models']} 个模型均已完成；{summary['early_stopped_models']} 个按验证损失连续两轮不改善而早停；训练轮数 {summary['min_epochs']}–{summary['max_epochs']}，中位数 {summary['median_epochs']:g}。全部损失有限，均选择验证损失最低的 checkpoint。共有 {summary['best_epoch_one_models']} 个模型最佳轮次为第 1 轮。</p>
<p>训练损失跨模型均值从 {summary['mean_first_train_loss']:.6f} 降至 {summary['mean_last_train_loss']:.6f}。验证损失会回升或波动，说明继续拟合训练集未持续改善验证表现；这些证据支持“训练按早停规则结束”，不证明优化达到全局最优或模型具有稳定预测能力。</p>
{plot('training_curves.png')}<h2>{year} 年使用的 5 个模型</h2>{table(year_fits)}
<p>最新模型的验证基准：{html.escape(str(summary['latest_validation_baseline']))}。固定 0.5 概率的交叉熵为 ln(2)，仅作参照；训练期类别比例得到的固定预测，是额外的验证基准。</p>
<h2>样本外诊断</h2><p>AUC、分类准确率和 log loss 使用已观察到的 20 日涨跌标签；2026 年为部分年度。多数类准确率使用各年度事后类别比例，仅作诊断。IC 使用预测分数和未来 20 个交易日收益的日截面相关；ICIR 未年化，HAC 滞后 19 个交易日。</p>
{table(ic_summary)}<div class="scroll">{table(annual)}</div>{plot('oos_diagnostics.png')}
<h2>信号与目标持仓</h2><p>既定规则：评分等人数分为 10 组，最高组等权做多，20 个交易日调仓一次。没有用未来收益或标签选股。</p>
<ul><li>最新每日候选：{summary['latest_signal_date']} 收盘信号，下一交易日 {summary['latest_candidate_execution_date']}，评分 {len(latest)} 只，最高组 {len(candidate)} 只，每只目标权重 {summary['latest_candidate_weight_each']:.6%}。该日期是否属于既定调仓日：{summary['latest_candidate_is_scheduled']}。</li>
<li>最后一期计划调仓目标：{summary['last_scheduled_signal_date']} 信号 → {summary['last_scheduled_execution_date']}，共 {len(scheduled)} 只。该清单不等于之后的实际持仓；日间漂移、停牌、交易限制与成交未在此次审阅中模拟。</li></ul>
<p>最新每日候选前 20 名；完整清单、最后一期计划目标以及 {summary['historical_target_dates']} 期历史目标可下载。</p>{table(shown)}
<h2>审阅文件</h2><p>{links_html}</p><p>源数据及预测产物均为经过哈希验证的冻结研究产物。报告自身文件哈希列于 manifest.json。</p></html>'''
    (output / "review.html").write_text(text, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--output-dir", required=True)
    args = parser.parse_args()
    build_review(args.config, args.output_dir)


if __name__ == "__main__":
    main()
