"""Verify a listing-pause repair using ordinary database and backtest APIs.

Baseline records the original failure and complete quote fingerprints. Published
acceptance checks every exchange-open day, main accounting with/without fees,
and group accounting through the first actual trading day after the pause.
No source rows, quotes, status readers or execution methods are patched.
"""
from __future__ import annotations

from argparse import ArgumentParser
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import json
import os
import traceback

import numpy as np
import pandas as pd

from betalens.datafeed import Datafeed
from betalens.backtest import BacktestBase
from betalens.factor.group_accounting import calculate_groups, ResearchExecutionContext


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n")


def quote_fingerprints(code, backend):
    result = {}
    for table in ("market_daily_raw", "market_daily_post_adjusted"):
        with Datafeed(table, backend=backend) as feed:
            with feed._reader.snapshot():
                rows = feed._reader.rows(table, filters=[("asset_type", "=", "stock"),
                    ("security_code", "=", code)], order=[("trade_date", "ASC")])
        content = json.dumps(rows, sort_keys=True, default=str, ensure_ascii=False)
        result[table] = {"rows": len(rows), "sha256": sha256(content.encode()).hexdigest()}
    return result


def check(candidate, backend, phase, baseline):
    code = candidate["stock"]
    first = pd.Timestamp(candidate["proposed_events"][0]["effective_from"])
    restart = pd.Timestamp(candidate["proposed_events"][1]["effective_from"])
    entered = pd.Timestamp(candidate["last_quote_before"])
    record = dict(backend=backend, code=code, phase=phase, passed=False,
                  pause_start=str(first.date()), restart_date=str(restart.date()))
    try:
        record["quote_fingerprints"] = quote_fingerprints(code, backend)
        with Datafeed("market_daily_post_adjusted", backend=backend) as feed:
            bars = feed.query_backtest_bars([code], entered, restart, ("open", "close"))
            days = pd.DatetimeIndex(feed.query_backtest_calendar(entered, restart)).normalize()
        with Datafeed("stock_suspension_intervals_versions", backend=backend) as feed:
            status = feed.query_trade_status_matrix([code], list(days), granularity="day")
        failure_day = pd.Timestamp(candidate["first_failure_date"])
        value = status.at[failure_day, code]
        record["failed_day_status"] = None if pd.isna(value) else int(value)
        record["status_evidence"] = status.attrs
        record["unknown_status_days"] = int(status[code].isna().sum())
        if phase == "baseline":
            assert pd.isna(value), "Original reported status gap is no longer present"
            record["passed"] = True
            return record
        original = next(row for row in baseline["checks"] if row["backend"] == backend and row["code"] == code)
        assert record["quote_fingerprints"] == original["quote_fingerprints"], "Quote data changed"
        wanted = days[(days >= first) & (days < restart)]
        assert len(wanted) > 0
        assert status.loc[wanted, code].notna().all(), "Pause coverage has unknown open days"
        assert status.loc[wanted, code].eq(0).all(), "Some pause days allow trading"
        assert int(status.at[restart, code]) == 1, "First real trading day is still blocked"
        assert status.attrs["missing_quote_policy"] == "unknown"
        assert status.attrs["nontradable_inference_count"] == 0
        assert any(e["code"] == code and e["effective_from"] == str(first.date())
                   for e in status.attrs["listing_pause_events"])
        record["verified_pause_days"] = len(wanted)
        record["restart_status"] = int(status.at[restart, code])
        record["quote_gap_rows_in_pause"] = int(bars.trade_date.between(first, restart, inclusive="left").sum())
        assert record["quote_gap_rows_in_pause"] == 0, "Unexpected real quotes inside the pause"
        bar = bars.loc[bars.trade_date.eq(restart)].iloc[0]
        at = restart + pd.Timedelta(hours=9, minutes=30)
        targets = pd.DatetimeIndex([entered, first, restart]) + pd.Timedelta(hours=9, minutes=30)
        weights = pd.DataFrame({code: [1., 1., 1.], "cash": [0., 0., 0.]}, index=targets)
        record["main"] = []
        for fee in (0., 0.0003):
            bt = BacktestBase(weights, "listing_pause_repair_" + code, 1_000_000,
                              ptc=fee, metric="open", end_date=restart + pd.Timedelta(hours=15), verbose=False)
            run = dict(fee=fee, calculation_version=bt.calculation_version,
                final_units=float(bt.position[code].iloc[-1]), execution_policy=bt.execution_policy,
                trades=bt.rebalance_log.to_dict("records"))
            record["main"].append(run)
            sells = bt.rebalance_log.loc[bt.rebalance_log.direction.eq("sell")]
            assert len(sells) == 1 and sells.source.iloc[0] == "listing_pause", "Expected exactly one listing-pause exit"
            assert sells.datetime.iloc[0] == at, "Listing-pause exit did not use the first trading open"
            np.testing.assert_allclose(sells.price.iloc[0], float(bar.raw_open))
            assert float(bt.position[code].iloc[-1]) == 0
            assert len(bt.rebalance_log) == 2, "A post-pause strategy target reopened the holding"
            paused_values = bt.daily_position_value.loc[
                bt.daily_position_value.index.normalize().isin(wanted), code]
            assert paused_values.gt(0).all(), "Suspended holdings were erased"
            assert not bt.rebalance_log.datetime.dt.normalize().isin(wanted).any()
            run.update(sell_datetime=str(at), raw_sell_price=float(sells.price.iloc[0]))
        close = bars.pivot(index="trade_date", columns="code", values="close").reindex(days)
        opening = bars.pivot(index="trade_date", columns="code", values="open").reindex(days)
        volume = bars.pivot(index="trade_date", columns="code", values="volume").reindex(days)
        schedule = pd.DataFrame({"signal_date": pd.DatetimeIndex([entered, first, restart]),
                                 "target_ts": targets, "valid": True})
        factors = pd.DataFrame({"signal_date": schedule.signal_date, "code": code,
                               "group": 1, "factor_value": 1.})
        context = ResearchExecutionContext(status=status, volume=volume, open_prices=opening,
            lifecycles=status.attrs.get("suspension_lifecycle", {}), end_time=restart + pd.Timedelta(hours=15))
        nav, _ = calculate_groups(close, close, factors, schedule, 1,
                                  metric="close", execution_context=context)
        trades = context.audit["executions"]
        sells = trades.loc[trades.side.eq("sell")]
        assert len(sells) == 1 and sells.reason.iloc[0] == "listing_pause_exit"
        assert sells.datetime.iloc[0] == at
        np.testing.assert_allclose(sells.price.iloc[0], float(bar.open))
        assert len(trades) == 2
        assert not trades.datetime.dt.normalize().isin(wanted).any()
        accounting = context.audit["accounting"]
        held = accounting.loc[accounting.datetime.dt.normalize().isin(wanted)]
        assert held.position_value.gt(0).all()
        np.testing.assert_allclose(held.cash, 0., atol=1e-12)
        assert float(accounting.position_value.iloc[-1]) == 0
        record["group"] = dict(sell_datetime=str(at), adjusted_sell_price=float(sells.price.iloc[0]),
            final_nav=float(nav.iloc[-1, 0]), policy=context.audit["policy"],
            trades=trades.to_dict("records"))
        record["passed"] = True
    except Exception as exc:
        record["error"] = {"type": type(exc).__name__, "message": str(exc), "traceback": traceback.format_exc()}
    return record


def main():
    parser = ArgumentParser(__doc__)
    parser.add_argument("--source-plan", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--phase", choices=["baseline", "published"], required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--targets", nargs="+", choices=["postgres", "clickhouse"], default=["postgres"])
    args = parser.parse_args()
    plan = json.loads(args.source_plan.read_text())
    baseline = json.loads(args.baseline.read_text()) if args.baseline else None
    if args.phase == "published" and baseline is None:
        parser.error("Published acceptance requires --baseline")
    result = dict(at=datetime.now().astimezone().isoformat(), phase=args.phase,
                  source_plan_sha256=sha256(args.source_plan.read_bytes()).hexdigest(), checks=[])
    if baseline:
        assert baseline["source_plan_sha256"] == result["source_plan_sha256"]
    for backend in args.targets:
        os.environ["BETALENS_BACKEND"] = backend
        for candidate in plan["candidates"]:
            record = check(candidate, backend, args.phase, baseline)
            result["checks"].append(record)
            save(args.output, result)
            print(backend, candidate["stock"], "PASS" if record["passed"] else "FAIL",
                  record.get("failed_day_status"), record.get("verified_pause_days"),
                  record.get("error", ""), flush=True)
    if not all(row["passed"] for row in result["checks"]):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
