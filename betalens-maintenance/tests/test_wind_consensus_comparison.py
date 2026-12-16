"""Meaningful data-boundary tests; no real database connections."""
from pathlib import Path
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "db_manager"))
from compare_wind_consensus import (aggregate_month, build_updates, cell_status,
                                    error_statistics, fiscal_common_sample, latest_updates, parse_wind)


def raw_row(record_id, date="2025-12-20", organization="A", researcher="P", **kwargs):
    row = dict(record_id=record_id, content_hash=record_id, export_id="export", sheet_name="2025", excel_row_no="2",
               security_code="000001.SZ", event_date=date, forecast_year="2025", organization=organization,
               researcher=researcher, available_at=None)
    for prefix in ["net_pro", "mb_income", "eps"]:
        for suffix in ["ye", "y1e"]:
            row[prefix + "_" + suffix] = "1" if prefix == "eps" else "100"
    row.update(kwargs)
    return row


def test_duplicate_export_rows_have_one_vote_and_all_provenance():
    updates, sources, audit = build_updates(pd.DataFrame([
        raw_row("a", content_hash="same"), raw_row("b", content_hash="same", export_id="second")]))
    assert audit["content_duplicates_removed"] == 1
    assert len(updates) == 2  # One institution, two target years.
    assert updates.profit.eq(1000000).all()
    assert updates.eps.eq(1).all()
    assert set(sources.record_id) == {"a", "b"}


def test_conflict_and_latest_missing_are_barriers_not_old_value_fill():
    updates, _, audit = build_updates(pd.DataFrame([
        raw_row("old", date="2025-12-01"),
        raw_row("new1", net_pro_ye="101"), raw_row("new2", net_pro_ye="102"),
        raw_row("b_old", date="2025-12-01", organization="B"),
        raw_row("b_new", organization="B", net_pro_ye=None)]))
    assert audit["researcher_conflicts"]["profit"] == 1
    latest = latest_updates(updates, pd.Timestamp("2025-12-25"))
    frame, contributors = aggregate_month(latest, pd.Timestamp("2025-12-25"), 120)
    assert frame.loc[frame.fy.eq(1) & frame.metric.eq("profit")].empty
    assert not contributors.loc[contributors.fy.eq(1)].metric.eq("profit").any()


def test_year_rollover_does_not_import_future_FY3():
    updates, _, _ = build_updates(pd.DataFrame([
        raw_row("prior"), raw_row("future", date="2026-01-02", forecast_year="2026")]))
    inclusive = latest_updates(updates, pd.Timestamp("2026-01-01"))
    frame, contributors = aggregate_month(inclusive, pd.Timestamp("2026-01-01"), 120)
    assert set(frame.fy) == {0, 1}  # Dec YE becomes prior year, Y+1E becomes FY1.
    assert contributors.event_date.max() == pd.Timestamp("2025-12-20")
    assert not frame.fy.isin([2, 3]).any()


def test_window_boundary_and_exclusive_date_cutoff():
    updates, _, _ = build_updates(pd.DataFrame([
        raw_row("same_day", date="2025-05-01", organization="A"),
        raw_row("boundary", date="2025-01-01", organization="B"),
        raw_row("too_old", date="2024-12-31", forecast_year="2024", organization="C")]))
    day = pd.Timestamp("2025-05-01")
    frame, contrib = aggregate_month(latest_updates(updates, day), day, 120)
    assert "B" in set(contrib.organization) and "C" not in set(contrib.organization)
    assert "A" in set(contrib.organization)
    _, strict = aggregate_month(latest_updates(updates, day, 1), day, 120)
    assert set(strict.organization) == {"B"}


def test_anonymous_identity_is_not_counted_as_multiple_institutions():
    updates, _, audit = build_updates(pd.DataFrame([
        raw_row("named"), raw_row("masked1", organization="****"),
        raw_row("masked2", organization="****"), raw_row("unknown_person", researcher="****")]))
    assert set(updates.organization) == {"A"}
    assert audit["masked_or_unknown_raw_rows"] == 3


def test_multiple_researchers_get_one_institution_vote():
    updates, _, _ = build_updates(pd.DataFrame([
        raw_row("a1", organization="A", researcher="P1", net_pro_ye="100"),
        raw_row("a2", organization="A", researcher="P2", net_pro_ye="300"),
        raw_row("b", organization="B", researcher="P3", net_pro_ye="500")]))
    day = pd.Timestamp("2025-12-25")
    rebuilt, _ = aggregate_month(latest_updates(updates, day), day, 120)
    value = rebuilt.loc[rebuilt.metric.eq("profit") & rebuilt.fy.eq(1)].iloc[0]
    assert value.n == 2
    assert value["mean"] == 350 * 10000  # ((100+300)/2 + 500)/2.


def test_zero_and_error_are_distinct_and_symmetric_error_is_finite():
    assert cell_status("0", "n") == ("zero", 0)
    assert cell_status("#N/A", "e")[0] == "error"
    assert cell_status(None, "n")[0] == "blank"
    frame = pd.DataFrame({"metric": ["profit"] * 3, "value": [0., -10., 100.], "mean": [0., 10., 100.]})
    result = error_statistics(frame, "mean")
    assert result["pairs"] == 3
    assert result["within_1pct"] == 2 / 3
    assert np.isfinite(result["median_symmetric_relative_error"])


def test_empty_history_produces_empty_typed_contract():
    updates, _, _ = build_updates(pd.DataFrame([raw_row("future")]))
    frame, contributors = aggregate_month(latest_updates(updates, pd.Timestamp("2015-01-01")), pd.Timestamp("2015-01-01"), 120)
    assert frame.empty and contributors.empty
    assert "mean" in frame and "update_id" in contributors


def test_workbook_parser_preserves_codes_cell_addresses_and_missingness(tmp_path):
    import openpyxl
    source = tmp_path / "source"
    source.mkdir()
    output = tmp_path / "output"
    (output / "inputs").mkdir(parents=True)
    (output / "tables").mkdir()
    for filename in ["一致预期-净利润.xlsx", "一致预期-营业收入.xlsx", "一致预期-每股收入.xlsx"]:
        book = openpyxl.Workbook()
        book.remove(book.active)
        for fy in [1, 2, 3]:
            name = {1: "FY11", 2: "FY2", 3: "FY33"}[fy] if "净利润" in filename else f"FY{fy}"
            sheet = book.create_sheet(name)
            sheet.append([None, 45658, 45689])  # 2025-01-01 and 2025-02-01.
            sheet.append(["000001.SZ", 0, "#N/A"])
            sheet.append(["T00018.SH", -1, None])
        book.save(source / filename)
    inv = parse_wind(source, output)
    assert len(inv["sheets"]) == 9
    frame = pd.read_parquet(output / "inputs" / "wind_profit_FY1.parquet")
    assert len(frame) == 4
    assert set(frame.security_code) == {"000001.SZ", "T00018.SH"}
    assert set(frame.status) == {"zero", "negative", "error", "blank"}
    zero = frame.loc[frame.status.eq("zero")].iloc[0]
    assert zero.raw_value == "0" and zero.excel_row == 2 and zero.excel_column == "B"
    assert zero.target_year == 2025
    assert inv["sheets"][0]["nonstandard_stock_codes"] == ["T00018.SH"]


def test_fiscal_diagnostic_compares_identical_cells_without_changing_FY(tmp_path):
    import json
    for folder in ["inputs", "details", "tables"]:
        (tmp_path / folder).mkdir()
    sheets, recon = [], []
    for metric in ["profit", "revenue", "eps"]:
        for fy in [1, 2]:
            relative = f"inputs/wind_{metric}_FY{fy}.parquet"
            pd.DataFrame({"security_code": ["000001.SZ"], "observation_date": [pd.Timestamp("2025-01-01")],
                "metric": [metric], "fy": [fy], "value": [100. * fy], "status": ["positive"],
                "target_year": [2024 + fy]}).to_parquet(tmp_path / relative, index=False)
            sheets.append({"fy": fy, "normalized_file": relative})
        for fy, value in [(0, 99.), (1, 150.), (2, 190.)]:
            recon.append({"security_code": "000001.SZ", "observation_date": pd.Timestamp("2025-01-01"),
                          "metric": metric, "fy": fy, "mean": value, "n": 1})
    (tmp_path / "inputs" / "wind_inventory.json").write_text(json.dumps({"sheets": sheets}))
    pd.DataFrame(recon).to_parquet(tmp_path / "details" / "reconstructed_120d_lag0.parquet", index=False)
    result, _ = fiscal_common_sample(tmp_path)
    one = result.loc[result.metric.eq("profit") & result.fy.eq(1)].iloc[0]
    assert one.same_sample_pairs == 1
    assert np.isclose(one.current_year_error, .4)
    assert np.isclose(one.prior_year_error, 2 / 199)
    assert one.prior_closer_share == 1
    pairs = pd.read_parquet(tmp_path / "details" / "fiscal_alignment_same_sample.parquet")
    assert set(pairs.fy) == {1, 2}  # Labels preserved in the diagnostic output.
