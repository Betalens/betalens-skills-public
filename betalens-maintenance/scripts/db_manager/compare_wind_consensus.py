"""Read-only comparison of supplied Wind monthly panels and analyst exports.

Run with the research environment through scripts/run.py db-manager
compare_wind_consensus. Inputs and results must be outside source repositories.
No business service is constructed and no database write connection is opened.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import html
import json
from pathlib import Path
import re
import unicodedata
from zipfile import ZipFile

from lxml import etree as ET
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
REL = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
METRICS = {"profit": "净利润", "revenue": "营业收入", "eps": "每股收益 EPS"}
PREFIX = {"profit": "net_pro", "revenue": "mb_income", "eps": "eps"}
WINDOWS = (90, 120, 180, 365)
KEYS = ["security_code", "observation_date", "metric", "fy"]


def log(message):
    print(datetime.now(timezone.utc).strftime("%H:%M:%S UTC"), message, flush=True)


def sha256(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def write_json(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2,
                                    default=str, allow_nan=False), encoding="utf-8")


def save_csv(frame, path):
    frame.to_csv(path, index=False, encoding="utf-8-sig")


def external_directory(path):
    path = Path(path).expanduser().absolute()
    if any((parent / ".git").is_file() or (parent / ".git" / "HEAD").is_file()
           for parent in (path, *path.parents)):
        raise ValueError("Private inputs/results must be outside source repositories")
    return path


@contextmanager
def read_connection(config):
    import psycopg2
    params = dict(json.loads(Path(config).expanduser().read_text())["postgres"])
    schema = params.pop("schema", "betalens")
    conn = psycopg2.connect(**params, connect_timeout=10,
                            application_name="wind_consensus_comparison_readonly")
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor() as cursor:
            cursor.execute("SET TIME ZONE 'UTC'")
            cursor.execute("SET statement_timeout='300s'")
            cursor.execute("SET lock_timeout='5s'")
        yield conn, schema
    finally:
        conn.rollback()
        conn.close()


def freeze_database(config, output):
    """Freeze exact source text and annual unit references in one RO snapshot."""
    from psycopg2 import sql
    receipt = output / "inputs" / "database_snapshot.json"
    if receipt.exists():
        saved = json.loads(receipt.read_text())
        for name, item in saved["files"].items():
            if sha256(output / "inputs" / name) != item["sha256"]:
                raise ValueError("Frozen input hash changed: " + name)
        log("Verified frozen database snapshot")
        return saved
    text_columns = ("security_code sec_name organization researcher last_rating pre_rating adj_direction "
                    "new_target_price last_target_price last_rating_date eps_y1a eps_ye eps_y1e eps_date "
                    "eps_gr_y eps_gr_y1 pe_y1a pe_ye pe_y1e peg_y peg_y1 net_pro_y1a net_pro_ye "
                    "net_pro_y1e mb_income_y1a mb_income_ye mb_income_y1e roe_y1a roe_ye roe_y1e "
                    "roa_y1a roa_ye roa_y1e ev_ebitda_y1a ev_ebitda_ye ev_ebitda_y1e close "
                    "csrc_industry wind_industry export_id sheet_name excel_row_no forecast_year "
                    "record_id content_hash quality_flags event_date available_at availability_basis "
                    "data_quality_status source_name ingested_at").split()
    receipt_data = {"files": {}, "created_at": datetime.now(timezone.utc).isoformat()}
    with read_connection(config) as (conn, schema):
        with conn.cursor() as cursor:
            cursor.execute("SELECT current_database(),pg_current_snapshot()::text,"
                           "current_setting('transaction_read_only')")
            database, snapshot, readonly = cursor.fetchone()
            assert readonly == "on"
            receipt_data.update(database=database, schema=schema, snapshot=snapshot,
                                transaction_read_only=readonly)
        selects = [
            ("forecasts.parquet", sql.SQL("SELECT {} FROM {} ORDER BY record_id").format(
                sql.SQL(",").join(sql.SQL("{}::text AS {}").format(sql.Identifier(c), sql.Identifier(c))
                                  for c in text_columns), sql.Identifier(schema, "analyst_forecast_record"))),
            ("exports.parquet", sql.SQL("SELECT * FROM {} ORDER BY export_id,sheet_name").format(
                sql.Identifier(schema, "analyst_forecast_export"))),
            ("annual_financials.parquet", sql.SQL("""SELECT security_code::text,period_end::text,
                net_income_attributable::text AS profit,revenue::text,basic_eps::text AS eps,
                actual_announcement_date::text,announcement_date::text,version_id::text,update_flag::text
                FROM {} WHERE statement_type='income' AND report_type='1'
                AND extract(month FROM period_end)=12 AND extract(day FROM period_end)=31
                ORDER BY security_code,period_end,coalesce(actual_announcement_date,announcement_date)
                DESC NULLS LAST,version_id DESC""").format(sql.Identifier(schema, "fundamental_periodic"))),
        ]
        for name, query in selects:
            log("Freezing read-only input " + name)
            path = output / "inputs" / name
            count = 0
            writer = None
            with conn.cursor(name="comparison_" + name.replace(".", "_")) as cursor:
                cursor.itersize = 25000
                cursor.execute(query)
                columns = None
                while batch := cursor.fetchmany(25000):
                    columns = columns or [d.name for d in cursor.description]
                    # Exact decimal source strings, including export metadata.
                    arrays = [pa.array([None if x is None else str(x) for x in values], type=pa.string())
                              for values in zip(*batch)]
                    table = pa.Table.from_arrays(arrays, names=columns)
                    if writer is None:
                        writer = pq.ParquetWriter(path, table.schema, compression="zstd")
                    writer.write_table(table)
                    count += len(batch)
            if writer is not None:
                writer.close()
            else:
                raise ValueError("Required input is empty: " + name)
            receipt_data["files"][name] = {"rows": count, "sha256": sha256(path),
                                            "query": query.as_string(conn)}
            log(f"  {count:,} rows")
    write_json(receipt, receipt_data)
    return receipt_data


def xml_rows(archive, part, strings):
    with archive.open(part) as stream:
        for _, row in ET.iterparse(stream, events=("end",), tag=NS + "row"):
            values = {}
            for cell in row:
                if cell.tag != NS + "c":
                    continue
                ref = cell.get("r")
                raw = cell.findtext(NS + "v")
                kind = cell.get("t", "n")
                if kind == "s" and raw is not None:
                    raw = strings[int(raw)]
                elif kind == "inlineStr":
                    raw = "".join(cell.itertext())
                if cell.find(NS + "f") is not None:
                    raise ValueError("Formula cell requires independent evaluation: " + str(ref))
                values[re.sub(r"\d+$", "", ref)] = (raw, kind)
            yield int(row.get("r")), values
            row.clear()
            while row.getprevious() is not None:
                del row.getparent()[0]


def cell_status(raw, kind):
    if raw is None or raw == "":
        return "blank", np.nan
    if kind == "e" or raw.startswith("#"):
        return "error", np.nan
    try:
        value = float(raw)
    except (ValueError, TypeError):
        return "invalid", np.nan
    if not np.isfinite(value):
        return "invalid", np.nan
    return ("zero" if value == 0 else "negative" if value < 0 else "positive"), value


def parse_wind(directory, output):
    inventory_path = output / "inputs" / "wind_inventory.json"
    if inventory_path.exists():
        inv = json.loads(inventory_path.read_text())
        for item in inv["files"]:
            if sha256(directory / item["file_name"]) != item["sha256"]:
                raise ValueError("Wind workbook changed")
        for item in inv["sheets"]:
            if sha256(output / item["normalized_file"]) != item["normalized_sha256"]:
                raise ValueError("Normalized workbook changed")
        log("Verified normalized workbook hashes")
        return inv
    inv = {"files": [], "sheets": []}
    seen_metrics = set()
    for path in sorted(directory.glob("*.xlsx")):
        metric = "profit" if "净利润" in path.name else "revenue" if "营业收入" in path.name else "eps" if "每股" in path.name else None
        if metric is None or metric in seen_metrics:
            raise ValueError("Unexpected or duplicate metric workbook: " + path.name)
        seen_metrics.add(metric)
        file_hash = sha256(path)
        inv["files"].append({"file_name": path.name, "sha256": file_hash, "bytes": path.stat().st_size})
        with ZipFile(path) as archive:
            strings = []
            if "xl/sharedStrings.xml" in archive.namelist():
                with archive.open("xl/sharedStrings.xml") as stream:
                    for _, item in ET.iterparse(stream, events=("end",), tag=NS + "si"):
                        strings.append("".join(item.itertext()))
                        item.clear()
            workbook = ET.fromstring(archive.read("xl/workbook.xml"))
            properties = workbook.find(NS + "workbookPr")
            epoch = pd.Timestamp("1904-01-01" if properties is not None and properties.get("date1904") in {"1", "true"} else "1899-12-30")
            relations = {r.get("Id"): r.get("Target") for r in ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))}
            horizons = set()
            for sheet in workbook.find(NS + "sheets"):
                name = sheet.get("name")
                fy = {"FY1": 1, "FY11": 1, "FY2": 2, "FY3": 3, "FY33": 3}.get(name)
                if fy is None or fy in horizons:
                    raise ValueError("Ambiguous worksheet: " + str(name))
                horizons.add(fy)
                part = relations[sheet.get(REL + "id")]
                part = part.lstrip("/") if part.startswith("/") else "xl/" + part
                log(f"Reading {path.name} / {name}")
                rows = xml_rows(archive, part, strings)
                header_no, header = next(rows)
                assert header_no == 1
                dates = {}
                for col, (raw, kind) in header.items():
                    if col == "A" or raw is None:
                        continue
                    day = epoch + pd.Timedelta(days=float(raw))
                    if day != day.normalize():
                        raise ValueError("Non-date header")
                    dates[col] = day
                if len(set(dates.values())) != len(dates):
                    raise ValueError("Duplicate observation date")
                chronological = sorted(dates.values())
                if chronological != list(pd.date_range(chronological[0], chronological[-1], freq="MS")):
                    raise ValueError("Dates are not a continuous monthly-start sequence")
                codes, buffers, numbers, statuses, excel_rows = [], [], [], [], []
                for row_no, values in rows:
                    code = values.get("A", (None, None))[0]
                    if not code and not any(v[0] for v in values.values()):
                        continue
                    if not code or not re.fullmatch(r"[A-Z0-9]{6}\.(SZ|SH|BJ)", code):
                        raise ValueError(f"Invalid stock code at {name}!A{row_no}: {code}")
                    codes.append(code)
                    excel_rows.append(row_no)
                    raw_values, numeric_values, kind_values = [], [], []
                    for col in dates:
                        raw, kind = values.get(col, (None, "n"))
                        status, numeric = cell_status(raw, kind)
                        raw_values.append(raw)
                        numeric_values.append(numeric)
                        kind_values.append(status)
                    buffers.extend(raw_values)
                    numbers.extend(numeric_values)
                    statuses.extend(kind_values)
                if len(set(codes)) != len(codes):
                    raise ValueError("Duplicate stock rows require explicit resolution")
                n_dates = len(dates)
                frame = pd.DataFrame({
                    "security_code": pd.Categorical(np.repeat(codes, n_dates)),
                    "observation_date": np.tile(np.array(list(dates.values()), dtype="datetime64[ns]"), len(codes)),
                    "metric": pd.Categorical([metric] * len(buffers)), "fy": np.int8(fy),
                    "value": numbers, "raw_value": buffers, "status": pd.Categorical(statuses),
                    "file_name": pd.Categorical([path.name] * len(buffers)),
                    "sheet_name": pd.Categorical([name] * len(buffers)),
                    "excel_row": np.repeat(excel_rows, n_dates),
                    "excel_column": pd.Categorical(np.tile(list(dates), len(codes))),
                })
                frame["target_year"] = (frame.observation_date.dt.year + fy - 1).astype("int16")
                dest = Path("inputs") / f"wind_{metric}_FY{fy}.parquet"
                frame.to_parquet(output / dest, index=False, compression="zstd")
                counts = Counter(statuses)
                assert sum(counts.values()) == len(codes) * n_dates == len(frame)
                inv["sheets"].append({"file_name": path.name, "sheet_name": name,
                    "metric": metric, "fy": fy, "stocks": len(codes), "dates": n_dates,
                    "nonstandard_stock_codes": [c for c in codes if not re.fullmatch(r"\d{6}\.(SZ|SH|BJ)", c)],
                    "start": str(chronological[0].date()), "end": str(chronological[-1].date()),
                    "cells": len(frame), **{k: counts[k] for k in ["positive", "negative", "zero", "error", "blank", "invalid"]},
                    "normalized_file": str(dest), "normalized_sha256": sha256(output / dest)})
                log(f"  {len(frame):,} cells; nonzero {counts['positive'] + counts['negative']:,}; zero {counts['zero']:,}")
        assert horizons == {1, 2, 3}
    assert seen_metrics == set(METRICS)
    save_csv(pd.DataFrame(inv["sheets"]), output / "tables" / "wind_inventory.csv")
    write_json(inventory_path, inv)
    return inv


def normalize_identity(value):
    return " ".join(unicodedata.normalize("NFKC", str(value or "")).split())


def identified(value):
    return bool(value and "*" not in value and value.lower() not in {"none", "null", "nan", "n/a", "未知", "--", "-"})


def build_updates(raw):
    """Researcher conflicts are explicit barriers, not previous-value fill."""
    raw = raw.copy()
    raw["event_date"] = pd.to_datetime(raw.event_date)
    raw["forecast_year"] = pd.to_numeric(raw.forecast_year).astype(int)
    for col in ["organization", "researcher"]:
        raw[col] = raw[col].map(normalize_identity)
    raw["named_org"] = raw.organization.map(identified)
    raw["named_person"] = raw.researcher.map(identified)
    raw["named"] = raw.named_org & raw.named_person
    # Content-level repetitions across files and physical rows have no vote.
    unique = raw.sort_values("record_id").drop_duplicates("content_hash").copy()
    pieces = []
    for suffix, offset in [("ye", 0), ("y1e", 1)]:
        frame = unique[["security_code", "event_date", "forecast_year", "organization", "researcher", "named", "record_id", "content_hash"]].copy()
        frame["target_year"] = frame.forecast_year + offset
        frame["source_horizon"] = suffix
        for metric, prefix in PREFIX.items():
            frame[metric] = unique[prefix + "_" + suffix]
        pieces.append(frame)
    long = pd.concat(pieces, ignore_index=True)
    long["person_key"] = long.researcher
    long.loc[~long.named, "person_key"] += " | " + long.loc[~long.named, "content_hash"]
    keys = ["security_code", "target_year", "event_date", "organization", "person_key"]
    grouped = long.groupby(keys, sort=True, observed=True)
    long["research_id"] = grouped.ngroup()
    people = grouped.agg(research_id=("research_id", "first"), named=("named", "first"),
                         source_count=("record_id", "size"), **{m: (m, "first") for m in METRICS})
    counts = grouped[list(METRICS)].nunique(dropna=True)
    for metric in METRICS:
        people[metric + "_conflict"] = counts[metric].gt(1)
        people[metric] = pd.to_numeric(people[metric], errors="coerce") * (1 if metric == "eps" else 10000)
        people.loc[people[metric + "_conflict"], metric] = np.nan
    people = people.reset_index()
    named = people.loc[people.named]
    ikeys = ["security_code", "target_year", "event_date", "organization"]
    inst = named.groupby(ikeys, sort=True, observed=True)
    updates = inst.agg(**{m: (m, "median") for m in METRICS},
                       **{m + "_conflict": (m + "_conflict", "any") for m in METRICS},
                       researchers=("research_id", "size")).reset_index()
    for metric in METRICS:
        updates.loc[updates[metric + "_conflict"], metric] = np.nan
    updates["update_id"] = np.arange(len(updates), dtype="int64")
    links = people.loc[people.named, ikeys + ["research_id"]].merge(updates[ikeys + ["update_id"]], on=ikeys, validate="many_to_one")
    source_map = long[["research_id", "record_id", "source_horizon"]].merge(links[["research_id", "update_id"]], on="research_id", how="left", validate="many_to_one")
    # Include every duplicate physical source row in the provenance chain.
    identities = raw[["content_hash", "record_id", "export_id", "sheet_name", "excel_row_no"]]
    source_map = source_map.rename(columns={"record_id": "canonical_record_id"}).merge(
        unique[["record_id", "content_hash"]].rename(columns={"record_id": "canonical_record_id"}), on="canonical_record_id", validate="many_to_one")
    source_map = source_map.merge(identities, on="content_hash", validate="many_to_many")
    audit = {"raw_rows": len(raw), "unique_content_rows": len(unique),
             "content_duplicates_removed": len(raw) - len(unique), "research_observations": len(people),
             "named_raw_rows": int(raw.named.sum()), "masked_or_unknown_raw_rows": int((~raw.named).sum()),
             "known_org_unknown_person_rows": int((raw.named_org & ~raw.named_person).sum()),
             "institution_updates": len(updates), "unique_stocks": int(raw.security_code.nunique()),
             "min_event_date": str(raw.event_date.min().date()), "max_event_date": str(raw.event_date.max().date()),
             "base_year_differs_from_event_year": int(raw.forecast_year.ne(raw.event_date.dt.year).sum()),
             "known_available_at_rows": int(raw.available_at.notna().sum()),
             "researcher_conflicts": {m: int(people[m + "_conflict"].sum()) for m in METRICS},
             "institution_conflict_barriers": {m: int(updates[m + "_conflict"].sum()) for m in METRICS}}
    return updates.sort_values(["event_date", "update_id"]), source_map, audit


def latest_updates(updates, day, cutoff_lag=0):
    cutoff = pd.Timestamp(day) - pd.Timedelta(days=cutoff_lag)
    # Retain the prior year too, solely for separately labeled alignment diagnostics.
    chosen = updates.loc[updates.event_date.le(cutoff) & updates.target_year.between(day.year - 1, day.year + 1)]
    return chosen.sort_values(["event_date", "update_id"]).drop_duplicates(
        ["security_code", "target_year", "organization"], keep="last")


def aggregate_month(latest, day, window):
    active = latest.loc[latest.event_date.ge(day - pd.Timedelta(days=window))].copy()
    frames, contributors = [], []
    for metric in METRICS:
        good = active.loc[np.isfinite(active[metric])].copy()
        if good.empty:
            continue
        good["age_days"] = (day - good.event_date).dt.days
        group = good.groupby(["security_code", "target_year"], observed=True)
        frame = group.agg(mean=(metric, "mean"), median=(metric, "median"), n=(metric, "size"),
                          oldest_age=("age_days", "max"), newest_age=("age_days", "min")).reset_index()
        frame["metric"] = metric
        frame["observation_date"] = day
        frame["fy"] = (frame.target_year - day.year + 1).astype("int8")
        frames.append(frame)
        good["metric"] = metric
        good["observation_date"] = day
        good["fy"] = (good.target_year - day.year + 1).astype("int8")
        good = good.rename(columns={metric: "value"})
        contributors.append(good[["security_code", "target_year", "observation_date", "fy", "metric", "organization", "event_date", "update_id", "value", "age_days"]])
    frame_columns = ["security_code", "target_year", "mean", "median", "n", "oldest_age", "newest_age", "metric", "observation_date", "fy"]
    contributor_columns = ["security_code", "target_year", "observation_date", "fy", "metric", "organization", "event_date", "update_id", "value", "age_days"]
    return (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=frame_columns),
            pd.concat(contributors, ignore_index=True) if contributors else pd.DataFrame(columns=contributor_columns))


def correlation(x, y):
    if len(x) < 3 or np.ptp(x) == 0 or np.ptp(y) == 0:
        return np.nan
    return float(np.corrcoef(x, y)[0, 1])


def error_statistics(frame, aggregation):
    valid = frame.value.notna() & frame[aggregation].notna()
    pair = frame.loc[valid]
    if pair.empty:
        return {"pairs": 0}
    wind, rebuilt = pair.value.to_numpy(float), pair[aggregation].to_numpy(float)
    delta = rebuilt - wind
    absolute = np.abs(delta)
    denominator = np.abs(wind) + np.abs(rebuilt)
    relative = np.divide(2 * absolute, denominator, out=np.zeros_like(absolute), where=denominator != 0)
    atol = 0.00005 if str(pair.metric.iloc[0]) == "eps" else 1.0
    close = absolute <= atol + 1e-6 * np.maximum(np.abs(wind), np.abs(rebuilt))
    return {"pairs": len(pair), "pearson": correlation(wind, rebuilt),
            "spearman": correlation(pd.Series(wind).rank().to_numpy(), pd.Series(rebuilt).rank().to_numpy()),
            "mean_bias": float(delta.mean()), "mae": float(absolute.mean()),
            "rmse": float(np.sqrt(np.mean(delta ** 2))), "median_absolute_error": float(np.median(absolute)),
            "median_symmetric_relative_error": float(np.median(relative)),
            "p90_symmetric_relative_error": float(np.quantile(relative, .9)),
            "p95_symmetric_relative_error": float(np.quantile(relative, .95)),
            "near_equal_rate": float(close.mean()), "within_1pct": float((relative <= .01).mean()),
            "within_5pct": float((relative <= .05).mean()), "within_10pct": float((relative <= .1).mean()),
            "same_sign_rate": float((np.sign(wind) == np.sign(rebuilt)).mean())}


def summary_rows(frame, parameters, dimensions=()):
    rows = []
    groupkeys = ["metric", "fy", *dimensions]
    for key, group in frame.groupby(groupkeys, observed=True, dropna=False):
        base = dict(zip(groupkeys, key if isinstance(key, tuple) else (key,))) | parameters
        for aggregation in ["mean", "median"]:
            for minimum in ([1, 3] if not dimensions else [1]):
                qualified = group.loc[group.n.ge(minimum)]
                populations = ["numeric_including_zero", "both_nonzero"] if not dimensions else ["both_nonzero"]
                for population in populations:
                    selected = qualified if population == "numeric_including_zero" else qualified.loc[qualified.value.ne(0) & qualified[aggregation].ne(0)]
                    rows.append(base | {"aggregation": aggregation, "minimum_institutions": minimum,
                                        "population": population} | error_statistics(selected, aggregation))
    return rows


def coverage_rows(frame, parameters):
    rows = []
    for (metric, fy, date), group in frame.groupby(["metric", "fy", "observation_date"], observed=True):
        numeric = group.value.notna()
        nonzero = numeric & group.value.ne(0)
        inst = group.n.ge(1)
        inst3 = group.n.ge(3)
        rows.append(parameters | {"metric": metric, "fy": fy, "observation_date": date,
            "wind_grid_stocks": int(group.status.notna().sum()), "wind_numeric": int(numeric.sum()),
            "wind_nonzero": int(nonzero.sum()), "wind_zero": int((numeric & ~nonzero).sum()),
            "institutions_1plus": int(inst.sum()), "institutions_3plus": int(inst3.sum()),
            "both_numeric": int((numeric & inst).sum()), "both_wind_nonzero": int((nonzero & inst).sum()),
            "wind_only_nonzero": int((nonzero & ~inst).sum()), "institution_only_vs_nonzero": int((inst & ~nonzero).sum()),
            "institution_only_outside_wind_grid": int((inst & group.status.isna()).sum())})
    return rows


def unit_validation(raw, financials, output):
    raw = raw.copy()
    raw["target_year"] = pd.to_numeric(raw.forecast_year).astype(int) - 1
    # This is a descriptive unit check against latest retained annual financials.
    actual = financials.drop_duplicates(["security_code", "period_end"], keep="first").copy()
    actual["target_year"] = pd.to_datetime(actual.period_end).dt.year
    rows = []
    for metric, prefix in PREFIX.items():
        values = raw[["security_code", "target_year", prefix + "_y1a"]].copy()
        values["source_prior_actual"] = pd.to_numeric(values.pop(prefix + "_y1a"), errors="coerce")
        values = values.groupby(["security_code", "target_year"], observed=True).agg(
            source_prior_actual=("source_prior_actual", "median"), distinct_prior_actuals=("source_prior_actual", "nunique")).reset_index()
        ref = actual[["security_code", "target_year", metric]].copy()
        ref["financial_actual"] = pd.to_numeric(ref.pop(metric), errors="coerce")
        matched = values.merge(ref, on=["security_code", "target_year"], validate="one_to_one")
        matched = matched.loc[matched.source_prior_actual.notna() & matched.financial_actual.notna() & matched.financial_actual.ne(0)].copy()
        matched["metric"] = metric
        for scale in ([1] if metric == "eps" else [1, 10000, 100000000]):
            error = (matched.source_prior_actual * scale - matched.financial_actual).abs() / matched.financial_actual.abs()
            rows.append({"metric": metric, "multiplier": scale, "stock_years": len(matched),
                         "median_relative_error": error.median(), "within_1pct": error.le(.01).mean(),
                         "within_5pct": error.le(.05).mean(),
                         "conflicting_stock_year_prior_actuals": int(matched.distinct_prior_actuals.gt(1).sum())})
        matched["converted_prior_actual"] = matched.source_prior_actual * (1 if metric == "eps" else 10000)
        matched.to_parquet(output / "details" / f"unit_matches_{metric}.parquet", index=False, compression="zstd")
    result = pd.DataFrame(rows)
    save_csv(result, output / "tables" / "unit_validation.csv")
    return result


def load_wind(output, inv, horizons=(1, 2)):
    frames = []
    for item in inv["sheets"]:
        if item["fy"] in horizons:
            frame = pd.read_parquet(output / item["normalized_file"], columns=KEYS + ["value", "status", "target_year"])
            for name in ["security_code", "metric", "status"]:
                frame[name] = frame[name].astype(str)
            frames.append(frame)
    return pd.concat(frames, ignore_index=True)


def inventory_extras(raw, wind, inv, output):
    db_codes = set(raw.security_code)
    wind_codes = set(wind.security_code)
    rows = [{"security_code": c, "in_wind_grid": c in wind_codes, "in_database_history": c in db_codes,
             "six_digit_exchange_code": bool(re.fullmatch(r"\d{6}\.(SZ|SH|BJ)", c))}
            for c in sorted(db_codes | wind_codes)]
    save_csv(pd.DataFrame(rows), output / "tables" / "stock_universe.csv")
    year = pd.to_numeric(raw.forecast_year)
    overview = raw.assign(forecast_year=year).groupby("forecast_year").agg(
        raw_records=("record_id", "size"), stocks=("security_code", "nunique"),
        first_event=("event_date", "min"), last_event=("event_date", "max")).reset_index()
    save_csv(overview, output / "tables" / "database_yearly_inventory.csv")
    quality = []
    for item in inv["sheets"]:
        frame = pd.read_parquet(output / item["normalized_file"], columns=["observation_date", "value", "status"])
        for date, group in frame.groupby("observation_date", observed=True):
            quality.append({"metric": item["metric"], "fy": item["fy"], "observation_date": date,
                "grid_stocks": len(group), "numeric": int(group.value.notna().sum()),
                "nonzero": int((group.value.notna() & group.value.ne(0)).sum()),
                "zero": int(group.value.eq(0).sum()), "negative": int(group.value.lt(0).sum()),
                "error": int(group.status.eq("error").sum()), "blank": int(group.status.eq("blank").sum())})
    save_csv(pd.DataFrame(quality), output / "tables" / "wind_monthly_quality.csv")
    return {"wind_grid_stocks": len(wind_codes), "database_history_stocks": len(db_codes),
            "shared_stock_codes": len(wind_codes & db_codes), "wind_grid_only_codes": len(wind_codes - db_codes),
            "database_only_codes": len(db_codes - wind_codes)}


def run_comparison(output, inv, updates, wind):
    dates = sorted(wind.observation_date.unique())
    all_summary, all_monthly, all_coverage, strata, fiscal = [], [], [], [], []
    for lag in [0, 1]:
        # At most one year of active updates is materialized at a time.
        books = [(pd.Timestamp(day), latest_updates(updates, pd.Timestamp(day), lag)) for day in dates]
        for window in WINDOWS:
            params = {"window_days": window, "cutoff_lag_days": lag}
            log(f"Rebuilding monthly consensus: {window} days / lag {lag}")
            rebuilt = []
            contributor_writer = None
            contributor_path = output / "details" / "contributors_120d_inclusive.parquet"
            for day, latest in books:
                frame, contributors = aggregate_month(latest, day, window)
                rebuilt.append(frame)
                if window == 120 and lag == 0:
                    contributors = contributors.loc[contributors.fy.isin([1, 2])]
                    if not contributors.empty:
                        table = pa.Table.from_pandas(contributors, preserve_index=False)
                        if contributor_writer is None:
                            contributor_writer = pq.ParquetWriter(contributor_path, table.schema, compression="zstd")
                        contributor_writer.write_table(table)
            if contributor_writer:
                contributor_writer.close()
            recon = pd.concat(rebuilt, ignore_index=True)
            recon.to_parquet(output / "details" / f"reconstructed_{window}d_lag{lag}.parquet", index=False, compression="zstd")
            primary = recon.loc[recon.fy.isin([1, 2])].drop(columns="target_year")
            matched = wind.merge(primary, on=KEYS, how="outer", validate="one_to_one")
            matched["target_year"] = matched.observation_date.dt.year + matched.fy - 1
            all_summary.extend(summary_rows(matched, params))
            all_monthly.extend(summary_rows(matched, params, ["observation_date"]))
            all_coverage.extend(coverage_rows(matched, params))
            if window == 120 and lag == 0:
                matched["calendar_year"] = matched.observation_date.dt.year
                matched["calendar_month"] = matched.observation_date.dt.month
                matched["institution_bucket"] = pd.cut(matched.n, [0, 1, 2, 4, 9, np.inf], labels=["1", "2", "3-4", "5-9", "10+"])
                matched.to_parquet(output / "details" / "matched_120d_inclusive.parquet", index=False, compression="zstd")
                for dim in ["calendar_year", "calendar_month", "institution_bucket"]:
                    strata.extend(summary_rows(matched, params, [dim]))
                outliers = []
                for (metric, fy), group in matched.groupby(["metric", "fy"], observed=True):
                    group = group.loc[group.value.notna() & group["mean"].notna()].copy()
                    group["symmetric_relative_error"] = (2 * (group["mean"] - group.value).abs() / (group["mean"].abs() + group.value.abs())).fillna(0)
                    group["absolute_error"] = (group["mean"] - group.value).abs()
                    for kind in ["symmetric_relative_error", "absolute_error"]:
                        outliers.append(group.nlargest(30, kind).assign(selection=kind))
                save_csv(pd.concat(outliers, ignore_index=True), output / "tables" / "largest_differences.csv")
                # Diagnostic only: requested FY labels remain unchanged.
                for offset in [-1, 0, 1]:
                    alternate = recon.copy()
                    alternate["fy"] = alternate.fy - offset
                    alternate = alternate.loc[alternate.fy.isin([1, 2])].drop(columns="target_year")
                    aligned = wind.merge(alternate, on=KEYS, how="inner", validate="one_to_one")
                    fiscal.extend(summary_rows(aligned, {"target_year_offset": offset}, ["observation_date"]))
            save_csv(pd.DataFrame(all_summary), output / "tables" / "comparison_summary.csv")
            save_csv(pd.DataFrame(all_monthly), output / "tables" / "comparison_monthly.csv")
            save_csv(pd.DataFrame(all_coverage), output / "tables" / "coverage_monthly.csv")
            log(f"  completed {window} days / lag {lag}; {len(primary):,} reconstructed metric cells")
        del books
    save_csv(pd.DataFrame(strata), output / "tables" / "comparison_strata.csv")
    save_csv(pd.DataFrame(fiscal), output / "tables" / "fiscal_alignment_diagnostics.csv")


def acceptance(output, inv, updates):
    matched = pd.read_parquet(output / "details" / "matched_120d_inclusive.parquet")
    contributors = pd.read_parquet(output / "details" / "contributors_120d_inclusive.parquet")
    check = {"nine_sheets": len(inv["sheets"]) == 9,
             "cell_totals_closed": all(sum(s[k] for k in ["positive", "negative", "zero", "error", "blank", "invalid"]) == s["cells"] == s["stocks"] * s["dates"] for s in inv["sheets"]),
             "matched_keys_unique": not matched.duplicated(KEYS).any(),
             "institution_votes_unique": not contributors.duplicated(KEYS + ["organization"]).any(),
             "no_future_contributors": bool(contributors.event_date.le(contributors.observation_date).all()),
             "all_contributors_within_120_days": bool(contributors.age_days.between(0, 120).all()),
             "target_year_alignment": bool(contributors.target_year.eq(contributors.observation_date.dt.year + contributors.fy - 1).all()),
             "only_FY1_FY2_reconstructed": bool(contributors.fy.isin([1, 2]).all())}
    aggregate = contributors.groupby(KEYS, observed=True).agg(mean=("value", "mean"), median=("value", "median"), n=("value", "size")).reset_index()
    finite = matched.loc[matched.n.notna(), KEYS + ["mean", "median", "n"]]
    joined = finite.merge(aggregate, on=KEYS, suffixes=("_saved", "_recomputed"), validate="one_to_one")
    check["all_contributor_aggregates_reproduce"] = len(joined) == len(finite) == len(aggregate) and all(
        np.allclose(joined[m + "_saved"], joined[m + "_recomputed"], rtol=1e-12, atol=1e-8) for m in ["mean", "median", "n"])
    # Verify latest-row property independently for deterministic samples.
    sample = contributors.sample(min(60, len(contributors)), random_state=20261215)
    latest_ok = []
    for r in sample.itertuples(index=False):
        history = updates.loc[updates.security_code.eq(r.security_code) & updates.target_year.eq(r.target_year) &
                              updates.organization.eq(r.organization) & updates.event_date.le(r.observation_date)]
        latest_ok.append(not history.empty and history.event_date.max() == r.event_date)
    check["sampled_latest_rows_correct"] = all(latest_ok)
    save_csv(sample, output / "tables" / "acceptance_contributor_samples.csv")
    write_json(output / "acceptance.json", {"checks": {k: bool(v) for k, v in check.items()}, "all_passed": bool(all(check.values())),
               "matched_rows": len(matched), "contributors": len(contributors), "sampled_latest_rows": len(latest_ok)})
    if not all(check.values()):
        raise AssertionError("Acceptance failure: " + str(check))
    log("All data acceptance checks passed")


def quality_comparisons(output):
    """Distinguish file-level EPS holes from missing analyst input fields."""
    rows = []
    for fy in [1, 2, 3]:
        profit = pd.read_parquet(output / "inputs" / f"wind_profit_FY{fy}.parquet", columns=["security_code", "observation_date", "value"])
        eps = pd.read_parquet(output / "inputs" / f"wind_eps_FY{fy}.parquet", columns=["security_code", "observation_date", "value"])
        paired = profit.merge(eps, on=["security_code", "observation_date"], suffixes=("_profit", "_eps"), validate="one_to_one")
        profit_nonzero = paired.value_profit.notna() & paired.value_profit.ne(0)
        eps_missing = paired.value_eps.isna() | paired.value_eps.eq(0)
        denominator = int(profit_nonzero.sum())
        rows.append({"fy": fy, "profit_nonzero_cells": denominator,
                     "eps_missing_or_zero_on_profit_nonzero": int((profit_nonzero & eps_missing).sum()),
                     "eps_hole_share": float((profit_nonzero & eps_missing).sum() / denominator) if denominator else np.nan,
                     "eps_nonzero_without_profit_nonzero": int((~profit_nonzero & ~eps_missing).sum())})
    result = pd.DataFrame(rows)
    save_csv(result, output / "tables" / "cross_metric_coverage.csv")
    columns = [prefix + "_" + suffix for prefix in PREFIX.values() for suffix in ["ye", "y1e"]]
    raw = pd.read_parquet(output / "inputs" / "forecasts.parquet", columns=columns)
    raw_quality = []
    for col in columns:
        values = pd.to_numeric(raw[col], errors="coerce")
        raw_quality.append({"field": col, "raw_rows": len(values), "numeric": int(values.notna().sum()),
                            "missing": int(values.isna().sum()), "zero": int(values.eq(0).sum()),
                            "negative": int(values.lt(0).sum())})
    raw_quality = pd.DataFrame(raw_quality)
    save_csv(raw_quality, output / "tables" / "analyst_field_quality.csv")
    return result, raw_quality


def fiscal_common_sample(output):
    """Compare calendar-year and prior-year alignment on identical nonzero cells."""
    inv = json.loads((output / "inputs" / "wind_inventory.json").read_text())
    wind = load_wind(output, inv)
    wind = wind.loc[wind.value.notna() & wind.value.ne(0), KEYS + ["value"]]
    recon = pd.read_parquet(output / "details" / "reconstructed_120d_lag0.parquet")
    current = recon.loc[recon.fy.isin([1, 2]), KEYS + ["mean", "n"]].rename(columns={"mean": "current_year_mean", "n": "current_n"})
    prior = recon.loc[recon.fy.isin([0, 1]), KEYS + ["mean", "n"]].copy()
    prior["fy"] = prior.fy + 1
    prior = prior.rename(columns={"mean": "prior_year_mean", "n": "prior_n"})
    pairs = wind.merge(current, on=KEYS, validate="one_to_one").merge(prior, on=KEYS, validate="one_to_one")
    pairs = pairs.loc[pairs.current_year_mean.ne(0) & pairs.prior_year_mean.ne(0)].copy()
    pairs["calendar_month"] = pairs.observation_date.dt.month
    for label, column in [("current", "current_year_mean"), ("prior", "prior_year_mean")]:
        pairs[label + "_error"] = 2 * (pairs[column] - pairs.value).abs() / (pairs[column].abs() + pairs.value.abs())
    pairs["prior_closer"] = pairs.prior_error.lt(pairs.current_error)
    grouped = pairs.groupby(["metric", "fy", "calendar_month"], observed=True).agg(
        same_sample_pairs=("value", "size"), current_year_error=("current_error", "median"),
        prior_year_error=("prior_error", "median"), prior_closer_share=("prior_closer", "mean")).reset_index()
    save_csv(grouped, output / "tables" / "fiscal_alignment_same_sample.csv")
    pairs.to_parquet(output / "details" / "fiscal_alignment_same_sample.parquet", index=False, compression="zstd")
    examples = pairs.loc[pairs.security_code.eq("000001.SZ") & pairs.observation_date.isin(pd.to_datetime(["2016-01-01", "2020-01-01", "2026-01-01"]))]
    save_csv(examples, output / "tables" / "fiscal_alignment_examples.csv")
    return grouped, examples


def render_report(output):
    import plotly.express as px
    import plotly.io as pio
    summary = pd.read_csv(output / "tables" / "comparison_summary.csv")
    monthly = pd.read_csv(output / "tables" / "comparison_monthly.csv", parse_dates=["observation_date"])
    coverage = pd.read_csv(output / "tables" / "coverage_monthly.csv", parse_dates=["observation_date"])
    quality = pd.read_csv(output / "tables" / "wind_monthly_quality.csv", parse_dates=["observation_date"])
    inventory = pd.read_csv(output / "tables" / "wind_inventory.csv")
    units = pd.read_csv(output / "tables" / "unit_validation.csv")
    cross_metric, raw_quality = quality_comparisons(output)
    same_sample, fiscal_examples = fiscal_common_sample(output)
    audit = json.loads((output / "audit.json").read_text())
    accepted = json.loads((output / "acceptance.json").read_text())
    main = summary.loc[summary.window_days.eq(120) & summary.cutoff_lag_days.eq(0) & summary.population.eq("both_nonzero") & summary.minimum_institutions.eq(1)]
    main_mean = main.loc[main.aggregation.eq("mean")]
    fields = ["metric", "fy", "aggregation", "pairs", "pearson", "spearman", "median_symmetric_relative_error", "p90_symmetric_relative_error", "within_1pct", "within_5pct", "within_10pct", "near_equal_rate"]
    save_csv(main[fields], output / "tables" / "main_results.csv")
    def table(frame, translations=None):
        frame = frame.copy()
        if "metric" in frame:
            frame["metric"] = frame.metric.map(METRICS).fillna(frame.metric)
        if "aggregation" in frame:
            frame["aggregation"] = frame.aggregation.replace({"mean": "均值", "median": "中位数"})
        names = {"metric": "指标", "fy": "FY", "aggregation": "机构汇总", "pairs": "匹配数", "pearson": "Pearson", "spearman": "Spearman", "median_symmetric_relative_error": "相对误差中位数", "p90_symmetric_relative_error": "相对误差P90", "within_1pct": "差≤1%", "within_5pct": "差≤5%", "within_10pct": "差≤10%", "near_equal_rate": "近似一致率", "window_days": "窗口天数", "cutoff_lag_days": "截面提前天数", "multiplier": "金额倍数", "stock_years": "股票年度数", "median_relative_error": "实际值相对误差中位数", "minimum_institutions": "最低机构数"}
        percentages = {"median_symmetric_relative_error", "p90_symmetric_relative_error", "within_1pct", "within_5pct", "within_10pct", "near_equal_rate", "median_relative_error", "zero_share", "nonzero_share", "eps_hole_share", "current_year_error", "prior_year_error", "prior_closer_share"}
        for c in frame.columns:
            if c in percentages:
                frame[c] = frame[c].map(lambda v: f"{v:.2%}" if pd.notna(v) else "—")
            elif pd.api.types.is_float_dtype(frame[c]):
                frame[c] = frame[c].map(lambda v: f"{v:,.4f}" if pd.notna(v) else "—")
        frame = frame.rename(columns=names | (translations or {}))
        return '<div class="table-scroll">' + frame.to_html(index=False, escape=True, border=0) + '</div>'
    figures = []
    def chart(fig, filename):
        fig.update_layout(template="plotly_white", height=650, font={"family": "Arial, Microsoft YaHei, sans-serif"}, margin={"t": 90})
        pio.write_html(fig, output / "figures" / filename, include_plotlyjs=True, full_html=True)
        figures.append(fig.to_html(include_plotlyjs=True if not figures else False, full_html=False))
    q = quality.copy()
    q["series"] = q.metric.map(METRICS) + " FY" + q.fy.astype(str)
    chart(px.line(q, x="observation_date", y="nonzero", color="series", title="Wind 每月非零值股票数（零值另报，不视作已证实缺失）", labels={"observation_date": "观察日期", "nonzero": "非零值股票数", "series": "指标与口径"}), "wind_coverage.html")
    cov = coverage.loc[coverage.window_days.eq(120) & coverage.cutoff_lag_days.eq(0)].copy()
    cov["series"] = cov.metric.map(METRICS) + " FY" + cov.fy.astype(str)
    chart(px.line(cov, x="observation_date", y=["both_wind_nonzero", "wind_only_nonzero", "institution_only_vs_nonzero"], facet_col="fy", facet_row="metric", title="双方覆盖的交集和独有部分（120日、至少一家机构）", labels={"observation_date": "观察日期", "value": "股票数", "variable": "覆盖类别"}), "coverage_overlap.html")
    mon = monthly.loc[monthly.window_days.eq(120) & monthly.cutoff_lag_days.eq(0) & monthly.aggregation.eq("mean")].copy()
    mon["series"] = mon.metric.map(METRICS) + " FY" + mon.fy.astype(str)
    chart(px.line(mon, x="observation_date", y="median_symmetric_relative_error", color="series", title="逐月数值差异：双方非零、机构等权均值", labels={"observation_date": "观察日期", "median_symmetric_relative_error": "对称相对误差中位数", "series": "指标与口径"}), "monthly_difference.html")
    fiscal = pd.read_csv(output / "tables" / "fiscal_alignment_diagnostics.csv", parse_dates=["observation_date"])
    diag = fiscal.loc[fiscal.aggregation.eq("mean")].copy()
    diag["calendar_month"] = diag.observation_date.dt.month
    diag_summary = diag.groupby(["metric", "fy", "target_year_offset", "calendar_month"], observed=True).agg(
        monthly_median_error=("median_symmetric_relative_error", "median"), monthly_median_spearman=("spearman", "median"), total_pairs=("pairs", "sum")).reset_index()
    save_csv(diag_summary, output / "tables" / "fiscal_alignment_by_calendar_month.csv")
    chart(px.line(diag_summary, x="calendar_month", y="monthly_median_error", color="target_year_offset", facet_col="fy", facet_row="metric", title="财年对齐诊断：目标年偏移 -1/0/+1（不改变用户指定主口径）", labels={"calendar_month": "观察月份", "monthly_median_error": "跨年月度误差中位数", "target_year_offset": "目标年偏移"}), "fiscal_alignment.html")
    best = summary.loc[summary.population.eq("both_nonzero") & summary.minimum_institutions.eq(1)].sort_values("median_symmetric_relative_error").groupby(["metric", "fy"], observed=True).head(1)
    inv_display = inventory[["metric", "fy", "stocks", "dates", "cells", "positive", "negative", "zero", "error", "blank"]].copy()
    inv_display["zero_share"] = inv_display.zero / inv_display.cells
    inv_display["nonzero_share"] = (inv_display.positive + inv_display.negative) / inv_display.cells
    avg_cov = cov.groupby(["metric", "fy"], observed=True)[["wind_nonzero", "institutions_1plus", "institutions_3plus", "both_wind_nonzero", "wind_only_nonzero", "institution_only_vs_nonzero"]].mean().reset_index()
    field_map = pd.DataFrame([
        ["净利润", "一致预期-净利润.xlsx", "net_pro_ye / net_pro_y1e", "机构原值×10,000，统一为元"],
        ["营业收入", "一致预期-营业收入.xlsx", "mb_income_ye / mb_income_y1e（源标签：主营业务收入）", "机构原值×10,000，统一为元"],
        ["每股收益EPS", "一致预期-每股收入.xlsx（用户确认EPS）", "eps_ye / eps_y1e", "不缩放，元/股"],
    ], columns=["指标", "Wind文件", "机构预测字段", "比较单位"])
    main_three = summary.loc[summary.window_days.eq(120) & summary.cutoff_lag_days.eq(0) & summary.population.eq("both_nonzero") & summary.minimum_institutions.eq(3) & summary.aggregation.eq("median")]
    features = pd.DataFrame([
        ["颗粒度", "股票×观察日期×FY口径的汇总值", "逐机构、研究员、预测日期的原始观测"],
        ["共同指标", "净利润、营业收入、EPS", "YE与Y+1E均有上述字段；金额原值为万元"],
        ["预测期限", "FY1/FY2/FY3：用户定义为当年/次年/后年", "只有YE、Y+1E；同截面无法提供FY3"],
        ["附加信息", "此批文件无机构成员、机构数、汇总算法", "评级、目标价、估值、盈利能力等；部分为导出快照字段"],
        ["可做研究", "月度预期水平、期限结构、粗粒度修正", "机构广度、分歧、预测修订、研究员能力等"],
        ["历史可得性", "日期标签不能证明真实历史到达时间和版本", "available_at全部未知，预测日期仅为描述性截面对齐依据"],
    ], columns=["维度", "Wind月频一致预期", "机构预测大全"])
    conclusions = []
    for r in main_mean.itertuples(index=False):
        conclusions.append(f"{METRICS[r.metric]} FY{r.fy}：{r.pairs:,.0f} 个非零匹配，Spearman={r.spearman:.4f}，相对误差中位数 {r.median_symmetric_relative_error:.2%}，差不超过5%的占比 {r.within_5pct:.2%}。")
    comparison_count = int(main_mean.pairs.sum())
    eps_hole_text = "；".join(f"FY{r.fy}有{r.eps_missing_or_zero_on_profit_nonzero:,}格的EPS为缺失或0，占{r.eps_hole_share:.2%}" for r in cross_metric.itertuples(index=False))
    january = same_sample.loc[same_sample.metric.eq("profit") & same_sample.fy.eq(1) & same_sample.calendar_month.eq(1)].iloc[0]
    fiscal_text = f"在净利润FY1的1月同一批{int(january.same_sample_pairs):,}个非零匹配中，按用户指定的当年对齐，相对误差中位数为{january.current_year_error:.2%}；改与上一年目标的已存预测比较，降至{january.prior_year_error:.2%}，{january.prior_closer_share:.2%}的样本更接近上一年度预测。"
    report = f'''<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Wind一致预期与机构预测大全对比</title>
<style>body{{font:16px/1.75 Arial,"Microsoft YaHei",sans-serif;color:#203044;max-width:1400px;margin:auto;padding:32px;background:#f8fafc}}h1,h2,h3{{line-height:1.4;color:#102c4c}}section{{background:white;padding:24px;margin:20px 0;border:1px solid #e0e7ef;border-radius:12px}}table{{border-collapse:collapse;white-space:nowrap;font-size:13px;width:100%}}td,th{{padding:8px 12px;border-bottom:1px solid #e1e8f0;text-align:right}}th{{background:#edf3fa}}td:first-child,th:first-child{{text-align:left}}.table-scroll{{overflow:auto}}.note{{background:#fff7df;padding:16px;border-left:4px solid #dfaa35}}a{{color:#1266b1}}code{{background:#edf1f5;padding:2px 5px}}li{{margin:6px 0}}.lead{{font-size:19px}}</style>
<h1>Wind 月频一致预期与机构预测大全对比</h1><p>研究日期：2026-12-15（Asia/Shanghai）｜数据库只读｜无数据入库</p>
<section><h2>结果概览</h2><p class="lead">两者共享盈利预测信息，但本批数据不能直接等同或无损互换。按指定日历财年映射，机构明细可以重建 FY1/FY2 的候选共识，无法整体重建FY3；年初另有明显的财年偏移线索。</p>
<p>主比较固定用户指定财年：FY1=观察当年，FY2=次年，FY3=后年；使用120自然日、每家机构一票、预测日期≤观察日期。六个指标期限组合共 {comparison_count:,} 个非零匹配。以下数字只描述匹配交集，不代表全市场覆盖。</p><ul>{''.join('<li>'+x+'</li>' for x in conclusions)}</ul>
<p>相关性反映共同排序或规模信息，不能证明数值一致。金额指标的跨股票规模差异尤其可能抬高总体 Pearson；应同时看逐月排序、相对误差和覆盖交集。</p><p class="note">{fiscal_text} 主结果仍按指定口径计算，没有自动重贴FY标签；这组对照提示，使用数据前必须核验年初是否随年报披露切换。</p></section>
<section><h2>数据结构与用途</h2>{table(features)}{table(field_map)}<p>源字段“主营业务收入”与Wind文件“营业收入”的财务定义仍须原始指标说明确认；本次按用户指定指标进行数值对照，不将高相关性当作字段定义完全相同的证明。</p><p>本次 PostgreSQL 原始记录 {audit['analyst']['raw_rows']:,} 条，{audit['analyst']['unique_stocks']:,} 只股票，日期 {audit['analyst']['min_event_date']}—{audit['analyst']['max_event_date']}。Wind 每张表 5,965 行股票、143个每月1日标签，2015-01-01—2026-11-01，共九张表。</p>
<p>股票代码全集交集 {audit['universe']['shared_stock_codes']:,} 只，Wind网格独有 {audit['universe']['wind_grid_only_codes']:,} 只，机构历史独有 {audit['universe']['database_only_codes']:,} 只。这是代码全集比较，Wind网格包含大量无值股票，不能称为预测覆盖数。机构2009—2011年的记录只用于全集说明；2012—2014无观测，影响2015年初尾随窗口完整性。</p></section>
<section><h2>文件质量与零值</h2>{table(inv_display)}<p>净利润工作表原名FY11/FY2/FY33按已确认顺序解释为FY1/FY2/FY3；每股收入文件按用户确认的EPS处理。未改写原文件。保留每个原始单元格文本、数值状态和地址。</p>
<p class="note">零值与错误的编码差异很大。营业收入和EPS部分期限大量出现0，而净利润对应格可能为#N/A。零值没有自动被改成缺失；主数值表展示双方非零结果，完整汇总另含所有数值。排除零值仅为敏感性口径，不能据此宣称所有0都无效。</p>
<p>EPS还有额外的文件覆盖问题：在净利润非零的位置，{eps_hole_text}。这些格子不能从匹配样本的高相关性得到验证，也不能只解释为机构原始EPS缺失。下表和机构原字段清单保留了区分依据，具体原因仍需导出参数证明。</p>{table(cross_metric, {"profit_nonzero_cells":"净利润非零格数", "eps_missing_or_zero_on_profit_nonzero":"对应EPS缺失或0", "eps_hole_share":"对应缺口占比", "eps_nonzero_without_profit_nonzero":"仅EPS非零格数"})}
<p>机构原始六个预测字段的缺失、零值和负值：</p>{table(raw_quality)}<p>Excel中的特殊代码T00018.SH已保留，在股票全集清单中标记为非六位数字代码，没有静默删除。</p>{figures[0]}</section>
<section><h2>单位核验</h2>{table(units)}<p>净利润、收入的机构原值乘10,000转换为元；EPS不缩放。核验使用同一只读快照的上一年度实际值字段与本地最新保留年报比较，每个股票年度先汇总不同导出实际值。年报只用于金额尺度检查，没有进入共识。EPS可能受股本和复权口径影响，误差不能简单归为单位错误。</p></section>
<section><h2>覆盖交集与独有覆盖</h2><p>下表为143个观察日的平均股票数，按指标、FY分别统计。机构覆盖要求该目标年、该指标有至少一家有效实名机构；并列至少三家机构覆盖。覆盖交集只排除Wind零值，机构真实零预测仍计为覆盖。</p>{table(avg_cov)}{figures[1]}<p>详细月度分母、零值和独有覆盖见 <a href="tables/coverage_monthly.csv">coverage_monthly.csv</a>；FY3仅在Wind质量与覆盖表中统计，不与未来机构记录匹配。</p></section>
<section><h2>主口径数值比较</h2>{table(main[fields])}<p>差值定义为“重建值−Wind值”。对称相对误差=2×|差值|/(|重建值|+|Wind值|)，双方为0时记0。表内1%/5%/10%均采用该误差。近似一致判据为金额1元或EPS 0.00005的绝对容差，再加百万分之一相对容差。均值和中位数均为机构等权；不是按研报条数加权。</p>{figures[2]}</section>
<section><h2>窗口与日期敏感性</h2><p>对90/120/180/365自然日窗口，以及预测日期≤D、预测日期&lt;D各做一次重建。窗口左端含D−N，右端按截断规则；提前一天仅改变右端。下表逐指标期限展示相对误差中位数最小的候选，只是本地拟合诊断，并非对Wind算法的识别或样本外结论。</p>{table(best[["metric","fy","window_days","cutoff_lag_days","aggregation","pairs","median_symmetric_relative_error","within_5pct"]])}<p>与现有因子口径相近的“120日、至少三家、机构中位数”子样本：</p>{table(main_three[fields])}<p>完整结果另含至少三家机构门槛及保留零值口径：<a href="tables/comparison_summary.csv">comparison_summary.csv</a>。每月结果在 <a href="tables/comparison_monthly.csv">comparison_monthly.csv</a>，年度、日历月份及机构数分层在 <a href="tables/comparison_strata.csv">comparison_strata.csv</a>。</p></section>
<section><h2>财年切换诊断</h2><p>主结果始终遵循用户指定的当年/次年定义。另用现有历史明细比较目标年−1、原定义、目标年+1，观察年初月份是否有不同的对齐线索。该诊断不改变主映射，也不证明源文件使用动态年报口径；不同偏移的可匹配交集不同，应结合匹配数解读，不能用更小的误差单独确定口径。</p>{figures[3]}
<p class="note">为排除交集不同造成的偏差，另对同一批股票×日期同时拥有“原定义”和“目标年−1”预测的非零样本比较：{fiscal_text} 这不是只由不同样本数造成的现象。仍需原始指标参数或披露时间证据，才能区分财年滚动、导出日期含义及其他成品规则。</p>
{table(same_sample.loc[same_sample.calendar_month.isin([1,2,3,4])], {"calendar_month":"观察月份", "same_sample_pairs":"共同匹配数", "current_year_error":"原定义误差中位数", "prior_year_error":"目标年−1误差中位数", "prior_closer_share":"目标年−1更近占比"})}
<p>源Excel日期是每月1日，并无可验证的时刻、月份归属说明或请求参数。本报告没有将其平移到月末。需要严格复现Wind时，还需原始导出指标和时间参数、汇总机构规则及历史成员证据。详细同样本结果在<a href="tables/fiscal_alignment_same_sample.csv">fiscal_alignment_same_sample.csv</a>，平安银行示例在<a href="tables/fiscal_alignment_examples.csv">fiscal_alignment_examples.csv</a>。</p></section>
<section><h2>去重、冲突与追溯</h2><p>原始内容完全重复删除 {audit['analyst']['content_duplicates_removed']:,} 条；研究员观测冲突数：{html.escape(str(audit['analyst']['researcher_conflicts']))}。机构名或研究员不可识别的原始记录 {audit['analyst']['masked_or_unknown_raw_rows']:,} 条单列，不计独立实名机构；其中机构可识别而研究员未知 {audit['analyst']['known_org_unknown_person_rows']:,} 条，主比较保守排除。</p>
<p>同一机构同日多研究员取中位数，同一研究员同日同目标年出现相异数值则该指标成为冲突屏障。截面先选该机构最新整行，再按指标过滤缺失或冲突；不会跳过最新无效记录复活旧值。不同机构名称只做Unicode与空格规范，不凭推测合并历史别名。</p>
<p>主匹配明细→机构贡献→机构更新→原始记录→Excel导出批次构成完整追溯链。详细大偏差案例见 <a href="tables/largest_differences.csv">largest_differences.csv</a>。数据库原始行不是唯一研报，报告不将其条数称为研报数。</p></section>
<section><h2>如何选择与替换</h2><ul><li>月度预期水平、FY期限结构可以直接使用Wind成品，但需统一零值、单位、日期和财年；FY3无需从机构明细推算。</li><li>机构广度、预测分歧、逐机构修正、研究员历史能力及重新设定窗口，需要保留机构明细。此批Wind成品没有成员和机构数量，不能恢复这些信息。</li><li>重建FY1/FY2与Wind具有共同信息，但表内误差和覆盖差异表明替换会改变信号值与可用股票池。现有研究使用120日、至少三家实名机构和中位数时，应对应报告中的同门槛结果，不能直接替换为成品而沿用原标签。</li><li>月频成品无法无损替代日频或20交易日修正序列。若以后比较因子收益，应单独固定共同股票日期样本和交易执行口径；本次没有运行收益回测。</li></ul>
<p class="note">历史可得性：当前机构记录available_at全部未知；本次以event_date作描述性对齐。Wind文件也没有真实历史到达时刻和版本证据。此次对比不能证明严格PIT，也不等于可以直接用于无未来信息回测。</p></section>
<section><h2>验证与交付文件</h2><p>自动验收：{'全部通过' if accepted['all_passed'] else '未通过'}，覆盖 {len(accepted['checks'])} 项检查；主匹配明细 {accepted['matched_rows']:,} 行，机构贡献明细 {accepted['contributors']:,} 行。检查包括九表数量闭合、键唯一、无未来机构记录、120日窗口、财年对齐、全部贡献重新汇总一致和60个最新记录抽样。</p>
<ul><li><a href="tables/main_results.csv">主结果CSV</a>、<a href="tables/wind_inventory.csv">九表质量清单</a>、<a href="tables/unit_validation.csv">单位核验</a>、<a href="tables/stock_universe.csv">股票全集对照</a></li><li><a href="details/matched_120d_inclusive.parquet">主匹配明细Parquet</a>、<a href="details/contributors_120d_inclusive.parquet">机构贡献Parquet</a>、<a href="details/update_source_map.parquet">原始记录追溯表</a></li><li><a href="manifest.json">输入、参数及产物哈希清单</a>、<a href="audit.json">数据审计</a>、<a href="acceptance.json">验收结果</a></li></ul></section></html>'''
    (output / "report.html").write_text(report, encoding="utf-8")
    log("Wrote Chinese interactive report")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wind-dir", type=Path, required=True)
    parser.add_argument("--database-config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--render-only", action="store_true")
    args = parser.parse_args(argv)
    output = external_directory(args.output)
    directory = external_directory(args.wind_dir)
    for folder in ["inputs", "tables", "details", "figures"]:
        (output / folder).mkdir(parents=True, exist_ok=True)
    if not args.render_only:
        snapshot = freeze_database(args.database_config, output)
        inv = parse_wind(directory, output)
        raw = pd.read_parquet(output / "inputs" / "forecasts.parquet")
        financials = pd.read_parquet(output / "inputs" / "annual_financials.parquet")
        unit_validation(raw, financials, output)
        log("Collapsing duplicates and constructing institution histories")
        updates, source_map, analyst_audit = build_updates(raw)
        updates.to_parquet(output / "details" / "institution_updates.parquet", index=False, compression="zstd")
        source_map.to_parquet(output / "details" / "update_source_map.parquet", index=False, compression="zstd")
        del source_map
        wind = load_wind(output, inv)
        universe = inventory_extras(raw, wind, inv, output)
        write_json(output / "audit.json", {"analyst": analyst_audit, "universe": universe, "database": snapshot})
        del raw, financials
        run_comparison(output, inv, updates, wind)
        acceptance(output, inv, updates)
    render_report(output)
    manifest = {"research_date": "2026-12-15", "timezone": "Asia/Shanghai", "script_sha256": sha256(__file__),
                "parameters": {"fy_mapping": "observation calendar year + FY - 1", "windows": WINDOWS,
                    "main_window": 120, "cutoff_lag_days": [0, 1], "monetary_multiplier": 10000,
                    "eps_multiplier": 1, "main_named_identity": "both organization and researcher identified",
                    "window_boundary": "[D-N,D-cutoff_lag_days]", "fiscal_offsets_diagnostic_only": [-1, 0, 1],
                    "symmetric_relative_error": "2*abs(rebuilt-wind)/(abs(rebuilt)+abs(wind)); 0/0=0"},
                "outputs": {str(p.relative_to(output)): {"sha256": sha256(p), "bytes": p.stat().st_size}
                            for p in sorted(output.rglob("*")) if p.is_file() and p.name not in {"manifest.json", "execution.log"}}}
    write_json(output / "manifest.json", manifest)
    log("Comparison complete: " + str(output / "report.html"))


if __name__ == "__main__":
    main()
