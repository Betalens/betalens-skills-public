"""Prepare a reader patch and probe it without changing installed core code."""
from __future__ import annotations

import argparse
import difflib
import importlib.util
from pathlib import Path
import sys

from common import FACTOR_ROOT, WORKSPACE


HELPER = '''
def _projection_binding(observed, code, day, current, interval, published):
    """Verify retained facts against a published source and the current head."""
    if observed is None:
        return None
    parts = observed.get('status_source', '').split(':', 2)
    if len(parts) != 3 or parts[0] != 'governed' or parts[2] != current['scope_id']:
        return None
    bound = published.get((parts[1], parts[2]))
    if bound is None:
        return None
    source, by_code = bound
    if day not in source['evidence'].get('open_days', {}).get(code, []):
        return None
    candidates = [r for r in by_code.get(code, []) if r['valid_from'] <= day < r['valid_to']]
    if len(candidates) != 1:
        raise VersionConflictError('来源治理状态区间重复或缺失')
    original = candidates[0]
    # A new rule version may reassert an identical fact. Verify both source
    # records while comparing the status and lifecycle semantics themselves.
    semantics = ('is_tradable', 'reason', 'list_date', 'delist_date', 'availability_basis')
    if any(original.get(k) != interval.get(k) for k in semantics):
        return None
    if (observed.get('source_record_hash') != digest([original['record_id'], day])
            or observed.get('is_tradable') != interval['is_tradable']
            or observed.get('status_code') != interval['reason']
            or observed.get('availability_basis') != PIT_BASIS
            or observed.get('data_quality_status') != 'verified'):
        raise VersionConflictError('每日事实与可信治理区间不一致: ' + code + ' ' + day)
    return source

'''


def candidate_source(original):
    if "QUERY_CONTRACT = 'import-validated-trade-status-v2'" in original:
        return original
    # Once the general binding contract is installed, review that code as-is.
    if '\ndef _projection_binding(' in original:
        return original
    marker = '\n\ndef daily_status('
    if original.count(marker) != 1:
        raise ValueError("Core reader changed; review against its current source")
    updated = original.replace(marker, '\n' + HELPER + '\ndef daily_status(', 1)
    before = "        if codes is None:\n            codes=sorted({r['security_code'] for s in heads.values() for r in s['rows']})"
    after = before + '''
        published = {}
        wanted_codes = set(codes)
        for item in scopes:
            if (item.get('format') != FORMAT or not item.get('complete')
                    or item.get('evidence', {}).get('pit_semantics') != PIT_BASIS):
                continue
            by_code = defaultdict(list)
            for row in item['rows']:
                if row['security_code'] in wanted_codes:
                    by_code[row['security_code']].append(row)
            published[item['revision_id'], item['scope_id']] = (item, by_code)
'''
    if updated.count(before) != 1:
        raise ValueError("Unexpected core reader publication contract")
    updated = updated.replace(before, after, 1)
    before = '''                tag='governed:'+item['revision_id']+':'+item['scope_id']
                if observed is None or observed.get('status_source')!=tag:
                    reason='governed_projection_pending'
                elif (observed.get('source_record_hash')!=digest([interval['record_id'],day])
                      or observed.get('is_tradable')!=interval['is_tradable']
                      or observed.get('status_code')!=interval['reason']
                      or observed.get('availability_basis')!=PIT_BASIS
                      or observed.get('data_quality_status')!='verified'):
                    raise VersionConflictError('每日事实与可信治理区间不一致: '+code+' '+day)
                else:value,reason=interval['is_tradable'],interval['reason']'''
    after = '''                binding = _projection_binding(observed, code, day, item, interval, published)
                if binding is None:
                    reason='governed_projection_pending'
                else:
                    versions[binding['revision_id']] = {'revision_id': binding['revision_id'],
                        'scope_id': binding['scope_id'], 'manifest_hash': binding['_manifest_hash'],
                        'pit_semantics': PIT_BASIS}
                    value,reason=interval['is_tradable'],interval['reason']'''
    if updated.count(before) != 1:
        raise ValueError("Unexpected core reader projection contract")
    return updated.replace(before, after, 1)


def load_candidate(path):
    spec = importlib.util.spec_from_file_location("betalens.datafeed._review_governed_status", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(FACTOR_ROOT))
    import pandas as pd
    from betalens.datafeed import Datafeed
    from factor_runtime.image_trend.artifacts import file_hash, write_json
    source = WORKSPACE / "betalens/betalens/datafeed/governed_status.py"
    original = source.read_text()
    original_hash = file_hash(source)
    candidate = candidate_source(original)
    args.output.mkdir(parents=True, exist_ok=True)
    target = args.output / "governed_status_candidate.py"
    target.write_text(candidate)
    patch = ''.join(difflib.unified_diff(original.splitlines(True), candidate.splitlines(True),
        fromfile="a/betalens/datafeed/governed_status.py", tofile="b/betalens/datafeed/governed_status.py"))
    (args.output / "governed_status_binding.patch").write_text(patch)
    proposed = load_candidate(target)
    checks = []
    for day, codes in [("2009-01-05", ["000001.SZ", "000002.SZ", "300104.SZ"]),
                       ("2019-05-13", ["300104.SZ", "300216.SZ"]),
                       ("2020-07-10", ["002450.SZ"])]:
        with Datafeed("trade_status_daily", backend="postgres", pit_policy="research") as feed:
            with feed._reader.snapshot():
                current = feed.query_trade_status_matrix(codes, [day], granularity="day", include_reasons=True)
                tested = proposed.daily_status(feed, codes, [day], include_reasons=True)
            for code in codes:
                old, new = current.iloc[0][code], tested.iloc[0][code]
                checks.append({"date": day, "code": code,
                    "installed": None if pd.isna(old) else int(old),
                    "proposed": None if pd.isna(new) else int(new),
                    "installed_reason": current.attrs["governed_reasons"][code, day],
                    "proposed_reason": tested.attrs["governed_reasons"][code, day]})
    write_json(args.output / "review.json", {
        "core_file_unchanged": file_hash(source) == original_hash,
        "original_hash": original_hash, "candidate_hash": file_hash(target),
        "database_mutations": 0, "checks": checks})
    print(checks, flush=True)


if __name__ == "__main__":
    main()
