"""Verify trusted suspension manifests and independently recompute daily samples."""
from datetime import date
from pathlib import Path
import argparse
import json
import os

import pandas as pd

from common import Database, DEFAULT_ENV, digest, write_json


def run(output, env_file=DEFAULT_ENV):
    db = Database(env_file)
    output = Path(output)
    calendar = db.pg(f'SELECT exchange,trade_date,is_open,previous_trade_date FROM "{db.schema}".trade_calendar ORDER BY exchange,trade_date')
    ch_calendar = db.ch(f'SELECT exchange,trade_date,is_open,previous_trade_date FROM `{db.database}`.trade_calendar FINAL ORDER BY exchange,trade_date')
    canonical = lambda rows: [{k: str(v) if v is not None else None for k, v in r.items()} for r in rows]
    report = {'calendar_equal': canonical(calendar) == canonical(ch_calendar), 'years': [], 'status': 'running'}
    for exchange in ['SSE', 'SZSE']:
        rows = [r for r in calendar if r['exchange'] == exchange]
        dates = [r['trade_date'] for r in rows]
        report[exchange + '_calendar_complete'] = dates == list(pd.date_range('2000-01-03', '2026-11-15').date)
        previous = None
        incorrect = []
        for row in rows:
            if previous and row['previous_trade_date'] != previous:
                incorrect.append(str(row['trade_date']))
            if row['is_open'] == 1:
                previous = row['trade_date']
        report[exchange + '_previous_day_mismatches'] = incorrect[:20]
    candidates = db.pg(f"SELECT security_code,list_date,delist_date,market FROM {db.schema}.stock_profile WHERE market IN ('主板','创业板','科创板','北交所') ORDER BY security_code")
    selected = {r['security_code'] for r in candidates[::max(1, len(candidates)//32)]}
    selected.update(r['security_code'] for r in candidates if r.get('delist_date'))
    selected = sorted(selected)[:100] + ['__missing__', '000001.SZ', '600000.SH', '300750.SZ']
    report['sample_codes'] = selected
    dates = sorted({r['trade_date'] for r in calendar if r['is_open'] == 1})
    for backend in ['postgres', 'clickhouse']:
        os.environ.update(db.child_env(backend))
        from betalens.datafeed import Datafeed
        from betalens.datafeed.reference import load_reference
        from betalens.datafeed.pool import close_all_pools
        for year in range(2000, 2027):
            path = output / backend / (str(year) + '.json')
            if path.exists():
                report['years'].append(json.loads(path.read_text()))
                continue
            chosen = [d for d in dates if d.year == year]
            if not chosen:
                continue
            print('reference', backend, year, len(chosen), flush=True)
            part = {'backend': backend, 'year': year, 'expected_days': len(chosen)}
            try:
                with Datafeed('stock_suspension_intervals_versions') as feed:
                    panel = feed.query_trade_status_matrix(selected, [str(d) for d in chosen], granularity='day')
                    with feed._reader.snapshot():
                        scopes = load_reference(feed._reader, 'suspension', start=str(chosen[0]), end=str(chosen[-1]),
                                                revision_ids=sorted({v[0] for v in panel.attrs['reference_versions']}))
                heads = {}
                for scope in scopes:
                    if scope.get('format') != 'suspension-market-day-v3' or not scope.get('complete'):
                        continue
                    day = scope['selector']['trade_date']
                    if day not in heads or heads[day]['ingestion_seq'] < scope['ingestion_seq']:
                        heads[day] = scope
                mismatches = []
                missing = [str(d) for d in chosen if str(d) not in heads]
                events = 0
                for day in chosen:
                    scope = heads.get(str(day))
                    if scope is None:
                        continue
                    evidence, pool = scope['evidence'], scope['_market_evidence']
                    universe = pool[evidence['universe_ref']]
                    aliases = universe.get('aliases', {})
                    halted = {aliases.get(r['security_code'], r['security_code']) for r in scope['rows'] if r['suspend_type'] == 'S'}
                    events += len(scope['rows'])
                    for code in selected:
                        canonical_code = aliases.get(code, code)
                        life = universe['securities'].get(canonical_code)
                        expected = None
                        if life and life.get('list_date'):
                            if str(day) < life['list_date'] or life.get('delist_date') and str(day) >= life['delist_date']:
                                expected = -1
                            else:
                                exchange = 'SZSE' if code.endswith('.SZ') else 'SSE'
                                cal = pool[evidence['calendar_refs'][exchange]]['days'].get(str(day))
                                if cal and cal['is_open'] == 1:
                                    expected = 0 if canonical_code in halted else 1
                        actual = panel.at[pd.Timestamp(day), code]
                        equal = pd.isna(actual) if expected is None else not pd.isna(actual) and actual == expected
                        if not equal and len(mismatches) < 50:
                            mismatches.append({'code': code, 'day': str(day), 'expected': expected,
                                               'actual': None if pd.isna(actual) else int(actual)})
                part.update(missing_days=missing, mismatches=mismatches, sampled_cells=panel.size,
                            events=events, versions=panel.attrs['reference_versions'],
                            status_hash=digest(panel.astype(object).where(panel.notna(), None).to_dict('split')),
                            passed=not missing and not mismatches)
            except Exception as exc:
                part.update(passed=False, error=f'{type(exc).__name__}: {exc}')
            write_json(path, part)
            report['years'].append(part)
            write_json(output / 'reference-audit.json', report)
        close_all_pools()
    comparisons = []
    for year in range(2000, 2027):
        rows = [r for r in report['years'] if r['year'] == year]
        comparisons.append({'year': year, 'equal': len(rows) == 2 and rows[0].get('status_hash') is not None
                            and rows[0].get('status_hash') == rows[1].get('status_hash')})
    report['cross_backend'] = comparisons
    report['status'] = 'passed' if (report['calendar_equal'] and all(r['passed'] for r in report['years'])
                                    and all(r['equal'] for r in comparisons)
                                    and all(report[e + '_calendar_complete'] and not report[e + '_previous_day_mismatches'] for e in ['SSE', 'SZSE'])) else 'failed'
    write_json(output / 'reference-audit.json', report)
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--env', type=Path, default=DEFAULT_ENV)
    args = parser.parse_args()
    run(args.output, args.env)
