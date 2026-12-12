"""Read-only acceptance of governed daily status and its public callers."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import resource
from time import perf_counter

import pandas as pd
import requests
from dotenv import dotenv_values

from betalens.datafeed import Datafeed
from betalens.datafeed.contracts import digest


def connection(path, target):
    env = dotenv_values(path, interpolate=False)
    if target == 'postgres':
        return dict(host=env['PGHOST'], port=int(env.get('PGPORT', 5432)), dbname=env['PGDATABASE'],
                    schema=env.get('PGSCHEMA', 'betalens'), user=env['PGUSER'], password=env.get('PGPASSWORD', ''))
    return dict(url=env['CLICKHOUSE_URL'], database=env['CLICKHOUSE_DB'],
                user=env['CLICKHOUSE_USER'], password=env.get('CLICKHOUSE_PASSWORD', ''))


def payload(frame):
    return [[None if pd.isna(v) else int(v) for v in row] for row in frame.to_numpy()]


def measure(feed, codes, days, *, include_context=True):
    reader, calls = feed._reader, []
    original = reader.rows
    def rows(table, columns=None, filters=(), **kw):
        start = perf_counter()
        result = original(table, columns, filters=filters, **kw)
        calls.append(dict(table=table, rows=len(result), seconds=perf_counter()-start,
            columns=list(columns) if columns else 'all',
            filters=[dict(column=c, operator=op, size=len(v) if op == 'IN' else 1) for c, op, v in filters]))
        return result
    reader.rows = rows
    start = perf_counter()
    try:
        frame = feed.query_trade_status_matrix(codes, days, granularity='day', include_context=include_context)
    finally:
        reader.rows = original
    return frame, dict(seconds=perf_counter()-start, shape=list(frame.shape),
        unknown_cells=int(frame.isna().to_numpy().sum()), business_hash=digest(payload(frame)),
        table_calls=dict(Counter(c['table'] for c in calls)), calls=calls,
        reference_versions=frame.attrs['reference_versions'], projection_versions=frame.attrs['projection_versions'])


def verify(env, output, base):
    output.mkdir(parents=True, exist_ok=True)
    result = dict(checked_at=pd.Timestamp.now(tz='Asia/Shanghai').isoformat(), database_mutations=0,
                  cases=[], http=[], backtests=[])
    # Expected values come from the already published, reviewed repair receipts.
    cases = [('partial_2009', ['000001.SZ', '000002.SZ', '300104.SZ'],
              ['2009-01-05', '2009-01-06', '2009-01-07', '2009-01-08', '2009-01-09']),
             ('listing_pause', ['300104.SZ'], ['2019-05-10', '2019-05-13', '2019-05-14']),
             ('identity_boundary', ['T600018.SH', '600018.SH'],
              ['2006-09-25', '2006-09-26', '2006-10-19', '2006-10-20', '2006-10-26']),
             ('reorganization', ['688766.SH'], ['2025-11-25', '2025-12-05', '2025-12-08', '2025-12-09']),
             ('historical_anchors', ['000409.SZ', '000561.SZ', '000638.SZ', '000765.SZ', '002099.SZ', '000803.SZ'],
              ['2005-01-04', '2005-12-06', '2007-12-26']),
             ('coverage_end', ['000001.SZ'], ['2026-12-09']),
             ('all_market_day', None, ['2009-01-05'])]
    for target in ('postgres', 'clickhouse'):
        config = connection(env, target)
        with Datafeed('trade_status_daily', config, backend=target, pit_policy='research') as feed:
            for name, codes, days in cases:
                frame, stats = measure(feed, codes, days)
                if stats['unknown_cells']:
                    raise ValueError('Unexpected uncovered status in ' + target + '/' + name)
                result['cases'].append(dict(target=target, name=name, dates=days, codes=codes, **stats))
                if name == 'partial_2009':
                    assert frame['000001.SZ'].eq(1).all() and frame['300104.SZ'].eq(-1).all()
                if name == 'listing_pause':
                    assert frame['300104.SZ'].tolist() == [0, 0, 0]
                if name == 'identity_boundary':
                    assert frame['T600018.SH'].tolist() == [1, 0, 0, -1, -1]
                    assert frame['600018.SH'].tolist() == [-1, -1, -1, -1, 1]
                if name == 'reorganization':
                    assert frame['688766.SH'].tolist() == [0, 0, 0, 1]
                if name == 'historical_anchors':
                    assert frame.iloc[0, :4].eq(0).all()
                    assert frame.iloc[1]['000803.SZ'] == 1 and frame.iloc[2]['002099.SZ'] == 0
                if name == 'coverage_end':
                    assert frame.iat[0, 0] == 1
                assert stats['table_calls']['trade_status_daily'] == 1
                assert stats['table_calls'].get('stock_trade_status_intervals_versions', 0) == 0
                assert set(stats['table_calls']) <= {'trade_status_daily', 'trade_status_context'}
                print(target, name, round(stats['seconds'], 3), stats['shape'], flush=True)
                if codes is not None and name in {'partial_2009', 'listing_pause'}:
                    # Exercise long/risk/boolean public adapters against the same facts.
                    long = feed.query_trade_status({'codes': codes, 'dates': days})
                    risks = feed.query_trade_risks(codes, days)
                    flags = feed.query_suspension_matrix(codes, days)
                    assert long.value.tolist() == [v for row in payload(frame) for v in row]
                    assert risks.is_suspended.fillna(-1).tolist() == [1 if v == 0 else 0 if v == 1 else -1
                        for row in payload(frame) for v in row]
                    pd.testing.assert_frame_equal(flags, frame.eq(0).astype('boolean').mask(frame.eq(-1)))
                    # The deployed manager reads the same minimal daily facts.
                    for code in codes:
                        start = perf_counter()
                        response = requests.get(base + '/api/query/trade_status_daily',
                            params=dict(target=target, code=code, start=min(days), end=max(days), limit=1000), timeout=60)
                        response.raise_for_status()
                        body = response.json()
                        assert body.get('trusted_only') and not body.get('next')
                        values = [[r['is_tradable'] for r in body['rows'] if r['trade_date'] == day] for day in days]
                        assert values == [[int(v)] for v in frame[code]]
                        result['http'].append(dict(target=target, code=code, dates=days, values=values,
                                                   seconds=perf_counter()-start))
        # Run a minimal standard BacktestBase with real bars, calendar and statuses.
        from betalens.backtest import BacktestBase
        from betalens.backtest import backtest as module
        original = module.Datafeed
        module.Datafeed = lambda table: Datafeed(table, config, backend=target, pit_policy='research')
        start = perf_counter()
        try:
            bt = BacktestBase(pd.DataFrame({'000001.SZ': [1.]}, index=pd.to_datetime(['2009-01-05'])),
                              'governed-interface-acceptance', 1_000_000, end_date='2009-01-09', verbose=False)
            assert bt.trade_status_table == 'trade_status_daily' and bt._status_daily['000001.SZ'].eq(1).all()
            assert not bt.rebalance_log.empty
            result['backtests'].append(dict(target=target, seconds=perf_counter()-start,
                days=len(bt.trade_days), fills=len(bt.rebalance_log), final_nav=float(bt.nav.iloc[-1]),
                projection_versions=bt.trade_status.attrs['projection_versions']))
        finally:
            module.Datafeed = original
    for name, _, _ in cases:
        copies = [x for x in result['cases'] if x['name'] == name]
        assert copies[0]['business_hash'] == copies[1]['business_hash']
    result['peak_rss_mib'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    result['verified'] = True
    result['source_hashes'] = {}
    import betalens
    root = Path(betalens.__file__).parent
    for relative in ('datafeed/governed_status.py', 'datafeed/reference.py', 'factor/factor.py', 'factor/mining.py'):
        result['source_hashes'][relative] = hashlib.sha256((root / relative).read_bytes()).hexdigest()
    (output / 'verification.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--env', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--base-url', default='http://127.0.0.1:8010')
    args = parser.parse_args()
    verify(args.env, args.output, args.base_url)
    print('verified', args.output / 'verification.json', flush=True)


if __name__ == '__main__':
    main()
