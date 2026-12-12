"""Read-only audit of inferred daily trading eligibility against valid quotes.

Uses the business reader's publication/hash checks and quote availability rules.
No service, task, ingestion, schema or publication writes are performed.
"""
from argparse import ArgumentParser
from datetime import datetime
from pathlib import Path
import json
import time

import numpy as np
import pandas as pd

from betalens.datafeed import Datafeed
from betalens.datafeed.daily import query_daily_market
from betalens.datafeed.suspension_daily import market_scopes, matrix_from_scopes
from betalens_db_manager.config import Settings


def connection(settings, backend):
    if backend == 'postgres':
        return dict(host=settings.pg_host, port=settings.pg_port,
                    dbname=settings.pg_database, schema=settings.pg_schema,
                    user=settings.pg_user, password=settings.pg_password,
                    statement_timeout_ms=300000)
    return dict(url=settings.ch_url, database=settings.ch_database,
                user=settings.ch_user, password=settings.ch_password,
                statement_timeout_ms=300000)


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n')


def audit(args):
    started = time.time()
    out = Path(args.output) / args.backend
    out.mkdir(parents=True, exist_ok=True)
    settings = Settings.from_env(args.env)
    with Datafeed('stock_suspension_intervals_versions', backend=args.backend,
                  db_config=connection(settings, args.backend)) as feed:
        reader = feed._reader
        with reader.snapshot():
            profiles = reader.rows('stock_profile', ['security_code', 'name', 'list_status',
                                   'list_date', 'delist_date'])
            calendar = reader.rows('trade_calendar', ['exchange', 'trade_date', 'is_open'],
                [('exchange', '=', 'SSE'), ('is_open', '=', 1),
                 ('trade_date', '>=', pd.Timestamp(args.start).date()),
                 ('trade_date', '<=', pd.Timestamp(args.end).date())])
        names = {r['security_code']: r for r in profiles}
        days = sorted({r['trade_date'].isoformat() for r in calendar})
        summary = dict(backend=args.backend, start=args.start, end=args.end,
                       checked_open_days=len(days), started_at=datetime.now().astimezone().isoformat(),
                       method='verified published market scopes, native research quote eligibility', years=[])
        all_gaps = []
        quote_edges = {}
        for year in sorted({d[:4] for d in days}):
            selected = [d for d in days if d.startswith(year)]
            receipt = out / (year + '.json')
            cells_path = out / (year + '-gaps.csv')
            if receipt.exists() and cells_path.exists():
                item = json.loads(receipt.read_text())
                gaps = pd.read_csv(cells_path, dtype={'code': str, 'trade_date': str}).to_dict('records')
                all_gaps.extend(gaps)
                summary['years'].append(item)
                for code, edge in item.get('quote_edges', {}).items():
                    previous = quote_edges.setdefault(code, dict(edge))
                    previous['last'] = edge['last']
                print(json.dumps(dict(backend=args.backend, year=year, resumed=True,
                                      gap_cells=len(gaps))), flush=True)
                continue
            tick = time.time()
            with reader.snapshot():
                scopes = market_scopes(reader, selected)
                status = matrix_from_scopes(scopes, None, selected)
            close = query_daily_market(feed, 'market_daily_raw', list(status.columns),
                selected[0], selected[-1], ('close',), filters={'asset_type': 'stock'})['close']
            close = close.reindex(index=status.index.normalize(), columns=status.columns)
            values = close.to_numpy(dtype=float)
            quoted = np.isfinite(values) & (values > 0)
            candidates = status.eq(1).to_numpy(dtype=bool, na_value=False)
            missing = candidates & ~quoted
            gap_rows = [dict(code=status.columns[c], trade_date=selected[r],
                             candidate_status=1, final_status='unknown')
                        for r, c in zip(*np.where(missing))]
            pd.DataFrame(gap_rows, columns=['code', 'trade_date', 'candidate_status',
                                           'final_status']).to_csv(cells_path, index=False)
            all_gaps.extend(gap_rows)
            for column, code in enumerate(status.columns):
                positions = np.flatnonzero(quoted[:, column])
                if not len(positions):
                    continue
                edge = quote_edges.setdefault(code, {'first': selected[positions[0]],
                                                     'last': selected[positions[-1]]})
                edge['last'] = selected[positions[-1]]
            raw_status = status.to_numpy(dtype=np.int8, na_value=-128)
            distinct, counts = np.unique(raw_status, return_counts=True)
            item = dict(year=year, days=len(selected), securities=len(status.columns),
                        quote_gap_cells=len(gap_rows), gap_securities=len({g['code'] for g in gap_rows}),
                        reference_unknown_cells=int(status.isna().to_numpy().sum()),
                        status_counts={str(k): int(v) for k, v in zip(distinct, counts) if k != -128},
                        quote_edges=dict(quote_edges),
                        reference_versions=status.attrs.get('reference_versions'),
                        listing_pause_events=status.attrs.get('listing_pause_events'),
                        seconds=round(time.time()-tick, 2))
            save(receipt, item)
            summary['years'].append(item)
            save(out / 'progress.json', summary)
            print(json.dumps(dict(backend=args.backend, year=year,
                                  gap_cells=len(gap_rows), gap_securities=item['gap_securities'],
                                  seconds=item['seconds'])), flush=True)
        gaps = pd.DataFrame(all_gaps, columns=['code', 'trade_date', 'candidate_status', 'final_status'])
        gaps.to_csv(out / 'daily-gaps.csv', index=False)
        positions = {day: index for index, day in enumerate(days)}
        intervals = []
        for code, group in gaps.groupby('code', sort=True):
            dates = sorted(group.trade_date)
            splits = [0] + [i for i in range(1, len(dates))
                            if positions[dates[i]] != positions[dates[i-1]]+1] + [len(dates)]
            for left, right in zip(splits, splits[1:]):
                profile = names.get(code, {})
                intervals.append(dict(code=code, name=profile.get('name'),
                    list_status=profile.get('list_status'), delist_date=profile.get('delist_date'),
                    first_gap=dates[left], last_gap=dates[right-1], open_days=right-left,
                    **quote_edges.get(code, {})))
        intervals = pd.DataFrame(intervals)
        if not intervals.empty:
            intervals.sort_values(['open_days', 'code'], ascending=[False, True], inplace=True)
        intervals.to_csv(out / 'gap-intervals.csv', index=False)
        summary.update(gap_cells=len(gaps), gap_securities=int(gaps.code.nunique()),
                       gap_intervals=len(intervals), seconds=round(time.time()-started, 2))
        save(out / 'summary.json', summary)
        print(json.dumps({k: v for k, v in summary.items() if k != 'years'}), flush=True)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('--env', required=True)
    parser.add_argument('--backend', choices=['postgres', 'clickhouse'], required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--end', required=True)
    parser.add_argument('--output', required=True)
    audit(parser.parse_args())


if __name__ == '__main__':
    main()
