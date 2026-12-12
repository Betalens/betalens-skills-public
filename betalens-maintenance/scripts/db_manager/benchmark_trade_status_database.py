"""Read-only query timings and execution plans for populated trade-status stores."""
from argparse import ArgumentParser
from datetime import timedelta
from pathlib import Path
from statistics import median
from time import perf_counter
import json

from betalens_db_manager.reference_storage import ReferenceStore
from betalens_db_manager.trade_status_query import query
from betalens_db_manager.trade_status_rules import month_bounds
from betalens_db_manager.util import atomic_json, now, parse_date
from db_manager.import_trade_status_history import read_service


def cases(months, end, code):
    result = []
    for month in months:
        first, last = month_bounds(month)
        last = min(last, str(parse_date(end) + timedelta(days=1)))
        if first >= last:
            raise ValueError('性能抽样月份超出验收截止日')
        result.append(dict(name='market_month:' + month, first=first, last=last))
        result.append(dict(name='security_month:' + month, first=first, last=last, code=code))
    result.append(dict(name='market_day:' + end, first=end,
                       last=str(parse_date(end) + timedelta(days=1))))
    return result


def benchmark(settings, selected_months, end, code, repeats):
    from psycopg2 import sql
    service = read_service(settings)
    results = []; samples = cases(selected_months, end, code)
    for target in ('postgres', 'clickhouse'):
        store = ReferenceStore(service, target)
        for sample in samples:
            timings = []; observed = []; plan = None
            for attempt in range(repeats):
                started = perf_counter()
                if target == 'postgres':
                    with service.pg.connect(readonly=True) as conn, conn.cursor() as cur:
                        predicate = sql.SQL('asset_type=%s AND trade_date>=%s AND trade_date<%s')
                        params = ['stock', sample['first'], sample['last']]
                        if sample.get('code'):
                            predicate += sql.SQL(' AND security_code=%s')
                            params.append(sample['code'])
                        statement = sql.SQL('SELECT is_tradable,count(*) FROM {} WHERE {} GROUP BY is_tradable ORDER BY is_tradable NULLS FIRST').format(
                            store._relation('trade_status_daily'), predicate)
                        cur.execute(statement, params)
                        values = [(state, int(count)) for state, count in cur.fetchall()]
                        elapsed = perf_counter() - started
                        if attempt == 0:
                            cur.execute(sql.SQL('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) ') + statement, params)
                            plan = cur.fetchone()[0]
                else:
                    db = service.ch
                    predicate = ("asset_type='stock' AND trade_date>=" + db._literal(sample['first'])
                                 + ' AND trade_date<' + db._literal(sample['last']))
                    if sample.get('code'):
                        predicate += ' AND security_code=' + db._literal(sample['code'])
                    statement = ('SELECT is_tradable,count() AS n FROM ' + db.table('trade_status_daily')
                                 + ' FINAL WHERE ' + predicate + ' GROUP BY is_tradable ORDER BY is_tradable NULLS FIRST')
                    values = [(row['is_tradable'], int(row['n'])) for row in db._json_rows(
                        db.execute(statement + ' FORMAT JSONEachRow'))]
                    elapsed = perf_counter() - started
                    if attempt == 0:
                        plan = db.execute('EXPLAIN indexes=1 ' + statement)
                timings.append(round(elapsed, 5)); observed.append(values)
            if any(value != observed[0] for value in observed):
                raise ValueError('性能采样期间业务结果变化')
            result = dict(target=target, case=sample, rows=sum(n for _, n in observed[0]),
                          status_counts=observed[0], seconds=timings, median_seconds=median(timings), plan=plan)
            results.append(result)
            print(json.dumps({k: v for k, v in result.items() if k != 'plan'}, ensure_ascii=False), flush=True)
        for month in selected_months:
            first, last = month_bounds(month)
            started = perf_counter()
            page = query(service, target, 'trade_status', code=code, start=first,
                         end=min(end, str(parse_date(last) - timedelta(days=1))), limit=100)
            results.append(dict(target=target, trusted_month=month, rows=len(page['rows']),
                                seconds=round(perf_counter()-started, 5)))
    differences = []
    for sample in samples:
        pair = [r for r in results if r.get('case') == sample]
        if len(pair) != 2 or pair[0]['status_counts'] != pair[1]['status_counts']:
            differences.append(sample['name'])
    empty = [r.get('case', r.get('trusted_month')) for r in results if not r['rows']]
    return dict(finished_at=now(), database_mutations=0, target_fingerprint=settings.fingerprint,
                repetitions=repeats, results=results, cross_target_differences=differences,
                empty_samples=empty, verified=not differences and not empty)


def main():
    from betalens_db_manager.config import Settings
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('--env', required=True); parser.add_argument('--end', required=True)
    parser.add_argument('--months', nargs='+', default=['2005-01', '2016-02', '2026-11'])
    parser.add_argument('--code', default='000001.SZ'); parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--output', type=Path, required=True); args = parser.parse_args()
    if not 1 <= args.repeats <= 10: parser.error('repeats must be between 1 and 10')
    result = benchmark(Settings.from_env(args.env), args.months, parse_date(args.end).isoformat(),
                       args.code, args.repeats)
    atomic_json(args.output, result)
    print(json.dumps({k: v for k, v in result.items() if k != 'results'}, ensure_ascii=False, indent=2))
    if not result['verified']: raise SystemExit(1)


if __name__ == '__main__':
    main()
