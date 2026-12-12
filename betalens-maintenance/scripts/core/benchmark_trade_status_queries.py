"""Measure exact daily fact reads; every repetition executes database queries."""
import argparse
import json
from pathlib import Path
import resource

import numpy as np
import pandas as pd
from betalens.datafeed import Datafeed
from verify_governed_status_interfaces import connection, measure


def benchmark(env, output, repeats=9):
    cases = [
        ('single_cell', ['000001.SZ'], ['2009-01-05']),
        ('three_by_five', ['000001.SZ','000002.SZ','300104.SZ'],
            ['2009-01-05','2009-01-06','2009-01-07','2009-01-08','2009-01-09']),
        ('sparse_month_year_boundary', ['000001.SZ','600018.SH'],
            ['2005-01-04','2006-09-25','2006-10-26','2009-12-31','2010-01-04','2026-12-09']),
        ('all_market_day', None, ['2009-01-05']),
        ('single_year', ['000001.SZ'], list(pd.bdate_range('2025-01-01','2025-12-31'))),
        ('single_decade', ['000001.SZ'], list(pd.bdate_range('2005-01-01','2014-12-31'))),
    ]
    result = dict(result_cache=False, repetitions=repeats,
        timing_basis='Fresh subscription first call; repeated calls all execute SQL. Database buffers are untouched.',
        cases=[])
    for target in ('postgres','clickhouse'):
        for name,codes,days in cases:
            for context in (False,True):
                with Datafeed('trade_status_daily',connection(env,target),backend=target,pit_policy='research') as feed:
                    first,initial=measure(feed,codes,days,include_context=context)
                    runs=[]
                    for _ in range(repeats):
                        current,stats=measure(feed,codes,days,include_context=context)
                        assert first.index.equals(current.index) and first.columns.equals(current.columns)
                        np.testing.assert_array_equal(first.to_numpy(dtype='int8',na_value=-128),
                            current.to_numpy(dtype='int8',na_value=-128))
                        assert stats['table_calls']=={'trade_status_daily':1,**({'trade_status_context':1} if context else {})}
                        runs.append(stats)
                times=[r['seconds']*1000 for r in runs]
                item=dict(target=target,name=name,include_context=context,shape=initial['shape'],
                    first_call_ms=initial['seconds']*1000,p50_ms=float(np.median(times)),
                    p95_ms=float(np.percentile(times,95)),min_ms=min(times),max_ms=max(times),
                    calls=runs[-1]['calls'],unknown_cells=initial['unknown_cells'])
                result['cases'].append(item)
                print(target,name,'context='+str(context),'p50_ms='+str(round(item['p50_ms'],2)),
                    'p95_ms='+str(round(item['p95_ms'],2)),flush=True)
    result['peak_rss_mib']=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024
    output.mkdir(parents=True,exist_ok=True)
    (output/'query-performance.json').write_text(json.dumps(result,ensure_ascii=False,indent=2))
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--env',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--repeats',type=int,default=9)
    args=p.parse_args()
    if args.repeats<2:raise ValueError('repeats must be at least 2')
    benchmark(args.env,args.output,args.repeats)


if __name__=='__main__':main()
