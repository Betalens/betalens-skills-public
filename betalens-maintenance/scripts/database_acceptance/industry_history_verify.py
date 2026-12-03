"""Real API coverage and exact version-cutover checks after industry repair."""
import argparse
from datetime import datetime
import json
from pathlib import Path

import pandas as pd

from betalens.datafeed import Datafeed, get_absolute_trade_days
from common import write_json


def resolve(data,codes,date,scheme,level):
    """Keep ambiguous securities visible while completing the other checks."""
    if not codes:return [],[]
    try:
        f=data.query_industry(codes,date,scheme_code=scheme,level=level)
        return f[['code','ind_code','ind_name','remark']].to_dict('records'),[]
    except Exception as exc:
        if len(codes)==1:
            return [],[{'code':codes[0],'error_type':type(exc).__name__,'error':str(exc)}]
        n=len(codes)//2
        a,b=resolve(data,codes[:n],date,scheme,level);c,d=resolve(data,codes[n:],date,scheme,level)
        return a+c,b+d


def main():
    p=argparse.ArgumentParser();p.add_argument('--backend',required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--controls-only',action='store_true')
    a=p.parse_args();result={'backend':a.backend,'queried_at':datetime.now().astimezone().isoformat(),
                           'boundary_checks':[],'annual_coverage':[],'strict_checks':[]}
    samples=['000001.SZ','000002.SZ','600000.SH']
    dates=['2005-01-04','2010-01-04','2014-01-02','2021-12-10','2021-12-12','2021-12-13','2024-01-02','2026-11-16']
    with Datafeed('security_industry_membership') as data:
        for scheme in [None,'CITICS']:
            for level in [1,2,3]:
                f=data.query_industry(samples,dates,scheme_code=scheme,level=level)
                for day,group in f.groupby('query_date'):
                    expected='CITICS' if scheme=='CITICS' else 'SW2014' if day<pd.Timestamp('2021-12-13') else 'SW2021'
                    checks={'expected_scheme':all(r['scheme_code']==expected for r in group.remark),
                            'all_labels_present':bool(group.ind_code.notna().all()),
                            'research_policy_explicit':all(r.get('classification_selection_basis')=='source_version_intervals;retrospective_research_only' for r in group.remark)}
                    result['boundary_checks'].append({'date':str(day.date()),'requested_scheme':scheme,'level':level,
                        'expected_scheme':expected,'checks':checks,'labels':group[['code','ind_code','ind_name']].to_dict('records')})
        with Datafeed('index_membership') as universe:
            for year in ([] if a.controls_only else range(2005,2027)):
                days=get_absolute_trade_days(f'{year}-01-01',f'{year}-01-15','D')
                if len(days)==0:
                    result['annual_coverage'].append({'year':year,'status':'calendar_missing'});continue
                day=str(pd.Timestamp(days[0]).date())
                try:codes=list(universe.get_index_universe('000906.SH',day))
                except Exception as exc:
                    result['annual_coverage'].append({'date':day,'status':'universe_unavailable','error':str(exc)});continue
                for scheme in [None,'CITICS']:
                    for level in [1,2,3]:
                        rows,errors=resolve(data,codes,day,scheme,level)
                        known=[r for r in rows if pd.notna(r['ind_code'])]
                        unknown=[r['code'] for r in rows if pd.isna(r['ind_code'])]
                        result['annual_coverage'].append({'date':day,'requested_scheme':scheme,'level':level,
                            'universe_count':len(codes),'known':len(known),'unknown_codes':unknown,'conflicts':errors,
                            'selected_schemes':sorted({r['remark']['scheme_code'] for r in rows})})
                write_json(a.output,result)
    with Datafeed('security_industry_membership',pit_policy='strict') as strict:
        try:
            strict.query_industry(samples,'2024-01-02')
            result['strict_checks'].append({'table':'security_industry_membership','status':'unexpectedly_returned'})
        except Exception as exc:
            result['strict_checks'].append({'table':'security_industry_membership','status':'strictly_rejected',
                'error_type':type(exc).__name__,'error':str(exc)})
    with Datafeed('stock_industry_membership_versions',pit_policy='strict') as strict:
        for scheme in ['SW2014','SW2021','CITICS']:
            try:
                f=strict.query_industry(samples,'2024-01-02',scheme_code=scheme)
                # The strict version API represents unproven labels as null.
                # Returning unknown rows is valid; returning a label is not.
                row={'scheme':scheme,'status':'unknown_labels' if f.ind_code.isna().all() else 'unexpected_labels',
                     'returned_rows':len(f),'known_labels':int(f.ind_code.notna().sum())}
            except Exception as exc:row={'scheme':scheme,'status':'strictly_rejected','error_type':type(exc).__name__,'error':str(exc)}
            result['strict_checks'].append(row)
    result['boundary_passed']=all(all(r['checks'].values()) for r in result['boundary_checks'])
    result['version_selection_passed']=all(r['checks']['expected_scheme'] and r['checks']['research_policy_explicit'] for r in result['boundary_checks'])
    result['strict_preserved']=all(r['status'] in {'strictly_rejected','unknown_labels'} for r in result['strict_checks'])
    write_json(a.output,result)
    print(json.dumps({'backend':a.backend,'boundary_checks':len(result['boundary_checks']),
                      'boundary_passed':result['boundary_passed'],'annual_checks':len(result['annual_coverage']),
                      'strict_preserved':result['strict_preserved']}),flush=True)


if __name__=='__main__':main()
