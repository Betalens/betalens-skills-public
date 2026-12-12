"""Read-only monthly coverage, projection and boundary acceptance since 2005."""
from argparse import ArgumentParser
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path
from time import perf_counter
import json
import resource

from betalens_db_manager.reference_storage import ReferenceStore
from betalens_db_manager.trade_status_projection import daily_rows
from betalens_db_manager.trade_status_rules import MIN_DATE, month_bounds, scope_id, validate_scopes
from betalens_db_manager.trade_status_workflow import months
from betalens_db_manager.util import atomic_json, digest, now, parse_date
from db_manager.import_trade_status_history import read_service


def physical_month(store, first, last):
    """Read only business columns, one date partition at a time."""
    if store.target == 'postgres':
        from psycopg2 import sql
        with store.db.connect(readonly=True) as conn, conn.cursor() as cur:
            cur.execute(sql.SQL('SELECT security_code,array_agg(trade_date ORDER BY trade_date),'
                'array_agg(is_tradable ORDER BY trade_date),array_agg(status_code ORDER BY trade_date) '
                'FROM {} WHERE asset_type=%s AND trade_date>=%s AND trade_date<%s GROUP BY security_code')
                .format(store._relation('trade_status_daily')),('stock',first,last))
            return {code:[(str(d),s,r) for d,s,r in zip(days,status,reasons)]
                    for code,days,status,reasons in cur.fetchall()}
    db=store.db
    rows=db._json_rows(db.execute('SELECT security_code,arraySort(x -> x.1,groupArray(tuple('
        'toString(trade_date),is_tradable,status_code))) AS days FROM '+db.table('trade_status_daily')+
        " FINAL WHERE asset_type='stock' AND trade_date>="+db._literal(first)+
        ' AND trade_date<'+db._literal(last)+' GROUP BY security_code FORMAT JSONEachRow'))
    return {r['security_code']:[tuple(day) for day in r['days']] for r in rows}


def check_month(service, target, month, first, last, previous=None):
    store=ReferenceStore(service,target); started=perf_counter()
    snapshot=store.snapshot(scope_ids=[scope_id(m,month) for m in ('trading_events','trade_status')])
    status=[s for s in snapshot['scopes'] if s['module']=='trade_status']
    events=[s for s in snapshot['scopes'] if s['module']=='trading_events']
    if len(status)!=1 or len(events)!=1:raise ValueError('缺少可信月度事件或状态发布')
    scoped={**status[0],'rows':[r for r in snapshot['rows'] if r['module']=='trade_status']}
    validate_scopes('trade_status',[scoped])
    evidence=scoped['evidence']; observations=evidence['observations']; calendars=observations['calendar']
    expected_dates={(parse_date(first)+timedelta(days=n)).isoformat()
                    for n in range((parse_date(last)-parse_date(first)).days)}
    if any(not expected_dates <= set(calendars.get(exchange,{})) for exchange in ('SSE','SZSE')):
        raise ValueError('本月自然日日历覆盖不足')
    if set(evidence['open_days'])!=set(observations['lifecycle']):
        raise ValueError('本月证券与生命周期范围不一致')
    for code,days in evidence['open_days'].items():
        exchange='SZSE' if code.endswith('.SZ') else 'SSE'
        expected=sorted(d for d,c in calendars[exchange].items()
            if first<=d<last and c['is_open']==1)
        if days!=expected:raise ValueError('本月开市日覆盖不一致: '+code)
    revision=next(r for r in snapshot['revisions'] if r['revision_id']==scoped['revision_id'])
    expected=defaultdict(list); counts=Counter(); final={}; boundaries=0
    for row in daily_rows(scoped,revision):
        code=row['security_code']; day=row['trade_date']
        expected[code].append((day,row['is_tradable'],row['status_code']))
        counts[str(row['is_tradable'])]+=1
    for interval in scoped['rows']:
        code=interval['security_code']; days=evidence['open_days'][code]
        if interval['valid_from']<=days[-1]<interval['valid_to']:
            final[code]={**interval,'trade_date':days[-1]}
        if interval['valid_from']<=days[0]<interval['valid_to'] and interval['reason']=='anchored_no_trade_continuation':
            prior=(previous or {}).get(code); coverage=observations['coverage'][code][days[0]]
            if (not prior or coverage['previous_trade_date']!=prior['trade_date']
                    or not prior['continuation_eligible'] or prior['anchor_date']!=interval['anchor_date']):
                raise ValueError('跨月停牌延续缺少紧邻交易日锚点: '+code)
            boundaries+=1
    snapshot_seconds=perf_counter()-started; started=perf_counter()
    actual=physical_month(store,first,last)
    if dict(expected)!=actual:
        bad=sorted(c for c in set(expected)|set(actual) if expected.get(c,[])!=actual.get(c,[]))
        raise ValueError('每日投影存在缺日、重复、越界或状态差异: '+','.join(bad[:10]))
    report=dict(target=target,month=month,status='verified',heads=snapshot['heads'],
        securities=len(evidence['open_days']),intervals=len(scoped['rows']),
        daily_rows=sum(counts.values()),status_counts=dict(counts),continuation_boundaries=boundaries,
        business_hash=digest(dict(expected)),snapshot_seconds=round(snapshot_seconds,4),
        projection_query_seconds=round(perf_counter()-started,4))
    return report,final


def verify(settings, start, end, targets, output):
    service=read_service(settings); records=[]; started=perf_counter()
    start=parse_date(start).isoformat();end=parse_date(end).isoformat()
    if start<MIN_DATE or start>end:raise ValueError('历史验收范围无效')
    output=Path(output); output.mkdir(parents=True,exist_ok=True)
    for target in targets:
        previous={}; store=ReferenceStore(service,target)
        try:
            available=all(store._exists(name) for name in ('stock_trade_status_intervals_versions','stock_trading_events_versions'))
            unavailable='治理版本表尚未部署'
        except Exception as exc:
            available=False;unavailable='数据库不可访问: '+type(exc).__name__
        for month in months(start,end):
            lo,hi=month_bounds(month); first=max(lo,start)
            last=min(hi,(parse_date(end)+timedelta(days=1)).isoformat())
            try:
                if not available:raise ValueError(unavailable)
                row,previous=check_month(service,target,month,first,last,previous)
            except Exception as exc:
                previous={};row=dict(target=target,month=month,status='failed',error=str(exc))
            records.append(row)
            atomic_json(output/'monthly-coverage.json',records)
            print(json.dumps(row,ensure_ascii=False),flush=True)
    failures=[r for r in records if r['status']!='verified']
    cross_target=[]
    for month in months(start,end):
        rows=[r for r in records if r['month']==month and r['status']=='verified']
        if len({r['business_hash'] for r in rows})>1:cross_target.append(month)
    result=dict(start_date=start,end_date=end,finished_at=now(),targets=targets,months=len(list(months(start,end))),
        checks=len(records),failed_checks=len(failures),cross_target_differences=cross_target,
        verified=not failures and not cross_target,elapsed_seconds=round(perf_counter()-started,3),
        peak_rss_mib=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,1),
        database_mutations=0)
    atomic_json(output/'verification.json',result)
    return result


def main():
    from betalens_db_manager.config import Settings
    parser=ArgumentParser(description=__doc__)
    parser.add_argument('--env',required=True); parser.add_argument('--start',default=MIN_DATE)
    parser.add_argument('--end',required=True); parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--targets',nargs='+',choices=['postgres','clickhouse'],default=['postgres','clickhouse'])
    args=parser.parse_args()
    result=verify(Settings.from_env(args.env),args.start,args.end,args.targets,args.output)
    print(json.dumps(result,ensure_ascii=False,indent=2))
    if not result['verified']:raise SystemExit(1)


if __name__=='__main__':main()
