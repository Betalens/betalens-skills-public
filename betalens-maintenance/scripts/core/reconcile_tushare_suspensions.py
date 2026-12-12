"""Fresh Tushare suspend_d acquisition and read-only local/archive reconciliation.

All responses and audit state stay in an explicit external output directory.
Does not instantiate the manager, create tasks or write business databases.
"""
from argparse import ArgumentParser
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from threading import Lock, local
from zoneinfo import ZoneInfo
import gzip
import json
import time

import pandas as pd
import requests

from betalens.datafeed import Datafeed
from betalens_db_manager import Settings
from audit_trade_status_quotes import connection, save


FIELDS = ['ts_code', 'trade_date', 'suspend_timing', 'suspend_type']
CAP = 5000


def stamp():
    return datetime.now(ZoneInfo('Asia/Shanghai')).isoformat()


def identity(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def key(row):
    code = row.get('ts_code', row.get('security_code'))
    day = str(row['trade_date'])[:10].replace('-', '')
    return code, day, str(row['suspend_type'] or '').strip(), str(row.get('suspend_timing') or '').strip()


def records(data):
    fields, items = data['fields'], data['items']
    if len(fields) != len(set(fields)) or set(fields) != set(FIELDS):
        raise ValueError('unexpected source field contract')
    if any(len(values) != len(fields) for values in items):
        raise ValueError('source row width mismatch')
    return [dict(zip(fields, values)) for values in items]


def validate(rows, params):
    for row in rows:
        code, day, typ, _ = key(row)
        if not code or typ not in {'S', 'R'} or len(day) != 8:
            raise ValueError('invalid source event')
        if params.get('ts_code') and code != params['ts_code']:
            raise ValueError('source ignored security filter')
        if params.get('suspend_type') and typ != params['suspend_type']:
            raise ValueError('source ignored type filter')
        if params.get('trade_date') and day != params['trade_date']:
            raise ValueError('source ignored exact date filter')
        if day < params.get('start_date', '00000000') or day > params.get('end_date', '99999999'):
            raise ValueError('source ignored date bounds')


class RawClient:
    def __init__(self, settings, output):
        self.settings, self.output = settings, output
        self.rate = min(settings.requests_per_minute, 450)
        self.lock, self.local = Lock(), local()
        self.next = 0.0
        self.calls = 0
        self.errors = []

    def fetch(self, params):
        rid = identity(dict(endpoint='suspend_d', fields=FIELDS, params=params))
        archive = self.output / 'responses' / (rid + '.json.gz')
        meta = archive.with_suffix('.meta.json')
        if archive.exists() and meta.exists():
            raw = gzip.decompress(archive.read_bytes())
            receipt = json.loads(meta.read_text())
            assert sha256(raw).hexdigest() == receipt['sha256']
            response = json.loads(raw)
            assert response['code'] == 0
            rows = records(response['data'])
            validate(rows, params)
            return rows, receipt
        if not hasattr(self.local, 'http'):
            self.local.http = requests.Session()
        for attempt in range(5):
            with self.lock:
                scheduled = max(time.monotonic(), self.next)
                self.next = scheduled + 60 / self.rate
            time.sleep(max(0, scheduled-time.monotonic()))
            tick = time.monotonic()
            try:
                response = self.local.http.post('https://api.tushare.pro',
                    json=dict(api_name='suspend_d', token=self.settings.token,
                              params=params, fields=','.join(FIELDS)),
                    timeout=(10, 60), allow_redirects=False)
                with self.lock:
                    self.calls += 1
                if response.status_code in (429, 500, 502, 503, 504):
                    raise RuntimeError('retryable_http_' + str(response.status_code))
                if response.status_code != 200:
                    raise ValueError('source_http_' + str(response.status_code))
                raw = response.content
                decoded = json.loads(raw)
                if decoded.get('code') != 0:
                    message = str(decoded.get('msg') or '').replace(self.settings.token, '[redacted]')
                    if any(w in message for w in ('每分钟', '频率', '每分')):
                        with self.lock:
                            self.next = max(self.next, time.monotonic()+60)
                        raise RuntimeError('source_rate_limited')
                    raise ValueError(f"source_code_{decoded.get('code')}: {message}")
                data = decoded.get('data')
                if not isinstance(data, dict) or not isinstance(data.get('items'), list):
                    raise ValueError('source missing data/items')
                rows = records(data)
                validate(rows, params)
                receipt = dict(request_id=rid, endpoint='suspend_d', parameters=params,
                    fields=FIELDS, fetched_at=stamp(), rows=len(rows), sha256=sha256(raw).hexdigest(),
                    elapsed_seconds=round(time.monotonic()-tick,3), archive=str(archive))
                archive.parent.mkdir(parents=True, exist_ok=True)
                archive.write_bytes(gzip.compress(raw))
                save(meta, receipt)
                return rows, receipt
            except (requests.RequestException, RuntimeError) as exc:
                if attempt == 4:
                    raise RuntimeError('Tushare request failed after retries; ' + type(exc).__name__) from None
                time.sleep(min(2**attempt, 10))
        raise RuntimeError('unreachable')


def acquire(client, params, first, last, chain=None):
    """Split saturated dates; drain unsaturated requests to an explicit empty page.

    Repeated/overlapping offset pages are rejected, never merged as complete.
    An ignored offset falls back to disjoint dates; a single-day ambiguity fails.
    """
    query = {**params, 'start_date':first.strftime('%Y%m%d'), 'end_date':last.strftime('%Y%m%d')}
    rows, receipt = client.fetch({**query, 'limit':CAP, 'offset':0})
    chain = [] if chain is None else chain
    chain.append(receipt)
    split = len(rows) >= CAP
    if not split and rows:
        offset, seen = len(rows), {key(r) for r in rows}
        while True:
            page, next_receipt = client.fetch({**query, 'limit':CAP, 'offset':offset})
            chain.append(next_receipt)
            if not page:
                break
            keys = {key(r) for r in page}
            if keys & seen:
                split = True
                break
            rows.extend(page)
            seen |= keys
            offset += len(page)
            if offset > 1000000:
                raise ValueError('unbounded pagination')
    if split:
        if first == last:
            raise ValueError('single-day response saturated or pagination overlaps')
        middle = first + (last-first)//2
        left, _ = acquire(client, params, first, middle, chain)
        right, _ = acquire(client, params, middle+timedelta(days=1), last, chain)
        rows = left+right
    if len({key(r) for r in rows}) != len(rows):
        raise ValueError('duplicate source business events')
    return rows, chain


def months(first, last):
    while first <= last:
        next_month = (first.replace(day=28)+timedelta(days=4)).replace(day=1)
        stop = min(last, next_month-timedelta(days=1))
        yield first, stop
        first = stop+timedelta(days=1)


def write_csv(path, rows, columns=None):
    pd.DataFrame(rows, columns=columns).to_csv(path,index=False,encoding='utf-8-sig')


def plan(args):
    root=args.audit_dir
    gaps=pd.read_csv(root/'all-continuity-gaps.csv')
    gaps=gaps.loc[gaps.layer=='source'].drop_duplicates(['code','gap_start','gap_end'])
    no_anchor=pd.read_csv(root/'unanchored-quote-gaps.csv').drop_duplicates(['code','gap_start','gap_end'])
    terminal=pd.read_csv(root/'all-delisted-terminal-coverage.csv')
    terminal=terminal.loc[(terminal.layer=='source')&(terminal.backend=='postgres')]
    targets=sorted(set(gaps.code)|set(no_anchor.code)|set(terminal.loc[terminal.classification=='no_real_trade_observed','code'])|
        {'000022.SZ','000043.SZ','201872.SZ','300114.SZ','T00018.SH','T600018.SH'})
    value=dict(created_at=stamp(),endpoint='suspend_d',start=args.start,end=args.end,
        gap_intervals=gaps.to_dict('records'),unanchored_intervals=no_anchor.to_dict('records'),
        terminal_stocks=terminal.to_dict('records'),targeted_security_codes=targets,
        market_months=[dict(first=str(a),last=str(b)) for a,b in months(date.fromisoformat(args.start),date.fromisoformat(args.end))],
        method='fresh whole-market month partitions plus independent security histories; both S/R; saturated dates split; offset drained to empty and overlap rejected',
        mutation_policy='no business database/task writes; source responses and local audit files only')
    save(args.output/'plan.json',value)
    return value


def snapshot(args, settings):
    for backend in ('postgres','clickhouse'):
        path=args.output/(backend+'-source-events.csv')
        if path.exists():
            continue
        with Datafeed('suspension_event',backend=backend,db_config=connection(settings,backend)) as feed:
            with feed._reader.snapshot():
                rows=feed._reader.rows('suspension_event',['security_code','trade_date','suspend_type','suspend_timing',
                    'source_name','source_record_hash','import_task_id','downloaded_at','ingested_at'])
            write_csv(path,rows)
        print(json.dumps(dict(phase='local_snapshot',backend=backend,rows=len(rows))),flush=True)


def download(args, settings, value):
    client=RawClient(settings,args.output)
    checkpoint=args.output/'partitions'
    checkpoint.mkdir(exist_ok=True)
    tasks=[]
    for window in value['market_months']:
        tasks.append(('market',window['first'][:7],{},date.fromisoformat(window['first']),date.fromisoformat(window['last'])))
    for code in value['targeted_security_codes']:
        tasks.append(('security',code,{'ts_code':code},date.fromisoformat(args.start),date.fromisoformat(args.end)))
    def perform(task):
        group,label,params,first,last=task
        result=checkpoint/(group+'-'+label+'.json')
        if result.exists():
            stored=json.loads(result.read_text())
            assert stored['complete'] and stored['first']==str(first) and stored['last']==str(last)
            return group,label,len(stored['rows']),True
        rows,chain=acquire(client,params,first,last)
        save(result,dict(group=group,label=label,parameters=params,first=str(first),last=str(last),
            rows=rows,chain=chain,complete=True,completed_at=stamp()))
        return group,label,len(rows),False
    failures=[]
    done=0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures={pool.submit(perform,t):t for t in tasks}
        for future in as_completed(futures):
            task=futures[future]
            try:
                group,label,count,reused=future.result()
                done+=1
                if done%10==0 or group=='security':
                    print(json.dumps(dict(phase='download',group=group,label=label,rows=count,
                        done=done,total=len(tasks),http_calls=client.calls,reused=reused)),flush=True)
            except Exception as exc:
                error=str(exc).replace(settings.token,'[redacted]')
                failures.append(dict(group=task[0],label=task[1],error=error))
                print(json.dumps(dict(phase='download_error',**failures[-1])),flush=True)
    save(args.output/'download-receipt.json',dict(completed_at=stamp(),tasks=len(tasks),
        complete=not failures,completed=done,http_calls_this_execution=client.calls,failures=failures))
    if failures:
        raise ValueError('incomplete source acquisition; successful partitions preserved')


def compare(args, value):
    market,by_code,request_receipts=[],{},[]
    for path in sorted((args.output/'partitions').glob('*.json')):
        part=json.loads(path.read_text());assert part['complete']
        request_receipts.extend(part['chain'])
        if part['group']=='market':market.extend(part['rows'])
        elif part['group']=='security':by_code[part['label']]=part['rows']
    assert len(by_code)==len(value['targeted_security_codes'])
    assert len(list((args.output/'partitions').glob('market-*.json')))==len(value['market_months'])
    market_keys={key(r) for r in market}
    assert len(market_keys)==len(market)
    live_by_code={}
    for r in market:live_by_code.setdefault(r['ts_code'],set()).add(key(r))
    cross=[]
    for code,rows in by_code.items():
        target_keys={key(r) for r in rows};mk=live_by_code.get(code,set())
        for k in sorted(mk^target_keys):
            cross.append(dict(code=k[0],trade_date=k[1],suspend_type=k[2],suspend_timing=k[3],
                market_returned=k in mk,security_returned=k in target_keys))
    write_csv(args.output/'market-security-query-differences.csv',cross,
              ['code','trade_date','suspend_type','suspend_timing','market_returned','security_returned'])
    write_csv(args.output/'fresh-market-events.csv',market,FIELDS)
    differences=[]
    local_keys={}
    for backend in ('postgres','clickhouse'):
        local=pd.read_csv(args.output/(backend+'-source-events.csv'),keep_default_na=False).to_dict('records')
        local_keys[backend]={key(r) for r in local if args.start.replace('-','')<=key(r)[1]<=args.end.replace('-','')}
        for k in sorted(market_keys^local_keys[backend]):
            differences.append(dict(backend=backend,code=k[0],trade_date=k[1],suspend_type=k[2],suspend_timing=k[3],
                difference='live_source_only' if k in market_keys else 'local_only'))
    write_csv(args.output/'source-local-differences.csv',differences,
        ['backend','code','trade_date','suspend_type','suspend_timing','difference'])
    calendar=json.loads((args.audit_dir/'postgres/calendar.json').read_text())
    open_days=sorted({str(r['trade_date'])[:10] for r in calendar if r['is_open']==1})
    def check(intervals, group):
        report=[]
        for r in intervals:
            code=r['code'];first=r['gap_start'];last=r['gap_end']
            relevant=[k for k in market_keys if k[0]==code and first.replace('-','')<=k[1]<=last.replace('-','')]
            ss={k[1] for k in relevant if k[2]=='S'};rs={k[1] for k in relevant if k[2]=='R'}
            expected={d.replace('-','') for d in open_days if first<=d<=last}
            matched={key(x) for x in by_code.get(code,[])}
            independent={k for k in matched if first.replace('-','')<=k[1]<=last.replace('-','')}
            report.append(dict(group=group,code=code,current_name=r.get('current_name'),gap_start=first,gap_end=last,
                open_days=len(expected),source_S_days=len(ss&expected),source_R_days=len(rs&expected),
                remaining_without_S_days=len(expected-ss),live_rows=len(relevant),
                independent_queries_agree=set(relevant)==independent,
                conclusion='live_source_has_no_S_in_gap' if not ss else 'live_source_fills_all_S' if expected<=ss else 'live_source_fills_some_S'))
        return report
    report=check(value['gap_intervals'],'anchored_suspension_gap')+check(value['unanchored_intervals'],'unanchored_quote_gap')
    write_csv(args.output/'gap-verdicts.csv',report)
    fresh_matrix={}
    for k in market_keys:fresh_matrix.setdefault(k[0],Counter())[k[2]]+=1
    coverage=[]
    for r in value['terminal_stocks']:
        code=r['code'];counts=fresh_matrix.get(code,{})
        coverage.append(dict(code=code,current_name=r['current_name'],delist_date=r['delist_date'],
            previous_classification=r['classification'],live_S_rows=counts.get('S',0),live_R_rows=counts.get('R',0),
            live_first=min((k[1] for k in market_keys if k[0]==code),default=None),
            live_last=max((k[1] for k in market_keys if k[0]==code),default=None),
            independently_queried=code in by_code))
    write_csv(args.output/'all-delisted-source-coverage.csv',coverage)
    unique_receipts={r['request_id']:r for r in request_receipts}
    for receipt in unique_receipts.values():
        raw=gzip.decompress(Path(receipt['archive']).read_bytes())
        assert sha256(raw).hexdigest()==receipt['sha256']
        assert len(records(json.loads(raw)['data']))==receipt['rows']
    save(args.output/'request-receipts.json',list(unique_receipts.values()))
    summary=dict(completed_at=stamp(),start=args.start,end=args.end,
        fresh_rows=len(market),fresh_types=dict(Counter(k[2] for k in market_keys)),
        distinct_source_queries=len(unique_receipts),raw_response_hashes_verified=True,
        market_security_differences=len(cross),local_backends_equal=local_keys['postgres']==local_keys['clickhouse'],
        differences=dict(Counter((d['backend']+':'+d['difference']) for d in differences)),
        gap_groups={g:dict(intervals=len([r for r in report if r['group']==g]),
            open_days=sum(r['open_days'] for r in report if r['group']==g),
            returned_S_days=sum(r['source_S_days'] for r in report if r['group']==g),
            returned_R_days=sum(r['source_R_days'] for r in report if r['group']==g),
            conclusions=dict(Counter(r['conclusion'] for r in report if r['group']==g)))
            for g in {r['group'] for r in report}},
        limitations='Live source versus current local snapshot cannot alone prove whether missing live-only rows existed at initial ingestion; original archives are required.')
    save(args.output/'summary.json',summary)
    print(json.dumps(summary,ensure_ascii=False,indent=2),flush=True)


def main():
    parser=ArgumentParser(description=__doc__)
    parser.add_argument('--env',required=True)
    parser.add_argument('--audit-dir',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--start',default='2000-01-03')
    parser.add_argument('--end',default='2026-12-07')
    parser.add_argument('--workers',type=int,default=4)
    parser.add_argument('--analyze-only',action='store_true')
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=True)
    settings=Settings.from_env(args.env)
    value=json.loads((args.output/'plan.json').read_text()) if (args.output/'plan.json').exists() else plan(args)
    assert value['start']==args.start and value['end']==args.end
    if not args.analyze_only:
        snapshot(args,settings)
        download(args,settings,value)
    compare(args,value)


if __name__=='__main__':
    main()
