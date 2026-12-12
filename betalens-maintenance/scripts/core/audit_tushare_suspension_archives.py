"""Read original ingestion ledgers/archives to attribute live-source differences."""
from argparse import ArgumentParser
from hashlib import sha256
from pathlib import Path
import gzip
import json
import sqlite3

import pandas as pd

from betalens_db_manager import Settings
from reconcile_tushare_suspensions import key, records, stamp, write_csv
from audit_trade_status_quotes import save


def query_date_coverage(receipts, code, first, last, open_days):
    """Check requested trading dates, separately from pagination completeness.

    A retained page proves which dates were queried, not that every page of
    the historical request survived. Both S and R must have query coverage.
    """
    expected={d.replace('-','') for d in open_days if first<=d.replace('-','')<=last}
    covered={'S':set(),'R':set()}
    relevant=[]
    for receipt in receipts:
        params=receipt['parameters']
        if params.get('ts_code') and params['ts_code']!=code:continue
        lower=str(params.get('trade_date') or params.get('start_date') or '').replace('-','')
        upper=str(params.get('trade_date') or params.get('end_date') or '').replace('-','')
        if not lower or not upper or lower>last or upper<first:continue
        selected={d for d in expected if lower<=d<=upper}
        if not selected:continue
        relevant.append(receipt)
        for typ in covered:
            if not params.get('suspend_type') or params['suspend_type']==typ:
                covered[typ].update(selected)
    both=covered['S']&covered['R']
    return dict(historical_archive_count=len(relevant),required_open_days=len(expected),
        archived_query_covered_open_days=len(both),
        archived_query_missing_open_days=len(expected-both),
        archived_query_dates_cover_gap=bool(expected) and expected<=both,
        archived_query_missing_dates=json.dumps(sorted(expected-both)))


def main():
    p=ArgumentParser(description=__doc__)
    p.add_argument('--env',required=True)
    p.add_argument('--reconciliation-dir',type=Path,required=True)
    p.add_argument('--calendar-audit-dir',type=Path,required=True)
    args=p.parse_args()
    root=args.reconciliation_dir
    settings=Settings.from_env(args.env)
    local=pd.read_csv(root/'postgres-source-events.csv',keep_default_na=False)
    jobs=sorted(set(local.import_task_id))
    state=settings.state_dir/'tasks.sqlite3'
    with sqlite3.connect(state.as_uri()+'?mode=ro',uri=True) as conn:
        conn.execute('PRAGMA query_only=ON')
        conn.row_factory=sqlite3.Row
        marks=','.join('?' for _ in jobs)
        slices=[dict(r) for r in conn.execute(
            'SELECT job,id,request,status,archive,sha,rows,result FROM slices WHERE job IN ('+marks+") AND dataset='suspend_d'",jobs)]
        tasks=[dict(r) for r in conn.execute(
            "SELECT id,created,status,json_extract(plan,'$.request') AS request FROM jobs WHERE id IN ("+marks+')',jobs)]
    save(root/'original-job-receipts.json',[{**r,'request':json.loads(r['request'] or '{}')} for r in tasks])
    save(root/'original-slice-receipts.json',slices)
    archives={}
    receipts=[]
    failures=[]
    for s in slices:
        if not s['archive'] or not s['sha']:continue
        path=Path(s['archive']);identity=(s['archive'],s['sha'])
        if identity in archives:continue
        if not path.exists():
            failures.append(dict(path=str(path),job=s['job'],reason='missing_original_archive'))
            continue
        try:
            raw=gzip.decompress(path.read_bytes())
            if sha256(raw).hexdigest()!=s['sha']:raise ValueError('original archive SHA mismatch')
            decoded=json.loads(raw)
            if decoded.get('code')!=0:raise ValueError('original archive source error')
            rs=records(decoded['data'])
            archives[identity]=rs
            params=json.loads(s['request']).get('parameters',{})
            receipts.append(dict(job=s['job'],path=str(path),sha256=s['sha'],rows=len(rs),status=s['status'],parameters=params))
        except Exception as exc:
            failures.append(dict(path=str(path),job=s['job'],reason=str(exc)))
    original_archive_count=len(archives)
    # Retained reference queries are independent dated evidence when ingestion
    # archive cleanup has removed the original month-response files.
    retained=[]
    known_paths={k[0] for k in archives}
    for meta in (settings.archive_dir or settings.state_dir/'archive').glob('*/suspend_d/*.meta.json'):
        metadata=json.loads(meta.read_text())
        if meta.name.endswith('.json.meta.json'):
            path=Path(str(meta).removesuffix('.meta.json')+'.gz')
        else:
            continue
        if not path.exists():continue
        if str(path) in known_paths:continue
        expected=metadata.get('sha256')
        if not expected:continue
        raw=gzip.decompress(path.read_bytes())
        if sha256(raw).hexdigest()!=expected:
            failures.append(dict(path=str(path),reason='retained archive SHA mismatch'));continue
        decoded=json.loads(raw)
        if decoded.get('code')!=0:continue
        rs=records(decoded['data'])
        archives[(str(path),expected)]=rs
        known_paths.add(str(path))
        receipt=dict(job=path.parent.parent.name,path=str(path),sha256=expected,rows=len(rs),
            status='retained_reference_query',parameters=metadata.get('parameters',metadata.get('params',{})),
            fetched_at=metadata.get('fetched_at'))
        receipts.append(receipt);retained.append(receipt)
    old_keys=set()
    for rs in archives.values():old_keys.update(key(r) for r in rs)
    local_keys={key(r) for r in local.to_dict('records')}
    original_only=old_keys-local_keys
    local_only=local_keys-old_keys
    write_csv(root/'historical-local-differences.csv',[
        dict(code=k[0],trade_date=k[1],suspend_type=k[2],suspend_timing=k[3],
             difference='historical_archive_only' if k in original_only else 'local_only')
        for k in sorted(original_only|local_only)],
        ['code','trade_date','suspend_type','suspend_timing','difference'])
    value=json.loads((root/'plan.json').read_text())
    calendar=json.loads((args.calendar_audit_dir/'postgres/calendar.json').read_text())
    open_by_exchange={}
    for row in calendar:
        if row['is_open']==1:
            open_by_exchange.setdefault(row['exchange'],set()).add(str(row['trade_date'])[:10])
    old_by_code={}
    for k in old_keys:old_by_code.setdefault(k[0],set()).add(k)
    verdict=[]
    for r in value['gap_intervals']+value['unanchored_intervals']:
        code=r['code'];first=r['gap_start'].replace('-','');last=r['gap_end'].replace('-','')
        keys={k for k in old_by_code.get(code,set()) if first<=k[1]<=last}
        exchange='SSE' if code.endswith('.SH') else 'SZSE' if code.endswith('.SZ') else 'BSE'
        coverage=query_date_coverage(receipts,code,first,last,open_by_exchange[exchange])
        assert coverage['required_open_days']==r['open_days']
        verdict.append(dict(code=code,gap_start=r['gap_start'],gap_end=r['gap_end'],
            historical_S_rows=sum(k[2]=='S' for k in keys),historical_R_rows=sum(k[2]=='R' for k in keys),
            **coverage,historical_missing_from_database_rows=sum(k not in local_keys for k in keys)))
    write_csv(root/'historical-gap-verdicts.csv',verdict)
    save(root/'historical-archive-verification.json',dict(completed_at=stamp(),
        local_import_tasks=len(jobs),found_tasks=len(tasks),slices=len(slices),
        verified_original_ingestion_archives=original_archive_count,
        verified_retained_reference_archives=len(retained),
        verified_unique_archives=len(archives),verified_historical_rows=len(old_keys),
        historical_only_rows=len(original_only),local_only_rows=len(local_only),
        archive_failures=failures,
        gap_intervals=len(verdict),gap_intervals_covered_by_archived_queries=sum(v['archived_query_dates_cover_gap'] for v in verdict),
        historical_query_covered_open_days=sum(v['archived_query_covered_open_days'] for v in verdict),
        historical_query_missing_open_days=sum(v['archived_query_missing_open_days'] for v in verdict),
        gap_intervals_with_historical_S=sum(v['historical_S_rows']>0 for v in verdict),
        gap_intervals_with_historical_R=sum(v['historical_R_rows']>0 for v in verdict),
        coverage_limit='Requested trading dates only; retained pages alone do not certify original pagination completeness.',
        historical_requests=receipts))
    summary=dict(verified_archives=len(archives),verified_historical_rows=len(old_keys),
        historical_only_rows=len(original_only),local_only_rows=len(local_only),archive_failures=len(failures),
        gap_intervals=len(verdict),covered_intervals=sum(v['archived_query_dates_cover_gap'] for v in verdict),
        historical_S_gap_intervals=sum(v['historical_S_rows']>0 for v in verdict))
    print(json.dumps(summary,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
