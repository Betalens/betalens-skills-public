"""Preview, publish and verify bounded trading-status evidence corrections.

Raw evidence stays outside the repository. All writes use the ordinary frozen
monthly workflow, immutable versions, expected heads and guarded projection.
The same task's normal rollback restores its recorded before images.
"""
from argparse import ArgumentParser
from collections import Counter, defaultdict
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path
import gzip
import json

from betalens_db_manager.config import Settings
from betalens_db_manager.util import atomic_json, digest, now, parse_date
from betalens_db_manager.trade_status_rules import (RULE_VERSION, MIN_DATE, event_row,
    historical_context_event, month_bounds, scope_id, validate_scopes)
from betalens_db_manager.trade_status_workflow import TradeStatusWorkflow, months
from betalens_db_manager.historical_identity import route_records, validate_routes
from core.probe_trade_status_anchors import acquire, identity, records, validate, FIELDS
from db_manager.import_trade_status_history import read_service


FORMAT = 'trade-status-anchor-repair-v1'


def load(path): return json.loads(Path(path).read_text())
def file_hash(path): return sha256(Path(path).read_bytes()).hexdigest()


class FrozenClient:
    def __init__(self, root): self.root = Path(root); self.files = {}
    def fetch(self, endpoint, params):
        rid = identity(dict(endpoint=endpoint, params=params, fields=FIELDS[endpoint]))
        path = self.root / 'responses' / (rid + '.json.gz')
        meta = path.with_suffix('.meta.json')
        receipt = load(meta); raw = gzip.decompress(path.read_bytes())
        if (receipt['request_id'] != rid or receipt['endpoint'] != endpoint
                or receipt['parameters'] != params or receipt['fields'] != FIELDS[endpoint]
                or sha256(raw).hexdigest() != receipt['sha256']):
            raise ValueError('冻结源响应与请求或哈希不一致')
        value = json.loads(raw); rows = records(value)
        if FIELDS[endpoint] and set(value['data']['fields']) != set(FIELDS[endpoint]):
            raise ValueError('冻结源字段合同不一致')
        validate(endpoint, params, rows)
        self.files[str(path)] = file_hash(path); self.files[str(meta)] = file_hash(meta)
        return rows, receipt


def checked_query(root, path, endpoint=None, query=None):
    packet = load(path); query = query or packet
    if endpoint: query = packet['queries'][endpoint]
    else: endpoint = packet['endpoint']
    if not query.get('complete'): raise ValueError('不完整的源探查结果')
    client = FrozenClient(root)
    rows, chain = acquire(client, endpoint, query['parameters'])
    if digest(rows) != digest(query['rows']) or digest(chain) != digest(query['chain']):
        raise ValueError('探查结果不能从原始分页链重建')
    return rows, chain, {**client.files, str(path):file_hash(path)}


def document(root, name):
    meta = Path(root) / (name + '.meta.json'); proof = load(meta)
    path = Path(root) / proof['file']; txt = Path(root) / (name + '.txt')
    if file_hash(path) != proof['sha256'] or file_hash(txt) != proof['text_sha256']:
        raise ValueError('证据文档原文或提取文本哈希变化')
    return proof, {str(p):file_hash(p) for p in (meta, path, txt)}


def checked_inputs(source):
    """Verify archives; semantic assertions in the external plan are explicit."""
    plan = load(source); files = {str(source):file_hash(source)}
    docs = {}; queries = {}
    for name, assertions in plan['documents'].items():
        proof, pinned = document(plan['evidence_root'], name); files.update(pinned)
        text = (Path(plan['evidence_root']) / (name + '.txt')).read_text()
        # These exact assertions document the reviewed meaning; a document hash
        # or URL alone never authorizes a synthesized event.
        if not assertions or any(assertion not in text for assertion in assertions):
            raise ValueError('已审阅的文档语义片段不匹配: ' + name)
        docs[name] = {**proof, 'reviewed_assertions':assertions}
    for name, spec in plan['queries'].items():
        rows, chain, pinned = checked_query(spec['root'], Path(spec['path']), spec.get('endpoint'))
        files.update(pinned); queries[name] = dict(rows=rows, chain=chain)
    routes = [{**r, 'documents':[docs[n] for n in r['documents']]} for r in plan['identity_routes']]
    validate_routes(routes)
    return plan, docs, queries, routes, files


def source_events(rows):
    return [dict(security_code=r['ts_code'], event_type=r['suspend_type'],
                 valid_from=parse_date(r['trade_date']).isoformat(), source_record_hash=digest(r),
                 source_record=r) for r in rows]


def prepare_evidence(plan, docs, queries, routes, lifecycle):
    added = []; projected_context = []
    calendar = {parse_date(r['cal_date']).isoformat():dict(is_open=int(r['is_open']),
                previous_trade_date=parse_date(r['pretrade_date']).isoformat())
                for r in queries[plan['context_calendar']]['rows']}
    for item in plan['historical_contexts']:
        code = item['code']; er = queries[item['events']]; qr = queries[item['quotes']]
        normalized = source_events(er['rows'])
        quotes = {parse_date(r['trade_date']).isoformat():dict(close=r['close'],volume=r['vol'])
                  for r in qr['rows']}
        start, end = item['anchor'], '2005-01-04'
        events = [r for r in normalized if start <= r['valid_from'] <= end]
        if not any(r['event_type']=='S' and r['valid_from']==start for r in events):
            raise ValueError('计划锚点不是已查证的实际 S 事件')
        for spec_name in (item['events'], item['quotes']):
            spec = plan['queries'][spec_name]; packet = load(spec['path'])['queries'][spec['endpoint']]
            params = packet['parameters']
            if (params.get('ts_code') != code or parse_date(params['start_date']).isoformat() > start
                    or parse_date(params['end_date']).isoformat() < end):
                raise ValueError('历史上下文源查询范围不足')
        cal = {d:r for d,r in calendar.items() if start <= d <= end}
        coverage = {d:dict(calendar=True,events=True,quotes=True) for d in cal}
        event = historical_context_event(code, lifecycle[code], cal, events, quotes, coverage,
            receipts=er['chain']+qr['chain']+queries[plan['context_calendar']]['chain'])
        added.append(event); projected_context.append(dict(code=code, actual_anchor=start,
            projected_from=event['valid_from'], context_through=end))
    for item in plan['events']:
        payload = dict(reason=item['reason'], documents=[docs[n] for n in item['documents']])
        if item.get('legacy_query'):
            legacy = queries[item['legacy_query']]['rows']
            matches = [r for r in legacy if r['ts_code']==item['code']
                       and parse_date(r['suspend_date']).isoformat()==item['from']
                       and parse_date(r['resume_date']).isoformat()==item['to']]
            if len(matches) != 1: raise ValueError('旧版停复牌事件未得到唯一原始记录支持')
            payload.update(source_records=matches, receipts=queries[item['legacy_query']]['chain'])
        if item.get('supersedes_query'):
            raw = queries[item['supersedes_query']]['rows']
            candidates = source_events(raw)
            selected = [r for r in candidates if r['event_type']=='R' and r['valid_from'] in item['supersedes_dates']]
            if len(selected) != len(item['supersedes_dates']): raise ValueError('待裁定来源事件不唯一')
            payload['supersedes'] = [{k:r[k] for k in ('security_code','event_type','valid_from','source_record_hash')}
                                     for r in selected]
        if item['type']=='market_open': payload['turnover']=0
        added.append(event_row(item['code'],item['type'],item['from'],item.get('to'),
            basis=item['basis'],payload=payload))
    raw_quotes = queries[plan['identity_quotes']]['rows']
    # Route only the exact historical ownership window being repaired. Keep the
    # source packet intact; successor data is used separately for boundary tests.
    selected = [r for r in raw_quotes if MIN_DATE <= parse_date(r['trade_date']).isoformat() < '2006-10-20']
    mapped = route_records(selected, routes)
    real_days = {r['trade_date'] for r in mapped if r['source_record'].get('close',0)>0
                 and r['source_record'].get('vol',0)>0}
    return added, mapped, real_days, projected_context


def business(scope):
    result = {}; groups = defaultdict(list)
    for row in scope['rows']: groups[row['security_code']].append(row)
    for code, days in scope['evidence']['open_days'].items():
        rows = sorted(groups[code],key=lambda r:r['valid_from']); position=0
        for day in days:
            while rows[position]['valid_to'] <= day: position += 1
            row=rows[position]
            if not row['valid_from'] <= day < row['valid_to']: raise ValueError('交易日区间覆盖空洞')
            result[code,day]=(row['is_tradable'],row['reason'],row.get('anchor_date'),
                              row['continuation_eligible'])
    return result


def final_seeds(scoped):
    result = {}
    for row in scoped['rows']:
        days=scoped['evidence']['open_days'][row['security_code']]
        if days and row['valid_from'] <= days[-1] < row['valid_to']:
            result[row['security_code']]={**row,'trade_date':days[-1]}
    return result


def prepare(settings, source, output, targets):
    plan,docs,queries,routes,files=checked_inputs(source)
    output.mkdir(parents=True,exist_ok=True); service=read_service(settings); wf=TradeStatusWorkflow(service)
    codes = set(plan['ranges']); wanted = sorted({m for r in plan['ranges'].values() for m in months(*r)})
    first=wf.snapshot(targets[0],wanted[0]); old=first['scopes'][0]['evidence']['observations']
    added,mapped,real_days,context=prepare_evidence(plan,docs,queries,routes,old['lifecycle'])
    atomic_json(output/'mapped-historical-quotes.json',mapped)
    chunks=[]; heads={t:{} for t in targets}; value_changes={}; reason_changes={}
    for target in targets:
        prior_month=None; seeds={}; prior_events=[]; changed=[]; reasons=[]
        for month in wanted:
            state=wf.snapshot(target,month); events=wf.snapshot(target,month,'trading_events')
            if (state['invalid_revision_ids'] or events['invalid_revision_ids']
                    or len(state['scopes'])!=1 or len(events['scopes'])!=1):
                raise ValueError('待修订月份缺少完整可信输入')
            state_scope={**state['scopes'][0],'rows':state['rows']}
            old=state_scope['evidence']['observations']; lo,hi=month_bounds(month)
            selected=sorted(c for c,(a,b) in plan['ranges'].items() if a[:7]<=month<=b[:7])
            if prior_month is None or month_bounds(prior_month)[1][:7] != month:
                seeds=wf.prior_seed(target,month)
                previous=(date.fromisoformat(lo)-timedelta(days=1)).isoformat()[:7]
                prior_events=wf.snapshot(target,previous,'trading_events')['rows'] if previous>='2005-01' else []
            active=[e for e in prior_events if e['event_type'] not in {'S','R','listing_resumed','market_open'}
                    and (e.get('valid_to') or '9999-12-31')>lo]
            raw_events=[e for e in events['rows'] if e['security_code'] in selected and e['event_type'] in {'S','R'}]
            extra=[e for e in added if e['valid_from']<hi and (e.get('valid_to') or '9999-12-31')>lo]
            end=max(d for days in old['calendar'].values() for d in days)
            new=dict(lifecycle={c:old['lifecycle'][c] for c in selected},calendar=old['calendar'],
                real_trades={c:old['real_trades'].get(c,[]) for c in selected},
                event_days={c:sorted(d for d,v in old['coverage'][c].items() if v['events']) for c in selected},
                quote_days={c:sorted(d for d,v in old['coverage'][c].items() if v['quotes']) for c in selected},
                requested_codes=selected, start_date=lo,end_date=end,events=raw_events+extra,
                downloaded_at=plan['downloaded_at'],receipts=[dict(endpoint='reviewed_evidence_repair',
                    archive_sha=digest(files),complete=True,downloaded_at=plan['downloaded_at'],
                    parameters=dict(source_plan=str(source),source_sha256=file_hash(source)))],
                identity_routes=routes if 'T600018.SH' in selected else [])
            if 'T600018.SH' in selected:
                new['real_trades']['T600018.SH']=sorted(d for d in real_days if lo<=d<hi)
            ev,st=wf.compile_month(month,new,old,events['rows']+active,seeds)
            for item in (ev,st):validate_scopes(item['module'],[item])
            before,after=business(state_scope),business(st)
            if set(before)!=set(after):raise ValueError('修订改变了逐日覆盖键')
            for key in before:
                if before[key]==after[key]:continue
                code,day=key
                if code not in codes or not plan['ranges'][code][0]<=day<=plan['ranges'][code][1]:
                    raise ValueError('修订语义越过授权范围: '+str(key))
                row=dict(code=code,day=day,before=before[key],after=after[key])
                reasons.append(row)
                if before[key][0]!=after[key][0]:
                    if before[key][0] is not None:raise ValueError('补全试图改变已有确定状态')
                    changed.append(row)
            entry=dict(scopes=[ev,st],heads={**state['heads'],**events['heads']},
                revision_ids={m:__import__('uuid').uuid4().hex for m in ('trading_events','trade_status')})
            chunk=dict(month=month,target=target,observations=new,entry=entry,
                before_business_hash=digest(sorted(before.items())),after_business_hash=digest(sorted(after.items())))
            name=target+'-'+month+'.json';atomic_json(output/name,chunk)
            chunks.append(dict(file=name,sha256=file_hash(output/name),target=target,month=month))
            heads[target].update(entry['heads']);seeds=final_seeds(st);prior_events=ev['rows'];prior_month=month
            print('preview',target,month,'resolved',len(changed),flush=True)
        counts=dict(Counter(r['code'] for r in changed))
        if counts!=plan['expected_resolved']:raise ValueError('补全计数与独立证据不一致: '+str(counts))
        value_changes[target]=changed;reason_changes[target]=reasons
    if len({digest(v) for v in value_changes.values()})!=1:raise ValueError('两库补全差异不一致')
    for module in ('trade_status_rules','trade_status_workflow','trade_status_projection','historical_identity'):
        imported=__import__('betalens_db_manager.'+module,fromlist=[module]); path=Path(imported.__file__)
        files[str(path)]=file_hash(path)
    preview=dict(format=FORMAT,rule_version=RULE_VERSION,target_fingerprint=settings.fingerprint,
        source_plan=str(source),source_files=files,targets=targets,months=wanted,chunks=chunks,heads=heads,
        context=context,identity_routes=routes,value_changes=value_changes,semantic_changes=reason_changes,
        resolved_by_code=plan['expected_resolved'],destructive=False,created_at=now())
    preview['token']=digest(preview);atomic_json(output/'preview.json',preview)
    return {k:preview[k] for k in ('token','months','resolved_by_code','context')}


def checked_preview(settings, output, token):
    preview=load(output/'preview.json')
    if (preview['format']!=FORMAT or preview['token']!=token
            or digest({k:v for k,v in preview.items() if k!='token'})!=token
            or preview['target_fingerprint']!=settings.fingerprint or preview['rule_version']!=RULE_VERSION):
        raise ValueError('预览令牌、目标或规则不匹配')
    for path,value in preview['source_files'].items():
        if file_hash(path)!=value:raise ValueError('已冻结输入或业务合同变化: '+path)
    for chunk in preview['chunks']:
        if file_hash(output/chunk['file'])!=chunk['sha256']:raise ValueError('冻结修订意图已变化')
    return preview


def observation_business(value):
    """Compare observations without target-owned immutable row envelopes."""
    fields=('security_code','event_type','valid_from','valid_to','raw_timing',
            'confirmation_basis','event_payload','downloaded_at','source_record_hash')
    return {**value, 'events':sorted([{k:e.get(k) for k in fields} for e in value['events']],key=digest)}


def execute(settings, output, token):
    from betalens_db_manager.manager import DatabaseManagerService
    from betalens_db_manager.reference_storage import ReferenceStore
    preview=checked_preview(settings,output,token);service=DatabaseManagerService(settings);wf=TradeStatusWorkflow(service)
    path=output/'execution.json';receipt=load(path) if path.exists() else dict(preview_token=token,completed_months=[])
    if receipt['preview_token']!=token:raise ValueError('执行目录绑定了其他令牌')
    if not receipt.get('task_id'):
        for target in preview['targets']:
            actual={}
            for month in preview['months']:
                actual.update(ReferenceStore(service,target).heads([scope_id(m,month) for m in ('trade_status','trading_events')]))
            if actual!=preview['heads'][target]:raise ValueError('预览后的版本头变化')
        item=wf.plan(dict(tables=['trade_status_daily'],codes=sorted(preview['resolved_by_code']),
            start_date=preview['months'][0]+'-01',end_date='2025-12-31',targets=preview['targets']))
        service.state.replace_plan(item['id'],{**item['plan'],'normalized_evidence_import':dict(
            preview_token=token,preview_file=str(output/'preview.json'),source_files=preview['source_files'])})
        receipt.update(task_id=item['id'],started_at=now());atomic_json(path,receipt)
    task=receipt['task_id']; service.state.ensure_execution(task);service.state.update_job(task,status='running',error=None,cancel=0)
    if receipt.get('error'):
        receipt.setdefault('retry_errors',[]).append(receipt.pop('error'))
    receipt['status']='running';atomic_json(path,receipt)
    try:
        for month in preview['months']:
            observations=None;entries={}
            for meta in preview['chunks']:
                if meta['month']!=month:continue
                chunk=load(output/meta['file']);entries[meta['target']]=chunk['entry']
                if observations is not None and digest(observation_business(observations))!=digest(observation_business(chunk['observations'])):
                    raise ValueError('目标库归一化输入不一致')
                observations=chunk['observations']
            packet=dict(observation_hash=digest(observations),targets=entries)
            frozen=service.settings.state_dir/'trade-status-cache'/task/(month+'.json')
            if frozen.exists() and digest(load(frozen))!=digest(packet):raise ValueError('任务月份意图已经绑定其他内容')
            atomic_json(frozen,packet)
            wf.publish_month(task,month,observations)
            if month not in receipt['completed_months']:receipt['completed_months'].append(month)
            atomic_json(path,receipt);print('published_projected',month,flush=True)
        service.state.update_job(task,status='completed',error=None)
        receipt.update(status='completed',finished_at=now())
        service.state.ledger_put('reference_task_result',task,dict(task_id=task,status='completed',
            months=receipt['completed_months'],preview_token=token,finished_at=now()))
    except BaseException as exc:
        status='interrupted' if isinstance(exc,(KeyboardInterrupt,InterruptedError,SystemExit)) else 'failed'
        receipt.update(status=status,error=service.safe_error(exc));service.state.update_job(task,status=status,error=service.safe_error(exc))
        atomic_json(path,receipt);raise
    atomic_json(path,receipt);return receipt


def verify(settings, output, *, wait_for_execution=False):
    from db_manager.verify_trade_status_history import check_month
    service=read_service(settings);wf=TradeStatusWorkflow(service);preview=load(output/'preview.json')
    records=[];hashes=defaultdict(set)
    neighbors=sorted({month_bounds(m)[1][:7] for m in preview['months']} - set(preview['months']))
    wanted=sorted(set(preview['months'])|set(neighbors))
    for month in wanted:
        if wait_for_execution and month in preview['months']:
            import time
            while True:
                receipt=load(output/'execution.json')
                if month in receipt['completed_months']:break
                if receipt.get('status') in {'failed','interrupted'}:
                    import sqlite3
                    with sqlite3.connect('file:'+str(settings.state_dir/'tasks.sqlite3')+'?mode=ro',uri=True) as conn:
                        status=conn.execute('SELECT status FROM jobs WHERE id=?',(receipt['task_id'],)).fetchone()
                    if not status or status[0] not in {'running','completed'}:
                        raise ValueError('发布任务中断，验收等待停止: '+month)
                time.sleep(2)
        for target in preview['targets']:
            lo,hi=month_bounds(month)
            row,_=check_month(service,target,month,lo,hi,wf.prior_seed(target,month))
            if month in preview['months']:
                meta=next(c for c in preview['chunks'] if c['target']==target and c['month']==month)
                entry=load(output/meta['file'])['entry']
                expected={scope_id(module,month):rid for module,rid in entry['revision_ids'].items()}
                if row['heads']!=expected:raise ValueError('验收版本头不是已冻结并发布的修订')
            row['boundary_neighbor']=month in neighbors
            hashes[month].add(row['business_hash']);records.append(row)
            atomic_json(output/'monthly-verification.json',records)
            print('verified',target,month,row['daily_rows'],flush=True)
    result=dict(verified=all(len(h)==1 for h in hashes.values()),checks=len(records),
        months=len(hashes),repaired_months=len(preview['months']),unchanged_boundary_months=neighbors,
        cross_target_differences=[m for m,h in hashes.items() if len(h)>1],finished_at=now())
    atomic_json(output/'verification.json',result);return result


def inventory(settings, output):
    """Independent whole-table counts and exact changed-cell readback."""
    from betalens_db_manager.reference_storage import ReferenceStore
    from psycopg2 import sql
    import shutil
    service=read_service(settings);preview=load(output/'preview.json');targets={}
    expected={'1':16506534,'0':584879,'-1':15840101,'None':0}
    for target in preview['targets']:
        store=ReferenceStore(service,target);changed=preview['value_changes'][target]
        if target=='postgres':
            with service.pg.connect(readonly=True) as conn,conn.cursor() as cur:
                cur.execute(sql.SQL('SELECT is_tradable,count(*) FROM {} GROUP BY is_tradable').format(
                    store._relation('trade_status_daily')))
                counts={str(k):int(n) for k,n in cur.fetchall()}
                cur.execute(sql.SQL("SELECT security_code,to_char(trade_date,'YYYY-MM-DD'),is_tradable,status_code "
                    'FROM {} WHERE security_code=ANY(%s)').format(store._relation('trade_status_daily')),
                    (list(preview['resolved_by_code']),))
                actual={(c,d):(v,r) for c,d,v,r in cur.fetchall()}
        else:
            db=service.ch
            counts={str(r['is_tradable']):int(r['n']) for r in db._json_rows(db.execute(
                'SELECT is_tradable,count() AS n FROM '+db.table('trade_status_daily')+
                ' FINAL GROUP BY is_tradable FORMAT JSONEachRow'))}
            selected=','.join(db._literal(c) for c in preview['resolved_by_code'])
            values=db._json_rows(db.execute('SELECT security_code,toString(trade_date) AS day,is_tradable,status_code FROM '+
                db.table('trade_status_daily')+' FINAL WHERE security_code IN ('+selected+') FORMAT JSONEachRow'))
            actual={(r['security_code'],r['day']):(r['is_tradable'],r['status_code']) for r in values}
        counts.setdefault('None',0)
        failures=[r for r in changed if actual.get((r['code'],r['day'])) != tuple(r['after'][:2])]
        targets[target]=dict(status_counts=counts,daily_rows=sum(counts.values()),
            expected_status_counts=expected,exact_changed_cells=len(changed),
            exact_cell_failures=failures,verified=counts==expected and not failures)
    result=dict(targets=targets,verified=all(r['verified'] for r in targets.values()),
        free_disk_gib=round(shutil.disk_usage(output).free/1024**3,2),finished_at=now(),database_mutations=0)
    receipt_path=output/'execution.json';receipt=load(receipt_path)
    if (receipt.get('status')=='completed' and set(receipt['completed_months'])==set(preview['months'])
            and result['verified'] and receipt.get('error')):
        receipt.setdefault('retry_errors',[]).append(receipt.pop('error'))
        receipt['independent_inventory_verified_at']=result['finished_at']
        atomic_json(receipt_path,receipt)
    atomic_json(output/'inventory.json',result);return result


def main():
    parser=ArgumentParser(description=__doc__);parser.add_argument('--env',required=True)
    parser.add_argument('--source-plan',type=Path);parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--targets',nargs='+',choices=['postgres','clickhouse'],default=['postgres','clickhouse'])
    parser.add_argument('--execute',action='store_true');parser.add_argument('--preview-hash')
    parser.add_argument('--verify',action='store_true');parser.add_argument('--rollback',action='store_true')
    parser.add_argument('--inventory',action='store_true')
    parser.add_argument('--wait-for-execution',action='store_true')
    args=parser.parse_args();settings=Settings.from_env(args.env)
    if args.execute:result=execute(settings,args.output,args.preview_hash)
    elif args.verify:result=verify(settings,args.output,wait_for_execution=args.wait_for_execution)
    elif args.inventory:result=inventory(settings,args.output)
    elif args.rollback:
        from betalens_db_manager.manager import DatabaseManagerService
        receipt=load(args.output/'execution.json')
        result=TradeStatusWorkflow(DatabaseManagerService(settings)).rollback(receipt['task_id'],args.targets)
        atomic_json(args.output/'rollback.json',result)
    else:
        if not args.source_plan:parser.error('--source-plan is required for preview')
        result=prepare(settings,args.source_plan,args.output,args.targets)
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
