"""One-time, hash-bound import of audited suspension history since 2005.

Preview verifies immutable HTTP responses and independent security queries.
Execution calls the manager's governed workflow; no direct business-row writes.
Ordinary future updates do not call this tool or repeat this reconciliation.
"""
from argparse import ArgumentParser
from collections import Counter
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
import gzip
import json
from zoneinfo import ZoneInfo

from betalens_db_manager.util import atomic_json, digest, now, parse_date
from betalens_db_manager.trade_status_rules import MIN_DATE, RULE_VERSION, event_row, scope_id, month_bounds
from betalens_db_manager.trade_status_workflow import TradeStatusWorkflow, months

FIELDS = ['ts_code', 'trade_date', 'suspend_timing', 'suspend_type']
CAP = 5000


def projection_index(settings):
    from psycopg2 import sql
    return sql.SQL('CREATE INDEX IF NOT EXISTS trade_status_daily_trade_date_idx ON {} (trade_date)').format(
        sql.Identifier(settings.pg_schema,'trade_status_daily'))


def load(path):
    return json.loads(Path(path).read_text())


def file_hash(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def key(row):
    return (row['ts_code'], str(row['trade_date']).replace('-', ''),
            row['suspend_type'], str(row.get('suspend_timing') or '').strip())


def verify_partition(root, path):
    """Reconstruct the partition from hash-checked pages, including splits."""
    part = load(path)
    if not part.get('complete') or not part.get('chain'):
        raise ValueError('不完整的停复牌分区: ' + str(path))
    first, last = parse_date(part['first']).isoformat(), parse_date(part['last']).isoformat()
    if first != part['first'] or last != part['last'] or first > last:
        raise ValueError('停复牌分区日期边界无效')
    pages = {}
    for receipt in part['chain']:
        if receipt['endpoint'] != 'suspend_d' or receipt['fields'] != FIELDS:
            raise ValueError('归档接口或字段合同不一致')
        params = receipt['parameters']
        if (not first.replace('-', '') <= params['start_date'] <= params['end_date'] <= last.replace('-', '')
                or not isinstance(params.get('offset'), int) or params['offset'] < 0):
            raise ValueError('分页请求超出分区边界')
        identity = sha256(json.dumps(dict(endpoint='suspend_d', fields=FIELDS, params=params),
            sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        if receipt['request_id'] != identity:
            raise ValueError('归档请求身份不匹配')
        raw = gzip.decompress((root / 'responses' / (identity + '.json.gz')).read_bytes())
        if sha256(raw).hexdigest() != receipt['sha256']:
            raise ValueError('原始响应哈希不匹配')
        response = json.loads(raw)
        if response.get('code') != 0 or response.get('data', {}).get('fields') != FIELDS:
            raise ValueError('原始响应失败或字段变化')
        values = response['data']['items']
        if any(len(v) != len(FIELDS) for v in values):
            raise ValueError('原始响应行宽错误')
        rows = [dict(zip(FIELDS, v)) for v in values]
        if len(rows) != receipt['rows']:
            raise ValueError('响应行数与收据不一致')
        if len(rows) > CAP:
            raise ValueError('响应行数超过分页上限')
        for row in rows:
            code, day, kind, _ = key(row)
            if not code or kind not in {'S', 'R'} or not params['start_date'] <= day <= params['end_date']:
                raise ValueError('响应事件超出日期范围或类型无效')
            if params.get('ts_code') and code != params['ts_code']:
                raise ValueError('源响应未遵守股票筛选')
        ident = (params['start_date'], params['end_date'], int(params.get('offset', 0)))
        if params.get('limit') != CAP or params.get('ts_code') != part['parameters'].get('ts_code'):
            raise ValueError('分页或证券参数不一致')
        if ident in pages and pages[ident] != rows:
            raise ValueError('重复请求的响应不一致')
        pages[ident] = rows

    def replay(first, last):
        try:
            rows = list(pages[first, last, 0])
            split = len(rows) >= CAP
            seen = {key(r) for r in rows}
            if len(seen) != len(rows):
                raise ValueError('源响应业务事件重复')
            offset = len(rows)
            while rows and not split:
                page = pages[first, last, offset]
                if not page:
                    break
                identities = {key(r) for r in page}
                if identities & seen:
                    split = True
                    break
                if len(identities) != len(page):
                    raise ValueError('源分页业务事件重复')
                rows.extend(page); seen |= identities; offset += len(page)
            if split:
                a, b = parse_date(first), parse_date(last)
                if a >= b:
                    raise ValueError('单日源响应饱和或偏移无效')
                mid = a + (b-a)//2
                return replay(a.strftime('%Y%m%d'), mid.strftime('%Y%m%d')) + replay(
                    (mid+timedelta(days=1)).strftime('%Y%m%d'), b.strftime('%Y%m%d'))
            return rows
        except KeyError:
            raise ValueError('归档缺少完整分页或日期拆分链') from None

    rows = replay(part['first'].replace('-', ''), part['last'].replace('-', ''))
    if Counter(map(key, rows)) != Counter(map(key, part['rows'])):
        raise ValueError('分区记录与原始分页响应不一致')
    return part


def freeze_archive(root, *, start=MIN_DATE, end=None):
    root = Path(root)
    plan = load(root / 'plan.json')
    start = max(MIN_DATE, parse_date(start).isoformat())
    end = parse_date(end or plan['end']).isoformat()
    if not plan['start'] <= start <= end <= plan['end']:
        raise ValueError('治理日期不在冻结审计范围')
    packets = {}; all_rows = []; files = {'plan.json': file_hash(root / 'plan.json')}
    for month in months(start, end):
        path = root / 'partitions' / ('market-' + month + '.json')
        part = verify_partition(root, path)
        first, last = max(start, month + '-01'), min(end, part['last'])
        required_last = min(end, (parse_date(month_bounds(month)[1])-timedelta(days=1)).isoformat())
        if (part['group'] != 'market' or part['parameters'] or part['first'] > first or part['last'] < required_last
                or part['first'] < month+'-01' or part['last'] >= month_bounds(month)[1]):
            raise ValueError('全市场月份覆盖不完整: '+month)
        rows = [r for r in part['rows'] if first.replace('-', '') <= key(r)[1] <= last.replace('-', '')]
        all_rows.extend(rows)
        content = dict(month=month, rows=rows, downloaded_at=max(r['fetched_at'] for r in part['chain']),
            archive_sha=sorted({r['sha256'] for r in part['chain']}), partition_sha256=file_hash(path))
        packets[month] = {**content, 'sha256': digest(content)}
        files[str(path.relative_to(root))] = file_hash(path)
    by_code = {}
    for row in all_rows:
        by_code.setdefault(row['ts_code'], set()).add(key(row))
    for code in plan['targeted_security_codes']:
        path = root / 'partitions' / ('security-' + code + '.json')
        part = verify_partition(root, path)
        if part['group'] != 'security' or part['parameters'].get('ts_code') != code or part['first'] > start or part['last'] < end:
            raise ValueError('独立证券查询覆盖不完整: '+code)
        actual = {key(r) for r in part['rows'] if start.replace('-', '') <= key(r)[1] <= end.replace('-', '')}
        if actual != by_code.get(code, set()):
            raise ValueError('全市场和独立证券查询不一致: '+code)
        files[str(path.relative_to(root))] = file_hash(path)
    content = dict(start_date=start, end_date=end, months=packets, source_files=files,
        independent_securities=len(plan['targeted_security_codes']))
    return {**content, 'sha256': digest(content)}


def accepted_events(paths, baseline=()):
    """Merge already accepted business events without reopening document review."""
    records = list(baseline)
    for path in paths:
        value = load(path)
        if isinstance(value, dict) and 'candidates' in value:
            for candidate in value['candidates']:
                records.extend({**e, 'code': candidate['stock']} for e in candidate['proposed_events'])
        else:
            records.extend(value if isinstance(value, list) else value['events'])
    merged_raw = {}
    for raw in records:
        code = raw.get('code') or raw.get('security_code')
        kind = raw['event_type']
        if kind == 'delisting_period_trading_started':
            kind = 'listing_resumed'
        first = raw.get('valid_from') or raw.get('effective_from')
        if not code or not first:
            raise ValueError('已确认事件缺少证券或生效日期')
        if first < MIN_DATE:
            continue
        ident = (code, kind, first)
        merged_raw[ident] = {**merged_raw.get(ident, {}), **raw, 'event_type':kind, 'valid_from':first}
    grouped = {}
    for (code, _, _), item in merged_raw.items():
        grouped.setdefault(code, []).append(item)
    result = {}
    for code, rows in grouped.items():
        rows.sort(key=lambda r: r['valid_from'])
        for row in rows:
            last = row.get('valid_to')
            if last is None and row['event_type'] in {'listing_paused','suspension'}:
                last = next((r['valid_from'] for r in rows if r['valid_from'] > row['valid_from'] and
                    r['event_type'] == 'listing_resumed'), None)
            event = event_row(code, row['event_type'], row['valid_from'], last,
                basis='accepted_baseline', payload={**row, 'code':code, 'effective_from':row['valid_from']})
            result[digest(event)] = event
    return sorted(result.values(), key=lambda r:(r['security_code'],r['valid_from'],r['event_type']))


def collect_baseline_events(service, targets):
    """Carry all accepted events from currently published suspension scopes."""
    from betalens_db_manager.reference_storage import ReferenceStore
    from psycopg2 import sql
    records = {}; proofs = []
    for target in targets:
        store = ReferenceStore(service, target)
        if target == 'postgres':
            with store.db.connect(readonly=True) as conn, conn.cursor() as cur:
                cur.execute(sql.SQL("SELECT scope_id FROM {} WHERE module='suspension' AND "
                    "(payload LIKE '%%listing_pause_events%%' OR payload LIKE '%%listing_restart_events%%') "
                    "GROUP BY scope_id ORDER BY min(revision_id),scope_id")
                    .format(store._relation('reference_scope')))
                ids = [r[0] for r in cur.fetchall()]
        else:
            ids = [r['scope_id'] for r in store.db._json_rows(store.db.execute(
                'SELECT scope_id FROM '+store.db.table('reference_scope')+
                " FINAL WHERE module='suspension' AND (position(payload,'listing_pause_events')>0 "
                "OR position(payload,'listing_restart_events')>0) "
                "GROUP BY scope_id ORDER BY min(revision_id),scope_id FORMAT JSONEachRow"))]
        # Keep scopes of the same revision together. snapshot still verifies
        # each complete immutable revision, including competing publications.
        # Random scope order otherwise rechecks the same large revision in
        # almost every batch. Bound the selected scopes and report progress.
        for offset in range(0, len(ids), 32):
            snapshot = store.snapshot(scope_ids=ids[offset:offset+32])
            for scoped in snapshot['scopes']:
                evidence = scoped.get('evidence', {})
                for name in ('listing_pause_events','listing_restart_events'):
                    for event in evidence.get(name, []): records[digest(event)] = event
                for row in snapshot['rows']:
                    if row['scope_id'] != scoped['scope_id']: continue
                    raw = json.loads(row.get('raw_record') or '{}')
                    event = raw.get('listing_pause_event')
                    if event: records[digest(event)] = event
                proofs.append(dict(target=target, scope_id=scoped['scope_id'],
                    revision_id=scoped['revision_id'], content_hash=scoped['content_hash']))
            print(json.dumps(dict(stage='accepted_baseline',target=target,
                checked_scopes=min(offset+32,len(ids)),candidate_scopes=len(ids),
                accepted_events=len(records)),ensure_ascii=False),flush=True)
    return list(records.values()), proofs


def read_service(settings):
    from betalens_db_manager.storage import Postgres
    from betalens_db_manager.clickhouse import ClickHouse
    return SimpleNamespace(settings=settings, pg=Postgres(settings), ch=ClickHouse(settings))


def current_heads(service, frozen, targets):
    from betalens_db_manager.reference_storage import ReferenceStore
    result = {}
    for target in targets:
        store = ReferenceStore(service,target); heads = {}
        # Scope payloads contain the complete monthly evidence. Never load all
        # historical manifests together merely to check a preview's heads.
        for month in frozen['months']:
            ids = [scope_id(module,month) for module in ('trading_events','trade_status')]
            heads.update(store.heads(ids))
        result[target] = heads
    return result


def prepare(settings, audit, events, targets, output, *, end=None, offline=False, through=None):
    if (not isinstance(targets,list) or not targets or len(set(targets))!=len(targets)
            or set(targets)-{'postgres','clickhouse'}):
        raise ValueError('历史导入必须明确选择不重复的目标库')
    frozen = freeze_archive(audit, end=end)
    through=parse_date(through or frozen['end_date']).isoformat()
    yesterday=datetime.now(ZoneInfo('Asia/Shanghai')).date()-timedelta(days=1)
    if not frozen['end_date']<=through<=yesterday.isoformat():
        raise ValueError('后续补全截止日必须在归档末日与最近完整自然日之间')
    service = None if offline else read_service(settings)
    baseline, proofs = ([], []) if offline else collect_baseline_events(service, targets)
    accepted = accepted_events(events, baseline)
    from betalens_db_manager.reference_contracts import SCHEMA_CONTRACT_HASH
    result = dict(format='trade-status-history-import-v1', rule_version=RULE_VERSION,
        audit=str(Path(audit).resolve()), start_date=frozen['start_date'], end_date=frozen['end_date'],
        through_date=through,
        frozen_sha256=frozen['sha256'], accepted_events=accepted,
        accepted_sources={str(Path(p).resolve()):file_hash(p) for p in events},
        targets=targets, target_fingerprint=settings.fingerprint, offline=offline,
        heads=None if offline else current_heads(service, frozen, targets),
        baseline_proofs=proofs, schema_contract_hash=SCHEMA_CONTRACT_HASH,
        months=len(frozen['months']), source_rows=sum(len(p['rows']) for p in frozen['months'].values()),
        independent_securities=frozen['independent_securities'], destructive=False)
    result['projection_index']={'target':'postgres','table':'trade_status_daily',
        'name':'trade_status_daily_trade_date_idx','columns':['trade_date']} if 'postgres' in targets else None
    result['token'] = digest(result)
    output = Path(output); output.mkdir(parents=True, exist_ok=True)
    atomic_json(output / 'preview.json', result)
    return result


def execute(settings, preview_path, token, output, *, install_schema=False):
    from betalens_db_manager.manager import DatabaseManagerService
    from betalens_db_manager.reference_storage import ReferenceStore
    from betalens_db_manager.pipeline import Pipeline
    preview = load(preview_path)
    if preview.get('offline') or preview.get('token') != token or digest({k:v for k,v in preview.items() if k!='token'}) != token:
        raise ValueError('请使用在线预览的精确令牌')
    if settings.fingerprint != preview['target_fingerprint'] or preview['rule_version'] != RULE_VERSION:
        raise ValueError('预览目标或治理规则已变化')
    from betalens_db_manager.reference_contracts import SCHEMA_CONTRACT_HASH
    if preview.get('schema_contract_hash') != SCHEMA_CONTRACT_HASH:
        raise ValueError('预览结构合同已变化')
    for path, expected in preview['accepted_sources'].items():
        if file_hash(path) != expected:
            raise ValueError('已确认事件输入已变化')
    frozen = freeze_archive(preview['audit'], end=preview['end_date'])
    if frozen['sha256'] != preview['frozen_sha256']:
        raise ValueError('冻结审计输入已变化')
    output = Path(output); receipt_path = output / 'execution.json'
    receipt = load(receipt_path) if receipt_path.exists() else {'preview_token':token, 'started_at':now()}
    if receipt['preview_token'] != token:
        raise ValueError('执行目录已经绑定其他预览')
    service = DatabaseManagerService(settings); workflow = TradeStatusWorkflow(service)
    if not receipt.get('task_id'):
        if current_heads(service, frozen, preview['targets']) != preview['heads']:
            raise ValueError('预览后的目标版本头已变化')
        if install_schema:
            receipt['schema'] = [ReferenceStore(service,t).install() for t in preview['targets']]
        else:
            for target in preview['targets']:
                ReferenceStore(service,target)._assert_structure()
        if preview.get('projection_index'):
            with service.pg.connect() as conn,conn.cursor() as cur:
                cur.execute(projection_index(settings))
            receipt['projection_index']=preview['projection_index']
        item = workflow.plan(dict(tables=['trade_status_daily'], asset_types=['stock'],
            start_date=frozen['start_date'], end_date=frozen['end_date'], targets=preview['targets']))
        receipt['task_id'] = item['id']; atomic_json(receipt_path,receipt)
    task = receipt['task_id']
    try:
        item = service.state.job(task,metadata_only=True)
        # A process may have stopped after task creation or either attachment.
        if item['status'] == 'planned':
            workflow.attach_confirmed_events(task,preview['accepted_events'])
            workflow.attach_frozen_suspensions(task,frozen)
        elif not all(item['plan'].get(k) for k in ('confirmed_events','frozen_suspensions')):
            raise ValueError('执行任务缺少冻结输入绑定')
        if item['status'] != 'completed':
            Pipeline(service).run(task)
        through=preview.get('through_date',frozen['end_date'])
        if through>frozen['end_date']:
            if not receipt.get('followup_task_id'):
                followup=workflow.plan(dict(tables=['trade_status_daily'],asset_types=['stock'],
                    start_date=(parse_date(frozen['end_date'])+timedelta(days=1)).isoformat(),
                    end_date=through,targets=preview['targets'],parent_task_id=task))
                receipt['followup_task_id']=followup['id'];atomic_json(receipt_path,receipt)
            followup=service.state.job(receipt['followup_task_id'],metadata_only=True)
            if followup['status']!='completed':Pipeline(service).run(followup['id'])
        from db_manager.verify_trade_status_history import verify
        coverage=verify(settings,frozen['start_date'],through,preview['targets'],output/'coverage')
        receipt['coverage']=coverage
        if not coverage['verified']:
            raise ValueError('历史导入逐月覆盖或目标投影验收失败，请查看 coverage/verification.json')
        receipt.update(status='completed', results=service.state.ledger_get('reference_task_result',task), finished_at=now())
        receipt.pop('error',None)
    except BaseException as exc:
        receipt.update(status='interrupted' if isinstance(exc,(KeyboardInterrupt,SystemExit)) else 'failed',
            error=service.safe_error(exc), finished_at=now())
        atomic_json(receipt_path,receipt)
        raise
    atomic_json(receipt_path,receipt)
    return receipt


def main():
    from betalens_db_manager.config import Settings
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('--env',required=True)
    parser.add_argument('--audit-dir',type=Path)
    parser.add_argument('--accepted-events',type=Path,nargs='*',default=[])
    parser.add_argument('--targets',nargs='+',choices=['postgres','clickhouse'],default=['postgres','clickhouse'])
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--end')
    parser.add_argument('--through',help='归档末日后按普通治理更新补齐至该完整自然日')
    parser.add_argument('--offline',action='store_true')
    parser.add_argument('--execute',action='store_true')
    parser.add_argument('--preview-hash')
    parser.add_argument('--install-schema',action='store_true')
    parser.add_argument('--rollback',action='store_true')
    args = parser.parse_args(); settings = Settings.from_env(args.env)
    if args.rollback:
        from betalens_db_manager.manager import DatabaseManagerService
        receipt = load(args.output/'execution.json')
        workflow=TradeStatusWorkflow(DatabaseManagerService(settings));followup=None
        if receipt.get('followup_task_id'):
            followup=workflow.rollback(receipt['followup_task_id'],args.targets)
            atomic_json(args.output/'rollback-followup.json',followup)
            if any(r['status']!='revoked' for r in followup['results']):
                raise ValueError('后续补全尚未完整回退，不能回退其前序历史导入')
        result = workflow.rollback(receipt['task_id'],args.targets)
        if followup:result['followup']=followup
        atomic_json(args.output/'rollback.json',result)
    elif args.execute:
        result = execute(settings,args.output/'preview.json',args.preview_hash,args.output,install_schema=args.install_schema)
    else:
        if not args.audit_dir:parser.error('--audit-dir is required for preview')
        result = prepare(settings,args.audit_dir,args.accepted_events,args.targets,args.output,
            end=args.end,through=args.through,offline=args.offline)
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__ == '__main__':
    main()
