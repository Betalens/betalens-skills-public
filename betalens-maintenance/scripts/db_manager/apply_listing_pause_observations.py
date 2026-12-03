"""Preview then append/publish official listing-pause observations; no DDL.

Requires an audited candidate plan with local PDF files and documented start /
restart events. Existing trusted market packets and raw source rows are copied,
not rewritten. A preview hash binds execution to exact documents and base heads.
"""
from argparse import ArgumentParser
from collections import Counter, defaultdict
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
import json
import uuid

from betalens_db_manager.config import Settings
from betalens_db_manager.storage import Postgres
from betalens_db_manager.clickhouse import ClickHouse
from betalens_db_manager.reference_storage import ReferenceStore
from betalens_db_manager.suspension_market import day_id
from betalens_ops.listing_pause_observations import augment_scopes, checked_events, POLICY
from betalens_db_manager.util import atomic_json, digest


def documents(plan, source):
    result = []
    root = (source.parent / 'announcements').resolve()
    for candidate in plan['candidates']:
        checked_events(candidate)
        for event in candidate['proposed_events']:
            path = (root / event['local_pdf']).resolve()
            if path.parent != root or sha256(path.read_bytes()).hexdigest() != event['document_sha256']:
                raise ValueError('官方公告原文路径或哈希不匹配')
            result.append({k: event[k] for k in ('event_type', 'effective_from', 'announcement_date',
                'research_available_from', 'document_sha256', 'source_url', 'local_pdf')})
    return result


def prepare(service, source, output, targets):
    plan = json.loads(source.read_text())
    docs = documents(plan, source)
    output.mkdir(parents=True, exist_ok=True)
    first = min(c['proposed_events'][0]['effective_from'] for c in plan['candidates'])
    last = max(c['proposed_events'][1]['effective_from'] for c in plan['candidates'])
    with service.pg.connect(readonly=True) as db, db.cursor() as cursor:
        cursor.execute("SELECT DISTINCT payload::jsonb->'selector'->>'trade_date' AS day "
                       "FROM betalens.reference_scope WHERE module='suspension' "
                       "AND payload::jsonb->'selector'->>'market'='CN_A' "
                       "AND payload::jsonb->'selector'->>'trade_date' BETWEEN %s AND %s ORDER BY day", (first, last))
        days = [row[0] for row in cursor if any(c['proposed_events'][0]['effective_from'] <= row[0]
                   <= c['proposed_events'][1]['effective_from'] for c in plan['candidates'])]
    months = defaultdict(list)
    for day in days:
        months[day[:7]].append(day)
    if not months:
        raise ValueError('没有可信市场日输入范围')
    task = 'listing_pause_' + uuid.uuid4().hex
    downloaded = datetime.now(timezone.utc).isoformat()
    chunks, counts = [], {}
    for target in targets:
        store = ReferenceStore(service, target)
        total = Counter()
        for month, wanted in sorted(months.items()):
            ids = [day_id(day) for day in wanted]
            snapshot = store.snapshot(scope_ids=ids)
            if snapshot['invalid_revision_ids'] or set(snapshot['heads']) != set(ids) or any(not snapshot['heads'][i] for i in ids):
                raise ValueError(target + ': 市场日输入缺失或版本核验失败 ' + month)
            row_map = defaultdict(list)
            for row in snapshot['rows']:
                row_map[(row['revision_id'], row['scope_id'])].append(row)
            heads = {r['revision_id']: r for r in snapshot['revisions']}
            scopes, pool = [], {}
            for scope in snapshot['scopes']:
                if not scope['complete']:
                    raise ValueError('原始市场日范围不完整')
                scopes.append({**scope, 'rows': row_map[(scope['revision_id'], scope['scope_id'])]})
                for key, value in heads[scope['revision_id']]['market_evidence'].items():
                    if digest(value) != key or (key in pool and pool[key] != value):
                        raise ValueError('市场共享证据哈希冲突')
                    pool[key] = value
            augmented, added = augment_scopes(scopes, plan['candidates'], downloaded)
            needed = {s['evidence']['universe_ref'] for s in augmented} | {
                ref for s in augmented for ref in s['evidence']['calendar_refs'].values()}
            base = [{'revision_id': r['revision_id'], 'manifest_hash': r['manifest_hash']}
                    for r in snapshot['revisions']]
            revision = dict(revision_id=uuid.uuid4().hex, import_task_id=task, attempt_id=task,
                task_id=task, module='suspension', target=target, format='suspension-market-day-v3',
                mapping_version=POLICY, source_name='archived_tushare_and_official_cninfo',
                source_id='official_listing_pause_overlay', downloaded_at=downloaded,
                request=dict(modules=['suspension'], security_codes=[], start_date=min(wanted),
                             end_date=max(wanted), targets=targets, correction_policy=POLICY),
                market_evidence={key: pool[key] for key in needed},
                official_announcement_documents=docs, base_published_revisions=base,
                source_plan_sha256=sha256(source.read_bytes()).hexdigest())
            chunk = dict(revision=revision, scopes=augmented, expected_heads=snapshot['heads'],
                         added_observations=added)
            name = target + '_' + month + '.json'
            path = output / name
            atomic_json(path, chunk)
            total.update(a['code'] for a in added)
            chunks.append(dict(file=name,sha256=sha256(path.read_bytes()).hexdigest(),target=target,
                               month=month,scopes=len(augmented),added_rows=len(added),revision_id=revision['revision_id']))
            print('preview', target, month, 'market_days', len(augmented), 'added', len(added), flush=True)
        counts[target] = dict(total)
    preview = dict(task_id=task, policy=POLICY, source_plan=str(source),
                   source_plan_sha256=sha256(source.read_bytes()).hexdigest(), source_documents=docs,
                   chunks=chunks, added_by_stock=counts, targets=targets,
                   preserves_raw_versions=True, ddl=[], overwrite_existing_rows=False)
    preview['token'] = digest(preview)
    atomic_json(output / 'preview.json', preview)
    print('PREVIEW', json.dumps({k:preview[k] for k in ('task_id','token','added_by_stock')},ensure_ascii=False), flush=True)


def execute(service, source, output, token):
    preview = json.loads((output / 'preview.json').read_text())
    if token != preview['token'] or digest({k:v for k,v in preview.items() if k != 'token'}) != token:
        raise ValueError('审计令牌不匹配')
    if sha256(source.read_bytes()).hexdigest() != preview['source_plan_sha256']:
        raise ValueError('候选计划已变化')
    documents(json.loads(source.read_text()), source)
    staged, receipts = [], []
    for meta in preview['chunks']:
        path = output / meta['file']
        if sha256(path.read_bytes()).hexdigest() != meta['sha256']:
            raise ValueError('候选版本缓存已变化')
        chunk = json.loads(path.read_text())
        store = ReferenceStore(service, meta['target'])
        store.stage(chunk['revision'], chunk['scopes'])
        verified = store.verify(chunk['revision']['revision_id'])
        if not verified['verified']:
            raise ValueError('目标库读回核验失败')
        staged.append((meta, chunk, store, verified))
        print('staged_verified', meta['target'], meta['month'], verified['row_count'], flush=True)
    # No target/month is published before all chunks have been read back.
    for meta, chunk, store, verified in staged:
        event = store.publish(chunk['revision']['revision_id'], chunk['expected_heads'])
        receipts.append(dict(target=meta['target'],month=meta['month'],revision_id=meta['revision_id'],
                             verification=verified,publication=event,added_rows=meta['added_rows']))
        atomic_json(output / 'publication_receipts.json', dict(task_id=preview['task_id'],results=receipts))
        print('published', meta['target'], meta['month'], flush=True)
    print('COMPLETED', len(receipts), 'verified published month/target revisions', flush=True)


if __name__ == '__main__':
    parser = ArgumentParser(__doc__)
    parser.add_argument('--source-plan',type=Path,required=True)
    parser.add_argument('--audit-dir',type=Path,required=True)
    parser.add_argument('--env',type=Path,required=True)
    parser.add_argument('--targets',nargs='+',choices=['postgres','clickhouse'],default=['postgres','clickhouse'])
    parser.add_argument('--execute',action='store_true')
    parser.add_argument('--preview-hash')
    args = parser.parse_args()
    settings = Settings.from_env(args.env)
    service = SimpleNamespace(settings=settings,pg=Postgres(settings),ch=ClickHouse(settings))
    if args.execute:
        execute(service,args.source_plan,args.audit_dir,args.preview_hash)
    else:
        prepare(service,args.source_plan,args.audit_dir,args.targets)
