"""Preview, prepare and verify an explicitly authorized Wind Excel initial load.

Uses db-manager's normal schema and file pipeline; never writes business rows
directly. Inputs, preview tokens and receipts must stay outside Git repositories.
"""
from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

from betalens_db_manager import DatabaseManagerService, Settings
from betalens_db_manager import analyst_excel as excel
from betalens_db_manager import analyst_files as files
from betalens_db_manager.canonical import registry_context
from betalens_db_manager.comparison import typed
from betalens_db_manager.pipeline import Pipeline
from betalens_db_manager.pipeline_cache import file_sha, read_rows
from betalens_db_manager.private import private_path
from betalens_db_manager.util import atomic_json, digest, dumps, now


def write(path, value):
    path = private_path(path)
    atomic_json(path, value)
    path.chmod(0o600)
    return value


def preserve_snapshot(service, task, directory):
    """Keep the reviewed typed inputs through normal terminal-cache cleanup."""
    directory = private_path(directory)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    source = service.settings.state_dir/'pipeline'/task/'normalized.json'
    snapshot = json.loads(source.read_text())
    snapshot['source_snapshot_sha256'] = file_sha(source)
    for name, parts in snapshot['tables'].items():
        target_dir = directory/name
        target_dir.mkdir(exist_ok=True, mode=0o700)
        for index, part in enumerate(parts):
            destination = target_dir/f'{index}.parquet'
            if not destination.exists():
                shutil.copyfile(part['path'], destination)
                destination.chmod(0o600)
            if file_sha(destination) != part['sha256']:
                raise ValueError('核验快照哈希不符')
            part['path'] = str(destination)
    path = directory/'normalized.json'
    write(path, snapshot)
    return path


def readback(service, task, snapshot_path=None):
    from psycopg2 import sql
    from betalens_db_manager.storage import relation
    from betalens_db_manager.comparison import PROVENANCE
    from betalens_db_manager.publishing import existing
    item = service._job(task, True)
    snapshot_path = private_path(snapshot_path) if snapshot_path else service.settings.state_dir/'pipeline'/task/'normalized.json'
    snapshot = json.loads(snapshot_path.read_text())
    result = {'task_id': task, 'checked_at': now(), 'targets': {}}
    with registry_context(service.registry):
        for name, parts in snapshot['tables'].items():
            spec = service.registry.spec(name)
            business = [f['name'] for f in spec.fields if f['name'] not in PROVENANCE]
            def identity(row):return tuple(str(row[k]) for k in spec.keys)
            def content(row):return digest({k:row[k] for k in business})
            exports = [f['sha256'] for f in item['plan']['analyst_files']['files']]
            for target in item['plan']['request']['targets']:
                db = service.pg if target == 'postgres' else service.ch
                expected_rows = 0;part_digests = []
                for part in parts:
                    rows = read_rows(part,spec)
                    expected = {identity(row):content(row) for row in rows}
                    observed = existing(db,spec,rows)
                    actual = {identity(row):content(typed(spec,row)) for row in observed.values()}
                    if actual != expected:raise ValueError(target+': '+name+' 全量业务值读回不符')
                    expected_rows += len(expected);part_digests.append(digest(sorted(actual.items())))
                if target == 'postgres':
                    with service.pg.connect(readonly=True) as conn, conn.cursor() as cur:
                        cur.execute(sql.SQL('SELECT count(*) FROM {} WHERE export_id=ANY(%s)').format(relation(service.settings,name)), (exports,))
                        count = cur.fetchone()[0]
                else:
                    count = int(service.ch.execute(f'SELECT count() FROM {service.ch.table(name)} FINAL WHERE export_id IN ('+
                            ','.join(service.ch._literal(x) for x in exports)+')'))
                if count != expected_rows:raise ValueError(target+': '+name+' 总行数读回不符')
                result['targets'].setdefault(target,{})[name] = dict(rows=count, expected_rows=expected_rows,
                    business_values_match=True, key_content_digest=digest(part_digests))
    result['verified'] = True
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stage', choices=['preview','prepare','resume','commit','verify'])
    parser.add_argument('--env', required=True, type=Path)
    parser.add_argument('--input', action='append', default=[])
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--preview', type=Path)
    parser.add_argument('--token')
    parser.add_argument('--task')
    parser.add_argument('--snapshot', type=Path, help='全量读回核验使用的外部标准化快照')
    parser.add_argument('--reuse-preview', help='复用已完成全量扫描的账本凭证；后续仍核验源文件哈希')
    args = parser.parse_args()
    service = DatabaseManagerService(Settings.from_env(args.env))
    if args.stage == 'preview':
        excel.register(service)
        with registry_context(service.registry):
            plans = [service.schema.plan(name) for name in (excel.EXPORT,excel.RECORD)]
        for plan in plans:
            for target in plan['targets']:
                if target['blocked'] or target['requires_rebuild'] or target['removed']:
                    raise ValueError('首次导入仅接受可直接部署的结构计划')
        print('Scanning Excel files...', flush=True)
        report = service.state.ledger_get('analyst_preview',args.reuse_preview) if args.reuse_preview else files.preview(service, {'paths':args.input})
        if not report or report['token'] != digest({k:v for k,v in report.items() if k!='token'}):raise ValueError('无效扫描凭证')
        value = dict(target=service.settings.fingerprint, data=report, schema=plans)
        value['token'] = digest(value)
        write(args.output,value)
        print(dumps(dict(rows=report['rows'], sheets=report['sheet_count'], unique_codes=report['unique_codes'],
                         quality=report['quality'], token=value['token'])), flush=True)
        return
    if args.stage == 'prepare':
        value = json.loads(args.preview.read_text())
        if args.token != value['token'] or digest({k:v for k,v in value.items() if k!='token'}) != args.token:
            raise ValueError('首次导入预览 token 不符')
        if value['target'] != service.settings.fingerprint:raise ValueError('目标连接变化')
        active = [j for j in service.state.jobs(1000) if j['status'] in {'running','downloading','committing','rolling_back','publishing'}]
        if active:raise ValueError('存在运行任务，请等待后重试')
        with registry_context(service.registry):
            for plan in value['schema']:
                applied = service.schema.apply(plan['token'])
                if applied['status'] != 'completed':raise ValueError('建表未完成')
            task = files.create_task(service,value['data']['token'],defer=False)
        write(args.output,dict(task_id=task['id'],status='planned'))
        print('Task '+task['id']+' registered; archiving and normalizing...',flush=True)
        prepared = Pipeline(service).run(task['id'])
        write(args.output,prepared)
        print(dumps(dict(task_id=task['id'],status=prepared['status'],preview=prepared.get('preview'))),flush=True)
    elif args.stage == 'resume':
        prepared = Pipeline(service).run(args.task)
        write(args.output,prepared)
        print(dumps(dict(task_id=args.task,status=prepared['status'])),flush=True)
    elif args.stage == 'commit':
        snapshot_path = preserve_snapshot(service, args.task, args.output.parent/(args.task+'-verification'))
        print('Verification snapshot: '+str(snapshot_path), flush=True)
        result = Pipeline(service).commit(args.task)
        result['verification_snapshot'] = str(snapshot_path)
        write(args.output,result)
        print(dumps(dict(task_id=args.task,status=result['status'],error=result.get('error'))),flush=True)
        if result['status'] != 'completed':raise ValueError('双库提交未完成，请查看任务回执')
    else:
        result = readback(service,args.task,args.snapshot)
        write(args.output,result)
        print(dumps(result),flush=True)


if __name__ == '__main__':main()
