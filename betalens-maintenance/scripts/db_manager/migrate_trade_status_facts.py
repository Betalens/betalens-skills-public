"""Preview and migrate validated daily status facts to minimal read storage.

The candidate is compared to the live facts by every month before atomic name
exchange. The original table remains as an explicit rollback copy. Source
manifests are read once to populate the small business context table.
"""
import argparse
from dataclasses import replace
from pathlib import Path
import json

from psycopg2 import sql
from psycopg2.extras import execute_values

from betalens_db_manager import Settings
from betalens_db_manager.reference_storage import ReferenceStore
from betalens_db_manager.storage import pg_type, relation
from betalens_db_manager.trade_status_facts import DAILY, CONTEXT, context_rows
from betalens_db_manager.trade_status_rules import scope_id
from betalens_db_manager.trade_status_workflow import months
from betalens_db_manager.util import atomic_json, digest, dumps, now
from import_trade_status_history import read_service

CANDIDATE = 'trade_status_daily_minimal_candidate'
BACKUP = 'trade_status_daily_before_minimal'


def pg_create(cur, settings, spec):
    fields = [sql.SQL('{} {}{}').format(sql.Identifier(f['name']), sql.SQL(pg_type(f)),
        sql.SQL(' NOT NULL' if not f['nullable'] else '')) for f in spec.fields]
    fields.append(sql.SQL('PRIMARY KEY ({})').format(sql.SQL(',').join(map(sql.Identifier,spec.keys))))
    cur.execute(sql.SQL('CREATE TABLE IF NOT EXISTS {} ({})').format(
        relation(settings,spec.name),sql.SQL(',').join(fields)))


def monthly(service, target, name):
    # Hash only business content, not environment-specific ingestion IDs.
    if target=='postgres':
        with service.pg.connect(readonly=True) as conn,conn.cursor() as cur:
            cur.execute("SET statement_timeout='30min'")
            cur.execute(sql.SQL("SELECT to_char(trade_date,'YYYY-MM'),count(*),sum(hashtextextended("
                "json_build_array(asset_type,security_code,trade_date,is_tradable,status_code)::text,0)::numeric) "
                "FROM {} GROUP BY 1 ORDER BY 1").format(relation(service.settings,name)))
            return [(m,int(n),str(h)) for m,n,h in cur.fetchall()]
    db=service.ch
    rows=db._json_rows(db.execute("SELECT formatDateTime(trade_date,'%Y-%m') AS month,count() AS n,"
        'groupBitXor(cityHash64(tuple(asset_type,security_code,trade_date,is_tradable,status_code))) AS h '
        'FROM '+db.table(name)+' FINAL GROUP BY month ORDER BY month FORMAT JSONEachRow',timeout=1800))
    return [(r['month'],int(r['n']),str(r['h'])) for r in rows]


def contexts(service,target,output):
    path=output/('context-'+target+'.json')
    if path.exists():return json.loads(path.read_text())
    store=ReferenceStore(service,target); result={}
    # Read just the newest complete lifecycle and the few event payloads.
    # The snapshot path authenticates these once during migration, never in
    # the subsequent public query path.
    latest=store.snapshot(scope_ids=[scope_id('trade_status','2026-12')])
    for scoped in latest['scopes']:
        rev=next(r for r in latest['revisions'] if r['revision_id']==scoped['revision_id'])
        item={**scoped,'rows':[r for r in latest['rows'] if r['scope_id']==scoped['scope_id']]}
        result.update((r['security_code'],r) for r in context_rows(item,rev))
    # Events are few; authenticating the latest heads avoids loading the large
    # monthly observations merely to recover a small pause payload.
    for index, month in enumerate(months('2005-01-01','2026-12-09')):
        snapshot=store.snapshot(scope_ids=[scope_id('trading_events',month)])
        for row in snapshot['rows']:
            if row['event_type'] not in {'listing_paused','listing_resumed'}:continue
            event=json.loads(row['event_payload'] or '{}'); code=row['security_code']
            if code not in result:raise ValueError('事件证券缺少生命周期: '+code)
            events=json.loads(result[code]['listing_pause_events'])
            unique={digest(e):e for e in [*events,event]}
            result[code]['listing_pause_events']=dumps(sorted(unique.values(),key=digest))
        if index % 24 == 0:print(target,'context',month,flush=True)
    rows=list(result.values());atomic_json(path,rows);return rows


def table_identity(service,target,name):
    if target == 'postgres':
        with service.pg.connect(readonly=True) as conn,conn.cursor() as cur:
            cur.execute('SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace '
                'WHERE n.nspname=%s AND c.relname=%s',(service.settings.pg_schema,name))
            row=cur.fetchone()
            return str(row[0]) if row else None
    db=service.ch
    rows=db._json_rows(db.execute('SELECT toString(uuid) AS id FROM system.tables WHERE database='+
        db._literal(service.settings.ch_database)+' AND name='+db._literal(name)+' FORMAT JSONEachRow'))
    return rows[0]['id'] if rows else None


def verify_plan(plan, token, fingerprint):
    content={key:value for key,value in plan.items() if key!='token'}
    if not token or plan['token']!=token or digest(content)!=token or plan['target_fingerprint']!=fingerprint:
        raise ValueError('迁移预览或目标已变化')


def preview(service,output):
    result={'created_at':now(),'contract':DAILY.as_dict(),'context':CONTEXT.as_dict(),
        'candidate':CANDIDATE,'rollback_table':BACKUP,'drops_existing_data':False,
        'postgres_rows':None,'target_fingerprint':service.settings.fingerprint,
        'original_tables':{t:table_identity(service,t,DAILY.name) for t in ('postgres','clickhouse')}}
    for target in result['original_tables']:
        if not result['original_tables'][target] or table_identity(service,target,BACKUP):
            raise ValueError('原表缺失或回退表已存在: '+target)
    with service.pg.connect(readonly=True) as conn,conn.cursor() as cur:
        cur.execute('SELECT count(*) FROM '+sql.Identifier(service.settings.pg_schema,'trade_status_daily').as_string(conn))
        result['postgres_rows']=cur.fetchone()[0]
    result['token']=digest(result);atomic_json(output/'preview.json',result);return result


def execute(service,output,token):
    plan=json.loads((output/'preview.json').read_text())
    verify_plan(plan,token,service.settings.fingerprint)
    result={'started_at':now(),'targets':{},'rollback_table':BACKUP}
    for target in ('postgres','clickhouse'):
        receipt=output/(target+'-migration.json')
        if receipt.exists() and json.loads(receipt.read_text()).get('switched'):
            result['targets'][target]=json.loads(receipt.read_text());continue
        original=plan['original_tables'][target]
        live_id=table_identity(service,target,DAILY.name)
        if live_id != original:
            # Recover a process exit after the atomic exchange but before its receipt.
            if not receipt.exists():raise ValueError('表身份改变且缺少迁移凭证')
            item=json.loads(receipt.read_text())
            if monthly(service,target,DAILY.name) != [tuple(r) for r in item['monthly']]:
                raise ValueError('切换后业务内容改变')
            if target=='clickhouse' and table_identity(service,target,CANDIDATE)==original:
                with service.ch.write_window('minimal-trade-status-recover'):
                    service.ch.execute('RENAME TABLE '+service.ch.table(CANDIDATE)+' TO '+service.ch.table(BACKUP))
            if table_identity(service,target,BACKUP)!=original:raise ValueError('回退表身份不匹配')
            item.update(switched=True,finished_at=now());atomic_json(receipt,item)
            result['targets'][target]=item;continue
        if table_identity(service,target,BACKUP):raise ValueError('回退表名称被占用')
        ctx=contexts(service,target,output)
        print(target,'checking original monthly content',flush=True)
        before=monthly(service,target,DAILY.name)
        if sum(r[1] for r in before)!=plan['postgres_rows']:
            raise ValueError('迁移行数与预览不一致')
        print(target,'copying minimal facts',flush=True)
        if target=='postgres':
            with service.pg.connect() as conn,conn.cursor() as cur:
                cur.execute("SET statement_timeout='30min'")
                pg_create(cur,service.settings,replace(DAILY,name=CANDIDATE))
                pg_create(cur,service.settings,CONTEXT)
                names=sql.SQL(',').join(sql.Identifier(f['name']) for f in DAILY.fields)
                cur.execute(sql.SQL('INSERT INTO {} ({}) SELECT {} FROM {} ON CONFLICT DO NOTHING').format(
                    relation(service.settings,CANDIDATE),names,names,relation(service.settings,DAILY.name)))
                cur.execute(sql.SQL('CREATE INDEX IF NOT EXISTS trade_status_minimal_date_idx ON {} (trade_date)').format(relation(service.settings,CANDIDATE)))
                cur.execute(sql.SQL('ANALYZE {}').format(relation(service.settings,CANDIDATE)))
                cols=[f['name'] for f in CONTEXT.fields]
                execute_values(cur,sql.SQL('INSERT INTO {} ({}) VALUES %s ON CONFLICT (security_code) DO UPDATE SET {}').format(
                    relation(service.settings,CONTEXT.name),sql.SQL(',').join(map(sql.Identifier,cols)),
                    sql.SQL(',').join(sql.SQL('{}=EXCLUDED.{}').format(sql.Identifier(c),sql.Identifier(c)) for c in cols if c!='security_code')),
                    [[r[c] for c in cols] for r in ctx])
        else:
            db=service.ch
            with db.write_window('minimal-trade-status-migration'):
                db.execute(db.ddl(replace(DAILY,name=CANDIDATE)))
                db.execute(db.ddl(CONTEXT))
                if int(db.execute('SELECT count() FROM '+db.table(CANDIDATE)+' FINAL'))==0:
                    fields=','.join(chr(96)+f['name']+chr(96) for f in DAILY.fields)
                    db.execute('INSERT INTO '+db.table(CANDIDATE)+' ('+fields+') SELECT '+fields+' FROM '+db.table(DAILY.name)+' FINAL',timeout=1800)
                db.execute('INSERT INTO '+db.table(CONTEXT.name)+' FORMAT JSONEachRow',chr(10).join(dumps(r) for r in ctx)+chr(10))
        after=monthly(service,target,CANDIDATE)
        if before!=after:raise ValueError('逐月业务核对失败: '+target)
        item={'target':target,'monthly':after,'rows':sum(r[1] for r in after),'contexts':len(ctx),'switched':False}
        atomic_json(receipt,item)
        if target=='postgres':
            with service.pg.connect() as conn,conn.cursor() as cur:
                cur.execute(sql.SQL('ALTER TABLE {} RENAME TO {}').format(relation(service.settings,DAILY.name),sql.Identifier(BACKUP)))
                cur.execute(sql.SQL('ALTER TABLE {} RENAME TO {}').format(relation(service.settings,CANDIDATE),sql.Identifier(DAILY.name)))
        else:
            with service.ch.write_window('minimal-trade-status-cutover'):
                db.execute('EXCHANGE TABLES '+db.table(DAILY.name)+' AND '+db.table(CANDIDATE))
                db.execute('RENAME TABLE '+db.table(CANDIDATE)+' TO '+db.table(BACKUP))
        item.update(switched=True,finished_at=now());atomic_json(receipt,item);result['targets'][target]=item
        print(target,'switched',item['rows'],flush=True)
    result['finished_at']=now();atomic_json(output/'migration.json',result)
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--env',required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--execute',action='store_true');p.add_argument('--preview-hash')
    args=p.parse_args();args.output.mkdir(parents=True,exist_ok=True)
    service=read_service(Settings.from_env(args.env))
    if args.execute:execute(service,args.output,args.preview_hash)
    else:print(dumps(preview(service,args.output)),flush=True)


if __name__=='__main__':main()
