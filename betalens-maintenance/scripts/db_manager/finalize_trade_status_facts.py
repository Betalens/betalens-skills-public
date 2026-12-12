"""Align deployed registry metadata with already switched minimal status tables."""
import argparse
import json
from pathlib import Path
import requests
import sqlite3
from psycopg2 import sql

from betalens_db_manager import Settings
from betalens_db_manager.util import atomic_json, digest, now
from import_trade_status_history import read_service


def finalize(env,output,base):
    output.mkdir(parents=True,exist_ok=True)
    settings=Settings.from_env(env);service=read_service(settings)
    results={}
    for name in ('trade_status_daily','trade_status_context'):
        response=requests.get(base+'/api/tables/'+name+'/definition',timeout=60);response.raise_for_status()
        document=response.json()
        backup=output/(name+'-original-definition.json')
        if not backup.exists():atomic_json(backup,document)
        response=requests.post(base+'/api/tables',json=dict(definition=document['definition'],file_hash=document['file_hash']),timeout=60)
        response.raise_for_status()
        response=requests.post(base+'/api/tables/'+name+'/schema-plan',json=dict(targets=['postgres','clickhouse']),timeout=60)
        response.raise_for_status();plan=response.json();atomic_json(output/(name+'-schema-plan.json'),plan)
        for target in plan['targets']:
            if target['ddl'] or target['requires_rebuild'] or target['blocked']:
                raise ValueError('实际表尚未满足新版合同；不得通过元数据同步修改数据结构')
        with sqlite3.connect((settings.state_dir/'tasks.sqlite3').as_uri()+'?mode=ro',uri=True) as conn:
            row=conn.execute('SELECT value FROM ledger WHERE table_name=? AND row_key=?',('table_definition',name)).fetchone()
        registered=json.loads(row[0]) if row else {}
        if all(registered.get('deployed',{}).get(t,{}).get('definition_version')==plan['version']
               and registered.get('deployed',{}).get(t,{}).get('status')=='ready' for t in ('postgres','clickhouse')):
            receipt=dict(status='completed',verified_existing_deployment=True)
        else:
            print(name,'registering verified deployment',flush=True)
            response=requests.post(base+'/api/tables/schema-apply',json=dict(token=plan['token']),timeout=300)
            response.raise_for_status();receipt=response.json()
        if receipt['status']!='completed':raise ValueError('元数据同步未完成')
        results[name]=receipt
    inventory={}
    with service.pg.connect(readonly=True) as conn,conn.cursor() as cur:
        cur.execute("SELECT c.relname,pg_relation_size(c.oid),pg_total_relation_size(c.oid) FROM pg_class c "
            "JOIN pg_namespace n ON c.relnamespace=n.oid WHERE n.nspname=%s AND c.relname IN %s",
            (settings.pg_schema,('trade_status_daily','trade_status_context','trade_status_daily_before_minimal')))
        inventory['postgres']=[dict(table=n,heap_bytes=h,total_bytes=t) for n,h,t in cur.fetchall()]
    db=service.ch
    inventory['clickhouse']=db._json_rows(db.execute('SELECT table,sum(rows) AS rows,sum(bytes_on_disk) AS bytes '
        'FROM system.parts WHERE active AND database='+db._literal(settings.ch_database)+
        " AND table IN ('trade_status_daily','trade_status_context','trade_status_daily_before_minimal') "
        'GROUP BY table ORDER BY table FORMAT JSONEachRow'))
    plans={}
    with service.pg.connect(readonly=True) as conn,conn.cursor() as cur:
        for key,query,params in [
            ('single_cell','SELECT security_code,trade_date,is_tradable FROM {} WHERE asset_type=%s AND security_code=%s AND trade_date=%s',('stock','000001.SZ','2009-01-05')),
            ('all_market_day','SELECT security_code,trade_date,is_tradable FROM {} WHERE asset_type=%s AND trade_date=%s',('stock','2009-01-05'))]:
            cur.execute(sql.SQL('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+query).format(sql.Identifier(settings.pg_schema,'trade_status_daily')),params)
            plans['postgres_'+key]=cur.fetchone()[0]
    for key,where in [('single_cell',"asset_type='stock' AND security_code='000001.SZ' AND trade_date='2009-01-05'"),
                      ('all_market_day',"asset_type='stock' AND trade_date='2009-01-05'")]:
        plans['clickhouse_'+key]=db.execute('EXPLAIN indexes=1 SELECT security_code,trade_date,is_tradable FROM '+
            db.table('trade_status_daily')+' FINAL PREWHERE '+where)
    atomic_json(output/'query-plans.json',plans)
    from migrate_trade_status_facts import contexts
    first=contexts(service,'postgres',output.parent);second=contexts(service,'clickhouse',output.parent)
    def business(rows):
        return sorted([dict(security_code=r['security_code'],
            list_date=str(r['list_date']) if r['list_date'] else None,
            delist_date=str(r['delist_date']) if r['delist_date'] else None,
            listing_pause_events=r['listing_pause_events']) for r in rows],key=lambda r:r['security_code'])
    if business(first)!=business(second):raise ValueError('两库上下文业务内容不一致')
    with service.pg.connect(readonly=True) as conn,conn.cursor() as cur:
        cur.execute(sql.SQL('SELECT security_code,list_date,delist_date,listing_pause_events FROM {}').format(
            sql.Identifier(settings.pg_schema,'trade_status_context')))
        names=[c.name for c in cur.description]
        actual=[dict(zip(names,row)) for row in cur.fetchall()]
    if business(first)!=business(actual):raise ValueError('PostgreSQL 上下文读回与迁移输入不一致')
    actual=db._json_rows(db.execute('SELECT security_code,list_date,delist_date,listing_pause_events FROM '+
        db.table('trade_status_context')+' FINAL FORMAT JSONEachRow'))
    if business(second)!=business(actual):raise ValueError('ClickHouse 上下文读回与迁移输入不一致')
    report=dict(finished_at=now(),schemas=results,inventory=inventory,context_count=len(first),
        context_business_hash=digest(business(first)),old_tables_retained=True)
    atomic_json(output/'finalization.json',report)
    print(json.dumps(dict(inventory=inventory,context_count=len(first)),ensure_ascii=False,indent=2),flush=True)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--env',required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--base-url',default='http://127.0.0.1:8010')
    args=p.parse_args();finalize(args.env,args.output,args.base_url)


if __name__=='__main__':main()
