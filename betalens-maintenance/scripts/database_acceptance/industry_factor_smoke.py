"""Real factor/backtest consumption across industry versions; HTML disabled."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import copy
import json
from pathlib import Path
import subprocess
import sys
import sys

from common import Database, FACTOR_ROOT, digest, source_hash, write_json
from run import catalog, baseline


def main():
    p=argparse.ArgumentParser();p.add_argument('--env',required=True);p.add_argument('--output',type=Path,required=True)
    a=p.parse_args();a.output.mkdir(parents=True,exist_ok=True);db=Database(a.env)
    lookup={r['config']['meta']['name']:r for r in catalog()}
    stocks=['000001.SZ','000002.SZ','000063.SZ','000069.SZ','000100.SZ','000157.SZ','000425.SZ','000568.SZ',
            '000651.SZ','000725.SZ','000858.SZ','000876.SZ','000895.SZ','002001.SZ','600000.SH','600004.SH',
            '600009.SH','600016.SH','600019.SH','600028.SH','600030.SH','600036.SH','600048.SH','600050.SH',
            '600104.SH','600196.SH','600276.SH','600309.SH','600519.SH','600585.SH','600600.SH','600690.SH',
            '600809.SH','600887.SH']
    settings=[('old_auto_L1','RANDOM','2005-02-01','2005-04-29',None,1,True),
              ('old_auto_L2','RANDOM','2005-02-01','2005-04-29',None,2,True),
              ('old_auto_L3','RANDOM','2005-02-01','2005-04-29',None,3,True),
              ('old_neutralize_off','RANDOM','2005-02-01','2005-04-29',None,1,False),
              ('old_citics','RANDOM','2005-02-01','2005-04-29','CITICS',1,True),
              ('cutover_auto','RANDOM','2021-12-01','2021-12-31',None,1,True),
              ('new_auto','RANDOM','2024-02-01','2024-04-30',None,1,True),
              ('old_formula','ALPHA48','2010-02-01','2010-04-30',None,3,False),
              ('new_formula','ALPHA48','2024-02-01','2024-04-30',None,3,False)]
    code_hash=source_hash()
    snapshot={t:db.ch(f'SELECT count() AS rows,max(ingested_at) AS last FROM `{db.database}`.`{t}` FINAL')
              for t in ['industry_dim','industry_scheme_dim','security_industry_membership','market_daily_post_adjusted']}
    data_hash=digest(snapshot);write_json(a.output/'freeze.json',{'source_hash':code_hash,'data_hash':data_hash,'snapshot':snapshot})
    cases=[]
    for name,factor,start,end,scheme,level,neutral in settings:
        for backend in ['postgres','clickhouse']:
            case=baseline(lookup[factor],start,end);case_id=name+'__'+backend;directory=a.output/case_id
            directory.mkdir(exist_ok=True)
            config=case['config'];config['factor_spec'].update(index_code=None,neutralize=neutral,
                use_industry=neutral,use_mktcap=False,industry_scheme={'scheme_code':scheme,'level':level})
            config['run'].update(universe=stocks,n_quantiles=3,report_html=False,dump_excel=False,
                                  output_dir=str(directory/'artifacts'))
            config['experiment_export']['store_path']=str(directory/'experiments.lmdb')
            case.update(case_id=case_id,backend=backend,source_hash=code_hash,data_hash=data_hash)
            case['signature']=digest(case)
            write_json(directory/'case.json',case);cases.append((directory,backend))
    def execute(value):
        directory,backend=value
        with (directory/'run.log').open('w') as log:
            process=subprocess.run([sys.executable,str(Path(__file__).with_name('worker.py')),
                                    str(directory/'case.json')],cwd=FACTOR_ROOT,env=db.child_env(backend),
                                    stdout=log,stderr=subprocess.STDOUT,timeout=900)
        report=json.loads((directory/'result.json').read_text())
        print(directory.name,report['status'],report.get('error',''),flush=True)
        return report
    with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(execute,cases))
    write_json(a.output/'results.json',results)
    summary={'total':len(results),'passed':sum(r['status']=='passed' for r in results),
             'failed':sum(r['status']!='passed' for r in results),'html_files':len(list(a.output.rglob('*.html')))}
    write_json(a.output/'summary.json',summary);print(json.dumps(summary),flush=True)


if __name__=='__main__':main()
