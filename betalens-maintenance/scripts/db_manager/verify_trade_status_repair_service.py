"""Read-only HTTP readback of reviewed trading-status repair boundaries."""
from argparse import ArgumentParser
from pathlib import Path
from time import perf_counter
import json
import requests

from betalens_db_manager.util import atomic_json, now


def verify(base, output):
    http=requests.Session();result=dict(checked_at=now(),database_mutations=0,queries=[])
    start=perf_counter();response=http.get(base+'/api/reference/tables',timeout=20);response.raise_for_status()
    catalog=response.json()
    result['catalog']=dict(seconds=round(perf_counter()-start,5),tables=len(catalog))
    cases=[('000409.SZ','2005-01-04','2005-01-04',{'2005-01-04':0}),
        ('002099.SZ','2007-12-26','2007-12-26',{'2007-12-26':0}),
        ('688766.SH','2025-11-25','2025-12-09',
            {'2025-11-25':0,'2025-11-26':0,'2025-11-27':0,'2025-12-05':0,'2025-12-08':0,'2025-12-09':1}),
        ('000803.SZ','2005-12-06','2005-12-06',{'2005-12-06':1}),
        ('T600018.SH','2006-09-25','2006-10-26',
            {'2006-09-25':1,'2006-09-26':0,'2006-10-19':0,'2006-10-20':-1,'2006-10-26':-1}),
        ('600018.SH','2006-10-19','2006-10-26',{'2006-10-19':-1,'2006-10-25':-1,'2006-10-26':1})]
    for target in ('postgres','clickhouse'):
        for code,first,last,expected in cases:
            start=perf_counter();response=http.get(base+'/api/query/stock_trade_status_intervals_versions',
                params=dict(target=target,code=code,start=first,end=last,limit=100),timeout=60)
            response.raise_for_status();payload=response.json();rows=payload['rows']
            values={day:[r['is_tradable'] for r in rows if r['valid_from']<=day<r['valid_to']] for day in expected}
            if any(values[day]!=[value] for day,value in expected.items()) or payload.get('next'):
                raise ValueError('HTTP 可信边界值不符合已核验证据: '+target+' '+code+' '+str(values))
            result['queries'].append(dict(target=target,code=code,first=first,last=last,
                values=values,seconds=round(perf_counter()-start,5),rows=len(rows),trusted_only=True))
            print('verified_http',target,code,flush=True)
    result['verified']=True;atomic_json(output,result);return result


def main():
    parser=ArgumentParser(description=__doc__);parser.add_argument('--base-url',default='http://127.0.0.1:8010')
    parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    print(json.dumps(verify(args.base_url,args.output),ensure_ascii=False,indent=2))


if __name__=='__main__':main()
