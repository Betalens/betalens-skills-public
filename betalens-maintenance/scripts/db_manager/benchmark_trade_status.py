"""Benchmark monthly governance with a realistic security universe, without DB writes."""
from argparse import ArgumentParser
from datetime import timedelta
from pathlib import Path
from time import perf_counter
import json
import resource

from betalens_db_manager.trade_status_rules import month_bounds, event_row, validate_scopes
from betalens_db_manager.trade_status_workflow import TradeStatusWorkflow
from betalens_db_manager.trade_status_projection import daily_rows, exact_intent
from betalens_db_manager.util import atomic_json, dumps, parse_date


def benchmark(count, selected_months):
    results=[]
    for month in selected_months:
        lo,hi=month_bounds(month); day=parse_date(lo); calendar={}; previous=day-timedelta(days=1); days=[]
        while day<parse_date(hi):
            opened=day.weekday()<5
            calendar[str(day)]={'is_open':int(opened),'previous_trade_date':str(previous)}
            if opened:days.append(str(day));previous=day
            day+=timedelta(days=1)
        codes=[str(n).zfill(6)+'.SZ' for n in range(count)]
        suspended=set(codes[::20])
        stamp='2026-12-10T00:00:00+00:00'
        observations=dict(lifecycle={code:{'list_date':'1991-01-01','delist_date':None} for code in codes},
            calendar={'SSE':calendar,'SZSE':calendar},requested_codes=codes,
            events=[event_row(code,'S',days[0],downloaded_at=stamp) for code in codes[::20]],
            real_trades={code:days for code in codes if code not in suspended},
            event_days={'__market__':days},quote_days={'__market__':days},receipts=[],downloaded_at=stamp,
            start_date=lo,end_date=str(parse_date(hi)-timedelta(days=1)))
        started=perf_counter()
        events,status=TradeStatusWorkflow(None).compile_month(month,observations,None,[],{})
        compile_seconds=perf_counter()-started;started=perf_counter()
        validate_scopes('trade_status',[status]);validate_scopes('trading_events',[events])
        validation_seconds=perf_counter()-started;started=perf_counter()
        values=list(daily_rows(status,{'revision_id':'benchmark','import_task_id':'benchmark','ingested_at':stamp}))
        rows=len(values)
        projection_seconds=perf_counter()-started
        assert rows==count*len(days)
        from betalens_db_manager.canonical import builtin_catalog
        started=perf_counter()
        intent=exact_intent(builtin_catalog()['trade_status_daily'],values,{})
        intent_seconds=perf_counter()-started;started=perf_counter()
        serialized_bytes=len(dumps(intent).encode())
        serialization_seconds=perf_counter()-started
        results.append(dict(month=month,securities=count,open_days=len(days),daily_rows=rows,
            intervals=len(status['rows']),evidence_bytes=len(dumps(status['evidence']).encode()),
            compile_seconds=round(compile_seconds,4),validation_seconds=round(validation_seconds,4),
            projection_seconds=round(projection_seconds,4),
            intent_seconds=round(intent_seconds,4),intent_bytes=serialized_bytes,
            intent_serialization_seconds=round(serialization_seconds,4),
            peak_rss_mib=round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,1)))
    return {'database_mutations':0,'results':results}


def main():
    parser=ArgumentParser(description=__doc__);parser.add_argument('--securities',type=int,default=6000)
    parser.add_argument('--months',nargs='+',default=['2005-01','2016-02','2026-11'])
    parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    if not 1<=args.securities<=20000:parser.error('securities must be between 1 and 20000')
    result=benchmark(args.securities,args.months);atomic_json(args.output,result)
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
