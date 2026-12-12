from copy import deepcopy
from types import SimpleNamespace
import pytest

import db_manager.verify_trade_status_history as verification
from betalens_db_manager.trade_status_rules import event_row
from betalens_db_manager.trade_status_workflow import TradeStatusWorkflow


def snapshot():
    days=['2020-01-02','2020-01-03']
    calendar={d:{'is_open':1,'previous_trade_date':days[i-1] if i else '2019-12-31'} for i,d in enumerate(days)}
    data=dict(lifecycle={'000001.SZ':{'list_date':'1991-01-01','delist_date':None}},
        calendar={'SSE':calendar,'SZSE':calendar},requested_codes=['000001.SZ'],events=[],
        real_trades={'000001.SZ':days},event_days={'__market__':days},quote_days={'__market__':days},
        receipts=[],downloaded_at='2026-12-09T00:00:00+00:00',start_date=days[0],end_date=days[-1])
    events,status=TradeStatusWorkflow(None).compile_month('2020-01',data,None,[],{})
    status['revision_id']='status';events['revision_id']='events'
    return dict(scopes=[events,status],rows=[{**r,'module':m} for m,rows in
        [('trading_events',events['rows']),('trade_status',status['rows'])] for r in rows],
        revisions=[dict(revision_id='status',import_task_id='test',ingested_at='2026-12-10T00:00:00+00:00')],heads={})


def setup(monkeypatch):
    value=snapshot();actual={'000001.SZ':[('2020-01-02',1,'observed_trade'),('2020-01-03',1,'observed_trade')]}
    class Store:
        def __init__(self,*args):pass
        def snapshot(self,*,scope_ids):return value
    monkeypatch.setattr(verification,'ReferenceStore',Store)
    monkeypatch.setattr(verification,'physical_month',lambda *args:actual)
    return value,actual


def test_readonly_monthly_acceptance_checks_both_open_days(monkeypatch):
    setup(monkeypatch)
    report,final=verification.check_month(None,'postgres','2020-01','2020-01-02','2020-01-04')
    assert report['daily_rows']==2 and report['status_counts']=={'1':2}
    assert final['000001.SZ']['trade_date']=='2020-01-03'


@pytest.mark.parametrize('damage',['missing_day','duplicate_day','unknown','extra_security','changed_reason'])
def test_projection_acceptance_rejects_missing_extra_or_changed_facts(monkeypatch,damage):
    _,actual=setup(monkeypatch)
    if damage=='missing_day':actual['000001.SZ'].pop()
    elif damage=='duplicate_day':actual['000001.SZ'].append(actual['000001.SZ'][0])
    elif damage=='extra_security':actual['000002.SZ']=actual['000001.SZ'][:]
    elif damage=='unknown':actual['000001.SZ'][0]=('2020-01-02',None,'observed_trade')
    else:actual['000001.SZ'][0]=('2020-01-02',1,'untrusted')
    with pytest.raises(ValueError,match='投影'):
        verification.check_month(None,'postgres','2020-01','2020-01-02','2020-01-04')


def test_full_calendar_boundary_cannot_be_replaced_by_only_open_days(monkeypatch):
    setup(monkeypatch)
    with pytest.raises(ValueError,match='自然日日历'):
        verification.check_month(None,'postgres','2020-01','2020-01-01','2020-01-04')
