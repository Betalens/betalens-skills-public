"""Exercise pagination failures that can silently lose source suspension rows."""
from datetime import date
import importlib.util
from pathlib import Path
import sys

import pytest


ROOT=Path(__file__).parents[1]/'scripts'/'core'
sys.path.insert(0,str(ROOT))
from audit_tushare_suspension_archives import query_date_coverage
spec=importlib.util.spec_from_file_location('suspension_reconcile',ROOT/'reconcile_tushare_suspensions.py')
audit=importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


class Client:
    def __init__(self,rows,cap=5000,ignore_offset=False):
        self.rows,self.cap,self.ignore_offset=rows,cap,ignore_offset
        self.calls=[]

    def fetch(self,params):
        self.calls.append(params)
        selected=[r for r in self.rows if params['start_date']<=r['trade_date']<=params['end_date']]
        start=0 if self.ignore_offset else params['offset']
        return selected[start:start+self.cap],dict(parameters=params)


def event(day,code='000001.SZ'):
    return dict(ts_code=code,trade_date=day,suspend_type='S',suspend_timing=None)


def test_short_page_continues_until_explicit_empty():
    client=Client([event('20200102'),event('20200103'),event('20200106')],cap=2)
    rows,chain=audit.acquire(client,{},date(2020,1,1),date(2020,1,10))
    assert len(rows)==3
    assert [r['offset'] for r in client.calls]==[0,2,3]


def test_saturated_response_splits_disjoint_dates(monkeypatch):
    monkeypatch.setattr(audit,'CAP',2)
    client=Client([event('20200102'),event('20200103'),event('20200106')],cap=2)
    rows,chain=audit.acquire(client,{},date(2020,1,1),date(2020,1,10))
    assert len({audit.key(r) for r in rows})==3
    assert len(rows)==3


def test_ignored_offset_is_not_accepted_as_complete():
    client=Client([event('20200102')],ignore_offset=True)
    with pytest.raises(ValueError,match='single-day'):
        audit.acquire(client,{},date(2020,1,2),date(2020,1,2))


def test_ignored_stock_or_date_filters_reject_source():
    with pytest.raises(ValueError,match='security filter'):
        audit.validate([event('20200102')],dict(ts_code='000002.SZ'))
    with pytest.raises(ValueError,match='date bounds'):
        audit.validate([event('20200102')],dict(start_date='20200103'))


def test_null_and_blank_timing_have_same_business_identity():
    left=event('20200102');right={**left,'suspend_timing':''}
    assert audit.key(left)==audit.key(right)


def test_historical_query_coverage_ignores_weekends_but_detects_missing_open_day():
    receipts=[dict(parameters=dict(trade_date=d)) for d in ['20200103','20200106']]
    result=query_date_coverage(receipts,'000001.SZ','20200103','20200106',
                               ['2020-01-03','2020-01-06'])
    assert result['archived_query_dates_cover_gap']
    assert result['required_open_days']==2
    result=query_date_coverage(receipts[:1],'000001.SZ','20200103','20200106',
                               ['2020-01-03','2020-01-06'])
    assert not result['archived_query_dates_cover_gap']
    assert result['archived_query_missing_open_days']==1


def test_historical_query_coverage_requires_both_types_and_matching_stock():
    receipts=[dict(parameters=dict(trade_date='20200103',suspend_type='S')),
              dict(parameters=dict(trade_date='20200103',ts_code='000002.SZ'))]
    result=query_date_coverage(receipts,'000001.SZ','20200103','20200103',['2020-01-03'])
    assert result['archived_query_missing_open_days']==1
    receipts.append(dict(parameters=dict(trade_date='20200103',suspend_type='R')))
    assert query_date_coverage(receipts,'000001.SZ','20200103','20200103',
                               ['2020-01-03'])['archived_query_dates_cover_gap']
