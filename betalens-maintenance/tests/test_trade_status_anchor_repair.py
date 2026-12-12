import gzip
import json
from hashlib import sha256
import pytest

from core.probe_trade_status_anchors import identity, FIELDS, validate
from db_manager.repair_trade_status_anchors import checked_query, observation_business


def archive(tmp_path):
    endpoint='daily'; params=dict(ts_code='600018.SH',start_date='20050104',end_date='20050104')
    fields=FIELDS[endpoint];rows=[dict(ts_code='600018.SH',trade_date='20050104',
                                    open=15.2,close=15.02,vol=18271.1,amount=27523.568)]
    root=tmp_path/'responses';root.mkdir();chain=[]
    for offset,values in ((0,rows),(1,[])):
        p={**params,'offset':offset,'limit':5000}
        rid=identity(dict(endpoint=endpoint,params=p,fields=fields))
        raw=json.dumps(dict(code=0,data=dict(fields=fields,items=[[r.get(k) for k in fields] for r in values]))).encode()
        receipt=dict(request_id=rid,endpoint=endpoint,parameters=p,fields=fields,
                     fetched_at='2026-12-10T00:00:00+00:00',sha256=sha256(raw).hexdigest())
        path=root/(rid+'.json.gz');path.write_bytes(gzip.compress(raw))
        path.with_suffix('.meta.json').write_text(json.dumps(receipt));chain.append(receipt)
    packet=tmp_path/'probe.json'
    packet.write_text(json.dumps(dict(endpoint=endpoint,parameters=params,rows=rows,chain=chain,complete=True)))
    return packet


@pytest.mark.parametrize('damage',['none','row','response','receipt','missing_terminal'])
def test_repair_rebuilds_data_from_exact_authenticated_pagination(tmp_path,damage):
    path=archive(tmp_path);packet=json.loads(path.read_text())
    if damage=='row':packet['rows'][0]['close']=999;path.write_text(json.dumps(packet))
    elif damage=='response':next((tmp_path/'responses').glob('*.gz')).write_bytes(gzip.compress(b'{}'))
    elif damage=='receipt':
        meta=next((tmp_path/'responses').glob('*.meta.json'));value=json.loads(meta.read_text())
        value['parameters']['ts_code']='000001.SZ';meta.write_text(json.dumps(value))
    elif damage=='missing_terminal':
        (tmp_path/'responses'/(packet['chain'][-1]['request_id']+'.json.gz')).unlink()
    if damage=='none':
        rows,chain,files=checked_query(tmp_path,path)
        assert len(rows)==1 and len(chain)==2 and len(files)==5
    else:
        with pytest.raises((ValueError,FileNotFoundError)):checked_query(tmp_path,path)


def test_calendar_and_adjustment_probes_enforce_request_identity():
    with pytest.raises(ValueError,match='exchange'):
        validate('trade_cal',dict(exchange='SZSE',start_date='20040319',end_date='20050104'),
                 [dict(exchange='SSE',cal_date='20040319',is_open=1)])
    with pytest.raises(ValueError,match='date bounds'):
        validate('adj_factor',dict(ts_code='600018.SH',start_date='20050101',end_date='20061031'),
                 [dict(ts_code='600018.SH',trade_date='20061101',adj_factor=1)])


def test_cross_target_event_envelopes_do_not_mask_business_conflicts():
    a=dict(events=[dict(security_code='000001.SZ',event_type='S',valid_from='2005-10-17',
        source_record_hash='raw-hash',event_payload='{}',revision_id='pg',ingested_at='pg-time')])
    b=dict(events=[{**a['events'][0],'revision_id':'ch','ingested_at':'ch-time','ingestion_seq':10}])
    assert observation_business(a)==observation_business(b)
    b['events'][0]['source_record_hash']='different-source-record'
    assert observation_business(a)!=observation_business(b)
    assert a['events'][0]['revision_id']=='pg'
