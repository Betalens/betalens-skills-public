from hashlib import sha256
import gzip
import json
import pytest

from db_manager.import_trade_status_history import (FIELDS, freeze_archive, verify_partition,
    accepted_events, prepare, execute)
from betalens_db_manager.config import Settings


def write(path, value):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(value))


def partition(root, first='2005-01-01', last='2005-01-31', code=None, rows=None):
    rows=rows if rows is not None else [dict(ts_code='000001.SZ',trade_date='20050104',
        suspend_type='S',suspend_timing=None)]
    chain=[]
    for offset, values in [(0,rows),(len(rows),[])]:
        if offset==0 and chain:continue
        params=dict(start_date=first.replace('-',''),end_date=last.replace('-',''),limit=5000,offset=offset)
        if code:params['ts_code']=code
        identity=sha256(json.dumps(dict(endpoint='suspend_d',fields=FIELDS,params=params),
            sort_keys=True,separators=(',',':')).encode()).hexdigest()
        raw=json.dumps(dict(code=0,data=dict(fields=FIELDS,items=[[r[f] for f in FIELDS] for r in values]))).encode()
        (root/'responses').mkdir(exist_ok=True)
        (root/'responses'/(identity+'.json.gz')).write_bytes(gzip.compress(raw))
        chain.append(dict(request_id=identity,endpoint='suspend_d',parameters=params,fields=FIELDS,
            fetched_at='2026-12-09T00:00:00+00:00',sha256=sha256(raw).hexdigest(),rows=len(values)))
    label=code or first[:7]
    path=root/'partitions'/('security-'+code+'.json' if code else 'market-'+label+'.json')
    write(path,dict(complete=True,first=first,last=last,group='security' if code else 'market',
        parameters={'ts_code':code} if code else {},label=label,rows=rows,chain=chain))
    return path


def archive(root):
    write(root/'plan.json',dict(start='2004-01-01',end='2005-01-31',targeted_security_codes=['000001.SZ']))
    partition(root);partition(root,code='000001.SZ')


def test_archive_freezes_only_2005_onward_and_checks_independent_query(tmp_path):
    archive(tmp_path)
    result=freeze_archive(tmp_path)
    assert result['start_date']=='2005-01-01'
    assert set(result['months'])=={'2005-01'}
    assert result['independent_securities']==1
    path=tmp_path/'partitions/security-000001.SZ.json'
    part=json.loads(path.read_text());part['rows']=[];write(path,part)
    with pytest.raises(ValueError,match='分区记录'):freeze_archive(tmp_path)


def test_missing_archive_and_original_hash_failure_are_not_coverage(tmp_path):
    archive(tmp_path)
    path=tmp_path/'partitions/market-2005-01.json'
    part=json.loads(path.read_text())
    raw=tmp_path/'responses'/(part['chain'][0]['request_id']+'.json.gz')
    raw.write_bytes(gzip.compress(b'{}'))
    with pytest.raises(ValueError,match='哈希'):verify_partition(tmp_path,path)
    raw.unlink()
    with pytest.raises(FileNotFoundError):verify_partition(tmp_path,path)


def test_incomplete_pagination_and_forged_rows_rejected(tmp_path):
    archive(tmp_path)
    path=tmp_path/'partitions/market-2005-01.json'
    part=json.loads(path.read_text());part['chain']=part['chain'][:1];write(path,part)
    with pytest.raises(ValueError,match='分页'):verify_partition(tmp_path,path)


def test_accepted_manual_intervals_merge_without_document_gate(tmp_path):
    path=tmp_path/'events.json'
    write(path,dict(candidates=[dict(stock='000001.SZ',proposed_events=[
        dict(event_type='listing_paused',effective_from='2004-01-01'),
        dict(event_type='listing_paused',effective_from='2005-01-05'),
        dict(event_type='delisting_period_trading_started',effective_from='2005-01-10')])]))
    baseline=[dict(code='000001.SZ',event_type='listing_paused',effective_from='2005-01-05')]
    rows=accepted_events([path],baseline=baseline)
    assert len(rows)==2
    assert rows[0]['valid_to']=='2005-01-10'
    assert all(r['confirmation_basis']=='accepted_baseline' for r in rows)


def test_offline_preview_cannot_publish_and_token_binds_targets(tmp_path):
    source=tmp_path/'source';source.mkdir();archive(source)
    settings=Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config')
    result=prepare(settings,source,[],['postgres','clickhouse'],tmp_path/'out',offline=True)
    assert result['targets']==['postgres','clickhouse']
    assert result['offline'] and not settings.state_dir.exists()
    with pytest.raises(ValueError,match='在线预览'):
        execute(settings,tmp_path/'out/preview.json',result['token'],tmp_path/'out')


def test_history_cannot_silently_skip_the_beginning_of_2005(tmp_path):
    archive(tmp_path)
    write(tmp_path/'plan.json',dict(start='2005-01-02',end='2005-01-31',targeted_security_codes=[]))
    with pytest.raises(ValueError,match='审计范围'):freeze_archive(tmp_path)


@pytest.mark.parametrize('end',['2005-02-28','2016-02-29','2020-12-31'])
def test_every_month_required_including_empty_month_and_leap_year(tmp_path,end):
    from db_manager.import_trade_status_history import months,month_bounds,parse_date,timedelta
    write(tmp_path/'plan.json',dict(start='2005-01-01',end=end,targeted_security_codes=[]))
    for month in months('2005-01-01',end):
        lo,hi=month_bounds(month)
        partition(tmp_path,first=lo,last=min(end,(parse_date(hi)-timedelta(days=1)).isoformat()),rows=[])
    frozen=freeze_archive(tmp_path)
    assert len(frozen['months'])==len(list(months('2005-01-01',end)))
    assert not any(packet['rows'] for packet in frozen['months'].values())
    (tmp_path/'partitions/market-2005-02.json').unlink()
    with pytest.raises(FileNotFoundError):freeze_archive(tmp_path)


def test_short_last_month_does_not_claim_full_coverage(tmp_path):
    archive(tmp_path)
    partition(tmp_path,first='2005-01-01',last='2005-01-30',rows=[])
    with pytest.raises(ValueError,match='月份覆盖'):freeze_archive(tmp_path)


def test_head_verification_stays_bounded_to_one_month(monkeypatch):
    from db_manager.import_trade_status_history import current_heads
    import betalens_db_manager.reference_storage as storage
    calls=[]
    class Store:
        def __init__(self,service,target):self.target=target
        def heads(self,ids):
            calls.append((self.target,ids));return dict.fromkeys(ids)
    monkeypatch.setattr(storage,'ReferenceStore',Store)
    result=current_heads(None,{'months':{'2005-01':{},'2005-02':{},'2005-03':{}}},['postgres','clickhouse'])
    assert len(calls)==6 and all(len(ids)==2 for _,ids in calls)
    assert all(len(heads)==6 for heads in result.values())


def test_baseline_collection_uses_bounded_trusted_snapshots(monkeypatch):
    from types import SimpleNamespace
    from db_manager.import_trade_status_history import collect_baseline_events
    import betalens_db_manager.reference_storage as storage
    ids=['scope-'+str(n) for n in range(65)];calls=[];statements=[]
    event={'code':'000001.SZ','event_type':'listing_paused','effective_from':'2005-01-05'}
    class Store:
        def __init__(self,service,target):
            self.db=SimpleNamespace(table=lambda name:name,
                execute=lambda statement:statements.append(statement) or [{'scope_id':s} for s in ids],
                _json_rows=lambda values:values)
        def snapshot(self,scope_ids):
            calls.append(scope_ids)
            return {'scopes':[dict(scope_id=s,revision_id='trusted',content_hash='hash',
                evidence={'listing_pause_events':[event]}) for s in scope_ids if s!=ids[-1]],
                'rows':[]}
    monkeypatch.setattr(storage,'ReferenceStore',Store)
    events,proofs=collect_baseline_events(None,['clickhouse'])
    assert events==[event] and len(proofs)==64
    assert [len(batch) for batch in calls]==[32,32,1]
    assert [s for batch in calls for s in batch]==ids
    assert all(p['revision_id']=='trusted' for p in proofs)
    assert 'ORDER BY min(revision_id),scope_id' in statements[0]


@pytest.mark.parametrize('targets',[[],['postgres','postgres'],['unknown']])
def test_preview_rejects_ambiguous_or_invalid_target_boundaries(tmp_path,targets):
    settings=Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config')
    with pytest.raises(ValueError,match='目标库'):
        prepare(settings,tmp_path/'absent',[],targets,tmp_path/'out',offline=True)


def test_preview_binds_followup_dates_separately_from_frozen_archive(tmp_path):
    archive(tmp_path)
    settings=Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config')
    original=prepare(settings,tmp_path,[],['postgres'],tmp_path/'one',offline=True)
    extended=prepare(settings,tmp_path,[],['postgres'],tmp_path/'two',offline=True,through='2005-02-02')
    assert extended['end_date']=='2005-01-31' and extended['through_date']=='2005-02-02'
    assert original['frozen_sha256']==extended['frozen_sha256']
    assert original['token']!=extended['token']
    with pytest.raises(ValueError,match='后续补全'):
        prepare(settings,tmp_path,[],['postgres'],tmp_path/'bad',offline=True,through='2005-01-30')


def test_execution_resumes_both_tasks_and_requires_monthly_acceptance(tmp_path,monkeypatch):
    from types import SimpleNamespace
    import db_manager.import_trade_status_history as module
    import db_manager.verify_trade_status_history as verification
    import betalens_db_manager.manager as manager_module
    import betalens_db_manager.pipeline as pipeline_module
    import betalens_db_manager.reference_storage as storage
    source=tmp_path/'source';source.mkdir();archive(source)
    settings=Settings(state_dir=tmp_path/'state',config_dir=tmp_path/'config')
    jobs={};runs=[];checks=[]
    class State:
        def job(self,job,**kwargs):return jobs[job]
        def ledger_get(self,*args):return {'status':'completed'}
    service=SimpleNamespace(settings=settings,state=State(),safe_error=str)
    class Workflow:
        def __init__(self,*args):pass
        def plan(self,request):
            job='task-'+str(len(jobs));jobs[job]={'id':job,'status':'planned','plan':{'request':request}}
            return jobs[job]
        def attach_confirmed_events(self,job,events):jobs[job]['plan']['confirmed_events']=True
        def attach_frozen_suspensions(self,job,frozen):jobs[job]['plan']['frozen_suspensions']=True
    class Pipeline:
        def __init__(self,*args):pass
        def run(self,job):runs.append(job);jobs[job]['status']='completed'
    class Store:
        def __init__(self,*args):pass
        def _assert_structure(self):pass
    monkeypatch.setattr(module,'read_service',lambda *args:service)
    monkeypatch.setattr(module,'collect_baseline_events',lambda *args:([],[]))
    monkeypatch.setattr(module,'current_heads',lambda *args:{'clickhouse':{}})
    monkeypatch.setattr(module,'TradeStatusWorkflow',Workflow)
    monkeypatch.setattr(manager_module,'DatabaseManagerService',lambda *args:service)
    monkeypatch.setattr(pipeline_module,'Pipeline',Pipeline)
    monkeypatch.setattr(storage,'ReferenceStore',Store)
    def verify(*args):checks.append(args[2]);return {'verified':True}
    monkeypatch.setattr(verification,'verify',verify)
    output=tmp_path/'out'
    preview=prepare(settings,source,[],['clickhouse'],output,through='2005-02-02')
    result=execute(settings,output/'preview.json',preview['token'],output)
    assert result['status']=='completed' and result['followup_task_id']=='task-1'
    assert runs==['task-0','task-1'] and checks==['2005-02-02']
    execute(settings,output/'preview.json',preview['token'],output)
    assert runs==['task-0','task-1'] and checks==['2005-02-02']*2
    monkeypatch.setattr(verification,'verify',lambda *args:{'verified':False})
    with pytest.raises(ValueError,match='逐月覆盖'):
        execute(settings,output/'preview.json',preview['token'],output)
    assert json.loads((output/'execution.json').read_text())['status']=='failed'
    monkeypatch.setattr(verification,'verify',verify)
    recovered=execute(settings,output/'preview.json',preview['token'],output)
    assert recovered['status']=='completed' and 'error' not in recovered
    assert runs==['task-0','task-1']
