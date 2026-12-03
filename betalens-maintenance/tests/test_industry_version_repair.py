import pytest
from betalens_db_manager.util import dumps


def test_quality_correction_preserves_raw_source_and_rejects_hash_tampering():
    from betalens_ops.industry_version_repair import correct_scope
    from betalens_db_manager.util import digest
    raw=dict(ts_code='000001.SZ',l1_code='801010.SI',l1_name='示例行业',in_date='20000101')
    scope={'selector':{'scheme_code':'SW2014'},'revision_id':'old','content_hash':'verified',
           'evidence':{},'complete':True}
    row={'source_endpoint':'index_member_all','raw_record':dumps(raw),'source_record_hash':digest(raw),
         'downloaded_at':'2026-11-09','available_at':None,'industry_code':raw['l1_code']}
    fixed=correct_scope(scope,[row])['rows'][0]
    assert fixed['industry_code'] is None and fixed['classification_version'] is None
    assert fixed['raw_record']==row['raw_record'] and fixed['source_record_hash']==row['source_record_hash']
    assert fixed['available_at'] is None and fixed['downloaded_at']==row['downloaded_at']
    with pytest.raises(ValueError):correct_scope(scope,[{**row,'source_record_hash':'wrong'}])
    with pytest.raises(ValueError):correct_scope({**scope,'selector':{'scheme_code':'SW2021'}},[row])
