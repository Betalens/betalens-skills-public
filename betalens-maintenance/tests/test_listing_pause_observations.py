from copy import deepcopy
import pytest
from betalens_ops.listing_pause_observations import augment_scopes


def candidate():
    def event(kind, effective, announced, known):
        return dict(event_type=kind,effective_from=effective,announcement_date=announced,
                    research_available_from=known+'T00:00:00+08:00',document_sha256='a'*64,
                    source_url='https://static.cninfo.com.cn/finalpage/source.PDF')
    return {'stock':'000001.SZ','proposed_events':[
        event('listing_paused','2024-01-05','2024-01-04','2024-01-05'),
        event('delisting_period_trading_started','2024-01-09','2024-01-07','2024-01-08')]}


def test_daily_official_observations_preserve_vendor_rows_and_raw_versions():
    scopes=[dict(selector={'trade_date':d},rows=[{'record_id':'vendor','suspend_type':'R'}],evidence={})
            for d in ['2024-01-04','2024-01-05','2024-01-08','2024-01-09']]
    before=deepcopy(scopes)
    result,added=augment_scopes(scopes,[candidate()],'2026-12-02T00:00:00+00:00')
    assert scopes==before
    assert [a['date'] for a in added]==['2024-01-05','2024-01-08']
    assert [len(s['rows']) for s in result]==[1,2,2,1]
    assert result[1]['rows'][-1]['source_endpoint']=='official_announcement_listing_pause'
    assert result[1]['rows'][-1]['available_at'] is None
    assert '2024-01-09' not in result[1]['rows'][-1]['raw_record']
    assert result[-1]['evidence']['listing_restart_events'][0]['effective_from']=='2024-01-09'
    again,repeated=augment_scopes(result,[candidate()],'2026-12-03T00:00:00+00:00')
    assert not repeated and [len(s['rows']) for s in again]==[1,2,2,1]


def test_future_announcement_cannot_fill_an_earlier_observation():
    c=candidate();c['proposed_events'][0].update(announcement_date='2024-01-06',research_available_from='2024-01-07T00:00:00+08:00')
    scopes=[dict(selector={'trade_date':'2024-01-05'},rows=[],evidence={})]
    result,added=augment_scopes(scopes,[c],'2026-12-02T00:00:00+00:00')
    assert not added and not result[0]['rows']


def test_unavailable_restart_does_not_close_a_pause_retroactively():
    c=candidate();c['proposed_events'][1].update(announcement_date='2024-01-10',research_available_from='2024-01-11T00:00:00+08:00')
    with pytest.raises(ValueError,match='尚不可知'):
        augment_scopes([], [c], '2026-12-02T00:00:00+00:00')
