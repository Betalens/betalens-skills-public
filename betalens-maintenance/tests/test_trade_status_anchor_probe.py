from copy import deepcopy
import pytest
from core import probe_trade_status_anchors as probe


class Client:
    def __init__(self, ignore_offset=False): self.calls = []; self.ignore_offset = ignore_offset
    def fetch(self, endpoint, params):
        self.calls.append(params)
        row = dict(ts_code='000001.SZ', trade_date='20041231', suspend_type='S', suspend_timing=None)
        return ([row] if params['offset'] == 0 or self.ignore_offset else []), deepcopy(params)


def test_short_page_is_drained_to_empty():
    client = Client()
    rows, receipts = probe.acquire(client, 'suspend_d', dict(ts_code='000001.SZ'))
    assert len(rows) == 1 and [r['offset'] for r in receipts] == [0, 1]


def test_ignored_offset_is_rejected():
    with pytest.raises(ValueError, match='pagination'):
        probe.acquire(Client(True), 'suspend_d', {})


def test_response_date_and_code_filters_are_checked():
    row = dict(ts_code='000001.SZ', trade_date='20041231', suspend_type='S')
    with pytest.raises(ValueError, match='date bounds'):
        probe.validate('suspend_d', dict(start_date='20050101'), [row])
    with pytest.raises(ValueError, match='security filter'):
        probe.validate('daily', dict(ts_code='000002.SZ'), [row])


def test_future_events_do_not_become_past_anchors():
    rows = [dict(ts_code='000001.SZ', trade_date='20041231', suspend_type='S'),
            dict(ts_code='000001.SZ', trade_date='20050106', suspend_type='R')]
    result = probe.edges(rows, [], '2005-01-04', '2005-01-05')
    assert result['last_events_before'] == rows[:1]
    assert result['events_within'] == []
    assert result['first_events_after'] == rows[1:]


def test_legacy_exact_date_filters_cannot_be_silently_ignored():
    with pytest.raises(ValueError, match='legacy date filter'):
        probe.validate('suspend', dict(suspend_date='20051206'),
                       [dict(ts_code='000803.SZ', suspend_date='20060418')])


def test_saturated_history_is_split_without_losing_boundary_days(monkeypatch):
    monkeypatch.setattr(probe, 'CAP', 2)
    source = [dict(ts_code='000001.SZ', trade_date=day, suspend_type='S')
              for day in ['20041230', '20041231', '20050104']]
    class PagedClient:
        def fetch(self, endpoint, params):
            selected = [r for r in source if params['start_date'] <= r['trade_date'] <= params['end_date']]
            return selected[params['offset']:params['offset'] + 2], deepcopy(params)
    rows, receipts = probe.acquire(PagedClient(), 'suspend_d',
                                  dict(start_date='20041230', end_date='20050104'))
    assert rows == source
    assert any(r['start_date'] != '20041230' for r in receipts)
