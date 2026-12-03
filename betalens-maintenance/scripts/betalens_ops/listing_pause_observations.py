"""Appendable daily observations derived from archived official announcements.

The source is explicitly CNINFO, never an invented suspend_d response. Callers
must verify documents and published input scopes before invoking this compiler.
Publication still uses ReferenceStore stage/readback/publish and expected heads.
"""
from copy import deepcopy
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import re

from betalens_db_manager.util import digest, dumps

POLICY = 'official-listing-pause-observations-v1'


def checked_events(candidate):
    start, restart = candidate['proposed_events']
    if (start['event_type'], restart['event_type']) != ('listing_paused', 'delisting_period_trading_started'):
        raise ValueError('必须提供暂停上市及后续交易安排公告')
    if start['effective_from'] >= restart['effective_from']:
        raise ValueError('暂停上市区间无效')
    for event in (start, restart):
        if not re.fullmatch(r'[0-9a-f]{64}', event['document_sha256']):
            raise ValueError('官方公告哈希无效')
        if not event['source_url'].startswith('https://static.cninfo.com.cn/finalpage/'):
            raise ValueError('官方公告来源无效')
        announced = datetime.fromisoformat(event['announcement_date']).date()
        assumed = datetime.combine(announced + timedelta(days=1), datetime.min.time(), ZoneInfo('Asia/Shanghai'))
        if datetime.fromisoformat(event['research_available_from']) != assumed:
            raise ValueError('研究可得时间须为公告自然日次日')
    if restart['research_available_from'][:10] > restart['effective_from']:
        raise ValueError('交易恢复边界尚不可知，不能提前截断暂停上市')
    event = {k: start[k] for k in ('event_type', 'effective_from', 'announcement_date',
                                  'research_available_from', 'document_sha256', 'source_url')}
    event['code'] = candidate['stock']
    return event, restart


def augment_scopes(scopes, candidates, downloaded_at):
    events = [checked_events(c) for c in candidates]
    result, added = [], []
    for source in scopes:
        scope = deepcopy(source)
        day = scope['selector']['trade_date']
        scope_events = {digest(e): e for e in scope['evidence'].get('listing_pause_events', [])}
        for event, restart in events:
            if not event['effective_from'] <= day <= restart['effective_from']:
                continue
            if event['research_available_from'][:10] > day:
                continue
            scope_events[digest(event)] = event
            if day == restart['effective_from']:
                restart_event = {
                    'code': event['code'], **{k: restart[k] for k in ('event_type', 'effective_from',
                        'research_available_from', 'document_sha256', 'source_url')}}
                restarts = scope['evidence'].setdefault('listing_restart_events', [])
                if restart_event not in restarts:
                    restarts.append(restart_event)
                continue
            record = {'observation_kind': POLICY, 'security_code': event['code'], 'trade_date': day,
                      'listing_pause_event': event}
            record_id = digest(record)
            if any(r.get('record_id') == record_id for r in scope['rows']):
                continue
            start = datetime.fromisoformat(day).replace(tzinfo=ZoneInfo('Asia/Shanghai'))
            row = {'record_id': record_id, 'security_code': event['code'], 'trade_date': day,
                   'suspend_type': 'S', 'raw_timing': None, 'start_at': start.isoformat(),
                   'end_at': (start + timedelta(days=1)).isoformat(), 'is_full_day': 1,
                   'time_precision': 'day', 'parse_status': 'parsed',
                   'parse_reason': 'official_listing_pause_observation',
                   'raw_record': dumps(record), 'event_date': day,
                   'available_at': None, 'availability_basis': 'announcement_next_calendar_day_assumed',
                   'downloaded_at': downloaded_at, 'source_name': 'cninfo', 'source_id': 'cninfo_official',
                   'source_endpoint': 'official_announcement_listing_pause', 'source_row_no': 1,
                   'source_record_hash': digest(record), 'mapping_version': POLICY,
                   'data_quality_status': 'verified'}
            scope['rows'].append(row)
            added.append({'code': event['code'], 'date': day, 'record_id': record_id})
        if scope_events:
            scope['evidence']['listing_pause_events'] = list(scope_events.values())
            scope['evidence']['listing_pause_observation_policy'] = POLICY
        # Target-generated fields must be recreated for a new immutable revision.
        for key in ('revision_id', 'ingestion_seq', '_manifest_hash', '_market_evidence',
                    'row_count', 'key_hash', 'content_hash', 'selector_hash'):
            scope.pop(key, None)
        for row in scope['rows']:
            row.pop('module', None)
            for key in ('revision_id', 'scope_id', 'import_task_id', 'attempt_id', 'ingestion_seq', 'ingested_at'):
                row.pop(key, None)
        result.append(scope)
    return result, added
