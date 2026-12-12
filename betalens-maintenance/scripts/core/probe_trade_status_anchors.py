"""Read-only Tushare queries before and after unresolved trade-status days."""
from argparse import ArgumentParser
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path
import gzip
import json
import time

import requests

from betalens_db_manager.config import Settings
from betalens_db_manager.util import atomic_json, now


FIELDS = {
    'suspend_d': ['ts_code', 'trade_date', 'suspend_timing', 'suspend_type'],
    'daily': ['ts_code', 'trade_date', 'open', 'close', 'vol', 'amount'],
    'suspend': [],  # Retain the legacy endpoint's complete field contract, if available.
    'stock_basic': ['ts_code', 'symbol', 'name', 'list_status', 'list_date', 'delist_date'],
    'trade_cal': ['exchange', 'cal_date', 'is_open', 'pretrade_date'],
    'adj_factor': ['ts_code', 'trade_date', 'adj_factor'],
}
CAP = 5000


def identity(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def records(response):
    if response.get('code') != 0:
        raise ValueError('source_code_' + str(response.get('code')) + ': ' + str(response.get('msg')))
    data = response['data']; fields = data['fields']; items = data['items']
    if len(set(fields)) != len(fields) or any(len(row) != len(fields) for row in items):
        raise ValueError('source field or row width mismatch')
    return [dict(zip(fields, row)) for row in items]


def validate(endpoint, params, rows):
    for row in rows:
        if params.get('ts_code') and row.get('ts_code') != params['ts_code']:
            raise ValueError('source ignored security filter')
        if endpoint in {'suspend_d', 'daily', 'adj_factor'}:
            day = row.get('trade_date')
            if not isinstance(day, str) or len(day) != 8 or not day.isdigit():
                raise ValueError('invalid source date')
            if not params.get('start_date', '00000000') <= day <= params.get('end_date', '99999999'):
                raise ValueError('source ignored date bounds')
            if params.get('trade_date') and day != params['trade_date']:
                raise ValueError('source ignored exact date')
        if endpoint == 'suspend_d' and row.get('suspend_type') not in {'S', 'R'}:
            raise ValueError('invalid suspension type')
        if endpoint == 'trade_cal':
            if row.get('exchange') != params.get('exchange'):
                raise ValueError('source ignored exchange filter')
            if not params['start_date'] <= row.get('cal_date', '') <= params['end_date']:
                raise ValueError('source ignored calendar date bounds')
            if row.get('is_open') not in {0, 1}:
                raise ValueError('invalid calendar open flag')
        if endpoint == 'suspend':
            for field in ('suspend_date', 'resume_date'):
                if params.get(field) and row.get(field) != params[field]:
                    raise ValueError('source ignored legacy date filter')


class Client:
    def __init__(self, settings, output):
        self.settings = settings; self.output = output
        self.http = requests.Session(); self.next = 0.0
        self.rate = min(settings.requests_per_minute, 120)
        self.calls = 0

    def fetch(self, endpoint, params):
        fields = FIELDS[endpoint]
        rid = identity(dict(endpoint=endpoint, params=params, fields=fields))
        archive = self.output / 'responses' / (rid + '.json.gz')
        meta = archive.with_suffix('.meta.json')
        if archive.exists() and meta.exists():
            raw = gzip.decompress(archive.read_bytes()); receipt = json.loads(meta.read_text())
            if sha256(raw).hexdigest() != receipt['sha256']:
                raise ValueError('archived response hash mismatch')
        else:
            for attempt in range(4):
                time.sleep(max(0, self.next - time.monotonic()))
                self.next = time.monotonic() + 60 / self.rate
                try:
                    response = self.http.post('https://api.tushare.pro', json=dict(
                        api_name=endpoint, token=self.settings.token, params=params, fields=','.join(fields)),
                        timeout=(10, 45), allow_redirects=False)
                    self.calls += 1
                    if response.status_code in {429, 500, 502, 503, 504}:
                        raise RuntimeError('retryable_http_' + str(response.status_code))
                    if response.status_code != 200:
                        raise ValueError('source_http_' + str(response.status_code))
                    raw = response.content
                    if self.settings.token.encode() in raw:
                        raise ValueError('source echoed credential; response not archived')
                    decoded = json.loads(raw)
                    message = str(decoded.get('msg') or '')
                    if decoded.get('code') != 0 and any(w in message for w in ('每分钟', '频率', '每分')):
                        self.next = time.monotonic() + 60
                        raise RuntimeError('source_rate_limited')
                    break
                except (requests.RequestException, RuntimeError):
                    if attempt == 3: raise RuntimeError('source transport failed after retries') from None
                    time.sleep(min(2 ** attempt, 8))
            receipt = dict(request_id=rid, endpoint=endpoint, parameters=params, fields=fields,
                           fetched_at=now(), sha256=sha256(raw).hexdigest())
            archive.parent.mkdir(parents=True, exist_ok=True)
            archive.write_bytes(gzip.compress(raw)); atomic_json(meta, receipt)
        decoded = json.loads(raw); rows = records(decoded)
        if fields and set(decoded['data']['fields']) != set(fields):
            raise ValueError('source field contract changed')
        validate(endpoint, params, rows)
        return rows, receipt


def key(endpoint, row):
    if endpoint == 'suspend_d':
        return row['ts_code'], row['trade_date'], row['suspend_type'], row.get('suspend_timing') or ''
    if endpoint in {'daily', 'adj_factor'}: return row['ts_code'], row['trade_date']
    if endpoint == 'trade_cal': return row['exchange'], row['cal_date']
    return identity(row)


def acquire(client, endpoint, params):
    rows = []; chain = []; seen = set(); offset = 0
    while True:
        page, receipt = client.fetch(endpoint, {**params, 'limit': CAP, 'offset': offset})
        chain.append(receipt)
        keys = [key(endpoint, row) for row in page]
        if len(set(keys)) != len(keys) or seen.intersection(keys):
            raise ValueError('source pagination duplicated rows or ignored offset')
        rows.extend(page); seen.update(keys); offset += len(page)
        if not page: return rows, chain
        if len(page) >= CAP:
            if endpoint not in {'daily', 'suspend_d'}:
                raise ValueError('legacy response saturated; completeness unproven')
            first = date.fromisoformat(params['start_date']); last = date.fromisoformat(params['end_date'])
            if first == last: raise ValueError('single date response saturated')
            middle = first + (last - first) // 2
            left, a = acquire(client, endpoint, {**params, 'end_date': middle.strftime('%Y%m%d')})
            right, b = acquire(client, endpoint, {**params, 'start_date': (middle + timedelta(days=1)).strftime('%Y%m%d')})
            return left + right, chain + a + b
        if offset > 100000: raise ValueError('unbounded source pagination')


def edges(events, quotes, first, last):
    first = first.replace('-', ''); last = last.replace('-', '')
    events = sorted(events, key=lambda r: (r['trade_date'], r['suspend_type']))
    real = sorted((r for r in quotes if r.get('close') and r['close'] > 0
                   and r.get('vol') and r['vol'] > 0), key=lambda r: r['trade_date'])
    return dict(last_events_before=[r for r in events if r['trade_date'] < first][-8:],
                events_within=[r for r in events if first <= r['trade_date'] <= last],
                first_events_after=[r for r in events if r['trade_date'] > last][:8],
                last_real_trade_before=next((r for r in reversed(real) if r['trade_date'] < first), None),
                real_trades_within=[r for r in real if first <= r['trade_date'] <= last],
                first_real_trade_after=next((r for r in real if r['trade_date'] > last), None))


def main():
    p = ArgumentParser(description=__doc__)
    p.add_argument('--env', required=True); p.add_argument('--inventory', type=Path, required=True)
    p.add_argument('--output', type=Path, required=True)
    p.add_argument('--history-start', default='1990-01-01'); p.add_argument('--through', required=True)
    p.add_argument('--aliases', nargs='*', default=[])
    p.add_argument('--request-plan', type=Path, help='Optional explicit read-only endpoint/date cross-checks')
    args = p.parse_args(); args.output.mkdir(parents=True, exist_ok=True)
    settings = Settings.from_env(args.env); client = Client(settings, args.output)
    unknown = json.loads(args.inventory.read_text())['targets']['postgres']['unknown']
    codes = {r['security_code']: r for r in unknown}
    aliases = {}
    for item in args.aliases:
        original, candidate = item.split('=', 1)
        if original not in codes: raise ValueError('alias has no inspected security')
        aliases[candidate] = original
    for candidate, original in aliases.items():
        codes[candidate] = {**codes[original], 'security_code': candidate, 'alias_candidate_for': original}
    plan = dict(created_at=now(), history_start=args.history_start, through=args.through,
                inspected=list(codes.values()), database_mutations=0,
                alias_policy='query candidates independently; do not equate securities or rewrite source codes')
    atomic_json(args.output / 'plan.json', plan)
    results = []; legacy_error = None
    for code, gap in codes.items():
        result = dict(security_code=code, gap=gap, queries={})
        for endpoint in ('suspend_d', 'daily', 'suspend'):
            if endpoint == 'suspend' and legacy_error:
                result['queries'][endpoint] = dict(complete=False, skipped_after_endpoint_error=legacy_error)
                continue
            params = dict(ts_code=code)
            if endpoint != 'suspend':
                last = args.through if endpoint == 'suspend_d' else min(args.through,
                    str(date.fromisoformat(gap['last_date']) + timedelta(days=120)))
                params.update(start_date=args.history_start.replace('-', ''), end_date=last.replace('-', ''))
            try:
                rows, chain = acquire(client, endpoint, params)
                result['queries'][endpoint] = dict(complete=True, rows=rows, chain=chain, parameters=params)
                print(json.dumps(dict(code=code, endpoint=endpoint, rows=len(rows), complete=True)), flush=True)
            except Exception as exc:
                message = str(exc).replace(settings.token, '[redacted]')
                result['queries'][endpoint] = dict(complete=False, error=message, parameters=params)
                if endpoint == 'suspend': legacy_error = message
                print(json.dumps(dict(code=code, endpoint=endpoint, error=message)), flush=True)
        event = result['queries']['suspend_d']; quote = result['queries']['daily']
        if event.get('complete') and quote.get('complete'):
            result['edges'] = edges(event['rows'], quote['rows'], gap['first_date'], gap['last_date'])
        atomic_json(args.output / (code + '.json'), result); results.append(result)
    probes = []
    if args.request_plan:
        for request in json.loads(args.request_plan.read_text()):
            name = request['name']; endpoint = request['endpoint']; params = request['parameters']
            if not name or any(c not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_' for c in name):
                raise ValueError('invalid explicit request name')
            if endpoint not in FIELDS: raise ValueError('unsupported read-only endpoint')
            probe = dict(name=name, endpoint=endpoint, parameters=params)
            try:
                rows, chain = acquire(client, endpoint, params)
                probe.update(complete=True, rows=rows, chain=chain)
            except Exception as exc:
                probe.update(complete=False, error=str(exc).replace(settings.token, '[redacted]'))
            atomic_json(args.output / ('probe-' + name + '.json'), probe)
            probes.append({k:v for k,v in probe.items() if k not in {'rows','chain'}})
            print(json.dumps({**probes[-1], 'rows':len(probe.get('rows',[]))}, ensure_ascii=False), flush=True)
    summary = dict(finished_at=now(), database_mutations=0, http_calls_this_execution=client.calls, probes=probes,
                   results=[{**r, 'queries':{k:{kk:vv for kk,vv in v.items() if kk not in {'rows','chain'}}
                                           for k,v in r['queries'].items()}} for r in results])
    atomic_json(args.output / 'summary.json', summary)


if __name__ == '__main__': main()
