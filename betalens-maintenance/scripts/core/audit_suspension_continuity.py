"""Read-only, exhaustive daily suspension/resumption and delisting audit.

No source data, reference versions, service state or trading policy is changed.
Private receipts and resumable checkpoints must be outside source repositories.
"""
from argparse import ArgumentParser
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from zoneinfo import ZoneInfo
import json
import time

import numpy as np
import pandas as pd

from betalens.datafeed import Datafeed
from betalens.datafeed.contracts import RESEARCH_AVAILABILITY, digest
from betalens.datafeed.readers import identifier
from betalens.datafeed.reference import _documents
from betalens.datafeed.suspension_daily import market_scopes, matrix_from_scopes
from betalens_db_manager.config import Settings
from audit_trade_status_quotes import connection, save


def log(**values):
    print(json.dumps(values, ensure_ascii=False, default=str), flush=True)


def blocks(positions):
    """Inclusive positions in a trading-day calendar, not natural days."""
    positions = np.asarray(positions, dtype=int)
    if not len(positions):
        return []
    split = np.flatnonzero(np.diff(positions) != 1) + 1
    return [(int(p[0]), int(p[-1])) for p in np.split(positions, split)]


def episodes(full, any_s, resume, quote, lo, hi, terminal=False):
    """Segments anchored by full-day S, bounded by R, real trade, or lifecycle.

    hi is exclusive (delist date or the day following the observation window).
    A positive-volume quote stops a continuation even if an R is much later.
    Full-day S and a quote on the same day remain separate contradictions.
    """
    seeds = np.flatnonzero(full[lo:hi] & ~quote[lo:hi]) + lo
    boundaries = np.flatnonzero((resume | quote)[lo:hi]) + lo
    cursor = lo
    result = []
    for first in seeds:
        if first < cursor:
            continue
        if resume[first]:
            result.append(dict(first=int(first), stop=int(first), boundary='same_day_S_R',
                               missing=[], full_missing=[]))
            cursor = int(first) + 1
            continue
        later = boundaries[boundaries > first]
        stop = int(later[0]) if len(later) else hi
        kind = ('R_and_trade' if resume[stop] and quote[stop] else 'R' if resume[stop]
                else 'trade_without_R') if stop < hi else ('delist' if terminal else 'audit_end')
        missing = blocks(np.flatnonzero(~any_s[first:stop]) + first)
        full_missing = blocks(np.flatnonzero(~full[first:stop]) + first)
        result.append(dict(first=int(first), stop=stop, boundary=kind,
                           missing=missing, full_missing=full_missing))
        cursor = stop
    return result


def csv(path, rows, columns=None):
    pd.DataFrame(rows, columns=columns).to_csv(path, index=False, encoding='utf-8-sig')


def collect(args):
    started = time.time()
    out = args.output / args.backend
    out.mkdir(parents=True, exist_ok=True)
    settings = Settings.from_env(args.env)
    with Datafeed('stock_suspension_intervals_versions', backend=args.backend,
                  db_config=connection(settings, args.backend)) as feed:
        reader = feed._reader
        with reader.snapshot():
            profiles = reader.rows('stock_profile', ['security_code', 'name', 'list_status', 'list_date', 'delist_date'])
            calendar = reader.rows('trade_calendar', ['exchange', 'trade_date', 'is_open'])
            raw = reader.rows('suspension_event', ['security_code', 'trade_date', 'suspend_type',
                'suspend_timing', 'source_name', 'data_quality_status', 'source_record_hash'])
        save(out / 'profiles.json', profiles)
        save(out / 'calendar.json', calendar)
        raw_frame = pd.DataFrame(raw)
        raw_frame.to_csv(out / 'source-events.csv', index=False, encoding='utf-8-sig')
        codes = sorted({r['security_code'] for r in profiles} | {r['security_code'] for r in raw})
        ci = {c: i for i, c in enumerate(codes)}
        days = sorted({str(r['trade_date'])[:10] for r in calendar if r['is_open'] == 1
                       and args.start <= str(r['trade_date'])[:10] <= args.end})
        di = {d: i for i, d in enumerate(days)}
        shape = len(codes), len(days)
        arrays = {k: np.zeros(shape, dtype=bool) for k in
                  ('source_s', 'source_full', 'source_r', 'source_timed',
                   'published_s', 'published_full', 'published_r', 'published_timed',
                   'quote', 'valid_close', 'reference_known')}
        semantic = Counter()
        issues = []
        type_counts, timing_counts = Counter(), Counter()
        for row in raw:
            code, day, typ = row['security_code'], str(row['trade_date'])[:10], row['suspend_type']
            timing = str(row['suspend_timing'] or '').strip()
            semantic[(code, day, typ or '', timing)] += 1
            type_counts[typ] += 1
            timing_counts['full_day_missing_timing' if typ == 'S' and not timing else
                          'timed_S' if typ == 'S' else 'R_missing_timing' if not timing else 'R_timed'] += 1
            if day not in di:
                issues.append(dict(code=code, date=day, kind='outside_open_calendar_or_window', type=typ, timing=timing))
                continue
            pos = ci[code], di[day]
            if typ == 'S':
                arrays['source_s'][pos] = True
                arrays['source_full' if not timing else 'source_timed'][pos] = True
            elif typ == 'R':
                arrays['source_r'][pos] = True
            else:
                issues.append(dict(code=code, date=day, kind='unknown_type', type=typ, timing=timing))
        save(out / 'source-inventory.json', dict(rows=len(raw), codes=len({r['security_code'] for r in raw}),
            types=dict(type_counts), timing=dict(timing_counts),
            semantic_sha256=digest(sorted([list(k) + [v] for k, v in semantic.items()])),
            duplicate_semantic_rows=sum(n-1 for n in semantic.values()),
            quality=dict(Counter(r['data_quality_status'] for r in raw)),
            event_min=str(raw_frame.trade_date.min()), event_max=str(raw_frame.trade_date.max())))
        csv(out / 'source-structural-issues.csv', issues, ['code', 'date', 'kind', 'type', 'timing'])
        del raw, raw_frame
        reference_receipts, additions, manual_events = [], [], []
        for year in sorted({d[:4] for d in days if d >= '2005-01-01'}):
            selected = [d for d in days if d.startswith(year)]
            checkpoint = out / f'reference-{year}.npz'
            receipt = out / f'reference-{year}.json'
            if checkpoint.exists() and receipt.exists():
                data = np.load(checkpoint)
                for key in data.files:
                    arrays[key][:, [di[d] for d in selected]] = data[key]
                item = json.loads(receipt.read_text())
            else:
                tick = time.time()
                with reader.snapshot():
                    scopes = market_scopes(reader, selected)
                    # Calls the business hash, lifecycle, calendar and event validations.
                    status = matrix_from_scopes(scopes, codes, selected)
                arrays['reference_known'][:, [di[d] for d in selected]] = status.notna().to_numpy().T
                heads = {}
                for scope in scopes:
                    day = scope['selector'].get('trade_date')
                    if day in selected and (day not in heads or scope['ingestion_seq'] > heads[day]['ingestion_seq']):
                        heads[day] = scope
                added, manual = [], []
                row_count = 0
                for day, scope in heads.items():
                    evidence, pool = scope['evidence'], scope['_market_evidence']
                    universe = pool[evidence['universe_ref']]
                    aliases = universe.get('aliases', {})
                    if not scope.get('complete') or not evidence.get('event_query_complete'):
                        continue
                    manual.extend(evidence.get('listing_pause_events', []))
                    for row in scope['rows']:
                        code = aliases.get(row['security_code'], row['security_code'])
                        typ = row['suspend_type']
                        row_count += 1
                        if code not in ci:
                            added.append(dict(code=code, date=day, type=typ, reason='reference_only_identity'))
                            continue
                        pos = ci[code], di[day]
                        if typ == 'S':
                            arrays['published_s'][pos] = True
                            full = bool(row.get('is_full_day')) and row.get('parse_status') == 'parsed'
                            arrays['published_full' if full else 'published_timed'][pos] = True
                        elif typ == 'R':
                            arrays['published_r'][pos] = True
                        if not arrays['source_s' if typ == 'S' else 'source_r'][pos]:
                            added.append(dict(code=code, date=day, type=typ, source=row.get('source_name'),
                                endpoint=row.get('source_endpoint'), reason=row.get('parse_reason'),
                                revision_id=scope['revision_id']))
                item = dict(year=year, selected_days=len(selected), head_days=len(heads),
                    source_rows_at_heads=row_count, versions=status.attrs['reference_versions'],
                    additions=added, manual_events=manual, seconds=round(time.time()-tick, 2))
                np.savez_compressed(checkpoint, **{k: arrays[k][:, [di[d] for d in selected]]
                     for k in ('published_s', 'published_full', 'published_r', 'published_timed', 'reference_known')})
                save(receipt, item)
                del scopes, status
            reference_receipts.append({k: v for k, v in item.items() if k not in {'additions', 'manual_events'}})
            additions.extend(item['additions'])
            manual_events.extend(item['manual_events'])
            log(backend=args.backend, phase='reference', year=year, head_days=item['head_days'])
        csv(out / 'published-extra-events.csv', additions)
        save(out / 'manual-events.json', list({digest(e): e for e in manual_events}.values()))
        save(out / 'reference-receipts.json', reference_receipts)
        # Grouped date vectors bound client memory; numeric values never leave the server.
        # This is an observed-trade audit, using accepted research availability, not strict PIT.
        namespace = identifier(reader.namespace)
        table = f'"{namespace}"."market_daily_raw"' if args.backend == 'postgres' else f'`{namespace}`.`market_daily_raw` FINAL'
        bases = sorted(RESEARCH_AVAILABILITY)
        quoted_bases = ','.join("'" + b + "'" for b in bases)
        quote_receipts = []
        for year in sorted({d[:4] for d in days}):
            selected = [d for d in days if d.startswith(year)]
            checkpoint = out / f'quotes-{year}.npz'
            receipt = out / f'quotes-{year}.json'
            if checkpoint.exists() and receipt.exists():
                data = np.load(checkpoint)
                for key in data.files:
                    arrays[key][:, [di[d] for d in selected]] = data[key]
                item = json.loads(receipt.read_text())
            else:
                tick = time.time()
                first, last = selected[0], selected[-1]
                eligibility = ("asset_type='stock' AND data_quality_status IN ('accepted','verified') "
                    f"AND available_at IS NOT NULL AND availability_basis IN ({quoted_bases})")
                if args.backend == 'postgres':
                    sql = (f'SELECT security_code, count(*) AS rows, '
                        'array_agg(trade_date) FILTER (WHERE close>0) AS valid_dates, '
                        'array_agg(trade_date) FILTER (WHERE close>0 AND volume>0) AS trade_dates '
                        f'FROM {table} WHERE trade_date >= %(first)s AND trade_date <= %(last)s '
                        f'AND {eligibility} GROUP BY security_code')
                else:
                    sql = ('SELECT security_code, count() AS rows, '
                        'groupArrayIf(trade_date, close>0) AS valid_dates, '
                        'groupArrayIf(trade_date, close>0 AND volume>0) AS trade_dates '
                        f'FROM {table} WHERE trade_date >= {{first:Date}} AND trade_date <= {{last:Date}} '
                        f'AND {eligibility} GROUP BY security_code')
                with reader.snapshot():
                    groups = reader.execute(sql, dict(first=first, last=last))
                unknown, row_count = [], 0
                for row in groups:
                    code = row['security_code']
                    row_count += int(row['rows'])
                    if code not in ci:
                        unknown.append(dict(code=code, rows=int(row['rows'])))
                        continue
                    for key, field in [('quote', 'trade_dates'), ('valid_close', 'valid_dates')]:
                        positions = [di[str(d)[:10]] for d in (row[field] or []) if str(d)[:10] in di]
                        arrays[key][ci[code], positions] = True
                item = dict(year=year, rows=row_count, unknown_codes=unknown, seconds=round(time.time()-tick, 2))
                np.savez_compressed(checkpoint, **{k: arrays[k][:, [di[d] for d in selected]] for k in ('quote', 'valid_close')})
                save(receipt, item)
            quote_receipts.append(item)
            log(backend=args.backend, phase='quotes', year=year, rows=item['rows'])
        save(out / 'quote-receipts.json', quote_receipts)
        save(out / 'axes.json', dict(codes=codes, days=days, start=args.start, end=args.end))
        np.savez_compressed(out / 'observations.npz', **arrays)
        save(out / 'collection.json', dict(backend=args.backend,
            completed_at=datetime.now(ZoneInfo('Asia/Shanghai')).isoformat(),
            seconds=round(time.time()-started, 2), method='SELECT only; published manifests verified by business reader'))
    identity_evidence(args)
    analyze(out)


def analyze(out):
    axes = json.loads((out / 'axes.json').read_text())
    codes, days = axes['codes'], axes['days']
    ds = np.array(days)
    loaded = np.load(out / 'observations.npz')
    data = {k: loaded[k] for k in loaded.files}
    profiles = {r['security_code']: r for r in json.loads((out / 'profiles.json').read_text())}
    alias_file = out / 'identity-evidence.json'
    aliases = json.loads(alias_file.read_text())['aliases'] if alias_file.exists() else {}
    positions = {code: index for index, code in enumerate(codes)}
    for old, new in aliases.items():
        if old == new or old not in positions or new not in positions:
            continue
        for key in ('source_s', 'source_full', 'source_r', 'source_timed', 'quote', 'valid_close'):
            data[key][positions[new]] |= data[key][positions[old]]
    all_episodes, all_gaps, terminal_rows, event_issues, resume_rows, identity_issues = [], [], [], [], [], []
    source_start = json.loads((out / 'source-inventory.json').read_text())['event_min']
    for ci, code in enumerate(codes):
        if code in aliases and aliases[code] != code:
            continue
        p = profiles.get(code, {})
        if not p:
            for layer in ('source', 'published'):
                mask = data[layer + '_s'][ci] | data[layer + '_r'][ci]
                identity_issues.append(dict(layer=layer, code=code, event_days=int(mask.sum()),
                    first_event=days[np.flatnonzero(mask)[0]] if mask.any() else None,
                    last_event=days[np.flatnonzero(mask)[-1]] if mask.any() else None,
                    reason='no_stock_profile_or_verified_alias; no lifecycle inferred'))
            continue
        listed, delisted = p.get('list_date'), p.get('delist_date')
        lo = int(np.searchsorted(ds, listed or days[0]))
        hi = int(np.searchsorted(ds, delisted)) if delisted else len(days)
        hi = min(hi, len(days))
        quote = data['quote'][ci]
        actual = np.flatnonzero(quote[lo:hi]) + lo
        last_trade = int(actual[-1]) if len(actual) else None
        for layer in ('source', 'published'):
            any_s, full, resume, timed = (data[layer + '_' + k][ci] for k in ('s', 'full', 'r', 'timed'))
            linked_r = set()
            for kind, mask in [('S_without_timing_with_positive_volume', full & quote),
                               ('same_day_S_R', any_s & resume),
                               ('event_outside_listing', (any_s | resume) & ((ds < (listed or days[0])) | (ds >= (delisted or '9999-12-31'))))]:
                for d in np.flatnonzero(mask):
                    event_issues.append(dict(layer=layer, code=code, date=days[d], kind=kind,
                                             current_name=p.get('name'), delist_date=delisted))
            eps = episodes(full, any_s, resume, quote, lo, hi, terminal=bool(delisted and delisted <= days[-1]))
            for index, ep in enumerate(eps):
                first, stop = ep['first'], ep['stop']
                if stop < hi and resume[stop]:
                    linked_r.add(stop)
                if ep['boundary'] == 'same_day_S_R':
                    linked_r.add(first)
                row = dict(layer=layer, code=code, current_name=p.get('name'), episode=index,
                    suspension_start=days[first], last_covered_candidate_day=days[stop-1] if stop > first else days[first],
                    boundary_date=days[stop] if stop < hi else delisted if ep['boundary']=='delist' else None,
                    boundary=ep['boundary'], open_days=max(0, stop-first),
                    S_days=int(any_s[first:stop].sum()), full_S_days=int(full[first:stop].sum()),
                    missing_S_days=sum(b-a+1 for a, b in ep['missing']),
                    missing_full_S_days=sum(b-a+1 for a, b in ep['full_missing']),
                    left_censored=bool(days[first] == source_start and (not listed or listed < source_start)),
                    unknown_reference_days=int((~data['reference_known'][ci, first:stop]).sum()) if layer=='published' else None)
                all_episodes.append(row)
                for a, b in ep['missing']:
                    all_gaps.append(dict(layer=layer, code=code, current_name=p.get('name'), episode=index,
                        gap_start=days[a], gap_end=days[b], open_days=b-a+1,
                        suspension_start=days[first], boundary=row['boundary'], boundary_date=row['boundary_date'],
                        has_valid_close_days=int(data['valid_close'][ci, a:b+1].sum()),
                        unknown_reference_days=int((~data['reference_known'][ci, a:b+1]).sum()) if layer=='published' else None))
            for d in np.flatnonzero(resume[lo:hi]) + lo:
                resume_rows.append(dict(layer=layer, code=code, date=days[d],
                    linkage='full_S_episode' if d in linked_r else 'same_day_timed_S' if timed[d] else 'no_unclosed_full_S_anchor',
                    real_trade_same_day=bool(quote[d])))
            if p.get('list_status') != 'D':
                continue
            start = last_trade + 1 if last_trade is not None else lo
            missing = np.flatnonzero(~any_s[start:hi]) + start
            precision = np.flatnonzero(~full[start:hi]) + start
            fully_in_coverage = bool(delisted and lo < hi and days[start if start < hi else max(lo, hi-1)] >= source_start)
            classification = ('missing_delist_date' if not delisted else 'no_real_trade_observed' if last_trade is None
                else 'no_pre_delist_open_day_gap' if start == hi else 'connected_by_full_S' if not len(precision)
                else 'connected_by_S_with_timing_uncertainty' if not len(missing) else 'pre_delist_gap')
            after_mask = (ds >= (delisted or '9999-12-31'))
            terminal_rows.append(dict(layer=layer, code=code, current_name=p.get('name'),
                list_date=listed, delist_date=delisted, last_real_trade=days[last_trade] if last_trade is not None else None,
                tail_start=days[start] if start < hi else None,
                tail_end=days[hi-1] if hi > start else None, tail_open_days=max(0, hi-start),
                S_days=int(any_s[start:hi].sum()), full_S_days=int(full[start:hi].sum()),
                missing_S_days=len(missing), missing_full_S_days=len(precision),
                gap_intervals=json.dumps([dict(start=days[a], end=days[b], open_days=b-a+1) for a,b in blocks(missing)]),
                classification=classification, terminal_in_source_coverage=fully_in_coverage,
                S_on_or_after_delist=int((any_s & after_mask).sum()),
                real_trade_on_or_after_delist=int((quote & after_mask).sum()),
                post_delist_open_days=int(after_mask.sum()),
                post_delist_reference_known_days=int((data['reference_known'][ci] & after_mask & (ds >= source_start)).sum()) if layer=='published' else None,
                post_delist_reference_unknown_days=int((~data['reference_known'][ci] & after_mask & (ds >= source_start)).sum()) if layer=='published' else None,
                unknown_tail_reference_days=int((~data['reference_known'][ci, start:hi]).sum()) if layer=='published' else None))
    csv(out / 'episodes.csv', all_episodes)
    csv(out / 'continuity-gaps.csv', all_gaps)
    csv(out / 'all-delisted-terminal-coverage.csv', terminal_rows)
    csv(out / 'event-consistency-issues.csv', event_issues)
    csv(out / 'resumption-linkage.csv', resume_rows)
    csv(out / 'unresolved-source-identities.csv', identity_issues)
    summary = dict(backend=out.name, profiles=len(profiles), source_and_profile_code_strings=len(codes),
        canonical_securities_audited=len(profiles), verified_aliases=len(aliases), unresolved_source_identities=identity_issues,
        delisted_profiles=sum(p.get('list_status') == 'D' for p in profiles.values()),
        calendar_start=days[0], calendar_end=days[-1], open_days=len(days), source_start=source_start,
        layers={})
    for layer in ('source', 'published'):
        es = [e for e in all_episodes if e['layer']==layer]
        gs = [e for e in all_gaps if e['layer']==layer]
        ts = [e for e in terminal_rows if e['layer']==layer]
        rs = [e for e in resume_rows if e['layer']==layer]
        summary['layers'][layer] = dict(episodes=len(es), boundaries=dict(Counter(e['boundary'] for e in es)),
            episodes_with_gaps=sum(e['missing_S_days'] > 0 for e in es),
            gap_intervals=len(gs), gap_days=sum(g['open_days'] for g in gs),
            gap_securities=len({g['code'] for g in gs}),
            terminal=dict(Counter(e['classification'] for e in ts)),
            terminal_gap_days=sum(t['missing_S_days'] for t in ts if t['classification']=='pre_delist_gap'),
            event_issues=dict(Counter(e['kind'] for e in event_issues if e['layer']==layer)),
            R_linkage=dict(Counter(e['linkage'] for e in rs)))
    save(out / 'summary.json', summary)
    log(phase='summary', **summary)


def identity_evidence(args):
    """Read one latest verified market scope; never guess a numeric-code mapping."""
    out = args.output / args.backend
    settings = Settings.from_env(args.env)
    with Datafeed('stock_suspension_intervals_versions', backend=args.backend,
                  db_config=connection(settings, args.backend)) as feed:
        with feed._reader.snapshot():
            scopes = market_scopes(feed._reader, [args.end])
            matrix_from_scopes(scopes, ['000001.SZ'], [args.end])
        scope = max((s for s in scopes if s['selector'].get('trade_date')==args.end),
                    key=lambda s: s['ingestion_seq'])
        universe = scope['_market_evidence'][scope['evidence']['universe_ref']]
        save(out / 'identity-evidence.json', dict(aliases=universe.get('aliases', {}),
            unresolved_source_codes=universe.get('unresolved_source_codes', {}),
            revision_id=scope['revision_id'], manifest_hash=scope['_manifest_hash'],
            universe_hash=scope['evidence']['universe_ref']))
        receipts = out / 'reference-receipts.json'
        if receipts.exists():
            expected = dict(v for item in json.loads(receipts.read_text()) for v in item['versions'])
            with feed._reader.snapshot():
                revisions = _documents(feed._reader, 'reference_revision', [('revision_id', 'IN', sorted(expected))])
                events = _documents(feed._reader, 'reference_publication_event', [('revision_id', 'IN', sorted(expected))])
                all_scopes = _documents(feed._reader, 'reference_scope', [('revision_id', 'IN', sorted(expected)), ('module', '=', 'suspension')])
            published = {e['revision_id']:e for e in events if e['event_type']=='publish'}
            revoked = {e['revision_id'] for e in events if e['event_type']=='revoke'}
            profiles = [p for p in json.loads((out / 'profiles.json').read_text()) if p['list_status']=='D']
            conflicts, absent, observations = [], Counter(), 0
            for revision in revisions:
                rid = revision['revision_id']
                assert rid not in revoked and rid in published
                assert revision['manifest_hash'] == expected[rid]
                assert digest(revision) == published[rid]['revision_hash']
                pools = [v for v in revision.get('market_evidence', {}).values() if 'securities' in v]
                assert pools, 'missing archived lifecycle universe'
                for pool in pools:
                    for p in profiles:
                        code = p['security_code']
                        life = pool['securities'].get(pool.get('aliases', {}).get(code, code))
                        observations += 1
                        if life is None:
                            absent[code] += 1
                            continue
                        if any(life.get(k) != p.get(k) for k in ('list_date', 'delist_date')):
                            conflicts.append(dict(code=code, revision_id=rid, lifecycle=life,
                                profile={k:p.get(k) for k in ('list_date','delist_date')}))
            assert len(revisions)==len(expected)
            by_revision = {r['revision_id']:r for r in revisions}
            heads = {}
            for revision in revisions:
                scopes_for_revision = sorted((s for s in all_scopes if s['revision_id']==revision['revision_id']), key=lambda s:s['scope_id'])
                assert digest(dict(revision={k:v for k,v in revision.items() if k!='manifest_hash'},
                                   scopes=scopes_for_revision))==revision['manifest_hash']
                for selected_scope in scopes_for_revision:
                    day = selected_scope['selector'].get('trade_date')
                    old = heads.get(day)
                    if day and (old is None or by_revision[old['revision_id']]['ingestion_seq'] < revision['ingestion_seq']):
                        heads[day]=selected_scope
            axes = json.loads((out / 'axes.json').read_text())
            codes, days = axes['codes'], axes['days']
            data = np.load(out / 'observations.npz')
            known, suspended, valid = (data[k] for k in ('reference_known','published_s','valid_close'))
            results, unexpected = [], []
            for profile in profiles:
                code = profile['security_code']; ci=codes.index(code); counts=Counter()
                for di, day in enumerate(days):
                    if day < max(profile['delist_date'], '2005-01-04'):
                        continue
                    scope = heads.get(day)
                    if not known[ci,di] or scope is None:
                        counts['unknown']+=1
                        continue
                    universe=by_revision[scope['revision_id']]['market_evidence'][scope['evidence']['universe_ref']]
                    life=universe['securities'].get(universe.get('aliases',{}).get(code,code),{})
                    outside=(day < (life.get('list_date') or '9999-12-31') or day >= (life.get('delist_date') or '9999-12-31'))
                    state='outside_listing' if outside else 'S_after_profile_delist' if suspended[ci,di] else 'normal_after_profile_delist' if valid[ci,di] else 'quote_unknown_after_profile_delist'
                    counts[state]+=1
                    if state!='outside_listing':
                        unexpected.append(dict(code=code, date=day, state=state, current_delist_date=profile['delist_date'],
                            reference_delist_date=life.get('delist_date'), reference_list_status=life.get('list_status'), revision_id=scope['revision_id']))
                results.append(dict(code=code,current_delist_date=profile['delist_date'],**dict(counts)))
                if counts.get('unknown'):
                    unexpected.append(dict(code=code,state='unknown_reference_or_identity',
                        current_delist_date=profile['delist_date'],unknown_open_days=counts['unknown']))
            csv(out/'post-delist-status.csv',results)
            csv(out/'post-delist-status-exceptions.csv',unexpected)
            save(out / 'lifecycle-verification.json', dict(verified_revisions=len(revisions),
                delisted_profiles=len(profiles), comparisons=observations,
                conflicting_boundaries=conflicts, absent_identities=dict(absent),
                method='Previously verified manifests; headers rechecked against immutable publish hashes; all archived D boundaries compared with current local profile'))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('--env')
    parser.add_argument('--backend', choices=['postgres', 'clickhouse'])
    parser.add_argument('--start', default='2000-01-03')
    parser.add_argument('--end', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--analyze-only', action='store_true')
    parser.add_argument('--identity-only', action='store_true')
    args = parser.parse_args()
    if args.identity_only:
        identity_evidence(args)
    elif args.analyze_only:
        if args.env:
            identity_evidence(args)
        analyze(args.output / args.backend)
    else:
        if not args.env or not args.backend:
            parser.error('--env and --backend are required for collection')
        collect(args)


if __name__ == '__main__':
    main()
