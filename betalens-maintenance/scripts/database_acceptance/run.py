"""Resumable real-database factor acceptance; no fixtures or API substitutions."""
from __future__ import annotations
import argparse
from collections import Counter, deque
import copy
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from threading import Event, Lock
import time
from zoneinfo import ZoneInfo

import yaml

from common import Database, DEFAULT_ENV, FACTOR_ROOT, WORKSPACE, digest, process_alive, process_identity, source_hash, versions, write_json


GIB = 1024**3
LOG_LOCK = Lock()


def now():
    return datetime.now(ZoneInfo('Asia/Shanghai')).isoformat(timespec='seconds')


def log(message):
    with LOG_LOCK:
        print(f'[{now()}] {message}', flush=True)


def available_gib():
    available = next(int(line.split()[1]) * 1024 for line in Path('/proc/meminfo').read_text().splitlines()
                     if line.startswith('MemAvailable:'))
    # A finite cgroup limit can be lower than the host's reported available RAM.
    limit = Path('/sys/fs/cgroup/memory.max')
    if limit.is_file() and (value := limit.read_text().strip()) != 'max':
        available = min(available, max(0, int(value) - int(limit.with_name('memory.current').read_text())))
    return available / GIB


def stop_worker(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def case_id(case, backend):
    return (case['factor'] + ':' + case.get('variant', 'baseline') + ':' + backend).replace(':', '__')


def data_snapshot(db, backends, index_codes):
    tables = ('index_membership', 'market_daily_post_adjusted', 'market_daily_raw',
              'stock_profile', 'security_industry_membership', 'industry_scheme_dim', 'trade_calendar')
    snapshots = {}
    if 'clickhouse' in backends:
        log('preflight: reading ClickHouse fingerprint')
        dbname = f'`{db.database}`'
        if not all(re.fullmatch(r'[A-Za-z0-9_.-]+', code) for code in index_codes):
            raise ValueError('Invalid index code in factor catalog')
        index_filter = ','.join(f"'{code}'" for code in sorted(index_codes))
        snapshots['clickhouse'] = {
            'reference_revision': db.ch(f'SELECT revision_id,manifest_hash FROM {dbname}.reference_revision FINAL ORDER BY revision_id'),
            'reference_publication_event': db.ch(f'SELECT event_id,event_type,revision_id FROM {dbname}.reference_publication_event FINAL ORDER BY event_id'),
            'index_membership': db.ch(f'SELECT index_code,max(ingested_at) AS last,count() AS rows,countIf(snapshot_complete=1) AS complete FROM {dbname}.index_membership FINAL WHERE index_code IN ({index_filter}) GROUP BY index_code ORDER BY index_code') if index_filter else [],
        }
        for table in tables[1:]:
            snapshots['clickhouse'][table] = db.ch(f'SELECT count() AS rows,max(ingested_at) AS last FROM {dbname}.`{table}` FINAL')
    if 'postgres' in backends:
        log('preflight: reading PostgreSQL fingerprint')
        schema = f'"{db.schema}"'
        snapshots['postgres'] = {
            'reference_revision': db.pg(f'SELECT revision_id,manifest_hash FROM {schema}.reference_revision ORDER BY revision_id'),
            'reference_publication_event': db.pg(f'SELECT event_id,event_type,revision_id FROM {schema}.reference_publication_event ORDER BY event_id'),
        }
        for table in tables:
            columns = [r['column_name'] for r in db.pg(
                'SELECT column_name FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position',
                (db.schema, table))]
            if not columns:
                raise RuntimeError(f'PostgreSQL preflight: missing {table}')
            latest = db.pg(f'SELECT max(ingested_at) AS last FROM {schema}."{table}"') if 'ingested_at' in columns else None
            snapshots['postgres'][table] = {'columns': columns, 'latest': latest}
    return snapshots


def catalog():
    found = []
    for path in sorted(FACTOR_ROOT.glob('*/*/factor_*.yaml')):
        if not (path.parent.parent / ('class_' + path.parent.parent.name + '.yaml')).exists():
            continue
        config = yaml.safe_load(path.read_text())
        found.append({'factor': config['meta']['class'] + ':' + config['meta']['name'],
                      'source_config': str(path.relative_to(FACTOR_ROOT)),
                      'script': str(path.with_suffix('.py').relative_to(FACTOR_ROOT)), 'config': config})
    return found


def baseline(entry, start, end):
    case = copy.deepcopy(entry)
    config = case['config']
    config['run'].update(start_date=start, end_date=end, include_profiling=False,
                         dump_excel=False, report_html=False, verbose=True)
    config['experiment_export'] = {'enabled': False, 'store_path': '${BETALENS_RUNTIME_DIR}/acceptance-unused.lmdb'}
    weight = config['weight']
    if config['meta'].get('strategy_type') != 'timing' and weight['mode'] == 'freeplay' and not (weight.get('long_groups') or weight.get('short_groups')):
        case['original_config_issue'] = 'empty_freeplay_groups'
        weight.update(long_groups='max', short_groups=None)
    return case


def matrix(entries, start='2024-01-01', end='2025-12-31'):
    lookup = {e['config']['meta']['name']: e for e in entries}
    result = []
    def add(name, factor='RANDOM', **sections):
        case = baseline(lookup[factor], start, end)
        case['variant'] = name
        for section, changes in sections.items():
            case['config'][section].update(changes)
        result.append(case)
        return case
    for method in ['none', 'mad', 'percentile', 'std']:
        add('winsorize_' + method, factor_spec={'winsorize_method': method, 'winsorize_n': 3.0})
    for method in ['none', 'zscore', 'rank', 'minmax']:
        add('standardize_' + method, factor_spec={'standardize_method': method})
    for industry, mktcap in [(False, False), (True, False), (False, True), (True, True)]:
        add(f'neutralize_{industry}_{mktcap}', factor_spec={'neutralize': True, 'use_industry': industry, 'use_mktcap': mktcap})
    add('neutralize_off', factor_spec={'neutralize': False, 'use_industry': True, 'use_mktcap': True})
    for scheme in ['SW2014', 'SW2021', 'CITICS']:
        for level in [1, 2, 3]:
            add(f'industry_{scheme}_{level}', factor_spec={'neutralize': True, 'use_industry': True,
                                                          'industry_scheme': {'scheme_code': scheme, 'level': level}})
    for grouping in ['equal_count', 'value']:
        add('grouping_' + grouping, run={'grouping_mode': grouping})
    for number in [5, 20]:
        add('quantiles_' + str(number), run={'n_quantiles': number})
    for direction in ['positive', 'negative']:
        add('direction_' + direction, factor_spec={'direction': direction})
    for name, long, short in [('long_only', 'max', None), ('short_only', None, 'min'), ('freeplay_both', 'max', 'min')]:
        add(name, weight={'mode': 'freeplay', 'long_groups': long, 'short_groups': short})
    add('custom_group_weights', weight={'mode': 'freeplay', 'long_groups': [18, 19], 'short_groups': [0, 1],
                                        'group_weights': {'long': {18: 1, 19: 3}, 'short': {0: 3, 1: 1}}})
    for order in ['asc', 'desc']:
        add('intra_group_' + order, weight={'mode': 'freeplay', 'long_groups': 'max', 'short_groups': 'min',
            'intra_group_allocation': {'long': {'max': {'method': 'factor_value', 'metric': 'RANDOM', 'order': order}},
                                       'short': {'min': {'method': 'factor_value', 'metric': 'RANDOM', 'order': order}}}})
    add('static_universe', factor_spec={'index_code': None},
        run={'universe': ['000001.SZ', '600000.SH', '300750.SZ'], 'n_quantiles': 3})
    for period in ['D', 'W', 'M', 'Q', 'H', 'Y']:
        add('frequency_' + period, run={'rebal_freq': period})
    for mask in [True, False]:
        add('mask_' + str(mask), factor_spec={'mask_inputs_by_pit': mask})
    add('warmup_auto', run={'warmup_days': None})
    add('warmup_explicit', run={'warmup_days': 400})
    for metric in ['open', 'close']:
        add('execution_' + metric, factor_spec={'backtest_metric': metric})
    add('price_time_map', run={'price_time_map': {'close': '15:00:00'}})
    for name, risk in [('off', None), ('stop', {'stop_loss': .05}), ('take', {'take_profit': .10}),
                       ('both', {'stop_loss': .05, 'take_profit': .10})]:
        add('risk_' + name, run={'risk': risk})
    add('fees_off', run={'ftc': 0.0, 'ptc': 0.0})
    add('fees_on', run={'ftc': 5.0, 'ptc': .001})
    for method in ['threshold', 'rolling_z', 'event_history']:
        signal = {'method': method, 'side': 'long', 'max_weight': 1.0, 'operator': 'gt'}
        signal.update({'threshold': 0} if method == 'threshold' else {'window': 120, 'sigma': 1.0} if method == 'rolling_z' else
                      {'threshold': 0, 'history_window': 20, 'duration_quantile': .5, 'exit_wait_quantile': .5})
        entry = lookup['ALPHA1_timing']
        params = copy.deepcopy(entry['config']['factor_spec']['compute_kwargs'])
        params['signal_weight'] = signal
        add('timing_' + method, 'ALPHA1_timing', factor_spec={'compute_kwargs': params})
    for side in ['long', 'short']:
        params = copy.deepcopy(lookup['ALPHA1_timing']['config']['factor_spec']['compute_kwargs'])
        params['signal_weight'].update(side=side, max_weight=.5)
        add('timing_side_' + side, 'ALPHA1_timing', factor_spec={'compute_kwargs': params})
    for enabled in [False, True]:
        params = copy.deepcopy(lookup['ALPHA1_timing']['config']['factor_spec']['compute_kwargs'])
        params['signal_weight']['state'] = {'enabled': enabled, 'mode': 'stateful'}
        add('timing_state_' + str(enabled), 'ALPHA1_timing', factor_spec={'compute_kwargs': params})
    for distribution in ['uniform', 'normal', 'poisson', 'exponential', 'lognormal', 'beta', 'student_t']:
        params = copy.deepcopy(lookup['RANDOM']['config']['factor_spec']['compute_kwargs'])
        params['distribution'] = distribution
        add('distribution_' + distribution, factor_spec={'compute_kwargs': params})
    for enabled in [False, True]:
        c = add('profiling_' + str(enabled), run={'include_profiling': enabled})
        c['expect_profiling'] = enabled
        add('excel_' + str(enabled), run={'dump_excel': enabled})
        c = add('export_' + str(enabled), experiment_export={'enabled': enabled})
        c['expect_export'] = enabled
        add('html_' + str(enabled), run={'report_html': enabled})
    for factor in ['ALPHA48', 'ALPHA58', 'ALPHA63', 'ALPHA56']:
        add('formula_inputs_' + factor, factor)
    for enabled in [False, True]:
        add('pretom_' + str(enabled), 'DISP', run={'pretom_only': enabled})
    add('benchmark_off', run={'benchmark_code': None, 'initial_amount': 20000000})
    return result


def run(args, state=None):
    args.start = args.start or ('2005-01-04' if args.phase == 'baseline' else '2024-01-01')
    args.end = args.end or ('2026-11-06' if args.phase == 'baseline' else '2025-12-31')
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=True)
    import betalens
    import factor_runtime
    from factor_runtime.compat import require_runtime_contract
    from factor_runtime.execution import validate_factor_config
    from betalens.factor.config import factor_spec_options, run_parameters

    if (Path(betalens.__file__).resolve().parent != WORKSPACE / 'betalens' / 'betalens'
            or Path(factor_runtime.__file__).resolve().parent != FACTOR_ROOT / 'factor_runtime'):
        raise RuntimeError('Use the workspace factor .venv with the workspace core and factor runtime installed in editable mode')
    require_runtime_contract()
    log('preflight: local API contract passed; checking factor catalog')
    entries = catalog()
    write_json(root / 'factor-catalog.json', [{k: v for k, v in e.items() if k != 'config'} for e in entries])
    checks = []
    for entry in entries:
        check = {'factor': entry['factor'], 'source_config': entry['source_config']}
        try:
            validate_factor_config(entry['config'])
            run_parameters(entry['config'], FACTOR_ROOT / entry['source_config'])
            factor_spec_options(entry['config'], FACTOR_ROOT / entry['source_config'])
            check['status'] = 'passed'
        except Exception as exc:
            check.update(status='expected_rejection' if 'freeplay' in str(exc) else 'failed',
                         error_type=type(exc).__name__, error=str(exc))
        checks.append(check)
    write_json(root / 'original-config-checks.json', checks)
    cases = [baseline(e, args.start, args.end) for e in entries] if args.phase == 'baseline' else matrix(entries, args.start, args.end)
    if args.factor:
        cases = [c for c in cases if c['config']['meta']['name'] in args.factor]
    if args.variants:
        cases = [c for c in cases if c.get('variant', 'baseline') in args.variants]
    if args.phase == 'baseline':
        # Single-security histories finish first, while every cross-sectional
        # configuration retains its original formula and full requested range.
        cases.sort(key=lambda c: (c['config']['meta'].get('strategy_type') != 'timing', c['factor']))
    jobs = [(case, backend) for case in cases for backend in args.backends]
    manifest = [{'case_id': case_id(case, backend), 'factor': case['factor'], 'backend': backend,
                 'variant': case.get('variant', 'baseline'), 'requested_start': args.start, 'requested_end': args.end}
                for case, backend in jobs]
    known = {item['case_id'] for item in manifest}
    if len(known) != len(manifest):
        raise ValueError('The catalog or backend list contains duplicate case IDs')
    if args.case_id:
        selected = set(args.case_id)
        if unknown := selected - known:
            raise ValueError(f'Unknown --case-id: {", ".join(sorted(unknown))}')
        jobs = [(case, backend) for case, backend in jobs if case_id(case, backend) in selected]
    if not jobs:
        raise ValueError('No matching factor cases')
    for case, _ in jobs:
        path = FACTOR_ROOT / case['source_config']
        if not (FACTOR_ROOT / case['script']).is_file():
            raise ValueError(f'Missing factor script: {case["script"]}')
        validate_factor_config(case['config'])
        run_parameters(case['config'], path)
        factor_spec_options(case['config'], path)
    code_hash = source_hash()
    log(f'preflight: selected {len(jobs)}/{len(manifest)} cases; fingerprinting {", ".join(args.backends)}')
    db = Database(args.env)
    index_codes = {str(code) for case, _ in jobs if (code := case['config']['factor_spec'].get('index_code'))}
    snapshot = data_snapshot(db, args.backends, index_codes)
    data_hash = digest(snapshot)
    if source_hash() != code_hash:
        raise RuntimeError('Computation source changed during preflight')
    write_json(root / 'freeze.json', {'versions': versions(), 'source_hash': code_hash, 'data_hash': data_hash,
                                     'data_snapshot': snapshot, 'requested_start': args.start, 'requested_end': args.end})
    write_json(root / (args.phase + '-manifest.json'), manifest)
    if args.prepare_only:
        log(f'prepared: {len(jobs)} selected; source={code_hash[:12]} data={data_hash[:12]}')
        return jobs
    all_results = []
    summary_path = root / (args.phase + ('-selected-results.json' if args.case_id else '-results.json'))
    stop = Event()
    counts = Counter()

    def execute_case(job, cancel):
        case, backend = job
        if source_hash() != code_hash:
            write_json(root / 'interruption.json', {'reason': 'computation_source_changed', 'source_hash': code_hash})
            raise RuntimeError('Computation source changed; resume with a fresh source signature')
        case = copy.deepcopy(case)
        ident = case_id(case, backend)
        directory = root / args.phase / ident
        directory.mkdir(parents=True, exist_ok=True)
        case.update(case_id=ident, backend=backend)
        case['config']['run']['output_dir'] = str(directory / 'artifacts')
        case['config']['experiment_export']['store_path'] = str(directory / 'experiments.lmdb')
        signature = digest({'config': case['config'], 'source_hash': code_hash, 'data_hash': data_hash})
        old_case = directory / 'case.json'
        result_path = directory / 'result.json'
        if args.resume and old_case.exists() and result_path.exists():
            old = json.loads(old_case.read_text())
            result = json.loads(result_path.read_text())
            if old.get('signature') == signature and (result['status'] == 'passed'
                                                       or (args.skip_failed and result['status'] == 'failed')):
                return result, True
        if old_case.exists() and (result_path.exists() or (directory / 'run.log').exists()):
            previous = root / 'attempts' / ident / datetime.now(ZoneInfo('Asia/Shanghai')).strftime('%Y%m%dT%H%M%S%f')
            previous.parent.mkdir(parents=True, exist_ok=True)
            directory.rename(previous)
            directory.mkdir(parents=True)
        case['signature'] = signature
        write_json(old_case, case)
        log(f'run {ident}')
        with (directory / 'run.log').open('w') as worker_log:
            process = subprocess.Popen([sys.executable, '-u', str(Path(__file__).with_name('worker.py')), str(old_case)],
                                       env=db.child_env(backend), stdout=worker_log, stderr=subprocess.STDOUT,
                                       start_new_session=True)
            started = time.monotonic()
            reason = None
            peak = 0
            last_heartbeat = started
            progress = {'process': process_identity(process.pid), 'runner': process_identity(),
                        'signature': signature, 'status': 'running', 'started_at': now()}
            try:
                write_json(directory / 'progress.json', progress)
                while process.poll() is None:
                    try:
                        rss = int(Path(f'/proc/{process.pid}/statm').read_text().split()[1]) * os.sysconf('SC_PAGE_SIZE')
                        peak = max(peak, rss)
                        progress.update(rss_bytes=rss, peak_rss_bytes=peak)
                        if rss > args.memory_gib * GIB:
                            reason = 'memory_budget_exceeded'
                    except (OSError, ValueError, IndexError):
                        pass
                    elapsed = time.monotonic() - started
                    if elapsed > args.timeout:
                        reason = 'timeout'
                    if stop.is_set() or cancel.is_set():
                        reason = 'batch_interrupted' if stop.is_set() else 'host_memory_pressure'
                    if reason:
                        break
                    if time.monotonic() - last_heartbeat >= min(args.heartbeat, 5):
                        progress.update(heartbeat_at=now(), elapsed_seconds=round(elapsed))
                        write_json(directory / 'progress.json', progress)
                        last_heartbeat = time.monotonic()
                    stop.wait(1)
            finally:
                stop_worker(process)
        if result_path.exists() and reason in {'batch_interrupted', 'host_memory_pressure'}:
            reason = None  # The worker had already atomically saved its complete outcome.
        if not result_path.exists() or reason:
            write_json(result_path, {'case_id': ident, 'factor': case['factor'], 'backend': backend,
                                     'status': 'interrupted' if reason in {'batch_interrupted', 'host_memory_pressure'} else 'failed',
                                     'error': reason or f'worker_exit_{process.returncode}',
                                     'elapsed_seconds': time.monotonic() - started, 'peak_rss_bytes': peak})
        result = json.loads(result_path.read_text())
        progress.update(status=result['status'], ended_at=now(), peak_rss_bytes=max(peak, result.get('peak_rss_bytes', 0)))
        write_json(directory / 'progress.json', progress)
        return result, False

    def record(result, reused):
        all_results.append(result)
        counts[result['status']] += 1
        counts['reused'] += int(reused)
        error = str(result.get('error', '')).splitlines()
        detail = (error[0][:240] if error else '') or ','.join(k for k, passed in result.get('checks', {}).items() if not passed)
        log(f'{"reuse" if reused else "result"} {result["case_id"]} {result["status"]} {detail}'.rstrip())
        write_json(summary_path, all_results)

    def read_progress(ident):
        try:
            item = json.loads((root / args.phase / ident / 'progress.json').read_text())
        except (OSError, ValueError):
            return {}
        return item if item.get('status') == 'running' and process_alive(item.get('process')) else {}

    total = len(jobs)
    log(f'batch: {total} cases; up to {args.workers} workers, {args.memory_gib} GiB/worker; source={code_hash[:12]} data={data_hash[:12]}')
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        active = {}
        pending = deque(jobs)
        parallelism = args.workers
        retiring = None
        last_heartbeat = float('-inf')
        try:
            while active or pending:
                mem = available_gib()
                if mem < args.min_running_memory_gib and retiring is None:
                    if len(active) <= 1:
                        raise RuntimeError(f'available RAM {mem:.1f} GiB fell below {args.min_running_memory_gib:g} GiB; batch paused')
                    # Release the most resident worker first. Keep finished results if it wins the race.
                    retiring = max(active, key=lambda f: read_progress(active[f][0]).get('rss_bytes', 0))
                    ident, _, cancel = active[retiring]
                    parallelism = len(active) - 1
                    cancel.set()
                    log(f'RAM pressure ({mem:.1f} GiB available): releasing {ident}; concurrency reduced to {parallelism}')
                if pending and retiring is None and len(active) < parallelism and mem >= args.min_start_memory_gib:
                    job, cancel = pending.popleft(), Event()
                    active[pool.submit(execute_case, job, cancel)] = (case_id(*job), job, cancel)
                if time.monotonic() - last_heartbeat >= args.heartbeat:
                    activity = []
                    for ident, _, _ in active.values():
                        if item := read_progress(ident):
                            activity.append(f'{ident}({item.get("elapsed_seconds", 0)}s, '
                                            f'{item.get("rss_bytes", 0) / GIB:.1f} GiB)')
                        else:
                            activity.append(ident)
                    memory_wait = f'; waiting for {args.min_start_memory_gib:g} GiB available' if pending and mem < args.min_start_memory_gib else ''
                    log(f'progress {len(all_results)}/{total}: pass={counts["passed"]} fail={counts["failed"]} '
                        f'reused={counts["reused"]} active={len(active)}/{parallelism} pending={len(pending)} RAM available={mem:.1f} GiB'
                        f'{memory_wait}' + (f' | {"; ".join(activity)}' if activity else ''))
                    if state is not None:
                        state.update(heartbeat_at=now(), selected_cases=total, active_cases=[v[0] for v in active.values()],
                                     pending_cases=len(pending), counts=dict(counts), available_memory_gib=round(mem, 2),
                                     effective_workers=parallelism)
                        write_json(root / 'runner.json', state)
                    last_heartbeat = time.monotonic()
                if active:
                    done, _ = wait(active, timeout=1, return_when=FIRST_COMPLETED)
                    for future in done:
                        _, job, _ = active.pop(future)
                        result, reused = future.result()
                        if future is retiring:
                            retiring = None
                        if result.get('error') == 'host_memory_pressure' and not reused:
                            pending.append(job)
                            log(f'requeued {result["case_id"]} after memory pressure')
                        else:
                            record(result, reused)
                elif pending:
                    time.sleep(1)
        finally:
            stop.set()
            # On Ctrl-C or a memory hold, retain all outcomes already written by workers.
            for future in active:
                try:
                    record(*future.result())
                except Exception as exc:
                    log(f'worker cleanup: {type(exc).__name__}: {exc}')
            if state is not None:
                state.update(active_cases=[], pending_cases=len(pending), counts=dict(counts), effective_workers=parallelism)
    write_json(summary_path, all_results)
    if args.case_id:
        completed = []
        for item in manifest:
            directory = root / args.phase / item['case_id']
            try:
                saved_case = json.loads((directory / 'case.json').read_text())
                saved_result = json.loads((directory / 'result.json').read_text())
            except (OSError, ValueError):
                continue
            expected = digest({'config': saved_case['config'], 'source_hash': code_hash, 'data_hash': data_hash})
            if saved_case.get('signature') == expected:
                completed.append(saved_result)
        write_json(root / (args.phase + '-results.json'), completed)
    log(f'completed {len(all_results)}/{total}: pass={counts["passed"]} fail={counts["failed"]} reused={counts["reused"]}')
    return all_results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--phase', choices=['baseline', 'matrix'], default='baseline')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--env', type=Path, default=DEFAULT_ENV)
    parser.add_argument('--start')
    parser.add_argument('--end')
    parser.add_argument('--backends', nargs='+', choices=['postgres', 'clickhouse'], default=['postgres', 'clickhouse'])
    parser.add_argument('--factor', nargs='+')
    parser.add_argument('--variants', nargs='+')
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument('--case-id', nargs='+', help='Execute only these IDs while retaining the full phase manifest')
    selection.add_argument('--case-id-file', type=Path, help='JSON array or whitespace-separated case IDs')
    parser.add_argument('--workers', type=int, choices=[1, 2, 3, 4, 5, 6], default=1)
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--prepare-only', action='store_true')
    parser.add_argument('--skip-failed', action='store_true')
    parser.add_argument('--timeout', type=int, default=7200)
    parser.add_argument('--memory-gib', type=int, default=20)
    parser.add_argument('--heartbeat', type=float, default=15, help='Seconds between terminal progress lines')
    parser.add_argument('--min-start-memory-gib', type=float, default=0, help='Wait before starting workers below this available RAM')
    parser.add_argument('--min-running-memory-gib', type=float, default=0, help='Reduce concurrency or pause below this available RAM')
    args = parser.parse_args()
    if min(args.timeout, args.memory_gib, args.heartbeat) <= 0:
        parser.error('timeout, memory-gib and heartbeat must be positive')
    if not 0 <= args.min_running_memory_gib <= args.min_start_memory_gib:
        parser.error('memory thresholds must satisfy 0 <= min-running-memory-gib <= min-start-memory-gib')
    if args.case_id_file:
        try:
            text = args.case_id_file.read_text().strip()
            args.case_id = json.loads(text) if text.startswith('[') else text.split()
        except (OSError, ValueError) as exc:
            parser.error(f'cannot read --case-id-file: {exc}')
    if args.case_id is not None and (not args.case_id or not all(isinstance(x, str) and x for x in args.case_id)
                                     or len(set(args.case_id)) != len(args.case_id)):
        parser.error('case selection must contain unique, nonempty case IDs')
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output / '.runner.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('An acceptance runner already holds this output directory')
        state_path = args.output / 'runner.json'
        state = {'process': process_identity(), 'status': 'running', 'phase': args.phase,
                 'started_at': now(),
                 'workers': args.workers, 'memory_gib_per_worker': args.memory_gib,
                 'timeout_seconds': args.timeout, 'heartbeat_seconds': args.heartbeat,
                 'min_start_memory_gib': args.min_start_memory_gib, 'min_running_memory_gib': args.min_running_memory_gib}
        write_json(state_path, state)
        try:
            results = run(args, state)
            state.update(status='prepared' if args.prepare_only else 'completed', selected_cases=len(results))
        except KeyboardInterrupt:
            state.update(status='interrupted', error='user_interrupted')
            log('paused by user; use --resume with the same output to continue')
            return 130
        except BaseException as exc:
            state.update(status='interrupted', error=str(exc))
            raise
        finally:
            state['ended_at'] = now()
            write_json(state_path, state)
        if not args.prepare_only:
            return 0 if all(r['status'] == 'passed' for r in results) else 1
        return 0


def interrupt(signum, frame):
    raise KeyboardInterrupt


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
