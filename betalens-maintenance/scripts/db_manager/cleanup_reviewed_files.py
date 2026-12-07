"""Preview and execute an explicit, immutable file inventory after user approval.

No business database writes, task status changes, recursive directory deletion,
source archive removal, or service construction. Completed task journals are
fenced with the manager's existing cache_retirement contract before unlinking.
Inputs and receipts belong outside this source repository.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat


GROUPS = {'A4', 'B1', 'B2', 'D1', 'D2', 'D3', 'D4', 'E1', 'E2', 'E3', 'E4'}
ROLES = {'before': 'D1', 'after': 'D2', 'expected': 'D3', 'journal_manifest': 'D4'}
NAMES = {'D1': 'before.parquet', 'D2': 'after.parquet',
         'D3': 'expected.parquet', 'D4': 'manifest.json.gz'}


def now():
    return datetime.now(timezone.utc).isoformat()


def read_json(path):
    return json.loads(Path(path).read_text())


def write_json(path, value):
    path = Path(path)
    tmp = path.with_suffix(path.suffix + '.tmp')
    with tmp.open('w') as f:
        json.dump(value, f, ensure_ascii=False, indent=2)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def under(path, directory):
    return path == directory or path.startswith(directory.rstrip('/') + '/')


def source_hashes(audit):
    return {n: sha(audit / n) for n in ('file-inventory.jsonl.gz',
            'db-mirror-files.jsonl.gz', 'backup-review-selection.json',
            'candidate-groups.json', 'db-mirror-task-lifecycle.json')}


def selection(audit, state_dir):
    groups = {g['id']: g for g in read_json(audit / 'candidate-groups.json')}
    with gzip.open(audit / 'file-inventory.jsonl.gz', 'rt') as f:
        for line in f:
            r = json.loads(line)
            if r['group'] not in {'A4', 'B1', 'B2'}:
                continue
            group = groups[r['group']]
            roots = [p for p in group['roots'] if under(r['path'], p)]
            if len(roots) != 1 or Path(r['path']).suffix not in group['selection_extensions']:
                raise ValueError('Candidate outside approved root/type')
            yield {**r, 'boundary': roots[0]}
    with gzip.open(audit / 'db-mirror-files.jsonl.gz', 'rt') as f:
        for line in f:
            r = json.loads(line)
            if r['kind'] not in ROLES:
                continue
            group = ROLES[r['kind']]
            boundary = str(state_dir / 'pipeline' / r['directory_job'])
            if r['status'] != 'completed' or not under(r['path'], boundary) or Path(r['path']).name != NAMES[group]:
                raise ValueError('Journal outside approved completed-task scope')
            yield {**r, 'group': group, 'type': 'file', 'boundary': boundary}
    for g in read_json(audit / 'backup-review-selection.json')['groups']:
        if g['id'] not in GROUPS:
            continue
        for r in g['selected_files']:
            if not under(r['path'], g['root']):
                raise ValueError('Backup outside approved root')
            yield {**r, 'group': g['id'], 'type': 'file', 'boundary': g['root']}


@contextmanager
def safe_parent(path):
    """Traverse every component with O_NOFOLLOW; unlink through the resulting fd."""
    path = Path(path)
    if not path.is_absolute() or '..' in path.parts:
        raise ValueError('Expected absolute canonical inventory path')
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd, path.name
    finally:
        os.close(fd)


def validate_identity(r, st, *, deleting=False):
    if not stat.S_ISREG(st.st_mode):
        raise ValueError('Not an ordinary file')
    expected = (r['dev'], r['inode'], r['bytes'], r['mtime_ns'])
    if (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns) != expected:
        raise ValueError('File identity/content metadata changed')
    if (not deleting and st.st_nlink != r['links']) or not 1 <= st.st_nlink <= r['links']:
        raise ValueError('Hardlink count changed')


def root_map(conn):
    jobs = {r['id']: dict(r) for r in conn.execute("SELECT id,status,updated,json_extract(plan,'$.pipeline_parent') parent,json_extract(plan,'$.revision') revision FROM jobs")}
    roots = {}
    for identity in jobs:
        seen, current = set(), identity
        while current in jobs and jobs[current]['parent']:
            if current in seen:
                raise ValueError('Cyclic task parents')
            seen.add(current)
            current = jobs[current]['parent']
        roots[identity] = current
    return jobs, roots


def inspect_tasks(audit, state_dir):
    selected = {r['id'] for r in read_json(audit / 'db-mirror-task-lifecycle.json') if r['status'] == 'completed'}
    protected, protected_dirs = set(), set()
    with sqlite3.connect(f'file:{state_dir / "tasks.sqlite3"}?mode=ro', uri=True) as conn:
        conn.row_factory = sqlite3.Row
        jobs, roots = root_map(conn)
        for identity in selected:
            r = jobs[identity]
            if r['status'] != 'completed' or r['revision'] not in {'manager-v1', 'file-v2'} or r['parent']:
                raise ValueError(f'Task no longer eligible: {identity}')
        busy = [dict(r) for r in conn.execute("SELECT job,operation,status FROM tasks WHERE status IN ('queued','running')")]
        if any(roots.get(r['job']) in selected for r in busy):
            raise ValueError('Selected task family has queued/running operations')
        pipeline = str(state_dir / 'pipeline')
        def protect(path, directory=False):
            if not path:
                return
            path = str(Path(path) if Path(path).is_absolute() else state_dir / path)
            if not under(path, pipeline):
                return
            relative = Path(path).relative_to(pipeline)
            if not relative.parts or roots.get(relative.parts[0]) not in selected:
                return
            (protected_dirs if directory else protected).add(str(Path(path).parent) if directory else path)
        for r in conn.execute('SELECT job,manifest FROM pipeline_receipts'):
            if roots.get(r['job']) not in selected:
                protect(json.loads(r['manifest'])['path'], directory=True)
        for r in conn.execute("SELECT job,json_extract(result,'$.child_id') child FROM pipeline_units WHERE result IS NOT NULL"):
            if roots.get(r['job']) not in selected and roots.get(r['child']) in selected:
                protected_dirs.add(str(state_dir / 'pipeline' / r['child']))
        for r in conn.execute('SELECT job,archive FROM slices WHERE archive IS NOT NULL'):
            if roots.get(r['job']) not in selected:
                protect(r['archive'])
        for r in conn.execute("SELECT value FROM ledger WHERE table_name='file_ingestion'"):
            v = json.loads(r['value'])
            if roots.get(v.get('task_id')) not in selected:
                protect(v.get('source_path'))
    return dict(tasks=[jobs[i] for i in sorted(selected)], busy=busy,
                protected=sorted(protected), protected_dirs=sorted(protected_dirs))


def process_references(boundaries):
    """Do not emit command arguments or environment (may contain credentials)."""
    hits, unreadable, same_user_errors = [], [], []
    excluded = {os.getpid()}
    current = os.getppid()
    while current > 1:
        excluded.add(current)
        try:
            current = int(next(l.split()[1] for l in Path(f'/proc/{current}/status').read_text().splitlines() if l.startswith('PPid:')))
        except (OSError, StopIteration):
            break
    def check(pid, path, kind):
        path = path.removesuffix(' (deleted)')
        for b in boundaries:
            if under(path, b):
                hits.append(dict(pid=pid, kind=kind, boundary=b, path=path))
    for p in Path('/proc').iterdir():
        if not p.name.isdigit() or int(p.name) in excluded:
            continue
        uid = None
        try:
            status = (p / 'status').read_text().splitlines()
            uid = int(next(l.split()[1] for l in status if l.startswith('Uid:')))
            args = (p / 'cmdline').read_bytes().split(b'\0')
            comm = (p / 'comm').read_text().strip()
            # These non-dumpable login agents do not execute data processing.
            # Still inspect all readable descriptors and record inaccessible
            # scopes; an unknown same-user process remains a hard stop.
            login_agent = comm == 'systemd' and b'--user' in args
            if comm == '(sd-pam)':
                parent = next(l.split()[1] for l in status if l.startswith('PPid:'))
                try:
                    login_agent = b'--user' in Path(f'/proc/{parent}/cmdline').read_bytes().split(b'\0')
                except OSError:
                    login_agent = False
            failures = []
            for a in args:
                value = a.decode(errors='replace')
                if value.startswith('/') and '\n' not in value:
                    check(int(p.name), value, 'argument')
            try:
                check(int(p.name), os.readlink(p / 'cwd'), 'cwd')
            except PermissionError:
                failures.append('cwd')
            try:
                for fd in (p / 'fd').iterdir():
                    try:
                        check(int(p.name), os.readlink(fd), 'fd')
                    except PermissionError:
                        failures.append('fd_target')
                    except FileNotFoundError:
                        pass
            except PermissionError:
                failures.append('fd')
            try:
                for line in (p / 'maps').read_text().splitlines():
                    fields = line.split(None, 5)
                    if len(fields) == 6 and fields[5].startswith('/'):
                        check(int(p.name), fields[5], 'mmap')
            except PermissionError:
                failures.append('mmap')
            if failures:
                unreadable.append(dict(pid=int(p.name), uid=uid, scopes=sorted(set(failures)),
                                       classification='login_agent' if login_agent else 'foreign_uid' if uid != os.getuid() else 'unknown_same_user'))
                if uid == os.getuid() and not login_agent:
                    same_user_errors.append(int(p.name))
        except PermissionError:
            unreadable.append(dict(pid=int(p.name), uid=uid))
            if uid == os.getuid():
                same_user_errors.append(int(p.name))
        except (FileNotFoundError, ProcessLookupError):
            pass
    return dict(hits=hits, unreadable=unreadable, same_user_errors=same_user_errors)


def verify_archive(audit):
    import lmdb
    comparison = next(x for x in read_json(audit / 'archived-batch-comparison.json') if x['path'].endswith('batch_20261125_q10_direction_4w'))
    root = Path(comparison['path'])
    status = read_json(root / 'status.json')
    if status['status'] != 'complete' or status['completed'] != 81:
        raise ValueError('A4 batch no longer complete')
    archive = audit.parents[1] / 'experiments.lmdb'
    env = lmdb.open(str(archive), readonly=True, create=False, max_dbs=8, max_readers=256, lock=True)
    checked, chunks, byte_count = [], 0, 0
    try:
        db_records = env.open_db(b'records', create=False)
        db_artifacts = env.open_db(b'artifacts', create=False)
        with env.begin(buffers=True) as txn:
            for item in comparison['items']:
                identity = item['experiment_id']
                raw = txn.get(identity.encode(), db=db_records)
                if raw is None:
                    raise ValueError('A4 archive record missing')
                doc = json.loads(bytes(raw))
                if not doc['has_raw'] or doc.get('capture_error') or doc['source_id'] != item['run_id']:
                    raise ValueError('A4 raw archive incomplete or mismatched')
                for name, meta in doc['tables'].items():
                    total = 0
                    prefix = f'{identity}:{hashlib.sha256(name.encode()).hexdigest()}:'
                    for i in range(meta['chunks']):
                        blob = txn.get(f'{prefix}{i:08d}'.encode(), db=db_artifacts)
                        if blob is None:
                            raise ValueError('A4 archive table chunk missing')
                        total += len(blob)
                        chunks += 1
                    if total != meta['bytes']:
                        raise ValueError('A4 archive table byte length mismatch')
                    byte_count += total
                checked.append(dict(id=identity, source_id=doc['source_id'], content_hash=doc['content_hash']))
            return dict(transaction=txn.id(), records=checked, table_chunks=chunks, stored_bytes=byte_count,
                        scope='All A4 raw table chunks present, aggregate lengths match; no export value-by-value comparison')
    finally:
        env.close()


def state_handle(state_dir):
    # Avoid State.__init__, which performs schema/schedule migrations. Only use
    # the existing ledger and execution guard APIs on an already deployed state.
    from betalens_db_manager.state import State
    state = State.__new__(State)
    state.root, state.path = state_dir, state_dir / 'tasks.sqlite3'
    return state


def protected_reason(r, tasks, processes):
    if any(under(r['path'], x['boundary']) for x in processes['hits']):
        return 'active_process_reference'
    if r['path'] in tasks['protected'] or any(under(r['path'], p) for p in tasks['protected_dirs']):
        return 'shared_dependency'
    return None


def preview(audit, state_dir, output):
    hashes = source_hashes(audit)
    tasks = inspect_tasks(audit, state_dir)
    archive = verify_archive(audit)
    boundaries = {r['boundary'] for r in selection(audit, state_dir)}
    processes = process_references(boundaries)
    if processes['same_user_errors']:
        raise ValueError('Cannot inspect same-user processes')
    totals = defaultdict(Counter)
    inodes, issues = {}, []
    for r in selection(audit, state_dir):
        counter = totals[r['group']]
        counter['listed'] += 1
        try:
            reason = protected_reason(r, tasks, processes)
            if reason:
                raise ValueError(reason)
            with safe_parent(r['path']) as (fd, name):
                st = os.stat(name, dir_fd=fd, follow_symlinks=False)
                validate_identity(r, st)
            counter['eligible'] += 1
            counter['logical_bytes'] += st.st_size
            key = (st.st_dev, st.st_ino)
            if key not in inodes:
                inodes[key] = [0, st.st_nlink, st.st_blocks * 512, r['group']]
            inodes[key][0] += 1
        except (OSError, ValueError) as exc:
            counter['skipped'] += 1
            if len(issues) < 200:
                issues.append(dict(path=r['path'], group=r['group'], reason=str(exc)))
        if sum(t['listed'] for t in totals.values()) % 50000 == 0:
            print(json.dumps(dict(phase='preview', processed=sum(t['listed'] for t in totals.values()))), flush=True)
    for count, links, allocated, group in inodes.values():
        if count == links:
            totals[group]['reclaimable_bytes'] += allocated
        else:
            totals[group]['retained_hardlink_bytes'] += allocated
    result = dict(created=now(), source_hashes=hashes, groups={k: dict(v) for k, v in totals.items()},
                  tasks=tasks, process_check=processes, archive_check=archive, issues=issues)
    result['token'] = hashlib.sha256(json.dumps(result, sort_keys=True).encode()).hexdigest()
    write_json(output / 'preview.json', result)
    print(json.dumps({k: result[k] for k in ('token', 'groups', 'issues')}, ensure_ascii=False), flush=True)


def execute(audit, state_dir, output, token):
    from betalens_db_manager.download_cache import cache_lock
    from betalens_db_manager.execution_policy import RetiredTaskError
    p = read_json(output / 'preview.json')
    approval = read_json(output / 'approval.json')
    if p['token'] != token or not approval.get('approved') or set(approval['groups']) != GROUPS:
        raise ValueError('Missing exact approval/preview token')
    if source_hashes(audit) != p['source_hashes']:
        raise ValueError('Input inventory changed after preview')
    if (output / 'result.json').exists() or (output / 'deletions.jsonl.gz').exists():
        raise ValueError('Execution output already exists; review it before retrying')
    verify_archive(audit)
    state = state_handle(state_dir)
    with cache_lock(state_dir):
        tasks = inspect_tasks(audit, state_dir)
        boundaries = {r['boundary'] for r in selection(audit, state_dir)}
        processes = process_references(boundaries)
        if processes['same_user_errors']:
            raise ValueError('Cannot inspect same-user processes')
        eligible_tasks = {r['id'] for r in tasks['tasks']}
        previous = {identity: state.ledger_get('cache_retirement', identity) for identity in eligible_tasks}
        write_json(output / 'previous-retirement-ledger.json', previous)
        records = []
        for identity in sorted(eligible_tasks):
            records.append(('cache_retirement', identity, dict(task_id=identity, status='retiring',
                reason='用户确认清理历史镜像，保留当前业务数据，放弃旧任务回退、逐行审计及镜像验证',
                scope='enumerated_journals_only', targets=['postgres', 'clickhouse'],
                checked_at=now(), approval=str(output / 'approval.json'), preview_token=token,
                preserve_business_data=True, preserve_source_evidence=True)))
        state.ledger_put_many(records)
        for identity in eligible_tasks:
            try:
                state.ensure_execution(identity)
            except RetiredTaskError:
                pass
            else:
                raise ValueError('Retirement execution fence did not activate')
    totals, by_task, parents = defaultdict(Counter), defaultdict(Counter), set()
    disk_before = os.statvfs(audit).f_bavail * os.statvfs(audit).f_frsize
    count = 0
    with gzip.open(output / 'deletions.jsonl.gz', 'wt') as receipt:
        for r in selection(audit, state_dir):
            counter = totals[r['group']]
            counter['listed'] += 1
            event = dict(path=r['path'], group=r['group'], task_id=r.get('task_id'))
            try:
                reason = protected_reason(r, tasks, processes)
                if reason:
                    raise ValueError(reason)
                with safe_parent(r['path']) as (fd, name):
                    st = os.stat(name, dir_fd=fd, follow_symlinks=False)
                    validate_identity(r, st, deleting=True)
                    os.unlink(name, dir_fd=fd)
                freed = st.st_blocks * 512 if st.st_nlink == 1 else 0
                event.update(outcome='deleted', bytes=st.st_size, reclaimed_bytes=freed,
                             dev=st.st_dev, inode=st.st_ino, mtime_ns=st.st_mtime_ns)
                counter.update(deleted=1, logical_bytes=st.st_size, reclaimed_bytes=freed)
                if r.get('task_id'):
                    by_task[r['task_id']].update(deleted=1, reclaimed_bytes=freed)
                parents.add((str(Path(r['path']).parent), r['boundary']))
            except (OSError, ValueError) as exc:
                counter['skipped'] += 1
                if r.get('task_id'):
                    by_task[r['task_id']]['skipped'] += 1
                event.update(outcome='skipped', reason=str(exc))
            receipt.write(json.dumps(event, ensure_ascii=False) + '\n')
            count += 1
            if count % 5000 == 0:
                receipt.flush()
                os.fsync(receipt.fileno())
                write_json(output / 'progress.json', dict(updated=now(), processed=count, groups={k: dict(v) for k, v in totals.items()}))
                print(json.dumps(dict(processed=count, deleted=sum(t['deleted'] for t in totals.values()),
                                      reclaimed_GiB=round(sum(t['reclaimed_bytes'] for t in totals.values()) / 2**30, 3))), flush=True)
        receipt.flush()
        os.fsync(receipt.fileno())
    removed_dirs = 0
    for directory, boundary in sorted(parents, key=lambda p: len(Path(p[0]).parts), reverse=True):
        path = Path(directory)
        while str(path) != boundary and under(str(path), boundary):
            try:
                with safe_parent(path) as (fd, name):
                    os.rmdir(name, dir_fd=fd)
                removed_dirs += 1
                path = path.parent
            except OSError:
                break
    for identity in sorted(eligible_tasks):
        previous = state.ledger_get('cache_retirement', identity)
        c = by_task[identity]
        state.ledger_put('cache_retirement', identity, {**previous, 'status': 'retired_shared' if c['skipped'] else 'retired',
                         'files': c['deleted'], 'disk_bytes': c['reclaimed_bytes'], 'retained_files': c['skipped'], 'checked_at': now()})
    result = dict(finished=now(), approved_groups=sorted(GROUPS), groups={k: dict(v) for k, v in totals.items()},
                  tasks={k: dict(v) for k, v in by_task.items()}, removed_empty_directories=removed_dirs,
                  disk_free_before=disk_before, disk_free_after=os.statvfs(audit).f_bavail * os.statvfs(audit).f_frsize,
                  source_hashes=p['source_hashes'], business_rows_modified=0, task_statuses_modified=0,
                  process_check=processes, preview_token=token)
    write_json(output / 'result.json', result)
    print(json.dumps(result, ensure_ascii=False), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['preview', 'execute'])
    parser.add_argument('--audit', type=Path, required=True)
    parser.add_argument('--state-dir', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--token')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    if args.mode == 'preview':
        preview(args.audit, args.state_dir, args.output)
    else:
        execute(args.audit, args.state_dir, args.output, args.token)


if __name__ == '__main__':
    main()
