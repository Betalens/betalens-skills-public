"""Destructive inventory operations fail closed on changed files and task use."""
import json
import os
import sqlite3

import pytest

from db_manager import cleanup_reviewed_files as cleanup


def record(path):
    st = path.stat()
    return dict(dev=st.st_dev, inode=st.st_ino, bytes=st.st_size,
                mtime_ns=st.st_mtime_ns, links=st.st_nlink)


def test_changed_file_and_symlink_parent_are_preserved(tmp_path):
    file = tmp_path / 'reviewed'
    file.write_bytes(b'before')
    r = record(file)
    file.write_bytes(b'after')
    with cleanup.safe_parent(file) as (fd, name):
        with pytest.raises(ValueError, match='changed'):
            cleanup.validate_identity(r, os.stat(name, dir_fd=fd, follow_symlinks=False))
    assert file.read_bytes() == b'after'
    real = tmp_path / 'real'
    real.mkdir()
    (real / 'important').write_text('keep')
    (tmp_path / 'alias').symlink_to(real, target_is_directory=True)
    with pytest.raises(OSError):
        with cleanup.safe_parent(tmp_path / 'alias' / 'important'):
            pytest.fail('Symlink traversal succeeded')
    assert (real / 'important').read_text() == 'keep'


def test_hardlinks_count_only_the_last_unlink_as_reclaimed(tmp_path):
    first, second = tmp_path / 'a', tmp_path / 'b'
    first.write_bytes(b'cache' * 1000)
    os.link(first, second)
    r = record(first)
    cleanup.validate_identity(r, first.stat())
    assert first.stat().st_nlink == 2
    first.unlink()
    cleanup.validate_identity(r, second.stat(), deleting=True)
    with pytest.raises(ValueError, match='Hardlink'):
        cleanup.validate_identity(r, second.stat())
    second.unlink()


def task_database(tmp_path):
    state_dir = tmp_path / 'state'
    state_dir.mkdir()
    with sqlite3.connect(state_dir / 'tasks.sqlite3') as conn:
        conn.executescript('''
            CREATE TABLE jobs(id TEXT PRIMARY KEY,status TEXT,updated TEXT,plan TEXT);
            CREATE TABLE tasks(job TEXT,operation TEXT,status TEXT);
            CREATE TABLE ledger(table_name TEXT,row_key TEXT,value TEXT,PRIMARY KEY(table_name,row_key));
            CREATE TABLE pipeline_receipts(job TEXT,manifest TEXT);
            CREATE TABLE pipeline_units(job TEXT,result TEXT);
            CREATE TABLE slices(job TEXT,archive TEXT);
        ''')
        for identity, parent in [('old', None), ('child', 'old'), ('other', None)]:
            conn.execute('INSERT INTO jobs VALUES(?,?,?,?)', (identity, 'completed', 'unchanged', json.dumps(
                dict(pipeline_parent=parent, revision='manager-v1', pipeline_version=2))))
    audit = tmp_path / 'audit'
    audit.mkdir()
    cleanup.write_json(audit / 'db-mirror-task-lifecycle.json', [dict(id='old', status='completed')])
    return state_dir, audit


def test_existing_retirement_guard_blocks_parent_and_child_without_rollback(tmp_path):
    from betalens_db_manager.execution_policy import RetiredTaskError
    state_dir, _ = task_database(tmp_path)
    state = cleanup.state_handle(state_dir)
    state.ledger_put('cache_retirement', 'old', dict(task_id='old', status='retiring'))
    for identity in ('old', 'child'):
        with pytest.raises(RetiredTaskError):
            state.ensure_execution(identity)
    with sqlite3.connect(state.path) as conn:
        assert conn.execute("SELECT status,updated FROM jobs WHERE id='old'").fetchone() == ('completed', 'unchanged')


def test_shared_receipt_is_retained_and_busy_family_blocks_retirement(tmp_path):
    state_dir, audit = task_database(tmp_path)
    manifest = state_dir / 'pipeline' / 'child' / 'journals' / 'manifest.json.gz'
    with sqlite3.connect(state_dir / 'tasks.sqlite3') as conn:
        conn.execute('INSERT INTO pipeline_receipts VALUES(?,?)', ('other', json.dumps({'path': str(manifest)})))
    result = cleanup.inspect_tasks(audit, state_dir)
    assert str(manifest.parent) in result['protected_dirs']
    assert cleanup.protected_reason({'path': str(manifest)}, result, {'hits': []}) == 'shared_dependency'
    with sqlite3.connect(state_dir / 'tasks.sqlite3') as conn:
        conn.execute('INSERT INTO tasks VALUES(?,?,?)', ('child', 'pipeline_validate', 'running'))
    with pytest.raises(ValueError, match='queued/running'):
        cleanup.inspect_tasks(audit, state_dir)


def test_execute_removes_only_inventory_and_preserves_changed_files(tmp_path, monkeypatch):
    state_dir, audit = task_database(tmp_path)
    root = state_dir / 'pipeline' / 'old'
    root.mkdir(parents=True)
    deleted, changed, source = root / 'before.parquet', root / 'after.parquet', root / 'source.json'
    for path in (deleted, changed, source):
        path.write_text('original')
    selected = [{**record(path), 'path': str(path), 'boundary': str(root),
                 'group': group, 'task_id': 'old'} for path, group in [(deleted, 'D1'), (changed, 'D2')]]
    monkeypatch.setattr(cleanup, 'selection', lambda *args: iter(selected))
    monkeypatch.setattr(cleanup, 'source_hashes', lambda *args: {})
    monkeypatch.setattr(cleanup, 'verify_archive', lambda *args: {})
    monkeypatch.setattr(cleanup, 'process_references', lambda *args: {'hits': [], 'unreadable': [], 'same_user_errors': []})
    output = tmp_path / 'receipts'
    output.mkdir()
    cleanup.preview(audit, state_dir, output)
    token = cleanup.read_json(output / 'preview.json')['token']
    cleanup.write_json(output / 'approval.json', {'approved': True, 'groups': sorted(cleanup.GROUPS)})
    changed.write_text('keep this changed file')
    cleanup.execute(audit, state_dir, output, token)
    assert not deleted.exists()
    assert changed.read_text() == 'keep this changed file'
    assert source.read_text() == 'original'
    state = cleanup.state_handle(state_dir)
    assert state.ledger_get('cache_retirement', 'old')['status'] == 'retired_shared'
    with sqlite3.connect(state.path) as conn:
        assert conn.execute("SELECT status FROM jobs WHERE id='old'").fetchone()[0] == 'completed'
    result = cleanup.read_json(output / 'result.json')
    assert result['groups']['D1']['deleted'] == 1
    assert result['groups']['D2']['skipped'] == 1
    with pytest.raises(ValueError, match='already exists'):
        cleanup.execute(audit, state_dir, output, token)
