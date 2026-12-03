"""Resume reports must not mistake abandoned logs for live backtests."""
import importlib.util
import fcntl
from pathlib import Path
import subprocess
import sys

TOOLS = Path(__file__).parents[1] / 'scripts' / 'database_acceptance'
sys.path.insert(0, str(TOOLS))
from common import digest, process_alive, process_identity, write_json

spec = importlib.util.spec_from_file_location('acceptance_report', TOOLS / 'report.py')
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


def test_interrupted_case_requires_a_live_matching_process(tmp_path):
    write_json(tmp_path / 'freeze.json', {'source_hash': 'source', 'data_hash': 'data'})
    write_json(tmp_path / 'baseline-manifest.json', [{'case_id': 'one'}])
    directory = tmp_path / 'baseline' / 'one'
    case = {'config': {}, 'signature': digest({'config': {}, 'source_hash': 'source', 'data_hash': 'data'})}
    write_json(directory / 'case.json', case)
    (directory / 'run.log').touch()
    assert report.phase(tmp_path, 'baseline')['counts'] == {'interrupted': 1}
    with subprocess.Popen([sys.executable, '-c', 'import sys; sys.stdin.read()'], stdin=subprocess.PIPE) as worker:
        identity = process_identity(worker.pid)
        write_json(directory / 'progress.json', {'signature': case['signature'], 'process': identity})
        assert report.phase(tmp_path, 'baseline')['counts'] == {'running': 1}
        stale = {**identity, 'start_ticks': str(int(identity['start_ticks']) + 1)}
        assert not process_alive(stale)
        worker.stdin.close()
        worker.wait(timeout=10)
    state = report.phase(tmp_path, 'baseline')
    assert state['counts'] == {'interrupted': 1}
    assert not state['finished']
    write_json(directory / 'result.json', {'status': 'failed', 'checks': {'has_execution': False}})
    state = report.phase(tmp_path, 'baseline')
    assert state['finished']
    assert 'has_execution' in state['cases'][0]['error']


def test_old_computation_results_are_pending(tmp_path):
    write_json(tmp_path / 'freeze.json', {'source_hash': 'new', 'data_hash': 'data'})
    write_json(tmp_path / 'baseline-manifest.json', [{'case_id': 'one'}])
    directory = tmp_path / 'baseline' / 'one'
    write_json(directory / 'case.json', {'config': {}, 'signature': 'old'})
    write_json(directory / 'result.json', {'status': 'passed'})
    state = report.phase(tmp_path, 'baseline')
    assert state['counts'] == {'pending': 1}
    assert not state['finished']


def test_duplicate_runner_is_rejected_before_database_access(tmp_path):
    with (tmp_path / '.runner.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = subprocess.run([sys.executable, str(TOOLS / 'run.py'), '--output', str(tmp_path),
                                 '--prepare-only'], capture_output=True, text=True, timeout=15)
    assert result.returncode != 0
    assert 'already holds this output directory' in result.stderr
    assert not (tmp_path / 'freeze.json').exists()


def test_continuation_preserves_old_provenance_and_rejects_data_changes():
    import pytest
    original = {'runner_active': False, 'cases': [
        {'case_id': 'one', 'status': 'passed', 'source_hash': 'old', 'data_hash': 'data'},
        {'case_id': 'two', 'status': 'pending', 'source_hash': 'old', 'data_hash': 'data'}]}
    newer = {'runner_active': True, 'cases': [
        {'case_id': 'one', 'status': 'pending', 'source_hash': 'new', 'data_hash': 'data'},
        {'case_id': 'two', 'status': 'running', 'source_hash': 'new', 'data_hash': 'data'}]}
    merged = report.merge_batches(original, newer)
    assert merged['counts'] == {'passed': 1, 'running': 1}
    assert [r['source_hash'] for r in merged['cases']] == ['old', 'new']
    newer['cases'][1]['data_hash'] = 'changed'
    with pytest.raises(ValueError, match='data_hash'):
        report.merge_batches(original, newer)
