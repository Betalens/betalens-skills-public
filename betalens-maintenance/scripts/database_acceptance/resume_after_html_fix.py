"""Finish old workers, verify the HTML repair, then continue under a new freeze."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
import time

from common import process_alive, source_hash, write_json
from option_audit import run as audit_options
from report import phase


def run(root):
    root = Path(root).resolve()
    transition = json.loads((root / 'html-fix-transition.json').read_text())
    receipt_path = root / 'html-fix-continuation.json'
    receipt = {'started_at': datetime.now().astimezone().isoformat(),
               'source_hash': source_hash(), 'status': 'waiting_for_inflight_cases'}
    write_json(receipt_path, receipt)
    while True:
        options = json.loads((root / 'options-htmlfix/runner.json').read_text())
        old_live = [c['case_id'] for c in transition['finishing_cases'] if process_alive(c['process'])]
        if not old_live and not process_alive(options['process']):
            break
        time.sleep(10)
    effects = audit_options(root / 'options-htmlfix')
    html_files = sorted(str(p) for p in (root / 'options-htmlfix').rglob('*.html'))
    if effects['counts'] != {'passed': 14} or html_files:
        receipt.update(status='validation_failed', option_effects=effects['counts'], html_files=html_files)
        write_json(receipt_path, receipt)
        raise RuntimeError('HTML repair validation did not pass')
    old_root = root / 'full-suite'
    state = phase(old_root, 'baseline')
    pending = [r['case_id'] for r in state['cases'] if r['status'] in {'pending', 'running', 'interrupted'}]
    completed = []
    for row in state['cases']:
        path = Path(row['directory']) / 'result.json'
        if row['status'] in {'passed', 'failed', 'blocked'}:
            completed.append(json.loads(path.read_text()))
    write_json(old_root / 'baseline-results.json', completed)
    old_runner = json.loads((old_root / 'runner.json').read_text())
    old_runner.update(status='superseded_by_html_fix', ended_at=datetime.now().astimezone().isoformat())
    write_json(old_root / 'runner.json', old_runner)
    if source_hash() != transition['new_source_hash']:
        raise RuntimeError('Source changed after verified HTML fix')
    receipt.update(status='baseline_resuming', option_effects=effects['counts'], html_files=[],
                   old_counts=state['counts'], pending_case_ids=pending)
    write_json(receipt_path, receipt)
    if pending:
        command = [sys.executable, '-u', str(Path(__file__).with_name('run.py')),
                   '--output', str(root / 'full-suite-htmlfix'), '--resume', '--skip-failed',
                   '--workers', '2', '--memory-gib', '16', '--case-id', *pending]
        with (root / 'full-suite-htmlfix.log').open('a') as log:
            result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT)
        receipt.update(status='baseline_finished', exit_code=result.returncode)
    else:
        receipt.update(status='no_unfinished_baseline_cases')
    receipt['ended_at'] = datetime.now().astimezone().isoformat()
    write_json(receipt_path, receipt)


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path, help='External acceptance output directory')
    args = parser.parse_args()
    run(args.root)
