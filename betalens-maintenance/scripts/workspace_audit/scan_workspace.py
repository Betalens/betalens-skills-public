"""Static inventory only: parse local code and Git metadata; do not import packages."""
from __future__ import annotations

import ast
from collections import Counter
from datetime import datetime
from pathlib import Path
import json
import os
import re
import subprocess
from zoneinfo import ZoneInfo

import argparse

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--workspace', type=Path, required=True)
parser.add_argument('--audit-dir', type=Path, required=True)
args = parser.parse_args()
ROOT = args.workspace.resolve()
OUT = args.audit_dir.resolve()
OUT.mkdir(parents=True, exist_ok=True)
REPOS = ['betalens', 'betalens-db-manager', 'betalens-factor', 'betalens-dashboard', 'betalens-skills-public']
SKIP = {'.git', '.venv', 'venv', 'node_modules', '__pycache__', '.pytest_cache', '.mypy_cache', '.ruff_cache', 'dist', 'build', '.tox', '.next', 'htmlcov', '.cache'}
PATTERN = re.compile(r'backfill|hotfix|one.off|one_off|ad.hoc|ad_hoc|repair|补录|补丁|临时|手工|人工|patch_|manual_|cninfo|listing_pause|retirement|migration', re.I)
CODE = re.compile(r'(?<!\d)\d{6}\.(?:SH|SZ|BJ|OF|CSI|SI)(?!\w)')


def git(repo, *args):
    result = subprocess.run(['git', '-C', str(ROOT / repo), *args], capture_output=True, text=True)
    return {'returncode': result.returncode, 'stdout': result.stdout.strip(), 'stderr': result.stderr.strip()}


def area(relative):
    parts = relative.parts
    if 'tests' in parts or relative.name.startswith('test_'):
        return 'test'
    if 'scripts' in parts or 'tools' in parts:
        return 'tool'
    if parts[0] in {'betalens', 'src', 'factor_runtime', 'dashboard', 'experiment-dashboard'}:
        return 'package_or_application'
    return 'research_or_other'


def functions(tree):
    result = []
    def walk(node, parents=()):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                result.append({'name': '.'.join((*parents, child.name)), 'line': child.lineno,
                               'end_line': child.end_lineno, 'nested': any(p[0].islower() or p.startswith('_') for p in parents),
                               'docstring': ast.get_docstring(child) or ''})
                walk(child, (*parents, child.name))
            elif isinstance(child, ast.ClassDef):
                walk(child, (*parents, child.name))
            else:
                walk(child, parents)
    walk(tree)
    return result


def main():
    files = []
    for repo in REPOS:
        for directory, folders, names in os.walk(ROOT / repo):
            folders[:] = sorted(d for d in folders if d not in SKIP)
            for name in sorted(names):
                path = Path(directory) / name
                if path.suffix not in {'.py', '.ts', '.tsx', '.js', '.sh'}:
                    continue
                relative = path.relative_to(ROOT / repo)
                if 'assets' in relative.parts or path.is_symlink():
                    continue
                source = path.read_text(encoding='utf-8', errors='replace')
                item = {'repo': repo, 'path': str(relative), 'workspace_path': str(path.relative_to(ROOT)),
                        'area': area(relative), 'lines': len(source.splitlines()),
                        'keyword_lines': [i for i, line in enumerate(source.splitlines(), 1) if PATTERN.search(line)],
                        'security_literals': sorted(set(CODE.findall(source))), 'functions': []}
                if path.suffix == '.py':
                    try:
                        tree = ast.parse(source)
                        item['functions'] = functions(tree)
                        item['imports'] = [{'line': n.lineno, 'module': ('.' * n.level + (n.module or '')) if isinstance(n, ast.ImportFrom) else '',
                                            'names': [a.name for a in n.names]} for n in ast.walk(tree) if isinstance(n, (ast.Import, ast.ImportFrom))]
                        item['module_docstring'] = ast.get_docstring(tree) or ''
                    except SyntaxError as exc:
                        item['parse_error'] = f'{exc.lineno}: {exc.msg}'
                files.append(item)
    statuses = {repo: git(repo, 'status', '--short', '--branch') for repo in REPOS}
    counts = Counter((f['repo'], f['area']) for f in files)
    result = {'captured_at': datetime.now(ZoneInfo('Asia/Shanghai')).isoformat(),
              'scope': 'Current local source, including ignored local source; excludes dependencies, generated assets, runtime and migration evidence.',
              'statuses': statuses, 'counts': [{'repo': r, 'area': a, 'files': n} for (r, a), n in sorted(counts.items())],
              'files': files}
    (OUT / 'source_inventory.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({'captured_at': result['captured_at'], 'source_files': len(files),
                      'python_files': sum(f['path'].endswith('.py') for f in files),
                      'function_definitions': sum(len(f['functions']) for f in files),
                      'parse_errors': [f['workspace_path'] for f in files if 'parse_error' in f],
                      'counts': result['counts']}, ensure_ascii=False, indent=2))
    for f in files:
        if f['area'] != 'test' and f['keyword_lines']:
            print(f["workspace_path"], 'hits=', len(f['keyword_lines']), 'functions=', len(f['functions']))


if __name__ == '__main__':
    main()
