"""Workspace-only acceptance helpers. Credentials never enter artifacts."""
from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

import psycopg2
from psycopg2.extras import RealDictCursor, execute_values
import requests
from dotenv import dotenv_values

WORKSPACE = Path(os.environ.get('BETALENS_WORKSPACE', Path(__file__).resolve().parents[4]))
FACTOR_ROOT = Path(os.environ.get('BETALENS_FACTOR_ROOT', WORKSPACE / 'betalens-factor'))
DEFAULT_ENV = Path(os.environ['BETALENS_DB_MANAGER_ENV']) if os.environ.get('BETALENS_DB_MANAGER_ENV') else None


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     default=str).encode()).hexdigest()


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n')
    temporary.replace(path)


def identifier(value):
    if not re.fullmatch(r'[a-zA-Z_][a-zA-Z_0-9]*', value):
        raise ValueError('Invalid identifier')
    return value


def versions():
    return {name: subprocess.check_output(['git', '-C', str(WORKSPACE / name),
                                          'rev-parse', 'HEAD'], text=True).strip()
            for name in ['betalens', 'betalens-factor', 'betalens-db-manager']}


def source_hash():
    paths = []
    for root in [WORKSPACE / 'betalens' / 'betalens', FACTOR_ROOT]:
        for path in root.rglob('*.py'):
            if not any(p in {'.venv', '__pycache__', 'outputs', '.git', 'tests', 'database_acceptance'} for p in path.parts):
                paths.append(path)
    return digest([(str(p.relative_to(WORKSPACE)), hashlib.sha256(p.read_bytes()).hexdigest())
                   for p in sorted(paths)])


def process_identity(pid=None):
    """Use Linux start ticks as well as PID, so reused PIDs cannot look live."""
    pid = os.getpid() if pid is None else int(pid)
    try:
        fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        return {'pid': pid, 'start_ticks': fields[19], 'state': fields[0]}
    except (OSError, ValueError, IndexError):
        return None


def process_alive(identity):
    current = process_identity(identity['pid']) if identity else None
    return bool(current and current['state'] != 'Z'
                and current['start_ticks'] == identity.get('start_ticks'))


class Database:
    def __init__(self, env_file=DEFAULT_ENV):
        self.env_file = Path(env_file) if env_file else None
        file_values = dotenv_values(self.env_file, interpolate=False) if self.env_file else {}
        self.e = {**os.environ, **{k: v for k, v in file_values.items() if v is not None}}
        e = self.e
        self.schema = identifier(e.get('PGSCHEMA', 'betalens'))
        self.database = identifier(e.get('CLICKHOUSE_DB', 'betalens'))
        self.pg_args = dict(host=e['PGHOST'], port=int(e.get('PGPORT', 5432)),
                            dbname=e['PGDATABASE'], user=e['PGUSER'], password=e.get('PGPASSWORD', ''),
                            connect_timeout=5)
        self.http = requests.Session()

    def pg(self, query, args=None):
        with psycopg2.connect(**self.pg_args) as connection:
            connection.set_session(readonly=True)
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute('SET LOCAL statement_timeout=180000')
                cursor.execute(query, args)
                return [dict(r) for r in cursor.fetchall()]

    def ch(self, query):
        response = self.http.post(self.e['CLICKHOUSE_URL'], data=(query + ' FORMAT JSONEachRow').encode(),
                                 auth=(self.e['CLICKHOUSE_USER'], self.e.get('CLICKHOUSE_PASSWORD', '')),
                                 params={'readonly': 1, 'max_threads': 2, 'max_execution_time': 180,
                                         'max_memory_usage': 3 * 1024**3, 'max_final_threads': 1,
                                         'max_block_size': 1024,
                                         'max_bytes_before_external_group_by': 512 * 1024**2,
                                         'max_bytes_before_external_sort': 512 * 1024**2,
                                         'date_time_output_format': 'iso'}, timeout=(5, 190))
        if response.status_code != 200:
            raise RuntimeError(response.text[:2000])
        return [json.loads(line, parse_float=Decimal) for line in response.text.splitlines() if line]

    def child_env(self, backend):
        e = self.e
        result = dict(os.environ)
        for key in list(result):
            if key.startswith('BETALENS_DB_'):
                result.pop(key)
        result.update(BETALENS_BACKEND=backend, BETALENS_RUNTIME_DIR=str(WORKSPACE / 'runtime'),
                      BETALENS_FACTOR_ROOT=str(FACTOR_ROOT), MPLBACKEND='Agg',
                      OPENBLAS_NUM_THREADS='2', OMP_NUM_THREADS='2', MKL_NUM_THREADS='2',
                      PYTHONUNBUFFERED='1')
        pg = {'HOST': 'PGHOST', 'PORT': 'PGPORT', 'DATABASE': 'PGDATABASE', 'SCHEMA': 'PGSCHEMA',
              'USER': 'PGUSER', 'PASSWORD': 'PGPASSWORD'}
        ch = {'URL': 'CLICKHOUSE_URL', 'DATABASE': 'CLICKHOUSE_DB', 'USER': 'CLICKHOUSE_USER',
              'PASSWORD': 'CLICKHOUSE_PASSWORD'}
        result.update({'BETALENS_PG_' + k: e[v] for k, v in pg.items() if v in e})
        result.update({'BETALENS_CH_' + k: e[v] for k, v in ch.items() if v in e})
        return result


def normalize(value, logical_type):
    if value is None:
        return None
    if logical_type == 'numeric':
        return str(Decimal(str(value)).normalize())
    if logical_type == 'integer':
        return int(value)
    if logical_type == 'date':
        return str(value)[:10]
    if logical_type == 'timestamp':
        stamp = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return stamp.astimezone(timezone.utc).isoformat(timespec='microseconds')
    return str(value)


def keyed_rows(db, target, table, keys, wanted, fields, reference_rows=None):
    if not wanted:
        return []
    identifier(table)
    for field in [*keys, *fields]:
        identifier(field)
    result = []
    groups = {}
    evidence = {tuple(str(row[k]) for k in keys): row for row in reference_rows or []}
    for row in wanted:
        proof = evidence.get(tuple(str(v) for v in row), {})
        month = str(proof.get('event_date', 'all'))[:7] if target == 'clickhouse' else 'all'
        groups.setdefault(month, []).append(row)
    blocks = [values[offset:offset + 200] for values in groups.values() for offset in range(0, len(values), 200)]
    for block in blocks:
        if target == 'postgres':
            with psycopg2.connect(**db.pg_args) as connection:
                connection.set_session(readonly=True)
                with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute('SET LOCAL statement_timeout=180000')
                    names = ','.join('t."' + n + '"' for n in fields)
                    join = ' AND '.join('t."' + n + '"=k."' + n + '"' for n in keys)
                    aliases = ','.join('"' + n + '"' for n in keys)
                    query = f'SELECT {names} FROM "{db.schema}"."{table}" t JOIN (VALUES %s) AS k({aliases}) ON {join}'
                    execute_values(cursor, query, block, page_size=200)
                    result.extend(dict(r) for r in cursor.fetchall())
        else:
            def literal(value):
                return "'" + str(value).replace('\\', '\\\\').replace("'", "\\'") + "'"
            names = ','.join('`' + n + '`' for n in fields)
            columns = '(' + ','.join('`' + n + '`' for n in keys) + ')'
            values = ','.join('(' + ','.join(literal(v) for v in row) + ')' for row in block)
            if len(keys) == 1:
                columns = '`' + keys[0] + '`'
                values = ','.join(literal(r[0]) for r in block)
            extra = ''
            dates = sorted({str(evidence[tuple(str(v) for v in row)]['event_date'])
                            for row in block if evidence.get(tuple(str(v) for v in row), {}).get('event_date')})
            if dates:
                extra += ' AND event_date IN (' + ','.join(literal(d) for d in dates) + ')'
            for key in ['security_code', 'index_code', 'asset_type']:
                if key in keys:
                    extra += ' AND `' + key + '` IN (' + ','.join(literal(v) for v in sorted({row[keys.index(key)] for row in block})) + ')'
            result.extend(db.ch(f'SELECT {names} FROM `{db.database}`.`{table}` FINAL WHERE {columns} IN ({values}){extra}'))
    return result
