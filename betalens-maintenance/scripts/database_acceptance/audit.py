"""Read-only stratified business audit of the configured production databases."""
from collections import Counter
from datetime import date
from decimal import Decimal, localcontext
import json
from pathlib import Path

import yaml

from common import Database, DEFAULT_ENV, digest, keyed_rows, normalize, versions, write_json


def run(output, env_file=DEFAULT_ENV):
    output = Path(output)
    db = Database(env_file)
    config = Path(db.e.get('BETALENS_DB_MANAGER_CONFIG', Path.home() / '.config/betalens/db-manager'))
    report = {'seed': 20261116, 'versions': versions(), 'tables': [], 'failures': [], 'status': 'running'}
    tables = {p.stem: yaml.safe_load(p.read_text()) for p in sorted((config / 'tables').glob('*.yaml'))}
    report['scope'] = {'tables': sorted(tables), 'targets': ['postgres', 'clickhouse'], 'sample_per_stratum': 20}
    for name, spec in tables.items():
        saved = output / 'tables' / (name + '.json')
        if saved.exists():
            report['tables'].append(json.loads(saved.read_text()))
            continue
        print('audit', name, flush=True)
        result = {'table': name, 'checks': [], 'errors': []}
        try:
            fields = {f['name']: f for f in spec['fields']}
            keys = spec['keys']
            time_field = spec.get('time_field')
            dims = [n for n in ['asset_type', 'statement_type', 'report_type'] if n in fields]
            year = f'toYear(`{time_field}`)' if time_field else 'toUInt16(0)'
            expr = [year + ' AS year', *('`' + d + '`' for d in dims), 'count() AS rows']
            if time_field:
                expr += [f'min(`{time_field}`) AS first', f'max(`{time_field}`) AS last']
            required = [f['name'] for f in spec['fields'] if not f.get('nullable', True)]
            expr += [f'countIf(isNull(`{f}`)) AS null_{f}' for f in required]
            key_expr = ','.join('`' + k + '`' for k in keys)
            # Streaming bounded aggregation: 20 stable keys for every year/type.
            hash_expr = "cityHash64(concatWithSeparator('|'," + ','.join('toString(`' + k + '`)' for k in keys) + ",'20261116'))"
            expr += [f'groupArraySorted(20)(({hash_expr},{key_expr})) AS samples']
            groups = ','.join(['year', *('`' + d + '`' for d in dims)])
            strata = db.ch(f'SELECT {",".join(expr)} FROM `{db.database}`.`{name}` FINAL GROUP BY {groups} ORDER BY {groups}')
            pg_groups = [(f'EXTRACT(YEAR FROM "{time_field}")::integer AS year' if time_field else '0 AS year'), *('"' + d + '"' for d in dims), 'count(*) AS rows']
            pg_strata = db.pg(f'SELECT {",".join(pg_groups)} FROM "{db.schema}"."{name}" GROUP BY {groups.replace("`", chr(34))} ORDER BY {groups.replace("`", chr(34))}')
            totals = lambda rows: {(int(r['year']) if r['year'] is not None else None, *(r[d] for d in dims)): int(r['rows']) for r in rows}
            result['counts_equal'] = totals(strata) == totals(pg_strata)
            result['strata'] = [{k: v for k, v in row.items() if k != 'samples'} for row in strata]
            result['postgres_strata'] = pg_strata
            result['required_nulls'] = {f: sum(int(r['null_' + f]) for r in strata) for f in required}
            wanted = [tuple(sample[1:]) for row in strata for sample in row['samples']]
            types = {n: f['type'] for n, f in fields.items()}
            wanted = [tuple(date.fromisoformat(v) if types[k] == 'date' else int(v) if types[k] == 'integer' else v
                            for k, v in zip(keys, row)) for row in wanted]
            selected = [f for f in fields if f != 'ingested_at']
            readback = {}
            pg_reference = None
            for target in ('postgres', 'clickhouse'):
                raw = keyed_rows(db, target, name, keys, wanted, selected, reference_rows=pg_reference)
                if target == 'postgres':
                    pg_reference = raw
                result[target + '_sample_count'] = len(raw)
                normalized = [{n: normalize(row.get(n), types[n]) for n in selected} for row in raw]
                readback[target] = {tuple(row[k] for k in keys): row for row in normalized}
                rules = Counter()
                examples = []
                for row in raw:
                    issues = []
                    for f in required:
                        if row.get(f) is None:
                            issues.append('required:' + f)
                    if name.startswith('market_daily'):
                        numbers = {n: Decimal(str(row[n])) if row.get(n) is not None else None
                                   for n in ['open', 'high', 'low', 'close', 'volume', 'amount', 'average_price', 'adjustment_factor']}
                        if all(numbers[n] is not None for n in ['open', 'high', 'low', 'close']):
                            if not numbers['low'] <= min(numbers['open'], numbers['close']) <= max(numbers['open'], numbers['close']) <= numbers['high']:
                                issues.append('ohlc_bounds')
                        for n in ['volume', 'amount']:
                            if numbers[n] is not None and numbers[n] < 0:
                                issues.append('negative_' + n)
                        if name == 'market_daily_post_adjusted':
                            with localcontext() as ctx:
                                ctx.prec = 80
                                for n in ['open', 'high', 'low', 'close', 'previous_close', 'change']:
                                    if row.get(n) is not None and row.get('raw_' + n) is not None:
                                        expected = Decimal(str(row['raw_' + n]))
                                        if row.get('asset_type') != 'index' and numbers['adjustment_factor'] is not None:
                                            expected *= numbers['adjustment_factor']
                                        if abs(expected - Decimal(str(row[n]))) > Decimal('0.00000001'):
                                            issues.append('post_adjustment_' + n)
                    if name == 'index_membership' and row.get('weight') is not None and not 0 <= Decimal(str(row['weight'])) <= 100:
                        issues.append('weight_range')
                    if row.get('valid_to') and str(row['valid_to']) < str(row.get('valid_from') or ''):
                        issues.append('interval_reversed')
                    rules.update(issues)
                    if issues and len(examples) < 20:
                        examples.append({'key': [row[k] for k in keys], 'issues': issues})
                result[target + '_rules'] = dict(rules)
                result[target + '_rule_examples'] = examples
                result[target + '_duplicates'] = len(normalized) - len(readback[target])
            differences = []
            for key in readback['postgres'].keys() | readback['clickhouse'].keys():
                a, b = readback['postgres'].get(key), readback['clickhouse'].get(key)
                if a != b:
                    differences.append({'key': key, 'fields': [n for n in selected if (a or {}).get(n) != (b or {}).get(n)]})
            result['sampled_keys'] = len(wanted)
            result['sample_hashes'] = {t: digest(sorted(rows.values(), key=lambda r: str([r[k] for k in keys]))) for t, rows in readback.items()}
            result['mismatches'] = differences[:100]
            result['mismatch_count'] = len(differences)
            write_json(output / 'samples' / (name + '.json'), list(readback['postgres'].values()))
            result['passed'] = (result['counts_equal'] and not differences and not any(result['required_nulls'].values())
                                and all(result[t + '_sample_count'] == len(wanted) and not result[t + '_rules']
                                        and not result[t + '_duplicates'] for t in readback))
        except Exception as exc:
            result['errors'].append(f'{type(exc).__name__}: {exc}')
            result['passed'] = False
        write_json(saved, result)
        report['tables'].append(result)
        write_json(output / 'business-audit.json', report)
    report['failures'] = [r['table'] for r in report['tables'] if not r['passed']]
    report['status'] = 'passed' if not report['failures'] else 'failed'
    write_json(output / 'business-audit.json', report)
    return report


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--env', type=Path, default=DEFAULT_ENV)
    args = parser.parse_args()
    run(args.output, args.env)
