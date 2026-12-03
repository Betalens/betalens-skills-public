"""Check option effects against saved outputs from the real API matrix."""
from collections import Counter
import argparse
import json
from pathlib import Path
import zipfile

import numpy as np
import pandas as pd

from common import digest, write_json


def run(root):
    root = Path(root)
    freeze = json.loads((root / 'freeze.json').read_text())
    manifest = json.loads((root / 'matrix-manifest.json').read_text())
    rows = []
    for item in manifest:
        directory = root / 'matrix' / item['case_id']
        case = json.loads((directory / 'case.json').read_text())
        result_path = directory / 'result.json'
        result = json.loads(result_path.read_text()) if result_path.exists() else {}
        signature = digest({'config': case['config'], 'source_hash': freeze['source_hash'],
                            'data_hash': freeze['data_hash']})
        row = {**item, 'status': 'pending', 'signature': signature}
        if case.get('signature') != signature:
            rows.append(row)
            continue
        if result.get('status') != 'passed':
            row.update(status=result.get('status', 'pending'), error=result.get('error'))
            if '行业中性化无可用标签' in str(row.get('error', '')):
                row['failure_category'] = 'data_coverage'
            rows.append(row)
            continue
        try:
            config = case['config']
            variant = item['variant']
            factor = pd.read_parquet(directory / 'factor_values.parquet')
            trades = pd.read_parquet(directory / 'rebalance_log.parquet')
            events = pd.read_parquet(directory / 'risk_events.parquet')
            artifacts = directory / 'artifacts'
            checks = {'recorded_checks': bool(result.get('checks')) and all(result['checks'].values()),
                      'database_prices': result['data_sources']['prices'] == 'database',
                      'database_status': result['data_sources']['trade_status'] == 'database'}
            for flag, pattern in [('dump_excel', '*_dump.xlsx'), ('report_html', '*_report.html')]:
                files = list(artifacts.glob(pattern))
                checks[flag] = bool(files) == bool(config['run'].get(flag, False))
                if files and flag == 'dump_excel':
                    with zipfile.ZipFile(files[0]) as book:
                        checks['excel_workbook_readable'] = b'name="nav"' in book.read('xl/workbook.xml')
            checks['profiling'] = result['profiling_present'] == bool(config['run']['include_profiling'])
            receipt = json.loads((artifacts / 'experiment_export.json').read_text())
            export = bool(config['experiment_export']['enabled'])
            checks['export'] = receipt['status'] == ('saved' if export else 'disabled')
            if export:
                checks['export_store'] = (directory / 'experiments.lmdb' / 'data.mdb').stat().st_size > 0
            strategy = trades.loc[trades.source.eq('strategy')]
            fee = config['run'].get('ftc', 0) + config['run'].get('ptc', 0) * strategy.signed_shares.abs() * strategy.price
            checks['fee_formula'] = bool(np.allclose(strategy.fee, fee, rtol=1e-10, atol=1e-8))
            risk = config['run'].get('risk') or {}
            expected_reasons = {name for name in ['stop_loss', 'take_profit'] if risk.get(name)}
            checks['risk_reasons'] = set(events.reason) == expected_reasons
            if variant.startswith(('winsorize_', 'standardize_')):
                raw_path = root / 'matrix' / ('random__RANDOM__winsorize_none__' + item['backend']) / 'factor_values.parquet'
                raw = pd.read_parquet(raw_path).set_index(['信号日', '股票代码'])['因子值'].sort_index()
                actual = factor.set_index(['信号日', '股票代码'])['因子值'].sort_index()
                method = variant.split('_', 1)[1]
                def transform(values):
                    if method == 'none':
                        return values
                    if variant.startswith('winsorize_'):
                        if method == 'mad':
                            center = values.median()
                            width = (values - center).abs().median() * 3
                            low, high = center - width, center + width
                        elif method == 'percentile':
                            low, high = values.quantile([.03, .97])
                        else:
                            low, high = values.mean() - 3 * values.std(), values.mean() + 3 * values.std()
                        return values.clip(low, high)
                    if method == 'zscore':
                        return (values - values.mean()) / values.std()
                    if method == 'rank':
                        return values.rank() / values.count()
                    return (values - values.min()) / (values.max() - values.min())
                expected = raw.groupby(level=0).transform(transform)
                checks['independent_preprocessing'] = actual.index.equals(expected.index) and bool(
                    np.allclose(actual, expected, rtol=1e-10, atol=1e-10, equal_nan=True))
            if variant.startswith('quantiles_'):
                count = int(variant.rsplit('_', 1)[1])
                checks['quantile_count'] = bool(factor.groupby('信号日')['分组'].nunique().eq(count).all())
            if variant == 'static_universe':
                checks['static_universe'] = set(factor['股票代码']) == set(config['run']['universe'])
            if variant in {'execution_open', 'execution_close', 'price_time_map'}:
                clock = '09:30:00' if variant == 'execution_open' else '15:00:00'
                checks['execution_clock'] = set(pd.to_datetime(strategy.datetime).dt.strftime('%H:%M:%S')) == {clock}
            if variant in {'long_only', 'short_only'} or variant.startswith('timing_side_'):
                weights = pd.read_parquet(directory / 'actual_weight.parquet').drop(columns='cash')
                long = variant in {'long_only', 'timing_side_long'}
                checks['position_side'] = bool((weights >= -1e-12).all().all() if long else (weights <= 1e-12).all().all())
            if variant.startswith('neutralize_') or variant.startswith('industry_'):
                enabled = config['factor_spec'].get('neutralize') and (
                    config['factor_spec'].get('use_industry') or config['factor_spec'].get('use_mktcap'))
                checks['neutralization_effect'] = bool(result['neutralization_rows']) == bool(enabled)
            row.update(status='passed' if all(checks.values()) else 'failed', checks=checks)
            if not all(checks.values()):
                row['error'] = '选项产物核验未通过：' + ', '.join(k for k, v in checks.items() if not v)
                row['failure_category'] = 'option_behavior'
        except Exception as exc:
            row.update(status='failed', error=str(exc))
        rows.append(row)
    audit = {'source_hash': freeze['source_hash'], 'data_hash': freeze['data_hash'],
             'updated_at': pd.Timestamp.now(tz='Asia/Shanghai').isoformat(),
             'counts': dict(Counter(r['status'] for r in rows)), 'cases': rows,
             'scope': 'Real matrix results plus independent preprocessing, fee, risk, file, clock and position checks'}
    write_json(root / 'option-effects-audit.json', audit)
    return audit


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    result = run(args.output)
    print(json.dumps(result['counts']))
