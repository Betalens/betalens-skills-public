"""One real factor run in an isolated, explicitly configured process."""
import argparse
import importlib.util
import json
from pathlib import Path
import resource
import os
import sys
import time
import traceback

import numpy as np
import pandas as pd
import yaml

from common import FACTOR_ROOT, write_json


def run(case_path):
    case = json.loads(case_path.read_text())
    root = case_path.parent
    report = {'case_id': case['case_id'], 'backend': case['backend'], 'factor': case['factor'],
              'status': 'running', 'started_at': pd.Timestamp.now(tz='Asia/Shanghai').isoformat(),
              'requested_start': case['config']['run']['start_date'],
              'requested_end': case['config']['run']['end_date']}
    started = time.perf_counter()
    try:
        # Register an installed CJK font for this process only. Exported charts
        # must remain readable without changing the user's matplotlib cache.
        font_path = os.environ.get('BETALENS_CJK_FONT')
        font = Path(font_path) if font_path else None
        if font is not None and font.is_file():
            from matplotlib import font_manager
            font_manager.fontManager.addfont(str(font))
        script = FACTOR_ROOT / case['script']
        module_name = 'acceptance_' + case['case_id'].replace('-', '_').replace(':', '_')
        spec = importlib.util.spec_from_file_location(module_name, script)
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
        config = case['config']
        config_path = root / 'input_config.yaml'
        config_path.write_text(yaml.safe_dump(config, allow_unicode=True, sort_keys=False))
        result = module.run_from_config(config_path, run_id=case['case_id'], output_dir=root / 'artifacts')
        bt = result.backtest
        nav = bt.nav.squeeze(axis='columns') if isinstance(bt.nav, pd.DataFrame) else bt.nav
        trades = bt.rebalance_log
        report.update(calculation_version=bt.calculation_version,
                      effective_start=str(nav.index.min()), effective_end=str(nav.index.max()),
                      nav_rows=len(nav), final_nav=float(nav.iloc[-1]),
                      trades=len(trades), execution_policy=bt.execution_policy,
                      data_sources=bt.data_sources,
                      factor_rows=len(result.factor_values) if result.factor_values is not None else 0,
                      profiling_present=result.profiling is not None,
                      neutralization_rows=len(result.neutralize_stats) if result.neutralize_stats is not None else 0,
                      experiment_export=getattr(result, 'experiment_export', None))
        checks = {'finite_nav': bool(np.isfinite(nav.to_numpy(dtype=float)).all()),
                  'has_factor_values': report['factor_rows'] > 0,
                  'has_execution': len(trades) > 0}
        factor_spec = config['factor_spec']
        if factor_spec.get('use_industry') or factor_spec.get('industry_inputs'):
            from factor_template import configured_industry_table
            report['industry_table'] = configured_industry_table()
        if config['meta'].get('strategy_type') != 'timing':
            controls = factor_spec.get('use_industry', False) or factor_spec.get('use_mktcap', False)
            enabled = factor_spec.get('neutralize', True) and controls
            stats = result.neutralize_stats
            if enabled:
                checks['neutralization_executed'] = stats is not None and not stats.empty and bool((~stats.skipped).any())
                if checks['neutralization_executed']:
                    done = stats.loc[~stats.skipped]
                    for column in ['mktcap_corr_after', 'industry_abs_mean_after']:
                        if column in done:
                            values = done[column].dropna().abs()
                            checks[column + '_near_zero'] = bool(len(values) and (values < 1e-7).all())
            else:
                checks['neutralization_disabled'] = stats is None or stats.empty
        for name in ['actual_weight', 'daily_weight']:
            weights = getattr(bt, name)
            checks[name + '_finite'] = bool(np.isfinite(weights.to_numpy(dtype=float)).all())
            checks[name + '_sums_to_one'] = bool(np.allclose(weights.sum(axis=1), 1, atol=1e-8))
        values = bt.daily_position_value.sum(axis=1)
        overlap = values.index.intersection(nav.index)
        checks['accounting_nav'] = bool(np.allclose(values.loc[overlap], nav.loc[overlap] * bt.initial_amount,
                                                   rtol=1e-9, atol=1e-5))
        pnl = bt.daily_pnl.sum(axis=1)
        checks['pnl_total'] = bool(np.allclose(pnl, bt.daily_pnl_total, rtol=1e-9, atol=1e-5))
        validation = result.pit_validation
        if validation is not None and not validation.empty and 'passed' in validation:
            checks['pit_membership'] = bool(validation.passed.all())
        if bt.check_trade_status and len(trades):
            status = bt._status_daily
            checks['no_suspended_execution'] = all(
                status.at[pd.Timestamp(row.datetime).normalize(), row.code] == 1
                for row in trades.itertuples() if row.code in status.columns)
        if 'expect_profiling' in case:
            checks['profiling_switch'] = report['profiling_present'] == case['expect_profiling']
        if 'expect_export' in case:
            receipt = report['experiment_export'] or {}
            checks['export_switch'] = receipt.get('status') == ('saved' if case['expect_export'] else 'disabled')
        checks['excel_switch'] = bool(list((root / 'artifacts').glob('*_dump.xlsx'))) == bool(config['run']['dump_excel'])
        html = list((root / 'artifacts').rglob('*.html'))
        checks['html_switch'] = (any(p.name.endswith('_report.html') for p in html)
                                 if config['run'].get('report_html', False) else not html)
        if bt.ftc or bt.ptc:
            checks['fees_enabled'] = len(trades) > 0 and float(trades.fee.sum()) > 0
        else:
            checks['fees_disabled'] = not len(trades) or float(trades.fee.sum()) == 0
        if bt.risk_config.enabled:
            checks['risk_triggered'] = not bt.risk_events.empty
        else:
            checks['risk_disabled'] = bt.risk_events.empty
        report['checks'] = checks
        warmup = getattr(result, 'warmup_coverage', None)
        if warmup is not None:
            report['warmup_prefix_dates'] = int(warmup.warmup_prefix.sum())
            report['first_eligible_factor_date'] = str(warmup.index[warmup.eligible].min())
            warmup.to_parquet(root / 'warmup_coverage.parquet')
        report['first_execution'] = str(trades.datetime.min()) if len(trades) else None
        report['status'] = 'passed' if all(checks.values()) else 'failed'
        for name in ['nav', 'actual_weight', 'daily_weight', 'daily_position_value', 'daily_pnl',
                     'daily_pnl_total', 'rebalance_log', 'execution_blocks', 'delist_events',
                     'valuation_adjustments', 'risk_events', 'valuation_audit', 'market_data_gaps', 'order_log']:
            frame = getattr(bt, name, None)
            if frame is not None:
                frame = frame.to_frame() if isinstance(frame, pd.Series) else frame.copy(deep=False)
                frame.attrs = {}
                frame.to_parquet(root / (name + '.parquet'))
        if result.factor_values is not None:
            result.factor_values.to_parquet(root / 'factor_values.parquet')
        if result.neutralize_stats is not None:
            result.neutralize_stats.to_parquet(root / 'neutralize_stats.parquet')
    except Exception as exc:
        report.update(status='failed', error_type=type(exc).__name__, error=str(exc),
                      traceback=traceback.format_exc())
        if type(exc).__name__ == 'PITUnavailableError':
            report['failure_category'] = 'data_coverage'
        elif type(exc).__name__ == 'BacktestDataError' and ('缺少' in str(exc) or '覆盖缺口' in str(exc)):
            report['failure_category'] = 'data_coverage'
    report['elapsed_seconds'] = time.perf_counter() - started
    report['peak_rss_bytes'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    write_json(root / 'result.json', report)
    print(json.dumps({k: report[k] for k in ['case_id', 'status', 'elapsed_seconds']}, ensure_ascii=False), flush=True)
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('case', type=Path)
    args = parser.parse_args()
    raise SystemExit(run(args.case))
