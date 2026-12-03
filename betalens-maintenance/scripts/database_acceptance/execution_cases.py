"""Real-price execution boundary checks; target orders are explicit test inputs."""
import argparse
from pathlib import Path
import os
import warnings

import numpy as np
import pandas as pd

from common import Database, DEFAULT_ENV, write_json


def run(output, env_file=DEFAULT_ENV):
    db = Database(env_file)
    output = Path(output)
    results = []
    for backend in ['postgres', 'clickhouse']:
        os.environ.update(db.child_env(backend))
        from betalens.backtest import BacktestBase
        from betalens.datafeed import Datafeed, SchemaError
        from betalens.datafeed.pool import close_all_pools

        def execute(name, weights, end, **options):
            print('execution', backend, name, flush=True)
            directory = output / backend / name
            directory.mkdir(parents=True, exist_ok=True)
            saved = directory / 'result.json'
            if saved.exists():
                import json
                previous = json.loads(saved.read_text())
                if previous.get('status') == 'passed':
                    results.append(previous)
                    return
            row = {'backend': backend, 'case': name}
            try:
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter('always', DeprecationWarning)
                    bt = BacktestBase(weights, name, 1_000_000, end_date=end, verbose=False, **options)
                checks = {'has_execution': not bt.rebalance_log.empty,
                          'finite_nav': bool(np.isfinite(bt.nav).all()),
                          'pnl_total': bool(np.allclose(bt.daily_pnl.sum(axis=1), bt.daily_pnl_total, atol=1e-5))}
                if bt.check_trade_status:
                    checks['no_halted_fills'] = all(bt._status_daily.at[pd.Timestamp(r.datetime).normalize(), r.code] == 1
                                                   for r in bt.rebalance_log.itertuples())
                else:
                    checks['disabled_is_labelled'] = bt.execution_policy['suspension'] == 'disabled'
                if options.get('trade_status_mode', 'to_cash') != 'to_cash':
                    checks['deprecated_mode_warns'] = any(issubclass(w.category, DeprecationWarning) for w in caught)
                if bt.risk_config.enabled:
                    checks['real_risk_trigger'] = not bt.risk_events.empty
                    checks['risk_executes_after_observation'] = all(pd.isna(r.execution_ts) or r.execution_ts > r.trigger_ts
                                                                 for r in bt.risk_events.itertuples())
                if name.startswith('halt'):
                    checks['halt_observed'] = not bt.execution_blocks.empty and 'suspended' in set(bt.execution_blocks.reason)
                if name == 'delisting':
                    checks['delist_observed'] = not bt.delist_events.empty
                    checks['hindsight_label'] = bt.execution_policy['uses_hindsight']
                    checks['no_reentry_after_delist'] = all(r.datetime < pd.Timestamp(retired['delist_date'])
                                                         for r in bt.rebalance_log.itertuples())
                if options.get('ftc') or options.get('ptc'):
                    checks['fees_applied'] = float(bt.rebalance_log.fee.sum()) > 0
                row.update(status='passed' if all(checks.values()) else 'failed', checks=checks,
                           trades=len(bt.rebalance_log), final_nav=float(bt.nav.iloc[-1]),
                           execution_policy=bt.execution_policy)
                for key in ['nav', 'rebalance_log', 'execution_blocks', 'delist_events', 'valuation_adjustments', 'risk_events']:
                    value = getattr(bt, key)
                    value = value.to_frame() if isinstance(value, pd.Series) else value.copy()
                    value.attrs = {}
                    value.to_parquet(directory / (key + '.parquet'))
                return bt
            except Exception as exc:
                row.update(status='failed', error_type=type(exc).__name__, error=str(exc))
            finally:
                results.append(row)
                write_json(directory / 'result.json', row)
                write_json(output / 'execution-results.json', results)

        normal = pd.DataFrame({'600000.SH': [1.0, 0.0], 'cash': [0.0, 1.0]},
                              index=pd.to_datetime(['2024-01-02 00:10', '2024-06-28 00:10']))
        for name, risk in [('risk_off', None), ('risk_stop', {'stop_loss': .01}),
                           ('risk_take', {'take_profit': .01}), ('risk_both', {'stop_loss': .01, 'take_profit': .01})]:
            execute(name, normal, '2024-06-28', risk=risk)
        execute('fees_and_open', normal, '2024-06-28', metric='open', ftc=5, ptc=.001)
        execute('custom_clock', normal, '2024-06-28', metric='close', price_time_map={'close': '15:00:00'})
        execute('status_disabled', normal, '2024-06-28', check_trade_status=False)
        flat_gap = pd.DataFrame({'000033.SZ': [1., 0., 0.], 'cash': [0., 1., 1.]},
                                index=pd.to_datetime(['2008-01-02', '2008-12-30', '2015-05-21']))
        execute('unexposed_historical_quote_gap', flat_gap, '2015-05-29')

        candidates = db.pg(f"SELECT DISTINCT security_code,trade_date FROM {db.schema}.stock_suspension_intervals_versions WHERE suspend_type='S' AND trade_date BETWEEN '2024-01-10' AND '2024-06-01' AND security_code ~ '^(00|30|60|68)[0-9]{{4}}\\.(SZ|SH)$' ORDER BY trade_date,security_code LIMIT 50")
        halt = None
        for candidate in candidates:
            code, day = candidate['security_code'], pd.Timestamp(candidate['trade_date'])
            with Datafeed('stock_suspension_intervals_versions') as feed:
                status = feed.query_trade_status_matrix([code], [str(day.date())], granularity='day')
            if pd.isna(status.iloc[0, 0]) or status.iloc[0, 0] != 0:
                continue
            with Datafeed('market_daily_post_adjusted') as feed:
                bars = feed.query_backtest_bars([code], str((day - pd.Timedelta(days=60)).date()),
                                               str((day + pd.Timedelta(days=60)).date()))
            before = bars.loc[bars.trade_date.lt(day) & bars.volume.gt(0)]
            after = bars.loc[bars.trade_date.gt(day) & bars.volume.gt(0)]
            if len(before) and len(after):
                halt = code, day, before.trade_date.iloc[-1], after.trade_date.iloc[-1]
                break
        if halt:
            code, day, first, end = halt
            weights = pd.DataFrame({code: [1., 0.], 'cash': [0., 1.]}, index=[first, day])
            base = execute('halt_pending_sell', weights, end.date())
            for mode in ['hold', 'redistribute', 'as_normal', 'report_only']:
                execute('halt_legacy_' + mode, weights, end.date(), trade_status_mode=mode)
        else:
            results.append({'backend': backend, 'case': 'halt_pending_sell', 'status': 'blocked', 'error': 'No verified real halt/resumption case found'})

        retired_candidates = db.pg(f"SELECT security_code,delist_date FROM {db.schema}.stock_profile WHERE delist_date BETWEEN '2023-01-01' AND '2024-12-31' AND market IN ('主板','创业板','科创板') ORDER BY delist_date,security_code LIMIT 15")
        for retired in retired_candidates:
            end = pd.Timestamp(retired['delist_date']) + pd.Timedelta(days=15)
            with Datafeed('market_daily_post_adjusted') as feed:
                bars = feed.query_backtest_bars([retired['security_code']], str((end - pd.Timedelta(days=365)).date()), str(end.date()))
            normal_bars = bars.loc[bars.volume.gt(0)]
            if len(normal_bars) < 2:
                continue
            first = normal_bars.trade_date.iloc[0]
            weights = pd.DataFrame({retired['security_code']: [1., 1.], 'cash': [0., 0.]},
                                   index=[first, pd.Timestamp(retired['delist_date'])])
            execute('delisting', weights, end.date())
            break
        else:
            results.append({'backend': backend, 'case': 'delisting', 'status': 'blocked', 'error': 'No real priced delisting case found'})

        for name, query in [
            ('unknown_metric', lambda: Datafeed('market_daily_post_adjusted').query_daily_market(['000001.SZ'], '2024-01-02', '2024-01-03', ['__invalid__'])),
            ('missing_finance_dimensions', lambda: Datafeed('fundamental_periodic').query_time_range(['000001.SZ'], metric='revenue')),
            ('removed_lot_size', lambda: BacktestBase(normal, 'invalid', 1e6, lot_size=100)),
            ('invalid_risk', lambda: BacktestBase(normal, 'invalid', 1e6, risk={'stop_loss': -1})),
            ('pending_entry_quote_gap', lambda: BacktestBase(
                pd.DataFrame({'000033.SZ': [1.], 'cash': [0.]}, index=pd.to_datetime(['2015-05-19'])),
                'exposed_gap', 1e6, end_date='2015-05-29', verbose=False)),
        ]:
            try:
                query()
                row = {'backend': backend, 'case': name, 'status': 'failed', 'error': 'Invalid request was accepted'}
            except (ValueError, TypeError, SchemaError) as exc:
                row = {'backend': backend, 'case': name, 'status': 'expected_rejection', 'error_type': type(exc).__name__, 'error': str(exc)}
            results.append(row)
        close_all_pools()
        write_json(output / 'execution-results.json', results)
    return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--env', type=Path, default=DEFAULT_ENV)
    args = parser.parse_args()
    run(args.output, args.env)
