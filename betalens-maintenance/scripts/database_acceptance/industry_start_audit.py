"""Confirm local research-query boundaries, distinct from raw history dates."""
import argparse
from datetime import datetime
import json
from pathlib import Path

from betalens.datafeed import Datafeed
from common import write_json


def run(output, backend):
    checks = []
    samples = ['000001.SZ', '600000.SH', '300750.SZ']
    research = Datafeed('security_industry_membership')
    try:
        for scheme, dates in [
            ('CITICS', ['2005-01-04', '2019-12-01', '2020-01-02', '2020-01-03']),
            ('SW2021', ['2005-01-04', '2021-07-30', '2021-07-31', '2021-08-01', '2021-08-02']),
            ('SW2014', ['2013-12-31', '2014-01-01', '2024-01-02']),
            (None, ['2005-01-04', '2020-01-03', '2021-07-30', '2021-08-01', '2021-08-02']),
        ]:
            for date in dates:
                for level in [1, 2, 3]:
                    row = {'scheme_code': scheme, 'query_date': date, 'level': level}
                    try:
                        frame = research.query_industry(samples, date, scheme_code=scheme, level=level)
                        row.update(status='returned', known_labels=int(frame.ind_code.notna().sum()),
                                   labels=frame[['code', 'ind_code', 'ind_name']].to_dict('records'))
                    except Exception as exc:
                        row.update(status='rejected', error_type=type(exc).__name__, error=str(exc))
                    checks.append(row)
    finally:
        research.close()
    pool_checks = []
    universe = Datafeed('index_membership')
    membership = Datafeed('security_industry_membership')
    try:
        for scheme, date in [('CITICS', '2020-01-03'), ('SW2021', '2021-08-02')]:
            codes = universe.get_index_universe('000906.SH', date)
            for level in [1, 2, 3]:
                frame = membership.query_industry(codes, date, scheme_code=scheme, level=level)
                unknown = frame.loc[frame.ind_code.isna(), 'code'].tolist()
                pool_checks.append({'scheme_code': scheme, 'date': date, 'level': level,
                                    'index_code': '000906.SH', 'universe_count': len(codes),
                                    'known_labels': int(frame.ind_code.notna().sum()),
                                    'unknown_codes': unknown})
    finally:
        universe.close()
        membership.close()
    strict_checks = []
    strict = Datafeed('stock_industry_membership_versions')
    strict.pit_policy = 'strict'
    try:
        for scheme in ['SW2014', 'SW2021', 'CITICS']:
            row = {'scheme_code': scheme, 'date': '2024-01-02'}
            try:
                frame = strict.query_industry(samples, '2024-01-02', scheme_code=scheme)
                row.update(status='returned', known_labels=int(frame.ind_code.notna().sum()))
            except Exception as exc:
                row.update(status='rejected', error_type=type(exc).__name__, error=str(exc))
            strict_checks.append(row)
    finally:
        strict.close()
    result = {'backend': backend, 'queried_at': datetime.now().astimezone().isoformat(),
              'samples': samples, 'research_checks': checks, 'strict_checks': strict_checks,
              'pool_checks': pool_checks}
    write_json(output, result)
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--backend', required=True)
    args = parser.parse_args()
    result = run(args.output, args.backend)
    print(json.dumps({'backend': args.backend, 'checks': len(result['research_checks']),
                      'strict_checks': result['strict_checks']}, ensure_ascii=False))
