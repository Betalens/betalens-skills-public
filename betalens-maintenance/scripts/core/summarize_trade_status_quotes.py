"""Summarize completed read-only trade-status audits into a review workbook."""
from argparse import ArgumentParser
from pathlib import Path
import json
import re
import subprocess

import pandas as pd
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter


def load(path):
    return json.loads(path.read_text())


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('--audit-dir', type=Path, required=True)
    parser.add_argument('--runtime-dir', type=Path, required=True)
    args = parser.parse_args()
    root = args.audit_dir
    universe = load(root / 'universe-coverage.json')
    profiles = {r['security_code']: r for r in universe['postgres']['profile']}
    daily = {t: pd.read_csv(root / t / 'daily-gaps.csv') for t in ('postgres', 'clickhouse')}
    summaries = {t: load(root / t / 'summary.json') for t in daily}
    for target, rows in daily.items():
        assert rows.duplicated(['code', 'trade_date']).sum() == 0
        assert len(rows) == summaries[target]['gap_cells']
        assert rows.code.nunique() == summaries[target]['gap_securities']
        assert len(summaries[target]['years']) == 22
    comparison = daily['postgres'][['code', 'trade_date']].merge(
        daily['clickhouse'][['code', 'trade_date']], on=['code', 'trade_date'],
        how='outer', indicator=True)
    comparison['postgres_gap'] = comparison['_merge'].ne('right_only')
    comparison['clickhouse_gap'] = comparison['_merge'].ne('left_only')
    assert not comparison['_merge'].eq('left_only').any()
    differences = comparison.loc[comparison['_merge'].ne('both')].copy()
    comparison.drop(columns='_merge', inplace=True)
    comparison.sort_values(['code', 'trade_date'], inplace=True)
    stock_rows = []
    for code, rows in comparison.groupby('code', sort=True):
        profile = profiles.get(code, {})
        stock_rows.append(dict(code=code, current_name=profile.get('name'),
            current_list_status=profile.get('list_status'), list_date=profile.get('list_date'),
            delist_date=profile.get('delist_date'), first_exception=rows.trade_date.min(),
            last_exception=rows.trade_date.max(), postgres_days=int(rows.postgres_gap.sum()),
            clickhouse_days=int(rows.clickhouse_gap.sum()),
            cause_review='待逐份公告核实；缺行情本身不能证明暂停上市'))
    stocks = pd.DataFrame(stock_rows).sort_values(['clickhouse_days', 'code'], ascending=[False, True])
    stocks.to_csv(root / 'all-exception-stocks.csv', index=False, encoding='utf-8-sig')
    comparison.to_csv(root / 'all-exception-days.csv', index=False, encoding='utf-8-sig')

    intervals = []
    for target in daily:
        frame = pd.read_csv(root / target / 'gap-intervals.csv')
        # Older resumed receipts did not retain price edges; omit those fields.
        frame = frame.drop(columns=['first', 'last'], errors='ignore')
        frame.rename(columns={'name': 'current_name', 'list_status': 'current_list_status'}, inplace=True)
        frame.insert(0, 'backend', target)
        intervals.append(frame)
    intervals = pd.concat(intervals, ignore_index=True)
    intervals.to_csv(root / 'all-exception-intervals.csv', index=False, encoding='utf-8-sig')

    expression = r'(?:正常交易日缺少有效行情[^\n:]*|交易状态未确认或缺少有效行情[^\n:]*):\s*(\d{6}\.(?:SZ|SH|BJ))\s+(\d{4}-\d{2}-\d{2})'
    result = subprocess.run(['rg', '--json', '-g', '*.txt', '-g', '*.log', '-g', '*.json',
        '-g', '!**/artifacts/**', expression, str(args.runtime_dir)], capture_output=True, text=True)
    if result.returncode not in (0, 1):
        raise RuntimeError(result.stderr)
    failures = []
    for line in result.stdout.splitlines():
        record = json.loads(line)
        if record['type'] != 'match':
            continue
        data = record['data']
        for code, day in re.findall(expression, data['lines']['text']):
            failures.append(dict(code=code, date=day, evidence_file=data['path']['text'],
                                 line=data['line_number']))
    failure_frame = pd.DataFrame(failures).drop_duplicates()
    failure_frame.to_csv(root / 'all-observed-failure-evidence.csv', index=False, encoding='utf-8-sig')
    current = load(root / 'reported-failures-current-status.json')
    pg = {(r['code'], r['date']): r for r in current['postgres']}
    ch = {(r['code'], r['date']): r for r in current['clickhouse']}
    reported = []
    for (code, day), rows in failure_frame.groupby(['code', 'date'], sort=True):
        assert (code, day) in pg and (code, day) in ch, '新增已报错例外需要再查询当前状态'
        reported.append(dict(code=code, current_name=profiles.get(code, {}).get('name'),
            reported_date=day, postgres_status=pg[(code, day)]['current_daily'],
            clickhouse_status=ch[(code, day)]['current_daily'],
            evidence_count=len(rows), sample_evidence=rows.iloc[0].evidence_file))
    reported = pd.DataFrame(reported)
    for column in ('postgres_status', 'clickhouse_status'):
        reported[column] = reported[column].map(lambda value: '未知' if pd.isna(value) else str(int(value)))
    reported.to_csv(root / 'reported-exceptions.csv', index=False, encoding='utf-8-sig')

    unknown = load(root / 'reference-unknown-review.json')
    unknown_rows = [dict(backend=t, code=r['code'], first=r['first'], last=r['last'],
        days=r['days'], lifecycle=json.dumps(r['lifecycle'], ensure_ascii=False),
        all_before_listing=r['all_before_listing']) for t, rows in unknown.items() for r in rows]
    special = load(root / 'special-code-review.json')
    special_rows = []
    for t, value in special.items():
        raw = {r['security_code']: r for r in value['special_codes']}
        for code in ['000022.SZ', '000043.SZ', '300114.SZ', '201872.SZ', 'T600018.SH']:
            stock = raw.get(code, {})
            special_rows.append(dict(backend=t, code=code, quote_rows=stock.get('rows', 0),
                first_quote=stock.get('first'), last_quote=stock.get('last'),
                reference_unknown_days=sum(r['by_code'][code]['unknown_days'] for r in value['year_status']),
                reason='不在常规状态证券池，身份或上市范围证据缺失'))
    annual = pd.DataFrame([dict(backend=t, year=y['year'], open_days=y['days'],
        gap_cells=y['quote_gap_cells'], gap_securities=y['gap_securities'],
        reference_unknown_cells=y['reference_unknown_cells'])
        for t, s in summaries.items() for y in s['years']])
    notes = pd.DataFrame([
        ('范围', '2005-01-04 至 2026-12-07；5325 个 SSE 开市日；BSE 沿用已有 SSE 参考日历口径'),
        ('覆盖', '分别读取两库全部年度可信发布，校验版本清单、范围及内容哈希，再遍历所有证券与开市日'),
        ('异常定义', '参考状态推定为 1，但缺少研究可得、有限且大于零的原始收盘价；最终日频状态为未知'),
        ('原因界限', '完整冲突清单不等于全部已证实暂停上市；逐只公告语义核实尚未完成'),
        ('报错条件', '这类缺口在持仓或有效待成交目标涉及该证券时才触发回测异常'),
        ('历史边界', '现库行情始于 2005 年；不声称已核验此前行情。档案含已退市证券'),
        ('名称口径', 'current_name 是当前档案名称，不能解释为异常日名称；历史时点名称读取 namechange 区间，缺失不回填当前名称'),
        ('历史可知性', '历史名称可得时间含公告次日假设；不据此声称已经验证当时来源版本或严格 PIT'),
        ('身份边界', '池外历史代码、参考状态未知和当前档案缺失证券另表列出，不推定正常'),
        ('状态含义', '0=阻止日频交易；1=候选正常；未知=证据或行情不足；瞬时 1 只表示未报告停牌'),
        ('核验', '原始/复权有效日期差异涉及 12 只，差异全部在对应 A 股/北交所上市前'),
        ('执行', '全程只读数据库；未补价、未发布修复、未修改核心回测代码'),
    ], columns=['项目', '说明'])
    tables = {'说明': notes, '股票总表': stocks, '异常区间': intervals,
        '全部异常日期': comparison, '已报错股票核对': reported,
        '历史报错证据': failure_frame, '年度覆盖': annual,
        '两库差异': differences.drop(columns='_merge'), '参考状态未知': pd.DataFrame(unknown_rows),
        '池外历史代码': pd.DataFrame(special_rows)}
    name_review = root / 'name-history-review.json'
    if name_review.exists():
        tables['历史名称实查'] = pd.DataFrame([
            dict(backend=t, **row) for t, value in load(name_review).items()
            for row in value['query_names_api_samples']])
    path = root / '交易状态与行情完整排查.xlsx'
    with pd.ExcelWriter(path, engine='openpyxl') as writer:
        for name, frame in tables.items():
            frame.to_excel(writer, sheet_name=name, index=False)
            sheet = writer.book[name]
            sheet.freeze_panes = 'A2'
            sheet.auto_filter.ref = sheet.dimensions
            for cell in sheet[1]:
                cell.font = Font(color='FFFFFF', bold=True)
                cell.fill = PatternFill('solid', fgColor='24527A')
            for index, column in enumerate(frame.columns, 1):
                width = min(65, max(14, len(str(column))+2,
                    max((len(str(v)) for v in frame[column].head(100)), default=0)+2))
                sheet.column_dimensions[get_column_letter(index)].width = width
    verification = dict(complete=True, start='2005-01-04', end='2026-12-07',
        open_days=summaries['postgres']['checked_open_days'],
        union_exception_securities=len(stocks), union_exception_cells=len(comparison),
        postgres=summaries['postgres']['gap_cells'], clickhouse=summaries['clickhouse']['gap_cells'],
        reported_exception_securities=int(reported.code.nunique()),
        extra_clickhouse_days=len(differences),
        special_identity_codes=sorted({r['code'] for r in special_rows}),
        years_verified={t: len(s['years']) for t, s in summaries.items()},
        workbook=str(path))
    (root / 'verification.json').write_text(json.dumps(verification, ensure_ascii=False, indent=2)+'\n')
    print(json.dumps(verification, ensure_ascii=False))


if __name__ == '__main__':
    main()
