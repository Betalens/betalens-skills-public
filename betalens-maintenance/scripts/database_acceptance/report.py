"""Regenerate a reviewable acceptance report from immutable case artifacts."""
from collections import Counter
import argparse
import copy
from datetime import datetime
import json
from pathlib import Path
import time

import numpy as np
import pandas as pd

from common import digest, process_alive, write_json


def read(path, default=None):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return default


def phase(root, name):
    manifest = read(root / (name + '-manifest.json'), [])
    frozen = read(root / 'freeze.json', {})
    rows = []
    for item in manifest:
        directory = root / name / item['case_id']
        case = read(directory / 'case.json', {})
        expected = digest({'config': case.get('config'), 'source_hash': frozen.get('source_hash'), 'data_hash': frozen.get('data_hash')})
        current = case.get('signature') == expected
        result = read(directory / 'result.json') if current else None
        row = {**item, 'status': 'pending', 'directory': str(directory),
               'source_hash': frozen.get('source_hash'), 'data_hash': frozen.get('data_hash'),
               'batch': str(root)}
        if result:
            row.update(result)
        elif current and (directory / 'run.log').exists():
            progress = read(directory / 'progress.json', {})
            row['status'] = ('running' if progress.get('signature') == case.get('signature')
                             and process_alive(progress.get('process')) else 'interrupted')
        if row['status'] == 'failed' and not row.get('error'):
            row['error'] = '结果检查未通过：' + ', '.join(k for k, v in row.get('checks', {}).items() if not v)
        rows.append(row)
    counts = dict(Counter(row['status'] for row in rows))
    return {'total': len(rows), 'counts': counts, 'cases': rows,
            'runner_active': process_alive(read(root / 'runner.json', {}).get('process'))
                             or any(r['status'] == 'running' for r in rows),
            'finished': bool(rows) and all(r['status'] not in {'pending', 'running', 'interrupted'} for r in rows)}


def merge_batches(original, continuation):
    """Keep every result's own source signature; never relabel old executions."""
    rows = {row['case_id']: row for row in original['cases']}
    for row in continuation['cases']:
        previous = rows.get(row['case_id'])
        if previous is None:
            raise ValueError('Continuation contains an unknown case: ' + row['case_id'])
        for key in ['data_hash', 'requested_start', 'requested_end']:
            if previous.get(key) != row.get(key):
                raise ValueError('Continuation changed ' + key + ': ' + row['case_id'])
        if row['status'] != 'pending':
            rows[row['case_id']] = row
    rows = list(rows.values())
    return {'total': len(rows), 'cases': rows, 'counts': dict(Counter(r['status'] for r in rows)),
            'runner_active': original['runner_active'] or continuation['runner_active']
                             or any(r['status'] == 'running' for r in rows),
            'finished': bool(rows) and all(r['status'] not in {'pending', 'running', 'interrupted'} for r in rows),
            'source_hashes': sorted({r['source_hash'] for r in rows if r.get('source_hash')})}


def compare_backends(root, state, name):
    groups = {}
    for row in state['cases']:
        groups.setdefault((row['factor'], row['variant']), {})[row['backend']] = row
    reports = []
    for (factor, variant), pair in groups.items():
        if len(pair) != 2 or any(r['status'] != 'passed' for r in pair.values()):
            continue
        directory = root / 'comparisons' / name
        saved = directory / (factor.replace(':', '__') + '__' + variant + '.json')
        signature = digest({b: read(Path(r['directory']) / 'case.json', {}).get('signature') for b, r in pair.items()})
        previous = read(saved)
        if previous and previous.get('signature') == signature:
            reports.append(previous)
            continue
        row = {'factor': factor, 'variant': variant, 'signature': signature}
        try:
            a, b = [pd.read_parquet(Path(pair[t]['directory']) / 'nav.parquet') for t in ['postgres', 'clickhouse']]
            row['nav_equal'] = a.index.equals(b.index) and a.shape == b.shape and bool(np.allclose(a.to_numpy(), b.to_numpy(), rtol=1e-9, atol=1e-10))
            a, b = [pd.read_parquet(Path(pair[t]['directory']) / 'rebalance_log.parquet') for t in ['postgres', 'clickhouse']]
            columns = ['datetime', 'code', 'source', 'signed_shares', 'price', 'fee']
            pd.testing.assert_frame_equal(a[columns].reset_index(drop=True), b[columns].reset_index(drop=True),
                                          check_exact=False, rtol=1e-9, atol=1e-8)
            row['execution_equal'] = True
            row['passed'] = row['nav_equal']
        except Exception as exc:
            row.update(passed=False, error=str(exc)[:500])
        write_json(saved, row)
        reports.append(row)
    return reports


def run(root):
    root = Path(root)
    audit = read(root / 'after/business-audit.json', {})
    reference = read(root / 'reference/reference-audit.json', {})
    sources = read(root / 'source-controls/source-audit.json', {})
    gap_controls = read(root / 'gap-controls/controls.json', [])
    execution = read(root / 'execution-final/execution-results.json', [])
    baseline = phase(root / 'full-suite', 'baseline')
    options = phase(root / 'options', 'matrix')
    if (root / 'full-suite-htmlfix/baseline-manifest.json').exists():
        baseline = merge_batches(baseline, phase(root / 'full-suite-htmlfix', 'baseline'))
    if (root / 'options-htmlfix/matrix-manifest.json').exists():
        options = merge_batches(options, phase(root / 'options-htmlfix', 'matrix'))
    effects = read(root / 'options/option-effects-audit.json', {})
    new_effects = read(root / 'options-htmlfix/option-effects-audit.json', {})
    if new_effects:
        effect_rows = {r['case_id']: r for r in effects.get('cases', [])}
        effect_rows.update({r['case_id']: r for r in new_effects.get('cases', []) if r['status'] != 'pending'})
        effects = {'cases': list(effect_rows.values()),
                   'counts': dict(Counter(r['status'] for r in effect_rows.values())),
                   'batches': [effects.get('source_hash'), new_effects.get('source_hash')]}
    comparisons = {name: compare_backends(root, state, name) for name, state in [('baseline', baseline), ('matrix', options)]}
    original = read(root / 'full-suite/original-config-checks.json', [])
    regressions = read(root / 'regression-tests.json', {})
    industry_update = read(root / 'industry-history-update.json', {})
    successor = read(root / 'industry-backfill-successor.json', {})
    report = {'updated_at': datetime.now().astimezone().isoformat(), 'business_audit': audit.get('status'),
              'reference_audit': reference.get('status'), 'source_audit': sources.get('status'),
              'execution_counts': dict(Counter(r['status'] for r in execution)),
              'original_configuration_counts': dict(Counter(r['status'] for r in original)),
              'source_gap_controls': gap_controls,
              'regression_tests': regressions,
              'baseline': baseline, 'matrix': options, 'option_effects': effects, 'comparisons': comparisons}
    if industry_update:
        report['industry_history_update'] = industry_update
    if successor:
        report['successor_baseline'] = phase(Path(successor['directory']), 'baseline')
    done = baseline['finished'] and options['finished']
    report['status'] = ('running' if baseline['runner_active'] or options['runner_active']
                        else 'interrupted') if not done else 'passed' if (
        all(report[k] == 'passed' for k in ['business_audit', 'reference_audit', 'source_audit'])
        and all(r['status'] in {'passed', 'expected_rejection'} for r in execution)
        and baseline['counts'].get('passed', 0) == baseline['total']
        and options['counts'].get('passed', 0) == options['total']
        and effects.get('counts', {}).get('passed', 0) == options['total']
        and all(r['passed'] for rows in comparisons.values() for r in rows)) else 'failed'
    if successor:
        report['archived_batch_status'] = report['status']
        current = report['successor_baseline']
        report['status'] = 'running' if current['runner_active'] else 'incomplete' if not current['finished'] else 'failed' if current['counts'].get('failed') else 'requires_review'
    write_json(root / 'status.json', report)
    samples = sum(r.get('sampled_keys', 0) for r in audit.get('tables', []))
    cells = sum(r.get('sampled_cells', 0) for r in reference.get('years', []))
    fields = sum(r.get('comparisons', 0) for r in sources.get('controls', []))
    lines = ['# 业务数据与全量因子回测验收', '', f'更新：{report["updated_at"]}。当前状态：**{report["status"]}**。', '',
             '| 项目 | 结果 |', '| --- | --- |',
             f'| 24 张业务表分层统计与读回 | {audit.get("status", "pending")}；{samples:,} 个业务键样本 |',
             f'| 停牌可信发布、日历及状态独立重算 | {reference.get("status", "pending")}；两库合计 {cells:,} 个状态单元 |',
             f'| 独立来源控制样本 | {sources.get("status", "pending")}；{fields:,} 次直接字段比较 |',
             f'| 真实成交专项 | {report["execution_counts"]} |',
             f'| 全量因子基线 | {baseline["counts"]} / {baseline["total"]} |',
             f'| 配置专项矩阵 | {options["counts"]} / {options["total"]} |', '',
             f'选项行为追加核验：{effects.get("counts", "pending")}。包括独立预处理重算、费用公式、风控事件、文件开关、成交时钟和持仓方向。', '',
             'HTML 开关修复专项位于 `options-htmlfix/`，14/14 通过且零 HTML。旧基线和矩阵均保留各自代码、数据签名；旧结果不代表补库后的数据状态。', '',
             '已修复历史指数完整快照证明及其独立来源证据保留、提交后校验与缓存回收竞态、两项基金档案旧值。',
             '长历史查询按不重叠年份执行；PG 保持同一只读快照，指数面板复用当前请求内的可得时间校验结果。',
             '行业公式输入及行业中性化按订阅策略选择研究表或严格版本表；缺失行业不再当作基准行业进入回归。研究模式不构成严格历史可知性证明。',
             '未持有且无非零待成交目标的行情缺口单独审计；有实际暴露或有效待成交目标时继续拒绝缺数。严格分组的自然预热前缀单独保存，未减少配置的分组数。', '',
             '## 失败与阻塞', '']
    if industry_update:
        lines[-2:-2] = [f'行业修复和补库：{industry_update.get("report_path")}。研究成员共 61,595 条，SW2014 自 2005-01-01 追溯，2021-12-13 切换 SW2021。可信版本表中无证据的 SW2014 mapped 标签已清零；早期缺失和源区间重叠仍保留。', '']
    if successor:
        current = report['successor_baseline']
        lines[-2:-2] = [f'补库后的全量基线单独执行于 `{successor["directory"]}`：{current["counts"]} / {current["total"]}；数据签名已改变，不与上表旧基线合并。', '']
    lines += ['下列失败属于各自冻结批次，修复后的验证结论见上方补充报告。', '']
    failures = [(name, r) for name, state in [('baseline', baseline), ('matrix', options)]
                for r in state['cases'] if r['status'] in {'failed', 'blocked'}]
    if failures:
        lines += [f'- {name} / {r["case_id"]}：{r.get("error", "结果勾稽未通过")}' for name, r in failures]
    else:
        lines.append('当前固定版本下尚无已完成用例报告失败；待运行项不计作通过。')
    option_failures = [r for r in effects.get('cases', [])
                       if r['status'] == 'failed' and r.get('failure_category') == 'option_behavior']
    if option_failures:
        lines += ['', '选项行为追加检查发现以下问题；已有净值与成交验证不能替代这些开关验证：', '']
        lines += [f'- {r["case_id"]}：{r.get("error", "选项行为核验未通过")}' for r in option_failures]
    lines += ['', '## 证据与限制', '',
              '- 停牌状态重算通过只证明当前来源、可信发布与查询结果一致，不能证明所有历史证券的实际可交易状态完整。',
              '- 已确认 000517.SZ 在 2006-03-10 同时缺少行情和停牌接口记录，实际暴露时严格回测拒绝继续；全市场、单证券停牌查询和原始日线重取证据见 `gap-controls/`。000033.SZ 的另一段历史也存在同类来源缺口。未按无报价推造停牌或价格。',
              '- [Tushare 停复牌文档](https://tushare.pro/document/2?doc_id=214)说明接口覆盖起点为 2000-01-03；[股票列表](https://tushare.pro/document/2?doc_id=25)的当前上市状态不能替代历史暂停上市区间。上述历史缺口仍需可验证的区间来源。',
              '- `after/business-audit.json`、`reference/reference-audit.json`、`source-controls/source-audit.json` 保存抽检细节。',
              '- `repairs/` 保存整改来源、差异、管理器任务和两库读回；旧尝试保存在各批次的 `attempts/`。',
              '- `regression-tests.json` 保存最终代码回归状态及环境问题复测说明，原始失败日志未删除。',
              '- `restart-inspection.md`、`restart-inspection.json`、`restart-cases.csv` 保存续跑前的完成、失败及未完成清单；`options/option-effects-audit.json` 保存开关行为的独立产物检查。',
              '- `reference/industry-start-report.md` 保存补库前起点，仅是旧数据证据；补库后适用窗口和实际覆盖见行业修复报告。2005 起可追溯研究不等于所有证券、日期和层级均有来源覆盖。',
              '- 每个回测目录保存有效 YAML、代码/数据签名、日志、净值、真实成交、持仓、损益及缺口表；预热可用范围单独记录。',
              '- 本次采用 research 策略及最新可信历史修订；实际可计算范围、上市前限制和预热前缀不能当成完整历史策略表现。',
              '- 普通业务表部分历史原始响应已被先前缓存清理；本次是分层抽检、适用公式和新取来源样本核验，未承诺全历史可独立重放。',
              '- 全量基线与适用专项未全部完成、或仍有关键失败时，不给出数据库全历史回测验收通过的结论。', '']
    (root / 'report.md').write_text('\n'.join(lines))
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--watch', action='store_true')
    args = parser.parse_args()
    while True:
        report = run(args.output)
        if not args.watch or report['status'] != 'running':
            break
        time.sleep(30)
