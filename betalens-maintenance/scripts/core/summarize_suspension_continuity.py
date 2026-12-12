"""Render and cross-check the completed read-only continuity audit."""
from argparse import ArgumentParser
from pathlib import Path
from hashlib import sha256
import json

import numpy as np
import pandas as pd
from openpyxl import load_workbook
from openpyxl.styles import Font, PatternFill

from audit_suspension_continuity import blocks, csv
from audit_trade_status_quotes import save


def read(path):
    return json.loads(path.read_text())


def frame(path):
    try:
        return pd.read_csv(path, low_memory=False)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('--audit-dir', type=Path, required=True)
    parser.add_argument('--quote-audit-dir', type=Path, required=True)
    args = parser.parse_args()
    root = args.audit_dir
    targets = ('postgres', 'clickhouse')
    summaries = {t: read(root/t/'summary.json') for t in targets}
    inventories = {t: read(root/t/'source-inventory.json') for t in targets}
    axes = read(root/'postgres/axes.json')
    assert axes == read(root/'clickhouse/axes.json')
    codes, days = axes['codes'], axes['days']
    di = {d:i for i,d in enumerate(days)}
    profiles = {r['security_code']:r for r in read(root/'postgres/profiles.json')}
    assert profiles == {r['security_code']:r for r in read(root/'clickhouse/profiles.json')}
    stores = {t:np.load(root/t/'observations.npz') for t in targets}
    same = {}
    for key in ('source_s', 'source_full', 'source_r', 'source_timed', 'quote', 'valid_close', 'reference_known'):
        same[key] = bool(np.array_equal(stores['postgres'][key], stores['clickhouse'][key]))
        assert same[key], key
    assert inventories['postgres']['semantic_sha256']==inventories['clickhouse']['semantic_sha256']
    gaps, terminals, resumed, current, issues = [], [], [], [], []
    unanchored, extras, summary_rows, lifecycle_rows, post_rows, post_exceptions = [], [], [], [], [], []
    pub = {}
    identity_rows=[]
    for target in targets:
        p = root/target
        gaps_t, terminal_t, episodes_t = (frame(p/f) for f in
            ('continuity-gaps.csv','all-delisted-terminal-coverage.csv','episodes.csv'))
        for layer in ('source','published'):
            g=gaps_t.loc[gaps_t.layer==layer]; term=terminal_t.loc[terminal_t.layer==layer]
            s=summaries[target]['layers'][layer]
            assert len(term)==summaries[target]['delisted_profiles']==345
            assert len(g)==s['gap_intervals'] and int(g.open_days.sum())==s['gap_days']
            summary_rows.append(dict(backend=target,layer=layer,episodes=s['episodes'],gap_stocks=s['gap_securities'],
                gap_intervals=s['gap_intervals'],gap_open_days=s['gap_days'],**s['terminal']))
        for f, dest in [(gaps_t,gaps),(terminal_t,terminals),
                        (episodes_t.loc[episodes_t.boundary=='audit_end'],current)]:
            dest.append(f.assign(backend=target))
        r=frame(p/'resumption-linkage.csv')
        resumed.append(r.loc[r.linkage!='full_S_episode'].assign(backend=target))
        issue=frame(p/'event-consistency-issues.csv')
        if target=='postgres':
            issues.append(issue.loc[issue.layer=='source'])
        life=read(p/'lifecycle-verification.json')
        for c in life['conflicting_boundaries']:
            lifecycle_rows.append(dict(backend=target,code=c['code'],revision_id=c['revision_id'],
                reference_delist_date=c['lifecycle'].get('delist_date'),
                current_delist_date=c['profile']['delist_date']))
        post=frame(p/'post-delist-status.csv').fillna(0).assign(backend=target)
        post_rows.append(post)
        if 'unknown' in post.columns:
            unknown=post.loc[post['unknown']>0].copy()
            if len(unknown):
                unknown['state']='unknown_reference_or_identity'
                unknown.rename(columns={'unknown':'unknown_open_days'},inplace=True)
                post_exceptions.append(unknown)
        unexpected=frame(p/'post-delist-status-exceptions.csv')
        if len(unexpected) and 'state' in unexpected:
            unexpected=unexpected.loc[unexpected.state!='unknown_reference_or_identity']
        if len(unexpected): post_exceptions.append(unexpected.assign(backend=target))
        quote_receipts=read(p/'quote-receipts.json')
        unknown_codes=sorted({r['code'] for item in quote_receipts for r in item['unknown_codes']})
        for code in unknown_codes:
            observed=[(item['year'],r['rows']) for item in quote_receipts for r in item['unknown_codes'] if r['code']==code]
            identity_rows.append(dict(backend=target,code=code,first_quote_year=min(y for y,n in observed),
                last_quote_year=max(y for y,n in observed),quote_rows=sum(n for y,n in observed),
                reason='行情存在旧代码，当前 stock_profile 与源停复牌表均无此身份；未猜测映射'))
        # Compare with the independent, complete quote/status audit: no S anchor is invented.
        covered=set()
        for r in gaps_t.loc[gaps_t.layer=='published'].to_dict('records'):
            covered.update((r['code'],d) for d in days[di[r['gap_start']]:di[r['gap_end']]+1])
        native=frame(args.quote_audit_dir/target/'daily-gaps.csv')
        leftover=native.loc[[((r.code,r.trade_date) not in covered) for r in native.itertuples()]]
        for code, group in leftover.groupby('code'):
            for a,b in blocks(sorted(di[d] for d in group.trade_date)):
                unanchored.append(dict(backend=target,code=code,current_name=profiles.get(code,{}).get('name'),
                    gap_start=days[a],gap_end=days[b],open_days=b-a+1,
                    reason='缺少此前停牌锚点；无法仅用停牌延续规则补齐'))
        pub[target]=stores[target]['published_s']
        source=stores[target]['source_s']
        aliases=read(p/'identity-evidence.json')['aliases']
        ci={c:i for i,c in enumerate(codes)}
        for old,new in aliases.items():
            if old in ci and new in ci: source[ci[new]] |= source[ci[old]]
        for code in profiles:
            i=ci[code]
            for a,b in blocks(np.flatnonzero(pub[target][i]&~source[i])):
                extras.append(dict(backend=target,code=code,current_name=profiles[code]['name'],
                    first=days[a],last=days[b],open_days=b-a+1))
    differences=[]
    for i,j in zip(*np.where(pub['postgres'] != pub['clickhouse'])):
        differences.append(dict(code=codes[i],date=days[j],postgres_S=bool(pub['postgres'][i,j]),clickhouse_S=bool(pub['clickhouse'][i,j])))
    combined_gaps=pd.concat(gaps,ignore_index=True)
    combined_terminal=pd.concat(terminals,ignore_index=True)
    csv(root/'all-continuity-gaps.csv',combined_gaps)
    csv(root/'all-delisted-terminal-coverage.csv',combined_terminal)
    csv(root/'terminal-gap-stocks.csv',combined_terminal.loc[combined_terminal.classification=='pre_delist_gap'])
    csv(root/'unanchored-quote-gaps.csv',unanchored)
    csv(root/'published-source-additions.csv',extras)
    csv(root/'backend-differences.csv',differences)
    csv(root/'post-delist-status.csv',pd.concat(post_rows,ignore_index=True))
    csv(root/'quote-only-unresolved-identities.csv',identity_rows)
    csv(root/'post-delist-status-exceptions.csv',pd.concat(post_exceptions,ignore_index=True) if post_exceptions else [])
    methods=[
        ('核验范围','全量当前及历史证券元信息，两库独立核验；2005-01-04—2026-12-07 的源事件、可信发布和行情。此前覆盖不足单列。'),
        ('区间口径','按沪深开市日检查；复牌或真实成交日不包含在前一停牌区间内。退市日起属于未上市（-1）。BSE 沿用 SSE 参考日历。'),
        ('连续性检验','从有 S 锚点且当日无真实成交的日期开始，直到下一 R、真实成交、退市或观察终点；中间每一交易日检查是否有 S。'),
        ('真实成交','主行情 close>0 且 volume>0，同时符合研究层可得性及质量要求；无行情本身不证明官方停牌。'),
        ('空停牌时刻','沿用已发布归一化合同将空时刻 S 作为日级记录；S 与成交并存另外列出，不能据此证明整日没有交易。'),
        ('未闭合区间','仍停牌到观察终点的区间保持右侧未闭合；没有历史起点或最后成交日的证券保持覆盖不足。'),
        ('手工补全','源表和可信发布分开；发布多出的 S 与公告事件保留原有证据；未改写成 Tushare 源记录。'),
        ('旧版本与当前版本','历史版本中未含最新退市日不自动算当前错误；逐日选择最新可信 ingestion_seq 再验证退市后状态。'),
        ('可得时间','当前可信历史修订口径，包含研究假定可得时间，不声称严格 PIT。'),
        ('写入边界','全程 SELECT；只写 runtime 报告，没有补库、发布修订或更改状态判断。'),
        ('异常清单边界','连续性断档只统计有 S 锚点的停牌段；独立行情全量核验中另外 6 只无锚点证券也已列出。'),
        ('身份边界','4 个行情旧代码及源表 T00018.SH 无可核实的当前证券映射，保留身份例外；不擅自连接 T600018.SH。'),
    ]
    sheets={
        '核验口径':pd.DataFrame(methods,columns=['项目','说明']),
        '汇总':pd.DataFrame(summary_rows),
        '全量停牌断档':combined_gaps,
        '退市全量':combined_terminal,
        '退市前断档':combined_terminal.loc[combined_terminal.classification=='pre_delist_gap'],
        '退市覆盖不足':combined_terminal.loc[combined_terminal.classification=='no_real_trade_observed'],
        '退市后状态':pd.concat(post_rows,ignore_index=True),
        '退市后状态例外':pd.concat(post_exceptions,ignore_index=True) if post_exceptions else pd.DataFrame(),
        '仍在停牌':pd.concat(current,ignore_index=True),
        '无停牌锚点缺行情':pd.DataFrame(unanchored),
        '发布增加S':pd.DataFrame(extras),
        '两库差异':pd.DataFrame(differences),
        '复牌锚点未配对':pd.concat(resumed,ignore_index=True),
        'S与成交并存':pd.concat(issues,ignore_index=True).query("kind == 'S_without_timing_with_positive_volume'"),
        '同日S与R':pd.concat(issues,ignore_index=True).query("kind == 'same_day_S_R'"),
        '上市范围外事件':pd.concat(issues,ignore_index=True).query("kind == 'event_outside_listing'"),
        '历史元信息差异':pd.DataFrame(lifecycle_rows),
        '未映射源代码':frame(root/'postgres/unresolved-source-identities.csv'),
        '未映射行情代码':pd.DataFrame(identity_rows),
    }
    output=root/'停复牌连续性与退市衔接核验.xlsx'
    with pd.ExcelWriter(output,engine='openpyxl') as writer:
        for name, f in sheets.items():
            f.to_excel(writer,sheet_name=name,index=False)
            sheet=writer.sheets[name];sheet.freeze_panes='A2';sheet.auto_filter.ref=sheet.dimensions
            for cell in sheet[1]:
                cell.font=Font(color='FFFFFF',bold=True);cell.fill=PatternFill('solid',fgColor='305A75')
            for column in sheet.columns:
                cell=column[0];sheet.column_dimensions[cell.column_letter].width=min(48,max(14,len(str(cell.value or ''))+3))
    workbook=load_workbook(output,read_only=True,data_only=True)
    counts={s.title:s.max_row-1 for s in workbook}
    for name,f in sheets.items():assert counts[name]==len(f), (name,counts[name],len(f))
    workbook.close()
    verification=dict(source_business_equal=True,profiles_equal=True,observation_equality=same,
        backend_different_S_days=len(differences),workbook_rows=counts,
        workbook_sha256=sha256(output.read_bytes()).hexdigest(),
        source_gap_stocks=summaries['postgres']['layers']['source']['gap_securities'],
        source_gap_intervals=summaries['postgres']['layers']['source']['gap_intervals'],
        source_gap_open_days=summaries['postgres']['layers']['source']['gap_days'],
        unanchored_quote_gap_stocks=len({r['code'] for r in unanchored}),
        unanchored_quote_gap_days_by_backend={t:sum(r['open_days'] for r in unanchored if r['backend']==t) for t in targets})
    save(root/'verification.json',verification)
    print(json.dumps(verification,ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()
