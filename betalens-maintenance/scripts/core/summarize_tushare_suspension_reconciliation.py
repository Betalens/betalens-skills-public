"""Build a review workbook from frozen suspension reconciliation evidence."""
from argparse import ArgumentParser
from collections import Counter
from hashlib import sha256
from pathlib import Path
import gzip
import json

import pandas as pd
from openpyxl import load_workbook
from openpyxl.styles import Alignment, Font, PatternFill

from betalens_db_manager.util import digest
from audit_trade_status_quotes import save
from reconcile_tushare_suspensions import key, records, stamp, validate, write_csv


def main():
    parser=ArgumentParser(description=__doc__)
    parser.add_argument('--reconciliation-dir',type=Path,required=True)
    args=parser.parse_args()
    root=args.reconciliation_dir
    def read(name):return json.loads((root/name).read_text())
    def csv(name):return pd.read_csv(root/name,keep_default_na=False,dtype=str)
    plan=read('plan.json');fresh=read('summary.json')
    historical=read('historical-archive-verification.json')
    gaps=csv('gap-verdicts.csv').merge(csv('historical-gap-verdicts.csv'),
        on=['code','gap_start','gap_end'],validate='one_to_one')
    assert len(gaps)==len(plan['gap_intervals'])+len(plan['unanchored_intervals'])
    assert gaps.independent_queries_agree.eq('True').all()
    assert gaps.archived_query_dates_cover_gap.eq('True').all()
    assert gaps[['source_S_days','source_R_days','historical_S_rows','historical_R_rows']].astype(int).sum().sum()==0
    local=csv('postgres-source-events.csv')
    differences=csv('source-local-differences.csv')
    pg=differences.loc[differences.backend.eq('postgres')].copy()
    ch=differences.loc[differences.backend.eq('clickhouse')].copy()
    assert set(map(tuple,pg.drop(columns='backend').to_numpy()))==set(map(tuple,ch.drop(columns='backend').to_numpy()))
    early=pg.loc[pg.trade_date.lt('20050101')&pg.difference.eq('live_source_only')].copy()
    later=pg.loc[pg.trade_date.ge('20050101')].copy()
    prior=csv('historical-local-differences.csv')
    assert prior.trade_date.lt('20050101').all()
    assert historical['local_only_rows']==0
    raw_checks=[]
    for path in sorted((root/'responses').glob('*.json.gz')):
        receipt=json.loads(path.with_suffix('.meta.json').read_text())
        raw=gzip.decompress(path.read_bytes())
        assert sha256(raw).hexdigest()==receipt['sha256']
        response=json.loads(raw);assert response['code']==0
        rows=records(response['data']);assert len(rows)==receipt['rows']
        validate(rows,receipt['parameters'])
        raw_checks.append(receipt)
    receipt_ids={r['request_id'] for r in raw_checks}
    assert {r['request_id'] for r in read('request-receipts.json')}<=receipt_ids
    # Timing revision attribution: compare the stored raw-row fingerprint with
    # both the old NULL and current timed source values.
    timing=[]
    for day in ['20120416','20120625']:
        row=local.loc[local.security_code.eq('000014.SZ')&local.trade_date.str.replace('-','').eq(day)].iloc[0]
        old=dict(ts_code='000014.SZ',trade_date=day,suspend_type='S',suspend_timing=None)
        new={**old,'suspend_timing':'9:30-10:30'}
        assert row.source_record_hash==digest(old)
        assert row.source_record_hash!=digest(new)
        timing.append(dict(code='000014.SZ',trade_date=day,local_timing='NULL',
            current_source_timing=new['suspend_timing'],old_source_hash_matches=True,
            current_source_hash_matches=False,source_record_hash=row.source_record_hash))
    extra_probe_checks=[]
    for path in sorted(root.glob('difference-probe-*.json')):
        probe=json.loads(path.read_text())
        assert {r['request_id'] for r in probe['chain']}<=receipt_ids
        from_query=csv('fresh-market-events.csv')
        market_keys={key(r) for r in from_query.loc[from_query.ts_code.eq(probe['code'])].to_dict('records')}
        assert market_keys=={key(r) for r in probe['rows']}
        extra_probe_checks.append(dict(code=probe['code'],rows=len(probe['rows']),agrees=True))
    jobs=read('original-job-receipts.json')
    import_first=min(r['request']['start_date'] for r in jobs)
    assert import_first=='2005-01-01'
    terminal=pd.DataFrame(plan['terminal_stocks'])
    terminal_gaps=terminal.loc[terminal.classification.eq('pre_delist_gap')].copy()
    terminal_verdicts=gaps.loc[gaps.code.isin(terminal_gaps.code)].copy()
    assert len(terminal_gaps)==24
    assert terminal_verdicts.open_days.astype(int).sum()==terminal_gaps.missing_S_days.astype(int).sum()==6985
    early_year=early.assign(year=early.trade_date.str[:4]).groupby('year').size().rename('rows').reset_index()
    early_stock=early.groupby('code').agg(rows=('trade_date','size'),first=('trade_date','min'),last=('trade_date','max')).reset_index()
    anchors=[]
    for interval in plan['unanchored_intervals']:
        rows=early.loc[early.code.eq(interval['code'])]
        anchors.append(dict(code=interval['code'],gap_start=interval['gap_start'],gap_end=interval['gap_end'],
            early_rows=len(rows),latest_pre2005_event=rows.trade_date.max() if len(rows) else '',
            caveat='早期事件仅补充锚点，不能据此认定整个缺口为停牌'))
    all_delisted=csv('all-delisted-source-coverage.csv')
    no_quotes=all_delisted.loc[all_delisted.previous_classification.eq('no_real_trade_observed')]
    overview=pd.DataFrame([
        ('核验结论','已发现的 130 段缺口中，当前源表及保留历史响应均无 S/R；重导现有源表不能填平这些缺口。'),
        ('抓取范围',plan['start']+' 至 '+plan['end']+'；截止日与上一轮全历史缺口审计一致。'),
        ('抓取方法','全市场按月抓取，达到 5000 条拆分日期；短页继续至空；另按股票完整历史独立复查。'),
        ('市场分区数',len(plan['market_months'])),('独立股票查询数',len(plan['targeted_security_codes'])),
        ('主审计不同请求数',fresh['distinct_source_queries']),('含追加差异复查的请求数',len(raw_checks)),
        ('新抓原表记录',fresh['fresh_rows']),('本地 PG/CH 各自记录数',len(local)),
        ('两库对比结果','一致；下方差异明细按 PG 展示，CH 内容相同。'),
        ('有停牌锚点的缺口','124 段，120 只股票，57090 个股票交易日；当前返回 S=0、R=0。'),
        ('无停牌锚点的行情缺口','6 段，1469 个股票交易日；当前返回 S=0、R=0。'),
        ('最终退市尾部缺口','24 只，6985 个股票交易日；包含在 124 段内，不重复加总。'),
        ('建库范围之外的早期数据',str(len(early))+' 条，2000—2004 年；原建库任务从 '+import_first+' 开始。'),
        ('2005 年后新增缺失日期','0；仅有两条停牌时刻变更版本。'),
        ('两条时刻变更','000014.SZ：2012-04-16、2012-06-25，NULL → 9:30-10:30；旧原文哈希吻合。'),
        ('本地存在而当前源端不返回','64 条：688766.SH 8 条，T00018.SH 56 条；保留历史响应中均可找到。'),
        ('原建库响应可用性','266 个相关任务、346 个原响应切片；原文件均不可用，无法直接重放初次入库。'),
        ('保留历史响应',str(historical['verified_retained_reference_archives'])+' 份，哈希均通过；下载时间为 2026-10-19 至 2026-12-08。'),
        ('历史响应与本地','全部 598727 条本地事件可在历史响应中找到；历史多出的 44437 条均早于 2005 年。'),
        ('历史查询日期覆盖','130 段全部 58559 个股票交易日均有请求覆盖；日期覆盖本身不证明原分页链完整。'),
        ('证据边界','当前及保留响应不支持“2005 年后这些缺口由入库漏行造成”；不能证明初次建库流程绝对无误。'),
        ('仍未观察到最终实盘交易的退市股票',str(len(no_quotes))+' 只中 '+str(no_quotes.live_S_rows.astype(int).gt(0).sum())+' 只有早期停牌记录，仍不足以确定最后交易及闭合区间。'),
        ('名称口径','current_name 是当前数据库名称，不代表缺口当时名称。'),
        ('人工修补','仅比较原始 suspension_event；既有人工参考修补未作为 Tushare 原表证据，也未改动。'),
        ('数据库操作','只读核验；未补录、删除、重发或覆盖数据库记录。'),
    ],columns=['项目','结果'])
    sheets={'核验结论':overview,'全部130段缺口':gaps,'24只退市尾部缺口':terminal_gaps,
        '退市尾部逐段核验':terminal_verdicts,'早期数据按年':early_year,'早期数据按股':early_stock,
        '早期原表44407条':early.drop(columns='backend'),'2005年后差异':later.drop(columns='backend'),
        '时刻变更哈希':pd.DataFrame(timing),'无锚点早期记录':pd.DataFrame(anchors),
        '全部345只退市覆盖':all_delisted,'原建库任务':pd.DataFrame([dict(id=r['id'],created=r['created'],status=r['status'],
            start=r['request']['start_date'],end=r['request']['end_date']) for r in jobs]),
        '原响应文件缺失':pd.DataFrame(historical['archive_failures']),
        '当前请求回执':pd.DataFrame([dict(request_id=r['request_id'],fetched_at=r['fetched_at'],rows=r['rows'],
            sha256=r['sha256'],parameters=json.dumps(r['parameters']),archive=r['archive']) for r in raw_checks])}
    workbook=root/'suspend_d-reconciliation.xlsx'
    with pd.ExcelWriter(workbook,engine='openpyxl') as writer:
        for name,df in sheets.items():df.to_excel(writer,sheet_name=name,index=False)
        for sheet in writer.book:
            sheet.freeze_panes='A2';sheet.auto_filter.ref=sheet.dimensions
            for cell in sheet[1]:
                cell.font=Font(bold=True,color='FFFFFF');cell.fill=PatternFill('solid',fgColor='234E70')
            for cells in sheet.iter_cols():
                samples=list(cells[:80])
                width=min(64,max(12,max(len(str(c.value or '')) for c in samples)+2))
                sheet.column_dimensions[cells[0].column_letter].width=width
        summary_sheet=writer.book['核验结论']
        summary_sheet.column_dimensions['A'].width=36;summary_sheet.column_dimensions['B'].width=110
        for row in summary_sheet.iter_rows(min_row=2):
            for cell in row:cell.alignment=Alignment(vertical='top',wrap_text=True)
            summary_sheet.row_dimensions[row[0].row].height=36
    readback=load_workbook(workbook,read_only=True,data_only=True)
    for name,df in sheets.items():assert readback[name].max_row==len(df)+1
    readback.close()
    write_csv(root/'all-gap-reconciliation.csv',gaps.to_dict('records'))
    write_csv(root/'early-source-only-events.csv',early.drop(columns='backend').to_dict('records'))
    verified=dict(completed_at=stamp(),window=dict(start=plan['start'],end=plan['end']),
        main_distinct_requests=fresh['distinct_source_queries'],all_raw_responses_verified=len(raw_checks),
        supplementary_probes=extra_probe_checks,whole_market_months=len(plan['market_months']),
        independently_queried_codes=len(plan['targeted_security_codes']),fresh_rows=fresh['fresh_rows'],
        local_rows_per_backend=len(local),local_backends_equal=True,early_source_only_rows=len(early),
        post2005_difference_counts=dict(Counter(later.code+':'+later.difference)),
        old_timing_raw_hashes_verified=timing,gap_intervals=len(gaps),
        gap_stock_days=int(gaps.open_days.astype(int).sum()),gap_source_S_days=0,gap_source_R_days=0,
        historical_query_dates_cover_all_gaps=True,original_ingestion_response_files_available=0,
        original_ingestion_response_files_unavailable=len(historical['archive_failures']),
        retained_historical_response_files_verified=historical['verified_retained_reference_archives'],
        workbook=str(workbook),workbook_sha256=sha256(workbook.read_bytes()).hexdigest(),
        workbook_readback_rows={name:len(df) for name,df in sheets.items()},
        database_mutations=0,limitations=overview.loc[overview['项目'].isin(['证据边界','历史查询日期覆盖']),'结果'].tolist())
    save(root/'final-verification.json',verified)
    print(json.dumps({k:verified[k] for k in ['all_raw_responses_verified','early_source_only_rows','gap_intervals','gap_stock_days','workbook','workbook_sha256']},ensure_ascii=False,indent=2))


if __name__=='__main__':main()
