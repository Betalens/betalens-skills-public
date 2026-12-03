"""Render manually reviewed findings using the static inventory and Git evidence."""
from __future__ import annotations

from collections import Counter
from pathlib import Path
import csv
import hashlib
import json

import argparse

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--workspace', type=Path, required=True)
parser.add_argument('--audit-dir', type=Path, required=True)
args = parser.parse_args()
ROOT = args.workspace.resolve()
OUT = args.audit_dir.resolve()
OUT.mkdir(parents=True, exist_ok=True)
source = json.loads((OUT / 'source_inventory.json').read_text())
files = {item['workspace_path']: item for item in source['files']}
history = {item['repo'] + '/' + item['path']: item for item in json.loads((OUT / 'git_file_evidence.json').read_text())}
# Preserve the source hashes captured by the reviewed original evidence snapshot.
previous = json.loads((OUT / 'findings.json').read_text()) if (OUT / 'findings.json').exists() else {'groups': []}
captured_hashes = {(f['path'], f['function']): f['current_source_sha256']
                   for g in previous['groups'] for f in g['functions']}
groups = []


def add(ident, category, title, confidence, selection, purpose, callers, mutation, recommendation, evidence=()):
    functions = []
    for path, names in selection.items():
        item = files[path]
        selected = item['functions'] if names is None else [f for f in item['functions'] if f['name'] in names]
        if names is not None:
            assert set(names) == {f['name'] for f in selected}, (ident, path, names)
        for fn in selected:
            functions.append({'path': path, 'function': fn['name'], 'line': fn['line'],
                              'end_line': fn['end_line'], 'file_history': history.get(path),
                              'current_source_sha256': captured_hashes[(path, fn['name'])] if (path, fn['name']) in captured_hashes else hashlib.sha256((ROOT / path).read_bytes()).hexdigest()})
    groups.append(dict(id=ident, category=category, title=title, confidence=confidence,
                       purpose=purpose, callers=callers, mutation=mutation,
                       recommendation=recommendation, evidence=list(evidence), functions=functions))


DB = 'betalens-db-manager/src/betalens_db_manager/'
CORE = 'betalens/betalens/'
SCRIPTS = 'betalens-db-manager/scripts/'

add('R01', '重点包内代码', '官方公告暂停上市观测补录', '明确专项修复',
    {DB+'listing_pause_observations.py': ['checked_events', 'augment_scopes']},
    '为2026-12-02排查的五只股票整理成对公告，并生成暂停上市期间的逐日不可交易记录。校验字段格式不等于核验公告语义。',
    '独立脚本 apply_listing_pause_observations.py；未接入来源注册、正常提数任务或网页更新入口。',
    '两个函数本身不连接数据库；脚本追加、读回核验并发布参考版本。保存回执显示两库各875条、41份修订。',
    '将个案公告解释和派生编译移入专项维护工具；持续更新须走正式来源合同。不能仅删代码或删物理行处理已发布版本。',
    ['runtime/audits/tushare_failure_gaps_20261202/report.md', 'runtime/audits/tushare_failure_gaps_20261202/repair/publication_receipts.json'])
add('R02', '重点包内代码', 'SW2014错标纠正', '明确专项修复',
    {DB+'industry_version_repair.py': ['correct_scope', 'repair']},
    '撤销仅凭无版本参数的index_member_all记录所作的SW2014归属断言，将不可靠版本/行业标签置空并标unknown。',
    'scripts/repair_industry_version_labels.py；生产通用转换流程未调用该修复模块。',
    'repair创建纠正任务并经ReferenceStore追加、核验和发布；correct_scope仅构造新范围。',
    '专项纠正策略宜移到有版本的维护工具，保留不可变发布及原任务关系；正常行业版本校验继续保留。',
    ['runtime/audits/industry-history-20261117/report.md'])
add('R03', '重点包内代码', '固定窗口行业历史补库投影', '明确专项补库',
    {DB+'industry_history.py': ['project', 'scheme_windows']},
    '为2005年以来行业补库投影旧版/新版/中信历史，默认截止日固定2026-11-17，并写入2021-12-13研究版本切换窗口。',
    'scripts/import_industry_history.py、scripts/repair_industry_quality.py及测试；未见正常来源任务调用project。',
    '纯数据投影；外层文件导入脚本通过标准Pipeline写两库。研究窗口是追溯研究政策，不是历史公开时间证据。',
    '把有日期和方案假设的补库政策移到任务配置/维护工具；若保留投影库，应抽出不含任务默认日期的通用转换。',
    ['runtime/audits/industry-history-20261117/report.md', 'betalens-db-manager/docs/guide/industry-history.rst'])
add('R04', '重点包内代码', '同公告日基金净值显式替换', '修订候选；生产使用未证实',
    {DB+'nav_repair.py': ['approved_nav_replacement']},
    '构造fund_nav_daily相同业务键、相同已知公告日发生版本冲突时的before/after替换意图。',
    '全工作区当前代码只检出tests/test_nav_repair.py调用，未见CLI、API、Pipeline或runtime脚本调用。',
    '纯意图构造，不自行写库；无法由函数名或测试推断已发生生产净值修订。',
    '确认是否保留为正式受审计的冲突处理接口；否则随维护工具归档。当前没有充分证据将其定性为已执行的临时修复。',
    ['betalens-db-manager/tests/test_nav_repair.py'])
add('R05', '重点包内代码', '固定旧版表定义与映射修补', '明确版本迁移；非自动业务补录',
    {DB+'config_migration.py': ['_root', '_path', '_dump', '_mapping_repairs', 'preview', 'apply']},
    'mapping-repair-20261024-v1包含rd_exp分列、分红/改名日期与字段纠正、单位清理、业务键和逐列生产者补登记。三个内部辅助函数一并列出。',
    'CLI mapping-repair preview/apply；不在普通下载路径自动执行。',
    'apply写本地YAML、备份及SQLite迁移账本；不执行数据库DDL，也不补写旧业务数据。',
    '改作明确的版本迁移集合；具体旧字段纠正规则不宜无限追加到永久通用转换入口。',
    ['betalens-db-manager/src/betalens_db_manager/config_migration.py'])
add('R06', '重点包内代码', '固定历史错误值修正建议', '明确修复预览；只读',
    {DB+'deployment_preview.py': ['historical_repair_preview']},
    '按固定清单建议将指数average_price置空，并列出旧rd_exp、分红/改名和基金净值待重审事项。',
    'CLI historical-repair-preview。',
    '目标库只读抽样，返回建议；不执行这些修正。',
    '迁到对应数据审计/维护任务，避免固定历史问题长期占据通用部署盘点模块。',
    ['betalens-db-manager/src/betalens_db_manager/deployment_preview.py'])
add('R07', '重点包内代码', '暂停上市强制退出策略', '明确由专项修复带入核心',
    {CORE+'backtest/listing_pause.py': ['exit_triggers', 'trigger']},
    '从已知暂停上市事件生成退出触发时点，取消旧目标，禁止后续买回，已有持仓等下一可交易开盘卖出。',
    '主回测tradability.prepare、BacktestBase._run_tick和分组calculate_groups；与R01发布观测相连。',
    '不写数据库，但改变回测和分组的交易行为；主回测随check_trade_status启用，未见独立策略开关。',
    '按交易政策单独审视、配置和记录版本。数据状态补全与强制退出/永久禁止再买入应明确各自合同，不能当普通数据修复函数直接删掉。',
    ['runtime/audits/tushare_failure_gaps_20261202/repair/report.md', 'runtime/audits/toolkit-data-revision-inventory-20261203/betalens_backtest_backtest.py.diff'])

add('I01', '暂停上市联动改动', '主回测及状态读取的既有函数修改', '提交diff已核对',
    {CORE+'datafeed/suspension_daily.py': ['matrix_from_scopes'],
     CORE+'backtest/tradability.py': ['prepare', 'finish'],
     CORE+'backtest/backtest.py': ['BacktestBase.__init__', 'BacktestBase._process_orders', 'BacktestBase._run', 'BacktestBase._run_tick', 'BacktestBase.dump_to_excel'],
     CORE+'factor/group_accounting.py': ['calculate_groups'],
     CORE+'factor/research.py': ['_research_prices', '_research_execution_context', '_research_execution_context.collect_pauses'],
     CORE+'factor/mining.py': ['_evaluate_candidate']},
    '读取listing_pause_events、注入卖出流程、收集分组事件/开盘价，并同步挖掘计算版本。collect_pauses是嵌套新增辅助函数，其余是既有函数修改。',
    '核心正式执行路径。', '只读数据或修改内存结果；不据此修改数据库。',
    '保留为独立联动清单，不把既有通用函数整体归为临时补丁。最早文件提交时间不等于这次分支的加入时间；这次变更统一由853ffce证明。')
add('I02', '暂停上市联动改动', '研究运行器版本兼容和续跑识别', '未提交diff已核对',
    {'betalens-factor/factor_runtime/compat.py': ['require_runtime_contract'],
     'betalens-factor/tools/run_tushare_replication.py': ['run_entries']},
    '强制group-v3-listing-pause-exit，并将主/分组计算版本纳入run_identity、manifest和执行政策。',
    '研究因子运行器和批量复现工具。', '本地运行产物及版本校验；不写业务库。',
    '清理R07时必须同时处理兼容合同和旧产物身份，避免无意复用不同计算规则的旧结果。')

add('S01', '直接修订脚本', '公告补录执行器', '明确专项修复',
    {SCRIPTS+'apply_listing_pause_observations.py': ['documents', 'prepare', 'execute']},
    '校验本地公告PDF、冻结原参考版本头及候选修订，按token发布。', '人工CLI执行。',
    'prepare读取PG/CH并写审计缓存；execute追加、核验并发布参考版本。', '随R01保存于任务级维护工具和证据目录。')
add('S02', '直接修订脚本', '行业错标及混源质量修正执行器', '明确专项修复',
    {SCRIPTS+'repair_industry_version_labels.py': ['main'], SCRIPTS+'repair_industry_quality.py': ['main']},
    '从固定labels-before/extraction/import归档找SW2014错标任务，或重申被误标mixed_sources的完整源行。',
    '人工CLI执行。', '前者追加参考纠正发布；后者标准文件导入、Pipeline提交并写本地关联账本。',
    '归入对应行业历史修复任务，保留输入清单、原任务及发布证据。')
add('S03', '直接修订脚本', '两只指定基金档案刷新', '明确指定样本修复',
    {SCRIPTS+'repair_fund_profile_samples.py': ['main', 'main.equal']},
    '硬编码016537.OF的c_fee和005778.OF的benchmark，结束日期固定2026-11-15。',
    '人工CLI执行；无通用来源任务调用。', '真实提数核对差异，然后运行标准Pipeline刷新两库并读回。',
    '应作为任务附件保存，或把证券/字段/日期改成显式修订计划。')
add('S04', '直接修订脚本', '指数成分快照完整性字段登记与刷新', '明确验收专项修复',
    {SCRIPTS+'repair_index_snapshot_proofs.py': ['main']},
    '为验收登记snapshot_complete/snapshot_member_count，默认000906.SH、2005-01-01至2026-11-06。',
    '人工CLI执行；execute控制后续发布。', '执行时写YAML、增量DDL并经Pipeline重新提数提交；本轮仅阅读。',
    '保留为专项迁移入口；正式快照证据生产器index_snapshot.py继续独立维护。')
add('S05', '直接修订脚本', '生产小样本字段核验证据重算', '明确专项审计修复',
    {SCRIPTS+'repair_field_verification.py': ['main', 'main.save']},
    '修复缺asset_type物理列时的字段生产范围标签；限定已完成小样本且目标行仍匹配原提交清单。',
    '人工CLI执行。', 'PG/CH连接只读，但会备份并改写本地SQLite字段核验证据和日志；业务行不变。',
    '移入该验收任务的维护/证据工具，保留旧证据及修订编号。')
add('S06', '行业补库配套脚本', '行业历史提取与文件导入', '明确专项补库工具',
    {SCRIPTS+'extract_industry_history.py': ['extract', 'extract.fetch', 'extract.chain'],
     SCRIPTS+'import_industry_history.py': ['source_inputs', 'main']},
    '从三级字典和各版本接口提取归档，投影固定研究窗口，再经文件导入流程补库。',
    '人工CLI，repair_industry_quality复用source_inputs。', '提取写本地归档；import的execute写定义/映射并通过Pipeline写库。',
    '与R03一起保留为可复核的补库计划；通用取数能力应参数化到正式任务合同。')
add('V01', '验收与续跑工具', '行业修复验证及HTML修复续跑', '明确验收工具；非数据修订',
    {'betalens-factor/tools/database_acceptance/industry_history_verify.py': ['resolve', 'main'],
     'betalens-factor/tools/database_acceptance/resume_after_html_fix.py': ['run']},
    '用固定股票和日期验收行业切换/未知边界；一次性接续HTML修复前后的历史验收任务。',
    '人工CLI或验收运行器。', '数据库查询只读；写本地验收/续跑记录，后者可启动研究子进程。',
    '属于研究tools的场景工具，记录于附表，不归为工具包内业务补丁。')

add('M01', '维护迁移边界', '稠密停牌状态表退役工具', '版本迁移；区别于个股修订',
    {DB+'suspension_migration.py': ['retirement_sql'],
     DB+'suspension_retirement.py': ['table_signature', 'table_signature.consume', 'verify_archive_files'],
     'betalens/scripts/preview_suspension_migration.py': ['preview']},
    '从旧trade_status_daily退役derived_from_daily_quote/security_lifecycle推导行，生成候选/切换/回退SQL并核验外部归档。',
    'retirement_sql在当前仓库内仅测试引用；其余函数未见包内正式调用，可能为外部维护脚本使用。',
    '函数只生成SQL/读表签名/检查归档；执行返回SQL才会迁移表。本轮未执行。',
    '按版本维护迁移保存；不得连带删除正常写路径对suspension_retirement账本的退役保护。')
add('M02', '维护迁移边界', 'ClickHouse交易日分区重建', '正式维护入口；非临时数据改值',
    {DB+'ch_repartition.py': None},
    '维护窗口内按交易日期复制候选表，校验月度内容，再切换，支持回退和检查点。',
    'CLI ch-repartition preview/apply/rollback。', 'execute包含DDL、复制和切换；不改变业务语义。',
    '归正式maintenance功能，不能仅因名称含迁移就判为数据补丁。')
add('M03', '维护迁移边界', '建库重建、结构盘点和本地计划存储迁移', '部署维护；非专项业务修订',
    {DB+'migration.py': None, DB+'deployment_preview.py': ['migration_preview'],
     SCRIPTS+'migrate_plan_storage.py': ['facts', 'migrate'],
     SCRIPTS+'install_research_query_index.py': ['main']},
    '旧结构盘点/显式重建、本地SQLite计划去重迁移演练、安装指定研究查询索引。',
    'CLI rebuild/migration-preview及独立脚本；migrate_existing.py还有模块顶层结构升级脚本，不存在函数定义。',
    '不同入口分别为只读、独立SQLite副本、受确认的DDL或重建。本轮均未执行。',
    '与专项改值代码分开评估；独立脚本可归maintenance，正式结构与发布合同保留。')

add('G01', '已泛化的常规能力', '指数快照证据保留与完整性标注', '正式管线已接入',
    {DB+'index_snapshot.py': ['resolve_evidence', 'retain_evidence', 'annotate_validated_snapshots']},
    '按完整归档分页链证明未过滤指数成分快照，保留不可变证据，并给完整集合标注成员数。',
    'manager._build_canonical和pipeline_validation正式调用。', '写本地证据归档/账本、标注标准化行；后续由正式管线提交。',
    '保留；与S04的一次性历史证明字段补齐分开。')
add('G02', '已泛化的常规能力', '行业版本证据及父级规范化', '正式管线已接入',
    {DB+'industry_codes.py': ['membership_scheme', 'archived_dictionaries', 'normalize_parents']},
    '防止把复用行业代码或成员纳入年份当成SW2014版本证据。',
    '通用转换及参考域处理器；与专项纠正模块的调用路径不同。', '纯校验/标准化；不自行补写历史。',
    '保留；不能因源于行业错标事件而把防复发的正式合同一起清除。')
add('G03', '已泛化的常规能力', '通用业务语义与财务向量选版', '输入合同；非指定数据修补',
    {DB+'business_semantics.py': ['daily_average_price', 'normalized_business_content', 'financial_record', 'corporate_action_partial', 'derive_previous_names'],
     DB+'nav_semantics.py': ['nav_publication_decision', 'resolve_nav_rows'],
     'betalens-factor/factor_runtime/tushare_financial.py': ['select_financial_vector']},
    '统一均价/财报版本/公司行动/净值版本语义，并对财务依赖向量保留歧义或做完整共识判断。',
    '正式映射、比较、研究查询及因子运行路径。', '转换/查询规则，不按特定股票日期静默改写源业务数据。',
    '保留；可单独评审规则是否正确，不纳入一次性修复代码数量。')
add('G04', '已泛化的常规能力', '归档重审与人工拒收处理', '正式API/网页工作流',
    {DB+'manager.py': ['DatabaseManagerService.replay_archive'],
     DB+'response_validation.py': ['manual_coverage_review'],
     DB+'review_service.py': ['convert_for_coverage_review', 'ReviewService.preview', 'ReviewService.confirm', 'ReviewService.execute']},
    '按原任务范围、身份、字段合同和预览token重审归档/处理拒收，不依赖特定股票或临时修复文件。',
    'management_api、pipeline_api和RejectedReview网页；覆盖例外单独留痕且不会获得指数完整快照证明。',
    '经正式审计可创建任务/写本地记录/执行提交；不是旁路补丁。',
    '保留；它才是后续通用修订能力可以复用的工作流基础。')

rows = []
for group in groups:
    for function in group['functions']:
        metadata = function.get('file_history') or {}
        rows.append({'group': group['id'], 'category': group['category'], 'title': group['title'],
                     'confidence': group['confidence'], 'path': function['path'], 'function': function['function'],
                     'line': function['line'], 'file_birth': metadata.get('birth', ''),
                     'file_first_add_history': ' | '.join(metadata.get('added_history', [])),
                     'current_git_status': metadata.get('status', ''), 'purpose': group['purpose'],
                     'callers': group['callers'], 'mutation': group['mutation'],
                     'recommendation': group['recommendation'], 'current_source_sha256': function['current_source_sha256']})

result = {'captured_at': source['captured_at'], 'method': 'Static AST + text references + Git diffs/history + archived reports; no package import, database access, execution of repair tools or code modifications.',
          'limits': ['Static references cannot prove absence of external or dynamic callers.',
                     'Filesystem birth is local creation/copy time; Git addition time is tracked history, not necessarily original coding time.',
                     'Only R01/R02/R03/R07 have direct incident provenance; R04 production use is unproved; R05/R06 are version migrations/previews.',
                     'Archived publication receipts establish past execution, not current live trust heads or rollback state.'],
          'counts': dict(Counter(row['category'] for row in rows)), 'groups': groups}
(OUT / 'findings.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
with (OUT / 'functions.csv').open('w', encoding='utf-8-sig', newline='') as handle:
    writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
print(json.dumps({'groups': len(groups), 'function_entries': len(rows), 'counts': result['counts']}, ensure_ascii=False, indent=2))
