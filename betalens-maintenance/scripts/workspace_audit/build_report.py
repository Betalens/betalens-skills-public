"""Build the reviewable Chinese inventory, including every selected function."""
from pathlib import Path
from collections import Counter
import json
import subprocess

import argparse

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--workspace', type=Path, required=True)
parser.add_argument('--audit-dir', type=Path, required=True)
args = parser.parse_args()
ROOT = args.workspace.resolve()
OUT = args.audit_dir.resolve()
OUT.mkdir(parents=True, exist_ok=True)
data = json.loads((OUT / 'findings.json').read_text())
source = json.loads((OUT / 'source_inventory.json').read_text())
relocations = json.loads((Path(__file__).resolve().parents[2] / 'references/moved-files.json').read_text())
relocated = {entry['old']: entry for entry in relocations['files']}


def link(path, label=None, line=None):
    target = str(ROOT / relocated.get(path, {}).get('new', path)) + (':' + str(line) if line else '')
    return '[' + (label or path) + '](' + target + ')'


intro = """全工作区临时数据修订代码盘点（2026-12-03）

本次重点清单为 **7 组、16 个包内函数**，其中包含 config_migration 的 3 个内部辅助函数。R01、R02、R03、R07 共 **4 组、8 个函数**，能从专项报告、文件和提交差异直接追溯到具体修复/补库；R04 为净值替换候选，未证实生产使用；R05、R06 是固定版本迁移和历史修复建议，不是自动补写业务数据。不能把全部16个函数都表述为已经执行过的临时生产补丁。

扫描四个业务仓库和 betalens-skills-public，共862个代码文件，其中813个Python文件、5,556个函数定义（含测试、方法和嵌套函数）；全部Python文件静态解析成功。额外核对了当前未提交改动、候选文件的Git历史、核心专项diff、runtime专项报告与保存的发布回执。

**本轮只做静态盘点并生成报告；未导入业务包、未连接数据库、未运行修订工具，未修改仓库源码。** runtime/migration是证据和报告边界，不作为已安装工具包计数；依赖目录、生成静态资源、虚拟环境和旧工作区不纳入源码扫描。检查包括当前工作区被Git忽略但实际存在的本地源码。

**重点清单**

| ID | 代码和函数 | 加入证据（北京时间） | 当前入口与性质 |
|---|---|---|---|
| R01 | listing_pause_observations：checked_events、augment_scopes | 文件创建2026-12-02 22:56:42；仍为未跟踪文件 | 独立公告补录脚本调用；未接入常规来源提数任务 |
| R02 | industry_version_repair：correct_scope、repair | 本地文件创建11-17 19:51；首次提交11-18，409c5ab | 专项SW2014错标纠正脚本调用 |
| R03 | industry_history：project、scheme_windows | 本地文件创建11-17 19:37；首次提交11-18，409c5ab | 历史补库/质量修复脚本调用；含固定默认日期和研究切换政策 |
| R04 | nav_repair：approved_nav_replacement | 首次可追溯提交11-13，0ddfb8c | 只发现测试调用；未发现当前生产入口，使用事实待确认 |
| R05 | config_migration：_mapping_repairs、preview、apply，以及_root、_path、_dump | 首次可追溯提交10-27，07280d2；策略名含20261024 | mapping-repair CLI，修本地YAML及账本；不写历史业务行 |
| R06 | deployment_preview：historical_repair_preview | 首次可追溯提交10-27，07280d2 | historical-repair-preview CLI，只读返回固定修复建议 |
| R07 | backtest/listing_pause：exit_triggers、trigger | 文件创建12-02 22:54:33；12-03随853ffce提交 | 核心主回测与分组正式调用，改变交易政策 |

文件本地创建时间可能受checkout或复制影响，不等于最初编码时间。迁移前模块以跟随历史的首次Git加入为证据；策略名中的日期不是提交时间。既有大函数的最初提交也不是某个修复分支的加入时间，联动变更单独按diff定位。

**优先关注的行为与依赖**

1. R01的checked_events只检查事件结构、哈希格式、域名前缀和规定的时间关系；外层脚本再核对本地PDF哈希。两层都不能自动证明人工录入的事件语义正确。保存的2026-12-02回执显示PG、CH各发布875条派生观测，合计82份月度修订；这证明曾执行，不说明今天版本头是否仍可信或后来是否撤销。
2. R07已由一个数据缺口修复扩展成交易规则：已知暂停上市后取消旧目标、阻止后续策略买回，已有持仓等待可交易开盘卖出。当前主回测在check_trade_status开启时接入，未见独立暂停上市退出选项。它不是数据库写入函数，却是本次清理中行为影响最大的部分。
3. R07在核心提交853ffce中落地，该提交标题是“修订图表生成方式，使用echart canvas，改善速度”。该标题未体现同时加入的暂停上市退出策略。管理器R01文件还未提交，而核心消费路径已经提交；研究库兼容/续跑联动仍是未提交修改。
4. R02针对具体错误语义撤销不可靠SW2014断言；R03则为专项行业补库保留了2005-01-01、2026-11-17默认范围及2021-12-13切换窗口。这些模块在当前仓库主要由专项脚本调用，适合移至带版本的维护工具或显式任务策略；正常industry_codes版本校验应保留。
5. R04目前仅有测试使用证据；它构造的是受约束的替换意图，函数本身不写库。不能因名称含repair就断言已发生净值生产修订。
6. R05写本地配置/备份/迁移记录，R06只输出建议。它们具有固定历史修复内容，但已有显式CLI边界，和后台自动改业务数据不同。

**六个直接执行修订的独立脚本**

| 脚本 | 具体范围 | 写入或执行边界 |
|---|---|---|
| apply_listing_pause_observations.py | 五只股票公告派生观测；documents、prepare、execute | 默认准备候选缓存；execute通过ReferenceStore追加、核验和发布 |
| repair_industry_version_labels.py | SW2014/index_member_all错误标签 | execute后追加纠正版本，保留原文和旧发布 |
| repair_industry_quality.py | 行业补库中被误标mixed_sources的完整归档行 | 使用文件导入和Pipeline重申来源质量，写本地关联账本 |
| repair_fund_profile_samples.py | 硬编码016537.OF/c_fee、005778.OF/benchmark；结束日2026-11-15 | main运行即真实提数并按差异经Pipeline刷新；没有单独execute开关 |
| repair_index_snapshot_proofs.py | 默认000906.SH，2005-01-01至2026-11-06 | execute后更新定义/映射、增量DDL、提数和Pipeline提交 |
| repair_field_verification.py | 已完成生产小样本字段核验证据 | 目标库只读；main重算并写本地SQLite证据、备份和日志；不改业务行 |

这些脚本共10个函数定义（含两个嵌套辅助函数），已经位于scripts目录，不应与安装包内函数混成一个数量。extract_industry_history.py和import_industry_history.py另有5个配套函数；行业验证、HTML修复续跑另有3个验收函数，详见附录。

**暂停上市相关的联动范围**

新增的两个顶层核心函数之外，还有13个核心函数条目和2个研究侧函数条目受本次事件影响。核心条目包括一个新增嵌套collect_pauses，其余为修改既有函数；不把这些既有通用函数整体算作一次性补丁。

- datafeed.suspension_daily.matrix_from_scopes：从参考包凭证提取listing_pause_events。
- backtest.tradability.prepare/finish：生成触发时点并记录执行政策。
- BacktestBase.__init__/_process_orders/_run/_run_tick/dump_to_excel：补开盘输入、等待退出、调度、阻止再买回和导出审计。
- factor.group_accounting.calculate_groups、factor.research._research_prices/_research_execution_context及嵌套collect_pauses：分组开盘退出和事件传递。
- factor.mining._evaluate_candidate：计算版本从常量改为读取BacktestBase.calculation_version。
- factor_runtime.compat.require_runtime_contract、tools.run_tushare_replication.run_entries：新分组版本要求、续跑身份和执行政策。
- experiments.snapshot.BACKTEST_TABLES也加入listing_pause_events；这是常量变更，不计为新增函数。

**维护和正式能力的边界**

稠密停牌退役的retirement_sql、table_signature、verify_archive_files（及嵌套consume）、核心preview脚本，ClickHouse的ch_repartition，以及旧结构重建/SQLite计划存储迁移/查询索引安装，均已列入维护附表。它们与迁移有关，但不能据名称判为临时数据改值。正常写路径对suspension_retirement账本的退役保护不能随工具清理一起删除。

以下代码虽与历史问题有关，已具备明确的常规合同和调用路径，未归入重点16函数：index_snapshot的证据保留/完整性标注、industry_codes版本校验、business_semantics、nav_semantics正常冲突规则、tushare_financial.select_financial_vector、replay_archive及人工拒收预览/确认流程。财务向量选版属于输入合同，不是某只股票的临时改值补丁。

Dashboard和技能仓库中未发现同类业务数据修订分支；研究库除暂停上市兼容/续跑联动外，相关场景工具主要位于tools/database_acceptance，未发现该批公告补录函数写入因子公式。

**处理建议**

- 第一优先级：明确R07退出/再买入政策的正式边界；同时核对R01已发布数据与核心/研究版本依赖。仅删除checked_events无法清除已经入库的数据，也不能撤销核心行为。
- 第二优先级：将R01、R02及R03中的任务特定政策移出通用安装包，保存为有输入清单、版本、差异和回执的维护工具；六个直接修订脚本与相应任务归档关联。
- 第三优先级：对R05/R06按明确迁移版本管理；R04先明确是否作为正式冲突处理接口保留。通用来源校验、版本存储、人工审计和发布合同继续维护。
- 本次只提出可核对的清单，不执行删除、迁移、回退、重跑或发布。

**产物和核对限制**

functions.csv包含99个去重的函数条目：重点包内16、联动15、直接修订脚本10、行业补库配套5、验收3、维护迁移30、已泛化常规能力20。后三类是边界和依赖参照，不代表99个都应该清理。

findings.json记录每项用途、调用者、写入边界、建议、函数行号与源码SHA256；git_file_evidence.json记录文件创建时间、跟随历史、当前Git状态；source_inventory.json保留862个文件的静态清单。七份核心diff保留本次暂停上市联动的逐文件证据。

静态搜索不能排除工作区外或动态导入的调用者；未连接生产库确认当前版本头，也未执行旧修复脚本验证其今天仍可运行。现有测试仅阅读，不沿用历史“通过项数”作为本次验证结果。报告不涉及工作区外保留的旧单仓库及私有部署目录。

**逐组函数附录**

"""

code_count = len(source['files'])
python_count = sum(item['path'].endswith('.py') for item in source['files'])
definition_count = sum(len(item['functions']) for item in source['files'])
intro = intro.replace('862个', str(code_count) + '个').replace('813个', str(python_count) + '个').replace('5,556个', format(definition_count, ',') + '个')
initial = json.loads((OUT / 'source_inventory_initial.json').read_text())
initial_changes = []
for repo, current in source['statuses'].items():
    if current['stdout'] != initial['statuses'][repo]['stdout']:
        initial_changes.append(repo)
intro += '盘点快照：' + source['captured_at'] + '。初次扫描后工作区出现其他并发改动，已补查实验索引测试、因子归档显示名/起止时间及前端变化，未发现新增的同类数据修订分支。涉及仓库：' + '、'.join(initial_changes) + '；初次扫描清单独立保存在source_inventory_initial.json。\n\n'
parts = [intro]
for group in data['groups']:
    parts.append('**' + group['id'] + ' · ' + group['title'] + '（' + group['category'] + '）**\n\n')
    parts.append('证据等级：' + group['confidence'] + '。\n\n')
    parts.append('用途：' + group['purpose'] + '\n\n')
    parts.append('调用：' + group['callers'] + '\n\n')
    parts.append('写入边界：' + group['mutation'] + '\n\n')
    parts.append('建议：' + group['recommendation'] + '\n\n')
    for fn in group['functions']:
        parts.append('- ' + link(fn['path'], fn['path'] + ' · ' + fn['function'], fn['line']) + '\n')
    parts.append('\n')
    if group['evidence']:
        parts.append('相关证据：' + '；'.join(link(p) for p in group['evidence']) + '。\n\n')

(OUT / 'report.md').write_text(''.join(parts), encoding='utf-8')

verification = {'duplicate_function_entries': [], 'broken_file_or_line_references': [], 'source_changed_since_findings': [], 'git_status_changed_since_scan': []}
seen = set()
for group in data['groups']:
    for fn in group['functions']:
        key = fn['path'], fn['function']
        if key in seen:
            verification['duplicate_function_entries'].append(key)
        seen.add(key)
        moved = relocated.get(fn['path'])
        current_path = ROOT / (moved['new'] if moved else fn['path'])
        if not current_path.is_file() or fn['line'] > len(current_path.read_text().splitlines()):
            verification['broken_file_or_line_references'].append(key)
            continue
        from hashlib import sha256
        expected_hash = moved['after_sha256'] if moved else fn['current_source_sha256']
        if (moved and moved['before_sha256'] != fn['current_source_sha256']) or sha256(current_path.read_bytes()).hexdigest() != expected_hash:
            verification['source_changed_since_findings'].append(fn['path'])
for repo, status in source['statuses'].items():
    current = subprocess.run(['git', '-C', str(ROOT / repo), 'status', '--short', '--branch'], text=True, capture_output=True)
    if current.stdout.strip() != status['stdout']:
        verification['git_status_changed_since_scan'].append({'repo': repo, 'current': current.stdout.strip(), 'initial': status['stdout']})
verification['observed_concurrent_changes_since_initial_scan'] = initial_changes
assert not verification['duplicate_function_entries'], verification
assert not verification['broken_file_or_line_references'], verification
assert not verification['source_changed_since_findings'], verification
(OUT / 'verification.json').write_text(json.dumps(verification, ensure_ascii=False, indent=2) + '\n')
print(json.dumps({'report': str(OUT / 'report.md'), 'unique_function_entries': len(seen), 'verification': verification}, ensure_ascii=False, indent=2))
