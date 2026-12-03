# 数据修订相关代码的归属（2026-12-03）

判断依据是当前调用关系与行为。专项运维政策迁到本技能；日常提数、验证、
存储、研究输入和成交约束仍由各业务组件负责。这里的“不直接影响核心交易行为”
指不定义订单、成交价或退出规则；数据值改变仍可能改变因子、目标权重和净值。

## 一、已迁出的专项运维能力

业务仓库不依赖本技能。旧文件到新文件的逐项对应、迁移前后哈希见
[moved-files.json](moved-files.json)，运行入口和写入边界见 [tools.md](tools.md)。

| 迁移后的模块（`scripts/betalens_ops/`） | 函数或能力 | 归属理由 |
| --- | --- | --- |
| `listing_pause_observations.py` | `checked_events`, `augment_scopes` | 只被独立公告补录工具使用；需要外部人工解释公告、成对事件和原文，不是正式来源提数接口 |
| `industry_version_repair.py` | `correct_scope`, `repair` | 专项撤销不可靠的 SW2014 断言，通过参考版本追加纠正 |
| `industry_history.py` | `project`, `scheme_windows` | 专项历史投影，含固定起止日期和研究版本切换窗口 |
| `nav_repair.py` | `approved_nav_replacement` | 显式冲突替换意图；当前只发现测试使用，未证实生产执行 |
| `config_migration.py` | `_mapping_repairs`, `preview`, `apply` 及路径/序列化辅助函数 | 固定旧版映射迁移，写外部配置、备份和账本 |
| `deployment_preview.py` | `historical_repair_preview`, `migration_preview` | 固定历史修复建议和物理结构盘点，独立维护入口 |
| `ch_repartition.py` | `preview`, `execute` 及复制、校验、交换辅助函数 | ClickHouse 布局迁移，要求独立维护窗口 |
| `migration.py` | `postgres_inventory`, `clickhouse_inventory`, `plan`, `rebuild` 等 | 旧结构盘点及显式破坏性重建，不是常规初始化 |
| `suspension_migration.py` | `retirement_sql` | 稠密停牌表退役的阶段、切换和回切 SQL 计划 |
| `suspension_retirement.py` | `table_signature`, `verify_archive_files` | 全表校验与恢复归档凭证，服务于退役运维 |
| `credential_audit.py` | `audit_credentials` 及扫描辅助类/函数 | 对既有本地配置与任务做专项只读审计；正常鉴权及脱敏仍在业务包 |

配套迁出的脚本包括：

- 管理器原 `scripts/` 中的 21 个脚本：公告补录，行业提取、导入、纠错与探查，
  基金样本修复，指数快照凭证修复，字段核验，来源样本审计，配置/计划存储迁移，
  首次导入编排、查询索引安装及性能配置渲染。
- 研究仓库的完整 `database_acceptance` 工具组（12 个文件），以及
  `audit_tushare_inputs.py`。完整迁移保留了 sibling imports 和 worker/report 关系。
- 核心仓库的 `preview_suspension_migration.py` 和
  `benchmark_suspension_storage.py`。
- 本次工作原先放在运行目录的 3 个静态盘点/报告生成脚本；历史证据和运行产物
  继续保存在外部运行目录。

相应维护测试也迁入本技能；混合测试中关于正常行业版本识别、停牌退役写保护、
ClickHouse 分区选择的回归测试继续留在管理器。日常因子执行入口、构建验收和
正常服务/缓存生命周期不因名称含有“工具”或“维护”而被当成一次性数据修复移走。

`checked_events` 的加入证据是本地文件创建于 2026-12-02，迁移前尚未跟踪；
本地创建时间不能独立证明最初编写时间。它校验事件类型、日期关系、哈希格式和
公告 URL，外层脚本核对 PDF 哈希；这不构成公告语义的自动核验，也没有将公告
下载变成常规数据库来源适配器。今后再次需要同类操作，使用外部清单和技能中的
显式运维入口。

## 二、参与正常数据流，但不直接定义核心交易规则

以下保留在原业务组件。它们有普通管线、API 或研究输入的真实调用者，
并非只为某一只股票或一次修复运行存在。

| 位置与函数 | 正常作用 | 保留必要性 |
| --- | --- | --- |
| 管理器 `index_snapshot.py`: `resolve_evidence`, `retain_evidence`, `annotate_validated_snapshots` | 识别并保存真实完整指数快照凭证，供 canonical 构建和验证使用 | 防止把单行、人工放行或不完整响应误当完整成分集合；旧快照修复脚本已迁出 |
| 管理器 `industry_codes.py`: `membership_scheme`, `archived_dictionaries`, `normalize_parents` | 按归档字典、代码、名称、层级和父级判定行业版本 | 阻止日常来源再次制造错误 SW2014 断言；历史纳入年份本身不能证明字典版本 |
| 管理器 `business_semantics.py`: `daily_average_price`, `normalized_business_content`, `financial_record`, `corporate_action_partial`, `derive_previous_names` | 统一资产均价、财务记录、公司行动日期和名称区间的语义 | 属于每批入库的通用转换合同；缺证据时保留空值或拒收，不能靠专项脚本长期兜底 |
| 管理器 `nav_semantics.py`: `nav_publication_decision`, `resolve_nav_rows` | 处理净值公告先后和同公告日冲突 | 保留新版整行与空值语义，阻止未知公告或冲突值自动覆盖；显式替换意图另放维护技能 |
| 管理器 `manager.py`: `DatabaseManagerService.replay_archive` | 用原请求、范围和归档事实创建新的重审任务 | 属于正式工作流，可复用审计和提交合同，而非旁路写库 |
| 管理器 `response_validation.manual_coverage_review`；`review_service.convert_for_coverage_review` 与 `ReviewService.preview/confirm/execute` | 人工拒收审查、确认和执行 | 受预览令牌与范围限制；覆盖例外不会因此获得指数完整性证明 |
| 管理器 `manager`、`pipeline_commit`、`pipeline_writer`、`reference_service` 中的 `suspension_retirement` 账本检查 | 阻止旧任务向已经退役的停牌表写入或回退 | 迁走退役工具后，正常写路径仍必须尊重退役事实 |
| 研究运行时 `tushare_financial.select_financial_vector` | 对财务完整向量做版本选择、冲突和一致性判断 | 维护正式研究输入合同，避免逐字段拼出不存在的报表；不负责决定买卖或成交价 |
| 核心 `datafeed/suspension_daily.matrix_from_scopes` 的公告事件读取；`BacktestBase.dump_to_excel`、`experiments.snapshot.BACKTEST_TABLES`、`tradability.finish` 的事件/政策记录 | 验证并传递已发布事件、导出执行事实和版本元数据 | 输入与审计层自身不生成订单；事件如何触发交易属于下节，不能因迁出补录工具而删除既有事件消费者 |

最后一行与交易策略有依赖关系：数据传递和政策记录本身不决定成交，但改变它们
可能间接切断策略所需输入。因此本次既保留输入合同，也完整列出下游行为。

## 三、会影响核心回测交易行为的代码

### 1. 暂停上市触发和退出：需要区分约束与策略

核心 `backtest/listing_pause.py` 中：

- `exit_triggers` 只处理有明确代码的 `listing_paused` 事件，使用暂停生效时间、
  已知研究可得时间和回测起点的最大值，在合适的执行时点触发。它不读取后来的
  恢复公告来提前退出。**时间因果约束有必要**，否则会把未来信息用于过去成交。
- `trigger` 在触发时取消已有策略订单，把证券加入后续买入阻止集合；有持仓时
  生成以真实开盘价执行的目标零仓位订单。订单在停牌期间等待，满足真实可交易
  条件后才成交。**不能在停牌时成交、不能编造价格是必要的执行约束**。
- **“暂停上市即排队清仓”“恢复交易后第一个可交易开盘退出”“本次回测后续不再
  接受策略买回”是策略选择。** 仅补全数据库交易状态，并不逻辑必然要求这些选择。
  也可以由策略决定持有到恢复、按后续信号再调仓；不同选择会改变暴露、成交价、
  换手、费用和净值。当前没有单独的暂停上市退出/再入场参数，它随状态检查接入。

例如，在暂停前已有 100 股，暂停期间收到目标仓位信号：状态约束要求期间不能成交，
持仓不能凭空变成现金。当前代码还会作出额外政策决定：取消旧目标、保留退出意图，
在恢复后第一个具备正常状态、正成交量和真实开盘价的时点卖出，并继续拒绝买回。
这些额外决定不能用“避免缺报价报错”充分证明必要。

该文件本地创建证据为 2026-12-02，首次可追溯提交为 2026-12-03 的 `853ffce`。
提交标题描述的是图表性能，未准确反映同时引入的交易策略。它的代码位置现在已是
正式执行链，直接迁走或删除会改回测行为；本次保留并披露其政策性质。

### 2. 主回测的接入点

| 函数 | 对行为的影响 | 必要性判断 |
| --- | --- | --- |
| `tradability.prepare` | 将已发布事件变为引擎触发时点 | 若采用暂停上市退出政策，需要一致的时间输入；不证明该政策本身必须启用 |
| `BacktestBase.__init__` | 状态检查启用时增加真实开盘价输入 | 选择开盘退出就必须有真实开盘价；不能以收盘价兜底制造开盘成交 |
| `BacktestBase._run` | 将暂停上市触发时点加入调度 | 防止没有普通策略信号时漏掉已启用的退出政策 |
| `BacktestBase._run_tick` | 执行触发、取消旧意图，忽略被阻止证券的后续策略买入，保护退出订单 | 实现强制退出/持续阻止再入场；属于政策决策，并非单纯清洗数据 |
| `BacktestBase._process_orders` | 让尚有持仓的暂停上市退出订单持续等待真实成交条件 | 一旦选择强制退出，就必须维护未成交状态；不能在停牌日提前兑现现金 |

正常状态、成交量、真实执行价与保留实际持仓等限制是通用执行完整性要求。
它们应独立于某次公告补录存在。本次没有调整核心成交或策略代码。

### 3. 因子分组也执行同样的退出政策

`factor/group_accounting.calculate_groups` 同样调用 `exit_triggers`，从分组持仓中
以实际开盘价退出，要求正常交易状态、正成交量与真实开盘价，并阻止后续买回。
这直接改变分组收益，并非只是主回测附属报表。

`factor/research._research_prices`、`_research_execution_context` 和嵌套
`collect_pauses` 提供开盘数据、交易状态和事件；其必要性是让主回测与分组遵守
同一已选择的执行口径。缺失开盘价时拒绝虚构成交是必要约束，选择强制开盘退出
仍然是政策。

### 4. 版本、续跑与归档联动

`factor/mining._evaluate_candidate` 读取实际计算版本；研究运行时
`compat.require_runtime_contract` 要求对应分组合同；研究入口
`tools/run_tushare_replication.run_entries` 将核心与分组版本纳入结果身份。

这些代码本身不下单，但决定旧结果能否复用。**已发生交易政策变化时，阻止续跑
混用旧结果是必要的**；否则同一报告会包含不同成交规则。它们应记录实际启用的
政策，不能被用来反向证明所有研究都必须采用某一种清仓策略。

### 5. 已有退市政策也不能当成纯数据修订

`tradability.prepare/delisting_events` 和 `group_accounting.calculate_groups` 还包含
`last_tradable_close` 及退市未成交持仓的 `write_down_zero`。它们并非本次公告补录
新加的两个函数，但同样会改变收益：

- 最后可交易收盘价退出使用事后退市信息，代码明确标记 `uses_hindsight`，严格
  模式拒绝。避免持仓被无限挂账需要明确政策；按事后最后收盘价退出不是唯一必要
  解法，也不是严格可交易事实。
- 退市未成交持仓归零属于估值/损失假设，不是真实卖出。需要明确记录估值政策，
  但“实际价值必定为零”不是仅凭退市状态可以证明的事实。

这些政策继续留在核心，后续若调整，应作为交易与估值合同变更单独验收及升级
计算版本，不与运维函数搬迁混在一起。
