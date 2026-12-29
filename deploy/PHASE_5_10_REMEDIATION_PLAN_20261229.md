# 舆情选股 Phase 5～10 整改计划

**版本：评审稿 v1 · 2026-12-29 · 仅方案，未实施、未部署。** 面向开发、研究验收及后续 OpenClaw 运维。目标场景是上午 11 点和下午买前临时运行；目标是用可信数据降低入场后的不利波动，并检验扣费后组合表现。高分不是买入许可，命中率也不是收益保证。

## 1. 结论、版本与边界

先解决“候选被挤掉、仅观察却出现买入价、数据不足与条件不满足混写”，再对相同的舆情机会比较不同入场、退出和组合规则。**保留一套舆情选股，不引入第二套生产选股系统。** 外部项目作为设计参考，不安装整包依赖，不把它们的实时接口或大模型放入选股和查询主链。

| 核对对象 | 固定版本与使用范围 |
|---|---|
| [stock-analysis][ours] | `52e7750`，分支 `codex/trading-reliability-p1-p4-20261226`。Phase 1～4 的代码基线；最新云端验收未做，不引用旧报告代替。|
| [AlphaSift][alpha] | `7bab387`。核对筛选、风险、规则与 AI 双轨、日线验真及配置实现；未运行外部项目。|
| [daily_stock_analysis][dsa]（DSA） | `f697714`。核对单股技术分析、信号状态、数据质量保护、组合风险和分组复盘。|

以下“现状”指固定版本源码或前次离线构造测试；“新增”、表名、路由、阈值、工期均为建议。未读取真实账户、持仓、成交或云数据库。未验证付费权限、生产性能或策略优势。

### 1.1 从 AlphaSift 取哪些，舍哪些

| 实际源码行为 | 建议在本项目落地 | 不照搬的部分 |
|---|---|---|
| [筛选主流程][a-pipe]先做快照可判断的过滤，再补候选日线；[逐层过滤统计][a-filter]给每步数量、分位数和样本 | P5 保留原始全市场分母，按事件、质量、价格、风险、展示分步解释；P6 将昂贵的分钟计算放在规则筛选后 | 不用筛后分母美化数据覆盖，不把被预算截断当作不合格 |
| [模拟跟踪][a-track]将规则结果先保存，AI 复核复用同一市场快照、禁止重新取快照；[过期缓存保护][a-stale]拒绝使用旧快照记账 | P5/P8 固定决策输入，P10 对照规则、确定性负面事件、AI 增量；生效时刻与可见时刻分开 | 共用行情不代表新闻、资金也相同；本项目要额外冻结这些输入。不能用 AI 完成后的信息回填早先决策 |
| [缩量回踩][a-pull]与[放量突破][a-break]把趋势、量比、整理、波动和突破条件写入配置 | P6 仅作为舆情候选的两种入场假设，在同一机会池内比较 | 两份 YAML 是日线思路；不复制涨幅、量能、均线阈值，不用当日终值推算上午 |
| [市场阶段][a-market]用涨跌家数、涨跌停、炸板、封板率、连板与昨日涨停溢价分组 | P6 先按盘中可见数据分层报告，独立试验是否作为风险门 | 源码注明用于报告和评估，部分缺失值会回退为 0。我们保留 unknown，不把缺失当冰点 |
| [风险叠加][a-risk]把同类行业归桶，超额候选延后；[排雷逻辑][a-red]对负面信息限制模型子分 | P7 按跨行业同驱动风险约束组合；P10 将可验证负面事实与 AI 解释拆开 | 其 hard_cap 仍把超额项放在尾部，候选不足可能进入前 N；35 是模型子分上限，并非最终总分总被压到 35。我们要求硬上限不回填，AI 不改分 |
| [收益评估][a-eval]区分未成熟、不可成交、缺记录，按实际入退日期匹配基准；[研究切分][a-split]剔除跨界持仓、[前推审计][a-walk]只在前段选择市场分层 | P8 用真实交易时段和可成交机会匹配基准，检验锁定样本，控制多个假设同时试验的误判 | close / next_open、按个股有数据的日线数累积 T+N 与盘中实际买入不同；个股收益均值不是组合净值 |
| [来源历史][a-health]按供应商报告降级和备用比例 | P9 按计划槽、实际请求、完整发布三个分母管理 | 不能只统计留下成功记录的任务，断档和漏跑也要进入分母 |

### 1.2 从 DSA 吸收的部分

- [信号有效期与替代][d-sig]、[市场阶段保护][d-phase]：保留原始评分，用独立状态解释“现在为什么不适用”；不套用通用有效期。
- [均线偏离与回踩][d-bias]：区分强趋势、普通回踩与破位。只作为 P6 研究变量，避免与已有趋势分重复计分。
- [持仓风险报告][d-risk]：加入已持仓的单票、行业、回撤和止损距离；计算放在 Worker，GET 不补数据。
- [分组复盘][d-cal]：按行动、市场阶段、数据质量和期限分组，完成样本不足不发布比较结论。其[方向胜率][d-win]排除中性，且[看跌正确也可能记赢][d-down]，不可当作我方买入净胜率。
- [多源路由][d-data]和[OpenClaw 任务约定][d-task]：借鉴故障分类、任务归属与不确定时只查原 ID。保留本项目 MySQL 持久任务、批次一致性和可选 Redis，不改成进程内队列，不逐股拼接行情。

## 2. 实施顺序与不可越过的边界

**先记录、再比较、最后决策。** 编号沿用既定计划，执行不机械串行。P9a 是 P9 的必要子集，P8a 是 P8 的预注册与采集合同，两者在 P5 启动时就做。

| 阶段 | 主要交付 | 依赖与放行 | 建议工程工作量¹ |
|---|---|---|---:|
| P5 | 分池、信号状态、决策证据及分钟路径留存 | 离线可先做；新周期必须独立登记 | 5～8 人日 |
| P6 | 仅影子运行的回踩／突破、市场风险与分钟预算 | P5、P9a；缺可信输入只做离线与诊断 | 6～9 人日 |
| P7 | 计划事件、独立退出试验、共享资金组合 | P5 合同稳定后可与 P6 并行 | 5～8 人日 |
| P8 | P8a 预注册、分时采样、净值与锁定样本检验 | P8a 前置；效果评估等 P6、P7 有合格样本 | 7～10 人日 |
| P9 | P9a 采集回执与可信度；P9b 来源容灾和 SLO | P9a 前置；真实切换和压测需独立授权环境 | 5～8 人日 |
| P10 | 只读解释、受控提醒和 OpenClaw 验收摘要 | 依赖稳定信号及审计；外发独立审批 | 4～6 人日 |

¹ 约 32～49 人日，含开发及模块测试，不是日历承诺，不含供应商接入审批、云端等待、前瞻交易日和收益验证时间。

### 2.1 发布前置条件

1. 先按[Phase 1～4 云端执行单][runbook]取得首日和连续日证据，核对实际 SHA、时区、交易日历、数据库身份、读取模式、任务与 09:25 登记。计划可评审、离线开发可先行；不得把未验收分支直接作为新生产基线。若首日错过且未登记，先决定新独立周期，不追登记。
2. 保留 0.4.4 对照、0.5.1 原始版本与 0.6.0 研究版；不删除页面、历史记录、旧协议及已应用 migration。`app/strategies/active/sentiment_shadow.py` 明确只做离线 R4 研究，不能直接登记为 0.7。拟议 0.7 是新研究方法代号，先走隔离研究通道，不出现在正式可执行策略列表。
3. [研究身份][identity]覆盖多个源码目录、脚本和运行依赖，**关闭开关不等于身份不变**。开发用独立分支和隔离数据库；每次拟发布都跑 release candidate、迁移只读检查及 campaign 核对。指纹变化必须独立 cohort/新 epoch；尽量批次合并发布，避免切碎观察期。不得绕过 `automatic_observation.py` 的漂移保护。旧周期只能用旧身份解释。
4. 当前迁移到 0041。以下建议表先与已有 schema 对账：可复用则扩展，不重复建表；须改库时在 `app/orchestration/migrate.py` 追加下一空闲版本，联动 `migration_smoke.py` 和 `tests/test_schema_migrations.py`。MySQL 是事实源，缓存只加速；历史字段缺失显示“未记录”而非追认。
5. 开发期间不改生产、不安装云侧组件。所有生产切换、真实付费数据源、外部 AI、发送通知与策略晋级均需另外批准。一次只开放一类能力，可终止新增调度并恢复前一版读取路径，不回写旧证据。

### 2.2 三个共享合同

| 合同 | 必须记录的字段和约束 |
|---|---|
| 决策及输入 | 协议、代码/依赖/配置指纹、策略版本、固定时点或手动组、计划槽、实际决策、发布、首次可见、失效时间、run_id、input_set_id、snapshot_id、各源 manifest/batch、源时钟和接收时钟。评估时间一律以 Asia/Shanghai 解释，时间戳保留精度。|
| 信号及状态 | signal_id、原始分与排名、候选轨道、原始评级、条件状态、当前可见状态、证据质量、拒因列表、主题及事件、计划版本、前序信号 ID。区分研究观察、模拟成交和真实持仓；后者只来自已授权的成交记录。|
| 后续观测 | 分钟/报价标识、可见时刻、交易日历、停复牌/限价、成交可能性、价格与数量、费用假设、触发/成交/未成原因、输入及输出摘要。事后行情独立封存，不能进入事前打分。|

规则：输入必须在决策时已可得；决策 ≤ 发布 ≤ 可见。可见是对应渠道的最早可证时刻，区分系统首次可读与用户第一次实际打开，缺失不能用决策时间冒充。正式样本禁用 `decision_proxy`、`weekday_proxy`。指定批次缺失就阻断，不回源、不取“后来最新”补洞。前瞻学习和历史比较均不等于真实收益。

## 3. Phase 5｜修正候选分配，统一信号与证据

**目标：** 让用户在查询时分得清“为什么值得关注、还缺什么、是否已经失效”。不改变历史 0.5.1 的原始输出。

### 3.1 改动清单

| 文件（带“新增”为拟建） | 实施任务 |
|---|---|
| `app/stock_selection/selector.py`、`sentiment_snapshot_materializer.py`（同目录） | 在 `apply_global_live_selection_rules` 后、`strategy.select` 截断前，读取完整打分结果，调用纯函数生成独立投影；保留原版 select 和原始因子轨迹。原快照只保存入选行，不能在 UI 给三条结果重排来修复。|
| 新增 `app/stock_selection/candidate_pools.py` | 分池前完成主轨选择、同股去重、确定性打平、风险与集中度判断。三池互斥：条件满足研究候选 0～3、等待确认 0～5、热点观察 0～10；被硬否决的不入任何池。保留原有更严市场、主题、行业上限；超额不能回填。缺证单列“无法确认”，不能变成合格。|
| `app/stock_selection/sentiment_snapshot.py`、`app/strategies/service.py`、`app/stock_selection/run_tasks.py` | 新建版本化旁表 `research_candidate_projection`，唯一键为快照＋投影版本＋证券；记录完整评分排名、分池排名与拒因。按原读取视图计算、同一事务发布或独立完整清单校验后再可见。原 results 不变，新增可选 `candidate_pools`、`filter_summary`，未生成不能伪装成空选。|
| `app/stock_selection/signal_contract.py`、`app/api/routes/selection.py`、`app/api/web/js/selection.js`、`app/api/web/pages/selection.html` | 保留原始评级；当前状态统一为等待、研究条件满足、证据不足、已过期、已失效、已结束。保留 observation_only。预览卡片、表格、展开项和提示统一，不再把历史计划显示为当前买入指令。前端到期立即降级，再通过 GET 校验；GET 不触发重算。|
| 新增 `app/stock_selection/signal_events.py`；复用 `app/stock_selection/trade_plan_events.py` | 追加事件，不覆盖历史。相同证券、方法、触发组和归属范围内才可替代；重复请求按业务键去重。新观察记录不能改写已成交持仓。新增研究候选不走旧保存指令，只有原始任务可核验行允许原保存；研究收藏另做隔离。|
| `app/backtest/sentiment_evidence.py`、`app/data_ingestion/realtime_lifecycle.py`、`app/jobs/durable_tasks.py`；新增 `app/research/observation_tape.py` | 在清理前异步封存研究候选并集的分钟及可成交观测，包含未展示、未收藏、未触发、对照组独有候选。先登记待采标的，再按日增量封存，直到最长窗口和延迟退出结束。保留来源、时间、摘要和缺口，按日分片限额；失败置 incomplete 并告警，不悄悄扩张全市场存储。|

**为何现在就做留存：** [原始分钟默认只有 2 个交易日][retention]，[长期复制范围][tracked]主要是持仓和已保存结果。只复盘已保存的股票会形成选择偏差。封存范围按预注册研究臂确定，不能根据后来涨跌决定留谁。

### 3.2 验收与回退

- 复现原场景：84、81、79 分均有振幅限制，74 分通过原始条件。原版前三仍是观察；新投影给 74 分保留独立候选位。若严格源证据仍缺，则显示“原门槛通过，当前未确认”，不提升资格。再测同主题高分占满、跨行业同事件、并列分、全部失败、旧快照无投影。固定输入反复运行结果一致，原分差 ≤ 1e-6。
- 每一步满足“输入 = 通过 + 首个拒因 + 无法判断”；多重拒因另列，绝不重复相加。各池无重复证券，未加载与真正不合格分开，陈旧和缺失禁止显示即时操作。保存价、来源、决策时间和原始回执完全一致。
- 模拟跨过原始留存边界、重复消费、断电重启、磁盘配额耗尽；研究样本 100% 可追溯至完整封存或明确缺口，零串批、零重复状态、零回填未来数据。原快照与 API 可继续读。留存任务超预算时先报警与标缺口，不阻塞行情写入，不无限续存全市场分钟数据。
- 扩展 `tests/test_a_share_sentiment_v05.py`、`test_selection_signal_contract.py`、`test_selection_data_labels.py`、`test_sentiment_snapshot_materializer.py`、`test_realtime_lifecycle.py`；新增 `tests/test_candidate_pools.py`、`test_observation_tape.py`。回退关闭投影与新消费任务，保留原 results 和已封存证据；任何回退不得恢复误导性操作标签。

## 4. Phase 6｜把“机会好”与“此刻是否适合模拟进入”分开

**目标：** 验证追高、冲高回落、午后市场转弱是否解释买后不利波动。维持 0.5.1 的原分，首轮只改变一项规则。其[价格子项][v05price]在当日涨幅约 7% 时达到峰值，实际仅占 20% × 25% = 5%；代码另有均线偏离惩罚，不能直接推断追涨导致亏损。0.6 [已有分时确认条件][v06gates]，先用作基准，不要再造一套相同指标。

### 4.1 改动清单与实验设计

| 文件 | 改动 |
|---|---|
| `app/stock_selection/selector.py`、`repository.py`；新增 `app/research/minute_budget.py` | 冻结 0.6 [直接催化优先、再按代码取 180 只][minute180]的原逻辑。研究组先用当时可见的事件证据、业务关系和行情质量分层，两轨去重，按预注册预算（初始 90/90、余量互借）选取分钟明细，同分稳定打平。无法加载时记录被截断、源缺失或超时，不把分钟缺失当否定证据。|
| `app/stock_selection/sentiment_v06_intraday.py`、`app/market_timing/intraday_alert.py`；新增 `app/research/intraday_context.py` | 复用分时均价 VWAP、日内高点回撤、短时收益、事件后价格反应。增加同期成交节奏、回踩/修复、板块相对强弱。市场分三层：上一完整交易日背景、今日同批宽度、最近 5/15/30 个交易分钟变化。成分集和涨跌停适用范围固定到当时，行业不能冒充主题。市场阶段先做分组，另设单变量门控试验。|
| `app/stock_selection/input_quality.py`、`app/research/validation.py`；新增 `app/research/entry_policy.py`、`app/stock_selection/specs/sentiment_entry_shadow_v1.json` | 独立输出机会分、证据质量、入场状态、拒因、等待条件、失效时间和版本。保留高可信负面事件否决；A 级资金是必要非充分条件，B/C/D 只能诊断。0.5.1 的日频兜底不得冒充当前资金。|
| `app/backtest/r4_inputs.py`、`research_experiment.py`；新增 `app/backtest/entry_experiment.py` | 沿用共同输入，注册原确认、回踩和突破三组；旧组的方法、配置摘要不变。先分离分钟选样试验，再比较入场，最后单独比较市场门，禁止一次换完所有逻辑。|

**拟预注册的可复现实验起点，不是优化后的交易参数：**

1. 通用条件：满足同版事件、流动性和风险规则，连续竞价有效，可信行情与资金同会话且符合 P9a。沿用现有 0.6 的 45 分钟回看、5 分钟有效窗、严格 180 秒时效与 98% 覆盖要求；不因证据缺失而降级放行。关键指标缺失为 unknown。窗口不得延长至午后或次日。
2. R0 参考组：复用既有 C_confirmed，即出现完整确认分钟、收盘不低于当时 VWAP、资金强度不减、相对板块走强；记录确认回执。只在可使用同一资金含义和时钟时比较。
3. R1 缩量回踩再确认：在 R0 基础上，要求决策前上一完整日趋势有效，最近 5 个完整交易分钟出现由上向 VWAP 回踩，回踩分钟量低于再前 5 分钟中位数；随后的独立完成分钟重新站上当时 VWAP 且不破回踩低点。方法文件明确接触区间、窗口、平局和缺失规则，例如以 VWAP ±0.5% 为首轮待检验区间。
4. R2 突破后保持：在 R0 基础上，以突破发生前 20 个完整交易分钟高点为固定阻力；突破分钟收盘越过阻力、量高于此前 20 分钟中位数，下一完整分钟收盘未跌回阻力下，且非冲高回落。禁止用未来最高价画阻力。只有一根突破 K 线时继续等待。
5. 单独比较“日背景”与“日背景＋即时风险”。只增加否决，不在多个评分项重复奖惩市场强弱。先固定一个主比较，其余为探索；回踩、突破的候选可以重叠，组合入账只一次。确认失败不得事后看结果换入另一只股票。

### 4.2 验收与回退

- 构造趋势回踩、跌破不修复、假突破、持续突破、午休跨窗、尾盘、迟到/未来新闻、过期资金和弱市九类样本。每组有正反例，输出预期原因；所有严格条件失败没有模拟入场。修改决策后才可见的输入，历史候选和原始分必须不变。
- 分钟候选数量测试 179/180/181、双轨重叠、单轨不足、乱序、重复证券。对相同数据打乱行序后结果一致；单次生产候选明细预算 ≤180，两个策略并算不能偷偷翻倍。研究对照如需并集，用隔离封存离线跑。在可验证的全量参考集合上报告事件有效候选被截断率、实际分钟完整率和两轨覆盖；没有参考集合不能宣称召回提升。
- 同信号首个模拟成交时间不得早于 max(决策＋60 秒，首次可见)，有确认要求时必须严格晚于确认回执，且处于有效窗。没有后续有效报价就未成交；禁止同一分钟既确认又按确认价成交。
- 扩展 `tests/test_a_share_sentiment_v06.py`、`test_intraday_market_risk_alert.py`、`test_input_evidence_quality.py`、`test_r4_inputs.py`、`test_research_experiment.py`；新增 `tests/test_entry_policy.py`、`test_minute_budget.py`。仅工程通过不代表策略胜出；关停影子组后原排序及延迟预算不变。

## 5. Phase 7｜统一计划、真实持仓与组合风险的口径

**目标：** 将“入场不佳”“止损过紧”“止损无法执行”“多只股票同时暴露于一个事件”拆开验证。模拟与真实持仓不共用仓位余额，不替用户下单。

### 5.1 改动清单

| 文件 | 改动 |
|---|---|
| `app/stock_selection/trade_plan.py`、`trade_plan_events.py`、`turtle_trade_plan.py`；新增 `app/stock_selection/plan_contract.py` | 复用不可变计划 ID 和追加事件。0.4.4 的 V3、0.5.1 的 V2、0.6 研究状态和 V4 风险预算各保留版本。附初始依据、有效区间、触发价、首次可卖日、成交价、未成交原因。入选价、模拟价、真实成本分字段，不相互覆盖。|
| `app/portfolio/service.py`、`repository.py`、`app/tracking/repository.py`、`minute_daily.py`；新增 `app/portfolio/risk_snapshot.py` | 只读消费用户有权查看的已有持仓。无实际成交就不生成真实持仓；成本或持仓不完整显示未知。后台预计算单股、行业、主题、同事件、相关性、组合回撤和距离止损。与用户有关的缓存按主体隔离，不污染共享选股快照。|
| `app/backtest/research_ledger.py`、`research_experiment.py`；新增 `app/backtest/combined_portfolio.py` | 复用现金、整手、主题/行业、同事件及风险预算限制。各实验方法有独立初始资金，每个方法内部按真实时序合并三个固定时点；手动组单独计算，另做固定＋手动共享资金的敏感性模拟。不能把四份独立收益相加。|
| `app/api/routes/portfolio.py`、`tracking.py`、`app/api/web/js/portfolio.js`、`tracking.js` | 原页面内区分历史计划、模拟结果、真实持仓；展示持仓前后风险变化和拒绝原因。GET 只读已有结果，不同步查询外源、补齐历史或调用模型。|

### 5.2 验收与回退

- **退出试验：** 复用原 E_exits，[相同入场手数][exitpair]比较原计划、2 日、3 日、波动退出。区分触发与可成交；T+1 前只记风险，次日跳空按有效报价而非理论止损价，停牌/跌停不能卖则延续，同根止盈止损无法判序记不确定。不能把相同入场反事实的总和当净值；最终退出策略各自重跑资金约束。
- **仓位试验：** 先冻结退出规则，再比较等权和风险预算。初始硬约束沿用现有研究账本：总仓位槽位按配置、同股不重复、同主题/同催化不叠加、行业最多两只；跨行业同驱动另设独立试验。超限、缺关键暴露分类或现金不足，明确拒绝或阻断，不补满名额。组合风险摘要不等于自动交易。
- **账务：** 现金不得为负、无隐含杠杆、持仓不超限；单一组合每个估值点满足现金＋持仓市值＝净值，交易费不重复扣，金额差异不超过 0.01 元。缺估值时覆盖率和净值不完整单列，不按零或静默沿用昨日价。当日重复信号、两时段同股、不同股同事件、部分成交、退出后重新申请、重放重启均有测试。
- 扩展 `tests/test_selection_trade_plan.py`、`test_trade_plan_events.py`、`test_tracking_first_exit.py`、`test_turtle_trade_plan.py`、`test_portfolio_repository.py`、`test_research_ledger.py`；新增 `tests/test_combined_portfolio.py`。回退到原持仓展示和独立账本，事件只读保留。

## 6. Phase 8｜前瞻采样、回撤归因与样本外验收

**目标：** 直接回答 11 点、下午与实际临时运行的差异。先让每次机会可追溯，再看哪种规则影响了回撤、止损和组合净收益。

### 6.1 P8a 预注册先行，P8b 后续评估

| 文件 | 改动 |
|---|---|
| `app/stock_selection/specs/sentiment_v06_forward_evaluation_v1.json`、`sentiment_v06_evaluation.py` | [原协议][spec]和 [SHA 校验][specguard]只读保留。新建 `app/stock_selection/specs/sentiment_shadow_forward_v2.json`，固定组别、主假设、对照策略、成本、输入、缺失处理、窗口、换手、基准、最小样本、检验方法和终止规则。禁止试验中调参后复用原周期。|
| 新增 `app/research/forward_cohort.py`、`scripts/run_intraday_research_observation.py`；改 `scripts/setup_kline_cron.sh`、`app/api/routes/system.py` | 单独登记 11:00、13:30、14:30 固定槽，手动另组。周末、节假日、日历缺失、未登记、错过时间各自留痕，唯一键为研究周期＋交易日＋槽＋实验臂；手动按唯一运行 ID。只在登记完成且开关开启后调度，不改 09:25 配对与 09:35 自动任务。|
| `app/stock_selection/run_tasks.py`、`app/api/routes/selection.py`、`app/backtest/sentiment_evidence.py`；新增 `app/research/visibility.py` | 手动重算和查看旧快照分开。记录首次可证可用时刻；如需用户曝光回执，用独立授权 POST，不在 GET 写库，使用服务端时钟和已有归属校验，重复上报取首次有效事件。查看旧结果不造新决策。|
| `app/backtest/research_experiment.py`、`research_ledger.py`、`scripts/run_sentiment_experiment.py`；新增 `app/backtest/locked_evaluation.py` | 保留原实验及输出，增加独立 v2 校验与实际锁定段净值。旧 [holdout 审计][holdout]已检查重复事件及跨界退出，但仅报告隔离状态，且允许短至 2 个交易日；新协议最少 5 个交易日并逐笔检查真实结束时间。|
| `app/stock_selection/research_review.py`、`scripts/run_strategy_research_review.py`、`app/display_reads/forward_evidence.py`、`app/api/routes/research.py` | 保留开盘 5 日诊断；新增盘中独立成绩单、按版本和组别查询的只读摘要。读模型由后台增量构建，历史规则和当时输入一并保留。|

**具体时间语义。** 原 [实验校验][slot]要求固定决策精确到计划时刻且事先登记。固定组可采用预登记的“截至计划时点”快照：只有可证明在目标时点前已可见且完整的同批输入才能纳入，实际计算、发布、首次可见分别保存。若只有随后查询的最新值就记缺失；不能证明该时点输入时改用独立的“实际运行时刻”新协议，不挪时间。10:59 是买前准备，11:02 是之后的 0.6 物化，二者均不自动算 11:00 入场。11:00:00 决策、11:01:20 首次可见、11:01:35 收到确认的例子，最早只能使用 11:01:35 之后、期限内的下一笔可成交机会。

### 6.2 研究矩阵和指标

| 比较 | 固定不变 | 要回答的问题 |
|---|---|---|
| 原生 0.4.4／0.5.1／0.6 输出 | 各自版本与实际可见快照 | 哪个环节召回、筛选或显示损失最多？|
| 共同输入的对照与 B_event | 同一证据池、时点、成本 | 独立事件与负面证据能否降低误选？共同池结果不冒充线上原版。|
| C_confirmed 与 R1/R2 | 固定事前机会、退出和仓位 | 等待回踩或突破确认是否降低买后不利波动？同时付出了多少错失和延迟？|
| D_breadth、市场门 | 入场逻辑和持仓期限 | 板块广度与盘中转弱是否解释止损？记录因广度重排产生的换股。|
| E_exits、F_risk、F_market | E 固定初始成交；F 用完整资金路径 | 是退出规则问题还是仓位集中问题？|

- **主指标：** 建议主比较为新方法对同输入冻结 0.5.1 的每日费后组合收益差，另列 0.6 对照、绝对收益与最大回撤。同日期、同初始现金、同成本和空仓约定；无有效 0.5.1 同口径对照则不判优。主持有期 3 个交易日，1/5 日辅助。现有 0.25% 往返成本已含滑点，是模型假设，不是实际费率。现有账本不支持公司行为和真实券商费率，分红送转等未按版本化方法正确处理的窗口必须标记阻断，单列受影响比例，不得删掉不利样本或直接拼接复权与未复权价格。匹配沪深 300、中证 500、中证 1000 及可得时同日可投池等权基准，基准缺失只报未验证超额。
- **回撤归因：** 列入场后 30 个交易分钟、到收盘、次日开盘的收益；剩余交易时间不足单列，不偷用次日。MAE 即入场后最差浮动收益，展示不利幅度绝对值中位数和 P90，另列 MFE、首次止损触发/可卖/实际模拟退出、止损后一至三日反弹与缺失率。分离风险触达与实际可执行损失，不能把止损后反弹单独当放宽止损的理由。
- **分母：** 计划机会、启动、数据失败、空选、召回、评分、被截断、展示、条件满足、获准模拟、未触发、未成交、已成交、已平仓、未到期、退出受阻、无法评价分开。净胜率＝费后盈利的已平仓笔数／有效已平仓笔数，持平计分母；另报盈亏比、期望、换手、最大损失、资金占用与未平仓风险。数据失败不是空仓收益 0，未完成账本不得只拼成功日期生成完整年化。
- **样本与切分：** 时间顺序开发→校准→锁定测试。分组切点按交易日统一；同股同日、同事件和重叠持有期不视为独立。每个边界至少隔离 5 个交易日且由实际退出、标签成熟和延迟回执决定延长；跨界持仓、未结事件或重复证据阻断或按事先规则剔除并报告。按交易日分块重采样，预登记主比较与多重检验族；次要试验控制 FDR。锁定段不选参数，重试新方案须另开样本。

### 6.3 放行标准

- **工程验收：** 固定槽 100% 对账；每个样本带输入、首次可见、期限、结果状态及完整性说明。模拟迟到、未登记、订单不可成交、交易日跳过、同股多次出现、跨界退出、费用翻倍、剔除最大赢家和最大主题。相同封存、版本与随机种子重跑，候选/事件相同，现金差 ≤0.01 元，收益差 ≤1e-6 个百分点。
- **证据成熟度：** 20 个交易日只看工程；30 日仅看初步方向；120 日出中期报告；252 日且经过独立样本外评价才允许人工审议。建议每个公开比较切片至少 30 笔已完成且覆盖 20 个独立交易日，否则只显示数量、缺口与案例。最低门槛不等于统计把握足够。不存在真实 A 级资金或有效样本为零时必须标“效果未验证”。
- **拟议晋级门槛，必须在首个样本前确认为协议：** 锁定段费后组合收益为正；相对主对照每日收益差的按日分块 95% 置信区间下界 >0；组合最大回撤绝对值及 P90 不利幅度不劣于主对照；成本翻倍后相对优势不反转；同口径模拟成交笔数不少于主对照的 70%，防止靠几乎不参与制造高胜率。主对照无成交、关键时段不可评价、数据缺失左右结论或比较样本不足均不晋级。另拟定账户绝对回撤上限需负责人确认，不从历史最佳结果反推。
- 扩展 `tests/test_sentiment_v06_evaluation.py`、`test_research_experiment.py`、`test_research_ledger.py`、`test_research_reliability.py`、`test_forward_evidence_small.py`；新增 `tests/test_forward_cohort.py`、`test_locked_evaluation.py`。回退停新时点任务，未平仓样本继续按已授权的独立流程记录后续结果，禁止重放漏掉的决策。

## 7. Phase 9｜采集可用性、容灾和接口预算

**P9a 先于盘中效果试验。** [行情脚本][skips]部分锁冲突、熔断早退不产生标准 start 回执，且 [任务日志][metadata]大元数据可能被截断。只数成功日志会漏掉最需要诊断的时段。已有授权整批接口不是已经接通的供应商。

### 7.1 改动清单

| 交付 | 文件与具体改动 |
|---|---|
| P9a 计划槽与尝试 | 新增 `app/data_ingestion/providers/receipts.py`、`scripts/audit_provider_slots.py`。用交易日历和当时生效的调度配置生成应执行槽；另记每次尝试、来源、开始/结束、早退原因、重试父 ID、读写阶段、真实批号、覆盖、耗时和终态。去重键包含日期、任务、计划槽、尝试号；漏跑由独立对账器发现，不能靠没启动的脚本自报。|
| P9a 时钟和覆盖 | `scripts/run_realtime_snapshot_update.py`、`run_realtime_moneyflow_update.py`、`run_market_opinion_update.py`，`app/shared/task_log.py`、`scripts/audit_intraday_evidence.py`：小而不可变的核心回执单独持久化；大证据存摘要与受控引用。源、采集、收到、完成发布、决策时刻分别可查。截断或缺少独立新闻版本不得出“验真通过”。|
| P9b 主备容灾 | `app/data_ingestion/providers/registry.py`、`executor.py`、`paging.py`、`publication.py`、`quote_bridge.py`、`moneyflow_bridge.py`。按数据集、市场范围、单位、权限、时钟、配额和延迟选源。legacy/shadow/standard 是处理模式，不等于独立供应商。只在原发布尚未开始、结果确定且剩余预算足够时尝试一次独立完整备用批，不逐股拼接，不在提交结果未知时二次写入。|
| P9b 健康读模型 | 新增 `app/read_models/provider_health.py`，改 `scripts/refresh_operational_read_models.py`、`app/api/routes/system.py`、`app/api/web/js/system.js`。展示分时段发布率、供应商与分市场缺口、延迟 p50/p95、数据年龄、故障与切备、近五日对比。摘要有生成时刻、不伪装成健康或就绪探针。|
| P9b 链路诊断 | `app/api/main.py`、`app/shared/observability.py`、`app/stock_selection/run_tasks.py`、`scripts/benchmark_read_slo.py`。关联 request → run → 快照 → 源回执 → 评分和拒因 → 信号 → 组合事件；外部 X-Request-ID 只做辅助，不作授权、去重或数据库主键。按需用摘要查原因，不把原新闻、令牌或持仓写进指标。|

建议 MySQL 使用 `provider_schedule_slot` 和 `provider_attempt_receipt` 两类数据，复用现有 source_batch_manifest 和任务行。主失败、备成功计两次尝试、一次发布；锁冲突、熔断、迟到、缺记录不能从可用性分母消失。明确区分“从未请求”和“已请求但不可用”。

### 7.2 云侧验收与回退

- 先离线模拟 401/403/429、超时、旧批、未来批、覆盖差一行、重复代码、错误单位、相同时间伪装源时间、主备混合、锁冲突、未启动、数据库提交不确定和 Redis 失联。每种有明确状态、无重复发布，正常旧快照仍可查询但不续期。
- 自然交易日同一版本、路由和配置连续 5 日逐日对账。计划槽状态覆盖 100%；行情有效机会发布率目标 ≥95%，连续竞价有效报价断档 ≤180 秒；同一批全市场及沪深各 ≥98%，北交所单列。开盘配对及三个买前窗口逐一核验，盘后补齐不能修正盘中结论。源龄与资金时钟按严格 180 秒逐条验证，不将全日平均合格当窗口合格。
- 单列资金 A/B/C/D、源时钟可证率、A 级有效交集及严格研究覆盖。默认 THS 有采集时间不等于有源时间；P9a 不合格只做诊断。外部备用源未获授权时记未验证，不因接口已写好宣布双源可用。切换先独立旁路观察，前后分别至少一个完整交易日，改变供应商后效果重新分组。
- 复用[验收脚本和标准][runbook]：获准隔离的 2C4G、20 个独立会话连续 1,800 秒，同时数据同步和一次完整选股。按全程和每分钟分别看全请求及有效请求 p95；每会话每端点有样本。另测并发提交幂等、实际冷读和故障；低频 200 响应、反复轮询同一任务不能替代负载或计算样本。

| 指标 | 门槛 |
|---|---|
| Health / Readiness、System、任务状态 | p95 <50ms / 各 <100ms |
| 提交、结果、Dashboard、Tracking 热读 / 对应冷读 | 各 <200ms / 冷读 <500ms |
| 个股概览 / 详情 / 本地确定性计算 | p95 <250ms / <400ms / <10s |
| HTTP 错误率 / 业务不可用率 | 各 <0.5%，缺样本判未验证 |
| 资源 | CPU p95 <75%，整机内存峰值 <3.2GB，DB 连接 ≤70%，无持续 Swap、OOM、异常重启；启用 Redis 时 ≤192MB |

- 扩展 `tests/test_provider_contracts.py`、`test_collector_recovery.py`、`test_publication_coverage.py`、`test_request_observability.py`、`test_phase4_read_path.py`、`test_benchmark_read_slo.py`、`test_r4_inputs.py`；新增 `tests/test_provider_slots.py`。回退为原供应商与单 Worker，关闭新备用路径和面板。必须保留关键质量拒绝，不能靠放宽覆盖、续命旧行情或延长计时换取达标。

## 8. Phase 10｜AI 解释、风险提醒与 OpenClaw 交付

**目标：** 先解释“为什么”，再验证“有没有增量”。只在重点研究候选或用户明确发起的任务中异步分析；模型失效不影响选股、保存和历史读取。

### 8.1 改动清单

| 文件 | 改动 |
|---|---|
| `app/research/artifact.py`、`validation.py`、`adapters.py`；新增 `app/research/explanation.py` | 现有 [DSA/TradingAgents 适配器][adapters]只接收绑定本地证据的离线子集。保留 v1；新增版本化扩展，输出事件事实、受益关系、证据时点、反方证据、已定价风险、技术与资金局限、失效条件、组合重叠及下一核查项。无证据的判断标假设。|
| `app/research/reviews.py`、`app/jobs/durable_tasks.py`、`app/api/routes/research.py` | 目前 `RESEARCH_ARTIFACT_MODE=off/rules` 不是在线模型。保留 [原复核 API][reviewapi]，另建可选解释任务类型，按主体＋快照＋输入指纹＋模型/提示版本幂等、限时限额，202 后查任务终态；越权不泄露任务存在，Worker 再核输入。模型输出不能成为新的权威新闻证据。|
| 新增 `app/research/alerts.py`、`app/jobs/notification_outbox.py`、`app/api/routes/research_alerts.py` | 先站内后外发，归属与订阅隔离。只对状态变化提醒：证据失效、风险上升、持仓接近约定止损、数据源故障和恢复。事件与待发记录同事务，按主体＋信号版本＋状态变更＋渠道去重；静默时段、限频、过期复核、重试上限，回执不明进入待核，不盲发。|
| 新增 `scripts/report_research_acceptance.py`；改 `app/api/web/js/selection.js`、`tracking.js`、`portfolio.js` | 只读生成 OpenClaw 脱敏摘要，按日期/周期/版本核验。包含分母、时间、拒因、来源和缺口，不含个人明细、原始新闻、凭证或可写生产命令。选股、跟踪、持仓复用同一状态词典，原页面全部保留。|

### 8.2 验收与回退

- 同一输入分别运行规则、规则＋确定性排雷诊断、规则＋AI 解释。正式分数、排序、等级、计划、持仓数量与模拟成交不因 AI 变化；AI 的评价只比较可核对事实覆盖、误报、漏报、反方证据、耗时和成本。因 AI 无交易权限，不把 AI 前后同一条收益曲线说成 AI 创造了收益。
- 证据 ID 必须全部指向权限内、时间合法、对象一致的本地记录；缺新闻、冲突、错误单位、诱导模型执行指令的新闻文本、回执过期和模型超时均有负向测试。无效产物拒绝或降为本地解释，禁止任意 URL、自动工具调用和输出下单指令。

- 重复投递、并发消费、任务恢复和状态反复波动不得产生重复站内提醒。外部发送默认关闭；真实渠道仅在独立授权后测试，无法核实记未验证。通知服务不可用不影响主链，关闭消费者后待发送记录可审计。
- 扩展 `tests/test_research_artifact.py`、`test_research_adapters.py`、`test_research_reviews.py`、`test_review_clock.py`、`test_durable_async_tasks.py`、`test_site_auth.py`；新增 `tests/test_research_alerts.py`、`test_notification_outbox.py`。回退关闭解释、外发及新任务入口，保留原规则复核和历史报告。

## 9. 交付批次、共用质量门与最终决策

### 9.1 建议按以下变更包评审，工程验收不等于实盘放行

| 包 | 最小交付 | 未满足时怎么办 |
|---|---|---|
| A：P5＋P8a＋P9a | 三池投影、状态文案、原始/后续证据隔离、计划槽回执、锁定研究协议和开关 | 仅展示原记录；补可观测性。授权源缺失可做构造测试，不启动正式效果比较 |
| B：P6＋P7 | 两个入场假设、风险门、同入场退出比较、跨时段单一组合 | 不足部分保留原规则并报告缺口。新方法仅影子，不能替换 0.5.1 |
| C：P8b＋P9b | 收益归因、锁定样本、来源健康、故障演练、隔离压力报告 | 未达 SLO 则回退性能变更；样本不足继续观察，不以工程通过代替效果通过 |
| D：P10 | 规则解释、AI 可选对照、站内风险提醒、脱敏报告 | 外部不可用则保留规则解释，禁止默认开通付费服务和推送 |

每个包先在独立分支实现。A/B 的真实长期样本从冻结完整实验方法后的首个合格窗口开始；只有 A 时采到的历史材料可做开发或回放，不宣称为 B 的事前验证。若后续包影响研究身份，隔离部署或另开周期，不重写旧登记。

### 9.2 每阶段必交

1. 变更文件、旧新契约、开关默认值、依赖与指纹、迁移计划、执行与回退路径、测试记录、未验证项。新逻辑默认关闭。单独的负向测试证明关闭后原页面、查询、任务幂等、历史结果、旧版本评分及快照仍兼容。
2. 本地使用独立离线测试配置执行相关单测、全量 unittest、Python compileall、每个改动 JS 的 node --check、Cron 的 bash -n 和 diff --check。涉及页面再测桌面、窄屏、旧缓存、手动刷新失败、过期和无候选；离线测试不连接生产服务。
3. 仅在授权隔离 MySQL 验证空库建表、从 0041 增量、重复执行幂等、历史 checksum 与迁移 --check。先检查计划，确认目标库后才允许测试库 --apply；正式环境另走受控发布。上线前最少验证缓存关闭、不可达、模拟 Redis、进程重启与在途任务恢复。
4. 云端由负责人授权后按固定 SHA 备份、预检、切换、观察。真实生产只观察自然调度和授权只读请求；故障注入、并发写入、20 会话压测只能在隔离环境。历史数据和证据不删除。回滚时同时恢复代码、对应调度和兼容的任务消费，避免旧实现写入新研究周期。

### 9.3 验收报告模板

每项结论只能是“通过 / 未通过 / 阻断 / 未验证”，同时写数据时点、分母、分子、版本、证据定位、日期和限制。不得把未验证记作通过。

| 验收域 | 必填 |
|---|---|
| 输入 | 每槽应到/实到/发布/有效、各市场覆盖、资金 A/B/C/D、新闻独立回执、截断和缺口 |
| 筛选 | 原名次、池内名次、被观察挤出的数量、每步淘汰、同主题溢出、180 只预算损失 |
| 时间 | 11:00、13:30、14:30、手动分开；计划/决策/发布/首次可见/确认/模拟成交/过期 |
| 风险 | 30 分钟、当日及隔夜表现、MAE、止损触达和可执行差异、退出后反弹、尾部损失 |
| 组合 | 扣费净值、最大回撤、现金、集中度、基准差、交易覆盖、样本外区间和压力敏感性 |
| 服务 | 各端点有效与全量延迟、错误、不可用、最差分钟、资源、主备切换、回滚记录 |
| 建议 | 保持原版、补数据、延长观察、拒绝候选方法或提交人工评审；任何结果都不自动晋级 |

**优先决策：** 如果可信资金长期不可得，先比较“采购或接入授权源”与“另行预注册无需该字段的独立研究假设”的成本和证据。第二种必须经过批准、独立方法和独立分母，绝不把 B 级升为 A 级，也不改变既有协议。没有充分证据前保留原版和空结果能力。

### 9.4 首批交给开发的任务卡

| 编号 | 阻塞关系 | 完成定义 |
|---|---|---|
| A01 基线夹具 | 先行 | 冻结四候选排序、同主题溢出、旧快照、缺资金、旧计划五类脱敏样本；产出旧版输出摘要与兼容断言 |
| A02 时间与身份 | A01 | 确认新协议和独立观察周期，写时钟、归属、幂等、缺失状态测试；不会修改已登记周期 |
| A03 双分母对账 | A02 | 从计划槽重建采集和观察两个分母，明确哪些源能用于严格验证，先交一份缺口报告 |
| A04 截断前分池 | A01、A02 | 新旧结果同批并列，原历史输出不变，拒因逐步可查，页面不再矛盾 |
| A05 观测留存 | A02、A03、A04 | 覆盖未保存标的、分组及后续窗口；模拟短期分钟清理后仍能核对，容量不足可见 |
| A06 隔离放行 | A01～A05 | 通过迁移、降级、兼容和样本对账，输出是否具备 P6、P7 所需证据的明确结论 |

## 10. 代码核查索引

链接已固定至审查时提交。方案内同一行省略目录的文件沿用前一个同模块路径，测试文件默认在 `tests/`。新增路径为建议命名，以实施时的迁移与接口冲突检查为准。

- 本项目：[0.5.1 截断顺序][v05select]、[进入 select 前的评分结果][beforecut]、[发布端的输入与结果][published]、[读时状态][visibility]、[交易计划展示][labels]。
- 本项目：[资金等级与严格确认][input]、[跨时段成交与资金约束][ledger]、[实验分组输出][exp]、[规则复核][reviews]、[供应商接入边界][bridge]。
- 外部参照：[AlphaSift 数据源跟踪][a-health]、[AlphaSift 确定性排雷][a-only]、[DSA 分组样本门槛][d-size]。只借鉴行为和验证方法，本阶段未引入任何外部源码。

[ours]: https://github.com/YzySSS/stock-analysis/tree/52e7750b29e818dd7114061ee5a3eb7310221cd7
[alpha]: https://github.com/ZhuLinsen/alphasift/tree/7bab387e35f86202d94f37a679d97997202a98d4
[dsa]: https://github.com/ZhuLinsen/daily_stock_analysis/tree/f697714e94d5c9715a06282d2960ef4da29dd4ae
[a-pipe]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/pipeline.py#L179-L277
[a-filter]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/filter.py#L257-L323
[a-track]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/scripts/track_record.py#L547-L626
[a-stale]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/scripts/track_record.py#L417-L481
[a-pull]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/strategies/shrink_pullback.yaml#L19-L38
[a-break]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/strategies/volume_breakout.yaml#L19-L39
[a-market]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/market_regime.py#L320-L410
[a-risk]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/risk.py#L98-L206
[a-red]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/ranker.py#L366-L391
[a-eval]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/evaluate.py#L36-L225
[a-split]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/pattern_replay.py#L48-L55
[a-walk]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/pattern_replay.py#L314-L381
[a-health]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/source_history.py#L70-L119
[a-only]: https://github.com/ZhuLinsen/alphasift/blob/7bab387e35f86202d94f37a679d97997202a98d4/alphasift/ranker.py#L235-L259
[d-sig]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/src/services/decision_signal_service.py#L658-L728
[d-phase]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/src/phase_decision_guardrail.py#L164-L192
[d-bias]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/src/stock_analyzer.py#L1099-L1140
[d-risk]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/src/services/portfolio_risk_service.py#L50-L113
[d-cal]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/src/services/decision_signal_outcome_service.py#L80-L90
[d-win]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/src/core/backtest_engine.py#L414-L416
[d-down]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/src/core/backtest_engine.py#L641-L665
[d-data]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/data_provider/base.py#L3209-L3260
[d-task]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/docs/openclaw-skill-integration.md#L55-L79
[d-size]: https://github.com/ZhuLinsen/daily_stock_analysis/blob/f697714e94d5c9715a06282d2960ef4da29dd4ae/src/services/decision_signal_outcome_service.py#L1121-L1145
[runbook]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/deploy/OPENCLAW_PHASE1_4_ACCEPTANCE_20261226.md
[identity]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/shared/research_identity.py#L11-L31
[retention]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/data_ingestion/realtime_lifecycle.py#L14-L18
[tracked]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/data_ingestion/realtime_lifecycle.py#L879-L884
[v05price]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/strategies/active/a_share_sentiment_strategy.py#L1278-L1315
[v06gates]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/strategies/active/a_share_sentiment_v06_strategy.py#L827-L874
[minute180]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/stock_selection/selector.py#L1934-L1950
[exitpair]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/backtest/research_experiment.py#L250-L277
[spec]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/stock_selection/specs/sentiment_v06_forward_evaluation_v1.json
[specguard]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/stock_selection/sentiment_v06_evaluation.py#L16-L35
[holdout]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/backtest/research_experiment.py#L335-L375
[slot]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/backtest/research_experiment.py#L65-L85
[skips]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/scripts/run_realtime_snapshot_update.py#L544-L562
[metadata]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/shared/task_log.py#L75-L130
[adapters]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/research/adapters.py#L157-L217
[reviewapi]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/api/routes/research.py
[v05select]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/strategies/active/a_share_sentiment_strategy.py#L1441-L1496
[beforecut]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/stock_selection/selector.py#L2879-L2900
[published]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/stock_selection/sentiment_snapshot_materializer.py#L1638-L1658
[visibility]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/stock_selection/signal_contract.py#L59-L102
[labels]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/api/web/js/selection.js#L832-L841
[input]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/stock_selection/input_quality.py
[ledger]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/backtest/research_ledger.py#L155-L241
[exp]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/backtest/research_experiment.py#L423-L439
[reviews]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/app/research/reviews.py#L38-L126
[bridge]: https://github.com/YzySSS/stock-analysis/blob/52e7750b29e818dd7114061ee5a3eb7310221cd7/deploy/QUOTE_BRIDGE.md
