# Stock-analysis 代码、数据时效与组合收益审查

2026-12-14 · 北京时间 · [YzySSS/stock-analysis，main 的本次审查快照](https://github.com/YzySSS/stock-analysis/tree/fd44878d65f1ef064055bfb68bf9bd4ab6459eba) · 提交 `fd44878d65f1ef064055bfb68bf9bd4ab6459eba`（2026-12-04）

适用情景：A 股，常在 11:00 左右或下午买前手动运行，曾使用 0.5.1，关心买后回撤、触发止损和多笔交易合起来能否赚钱。远端仓库已有更新的研究版本。本报告不假定云端已同步，也没有读取私人持仓或访问生产数据库。

## 1. 决策摘要

**我建议先修正“什么时候能买、卖掉后怎么算”，同时让盘中输入在有效期内到达，再比较策略。** 暂时不建议直接把 0.6.0 转正、上调分数线、扩大止损或增加每日必选数量。当前代码可以产生很快的旧信号，也可以把同一次机会在不同报表里算成不同的盈亏。先解决这些问题，才能辨别亏损来自选股、时机、交易规则还是集中持仓。

| 优先级 | 主要发现 | 对决策的影响 | 建议先验收什么 |
|---|---|---|---|
| P0 | 盘中因子评估可能从信号发布前的开盘价计收益，Tracking 用区间极值重复判定退出 | 可能高估买得到的收益，也可能把已止盈改判成止损 | 信号后才能入场，首次可成交退出只记一次，资金账可重算 |
| P0 | 按仓库计划任务，11:00 最近一轮 0.6 盘中快照可能是 09:32，信号最长有效 5 分钟 | 页面快、当日已发布都不能证明可以买 | 端到端时效可见，过期只读，刷新异步，有效信号返回率单独计量 |
| P0 | 缺失时间可被当作当前时间，资金接收时间可能取首插时间，部分行情批次能拼接 | 旧数据可能放行，新数据也可能被误拒 | 按批次、交易日和来源验收，故障时不升级交易等级 |
| P0 | 0.5.1 同股不同事件可互相补证，观察候选可挤掉交易候选 | “高分”可能基于无关消息，资金转弱也未必拦截 | 同事件证据闭环、候选按等级分桶，保留空仓 |
| P1 | 状态查询读大结果，部分 GET 冷读联网或写库，已建的读模型没有全部接入 | 高并发尾延迟及外部故障放大 | 单接口真实 p95/p99、响应大小、SQL 次数、慢源断网演练 |
| P1 | 股票级胜率、重叠持有期均值和组合资金收益混用风险 | 胜率上升仍可能亏钱 | 同本金、同可成交条件、费用后净值、回撤和基准一起比较 |

证据分为 **源码确认**（可点击固定提交的源码）、**离线复现**（构造输入调用现有函数）、**待云端验证**（执行计划、生产配置、真实收益等）、**建议**（未实施的方案和验收值）。以下所有收益例子都是算例。没有真实成交和逐时点输入，无法给出策略历史真实胜率、生产 p95 或承诺正收益。

阅读顺序：只关心实盘决策看第 3、5、6、7 节；负责后端看第 4、8、9 节；负责实施看第 10、11 节。源码链接均固定在远端提交，不随分支移动。

## 2. 仓库结构与数据流

### 2.1 当前边界

远端树按路径计数，`app/` 下 190 个 Python 文件、`scripts/` 下 69 个，`tests/test*.py` 107 个。13 个 API 路由模块（不含包初始化），前端 12 个 JS 文件。它已经是分层的模块化单体，带独立任务进程、定时采集和读模型。现阶段保留这套部署边界，优先消除接口和计算之间的同步依赖。

| 模块与入口 | 实际职责 | 应保留或收紧的边界 |
|---|---|---|
| [FastAPI 入口](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/main.py#L32)、[路由](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/routes/web.py)、[前端](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/web/js/selection.js#L823) | 登录鉴权、静态页面、API、预热和请求计时 | 保留 Dashboard、Selection、Tracking、Stocks、Portfolio、System、Backtest、交易策略、ETF 研究等页面。浏览器展示服务端信号，不能生成交易事实 |
| [共享数据库](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/shared/db.py#L78)、[缓存](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/shared/cache.py#L168)、[展示缓存](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/display_cache/service.py#L22)、[迁移](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/orchestration/migrate.py) | 连接池、事务、可选 Redis/内存、版本与失效、DDL 管理 | MySQL 保持唯一事实源。可陈旧的展示缓存与必须一致的决策引用分开 |
| [采集调度](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/scripts/setup_kline_cron.sh#L49)、[事件处理](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/data_ingestion/market_opinion_events.py#L170)、[实时资金](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/scripts/run_realtime_moneyflow_update.py#L103) | 日线和基础资料、快照、资金、板块、人气、新闻清洗与事件归并 | 适配器统一单位、时间和数据契约，策略不直接拉外部源 |
| [读模型](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/read_models/materialization.py#L22)、[选股仓储](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/repository.py#L862)、[候选物化](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L1504) | 关联行情、因子、生命周期，构造输入，执行版本策略并发布 | 拆分日级基底、分钟增量和特定版本输出，保留同一决策截面的输入清单 |
| [注册表](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/registry/strategies.yaml#L1)、[能力判断](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/capability.py#L160)、[策略服务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/service.py#L915)、[选择器](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L668) | 决定能否运行、走哪条路径，构建候选、打分、补充交易计划 | 对外区分“已发布、可浏览、可研究、允许模拟交易、已验证”；不同版本使用显式适配器 |
| [任务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/run_tasks.py#L295)、[选股 API](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/routes/selection.py#L242)、[就绪查询](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/jobs/readiness.py#L199) | 持久任务、领取、状态、取消、事件/轮询和就绪 | 保留 MySQL 唯一性、租约及恢复语义。提交成功与结果可用分开计时 |
| [跟踪](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/tracking/repository.py#L50)、[观察](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/forward_observation.py#L862)、[回测](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/backtest/sentiment_replay.py#L124)、[组合](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/portfolio/service.py#L646) | 自选跟踪、前瞻样本、历史诊断、真实持仓管理及建议 | 分别保留用户行为、模型信号、模拟成交、真实成交四类账本，不将保存按钮解释为已买入 |
| [交易规则目录](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/routes/trade_strategies.py#L40)、[ETF 模型](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/etf_rotation/model.py#L510)、[盘中环境](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/market_timing/intraday_alert.py#L14) | 交易方案、行业轮动研究、市场状态提示 | ETF 有独立[研究规格](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/etf_rotation/specs/industry_etf_rotation_v1.json#L5)，不计为第 4 个股票选股版本。环境提示与具体策略内部硬门分别核对 |

### 2.2 两条运行路径必须分开看

`采集 → MySQL → 日级特征/事件 → 截面构建 → 策略 → 已发布候选 → 提交任务 → 固定版本结果 → 保存跟踪 → 观察评估` 是启用读模型时的主路径。点击选股可能只是取一份早已算完的结果。需要在 UI 明示“截至何时”，并允许另发刷新命令。

另一条路径由 `USE_SENTIMENT_READ_MODEL` 等配置与策略能力决定。[策略服务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/service.py#L136)在非读模型路径可进入选择器；0.4.4 的[配置](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/registry/configs/a_share_sentiment.yaml#L56)与[重排逻辑](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/service.py#L633)允许外部搜索、模型参与渐进重排，而[快照内核](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L1638)不等同于这条路径。0.6 要求当日发布输入，09:35 自动任务也要求读模型。**开关变化可能改变结果和能力，不能当作纯缓存开关。** 每个运行记录应暴露执行路径、配置摘要、AI 是否影响排序、输入 ID 与代码版本。

[根说明](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/README.md#L7)仍有旧版本表述，[旧计划](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/docs/CURRENT_VERSION_PLAN.md#L40)与现有自动保存行为也有差异。建议由注册表、能力接口与 cron 模板生成版本矩阵，另存服务器的实际版本、启用项和任务心跳。本文以执行代码为准。

## 3. 还原一次买前手动运行

### 3.1 系统内实际存在四种样本

| 来源 | 何时发生 | 能回答的问题 | 不宜据此推断 |
|---|---|---|---|
| [自动配对观察](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/automatic_observation.py#L659) | 09:25 窗口，同一研究时钟比较 0.4.4 和 0.5.1 | 开盘附近两版排序差异 | 上午 11 点或下午临时买入的结果 |
| [日选及补保存](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/scripts/run_daily_stock_selection.py#L157) | 09:35 运行稳定版，09:42、09:50 尝试仅保存，专用输入验证 | 自动选出且进入 Tracking 的样本 | 实际下单，或其他时段、版本都经过相同校验 |
| [手动提交](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/routes/selection.py#L242) | 随时点选，工作进程读取指定输入或按执行路径计算 | 该用户、时点、版本看到了什么 | 固定时点无偏样本，或按钮时间等于行情时间 |
| [0.6 预注册协议](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/specs/sentiment_v06_forward_evaluation_v1.json#L5) | 设计为 11:00、13:30、14:30，固定采样尚未启用 | 启用后可比较标准时段的研究候选 | 已经积累了足够样本，或定时物化就等于完成采样 |

### 3.2 信号时钟错位

[定时任务模板](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/scripts/setup_kline_cron.sh#L49)显示，盘中行情约每分钟、板块资金 3 分钟、个股资金和人气 5 分钟、新闻 15 分钟。双版本快照通常在各小时 07/22/37/52 分触发，0.6 另在 09:32、11:02、13:32、14:32 触发，盘后有独立刷新。各任务并没有保证同一轮先后完成。

假设启用读模型、按模板成功执行、没有另外手动刷新。下表的间隔按任务计划触发时间计算，含午休，**不是实测行情年龄**。实际还要查看决策、来源、发布、响应时间和各条候选的有效期。

| 点击时间 | 0.4/0.5 最近常规双跑 | 0.6 最近触发 | 距 0.6 触发 | 0.6 下一触发 |
|---|---|---|---:|---|
| 11:00 | 10:52 | 09:32 | 88 分钟 | 11:02 |
| 13:30 | 13:22 | 11:02 | 148 分钟 | 13:32 |
| 14:30 | 14:22 | 13:32 | 58 分钟 | 14:32 |

0.6 [有效期计算](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_v06_strategy.py#L873)受事件失效时间与决策后 5 分钟中较早者约束。**5 分钟是 0.6 的规则，不能反推 0.5.1 的 8 分钟间隔必然违规。** 0.5.1 同样要区分原快照当时条件和点击时是否仍成立。即便 11:02 新快照出来，也不能拿它填补 11:00 的样本，或假设按 11:00 价格成交。

### 3.3 手动选股具体怎么改

1. 保留随时手动运行。请求携带策略、范围、调用目的和幂等键。仅浏览时直接返回最近完整结果和旧数据原因。买前检查时，按当前时间重新验算数据有效性，检查候选剩余有效期是否容纳下单延迟。
2. 过期时返回 `202 + refresh_job_id` 和上次快照的只读链接。同一时间窗、输入、范围和策略合并一次刷新。用已有任务队列推进增量采集、计算与发布，SSE 不可用则轮询。无合格标的、数据不够、计算失败、信号已失效分开显示。
3. 计划时点前先预热静态数据和当日行情。严格采样于 T 冻结 `received_at ≤ T` 的来源清单，允许 T 后计算，记录真正可见时刻。若可见时已失效，记录错过，禁止事后倒填。另设 `manual` 队列按实际时刻重算，不污染定时研究。
4. 页面同时显示“策略版本、研究资格、决策时间、发布/展示时间、行情与资金年龄、失效时间、信号参考价、现价、偏离、未通过原因”。新价只能刷新现价列。到期切换只读，允许保存观察，不能把旧触发条件显示成仍然有效。

### 3.4 三处接口语义风险

- **过时指针。** [任务绑定](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/run_tasks.py#L175)能命中仅版本相符的缓存指针，[快照缓存](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot.py#L623)的寿命可远超盘中信号。[能力判断](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/capability.py#L160)与[清单查询](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot.py#L685)的最新顺序也不完全相同。多进程内存、写缓存失败、晚到补算都可能暴露此差异。提交时按策略、版本、范围、用途查 MySQL 已发布指针及代次，并固化 ID；结果体按不可变 ID 缓存。历史任务继续按原 ID 返回，附上当前有效性，不随新快照漂移。
- **请求范围可能丢失。** [页面](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/web/js/selection.js#L1432)和[任务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/run_tasks.py#L295)传入 `market_board`，但[快照分支](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/service.py#L915)不按该参数重做选取，[物化](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L1542)从全范围计算，最终可能只有 Top 3。现阶段对不支持的范围显式拒绝或禁用。后续保存合格池，按请求先过滤、再应用配额与排序。对 Top 3 事后过滤找不回第 4 名。同样校验阈值、数量和输入池选项。
- **保存端重组信号。** [前端映射](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/web/js/selection.js#L974)会重算选中价，部分情况下将现价设成选中价，[保存](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/web/js/selection.js#L1275)提交重组后的对象。改为 `run_id + snapshot_id + code + 用户备注`，后端核对用户权限、版本和候选成员关系，从原结果恢复参考价、证据和时间。和真实成交价分栏。唯一键保证重复点击幂等，补全失败可重试。

## 4. 数据质量与实时性审计

### 4.1 已有的保护和实际缺口

已有[物化锁和一致性事务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L309)、[暂存与发布](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot.py#L220)、输入覆盖率检查、事件账本及日选校验。这些能保护单次计算不读半写入的候选结果。它们仍然依赖上游来源时间可信、截面完整、同一交易时钟。数据库事务的一致视图无法自动解决不同来源时间不一致。

| 优先 | 代码行为及后果 | 建议改动与回归条件 |
|---|---|---|
| P0 | [行情时间解析](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/scripts/run_realtime_snapshot_update.py#L137)、[行转换](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/scripts/run_realtime_snapshot_update.py#L269)在缺失、异常时可回填当前时间，未来时间差被压到 0。部分空结果仍可走完成路径。下游另有未来时间检查，不能依赖它弥补缺失 | 原始时间、解析状态、请求时间和实际接收时间分别存。缺失、未来、空批记 unknown/quarantine/empty，禁止推进可交易水位。零成交与缺失单独编码 |
| P0 | [行情当前表](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/orchestration/realtime_schema.py#L7)按股票覆盖更新，旧行可能留存；[物化聚合](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L710)取多批次和最大时间，[仓储](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/repository.py#L676)能接受一组批次。写入时“未过期”不会随读取自行改变。覆盖率有拼接风险 | 用不可变批次或明确、同截点的分片清单。每次决策按行重算年龄，校验合格股票集合、唯一性、字段完整、分布及最慢分片。测试前批 100 只、本批仅 60 只，不能发布 100% 的新批 |
| P0 | [资金采集](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/scripts/run_realtime_moneyflow_update.py#L103)使用请求时钟，[表](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/orchestration/realtime_moneyflow_schema.py#L8)按股票 upsert，[读取](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/repository.py#L828)将 `created_at` 映射为接收时刻，重复更新后可能仍是早盘时间。0.6 [按先后关系及 180 秒检查](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_v06_strategy.py#L790)，可能误拒，旧路径相对表中最新时间又可能接纳停更数据 | 新增每批实际 `received_at`，保留首插审计字段。源无真实行情时间就显式降级，不能简单将 `updated_at` 当行情时间。5 分钟采集间隔大于 3 分钟有效窗，先核实源更新能力，再按配额提高关键时段频率或按需采集，缺口期只观察 |
| P0 | [年龄聚合](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L1355)混合上一个收盘与盘中时钟，0 日配置有退回一天的逻辑。周五 15:00 到周一 11:00 是 244800 秒，可能使正确的上一交易日日线拖累新快照。[旧交易时段](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L682)对午休/休市表达也偏粗 | 用交易日历检查日线是否为预期上一完整交易日，行情、资金按交易时段及真实秒龄，新闻按可见时间及衰减，财务按公告可得性。覆盖周一、节后、午休、复牌、收盘到盘后切换 |
| P1 | [最新日线拼接](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/repository.py#L862)按个股取最大日期；[范围](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/dataset_scope.py#L8)会受资金源覆盖影响。部分版本的 98% 不等于所有 A 股均已覆盖。0.6 另有[个股与市场检查](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L1191) | 固定当日可投资股票池，披露各市场分母、应有、已到、过期、剔除原因；分别报告覆盖率、已到中的新鲜率和新鲜/应有。不能用动态缩小分母跨过门槛 |
| P1 | [09:35 校验器](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/data_quality/daily_selection_inputs.py#L75)是专用约束，日选可用同日一定窗口内的输入，不能作为一般的 180 秒盘中保证。[补齐说明](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/docs/SELECTION_DATA_CHAIN_FIX_2026-12-04.md)中的 PIT、估值补充也不等于原评分已使用 | 为每个研究协议定义独立数据契约。补充字段保留补充时间，不回填成当时已知。历史新闻按首次可见时间复原，不能用归档回填时间替代 |

### 4.2 目标数据契约

每一来源记录 `provider / universe_id / batch_id / source_time / received_at / time_quality / payload_hash`，每次选股再存 `input_set_id / decision_at / published_at / first_visible_at / valid_until / code+config hash`。一份输入集可引用不同来源的不同批次，但同一来源不可隐式拼接冲突版本。校验按来源规则执行：

1. 校验时间关系，通常为 `source_time ≤ received_at ≤ decision_at ≤ published_at ≤ first_visible_at`，超时钟容差的异常单列。新闻同时保留首发、修订和首次采到的时间。历史可用性至少受后两者中对应版本的可见时间约束。
2. 构建中间批次，冻结股票池、成员哈希和缺失原因。沿用既有版本阈值，新增协议可设覆盖 ≥98%、入选必要字段完整 100%、逐股行情与资金满足规定时限。0.6 的覆盖与新鲜两个比例分别显示。
3. 单事务更新清单、发布代次与必要证据引用。对比研究要求同一 `input_set_id` 及成对完成标志。单版已发布、另一版失败时可浏览，但不能进入成对统计。版本间晚到结果不得覆盖更新的决策时点。
4. 发布后失效缓存、拉起异步投影，故障保留旧版本浏览，明确过期。按 `接收−源、发布−接收、展示−发布、展示−决策` 分解延迟，附上各来源年龄 p50/p95/max、批次失败率、有效信号可见率和过期返回率。

## 5. 选股与交易策略拆解

### 5.1 哪些策略真的能用

[策略注册表](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/registry/strategies.yaml#L21)没有隐式默认策略。当前股票策略只有舆情系列，三个版本均有可执行入口，均标注 `backtest_status: disabled`。保留通用 Backtest 页面和快照诊断，不代表能重建历史每个时点的完整选股。

| 版本 | 研究身份 | 核心机制 | 在下一轮实验中的角色 |
|---|---|---|---|
| `a_share_sentiment` 0.4.4 | stable / frozen_baseline / unvalidated | 新闻、热度、技术、主题与计划约束 | 冻结对照，稳定是软件状态，无盈利认证 |
| `a_share_sentiment_v05` 0.5.1 | experimental / shadow_only | 双轨、绝对分、市场分级、AI 只作建议 | 用户既有流程对照。0.5.0 混用了不同时间的资金分子分母，旧样本应隔离 |
| `a_share_sentiment_v06` 0.6.0 | experimental / shadow_only，当日已发布快照 | 事件账本、关系、市场宽度和短窗确认 | 优先研究的起点，条件满足仍是观察，固定时点研究未自动启动 |

### 5.2 0.4.4：多因子基线

[配置](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/registry/configs/a_share_sentiment.yaml)和[评分实现](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_strategy.py#L522)包含 15 项，按功能重分组如下：

- 新闻热度 11%、可信度 7%、重要性 10%、放大效应 5%，合计 33%。
- 个股匹配 7%、辨识度 11%、市场主题 6%、人气 6%，合计 30%。
- 资金 6%、趋势 8%、筹码 6%、价格 4%、量能 6%、分时 2%、市场环境 5%，合计 37%。

最终仍有惩罚系数、主题调整、[名义股价偏好](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L668)与[后置筛选](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L2553)，通常门槛 60、最多 3 只。例如低价端可加 3 分，200 元以上可减 8 分。风险在于新闻、热度、人气、主题可能重复反映同一轮上涨，名义价格也可能引入风格偏移。先按市值、流动性、股价和行业分层做去单因子实验，冻结版本本身不改。

### 5.3 0.5.1：为什么可能买在消息兑现以后

[硬门与权重](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/registry/configs/a_share_sentiment_v05.yaml#L9)、[候选准备](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_strategy.py#L1032)、[评分](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_strategy.py#L1233)、[分级及选择](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_strategy.py#L1417)：

| 模块 | 权重 | 主要风险 |
|---|---:|---|
| 催化质量 | 25% | 正面性、原始来源和可信度需属于同一件事 |
| 持续性 | 15% | 直接轨缺独立持续性时回退到时效，新消息可能重复受益 |
| 关系及辨识度 | 15% | 行情热点、知名度不等于实际业务受益 |
| 资金确认 | 15% | 同口径修复后仍存在日级回退；当前流出并不必然否决 |
| 价量 | 20% | 内部趋势 40%、量能 35%、价格 25%，给强势加分不保证买后还有空间 |
| 筹码及容量 | 10% | 成交门槛不能证明当前买得到或次日卖得掉 |

双轨为直接催化与主题龙头，统一竞争。排除特殊处理、停牌、上市时间等不合格候选，配置上市至少 60 个交易日、20 日成交额中位数至少 8000 万元、最新成交额至少 5000 万元。上市交易日代理值和“最新”究竟取日线还是盘中要随输入核验。直接轨要求原始权威源或两个独立可信来源，主题轨有辨识度 62 等要求。低于 60 淘汰，60 至不足 68 观察；风险偏好状态下 68 起最多 3 只，谨慎状态 72 起、只限直接催化、最多 1 只，防御或未知不升交易级。同主题 1、同行业 2 限交易级。[AI 调整正式应用值为零](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_strategy.py#L1385)。68 分并不代表有 68% 的胜率。

**优先修的四处逻辑：**

1. [证据验证](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_strategy.py#L1143)出现跨事件拼接可能。离线测试：弱可信正面事件 A 单独被拒，补入同股另一件中性公告 B 后，尽管同步资金净额为成交额的 −6%，结果为 74.25 分、`tradable`、证据 ID 列表空。只说明策略函数存在这条可达路径，尚不知道生产发生比例。改为按 `股票 + 事件 + 事实版本` 逐个完成正向性、权威性、时效和可追溯 ID 检查。负面重大风险可跨事件否决。
2. [主题扩展](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L1549)存在通用“板块热度候选股”理由。增加关系类型、强度、生效日期和出处，通用行业归属只做召回，不等同于主营受益。转载按原始出处去重。
3. [持续性及默认值](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_strategy.py#L1254)可用时效替代持续性，部分 `or 50` 会把真实零分当缺失。持续性改评估新增事实、连续独立确认与主题广度，缺失单列。价格动量与资金强度分开，盘中资金缺失或明显恶化不能仅靠前日值弥补。
4. [按总分截断](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_strategy.py#L1452)时，高分观察项可能挤掉合格交易项。离线样本中 95、90、85 分三个观察项占满名额，80 分可通过项落选。先划等级、各自应用配额和去重，再分别返回研究与观察名单。没有可用标的时允许为空。

以上机制与“买后常回撤”相容，但还要区分事件公布前已经上涨、信号到实际买入的价差、市场共同下跌以及止损统计偏差。不能仅凭这些案例认定用户亏损的主因。

### 5.4 0.6.0：更贴近盘中，但仍有选择偏差

[版本配置](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/registry/configs/a_share_sentiment_v06.yaml#L27)保留 25/15/15/15/20/10 权重，新增[事件及关系判断](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_v06_strategy.py#L308)、[短窗确认](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_v06_strategy.py#L685)和[研究输出](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/strategies/active/a_share_sentiment_v06_strategy.py#L1029)。关注增量事实与业务关系，排除重大负面，缺失必要证据不应靠中性分填满。

研究条件包含 68 分、覆盖 98%、行情时限 180 秒、45 分钟窗口至少 3 个样本、净流入强度不低于 0、相对 VWAP 不低于 −0.5%、短窗回报不低于 −0.8%、相对高点回撤不超过 2.5%、追涨幅度不高于 7%，另需支撑或修复及市场环境条件。直接轨看事件反应区间 −0.5% 至 7%，主题轨看广度至少 50%。这些是工程假设，没有证明达到最优。`conditions_met` 依然是研究观察项。

| 隐患 | 影响 | 新研究版本的处理 |
|---|---|---|
| [主题扩圈](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L1466)先偏向涨幅前列，随后对缩小集合测强弱 | 容易在已经上涨的子集里高估板块广度 | 用决策前冻结的完整合格成分计算上涨比例、相对行业强度和有效覆盖，之后再从中选股。记录分母 |
| [分钟候选上限](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L1934)先按轨道及代码等截到 180 | 热门日可能系统性遗漏主题轨或特定代码段 | 优先级采用事前可得的关系与流动性，记录截断前后分布；抽样跑全量对照，评估丢失率 |
| [事件窗口](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L1990)、[分钟输入](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_v06_intraday.py#L226)依赖短窗和事件时点 | 早盘、隔夜或多事件时，锚点可能缺失或不是最终采信事件 | 每条事件绑定首次可见前最后有效价，分别处理隔夜、盘中和午休，缺锚点禁止推算；按事件逐项完成确认后再汇总 |
| 5 分钟有效窗叠加资金更新与计算耗时 | 严格门槛可能只剩零星时段可用 | 记录各门的到达率、单独拒绝率、联合拒绝率和剩余有效秒数。先解决供数，再评价策略有无机会 |

### 5.5 选股版本并不自动对应同一退出规则

[选择器计划调用](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py#L2840)和[交易计划分派](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/trade_plan.py#L307)对基线策略 ID 有专门判断。0.4.4 有 V3 风控及后置检查，0.5.1 可能走通用 V2，基于均线、支撑与 ATR 生成计划，未同等执行基线的最小盈亏比检查。`compliant=true` 不能跨版本解释成相同的检查已通过。

以[现有测试结构](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/tests/test_selection_trade_plan.py#L11)构造技术输入：选中价 100，MA5/10/20 为 99/97/94，20 日高低点 102/90，ATR14 为 3。调用真实计划生成函数、替换技术查询后得到：

| 选股版本 | 计划 | 止损幅度 | 首目标 | 首目标收益/风险 | 期限 | 合规字段 |
|---|---|---:|---:|---:|---:|---|
| 0.4.4 | V3 | 5% | 106 | 1.20 | 5 个交易日 | true |
| 0.5.1 | V2 | 4.2% | 103 | 0.7143 | 8 个交易日 | true |

**为什么不追求大牛股也得管盈亏比？** 假设每次盈利正好 +3%，每次亏损正好 −4.2%，每笔往返成本 0.25 个百分点，不考虑跳空与复利。胜率 60% 时，单笔期望 = 0.6 × 3% − 0.4 × 4.2% − 0.25% = **−0.13%**，盈亏平衡胜率约 **61.81%**。若止损无法按指定价成交，要求更高。该算例不是实际胜率，也不是建议把止损机械改小。

[海龟 V4](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/turtle_trade_plan.py#L804)及[风险规格](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/specs/turtle_selection_risk_v1.json#L28)已有按风险预算、行业与组合热度控制的研究思路。影子计划不能等同于账户强制执行。建议将选股、入场、退出、仓位四者独立版本化，先统一交易规则比较选股，再固定名单比较退出，避免两件事一起改变后无法归因。

## 6. 收益统计与回测可信度

### 6.1 优先隔离可能含未来信息的结果

**盘中因子标签。** [日线参考日](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L422)在 15:05 前取此前交易日 D−1，[写因子轨迹](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L1961)用它作为 `trade_date`，同时另存 `decision_as_of`。[评估](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/factor_evaluation_v2.py#L1083)按 `trade_date` 排位，[入场索引](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/factor_evaluation_v2.py#L1127)加一，可能得到 D 日开盘。对 D 日 11:00 或 14:30 的决策，这个开盘价已经过去。后续同日去重不能证明该时间可成交。

例如开盘 100、11 点可见价 105、收盘 103。开盘到收盘 +3%，11 点到收盘约 −1.90%。二者仅是日内价格诊断，都不应被算成当天新买普通 A 股可兑现的收益。建议新协议区分 `feature_date / decision_at / visible_at / earliest_fill_at`，标记所有成交早于可见时点的旧样本，单独报告受影响数量，保留历史原值。

**开盘观察。** [自动观察](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/automatic_observation.py#L827)在 09:25 后计算却采用同日开盘基准。沪深开盘集合竞价 09:25 结束，新买入的普通 A 股在交收前通常不可卖出，回转交易例外另计。09:25 后生成的名单不能默认已经按集合竞价成交，1 日当日收盘标签也只能作为诊断。[上交所交易规则第 2.4.2、3.1.4 条](https://www.sse.com.cn/lawandrules/sselawsrules2025/stocks/exchange/c/c_20260424_10816482.shtml) · [深交所交易规则第 2.3.2、3.1.4 条](https://docs.static.szse.cn/www/lawrules/rule/stock/trade/W020260424690713155663.pdf#page=7)

**0.6 模拟器。** [模拟函数](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_v06_evaluation.py#L281)已有延迟、有效期和费用设计，但需加严分钟可见性。[日期截断及区间处理](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_v06_evaluation.py#L349)存在传入当日完整日线时提前读收盘、首日使用买前极值等风险。离线输入 12 月 8 日 14:31 买入 100，观察截至 12 月 10 日 10:00，若输入已含 10 日收盘 101 和首日全天高低 108/92，返回三日已完成、净 +0.75%、最差/最佳波动 −8%/+8%。这是函数级反例，非生产已发生。应等待收盘及实际可见时间，首尾交易日用持有区间分钟数据；缺失时为 pending/unknown。涨跌停价、停牌、成交量或交易日数据不足不得默认可成交，不能用个股缺行自动顺延持有期而不披露。

### 6.2 Tracking 不能替代收益账本

| 发现 | 当前解释风险 | 应改成 |
|---|---|---|
| [跟踪摘要](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/routes/tracking.py#L107)按有涨跌值的记录统计，基准取零、回撤取个股极值；[仓储](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/tracking/repository.py#L113)有保存、筛选和去重条件 | 浮盈 +2%、已结束 −1% 会给出胜率 50%、均值 +0.5%、超额 +0.5%；已平仓其实 0 胜 1 负，且未提供真实基准 | 分列观察上涨率、已平仓净胜率、浮动市值、持仓净值、同期基准；无基准超额显示不可用 |
| [完成判定](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/error_learning/tracker.py#L264)依据累计最高/最低价，[计划](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/trade_plan.py#L393)对冻结完成有约定 | 入场 100，止损 95，目标 106/110。先遇 99–107 区间得 +6%；后来扩为 94–107 重算得 −5%，或扩为 99–111 得 +10%。函数无法区分先后 | 按事件时间逐笔推进，首个可卖且可成交的退出写不可变记录。若计划分批退出，明确每档份额和剩余仓位。日线同根双触发优先查分钟，缺证据给保守/乐观边界 |
| [前瞻观察](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/forward_observation.py#L862)和[研究复盘](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/research_review.py#L23)有单独基准与费用口径；[通用回测统计](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/backtest/service.py#L1477)存在将不同日的多日收益聚合复合的路径 | 个股缺失、跨期重叠、重复使用本金会扭曲结果 | 统一交易日历、可成交性、费用版本与持仓账。原有统计保留并注明诊断口径，另建组合收益序列 |
| [快照回放](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/backtest/sentiment_replay.py#L170)以已记录候选做后续表现诊断 | 不能知道当时未入选股票换规则能否入选，或用全池重算胜率 | 区分“已选列表复盘”“完整输入重放”“资金账户回测”。对缺数据时期只开放可证明的能力 |

建议复用[计划事件仓储](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/trade_plan_events.py)追加不可变事件。用 `账户或实验 + signal_id + lot_id + event_type + sequence` 保证幂等；撤销用冲正记录。浮盈、平仓、规则触发、成交四种状态单列。因子诊断也按版本映射，核验[六因子规格](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/specs/strategy_factor_evaluation_v2.json)与 0.4.4 十五因子实际可比性。

## 7. 针对整体收益的策略改造与验证设计

### 7.1 主目标与约束

建议把**相同资金、相同机会下，费用后组合净值增长且回撤可控**作为主目标。净胜率是辅助指标，不能用筛掉全部交易、只报有利子集或截断利润来提高胜率。没有哪套选股或风控能保证总体收益为正，能保证的是规则一致、风险预算可核验、证据不足就不升级。

- 账户净值 = 现金 + 持仓按当时可见价格计值 − 负债及未扣费用。费用已扣现金不再重复扣。无外部出入金时，日收益 = 当日净值/上日净值 − 1，区间收益按日复合，最大回撤按净值相对历史峰值计算。有出入金时分段链接收益。
- 净胜率 = 已完整平仓且费用后盈利的交易数 / 已完整平仓交易数。另列盈亏比、利润因子、单笔净期望、最差 5% 平均损失、首次止损率、持有中最大逆向/顺向波动（MAE/MFE）、换手与实际仓位。
- 同时比较 0.4.4、0.5.1、0.6 研究组、现金和预先指定的市场基准。沿用沪深 300、中证 500、中证 1000，事前按覆盖风格选一个主基准，其余诊断。同步报告满仓基准及同等风险暴露参照。绝对亏损即便跑赢指数，也不能称为实现盈利目标。
- 统计所有计划时点、成功输入、召回、评分、通过、已展示、已过期、无合格、未成交、实际模拟成交、平仓和未到期。空仓日仍计入净值；数据失败单列，不把它当作主动避险。

### 7.2 建议的新研究分支

先固定现有版本及其输出，新增独立研究 ID 与协议版本。下面是单项试验顺序，不建议一次改完全部规则后只看一个总收益数。

| 组 | 本轮仅改什么 | 对照与判定 |
|---|---|---|
| A 统一执行 | 同一输入集分别跑三版，外接同一模拟入场、持有 3 日、等风险预算和成本 | 同时保留原生流水和同口径流水，区分召回、排序、门槛及退出差异。先看是否能完整复算 |
| B 事件质量 | 同事件原始来源、关系证据、负面否决、新闻增量、原始出处去重，修复零值 | 对 A 统计误放率、空仓率、事件后 1/3/5 日净表现、首日 MAE；人工盲审随机正负样本 |
| C 入场质量 | 固定 B 名单，比较直接下一可成交价与等待 VWAP 附近企稳、资金停止恶化、相对板块转强后确认 | 只用已结束分钟，确认后下一可成交价入场，超过有效期取消。分别报告错过上涨、减少亏损和未成交，不能用事后最低价 |
| D 去拥挤 | 固定 C，改用全成分广度、剔除重复题材、限制同一事件风险；分层验证快速拉升、距高点回撤和隔夜跳空 | 比较组合最差日、尾部损失、回撤、平均暴露、收益来源集中度，观察是否只靠降低仓位 |
| E 退出 | 固定入场，分别比较统一 3 日、原 V2/V3、波动率止损加时间退出、分批了结 | 每个退出版本独立计费，统计首个可成交止损、未能卖出和跳空穿透。不能让原先未成交的信号事后成交 |
| F 组合 | 固定信号和退出，比较等权与按风险分配、市场降仓、账户回撤降仓 | 看净收益、最大回撤、波动和持仓重叠，检验去掉最大 1/3/5 笔赢家或最大盈利主题后的韧性 |

**用户使用场景的专项归因。** 固定 11:00、13:30、14:30 三个组，买前临时运行单独成组。每笔拆成“事件首次可见 → 信号 → 页面可见 → 模拟可买 → 次日首个可卖 → 实际退出”。如果损失主要发生在展示前，优先优化供数；若买后到次日开盘的逆向波动集中，检验追涨和隔夜风险；若可卖后才回吐，重点对照退出规则。用同股、同一事件、相近时段配对，避免把下午组的市场差异都归给策略。

### 7.3 可成交和资金约束

1. 采用[0.6 预注册执行规格](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/specs/sentiment_v06_forward_evaluation_v1.json#L29)为参照。新协议的最早模拟成交时间为 `max(决策+60秒，实际可见时间+预设执行延迟，确认完成时间)` 后第一笔可成交报价，并且尚未到期。信号太晚、停牌、封单、缺可执行价格均记录未成交。只有快照、没有盘口时披露撮合近似及保守边界。
2. 普通股票按批次执行 T+1。买入日触发止损只记录风险，次日起按可成交价模拟；跳空按实际可得价格，跌停无法卖出则继续计值和占用风险。记录目标退出和延迟退出。1 日观察不能违反可卖约束。上市变化、除权除息、复权与退市按生效时间处理，避免只保留今天仍上市者。
3. 多日持仓共享现金，禁止把每天前三只都当成获得完整本金。同股重复出现默认只跟踪原仓，若加仓需另设协议。数量按可用现金、风险预算、流动性及相应证券最小成交单位下取整，风险不足一个可成交单位就跳过。
4. 风险预算可从[项目已有研究配置](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/specs/turtle_selection_risk_v1.json#L26)起步：每风险单元 0.35% 净值、硬上限 0.5%，组合计划风险 2%、单行业 0.75%，只作为待验证参数。股数上限近似为 `可用风险金额 / (入场价−保护价+每股费用滑点缓冲)`，另限单股市值、单事件合计和成交参与率。计划风险不是最大可能亏损，单日/连续跌停另做压力测试。
5. 研究基准往返成本暂沿用 0.25%（已含滑点），再测 1.5 倍、2 倍、延迟增加、低成交能力、连续不能卖出和缺失最佳交易。真实测算按经纪费率、最低费用、成交日期的税费和规模建模。[快照回放](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/backtest/sentiment_replay.py#L218)与前瞻口径存在差异，跨报告先统一。

### 7.4 何时才可以认为有改进

沿用[预注册的分组、成熟度和样本外设计](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/specs/sentiment_v06_forward_evaluation_v1.json#L82)。按时间切开发、校准、锁定测试，重叠持有期设置隔离，现协议为 5 个交易日；加入 8 日或更长策略时再按最长标签窗口和延迟延长。按交易日及事件聚类，对成对净值差做移动区块自助区间。多阈值、多时段试验登记总次数并控制多重检验，防止挑出偶然赢家，参见 [Bailey 等，回测过拟合概率研究](https://escholarship.org/uc/item/4w1110bb)。

建议在看测试集之前锁定晋级规则：

- 20 个有效交易日验工程可靠性，30 日仅初步方向，120 日做中期归因，252 日再讨论完整验证。天数从合格采样实际启动算起；有效事件与成交太少、区间过宽，继续观察。
- 主比较为同本金下样本外累计净收益为正，并优于事前指定的当前对照；同时要求最大回撤不超过预定预算，尾部损失没有实质恶化。可把成对日净收益差的 95% 区间下界大于 0 设为严格晋级条件之一。报告每组样本和区间，未通过即证据不足，不自动晋级。
- 检验成本翻倍、去最大赢家、市场风格切换后是否仍可接受；披露最差时段与空仓率。所有版本均未通过时保留研究模式和现金选项，不能降低门槛凑数量。

## 8. 接口响应与数据库优化

### 8.1 先消除直接可见的慢路径

[数据库层](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/shared/db.py#L229)已经使用 QueuePool 和读事务回滚，[配置](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/shared/settings.py#L94)已有每进程池 4、零溢出与 3 秒等待等设置。[展示缓存](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/display_cache/service.py#L120)已有预热和陈旧控制。现阶段优先减少读写次数和无效负载，切勿重复建设连接池或把 Redis 当成解决数据过期的手段。

| 优先 | 页面/接口与证据 | 建议实施 | 主要验收信号 |
|---|---|---|---|
| P0 | [Dashboard 指数](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/dashboard/index_market.py#L128)有旧值时可后台刷新，彻底冷读可能同步请求一份行情及三份指数明细 | 独立采集任务写最后成功值，按指数批次预热。冷读返回带状态的空或陈旧值，外源失败不占满 API 线程 | 禁止出网时仍能在预算内返回，GET 外部请求计数为 0 |
| P0 | [组合服务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/portfolio/service.py#L918)有读取时处理过期 AI 状态的路径，另有[ETF 行情回退](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/portfolio/service.py#L1414)受配置影响 | GET 只计算展示状态。失效写入和补行情移至持久任务；按账户、权限、持仓修订号隔离缓存 | 故障时不触发同步联网或业务表写入，无跨账户串读 |
| P1 | [选股任务查询](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/repository.py#L158)可取整行含 `result_json`，[服务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/run_tasks.py#L452)再剔除 | 划分状态摘要与终态结果查询。状态仅取 ID、状态、阶段、时间、版本、错误码及结果修订号。终态按需读 JSON，用 ETag，轮询退避加抖动，SSE 断开后恢复 | 状态 SQL 不含大字段，统计每次读取字节和轮询 QPS，结果完整性不变 |
| P1 | [Tracking 前端](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/web/js/tracking.js#L491)列表与汇总拆开，和[路由](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/routes/tracking.py#L603)及[预热](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/display_cache/service.py#L126)的参数组合有偏差 | 统一规范化缓存键和高频查询形状。公共分组走验证过的投影，个人过滤按权限处理；同修订号返回列表和汇总 | 首屏 SQL 数、重复聚合次数、预热命中率、统计一致性 |
| P1 | [个股详情](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/api/routes/stocks.py#L224)仍有重复人气与多组排名处理，[现有实时排名模型](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/read_models/materialization.py#L590)只覆盖部分榜单及 Top 100 | 首屏 Overview 和低频详情分开；统一批次、并列规则及缺失语义。扩展所需排名或按代码批量取，不能将榜外当成第 101 名 | 单股多标签合计 SQL、榜外准确性、收盘/盘中时间标志 |
| P1 | [就绪检查](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/jobs/readiness.py#L199)含跨队列聚合及[依赖检查](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/jobs/readiness.py#L665)，与系统诊断成本不同 | 存活检查纯进程；就绪只读有时限的必要连接、迁移状态、任务心跳，过期要真实降级；深度历史及全表汇总走独立投影 | 积累大量终态历史后就绪查询成本平稳，真实断库/任务停摆能报警 |

### 8.2 选股计算本身

- [全池查询](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/repository.py#L862)有分组最新日线、状态子查询和多表关联。[双跑](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L1745)在一致性事务内仍有重复加载机会。先构建按交易日和股票池版本冻结的日级基底，预取当前状态、流动性、量价、必要日资金和筹码；盘中只关联变更的行情与事件。不同版本共享只读输入，策略各自复制可变字段。PIT 详情和非门槛估值留到详情或异步补全。
- [交易计划技术上下文](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/trade_plan.py#L62)可对入选股票分别再取约 40 根 K 线，额外连接可能脱离主截面，异常回退也影响判断。改成同一交易截止日批量取数或随输入集携带，并记录缺失理由。全池扫描、评分、计划、写快照分别计时。
- [物化锁](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py#L309)与多任务并发需要一起看。采集、发布、回放、AI 分优先级；重任务按输入合并，无法取得锁时记录冲突与错过时点。拆锁前先验证分区独立性、发布代次和并发写冲突，不能简单去锁。
- [读模型任务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/read_models/materialization.py#L742)已包含跟踪摘要和运行状态生成，不能仅凭表存在判定热路径已经使用。对每个投影登记写入方、读入方、键、时效、覆盖范围和兜底路径。已使用的分钟日级跟踪模型与全局汇总分开核对。先双读对账再切换，长期无读者的定时任务核实后再降频。
- 索引只列候选方向，不直接加 DDL。核对已应用 migration 和实际索引，在脱敏副本上用慢查询摘要、`EXPLAIN ANALYZE`（只限安全 SELECT）评估：发布指针按策略/版本/范围/状态等值后按决策时间与 ID 排序；任务按队列/状态/可领取时间/ID；跟踪按策略/保存状态/日期/代码与最新 ID；来源按批次/股票，分钟按股票/交易时间。状态多值或范围条件会改变可用排序，按实际 SQL 定列序。只保留能显著降低扫描、且写入成本可承受的方案，变更走追加迁移。

## 9. 建议的目标架构与云端验收

### 9.1 保持单仓，分清职责

```text
定时/按需采集 → 来源批次与质量校验 → 日级基底 + 分钟/事件增量
                                           ↓
                                  截止时点输入清单
                                           ↓
                     候选召回 → 版本评分 → 分级 → 组合约束
                                           ↓
                              不可变结果 + 发布指针
                                ↙                 ↘
             API 轻查询 → 展示缓存/页面       研究信号 → 模拟成交 → 资金账
             API 命令 → MySQL 持久任务         用户保存 → 跟踪，实际成交单列
```

首选轻量模块化单体 + 已有独立 worker。若部署仍为 2 核 4 GB，不优先引入 Kafka、多套数据库或拆成大量服务。按下面顺序提取接口，旧调用者通过适配器迁移：

| 现有热点 | 目标边界 | 关键约束 |
|---|---|---|
| [selector.py](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/selector.py) 约 2967 行 | 股票池、事件召回、分钟特征、版本评分、分级、交易计划独立 | 评分核心只接收固定输入，不访问时钟、网络、数据库。旧版本黄金样本对齐 |
| [物化服务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_snapshot_materializer.py) 约 2194 行 | 来源审计、输入装配、计算、发布、证据投影 | 先取得已冻结数据，缩短大事务。证据未完成标为待补，不能标成研究已就绪 |
| [选股仓储](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/repository.py) 约 1020 行 | 将任务摘要、完整结果、行情查询、信号保存拆成用途明确的仓储接口 | 每个请求指定所读清单，禁止循环读最新表；事务由上层管理 |
| [组合服务](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/portfolio/service.py) 约 1891 行 | 持仓查询、风险计算、行情投影、AI 审核与失效命令独立 | [AI 过期写入](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/portfolio/service.py#L1638)移出 GET；组合风险独立于选股排序 |
| 研究与执行 | 信号、订单意图、成交事件、持仓批次、净值投影、对照实验 | 实际与模拟分表或强类型隔离，样本具有稳定 ID、时间戳和协议版本 |

**重放成本。** [项目留存记录](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/docs/SENTIMENT_SNAPSHOT_REPLAY_2026-11-17.md)中一份 5224 行压缩快照约 914 万字节，单次样例约 15.67 秒、峰值约 364408 KiB。按此体积，2 GiB 约容纳 235 份，若每天 5 份约 47 个交易日，尚未计元数据和增长；不能一刀切改成每分钟全市场全量留档。优先日级共享、批次增量、关键时点完整输入、按哈希去重。保留被拒绝原因和完整分母，而非只存 Top 3。[新闻历史说明](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/docs/SENTIMENT_NEWS_HISTORY_2026-11-17.md#L105)也提示归档回填不能恢复所有历史可见事实。无法还原时点的时期仅能做诊断。

### 9.2 基准测试

[仓库既有接口优化记录](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/docs/API_READ_OPTIMIZATION_2026-11-14.md#L16)中，某只股票函数级查询从 98–102 ms 到 41–42 ms，明确不含 HTTP/ASGI。[缓存记录](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/docs/REDIS_DISPLAY_CACHE.md#L47)也有局部历史数据。它们不能替代当前服务的端到端 p95。[现有基准脚本](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/scripts/benchmark_page_responses.py#L96)适合作为串行冒烟起点，还要补认证、并发、分位数、错误响应校验与数据时效分层。

建议验收预算，均非本次测得值：

| 维度 | 建议门槛 | 同时要验证 |
|---|---:|---|
| Health / Readiness、System p95 | <50 / <100 ms | 探活不依赖外网，依赖故障时就绪真实降级 |
| 选股提交 / 任务状态 p95 | <200 / <100 ms | 已持久入队、绑定正确快照，状态不取大 JSON |
| 结果、Dashboard、Tracking 热读 / 冷读 p95 | <200 / <500 ms | 正确内容，不能把登录重定向、错误或陈旧空值计入成功 |
| 个股概览 / 完整详情 p95 | <250 / <400 ms | 首屏和后续加载分开记录 |
| 确定性计算 p95 | <10 秒 | 排队、采集、评分、封存、可见总时间另列，禁止通过漏写证据达标 |
| 时效与正确性 | 过期升交易级、未授权范围、未来数据、重复终态均 0 次 | 系统时效达标率与策略通过率分开，已有合格信号在过期前展示的比例建议 ≥99% |
| 若仍是 2C4G | 错误率 <0.5%，CPU p95 <75%，总内存 <3.2 GB | 无持续 Swap、连接峰值低于预算，Redis 可选且单独限制 192 MB |

**压测矩阵。** 在获授权的云端测试环境，用 20 个独立已登录会话持续 30 分钟，重放页面导航、滚动、任务提交及轮询。同时运行一次允许的全量物化和数据同步。交替比较冷读、热读、Redis 关闭/正常/故障及 1/2 个 API 进程。每组固定数据规模与请求分布，至少重复 3 轮。模拟外源超时、批次延迟、快照发布失败、worker 重启和同一请求重发。验证页面数据内容与基线一致，测浏览器首个可用结果和服务端响应两种时延。

[现有观测](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/shared/observability.py#L28)可复用连接池和事务指标。新增按路由聚合的请求数、p50/95/99、状态码、响应大小、SQL 数/耗时/扫描行、池等待、缓存命中及陈旧返回、队列等待、计算与发布分段。多进程汇总分布，不能平均各进程 p95。日志按 `trace_id → run_id → input_set_id → batch_id` 串联，指标标签不放股票代码、用户标识和请求 ID。连接预算按每进程池上限乘进程数，加 worker、定时任务和运维预留。Redis 没有显著收益或内存紧张就保持关闭；MySQL 仍保证幂等和完整性。

## 10. 交付顺序与回退

下表是建议的独立变更批次。前两批可以并行做接口和统计修复。实际用时取决于服务器留存和可还原的样本，不把开发完成日当成策略验证日。

| 批次 | 改动及交付 | 放行条件 | 回退 |
|---|---|---|---|
| 0 基线 | 核对实际部署 SHA、环境开关、cron 和 worker、各来源时间分布、慢查询、研究版本与快照留存。补运行路径和时间显示 | 能回答任意一次运行“用了什么、看到了什么、何时失效” | 只加观测，不改变选股 |
| 1 P0 正确性 | 绑定清单、时间与范围校验、原始信号保存，独立新版本修复因子标签、模拟截止、首次退出与 Tracking 指标命名 | 第 11 节反例转成回归测试；新旧账一致处逐条核对，不可比样本有隔离标识 | 停止新实验和新账读取，保留研究旧值并标记限制；不能恢复已知错误为可执行信号 |
| 2 P0 时效 | 来源契约、真实接收时间、批次发布、市场日历、按需刷新合并、固定时点留样 | 三时段及节后、断源、午休、重复、竞争发布全部通过。过期只读，失败不换指针 | 还原上次完整快照供浏览，暂停交易级输出 |
| 3 P1 性能 | GET 去外部请求和写库、轮询瘦身、读模型影子比对、共用日基底、分段指标和按计划选索引 | 第 9 节云端矩阵通过，所需页面和历史查询全部保留 | 按接口关闭新投影及可选 Redis，降回单进程，保留安全门 |
| 4 P1 研究 | 新版本实现同事件证明、分级、时机、退出、资金账。按 A–F 固定单变量试验 | 预先登记实验、费用、基准、样本组与排除规则；观察组不影响稳定版 | 仅关闭新增研究组，不覆盖原始证据 |
| 5 持续验证 | 20/30/120/252 日分段报告，人工评审 | 工程、样本外收益、回撤、稳健性同时通过且样本充足 | 保留冻结基线和研究模式，证据不足不自动晋级 |

[研究身份校验](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/shared/research_identity.py#L11)覆盖关键代码树和依赖，任意重构都有可能改变研究身份。必须保留旧提交、依赖锁与输入哈希，新增实验批次，额外记录采集脚本、来源契约、时钟、交易日历和撮合规则版本。不要修改已应用迁移、冻结策略或历史收益以制造连续样本。结构变化通过新增 migration，先兼容读写、双轨比对，再切读路径，保留历史可查。切换前另行备份及验证恢复，在空测试库和旧库副本上分别做迁移检查。

## 11. 本次核验范围与可复现反例

### 11.1 环境与覆盖

本地工作分支 `a081823` 与远端 `main@fd44878` 不同。使用 Git 读取远端提交，在隔离导出的源树上核验，不切换本地分支，不读取本地密钥或连接真实数据源。Python 3.12.14，隔离进程禁止网络连接与 DNS 查询，数据库配置替换为无效占位，Redis 关闭。使用原有环境，没有安装服务。以 LF 导出后，**23 个针对性测试模块合计 276 项通过**。以下是模块名（前缀 `tests.test_`），不是全库测试数量：

```text
a_share_sentiment_technical_scoring  a_share_sentiment_v05  a_share_sentiment_v06
daily_selection_inputs  market_opinion_events_v06  sentiment_snapshot
sentiment_v06_evaluation  tracking_repository  dashboard_indices
display_cache  selection_trade_plan  sentiment_snapshot_materializer
selection_worker_queue  market_opinion_event_repository_v06  tracking_daily_model
moneyflow_freshness  daily_stock_selection  strategy_factor_evaluation_v2
forward_observation  operational_read_models  turtle_trade_plan
trade_plan_events  sentiment_v06_ui
```

可移植性发现：Windows 默认行尾转换的导出中出现过 17 个 0.6 规格摘要相关错误，[规格加载器](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/stock_selection/sentiment_v06_evaluation.py#L27)按原始字节校验。使用 Git 原始 LF 换行导出通过，没有改期望哈希。建议通过 `.gitattributes` 固定研究规格的 LF。另一个回放测试模块 `test_sentiment_replay` 因 [fcntl 文件锁](https://github.com/YzySSS/stock-analysis/blob/fd44878d65f1ef064055bfb68bf9bd4ab6459eba/app/backtest/sentiment_evidence.py#L4)在 Windows 无法导入，不在上述通过数内。请在 Linux CI 补文件锁、并发、归档配额和回放测试，勿绕过锁来宣称通过。

### 11.2 附加探针与拟转入 CI 的断言

以下为独立合成输入，部分使用 mock 替代数据库、缓存或技术上下文。它们不包含真实持仓、收益或生产任务，不计入上述 276 个测试。建议将现象固化为改版前后的测试对照。

| 探针 | 输入及观察 | 修复后断言 |
|---|---|---|
| 行情转换 | 现在 11:00，时间缺失、非法值或 11:02，转换层均可出现 age=0、stale=0 | 缺失、错误或未来数据不升级为新鲜 |
| 混合时钟 | 周一 11:00，前周五 15:00 日线、当日 10:59 行情，聚合得到 244800 秒、stale | 正常前交易日单独通过，盘中另验，节假日亦同 |
| 旧指针 | 模拟缓存同版本 old，库中 new，提交解析得到 old，查询最新清单次数 0 | 新提交固定到正确发布代次，历史任务仍取 old |
| 范围 | 在快照分支传 main，模拟仅有 sh.688001，返回该代码 | 不支持参数明确失败，或确认在请求范围内重排 |
| 候选 | 第 5 节同股跨事件 A+B、观察项挤占 3 个名额 | 不得拼证据，研究和观察各自排序 |
| 交易计划 | 相同价格和 ATR 得到 V2/V3 两种风险规则 | 明确哪些检查已执行，未执行显示未检验 |
| 跟踪 | 从首次目标 +6% 到累计 −5% 或 +10%；一笔浮盈加一笔已平亏损的混合统计 | 已成交终态不可重写，未平仓不计已平胜率 |
| 0.6 前瞻 | 截至 D+2 上午传入当日收盘和买入前高低点，函数仍可给完整结果 | 收盘前不能完成，买前极值不影响入场后 MAE/MFE |

最小退出判定探针，在上述提交的隔离 Python 环境中直接调用，不访问数据库。三组累计区间用于展示顺序信息丢失，并非三笔真实交易：

```python
from app.error_learning.tracker import SelectionResultTracker

tracker = SelectionResultTracker()
plan = dict(entry_price=100, stop_loss=dict(price=95),
            take_profit=[dict(price=106), dict(price=110)])
for high, low in [(107, 99), (107, 94), (111, 99)]:
    result = tracker._evaluate_trade_plan(
        plan, entry_price=100, period_max_high=high,
        period_min_low=low, current_price=None,
    )
    print(result["status"], result["completion_return_pct"])
```

### 11.3 仍需要云端或真实样本回答的问题

- 服务实际启用哪条路径、哪个 SHA、哪些 cron、哪些数据源权限？确认 11:00、13:30、14:30 及临时点击时的批次、实际可见时间和年龄分布。
- API 的尾延迟主要来自哪条 SQL、池等待、缓存键、网络、调度冲突还是浏览器？需要真实请求追踪、执行计划、负载与冷/热缓存对比。未执行生产压测、数据库 migration、Redis 实例或外部源验证。
- 旧记录中有多少跨事件、首次退出重算、过早成交标签、不可买入或事后补证？按版本与时间窗重算影响面，不能把反例当成发生率。
- 若要定位个人频繁止损，最有价值的是脱敏的运行 ID、信号与可见时刻、实际成交时刻与价格、成本、退出理由以及未买候选。先看最近一段的损失归因，再按协议积累样本外证据。没有这些数据，不能声称调整后胜率或收益能提高多少。

**首批建议交付：** 买前时效和数据质量提示、按信号可见时间重建评估、首次退出与组合净值账，以及去掉高频 GET 的同步联网和写入。完成后再基于 0.6 的事件与盘中能力做独立研究组，保留 0.5.1 同时点对照。
