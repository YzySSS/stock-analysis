# 股票分析台分阶段整改计划 · 2026-12-14

依据 [代码、数据时效与组合收益审查](stock_analysis_review_2026-12-14.md)。审查基准为 `fd44878d65f1ef064055bfb68bf9bd4ab6459eba`。本文是实施合同，勾选靠测试结果和部署记录，不能把设计、合成样例、开关开启或任务入队写成验收通过。

## 范围、顺序和交付方式

- 使用独立整改分支。首提交只发布两份文档及精确的 Git 白名单，后续按改动包提交，逐包可审查、回退。保留现有页面、鉴权、CSRF、持仓、ETF、回测与历史证据，禁止自动交易、自动晋级和改写历史样本。
- 工程顺序为 0 → 1A/1B → 2A/2B → 3 → 4A/4B → 5。接口、统计、采集可在分支并行开发；依赖门约束合并和放量。用户已明确暂缓 UI：本轮不改 HTML、JS、CSS 或设计稿；下文涉及页面展示的验收均延期，先将后端数据契约做成向后兼容的增量。前一门未过时只可离线开发后续模块，不开定时研究或生产流量。
- 本地只做代码、隔离样本、测试和说明。云端先备份数据库、配置和调度，记录还原演练；再在脱敏副本验证 migration、数据质量、性能、收益账。部署、外源权限、云端压测及长期观察留给获授权的服务器操作。预算以 2C4G 假设规划，不要求本机部署 Redis、MySQL、systemd。
- 每包验收单填写：提交、环境、版本/规则摘要、输入集与截止时刻、命令、通过/失败/跳过、影响样本数、缺口、回退点、复核人。既有冻结规则改变必须换版本或隔离队列。未通过不得直接调整阈值掩盖问题。
- 以下目标文件均相对仓库根。标注“新增”的模块为建议落点，可在同职责目录内细分。日期为上海交易日。建议负责人是岗位，不是实际指派。

## 0 · 基线与回归保护（平台，预估 1–2 人日）

**修改**：根 `README.md` 按 `app/strategies/registry/strategies.yaml` 修正版本、启用和研究边界，注明 09:25 配对、09:35 保存、手动盘中、固定组的区别。`.gitattributes` 固定研究 JSON 的 LF；保留 `app/shared/research_identity.py` 和已有协议哈希校验，增加 Windows 与 Linux 复验清单。记录服务实际 SHA、读模型与缓存开关、cron、连接池与任务心跳，切勿导出 Token。

**验收**：同一提交两平台原始规格哈希一致，不靠改预期摘要过关。历史 0.5.0 污染样本隔离；0.4.4 固定基线、0.5.1 与 0.6.0 影子不变；普通历史回测禁用。跑审查报告第 11 节样本及新增回归；全量 Linux CI 补 `fcntl`。记录原有失败，不把跳过计通过。回退只还原文档或行尾规则，不重新签名。

## 1A · 信号身份、时点和保存一致性（选股/API，2–4 人日，P0）

| 改动单元 | 具体修改 | 放行断言 |
|---|---|---|
| `app/stock_selection/run_tasks.py`、`sentiment_snapshot.py`、`app/strategies/service.py` | 每次新提交按 MySQL 已发布清单确定版本、范围、截止与 ID；显式 ID 校验；工作进程读取固定快照。禁止把仅同版本的缓存当最新。暂不支持的板块明确拒绝，禁止先拿全市场 Top3 再过滤 | 缓存 old、MySQL new 选择 new；提交后再发 new2，旧任务仍绑定 new；非法范围不能返回其他市场。缓存故障、缺清单和重试各有断言 |
| `app/api/routes/selection.py`（页面联动另期） | 信号原始参考价与现价分列。保存由运行 ID、快照 ID、代码在服务端恢复成员、版本与时点；旧调用保留兼容边界。读取响应计算有效性，过期保留证据只读，前端到期重算，不回写原得分 | 同名股票两次运行不串价；伪造价格、非成员、错误版本或串快照无法写入；用户重复点击只保存一次。仍可跟踪历史观察，不将其标记为成交 |
| `tests/test_selection_worker_queue.py`、`test_selection_repository.py`、`test_selection_async_enrichment.py` 及新增用例 | 测空、超时、取消、保存、重启和历史列表；按 ID 对账 | 队列领取/心跳/租约/取消不变；提交 202，终态与排队分离；旧任务仍可查看 |

回退：停止新提交或只开放已核实范围，恢复旧前端展示，保持过期只读和原始证据。禁止用旧指针冒充新输入。

## 1B · 修正收益标签与跟踪（研究/后端，3–5 人日，P0）

- `app/stock_selection/factor_evaluation_v2.py`：分开参考日、真实决策、发布时间与可交易日。日线诊断只能用已知决策及可见之后的首个可执行开盘；无法证明时隔离。新口径不得覆写已结算旧值；成对统计按方法与样本时期隔离。
- `app/stock_selection/sentiment_v06_evaluation.py`：入场不得早于决策+60秒、实际可见、开始可交易三者，不能超过有效期。观察截止时间需精确到时分秒。当日收盘未可得时 pending；买前或延迟卖出后的高低点不能进入 MAE/MFE，缺分钟证据返回未知。保留 T+1、停牌、封板和延迟成交语义。
- `app/tracking/repository.py`、`app/error_learning/tracker.py`：按时序只读复演最早可卖日之后的首次触发，保留既有终态。缺成交、同根双触须给保守边界和不确定标志。“规则触发”不能当“实际成交”。持久成交事件另见 4B。
- `app/api/routes/tracking.py`：观察上涨率、平仓或规则完成胜率、样本数与未到期分列，无真实基准则不可用；单股最差波动不能称为账户回撤。保留旧字段供旧客户端过渡，新字段明确口径。

**验收**：扩展 `test_strategy_factor_evaluation_v2`、`test_sentiment_v06_evaluation`、`test_tracking_repository` 及新增测试。11:00 信号不能得到当天 09:30 的买价。第三日 10:00 即使提供完整日线也不可提前完成。入场 100，先 99–107 后 94–107 不能把前期 +6% 改成 −5%；顺序反转、停牌、零量、同日双触、重复计算都有明确结果。浮盈 +2% 与完成 −1% 对应观察 50%、完成 0/1，基准缺失不得伪装成 0%。回退为只展示无争议的观察记录，停用相关研究比较，不覆盖历史。

## 2A · 上游时间和发布水位（数据工程，3–5 人日，P0）

| 代码 | 整改内容 | 验收 |
|---|---|---|
| `scripts/run_realtime_snapshot_update.py` | 源时间与采集时间分开；非法、缺失、未来、陈旧、零行明确排除或降级 | 11:00 收到缺失、非法、11:02 均不能成为有效新鲜记录，合法零值保留；空批不报成功，不推进水位 |
| `scripts/run_realtime_moneyflow_update.py`、`app/orchestration/migrate.py` 及新增迁移 | 为资金快照和历史分时分离批次、源观测、实际接收与首插时间。历史未知保留 NULL，记录迁移前置与还原办法 | 二次更新接收时间更新、首插不变，缺上游时钟不能成为 0.6 盘中资金确认。空 MySQL 与旧副本都须检查旧 checksum、重复执行无新增迁移 |
| `app/stock_selection/repository.py`、`sentiment_snapshot_materializer.py`、`dataset_scope.py` | 同一来源选定单批，决策时按行再算年龄，固定分母和时间顺序，日线按上一已完成交易日，交易日历不可用需提示。保留上次完整结果只读 | 旧 100 + 新 60 不能视作新 100；97.99% 拦截、98% 边界按版本；周一、长假、午休、收盘后、缺日历有专测。必要字段缺失不得升级 |

单测覆盖 `test_moneyflow_freshness`、`test_daily_selection_inputs`、`test_sentiment_snapshot_materializer`、`test_selection_repository` 与新增脚本测试。云端先查交易日历连续性、上游字段、速率限制和入库时延。若源每 5 分钟更新而要求 180 秒，则缺口期降级，只在上游确有新数据时加密采集。回退先停新生产者、恢复上一版读取、保留新增列与可用前批，禁止改已应用迁移。

## 2B · 买前刷新与可复现输入（任务平台，3–5 人日，P0）

- `app/stock_selection/run_tasks.py`、`worker.py`、`sentiment_snapshot_materializer.py`、`app/jobs/`：新增显式按需刷新命令，默认历史浏览仍读固定 ID。以策略/范围/时窗和输入版本去重，复用 MySQL 持久任务、心跳、取消和恢复。按需刷新失败不能回落成成功旧信号。先刷新还是仅重算必须标明；不能通过重算重新标新旧行情。
- `scripts/setup_kline_cron.sh`、`app/stock_selection/automatic_observation.py`：另备三时段预热与准点冻结方案。手动请求和 11:00、13:30、14:30 固定组隔离；固定采样未批准前不启用。发布记录决策、生成、首次可见、剩余有效时长与失败原因。
- `app/stock_selection/sentiment_snapshot.py`、`app/backtest/sentiment_evidence.py`：完整输入及拒绝原因按共享批次引用，预算告警，成对版本均完成才计入配对，缺归档覆盖只做已选诊断。

**验收**：同一输入同一时窗重复提交只执行一次；不同版本和不同范围不串任务；取消后不发布，锁冲突、超时、断源、延迟批次、工作进程崩溃后重领都可复验。API 202 附可追踪 ID，轮询/SSE 能看到真实终态。11:02 数据不得回填 11:00。合格信号过期前可见率目标 ≥99%，无合格与数据故障分母拆开。回退关闭新命令/调度，保留只读历史。

## 3 · 响应性能与服务边界（API/平台，4–7 人日，P1）

| 包 | 目标代码 | 修改和验收 |
|---|---|---|
| 3.1 请求减负 | `app/stock_selection/repository.py`、`run_tasks.py`、`app/api/routes/selection.py` | 列表、状态及幂等复用只取摘要列，不读取或解码 result_json，终态按需读取大字段；检查 SQL 投影、响应键、取消及 SSE 回退 |
| 3.2 纯读取 | `app/dashboard/index_market.py`、`app/display_cache/service.py`、`app/portfolio/service.py` | 指数冷读不联网，由预热填充；缺数或陈旧有明确状态。持仓 GET 不写 AI 失效、不补外部行情。断网及禁止数据库写测试，缓存失效不会跨用户泄露 |
| 3.3 读模型 | `app/read_models/materialization.py`、`app/api/routes/stocks.py`、`app/jobs/readiness.py`、`app/api/routes/tracking.py` | 对齐预热键、修订号与过滤条件；榜外不伪造排名。就绪仅查必要依赖和心跳。先双读同批对账，历史和权限一致才切。按真实 EXPLAIN 选择索引，追加迁移 |
| 3.4 计算 | `app/stock_selection/selector.py`、`trade_plan.py`、`sentiment_snapshot_materializer.py` | 日基底按股票池及交易日共享、分钟增量，计划技术输入同截止批量取。固定样本重算排名/证据完全一致、分数差 ≤1e-6；断言无逐只额外连接，缺输入降级 |
| 3.5 测量 | `app/shared/observability.py`、`scripts/benchmark_page_responses.py` | 增加已认证冷/热与并发分位数、错误内容、SQL/池等待、队列和发布时间；不记录凭据。已登录页返回重定向、空体和过期数据不能计有效响应 |

本地回归 `test_dashboard_indices`、`test_display_cache`、`test_selection_sse`、`test_selection_worker_queue`、持仓和跟踪测试。云端 SLO 见第 5 阶段。回退按接口关闭投影，停用可选 Redis，单 worker；保留无外源 GET 和时效保护。

## 4A · 选股改良，先做独立离线研究（策略，4–6 人日）

1. 新增独立研究模块/规格及合成用例，输入来自 `app/strategies/active/a_share_sentiment_v06_strategy.py` 所需的同一时点证据。只读离线执行，不修改 0.4.4、0.5.1、0.6.0 原权重、注册及自动调度。完成覆盖验证后再另行注册 shadow_only。
2. 按股票、规范事件和事实版本验证正向事实、可信独立原始来源、可追溯 ID、关系、修订和过期，负面否决优先。持续性无独立证据不得用新鲜度填补。主题广度以完整当时成分为分母，禁止先取上涨 TopN。分钟召回截断需统计遗漏率。
3. 工程初始条件沿用 0.6 数据门，不把得分解释为概率。对照试验拆为 A 同口径对照、B 事件质量、C 等待企稳再确认、D 行业与题材去集中；观察和通过项独立配额。E 退出与 F 资金分配另测。每次只改一项。
4. 验收 `tests/test_*sentiment*` 和新增研究测试：弱正面 A + 无关中性 B 不可通过，转载不算独立源、关系不匹配/资金流出/过期/证据缺失降级；0 与 NULL 分开；95/90/85 观察不挤掉合格 80，59.99/60/67.99/68/71.99/72 分级按协议测。固定输入重放无网络、顺序确定、无合格可返回 0，不输出交易指令。回退禁用研究入口。

## 4B · 组合资金账和样本外比较（研究/组合，5–8 人日）

- 新增离线组合核算与测试，后续接 `app/stock_selection/trade_plan_events.py`、`app/backtest/`、`app/portfolio/`。先用明确的模拟成交和同本金产生每日现金、持仓、市值、费用、净值、回撤与交易明细。研究、观察、实际持仓隔离。持久版用新增迁移和 worker 追加事件，业务幂等键、重试、冲正，历史不重写。
- 统一最早入场、T+1、停牌/涨跌停、延期、拆分退出、交易日历、公司行为及手续费版本。重叠持仓共享现金，按可用资金和最小交易单位取整。对照等权与项目 `turtle_selection_risk_v1.json` 风险预算，限制单股、同主题和相关仓位。费用基准往返 0.25%，和真实费率分开，不能重复扣滑点。
- 验收：买当日不可卖、重复事件不重复扣款、余额不负、缺价未知、平仓终态不可改。无出入金时末日净值=初始资金+已实现+未实现损益−费用（损益用毛值），逐日误差 ≤0.01 元。已完成胜率/浮盈/组合净值不混。1.5×/2×成本、延迟和移除最大 1/3/5 笔赢家后单列结果。真实组合对账前只提供研究结果。回退关闭账户投影并保留事件。

## 5 · 云端验收及长期放量（运维/研究，部署另行授权）

1. 阅读 `deploy/README.md` 与 `docs/cloud_deployment_task_plan.md`。记录原 SHA、数据库/配置、服务和调度，先做备份恢复验证。用脱敏库分别执行下列命令，检查空库、旧副本和二次执行；只有获批窗口可写目标库。开一个 API 进程且关闭 Redis，核对 worker 与预热。
2. 对真实权限、时钟、跨午休和完整交易日验证。20 个已登录会话并发 30 分钟，同时一次完整选股和数据同步，冷热、Redis 关/开/故障、1/2 个进程分别至少 3 轮。记录 p50/95/99、错误率、时效、CPU、内存、连接及队列积压。
3. 目标 p95：Health <50ms，Readiness/System、任务状态 <100ms，选股提交与热点结果/首页/跟踪 <200ms，冷读 <500ms，概览 <250ms，详情 <400ms，确定性计算 <10s。错误率 <0.5%，CPU p95 <75%，内存 <3.2GB，无持续 swap、连接低于 70%，可选 Redis ≤192MB 且有实测收益才保留。过期升格、未来成交和重复终态各 0 次。超标则回退对应包并复验。
4. 工程稳定 20 个有效交易日、初评 30 日、中期 120 日、完整 252 日；按交易日/事件分组，手动与三个固定时窗分开，主 3 日辅 1/5 日，时间切分并隔离至少 5 日和最长标签窗口。提前冻结基准与风险预算，报告绝对净收益、相对对照、回撤、尾部、区块置信区间和多重试验校正。样本外净收益为正且优于对照、回撤在预算内、压力测试及区间合格才交人工评审。不能保证盈利，不自动晋级。
5. 回滚按依赖逆序：停止研究任务 → 关闭新增命令与投影 → 恢复先前服务及调度 → 指向最后合格批次供浏览 → 检查健康、历史查询与任务。带新迁移时先在副本验证旧程序兼容性，必要时前向修补；不可盲目降库或删证据。

## 实施验收命令

本地用仓库虚拟环境，先单模块后全量。Windows 对 Linux 专用锁须另跑 Linux CI。登记新测试模块与失败原因。

```powershell
.\.venv\Scripts\python.exe -m compileall -q app scripts tests
.\.venv\Scripts\python.exe -m unittest tests.test_selection_worker_queue tests.test_selection_repository tests.test_sentiment_v06_evaluation
.\.venv\Scripts\python.exe -m unittest discover -s tests
git diff --check
```

云端或已确认的隔离 MySQL 副本（第二行写库），本地不运行：

```bash
.venv/bin/python -m app.orchestration.migrate
.venv/bin/python -m app.orchestration.migrate --apply
.venv/bin/python -m app.orchestration.migrate --check
```

上述均为计划。未获得云端数据的项目标“待验证”，没有实测值就不填写已达标。UI 设计及页面联动不在本轮交付范围内。
