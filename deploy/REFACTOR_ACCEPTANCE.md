# 2026-12-14 数据与舆情研究链路：部署验收单

基于 main `06091de`。本单给云端操作人员使用，不表示已上线。先核对实际代码 SHA、依赖、主机时区与当前 Cron；保留现有页面、交易策略、历史选股和研究证据。不要在本地开发机连接云端数据库。所有路径从项目根目录执行。

## 1. 发布边界与开关

先按[12 月 15 日候选对照](ACCEPTANCE_FIXES_20261215.md)核对准备发布的完整 SHA、策略标签和研究身份。既有云侧观测不能充当新 SHA 的验收。

| 控制项 | 初始值及影响 | 逐步放量 / 回退 |
|---|---|---|
| `PROVIDER_ROUTING` | `legacy`。实时行情与资金两个采集器可分别用 `PROVIDER_ROUTING_QUOTE`、`PROVIDER_ROUTING_MONEYFLOW` 覆盖 | 先单数据集 `shadow`：同一响应对照，旧转换写入；再 `standard`：拒绝不完整批，不拼接旧行。失败切回该数据集 `legacy`，仍保留时钟保护 |
| `REALTIME_PAGE_RETRY_ENABLED` | false；只控制同源分页内的瞬时故障重试 | 开启后每批最多多请求一个数据页，不延长整批时限；比较传输指标与真实发布率，恶化即关 |
| `USE_SENTIMENT_READ_MODEL` | 保留现网值；示例初装为 false，旧版本可扫描，0.6 强制快照 | 完整物化并核验后设 true。09:35 自动选股必需 true。已绑定 ID 的任务不随配置切换 |
| `SENTIMENT_PAIR_SHARED_INPUTS` | true；双轨对照的同事务、同时间、同参数候选 SQL 一次，两次独立构建及评分 | 对照输出 `candidate_sql_reused`、查询数、峰值 RSS；false 退回两次读取。不跨事务、不缓存已打分候选，不是跨分钟增量计算 |
| `DISPLAY_CACHE_WARMER_ENABLED` | true；首页指数由预热提供，冷读缺失时不在请求内抓取 | 关停前确认缺失提示可接受。缓存不可用时以 MySQL 为准；Redis 非必需 |
| `RESEARCH_ARTIFACT_MODE` | off；API 与持久任务 Worker 必须一致 | 先升级 Worker，再同时启用 rules。关闭前停止新提交并排空；原报告仍可按账号查询，随持久任务留存策略到期 |

- 迁移 0041 给 `stock_realtime_moneyflow_snapshot`、`stock_realtime_moneyflow_intraday` 追加可空的 `batch_id / received_at / provider_observed_at`。旧行不补造接收时刻。THS 只有采集时刻，可作诊断，不等于严格资金确认。旧版采集器与新读取代码不应混跑。
- 实时采集仍使用原供应商。日线、日历、新闻适配器支持注入已有客户端，未替换原定时源。OpenBB 仅支持离线报价对照；DSA 与 TradingAgents 仅接受指定版本的受限脱敏格式，强制校验本地证据与哈希，作为事后补充；不直接安装、调用上游平台或触发付费任务。
- 09:25 配对观察以注册表的连续观察生效日为准。本候选追加 2026-12-16 独立周期；不改写 12-14 / 12-15 或更早的登记，不回填缺失日期。在干净、带 Git 元数据的发布目录核对实现及依赖指纹。身份冲突即停。09:35 自动、手动与固定实验分开。

## 2. 先在隔离环境验证，再切云端

1. 备份并验证可恢复：数据库（含迁移记录和上述两表）、环境文件、旧 SHA、依赖、Cron、systemd、已有归档。先在同版本 MySQL 8 空库和脱敏旧库副本各走一遍。以下命令只针对已确认目标；第一条和最后一条不应用结构变更。
2. 先跑 Linux 测试与迁移计划，核对 0001–0040 历史校验和，评估临时空间和锁。升级前暂停生产采集、API 接收及调度、排空 Worker；不覆盖手工任务。在线 ALTER 要求 INPLACE、LOCK=NONE；若不支持或超时即停，DDL 可能分表部分完成，核实后由迁移器恢复，不能手工删列。

```bash
.venv/bin/python -m unittest discover -s tests
.venv/bin/python -m app.orchestration.migrate
.venv/bin/python -m app.orchestration.migrate --apply --target 0041
.venv/bin/python -m app.orchestration.migrate --check
```

3. 再次运行计划与检查，确认无待办，抽查历史资金行三列仍空、首次新批的真实接收时钟正确。确认主机、应用与数据库均为 Asia/Shanghai 口径，SSE 独立交易日历覆盖参考日到决策日。启动同步、物化及选择/持久任务 Worker，先单 API Worker，保持 Redis 关闭或已验证配置。检查 `/api/health` 和认证后的 `/api/readiness`，两者不能替代。Cron 仅先审核 `bash scripts/setup_kline_cron.sh --print-only` 差异，配对物化避开午休。

## 3. 云侧验收，逐项记录 SHA、批次、时间和结果

- **自然链路**：检查早盘、11:00 前、午休、13:30、14:30、收盘和跨周。按固定股票池统计本批覆盖率（≥98%）及入选关键字段（100%）；抽查请求、源、接收、决策、发布、可见时刻。切换前后至少各看一完整交易日。采集失败、跨批、旧值、缺日历、未来时刻、未通过质量门都不应变成新可用快照。重放 [11 月现场缺口](../docs/NATURAL_CHAIN_REACCEPT_2026-11-17.md)，不放宽 14:55 门槛。
- **盘后**：开市日 18:45 后 `.venv/bin/python -m scripts.refresh_sentiment_v06_postclose --dry-run` 仅读日历及目标日覆盖。经批准后加 `--repair-inputs` **替代** `--dry-run`，会调供应商和写库，按缺口修复当日股票日线、因子、技术指标，再同步资金及筹码、复验交集并物化。独立上游表可能已写入；发布失败不替换可用快照。不要与常规定时重叠，勿用 ETF 替代股票或次日倒填。核验归档告警，未成功封存的快照不可当作完整可复演输入。
- **选股**：使用已认证会话 POST `/api/selection/run`，例如 `{"strategy_id":"a_share_sentiment_v05","refresh_snapshot":true}`。这只让 Worker 重算本地已有数据，不联网补采，提交时间不是决策时间。并发提交 20 个同分钟同配置的活动请求，检查唯一活动任务、取消及失联重领；确认首次发布与绑定同事务、重领复用已绑定 ID。完整结果要核对 run、version、snapshot、实际决策时点、过期与缺失标记。保存只接受原任务成员，不用客户端改价。对照开启/关闭配对复用的固定输入，逐股比排名、证据、计划和数值（≤1e-6）；时钟门造成的差异单列。
- **研究**：开启 rules 后 POST `/api/research/reviews`，如 `{"run_id":"原任务ID","code":"sh.600001","snapshot_id":"原快照ID"}`；202 后用 `GET /api/research/reviews/{review_job_id}` 核对 success 和 artifact。验证错股票、错快照、变更输入、缺证据及重复提交；旧记录缺证据不补造。模型、外部通知、自动下单均不在此路径。
- **离线**：`.venv/bin/python -m scripts.run_sentiment_experiment --input FILE`，格式及合成用例见 [测试](../tests/test_research_experiment.py)。对同一冻结候选比较三版评分、事件、分钟确认、广度、固定入场退出对照与风险分配。未标组按 manual；11:00 / 13:30 / 14:30 预注册时钟单列。可选 `holdout` 的 `start_date` 与 `embargo_sessions` 只审计样本隔离。原生选择器、真实输入、成交机会与权益事件需单独对账。净值、回撤、未成交、空仓与缺样本分开，不凭合成结果晋级。

## 4. 性能与回退

在验收实例用临时环境变量 `STOCK_BENCH_SESSIONS` 注入 20 条不同、预签发的测试会话（一行一条，不存仓库，不输出）。先测 `--phase first`（需独立确认冷缓存），再测稳态：

```bash
.venv/bin/python -m scripts.benchmark_read_slo --port 8000 --sessions 20 --duration-seconds 1800 --phase steady --stock-code sh.600519 --run-id EXISTING_RUN_ID --run-scope historical
```

仅请求本机 GET。另在受控条件并行同步及提交选股，独立统计多次提交、排队与本地执行，勿把一个任务多次轮询当多样本。按端点同时看有效率、错误率、陈旧率、有效与全量 p95。目标：存活 <50ms，就绪/系统/状态 <100ms，提交与结果/首页/跟踪热读 <200ms、冷读 <500ms，概览 <250ms、详情 <400ms，确定性计算 <10s；错误率 <0.5%，CPU p95 <75%、总内存 <3.2GB、无持续 Swap。对照内存缓存与可选 Redis（上限 192MB）；无改善退回内存，连接占用超 70% 或资源不足退单 Worker。

不达标时暂停新增调度和提交、排空在途任务，先回退单项开关，再按需切回备份的兼容代码与同版本 Worker、配置和 Cron。0041 是追加列，不删除旧证据、不手改迁移记录。旧版本若不能通过迁移检查，用上线前已演练的隔离恢复副本和匹配版本切回，先核对切换期间增量，禁止覆盖新数据。逐项重验 health、readiness、最后完整快照和历史任务。
