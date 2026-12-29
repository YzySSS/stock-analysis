# OpenClaw｜第一批（Phase 5＋8a＋9a）隔离部署与交易日验收

本单对应 [Phase 5～10 完整评审计划](PHASE_5_10_REMEDIATION_PLAN_20261229.md) 的 A01～A06。计划保留原评审时点，**本单是第一批的实现差异与执行口径**。先读完再操作，不能把本文整段当脚本运行。所有时刻均为 Asia/Shanghai。以仓库中的实际完整 SHA 和交易日历为准，文件名不是观察日。

## 0. 范围与停止条件

- 目标仓库 `YzySSS/stock-analysis`；只允许在负责人已批准的隔离环境部署验证，隔离 API/端口、队列、缓存、账号、数据库、归档目录、日志和 Cron。不能证明隔离、备份或供应商配额时停在只读预检，出阻塞报告。**不替换生产，不合并 main，不改源分支，不接新付费源，不下单，不发通知，不清历史。**
- [Phase 1～4](OPENCLAW_PHASE1_4_ACCEPTANCE_20261226.md) 最新首日及连续日证据仍待核实；单独按其锁定版本处理。缺证不得作为生产放行依据，不阻止独立 QA 验证。新代码会改变研究指纹，即使所有开关关闭。既有 09:25 周期、09:35 自动任务、v1 协议和策略配置均未改；不要把新代码登记到旧周期，不在 QA 复制旧自动任务。严禁覆盖登记、改系统时间、补造历史输入。
- 先备份并验证恢复路径：原版本及本地差异、脱敏配置清单、密钥托管引用、MySQL 一致性备份、队列状态、Cron、服务单元、归档和原始数据保留策略。备份不进 Git。记录磁盘与 inode 余量、主机/应用/Cron/MySQL 时区、NTP；数据库 UTC+8 与主机相差超过 3 秒、NOW(6) 不是上海时间、日历不齐均先停。
- 预先固定 D：首个**未来**可完整观察的开市日。以 `etf_rotation_trade_calendar` 的 SSE / tushare.trade_cal、连续自然日及 is_open 核对，覆盖 D 前至少 45 日、最近可用交易日和后续滚动窗口；不得按星期推断。每日复核独立日历新鲜度。错过起始日就开新周期。

## 1. 锁定提交与隔离预检

在可信、完整历史且含原策略标签的独立检出下执行。`D` 由值班人显式设置为 YYYY-MM-DD；`H` 是远端本次文档提交，不是 main 的 tip。校验每条命令的退出码，不要忽略不匹配。

~~~bash
BR=codex/research-batch-a-20261229
P=52e7750b29e818dd7114061ee5a3eb7310221cd7
C=6af7485a4b931e59d51f4af5c37c2a9ca87e3260
git status --short --branch
git ls-remote --heads origin refs/heads/main "refs/heads/$BR"
git fetch --no-tags origin "refs/heads/$BR"
H=$(git rev-parse FETCH_HEAD)
git rev-list --parents -n 2 "$H"
git diff --name-status "$C" "$H"
git diff --check "$P" "$H"
~~~

要求远端等于 H；H → C → P 均为单父链，H 相对 C 只改根 README、deploy/README 和本单、完整计划这四份文档。匹配后才在**独立的干净发布目录**检出 H；不重置、不强推、不移动标签。通过原有安全机制分别注入 QA 环境，先核实 DB_HOST / DB_NAME / 账户权限及归档目录的环境归属，不能打印连接串、读取生产 .env 或在命令行带密码。所有 Python 命令从仓库根执行。

~~~bash
git switch --detach "$H"
git status --short --branch
.venv/bin/python -m scripts.check_release_candidate --expected-sha "$H" --observation-date "$D"
sha256sum app/stock_selection/specs/sentiment_shadow_forward_v2.json
bash -n scripts/setup_kline_cron.sh
~~~

应为 `local_verified`，源码指纹 `d9176f2b299631dd77f7c33b1a5620dd7f66ee9e813fa9c4dfa26558ddc67d2f`，协议原始字节 SHA256 `ab6ac2d9f600f2698e6a6d03ed95a57f78979b16ad89398dbab6edcc4e7984bf`。另记实际运行依赖摘要，不能用开发环境摘要代替。缺标签、脏文件、身份漂移即停。

Linux 离线测试用另一份无生产配置的检出，独立开发依赖、虚拟环境、禁外网、DB_HOST=127.0.0.1、DB_PORT=1、虚拟 DB_USER/DB_PASSWORD/DB_NAME、Redis 和研究开关关闭。运行：

~~~bash
.venv/bin/python -m unittest tests.test_realtime_paging -v
.venv/bin/python -m unittest tests.test_candidate_pools tests.test_signal_events tests.test_selection_data_labels tests.test_forward_cohort tests.test_provider_slots tests.test_observation_tape tests.test_schema_migrations -v
.venv/bin/python -m unittest discover -s tests -q
.venv/bin/python -m compileall -q app scripts tests
node --check app/api/web/js/selection.js
~~~

本地 Windows 对应 C：1,247 项中 1,246 通过、1 项依赖 POSIX 的定时器测试跳过；Linux 必须核实 `test_alarm_escapes_sdk_exception_handler_covers_backoff_and_restores` 实跑。Python 编译、JS/Cron 语法和差异检查已通过；Playwright 1440/375 像素模拟接口通过，未验证真实 MySQL、交易日、数据源或生产 SLO。Linux 报告结果与跳过原因，不预填通过。

## 2. 数据库：三条互不混用的验证路径

以下每次切库后重新核对账号的最小权限、实际数据库名、实例和恢复点。停止 QA 写入者，测试迁移前后对比原 0001～0041 每个成功版本的 checksum 与历史快照/任务数量、关键脱敏摘要。执行计划或校验出错时不要继续 apply；不要直接改 schema_migration。

1. **空库 A**：预建名为 `stock_migration_smoke_batch_a` 的空测试库。环境 DB_NAME 也必须完全匹配，先看只读计划，再用下列 smoke 工具（会写入且自动重复执行），预期总计 42，第二次无新增：

~~~bash
.venv/bin/python -m app.orchestration.migrate --pretty
.venv/bin/python -m app.orchestration.migration_smoke --database stock_migration_smoke_batch_a
.venv/bin/python -m app.orchestration.migrate --check
~~~

2. **升级库 B**：另一份已在 0041 的脱敏测试库副本。若只有另一空 QA 库，则先看 `-m app.orchestration.migrate --target 0041` 计划，确认后在该空库才可 `--target 0041 --apply` 并装入脱敏夹具。不能在 A 上做降级。运行：

~~~bash
.venv/bin/python -m app.orchestration.migrate --target 0041 --check
.venv/bin/python -m app.orchestration.migrate --target 0042 --pretty
.venv/bin/python -m app.orchestration.migrate --target 0042 --check
~~~

只有 0042 为 pending、无 mismatch；此时最后一步预计返回 1。确认无同名异构表和 DDL 锁持有者，获准后：

~~~bash
.venv/bin/python -m app.orchestration.migrate --apply --target 0042
.venv/bin/python -m app.orchestration.migrate --apply --target 0042
.venv/bin/python -m app.orchestration.migrate --check
~~~

第二次 applied_now 为空，42/42。检查 InnoDB、精度、主键和唯一键、`ix_signal_group` 等实际索引。MySQL DDL 可部分提交，中断后逐表核对定义，不能仅凭 IF NOT EXISTS 判通过。新增 12 表，无删改旧表：

- P5：research_projection_manifest、research_candidate_projection、research_signal_head、research_signal_event。
- 留存：research_tape_target、research_tape_day、research_tape_slice。
- P8a：research_forward_cohort、research_snapshot_visibility、research_forward_observation。
- P9a：provider_schedule_slot、provider_attempt_receipt。

3. **实际 QA 运行库**：若不是 B，单独确认备份、版本和授权，按 B 的只读计划、增量、幂等、复核流程执行。真实生产库不在本单授权内。随后只读核对开盘周期：

~~~bash
.venv/bin/python -m scripts.check_release_candidate --expected-sha "$H" --observation-date "$D" --check-campaign
~~~

`matched` 也不能代替 P1～4 验收；`registration_required`（3）或 `campaign_identity_conflict`（2）必须报告并阻止开盘链路和生产切换，禁止用旧 ID 执行登记。仅当已明确是开盘独立周期缺失/冲突、隔离环境未启用该链路且其余检查正常，才可继续本单盘中 QA；其他 blocked 一律停止。

## 3. 开关、预登记与调度

### 3.1 关闭状态先验收

从 [配置模板](env/stock-analysis.env.example) 核对以下初值；Redis 可关闭，不引入新服务。保持各 QA 进程环境和工作目录一致，先恢复所需历史基础数据及读模型，再启动隔离 API（单进程）、Selection Worker 和 Durable Task Worker；其他已有页面所需服务按 QA 清单恢复。不要操作生产服务名。

~~~dotenv
RESEARCH_PROJECTION_ENABLED=false
RESEARCH_TAPE_ENABLED=false
RESEARCH_PROVIDER_RECEIPTS_ENABLED=false
RESEARCH_FORWARD_ENABLED=false
RESEARCH_FORWARD_EPOCH=
SENTIMENT_PAIR_SHARED_INPUTS=true
~~~

核对 health 存活、readiness 依赖/心跳、system/status 数据信息、Dashboard、Selection、Tracking、Stocks、System、Portfolio、Backtest、研究及其余原有页面。历史结果和保存记录可读；旧策略不能新建；原选择、只读预览、单条保存与取消仍按原合同。关闭时不应新增研究回执、封存或观察任务，不显示新分池；历史计划永远不是现在的操作指令。仅在隔离故障夹具测试 Redis 关闭、不可达、模拟 Redis 和任务恢复。

### 3.2 上海 D 前一个自然日或更早登记 P8a

先用独立验证实例逐项启用回执、投影、封存，验证无未授权请求。正式登记前固定前三个开关为 true，`RESEARCH_FORWARD_ENABLED=false`，`RESEARCH_FORWARD_EPOCH` 设为唯一新 ID，如 `intraday_A_YYYYMMDD_r1`（替换日期，最多 64 个 ASCII 字符）。保持共享输入、路由、供应商、配置、依赖、代码一致。以下第一条仅模拟，第二条才写；首次为 would_register → registered；原参数重复运行返回 already_registered。

~~~bash
.venv/bin/python -m scripts.run_intraday_research_observation --register "$D"
.venv/bin/python -m scripts.run_intraday_research_observation --register "$D" --apply
.venv/bin/python -m scripts.run_intraday_research_observation --register "$D"
~~~

记录协议、源码、依赖、配置、路由及综合 digest。启用第四个开关，全部对应的 QA API、worker、物化、采集、定时任务在同一环境生效，确认相同身份。不改 v1，错过登记窗口、变更指纹须重新选择未来日期、全新 ID。不可用固定组结果代替手动组或用户曝光。

### 3.3 调度模板与时间表

`bash scripts/setup_kline_cron.sh --print-only` 只在 QA 运行账户的独立目录执行；它仍会创建日志目录、读取该账户现有 Cron，输出仅可留在受控环境。**无参数是安装，禁止整表覆盖**。按 `git diff "$P" "$C" -- scripts/setup_kline_cron.sh` 逐行核对项目路径、GNU date、日志、时区、权限、每日任务与限流，人工只合入授权增量，不能叠加两套采集。未授权外采时只做夹具测试并标“自然日未验证”。

| 上海时间 | 任务及验收 |
|---|---|
| 工作日 08:40 | `.venv/bin/python -m scripts.audit_provider_slots --register` 写**当日**独立计划，必须在 09:00 前完成。周末跳过，工作日休市计划有效数为 0；日历缺失或漂移时阻断。错过不补。 |
| 09:00～15:59 | 既有三个采集入口前加入字面量 `RESEARCH_PROVIDER_SLOT=$(date --iso-8601=minutes)`（模板含转义）。核对 +08:00、秒为零；只供自然 Cron 使用，不能在全局环境定死或人工伪造。行情每分钟、资金每 5 分钟并加 10:58/13:28/14:28、新闻每 15 分钟；不得抢占生产额度。 |
| 10:59 / 13:29 / 14:29 | 保留 `--wait-ready prebuy --dual-run` 生成同读视图的 0.4.4 与 0.5.1 准备快照，核对 paired_input_hash。原有 0.6.0 独立物化 09:32、11:02、13:32、14:32 不前移。 |
| 11:00 / 13:30 / 14:30 | `.venv/bin/python -m scripts.run_intraday_research_observation --slot 11:00 --apply`，另两槽替换为各自时间。仅当日 60 秒计算窗内记录；输入须在槽时已可见。延迟记录缺口，禁止手动补跑抢占槽。 |
| 15:08 | `.venv/bin/python -m scripts.run_observation_tape --enqueue`，核对 Durable Worker 领取、租约、终态、日清单；15:05 最后资金槽完成与否另核。禁止把 queued 当作已封存。 |
| 16:15 | `.venv/bin/python -m scripts.audit_provider_slots` 独立只读对账。另按第 5 节执行当日全套核对；在原始数据清理前再次确认。 |

部分槽是名义触发而非有效机会。槽时间由 Cron 进程启动分钟生成，跨分钟延迟可能归入后一个槽，必须用主机调度日志独立复核漏跑与碰撞，不按成功条数重建分母。15:02 双轨物化不能生成未登记的 tape 组件。09:25 在本单只是来源时钟核查点，不能当作已启动开盘实验。

## 4. 首日 QA 操作与故障验收

1. 校验登录和访问控制。固定槽让 Cron 自然跑完。另在上午 11 点附近和下午各安排一次**经批准的独立 QA** 全市场手动运行；使用现有登录会话或页面“买前重算”，不要上传会话。等价请求 `POST /api/selection/run`，正文如下。此操作写任务与快照；无写权限只观察自然任务。

~~~json
{"strategy_id":"a_share_sentiment_v05","limit":3,"async_run":true,"refresh_snapshot":true,"save":false}
~~~

2. 202 记录 run_id，轮询 `GET /api/selection/runs/{run_id}?include_result=false` 到终态后取 `GET /api/selection/runs/{run_id}`，断网先查原 ID。`refresh_snapshot=false,published_only=true` 是已发布快照预览，可能仍写选股任务，但不应新增手动研究决策；刷新 GET 不应写入、重算、触发 AI/回源。取消、失败、旧快照、非所属任务不计为成功手动决策。核对 request → run → snapshot → projection → observation → tape，报告只留摘要。
3. **候选与原始结果**：0.5.1 原 results 保持截断顺序、分数和原评级；研究侧 `p5-v1` 在截断前独立分池。用固定夹具演示 84/81/79 受限、74 通过：前三原观察不变；第 4 名仅证据齐全时才可在条件池，缺资金/批次回执则“原门槛通过，当前未确认”。检查空池、未记录、损坏、不可读各自标识。原分容差 ≤1e-6；同股互斥，条件/待确认/热点分别 ≤3/5/10，保留更严市场和集中度上限，硬否决不补位。raw_id 只代表同条新闻，不能替代独立可信来源或完整事件聚类。
4. **状态和分母**：`result.filter_summary` 对照全市场在册、范围外、同口径输入、拒因、资金等级和条件池原榜外人数。每层输入=通过+首拒+未知，质量和展示是并列统计，不相加。`signal_state` 是当前状态，`observation_only=true`。同批旧快照、过期、失效、结束、缺证与正常空结果分别检查；桌面及窄屏暂停网络，超时先降级，迟到旧 GET 不得恢复。新分池无保存操作，伪造保存拒绝；原可保存行在 QA 复核价格、来源、时点及幂等。
5. **只在独立测试副本注入故障**：模拟同组乱序/空集/重复提交、手动与固定组隔离、锁等待跨发布截止、事务回滚、提交后崩溃、任务重领及取消。检查 snapshot ready 与分池/登记同事务、无半发布，后到旧决策不能恢复信号；提交后缺见证必须留缺口。模拟未启动、锁冲突、熔断、429/超时、低覆盖、未来数据、新闻截断、同批拒绝重读、提交不确定。不得二次发布、拼接批次、以成功替代缺失。测试限额、坏切片、重复封存、清理后核对只对可丢弃夹具操作，不在自然样本或生产上造故障。

## 5. 每日缺口报告：两个分母和后续封存分别签收

将 DAY 设置为核对日期，将 V06_TASK 设置为当日完整 0.6.0 盘中物化的 `sentiment_candidate_snapshot_materialize` 任务号（不是 selection run_id、不是快照号）。下列命令只读，分别记录退出码与经过脱敏的字段；某项阻断不应跳过其他安全只读核查。原始 details 留受控环境。无任务或缺归档时注明“阻断”，不可选另一时段冒充。

~~~bash
.venv/bin/python -m scripts.audit_provider_slots --date "$DAY"
.venv/bin/python -m scripts.audit_provider_slots --date "$DAY" --details
.venv/bin/python -m scripts.run_intraday_research_observation --audit "$DAY"
.venv/bin/python -m scripts.run_observation_tape --trade-date "$DAY"
.venv/bin/python -m scripts.audit_intraday_evidence --task-run-id "$V06_TASK" --require-provider-receipts
~~~

### P9a：应采集的机会

- 当前模板普通工作日总触发 535=行情 420＋资金 87＋新闻 28；开市日有效 342=260＋54＋28。先核实 calendar_open、registered、planned、unexpected、schedule_hash 和 routing_hashes。所有计划槽状态有归属，缺启动也列在内；临时任务不污染计划分母。缺登记/日历/路由冲突或额外任务先解释，`blocked` 不是零。
- 逐日、分源列 eligible/due、started_slots、requested_slots、provider_reads、published_slots、verified_at_publication、verified_ratio、truncated、states、outcomes。最终用已到期有效槽作分母，主备尝试分记，发布按槽计一次，未请求、请求失败、缺开始、提交未知不能消失。`measured` 表示完成统计；不是通过。
- 开盘与三个买前窗口分别核 `windows`，记录最老源龄、收到/发布/完成时间、市场分项覆盖和摘要。阈值：同配置连续 5 个自然开市日逐日行情 verified_ratio ≥95%，连续竞价两段 quote_gap_seconds 各 ≤180s，同批全市场及沪、深各 ≥98%，北交所单报；180s 限制按实际决策重算，不能拿发布时合格代替。新闻要求独立版本、原任务与归档可验证；0.6 取证工具的 news_provider_journal=matched 只证明对应证据匹配，不代表所有 0.5.1 新闻已验证。
- 明列资金 A/B/C/D 占比和严格可核交集，注明是全市场、实际打分集或展示集。默认 THS 采集时间不能当成源时间。无 A 级、无独立新闻、无足够授权或真实流不足，一律只出诊断。未引入自动采购或新供应商。

### P8a：计划中的观察机会

- 开市且已进入周期的完整日，3 个时点 × 3 个版本 = 9 臂；`fixed_due_arms = fixed_recorded_arms + fixed_unaccounted_arms`，目标漏记为零。即使写满 9 行，逐臂也要分 captured、captured_empty、pair_incomplete、no_visible_snapshot、expired、missed_window、证据缺口等；记录失败不是捕获成功。周末、休市、未到期、没登记、没运行、时钟与身份冲突分别列。
- 11:00 / 13:30 / 14:30 各列实际决策、发布、提交后系统可见见证、采样时间、失效、同批配对、行情/资金凭据和分池统计。仅允许槽时前可见的完整输入，10:59 不等于 11:00 成交，11:02 不得补 11:00。现有 0.6.0 排期可能令固定槽无新鲜对照，这是必须保留的缺口；不得调整时钟来凑样本。
- 手动独立列 `manual_submitted_all_epochs_by_status`（按提交日）、`manual_refresh_successes_all_epochs`（按完成日）、`manual_successes_unmatched_in_epoch` 与 `manual_this_epoch`；解释跨周期和跨日差异。固定组和手动组都不是用户实际看到或交易的证明。v2 的 `strict_evaluation=false` 和禁止晋级不可改。

### P5：后续证据与容量

- 对照已发布且声明 tape 的快照、目标登记和每日 union，核对原始控制组、未显示/未收藏/未触发及各臂独有标的，分母为本批登记范围，不是全市场。覆盖 D0～D+13 交易日（45 日有限回看），滚动记录未成熟窗口。每个 code-day 需有封存或明确缺口。核对 expected、captured、incomplete、issues、reasons、bytes、哈希和 worker 终态。封存要求连续竞价 237 分钟、收盘记录、盘口、计划资金槽及来源凭据。缺一分钟、只有一条资金、不可信时钟、不明盘口、超限均应提示，不能判已可成交。
- 日预算最多 400 只深采、单片原始 1 MiB、日压缩载荷 16 MiB（数据库总开销另计）。`integrity_verified=true` 只说明内容校验一致，`incomplete` / `unsealed` 返回 2 要单列失败；`no_targets` 还要证明真正没有目标。incomplete 清单已落库时 Worker 会报错，重试只验原摘要，不补洞。无封存时原始行情最多额外保护一个到期日；资金至多额外保留上个观测日。清理前核对并告警，不手动延长全市场留存，不执行额外清理。回查跨原留存边界的日摘要；达到 retention_deadline 仍缺报缺口。
- 观察阶段真实服务按已授权低频查询记录 /api/health、/api/readiness、/api/system/status?compact=true、任务提交/状态/结果、Dashboard、Tracking、个股概览/详情，以及 SQL、池等待、发布耗时、队列等待、采样最坏延迟和资源。另行批准的隔离 2C4G 压测按 [上批验收边界](OPENCLAW_PHASE1_4_ACCEPTANCE_20261226.md) 和完整计划第 7.2 节 执行；未执行标未验证，不能以离线测试推断 SLA。

## 6. 回退、结论和回传

异常时先停新增调度与手动提交，按实际任务号核对在途发布、清理与封存；已有 worker 安全排空或按租约流程终止，未解决的提交状态必须先查原批次。保存脱敏证据，暂停可能提前清理受影响数据的 QA 任务并报告负责人，不能长期停留存治理。再关闭 forward、projection、tape、provider_receipts，停用新增 Cron，恢复上一版代码、匹配配置、调度和兼容消费者，确认旧消费者不会领取新任务。重查健康/就绪、旧结果、原任务与页面。保留 0042 和证据，不 drop、不回写；必要时仅由授权负责人按预案恢复隔离副本。禁止把回退的数据并入原研究周期。

报告节奏：首个完整自然交易日一份；保持相同 SHA、依赖、路由和参数连续 5 个交易日后复核；最长退出窗口到期后补封存复核。若受阻先交阻塞报告。每项限“通过 / 未通过 / 阻断 / 未验证”。至少包含：

1. 日期范围、分支 H/C/P、运行与依赖/协议指纹、日历、新 epoch、开盘链路状态、隔离和备份、实际开关、数据库版本、幂等与 Linux 测试记录。
2. 每日来源与观察对账表、四个来源窗口、三槽九臂、手动独立组、时钟差、样本分母和缺口、分池挤出数、封存与端点性能、最差分钟、受限数据与原因。
3. A01～A06 分项判定、失败复现摘要、处理和回退情况。分别回答工程能否继续观察、P6/P7 是否有足够可信输入、尚需何种授权或数据。后续入场/退出、组合净收益、胜率、MAE、真实止损、供应商容灾及 AI 评估均非本批结论。数据未成熟一律“效果未验证”；不得将 A 批开发数据当作后续锁定样本外验证，不自动晋级。

**回传仅限有 GitHub 写权限的 OpenClaw**：从 H 建独立报告分支和独立文件，首日/连续日/封存复核分别取不同后缀。先检查目标分支和文件均不存在，已存在则停止并改用新名称。不要在服务运行目录切分支。在另一干净的报告检出执行以下步骤，DAY 为本次报告截止日：

~~~bash
REPORT_BRANCH="openclaw/research-batch-a-${DAY//-/}-day1"
REPORT="deploy/BATCH_A_ACCEPTANCE_${DAY//-/}_day1.md"
git status --short --branch
git ls-remote --heads origin refs/heads/main "refs/heads/$BR" "refs/heads/$REPORT_BRANCH"
git switch -c "$REPORT_BRANCH" "$H"
~~~

只创建上述一份 UTF-8 Markdown。禁止贴配置原文、令牌、个人路径、IP、日志正文、数据库凭据、持仓、股票清单、新闻正文、原始回执、完整业务 ID、Cookie 或会话截图。手工核对 Git 暂存区。`git check-ignore` 无输出且退出 1 才表示未忽略，不得强加。

~~~bash
git check-ignore -v "$REPORT"
git add -- "$REPORT"
git diff --cached --name-status
git diff --cached --check
git diff --cached -- "$REPORT"
~~~

确认无敏感信息、只有这一个文件，并经授权回传后：

~~~bash
git commit -m "Report isolated batch A acceptance $DAY"
git diff --name-status "$H" HEAD
git push origin "HEAD:refs/heads/$REPORT_BRANCH"
git rev-parse HEAD
git ls-remote --heads origin refs/heads/main "refs/heads/$BR" "refs/heads/$REPORT_BRANCH"
~~~

报告 SHA 必须与远端一致，回传链接、结论及未验证项；无权限则给出待交付文件位置。不要合并、强推、修改 main 或第一批代码分支。
