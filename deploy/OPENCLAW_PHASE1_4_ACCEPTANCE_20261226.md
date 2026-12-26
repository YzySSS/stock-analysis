# OpenClaw 执行单｜Phase 1～4 云端发布与交易日验收

请在仓库所有者授权部署后，按下列顺序执行，交付**脱敏中文报告和 GitHub 永久链接**。只部署本次指定 SHA，禁止合入 main、开 PR、改分数或晋级策略。未授权部署时只做只读预检。异常要即时报告，不能为拿到通过结论补写数据。

- 仓库 YzySSS/stock-analysis；唯一候选分支 `codex/trading-reliability-p1-p4-20261226`。代码锚点 C = `97ca0204eab5e798035bb4a34d01f6b44121d35a`。**部署 H = 本执行单所在的文档提交**，由用户转交完整 SHA；其唯一父提交必须是 C，差异只允许 README.md 和本文件。不要部署旧指令版本、报告分支或浮动分支的新头。
- [12 月 22 日基线报告](https://github.com/YzySSS/stock-analysis/blob/98eaddd203e08268fd70630d5af659da3d809f7c/deploy/TRADING_DAY_ACCEPTANCE_20261222.md)：旧代码 e24adae，行情 133/260，配对 0/2，资金发布 38/51 但可信时钟 0，0.6 盘中 1/4，盘后首次成功 19:27，正式压测 0 场。它是对照，不是本次证据。
- 旧[交易日执行单](OPENCLAW_TRADING_DAY_ACCEPTANCE_e24adae.md)第 3～6 节仅供补充**取证方法**，旧 SHA、周期、命令中的部署对象、时刻与分母不沿用。部署边界以本文件为准；环境细节参考 [部署说明](README.md)，备用数据契约见 [QUOTE_BRIDGE.md](QUOTE_BRIDGE.md)。
- 生产只允许已授权的一次发布、对应定时项更新与必要重启。切换后仅观察自然调度、低频认证 GET 和受限只读查询。禁止生产压测、发起选股/保存、模拟故障、拉取额外行情或回填，禁止连接券商、下单或启用付费源。缺少授权或数据就标“阻断/未验证”，继续其他安全检查。

## 1. 发布前：版本、时间与恢复点

1. 用实际部署账号从服务的 WorkingDirectory、ExecStart 和 Cron 确认生产树、解释器、环境加载方式、用户与受控备份目录，不猜主机路径。确认无部署冲突、工作树干净、远端 fetch/push 均为目标仓库。只在安全终端核对，不打印环境、远端凭据、Cookie 或数据库 DSN。记录旧版完整 SHA、分支、单元与启动时间，核对与已知 e24adae 的差异；未经确认的漂移先停。
2. 在非交易维护窗口完成；优先在 2026-12-28 08:45 前就绪。主机、Cron、应用、MySQL 用 Asia/Shanghai，核 NTP 与数据库时差。D 为实际观察日，独立以 `etf_rotation_trade_calendar`（SSE / tushare.trade_cal / is_open=1）核实 D 和上一交易日。不可按星期推算。错过窗口绝不改时钟或补登记。
3. 用已有安全备份机制保存数据库全量、配置、完整原 Cron、systemd 及 overrides、当前构建与依赖、封存和任务日志。核验时间、摘要、压缩完整性、恢复路径与可用空间。没有可恢复基线不切换。不得把备份写进 Git，也不要把“备份校验”等同于“恢复演练”。

以下是分段 Bash 命令，逐条检查；变量由操作者核实，不整段盲跑。H 从用户给出的固定链接取得，D 用 YYYY-MM-DD，不能把部署日当验收日。

```bash
BR=codex/trading-reliability-p1-p4-20261226
C=97ca0204eab5e798035bb4a34d01f6b44121d35a
: "${H:?请先设置已授权的完整文档提交 SHA}"
: "${D:?请先设置已核实的实际交易日}"
git status --short --branch
git rev-parse HEAD
git ls-remote --heads origin refs/heads/main "refs/heads/$BR"
git fetch --no-tags origin "refs/heads/$BR"
git rev-parse FETCH_HEAD
git rev-list --parents -n 1 "$H"
git diff --name-status "$C" "$H"
git diff --check "$C" "$H"
```

要求 FETCH_HEAD、远端、H 三者相同，父链为 H → C。任意差异停。使用已批准的独立发布目录检出 H（干净的发布树内 `git switch --detach "$H"`），不在运行中的目录直接切换。沿用生产锁定依赖，不临时升级。保留两枚原标签和可验证历史；缺失则先核实，禁止移动标签。以下在候选目录、经批准的相同环境下执行：

```bash
git status --short --branch
git rev-parse HEAD
.venv/bin/python -m scripts.check_release_candidate --expected-sha "$H" --observation-date "$D"
.venv/bin/python -m app.orchestration.migrate
.venv/bin/python -m app.orchestration.migrate --check
.venv/bin/python -m scripts.check_release_candidate --expected-sha "$H" --observation-date "$D" --check-campaign
bash -n scripts/setup_kline_cron.sh
```

**预检判定：**

- `local_verified` 只说明检出正确，代码指纹应为 `c93d59a385a3f6ca9e19e4f18e675759e0014a028edb6bcd43af1aae9bc6eb6f`；记录云端依赖指纹，不能用本地 Windows 的依赖摘要替代。预期 41/41、无待执行或校验冲突；本次无新 migration，不执行 `--apply`。核对目标库身份和授权范围，不在生产跑测试。
- 0.4.4 保持稳定，0.5.1 保持影子，0.6 不启用正式取样。新时钟合同 `opening_window_v2`、独立周期 `opening_window_v2_20261228`，12/21 数据只读。退出 2/blocked、身份冲突、非首日缺登记都阻断切换。退出 3/registration_required 只有日历确认首日为 D=2026-12-28、`first_registration_candidate=true`、仍在首日 09:25 前，才可等待原调度自然登记。若已错过首日且未登记，立即报告需另行确定新周期，禁止挪用旧周期。退出 0/matched 也不证明当日观察成功。
- Linux 离线复核在与生产库、缓存、账户、网络隔离的临时检出中执行，使用独立测试配置和开发依赖；不得在生产虚拟环境安装测试依赖。运行 `.venv/bin/python -m unittest tests.test_realtime_paging -v`，特别确认 `test_alarm_escapes_sdk_exception_handler_covers_backoff_and_restores` 实际执行；再执行 `.venv/bin/python -m unittest discover -s tests -q`、`.venv/bin/python -m compileall -q app scripts tests`、`node --check app/api/web/js/selection.js`。记录通过、失败、跳过和理由。Windows 基线 1,182 项，1,181 通过、POSIX 计时器 1 项跳过。测试失败不部署；缺少复核环境单列并取得负责人决定。

## 2. 切换与冒烟

1. 保持既有单 API Worker、池参数、缓存、预热、路由和重试配置；不改 Redis、Nginx、数据库权限或注册表。新增四项 `REALTIME_QUOTE_FALLBACK_FILE`、`REALTIME_QUOTE_FALLBACK_PROVIDER`、`REALTIME_MONEYFLOW_FILE`、`REALTIME_MONEYFLOW_PROVIDER` 全留空。已获授权的备用供应商必须另开对照场次，先按数据契约隔离验收；不得虚构时钟或用本地接收时间替代。
2. 在安全终端查看 `bash scripts/setup_kline_cron.sh --print-only`，只比较本项目任务，不将完整 Cron 输出到报告。脚本会读取现有 Cron，且默认无参数是**安装**，不得直接用默认模式覆盖整份表。按目标运行路径合并已核准差异，保留手工项、用户、时区、环境加载和日志路径。新表与旧表逐项对照，检查未重复调度、未漏已有任务。增量包含：3 行双轨及 3 行 0.6 物化加入 `--wait-ready intraday`，2 行买前双轨 `--wait-ready prebuy`，2 行买前资金，1 行 19:07 条件重试。18:55 单版不加等待。新增采集频次须在原有配额和授权内；无授权则停并报告，不以旧 Cron 验新功能。
3. 确认没有运行中的选股、物化和维护任务；按现有发布机制暂停项目调度和新请求、排空在途任务及租约，停止 API 和相关 Worker，切换已校验的发布指向、同步审核后的项目 Cron。先恢复 Worker，再启动 API，开放入口和原调度。不要重叠运行新旧 Worker。单元名称以现场为准，示例：

```bash
systemctl start stock-analysis-selection-worker.service stock-analysis-durable-task-worker.service stock-analysis-portfolio-worker.service stock-analysis-backtest-worker.service
systemctl start stock-analysis-api.service
systemctl is-active stock-analysis-{api,selection-worker,durable-task-worker,portfolio-worker,backtest-worker}.service
```

4. 复核每个进程的启动时间、代码工作目录、解释器、部署 SHA 与 Cron 路径一致。使用已有授权，低频检查 `/api/health`、`/api/readiness`、`/api/health/performance`、`/api/system/status?compact=true`、首页、选股、跟踪、个股、系统、组合、回测页面及既有历史任务。验证响应体与静态脚本版本，不把登录页 200 或 queued 当通过。等第一轮 `refresh_operational_read_models.py` 自然执行后再次观察；不要手工触发生产补数。出现故障按第 6 节处理。

## 3. 每个交易日执行（上海时间）

首日交一份完整报告，不等多日结束；同一 H、依赖和配置再跟踪 **5 个连续开市日（含首日）**，另列同版本的周五→下一个开市日。未形成的样本标待续。没有持续执行授权或能力就明确告知，不要假称已安排。D 从 08:45 前到最后一轮结束后，20:45 复核、21:00 截止；晚到、失败和缺证均单列。首尾复做版本、migration、登记、服务及日历检查，第 1 节最后一条带登记的检查还需于 09:29 后重做。只用生产已存在的任务/日志/只读视图，禁止全市场无界扫描。

| 窗口 | 必查证据与判定 |
|---|---|
| 08:45–09:24 | 日历覆盖、D-1 日线与因子、时区、健康/就绪、Worker 心跳；从 09:15 记录首个有效行情、分市场拒因，区分未启动、跳过、限流和上游空值。 |
| 09:25:00 ≤ t < 09:29:00 | 原 Cron 自然登记，默认等待上限 205 秒、间隔 5 秒，仍受绝对窗约束。核 `call_auction_readiness`、全市场与沪深分子分母、实际批号和决策/发布时间；同批配对要求见下。 |
| 09:32、09:35、09:42、09:50 | 0.6 定时研究与 09:35 自动稳定版任务分开。跟到终态、结果、自动保存、分钟补全；09:42/50 仅补存，无重复任务、重复跟踪或回写未来价。 |
| 10:58→10:59→11:00；13:28→13:29→13:30；14:28→14:29→14:30 | 依次核资金回执、双轨发布和当时可见结果。记录在目标时点之前就已可证的发布、源时钟及有效性。每个窗口独立给“有快照/有证据/仍有效”三项结论。 |
| 11:02、13:32、14:32 | 与 09:32 合计 4 次 0.6 定时物化，检查是否成功、是否封存、是否可独立复算；不补证之前的买前窗口。午休、13:00 恢复、14:55、15:00、15:02 至收盘逐段统计。 |
| 15:10、15:20 | 核收盘回填和原有生命周期任务；4,500 行最低条件不替代双 98%，不得以后续修复消除原始失败。 |
| 18:45–20:45 | 18:55 稳定版；18:57、19:27、20:27 核 0.6 盘后，19:07 仅在首轮因当天筹码空且没有后续任务时重取一对输入。无触发条件须跳过且无外呼；单列额外轮，不能改变原 3 轮分母。 |

### Phase 1：采集与覆盖

- 以 Cron 应执行机会为分母：按实际秒数和脚本窗口生成计划，分别列应执行、实际启动、发请求、写前拒绝、写后回滚、发布、锁冲突、熔断和缺日志。场外正常跳过另计，窗内熔断/漏跑计入缺口。分开统计竞价、连续交易、午后、尾盘，不跨午休算断档。行情目标：有效机会发布率 ≥95%，连续交易有效报价断档不超过 180 秒，竞价窗和三个买前窗口逐一达标。用最新可用源时间判断年龄，不用 Cron 启动时刻。
- 对照任务日志、`publication_audit`、`transport`、源清单与同读视图快照。记录 all/sh_sz/sh/sz/bj 分母、有效行、缺失与原因；行情全市场及沪深均须 ≥98%，源时钟 ≤ 接收 ≤ 决策、年龄 0～180 秒、同一批号。无效/重复/陈旧与零成交区分。按分页、最慢请求、节流、解码、规范化、写库拆耗时，明确是超时、解析、拒批、限流还是持久化失败。
- 验证同类网络/解析故障默认连续 3 次后冷却 1 分钟；跨 09:25、09:30、13:00、14:55、15:00 可恢复。权限或限流遵守冷却和 Retry-After，不得强制绕过。未实际发生的故障只可在隔离环境模拟。验证备用整批、过期、重复与提交不确定时不重写，不拼来源。不具备授权备用源就写未验证。
- 资金常规每 5 分钟与追加三次取数分开，按供应商、批次、源时钟、采集钟、接收钟、单位和沪深/全市场覆盖列示。分级 A 有可验证源时间、B 仅采集、C 日频、D 缺失或异常。默认 THS 不提供严格资金确认；只有已授权且逐行可证的源时间才可能参与 A，北交所缺口仍须报告。A 不等于通过所有条件。

### Phase 2：配对、买前与保存

- 关联 `task_run_log`、`strategy_observation_campaign`、`strategy_forward_observation`、`strategy_forward_pick` 和快照清单。要求 0.4.4 与 0.5.1 两个独立 ready/passed 快照，共用决策时点和非空 `paired_input_hash`（等于 `dual_input_hash`），实际行情供应商批号与就绪探针相同。应有两条成功观察、无重复或单边发布。登记、物化、观察成功三项分别判定；skipped、partial_success 或代码 0 不能替代业务结果。超窗或换批正当拒绝时，要同时写“保护生效、该窗口失败”。
- 盘中常规物化（含 15:02）与买前窗口核对 `trigger/readiness`、等待次数、批号、接收时间、决策/发布和截止。常规时限 100 秒，买前 60 秒，预留 30 秒计算；就绪时行情收件不早于槽前 1 分钟。新鲜资金收件是提示，不代表真实源时钟。区分缺日历、上游迟到、等待超时、批次切换、计算耗时、发布失败。无合格候选可正常空选，不能降低门槛。
- 真实手动任务另分组。逐项对比原始报价、任务 `decision_price`、选股页与保存记录的类型、日期、价格及报价时间，不能拿昨日收盘当盘中价。有效期缺失、午休、尾盘、数据过期或资金证据不足不得显示为当前确认。展示原评级与当前“仅观察”分开；无真实手动样本列未验证。检查补全只到记录的分钟、已有完整窗口不重复请求，缺口不能假成功。
- 盘后记录两表本次返回交集、五表当日有效交集，均须 ≥98% 且本日 ready/passed。若筹码为空必须 `pair_rows=0`、本轮不写两表、不发布；19:07 用新回执，不重用首轮资金。列实际第一份成功发布时间，不能当成上游首次可用的精确秒数。每轮结束可用 `.venv/bin/python -m scripts.refresh_sentiment_v06_postclose --dry-run` 查当日库存，不证明该轮返回达标。

### Phase 3：严格证据与反查

对每个成功的 0.6 盘中物化，先核对任务、清单、inputs/snapshot 和独立新闻任务的封存回执。用该次 `sentiment_candidate_snapshot_materialize` 的**任务 run_id**（不是选股 run_id 或 snapshot_id）在有权读取封存的环境逐个串行复核。避开采集高峰，只读、限定资源；没有容量就在隔离副本上做，不导出原始数据到公共仓库。

```bash
: "${ID:?请先核实本次 0.6 盘中物化任务号}"
.venv/bin/python -m scripts.audit_intraday_evidence --task-run-id "$ID"
```

- 退出 2/blocked：缺证、身份不符或不可验证。区分无快照、仅快照、输入缺失、新闻回执缺失/截断和校验失败，不把分母不适用填成零。旧证据不得事后升级。
- 退出 0/measured 只代表可统计。按决策时点逐批报告 rows、moneyflow_rows、mapped、truncated、complete_minutes、event_pass_truncated、ledger_relations_bound/ledger_relations、ledger_evidence_bound/ledger_evidence、stock_news_bound/stock_news_references、complete_breadth、event_pass、inputs_pass、common_pass 和 overlapping_rejections。拒因可重叠。核对新闻修订、入库与封存时间、事件关系有效期、分钟路径同源、真实行业成分与广度；行业证据不代替主题。common_pass 不等于排名、成交或收益。
- 不拼接不同决策批次，不用事后新闻修订代替历史可见版。任何关键来源缺失即标严格研究仍阻断。不得据此启动 0.6 预注册方案、调阈值或合并多版本样本。

## 4. Phase 4：读性能与负载

**生产只做低频观测。** 每 5～15 分钟及异常时刻以已有有效会话检查 API，记录状态、语义、缓存来源、X-Response-Time-Ms、Server-Timing 的 app/sql/pool 及请求 ID 摘要。检查 `/api/health/performance` 的 SQL、连接池等待与超时增量；进程内窗口不可直接相加成全站 p95。核实：

- `/api/system/status?compact=true` 正常预生成后 `panel_source.mode=snapshot`，列 captured_at；同日面板读取时最多 330 秒，另计响应缓存。缺失、错误或过期需退回 live。任务和错误不从面板推导；就绪以独立 `/api/readiness` 和实际心跳为准。检查 D-1/D 分区、日历缺失、18:45 交接与真实覆盖。
- Dashboard 热读也按查询时点核验 180 秒及覆盖，缓存命中不续行情时间。场外、陈旧、缺失、有效零值分别处理；记录全天面板命中率、最慢路由、SQL 与池等待，在 09:35、买前、收盘和盘后负载峰值单列。低频 HTTP 200 不能宣告 SLO 达标。

**正式测试仅限已获授权的隔离 2C4G 验收实例。** 代码 H、数据库、队列、缓存、认证、文件、外部依赖与生产完全隔离，不能代理至生产。缺隔离实例或测试会话则本节标未验证，不在生产补做。先按安全通道注入 STOCK_BENCH_SESSIONS（20 个不同、预签发、每行一个、不打印），核实 BENCH_PORT 为隔离回环端口、HIST_RUN 为已有非空已完成任务、LIVE_RUN 为有效期内独立非空样本。

```bash
: "${BENCH_PORT:?缺隔离端口}"
: "${HIST_RUN:?缺历史任务}"
.venv/bin/python -m scripts.benchmark_read_slo --port "$BENCH_PORT" --sessions 20 --duration-seconds 60 --phase first --stock-code sh.600519 --run-id "$HIST_RUN" --run-scope historical
.venv/bin/python -m scripts.benchmark_read_slo --port "$BENCH_PORT" --sessions 20 --duration-seconds 1800 --phase steady --stock-code sh.600519 --run-id "$HIST_RUN" --run-scope historical
: "${LIVE_RUN:?缺有效期内任务}"
.venv/bin/python -m scripts.benchmark_read_slo --port "$BENCH_PORT" --sessions 20 --duration-seconds 30 --phase first --stock-code sh.600519 --run-id "$LIVE_RUN" --run-scope live
```

1. 在连续交易时段做稳态 30 分钟，同时进行隔离数据同步及完整选股。first 只遍历一次，需独立证明冷态；historical 仅放宽指定历史结果。脚本只测 GET，测量成功不等于验收通过。认证错误、跨环境、资源危险立即停止。按整场和每分钟逐端点统计样本、每会话覆盖、全量/有效 p50、p95、p99、错误率和不可用率。每分钟每会话每端点至少一个合格样本且合计 ≥20，错误率和不可用率分别 <0.5%，列最差分钟。
2. 仅在隔离站点以测试身份走正常认证及 CSRF 流程，验证 `POST /api/selection/run`。重算请求 `{"strategy_id":"a_share_sentiment_v05","refresh_snapshot":true,"save":false}`；查看用 `{"strategy_id":"a_share_sentiment_v05","published_only":true,"save":false}`。均走持久队列；两项同时 true、无可读快照的仅查看请求应 422，不能隐式重算。验证页面失败后不保留上次结果。20 次同主体同分钟同配置并发重算应只绑定一份活动任务和一次输入；核 202 → `GET /api/selection/runs/{run_id}` 终态、批号、时钟及保存对账。独立任务分开测排队、计算和发布耗时，轮询次数不算计算样本。
3. 在专用夹具测重领、取消、重复保存、部分分钟缺失、Redis 失联和轮询回退、第二份快照失败整对回滚、批次切换和超窗拒绝。不能中断生产 Worker 或清生产缓存。分别比较同负载内存与 Redis，缺对照就不下结论。
4. p95 门槛：health <50ms，readiness/System/状态各 <100ms，提交及结果/首页/跟踪热读各 <200ms，冷读各 <500ms，个股概览 <250ms、详情 <400ms，本地确定性选股 <10s。CPU p95 <75%，总内存峰值 <3.2GB，无持续换页/OOM/异常重启；数据库连接利用率 ≤70%，启用 Redis 时内存 ≤192MB。缺端点、缺资源记录或样本不足单列未验证。

## 5. 验收结论与报告交付

按“通过 / 未通过 / 阻断 / 未验证”填写，每项给分子分母、目标、时间、证据摘要、与 12/22 的可比差异、原因和下一步。首日和连续日分开，对照六项：①版本/周期/登记；②行情/开盘；③资金；④严格研究；⑤盘后；⑥性能。另列三次买前、09:35 保存、页面与补全、降级测试。写明是否切换、回滚、缺口和未验证原因。工程稳定性不能证明胜率或组合收益。

仅发布脱敏 Markdown，原始回执在受控环境保留，使用可反查的短摘要；禁止密码、Token、会话、持仓、个股清单、原始新闻、交易记录、日志包、路径和地址。使用**独立报告检出**，不得改变生产树或候选分支。下列以当日新分支为例；日期使用实际 D。已存在同名分支则停，另取无冲突后缀，不强推。

```bash
REPORT_BRANCH="codex/openclaw-p1-p4-report-${D//-/}"
REPORT="deploy/PHASE1_4_ACCEPTANCE_${D//-/}.md"
git status --short --branch
git ls-remote --heads origin refs/heads/main "refs/heads/$REPORT_BRANCH"
git switch -c "$REPORT_BRANCH" "$H"
```

在干净检出中创建唯一文件 $REPORT。核对无敏感内容后逐步执行：

```bash
git check-ignore -v "$REPORT"
git add -- "$REPORT"
git diff --cached --name-status
git diff --cached --check
git diff --cached
```

check-ignore 正常应无匹配、退出 1；若被忽略或暂存不止报告则停止，禁止强制添加。人工核对差异后：

```bash
git commit -m "docs: record Phase 1-4 cloud acceptance $D"
git diff --name-status "$H" HEAD
git rev-parse HEAD
git push origin "HEAD:refs/heads/$REPORT_BRANCH"
git ls-remote --heads origin refs/heads/main "refs/heads/$BR" "refs/heads/$REPORT_BRANCH"
```

核验仅报告提交、报告 SHA 匹配远端，候选与 main 未被本流程改动。反馈：D、实际部署 SHA、结果与前三个问题、未验证项、回滚状态、报告分支、完整报告 SHA 与 `https://github.com/YzySSS/stock-analysis/blob/<报告SHA>/deploy/<报告文件名>`。若部署阻断，也按实提交阻断报告，不能伪称完成交易日验收。

## 6. 随时适用：停止与回滚

发现错库、凭据暴露、错误数据覆盖、跨批/未来数据、重复写入、单边发布、身份漂移、持续就绪失败、资源危险或错误激增，立即停止验收和放量，保留现场并通知负责人。单一上游缺数据时保留安全拒绝，不能通过降门槛恢复。若已获回滚授权，按原发布机制暂停新请求和项目 Cron、排空在途、停新进程，恢复先前确认的版本、解释器、环境与完整原 Cron，按需恢复单元后先 Worker 再 API，复查进程、健康、就绪、日历和旧版本周期兼容性。若新周期已登记，不让旧代码写入冲突周期，保留相关调度暂停并上报。不得删除新快照、改历史登记、盲目回灌数据库、重放任务或强推分支。数据库恢复需另行批准。记录切换点、影响范围、恢复证据、剩余缺口。
