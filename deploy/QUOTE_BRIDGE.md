# 行情故障恢复与可选整批备用入口

## 默认部署（不接新供应商）

原 Cron 每分钟按原脚本调度，单次行情抓取总预算 50 秒、分页串行，单页重试默认关闭。两个备用环境变量均留空。无需启动新服务，无需 Redis；不会创建外部连接到新供应商。本次并未取得或验证第二家实时源权限。

1. 网络传输、解析、权限/限流、数据质量、持久化分开核查。连续三次**同类**传输或解析错误默认冷却 1 分钟，从错误返回算起；到期只执行一个普通批次探测并重置计数。09:25、09:30、13:00、14:55、15:00 及跨日独立恢复，401/403/429 至少冷却 5 分钟，不因跨窗提前探测。竞价覆盖拒绝不熔断网络，写库异常不视为行情源失败。
2. 观察任务回执 `transport`：`failure_class/failure_code`（如 `connect_timeout`、`read_timeout`、`page_budget`、`batch_deadline`、`ths_document`、`ths_order`），`page/pages`、`requests`、`request_ms`、`slow_requests`（≥2秒）、`slowest_seconds`、`decode_ms`、`throttle_seconds`、`normalize_seconds`、`publish_seconds`。未到达的阶段不填零。不要把未发请求的熔断当作超时。仅有解析异常不能推断上游限流。
3. 对照 `publication_audit` 的 all/sh_sz/sh/sz/bj 下 `missing_by_reason`，区分缺字段、过期、无有效行等；计数分母来自同一事务的有效股票池。竞价量额为 0 不等于缺失。未进入写入前审计的任务无此分母。任何拒批不得倒灌旧数据。
4. THS 资金仍为采集时钟，`strict_confirmation=false`。另记 `flow_reconciliation.comparable/difference_ge_cent`，以元核对源净额和流入减流出的绝对差是否 ≥0.01；只作排查统计，不擅自调整净额。真实资金源时钟和权限缺失仍为研究阻断项。

## 可选试验（默认关闭）

仅在已有授权的独立环境及可信生产者下，先离线核实数据许可、源时间、成交单位、分市场覆盖、除权口径和同一交易日负载，再另行批准生产启用。该接口不是供应商 SDK，不下载行情，不接受用户请求指定路径。**两项都配置**才会启用：

```dotenv
REALTIME_QUOTE_FALLBACK_PROVIDER=vendor
REALTIME_QUOTE_FALLBACK_FILE=/var/lib/stock-analysis/feeds/quotes.json
```

由受控供应商适配进程将一份完整、同源、同批、未复权的全市场 JSON 写入受保护本地目录，校验后同文件系统原子重命名。文件及父目录仅生产者可写，采集账号只读；不得使用共享上传目录、链接或网络盘。供应商标识固定为 2～24 个小写字母、数字、下划线，首位字母。此接口以部署者保证生产者身份为前提，文件摘要仅用于追溯，不能认证供应商。

以下**一行股票示例仅供格式说明，不能用于实际发布**：

```json
{
  "contract":"cn-full-quote-v1","provider":"vendor","batch_id":"20261222-105959",
  "received_at":"2026-12-22T10:59:59+08:00","count":1,
  "price":"CNY","amount":"CNY","volume":"shares","change":"pp",
  "adjustment":"unadjusted","counter":"session_cumulative",
  "rows":[{"code":"sh.600000","source_time":"2026-12-22T10:59:52+08:00",
    "latest_price":10.2,"pre_close":10,"pct_chg":2,"open_price":10,
    "high_price":10.4,"low_price":9.9,"volume":100000,"amount":1010000}]
}
```

- UTF-8，无额外字段，至多 8,000,000 字节、8,000 行。上游独立批号按日唯一，1～96 个 ASCII 字母数字或 `._:-`。禁止换时间重发；接收时间使用生产者原始收齐时间，每行必须有真实源时钟，均为上海时区整秒。量额为日内累计的股和元，涨幅为百分点，非单分钟成交量或复权价格。另可带 name、change_amount、bid_price、ask_price。
- 只有主源抓取失败、无可用报价、标准化拒绝、写入前覆盖拒绝或熔断时，尝试一次独立整批校验；不拼接原始行。迟到、混源混批、格式不符、单位不明、重复证券、池外证券、超龄、覆盖不足等整批拒绝。写入或提交结果不确定、锁丢失、被更晚批次超越时禁止尝试另写一批。
- 在同一 MySQL 命名锁下，保持全市场和沪深 ≥98%、源时钟 ≤180 秒、快照与分钟同一事务及提交前复检。备用成功记 `primary_failure`、`provider=bridge_<供应商>`、`batch_id=realtime_snapshot_bridge_<供应商/日/批号摘要>` 及 `source_audit.payload_hash`；不要拿外层 run_id 代替批号。主源失败计数不会被备用成功清零。若主源失败与备用成功同时发生，分别统计主源可用率和业务发布率。严格回放的原始 SPOT 来源白名单不扩大。
- 回滚时将两个变量从采集进程环境移除，确认后续新批恢复原主源。已写的来源、时间和历史拒批不得改写。若变更研究输入口径，须另立观察周期，不能沿用同一对照样本。

## 独立的可选资金整批入口（默认关闭，不是 THS 备用）

仅适用于**已有授权、能独立证明每只股票的资金观察时刻、落盘方可信**的全市场资金数据。没有经过授权的实际供应商时，两项都留空，继续走 THS 诊断路径，严格资金确认继续标阻断；不能为了验收把 THS 原数据改名、用主机时间补钟或把演示文件接入生产。代码只实现传输契约，不提供渠道、许可或供应商身份认证。

```dotenv
REALTIME_MONEYFLOW_FILE=
REALTIME_MONEYFLOW_PROVIDER=
```

在获准的隔离环境下，可将两项分别配置成可信生产者的绝对文件路径和独立供应商标识。继续使用原 `scripts/run_realtime_moneyflow_update.py` 定时任务及 0041 表结构，单独配置一项即报错。配置齐全时**完全替代** THS，不受 THS 的 legacy/shadow/standard 选择影响；失败时既不补抓 THS 也不发布旧文件。文件和目录授权、原子改名、供应商 ID、时区、大小与批号规则同上。不得从用户上传目录读取。资金文件使用以下独立契约（一行仅供示意，不能上线）：

```json
{
  "contract":"cn-full-moneyflow-v1","provider":"vendor","batch_id":"20261222-1059",
  "collected_at":"2026-12-22T10:59:10+08:00","received_at":"2026-12-22T10:59:59+08:00",
  "price":"CNY","amount":"CNY","change":"pp","counter":"session_cumulative",
  "net":"inflow_minus_outflow","count":1,
  "rows":[{"code":"sz.002019","provider_observed_at":"2026-12-22T10:59:00+08:00",
    "inflow_amount":900000,"outflow_amount":100000,"net_amount":800000,"amount":1200000}]
}
```

- 顶层 `collected_at` 为本批实际请求开始，写入兼容字段 quote_time；`received_at` 为收齐时刻。逐行 `provider_observed_at` 必须是供应商原始观察时刻，不能与请求钟相同，不得晚于接收。源时间与采集时间到发布提交前均不得超过 180 秒。接收、采集、源和数据库时间均须符合顺序和当日条件。
- 数值为日内累计人民币元，最多两位小数，不得用“万元”或带单位字符串；流入与流出非负，和不超过成交额、差等于净额，成交额为正。附加可选 name、latest_price、pct_chg、turnover_rate。供应商统计定义不符合该契约时不能接入。
- 延用 MySQL 事务、命名锁、快照和分钟写入校验，要求沪深与全市场双 98% 和独立股票池。拒绝重复证券、旧批号、非递增观察时间或被后到批次替代的文件。为避免交错，该接口只接收上批最大观察时刻早于本批最小观察时刻的独立批次。记录 `source=licensed_<供应商>`、`batch_id=verified_flow_<摘要>`、文件摘要与生产者时间，摘要不证明授权身份。
- 在隔离环境验证完整文件、任意一行超龄、伪造采集钟、重放、错误单位、错误市场或缺批等场景，确认新旧批不拼接，失败整批不写；验证写入期间过期会回滚且无任务重跑。真实源时钟通过只表明输入合格，采集端 `strict_confirmation` 始终为 false，最终决策另核验输入及有效期。切换前后分开观察；回滚时同时清空两项配置，后续 THS 批必须恢复 `provider_time_verified=false`，旧证据不得修改。
