# 股票分析管理台

面向 A 股研究、选股观察和复盘的 FastAPI + MySQL 管理台。项目包含 Web 页面、数据同步任务、可恢复 worker 队列、跟踪复盘、持仓管理、市场择时和通用历史回测基础设施。

系统仅用于研究和辅助决策，不构成投资建议。

## 当前策略范围

[Phase 5～10 完整整改计划（原评审稿）](deploy/PHASE_5_10_REMEDIATION_PLAN_20261229.md) · [第一批代码与 OpenClaw 隔离部署、交易日验收、回退](deploy/OPENCLAW_BATCH_A_ACCEPTANCE_20261229.md)。第一批仅实现 P5＋P8a＋P9a：在 0.5.1 原结果之外增加研究分池、独立采集回执、盘中预登记与后续证据封存。需追加迁移到 **0042**；四项能力默认关闭，不改变现有评分，不是策略晋级或收益验证。请勿把旧开盘周期用于新代码。

[代码与策略审查](docs/stock_analysis_review_2026-12-14.md) · [分阶段整改及验收](docs/stock_analysis_remediation_2026-12-14.md)

[12 月 15 日验收问题与候选修复对照](deploy/ACCEPTANCE_FIXES_20261215.md)：先确认目标提交和冻结研究身份。本地测试不代表已部署、实盘收益或生产性能达标。

[Phase 1～4 云端发布与交易日验收指令](deploy/OPENCLAW_PHASE1_4_ACCEPTANCE_20261226.md) · [可选行情与资金整批接入](deploy/QUOTE_BRIDGE.md)。本轮默认不引入新供应商，不修改冻结评分；12 月 28 日启用独立开盘观察周期，旧周期仅供复核。

**前序版本**：[数据与研究链路交付、验证和回退](deploy/REFACTOR_ACCEPTANCE.md) 记录了迁移 0041，采集、API、定时物化和 Worker 需同步升级。旧资金行不推测时间，缺真实源时钟时不能用于严格确认。研究对照不改历史分数、持仓或下单。

股票选股仅保留 A 股舆情系列。以 [注册表](app/strategies/registry/strategies.yaml) 和运行能力接口为准。提交必须指定策略，不会自动晋级：

- `a_share_sentiment` 0.4.4：冻结稳定基线，未验证。默认最多三只，允许空结果。
- `a_share_sentiment_v05` 0.5.1：双轨影子研究。0.5.0 混合资金时钟，旧记录可查但不可合并统计。
- `a_share_sentiment_v06` 0.6.0：仅盘中研究，须有当日完整发布快照，满足条件仍不构成买入指令。

09:25 配对观察、09:35 稳定版自动选股并保存跟踪、买前手动运行分组统计。0.6 的 11:00、13:30、14:30 协议未自动启动，定时物化不等同研究取样。三个版本均禁用普通历史回测；保留通用框架、历史查询与诊断。

跟踪复盘按入选时间统计最近 14 个自然日内的已保存结果，不因策略升级排除旧版本；每条 `selection_result` 都会显式保存并展示当时实际执行的 `strategy_version`。超过 14 天或被手动标记为“不统计”的记录不进入汇总。

## 项目结构

```text
app/
  api/               FastAPI 接口与 Web 页面
  backtest/          通用回测服务、历史结果和 worker 任务模型
  data_ingestion/    行情、基本面、舆情、资金与主题数据同步
  jobs/              任务状态、worker 租约、readiness 与保留治理
  market_timing/     市场择时模型
  orchestration/     数据库 migration 与同步编排
  portfolio/         持仓管理与建议
  strategies/        舆情策略注册、配置与实现
  stock_selection/   选股候选、执行、队列与结果保存
  tracking/          选股跟踪复盘
  shared/            配置、数据库、日志等公共能力
config/              运行配置
deploy/              systemd 等部署文件
docs/                舆情整改实施、部署、验收与回滚 runbook
scripts/             数据同步、补数、审计和运维脚本
tests/               自动化测试
requirements.txt     Python 依赖
```

## 本地启动

创建虚拟环境并安装依赖：

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

创建本地配置：

```bash
cp .env.example .env
```

至少配置以下环境变量：

```bash
DB_HOST=127.0.0.1
DB_PORT=3306
DB_USER=stock_user
DB_PASSWORD=your-password
DB_NAME=stock_analysis
TUSHARE_TOKEN=your-token
```

初始化或升级数据库：

```bash
PYTHONPATH=. .venv/bin/python -m app.orchestration.migrate          # 只读计划
PYTHONPATH=. .venv/bin/python -m app.orchestration.migrate --apply
PYTHONPATH=. .venv/bin/python -m app.orchestration.migrate --check
```

`app.orchestration.migrate` 是唯一 schema 变更入口。历史 migration 会继续保留，以保证已部署数据库的版本和 checksum 可验证；它们不代表对应的旧策略仍可执行。

启动 API：

```bash
PYTHONPATH=. .venv/bin/uvicorn app.api.main:app --host 127.0.0.1 --port 8000
```

访问管理台和健康检查：

```text
http://127.0.0.1:8000/
http://127.0.0.1:8000/selection
```

```bash
curl http://127.0.0.1:8000/api/health
curl http://127.0.0.1:8000/api/readiness
curl http://127.0.0.1:8000/api/strategies?instrument_type=stock
```

## 运行舆情选股

选股统一进入可恢复的 MySQL worker 队列。CLI 提交示例：

```bash
PYTHONPATH=. .venv/bin/python -m app.stock_selection.run_selection \
  --strategy a_share_sentiment \
  --limit 3
```

也可以通过 API 提交：

```bash
curl -X POST http://127.0.0.1:8000/api/selection/run \
  -H 'Content-Type: application/json' \
  -d '{"strategy_id":"a_share_sentiment","limit":3,"max_picks":3,"instrument_type":"stock","save":false}'
```

示例省略登录会话。HTTP 202 仅表示受理，`include_result=false` 查询轻量状态，终态后再取完整结果。设置 `USE_SENTIMENT_READ_MODEL=true` 时普通提交固定 MySQL 最近完整快照（0.6 强制使用）；手动全市场提交可加 `"refresh_snapshot":true`，由 Worker 重算本地输入，不重新采集、不倒填点击时刻。检查实际决策时间和可见窗口。

返回的 `run_id` 用于查询任务和结果：

```bash
curl http://127.0.0.1:8000/api/selection/runs/<run_id>
```

候选池舆情补充任务默认也只服务于 `a_share_sentiment`：

```bash
PYTHONPATH=. .venv/bin/python scripts/run_strategy_sentiment_refresh.py
```

### 买前研究与证据

选股页将全市场手动重算（`refresh_snapshot=true`）与仅读取已发布快照（`published_only=true`）分开，两个选项互斥。两者均使用 `POST /api/selection/run`，必须指定策略；202 仅表示受理，重算在 Worker 中只读本地输入，仅读取缺少快照时拒绝。展示和保存以同一决策价格为准，过期、有效期未知或资金未核实时不能作为当前确认。原始评级仅供研究。

买前 10:59、13:29、14:29 双轨快照与 0.6 定时物化独立，不能互相补证。完整封存的 0.6 盘中任务可用 `python -m scripts.audit_intraday_evidence --task-run-id <物化任务号>` 只读核查；需要对应数据库和独立封存，measured 不是研究验收通过或交易建议。

## 常用后台任务

数据同步和补数建议通过 cron 或 systemd 后台运行：

```bash
PYTHONPATH=. .venv/bin/python scripts/run_kline_daily_update.py
PYTHONPATH=. .venv/bin/python scripts/run_fundamental_daily_update.py --batch-size 500
PYTHONPATH=. .venv/bin/python scripts/run_valuation_daily_update.py --batch-size 500
PYTHONPATH=. .venv/bin/python scripts/run_realtime_snapshot_update.py
PYTHONPATH=. .venv/bin/python scripts/run_market_fund_flow_update.py --force
PYTHONPATH=. .venv/bin/python scripts/run_market_opinion_update.py
PYTHONPATH=. .venv/bin/python scripts/run_market_timing_daily_update.py --lookback-days 120
PYTHONPATH=. .venv/bin/python scripts/run_realtime_lifecycle.py             # 默认 dry-run
PYTHONPATH=. .venv/bin/python scripts/run_realtime_lifecycle.py --apply
PYTHONPATH=. .venv/bin/python scripts/run_market_opinion_lifecycle.py       # 默认 dry-run
PYTHONPATH=. .venv/bin/python scripts/run_market_opinion_lifecycle.py --apply
PYTHONPATH=. .venv/bin/python scripts/run_job_retention.py                  # 默认 dry-run
PYTHONPATH=. .venv/bin/python scripts/run_job_retention.py --apply
PYTHONPATH=. .venv/bin/python scripts/run_automatic_strategy_observation.py --dry-run
```

实时行情生命周期默认保留全市场原始 1m 两个交易日、全市场 5m/15m 汇总 20 个交易日、持仓/跟踪股原始 1m 九十个交易日。汇总超过一个交易月后按交易日日分区淘汰；需要长期分钟历史时应使用独立研究存储，而不是继续扩张生产库。

## 部署

建议让 FastAPI 只监听本机地址，由 Nginx 提供公网入口：

```text
FastAPI: 127.0.0.1:8000
API 服务: stock-analysis-api.service
回测 worker: stock-analysis-backtest-worker.service
选股 worker: stock-analysis-selection-worker.service
持仓建议 worker: stock-analysis-portfolio-worker.service
API 持久异步任务 worker: stock-analysis-durable-task-worker.service
```

常用检查命令：

```bash
sudo systemctl status stock-analysis-api.service --no-pager
sudo systemctl status stock-analysis-backtest-worker.service --no-pager
sudo systemctl status stock-analysis-selection-worker.service --no-pager
sudo systemctl status stock-analysis-portfolio-worker.service --no-pager
sudo systemctl status stock-analysis-durable-task-worker.service --no-pager
sudo /usr/sbin/nginx -t
curl https://www.yzysstock.cloud/api/health
```

API 和 worker 在启动前执行 migration `--check`；只要存在待执行版本或 checksum 不一致，进程就会拒绝启动。

## 仓库边界

GitHub 只保存当前运行代码、配置模板、部署文件、测试和本 README。以下内容仅保留在本地，不再纳入 Git：

- 设计稿、阶段记录和部署笔记：`docs/`（已跟踪文件和 `.gitignore` 逐项白名单除外）
- 数据库与抓取缓存：`data_cache/`
- 回测输出：`backtest_results/`
- 本地备份：`backups/`
- UI 参考图和预览页
- `.env`、证书、密钥和其他敏感配置

不要使用 `git add -f` 绕过这些边界。

## 测试

```bash
PYTHONPATH=. .venv/bin/python -m unittest discover -s tests -v
```

提交前至少执行 Python 编译、前端 JavaScript 语法检查、migration `--check` 和与改动相关的测试。
