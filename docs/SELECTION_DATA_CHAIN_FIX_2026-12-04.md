# 09:35自动选股数据链修复（2026-12-04）

## 根因（生产只读验证）

- 不是底库缺数据。南大光电、通化金马、拓斯达均存在2026Q3 PIT财务7字段，12/3因子中PE/PB也存在。之前候选查询为减少热路径负担，将这些投影硬编码为NULL（`SelectionRepository.load_candidate_rows`），导致24条候选基本面空，不代表数据库为空。
- `stock_realtime_moneyflow_snapshot.created_at`和板块同类字段是首次建档，不是当前payload接收时间；`updated_at`是最近持久化时钟，不是精确网络接收时间。原查询把created_at映射成received_at，且允许全市场最新日期为昨日时仍使用“实时”资金。
- 两个AkShare资金脚本的quote_time/trade_date来自请求开始时钟，而不是供应商提供的行情时钟；因此不能直接把quote_time或updated_at称为上游实时性证明。
- `implementation_identity`冻结`app/shared`、`app/strategies`、`app/stock_selection`整目录，直接改selector/repository会打断正在积累的09:25配对cohort。本轮保持上述目录及配置、参数、历史决策完全不变。

## 变更

1. 新增冻结目录外`app/data_quality/daily_selection_inputs.py`，由09:35脚本明确注入，数据合同`daily-selection-data-v2`。09:25配对研究及其他物化入口不使用该adapter。
2. 选中最多3只后，仅补充决策当时已公告且已入库的PIT财务、对应原日线日的PE/PB。公告日按原盘中`<当日`/收盘后`<=当日`保守规则，且财报期间、首次入库、最近修订与源同步时钟均受决策时刻约束。每只2条有界索引查询，无全市场财务join；真正缺失仍为null。
3. 补充数据写入不可变快照的`explain.raw_metrics`，保留原空评分输入`selection_financial_input`，明确`supplementary_not_used_in_scoring`。既有得分、排名和交易分级不因财务展示补全而重算；资金时效修正可能合法改变未来09:35输入结果。
4. 个股及板块盘中资金必须为决策当日、采集距决策不超过20分钟、持久化不晚于决策。昨日/过期/未知/时间倒置的个股实时输入置null，使用策略原有日频资金路径；板块过期确认不使用。新适配器不把缺失变零，不重新拉取外部数据或重新选今天的股票。原策略内部日频缺失默认值未改，因此新增元数据/文案必须核实日频数据行、净流量字段和有效成交额，只有三者齐备才标记`daily_complete`，否则显式`daily_unavailable`，不声称有效资金确认。
5. `received_at`保持null（旧schema没有精确网络接收时钟），另列`collection_time_basis=collector_request_time`、`last_persisted_at_basis=snapshot.updated_at`及`provider_time_verified=false`，不冒称上游行情时钟已核实。两个资金snapshot writer显式推进updated_at，避免相同payload重写时最近持久化时钟不前进；created_at不改。
6. 选股页仅修简短说明：未知基本面不再显示“关键字段齐全”；补充字段提示未参与评分；历史资金日期、日频回退、采集与上游时钟区分。无新看板、无布局改变、无额外HTTP。

## 验证

- 新增16项数据合同测试+5项Node前端文案测试，定向57项通过（含既有daily任务/去重/保存/PIT及v0.6UI兼容）。
- 全套886项执行，885通过、1项跳过；JS语法检查通过。
- 12:29只读生产验证三只：财务7字段和PB均有真实值（3/3）；PE亦可读。当前已午休，南大/拓斯达采集超过20分钟、通化无盘中资金，均准确标记collection_expired/missing，不声称12:29仍实时。
- 新财务元数据经`_snapshot_candidates`不可变快照序列化保留；实际保存链的tracker优先合并`explain.raw_metrics`，不需要改冻结writer。
- 修复前后source/dependencies双指纹相同，冻结目录git diff为空。原两份无关docs脏改保留。

### 独立QA补充（12:36）

- 当前v0.4.4配置`min_roe`为空，实际评分权重、交易分级及交易计划不依赖EPS/ROE/PB等财务字段；通用value/quality/completeness只作为旧诊断保留，不进入当前舆情评分。实际策略测试已验证财务字段有值或为空不改变分数、因子与交易分级。因此本轮先选后补不是遗漏当前评分依赖；未来若启用财务硬过滤，须另行扩展评分输入，不能沿用“仅补充”的结论。
- 补了一处文案边界：日频资金也缺失时不得显示“使用已完成日频”。已同时收紧新adapter与UI，并新增真实v0.4.4资金回退与财务评分/分级等价测试。
- 独立定向72项全部通过，JS语法与`git diff --check`通过。本节修正后未重复全套测试；上方886项是独立QA前的全套记录。
- 12:36真实只读验证：三只股票财务7字段及PB均可读，真实值经补充与快照序列化保留；原评分EPS仍为null，未提交选股或写生产数据。新证据`root-independent-qa-readonly.json`使用当前时钟字段`collection_trade_date/provider_trade_date`，取代早先只读探针的旧字段格式。
- 同一InnoDB RR事务的借用连接已核对；两项冻结指纹仍与修复前一致。独立日历来源`tushare.trade_cal`返回下一开市日为2026-12-07，下次自然09:35链仍待实际触发。

证据：workspace/output/selection-data-fix-20261204/（identity-before、live-readonly-context、targeted-tests、full-tests）。

## 边界与上线待办

- 本轮未补写历史24条、今日原09:35任务/快照/跟踪原价格与时间；不能把当前财报倒灌为历史当时输入。历史页面只修正解释，不补造历史字段。
- 不调参、不自动交易，不更改完整历史舆情回测409门。
- 正式09:35自动任务下一交易日自然触发才是完整调度/Worker/保存验收；当前只读传递与序列化验证不等于已自然触发。
- 不修09:25/其他manual物化的数据投影（涉及冻结实现），不得宣称全系统所有策略基本面都已进入打分。
- 发布仅需提交推送明确文件及验证本地/公网selection.js和HTML。CLI每次重新导入代码，静态文件直接读取，无需为此重启API/四Worker；先观测没有未完成的旧CLI实例。
- 父代理独立审查已完成；发布与生产核验记录见下节。

## 最终发布验收（12:38）

- 独立QA修正后重新执行全套：890项执行、889通过、1项跳过，见`final-full-tests.log`；Node语法和diff检查通过。
- 本地及公网共8项受保护/公开只读GET全部200：health正常、readiness为ready且accepting_jobs=true；选股HTML带新版本，selection.js与磁盘SHA-256完全相同（`6125c18cd913df2aa3601208c95b930599b358a305e4d0b23b481bebeb283319`）。未向磁盘或日志写登录令牌。
- 5个应用服务均active；未发现仍运行的旧每日选股CLI。仅更改每次启动重新导入的CLI和直接读取的静态文件，无需重启API或Worker。
- 只提交本轮明确文件，保留原有两份无关文档脏改。无生产业务数据写入、DDL、旧结果回填、策略调参或冻结指纹变化。
- 独立交易日历确认下一个开市日2026-12-07；09:35完整自然调度→Worker→自动保存仍待该时点实证，本轮不冒称已触发。
