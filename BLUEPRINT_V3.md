# 市场情报与实盘研究系统蓝图 v3
*(Market Intelligence & Research System Blueprint v3)*

- **版本**：`v3.0（Frozen at Stage 0）`
- **前置基线**：`v2 封版 PR #39 (be968e3)` / `v1 MVP 封版 PR #29 (2274cf8)`
- **联合定稿**：`Antigravity + Codex + 用户终审冻结`

---

## 1. 定位与最终交付目标

构建一套个人自用、只读非自动下单的 A 股实盘研究、纠错与量化评估系统。v3 在全面继承已封版 v1/v2 基线的基础上，面向**多维行情与估值底座、点时严格回放、一手官方事件确认与 Role 0 初评、全 31 行业评估与 0-LLM 影子对照、零来源 M3 `supersedes` 更正闭环、以及板块下钻受控龙头观察名单**完成完全体升级。

**最终交付目标**：每个交易日盘后运行单命令 `python -m market_intelligence.v3_daily run --allow-network`，在独立外部 `v3/` 私有存储之上稳定产出：
1. **扩容后的 7 块零来源极简中文日报**（无序号固定标题，严禁出现任何数据源名称、网站域名、URL、角标与内部证据 ID）：
   - `## 大盘数据`：三大指数（`000001.SH`、`399001.SZ`、`399006.SZ`）OHLC/收盘/涨跌、全市场总成交额与 5/20 日额比、31 行业上涨宽度与 Top 5 集中度、两融/资金代理变动；
   - `## 宏观与风险环境`：国内外宏观流动性/利率/通胀 Regime、真实波幅 TR/ATR(14) 与短期回撤预警、市场整体估值与拥挤度旗标；
   - `## 今日重要事件`：独立上限 `<= 5` 条，无严重事件时整块隐藏不跳号；经 Role 2 结构化质检（`KEEP / DOWNGRADE / DROP`），仅列当日新发或当日确认兑现的重大事件；
   - `## 板块数据`：申万一级 31 行业涨跌、成交额占比、PE(TTM)/PB 历史分位、行业内成分上涨宽度/离散度及量价/长上影线风险状态；
   - `## Top 3 板块研判与分级建议`：`0–3` 席；板块级 `L1–L5` 双证同向铁律不变，`L4/L5` 明示为持仓减持参考、空仓严格回避不抄底；**每席下方附 `1–3` 只确定性规则筛选的龙头标的“观察名单”**（严格 Observe-Only，`min_stocks_per_sector = 1, max_stocks_per_sector = 3`，剔除 ST、停牌与低流动性标的，严禁个股级买卖评级、目标价或仓位指令）；
   - `## 即将发生的重大事件`：先过重大性准入门槛再截独立 `<= 5` 条；已落地入“今日重要事件”者自动剔除；实行 3 自然日冷却与到期前最后交易日兜底，仅实际播出的未来条目写 ACK；
   - `## 近期追踪与更正速览`：近期已成熟 `T+1 / T+3 / T+5` 客观胜率、超额收益、误报率（FPR）与漏报率（FNR）速览，以及本期或近期零来源 M3 `supersedes` 事实勘误摘要。
2. **独立外部 `v3/` 私有资产**：上限 256 MiB 的点时多维行情/估值/成分/资金/宏观库、双时间轴事件与决议库、全 31 行业评估与 0-LLM Shadow 对照账本、不可变原稿 `.md` 与 `.eval.json`、以及独立运行目录发布的零来源 M3 `supersedes` 更正附页与修订链。

---

## 2. V3 边界修订、永久禁区与 V1/V2 零破坏铁律

### 2.1 Stage 0 正式启用的 3 项 V3 新能力边界
1. **受控龙头标的观察名单（`constituent_watchlist_observe_only_allowed = true`）**：
   - 允许在获批 `Top 3` 板块卡片下附 **`1–3` 只龙头标的观察参考**；
   - **严格 Observe-Only**：严禁个股级 `L1–L5` 买卖倾向、目标价、止盈止损点位、仓位比例或交易指令（`constituent_individual_signals_allowed = false`）；
   - **确定性代码筛选**：候选股必须来自冻结时点成分池与纯代码确定性规则（剔除 ST、停牌与低流动性标的，按成交额、流通市值与相对强度客观排序），**严禁 LLM 自由编造股票名称或代码**；
   - **独立白名单槽位**：仅在 V3 独立文本守卫的“Block 5 受控龙头观察栏”放行结构化 6 位股码，其余板块文本与自由文本继续严禁 6 位股码。
2. **数据源方案 1：双源自动降级行情策略**：
   - 主数据源为 **Tushare Pro**（标准库固定 TLS HTTPS 直调，读取本机用户环境变量 `TUSHARE_TOKEN`，绝不写入仓库或日志）；
   - 免 Token 备选与兜底为 **隔离 venv `AkShare`** + **既有 V2 公开源（`www.swsresearch.com`、`query.sse.com.cn`、`www.szse.cn`、`api.369.top`）**；
   - 保留合规本地 CSV/JSON 日表导入兜底与**每新增数据域最多 `2` 个候选源**的工程止损条款；
   - 既有 CI 锁文件 `requirements-baostock.lock` 保持零改动；GitHub Actions CI 与单元测试全程 **0 联网、0 Token 依赖**。
3. **轻量 3-LLM 固定顺序流水线**：
   - 在 **Role 1（研究分析师 Agent）** 与 **Role 2（独立风控与反方审校 Agent）** 前新增隔离上下文的 **Role 0（事件初筛定级 Agent）**；
   - Role 0 专为 Tier B 快讯给出结构化影响评估、方向倾向与板块映射建议并送入**人工快捷确认队列**（绝不自动将传闻或快讯标为 `confirmed`）；
   - V3 独立预算账本上限放宽至**单轮 `<= 5` 次 POST、单日 `<= 8` 次 POST**，仍坚持运行前前置预留全角色预算、用量已知时单角色最多 `1` 次重试、`unknown_usage` 当日熔断。

### 2.2 永久禁区与 V1/V2 零破坏铁律
- **永久非目标（严禁触碰）**：券商接口、程序化自动下单、自动仓位控制、资金账户操作、对外公开或收费投顾服务、**VPS 无人值守部署**、**Telegram 远程推送**、**KOSPI / SP500** 境外指数、**`sec_edgar`**、重型通用治理状态机、微服务、消息队列、向量数据库、复杂 RAG、无界多轮 LLM 互辩，以及**中文公告 PDF 全文抓取**（巨潮仅消费结构化标题与元数据）。
- **V1/V2 零破坏**：严禁修改 `market_intelligence/research.py`（`research.safe_text`）、`store.py`、`v2_contracts.py`、`contracts/v2_global_contract.toml`、`contracts/v2_sector_taxonomy.toml`、既有 V1/V2 历史测试，以及本机既有的 V1 外部文件与 `v2/` 实盘数据库。

---

## 3. 系统实现形态与核心数据链路

```text
双源行情/估值/成分/资金/宏观采集（Tushare Pro 主 + AkShare/SWS·SSE·SZSE·369 备，GET/POST 固定 TLS）
  + 官方一手源与中文快讯采集（GET/POST 接回 V1 四官方源 + bls_macro + 巨潮去股码；禁 PDF 全文）
  -> 分域证据门禁与双层批次落库（256 MiB V3 独立库；origin_kind + received_at <= as_of_utc 点时重建）
  -> 双时间轴事件库与分辨率引擎（四元组去重 + Tier A 幂等自动确认 / Role 0 初评入人工快捷确认队列）
  -> 全 31 行业点时复算（V2 F1–F14 + V3 F15–F23；前置锁定 max_allowed_level）
  -> 0-LLM Shadow 影子对照分支（与正式链路共享冻结输入，按日同步记录评估对照账本）
  -> 轻量 3-Role LLM + 确定性裁决流水线（四维外发封口 + Prompt 裁剪压缩 -> Role 0 -> Role 1 -> Role 2 [N>=15 护栏 + KEEP/DOWNGRADE/DROP] -> 固定 5 步裁决）
  -> Role 4/F24 确定性龙头观察名单筛选（仅对获批板块在代码侧输出 1–3 只 Observe-Only 标的）
  -> Role 3 确定性极简主编（7 块无序号正文 + 中英文零来源泄露硬终检 + 受控股码槽位检验）
  -> 单事务原子双落盘（不可变原稿 .md + .eval.json + 全溯源台账）
  -> 零来源 M3 supersedes 更正闭环（独立 run 目录附页 + 分表评估）与双轨前瞻验收
```

- **实现形态**：单仓模块化 Python 3.12 应用 + 独立外部 `v3/` SQLite WAL 与 JSON 台账 + 标准库优先的固定顺序流水线（无常驻守护进程与重型框架）。
- **默认离线与非 CI 联网门禁**：所有测试与 CI 在 `0` 网络下全量可测；真实抓数与 LLM 请求强制要求非 CI 环境及显式 `--allow-network`。

---

## 4. 完整公式契约（V2 `F1–F14` 冻结保留 + V3 `F15–F24` 增量扩展）

V3 完整继承 V2 `contracts/v2_global_contract.toml` 中冻结的 **`F1–F14`** 全部口径与阈值（其中 `F14` 在 V3 正式接入带 `released_at_utc` 截断的合规宏观序列，保持原相邻两期变化计算语义），并通过 `contracts/v3_extension.toml` 注册 **`F15–F24`**。

**影子验证前置原则**：全部 V3 新增公式（`F15–F24`）在通过 `S3` 0-LLM Shadow 消融验证并显式升级契约版本前，均保持 `shadow_only_until_validated = true`，仅作为风控预警、区块展示或影子统计，**绝不越权改变 V2 既定方向档位门限**。

| 编号 | 代码标识 | 中文名称与口径定义 | 层级 (`tier`) | 最小样本 (`min_trading_days`) | 缺数原因码 (`missing_reason_code`) | 影子前置 / 共振防重复 |
|---:|---|---|---|---:|---|---|
| 15 | `sector_valuation_percentile` | **板块 PE(TTM)/PB 历史分位**：在 `>= 3` 年同口径历史估值窗内计算并列平均秩分位，仅作风控预警与 Block 4 展示 | `valuation_aux` | 720 | `insufficient_valuation_history` | 可选；先经 Shadow 验证 |
| 16 | `macro_liquidity_regime` | **宏观流动性与期限利差 Regime**：综合利率/SHIBOR/LPR/国债利差/社融与海外 CPI·非农，仅作 Role 2 旗标与 Block 2 展示 | `macro_regime` | 2 | `insufficient_macro_regime` | 可选；绝不单独发买卖 |
| 17 | `event_post_anchor_ar` | **事件确认锚后逐日异常收益 `AR_t`**：仅取 `open_utc > confirmed_anchor_utc` 的已完成交易日检验确认锚后收益 | `event_study` | 2 | `pending_event_study_window` | 可选；**禁与 F13 重复计票** |
| 18 | `event_multi_day_car` | **事件多日累计异常收益 `CAR(1..k)`**（`k ∈ {3, 5}`）：用于后劲验证与复盘归因，不替代 `F13` 短窗门禁 | `event_study` | 4 | `pending_event_car_window` | 可选；**禁与 F13 重复计票** |
| 19 | `market_sector_tr_atr14` | **真实波幅 TR / ATR(14) 与波动扩张比**：基于前收与当日 OHLC 计算 ATR(14)；缺 H/L 时安全退回 V2 `F5` | `optional_ohlc` | 15 | `missing_ohlc` | 可选；先经 Shadow 验证 |
| 20 | `intraday_amplitude_upper_shadow` | **日内振幅与长上影线比率**：结合放量状态识别高位冲高回落派发陷阱；缺 O/H/L 时不阻断核心信号 | `optional_ohlc` | 1 | `missing_ohlc` | 可选；先经 Shadow 验证 |
| 21 | `sector_breadth_top5_concentration` | **31 行业上涨宽度与 Top 5 成交额集中度**：仅靠 31 个申万一级行业日线即可全时计算的广度与资金虹吸指标 | `market_breadth` | 1 | `insufficient_coverage` | 必算（`optional=false`）；先经 Shadow 验证 |
| 22 | `constituent_breadth_dispersion` | **行业内成分股上涨宽度与收益离散度**：严格基于冻结时点成分股截面计算上涨占比与收益分位差 | `optional_constituent` | 1 | `missing_constituent_data` | 可选；缺源不填零 |
| 23 | `margin_and_connect_flow_proxy` | **两融余额/净买入与北向代理变动**：显式区分交易所官方披露与估算代理；缺源时严格返回缺失码绝不填零 | `optional_flow` | 2 | `missing_flow_data` | 可选；先经 Shadow 验证 |
| 24 | `sector_leader_watchlist_filter` | **板块龙头观察标的确定性筛选器**：仅对获批板块在代码侧按流动性/市值/RS 筛选 1–3 只观察标的与客观量价要点 | `watchlist_observe` | 5 | `missing_constituent_data` | 可选；严格 Observe-Only |

---

## 5. 双审 10 条硬防线（V3-S0 契约化，S1–S6 全程落地）

1. **防线 1（256 MiB V3 独立存储与单向只读迁移）**：采用独立 `v3/` 外部目录与独立 SQLite `application_id` / `user_version`（上限 `268,435,456` 字节即 256 MiB、`max_page_count = 65536`），彻底摆脱 V2 `2400` 页（约 10 MiB）硬顶；提供 `v2/ -> v3/` 只读单向导入工具，绝不写回或修改 V2 库。
2. **防线 2（双层批次防时间穿越）**：所有市场批次必须声明 `origin_kind`（`live_capture` / `historical_backfill` / `revision`）与 `received_at`。正式与影子运行重构时点视图时，**必须按 `received_at <= as_of_utc` 重建“当时已收且生效版本”**（绝不仅按最新 `is_active = 1` 查询）；历史回补批仅用于此后窗口预热，历史回放显式标记 `backfill_assisted_replay` 且绝不混入前瞻实盘统计。
3. **防线 3（事件点时重建与幂等核验）**：彻底修复条目转换时透传四元组 `(subject, action, object, report_period)` 与改期标志的问题；跨期归并强制要求**非空可比报告期**；`v3_event_resolution` 以 `(event_id, evidence_digest, rule_version)` 为幂等键，强验 `direction` 与 `actual_event_date <= trade_date`；**仅 Tier A 一手官方源 + 精确四元组 + 明确已发生兑现证据 + 无传闻词** 允许规则自动标为 `confirmed`，Tier B 严禁自动确认并由 Role 0 初评后进入人工快捷确认队列；`load_events_as_of` 与 `query_due_reminders` 统一采用定长标准化 UTC 截点完整重建行业、影响、方向、状态与提醒 ACK。
4. **防线 4（四维外发封口与 Prompt 裁剪压缩）**：在 `v3_outbound_policy.json` 中显式注册全部 V3 新源与扩展出站字段（含 `v3_macro_regime`、`v3_ohlc_risk_flags`、`v3_valuation_pct`、`v3_breadth_flow`、`v3_event_study`、`v3_mature_hit_rate`、`role0_triage_projection`）；代码硬性封死“空许可集放行”与“未知许可默认值放行”（`allow_empty_license_set = false`、`default_unknown_license = "deny"`）；单个非核心事件源缺许可时采用 `strip_source_only` 仅剥离该源事件而不连坐整期降级；发往模型前执行重大性上限裁剪（`<= 25` 条）与 `> 6` 条同类主题聚类压缩。
5. **防线 5（GET/POST 统一传输、放弃 PDF 全文、中英文零来源终检）**：采集传输层统一支持严格 TLS + 固定公网 IP 的 `GET` 与 `POST`（打通巨潮深沪、美联储、港交所、英伟达 IR 与 BLS 宏观，同时支持 V1 既有证据导入）；**永久禁止中文 PDF 全文抓取**，巨潮公告仅消费标题与结构化元数据并在入库前剥离 6 位个股代码聚合成板块催化；Role 3 终检在中文署名规则外新增英文署名拦截（如 `According to / Source: / Per ...`），仅 Block 5 受控龙头观察栏放行结构化 6 位股码。
6. **防线 6（2026–2027 完整法定日历与传输稳健性）**：内置覆盖 `2026-01-01` 至 `2027-12-31` 的完整 A 股法定交易日历（显式包含元旦、春节、清明、劳动节、端午、中秋、国庆休市及调休窗口）；采集侧实现深交所偶发连接重置指数退避重试、申万 `sw_index` `14:57:30` 未落盘延迟重试，以及伴生评估文件原子写与并发文件锁。
7. **防线 7（0-LLM Shadow 预算硬隔离）**：`shadow` 影子对照模式默认严格 **0 次 LLM POST**（与正式流水线共享相同冻结市场/事件输入与脱敏投影，对比基线规则与候选公式输出）；确需联调 `--shadow-with-llm` 时强制写入独立隔离的影子预算 SQLite，绝不挤占正式日报预算。
8. **防线 8（全 31 行业评估分母与客观漏报真值）**：每日评估不再只记录上榜 0–3 席，而是强制冻结全部 31 个申万一级行业当日的公式状态、阻断原因码与后续收益路径；分 `T+1 / T+3 / T+5` 与买卖双边以**相对 `000001.SH` 超额收益**（买入 `>= +1%`、卖出 `<= -1%`）定义客观真值，准确核算 `FP/(FP+TN)` 误报率与 `FN/(TP+FN)` 漏报率，并将漏报精细归因至 `formula_not_met` / `event_unconfirmed` / `risk_downgraded_or_rejected` / `top3_truncated` 四桶。
9. **防线 9（Role 2 防小样本毒害与结构化事件裁决）**：Role 2 读取历史胜率统计时严格限于 `formal` 正式记录且 **`settled_at <= as_of_utc`**；**任意单一统计桶样本数 `N < 15` 时严禁向 LLM 传入百分比胜率**，只允许传递 `insufficient_sample(n)` 防止过拟合偏见误导裁决；将 Role 2 的 `event_audit_notes` 升级为逐事件结构化裁决枚举（`KEEP / DOWNGRADE / DROP`）；Block 6 先执行重大性筛选再截 `Top 5`，且仅对实际渲染输出的未来提醒写回 ACK 冷却。
10. **防线 10（零来源 M3 `supersedes` 更正闭环与四类记录硬隔离）**：在库表与运行目录两级强制隔离 **`formal` / `shadow` / `replay` / `drill`** 四类记录（防演练或回放污染正式胜率）；`v3_corrections.py` 沿用追加式唯一前驱 `supersedes` 链与单事务防分叉锁定，已落盘的原稿 `.md` 与 `.eval.json` 绝对字节级不可变，更正发布至独立 run 目录的零来源附页（重新通过中英文终检、跳过未来提醒 ACK、并在评估中分别记录原预测表现与更正后分表表现）。

---

## 6. 治理、编排与工程止损条款

- **轻量三角色 + 确定性组件顺序编排**：
  1. **Role 0（事件初筛定级 Agent，LLM）**：隔离读取已脱敏且通过 4D 许可的 Tier B 快讯摘要，输出结构化影响板块、事件重要性分级与人工快捷确认待办建议；
  2. **Role 1（研究分析师 Agent，LLM）**：读取全 31 行业公式/预警、合规宏观与已确认/高优事件投影，生成事件解读与 Top 3 板块草案（`L1–L5`）；
  3. **Role 2（独立风控与反方审校 Agent，LLM）**：隔离上下文直读同一冻结快照、`N >= 15` 合格样本胜率提示与公式风险旗标，输出板块裁决（`APPROVE / DOWNGRADE_TO_OBSERVE / REJECT`）与逐事件结构化裁决（`KEEP / DOWNGRADE / DROP`）；
  4. **确定性后置裁决器 + `F24` 龙头观察筛选 + Role 3 确定性极简主编**：固定 5 步锁定 `L1–L5` 板块信号，纯代码筛选 1–3 只 Observe-Only 观察标的，组装 7 块正文并通过中英文终检后原子双落盘。
- **预算与止损硬锁**：
  - 单轮 POST 上限 `5`、日上限 `8`，运行前同时前置预留 Role 0/1/2 预算；
  - 新数据域最多适配 `2` 个候选源，超出即触发止损回退合规备选/本地日表；
  - 严禁为凑数调参过拟合或回填当前成分至历史分类窗口；禁止多轮 LLM 互辩。

---

## 7. 完整 7 阶段路线图（`V3-S0 → (V3-S1 ∥ V3-S2) → V3-S3 → V3-S4 → V3-S5 → V3-S6`）

| Stage | 并行/顺序关系 | 核心模块与改动范围 | 阶段验收边界 |
|---|---|---|---|
| **V3-S0** | 起始冻结基线 | `AGENTS.md`、`BLUEPRINT_V3.md`、`contracts/v3_extension.toml`、`v3_contracts.py`、`test_v3_contracts.py`、`DELIVERY_STATUS.md` | Stage 0 全部正负例与交叉一致性校验通过，Codex 盲审 `PASS`，双平台 CI 全绿，人工合并 PR #40 |
| **V3-S1** | 与 V3-S2 并行 | `v3_market_store.py`（256 MiB 点时库 + `v2->v3` 导入）、`v3_calendar.py`（2026–2027 完整法定日历）、`v3_market_collect.py` & `v3_history.py`（方案 1 双源降级、GET/POST TLS、OHLC/估值/成分/资金/宏观回补与重试） | `0` 联网离线全绿；非 CI 实网至少打通双源降级路径与多维日线/估值/资金点时重建无穿越 |
| **V3-S2** | 与 V3-S1 并行 | `v3_event_store.py`（256 MiB 点时重建事件库）、`v3_sources.py`（GET/POST 一手四源 + `bls_macro` + 巨潮去股码、禁 PDF）、`v3_event_resolution.py`（四元组与报告期校验、Tier A 幂等确认、Role 0 快捷确认队列、聚类与 Block 6 过滤） | 离线负例覆盖跨期防误并、幂等去重、传闻不自确认、点时截断零泄漏，且实网抓通官方四源与三快讯 |
| **V3-S3** | 依赖 S1 + S2 | `v3_evaluation.py`（先于新公式上线的全 31 行业评估分母、漏报真值与四桶归因、0-LLM Shadow 对照分支、`backfill_assisted_replay`、文件并发锁） | 证明 `shadow` 默认 `0` LLM POST、`replay/drill/shadow` 绝不污染 `formal`、31 行业 FPR/FNR 手算对齐 |
| **V3-S4** | 依赖 S3 | `v3_formulas.py`（激活 `F14` + 实现 `F15–F23`）、`v3_watchlist.py`（`F24` 确定性龙头 Observe-Only 筛选） | 全部新公式通过手算基准、缺失码安全降级、禁与 `F13` 复算、以及 S3 0-LLM Shadow 对照消融 |
| **V3-S5** | 依赖 S2 + S4 | `v3_outbound.py`、`v3_budget.py`、`v3_review.py`（3-LLM 编排 + `N>=15` + `KEEP/DOWNGRADE/DROP`）、`v3_brief.py` & `v3_brief_guard.py`（7 块模板 + 英文署名 + Block 5 受控股码槽位）、`v3_corrections.py`（零来源 M3 更正） | 全套终检/预算/角色/M3 防分叉负例离线全绿，V1 `research.safe_text` 与 V2 套件 0 回归 |
| **V3-S6** | 依赖 S5 | `v3_daily.py`（`run/backfill/confirm/correct/signoff/report/summary`）+ 全链路负例矩阵 + 双平台 CI + 双轨实盘与 M3 验收 | 达成 **轨 1 `V3_ENGINEERING_CLOSED`** 封版并启动/完成 **轨 2 `V3_RESEARCH_VALIDATED`** |

---

## 8. V3 扩容 7 块零来源极简中文日报规范

### 8.1 7 块无序号标准骨架（固定标题，严禁数据源名/URL/域名/角标/内部 ID）

```markdown
# 盘后实盘研究简报 · YYYY-MM-DD

## 大盘数据
- 三大指数（000001.SH / 399001.SZ / 399006.SZ）收盘、涨跌幅与关键量价状态
- 全市场总成交额、5日/20日均额比、31行业上涨宽度/Top5集中度及两融资金代理变动（缺项如实注明）

## 宏观与风险环境
- 国内外宏观流动性与期限利差 Regime 状态
- 市场 ATR(14)/波动率与短期最大回撤预警、整体估值/拥挤度风控旗标

## 今日重要事件
（独立上限 ≤5 条；无严重事件时整块隐藏不跳号；经 Role 2 KEEP/DOWNGRADE/DROP 质检）
- 事件摘要与关联板块影响判断（事实与推断明确分层）

## 板块数据
- 全市场申万一级行业涨幅榜与成交概览（31/31 覆盖）：涨跌幅、成交额占比、PE/PB 历史分位、行业内成分宽度/离散度及量价/长上影风险状态

## Top 3 板块研判与分级建议
（0–3 席；无双证同向一律锁死【L3 观察】；L4/L5 明示为持仓减持参考、空仓严格回避不抄底）
- 【级别｜板块名】核心依据（公式要点 + 已确认催化）｜触发/关注条件｜风险提示与失效条件
  - 观察名单（Observe-Only，1–3 只）：股票名称（6位代码）｜客观成交额/相对强度要点（严禁个股评级、目标价与仓位建议）

## 即将发生的重大事件
（先经重大性筛选再截独立 ≤5 条；已落地入“今日重要事件”者自动剔除；仅实际输出条目写 ACK）
- 预计日期｜事件主题与关联板块｜当前状态（距发生还剩 X 天 / 今日到期）｜下一步核实要点

## 近期追踪与更正速览
- 近期成熟 T+1 / T+3 / T+5 客观胜率、超额收益、误报率（FPR）与漏报率（FNR）摘要（样本不足 15 条如实提示）
- 本期/近期零来源 M3 更正摘要（无更正时如实注明暂无更正记录）
```

---

## 9. 双轨真实验收标准与变更控制

### 9.1 双轨验收标准（严禁以离线测试冒充实盘业务验收）
- **轨 1：工程封版（`V3_ENGINEERING_CLOSED`）**：
  1. 冻结契约与阈值指纹下，在独立 `v3/` 目录完成连续 **`>= 5` 个真实交易日**的正式 **3-LLM（Role 0/1/2）** 完整运行与人工逐期 `signoff approved`（排除任何退化观察日，允许全 `L3` 观察）；
  2. 完成至少 **`1` 次**独立受控 M3 `supersedes` 零来源更正演练并验证不可变原稿、独立附页与分表评估；
  3. 全仓产品与治理套件在 Ubuntu & Windows 双平台 GitHub Actions CI 全部绿灯（`0` 跳过异常、`0` V1/V2 回归）。
- **轨 2：研究有效性验证（`V3_RESEARCH_VALIDATED`）**：
  1. 日常持续滚动累计 **`>= 20` 个真实交易日**且 **`>= 30` 个按 `(trade_date, sector_code)` 去重**的成熟 `T+5` 方向样本；
  2. 输出正式 V3 相对 V2 基线的 0-LLM Shadow 消融对比与误报/漏报归因报告，检验方向建议与风控过滤是否带来真实研究增量。

### 9.2 蓝图变更控制
本《蓝图 V3》经用户确认在 V3-S0 冻结后，任何能力开关、公式口径/阈值增删、数据源变更、或双轨验收下限调整，必须通过 Git 提交审校与 `project-state/DELIVERY_STATUS.md` 透明记录，并先通过 `contracts/v3_extension.toml` 与 `v3_contracts.py` 全部不变量校验。
