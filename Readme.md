# 📈 Stocks-Master

> **A 股 & 跨市场多策略量化系统** —— 集「A 批价格因子选股与前向信号回测」、「23 个严格零未来函数 ETF/QDII 策略与 JEV 动态仲裁」、「模拟/实盘做 T 台账与一票一策网格拯救」于一体，支持 GitHub Actions + Azure VM + Cloudflare Pages 全自动盘后更新与零成本云端部署。
>
> 🌐 **在线 Demo 演示站**：https://stocks-master-demo.pages.dev/ （公开演示版，采用模拟 ETF 台账，不连接个人实盘数据）

[![Python](https://img.shields.io/badge/Python-3.11%2B-blue?logo=python)](https://www.python.org/)
[![React](https://img.shields.io/badge/React-18-61DAFB?logo=react)](https://react.dev/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-green?logo=fastapi)](https://fastapi.tiangolo.com/)

> ⚠️ **免责声明**：本项目仅为量化策略研究与技术演示，所有选股、融合与回测结果**均不构成任何投资建议**。股市有风险，入市需谨慎；任何依据本项目输出进行的交易，后果由使用者自行承担。回测使用历史数据，未来表现不保证复现历史结果。

---

## 核心特性

| 特性 | 说明 |
|------|------|
| 🔄 **全自动运行** | GitHub Actions 每交易日 16:35 / 18:35 兜底 dispatch 自动选股 → 融合 → 回测 → 提交，21:00 静默停摆检测开告警 issue |
| 🧬 **A 批价格因子池** | 注册表驱动的预注册存活因子（量价相关/成交稳定/偏度/波动比/位置/极值日/非流动性），公式 1:1 复用因子池文法 |
| 🛡️ **多重质量关** | 综合评分 → 趋势闸门 → 相对强度过滤 → 流动性门槛 → 趋势守卫 → 集中度控制 |
| 🎯 **动态自适应** | 市场状态（上行/防御/震荡）实时判定，权重/仓位/止损随 regime 动态调整，含组合回撤熔断 |
| 📈 **信号级回测** | 每个信号日独立存档，锁定当日清单、次日开盘买入、含真实交易成本滚动验证 |
| 💾 **云端缓存** | Supabase 跨环境复用，断点续跑；K 线 parquet 经 actions/cache 跨 run 持久化 |
| 🌐 **Web 看板** | React + FastAPI，支持 Render / Cloudflare Pages 部署，静态快照首屏毫秒级 |
| ⚡ **JEV 前沿策略矩阵** | 23 个严格 `t-1` 零未来函数实盘级策略（A 股 ETF + QDII 跨市场 + 逆回购），全动态评分与实操指南 |
| 💼 **实盘交易与网格拯救** | Supabase 云端台账、一键预填/粘贴文本识别/自动算费，以及一票一策非对称做 T 拯救回测 |
| 🧪 **研究闸门体系** | 因子挖掘（预注册文法 + BH-FDR/Bonferroni）、ML 因子 OOS 门控、walk-forward 月度重验 |

---

## 系统架构

![系统架构图](docs/images/architecture.png)

---

## 每日选股流程（A 批价格因子框架）

### 1️⃣ 因子池扫描（12 个价格因子，注册表驱动）

| 因子族 | 因子 | 逻辑 |
|--------|------|------|
| 量价相关 | PVCorr20 / PVCorr60 | 收盘与成交量的滚动相关性（资金确认度） |
| 成交稳定 | CVAmt20 / CVAmt60 | 成交额变异系数（筹码承接稳定性） |
| 收益偏度 | Skew20 / Skew60 | 日收益偏度（尾部形态） |
| 波动比 | VRatio20_120 / VRatio10_60 | 短长窗口波动比（波动收缩/放大） |
| 位置·距低点 | DistLo10 / DistLo60 | 距近端低点位置（超跌/突破语义） |
| 极值日 | MaxRet10 | 近 10 日最大单日涨幅（2026-09-27 置换接替 Vol20） |
| 非流动性 | Illiq20 | Amihud 非流动性 |

每个因子先查 Supabase 缓存 → 未命中现算 → 产出 `stock_data/Stock-Selection-<Factor>-<YYYYMMDD>.csv`。
因子公式 1:1 复用 `smcore/strategy/factor_zoo.py` 的 `compute_factor`，标签/归因的唯一真源是 `smcore/strategy/factor_types.py`，新因子按同一注册表协议接入即可让融合/权重/报告全自动跟进。

> ⚠️ **口径说明**：上表为 CI 检查清单与因子注册表的「12 项」口径；仓库工作区最新版本已将 `VRatio10_60` 移入 `factor_types.RETIRED_STRATEGY_NAMES`（`scripts/zoo_factor_strategy.py` 同步移除该行），当前实际产出 **11 个**因子文件，提交后以代码为准。

### 2️⃣ 融合与质量关

综合评分（命中数加权）→ 趋势闸门（下行防御剔除纯均值回归）→ 相对强度过滤（阈值随市浮动，`risk_config.json: regime_filter`）→
流动性门槛（信号日成交额 < ¥1亿剔除）→ 市场状态自适应权重（波动率分位 S 型 +
regime + 组合回撤熔断）→ 趋势守卫（价格低于 MA20 超 12% 剔除）→ 板块/策略集中度控制 →
最终清单 ≤15 只（`Daily-Action-List-*.csv`，次日起前向持有）。

### 3️⃣ CI 触发链（全自动，GitHub 内闭环）

每个交易日（北京时间）：

- **16:35 / 18:35** 「每日选股兜底触发」（`daily-pick-trigger.yml`，cron `35 8/35 10 * * 1-5` UTC）dispatch 每日选股，稀疏槽位 + gate 防重，16:35 失败 18:35 自动重试；
- **每日选股**（`daily-pick.yml`）：全宇宙 K 线刷新（actions/cache 暖路径 ~50min，冷启动 ~2h，预算 150min）
  → A 批因子 → 融合清单 → 前向信号回测 → web_data 静态快照 → 自动提交并校验落库；
- **21:00** 静默停摆检测（cron `0 13 * * 1-5` UTC）：最新 DAL ≥10 天未落库即自动开告警 issue（防「该跑没跑」无信号）；
- 辅助流水线：`daily-holdings.yml` 持仓分析推送、`monitor.yml` 策略衰减/纸盘模拟、`walk-forward.yml` 自适应权重月度重验、`tests.yml` pytest。

### 4️⃣ 前向信号回测

- 每个信号日独立存档 `Multi-Backtest-{日期}-{summary,equity,trades}.csv`：
  锁定当日清单，次日开盘买入，持有 `HOLD_DAYS=12`（不足则滚动更新），滑点 0.1%；
- 出场：波动率自适应基线（止盈 +6% / 移动止盈 5% / MA60 破位 / −8% 硬止损，`risk_config.json: exit`），
  含 +4% 触发的部分止盈（1/3 仓位、最多 2 档）+ 组合回撤熔断；
- 交易成本：佣金万 2.5（单笔最低 5 元）+ 卖出印花税千 0.5（`smcore/backtest/engine.py`）；
- 网站回测面板按 **30 个信号日**周期聚合（可切近一年），历史批次点选懒加载。

### K 线缓存持久化（stock_data/k_data，不入 git）

分桶 parquet 曾破 GitHub 100MiB 硬限阻断自动提交，2026-09-30 起**完全移出 git**，
跨 run 持久化靠三层：

1. **actions/cache**：每日选股刷新后立即落，次日恢复（暖路径的主通道）；
2. **候选池引导快照** `daily_cache/candidate_codes_*.pkl`：CI 冷启动的唯一宇宙来源，
   `python scripts/refresh_candidate_universe.py` 月度刷新（仅本地，需 akshare）；
3. **数据守卫**：非正收盘价 / 复权断层 / 缩放失真自动剔除，
   `python scripts/data_quality_report.py` 出月度清单供人工换源复核。

---

## 快速开始

### 本地运行

```bash
# 1. 安装依赖（Python 3.11+）
pip install -r requirements.txt        # CI 精简部署另见 requirements-cloud.txt

# 2. 配置 .env（可选，Supabase 缓存层）
cp .env.example .env                   # 填入 SUPABASE_URL / SUPABASE_KEY

# 3. 一键启动后端 + 前端（两个窗口）
stocks-master.bat
#   后端 http://localhost:8000  前端 http://localhost:5173
# 或分别启动：
#   python app.py                      # FastAPI（backend.main:app）
#   cd frontend && npm install && npm run dev

# 4. 前端构建 / Cloudflare Pages 部署
cd frontend && npm run build           # 产物 dist/，含 copy-web-data.mjs 拷贝快照
deploy-pages.bat                       # 导出快照 → 构建 → wrangler pages deploy

# 5. 命令行选股（A 批因子，需先有 K 线缓存）
python scripts/zoo_factor_strategy.py --date 20260916
```

### 全云端运行（零成本）

1. 推代码到 **GitHub 私有仓库**；
2. 在 GitHub Secrets 配置 `SUPABASE_URL` / `SUPABASE_KEY`（可选邮件/COS）；
3. 启用 GitHub Actions：每交易日自动选股 → 融合 → 回测 → 推送；
4. Web 看板二选一：Render 连接仓库部署（`render.yaml`），或 Cloudflare Pages（`deploy-pages.bat` / `wrangler.toml`，项目名 `stocks-master`）。

详见 `SETUP_GUIDE.md`、`DEPLOY_CLOUDFLARE_PAGES.md`、`DEPLOY_RENDER.md`。

---

## 目录结构

```
Stocks-Master/
├── smcore/                        # 共享内核
│   ├── data/                      #   K线/行情获取（hithink / akshare / baostock / Tdx 回退链）
│   ├── indicators/boll.py         #   Boll 带计算
│   ├── strategy/                  #   因子池 factor_zoo/factor_engine、融合 fusion.py、
│   │                              #   自适应权重 adaptive_weights、regime_filter、risk_config.json
│   ├── strategies/                #   已退役复合策略（仅遗留回放子系统使用）
│   ├── backtest/                  #   前向信号回测引擎 engine.py / signal_backtest.py
│   ├── frontier/                  #   前沿研究（JEV、因果事件、扩散压力、OFI、多智能体 RL 等）
│   └── portfolio/ risk/ storage/ notify/ config/ utils/
├── backend/main.py                # FastAPI 后端入口（看板 API / 交易记录 / 回测查询 / admin）
├── frontend/                      # React 18 + Vite + Tailwind（Web 看板）
├── scripts/                       # 流水线脚本（zoo_factor_strategy / daily_backtest /
│                                  #   prepull_klines / export_web_data / prewarm_dashboard / strategy_cache …）
├── tests/                         # pytest 测试
├── .github/workflows/             # 每日选股 / 兜底触发 / 持仓推送 / 策略监控 / 月度重验 / 测试
├── stock_data/                    # 结果产出（DAL / Multi-Backtest / Stock-Selection …）
├── docs/                          # 架构文档与设计稿
├── app.py                         # uvicorn 启动入口
├── stocks-master.bat              # Windows 一键启动（后端 + 前端）
├── deploy-pages.bat               # Cloudflare Pages 一键部署
├── render.yaml                    # Render 部署定义
├── requirements.txt               # Python 依赖（CI 完整版）
└── requirements-cloud.txt         # Render 精简模式依赖
```

---

## 配置

### Secrets（GitHub Actions）

| Secret | 用途 | 必需 |
|--------|------|------|
| `SUPABASE_URL` / `SUPABASE_KEY` | Supabase 缓存层 / 云端恢复 | 推荐 |
| `HITHINK_FINANCE_API_KEY` | 同花顺官方云 API（云端最快 K 线源，缺失自动降级 akshare） | 推荐 |
| `SMTP_HOST` / `SMTP_PORT` / `SMTP_USER` / `SMTP_PASS` / `SMTP_TO` | 邮件推送 | ❌ |
| `COS_SECRET_ID` / `COS_SECRET_KEY` / `COS_BUCKET` / `COS_REGION` | 操作清单 COS 存档 | ❌ |

### 环境变量（节选）

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `KLINE_BACKEND` | `hithink` | K线数据源（`hithink` / `akshare` / `baostock`） |
| `TDX_ENABLED` | `auto` | 通达信直连（海外 Runner 建议 `0`） |
| `HOLD_DAYS` | `12` | 前向回测持有天数 |
| `RENDER_LITE` | 自动 | 512MB 容器自动进精简模式（重内存端点返回 503） |
| `TRADES_BACKEND` | `auto` | 交易记录存储（`supabase` / 本地） |

---

## 技术栈

| 层 | 技术 | 部署 |
|----|------|------|
| 数据层 | 同花顺 Financial-API / akshare / baostock / pytdx + Supabase | GitHub Actions |
| 策略层 | Python 3.11+，numpy，pandas，jieba | GitHub Actions |
| 回测层 | 自研信号回测 + backtrader（遗留策略回放） | GitHub Actions |
| 后端 | FastAPI + uvicorn + httpx（PostgREST 直连） | Render |
| 前端 | React 18 + Vite + Tailwind CSS | Render / Cloudflare Pages |
| 缓存 | Supabase（PostgreSQL） + GitHub actions/cache | Supabase / GitHub |
| 定时 | GitHub Actions schedule + workflow_dispatch | GitHub |

---

## 关键结果与数据

### 前沿策略矩阵与实盘交易管理（2026-12 更新）

- **统一严格实盘回测口径**（`scripts/generate_all_eight_frontier_curves.py`）：全站 23 个策略均采用 **`t-1` 收盘信号、零未来函数、真实交易规费** 滚动模拟，覆盖 A 股四大 ETF（`510300`、`159915`、`510880`、`518880`）、跨境 QDII ETF（`513100 纳指ETF`、`513500 标普500ETF`）与国债逆回购；时间周期统一为 **`周（近5日）→ 双周（近10日）→ 月 → 季 → 年 → 全部`**。
- **跨市场代表表现（2015-01-05 ~ 2026-12-14）**：`🌐 全球全天候平价` 累计 `+157.16%`（年化 `+8.54%`、最大回撤 `-7.90%`、卡玛 `1.08`、夏普 `0.94`）；`🚀 全球Top2动量` 累计 `+448.22%`（年化 `+15.92%`、最大回撤 `-18.82%`）；`🌊 时序扩散` 累计 `+112.52%`（最大回撤 `-7.79%`、卡玛 `0.87`）。
- **全动态 JEV 评分**：`FrontierAiSection.jsx` + `jevRegimeEngine.js` 基于沪深 300 与 `MA20/MA60` 实时状态权重及回测 `Calmar / Sharpe` 动态评分（无硬编码），自动选出唯一执行主策略并附带 `📖 策略实操指南`。
- **实盘做 T 台账与拯救回测**：`TradeManager.jsx` 支持持仓快捷选股、`＋买 / －卖` 一键预填、成交文本粘贴解析与 A 股规费自动估算；`QuantRescueSection.jsx` 提供 `Guéant`、`Fernholz`、`Jev`、`Avellaneda`、`Almgren-Chriss`、`PPO` 六大做 T 算法全周期对比。
- **盘后自动部署**：`scripts/azure_daily_rescue_update.sh` 每日 `15:10` 自动更新收盘曲线与拯救回测并部署至 Cloudflare Pages。

以下为仓库内留档的样本外验证结论（详见 [`WALK_FORWARD_VALIDATION.md`](WALK_FORWARD_VALIDATION.md)）：

- **自适应权重 vs 等权（120 个信号日，2025-08-22 → 2026-09-18）**：累计收益 −13.50% vs −22.50%，**+9.00pp**；超额集中来自下行防御段（+17.80pp），上行/震荡段基本打平；高权重档前向收益 > 低权重档（单调性成立但不完美）。
- **参数扫描**：生产默认 `(shrinkage=0.4, FLOOR=3)` 为网格偏差档（+8.99pp），`(0,0)` 最优（+12.49pp）；改生产须走 `--recommend` 三重门控，由月度 CI 开 PR。
- **在线学习家族（ONS η=1.0）**：120 日样本 −3.93%，全场最优（比生产规则 +9.6pp）；但严格因果档（lag=hold+1）大幅恶化（−43%），**维持平行跟踪、不改生产**——该问题在报告中被明确标记为开放问题。
- **ML 叠加因子闸门**：Purged K-Fold 修复后三件套首次全部通过（平均 Rank-IC 0.189 / ICIR 0.694 / 正 IC 占比 78%），激活研究闸门，但未接入生产融合。
- **Alpha158 扩展轮挖掘（153 候选）**：`qtld60` Bonferroni 存活（ICIR −0.567、p=7.4e-08、分年同号率 100%）；半数新候选被正确判冗余；多个因子方向反转（A 股短周期反转特征）。

> ⚠️ 以上均为**历史样本统计**，样本扩容后结论可能翻转（报告内留存了两次翻转记录）；不构成对未来收益的承诺。

---

## 风险提示 / 局限

- **研究性质**：系统输出为因子打分与回测结果，不是投资建议；A 股存在涨跌停、T+1、政策等特有风险，回测无法完全覆盖。
- **信息集约定**：生产 `adaptive_weights` 读取历史 trades 时采用「信号日早于 Ti 即视为已知」的口径，部分输入收益在决策时点尚未完全实现；严格因果性影响幅度见 walk-forward 报告 §3。
- **数据源依赖**：免费数据源（akshare/baostock/同花顺）存在限流、字段变更与停牌/复权口径差异；K 线缓存损坏会直接阻断产出（已有覆盖度硬校验 + 告警兜底）。
- **小样本结论易翻转**：策略edge 估计基于有限信号日与滚动窗口，存在过拟合与 regime 依赖风险。
- **云端免费额度**：GitHub Actions 私有仓库 2000 分钟/月免费；Render 免费版有休眠与 512MB 内存限制（精简模式会关闭部分重功能）。

---

## 常见问题

**Q：全云端要付费吗？**
A：GitHub Actions 私有仓库 2000 分钟/月免费，选股约 660 分钟/月，**0 元/月**；Render 免费版有休眠限制，按需升级，或用 Cloudflare Pages 承载前端。

**Q：选股老超时？**
A：单步已设超时预算（K 线刷新 150min / 因子 40min / 回测 55min），接口挂起会快速失败回退。看日志确认卡在哪个网络调用。

**Q：如何验证 Supabase 已接上？**
A：GitHub Actions 日志搜 `strategy_cache`，看到 `已从云端恢复` 即接上。本地可用 `python scripts/strategy_cache.py pull <策略名> YYYYMMDD` 验证。

---

## 参考文档

- [`SETUP_GUIDE.md`](SETUP_GUIDE.md) — 从零完整配置
- [`DEPLOY_CLOUDFLARE_PAGES.md`](DEPLOY_CLOUDFLARE_PAGES.md) — Cloudflare Pages 极速部署指南（推荐，永不休眠）
- [`DEPLOY_RENDER.md`](DEPLOY_RENDER.md) — Render 容器部署指南
- [`WALK_FORWARD_VALIDATION.md`](WALK_FORWARD_VALIDATION.md) — 滚动回测验证（样本外结论）
- [`RENDER_MEMORY_OPTIMIZATION.md`](RENDER_MEMORY_OPTIMIZATION.md) — 云端内存优化实录
- [`HITHINK_MIGRATION.md`](HITHINK_MIGRATION.md) — 同花顺数据源迁移

---

## 许可

⚠️ 仓库当前**未包含 LICENSE 文件**（旧版 README 曾标注 MIT 徽章但无实体文件），开源许可范围**待补充**；正式使用前请自行确认授权条款。
