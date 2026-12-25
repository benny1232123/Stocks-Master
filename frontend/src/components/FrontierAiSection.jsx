import React, { useState, useEffect, useMemo } from 'react'
import {
  Zap,
  Network,
  Waves,
  Globe2,
  ShieldCheck,
  ShieldAlert,
  ArrowRight,
  TrendingUp,
  Cpu,
  CheckCircle2,
  Sliders,
  Crosshair,
  Sparkles,
  Users,
  LineChart,
  BrainCircuit,
  Activity
} from 'lucide-react'
import { SectionCard } from './cards'
import { REGIME_STRATEGIES, computeDynamicWeights } from '../lib/jevRegimeEngine'

export default function FrontierAiSection({ selectedStrategy, onSelectStrategy, jevLive, activeRegime: propRegime, onChangeRegime, strategyDataMap }) {
  const [data, setData] = useState(null)
  const [localRegime, setLocalRegime] = useState('bear_rescue')
  const activeRegime = propRegime || localRegime
  const setActiveRegime = onChangeRegime || setLocalRegime

  useEffect(() => {
    let alive = true
    async function loadData() {
      try {
        const res = await fetch('web_data/frontier_ai_latest.json')
        if (res.ok && alive) {
          const json = await res.json()
          setData(json)
        }
      } catch (e) {
        console.warn('Failed to load frontier AI data:', e)
      }
    }
    loadData()
    return () => { alive = false }
  }, [])

  const defaultData = {
    updated_at: '2026-11-23 22:30:28',
    jev_strategy_route: {
      supply_chain_gnn: 0.1885,
      causal_event: 0.1586,
      world_model: 0.1582,
      microstructure_ofi: 0.1385,
      adaptive_regime: 0.0919,
      drawdown_control: 0.0850,
      dgt_grid: 0.0950,
      tradegrad_cpro: 0.0900,
      tsfm_agent: 0.0850,
      conformal_kelly: 0.0950,
      etf_rotation: 0.1200,
      trendfolios: 0.1100,
      lrev_reversion: 0.0850,
      cvar_tail: 0.0850,
      quantevolve: 0.0850,
      jump_regime: 0.0800,
      dual_mom: 0.0950,
      vol_burst: 0.0750,
      global_all_weather: 0.1200,
      global_top2_mom: 0.1000,
      multi_ma_trend: 0.1250,
      monthly_ma60: 0.1300,
      diffusion_stress: 0.0717,
      multi_agent_rl: 0.0665,
      cash_defense: 0.0441
    },
    gnn_active_catalyst: 'GPU_ASIC_UPSTREAM (算力链传导)',
    diffusion_tested_scenarios: 500,
    top_picks: [
      {
        code: '002463',
        name: '沪电股份',
        sector: 'PCB_SUBSTRATE',
        price: 38.6,
        beta: 1.15,
        jev_safe: true,
        jev_risk_prob: 0.31,
        gnn_spillover: 0.0911,
        diffusion_survival_rate: '33.8%',
        diffusion_worst_drawdown: '-32.36%',
        frontier_ai_score: 65.1,
        suggested_action: '超配买入'
      },
      {
        code: '300308',
        name: '中际旭创',
        sector: 'CPO_OPTICAL_MODULE',
        price: 142.5,
        beta: 1.25,
        jev_safe: true,
        jev_risk_prob: 0.31,
        gnn_spillover: 0.089,
        diffusion_survival_rate: '35.4%',
        diffusion_worst_drawdown: '-37.76%',
        frontier_ai_score: 64.9,
        suggested_action: '超配买入'
      },
      {
        code: '300502',
        name: '新易盛',
        sector: 'CPO_OPTICAL_MODULE',
        price: 118.2,
        beta: 1.3,
        jev_safe: true,
        jev_risk_prob: 0.31,
        gnn_spillover: 0.089,
        diffusion_survival_rate: '33.2%',
        diffusion_worst_drawdown: '-42.79%',
        frontier_ai_score: 64.3,
        suggested_action: '超配买入'
      },
      {
        code: '002594',
        name: '比亚迪',
        sector: 'EV_SMART_OEM',
        price: 286.0,
        beta: 0.9,
        jev_safe: true,
        jev_risk_prob: 0.31,
        gnn_spillover: 0.02,
        diffusion_survival_rate: '49.2%',
        diffusion_worst_drawdown: '-21.67%',
        frontier_ai_score: 48.4,
        suggested_action: '观察'
      },
      {
        code: '601138',
        name: '工业富联',
        sector: 'SERVER_INTEGRATION',
        price: 24.3,
        beta: 1.1,
        jev_safe: true,
        jev_risk_prob: 0.31,
        gnn_spillover: 0.0278,
        diffusion_survival_rate: '40.2%',
        diffusion_worst_drawdown: '-28.86%',
        frontier_ai_score: 48.0,
        suggested_action: '观察'
      }
    ]
  }

  const active = data || defaultData
  const distMa20 = jevLive && jevLive.ma20 > 0 ? (jevLive.livePrice - jevLive.ma20) / jevLive.ma20 : 0
  const vol20 = jevLive ? jevLive.vol20 / 100 : 0.015
  const routes = useMemo(() => {
    if (jevLive && activeRegime === jevLive.regimeId && jevLive.weights) {
      return jevLive.weights
    }
    return computeDynamicWeights(activeRegime, distMa20, vol20)
  }, [activeRegime, jevLive, distMa20, vol20])

  const strategyConfigs = [
    {
      id: 'adaptive',
      key: 'adaptive_regime',
      category: 'defense',
      name: '全天候自适应稳健',
      icon: CheckCircle2,
      color: '#059669',
      pct: ((routes.adaptive_regime || 0) * 100).toFixed(1),
      desc: '宏观周期状态机 · 均线破位刚性避险',
      howTo: {
        buy: '沪深300 放量站上 MA20 且 MA20 > MA60 时开仓，分批买入宽基 ETF（如 510300）或高分蓝筹。',
        sell: '跌破 MA20 先减半，有效跌破 MA60（连续 2 日收盘低于）无条件清仓切入国债逆回购。',
        risk: '多头期 90% 仓位，震荡期 40%，弱势期 0% 空仓防守，最大回撤严控在个位数。',
        fit: '牛熊切换频发、不想天天盯盘的稳健投资者。'
      }
    },
    {
      id: 'dd_ctrl',
      key: 'drawdown_control',
      category: 'defense',
      name: '回撤调制控制 (arXiv:2609)',
      icon: ShieldCheck,
      color: '#0d9488',
      pct: ((routes.drawdown_control || 0) * 100).toFixed(1),
      desc: '12% 回撤预算平滑缩放仓位 · 严控极值风险',
      howTo: {
        buy: '大盘处于 MA20/MA60 上方时按「1 - 当前回撤 / 12%」平滑计算 510300 ETF 目标仓位，避免一刀切止损。',
        sell: '随着账户从 252 日高点回撤加深自动减仓换回逆回购；回撤接近 12% 时自动降至空仓防守。',
        risk: '严格因果零未来函数，2015~2026 实盘级回测最大回撤 -15.58%（大盘 -46.7%）。',
        fit: '希望在控制回撤的前提下稳健参与宽基 ETF 波段的资金。'
      }
    },
    {
      id: 'dgt_grid',
      key: 'dgt_grid',
      category: 'defense',
      name: 'DGT 动态移位网格 (arXiv:2506)',
      icon: LineChart,
      color: '#0284c7',
      pct: ((routes.dgt_grid || 0) * 100).toFixed(1),
      desc: '动态移位网格 + 熊市下界风控 · 最大回撤 -4.73%',
      howTo: {
        buy: '以成交锚点为基准，每跌 2.5% 且指数高于 MA60×0.94 时分批低吸 15% 仓位 510300 ETF。',
        sell: '每涨 2.5% 高抛 15% 仓位并同步上移锚点；若有效跌破 MA60×0.94 立即降仓至 10% 底仓防深套。',
        risk: '2015~2026 严格零未来函数实盘回测累计 +34.52%、最大回撤仅 -4.73%。',
        fit: '最适合震荡磨底市、追求极低回撤复利的闲置现金。'
      }
    },
    {
      id: 'tradegrad',
      key: 'tradegrad_cpro',
      category: 'trend',
      name: 'TradeGrad 跨期进化 (arXiv:2610)',
      icon: Sparkles,
      color: '#9333ea',
      pct: ((routes.tradegrad_cpro || 0) * 100).toFixed(1),
      desc: '跨期稳健目标(CPRO) · 淘汰熊市脆弱规则',
      howTo: {
        buy: '严格要求 MA20 > MA60、20日动量为正且波动率低于 2.2%（四重门控全过）才打入 90% 仓位 510300 ETF。',
        sell: '任一跨期稳健门控失效立刻降仓或切入逆回购，拒绝在弱势震荡期反复挨耳光。',
        risk: '严格零未来函数实盘回测累计 +36.02%（大盘 +14.54%），最大回撤 -23.30%。',
        fit: '追求跨牛熊周期稳健性、宁可少做也要过滤垃圾行情的资金。'
      }
    },
    {
      id: 'tsfm_agent',
      key: 'tsfm_agent',
      category: 'trend',
      name: 'TSFM + 多智能体风控 (2026)',
      icon: BrainCircuit,
      color: '#2563eb',
      pct: ((routes.tsfm_agent || 0) * 100).toFixed(1),
      desc: '时序分位数预测 + TradingAgents 风控一票否决',
      howTo: {
        buy: '先由时序分位数层计算 60 日上下分位(q20/q50/q80)偏移，再由趋势与风控 Agent 投票决定 30%~90% 仓位。',
        sell: '只要大盘跌破 MA20 或波动率超限，风控 Agent 直接触发一票否决，全仓退回逆回购。',
        risk: '严格零未来函数实盘回测累计 +19.55%，最大回撤 -23.43%（大盘 -46.7%）。',
        fit: '看重概率分布预测与多角色风控投票的稳健波段资金。'
      }
    },
    {
      id: 'conformal_kelly',
      key: 'conformal_kelly',
      category: 'defense',
      name: '保形凯利仓位 (arXiv:2608)',
      icon: Sliders,
      color: '#0f766e',
      pct: ((routes.conformal_kelly || 0) * 100).toFixed(1),
      desc: '保形预测区间缩放凯利仓位 · 最大回撤 -10.66%',
      howTo: {
        buy: '用 60 日保形区间宽度(q90-q10)的平方反比缩放凯利仓位：区间窄且 MA20 向上时加仓，最宽时缩仓。',
        sell: '一旦跌破 MA20 或 20 日均值转负立刻清仓切回逆回购。',
        risk: '2015~2026 严格零未来函数实盘回测累计 +88.39%，最大回撤仅 -10.66%（夏普 0.39）。',
        fit: '希望用科学公式动态控制 510300 仓位比例的稳健资金。'
      }
    },
    {
      id: 'etf_rotation',
      key: 'etf_rotation',
      category: 'trend',
      name: '多资产 ETF 动量轮动 (实盘级)',
      icon: TrendingUp,
      color: '#d97706',
      pct: ((routes.etf_rotation || 0) * 100).toFixed(1),
      desc: '沪深300/创业板/红利/黄金/逆回购 动量轮动 · +506.4%',
      howTo: {
        buy: '每日对比 510300(沪深300)、159915(创业板)、510880(红利)、518880(黄金) 近20日涨幅，买入排名第1且站上 MA20 的 ETF。',
        sell: '一旦有另一只 ETF 动量反超，或全部 4 只均跌破 MA20/20日涨幅为负，则切换卖出换回逆回购。',
        risk: '免印花税、一手几百元即可买，2015~2026 严格零未来函数实盘回测 +506.40%（年化 +16.95%）。',
        fit: '最适合 ¥3,000~¥10,000 小资金直接实战的多资产顺势轮动策略。'
      }
    },
    {
      id: 'trendfolios',
      key: 'trendfolios',
      category: 'trend',
      name: 'TrendFolios 趋势风险平价 (2025)',
      icon: TrendingUp,
      color: '#059669',
      pct: ((routes.trendfolios || 0) * 100).toFixed(1),
      desc: '多资产趋势 × 波动率倒数平价 · 最大回撤 -23.22%',
      howTo: {
        buy: '在同时满足收盘 > MA20 且 20日涨幅 > 0 的 ETF 中，按 1/波动率 分配权重（高波少配、低波多配，单只上限 45%）。',
        sell: '任一 ETF 跌破 MA20 立即归零切回逆回购，不再单押单一标的扛波动。',
        risk: '2015~2026 严格零未来函数实盘回测 +132.52%（年化 +7.61%），最大回撤仅 -23.22%（夏普 0.43）。',
        fit: '想把单押 ETF 的 -33% 回撤压得更稳的中线配置资金。'
      }
    },
    {
      id: 'lrev',
      key: 'lrev_reversion',
      category: 'defense',
      name: 'LREV 波动率过滤均值回归 (2026)',
      icon: ShieldCheck,
      color: '#4f46e5',
      pct: ((routes.lrev_reversion || 0) * 100).toFixed(1),
      desc: '纯多头低吸反弹 · LREV 过滤结构性暴跌 · 最大回撤 -11.20%',
      howTo: {
        buy: '仅当 5日/20日波动率比 < 1.35（非恐慌突变期）、RSI14 < 38 且指数高于 MA60×0.94 时，低吸 65% 仓位 510300 ETF。',
        sell: '反弹至 RSI14 > 58 止盈卖出；若波动率比突发飙升 ≥ 1.50，立刻停止接飞刀并清仓。',
        risk: '2015~2026 严格零未来函数实盘回测 +58.47%，最大回撤仅 -11.20%。',
        fit: '震荡市想抄底做短线反弹、但怕接在半山腰飞刀上的资金。'
      }
    },
    {
      id: 'cvar_tail',
      key: 'cvar_tail',
      category: 'defense',
      name: 'CVaR 双层尾部风控 (2026)',
      icon: ShieldAlert,
      color: '#dc2626',
      pct: ((routes.cvar_tail || 0) * 100).toFixed(1),
      desc: '突发跳空减半 + 均线破位切黄金/逆回购 · 最大回撤 -20.72%',
      howTo: {
        buy: '沪深300(510300) 与 红利(510880) 站上 MA20 时各配 45%，其余仓位若黄金 ETF(518880) 走强则配最高 35% 黄金对冲。',
        sell: '第一层：单日跌超 2% 或短波飙升 1.45x 立刻减半；第二层：跌破 MA20 无条件清仓切黄金或逆回购。',
        risk: '2015~2026 严格零未来函数实盘回测 +61.67%，最大回撤 -20.72%（大盘 -46.7%）。',
        fit: '既怕突然黑天鹅跳空、又怕长期阴跌的保守防守型资金。'
      }
    },
    {
      id: 'cash_defense',
      key: 'cash_defense',
      category: 'defense',
      name: '国债逆回购 / 现金防守',
      icon: ShieldCheck,
      color: '#64748b',
      pct: ((routes.cash_defense || 0) * 100).toFixed(1),
      desc: '空仓保留流动性 · 年化 ~2.5% 无风险底息',
      howTo: {
        buy: '每天 14:30~15:00 在券商 App 买入深市/沪市 1 天期国债逆回购（如 131810 / 204001），周四买 1 天享 3 天利息。',
        sell: '次一交易日开盘资金自动可用（可随时买股票），无需手动卖出，保留 100% 机动性。',
        risk: '零股票市场回撤风险，专治大盘主跌浪“手痒抄底”。',
        fit: '大盘明显处于 MA20/MA60 下方阴跌、或风险概率 P≥0.65 触发风控拦截时。'
      }
    },
    {
      id: 'world_model',
      key: 'world_model',
      category: 'trend',
      name: '世界模型前瞻规划',
      icon: Globe2,
      color: '#7c3aed',
      pct: ((routes.world_model || 0) * 100).toFixed(1),
      desc: 'RSSM 潜空间推演 · 500次轨迹反事实规划',
      howTo: {
        buy: '确认板块趋势拐点向上时买入前排核心标的，持仓周期 1~3 周吃完整波段。',
        sell: '触发 -4% 硬止损无条件离场；盈利超 +10% 后回撤 3% 启动移动止盈。',
        risk: '依靠潜空间反事实推演提前规避高波动回撤日，禁止在下跌趋势中逆势补仓。',
        fit: '大盘确立多头主升浪、行业景气度明确向上的阶段。'
      }
    },
    {
      id: 'gnn',
      key: 'supply_chain_gnn',
      category: 'trend',
      name: '产业链拓扑 GNN',
      icon: Network,
      color: '#2563eb',
      pct: ((routes.supply_chain_gnn || 0) * 100).toFixed(1),
      desc: '图卷积多跳特征传导 · 捕捉景气扩散 Alpha',
      howTo: {
        buy: '当龙头涨停或业绩超预期时，买入尚未大涨的上下游 1~2 跳配套供应商（如算力 PCB/光模块配套）。',
        sell: '当上游龙头见顶放量滞涨、或补涨标的涨幅追平龙头时分批兑现。',
        risk: '只做有真实供应链订单关联的标的，若龙头次日核按钮则立即放弃跟风。',
        fit: '主线题材明确、资金从龙头向中后排扩散的初期阶段。'
      }
    },
    {
      id: 'diffusion',
      key: 'diffusion_stress',
      category: 'trend',
      name: '金融时序扩散模型',
      icon: Waves,
      color: '#d97706',
      pct: ((routes.diffusion_stress || 0) * 100).toFixed(1),
      desc: '50步生成式极限压力测试 · 极值反脆弱',
      howTo: {
        buy: '只买入经受 50 步极端暴跌压力测试仍具备强支撑与高股息/现金流的反脆弱标的。',
        sell: '在市场恐慌见底反弹、情绪修复至正常估值中枢后逐步逢高减仓。',
        risk: '单票最坏情景回撤封顶约束，专防黑天鹅连续跌停踩踏。',
        fit: '外部宏观不确定性高、市场频繁出现急跌插针的时期。'
      }
    },
    {
      id: 'global_all_weather',
      key: 'global_all_weather',
      category: 'trend',
      name: '全球全天候平价 (实盘级)',
      icon: Globe2,
      color: '#0d9488',
      pct: ((routes.global_all_weather || 0) * 100).toFixed(1),
      desc: '红利+黄金+纳指513100+标普513500 · 卡玛 1.11 / 回撤 -7.54%',
      howTo: {
        buy: '每周调仓：在红利(510880)、黄金(518880)、纳指(513100)、标普(513500) 中，凡同时站上 MA20 与 MA60 者按波动率倒数配仓（单只上限 30%），其余拿逆回购。',
        sell: '跌破 MA20 或 MA60 即清出该资产；实盘买 513100/513500 前看一眼溢价率，超 1.5% 不追高。',
        risk: '2015~2026 严格零未来函数实盘回测 +152.52%（年化 +8.39%），最大回撤仅 -7.54%，卡玛 1.11 / 夏普 0.91。',
        fit: '想把回撤压在 -8% 以内同时吃全球低相关性复利的稳健主配置资金。'
      }
    },
    {
      id: 'multi_ma_trend',
      key: 'multi_ma_trend',
      category: 'trend',
      name: '多周期连续趋势 (实盘级)',
      icon: Sliders,
      color: '#0284c7',
      pct: ((routes.multi_ma_trend || 0) * 100).toFixed(1),
      desc: 'MA20/60/120 连续打分 · 夏普 0.98 / 回撤 -9.34%',
      howTo: {
        buy: '每周按 MA20(40%) / MA60(35%) / MA120(25%) 三档均线连续打分，站上越多仓位越重，按波动率倒数分配给 红利/黄金/纳指/标普。',
        sell: '仅当总趋势分跌破 0.35 才清出，避免均线附近反复一刀切；买 QDII 前核对场内溢价率 ≤ 1.5%。',
        risk: '2015~2026 严格零未来函数实盘回测 +196.46%（年化 +9.90%），最大回撤 -9.34%，卡玛 1.06 / 夏普 0.98。',
        fit: '想要收益比全球全天候更高、同时把回撤仍控制在 -10% 以内的平衡配置资金。'
      }
    },
    {
      id: 'monthly_ma60',
      key: 'monthly_ma60',
      category: 'trend',
      name: '月频低换手 MA60 (实盘级)',
      icon: LineChart,
      color: '#15803d',
      pct: ((routes.monthly_ma60 || 0) * 100).toFixed(1),
      desc: '每月仅调 1 次 · 夏普 1.03 破 1 / 实盘 +222.44%',
      howTo: {
        buy: '每 20 个交易日（约每月一次）检查 红利(510880)/黄金(518880)/纳指(513100)/标普(513500)，站上 MA60 者按波动率倒数配仓（单只上限 30%）。',
        sell: '月末跌破 MA60 即清出切回逆回购；平时 19 个交易日完全不盯盘、省心省手续费；买 QDII 前确认溢价率 ≤ 1.5%。',
        risk: '2015~2026 严格零未来函数实盘回测 +222.44%（年化 +10.71%），夏普 1.03（突破 1.0！），最大回撤 -12.68%。',
        fit: '不想每周看盘、追求极低换手和最高夏普比的长期定投/上班族资金。'
      }
    },
    {
      id: 'ofi',
      key: 'microstructure_ofi',
      category: 'alpha',
      name: '盘口微观订单流',
      icon: Crosshair,
      color: '#0284c7',
      pct: ((routes.microstructure_ofi || 0) * 100).toFixed(1),
      desc: 'Level-2 订单失衡 OFI · 主力大单吸筹博弈',
      howTo: {
        buy: '尾盘 14:40 后观察放量突破筹码峰且主动买盘持续净流入的标的，顺势轻仓跟随。',
        sell: '超短线 1~3 日快进快出，次日冲高不封板或买盘衰减即分批止盈。',
        risk: '快进快出纪律：破分时均价线或跌超 -3% 坚决止损，绝不把短线做成套牢长线。',
        fit: '成交额放大、游资与主力资金活跃度高的短线情绪窗口。'
      }
    },
    {
      id: 'causal',
      key: 'causal_event',
      category: 'alpha',
      name: '大模型因果事件',
      icon: Sparkles,
      color: '#ec4899',
      pct: ((routes.causal_event || 0) * 100).toFixed(1),
      desc: '结构因果图传导 · 捕捉政策与突发脉冲',
      howTo: {
        buy: '重大政策/行业催化落地当晚，筛选最直接受益且尚未一字涨停的细分龙头，早盘集合竞价/分时回踩低吸。',
        sell: '事件利好兑现、预期一致高潮放巨量换手时果断止盈（买在分歧、卖在一致）。',
        risk: '不追连续 3 板以上纯情绪接力，只做首波因果传导预期差。',
        fit: '政策密集出台、重磅产业大会或突发供需缺口事件期。'
      }
    },
    {
      id: 'marl',
      key: 'multi_agent_rl',
      category: 'alpha',
      name: '多智能体强化博弈',
      icon: Users,
      color: '#f97316',
      pct: ((routes.multi_agent_rl || 0) * 100).toFixed(1),
      desc: '沙盘纳什均衡 · 反向猎杀散户恐慌踩踏',
      howTo: {
        buy: '大盘或优质标的出现无基本面利空的连续恐慌杀跌、跌停潮尾声出现翘板承接时分批低吸。',
        sell: '恐慌盘出清后的 2~4 天反抽修复期，反弹至 5 日/10 日均线压力位快速兑现。',
        risk: '必须分 2~3 笔金字塔式左侧试仓，严禁一次性满仓抄在半山腰。',
        fit: '市场出现极端情绪冰点、流动性踩踏后的短线反抽博弈。'
      }
    },
    {
      id: 'quantevolve',
      key: 'quantevolve',
      category: 'alpha',
      name: 'QuantEvolve 进化突破 (2025)',
      icon: BrainCircuit,
      color: '#9333ea',
      pct: ((routes.quantevolve || 0) * 100).toFixed(1),
      desc: '10日动量突破 + 6%移动止盈 · 实盘 +107.68%',
      howTo: {
        buy: '创业板(159915) 或 沪深300(510300) 站上 MA20 且突破前 10 日高点时，各配 47.5% 顺势强攻。',
        sell: '跌破 20 日均线或从最高点回撤超 6% 时触发移动止盈，立即切回逆回购锁定利润。',
        risk: '2015~2026 严格零未来函数实盘回测 +107.68%，日胜率 69.8%，专防假突破深套。',
        fit: '主升突破初期，适合捕捉创业板与沪深300的波段加速行情。'
      }
    },
    {
      id: 'jump_regime',
      key: 'jump_regime',
      category: 'alpha',
      name: 'JumpModel 跳跃强攻 (2025)',
      icon: Zap,
      color: '#e11d48',
      pct: ((routes.jump_regime || 0) * 100).toFixed(1),
      desc: '跳跃状态持久化过滤 · 主升重仓创业板 / 走弱切黄金',
      howTo: {
        buy: '当创业板 5 日涨幅 > +1.5%、站上 MA20 且短波比 < 1.35 时切换为进攻态：65% 创业板 + 30% 沪深300。',
        sell: '当创业板跌破 MA20×0.985 或波动率突增 ≥ 1.50 时切回防守态：35% 黄金 ETF + 65% 逆回购。',
        risk: '用滞后状态跳变惩罚消除均线来回打脸，避免震荡期频繁换手损耗。',
        fit: '想在风险可控前提下抓高弹性创业板主升浪的波段资金。'
      }
    },
    {
      id: 'dual_mom',
      key: 'dual_mom',
      category: 'alpha',
      name: 'DualMomentum 双动量主升 (2026)',
      icon: TrendingUp,
      color: '#ea580c',
      pct: ((routes.dual_mom || 0) * 100).toFixed(1),
      desc: '四大ETF 20/60日双动量选强 · 实盘 +236.98%',
      howTo: {
        buy: '从 创业板/沪深300/红利/黄金 中选出 20+60日复合动量最强且站上 MA20 的唯一 ETF 满仓聚焦。',
        sell: '只有当新领涨 ETF 领先当前持仓超 2% 才换仓（防无效换手）；全部跌破 MA20 则空仓吃逆回购。',
        risk: '2015~2026 严格零未来函数实盘回测 +236.98%（夏普 0.36），适合高弹性集中攻击。',
        fit: '板块轮动明确、风格分化剧烈时集中火力打最强主线。'
      }
    },
    {
      id: 'vol_burst',
      key: 'vol_burst',
      category: 'alpha',
      name: 'IntradayBurst 量价脉冲 (2026)',
      icon: Activity,
      color: '#db2777',
      pct: ((routes.vol_burst || 0) * 100).toFixed(1),
      desc: '需求失衡脉冲突破 + 10日线紧止损 · 日胜率 65.9%',
      howTo: {
        buy: '创业板(159915) 或 沪深300(510300) 出现单日急涨 > +1.2% 且站稳 MA10 & MA20 时顺势追击。',
        sell: '跌破 10 日均线×0.99 立即离场切回逆回购，快进快出绝不拖泥带水。',
        risk: '2015~2026 严格零未来函数实盘回测 +71.03%，最大回撤 -35.06%，日胜率 65.9%。',
        fit: '成交放量、资金突发抢筹的短线脉冲强攻窗口。'
      }
    },
    {
      id: 'global_top2_mom',
      key: 'global_top2_mom',
      category: 'alpha',
      name: '全球 Top2 动量轮动 (实盘级)',
      icon: TrendingUp,
      color: '#7c2d12',
      pct: ((routes.global_top2_mom || 0) * 100).toFixed(1),
      desc: '中美6只ETF每周选最强2只 · 实盘 +461.74%',
      howTo: {
        buy: '每周从 沪深300/创业板/红利/黄金/纳指(513100)/标普(513500) 中选 20日涨幅最强且站上 MA20 的前 2 只，各配 47.5%。',
        sell: '跌破 MA20 或 20日动量转负即淘汰切回逆回购；下单 QDII ETF 前注意核对场内溢价率 ≤ 1.5%。',
        risk: '2015~2026 严格零未来函数实盘回测 +461.74%（年化 +16.19%），最大回撤 -21.76%（夏普 0.77）。',
        fit: '能承受约 20% 波动、想用跨市场动量捕捉中美强势主升浪的进取资金。'
      }
    }
  ]

  const categoryGroups = [
    { key: 'defense', title: '🛡️ 存量防卫 / 解套类（偏震荡与回撤控制）', color: '#e11d48' },
    { key: 'trend', title: '📈 趋势 / 周期配置类（中线景气与宏观轮动）', color: '#2563eb' },
    { key: 'alpha', title: '🚀 高弹性 / 事件驱动类（强攻主升与资金博弈）', color: '#d97706' }
  ]

  const currentRegimeObj = REGIME_STRATEGIES.find((r) => r.id === activeRegime) || REGIME_STRATEGIES[0]

  // 全动态计算每个策略的实盘回测性价比分 + 当前市场时期匹配分（零硬编码）
  const getBacktestQuality = (id) => {
    if (id === 'cash_defense') return 65
    const info = strategyDataMap?.[id]?.all
    if (!info) return 50
    const sharpe = Number(info.sharpe || 0)
    const maxDd = Math.abs(Number(info.max_drawdown || -20))
    const totalRet = Number(info.total_strategy_return || 0)
    const days = Math.max(252, Number(info.days || 252))
    const cagr = (Math.pow(Math.max(0.1, 1 + totalRet / 100), 252 / days) - 1) * 100
    const calmar = maxDd > 0.5 ? cagr / maxDd : 0
    const calmarScore = Math.max(0, Math.min(55, calmar * 60))
    const sharpeScore = Math.max(0, Math.min(45, (sharpe + 0.2) * 45))
    return Math.round(calmarScore + sharpeScore)
  }

  const maxPct = Math.max(...strategyConfigs.map((s) => Number(s.pct) || 0.1), 0.1)
  const scoreById = {}
  let autoPrimaryCfg = strategyConfigs[0]
  let bestScore = -1
  for (const s of strategyConfigs) {
    const regimePart = Math.pow(Math.max(0, Number(s.pct) || 0) / maxPct, 0.55) * 60
    const qualityPart = (getBacktestQuality(s.id) / 100) * 35
    const sc = Math.max(12, Math.min(95, Math.round(regimePart + qualityPart)))
    scoreById[s.id] = sc
    if (sc > bestScore) {
      bestScore = sc
      autoPrimaryCfg = s
    }
  }
  const liveRiskProb = Math.min(0.95, Math.max(0.08, 0.25 + Math.max(0, -distMa20) * 3.0 + Math.max(0, vol20 - 0.012) * 8.0))

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 16, marginBottom: 16 }}>
      {/* Jev 底层决策选择器核心架构卡片 */}
      <div className="glass-card" style={{ padding: '16px 20px', borderRadius: 12 }}>
        <div style={{
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
          flexWrap: 'wrap',
          gap: 10,
          marginBottom: 14,
          paddingBottom: 12,
          borderBottom: '1px solid hsla(var(--border)/0.6)'
        }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
            <div style={{
              width: 34,
              height: 34,
              borderRadius: 8,
              background: 'linear-gradient(135deg, #10b981, #059669)',
              display: 'flex',
              alignItems: 'center',
              justifyContent: 'center',
              color: '#fff'
            }}>
              <Zap className="w-5 h-5" />
            </div>
            <div>
              <div style={{ fontWeight: 600, fontSize: '0.98rem', display: 'flex', alignItems: 'center', gap: 8 }}>
                <span>⚡ Jev 底层决策选择器 (Underlying Meta-Selector)</span>
                <span className="chip" style={{ color: '#059669', borderColor: 'rgba(16,185,129,0.3)', background: 'rgba(16,185,129,0.08)', fontSize: '0.72rem' }}>
                  System 1 · 延迟 &lt; 3ms
                </span>
              </div>
              <div style={{ fontSize: '0.78rem', color: 'hsl(var(--muted))' }}>
                底层非自回归概率引擎 · 小资金不拆仓原则：实时计算各策略当前匹配度评分，自动锁定唯一最优主策略集中执行 (P≥0.65 强制风控一票否决)
              </div>
            </div>
          </div>

          <div style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: '0.78rem', flexWrap: 'wrap' }}>
            <span className="chip" style={{
              color: currentRegimeObj.color,
              borderColor: `${currentRegimeObj.color}50`,
              background: `${currentRegimeObj.color}12`,
              fontSize: '0.74rem',
              fontWeight: 600
            }}>
              🧭 底层自动识别：{currentRegimeObj.label}
              {jevLive && jevLive.livePrice > 0 ? ` · 沪深300 ${jevLive.livePrice} (MA20 ${jevLive.ma20})` : ''}
              {' '}→ 主推：{autoPrimaryCfg.name}
            </span>
            <span style={{ color: liveRiskProb >= 0.65 ? '#dc2626' : '#059669', display: 'inline-flex', alignItems: 'center', gap: 4, fontWeight: 500 }}>
              <ShieldCheck className="w-4 h-4" /> {liveRiskProb >= 0.65 ? `风控拦截 (P=${liveRiskProb.toFixed(2)})` : `正常放行 (P=${liveRiskProb.toFixed(2)})`}
            </span>
          </div>
        </div>

        {/* 单一主策略集中执行栏（不再拆分有限资金） */}
        <div style={{ marginBottom: 14 }}>
          <div style={{
            display: 'flex',
            justifyContent: 'space-between',
            alignItems: 'center',
            flexWrap: 'wrap',
            gap: 8,
            padding: '10px 14px',
            borderRadius: 8,
            background: `${currentRegimeObj.color}10`,
            border: `1px solid ${currentRegimeObj.color}35`,
            marginBottom: 14
          }}>
            <div style={{ fontSize: '0.82rem', fontWeight: 600, color: 'hsl(var(--foreground))' }}>
              🎯 当前唯一集中执行策略：<span style={{ color: autoPrimaryCfg.color, fontWeight: 700 }}>{autoPrimaryCfg.name}</span>
            </div>
            <div style={{ fontSize: '0.74rem', color: 'hsl(var(--muted))' }}>
              有限资金 100% 集中执行单一主策略（不拆散本金）· 其余策略仅作匹配度对比，点击可查看历史回测曲线
            </div>
          </div>

          {/* 按策略类别分组展示卡片 */}
          <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
            {categoryGroups.map((grp) => {
              const items = strategyConfigs.filter((c) => c.category === grp.key)
              return (
                <div key={grp.key}>
                  <div style={{
                    fontSize: '0.78rem',
                    fontWeight: 700,
                    color: grp.color,
                    marginBottom: 8,
                    display: 'flex',
                    alignItems: 'center',
                    gap: 6
                  }}>
                    <span>{grp.title}</span>
                  </div>
                  <div style={{
                    display: 'grid',
                    gridTemplateColumns: 'repeat(auto-fit, minmax(210px, 1fr))',
                    gap: 10
                  }}>
                    {items.map((cfg) => {
                      const isSelected = selectedStrategy === cfg.id
                      const isAutoPrimary = autoPrimaryCfg.id === cfg.id
                      const Icon = cfg.icon
                      const matchScore = scoreById[cfg.id] ?? 30
                      return (
                        <div
                          key={cfg.id}
                          onClick={() => onSelectStrategy && onSelectStrategy(cfg.id)}
                          style={{
                            padding: '10px 12px',
                            borderRadius: 8,
                            cursor: 'pointer',
                            background: isSelected ? 'hsla(var(--primary)/0.08)' : 'hsla(var(--muted)/0.04)',
                            border: isSelected ? `1.5px solid ${cfg.color}` : '1px solid hsla(var(--border)/0.6)',
                            boxShadow: isSelected ? `0 0 10px ${cfg.color}20` : 'none',
                            transition: 'all 0.15s ease'
                          }}
                        >
                          <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: 4, gap: 6 }}>
                            <div style={{ display: 'flex', alignItems: 'center', gap: 6, minWidth: 0 }}>
                              <Icon className="w-3.5 h-3.5" style={{ color: cfg.color, flexShrink: 0 }} />
                              <span style={{ fontWeight: 600, fontSize: '0.82rem', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{cfg.name}</span>
                            </div>
                            <div style={{ display: 'flex', alignItems: 'center', gap: 4, flexShrink: 0 }}>
                              {isAutoPrimary && (
                                <span style={{
                                  fontSize: '0.66rem',
                                  padding: '1px 5px',
                                  borderRadius: 4,
                                  background: `${cfg.color}18`,
                                  color: cfg.color,
                                  fontWeight: 700
                                }}>
                                  唯一执行
                                </span>
                              )}
                              <span style={{ fontWeight: 700, fontSize: '0.82rem', color: cfg.color }}>
                                {matchScore}分
                              </span>
                            </div>
                          </div>
                          <div style={{ fontSize: '0.72rem', color: 'hsl(var(--muted))', lineHeight: 1.3 }}>
                            {cfg.desc}
                          </div>
                        </div>
                      )
                    })}
                  </div>
                </div>
              )
            })}
          </div>
        </div>

        {/* 当前选中策略实操指南 */}
        {(() => {
          const activeStrat = strategyConfigs.find((s) => s.id === selectedStrategy)
            || strategyConfigs.find((s) => s.id === currentRegimeObj.primaryModel)
            || strategyConfigs[0]
          if (!activeStrat?.howTo) return null
          return (
            <div style={{
              marginBottom: 14,
              padding: '12px 14px',
              borderRadius: 8,
              background: `${activeStrat.color}0a`,
              border: `1px solid ${activeStrat.color}30`,
              fontSize: '0.78rem',
              lineHeight: 1.55
            }}>
              <div style={{ fontWeight: 700, color: activeStrat.color, marginBottom: 6 }}>
                📖 策略实操指南 · {activeStrat.name}（点击上方任意策略卡片切换查看）
              </div>
              <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(220px, 1fr))', gap: 8 }}>
                <div><strong>📥 怎么买：</strong>{activeStrat.howTo.buy}</div>
                <div><strong>📤 怎么卖：</strong>{activeStrat.howTo.sell}</div>
                <div><strong>🛡️ 仓位与风控：</strong>{activeStrat.howTo.risk}</div>
                <div><strong>🧭 适用行情：</strong>{activeStrat.howTo.fit}</div>
              </div>
            </div>
          )
        })()}
      </div>
    </div>
  )
}
