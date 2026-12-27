import React, { useMemo, useState } from 'react'
import { SectionCard } from './cards'
import { REGIME_STRATEGIES, computeDynamicWeights } from '../lib/jevRegimeEngine'

const POOL = [
  { id: 'global_all_weather', jevKey: 'global_all_weather', label: '🌐 全球全天候平价', short: '全天候', color: '#0d9488' },
  { id: 'multi_ma_trend', jevKey: 'multi_ma_trend', label: '🧭 多周期连续趋势', short: '多周期', color: '#0284c7' },
  { id: 'diffusion', jevKey: 'diffusion_stress', label: '🌊 时序扩散', short: '扩散', color: '#d97706' },
  { id: 'global_top2_mom', jevKey: 'global_top2_mom', label: '🚀 全球Top2动量', short: 'Top2', color: '#7c2d12' },
  { id: 'monthly_ma60', jevKey: 'monthly_ma60', label: '📆 月频MA60', short: '月MA60', color: '#15803d' },
  { id: 'gnn', jevKey: 'supply_chain_gnn', label: '🕸️ 拓扑 GNN', short: 'GNN', color: '#2563eb' },
  { id: 'dgt_grid', jevKey: 'dgt_grid', label: '🔄 DGT动态网格', short: 'DGT', color: '#6366f1' },
  { id: 'lrev', jevKey: 'lrev_reversion', label: '🛡️ LREV均值回归', short: 'LREV', color: '#4f46e5' },
]

const PRESETS = [
  {
    label: '🏆 三巨头等权',
    weights: { global_all_weather: 34, multi_ma_trend: 33, diffusion: 33 },
  },
  {
    label: '⚖️ 五巨头等权',
    weights: { global_all_weather: 20, multi_ma_trend: 20, diffusion: 20, global_top2_mom: 20, monthly_ma60: 20 },
  },
  {
    label: '🚀 进攻混合',
    weights: { multi_ma_trend: 50, global_top2_mom: 30, gnn: 20 },
  },
  {
    label: '🛡️ 低相关均衡',
    weights: { multi_ma_trend: 30, global_all_weather: 20, diffusion: 15, dgt_grid: 15, lrev: 10, global_top2_mom: 10 },
  },
]

const ADAPTIVE_RULES = [
  { id: 'jev_weights', label: '🧭 JEV 决策加权切换', desc: '严格按顶部 JEV 四时期动态权重持仓' },
  { id: 'jev_top1', label: '🎯 JEV 冠军单策略', desc: '每天仅持有当前 JEV 权重最高策略' },
  { id: 'inv_vol', label: '⚖️ 波动率倒数', desc: '谁最近更稳，自动分配更高权重' },
  { id: 'adaptive_score', label: '🧠 动量综合自适应', desc: '动量 ÷ 波动 × 回撤惩罚 (Softmax)' },
  { id: 'momentum_top1', label: '🥇 Top-1 胜者通吃', desc: '仅持有过去风险调整收益最强策略' },
]

const LOOKBACK_OPTS = [
  { value: 7, label: '近1月 (7步)' },
  { value: 20, label: '近1季 (20步)' },
  { value: 40, label: '近半年 (40步)' },
]

const REBAL_OPTS = [
  { value: 1, label: '逐期' },
  { value: 3, label: '双周 (~3步)' },
  { value: 7, label: '月度 (~7步)' },
  { value: 20, label: '季度 (~20步)' },
]

function calcStats(navArr, stepRets, annFactor) {
  if (!stepRets.length) {
    return { totalRet: 0, cagr: 0, maxDd: 0, sharpe: 0, calmar: 0, profit10k: 0 }
  }
  const endNav = navArr[navArr.length - 1]
  const totalRet = (endNav - 1) * 100
  const cagr = (Math.pow(Math.max(0.01, endNav), annFactor / stepRets.length) - 1) * 100
  let peak = navArr[0]
  let maxDd = 0
  for (const v of navArr) {
    if (v > peak) peak = v
    const dd = (v / peak - 1) * 100
    if (dd < maxDd) maxDd = dd
  }
  const meanR = stepRets.reduce((a, b) => a + b, 0) / stepRets.length
  const varR = stepRets.reduce((s, r) => s + (r - meanR) ** 2, 0) / stepRets.length
  const vol = Math.sqrt(varR) * Math.sqrt(annFactor)
  const sharpe = vol > 1e-6 ? (cagr / 100 - 0.025) / vol : 0
  const calmar = maxDd < -0.1 ? cagr / Math.abs(maxDd) : 0
  return {
    totalRet: +totalRet.toFixed(2),
    cagr: +cagr.toFixed(2),
    maxDd: +maxDd.toFixed(2),
    sharpe: +sharpe.toFixed(2),
    calmar: +calmar.toFixed(2),
    profit10k: Math.round(10000 * (totalRet / 100)),
  }
}

function classifyJevAtIndex(bench, idxEnd, ma20Steps, ma60Steps) {
  const i = Math.max(0, Math.min(bench.length - 1, idxEnd))
  const price = bench[i]
  const s20 = Math.max(0, i - ma20Steps + 1)
  const s60 = Math.max(0, i - ma60Steps + 1)
  let sum20 = 0
  for (let t = s20; t <= i; t++) sum20 += bench[t]
  const ma20 = sum20 / (i - s20 + 1)
  let sum60 = 0
  for (let t = s60; t <= i; t++) sum60 += bench[t]
  const ma60 = sum60 / (i - s60 + 1)
  const prev20 = bench[Math.max(0, i - ma20Steps)] || price
  const chg20 = prev20 > 0 ? (price - prev20) / prev20 : 0
  const prev1 = bench[Math.max(0, i - 1)] || price
  const stepChg = prev1 > 0 ? (price - prev1) / prev1 : 0

  const rets = []
  for (let t = Math.max(1, i - ma20Steps + 1); t <= i; t++) {
    rets.push(bench[t - 1] > 0 ? bench[t] / bench[t - 1] - 1 : 0)
  }
  const meanR = rets.length ? rets.reduce((a, b) => a + b, 0) / rets.length : 0
  const vol20 = rets.length ? Math.sqrt(rets.reduce((s, r) => s + (r - meanR) ** 2, 0) / rets.length) : 0.015

  let regimeId = 'range_grind'
  if (price < ma20 && price < ma60) {
    regimeId = 'bear_rescue'
  } else if (price >= ma20 && price >= ma60) {
    if (chg20 > 0.06 || stepChg > 0.025) {
      regimeId = 'mania_catalyst'
    } else {
      regimeId = 'bull_trend'
    }
  }
  const distMa20 = ma20 > 0 ? (price - ma20) / ma20 : 0
  const rawW = computeDynamicWeights(regimeId, distMa20, vol20)
  return { regimeId, rawW }
}

function computeAdaptiveWeights(rule, active, retMatrix, navMatrix, idxEnd, lookback, bench, ma20Steps, ma60Steps) {
  const m = active.length
  if (rule === 'jev_weights' || rule === 'jev_top1') {
    const { rawW } = classifyJevAtIndex(bench, idxEnd, ma20Steps, ma60Steps)
    const vals = active.map((p) => Math.max(0, rawW[p.jevKey] || 0))
    const total = vals.reduce((a, b) => a + b, 0)
    if (total <= 0) return active.map(() => 1 / Math.max(1, m))
    if (rule === 'jev_top1') {
      let best = 0
      for (let j = 1; j < m; j++) {
        if (vals[j] > vals[best]) best = j
      }
      return active.map((_, j) => (j === best ? 1 : 0))
    }
    return vals.map((v) => v / total)
  }

  const start = Math.max(0, idxEnd - lookback)
  const n = idxEnd - start
  if (n < 3 || m === 0) return active.map(() => 1 / Math.max(1, m))

  const stats = active.map((_, j) => {
    let sum = 0
    let sumSq = 0
    let peak = navMatrix[start][j]
    let curDd = 0
    for (let t = start; t < idxEnd; t++) {
      const r = retMatrix[t][j]
      sum += r
      sumSq += r * r
      const nv = navMatrix[t + 1][j]
      if (nv > peak) peak = nv
      curDd = Math.min(curDd, peak > 0 ? nv / peak - 1 : 0)
    }
    const mean = sum / n
    const variance = Math.max(0, sumSq / n - mean * mean)
    const vol = Math.sqrt(variance) + 1e-5
    const endNav = navMatrix[idxEnd][j]
    const begNav = navMatrix[start][j]
    const mom = begNav > 0 ? endNav / begNav - 1 : 0
    const dd = Math.abs(curDd)
    const score = (mom / vol) * (1 / (1 + dd * 4))
    return { mom, vol, dd, score }
  })

  if (rule === 'inv_vol') {
    const inv = stats.map((s) => 1 / s.vol)
    const total = inv.reduce((a, b) => a + b, 0)
    return inv.map((x) => x / total)
  }

  if (rule === 'momentum_top1') {
    let best = 0
    for (let j = 1; j < m; j++) {
      if (stats[j].score > stats[best].score) best = j
    }
    return active.map((_, j) => (j === best ? 1 : 0))
  }

  if (rule === 'momentum_top2') {
    const order = active.map((_, j) => j).sort((a, b) => stats[b].score - stats[a].score)
    const pick = new Set(order.slice(0, Math.min(2, m)))
    const w = 1 / pick.size
    return active.map((_, j) => (pick.has(j) ? w : 0))
  }

  // adaptive_score: softmax over z-scored risk-adjusted score
  const scores = stats.map((s) => s.score)
  const maxS = Math.max(...scores)
  const minS = Math.min(...scores)
  const span = Math.max(0.5, maxS - minS)
  const temp = 2.0
  const exps = scores.map((s) => Math.exp(((s - maxS) / span) * temp))
  const total = exps.reduce((a, b) => a + b, 0)
  return exps.map((e) => e / total)
}

export default function CustomEnsembleBuilder({ strategyDataMap }) {
  const [mode, setMode] = useState('adaptive') // 'adaptive' | 'static'
  const [weights, setWeights] = useState({ global_all_weather: 34, multi_ma_trend: 33, diffusion: 33 })
  const [enabledIds, setEnabledIds] = useState({
    global_all_weather: true,
    multi_ma_trend: true,
    diffusion: true,
    global_top2_mom: true,
    monthly_ma60: true,
  })
  const [rule, setRule] = useState('jev_weights')
  const [lookback, setLookback] = useState(20)
  const [rebalFreq, setRebalFreq] = useState(1)
  const [feeBps, setFeeBps] = useState(5) // 0.05% one-way turnover fee

  const toggleStrategy = (id) => {
    setEnabledIds((prev) => {
      const next = { ...prev, [id]: !prev[id] }
      const count = Object.values(next).filter(Boolean).length
      if (count < 2) return prev // keep at least 2 strategies to switch between
      return next
    })
  }

  const result = useMemo(() => {
    const active = mode === 'static'
      ? POOL.filter((p) => (weights[p.id] || 0) > 0 && strategyDataMap?.[p.id]?.all?.curve?.length > 10)
      : POOL.filter((p) => enabledIds[p.id] && strategyDataMap?.[p.id]?.all?.curve?.length > 10)

    if (active.length === 0) return null

    // Intersect dates safely across active strategies
    const maps = active.map((p) => {
      const m = new Map()
      for (const pt of strategyDataMap[p.id].all.curve) {
        if (pt?.date) m.set(pt.date, pt)
      }
      return m
    })
    const commonDates = strategyDataMap[active[0].id].all.curve
      .map((pt) => pt?.date)
      .filter((d) => d && maps.every((m) => m.has(d)))

    if (commonDates.length < 15) return null

    const navMatrix = commonDates.map((d) =>
      active.map((_, j) => 1 + (Number(maps[j].get(d).strategy_return) || 0) / 100)
    )
    const retMatrix = []
    for (let i = 1; i < commonDates.length; i++) {
      retMatrix.push(
        active.map((_, j) => {
          const prev = navMatrix[i - 1][j]
          const cur = navMatrix[i][j]
          return prev > 0 ? cur / prev - 1 : 0
        })
      )
    }

    // Estimate step frequency from actual calendar span
    const firstTs = Date.parse(commonDates[0])
    const lastTs = Date.parse(commonDates[commonDates.length - 1])
    const years = Math.max(0.5, (lastTs - firstTs) / (365.25 * 24 * 3600 * 1000))
    const annFactor = retMatrix.length / years

    const bench = commonDates.map((d) => 1 + (Number(maps[0].get(d).benchmark_return) || 0) / 100)

    if (mode === 'static') {
      const totalW = active.reduce((s, p) => s + (weights[p.id] || 0), 0)
      if (totalW <= 0) return null
      const normW = active.map((p) => (weights[p.id] || 0) / totalW)
      const blended = [1.0]
      const stepRets = []
      for (let i = 0; i < retMatrix.length; i++) {
        let r = 0
        for (let j = 0; j < active.length; j++) r += retMatrix[i][j] * normW[j]
        stepRets.push(r)
        blended.push(blended[blended.length - 1] * (1 + r))
      }
      return {
        mode: 'static',
        active,
        mainStats: calcStats(blended, stepRets, annFactor),
        eqStats: null,
        blendedPct: blended.map((v) => (v - 1) * 100),
        eqPct: null,
        benchPct: bench.map((v) => (v - 1) * 100),
        startDate: commonDates[0],
        endDate: commonDates[commonDates.length - 1],
        latestWeights: null,
        switchCount: 0,
        avgTurnover: 0,
      }
    }

    // Adaptive switching mode (strictly causal: uses retMatrix[0..i-1] / bench[0..i] to decide weights for step i)
    const ma20Steps = Math.max(4, Math.round((annFactor * 20) / 252))
    const ma60Steps = Math.max(12, Math.round((annFactor * 60) / 252))
    const regimeCounts = { bear_rescue: 0, range_grind: 0, bull_trend: 0, mania_catalyst: 0 }
    const isJevRule = rule === 'jev_weights' || rule === 'jev_top1'
    const feeRate = feeBps / 10000
    const eqW = active.map(() => 1 / active.length)
    let curW = [...eqW]
    const blended = [1.0]
    const eqNav = [1.0]
    const stepRets = []
    const eqRets = []
    let switchCount = 0
    let turnoverSum = 0

    for (let i = 0; i < retMatrix.length; i++) {
      const { regimeId } = classifyJevAtIndex(bench, i, ma20Steps, ma60Steps)
      regimeCounts[regimeId] = (regimeCounts[regimeId] || 0) + 1
      if (i > 0 && i % rebalFreq === 0) {
        const targetW = computeAdaptiveWeights(rule, active, retMatrix, navMatrix, i, lookback, bench, ma20Steps, ma60Steps)
        let tv = 0
        for (let j = 0; j < active.length; j++) tv += Math.abs(targetW[j] - curW[j])
        const oneWayTv = 0.5 * tv
        if (oneWayTv > 0.01) {
          switchCount++
          turnoverSum += oneWayTv
        }
        curW = targetW
        const cost = oneWayTv * feeRate
        let r = 0
        for (let j = 0; j < active.length; j++) r += retMatrix[i][j] * curW[j]
        r -= cost
        stepRets.push(r)
        blended.push(blended[blended.length - 1] * (1 + r))
      } else {
        let r = 0
        for (let j = 0; j < active.length; j++) r += retMatrix[i][j] * curW[j]
        stepRets.push(r)
        blended.push(blended[blended.length - 1] * (1 + r))
      }

      let er = 0
      for (let j = 0; j < active.length; j++) er += retMatrix[i][j] * eqW[j]
      eqRets.push(er)
      eqNav.push(eqNav[eqNav.length - 1] * (1 + er))
    }

    // Compute live target weights for today using all data up to end
    const latestJev = classifyJevAtIndex(bench, bench.length - 1, ma20Steps, ma60Steps)
    const latestRegimeObj = REGIME_STRATEGIES.find((r) => r.id === latestJev.regimeId) || REGIME_STRATEGIES[0]
    const latestW = computeAdaptiveWeights(rule, active, retMatrix, navMatrix, retMatrix.length, lookback, bench, ma20Steps, ma60Steps)
    const latestWeights = active
      .map((p, j) => ({ ...p, weight: +(latestW[j] * 100).toFixed(1) }))
      .sort((a, b) => b.weight - a.weight)

    const totalSteps = retMatrix.length || 1
    const regimeShares = REGIME_STRATEGIES.map((r) => ({
      id: r.id,
      shortLabel: r.shortLabel,
      color: r.color,
      pct: Math.round(((regimeCounts[r.id] || 0) / totalSteps) * 100),
    }))

    return {
      mode: 'adaptive',
      isJevRule,
      active,
      mainStats: calcStats(blended, stepRets, annFactor),
      eqStats: calcStats(eqNav, eqRets, annFactor),
      blendedPct: blended.map((v) => (v - 1) * 100),
      eqPct: eqNav.map((v) => (v - 1) * 100),
      benchPct: bench.map((v) => (v - 1) * 100),
      startDate: commonDates[0],
      endDate: commonDates[commonDates.length - 1],
      latestWeights,
      latestRegimeObj,
      regimeShares,
      switchCount,
      avgTurnover: Math.round((turnoverSum / years) * 100),
    }
  }, [mode, weights, enabledIds, rule, lookback, rebalFreq, feeBps, strategyDataMap])

  const W = 760
  const H = 196
  const PAD = { top: 14, right: 20, bottom: 24, left: 52 }
  const cw = W - PAD.left - PAD.right
  const ch = H - PAD.top - PAD.bottom

  const renderSvg = () => {
    if (!result) return null
    const all = [...result.blendedPct, ...result.benchPct, ...(result.eqPct || []), 0]
    const minV = Math.min(...all)
    const maxV = Math.max(...all)
    const pad = Math.max(5, (maxV - minV) * 0.1)
    const lo = minV - pad
    const hi = maxV + pad
    const n = result.blendedPct.length
    const xs = (i) => PAD.left + (i / (n - 1)) * cw
    const ys = (v) => PAD.top + ch - ((v - lo) / (hi - lo)) * ch
    const stratPath = result.blendedPct.map((v, i) => `${i === 0 ? 'M' : 'L'}${xs(i).toFixed(1)},${ys(v).toFixed(1)}`).join(' ')
    const eqPath = result.eqPct
      ? result.eqPct.map((v, i) => `${i === 0 ? 'M' : 'L'}${xs(i).toFixed(1)},${ys(v).toFixed(1)}`).join(' ')
      : null
    const benchPath = result.benchPct.map((v, i) => `${i === 0 ? 'M' : 'L'}${xs(i).toFixed(1)},${ys(v).toFixed(1)}`).join(' ')
    const zeroY = ys(0)

    return (
      <div>
        <div style={{ display: 'flex', gap: 14, fontSize: 11, color: 'hsl(var(--muted))', marginBottom: 4, flexWrap: 'wrap' }}>
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
            <span style={{ width: 14, height: 2.5, background: '#7c3aed', display: 'inline-block' }} />
            {result.mode === 'adaptive' ? '自适应切换 (扣费后)' : '静态组合'}
          </span>
          {eqPath && (
            <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
              <span style={{ width: 14, height: 0, borderTop: '2px dashed #0d9488', display: 'inline-block' }} />
              同池等权基准 (Calmar {result.eqStats.calmar})
            </span>
          )}
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
            <span style={{ width: 14, height: 0, borderTop: '1.5px dashed #94a3b8', display: 'inline-block' }} />
            沪深300
          </span>
        </div>
        <svg viewBox={`0 0 ${W} ${H}`} style={{ width: '100%', height: 'auto', display: 'block' }}>
          <line x1={PAD.left} y1={zeroY} x2={W - PAD.right} y2={zeroY} stroke="rgba(0,0,0,0.18)" strokeDasharray="4 3" />
          <text x={PAD.left - 6} y={ys(maxV) + 4} textAnchor="end" fontSize="10" fill="rgba(0,0,0,0.45)">+{maxV.toFixed(0)}%</text>
          <text x={PAD.left - 6} y={zeroY + 3} textAnchor="end" fontSize="10" fill="rgba(0,0,0,0.45)">0%</text>
          <path d={benchPath} fill="none" stroke="#94a3b8" strokeWidth="1.4" strokeDasharray="4 4" />
          {eqPath && <path d={eqPath} fill="none" stroke="#0d9488" strokeWidth="1.6" strokeDasharray="5 3" />}
          <path d={stratPath} fill="none" stroke="#7c3aed" strokeWidth="2.3" strokeLinejoin="round" />
          <text x={PAD.left} y={H - 6} fontSize="10" fill="rgba(0,0,0,0.45)">{result.startDate}</text>
          <text x={W - PAD.right} y={H - 6} textAnchor="end" fontSize="10" fill="rgba(0,0,0,0.45)">{result.endDate}</text>
        </svg>
      </div>
    )
  }

  return (
    <div style={{ marginTop: 16 }}>
      <SectionCard
        title="🎛️ 自适应策略切换模拟器 (严格 t-1 零未来函数 · 2015~今)"
        subtitle="按历史动量、波动率与回撤自动动态切换权重，并对比同池等权基准与沪深 300"
      >
        {/* Mode Switcher */}
        <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', marginBottom: 12, alignItems: 'center' }}>
          <button
            type="button"
            onClick={() => setMode('adaptive')}
            style={{
              padding: '5px 12px', borderRadius: 7, fontSize: 12, fontWeight: 700, cursor: 'pointer',
              border: mode === 'adaptive' ? '1px solid #7c3aed' : '1px solid hsla(var(--border)/0.8)',
              background: mode === 'adaptive' ? '#7c3aed' : 'transparent',
              color: mode === 'adaptive' ? '#fff' : 'hsl(var(--foreground))',
            }}
          >
            🔁 自适应切换模式
          </button>
          <button
            type="button"
            onClick={() => setMode('static')}
            style={{
              padding: '5px 12px', borderRadius: 7, fontSize: 12, fontWeight: 600, cursor: 'pointer',
              border: mode === 'static' ? '1px solid #7c3aed' : '1px solid hsla(var(--border)/0.8)',
              background: mode === 'static' ? '#7c3aed' : 'transparent',
              color: mode === 'static' ? '#fff' : 'hsl(var(--foreground))',
            }}
          >
            🎚️ 手动静态配比
          </button>
        </div>

        {mode === 'adaptive' ? (
          <>
            {/* Adaptive Rule Picker */}
            <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(170px, 1fr))', gap: 7, marginBottom: 10 }}>
              {ADAPTIVE_RULES.map((r) => {
                const active = rule === r.id
                return (
                  <button
                    key={r.id}
                    type="button"
                    onClick={() => setRule(r.id)}
                    style={{
                      textAlign: 'left', padding: '7px 10px', borderRadius: 8, cursor: 'pointer',
                      border: active ? '1.5px solid #7c3aed' : '1px solid hsla(var(--border)/0.65)',
                      background: active ? 'rgba(124, 58, 237, 0.08)' : 'transparent',
                    }}
                  >
                    <div style={{ fontSize: 12, fontWeight: 700, color: active ? '#6d28d9' : 'hsl(var(--foreground))' }}>
                      {r.label}
                    </div>
                    <div style={{ fontSize: 10.5, color: 'hsl(var(--muted))', marginTop: 2 }}>{r.desc}</div>
                  </button>
                )
              })}
            </div>

            {/* Params Row */}
            <div style={{ display: 'flex', gap: 14, flexWrap: 'wrap', alignItems: 'center', marginBottom: 10, fontSize: 12 }}>
              <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                <span style={{ color: 'hsl(var(--muted))' }}>回看窗口:</span>
                <select
                  value={lookback}
                  onChange={(e) => setLookback(Number(e.target.value))}
                  style={{ padding: '3px 6px', borderRadius: 6, border: '1px solid hsla(var(--border)/0.8)', fontSize: 12 }}
                >
                  {LOOKBACK_OPTS.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
                </select>
              </label>
              <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                <span style={{ color: 'hsl(var(--muted))' }}>调仓周期:</span>
                <select
                  value={rebalFreq}
                  onChange={(e) => setRebalFreq(Number(e.target.value))}
                  style={{ padding: '3px 6px', borderRadius: 6, border: '1px solid hsla(var(--border)/0.8)', fontSize: 12 }}
                >
                  {REBAL_OPTS.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
                </select>
              </label>
              <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                <span style={{ color: 'hsl(var(--muted))' }}>单边换仓费:</span>
                <input
                  type="number"
                  min="0"
                  max="50"
                  step="1"
                  value={feeBps}
                  onChange={(e) => setFeeBps(Math.max(0, Number(e.target.value) || 0))}
                  style={{ width: 52, padding: '2px 5px', borderRadius: 6, border: '1px solid hsla(var(--border)/0.8)', fontSize: 12, fontFamily: 'var(--font-mono)' }}
                />
                <span style={{ color: 'hsl(var(--muted))' }}>bps</span>
              </label>
            </div>

            {/* Strategy Pool Checkboxes */}
            <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', marginBottom: 12 }}>
              {POOL.map((p) => {
                const on = !!enabledIds[p.id]
                return (
                  <button
                    key={p.id}
                    type="button"
                    onClick={() => toggleStrategy(p.id)}
                    style={{
                      padding: '4px 10px', borderRadius: 999, fontSize: 11.5, fontWeight: on ? 600 : 400, cursor: 'pointer',
                      border: on ? `1px solid ${p.color}` : '1px solid hsla(var(--border)/0.65)',
                      background: on ? `${p.color}14` : 'transparent',
                      color: on ? p.color : 'hsl(var(--muted))',
                    }}
                  >
                    {on ? '✓ ' : '+ '}{p.label}
                  </button>
                )
              })}
            </div>
          </>
        ) : (
          <>
            <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', marginBottom: 12 }}>
              {PRESETS.map((pr) => (
                <button
                  key={pr.label}
                  type="button"
                  onClick={() => setWeights(pr.weights)}
                  style={{
                    padding: '4px 10px', borderRadius: 6, fontSize: 12, fontWeight: 600, cursor: 'pointer',
                    border: '1px solid hsla(var(--primary)/0.35)', background: 'hsla(var(--primary)/0.08)', color: 'hsl(var(--primary))',
                  }}
                >
                  {pr.label}
                </button>
              ))}
            </div>

            <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(175px, 1fr))', gap: 8, marginBottom: 14 }}>
              {POOL.map((p) => {
                const val = weights[p.id] || 0
                return (
                  <div
                    key={p.id}
                    style={{
                      padding: '6px 9px', borderRadius: 7,
                      border: val > 0 ? `1px solid ${p.color}55` : '1px solid hsla(var(--border)/0.55)',
                      background: val > 0 ? `${p.color}0a` : 'transparent',
                    }}
                  >
                    <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: 12, marginBottom: 3 }}>
                      <span style={{ fontWeight: val > 0 ? 600 : 400 }}>{p.label}</span>
                      <strong style={{ fontFamily: 'var(--font-mono)', color: val > 0 ? p.color : 'hsl(var(--muted))' }}>{val}</strong>
                    </div>
                    <input
                      type="range"
                      min="0"
                      max="100"
                      step="5"
                      value={val}
                      onChange={(e) => setWeights((prev) => ({ ...prev, [p.id]: Number(e.target.value) }))}
                      style={{ width: '100%' }}
                    />
                  </div>
                )
              })}
            </div>
          </>
        )}

        {result && (
          <>
            <div style={{
              display: 'flex', flexWrap: 'wrap', gap: 14, padding: '10px 14px', borderRadius: 8,
              background: 'rgba(124, 58, 237, 0.06)', border: '1px solid rgba(124, 58, 237, 0.2)',
              fontSize: '0.82rem', fontFamily: 'var(--font-mono)', marginBottom: 10,
            }}>
              <span>卡玛比率: <strong style={{ color: '#059669' }}>{result.mainStats.calmar}</strong></span>
              <span>夏普比率: <strong style={{ color: '#7c3aed' }}>{result.mainStats.sharpe}</strong></span>
              <span>年化: <strong style={{ color: '#16a34a' }}>+{result.mainStats.cagr}%</strong></span>
              <span>最大回撤: <strong style={{ color: '#dc2626' }}>{result.mainStats.maxDd}%</strong></span>
              <span>区间累计: <strong>+{result.mainStats.totalRet}%</strong></span>
              <span>每1万元赚: <strong style={{ color: '#16a34a' }}>+¥{result.mainStats.profit10k.toLocaleString()}</strong></span>
              {result.mode === 'adaptive' && (
                <span style={{ color: 'hsl(var(--muted))' }}>
                  换仓 {result.switchCount} 次 · 年均换手 ~{result.avgTurnover}%
                </span>
              )}
            </div>

            {result.mode === 'adaptive' && result.latestWeights && (
              <div style={{
                padding: '8px 12px', borderRadius: 8, marginBottom: 10,
                background: 'rgba(13, 148, 136, 0.06)', border: '1px solid rgba(13, 148, 136, 0.22)',
                fontSize: 12,
              }}>
                <div style={{ fontWeight: 700, marginBottom: 6, color: '#0f766e', display: 'flex', flexWrap: 'wrap', gap: 8, alignItems: 'center' }}>
                  <span>🎯 最新一期目标持仓（截至 {result.endDate}）</span>
                  {result.latestRegimeObj && (
                    <span style={{
                      padding: '1px 7px', borderRadius: 999, fontSize: 11,
                      background: `${result.latestRegimeObj.color}18`,
                      border: `1px solid ${result.latestRegimeObj.color}55`,
                      color: result.latestRegimeObj.color,
                    }}>
                      JEV 时期：{result.latestRegimeObj.shortLabel}
                    </span>
                  )}
                </div>
                <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                  {result.latestWeights.filter((w) => w.weight > 0).map((w) => (
                    <span
                      key={w.id}
                      style={{
                        display: 'inline-flex', alignItems: 'center', gap: 4,
                        padding: '2px 8px', borderRadius: 6, fontSize: 11.5, fontFamily: 'var(--font-mono)',
                        background: `${w.color}14`, border: `1px solid ${w.color}44`, color: w.color, fontWeight: 600,
                      }}
                    >
                      {w.short} {w.weight}%
                    </span>
                  ))}
                </div>
                {result.regimeShares && (
                  <div style={{ marginTop: 6, fontSize: 11, color: 'hsl(var(--muted))', display: 'flex', flexWrap: 'wrap', gap: 10 }}>
                    <span>历史 JEV 时期占比：</span>
                    {result.regimeShares.map((s) => (
                      <span key={s.id} style={{ color: s.color, fontWeight: 600 }}>{s.shortLabel} {s.pct}%</span>
                    ))}
                  </div>
                )}
              </div>
            )}

            {renderSvg()}
          </>
        )}
      </SectionCard>
    </div>
  )
}
