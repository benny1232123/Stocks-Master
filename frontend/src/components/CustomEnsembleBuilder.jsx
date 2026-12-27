import React, { useMemo, useState } from 'react'
import { SectionCard } from './cards'

const POOL = [
  { id: 'global_all_weather', label: '🌐 全球全天候平价', short: '全天候', color: '#0d9488' },
  { id: 'multi_ma_trend', label: '🧭 多周期连续趋势', short: '多周期', color: '#0284c7' },
  { id: 'diffusion', label: '🌊 时序扩散', short: '扩散', color: '#d97706' },
  { id: 'global_top2_mom', label: '🚀 全球Top2动量', short: 'Top2', color: '#7c2d12' },
  { id: 'monthly_ma60', label: '📆 月频MA60', short: '月MA60', color: '#15803d' },
  { id: 'gnn', label: '🕸️ 拓扑 GNN', short: 'GNN', color: '#2563eb' },
  { id: 'dgt_grid', label: '🔄 DGT动态网格', short: 'DGT', color: '#6366f1' },
  { id: 'lrev', label: '🛡️ LREV均值回归', short: 'LREV', color: '#4f46e5' },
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

export default function CustomEnsembleBuilder({ strategyDataMap }) {
  const [weights, setWeights] = useState({ global_all_weather: 34, multi_ma_trend: 33, diffusion: 33 })

  const result = useMemo(() => {
    const active = POOL.filter((p) => (weights[p.id] || 0) > 0 && strategyDataMap?.[p.id]?.all?.curve?.length > 10)
    const totalW = active.reduce((s, p) => s + (weights[p.id] || 0), 0)
    if (active.length === 0 || totalW <= 0) return null

    const baseCurve = strategyDataMap[active[0].id].all.curve
    const len = Math.min(...active.map((p) => strategyDataMap[p.id].all.curve.length))
    if (len < 10) return null

    // Daily/3-day step returns from cumulative equity curves
    const annFactor = 252.0 / 3.0
    const blended = [1.0]
    const bench = [1.0]
    const stepRets = []
    for (let i = 1; i < len; i++) {
      let rSum = 0
      for (const p of active) {
        const c = strategyDataMap[p.id].all.curve
        const prevNav = 1 + (Number(c[i - 1].strategy_return) || 0) / 100
        const curNav = 1 + (Number(c[i].strategy_return) || 0) / 100
        const sr = prevNav > 0 ? curNav / prevNav - 1 : 0
        rSum += sr * ((weights[p.id] || 0) / totalW)
      }
      stepRets.push(rSum)
      blended.push(blended[blended.length - 1] * (1 + rSum))
      bench.push(1 + (Number(baseCurve[i].benchmark_return) || 0) / 100)
    }

    const totalRet = (blended[blended.length - 1] - 1) * 100
    const cagr = (Math.pow(Math.max(0.01, blended[blended.length - 1]), annFactor / stepRets.length) - 1) * 100
    let peak = blended[0]
    let maxDd = 0
    for (const v of blended) {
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
      blendedPct: blended.map((v) => (v - 1) * 100),
      benchPct: bench.map((v) => (v - 1) * 100),
      startDate: baseCurve[0]?.date || '',
      endDate: baseCurve[len - 1]?.date || '',
    }
  }, [weights, strategyDataMap])

  const W = 760
  const H = 190
  const PAD = { top: 14, right: 20, bottom: 24, left: 52 }
  const cw = W - PAD.left - PAD.right
  const ch = H - PAD.top - PAD.bottom

  const renderSvg = () => {
    if (!result) return null
    const all = [...result.blendedPct, ...result.benchPct, 0]
    const minV = Math.min(...all)
    const maxV = Math.max(...all)
    const pad = Math.max(5, (maxV - minV) * 0.1)
    const lo = minV - pad
    const hi = maxV + pad
    const n = result.blendedPct.length
    const xs = (i) => PAD.left + (i / (n - 1)) * cw
    const ys = (v) => PAD.top + ch - ((v - lo) / (hi - lo)) * ch
    const stratPath = result.blendedPct.map((v, i) => `${i === 0 ? 'M' : 'L'}${xs(i).toFixed(1)},${ys(v).toFixed(1)}`).join(' ')
    const benchPath = result.benchPct.map((v, i) => `${i === 0 ? 'M' : 'L'}${xs(i).toFixed(1)},${ys(v).toFixed(1)}`).join(' ')
    const zeroY = ys(0)

    return (
      <svg viewBox={`0 0 ${W} ${H}`} style={{ width: '100%', height: 'auto', display: 'block' }}>
        <line x1={PAD.left} y1={zeroY} x2={W - PAD.right} y2={zeroY} stroke="rgba(0,0,0,0.18)" strokeDasharray="4 3" />
        <text x={PAD.left - 6} y={ys(maxV) + 4} textAnchor="end" fontSize="10" fill="rgba(0,0,0,0.45)">+{maxV.toFixed(0)}%</text>
        <text x={PAD.left - 6} y={zeroY + 3} textAnchor="end" fontSize="10" fill="rgba(0,0,0,0.45)">0%</text>
        <path d={benchPath} fill="none" stroke="#94a3b8" strokeWidth="1.5" strokeDasharray="4 4" />
        <path d={stratPath} fill="none" stroke="#7c3aed" strokeWidth="2.3" strokeLinejoin="round" />
        <text x={PAD.left} y={H - 6} fontSize="10" fill="rgba(0,0,0,0.45)">{result.startDate}</text>
        <text x={W - PAD.right} y={H - 6} textAnchor="end" fontSize="10" fill="rgba(0,0,0,0.45)">{result.endDate}</text>
      </svg>
    )
  }

  return (
    <div style={{ marginTop: 16 }}>
      <SectionCard
        title="🎛️ 自定义策略组合模拟器 (实时合成净值 · 2015~今)"
        subtitle="拖动滑块或点预设配比，实时评估多策略分散后的卡玛比率、夏普比率与最大回撤"
      >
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

        {result && (
          <>
            <div style={{
              display: 'flex', flexWrap: 'wrap', gap: 16, padding: '10px 14px', borderRadius: 8,
              background: 'rgba(124, 58, 237, 0.06)', border: '1px solid rgba(124, 58, 237, 0.2)',
              fontSize: '0.82rem', fontFamily: 'var(--font-mono)', marginBottom: 10,
            }}>
              <span>卡玛比率: <strong style={{ color: '#059669' }}>{result.calmar}</strong></span>
              <span>夏普比率: <strong style={{ color: '#7c3aed' }}>{result.sharpe}</strong></span>
              <span>年化: <strong style={{ color: '#16a34a' }}>+{result.cagr}%</strong></span>
              <span>最大回撤: <strong style={{ color: '#dc2626' }}>{result.maxDd}%</strong></span>
              <span>区间累计: <strong>+{result.totalRet}%</strong></span>
              <span>每1万元赚: <strong style={{ color: '#16a34a' }}>+¥{result.profit10k.toLocaleString()}</strong></span>
            </div>
            {renderSvg()}
          </>
        )}
      </SectionCard>
    </div>
  )
}
