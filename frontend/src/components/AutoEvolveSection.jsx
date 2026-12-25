import React, { useEffect, useState } from 'react'
import { SectionCard } from './cards'

export default function AutoEvolveSection() {
  const [data, setData] = useState(null)

  useEffect(() => {
    let alive = true
    fetch('web_data/auto_evolved_candidates.json')
      .then((r) => (r.ok ? r.json() : null))
      .then((json) => { if (alive && json) setData(json) })
      .catch(() => {})
    return () => { alive = false }
  }, [])

  if (!data || !Array.isArray(data.candidates) || data.candidates.length === 0) {
    return null
  }

  return (
    <div style={{ marginTop: 16 }}>
      <SectionCard
        title="🧬 每日策略自进化候选池 (Purged Time-Series 5-Fold CV)"
        subtitle={`${data.method} · 仅供纸盘观察与人工评估晋升，不会自动覆盖实盘冠军策略`}
      >
        <div style={{
          display: 'flex', justifyContent: 'space-between', alignItems: 'center',
          flexWrap: 'wrap', gap: 10, marginBottom: 14, padding: '8px 12px',
          borderRadius: 8, background: 'hsla(var(--primary)/0.05)', border: '1px solid hsla(var(--primary)/0.14)',
          fontSize: '0.78rem',
        }}>
          <span>
            最近运行：<strong>{data.latest_date}</strong>（样本 {data.days} 个交易日）
          </span>
          <span>
            漏斗筛选：搜索 <strong>{data.searched_count}</strong> → 5-Fold/OOS 通过 <strong>{data.passed_kfold_oos}</strong> → 参数高原通过 <strong>{data.passed_plateau}</strong> → 展示 Top <strong>{data.candidates.length}</strong>
          </span>
          <span style={{ color: 'hsl(var(--muted))' }}>
            对比冠军：{data.champion_ref?.name}（卡玛 {data.champion_ref?.calmar} / 夏普 {data.champion_ref?.sharpe}）
          </span>
        </div>

        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(280px, 1fr))', gap: 12 }}>
          {data.candidates.map((c, idx) => {
            const beatCalmar = Number(c.full?.calmar || 0) > Number(data.champion_ref?.calmar || 0)
            return (
              <div
                key={c.name + idx}
                style={{
                  padding: '12px 14px',
                  borderRadius: 10,
                  border: beatCalmar ? '1.5px solid rgba(16, 185, 129, 0.45)' : '1px solid hsla(var(--border)/0.7)',
                  background: beatCalmar ? 'rgba(16, 185, 129, 0.04)' : 'hsl(var(--card))',
                  display: 'flex', flexDirection: 'column', gap: 8,
                }}
              >
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8 }}>
                  <span style={{ fontWeight: 700, fontSize: '0.84rem' }}>
                    #{idx + 1} {c.name}
                  </span>
                  <span style={{
                    fontSize: '0.68rem', fontWeight: 700, padding: '2px 6px', borderRadius: 4, whiteSpace: 'nowrap',
                    background: beatCalmar ? 'rgba(16,185,129,0.14)' : 'hsla(var(--muted)/0.14)',
                    color: beatCalmar ? '#059669' : 'hsl(var(--muted))',
                  }}>
                    {beatCalmar ? '超冠军卡玛' : '观察中'}
                  </span>
                </div>

                <div style={{ fontSize: '0.73rem', color: 'hsl(var(--muted))' }}>
                  参数：MA({c.params?.ma_short}/{c.params?.ma_long}) · 每 {c.params?.rebal_days} 日调仓 · 波动预算 {(Number(c.params?.vol_budget || 0) * 100).toFixed(1)}% · 上限 {(Number(c.params?.max_weight || 0) * 100).toFixed(0)}%
                </div>

                <div style={{ display: 'grid', gridTemplateColumns: 'repeat(3, 1fr)', gap: 6, fontSize: '0.74rem', fontFamily: 'var(--font-mono)' }}>
                  <div style={{ padding: '5px 6px', borderRadius: 6, background: 'hsla(var(--muted)/0.07)' }}>
                    <div style={{ fontSize: '0.66rem', color: 'hsl(var(--muted))' }}>全周期卡玛/夏普</div>
                    <strong style={{ color: '#059669' }}>{c.full?.calmar} / {c.full?.sharpe}</strong>
                  </div>
                  <div style={{ padding: '5px 6px', borderRadius: 6, background: 'hsla(var(--muted)/0.07)' }}>
                    <div style={{ fontSize: '0.66rem', color: 'hsl(var(--muted))' }}>OOS(2023~今)</div>
                    <strong style={{ color: '#2563eb' }}>+{c.oos?.ret}% (Sh {c.oos?.sharpe})</strong>
                  </div>
                  <div style={{ padding: '5px 6px', borderRadius: 6, background: 'hsla(var(--muted)/0.07)' }}>
                    <div style={{ fontSize: '0.66rem', color: 'hsl(var(--muted))' }}>参数高原保留</div>
                    <strong>{c.plateau_retention}%</strong>
                  </div>
                </div>

                <div style={{ fontSize: '0.72rem' }}>
                  <span style={{ color: 'hsl(var(--muted))', marginRight: 6 }}>
                    5-Fold ({c.cv?.positive_folds}/{c.cv?.n_folds} 正 · 均Sh {c.cv?.mean_sharpe}):
                  </span>
                  <div style={{ display: 'flex', flexWrap: 'wrap', gap: 4, marginTop: 4 }}>
                    {(c.cv?.folds || []).map((f) => (
                      <span
                        key={f.fold}
                        title={`${f.start} ~ ${f.end} | 收益 ${f.ret}% | 最大回撤 ${f.max_dd}%`}
                        style={{
                          padding: '1px 5px', borderRadius: 4, fontSize: '0.68rem', fontFamily: 'var(--font-mono)',
                          background: f.ret >= 0 ? 'rgba(16,185,129,0.12)' : 'rgba(239,68,68,0.12)',
                          color: f.ret >= 0 ? '#059669' : '#dc2626',
                        }}
                      >
                        F{f.fold}: {f.ret >= 0 ? '+' : ''}{f.ret}% (Sh {f.sharpe})
                      </span>
                    ))}
                  </div>
                </div>

                <div style={{ fontSize: '0.72rem', color: 'hsl(var(--muted))', fontFamily: 'var(--font-mono)' }}>
                  全周期：<strong>+{c.full?.ret}%</strong> · 年化 +{c.full?.cagr}% · 最大回撤 <strong style={{ color: '#dc2626' }}>{c.full?.max_dd}%</strong> · 日胜率 {c.full?.win_rate}%
                </div>
              </div>
            )
          })}
        </div>
      </SectionCard>
    </div>
  )
}
