/**
 * Supabase 交易记录直连模块（Edge & Serverless 架构）
 * 当 VITE_DEMO_MODE=true 时，完全隔离真实云端库，改用浏览器本地模拟台账。
 */

export const IS_DEMO_MODE = import.meta.env.VITE_DEMO_MODE === 'true'

const DEMO_STORAGE_KEY = 'stocks_master_demo_trades_v1'
const DEFAULT_DEMO_TRADES = [
  { id: 101, trade_date: '2026-10-15', code: '510300', name: '沪深300ETF', side: 'BUY', price: 3.92, quantity: 1000, fee: 5.0, notes: 'Demo 示例建仓' },
  { id: 102, trade_date: '2026-10-28', code: '510880', name: '红利ETF', side: 'BUY', price: 3.31, quantity: 1200, fee: 5.0, notes: 'Demo 低波红利底仓' },
  { id: 103, trade_date: '2026-11-12', code: '518880', name: '黄金ETF', side: 'BUY', price: 7.22, quantity: 500, fee: 5.0, notes: 'Demo 避险对冲' },
  { id: 104, trade_date: '2026-11-26', code: '510300', name: '沪深300ETF', side: 'SELL', price: 4.11, quantity: 300, fee: 5.0, notes: 'Demo 网格高抛' },
  { id: 105, trade_date: '2026-12-08', code: '513100', name: '纳指ETF', side: 'BUY', price: 2.08, quantity: 1000, fee: 5.0, notes: 'Demo 跨市场配置' },
]

function readDemoTrades() {
  try {
    const raw = localStorage.getItem(DEMO_STORAGE_KEY)
    if (raw) return JSON.parse(raw)
  } catch {}
  try {
    localStorage.setItem(DEMO_STORAGE_KEY, JSON.stringify(DEFAULT_DEMO_TRADES))
  } catch {}
  return [...DEFAULT_DEMO_TRADES]
}

export const SUPABASE_URL = IS_DEMO_MODE ? '' : 'https://snnssuupsydrrrqagzdo.supabase.co'
export const SUPABASE_KEY = IS_DEMO_MODE ? '' : 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InNubnNzdXVwc3lkcnJycWFnemRvIiwicm9sZSI6ImFub24iLCJpYXQiOjE3ODE0NDgzODYsImV4cCI6MjA5NzAyNDM4Nn0.985V2-X7xhh8cR4koG_n6tCxYTcJMG2JEeHLsBWPdqY'

const getHeaders = () => ({
  apikey: SUPABASE_KEY,
  Authorization: `Bearer ${SUPABASE_KEY}`,
  'Content-Type': 'application/json',
})

export async function fetchTradesFromCloud() {
  if (IS_DEMO_MODE) {
    return readDemoTrades().sort((a, b) => String(b.trade_date).localeCompare(String(a.trade_date)) || (b.id - a.id))
  }
  const url = `${SUPABASE_URL}/rest/v1/trades?select=*&order=trade_date.desc,id.desc`
  const res = await fetch(url, { headers: getHeaders() })
  if (!res.ok) {
    throw new Error(`获取交易记录失败: HTTP ${res.status}`)
  }
  return await res.json()
}

export async function insertTradeToCloud(trade) {
  const payload = {
    trade_date: trade.date || new Date().toISOString().slice(0, 10),
    code: String(trade.code || '').trim().padStart(6, '0'),
    name: String(trade.name || '').trim() || String(trade.code || ''),
    side: String(trade.side || 'buy').toUpperCase(),
    price: Number(trade.price || 0),
    quantity: Number(trade.qty || 0),
    fee: Number(trade.fee || 0),
    notes: String(trade.notes || ''),
  }

  if (!payload.code) throw new Error('股票代码不能为空')
  if (payload.price <= 0 || payload.quantity <= 0) throw new Error('价格和数量必须大于0')

  if (IS_DEMO_MODE) {
    const list = readDemoTrades()
    const item = { id: Date.now(), ...payload }
    localStorage.setItem(DEMO_STORAGE_KEY, JSON.stringify([item, ...list]))
    return [item]
  }

  const url = `${SUPABASE_URL}/rest/v1/trades`

  const res = await fetch(url, {
    method: 'POST',
    headers: {
      ...getHeaders(),
      Prefer: 'return=representation',
    },
    body: JSON.stringify(payload),
  })

  if (!res.ok) {
    const errText = await res.text()
    throw new Error(`保存交易失败: HTTP ${res.status} ${errText}`)
  }
  return await res.json()
}

export async function deleteTradeFromCloud(tradeId) {
  if (!tradeId) throw new Error('交易 ID 不能为空')
  if (IS_DEMO_MODE) {
    const next = readDemoTrades().filter((t) => t.id !== tradeId)
    localStorage.setItem(DEMO_STORAGE_KEY, JSON.stringify(next))
    return true
  }
  const url = `${SUPABASE_URL}/rest/v1/trades?id=eq.${tradeId}`
  const res = await fetch(url, {
    method: 'DELETE',
    headers: getHeaders(),
  })
  if (!res.ok) {
    throw new Error(`删除交易失败: HTTP ${res.status}`)
  }
  return true
}
