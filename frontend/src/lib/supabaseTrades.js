/**
 * Supabase 交易记录直连模块（Edge & Serverless 架构）
 * 允许在 Cloudflare Pages / 静态边缘节点直接读取、写入和删除交易记录，无需常驻 Python 后端。
 */

export const SUPABASE_URL = 'https://snnssuupsydrrrqagzdo.supabase.co'
export const SUPABASE_KEY = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InNubnNzdXVwc3lkcnJycWFnemRvIiwicm9sZSI6ImFub24iLCJpYXQiOjE3ODE0NDgzODYsImV4cCI6MjA5NzAyNDM4Nn0.985V2-X7xhh8cR4koG_n6tCxYTcJMG2JEeHLsBWPdqY'

const getHeaders = () => ({
  apikey: SUPABASE_KEY,
  Authorization: `Bearer ${SUPABASE_KEY}`,
  'Content-Type': 'application/json',
})

export async function fetchTradesFromCloud() {
  const url = `${SUPABASE_URL}/rest/v1/trades?select=*&order=trade_date.desc,id.desc`
  const res = await fetch(url, { headers: getHeaders() })
  if (!res.ok) {
    throw new Error(`获取交易记录失败: HTTP ${res.status}`)
  }
  return await res.json()
}

export async function insertTradeToCloud(trade) {
  const url = `${SUPABASE_URL}/rest/v1/trades`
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
