// A 股实时行情服务（Tencent qt.gtimg.cn 接口：免密、原生支持 CORS、极速低延迟、全球边缘可达）

export const INDEX_CONFIG = [
  { name: '上证指数', symbol: 'sh000001' },
  { name: '深证成指', symbol: 'sz399001' },
  { name: '创业板指', symbol: 'sz399006' },
  { name: '科创50', symbol: 'sh000688' },
  { name: '沪深300', symbol: 'sh000300' },
]

export const BREADTH_SAMPLE_CODES = [
  // 上证50核心成分
  'sh600519', 'sh601318', 'sh600036', 'sh601398', 'sh601988', 'sh600900',
  'sh601012', 'sh601668', 'sh600276', 'sh601888', 'sh600887', 'sh601088',
  'sh600048', 'sh601628', 'sh600585', 'sh603259', 'sh601985', 'sh603160',
  // 深证成指核心成分
  'sz000858', 'sz000333', 'sz002594', 'sz300750', 'sz002475', 'sz300059',
  'sz300142', 'sz002714', 'sz002230', 'sz300124', 'sz002415', 'sz300274',
  // 创业板权重
  'sz300760', 'sz300122', 'sz300003', 'sz300014', 'sz300033', 'sz300002',
  // 科创50权重
  'sh688981', 'sh688256', 'sh688005', 'sh688012', 'sh688111',
]

/**
 * 将标准 6 位股票代码转为腾讯 symbol 格式 (sh/sz/bj)
 */
export function toTencentSymbol(code) {
  const c = String(code).trim().padStart(6, '0')
  if (c.startsWith('60') || c.startsWith('68') || c.startsWith('90')) return `sh${c}`
  if (c.startsWith('00') || c.startsWith('30') || c.startsWith('20')) return `sz${c}`
  if (c.startsWith('8') || c.startsWith('4') || c.startsWith('92')) return `bj${c}`
  return `sh${c}`
}

/**
 * 批量拉取腾讯行情数据并解码
 */
async function fetchTencentRaw(symbols) {
  if (!symbols || symbols.length === 0) return {}
  const symStr = Array.isArray(symbols) ? symbols.join(',') : symbols
  const url = `https://qt.gtimg.cn/q=${symStr}`
  const resp = await fetch(url)
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
  const buf = await resp.arrayBuffer()
  const text = new TextDecoder('gbk').decode(buf)

  const results = {}
  const lines = text.split(';')
  for (const line of lines) {
    const trimmed = line.trim()
    if (!trimmed || !trimmed.includes('=')) continue
    const eqIdx = trimmed.indexOf('=')
    const sym = trimmed.slice(0, eqIdx).replace(/^v_/, '').trim()
    let rawVal = trimmed.slice(eqIdx + 1).trim()
    if (rawVal.startsWith('"') && rawVal.endsWith('"')) {
      rawVal = rawVal.slice(1, -1)
    }
    const f = rawVal.split('~')
    if (f.length < 33) continue

    const name = f[1]
    const code = f[2]
    const price = parseFloat(f[3]) || 0
    const preClose = parseFloat(f[4]) || 0
    const open = parseFloat(f[5]) || 0
    const time = f[30] || ''
    const changeAmt = parseFloat(f[31]) || 0
    const changePct = parseFloat(f[32]) || 0
    const high = parseFloat(f[33]) || 0
    const low = parseFloat(f[34]) || 0
    const volume = parseFloat(f[36]) || 0
    const amount = parseFloat(f[37]) || 0

    results[sym] = {
      symbol: sym,
      name,
      code,
      price,
      preClose,
      open,
      changeAmt,
      changePct,
      time,
      high,
      low,
      volume,
      amount,
    }
  }
  return results
}

/**
 * 实时获取指数快照 (与 dashboard.index_snapshot 结构对齐)
 */
export async function fetchLiveIndexSnapshot() {
  const symbols = INDEX_CONFIG.map((i) => i.symbol)
  const quotes = await fetchTencentRaw(symbols)
  return INDEX_CONFIG.map(({ name, symbol }) => {
    const q = quotes[symbol]
    if (!q) return null
    return {
      '指数': name,
      '最新价': q.price,
      '涨跌幅': q.changePct,
      '涨跌额': q.changeAmt,
      '_time': q.time,
      '_live': true,
    }
  }).filter(Boolean)
}

/**
 * 实时获取市场宽度采样估计
 */
export async function fetchLiveMarketBreadth() {
  const quotes = await fetchTencentRaw(BREADTH_SAMPLE_CODES)
  let up = 0
  let down = 0
  let flat = 0
  let total = 0
  for (const q of Object.values(quotes)) {
    if (q.price <= 0) continue
    total++
    if (q.changePct > 0) up++
    else if (q.changePct < 0) down++
    else flat++
  }
  if (total === 0) return null
  const upRatio = Math.round((up / total) * 1000) / 10
  // 按 A 股 ~5100 只标的按采样比例缩放近似
  const estimatedUp = Math.round((up / total) * 5100)
  const estimatedDown = Math.round((down / total) * 5100)
  const estimatedFlat = 5100 - estimatedUp - estimatedDown
  return {
    '上涨': estimatedUp,
    '下跌': estimatedDown,
    '平盘': estimatedFlat,
    '总数': 5100,
    '上涨比例': upRatio,
    '_sample_up': up,
    '_sample_down': down,
    '_sample_total': total,
    '_live': true,
  }
}

/**
 * 批量实时获取指定股票的最新行情
 */
export async function fetchLiveStockQuotes(codes) {
  if (!codes || codes.length === 0) return {}
  const symbols = codes.map((c) => toTencentSymbol(c))
  const quotes = await fetchTencentRaw(symbols)
  const byCode = {}
  for (const q of Object.values(quotes)) {
    byCode[q.code] = q
  }
  return byCode
}

/**
 * 判断当前是否处于 A 股交易时段（工作日 09:15 - 15:05）
 */
export function isTradingTime() {
  const now = new Date()
  const day = now.getDay()
  if (day === 0 || day === 6) return false // 周六日休市
  const hours = now.getHours()
  const minutes = now.getMinutes()
  const timeNum = hours * 100 + minutes
  // 9:15 到 11:35 或 12:55 到 15:05
  return (timeNum >= 915 && timeNum <= 1135) || (timeNum >= 1255 && timeNum <= 1505)
}
