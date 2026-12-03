/**
 * Stocks-Master 新闻面大模型投研分析服务
 * 默认通过 Cloudflare Pages 边缘代理 (/api/ai/chat) 请求智谱 GLM-4-Flash，免翻墙、零 CORS 限制、免本地服务器。
 */

const STORAGE_KEY = 'stocks_master_llm_config'

export const DEFAULT_CONFIG = {
  provider: 'zhipu',
  baseUrl: '/api/ai/chat',
  targetUrl: 'https://open.bigmodel.cn/api/paas/v4/chat/completions',
  apiKey: 'f437c874091a438a8ec3f5bd790c4723.t4vWCAU9lfVe4COU',
  model: 'glm-4-flash',
}

export function getLLMConfig() {
  try {
    const raw = localStorage.getItem(STORAGE_KEY)
    if (raw) {
      return { ...DEFAULT_CONFIG, ...JSON.parse(raw) }
    }
  } catch (e) {
    console.warn('读取本地 LLM 配置失败:', e)
  }
  return { ...DEFAULT_CONFIG }
}

export function saveLLMConfig(cfg) {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(cfg))
  } catch (e) {
    console.error('保存 LLM 配置失败:', e)
  }
}

/**
 * 通用大模型调用函数（经 Cloudflare 边缘代理规避浏览器 CORS 跨域）
 */
async function callLLM(messages, temperature = 0.3) {
  const cfg = getLLMConfig()

  // 如果 baseUrl 是外部地址且非本站 /api 端点，统一通过 /api/ai/chat 代理转发以规避 CORS
  const isDirectProxy = cfg.baseUrl && cfg.baseUrl.startsWith('/api/')
  const endpoint = isDirectProxy ? cfg.baseUrl : '/api/ai/chat'
  const targetUrl = isDirectProxy
    ? (cfg.targetUrl || 'https://open.bigmodel.cn/api/paas/v4/chat/completions')
    : cfg.baseUrl

  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${cfg.apiKey.trim()}`,
  }

  const payload = {
    model: cfg.model.trim(),
    messages,
    temperature,
    targetUrl,
    apiKey: cfg.apiKey.trim(),
  }

  const res = await fetch(endpoint, {
    method: 'POST',
    headers,
    body: JSON.stringify(payload),
  })

  if (!res.ok) {
    const errText = await res.text()
    throw new Error(`LLM 请求失败 (HTTP ${res.status}): ${errText.slice(0, 200)}`)
  }

  const data = await res.json()
  const content = data.choices?.[0]?.message?.content
  if (!content) {
    throw new Error('LLM 返回内容为空')
  }
  return content.trim()
}

/**
 * 汇总新闻流并生成每日 AI 投研早报
 */
export async function generateMarketBrief(newsList) {
  if (!newsList || newsList.length === 0) {
    throw new Error('无有效新闻条目可供研读')
  }

  const newsDigest = newsList
    .slice(0, 10)
    .map((n, i) => `${i + 1}. 【${n.sector || '宏观'}】${n.title}：${n.preview || ''}`)
    .join('\n')

  const prompt = `你是一位顶级A股量化买方投研专家。请基于今日央视及财经市场要闻，提炼生成一份专业精炼、对量化仓位与行业轮动具有指导价值的【每日AI舆情投研内参】。

今日核心要闻列表：
${newsDigest}

请严格按以下 JSON 结构输出纯 JSON 数据，不得带有 markdown 标记或额外解释：
{
  "market_headline": "一句话宏观与市场情绪总评（简明有力，25字以内）",
  "bull_sectors": ["核心利好板块1", "核心利好板块2", "核心利好板块3"],
  "bear_sectors": ["承压/利空板块1"],
  "key_drivers": [
    "政策与催化驱动主线1",
    "产业与流动性逻辑2"
  ],
  "action_advice": "结合量化多因子清单的具体仓位配置与操作策略建议（50字以内）"
}`

  const responseText = await callLLM([
    { role: 'system', content: '你是专业金融量化投研专家，只输出符合格式的合规 JSON 内容。' },
    { role: 'user', content: prompt },
  ])

  try {
    const jsonMatch = responseText.match(/\{[\s\S]*\}/)
    if (jsonMatch) {
      return JSON.parse(jsonMatch[0])
    }
    return JSON.parse(responseText)
  } catch (err) {
    console.error('解析 AI 早报 JSON 失败:', err, responseText)
    throw new Error('大模型未按预期 JSON 格式返回，请重试')
  }
}

/**
 * 单条新闻深度穿透解读
 */
export async function generateSingleNewsAnalysis(newsItem) {
  const prompt = `你是一位资深A股行业研究员。请对以下新闻事件进行深度产业链穿透与交易影响解析。

新闻标题：${newsItem.title}
归属板块：${newsItem.sector || '全市场'}
新闻摘要：${newsItem.preview || newsItem.title}

请严格按以下 JSON 格式输出纯 JSON，不得带有任何 markdown 或额外说明：
{
  "summary": "一句话核心要点（20字以内）",
  "transmission_logic": "产业链传导与催化机理分析（解释为什么利好或利空该行业，60字以内）",
  "affected_chains": ["直接受益环节或上下游1", "细分领域2"],
  "duration_type": "短期事件脉冲 | 中期基本面改善 | 长期战略重塑",
  "risk_factors": "需要防范的潜在反转或落空风险",
  "sentiment_verdict": "利多 | 利空 | 中性"
}`

  const responseText = await callLLM([
    { role: 'system', content: '你是严谨客观的A股买方行业研究员，只输出符合格式的 JSON。' },
    { role: 'user', content: prompt },
  ])

  try {
    const jsonMatch = responseText.match(/\{[\s\S]*\}/)
    if (jsonMatch) {
      return JSON.parse(jsonMatch[0])
    }
    return JSON.parse(responseText)
  } catch (err) {
    console.error('解析单条新闻解读 JSON 失败:', err, responseText)
    throw new Error('大模型解析失败，请重试')
  }
}
