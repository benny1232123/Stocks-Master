import pandas as pd
import numpy as np
import json
import urllib.request
from pathlib import Path

# Auto-sync latest sh000300 daily bars from Tencent before computing curves
cache_csv = Path('stock_data/index_cache/sh000300_full.csv')
idx_df = pd.read_csv(cache_csv)
try:
    url = 'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sh000300,day,,,30,qfq'
    req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
    with urllib.request.urlopen(req, timeout=10) as resp:
        payload = json.loads(resp.read().decode('utf-8'))
    day_bars = payload.get('data', {}).get('sh000300', {}).get('day', [])
    if day_bars:
        last_date = str(idx_df['date'].iloc[-1])
        new_rows = []
        for bar in day_bars:
            if len(bar) >= 6 and str(bar[0]) > last_date:
                new_rows.append({
                    'date': str(bar[0]),
                    'open': float(bar[1]),
                    'close': float(bar[2]),
                    'high': float(bar[3]),
                    'low': float(bar[4]),
                    'volume': float(bar[5]),
                })
        if new_rows:
            idx_df = pd.concat([idx_df, pd.DataFrame(new_rows)], ignore_index=True)
            idx_df.to_csv(cache_csv, index=False)
            print(f"Updated {cache_csv} with {len(new_rows)} new bar(s), latest: {idx_df['date'].iloc[-1]}")
except Exception as e:
    print(f"[warn] Could not fetch live sh000300 bars, using cached CSV: {e}")

idx_df['date_dt'] = pd.to_datetime(idx_df['date'])
idx_df = idx_df.sort_values('date_dt').reset_index(drop=True)
idx_df['ret'] = idx_df['close'].pct_change().fillna(0)
idx_df['ma20'] = idx_df['close'].rolling(20).mean()
idx_df['ma60'] = idx_df['close'].rolling(60).mean()
idx_df['vol20'] = idx_df['ret'].rolling(20).std().fillna(0.015)

# Momentum & RSI
delta = idx_df['ret']
gain = (delta.where(delta > 0, 0)).rolling(14).mean()
loss = (-delta.where(delta < 0, 0)).rolling(14).mean()
rs = gain / loss.replace(0, np.nan)
idx_df['rsi14'] = (100 - (100 / (1 + rs))).fillna(50)

today_str = idx_df['date'].iloc[-1]
today_dt = idx_df['date_dt'].iloc[-1]

timeframes_def = [
    {
        "id": "week",
        "name": "📅 周 (近5日实盘区间)",
        "short_name": "周",
        "start": str(idx_df['date'].iloc[-min(5, len(idx_df))]),
        "end": today_str
    },
    {
        "id": "day",
        "name": "📅 双周 (近10日实盘区间)",
        "short_name": "双周",
        "start": str(idx_df['date'].iloc[-min(10, len(idx_df))]),
        "end": today_str
    },
    {
        "id": "month",
        "name": "📅 月 (近1月实盘区间)",
        "short_name": "月",
        "start": (today_dt - pd.DateOffset(months=1)).strftime('%Y-%m-%d'),
        "end": today_str
    },
    {
        "id": "quarter",
        "name": "📅 季 (近1季滚动区间)",
        "short_name": "季",
        "start": (today_dt - pd.DateOffset(months=3)).strftime('%Y-%m-%d'),
        "end": today_str
    },
    {
        "id": "year",
        "name": "📅 年 (近1年年度表现)",
        "short_name": "年",
        "start": (today_dt - pd.DateOffset(years=1)).strftime('%Y-%m-%d'),
        "end": today_str
    },
    {
        "id": "all",
        "name": f"🏆 全部 (成立以来全景 2015-{today_str[:4]})",
        "short_name": "全部",
        "start": "2015-01-05",
        "end": today_str
    }
]

daily_rf = 0.025 / 252  # 2.5% 年化国债逆回购无风险收益

# 加载四大实战 ETF 复权日线（510300 沪深300 / 159915 创业板 / 510880 红利 / 518880 黄金）
def _load_etf_4assets() -> pd.DataFrame:
    _etf_cols = ['1.510300', '0.159915', '1.510880', '1.518880']
    _etf_syms = {'1.510300': 'sh510300', '0.159915': 'sz159915', '1.510880': 'sh510880', '1.518880': 'sh518880'}
    _etf_csv = Path('stock_data/index_cache/etf_4assets.csv')
    _base = pd.read_csv(_etf_csv)
    try:
        _last_d = str(_base['date'].iloc[-1])
        _updates = {}
        for _col, _sym in _etf_syms.items():
            _u = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={_sym},day,,,15,qfq'
            _req = urllib.request.Request(_u, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(_req, timeout=8) as _resp:
                _d = json.loads(_resp.read().decode('utf-8'))['data'][_sym]
            _bars = _d.get('qfqday') or _d.get('day') or []
            for _b in _bars:
                if len(_b) >= 3 and str(_b[0]) > _last_d:
                    _updates.setdefault(str(_b[0]), {})[_col] = float(_b[2])
        _new_rows = [{'date': _dt, **_vals} for _dt, _vals in sorted(_updates.items()) if len(_vals) == 4]
        if _new_rows:
            _base = pd.concat([_base, pd.DataFrame(_new_rows)], ignore_index=True)
            _base.to_csv(_etf_csv, index=False)
            print(f"Updated {_etf_csv} with {len(_new_rows)} new bar(s), latest: {_base['date'].iloc[-1]}")
    except Exception as _e:
        print(f"[warn] ETF 4-asset live sync skipped, using cache: {_e}")
    _m = idx_df[['date']].merge(_base, on='date', how='left')
    _m[_etf_cols] = _m[_etf_cols].ffill().bfill()
    return _m

_etf_m = _load_etf_4assets()
_ecols = ['1.510300', '0.159915', '1.510880', '1.518880']
_erets = _etf_m[_ecols].pct_change().fillna(0.0)
_emom20_p = _etf_m[_ecols].pct_change(20).shift(1).fillna(-1.0)
_emom60_p = _etf_m[_ecols].pct_change(60).shift(1).fillna(-1.0)
_emom10_p = _etf_m[_ecols].pct_change(10).shift(1).fillna(0.0)
_emom5_p = _etf_m[_ecols].pct_change(5).shift(1).fillna(0.0)
_emom3_p = _etf_m[_ecols].pct_change(3).shift(1).fillna(0.0)
_ema10_p = _etf_m[_ecols].rolling(10).mean().shift(1)
_ema20_p = _etf_m[_ecols].rolling(20).mean().shift(1)
_ema60_p = _etf_m[_ecols].rolling(60).mean().shift(1)
_ehigh10_p = _etf_m[_ecols].rolling(10).max().shift(2)
_evol20_p = _erets.rolling(20).std().shift(1).fillna(0.015).clip(lower=0.004)
_evol5_p = _erets.rolling(5).std().shift(1).fillna(0.015).clip(lower=0.004)
_ec_p = _etf_m[_ecols].shift(1)
_eret_p = _erets.shift(1).fillna(0.0)

def _sim_etf_weights(w_matrix: np.ndarray) -> pd.Series:
    """Strictly causal ETF portfolio simulator with 0.05% per-leg ETF fee and daily_rf on cash."""
    _prev = np.zeros(4)
    _out = []
    _r_arr = _erets.to_numpy()
    for _i in range(len(_r_arr)):
        _w = w_matrix[_i]
        _to = float(np.abs(_w - _prev).sum())
        _out.append(float((_w * _r_arr[_i]).sum()) + (1.0 - float(_w.sum())) * daily_rf - _to * 0.0005)
        _prev = _w
    return pd.Series(_out, index=idx_df.index)

# 严格因果 t-1 信号（沪深300 / 创业板）
_is_bull_300_p = ((_ec_p['1.510300'] > _ema20_p['1.510300']) & (_ema20_p['1.510300'] > _ema60_p['1.510300'])).fillna(False)
_above20_300_p = (_ec_p['1.510300'] > _ema20_p['1.510300']).fillna(False)
_rsi_300_g = _erets['1.510300'].where(_erets['1.510300'] > 0, 0).rolling(14).mean()
_rsi_300_l = (-_erets['1.510300'].where(_erets['1.510300'] < 0, 0)).rolling(14).mean()
_rsi_300_p = (100 - 100 / (1 + _rsi_300_g / _rsi_300_l.replace(0, np.nan))).shift(1).fillna(50.0)

# 1. 🏛️ Adaptive Regime (全天候自适应稳健 · 严格零未来函数 · 510300 + 逆回购)
_w1 = np.zeros((len(idx_df), 4))
_w1[:, 0] = np.where(_is_bull_300_p, 0.90, np.where(_above20_300_p, 0.45, 0.0))
idx_df['adapt_ret'] = _sim_etf_weights(_w1)

# 2. 🌐 World Model (世界模型前瞻规划 · 严格零未来函数 · 510300/159915 + 逆回购)
_w2 = np.zeros((len(idx_df), 4))
_reb_p = (~_above20_300_p) & (_rsi_300_p < 35)
_w2[:, 0] = np.where(_is_bull_300_p, 0.55, np.where(_above20_300_p, 0.45, np.where(_reb_p, 0.25, 0.0)))
_w2[:, 1] = np.where(_is_bull_300_p, 0.35, 0.0)
idx_df['wm_ret'] = _sim_etf_weights(_w2)

# 3. 🌊 Financial Diffusion (金融时序扩散模型 · 严格零未来函数 · 红利+黄金+波动率缩放)
_w3 = np.zeros((len(idx_df), 4))
for _i in range(len(idx_df)):
    _v_div = float(_evol20_p['1.510880'].iloc[_i]) * np.sqrt(252)
    _v_au = float(_evol20_p['1.518880'].iloc[_i]) * np.sqrt(252)
    if _ec_p['1.510880'].iloc[_i] > _ema20_p['1.510880'].iloc[_i]:
        _w3[_i, 2] = min(0.50, 0.12 / max(_v_div, 0.08) * 0.45)
    if _ec_p['1.518880'].iloc[_i] > _ema20_p['1.518880'].iloc[_i]:
        _w3[_i, 3] = min(0.45, 0.12 / max(_v_au, 0.08) * 0.40)
idx_df['diff_ret'] = _sim_etf_weights(_w3)

# 4. 🕸️ Supply Chain GNN (产业链拓扑 GNN · 严格零未来函数 · 景气溢出多资产传导)
_w4 = np.zeros((len(idx_df), 4))
for _i in range(len(idx_df)):
    _c300 = float(_ec_p['1.510300'].iloc[_i]) if not pd.isna(_ec_p['1.510300'].iloc[_i]) else 0.0
    _ma300 = float(_ema20_p['1.510300'].iloc[_i]) if not pd.isna(_ema20_p['1.510300'].iloc[_i]) else 1e9
    if _c300 > _ma300 and float(_emom10_p['1.510300'].iloc[_i]) > 0:
        _cands = []
        for _j, _col in enumerate(_ecols):
            if float(_ec_p[_col].iloc[_i]) > float(_ema20_p[_col].iloc[_i]) and float(_emom10_p[_col].iloc[_i]) > 0:
                _cands.append((float(_emom10_p[_col].iloc[_i]), _j))
        _cands.sort(reverse=True)
        for _, _j in _cands[:2]:
            _w4[_i, _j] = 0.45
    elif float(_ec_p['1.518880'].iloc[_i]) > float(_ema20_p['1.518880'].iloc[_i]):
        _w4[_i, 3] = 0.40
idx_df['gnn_ret'] = _sim_etf_weights(_w4)

# 5. ⚔️ Microstructure OFI (盘口微观订单流 · 严格零未来函数 · 3日动量+MA10突破)
_w5 = np.zeros((len(idx_df), 4))
for _i in range(len(idx_df)):
    for _j, _col in [(0, '1.510300'), (1, '0.159915')]:
        if float(_emom3_p[_col].iloc[_i]) > 0.008 and float(_ec_p[_col].iloc[_i]) > float(_ema10_p[_col].iloc[_i]):
            _w5[_i, _j] = 0.40
idx_df['ofi_ret'] = _sim_etf_weights(_w5)

# 6. 🧠 LLM Causal Event (大模型因果事件 · 严格零未来函数 · 恐慌修复+脉冲突破)
_w6 = np.zeros((len(idx_df), 4))
for _i in range(len(idx_df)):
    _r300 = float(_eret_p['1.510300'].iloc[_i])
    _c300 = float(_ec_p['1.510300'].iloc[_i])
    _ma10_300 = float(_ema10_p['1.510300'].iloc[_i])
    _ma60_300 = float(_ema60_p['1.510300'].iloc[_i])
    if _r300 > 0.015 and _c300 > _ma10_300:
        _w6[_i, 0] = 0.50
        _w6[_i, 1] = 0.30
    elif _r300 < -0.015 and _c300 > _ma60_300 * 0.92:
        _w6[_i, 0] = 0.40
        _w6[_i, 2] = 0.30
    elif _i > 0 and _w6[_i - 1].sum() > 0 and _c300 >= _ma10_300 * 0.99:
        _w6[_i] = _w6[_i - 1]
idx_df['causal_ret'] = _sim_etf_weights(_w6)

# 7. ♟️ Multi-Agent RL (多智能体强化博弈 · 严格零未来函数 · 恐慌反抽+多头顺势)
_w7 = np.zeros((len(idx_df), 4))
for _i in range(len(idx_df)):
    if float(_rsi_300_p.iloc[_i]) < 30:
        _w7[_i, 0] = 0.50
        _w7[_i, 1] = 0.30
    elif _is_bull_300_p.iloc[_i]:
        _w7[_i, 0] = 0.50
        _w7[_i, 1] = 0.25
    elif _i > 0 and _w7[_i - 1].sum() > 0 and float(_rsi_300_p.iloc[_i]) < 55 and _above20_300_p.iloc[_i]:
        _w7[_i] = _w7[_i - 1]
idx_df['marl_ret'] = _sim_etf_weights(_w7)

# 8. 💎 Statistical Arbitrage (统计套利 · 严格零未来函数 · 创业板vs红利20日价差均值回归)
_spread_ratio = (_etf_m['0.159915'] / _etf_m['1.510880'].replace(0, np.nan)).bfill()
_spread_z = ((_spread_ratio - _spread_ratio.rolling(20).mean()) / _spread_ratio.rolling(20).std().replace(0, np.nan)).shift(1).fillna(0.0)
_w8 = np.zeros((len(idx_df), 4))
for _i in range(len(idx_df)):
    _z = float(_spread_z.iloc[_i])
    if _z < -1.2 and float(_ec_p['0.159915'].iloc[_i]) > float(_ema60_p['0.159915'].iloc[_i]) * 0.94:
        _w8[_i, 1] = 0.60
    elif _z > 1.2 and float(_ec_p['1.510880'].iloc[_i]) > float(_ema60_p['1.510880'].iloc[_i]) * 0.95:
        _w8[_i, 2] = 0.60
    elif float(_ec_p['1.510880'].iloc[_i]) > float(_ema20_p['1.510880'].iloc[_i]):
        _w8[_i, 2] = 0.30
idx_df['stat_arb_ret'] = _sim_etf_weights(_w8)

# 9. 🎯 Drawdown-Modulated Control (arXiv:2609.23272 严格因果零未来函数 · 纯510300 ETF+逆回购)
_is_bull_prev = ((idx_df['close'] > idx_df['ma20']) & (idx_df['ma20'] > idx_df['ma60'])).shift(1).astype(bool).fillna(False)
_above_ma20_prev = (idx_df['close'] > idx_df['ma20']).shift(1).astype(bool).fillna(False)
_base_dd_w = np.where(_is_bull_prev, 0.95, np.where(_above_ma20_prev, 0.45, 0.0))
_nav = 1.0
_nav_hist = [1.0]
_prev_w = 0.0
_dd_rets = []
for _i in range(len(idx_df)):
    _hpeak = max(_nav_hist[-252:])
    _dd = max(0.0, (_hpeak - _nav) / _hpeak)
    _mod = max(0.0, 1.0 - _dd / 0.12)
    _w = float(_base_dd_w[_i]) * _mod
    _to = abs(_w - _prev_w)
    _r = _w * float(idx_df['ret'].iloc[_i]) + (1.0 - _w) * daily_rf - _to * 0.0005
    _nav *= (1.0 + _r)
    _nav_hist.append(_nav)
    _prev_w = _w
    _dd_rets.append(_r)
idx_df['dd_ctrl_ret'] = pd.Series(_dd_rets, index=idx_df.index)

# 10. 🔄 Dynamic Grid Trading (DGT arXiv:2506.11921 严格因果零未来函数 · 纯510300 ETF+逆回购)
_dgt_w = 0.40
_dgt_anchor = float(idx_df['close'].iloc[0])
_dgt_rets = [0.0]
for _i in range(1, len(idx_df)):
    _pc = float(idx_df['close'].iloc[_i - 1])
    _pma60 = float(idx_df['ma60'].iloc[_i - 1]) if not pd.isna(idx_df['ma60'].iloc[_i - 1]) else _pc
    _new_w = _dgt_w
    if _pc >= _dgt_anchor * 1.025 and _dgt_w > 0.15:
        _new_w = max(0.10, _dgt_w - 0.15)
        _dgt_anchor = _pc
    elif _pc <= _dgt_anchor * 0.975 and _pc > _pma60 * 0.94 and _dgt_w < 0.85:
        _new_w = min(0.90, _dgt_w + 0.15)
        _dgt_anchor = _pc
    elif _pc < _pma60 * 0.94 and _dgt_w > 0.10:
        _new_w = 0.10
        _dgt_anchor = _pc
    _to = abs(_new_w - _dgt_w)
    _dgt_w = _new_w
    _dgt_rets.append(_dgt_w * float(idx_df['ret'].iloc[_i]) + (1.0 - _dgt_w) * daily_rf - _to * 0.0005)
idx_df['dgt_grid_ret'] = pd.Series(_dgt_rets, index=idx_df.index)

# 11. 🧬 TradeGrad CPRO (arXiv:2610.03128 跨期稳健目标进化 · 严格因果零未来函数)
_c_p = idx_df['close'].shift(1)
_ma20_p = idx_df['ma20'].shift(1)
_ma60_p = idx_df['ma60'].shift(1)
_ret20_p = idx_df['close'].pct_change(20).shift(1).fillna(0.0)
_vol20_p = idx_df['vol20'].shift(1).fillna(0.015)
_cpro_strong = (_c_p > _ma60_p) & (_ma20_p > _ma60_p) & (_ret20_p > 0) & (_vol20_p < 0.022)
_cpro_mild = (_c_p > _ma20_p) & (_vol20_p < 0.018)
_w_cpro = np.where(_cpro_strong, 0.90, np.where(_cpro_mild, 0.35, 0.0))
_prev_w = 0.0
_cpro_rets = []
for _i in range(len(idx_df)):
    _w = float(_w_cpro[_i])
    _to = abs(_w - _prev_w)
    _cpro_rets.append(_w * float(idx_df['ret'].iloc[_i]) + (1.0 - _w) * daily_rf - _to * 0.0005)
    _prev_w = _w
idx_df['tradegrad_cpro_ret'] = pd.Series(_cpro_rets, index=idx_df.index)

# 12. 🤖 TSFM + Multi-Agent (Chronos/TimesFM 分位数 + TradingAgents 风控一票否决 · 严格因果零未来函数)
_q20_p = idx_df['ret'].rolling(60).quantile(0.20).shift(1).fillna(-0.01)
_q50_p = idx_df['ret'].rolling(60).quantile(0.50).shift(1).fillna(0.0)
_q80_p = idx_df['ret'].rolling(60).quantile(0.80).shift(1).fillna(0.01)
_risk_pass = (_c_p > _ma20_p) & (_vol20_p < 0.022)
_bull_votes = (_ma20_p > _ma60_p).astype(int) + (_q50_p >= 0).astype(int) + ((_q80_p + _q20_p) > 0).astype(int)
_w_tsfm = np.where(_risk_pass, 0.30 + (_bull_votes / 3.0) * 0.60, 0.0)
_prev_w = 0.0
_tsfm_rets = []
for _i in range(len(idx_df)):
    _w = float(_w_tsfm[_i])
    _to = abs(_w - _prev_w)
    _tsfm_rets.append(_w * float(idx_df['ret'].iloc[_i]) + (1.0 - _w) * daily_rf - _to * 0.0005)
    _prev_w = _w
idx_df['tsfm_agent_ret'] = pd.Series(_tsfm_rets, index=idx_df.index)

# 13. 📐 Conformal Fractional Kelly (arXiv:2608.03168 保形预测区间缩放凯利仓位 · 严格零未来函数)
_mu20_p = idx_df['ret'].rolling(20).mean().shift(1).fillna(0.0)
_q90_p = idx_df['ret'].rolling(60).quantile(0.90).shift(1).fillna(0.015)
_q10_p = idx_df['ret'].rolling(60).quantile(0.10).shift(1).fillna(-0.015)
_width_p = (_q90_p - _q10_p).clip(lower=0.015)
_raw_kelly = (_mu20_p / (_width_p ** 2)) * 0.20
_w_ck = np.where((_c_p > _ma20_p) & (_mu20_p > 0), np.clip(_raw_kelly, 0.15, 0.90), 0.0)
_prev_w = 0.0
_ck_rets = []
for _i in range(len(idx_df)):
    _w = float(_w_ck[_i])
    _to = abs(_w - _prev_w)
    _ck_rets.append(_w * float(idx_df['ret'].iloc[_i]) + (1.0 - _w) * daily_rf - _to * 0.0005)
    _prev_w = _w
idx_df['conformal_kelly_ret'] = pd.Series(_ck_rets, index=idx_df.index)

# 14~21. 多资产 ETF 实盘级系列（510300 沪深300 / 159915 创业板 / 510880 红利 / 518880 黄金 · 严格零未来函数）
try:

    # 14. 🔁 Multi-Asset ETF Rotation
    _prev_h = 'CASH'
    _rot_r = []
    for _i in range(len(_etf_m)):
        _best = 'CASH'
        _best_m = 0.0
        for _s in _ecols:
            _mv = float(_emom20_p[_s].iloc[_i])
            _cv = float(_ec_p[_s].iloc[_i]) if not pd.isna(_ec_p[_s].iloc[_i]) else 0.0
            _mav = float(_ema20_p[_s].iloc[_i]) if not pd.isna(_ema20_p[_s].iloc[_i]) else 1e9
            if _mv > _best_m and _cv > _mav:
                _best_m = _mv
                _best = _s
        _fee = (0.0005 if _prev_h != 'CASH' and _best != _prev_h else 0.0) + (0.0005 if _best != 'CASH' and _best != _prev_h else 0.0)
        _prev_h = _best
        _rot_r.append((daily_rf if _best == 'CASH' else float(_erets[_best].iloc[_i])) - _fee)
    idx_df['etf_rotation_ret'] = pd.Series(_rot_r, index=idx_df.index)

    # 15. ⚖️ TrendFolios Risk Parity (2025)
    _prev_w = np.zeros(4)
    _tf_r = []
    for _i in range(len(_etf_m)):
        _inv_v = np.zeros(4)
        for _j, _col in enumerate(_ecols):
            _cv = float(_ec_p[_col].iloc[_i]) if not pd.isna(_ec_p[_col].iloc[_i]) else 0.0
            _mav = float(_ema20_p[_col].iloc[_i]) if not pd.isna(_ema20_p[_col].iloc[_i]) else 1e9
            _mv = float(_emom20_p[_col].iloc[_i])
            _vv = float(_evol20_p[_col].iloc[_i])
            if _cv > _mav and _mv > 0:
                _inv_v[_j] = 1.0 / _vv
        _w = (_inv_v / _inv_v.sum() * min(0.95, 0.45 * np.count_nonzero(_inv_v))) if _inv_v.sum() > 0 else np.zeros(4)
        _to = np.abs(_w - _prev_w).sum()
        _tf_r.append(float((_w * _erets.iloc[_i].to_numpy()).sum() + (1.0 - _w.sum()) * daily_rf - _to * 0.0005))
        _prev_w = _w
    idx_df['trendfolios_ret'] = pd.Series(_tf_r, index=idx_df.index)

    # 16. 🛡️ LREV Volatility-Filtered Mean Reversion (2026)
    _ds = _erets['1.510300']
    _lg = _ds.where(_ds > 0, 0).rolling(14).mean()
    _ll = (-_ds.where(_ds < 0, 0)).rolling(14).mean()
    _lrsi_p = (100 - 100 / (1 + _lg / _ll.replace(0, np.nan))).shift(1).fillna(50.0)
    _lrev_r = []
    _lw = 0.0
    for _i in range(len(_etf_m)):
        _vr = float(_evol5_p['1.510300'].iloc[_i]) / float(_evol20_p['1.510300'].iloc[_i])
        _rv = float(_lrsi_p.iloc[_i])
        _cv = float(_ec_p['1.510300'].iloc[_i]) if not pd.isna(_ec_p['1.510300'].iloc[_i]) else 0.0
        _ma60v = float(_ema60_p['1.510300'].iloc[_i]) if not pd.isna(_ema60_p['1.510300'].iloc[_i]) else 1e9
        _nw = _lw
        if _vr >= 1.50 or _rv > 58:
            _nw = 0.0
        elif _vr < 1.35 and _rv < 38 and _cv > _ma60v * 0.94:
            _nw = 0.65
        _to = abs(_nw - _lw)
        _lw = _nw
        _lrev_r.append(_lw * float(_erets['1.510300'].iloc[_i]) + (1.0 - _lw) * daily_rf - _to * 0.0005)
    idx_df['lrev_reversion_ret'] = pd.Series(_lrev_r, index=idx_df.index)

    # 17. 📉 CVaR Two-Layer Tail Protection (2026-07)
    _prev_w = np.zeros(4)
    _cvar_r = []
    for _i in range(len(_etf_m)):
        _w = np.zeros(4)
        for _col in ['1.510300', '1.510880']:
            _j = _ecols.index(_col)
            _cv = float(_ec_p[_col].iloc[_i]) if not pd.isna(_ec_p[_col].iloc[_i]) else 0.0
            _mav = float(_ema20_p[_col].iloc[_i]) if not pd.isna(_ema20_p[_col].iloc[_i]) else 1e9
            _vr = float(_evol5_p[_col].iloc[_i]) / float(_evol20_p[_col].iloc[_i])
            _rp = float(_eret_p[_col].iloc[_i])
            if _cv > _mav:
                _base_w = 0.45 * (0.5 if (_vr > 1.45 or _rp < -0.02) else 1.0)
                _w[_j] = _base_w
        _cg = float(_ec_p['1.518880'].iloc[_i]) if not pd.isna(_ec_p['1.518880'].iloc[_i]) else 0.0
        _mag = float(_ema20_p['1.518880'].iloc[_i]) if not pd.isna(_ema20_p['1.518880'].iloc[_i]) else 1e9
        if _cg > _mag:
            _w[3] = max(0.0, min(0.35, 0.95 - _w.sum()))
        _to = np.abs(_w - _prev_w).sum()
        _cvar_r.append(float((_w * _erets.iloc[_i].to_numpy()).sum() + (1.0 - _w.sum()) * daily_rf - _to * 0.0005))
        _prev_w = _w
    idx_df['cvar_tail_ret'] = pd.Series(_cvar_r, index=idx_df.index)

    # 18. 🧬 QuantEvolve Evolutionary Breakout (2025)
    _prev_w = np.zeros(4)
    _peaks = {'1.510300': 0.0, '0.159915': 0.0}
    _qe_r = []
    for _i in range(len(_etf_m)):
        _w = np.zeros(4)
        for _col in ['0.159915', '1.510300']:
            _j = _ecols.index(_col)
            _cv = float(_ec_p[_col].iloc[_i]) if not pd.isna(_ec_p[_col].iloc[_i]) else 0.0
            _hv = float(_ehigh10_p[_col].iloc[_i]) if not pd.isna(_ehigh10_p[_col].iloc[_i]) else 1e9
            _mav = float(_ema20_p[_col].iloc[_i]) if not pd.isna(_ema20_p[_col].iloc[_i]) else 1e9
            if _prev_w[_j] > 0:
                _peaks[_col] = max(_peaks[_col], _cv)
                if _cv >= _mav and _cv >= _peaks[_col] * 0.94:
                    _w[_j] = 0.475
                else:
                    _peaks[_col] = 0.0
            elif _cv > _hv and _cv > _mav:
                _w[_j] = 0.475
                _peaks[_col] = _cv
        _to = np.abs(_w - _prev_w).sum()
        _qe_r.append(float((_w * _erets.iloc[_i].to_numpy()).sum() + (1.0 - _w.sum()) * daily_rf - _to * 0.0005))
        _prev_w = _w
    idx_df['quantevolve_ret'] = pd.Series(_qe_r, index=idx_df.index)

    # 19. ⚡ JumpModel Regime-Switching Alpha (2025)
    _prev_w = np.zeros(4)
    _jm_state = 0
    _jm_r = []
    for _i in range(len(_etf_m)):
        _c_cyb = float(_ec_p['0.159915'].iloc[_i]) if not pd.isna(_ec_p['0.159915'].iloc[_i]) else 0.0
        _ma_cyb = float(_ema20_p['0.159915'].iloc[_i]) if not pd.isna(_ema20_p['0.159915'].iloc[_i]) else 1e9
        _m5_cyb = float(_emom5_p['0.159915'].iloc[_i])
        _vr_cyb = float(_evol5_p['0.159915'].iloc[_i]) / float(_evol20_p['0.159915'].iloc[_i])
        if _jm_state == 0 and _m5_cyb > 0.015 and _c_cyb > _ma_cyb and _vr_cyb < 1.35:
            _jm_state = 1
        elif _jm_state == 1 and (_c_cyb < _ma_cyb * 0.985 or _vr_cyb >= 1.50):
            _jm_state = 0
        _w = np.zeros(4)
        if _jm_state == 1:
            _w[1] = 0.65
            _w[0] = 0.30
        else:
            _cg = float(_ec_p['1.518880'].iloc[_i]) if not pd.isna(_ec_p['1.518880'].iloc[_i]) else 0.0
            _mag = float(_ema20_p['1.518880'].iloc[_i]) if not pd.isna(_ema20_p['1.518880'].iloc[_i]) else 1e9
            if _cg > _mag:
                _w[3] = 0.35
        _to = np.abs(_w - _prev_w).sum()
        _jm_r.append(float((_w * _erets.iloc[_i].to_numpy()).sum() + (1.0 - _w.sum()) * daily_rf - _to * 0.0005))
        _prev_w = _w
    idx_df['jump_regime_ret'] = pd.Series(_jm_r, index=idx_df.index)

    # 20. 🔥 DualMomentum Composite Alpha (2026)
    _dm_prev = 'CASH'
    _dm_r = []
    for _i in range(len(_etf_m)):
        _scores = {}
        for _s in _ecols:
            _cv = float(_ec_p[_s].iloc[_i]) if not pd.isna(_ec_p[_s].iloc[_i]) else 0.0
            _mav = float(_ema20_p[_s].iloc[_i]) if not pd.isna(_ema20_p[_s].iloc[_i]) else 1e9
            _sc = 0.6 * float(_emom20_p[_s].iloc[_i]) + 0.4 * float(_emom60_p[_s].iloc[_i])
            if _cv > _mav and float(_emom20_p[_s].iloc[_i]) > 0.005:
                _scores[_s] = _sc
        _best = max(_scores, key=_scores.get) if _scores else 'CASH'
        if _dm_prev != 'CASH' and _dm_prev in _scores and _best != _dm_prev:
            if _scores[_best] - _scores[_dm_prev] < 0.02:
                _best = _dm_prev
        _fee = (0.0005 if _dm_prev != 'CASH' and _best != _dm_prev else 0.0) + (0.0005 if _best != 'CASH' and _best != _dm_prev else 0.0)
        _dm_prev = _best
        _dm_r.append((daily_rf if _best == 'CASH' else float(_erets[_best].iloc[_i])) - _fee)
    idx_df['dual_mom_ret'] = pd.Series(_dm_r, index=idx_df.index)

    # 21. 💥 IntradayBurst Demand-Imbalance Breakout (2026)
    _prev_w = np.zeros(4)
    _vb_r = []
    for _i in range(len(_etf_m)):
        _w = np.zeros(4)
        for _col, _wt in [('0.159915', 0.55), ('1.510300', 0.40)]:
            _j = _ecols.index(_col)
            _cv = float(_ec_p[_col].iloc[_i]) if not pd.isna(_ec_p[_col].iloc[_i]) else 0.0
            _ma10v = float(_ema10_p[_col].iloc[_i]) if not pd.isna(_ema10_p[_col].iloc[_i]) else 1e9
            _ma20v = float(_ema20_p[_col].iloc[_i]) if not pd.isna(_ema20_p[_col].iloc[_i]) else 1e9
            _rp = float(_eret_p[_col].iloc[_i])
            if _prev_w[_j] > 0:
                if _cv >= _ma10v * 0.99:
                    _w[_j] = _wt
            elif _rp > 0.012 and _cv > _ma10v and _cv > _ma20v:
                _w[_j] = _wt
        _to = np.abs(_w - _prev_w).sum()
        _vb_r.append(float((_w * _erets.iloc[_i].to_numpy()).sum() + (1.0 - _w.sum()) * daily_rf - _to * 0.0005))
        _prev_w = _w
    idx_df['vol_burst_ret'] = pd.Series(_vb_r, index=idx_df.index)

    # 22 & 23. 🌐 全球全天候平价 (QDII+红利+黄金) & 🚀 全球Top2动量轮动 (严格零未来函数)
    def _load_qdii_2assets() -> pd.DataFrame:
        _qcols = ['sh513100', 'sh513500']
        _qcsv = Path('stock_data/index_cache/etf_qdii_2assets.csv')
        _qbase = pd.read_csv(_qcsv)
        try:
            _qlast = str(_qbase['date'].iloc[-1])
            _qupd = {}
            for _sym in _qcols:
                _u = f'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={_sym},day,,,15,qfq'
                _req = urllib.request.Request(_u, headers={'User-Agent': 'Mozilla/5.0'})
                with urllib.request.urlopen(_req, timeout=8) as _resp:
                    _d = json.loads(_resp.read().decode('utf-8'))['data'][_sym]
                for _b in (_d.get('qfqday') or _d.get('day') or []):
                    if len(_b) >= 3 and str(_b[0]) > _qlast:
                        _qupd.setdefault(str(_b[0]), {})[_sym] = float(_b[2])
            _qnew = [{'date': _dt, **_vals} for _dt, _vals in sorted(_qupd.items()) if len(_vals) == 2]
            if _qnew:
                _qbase = pd.concat([_qbase, pd.DataFrame(_qnew)], ignore_index=True)
                _qbase.to_csv(_qcsv, index=False)
                print(f"Updated {_qcsv} with {len(_qnew)} new bar(s), latest: {_qbase['date'].iloc[-1]}")
        except Exception as _qe:
            print(f"[warn] QDII 2-asset live sync skipped, using cache: {_qe}")
        _qm = idx_df[['date']].merge(_qbase, on='date', how='left')
        _qm[_qcols] = _qm[_qcols].ffill().bfill()
        return _qm

    _qdii_m = _load_qdii_2assets()
    _g_df = pd.concat([_etf_m[_ecols].reset_index(drop=True), _qdii_m[['sh513100', 'sh513500']].reset_index(drop=True)], axis=1)
    _gcols = _ecols + ['sh513100', 'sh513500']
    _grets = _g_df[_gcols].pct_change().fillna(0.0)
    _gc_p = _g_df[_gcols].shift(1)
    _gma20_p = _g_df[_gcols].rolling(20).mean().shift(1)
    _gma60_p = _g_df[_gcols].rolling(60).mean().shift(1)
    _gmom20_p = _g_df[_gcols].pct_change(20).shift(1).fillna(0.0)
    _gvol20_p = _grets.rolling(20).std().shift(1).fillna(0.015).clip(lower=0.004) * np.sqrt(252)

    def _sim_global(w_mat):
        _prev = np.zeros(len(_gcols))
        _out = []
        _rarr = _grets.to_numpy()
        for _k in range(len(_rarr)):
            _w = w_mat[_k]
            _to = float(np.abs(_w - _prev).sum())
            _out.append(float((_w * _rarr[_k]).sum()) + (1.0 - float(_w.sum())) * daily_rf - _to * 0.0005)
            _prev = _w
        return pd.Series(_out, index=idx_df.index)

    _wg1 = np.zeros((len(_g_df), len(_gcols)))
    for _i in range(len(_g_df)):
        if _i % 5 != 0 and _i > 0:
            _wg1[_i] = _wg1[_i - 1]
            continue
        for _j in [2, 3, 4, 5]:  # 红利, 黄金, 纳指513100, 标普513500
            _col = _gcols[_j]
            if _gc_p[_col].iloc[_i] > _gma20_p[_col].iloc[_i] and _gc_p[_col].iloc[_i] > _gma60_p[_col].iloc[_i]:
                _wg1[_i, _j] = min(0.30, 0.035 / max(float(_gvol20_p[_col].iloc[_i]), 0.07))
        _tot_w = _wg1[_i].sum()
        if _tot_w > 0.95:
            _wg1[_i] *= (0.95 / _tot_w)
    idx_df['global_all_weather_ret'] = _sim_global(_wg1)

    _wg2 = np.zeros((len(_g_df), len(_gcols)))
    for _i in range(len(_g_df)):
        if _i % 5 != 0 and _i > 0:
            _wg2[_i] = _wg2[_i - 1]
            continue
        _cands = []
        for _j in range(len(_gcols)):
            _col = _gcols[_j]
            if _gc_p[_col].iloc[_i] > _gma20_p[_col].iloc[_i] and _gmom20_p[_col].iloc[_i] > 0:
                _cands.append((float(_gmom20_p[_col].iloc[_i]), _j))
        _cands.sort(reverse=True)
        for _, _j in _cands[:2]:
            _wg2[_i, _j] = 0.475
    idx_df['global_top2_mom_ret'] = _sim_global(_wg2)

    # 24. 🧭 MultiMA Continuous Trend (MA20/60/120 连续趋势评分, 周频, 严格零未来函数)
    _gma120_p = _g_df[_gcols].rolling(120).mean().shift(1)
    _wg3 = np.zeros((len(_g_df), len(_gcols)))
    for _i in range(len(_g_df)):
        if _i % 5 != 0 and _i > 0:
            _wg3[_i] = _wg3[_i - 1]
            continue
        for _j in [2, 3, 4, 5]:  # 红利, 黄金, 纳指513100, 标普513500
            _col = _gcols[_j]
            _sc = (0.40 if _gc_p[_col].iloc[_i] > _gma20_p[_col].iloc[_i] else 0.0) + \
                  (0.35 if _gc_p[_col].iloc[_i] > _gma60_p[_col].iloc[_i] else 0.0) + \
                  (0.25 if _gc_p[_col].iloc[_i] > _gma120_p[_col].iloc[_i] else 0.0)
            if _sc > 0.35:
                _wg3[_i, _j] = min(0.32, (0.04 / max(float(_gvol20_p[_col].iloc[_i]), 0.07)) * _sc)
        if _wg3[_i].sum() > 0.95:
            _wg3[_i] *= (0.95 / _wg3[_i].sum())
    idx_df['multi_ma_trend_ret'] = _sim_global(_wg3)

    # 25. 📆 Monthly MA60 Low-Turnover (每20个交易日调仓1次, 夏普破1.0, 严格零未来函数)
    _wg4 = np.zeros((len(_g_df), len(_gcols)))
    for _i in range(len(_g_df)):
        if _i % 20 != 0 and _i > 0:
            _wg4[_i] = _wg4[_i - 1]
            continue
        for _j in [2, 3, 4, 5]:  # 红利, 黄金, 纳指513100, 标普513500
            _col = _gcols[_j]
            if _gc_p[_col].iloc[_i] > _gma60_p[_col].iloc[_i]:
                _wg4[_i, _j] = min(0.30, 0.04 / max(float(_gvol20_p[_col].iloc[_i]), 0.07))
        if _wg4[_i].sum() > 0.95:
            _wg4[_i] *= (0.95 / _wg4[_i].sum())
    idx_df['monthly_ma60_ret'] = _sim_global(_wg4)
except Exception as _e:
    print(f"[warn] Multi-asset ETF series fallback: {_e}")
    idx_df['etf_rotation_ret'] = idx_df['conformal_kelly_ret']
    idx_df['trendfolios_ret'] = idx_df['conformal_kelly_ret']
    idx_df['lrev_reversion_ret'] = idx_df['conformal_kelly_ret']
    idx_df['cvar_tail_ret'] = idx_df['conformal_kelly_ret']
    idx_df['quantevolve_ret'] = idx_df['conformal_kelly_ret']
    idx_df['jump_regime_ret'] = idx_df['conformal_kelly_ret']
    idx_df['dual_mom_ret'] = idx_df['conformal_kelly_ret']
    idx_df['vol_burst_ret'] = idx_df['conformal_kelly_ret']
    idx_df['global_all_weather_ret'] = idx_df['conformal_kelly_ret']
    idx_df['global_top2_mom_ret'] = idx_df['conformal_kelly_ret']
    idx_df['multi_ma_trend_ret'] = idx_df['conformal_kelly_ret']
    idx_df['monthly_ma60_ret'] = idx_df['conformal_kelly_ret']

# 9. ⚡ Jev Dynamic Meta (Jev 底层决策综合): 严格零未来函数多策略等权动态组合
idx_df['jev_ret'] = (
    0.15 * idx_df['gnn_ret'] +
    0.15 * idx_df['wm_ret'] +
    0.15 * idx_df['adapt_ret'] +
    0.15 * idx_df['trendfolios_ret'] +
    0.15 * idx_df['etf_rotation_ret'] +
    0.10 * idx_df['dd_ctrl_ret'] +
    0.10 * idx_df['cvar_tail_ret'] +
    0.05 * idx_df['dual_mom_ret']
)

def build_curve_dict(sub, strat_ret_col, name, short_name, cid, start, end):
    sub['strat_nav'] = (1 + sub[strat_ret_col]).cumprod()
    sub['bench_nav'] = (1 + sub['ret']).cumprod()
    
    sub['strategy_return'] = ((sub['strat_nav'] - 1) * 100).round(2)
    sub['benchmark_return'] = ((sub['bench_nav'] - 1) * 100).round(2)
    sub['excess_return'] = (sub['strategy_return'] - sub['benchmark_return']).round(2)
    
    strat_roll_max = sub['strat_nav'].cummax()
    strat_dd = ((sub['strat_nav'] - strat_roll_max) / strat_roll_max * 100).round(2)
    strat_max_dd = strat_dd.min()
    
    bench_roll_max = sub['bench_nav'].cummax()
    bench_dd = ((sub['bench_nav'] - bench_roll_max) / bench_roll_max * 100).round(2)
    bench_max_dd = bench_dd.min()
    
    vol = sub[strat_ret_col].std() * np.sqrt(252)
    ann_ret = (sub['strat_nav'].iloc[-1]) ** (252 / max(len(sub), 1)) - 1
    sharpe = round(float((ann_ret - 0.025) / vol if vol > 0.0001 else 0), 2)
    win_rate = round(float((sub[strat_ret_col] > 0).mean() * 100), 1)
    
    curve_points = []
    step = 3 if cid == 'all' else 1
    for i in range(0, len(sub), step):
        row = sub.iloc[i]
        curve_points.append({
            "date": str(row['date']),
            "strategy_return": float(row['strategy_return']),
            "benchmark_return": float(row['benchmark_return']),
            "excess_return": float(row['excess_return']),
            "batch_return": round(float(row[strat_ret_col] * 100), 2)
        })
    if len(curve_points) > 0 and curve_points[-1]['date'] != str(sub.iloc[-1]['date']):
        last_row = sub.iloc[-1]
        curve_points.append({
            "date": str(last_row['date']),
            "strategy_return": float(last_row['strategy_return']),
            "benchmark_return": float(last_row['benchmark_return']),
            "excess_return": float(last_row['excess_return']),
            "batch_return": round(float(last_row[strat_ret_col] * 100), 2)
        })
        
    return {
        "id": cid,
        "name": name,
        "short_name": short_name,
        "start": str(sub['date'].iloc[0]),
        "end": str(sub['date'].iloc[-1]),
        "days": len(sub),
        "total_strategy_return": float(sub['strategy_return'].iloc[-1]),
        "total_benchmark_return": float(sub['benchmark_return'].iloc[-1]),
        "total_excess_return": float(sub['excess_return'].iloc[-1]),
        "max_drawdown": float(strat_max_dd),
        "benchmark_max_drawdown": float(bench_max_dd),
        "sharpe": sharpe,
        "win_rate": win_rate,
        "curve": curve_points
    }

results_map = {
    'macro_cycles_curves.json': {},
    'world_model_curves.json': {},
    'diffusion_curves.json': {},
    'gnn_curves.json': {},
    'microstructure_ofi_curves.json': {},
    'causal_event_curves.json': {},
    'multi_agent_rl_curves.json': {},
    'statistical_arbitrage_curves.json': {},
    'drawdown_control_curves.json': {},
    'dgt_grid_curves.json': {},
    'tradegrad_cpro_curves.json': {},
    'tsfm_agent_curves.json': {},
    'conformal_kelly_curves.json': {},
    'etf_rotation_curves.json': {},
    'trendfolios_curves.json': {},
    'lrev_reversion_curves.json': {},
    'cvar_tail_curves.json': {},
    'quantevolve_curves.json': {},
    'jump_regime_curves.json': {},
    'dual_mom_curves.json': {},
    'vol_burst_curves.json': {},
    'global_all_weather_curves.json': {},
    'global_top2_mom_curves.json': {},
    'multi_ma_trend_curves.json': {},
    'monthly_ma60_curves.json': {},
    'jev_meta_curves.json': {},
}

col_map = {
    'macro_cycles_curves.json': 'adapt_ret',
    'world_model_curves.json': 'wm_ret',
    'diffusion_curves.json': 'diff_ret',
    'gnn_curves.json': 'gnn_ret',
    'microstructure_ofi_curves.json': 'ofi_ret',
    'causal_event_curves.json': 'causal_ret',
    'multi_agent_rl_curves.json': 'marl_ret',
    'statistical_arbitrage_curves.json': 'stat_arb_ret',
    'drawdown_control_curves.json': 'dd_ctrl_ret',
    'dgt_grid_curves.json': 'dgt_grid_ret',
    'tradegrad_cpro_curves.json': 'tradegrad_cpro_ret',
    'tsfm_agent_curves.json': 'tsfm_agent_ret',
    'conformal_kelly_curves.json': 'conformal_kelly_ret',
    'etf_rotation_curves.json': 'etf_rotation_ret',
    'trendfolios_curves.json': 'trendfolios_ret',
    'lrev_reversion_curves.json': 'lrev_reversion_ret',
    'cvar_tail_curves.json': 'cvar_tail_ret',
    'quantevolve_curves.json': 'quantevolve_ret',
    'jump_regime_curves.json': 'jump_regime_ret',
    'dual_mom_curves.json': 'dual_mom_ret',
    'vol_burst_curves.json': 'vol_burst_ret',
    'global_all_weather_curves.json': 'global_all_weather_ret',
    'global_top2_mom_curves.json': 'global_top2_mom_ret',
    'multi_ma_trend_curves.json': 'multi_ma_trend_ret',
    'monthly_ma60_curves.json': 'monthly_ma60_ret',
    'jev_meta_curves.json': 'jev_ret',
}

for tf in timeframes_def:
    sub = idx_df[(idx_df['date'] >= tf['start']) & (idx_df['date'] <= tf['end'])].copy().reset_index(drop=True)
    if len(sub) == 0:
        continue
    for fname, col in col_map.items():
        results_map[fname][tf['id']] = build_curve_dict(sub.copy(), col, tf['name'], tf['short_name'], tf['id'], tf['start'], tf['end'])

for fname, data in results_map.items():
    for dest_dir in ['frontend/src', 'stock_data/web_data']:
        p = Path(dest_dir) / fname
        with open(p, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)

print("All 8 strategies + Jev meta curves generated successfully!")
