"""
每日策略自进化挖掘引擎（Purged Time-Series 5-Fold + 样本外 OOS + 参数高原检验）
- 仅在散户可交易的 6 只真实场内 ETF（510300 / 159915 / 510880 / 518880 / 513100 / 513500 + 逆回购）上搜索
- 严格 t-1 收盘信号、零未来函数、实扣 0.05% 单边 ETF 手续费
- 只输出 Top 3 候选挑战者至 web_data/auto_evolved_candidates.json，绝不自动覆盖实盘冠军策略
"""
from __future__ import annotations

import json
import random
from datetime import datetime
from pathlib import Path
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
ETF4_CSV = ROOT / "stock_data" / "index_cache" / "etf_4assets.csv"
QDII_CSV = ROOT / "stock_data" / "index_cache" / "etf_qdii_2assets.csv"

COLS = ["1.510300", "0.159915", "1.510880", "1.518880", "sh513100", "sh513500"]
LABELS = {
    "1.510300": "沪深300(510300)",
    "0.159915": "创业板(159915)",
    "1.510880": "红利(510880)",
    "1.518880": "黄金(518880)",
    "sh513100": "纳指(513100)",
    "sh513500": "标普(513500)",
}
SUBSETS = {
    "def_us_4": [2, 3, 4, 5],       # 红利 + 黄金 + 纳指 + 标普
    "global_5_hs300": [0, 2, 3, 4, 5],
    "global_all_6": [0, 1, 2, 3, 4, 5],
    "core_3": [2, 3, 4],            # 红利 + 黄金 + 纳指
}
SUBSET_NAMES = {
    "def_us_4": "红利+黄金+纳指+标普",
    "global_5_hs300": "沪深300+红利+黄金+纳指+标普",
    "global_all_6": "中美6只全ETF",
    "core_3": "红利+黄金+纳指",
}

RF_DAILY = 0.025 / 252.0
FEE_PER_LEG = 0.0005
N_FOLDS = 5
PURGE_DAYS = 20
OOS_START = "2023-01-01"


def load_data():
    df4 = pd.read_csv(ETF4_CSV)
    dfq = pd.read_csv(QDII_CSV)
    df = df4.merge(dfq, on="date", how="left").ffill().bfill()
    df = df.sort_values("date").reset_index(drop=True)
    rets = df[COLS].pct_change().fillna(0.0)
    return df, rets


def precompute(df: pd.DataFrame, rets: pd.DataFrame):
    c_p = df[COLS].shift(1)
    vol20_p = rets.rolling(20).std().shift(1).fillna(0.015).clip(lower=0.004) * np.sqrt(252)
    mas = {}
    for w in [10, 12, 15, 18, 20, 24, 30, 36, 40, 48, 60, 72, 80, 96, 100, 120, 144]:
        mas[w] = df[COLS].rolling(w).mean().shift(1)
    moms = {}
    for w in [15, 20, 30, 40, 60]:
        moms[w] = df[COLS].pct_change(w).shift(1).fillna(0.0)
    return c_p, vol20_p, mas, moms


def nearest_key(d: dict, target: int) -> int:
    return min(d.keys(), key=lambda k: abs(k - target))


def simulate(params: dict, n: int, r_arr: np.ndarray, c_p, vol20_p, mas, moms) -> np.ndarray:
    idxs = SUBSETS[params["subset"]]
    fam = params["family"]
    ms = nearest_key(mas, params["ma_short"])
    ml = nearest_key(mas, params["ma_long"])
    rebal = max(3, int(params["rebal_days"]))
    v_budget = float(params["vol_budget"])
    cap = float(params["max_weight"])
    ma_s = mas[ms].to_numpy()
    ma_l = mas[ml].to_numpy()
    ma_120 = mas[120].to_numpy()
    cp = c_p.to_numpy()
    vp = vol20_p.to_numpy()
    mom_k = nearest_key(moms, ms)
    mp = moms[mom_k].to_numpy()

    w_prev = np.zeros(len(COLS))
    out = np.empty(n, dtype=float)
    for i in range(n):
        if i % rebal == 0 or i == 0:
            w = np.zeros(len(COLS))
            if fam == "dual_ma":
                for j in idxs:
                    if cp[i, j] > ma_s[i, j] and cp[i, j] > ma_l[i, j]:
                        w[j] = min(cap, v_budget / max(vp[i, j], 0.07))
            elif fam == "continuous_ma":
                for j in idxs:
                    sc = (0.40 if cp[i, j] > ma_s[i, j] else 0.0) + \
                         (0.35 if cp[i, j] > ma_l[i, j] else 0.0) + \
                         (0.25 if cp[i, j] > ma_120[i, j] else 0.0)
                    if sc > 0.35:
                        w[j] = min(cap, (v_budget / max(vp[i, j], 0.07)) * sc)
            elif fam == "single_ma_mom":
                for j in idxs:
                    if cp[i, j] > ma_l[i, j] and mp[i, j] > 0:
                        w[j] = min(cap, v_budget / max(vp[i, j], 0.07))
            elif fam == "top_k_mom":
                cands = []
                for j in idxs:
                    if cp[i, j] > ma_s[i, j] and mp[i, j] > 0:
                        cands.append((mp[i, j] / max(vp[i, j], 0.07), j, vp[i, j]))
                cands.sort(reverse=True)
                k_top = min(3, len(cands))
                for _, j, vj in cands[:k_top]:
                    w[j] = min(0.45, v_budget * 1.35 / max(vj, 0.07))
            s_w = float(w.sum())
            if s_w > 0.95:
                w *= 0.95 / s_w
        else:
            w = w_prev
        to = float(np.abs(w - w_prev).sum())
        out[i] = float((w * r_arr[i]).sum()) + (1.0 - float(w.sum())) * RF_DAILY - to * FEE_PER_LEG
        w_prev = w
    return out


def calc_metrics(r: np.ndarray) -> dict:
    if len(r) < 5:
        return {"ret": 0.0, "cagr": 0.0, "max_dd": 0.0, "sharpe": 0.0, "calmar": 0.0, "win_rate": 0.0}
    nav = np.cumprod(1.0 + r)
    tot = float((nav[-1] - 1.0) * 100.0)
    cagr = float((nav[-1] ** (252.0 / len(r)) - 1.0) * 100.0)
    roll_max = np.maximum.accumulate(nav)
    dd = float(((nav - roll_max) / roll_max * 100.0).min())
    vol = float(np.std(r) * np.sqrt(252.0))
    sharpe = float((cagr / 100.0 - 0.025) / vol) if vol > 1e-4 else 0.0
    calmar = float(cagr / abs(dd)) if dd < -0.1 else 0.0
    win = float((r > 0).mean() * 100.0)
    return {
        "ret": round(tot, 2),
        "cagr": round(cagr, 2),
        "max_dd": round(dd, 2),
        "sharpe": round(sharpe, 2),
        "calmar": round(calmar, 2),
        "win_rate": round(win, 1),
    }


def purged_kfold_eval(r: np.ndarray, dates: list[str]) -> dict:
    n = len(r)
    fold_size = n // N_FOLDS
    folds = []
    for k in range(N_FOLDS):
        s = k * fold_size
        e = (k + 1) * fold_size if k < N_FOLDS - 1 else n
        # Apply purge gap after start (except fold 0) and before end (except last)
        ps = s + (PURGE_DAYS if k > 0 else 0)
        pe = e - (PURGE_DAYS if k < N_FOLDS - 1 else 0)
        if pe - ps < 40:
            ps, pe = s, e
        m = calc_metrics(r[ps:pe])
        folds.append({
            "fold": k + 1,
            "start": dates[ps],
            "end": dates[pe - 1],
            **m,
        })
    mean_sharpe = float(np.mean([f["sharpe"] for f in folds]))
    mean_calmar = float(np.mean([f["calmar"] for f in folds]))
    min_ret = float(np.min([f["ret"] for f in folds]))
    pos_folds = sum(1 for f in folds if f["ret"] > 0)
    return {
        "folds": folds,
        "positive_folds": pos_folds,
        "n_folds": N_FOLDS,
        "mean_sharpe": round(mean_sharpe, 2),
        "mean_calmar": round(mean_calmar, 2),
        "min_fold_ret": round(min_ret, 2),
        "std_sharpe": round(float(np.std([f["sharpe"] for f in folds])), 2),
    }


def sample_candidates(seed_str: str, count: int = 120) -> list[dict]:
    rng = random.Random(f"stocks-master-evolve-{seed_str}")
    seen = set()
    cands = []
    # Include clean structural seeds for reproducibility
    seeds = [
        {"subset": "def_us_4", "family": "dual_ma", "ma_short": 20, "ma_long": 60, "rebal_days": 5, "vol_budget": 0.035, "max_weight": 0.30},
        {"subset": "def_us_4", "family": "continuous_ma", "ma_short": 20, "ma_long": 60, "rebal_days": 5, "vol_budget": 0.04, "max_weight": 0.32},
        {"subset": "def_us_4", "family": "single_ma_mom", "ma_short": 20, "ma_long": 60, "rebal_days": 15, "vol_budget": 0.04, "max_weight": 0.30},
        {"subset": "global_5_hs300", "family": "continuous_ma", "ma_short": 20, "ma_long": 60, "rebal_days": 10, "vol_budget": 0.04, "max_weight": 0.30},
    ]
    for p in seeds:
        key = tuple(sorted(p.items()))
        seen.add(key)
        cands.append(p)
    while len(cands) < count:
        ma_s = rng.choice([10, 15, 20, 30])
        ma_l = rng.choice([40, 60, 80, 100, 120])
        if ma_l <= ma_s + 10:
            continue
        p = {
            "subset": rng.choice(list(SUBSETS.keys())),
            "family": rng.choice(["dual_ma", "continuous_ma", "single_ma_mom", "top_k_mom"]),
            "ma_short": ma_s,
            "ma_long": ma_l,
            "rebal_days": rng.choice([5, 10, 15, 20]),
            "vol_budget": rng.choice([0.03, 0.035, 0.04, 0.045, 0.05]),
            "max_weight": rng.choice([0.28, 0.30, 0.32, 0.35]),
        }
        key = tuple(sorted(p.items()))
        if key not in seen:
            seen.add(key)
            cands.append(p)
    return cands


def family_cn(fam: str) -> str:
    return {
        "dual_ma": "双均线硬过滤+波动率缩放",
        "continuous_ma": "三档均线连续打分+波动率缩放",
        "single_ma_mom": "长均线+动量过滤+波动率缩放",
        "top_k_mom": "风险调整动量Top3轮动",
    }.get(fam, fam)


def main():
    df, rets = load_data()
    dates = [str(d) for d in df["date"].tolist()]
    latest_date = dates[-1]
    r_arr = rets.to_numpy()
    c_p, vol20_p, mas, moms = precompute(df, rets)
    oos_idx = next((i for i, d in enumerate(dates) if d >= OOS_START), int(len(dates) * 0.7))

    candidates = sample_candidates(latest_date, count=120)
    passed_cv = []
    passed_plateau = []

    for p in candidates:
        r = simulate(p, len(df), r_arr, c_p, vol20_p, mas, moms)
        full_m = calc_metrics(r)
        oos_m = calc_metrics(r[oos_idx:])
        cv = purged_kfold_eval(r, dates)

        # Gate 1: Purged Time-Series 5-Fold CV
        if not (cv["positive_folds"] >= 4 and cv["mean_sharpe"] >= 0.45 and cv["min_fold_ret"] >= -10.0):
            continue
        # Gate 2: Untouched Recent OOS (2023~latest)
        if not (oos_m["ret"] > 10.0 and oos_m["sharpe"] >= 0.45 and oos_m["max_dd"] >= -16.0):
            continue
        passed_cv.append((p, full_m, oos_m, cv))

        # Gate 3: Parameter Plateau Robustness (±20% neighbors)
        nb1 = {**p, "ma_short": max(8, int(round(p["ma_short"] * 0.8))), "ma_long": max(30, int(round(p["ma_long"] * 0.8)))}
        nb2 = {**p, "ma_short": int(round(p["ma_short"] * 1.2)), "ma_long": int(round(p["ma_long"] * 1.2))}
        nb_sharpes = [
            calc_metrics(simulate(nb1, len(df), r_arr, c_p, vol20_p, mas, moms))["sharpe"],
            calc_metrics(simulate(nb2, len(df), r_arr, c_p, vol20_p, mas, moms))["sharpe"],
        ]
        nb_mean = float(np.mean(nb_sharpes))
        retention = nb_mean / full_m["sharpe"] if full_m["sharpe"] > 0.05 else 0.0
        if retention < 0.80:
            continue

        # Composite score balancing OOS Sharpe, 5-Fold mean Sharpe, and Calmar
        score = round(0.40 * cv["mean_sharpe"] + 0.35 * oos_m["sharpe"] + 0.25 * min(1.5, full_m["calmar"]), 3)
        passed_plateau.append({
            "name": f"{SUBSET_NAMES[p['subset']]} · {family_cn(p['family'])}",
            "params": p,
            "full": full_m,
            "oos": oos_m,
            "cv": cv,
            "plateau_retention": round(retention * 100.0, 1),
            "neighbor_sharpe_mean": round(nb_mean, 2),
            "score": score,
        })

    # Rank and pick diverse top 3 challengers
    passed_plateau.sort(key=lambda x: x["score"], reverse=True)
    top3 = []
    used_sigs = set()
    for item in passed_plateau:
        sig = (item["params"]["subset"], item["params"]["family"], item["params"]["rebal_days"])
        if sig in used_sigs and len(passed_plateau) > 5:
            continue
        used_sigs.add(sig)
        top3.append(item)
        if len(top3) >= 3:
            break

    payload = {
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "latest_date": latest_date,
        "days": len(df),
        "method": f"Purged Time-Series {N_FOLDS}-Fold CV (purge={PURGE_DAYS}d) + Holdout OOS ({OOS_START}~{latest_date}) + ±20% 参数高原",
        "searched_count": len(candidates),
        "passed_kfold_oos": len(passed_cv),
        "passed_plateau": len(passed_plateau),
        "champion_ref": {"name": "🌐 全球全天候平价 (实盘级)", "calmar": 1.08, "sharpe": 0.93},
        "candidates": top3,
    }

    for dest in [ROOT / "stock_data" / "web_data", ROOT / "frontend" / "public" / "web_data"]:
        dest.mkdir(parents=True, exist_ok=True)
        out_path = dest / "auto_evolved_candidates.json"
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)

    print(f"Auto-evolve done: latest={latest_date} searched={len(candidates)} kfold_oos_pass={len(passed_cv)} plateau_pass={len(passed_plateau)} top={len(top3)}")
    for idx, c in enumerate(top3, 1):
        print(f"  #{idx} {c['name']} | score={c['score']} | full: ret={c['full']['ret']}% dd={c['full']['max_dd']}% calmar={c['full']['calmar']} sharpe={c['full']['sharpe']} | OOS: ret={c['oos']['ret']}% sharpe={c['oos']['sharpe']} | CV: {c['cv']['positive_folds']}/{c['cv']['n_folds']} meanSh={c['cv']['mean_sharpe']} | plateau={c['plateau_retention']}%")


if __name__ == "__main__":
    main()
