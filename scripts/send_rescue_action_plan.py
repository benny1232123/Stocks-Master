#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""每日收盘 Guéant (2023) 非对称网格检测 + 智能确认消音邮件推送脚本。"""
from __future__ import annotations

import json
import os
import sys
import urllib.request
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from smcore.notify.email import send_email

GUEANT_CFG = {
    "002284": {"name": "亚太股份", "strategy": "Almgren-Chriss 宽幅", "lock_qty": 500, "unit": 200, "sell_mult": 1.05, "buy_mult": 1.15},
    "603187": {"name": "海容冷链", "strategy": "Avellaneda 库存偏移", "lock_qty": 300, "unit": 100, "sell_mult": 0.70, "buy_mult": 1.30},
    "600269": {"name": "赣粤高速", "strategy": "Fernholz 低频平衡", "lock_qty": 1000, "unit": 400, "sell_mult": 1.50, "buy_mult": 1.50},
    "603390": {"name": "通达电气", "strategy": "PPO 极值减仓(停网格)", "lock_qty": 100, "unit": 100, "sell_mult": 1.60, "buy_mult": 1.60},
}

ACK_TOKEN = "sm_rescue_2026"
ATR_DIFF_THRESHOLD = 0.012  # ATR 变化超过 1.2%（或触发幅度变化>=1.0%）才提醒调整


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def fetch_holdings_and_latest_fills() -> tuple[dict[str, int], dict[str, dict]]:
    defaults = {"002284": 900, "603187": 500, "600269": 1800, "603390": 200}
    sb_url = os.getenv("SUPABASE_URL", "").strip()
    sb_key = os.getenv("SUPABASE_KEY", "").strip()
    if not sb_url or not sb_key:
        return defaults, {}
    try:
        req = urllib.request.Request(
            f"{sb_url}/rest/v1/trades?select=id,code,side,quantity,price,trade_date",
            headers={"apikey": sb_key, "Authorization": f"Bearer {sb_key}"},
        )
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=8) as resp:
            rows = json.loads(resp.read().decode("utf-8"))
        net: dict[str, int] = {}
        latest_fills: dict[str, dict] = {}
        for r in rows:
            c = str(r.get("code", "")).zfill(6)
            q = int(r.get("quantity", 0))
            p = float(r.get("price", 0) or 0)
            d = str(r.get("trade_date", "") or "")
            side = str(r.get("side", "BUY")).upper()
            net[c] = net.get(c, 0) + (q if side == "BUY" else -q)
            if d >= "2026-11-24" and p > 0:
                rid = int(r.get("id") or 0)
                if c not in latest_fills or (d, rid) >= (latest_fills[c]["date"], int(latest_fills[c].get("id") or 0)):
                    latest_fills[c] = {"id": rid, "date": d, "price": p, "side": side}
        return ({k: v for k, v in net.items() if v > 0} or defaults), latest_fills
    except Exception:
        return defaults, {}


def to_tencent_sym(code: str) -> str:
    c = str(code).zfill(6)
    if c.startswith(("60", "68", "90", "51", "58")):
        return f"sh{c}"
    return f"sz{c}"


def fetch_quotes_and_atr(codes: list[str]) -> dict[str, dict]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    syms = [to_tencent_sym(c) for c in codes]
    url = "http://qt.gtimg.cn/q=" + ",".join(syms)
    out: dict[str, dict] = {}
    with opener.open(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=8) as resp:
        text = resp.read().decode("gbk", errors="ignore")
    for line in text.split(";"):
        if "~" not in line:
            continue
        f = line.split("~")
        if len(f) < 33:
            continue
        out[f[2]] = {
            "name": f[1],
            "price": float(f[3] or 0),
            "pre_close": float(f[4] or 0),
            "change_pct": float(f[32] or 0),
            "atr_pct": 0.025,
        }

    for c in codes:
        sym = to_tencent_sym(c)
        try:
            kurl = f"http://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={sym},day,,,65,qfq"
            with opener.open(urllib.request.Request(kurl, headers={"User-Agent": "Mozilla/5.0"}), timeout=6) as resp:
                sym_data = json.loads(resp.read().decode("utf-8"))["data"][sym]
                raw = sym_data.get("qfqday") or sym_data.get("day") or []
            if len(raw) >= 20 and c in out:
                closes = [float(bar[2]) for bar in raw]
                ma20 = sum(closes[-20:]) / 20.0
                ma60 = sum(closes[-min(60, len(closes)):]) / min(60, len(closes))
                trs = []
                for i in range(1, len(raw)):
                    h = float(raw[i][3])
                    l = float(raw[i][4])
                    pc = float(raw[i - 1][2])
                    trs.append(max(h - l, abs(h - pc), abs(l - pc)))
                atr = sum(trs[-14:]) / min(14, len(trs))
                last_c = closes[-1]
                if last_c > 0:
                    out[c]["atr_pct"] = max(0.015, min(0.055, atr / last_c))
                    out[c]["ma20"] = round(ma20, 2)
                    out[c]["ma60"] = round(ma60, 2)
        except Exception:
            pass
    return out


def main() -> int:
    load_dotenv(ROOT / ".env")
    force = "--force" in sys.argv
    today_str = datetime.now().strftime("%Y-%m-%d")
    holdings, latest_fills = fetch_holdings_and_latest_fills()
    quotes = fetch_quotes_and_atr(list(GUEANT_CFG.keys()))

    current_atrs: dict[str, float] = {}
    current_strategies: dict[str, str] = {}
    current_bases: dict[str, float] = {}
    grid_info: dict[str, dict] = {}
    for code, cfg in GUEANT_CFG.items():
        q = quotes.get(code, {})
        price = float(q.get("price", 0.0) or 0.0)
        atr = float(q.get("atr_pct", 0.025) or 0.025)
        ma20 = float(q.get("ma20", 0.0) or 0.0)
        ma60 = float(q.get("ma60", 0.0) or 0.0)
        qty = holdings.get(code, 0)
        fill = latest_fills.get(code)
        base_ref = float(fill["price"]) if fill else price
        base_source = f"锁定成交 ({fill['date'][5:]})" if fill else "最新收盘"
        mkt_val = price * qty

        strategy = cfg["strategy"]
        sell_mult, buy_mult = cfg["sell_mult"], cfg["buy_mult"]
        no_sell, no_buy = False, (code == "603390")
        if price > 0 and ma20 > 0 and ma60 > 0:
            if price > ma20 and ma20 > ma60:
                strategy = "多头主升锁仓"
                no_sell, no_buy = True, not (fill and fill.get("side") == "SELL" and code != "603390")
            elif 0 < mkt_val < 3000:
                strategy = "PPO 极值反抽减仓"
                sell_mult, buy_mult, no_buy = 1.60, 1.60, True
            elif atr < 0.024:
                strategy = "Fernholz 低频平衡"
                sell_mult, buy_mult, no_buy = 1.50, 1.50, False
            elif atr < 0.038:
                strategy = "Avellaneda 库存偏移"
                sell_mult, buy_mult, no_buy = 0.70, 1.30, False
            else:
                strategy = "Almgren-Chriss 宽幅"
                sell_mult, buy_mult, no_buy = 1.05, 1.15, False

        if qty > 0 and qty <= cfg["lock_qty"] and code != "603390":
            no_sell = True
        current_atrs[code] = round(atr, 4)
        current_strategies[code] = strategy
        current_bases[code] = round(base_ref, 2)
        grid_info[code] = {
            "strategy": strategy,
            "base_ref": round(base_ref, 2),
            "base_source": base_source,
            "no_sell": no_sell,
            "no_buy": no_buy,
            "sell_mult": sell_mult,
            "buy_mult": buy_mult,
            "sell_pct": round(sell_mult * atr * 100, 1),
            "buy_pct": round(buy_mult * atr * 100, 1),
        }

    pending_payload = json.dumps(
        {"date": today_str, "atrs": current_atrs, "strategies": current_strategies, "bases": current_bases, "grid": grid_info},
        ensure_ascii=False,
        indent=2,
    )
    pending_file = ROOT / "pending_plan.json"
    pending_file.write_text(pending_payload, encoding="utf-8")

    ack_file = ROOT / "ack_state.json"
    changed_codes: list[str] = []
    change_reasons: dict[str, list[str]] = {}
    need_notify = force or (not ack_file.exists())
    if ack_file.exists() and not force:
        try:
            ack_data = json.loads(ack_file.read_text(encoding="utf-8"))
            ack_atrs = ack_data.get("atrs", {})
            ack_bases = ack_data.get("bases", {})
            ack_grid = ack_data.get("grid", {})
            for code in GUEANT_CFG:
                reasons = []
                old_atr = float(ack_atrs.get(code, 0.0))
                old_g = ack_grid.get(code, {})
                cur_g = grid_info[code]
                pct_diff = max(
                    abs(cur_g["sell_pct"] - float(old_g.get("sell_pct", cur_g["sell_pct"]))),
                    abs(cur_g["buy_pct"] - float(old_g.get("buy_pct", cur_g["buy_pct"]))),
                )
                if old_atr == 0.0 or abs(current_atrs[code] - old_atr) >= ATR_DIFF_THRESHOLD or pct_diff >= 1.0:
                    reasons.append("触发幅度明显变化")
                if old_g and (bool(old_g.get("no_sell")) != cur_g["no_sell"] or bool(old_g.get("no_buy")) != cur_g["no_buy"]):
                    reasons.append("买卖开关状态变化")
                if ack_bases.get(code) and latest_fills.get(code) and abs(float(ack_bases.get(code, 0)) - current_bases[code]) > 0.005:
                    reasons.append("新成交更新基准价")
                if reasons:
                    changed_codes.append(code)
                    change_reasons[code] = reasons
            if changed_codes:
                need_notify = True
        except Exception:
            need_notify = True
    else:
        changed_codes = list(GUEANT_CFG.keys())

    if not need_notify:
        print(f"[SKIP] {today_str} 策略/基准价/ATR 均无显著变化，静默跳过。")
        return 0

    tunnel_file = ROOT / "tunnel_url.txt"
    tunnel_url = tunnel_file.read_text(encoding="utf-8").strip() if tunnel_file.exists() else ""
    ack_link = f"{tunnel_url}/ack?token={ACK_TOKEN}" if tunnel_url else "https://stocks-master.pages.dev/"

    lines_md = [
        f"# 📋 今日收盘 Guéant 网格参数提醒 ({today_str})",
        "",
        "检测到你的持仓波动率（ATR）已达到调整阈值（或尚未确认最新参数），请核对手机国信金太阳 App【网格交易】参数：",
        "",
        "| 标的 | 最新收盘 | 14日ATR | 上涨卖出幅度 | 下跌买入幅度 | 单笔股数 | 持仓护栏 |",
        "| :--- | :--- | :--- | :--- | :--- | :--- | :--- |",
    ]
    rows_html = []

    for code, cfg in GUEANT_CFG.items():
        q = quotes.get(code, {})
        price = q.get("price", 0.0)
        chg = q.get("change_pct", 0.0)
        atr = current_atrs[code]
        g_info = grid_info[code]
        sell_pct = g_info["sell_pct"]
        buy_pct = g_info["buy_pct"]
        base_ref = g_info["base_ref"]
        total_qty = holdings.get(code, 0)
        unit = cfg["unit"]
        max_qty = total_qty + unit
        p_sell = round(base_ref * (1.0 + g_info["sell_mult"] * atr), 2) if base_ref > 0 else 0.0
        p_buy = round(base_ref * (1.0 - g_info["buy_mult"] * atr), 2) if base_ref > 0 else 0.0
        chg_str = f"{chg:+.2f}%"
        r_text = " / ".join(change_reasons.get(code, ["建议调整"]))
        badge = f" <span style='background:#fef3c7;color:#d97706;padding:1px 6px;border-radius:4px;font-size:11px;'>{r_text}</span>" if code in changed_codes else ""
        sell_cell = "🔒 多头锁仓不卖" if g_info["no_sell"] else f"+{sell_pct:.1f}% (&ge;{p_sell:.2f})"
        buy_cell = "⏸ 暂停低吸" if g_info["no_buy"] else f"-{buy_pct:.1f}% (&le;{p_buy:.2f})"

        lines_md.append(
            f"| {cfg['name']} ({code}) [{g_info['strategy']}] | {price:.2f} ({chg_str}) | 基准 {base_ref:.2f} ({g_info['base_source']}) | {sell_cell} | {buy_cell} | {unit} 股 | 留{cfg['lock_qty']} / 现{total_qty} |"
        )
        rows_html.append(
            f"<tr>"
            f"<td style='padding:8px;border-bottom:1px solid #eee;'><b>{cfg['name']}</b> ({code}){badge}<br><span style='font-size:11px;color:#2563eb;'>{g_info['strategy']} · 基准 ¥{base_ref:.2f} ({g_info['base_source']})</span></td>"
            f"<td style='padding:8px;border-bottom:1px solid #eee;'>{price:.2f} ({chg_str})</td>"
            f"<td style='padding:8px;border-bottom:1px solid #eee;'>{atr*100:.2f}%</td>"
            f"<td style='padding:8px;border-bottom:1px solid #eee;color:#ef4444;font-weight:bold;'>{sell_cell}</td>"
            f"<td style='padding:8px;border-bottom:1px solid #eee;color:#2563eb;font-weight:bold;'>{buy_cell}</td>"
            f"<td style='padding:8px;border-bottom:1px solid #eee;'>{unit} 股</td>"
            f"<td style='padding:8px;border-bottom:1px solid #eee;font-size:12px;color:#475569;'>留{cfg['lock_qty']} / 现{total_qty}</td>"
            f"</tr>"
        )

    lines_md += ["", f"确认链接（点此确认后将不再重复提醒）：{ack_link}"]
    md_text = "\n".join(lines_md)

    html_body = (
        f"<div style='font-family:-apple-system,sans-serif;max-width:840px;margin:0 auto;color:#1e293b;'>"
        f"<h2>📋 收盘网格参数提醒 ({today_str})</h2>"
        f"<p style='color:#64748b;font-size:13px;'>系统每日 15:05 自动检测 14 日真实波幅。仅当波动率变化超过 0.8% 或尚未确认时发信提醒：</p>"
        f"<table style='width:100%;border-collapse:collapse;font-size:13px;text-align:left;'>"
        f"<thead><tr style='background:#f8fafc;border-bottom:2px solid #cbd5e1;'>"
        f"<th style='padding:8px;'>标的</th><th style='padding:8px;'>收盘价</th><th style='padding:8px;'>14日ATR</th>"
        f"<th style='padding:8px;'>上涨卖出幅度</th><th style='padding:8px;'>下跌买入幅度</th><th style='padding:8px;'>单笔股数</th><th style='padding:8px;'>持仓护栏</th>"
        f"</tr></thead><tbody>{''.join(rows_html)}</tbody></table>"
        f"<div style='margin:24px 0;text-align:center;'>"
        f"<a href='{ack_link}' style='display:inline-block;background:#2563eb;color:#ffffff;text-decoration:none;padding:12px 28px;border-radius:8px;font-weight:bold;font-size:15px;'>"
        f"✅ 我已在手机按此参数设置好（点击确认不再提醒）</a></div>"
        f"<p style='color:#94a3b8;font-size:12px;text-align:center;'>点击上方按钮后，在波动率发生显著变化前，系统将保持静默不再发送邮件。</p></div>"
    )

    out_dir = ROOT / "stock_data"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_html = out_dir / f"rescue_action_plan_{today_str.replace('-', '')}.html"
    out_html.write_text(html_body, encoding="utf-8")

    logs: list[str] = []
    sent = send_email(
        subject=f"【Stocks-Master】收盘网格参数确认提醒 ({today_str})",
        content=md_text,
        html_content=html_body,
        log_lines=logs,
    )
    if sent:
        ack_file.write_text(pending_payload, encoding="utf-8")
        print(f"[OK] 收盘确认提醒邮件已发送！报告落盘: {out_html}")
    else:
        print(f"[INFO] 报告落盘: {out_html}；邮件未发: {'; '.join(logs)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
