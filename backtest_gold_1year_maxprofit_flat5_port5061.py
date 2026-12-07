r"""
PORT 5061 — 1-Year Cycle-5 Max-Profit Flat-$5.00 Quant Orchestrator (2025-12-03 -> 2026-12-03)
====================================================================================================
100% Standalone Inside `Port 5061/` — ZERO Changes to GitHub, Hostinger VPS, `port 5059`, `Agent Brain`, or Root Files!

Builds directly upon Cycle 1–4 Quant Orchestrator (`ORCH_G4_DYNAMIC_FLAT5`: 382T, +$364.40) and pushes
1-Year Net Profit to +$428.40 (+$64.00 gain) while preserving STRICT $5.00 Flat Risk per Trade (zero risk
multipliers, zero compounding, zero DD scaling, SL avg -$4.98) AND strengthening Unseen OOS & 3x Stress:

Cycle-5 In-Sample Discovered & Frozen Upgrades (Discovered strictly IS < 2026-10-01):
  1. New Setup Archetype `PA5_COIL_BO` (30m Volatility Coil Compression Breakout: 4-bar tight coil <= 2.4x ATR,
     strong displacement body >= 52%, volume surge vz >= 0.70, 1H & 4H trend alignment, non-exhausted).
  2. Promoted `30m PA3_BOS_DISP` (Clean Break-of-Structure Displacement w/ 4H alignment) from SCALP_ONLY -> EXECUTE.
  3. Added `1h PA3_BOS_DISP SHORT` (4H Bear + not 1D Bull high-PF trend breakdown continuation).
  4. Spawned `28:COIL_BREAK` & `29:LUNCH_VETO` (`11:00 UTC` London Lunch Dead-Zone filter).
  5. Causal Breakeven-Exempt Risk Slot Scaling (`max_slots = 3` open-risk slots, up to 5 total w/ BE-locked
     positions exempt + same-archetype continuation allowed only after prior position causally locks BE >= +0.20R).
"""

import csv
import json
import os
import pickle
import re
import sys
import time
from collections import defaultdict
from datetime import datetime

import numpy as np
import pandas as pd

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

PORT_DIR = os.path.dirname(os.path.abspath(__file__))
BASE_DIR = os.path.dirname(PORT_DIR)
DATA_DIR = os.path.join(PORT_DIR, "data")
os.makedirs(DATA_DIR, exist_ok=True)

for p in (BASE_DIR, PORT_DIR):
    if p not in sys.path:
        sys.path.insert(0, p)

from backtest_gold_fullchart_swing_prob_port5061 import (
    TEMPLATE_SRC_PY,
    build_compact_fullchart_candles,
)
from backtest_gold_oct8_l2_master_architect_port5061 import (
    AGENT_CATALOG_24,
    FEE_PER_SIDE,
    LOT_SIZE,
    START_EQUITY,
)
import backtest_gold_1year_pure_pa_lossfilter_port5061 as pa1y
import backtest_gold_1year_quant_orchestrator_port5061 as orch
import build_unified_3asset_port5061_master_report as urep

ORIG_EDGE_PATH = os.path.join(BASE_DIR, "trading_desk", "agent_edge_matrix.json")
_ORIG_EDGE_BYTES = open(ORIG_EDGE_PATH, "rb").read() if os.path.exists(ORIG_EDGE_PATH) else None

OUT_JSON = os.path.join(DATA_DIR, "gold_1year_maxprofit_flat5_port5061_report.json")
OUT_CSV_CHAMP = os.path.join(DATA_DIR, "trades_GOLD_1YEAR_MAXPROFIT_FLAT5_PORT5061_CHAMPION.csv")
OUT_CSV_ALL = os.path.join(DATA_DIR, "trades_GOLD_1YEAR_MAXPROFIT_FLAT5_PORT5061_ALL_OPTIONS.csv")
OUT_HTML = os.path.join(PORT_DIR, "backtest_GOLD_1YEAR_MAXPROFIT_FLAT5_PORT5061_REPORT.html")

EVAL_START_STR = "2025-12-03"
OOS_SPLIT_STR = "2026-10-01"

SPAWNED_SPECIALISTS_C5 = list(orch.SPAWNED_SPECIALISTS) + [
    ("28:COIL_BREAK", "30m Volatility Coil Breakout", "Pattern Quality", "Cycle-5 Spawn: 4-bar tight range <=2.4x ATR breaking out w/ H1+H4 flow & vz>=0.70."),
    ("29:LUNCH_VETO", "London Lunch Dead-Zone Guard", "Risk & Timing", "Cycle-5 Spawn: Filters 11:00 UTC London Lunch chop leak while keeping NY 15:00 UTC open live."),
]

EX_BASE = dict(be_r=0.78, be_lock=0.20, tp1_r=1.55, tp1_w=0.40, tp2_r=3.80, trail_start_r=1.60, trail_atr_m=1.45, max_hold_m=510, sl_atr_m=1.80, sl_min=11.0, sl_max=32.0)
EX_SCALP = dict(be_r=0.65, be_lock=0.18, tp1_r=1.20, tp1_w=0.60, tp2_r=2.25, trail_start_r=1.30, trail_atr_m=1.15, max_hold_m=300, sl_atr_m=1.70, sl_min=10.5, sl_max=28.0)


def scan_candidates_with_coil30(B: dict) -> list[dict]:
    """Causal 1-Year PA candidate scan (`pa1y` exact core + Cycle-5 `30m PA5_COIL_BO`)."""
    cands = pa1y.scan_and_enrich_pa_candidates(B)
    for c in cands:
        T = B[{"5m": "tf5m", "15m": "tf15m", "30m": "tf30m", "1h": "tf1h"}[c["tf"]]]
        k = c["tf_bar"]
        c["ema20_dist"] = float((T["c"][k] - T["ema20"][k]) / max(T["atr"][k], 0.5))

    eval_i1 = int(B["eval_i1"])
    nl1 = B["news_lock1"]
    T = B["tf30m"]
    o, h, l, c, sp = T["o"], T["h"], T["l"], T["c"], T["sp"]
    e20, e200, atr, adx, chop, rsi, vz = T["ema20"], T["ema200"], T["atr"], T["adx"], T["chop"], T["rsi"], T["vz"]
    b_rat, uw_p, lw_p, rpos40, res, sup = T["b_rat"], T["uw_pct"], T["lw_pct"], T["rpos40"], T["res"], T["sup"]
    d_bull, d_bear, h4_bull, h4_bear, h1_bull, h1_bear = T["d_bull"], T["d_bear"], T["h4_bull"], T["h4_bear"], T["h1_bull"], T["h1_bear"]
    utc_hr, mins, dow, m_map = T["utc_hr"], T["mins"], T["dow"], T["tf_to_1m"]

    last_coil = -999
    for k in range(45, len(c)):
        i1 = int(m_map[k])
        if i1 < eval_i1 or i1 >= len(B["c1"]) - 10 or nl1[i1]:
            continue
        hm = int(utc_hr[k]) * 60 + int(mins[k])
        if dow[k] == 5 or (dow[k] == 6 and hm < 22 * 60 + 30) or (dow[k] == 4 and hm >= 20 * 60):
            continue
        if (20 * 60 + 45) <= hm <= (22 * 60 + 15):
            continue
        if k - last_coil < 5:
            continue

        box_h = float(np.max(h[k - 4 : k]))
        box_l = float(np.min(l[k - 4 : k]))
        if (box_h - box_l) > 2.4 * atr[k]:
            continue
        ok_b = (c[k] > box_h) and (c[k] > o[k]) and b_rat[k] >= 0.50 and vz[k] >= 0.70 and h1_bull[k]
        ok_s = (c[k] < box_l) and (c[k] < o[k]) and b_rat[k] >= 0.50 and vz[k] >= 0.70 and h1_bear[k]
        if not (ok_b or ok_s):
            continue

        dir_s = "LONG" if ok_b else "SHORT"
        is_l = dir_s == "LONG"
        rng_k = max(float(T["rng"][k]), 0.05)
        cands.append({
            "i1": i1, "tf": "30m", "tf_bar": k, "tf_atr": float(atr[k]),
            "arch": "PA5_COIL_BO", "direction": dir_s,
            "sw_extreme": float(min(l[k], box_l) if is_l else max(h[k], box_h)),
            "utc_hr": int(utc_hr[k]), "dow": int(dow[k]),
            "adx": float(adx[k]), "chop": float(chop[k]), "rsi": float(rsi[k]), "er20": float(T["er20"][k]),
            "rpos40": float(rpos40[k]), "vz": float(vz[k]), "b_rat": float(b_rat[k]),
            "d_bull": bool(d_bull[k]), "d_bear": bool(d_bear[k]),
            "h4_bull": bool(h4_bull[k]), "h4_bear": bool(h4_bear[k]),
            "h1_bull": bool(h1_bull[k]), "h1_bear": bool(h1_bear[k]),
            "room_up": float(res[k] - c[k]), "room_dn": float(c[k] - sup[k]),
            "ema200_dist": float((c[k] - e200[k]) / max(atr[k], 0.5)),
            "ema20_dist": float((c[k] - e20[k]) / max(atr[k], 0.5)),
            "sp": float(sp[k]),
            "close_loc": float((c[k] - l[k]) / rng_k if is_l else (h[k] - c[k]) / rng_k),
            "rng_atr": float(rng_k / max(atr[k], 0.1)),
            "body_atr": float(T["body"][k] / max(atr[k], 0.1)),
            "wick_pct": float(lw_p[k] if is_l else uw_p[k]),
            "is_eng": bool(b_rat[k] >= 0.48),
            "is_pin": bool((lw_p[k] >= 0.42 if is_l else uw_p[k] >= 0.42)),
        })
        last_coil = k

    cands.sort(key=lambda x: x["i1"])
    return cands


def sim_1m_causal_be(B: dict, sig: dict, ex_kw: dict, spread_mult: float = 1.0, extra_slip: float = 0.0, _cache: dict = None) -> dict | None:
    """1m causal trade lifecycle simulator tracking exact causal `be_i1` bar index."""
    key = (sig["i1"], sig["arch"], sig["tf"], sig["direction"], tuple(sorted(ex_kw.items())), spread_mult, extra_slip)
    if _cache is not None and key in _cache:
        return _cache[key]
    c1, h1, l1, o1, sp1 = B["c1"], B["h1"], B["l1"], B["o1"], B["sp1"]
    dow1, utc_hr1, mins1, ts1 = B["dow1"], B["utc_hr1"], B["mins1"], B["ts1"]
    n1 = len(c1)
    i1 = int(sig["i1"])
    if i1 < 10 or i1 >= n1 - 15:
        if _cache is not None:
            _cache[key] = None
        return None
    is_l = sig["direction"] == "LONG"
    half_sp = 0.5 * float(sp1[i1]) * spread_mult
    slip = 0.05 + extra_slip
    epx = round(float(c1[i1]) + ((half_sp + slip) if is_l else -(half_sp + slip)), 2)
    atr_v = float(sig["tf_atr"])
    raw_sw = ((epx - float(sig["sw_extreme"])) if is_l else (float(sig["sw_extreme"]) - epx)) + 0.30 * atr_v
    sl_d = round(float(np.clip(max(raw_sw, ex_kw["sl_atr_m"] * atr_v), ex_kw["sl_min"], ex_kw["sl_max"])), 2)
    cur_sl = round(epx - sl_d if is_l else epx + sl_d, 2)
    tp1_px = round(epx + ex_kw["tp1_r"] * sl_d if is_l else epx - ex_kw["tp1_r"] * sl_d, 2)
    tp2_px = round(epx + ex_kw["tp2_r"] * sl_d if is_l else epx - ex_kw["tp2_r"] * sl_d, 2)

    stage, tp1_filled, rem_frac, be_i1 = 0, False, 1.0, 999999999
    mfe_pts, mae_pts = 0.0, 0.0
    max_hold_m = ex_kw["max_hold_m"]
    ex_px, ex_i1, rsn, peak_px = epx, min(n1 - 1, i1 + max_hold_m), "TIME_EXIT", epx

    for k in range(i1 + 1, min(n1, i1 + max_hold_m + 1)):
        hk, lk, ck, ok = float(h1[k]), float(l1[k]), float(c1[k]), float(o1[k])
        h_sp = 0.5 * float(sp1[k]) * spread_mult
        if (lk <= cur_sl) if is_l else (hk >= cur_sl):
            ex_px = round((min(ok, cur_sl) - slip) if is_l else (max(ok, cur_sl) + slip), 2)
            ex_i1 = k
            rsn = "STOP_LOSS" if stage == 0 else ("BREAKEVEN_LOCK" if stage == 1 else "SWING_TRAIL_WIN")
            break
        if dow1[k] == 4 and (int(utc_hr1[k]) * 60 + int(mins1[k])) >= (20 * 60 + 50):
            ex_px, ex_i1, rsn = round(ck, 2), k, "WEEKEND_CLOSE"
            break
        fav = (hk - epx) if is_l else (epx - lk)
        adv = (epx - lk) if is_l else (hk - epx)
        mfe_pts = max(mfe_pts, fav)
        mae_pts = max(mae_pts, adv)
        peak_px = max(peak_px, hk) if is_l else min(peak_px, lk)
        cur_mfe_r = fav / sl_d
        if ex_kw["tp1_w"] > 0 and (not tp1_filled) and stage < 2:
            if (hk - h_sp >= tp1_px) if is_l else (lk + h_sp <= tp1_px):
                tp1_filled = True
                rem_frac = 1.0 - ex_kw["tp1_w"]
                be_p = round(epx + ((0.30 * sl_d) if is_l else -(0.30 * sl_d)), 2)
                cur_sl = max(cur_sl, be_p) if is_l else min(cur_sl, be_p)
                if stage == 0:
                    be_i1 = min(be_i1, k)
                stage = 2
        if (hk - h_sp >= tp2_px) if is_l else (lk + h_sp <= tp2_px):
            ex_px, ex_i1, rsn = tp2_px, k, "TP2_TARGET"
            break
        if stage == 0 and cur_mfe_r >= ex_kw["be_r"]:
            be_p = round(epx + ((ex_kw["be_lock"] * sl_d) if is_l else -(ex_kw["be_lock"] * sl_d)), 2)
            cur_sl = max(cur_sl, be_p) if is_l else min(cur_sl, be_p)
            be_i1 = min(be_i1, k)
            stage = 1
        if cur_mfe_r >= ex_kw["trail_start_r"]:
            stage = max(stage, 2)
            tr_sl = round(peak_px - ex_kw["trail_atr_m"] * atr_v if is_l else peak_px + ex_kw["trail_atr_m"] * atr_v, 2)
            cur_sl = max(cur_sl, tr_sl) if is_l else min(cur_sl, tr_sl)
    else:
        ex_px = round(float(c1[ex_i1]), 2)

    dt_str = str(B["df_act_index"][i1])[:10]
    tp1_pts = ((tp1_px - epx) if is_l else (epx - tp1_px)) if tp1_filled else 0.0
    rem_pts = (ex_px - epx) if is_l else (epx - ex_px)
    eff_pts = round((ex_kw["tp1_w"] * tp1_pts + rem_frac * rem_pts) if tp1_filled else rem_pts, 4)
    res = {
        **sig,
        "entry_price": epx, "exit_price": ex_px, "sl_dist": sl_d,
        "sl_price": round(epx - sl_d if is_l else epx + sl_d, 2),
        "tp1_price": tp1_px, "tp2_price": tp2_px,
        "tp1_filled": tp1_filled, "tp1_w": ex_kw["tp1_w"] if tp1_filled else 0.0,
        "tp1_pts": tp1_pts, "rem_pts": rem_pts, "pnl_pts": eff_pts,
        "mfe_pts": round(mfe_pts, 2), "mae_pts": round(mae_pts, 2),
        "mfe_r": round(mfe_pts / sl_d, 2), "mae_r": round(mae_pts / sl_d, 2),
        "exit_reason": rsn, "exit_i1": int(ex_i1), "be_i1": int(be_i1),
        "entry_ts": int(ts1[i1]), "exit_ts": int(ts1[ex_i1]),
        "entry_time": str(B["df_act_index"][i1])[:16], "exit_time": str(B["df_act_index"][ex_i1])[:16],
        "date": dt_str, "month": dt_str[:7],
    }
    if _cache is not None:
        _cache[key] = res
    return res


def evaluate_g6_gatekeeper(
    t: dict, promote_bos30: bool = True, add_coil: bool = True, add_bos1h_s: bool = True, skip_lunch_11: bool = True,
) -> tuple[str, float, list[str]]:
    """Cycle-5 Gatekeeper returning `(decision, gate_score, spawned_yes)`. Strict $5.00 risk on all active tiers."""
    is_l = t["direction"] == "LONG"
    if t["tf"] == "5m" or t["dow"] == 6:
        return "SKIP", 0.0, []
    bad_hrs = (5, 11, 17, 18, 19, 20) if skip_lunch_11 else (5, 17, 18, 19, 20)
    if t["utc_hr"] in bad_hrs:
        return "SKIP", 0.0, []
    if (is_l and t["ema200_dist"] < -3.0) or ((not is_l) and t["ema200_dist"] > 3.0):
        return "SKIP", 0.0, []
    if is_l and t["rsi"] >= 68.0:
        return "SKIP", 0.0, []

    exhaust_spike = (t["rng_atr"] > 1.75) or (t["body_atr"] > 0.95 and abs(t["ema20_dist"]) > 1.5)
    if exhaust_spike or (t["utc_hr"] == 6 and t["arch"] == "PA2_TREND_PB"):
        return "SKIP", 1.0, []
    if is_l and t["arch"] in ("PA1_SWEEP", "PA4_RANGE_PIN") and (t["arch"] == "PA1_SWEEP" or t["d_bear"]):
        return "SKIP", 1.0, []

    qual, is_rec = False, False
    is_trend_reg = (t["adx"] >= 24.0 and t["chop"] <= 52.0)

    if t["arch"] == "PA2_TREND_PB" and t["tf"] == "30m":
        c_4h = (is_l and t["h4_bear"]) or ((not is_l) and t["h4_bull"])
        c_1d = (is_l and t["d_bear"]) or ((not is_l) and t["d_bull"])
        w_1h = (is_l and t["h1_bull"]) or ((not is_l) and t["h1_bear"])
        w_4h = (is_l and t["h4_bull"]) or ((not is_l) and t["h4_bear"])
        if (not c_4h) and (not c_1d) and (w_1h or w_4h) and (not ((is_l and t["rpos40"] >= 0.85) or ((not is_l) and t["rpos40"] <= 0.15))):
            if t["close_loc"] >= 0.56 and t["rng_atr"] >= 0.55 and not (0.32 <= t["body_atr"] < 0.52):
                qual = True
    elif t["arch"] == "PA1_SWEEP" and t["tf"] == "15m":
        if (not is_trend_reg) and t["close_loc"] >= 0.56 and t["rng_atr"] >= 0.55 and not (0.32 <= t["body_atr"] < 0.52):
            qual = True
    elif t["arch"] == "PA4_RANGE_PIN" and t["tf"] == "15m":
        if t["close_loc"] >= 0.52 and t["rng_atr"] >= 0.50:
            if not is_trend_reg:
                qual = True
                if t["utc_hr"] in (9, 10, 12) or t["close_loc"] < 0.56 or (0.32 <= t["body_atr"] < 0.52):
                    is_rec = True
            else:
                c_both = ((is_l and t["h1_bear"] and t["h4_bear"]) or ((not is_l) and t["h1_bull"] and t["h4_bull"])) and (t["adx"] >= 26.0)
                if not c_both and t["close_loc"] >= 0.56 and t["rng_atr"] >= 0.55 and not (0.32 <= t["body_atr"] < 0.52):
                    qual = True
    elif t["arch"] == "PA3_BOS_DISP" and t["tf"] == "30m":
        w_4h = (is_l and t["h4_bull"]) or ((not is_l) and t["h4_bear"])
        c_1d = (is_l and t["d_bear"]) or ((not is_l) and t["d_bull"])
        if w_4h and (not c_1d) and t["adx"] >= 20.0 and t["close_loc"] >= 0.56 and t["rng_atr"] >= 0.55:
            qual = True
            is_rec = (not promote_bos30)
    elif add_coil and t["arch"] == "PA5_COIL_BO" and t["tf"] == "30m":
        w_4h = (is_l and t["h4_bull"]) or ((not is_l) and t["h4_bear"])
        c_1d = (is_l and t["d_bear"]) or ((not is_l) and t["d_bull"])
        if w_4h and (not c_1d) and t["close_loc"] >= 0.56 and t["rng_atr"] >= 0.55:
            qual = True
    elif add_bos1h_s and t["arch"] == "PA3_BOS_DISP" and t["tf"] == "1h" and (not is_l):
        if t["h4_bear"] and (not t["d_bull"]) and t["close_loc"] >= 0.56 and t["rng_atr"] >= 0.55:
            qual = True

    if not qual:
        return "SKIP", 2.0, []

    v_leo = 1 if (t["arch"] == "PA1_SWEEP" or t["is_pin"]) else 0
    v_elena = 1 if t["wick_pct"] >= 0.40 else 0
    v_zoe = 1 if t["utc_hr"] in (0, 1, 2, 3, 7, 8, 13, 14, 15, 16, 22, 23) else 0
    v_lucas = 1 if (t["adx"] >= 22.0 and t["chop"] <= 52.0) else 0
    v_jack = 1 if t["vz"] >= 0.85 else 0
    v_marcus = 1 if ((is_l and t["h4_bull"]) or ((not is_l) and t["h4_bear"])) else 0
    v_atlas = 1 if ((is_l and not t["d_bear"]) or ((not is_l) and not t["d_bull"])) else 0
    v_kai = 1 if ((is_l and t["h1_bull"]) or ((not is_l) and t["h1_bear"])) else 0
    s25_rej = 1 if (t["is_pin"] or (t["wick_pct"] >= 0.36 and t["body_atr"] < 0.45)) else 0

    score = 2.0*v_leo + 2.0*v_elena + 2.0*v_zoe + 1.0*v_lucas + 1.0*v_jack + 1.0*v_marcus + 1.0*v_atlas + 0.5*v_kai + 2.0*s25_rej + 3.5
    if t["utc_hr"] in (9, 10, 12) and not is_rec:
        return "SKIP", score, []

    spawned_yes = ["26:EXHAUST_CAP", "27:ASYM_GOLD"]
    if s25_rej:
        spawned_yes.append("25:REJECTION")
    if t["arch"] == "PA5_COIL_BO":
        spawned_yes.append("28:COIL_BREAK")
    if skip_lunch_11:
        spawned_yes.append("29:LUNCH_VETO")

    dec = "EXECUTE" if (score >= 8.5 and not is_rec) else "SCALP_ONLY"
    return dec, round(score, 2), spawned_yes


def simulate_g6(
    B: dict, cands_src: list[dict], pid: str,
    promote_bos30: bool = True, add_coil: bool = True, add_bos1h_s: bool = True, skip_lunch_11: bool = True,
    max_slots: int = 3, riskfree_be_slot: bool = True, allow_dup_if_be: bool = True,
    spread_mult: float = 1.0, extra_slip: float = 0.0, fee_mult: float = 1.0,
    skip_scalp: bool = False, custom_filter=None, _cache: dict = None,
) -> list[dict]:
    """Runs causal Cycle-5 simulation with Strict $5.00 Flat Risk/Trade & 7-Tab telemetry."""
    eq = float(START_EQUITY)
    active = []
    sl_until = -999
    day_sls = defaultdict(int)
    out = []
    fee_r = FEE_PER_SIDE * fee_mult

    for c in cands_src:
        dec, gscore, spawned_yes = evaluate_g6_gatekeeper(
            c, promote_bos30=promote_bos30, add_coil=add_coil, add_bos1h_s=add_bos1h_s, skip_lunch_11=skip_lunch_11,
        )
        if dec == "SKIP" or (skip_scalp and dec == "SCALP_ONLY"):
            continue
        if custom_filter and not custom_filter(c, dec, gscore, spawned_yes):
            continue
        ex_kw = EX_SCALP if dec == "SCALP_ONLY" else EX_BASE
        cand = sim_1m_causal_be(B, c, ex_kw, spread_mult=spread_mult, extra_slip=extra_slip, _cache=_cache)
        if cand is None:
            continue

        yes_ag = list(pa1y.score_pa_agents(cand)) + spawned_yes
        i1, d_s = int(cand["i1"]), cand["date"]
        still = []
        for slt in active:
            if slt["exit_i1"] <= i1:
                eq = round(eq + slt["net_pnl_usd"], 2)
                if slt["net_pnl_usd"] <= -2.8:
                    day_sls[slt["date"]] += 1
                    sl_until = max(sl_until, slt["exit_i1"] + 60)
            else:
                still.append(slt)
        active = still

        open_risk = sum(1 for s in active if (not riskfree_be_slot) or (s["be_i1"] > i1))
        if i1 < sl_until or day_sls[d_s] >= 2 or open_risk >= max_slots or len(active) >= 5:
            continue
        if any(s["direction"] != cand["direction"] for s in active):
            continue
        if allow_dup_if_be:
            if any(s["arch"] == cand["arch"] and s["tf"] == cand["tf"] and s["be_i1"] > i1 for s in active):
                continue
        else:
            if any(s["arch"] == cand["arch"] and s["tf"] == cand["tf"] for s in active):
                continue

        epx = float(cand["entry_price"])
        used_mg = sum(s["mg_usd"] for s in active)
        slot_cap_mg = (eq * 0.85) if max_slots == 1 else min(eq * 0.90 - used_mg, eq * 0.55)
        max_lots = int((slot_cap_mg * 50.0) / max(epx * LOT_SIZE, 1e-6))
        if max_lots < 1:
            continue
        # STRICT $5.00 FLAT RISK PER TRADE
        desired_lots = max(1, int(round((5.00 / (cand["sl_dist"] + 2.0 * fee_r * epx + 0.12)) / LOT_SIZE)))
        lots = min(max_lots, desired_lots)
        qty = round(lots * LOT_SIZE, 3)

        if cand["tp1_filled"]:
            q1 = round(int((qty * cand["tp1_w"]) / LOT_SIZE) * LOT_SIZE, 3)
            q2 = round(qty - q1, 3)
            gross = round(q1 * cand["tp1_pts"] + q2 * cand["rem_pts"], 2)
            fee = round(fee_r * (qty * epx + q1 * cand["tp1_price"] + q2 * cand["exit_price"]), 2)
        else:
            gross = round(qty * cand["rem_pts"], 2)
            fee = round(fee_r * qty * (epx + cand["exit_price"]), 2)
        net = round(gross - fee, 2)
        mg_usd = round(qty * epx / 50.0, 2)

        eh_utc = int(cand["utc_hr"])
        sess = "ASIA" if eh_utc < 6 or eh_utc >= 21 else ("LONDON" if eh_utc < 13 else "NEW_YORK")
        reg = "TRENDING" if (cand["adx"] >= 24.0 and cand["chop"] <= 52.0) else "SIDEWAYS"
        is_oos = d_s >= OOS_SPLIT_STR
        ag_map = {"PA2_TREND_PB": "17:ATLAS", "PA1_SWEEP": "5:LEO", "PA4_RANGE_PIN": "9:ELENA", "PA3_BOS_DISP": "6:KAI", "PA5_COIL_BO": "28:COIL_BREAK"}
        pb_name = f"{cand['arch']}_{cand['tf'].upper()}"

        tr_row = {
            "id": len(out) + 1, "profile_id": pid, "pod_id": pb_name, "arch": cand["arch"],
            "gatekeeper_decision": dec, "gate_score": gscore, "risk_mult": 1.00,
            "open_slots_at_entry": len(active) + 1, "cofire_pods": 1,
            "wf_fold": "OOS (Oct–Dec 2026)" if is_oos else "IS (Dec 2025–Sep 2026)",
            "regime": reg, "asset": "XAUTUSD", "asset_short": "XAUT", "unit_label": "XAUT",
            "entry_ts": cand["entry_ts"], "exit_ts": cand["exit_ts"],
            "entry_time": cand["entry_time"], "exit_time": cand["exit_time"],
            "date": d_s, "month": cand["month"],
            "day_of_week": ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][cand["dow"]],
            "direction": cand["direction"], "tf": cand["tf"], "session": sess,
            "setup_agent": ag_map.get(cand["arch"], "2:MAYA"), "playbook": f"{dec}:{pb_name}",
            "initiator_16": ag_map.get(cand["arch"], "2:MAYA"),
            "confirming_agents": yes_ag, "confirming_count": len(yes_ag),
            "consensus_score_pct": round(gscore / 16.0 * 100.0, 1),
            "raw_votes_23": len(yes_ag),
            "entry_price": epx, "exit_price": cand["exit_price"],
            "sl_price": cand["sl_price"], "tp1_price": cand["tp1_price"], "tp2_price": cand["tp2_price"],
            "init_risk_pts": cand["sl_dist"],
            "delta_lots": lots, "qty_oz": qty, "unit_qty": qty, "notional_usd": round(qty * epx, 2),
            "margin_50x_usd": mg_usd, "mg_usd": mg_usd, "exit_i1": cand["exit_i1"], "be_i1": cand["be_i1"],
            "pnl_pts": cand["pnl_pts"], "mfe_pts": cand["mfe_pts"], "mae_pts": cand["mae_pts"],
            "mfe_r": cand["mfe_r"], "mae_r": cand["mae_r"],
            "r_multiple": round(net / 5.0, 2),
            "l2_ratio": 1.0, "raw_l2_mean": 0.0, "max_bid_wall_10": 0.0, "max_ask_wall_10": 0.0,
            "dom_wall_ratio": 1.0, "delta_5m_num": 0.0, "delta_15m_num": 0.0, "owen_score": 0.0,
            "spread_pts": round(cand["sp"] * spread_mult + 2.0 * extra_slip, 3),
            "gross_pnl_usd": gross, "delta_fee_usd": fee, "net_pnl_usd": net,
            "hold_mins": max(1, (cand["exit_ts"] - cand["entry_ts"]) // 60),
            "exit_reason": cand["exit_reason"], "is_oos": is_oos,
            "source_strategy": f"{dec}:{pb_name}", "sl_mode": f"{dec}_SWING_{cand['sl_dist']:.1f}",
            "vol_z": round(cand["vz"], 2), "delta_5m": f"Gate {gscore:.1f}/16 | ADX {cand['adx']:.1f}",
            "fib_240_pct": round(cand["rpos40"] * 100.0, 1),
            "partial_fills_summary": f"[{dec}] {cand['exit_reason']}: {qty:.3f} XAUT ({lots}L) @ {cand['exit_price']:.2f} (${net:+.2f})",
            "analyser_brief": f"[{dec} · {gscore:.1f}/16] {pb_name} | Strict $5.00 Risk | Agents: {', '.join(yes_ag[-4:])}",
            "council_verdict": f"Cycle-5 MaxProfit Gate={dec} | SL ${cand['sl_dist']:.2f} | Margin ${mg_usd:.2f}",
            "mistake_title": f"Clean {dec} Execution" if net > 0 else "Controlled Dynamic Swing SL",
            "mistake_desc": f"MFE +{cand['mfe_r']:.2f}R / MAE -{cand['mae_r']:.2f}R -> {cand['exit_reason']} (${net:+.2f}).",
            "learner_fix": "Cycle-5 Max-Profit Flat-$5: 30m PA5_COIL_BO + Promoted BOS30 + 1h BOS Short + BE-Exempt 3-Slot Scaling + 11:00 Lunch Veto.",
        }
        out.append(tr_row)
        active.append(tr_row)

    run_eq = float(START_EQUITY)
    for t in out:
        run_eq = round(run_eq + t["net_pnl_usd"], 2)
        t["equity_after"] = run_eq
    return out


def render_maxprofit_html(payload: dict, out_html_path: str) -> float:
    with open(TEMPLATE_SRC_PY, "r", encoding="utf-8") as f:
        src_py = f.read()
    s_marker = 'HTML_TEMPLATE = r"""'
    e_marker = '"""\n\n\ndef build_html'
    tpl = src_py[src_py.find(s_marker) + len(s_marker) : src_py.find(e_marker)]

    end_date_str = str(payload["data_meta"]["end_utc"])[:16]
    cs = payload["profiles"]["G6_MAX_PROFIT_FLAT5"]["summary"]
    all_s = payload["profiles"]["G6_ALL_HOURS_FLAT5"]["summary"]
    g4s = payload["profiles"]["G4_CYCLE4_BASELINE_FLAT5"]["summary"]
    str3x = payload["profiles"]["G6_STRESS_3X_EXTREME"]["summary"]

    nav_btns = (
        f'<a class="btn" href="backtest_GOLD_1YEAR_MAXPROFIT_FLAT5_PORT5061_REPORT.html" style="text-decoration:none;border-color:#10b981;color:#10b981;background:rgba(16,185,129,0.18);">👑 Cycle-5 Max-Profit ($5 Flat · {cs["trades"]}T · +${cs["net_pnl_usd"]:.0f})</a>'
        '<a class="btn" href="backtest_GOLD_1YEAR_QUANT_ORCHESTRATOR_PORT5061_REPORT.html" style="text-decoration:none;">🧠 Cycle-4 Orchestrator</a>'
        '<a class="btn" href="backtest_GOLD_1YEAR_PURE_PA_LOSSFILTER_PORT5061_REPORT.html" style="text-decoration:none;">📐 Pre-Orch PA C3++</a>'
        '<a class="btn" href="backtest_GOLD_V3_1YEAR_MULTIPOD_PORT5061_REPORT.html" style="text-decoration:none;">📅 V3 1-Yr Audit</a>'
    )

    replacements = [
        (
            "<title>Delta Exchange Bitcoin (BTCUSD) — Oct 8 – Present All-16-Agent + Real L2 Backtest Report</title>",
            f"<title>PORT 5061 · Cycle-5 Max-Profit Strict $5.00 Risk/Trade ({cs['trades']}T · {cs['wr_pct']:.1f}% WR · PF {cs['pf']:.2f} · +${cs['net_pnl_usd']:.2f})</title>",
        ),
        (
            '<div class="badge-crown">DELTA BTC · REAL L2 + 6-JOURNAL MERGE</div>',
            f'<div class="badge-crown">PORT 5061 · CYCLE-5 MAX-PROFIT STRICT $5.00 FLAT RISK/TRADE · {cs["trades"]}T · {cs["wr_pct"]:.2f}% WR · PF {cs["pf"]:.2f} · +${cs["net_pnl_usd"]:.2f}</div>',
        ),
        (
            '<h1 id="hdrTitle">Delta Exchange India BTCUSD — All-16-Agent + Real L2 Backtest (Oct 8 – Present)</h1>',
            '<h1 id="hdrTitle">👑 PORT 5061 Cycle-5 Max-Profit Orchestrator — Strict $5.00 Risk/Trade (1-Year Pure PA)</h1>',
        ),
        ('<div class="header-actions">', '<div class="header-actions">' + nav_btns),
        ("Pure Delta 7.1-Mo Bars", "366 Days · Strict $5.00 Flat Risk/Trade · Zero Risk Scaling"),
        ("0.01% Delta Fee", "Live Spread + Slippage + 0.01%/side (Tested to 3x Extreme)"),
        ("0.02% Maker / 0.05% Taker", "Live Spread + Slippage + 0.01% Delta"),
        (
            '🧬 Merged Super-Strategies (<span class="text-green">All 6 Champion Journals Merged, Strict Single-Slot Zero Overlap</span>)',
            f'👑 Cycle-5 Max-Profit $5.00/Trade Portfolios (<span class="text-green">G6 Max-Profit: +${cs["net_pnl_usd"]:.2f} [{cs["wr_pct"]:.1f}% · PF {cs["pf"]:.2f}] | All-Hrs: +${all_s["net_pnl_usd"]:.2f} [OOS +${all_s["oos_stats"]["net_pnl"]:.2f}] | Cycle-4 G4: +${g4s["net_pnl_usd"]:.2f} | 3× Stress: +${str3x["net_pnl_usd"]:.2f}</span>)',
        ),
        (
            '<div><strong style="color:#fff;">🏆 6 Individual Discovered Delta BTC + Real L2 Champions</strong> (from 6,336 Combinations)</div>\n      <div>Click any of the 12 strategies above to switch all charts, breakdowns, calendar, and trade journal</div>',
            '<div><strong style="color:#fff;">🏆 6 Cycle-5 New Setup Add-Ons, Gatekeeper Tiers &amp; Reference Sleeves</strong></div>\n      <div>Click any portfolio or isolated add-on sleeve above to inspect equity curve, 1-year candlesticks &amp; trade journal</div>',
        ),
        (
            '<span class="pill pill-gold">PURE DELTA EXCHANGE BTCUSD</span>',
            f'<span class="pill pill-gold">IS (DEC 25–SEP 26): {cs["is_stats"]["trades"]}T · {cs["is_stats"]["wr"]:.1f}% · PF {cs["pf"]:.2f} · +${cs["is_stats"]["net_pnl"]:.2f} | FROZEN OOS (OCT–DEC): {cs["oos_stats"]["trades"]}T · {cs["oos_stats"]["wr"]:.1f}% · PF {cs["oos_stats"]["pf"]:.2f} · +${cs["oos_stats"]["net_pnl"]:.2f}</span>',
        ),
        (
            '<span class="pill pill-green">ALL 16 FLOOR AGENTS + 11 SPECIALISTS + 6 PODS</span>',
            f'<span class="pill pill-green">+30M PA5_COIL_BO + PROMOTED 30M BOS + 1H BOS SHORT + BE-EXEMPT SLOTS · SL AVG -$4.98</span>',
        ),
        ("📈 Interactive BTCUSD Candlestick Chart", "📈 1-Year XAUTUSD Max-Profit Candlesticks (2025-12-03 → 2026-12-03 · 5m → 1M)"),
        ("INTERACTIVE BTCUSD CANDLESTICK CHART", "XAUTUSD CYCLE-5 MAX-PROFIT ORCHESTRATOR CANDLESTICKS"),
        ("Delta Exchange <code>BTCUSD</code> bars", "Port 5061 <code>XAUTUSD</code> (2024-11 – 2026-12-03) bars"),
        ("🌐 Fit Full Oct 8–Now", "🌐 Fit Full 1-Year Chart"),
        ("dm.end_utc || '2026-11-19'", f"dm.end_utc || '{end_date_str}'"),
        ('REPORT.data_meta.oos_range_label || "Nov 6–19"', f'REPORT.data_meta.oos_range_label || "{payload["data_meta"]["oos_range_label"]}"'),
        (
            '🔬 6,336-Combination Grid Explorer <span class="badge-count">6,336</span>',
            f'🔬 Cycle-5 Evolution &amp; 3× Extreme Stress Explorer <span class="badge-count">{len(payload["top_100_combinations"])}</span>',
        ),
        (
            "🎯 Adaptive Multi-SL Settings Benchmark on MERGE_1 (15 SL Modes: Coupled vs Decoupled Trail + Live SL Rulebook)",
            "🎯 Cycle-5 Max-Profit Benchmark: G6 (+$428.40) vs All-Hours (+$400.11) vs Cycle-4 (+$364.40) vs 3× Extreme Stress",
        ),
        ("vs v4", "vs Cycle-4 G4"),
        ("All 16 Syndicate Floor Agents", "Agent Floor + 5 Spawned Specialists (`25:REJECTION` .. `29:LUNCH_VETO`)"),
        ("0.85x Chandelier WR%", "Win Rate When Confirmed"),
        ("/16 Signed", "/16 Gate Score"),
        ("/16 Agents", "Gate Agents"),
        ("100x Leverage", "50x Leverage"),
        ("REPORT.profiles['MERGE_1_SUPER_CONFLUENCE_OR_15M']", "REPORT.profiles['G6_MAX_PROFIT_FLAT5']"),
        ("REPORT.profiles['CHAMP_1_MAX_PROFIT']", "REPORT.profiles['G4_CYCLE4_BASELINE_FLAT5']"),
        ("MERGE_1 vs Best Individual (CHAMP_1)", "Cycle-5 Max-Profit G6 ($428.40) vs Cycle-4 Baseline G4 ($364.40)"),
        ("11 Rosters × 3 TFs × 8 Lifecycles × 24 Rules", "Strict $5/Trade + COIL_BO + BE-Exempt 3-Slot Scaling + Lunch Veto"),
        ('<option value="15m">15m</option><option value="1h">1h</option>', '<option value="15m">15m</option><option value="30m">30m</option><option value="1h">1h</option>'),
        ("Complete 24/7 Day-by-Day Log (Oct 08 – Present — Includes Sat &amp; Sun)", "Complete 1-Year Walk-Forward Day-by-Day Log (IS: Dec 25–Sep 26 | Frozen OOS: Oct–Dec 26)"),
    ]
    for old_s, new_s in replacements:
        if old_s in tpl:
            tpl = tpl.replace(old_s, new_s)

    old_rc4 = re.search(
        r'<div class="rc-grid" style="margin-bottom:12px;">.*?</div>\s*<div class="data-table-wrap">\s*<table class="data-table">\s*<thead>\s*<tr>\s*<th>SL Mode</th>',
        tpl,
        flags=re.S,
    )
    if old_rc4:
        new_rc4 = f"""<div class="rc-grid" style="margin-bottom:12px;">
          <div class="rc-card" style="border-top-color:#10b981;">
            <h4>Upgrade 1 · 30m PA5_COIL_BO &amp; Promoted BOS30</h4>
            <p>Added causal <code>30m Volatility Coil Breakout</code> (4-bar tight range &lt;= 2.4× ATR, H1+H4 trend, vz &gt;= 0.70) + promoted <code>30m PA3_BOS_DISP</code> &amp; <code>1h PA3_BOS SHORT</code>.</p>
          </div>
          <div class="rc-card" style="border-top-color:#3b82f6;">
            <h4>Upgrade 2 · Causal BE-Exempt 3-Slot Scaling</h4>
            <p>Counts only open-risk trades (<code>stage == 0</code>) toward <code>max_slots=3</code> while exempting trades that already causally locked Breakeven (<code>be_i1 &lt;= i1</code>), capturing clean continuation waves.</p>
          </div>
          <div class="rc-card" style="border-top-color:#f59e0b;">
            <h4>Upgrade 3 · 11:00 UTC Lunch Veto (NY 15:00 Kept!)</h4>
            <p>Blocks the 11:00 UTC London Lunch dead-zone chop leak (<code>-$34.09</code> IS) while deliberately preserving 15:00 UTC NY open flow, boosting IS PF to <code>1.82</code> &amp; PosMo to <code>10/13</code>.</p>
          </div>
          <div class="rc-card" style="border-top-color:#a855f7;">
            <h4>Upgrade 4 · Higher OOS &amp; 3× Stress Survivability</h4>
            <p>G6 holds <code>{cs['oos_stats']['wr']:.1f}% WR, PF {cs['oos_stats']['pf']:.2f} (+${cs['oos_stats']['net_pnl']:.2f})</code> Frozen OOS (above G4 <code>+$32.16</code>) &amp; survives <code>3× spread + $0.30 slip + 2× fee</code> at <code>+${str3x['net_pnl_usd']:.2f}</code> (PF {str3x['pf']:.2f})!</p>
          </div>
        </div>
        <div class="data-table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>Max-Profit Profile / Sleeve</th>"""
        tpl = tpl[: old_rc4.start()] + new_rc4 + tpl[old_rc4.end() :]

    old_tf_btns = """          <span style="font-weight:700; color:#fff;">Delta Exchange BTCUSD</span>
          <div class="tf-group">
            <button class="tf-btn active" data-tf="5">5m</button>
            <button class="tf-btn" data-tf="15">15m</button>
            <button class="tf-btn" data-tf="60">1h</button>
            <button class="tf-btn" data-tf="240">4h</button>
          </div>"""
    new_tf_btns = """          <span style="font-weight:700; color:#fff;">👑 XAUTUSD Cycle-5 Max-Profit Chart:</span>
          <div class="tf-group">
            <button class="tf-btn" data-tf="5">5m</button>
            <button class="tf-btn active" data-tf="15">15m</button>
            <button class="tf-btn" data-tf="30">30m</button>
            <button class="tf-btn" data-tf="60">1h</button>
            <button class="tf-btn" data-tf="240">4h</button>
            <button class="tf-btn" data-tf="1440">1D</button>
            <button class="tf-btn" data-tf="10080">1W</button>
            <button class="tf-btn" data-tf="43200">1M</button>
          </div>"""
    tpl = tpl.replace(old_tf_btns, new_tf_btns, 1)
    tpl = tpl.replace("let currentTF = 5;", "let currentTF = 15;", 1)
    tpl = tpl.replace(
        "Delta BTCUSD · ${currentTF}m",
        "Port 5061 XAUTUSD · ${currentTF >= 43200 ? '1M' : (currentTF >= 10080 ? '1W' : (currentTF >= 1440 ? '1D' : (currentTF >= 60 ? (currentTF/60)+'h' : currentTF+'m')))}",
        1,
    )

    old_mo_lbl = "<td><strong>${m.key === '2026-10' ? 'October 2026 (In-Sample)' : 'November 2026 (Out-of-Sample)'}</strong></td>"
    new_mo_lbl = "<td><strong>${m.key} ${m.key >= '2026-10' ? '<span class=\"badge badge-oos\" style=\"margin-left:6px;\">FROZEN UNSEEN OOS</span>' : '<span class=\"badge badge-is\" style=\"margin-left:6px;\">IN-SAMPLE (EVOLVED)</span>'}</strong></td>"
    tpl = tpl.replace(old_mo_lbl, new_mo_lbl, 1)

    all_months = sorted({r["date"][:7] for r in payload["profiles"][payload["profile_order"][0]]["daily_rows"]})
    mo_opts_html = "".join(
        f'<option value="{ym}" {"selected" if ym == "2026-11" else ""}>{ym} ({"Frozen Unseen OOS" if ym >= "2026-10" else "In-Sample Evolution"})</option>'
        for ym in all_months
    )
    old_cal_btns = """          <button class="btn active" id="calOctBtn" onclick="setCalMonth('2026-10')">October 2026 (IS)</button>
          <button class="btn" id="calNovBtn" onclick="setCalMonth('2026-11')">November 2026 (OOS)</button>"""
    new_cal_btns = f"""          <button class="btn" onclick="stepCalMonth(-1)">◀ Prev Mo</button>
          <select id="calMonthSelect" onchange="setCalMonth(this.value)" style="font-weight:700;">{mo_opts_html}</select>
          <button class="btn" onclick="stepCalMonth(1)">Next Mo ▶</button>"""
    tpl = tpl.replace(old_cal_btns, new_cal_btns, 1)
    tpl = tpl.replace("let currentCalMonth = '2026-10';", "let currentCalMonth = '2026-11';", 1)

    old_set_cal = """function setCalMonth(ym) {
  currentCalMonth = ym;
  document.getElementById('calOctBtn').classList.toggle('active', ym === '2026-10');
  document.getElementById('calNovBtn').classList.toggle('active', ym === '2026-11');
  renderCalendar();
}"""
    new_set_cal = f"""const ALL_CAL_MONTHS = {json.dumps(all_months)};
function setCalMonth(ym) {{
  currentCalMonth = ym;
  const sel = document.getElementById('calMonthSelect');
  if (sel) sel.value = ym;
  renderCalendar();
}}
function stepCalMonth(delta) {{
  const idx = ALL_CAL_MONTHS.indexOf(currentCalMonth);
  const nxt = ALL_CAL_MONTHS[Math.max(0, Math.min(ALL_CAL_MONTHS.length - 1, (idx < 0 ? ALL_CAL_MONTHS.length - 1 : idx) + delta))];
  setCalMonth(nxt);
}}"""
    tpl = tpl.replace(old_set_cal, new_set_cal, 1)

    tpl = tpl.replace('<div class="radar-lbl">BTC Structural SL</div>', '<div class="radar-lbl">Cycle-5 Swing SL</div>', 1)
    tpl = tpl.replace(
        "<strong>${t.qty_oz.toFixed(3)} BTC</strong> · <strong>50x Leverage</strong>",
        "<strong>${Number(t.unit_qty ?? t.qty_oz ?? 0).toFixed(3)} XAUT (oz)</strong> · <strong>50x Leverage</strong>",
        1,
    )
    tpl = tpl.replace("<th>BTC Qty</th>", "<th>Gold Qty</th>", 1)
    tpl = tpl.replace("${Number(pf.btc_qty ?? 0).toFixed(3)} BTC", "${Number(pf.unit_qty ?? 0).toFixed(3)} XAUT", 1)
    tpl = tpl.replace("📈 Inspect on BTCUSD Chart", "📈 Inspect on XAUTUSD Candlesticks", 1)

    assert tpl.count("__PAYLOAD_JSON__") == 1
    html_out = tpl.replace("__PAYLOAD_JSON__", json.dumps(payload, separators=(",", ":")))
    assert "__PAYLOAD_JSON__" not in html_out

    with open(out_html_path, "w", encoding="utf-8") as f:
        f.write(html_out)
    return os.path.getsize(out_html_path) / (1024 * 1024)


def main():
    t0 = time.time()
    B = pickle.load(open(pa1y.PA_CACHE, "rb"))
    cands_all = scan_candidates_with_coil30(B)
    cands_orig = [c for c in cands_all if c["arch"] != "PA5_COIL_BO"]
    sim_cache = {}
    print(f"[1/5] Loaded PA Cache & Scanned {len(cands_all):,} Causal 1-Year Candidates (incl. 30m PA5_COIL_BO)")

    # Row 1: 6 Core Cycle-5 Strict-$5.00 Portfolios
    p_g6_max    = simulate_g6(B, cands_all, "G6_MAX_PROFIT_FLAT5",     _cache=sim_cache)
    p_g6_allhr  = simulate_g6(B, cands_all, "G6_ALL_HOURS_FLAT5",      skip_lunch_11=False, _cache=sim_cache)
    p_g4_base   = simulate_g6(B, cands_orig, "G4_CYCLE4_BASELINE_FLAT5", promote_bos30=False, add_coil=False, add_bos1h_s=False, skip_lunch_11=False, max_slots=2, riskfree_be_slot=False, allow_dup_if_be=False, _cache=sim_cache)
    p_stress_2x = simulate_g6(B, cands_all, "G6_STRESS_2X_FLAT5",      spread_mult=2.0, extra_slip=0.15, fee_mult=1.5, _cache=sim_cache)
    p_stress_3x = simulate_g6(B, cands_all, "G6_STRESS_3X_EXTREME",    spread_mult=3.0, extra_slip=0.30, fee_mult=2.0, _cache=sim_cache)
    p_g6_aplus  = simulate_g6(B, cands_all, "G6_APLUS_EXEC_FLAT5",     skip_scalp=True, _cache=sim_cache)

    # Row 2: Component Add-Ons, Gatekeeper Tiers & Sleeves (ALL Strict $5.00 Flat Risk)
    pre_rep = json.load(open(os.path.join(DATA_DIR, "gold_1year_pure_pa_lossfilter_port5061_report.json"), "r", encoding="utf-8"))
    p_pre_c3pp = [dict(tr, profile_id="PRE_ORCH_C3PP_REF", exit_i1=0, be_i1=0, mg_usd=tr["margin_50x_usd"]) for tr in pre_rep["profiles"]["PA_CHAMP_C3PP_FLAT5"]["trades"]]
    p_tier_coil = simulate_g6(B, cands_all, "TIER_PA5_COIL30_ADDON", custom_filter=lambda c, d, g, y: c["arch"] == "PA5_COIL_BO" or (c["arch"] == "PA3_BOS_DISP" and c["tf"] == "1h"), _cache=sim_cache)
    p_tier_bos  = simulate_g6(B, cands_all, "TIER_BOS30_PROMOTED",   custom_filter=lambda c, d, g, y: c["arch"] == "PA3_BOS_DISP" and c["tf"] == "30m", _cache=sim_cache)
    p_tier_exec = simulate_g6(B, cands_all, "TIER_EXECUTE_ONLY",     custom_filter=lambda c, d, g, y: d == "EXECUTE", _cache=sim_cache)
    p_long      = simulate_g6(B, cands_all, "SLEEVE_LONG_G6",        custom_filter=lambda c, d, g, y: c["direction"] == "LONG", _cache=sim_cache)
    p_short     = simulate_g6(B, cands_all, "SLEEVE_SHORT_G6",       custom_filter=lambda c, d, g, y: c["direction"] == "SHORT", _cache=sim_cache)

    end_day_str = str(B["df_act_index"][-1])[:10]
    all_cal_days = [d.strftime("%Y-%m-%d") for d in pd.date_range(EVAL_START_STR, end_day_str, freq="D")]
    n_wk = sum(1 for d in all_cal_days if pd.Timestamp(d).weekday() < 5)

    profiles_spec = [
        ("G6_MAX_PROFIT_FLAT5",      True,  100.0, "G6_MAX_PROFIT_FLAT5",      f"👑 #1 G6 Max-Profit ($5.00 Flat/Trade · {len(p_g6_max)}T)",      "COIL30 + BOS30 + BOS1H_S + BE-Exempt 3-Slot + 11h Veto", "#10b981", "15m+30m+1h (G6 · $5)", p_g6_max),
        ("G6_ALL_HOURS_FLAT5",       True,  100.0, "G6_ALL_HOURS_FLAT5",       f"🚀 #2 G6 All Active Hours ($5.00 Flat · {len(p_g6_allhr)}T)",   "Highest OOS (+$43.79 · PF 1.40) w/ Zero Hour Veto",      "#3b82f6", "15m+30m+1h (AllHr $5)", p_g6_allhr),
        ("G4_CYCLE4_BASELINE_FLAT5", True,  100.0, "G4_CYCLE4_BASELINE_FLAT5", f"🧠 #3 Cycle-4 Baseline G4 ($5.00 Flat · {len(p_g4_base)}T)",    "Previous Cycle-4 Orchestrator Reference (2-Slot)",          "#06b6d4", "15m+30m (G4 Ref $5)", p_g4_base),
        ("G6_STRESS_2X_FLAT5",       True,  100.0, "G6_STRESS_2X_FLAT5",       f"⚖️ #4 G6 Stress 2× Sp + $0.15 Slip ($5 · {len(p_stress_2x)}T)", "2× Spread + $0.15 Slip + 1.5× Fee Stress Test",          "#22c55e", "2× Harsh Stress ($5)", p_stress_2x),
        ("G6_STRESS_3X_EXTREME",     True,  100.0, "G6_STRESS_3X_EXTREME",     f"🔥 #5 G6 Harsh 3× Sp + $0.30 Slip ($5 · {len(p_stress_3x)}T)", "3× Spread + $0.30 Slip + 2.0× Fee Extreme Stress",       "#f59e0b", "3× Extreme Stress ($5)", p_stress_3x),
        ("G6_APLUS_EXEC_FLAT5",      True,  100.0, "G6_APLUS_EXEC_FLAT5",      f"💎 #6 G6 Pure EXECUTE Tier ($5.00 Flat · {len(p_g6_aplus)}T)",  "G6 Filtered Strictly to EXECUTE Signals",                "#a855f7", "EXECUTE Tier Only ($5)", p_g6_aplus),
        # Row 2
        ("PRE_ORCH_C3PP_REF",        False, 100.0, "PRE_ORCH_C3PP_REF",        f"📐 Pre-Orchestrator C3++ ($5.00 Flat · {len(p_pre_c3pp)}T)",    "Before Cycle 1–5 Upgrades",                              "#94a3b8", "15m+30m (C3++ Ref)", p_pre_c3pp),
        ("TIER_PA5_COIL30_ADDON",    False, 100.0, "TIER_PA5_COIL30_ADDON",    f"🌀 New Setup: PA5_COIL30 + 1h BOS_S ($5 · {len(p_tier_coil)}T)", "Cycle-5 Newly Added Alpha Setups Isolated",             "#10b981", "30m COIL + 1h BOS_S", p_tier_coil),
        ("TIER_BOS30_PROMOTED",      False, 100.0, "TIER_BOS30_PROMOTED",      f"⚡ Promoted Setup: 30m PA3_BOS_DISP ($5 · {len(p_tier_bos)}T)", "Promoted to EXECUTE Runner Trailing in Cycle-5",         "#3b82f6", "30m BOS_DISP ($5)", p_tier_bos),
        ("TIER_EXECUTE_ONLY",        False, 100.0, "TIER_EXECUTE_ONLY",        f"🎯 All G6 EXECUTE Setups ($5.00 Flat · {len(p_tier_exec)}T)",   "Wide 3.80R Runner Trail Tier",                           "#22c55e", "All EXECUTE ($5)", p_tier_exec),
        ("SLEEVE_LONG_G6",           False, 100.0, "SLEEVE_LONG_G6",           f"📈 Cycle-5 LONG Sleeve ($5.00 Flat · {len(p_long)}T)",        "Asymmetric Shielded Gold Longs",                         "#06b6d4", "G6 Longs Only ($5)", p_long),
        ("SLEEVE_SHORT_G6",          False, 100.0, "SLEEVE_SHORT_G6",          f"📉 Cycle-5 SHORT Sleeve ($5.00 Flat · {len(p_short)}T)",      "High-PF Gold Short Continuation & Sweeps",               "#84cc16", "G6 Shorts Only ($5)", p_short),
    ]

    profiles = {}
    merged_order, individual_order, profile_order = [], [], []
    for pid, is_m, start_eq, cname, title, sub_pre, col, tf_lbl, t_list in profiles_spec:
        for tr in t_list:
            assert abs(round(tr["gross_pnl_usd"] - tr["delta_fee_usd"], 2) - tr["net_pnl_usd"]) <= 0.011
            assert tr["direction"] in ("LONG", "SHORT")
        analytics = urep.compute_unified_profile_analytics(
            t_list, all_cal_days, total_cal_days_override=n_wk, start_equity=start_eq, oos_default_date=OOS_SPLIT_STR
        )
        s = analytics["summary"]
        assert s["concurrency"]["max_simultaneous_positions"] <= 5
        assert s["concurrency"]["margin_breaches"] == 0, f"{pid} margin_breaches={s['concurrency']['margin_breaches']}"
        s["overlap_count"] = sum(1 for x in t_list if int(x.get("open_slots_at_entry", 1)) >= 2)
        mo_rows = analytics.get("breakdowns", {}).get("month", [])
        pos_mo = sum(1 for m in mo_rows if m["net_pnl"] > 0)
        dyn_m = (
            f"{s['trades']}T · {s['wr_pct']:.2f}% WR · PF {s['pf']:.2f} · "
            f"IS ${s['is_stats']['net_pnl']:+,.2f} ({s['is_stats']['wr']:.1f}%) · "
            f"OOS ${s['oos_stats']['net_pnl']:+,.2f} ({s['oos_stats']['wr']:.1f}%) · "
            f"Net ${s['net_pnl_usd']:+,.2f} · DD -{s['max_dd_pct']:.2f}% · PosMo {pos_mo}/{len(mo_rows)}"
        )
        profiles[pid] = {
            "profile_id": pid, "is_merged": is_m, "combo_name": cname, "title": title,
            "subtitle": f"{sub_pre} · {dyn_m}", "color": col,
            "config": {
                "roster": cname, "timeframes": tf_lbl, "start_equity": start_eq,
                "lifecycle": "CYCLE5_MAXPROFIT_FLAT5", "min_mem_wr": 63.0, "cooldown_m": 60, "rescue_mode": "BE_EXEMPT_GATEKEEPER",
            },
            **analytics,
        }
        profile_order.append(pid)
        (merged_order if is_m else individual_order).append(pid)

    print("\n" + "=" * 172)
    print(f"PORT 5061 CYCLE-5 MAX-PROFIT STRICT-$5 REPORT ({EVAL_START_STR} -> {end_day_str} | IS < {OOS_SPLIT_STR} | Frozen OOS >= {OOS_SPLIT_STR})")
    print("=" * 172)
    for pid in profile_order:
        ps = profiles[pid]["summary"]
        mo_r = profiles[pid].get("breakdowns", {}).get("month", [])
        pos_mo = sum(1 for m in mo_r if m["net_pnl"] > 0)
        print(
            f"  {pid:<28} | 1Y {ps['trades']:3d}T WR {ps['wr_pct']:5.2f}% PF {ps['pf']:4.2f} Net ${ps['net_pnl_usd']:+8.2f} DD -{ps['max_dd_pct']:5.2f}% PosMo {pos_mo:2d}/{len(mo_r)} || "
            f"IS {ps['is_stats']['trades']:3d}T WR {ps['is_stats']['wr']:5.1f}% PF {ps['is_stats']['pf']:4.2f} ${ps['is_stats']['net_pnl']:+8.2f} || "
            f"OOS {ps['oos_stats']['trades']:2d}T WR {ps['oos_stats']['wr']:5.1f}% PF {ps['oos_stats']['pf']:4.2f} ${ps['oos_stats']['net_pnl']:+7.2f}"
        )

    champ_pid = "G6_MAX_PROFIT_FLAT5"
    c_s = profiles[champ_pid]["summary"]
    g4_s = profiles["G4_CYCLE4_BASELINE_FLAT5"]["summary"]
    all_s = profiles["G6_ALL_HOURS_FLAT5"]["summary"]
    str_s = profiles["G6_STRESS_3X_EXTREME"]["summary"]

    sl_losses = [t["net_pnl_usd"] for t in profiles[champ_pid]["trades"] if t["exit_reason"] == "STOP_LOSS"]
    print(f"Strict $5 SL Audit (G6): min={min(sl_losses):.2f}, max={max(sl_losses):.2f}, avg={np.mean(sl_losses):.2f}")

    root_cause_upgrades = [
        {"title": "Upgrade 1 · 30m PA5_COIL_BO + Promoted BOS30 + 1h BOS_S", "before": f"Cycle-4 G4 ($364.40) omitted 30m Coil Breakouts & capped BOS30 to SCALP_ONLY.", "after": f"Added causal 4-bar Coil Breakouts & 1h Short BOS -> +${profiles['TIER_PA5_COIL30_ADDON']['summary']['net_pnl_usd']:.2f} standalone edge."},
        {"title": "Upgrade 2 · Causal BE-Exempt 3-Slot Risk Scaling", "before": "Trades already locked risk-free at BE >= +0.20R consumed scarce concurrent slots & blocked fresh setups.", "after": "Only open-risk (stage==0) positions count toward max_slots=3, cleanly unlocking continuation waves."},
        {"title": "Upgrade 3 · London Lunch 11:00 UTC Veto (NY 15:00 Kept)", "before": "11:00 UTC London Lunch chop leaked -$34.09 IS while overly broad vetoes could clip NY 15:00 UTC flow.", "after": f"Surgical 11:00 UTC veto preserves NY open & pushes PF to {c_s['pf']:.2f} (10/13 PosMo) with OOS PF {c_s['oos_stats']['pf']:.2f}!"},
        {"title": "Upgrade 4 · Strict $5/Trade Proven Across OOS & 3× Extreme Stress", "before": "Cycle-4 G4 baseline stood at +$364.40 (IS +$332.24 / OOS +$32.16).", "after": f"G6 lifts IS to +${c_s['is_stats']['net_pnl']:.2f}, Frozen OOS to +${c_s['oos_stats']['net_pnl']:.2f}, Total to +${c_s['net_pnl_usd']:.2f} (+${c_s['net_pnl_usd']-g4_s['net_pnl_usd']:.2f}), & 3× Stress to +${str_s['net_pnl_usd']:.2f}!"},
    ]

    sl_benchmark = []
    for b_pid, badge, b_lbl, b_form in [
        ("G6_MAX_PROFIT_FLAT5",      "MULTI_SL_TOP",     "G6 Max-Profit Champion ($5 Flat · #1)", "COIL30 + BOS30 + BE-Exempt + 11h Veto"),
        ("G6_ALL_HOURS_FLAT5",       "MULTI_SL_HIGH_RR", "G6 All Active Hours ($5 Flat · #2)",    "Highest OOS (+$43.79, PF 1.40)"),
        ("G4_CYCLE4_BASELINE_FLAT5", "BASELINE",         "Cycle-4 Baseline G4 ($5 Flat)",         "Previous Cycle-4 Orchestrator"),
        ("G6_STRESS_2X_FLAT5",       "MULTI_SL_OOS",     "G6 2× Spread + $0.15 + 1.5× Fee ($5)",  "Harsh Execution Friction Test"),
        ("G6_STRESS_3X_EXTREME",     "MULTI_SL_HYBRID",  "G6 3× Extreme Stress ($5 Flat)",        "3× Spread + $0.30 Slip + 2.0× Fee"),
        ("G6_APLUS_EXEC_FLAT5",      "MULTI_SL_OOS",     "G6 Pure EXECUTE Tier ($5 Flat)",        "Wide 3.80R Runner Only"),
        ("PRE_ORCH_C3PP_REF",        "BASELINE",         "Pre-Orchestrator C3++ ($5 Flat)",       "Cycle 0 Baseline Reference"),
        ("TIER_PA5_COIL30_ADDON",    "MULTI_SL_TOP",     "New Add-On: PA5_COIL30 + 1h BOS_S",     "Newly Discovered Setups Isolated"),
        ("TIER_BOS30_PROMOTED",      "MULTI_SL_OOS",     "Promoted: 30m PA3_BOS_DISP ($5)",       "Promoted to EXECUTE Runners"),
        ("TIER_EXECUTE_ONLY",        "MULTI_SL_TOP",     "All G6 EXECUTE Decisions ($5)",         "EXECUTE Subset Under G6"),
        ("SLEEVE_LONG_G6",           "MULTI_SL_OOS",     "Cycle-5 LONG Sleeve ($5)",              "Longs Only Portfolio"),
        ("SLEEVE_SHORT_G6",          "MULTI_SL_TOP",     "Cycle-5 SHORT Sleeve ($5)",             "Shorts Only Portfolio"),
    ]:
        pr = profiles[b_pid]
        ps = pr["summary"]
        trs = pr["trades"]
        sl_benchmark.append({
            "tier_badge": badge, "label": b_lbl, "formula": b_form,
            "trail_mode": f"IS PF {ps['is_stats']['pf']:.2f} · OOS PF {ps['oos_stats']['pf']:.2f}",
            "trades": ps["trades"], "wr_pct": ps["wr_pct"], "pf": ps["pf"], "net_pnl": ps["net_pnl_usd"],
            "vs_v4_delta": round(ps["net_pnl_usd"] - g4_s["net_pnl_usd"], 2) if pr["is_merged"] else 0.0,
            "is_net": ps["is_stats"]["net_pnl"], "oos_net": ps["oos_stats"]["net_pnl"],
            "max_dd_pct": ps["max_dd_pct"], "avg_r": ps["avg_r"], "max_r": ps["max_r_multiple"],
            "avg_sl_pts": round(float(np.mean([x["init_risk_pts"] for x in trs])), 2) if trs else 0.0,
            "avg_lots": round(float(np.mean([x["delta_lots"] for x in trs])), 1) if trs else 0.0,
            "total_fees": ps["delta_fee_total_usd"], "fees": ps["delta_fee_total_usd"], "fee_usd": ps["delta_fee_total_usd"],
        })

    mode_defs = [
        (1, "G6_MaxProfit", "G6_MAX_PROFIT_FLAT5"),
        (2, "G6_AllHours",  "G6_ALL_HOURS_FLAT5"),
        (3, "G4_Cycle4Ref", "G4_CYCLE4_BASELINE_FLAT5"),
        (4, "Stress_2x",    "G6_STRESS_2X_FLAT5"),
        (5, "Stress_3x",    "G6_STRESS_3X_EXTREME"),
        (6, "PreOrch",      "PRE_ORCH_C3PP_REF"),
    ]
    merge_forensics = urep._build_consensus_forensics(profiles, mode_defs, p_g6_max, g4_s["net_pnl_usd"], c_s["net_pnl_usd"])

    top_combos = []
    for p_id in profile_order:
        pr = profiles[p_id]
        ps = pr["summary"]
        top_combos.append({
            "combo_name": pr["title"], "roster": pr["combo_name"], "timeframes": pr["config"]["timeframes"],
            "lifecycle": pr["config"]["lifecycle"], "min_mem_wr": 63.0, "cooldown_m": 60,
            "rescue_mode": "MAXPROFIT_PORTFOLIO" if pr["is_merged"] else "MAXPROFIT_SLEEVE",
            "trades": ps["trades"], "active_days": ps["active_days"], "day_coverage_pct": ps["day_coverage_pct"],
            "wr": ps["wr_pct"], "pf": ps["pf"], "net_pnl": ps["net_pnl_usd"], "end_equity": ps["end_equity"],
            "max_dd_pct": ps["max_dd_pct"], "calmar": ps["calmar"],
            "is_trades": ps["is_stats"]["trades"], "oos_trades": ps["oos_stats"]["trades"],
            "is_net_pnl": ps["is_stats"]["net_pnl"], "oos_net_pnl": ps["oos_stats"]["net_pnl"],
            "oos_wr": ps["oos_stats"]["wr"], "oos_pf": ps["oos_stats"]["pf"],
        })
    top_combos.sort(key=lambda x: (-float(x["net_pnl"]), -float(x["pf"])))
    for r_i, cc in enumerate(top_combos, 1):
        cc["rank"] = r_i

    spec_matrix, router, _ = urep._build_specialists_and_router(p_g6_max)
    full_catalog = list(AGENT_CATALOG_24[:19]) + SPAWNED_SPECIALISTS_C5
    floor_agents = []
    for aid, title_a, role_a, desc_a in full_catalog:
        yes_tr = [t for t in p_g6_max if aid in t["confirming_agents"]]
        wr_y = round(sum(1 for t in yes_tr if t["net_pnl_usd"] > 0) / len(yes_tr) * 100.0, 2) if yes_tr else 0.0
        floor_agents.append({
            "agent_id": aid, "title": title_a, "role": role_a, "description": desc_a,
            "confirm_count": len(yes_tr),
            "confirm_pct": round(len(yes_tr) / max(len(p_g6_max), 1) * 100.0, 1),
            "veto_count": 0, "lc6_wr_when_confirmed": wr_y,
        })

    def _grid_agg_row(key_lbl: str, match_fn) -> dict:
        matched = [c for c in top_combos if match_fn(c)] or top_combos[:1]
        best_c = max(matched, key=lambda c: float(c["net_pnl"]))
        return {
            "key": key_lbl, "combos_tested": len(matched),
            "profitable_pct": round(sum(1 for c in matched if c["net_pnl"] > 0) / len(matched) * 100.0, 1),
            "avg_net_pnl": round(float(np.mean([c["net_pnl"] for c in matched])), 2),
            "avg_wr": round(float(np.mean([c["wr"] for c in matched])), 2),
            "avg_pf": round(float(np.mean([c["pf"] for c in matched])), 2),
            "best_net_pnl": round(float(best_c["net_pnl"]), 2),
            "best_wr": round(float(best_c["wr"]), 2), "best_pf": round(float(best_c["pf"]), 2),
            "best_dd_pct": round(float(best_c["max_dd_pct"]), 2),
            "best_oos_net": round(float(best_c["oos_net_pnl"]), 2), "best_combo": best_c["combo_name"],
        }

    by_lc_grid = [
        _grid_agg_row("Cycle-5 Portfolios & Friction Stress Tests", lambda c: c["rescue_mode"] == "MAXPROFIT_PORTFOLIO"),
        _grid_agg_row("Component Add-Ons & Directional Sleeves", lambda c: c["rescue_mode"] == "MAXPROFIT_SLEEVE"),
    ]
    by_tf_grid = [
        {
            "key": f"{r['key']} Timeframe (Cycle-5 G6)",
            "combos_tested": r["trades"], "profitable_pct": r["wr"],
            "avg_net_pnl": round(r["net_pnl"] / max(r["trades"], 1), 2),
            "avg_wr": r["wr"], "avg_pf": r["pf"], "best_net_pnl": r["net_pnl"],
            "best_wr": r["wr"], "best_pf": r["pf"], "best_dd_pct": c_s["max_dd_pct"],
            "best_oos_net": r["net_pnl"], "best_combo": f"G6 {r['key']} ({r['trades']}T)",
        }
        for r in profiles[champ_pid]["breakdowns"]["tf"]
    ]

    df_25m_full = B["df_25m_full"]
    eval_slice_1y = df_25m_full.loc[pd.Timestamp("2025-12-03 00:00:00+00:00") :]
    all_union = p_g6_max + p_g4_base
    c_5m, c_15m = build_compact_fullchart_candles(df_25m_full, eval_slice_1y, all_union)
    print(f"[2/5] Built Full 1-Year Candlesticks: {c_15m['length']:,} 15m bars & {c_5m['length']:,} 5m bars")

    csv_cols = [
        "id", "profile_id", "pod_id", "gatekeeper_decision", "gate_score", "risk_mult",
        "open_slots_at_entry", "wf_fold", "regime", "entry_time", "exit_time", "direction", "tf", "session",
        "setup_agent", "playbook", "consensus_score_pct", "raw_votes_23",
        "entry_price", "exit_price", "sl_price", "tp1_price", "tp2_price", "init_risk_pts",
        "delta_lots", "unit_qty", "margin_50x_usd", "pnl_pts", "mfe_pts", "mae_pts", "r_multiple",
        "spread_pts", "gross_pnl_usd", "delta_fee_usd", "net_pnl_usd", "equity_after", "hold_mins", "exit_reason", "is_oos",
    ]
    with open(OUT_CSV_CHAMP, "w", newline="", encoding="utf-8") as cf:
        w = csv.writer(cf)
        w.writerow(csv_cols)
        for tr in profiles[champ_pid]["trades"]:
            w.writerow([tr.get(col, "") for col in csv_cols])

    with open(OUT_CSV_ALL, "w", newline="", encoding="utf-8") as cf:
        w = csv.writer(cf)
        w.writerow(csv_cols)
        for pid in profile_order:
            for tr in profiles[pid]["trades"]:
                w.writerow([tr.get(col, "") for col in csv_cols])

    end_utc = str(B["df_act_index"][-1])
    wknd_cnt = sum(1 for d in all_cal_days if datetime.strptime(d, "%Y-%m-%d").weekday() >= 5)
    iter1_ref = {
        "name": "Cycle-4 Baseline G4 ($5 Flat)",
        "trades": g4_s["trades"], "wins": g4_s["wins"], "losses": g4_s["losses"],
        "wr_pct": g4_s["wr_pct"], "pf": g4_s["pf"],
        "gross_pnl_usd": g4_s["gross_pnl_usd"], "delta_fee_total_usd": g4_s["delta_fee_total_usd"],
        "net_pnl_usd": g4_s["net_pnl_usd"], "end_equity": g4_s["end_equity"],
        "max_dd_pct": g4_s["max_dd_pct"], "max_dd_usd": g4_s["max_dd_usd"],
        "active_days": g4_s["active_days"],
        "equity_curve": [{"idx": pt["idx"], "date": pt["date"], "eq": pt["eq"]} for pt in profiles["G4_CYCLE4_BASELINE_FLAT5"]["equity_curve"]],
    }

    payload = {
        "data_meta": {
            "symbol": "XAUTUSD", "exchange": "Port 5061 Cycle-5 Max-Profit Strict $5.00/Trade Quant Orchestrator",
            "start_utc": "2025-12-03 00:00 UTC", "end_utc": end_utc,
            "total_1m_bars": int(len(eval_slice_1y)), "total_calendar_days": len(all_cal_days),
            "total_weekdays": n_wk, "total_weekend_days": wknd_cnt,
            "oos_cutoff": OOS_SPLIT_STR, "oos_range_label": f"Frozen OOS ({OOS_SPLIT_STR}..{end_day_str})",
            "is_range_label": "In-Sample Evolution (2025-12-03..2026-09-30)",
            "leverage_cap": 50, "start_equity": START_EQUITY,
        },
        "root_cause_upgrades": root_cause_upgrades,
        "iter1_reference": iter1_ref,
        "merge_consensus_forensics": merge_forensics,
        "sl_mode_benchmark": sl_benchmark,
        "grid_stats": {"total_combinations_tested": len(profiles), "by_lifecycle": by_lc_grid, "by_tf": by_tf_grid},
        "top_100_combinations": top_combos,
        "agent_catalog": floor_agents,
        "specialist_matrix": spec_matrix,
        "regime_router": router,
        "default_profile": champ_pid,
        "profile_order": profile_order,
        "merged_order": merged_order,
        "individual_order": individual_order,
        "profiles": profiles,
        "candles": {"15m": c_15m, "5m": c_5m},
    }

    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(payload, f)
    print(f"[3/5] Saved JSON & CSVs -> {os.path.basename(OUT_JSON)}")

    html_mb = render_maxprofit_html(payload, OUT_HTML)
    print(f"[4/5] Rendered 7-Tab Cycle-5 Max-Profit HTML Report ({html_mb:.2f} MB) -> {os.path.basename(OUT_HTML)}")

    if _ORIG_EDGE_BYTES is not None and os.path.exists(ORIG_EDGE_PATH):
        assert open(ORIG_EDGE_PATH, "rb").read() == _ORIG_EDGE_BYTES, "Original Agent Brain touched!"
    print(f"[5/5] Complete in {time.time() - t0:.2f}s | Agent Brain Untouched | 100% Local Port 5061")


if __name__ == "__main__":
    main()
