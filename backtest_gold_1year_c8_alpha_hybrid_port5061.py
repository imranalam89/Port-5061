r"""
PORT 5061 — Cycle-8 Alpha Hybrid 1-Year (Multi-Pod Pure-PA + Deep-Runner Ratchets + Oct 8 Real MBP-10 L2 + Causal V3 BE Unlock)
=================================================================================================================================
100% Standalone Inside `Port 5061/` — ZERO Changes to GitHub, Hostinger VPS, `port 5059`, `Agent Brain`, or Root Files!

Strict Walk-Forward Discipline (Zero OOS Peeking):
  - All new Pure-PA sub-pods, lifecycle ratchets, conditional hold extensions, weak-bucket filters, and concurrency caps were
    screened and frozen strictly In-Sample (`2025-12-03 -> 2026-09-30`), before one-shot verification on Frozen Unseen OOS
    (`2026-10-01 -> 2026-12-03`).
  - Champion (`C8_HYBRID_1Y_PA_L2_NCP_FLAT5`) enforces strict `$5.00` nominal risk per trade (`risk_mult == 1.00`, zero
    compounding, `50x` margin capped, `0` margin breaches).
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
import backtest_gold_1year_maxprofit_flat5_port5061 as c5
import backtest_gold_1year_multipod_pa_regime_port5061 as c6
import backtest_gold_v3_1year_multipod_port5061 as v3y
import backtest_gold_1year_hybrid_pa_l2_ncp_port5061 as c7
import build_unified_3asset_port5061_master_report as urep

ORIG_EDGE_PATH = os.path.join(BASE_DIR, "trading_desk", "agent_edge_matrix.json")
_ORIG_EDGE_BYTES = open(ORIG_EDGE_PATH, "rb").read() if os.path.exists(ORIG_EDGE_PATH) else None

OUT_JSON = os.path.join(DATA_DIR, "gold_1year_c8_alpha_hybrid_port5061_report.json")
OUT_CSV_CHAMP = os.path.join(DATA_DIR, "gold_1year_c8_alpha_hybrid_champion_trades.csv")
OUT_CSV_ALL = os.path.join(DATA_DIR, "gold_1year_c8_alpha_hybrid_all12_trades.csv")
OUT_HTML = os.path.join(PORT_DIR, "backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")

EVAL_START_STR = "2025-12-03"
OOS_SPLIT_STR = "2026-10-01"
REAL_L2_START_STR = "2026-10-08"

SPAWNED_SPECIALISTS_C8 = list(c7.SPAWNED_SPECIALISTS_C7) + [
    ("34:PDH_TRAP", "PDH 30m Sweep Trap SHORT", "Liquidity Trap", "Cycle-8 Spawn: 30m false-break sweep above causal PDH & reclaim below w/ HTF bear/RSI exhaustion."),
    ("35:PDL_BREAK", "PDL 30m Breakdown Retest SHORT", "Breakdown Momentum", "Cycle-8 Spawn: Causal PDL breakdown + failed retest SHORT when H1 bearish & ADX >= 20."),
    ("36:VSA_CLIMAX_1H", "1H VSA Exhaustion Climax SHORT", "Volume Climax", "Cycle-8 Spawn: 1H buying climax spike (vol_z>=1.35, RSI>=62, >=0.9 ATR above EMA20) exhaustion SHORT."),
    ("37:WAVE_4H_BOS", "Causal 4H EMA-Aligned BOS LONG", "Macro 4H Wave", "Cycle-8 Spawn: Completed 4H bullish outside continuation bar above aligned EMA9>EMA20>EMA50."),
    ("38:DEEP_RATCHET_720M", "Deep Runner Ratchet + 720m Hold", "Exit Intelligence", "Cycle-8 Spawn: Step-locks +1.30R@2.15R & +2.00R@2.85R, tightens trail to 1.05*ATR, extends TP1 winners to 720m."),
    ("39:V3_BE_UNLOCK", "Causal V3 +0.80R BE Slot Unlock", "Portfolio Concurrency", "Cycle-8 Spawn: Scans 1m H/L for V3 +0.80R BE lock to free open-risk slots without forward peeking."),
]

EX_BASE_C8 = dict(
    c5.EX_BASE,
    deep1_r=2.15, deep1_lock=1.30, deep2_r=2.85, deep2_lock=2.00,
    deep_trail_atr_m=1.05, max_hold_ext_m=720, ext_cond="tp1_filled",
)
EX_SCALP_C8 = dict(
    c5.EX_SCALP,
    deep1_r=2.15, deep1_lock=1.30, deep2_r=2.85, deep2_lock=2.00,
)


def compute_causal_session_levels(B: dict) -> dict:
    """Computes strictly causal Previous-Day H/L (prior completed UTC day) and causal 4H bars."""
    ts1, h1, l1, o1, c1 = B["ts1"], B["h1"], B["l1"], B["o1"], B["c1"]
    day_ids = ts1 // 86400
    uniq_days = sorted(np.unique(day_ids).tolist())
    day_hl = {}
    for d in uniq_days:
        m = day_ids == d
        day_hl[int(d)] = (float(h1[m].max()), float(l1[m].min()))

    pdh_by_day, pdl_by_day = {}, {}
    for idx_d, d in enumerate(uniq_days):
        if idx_d > 0:
            pdh_by_day[d], pdl_by_day[d] = day_hl[uniq_days[idx_d - 1]]
        else:
            pdh_by_day[d], pdl_by_day[d] = np.nan, np.nan

    b4_ids = ts1 // 14400
    chg_idx = np.flatnonzero(b4_ids[1:] != b4_ids[:-1]) + 1
    starts = np.insert(chg_idx, 0, 0)
    ends = np.append(chg_idx - 1, len(ts1) - 1)
    o4 = o1[starts].astype(np.float64)
    c4 = c1[ends].astype(np.float64)
    h4 = np.array([float(h1[s : e + 1].max()) for s, e in zip(starts, ends)], dtype=np.float64)
    l4 = np.array([float(l1[s : e + 1].min()) for s, e in zip(starts, ends)], dtype=np.float64)
    tf4_to_1m = ends.astype(np.int64)

    def ema(arr, n):
        out = np.empty_like(arr, dtype=np.float64)
        alpha = 2.0 / (n + 1.0)
        out[0] = arr[0]
        for k in range(1, len(arr)):
            out[k] = alpha * arr[k] + (1.0 - alpha) * out[k - 1]
        return out

    ema9_4 = ema(c4, 9)
    ema20_4 = ema(c4, 20)
    ema50_4 = ema(c4, 50)
    ema200_4 = ema(c4, 200)
    prev_c4 = np.roll(c4, 1)
    prev_c4[0] = c4[0]
    tr4 = np.maximum(h4 - l4, np.maximum(np.abs(h4 - prev_c4), np.abs(l4 - prev_c4)))
    atr4 = pd.Series(tr4).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)
    delta4 = np.diff(c4, prepend=c4[0])
    gain4 = pd.Series(np.maximum(delta4, 0.0)).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)
    loss4 = pd.Series(np.maximum(-delta4, 0.0)).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)
    rsi4 = 100.0 - (100.0 / (1.0 + gain4 / np.maximum(loss4, 1e-9)))
    sh10_4 = pd.Series(h4).rolling(10, min_periods=1).max().shift(1).to_numpy(dtype=np.float64)
    sl10_4 = pd.Series(l4).rolling(10, min_periods=1).min().shift(1).to_numpy(dtype=np.float64)

    return {
        "pdh_by_day": pdh_by_day,
        "pdl_by_day": pdl_by_day,
        "tf4h": {
            "o": o4, "h": h4, "l": l4, "c": c4, "tf_to_1m": tf4_to_1m,
            "ema9": ema9_4, "ema20": ema20_4, "ema50": ema50_4,
            "ema200": ema200_4, "atr": atr4, "rsi": rsi4, "sh10": sh10_4, "sl10": sl10_4,
        },
    }


def _make_pa_cand(B, pod_id, arch, tf_name, tf_d, k, i1, direction, sl_atr_m, sw_extreme):
    c, o, h, l = float(tf_d["c"][k]), float(tf_d["o"][k]), float(tf_d["h"][k]), float(tf_d["l"][k])
    atr = max(float(tf_d["atr"][k]), 0.5)
    rng = max(h - l, 1e-6)
    close_loc = (c - l) / rng
    wick_pct = ((min(o, c) - l) if direction == "LONG" else (h - max(o, c))) / rng
    res_px = float(tf_d.get("res", tf_d.get("sh10", np.full(len(tf_d["c"]), c + 50)))[k])
    sup_px = float(tf_d.get("sup", tf_d.get("sl10", np.full(len(tf_d["c"]), c - 50)))[k])
    adx = float(tf_d["adx"][k]) if "adx" in tf_d else 25.0
    er20 = float(tf_d["er20"][k]) if "er20" in tf_d else 0.35
    chop = float(tf_d["chop"][k]) if "chop" in tf_d else 50.0
    reg3 = "FAST_VELOCITY" if (adx >= 25.0 or er20 >= 0.35) else ("SIDEWAYS_CHOP" if chop >= 58.0 else "NORMAL_PA")
    return {
        "pod_id": pod_id, "arch": arch, "tf": tf_name, "tf_bar": int(k), "i1": int(i1),
        "direction": direction, "utc_hr": int(B["utc_hr1"][i1]), "dow": int(B["dow1"][i1]),
        "sp": float(B["sp1"][i1]), "tf_atr": float(atr), "adx": adx, "chop": chop, "er20": er20,
        "rsi": float(tf_d["rsi"][k]), "vz": float(tf_d["vz"][k]) if "vz" in tf_d else 0.0,
        "b_rat": float(abs(c - o) / rng), "body_atr": float(abs(c - o) / atr), "rng_atr": float(rng / atr),
        "close_loc": float(close_loc), "wick_pct": float(wick_pct),
        "ema20_dist": float((c - tf_d["ema20"][k]) / atr), "ema200_dist": float((c - tf_d["ema200"][k]) / atr),
        "rpos40": float(tf_d["rpos40"][k]) if "rpos40" in tf_d else 0.5,
        "d_bull": bool(tf_d["d_bull"][k]) if "d_bull" in tf_d else True,
        "d_bear": bool(tf_d["d_bear"][k]) if "d_bear" in tf_d else True,
        "h4_bull": bool(tf_d["h4_bull"][k]) if "h4_bull" in tf_d else bool(c > tf_d["ema20"][k]),
        "h4_bear": bool(tf_d["h4_bear"][k]) if "h4_bear" in tf_d else bool(c < tf_d["ema20"][k]),
        "h1_bull": bool(tf_d["h1_bull"][k]) if "h1_bull" in tf_d else bool(c > tf_d["ema20"][k]),
        "h1_bear": bool(tf_d["h1_bear"][k]) if "h1_bear" in tf_d else bool(c < tf_d["ema20"][k]),
        "res_px": res_px, "sup_px": sup_px, "sw_extreme": float(sw_extreme),
        "room_up": max(0.0, res_px - c), "room_dn": max(0.0, c - sup_px),
        "pdh_dist": float(tf_d["pdh_dist"][k]) if "pdh_dist" in tf_d else 30.0,
        "pdl_dist": float(tf_d["pdl_dist"][k]) if "pdl_dist" in tf_d else 30.0,
        "is_pin": bool(wick_pct >= 0.45), "is_eng": False, "is_squeeze_bo": False,
        "cofire_pods": 1, "regime_3": reg3, "sl_atr_m": float(sl_atr_m),
    }


def build_c8_new_pods_full_1y(B: dict, lv: dict) -> list[dict]:
    """Generates the 4 IS-validated Cycle-8 Pure-PA sub-pods across the full 1-year window."""
    eval_i1 = int(B["eval_i1"])
    ts1, news1 = B["ts1"], B["news_lock1"]
    out = []

    tf_d = B["tf30m"]
    to_1m = tf_d["tf_to_1m"]
    c_arr, o_arr, h_arr, l_arr, atr_arr = tf_d["c"], tf_d["o"], tf_d["h"], tf_d["l"], tf_d["atr"]
    last_k1, last_k2 = -10, -10
    for k in range(10, len(c_arr)):
        i1 = int(to_1m[k])
        if i1 < eval_i1 or i1 + 60 >= len(ts1) or news1[i1]:
            continue
        day_id = int(ts1[i1] // 86400)
        pdh = lv["pdh_by_day"].get(day_id, np.nan)
        pdl = lv["pdl_by_day"].get(day_id, np.nan)
        if np.isnan(pdh) or np.isnan(pdl):
            continue
        atr = max(float(atr_arr[k]), 1.0)
        c, o, h, l = float(c_arr[k]), float(o_arr[k]), float(h_arr[k]), float(l_arr[k])
        rng = max(h - l, 1e-6)
        low_2 = min(l, float(l_arr[k - 1]))
        high_2 = max(h, float(h_arr[k - 1]))
        if k - last_k1 >= 4:
            if low_2 < pdl - 0.05 * atr and c > pdl + 0.02 * atr and (c - l) / rng >= 0.58 and bool(tf_d["h4_bull"][k]):
                last_k1 = k
            elif high_2 > pdh + 0.05 * atr and c < pdh - 0.02 * atr and (h - c) / rng >= 0.58 and (bool(tf_d["h4_bear"][k]) or float(tf_d["rsi"][k]) >= 63.0):
                out.append(_make_pa_cand(B, "P13_PDH_SWEEP_30M", "P13_PDH_SWEEP_S", "30m", tf_d, k, i1, "SHORT", 1.80, high_2))
                last_k1 = k
        if k - last_k2 >= 6:
            if float(c_arr[k - 1]) > pdh and l <= pdh + 0.25 * atr and c > pdh + 0.05 * atr and c > o and (c - l) / rng >= 0.55 and bool(tf_d["h1_bull"][k]):
                last_k2 = k
            elif float(c_arr[k - 1]) < pdl and h >= pdl - 0.25 * atr and c < pdl - 0.05 * atr and c < o and (h - c) / rng >= 0.55 and bool(tf_d["h1_bear"][k]):
                cand = _make_pa_cand(B, "P13_PDL_RETEST_30M", "P13_PDL_RETEST_S", "30m", tf_d, k, i1, "SHORT", 1.80, h)
                if cand["adx"] >= 20.0:
                    out.append(cand)
                last_k2 = k

    tf_d = B["tf1h"]
    to_1m = tf_d["tf_to_1m"]
    c_arr, o_arr, h_arr, l_arr, atr_arr = tf_d["c"], tf_d["o"], tf_d["h"], tf_d["l"], tf_d["atr"]
    last_k = -10
    for k in range(10, len(c_arr)):
        i1 = int(to_1m[k])
        if i1 < eval_i1 or i1 + 60 >= len(ts1) or news1[i1]:
            continue
        atr = max(float(atr_arr[k]), 1.0)
        c, o, h, l = float(c_arr[k]), float(o_arr[k]), float(h_arr[k]), float(l_arr[k])
        rng = max(h - l, 1e-6)
        vz = float(tf_d["vz"][k]); rsi = float(tf_d["rsi"][k])
        e20d = (c - float(tf_d["ema20"][k])) / atr
        uw = (h - max(o, c)) / rng
        if k - last_k >= 4 and vz >= 1.35 and rsi >= 62.0 and e20d >= 0.90 and (h - c) / rng >= 0.55 and (uw >= 0.30 or c < o):
            out.append(_make_pa_cand(B, "P15_VSA_CLIMAX_S_1H", "P15_HTF_VSA_CLIMAX_S", "1h", tf_d, k, i1, "SHORT", 1.85, h))
            last_k = k

    t4 = lv["tf4h"]
    for k in range(25, len(t4["c"])):
        i1 = int(t4["tf_to_1m"][k])
        if i1 < eval_i1 or i1 + 60 >= len(ts1) or news1[i1]:
            continue
        atr = max(float(t4["atr"][k]), 5.0)
        c, o, h, l = float(t4["c"][k]), float(t4["o"][k]), float(t4["h"][k]), float(t4["l"][k])
        rng = max(h - l, 1e-6)
        e9, e20, e50 = float(t4["ema9"][k]), float(t4["ema20"][k]), float(t4["ema50"][k])
        rsi = float(t4["rsi"][k])
        if e9 > e20 > e50 and float(t4["c"][k - 1]) < float(t4["o"][k - 1]) and c > float(t4["h"][k - 1]) and c > o and (c - l) / rng >= 0.60 and rsi <= 72.0:
            cand = _make_pa_cand(B, "P16_4H_BOS_CONT", "P16_4H_CONT_L", "4h", t4, k, i1, "LONG", 0.85, l)
            cand["tf_atr"] = min(atr, 26.0)
            out.append(cand)

    return out


def compute_v3_causal_be_ts(B: dict, vc: dict) -> int:
    """Finds first 1m bar strictly after entry_ts where favorable move reaches +0.80R."""
    ets = int(vc["entry_ts"])
    xts = int(vc["exit_ts"])
    rk = float(vc["init_risk_pts"])
    if rk <= 0.1:
        return xts + 1
    ts1 = B["ts1"]
    i_start = int(np.searchsorted(ts1, ets, side="right"))
    i_end = int(np.searchsorted(ts1, xts, side="right"))
    if i_start >= i_end:
        return xts + 1
    epx = float(vc["entry_price"])
    thr = 0.80 * rk
    fav = (B["h1"][i_start:i_end] - epx) if vc["direction"] == "LONG" else (epx - B["l1"][i_start:i_end])
    hits = np.flatnonzero(fav >= thr)
    return int(ts1[i_start + int(hits[0])]) if len(hits) > 0 else (xts + 1)


def sim_1m_c8_causal(B: dict, sig: dict, ex_kw: dict, spread_mult: float = 1.0, extra_slip: float = 0.0, _cache: dict = None) -> dict | None:
    """Cycle-8 1m causal trade lifecycle simulator with deep-runner ratchets & TP1 conditional hold extension."""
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
    base_hold = int(ex_kw["max_hold_m"])
    ext_hold = int(ex_kw.get("max_hold_ext_m", base_hold))
    ex_px, ex_i1, rsn, peak_px = epx, min(n1 - 1, i1 + base_hold), "TIME_EXIT", epx

    k = i1 + 1
    end_k = min(n1, i1 + max(base_hold, ext_hold) + 1)
    while k < end_k:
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
        mfe_r_total = mfe_pts / sl_d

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

        d1_r = ex_kw.get("deep1_r", 0.0)
        if d1_r > 0 and cur_mfe_r >= d1_r:
            d1_p = round(epx + ((ex_kw["deep1_lock"] * sl_d) if is_l else -(ex_kw["deep1_lock"] * sl_d)), 2)
            cur_sl = max(cur_sl, d1_p) if is_l else min(cur_sl, d1_p)
            stage = max(stage, 2)

        d2_r = ex_kw.get("deep2_r", 0.0)
        if d2_r > 0 and cur_mfe_r >= d2_r:
            d2_p = round(epx + ((ex_kw["deep2_lock"] * sl_d) if is_l else -(ex_kw["deep2_lock"] * sl_d)), 2)
            cur_sl = max(cur_sl, d2_p) if is_l else min(cur_sl, d2_p)
            stage = max(stage, 2)

        if cur_mfe_r >= ex_kw["trail_start_r"]:
            stage = max(stage, 2)
            t_mult = ex_kw["trail_atr_m"]
            if ex_kw.get("deep_trail_atr_m", 0.0) > 0 and d1_r > 0 and mfe_r_total >= d1_r:
                t_mult = min(t_mult, ex_kw["deep_trail_atr_m"])
            tr_sl = round(peak_px - t_mult * atr_v if is_l else peak_px + t_mult * atr_v, 2)
            cur_sl = max(cur_sl, tr_sl) if is_l else min(cur_sl, tr_sl)

        if (k - i1) == base_hold:
            if not (ext_hold > base_hold and ex_kw.get("ext_cond") == "tp1_filled" and tp1_filled):
                ex_px, ex_i1, rsn = round(ck, 2), k, "TIME_EXIT"
                break
        if (k - i1) == ext_hold:
            ex_px, ex_i1, rsn = round(ck, 2), k, "TIME_EXIT"
            break
        k += 1
    else:
        ex_i1 = min(n1 - 1, k - 1)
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


def _idx_to_sec(idx) -> np.ndarray:
    return ((idx - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta("1s")).to_numpy(dtype=np.int64)


def filter_gold_c8_v2(c: dict) -> bool:
    """Strictly 3-fold IS-validated (< 2026-10-01) Gold V2+V3 causal loss-skipping gate."""
    if int(c["utc_hr"]) in (9, 12, 20):
        return False  # dead London-midday lunch & pre-close rollover hours across all pods
    if c["pod_id"] == "P15_VSA_CLIMAX_S_1H" and int(c["utc_hr"]) < 6:
        return False  # skip thin Asia overnight 1H climax spikes
    if c["pod_id"] == "PA4_RANGE_PIN_15M" and float(c["adx"]) >= 45.0:
        return False  # block Range Pin fades against extreme ADX>=45 runaway trends
    if c["pod_id"] == "P13_PDL_RETEST_30M" and bool(c["d_bull"]):
        return False  # V3: never short yesterday's PDL breakdown against bullish D1 trend
    if c["pod_id"] == "PA4_RANGE_PIN_15M" and ((c["direction"] == "LONG" and bool(c["h1_bull"])) or (c["direction"] == "SHORT" and bool(c["h1_bear"]))):
        return False  # V3: Range Pin mean reversion requires counter-H1 stretch
    return True


def simulate_c8_hybrid(
    B: dict, cands_pa: list[dict], pool_v3_l2: list[dict], pid: str,
    use_ncp_router: bool = True, l2_veto_mode: str = "RATIO_OR_WALL",
    include_pa: bool = True, include_v3_l2: bool = True,
    c8_v2_filters: bool = True, pa_vol_scaled: bool = False,
    v3_vol_scaled: bool = False, use_causal_v3_be: bool = True, pod_sl_cd_s: int = 7200,
    spread_mult: float = 1.0, extra_slip: float = 0.0, fee_mult: float = 1.0,
    max_open_risk: int = 1, max_active: int = 1,
    custom_event_filter=None, _cache: dict = None,
) -> list[dict]:
    events = []
    if include_pa:
        for c in cands_pa:
            if c["pod_id"] == "PA5_COIL_BO_30M" and c["adx"] < 24.0:
                continue
            a = c["arch"]
            sp_y_extra = ["38:DEEP_RATCHET_720M"]
            if a in ("P13_PDH_SWEEP_S", "P16_4H_CONT_L"):
                dec = "SCALP_ONLY"
                gs = 10.0
                sp_y = ["26:EXHAUST_CAP", "27:ASYM_GOLD", "30:VELOCITY_SYNC", "34:PDH_TRAP" if a == "P13_PDH_SWEEP_S" else "37:WAVE_4H_BOS"] + sp_y_extra
                ex_b = EX_SCALP_C8
            elif a in ("P13_PDL_RETEST_S", "P15_HTF_VSA_CLIMAX_S"):
                dec = "EXECUTE"
                gs = 11.0
                sp_y = ["26:EXHAUST_CAP", "27:ASYM_GOLD", "30:VELOCITY_SYNC", "35:PDL_BREAK" if a == "P13_PDL_RETEST_S" else "36:VSA_CLIMAX_1H"] + sp_y_extra
                ex_b = EX_BASE_C8
            elif a in ("P8_15M_OTE", "P9_15M_CLIMAX"):
                if c["utc_hr"] == 12:
                    continue
                if a == "P9_15M_CLIMAX" and c["h1_bull"] and c["adx"] >= 22.0:
                    continue
                dec = "SCALP_ONLY" if a == "P8_15M_OTE" else "EXECUTE"
                gs = 10.5 if a == "P9_15M_CLIMAX" else 8.0
                sp_y = ["26:EXHAUST_CAP", "27:ASYM_GOLD", "29:LUNCH_VETO", "30:VELOCITY_SYNC", "31:CLIMAX_ZSCORE"] + sp_y_extra
                ex_b = EX_SCALP_C8 if dec == "SCALP_ONLY" else EX_BASE_C8
            else:
                if c["utc_hr"] == 12:
                    continue
                dec, gs, sp_y_g6 = c5.evaluate_g6_gatekeeper(c)
                if dec == "SKIP":
                    continue
                if a == "PA3_BOS_DISP" and c["direction"] == "LONG" and c["regime_3"] == "FAST_VELOCITY":
                    continue
                sp_y = list(sp_y_g6) + ["30:VELOCITY_SYNC"] + sp_y_extra
                if use_ncp_router and c.get("p_align", 0.5) >= 0.515:
                    dec = "EXECUTE"
                    sp_y = sp_y + ["32:NEXT_CANDLE_ML"]
                ex_b = EX_SCALP_C8 if dec == "SCALP_ONLY" else EX_BASE_C8

            if c8_v2_filters and (not filter_gold_c8_v2(c)):
                continue
            if c7.is_l2_hostile(c, l2_veto_mode):
                continue
            if c.get("has_real_l2", False):
                sp_y = sp_y + ["33:MBP10_DOM_SHIELD"]

            cand = sim_1m_c8_causal(B, c, ex_b, spread_mult=spread_mult, extra_slip=extra_slip, _cache=_cache)
            if cand is None:
                continue
            if c8_v2_filters and cand["pod_id"] == "PA2_TREND_PB_30M" and float(cand["sl_dist"]) >= 30.0:
                continue  # V3: skip wide >=$30 SL 30m trend pullbacks (PF 0.66 across all 3 IS folds)
            cand = {
                **cand,
                "p_align": c["p_align"], "has_real_l2": c["has_real_l2"], "l2_ratio": c["l2_ratio"],
                "max_bid_wall_10": c["max_bid_wall_10"], "max_ask_wall_10": c["max_ask_wall_10"],
                "db_5m_delta": c["db_5m_delta"], "db_15m_delta": c["db_15m_delta"],
                "cofire_pods": c.get("cofire_pods", 1),
            }
            if custom_event_filter and not custom_event_filter("PA", cand, dec):
                continue
            events.append({"src": "PA", "entry_ts": int(cand["entry_ts"]), "exit_ts": int(cand["exit_ts"]), "cand": cand, "dec": dec, "gs": gs, "sp_y": sp_y})

    if include_v3_l2:
        for vc in pool_v3_l2:
            if vc["vote_count_24"] < 16:
                continue
            if custom_event_filter and not custom_event_filter("V3_L2", vc, "EXECUTE"):
                continue
            events.append({"src": "V3_L2", "entry_ts": int(vc["entry_ts"]), "exit_ts": int(vc["exit_ts"]), "cand": vc})

    # Live VPS Priority: 1. Cycle-8 PA (`0`), 2. Co-Exec V3_L2 (`1`)
    events.sort(key=lambda e: (e["entry_ts"], 0 if e["src"] == "PA" else 1, e["cand"]["pod_id"]))

    eq = float(START_EQUITY)
    active = []
    sl_until_pa, sl_until_v3 = -999, -999
    pod_sl_until = defaultdict(lambda: -999)
    last_v3_pod_ts = defaultdict(lambda: -999)
    last_v3_any_ts = -999
    day_sls_pa, day_sls_v3, day_v3_tr = defaultdict(int), defaultdict(int), defaultdict(int)
    day_tot_tr, day_tot_net = defaultdict(int), defaultdict(float)
    out = []
    # Official Delta Exchange India Gold Fee + 18% GST (`0.01% * 1.18 = 0.0118%/side`)
    fee_r = FEE_PER_SIDE * 1.18 * fee_mult

    ag_map = {
        "PA2_TREND_PB": "17:ATLAS", "PA1_SWEEP": "5:LEO", "PA4_RANGE_PIN": "9:ELENA",
        "PA3_BOS_DISP": "6:KAI", "PA5_COIL_BO": "28:COIL_BREAK",
        "P9_15M_CLIMAX": "31:CLIMAX_ZSCORE", "P8_15M_OTE": "2:ARTHUR",
        "P13_PDH_SWEEP_S": "34:PDH_TRAP", "P13_PDL_RETEST_S": "35:PDL_BREAK",
        "P15_HTF_VSA_CLIMAX_S": "36:VSA_CLIMAX_1H", "P16_4H_CONT_L": "37:WAVE_4H_BOS",
    }

    for ev in events:
        src = ev["src"]; cand = ev["cand"]; ets = ev["entry_ts"]; xts = ev["exit_ts"]
        d_s = cand["date"]; pod_id = cand["pod_id"]; dirc = cand["direction"]

        still = []
        for slt in active:
            # Strict `<` matches live VPS `m.last_close_bar_ts == b_ts` (no same-bar close->reopen & 0 chart overlap)
            if slt["exit_ts"] < ets:
                eq = round(eq + slt["net_pnl_usd"], 2)
                day_tot_net[slt["date"]] += float(slt["net_pnl_usd"])
                if slt["net_pnl_usd"] <= -2.8:
                    if slt["src"] == "V3_L2":
                        day_sls_v3[slt["date"]] += 1
                        sl_until_v3 = max(sl_until_v3, slt["exit_ts"] + 25 * 60)
                    else:
                        day_sls_pa[slt["date"]] += 1
                        sl_until_pa = max(sl_until_pa, slt["exit_ts"] + 60 * 60)
                        pod_sl_until[slt["pod_id"]] = max(pod_sl_until[slt["pod_id"]], slt["exit_ts"] + pod_sl_cd_s)
            else:
                still.append(slt)
        active = still

        # Live VPS `_gold_daily_cap_ok`: max 10 trades/day & -$28.00 daily realized loss guard
        if day_tot_tr[d_s] >= 10 or day_tot_net[d_s] <= -28.0:
            continue

        if src == "V3_L2":
            if ets < sl_until_v3 or day_sls_v3[d_s] >= 2:
                continue
            if day_v3_tr[d_s] >= 7 or (ets - last_v3_pod_ts[pod_id]) < 15 * 60:
                continue
            if (ets - last_v3_any_ts) < 5 * 60 and int(cand["cofire_pods"]) < 2:
                continue
        else:
            if ets < sl_until_pa or ets < pod_sl_until[pod_id] or day_sls_pa[d_s] >= 2:
                continue

        if len(active) >= max_active or sum(1 for s in active if s["be_ts"] > ets) >= max_open_risk:
            continue
        if any(s["direction"] != dirc for s in active):
            continue
        if any(s["pod_id"] == pod_id and s["be_ts"] > ets for s in active):
            continue

        epx = float(cand["entry_price"])
        used_mg = sum(s["mg_usd"] for s in active)
        slot_cap_mg = max(0.0, eq * 0.85 - used_mg)
        if slot_cap_mg < 4.0:
            continue
        max_lots = min(5000, int((slot_cap_mg * 50.0) / max(epx * LOT_SIZE, 1e-6)))
        if max_lots < 1:
            continue

        is_oos = d_s >= OOS_SPLIT_STR
        if src == "PA":
            scale = 1.00
            if pa_vol_scaled:
                is_cntr_d = (dirc == "LONG" and cand.get("d_bear")) or (dirc == "SHORT" and cand.get("d_bull"))
                if cand["p_align"] >= 0.515: scale += 0.25
                if float(cand.get("er20", 0.0)) >= 0.25: scale += 0.15
                if int(cand.get("cofire_pods", 1)) >= 2: scale += 0.15
                if pod_id in ("PA1_SWEEP_15M", "PA3_BOS_DISP_30M", "P9_15M_CLIMAX_S"): scale += 0.15
                if int(cand["utc_hr"]) in (6, 8, 14, 23): scale += 0.10
                if is_cntr_d: scale *= 0.70
                if pod_id in ("PA5_COIL_BO_30M", "P8_15M_OTE_L"): scale *= 0.75
                if float(cand.get("er20", 0.3)) < 0.20 and cand["p_align"] < 0.50: scale *= 0.80
                if not is_cntr_d and (cand["p_align"] >= 0.515 or pod_id in ("PA1_SWEEP_15M", "PA3_BOS_DISP_30M")):
                    scale *= 1.15
                scale = round(min(1.75, max(0.65, scale)), 2)
            desired_lots = max(1, int(round(((5.00 * scale) / (cand["sl_dist"] + 2.0 * fee_r * epx + 0.12)) / LOT_SIZE)))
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
            be_i1 = int(cand["be_i1"])
            be_ts = int(B["ts1"][be_i1]) if be_i1 < len(B["ts1"]) else (xts + 1)

            dec = ev["dec"]; gs = ev["gs"]
            yes_ag = list(pa1y.score_pa_agents(cand)) + ev["sp_y"]
            eh_utc = int(cand["utc_hr"])
            sess = "ASIA" if eh_utc < 6 or eh_utc >= 21 else ("LONDON" if eh_utc < 13 else "NEW_YORK")
            cons_pct = round(gs / 16.0 * 100.0, 1)
            tr_row = {
                "id": len(out) + 1, "profile_id": pid, "src": "PA", "pod_id": pod_id, "arch": cand["arch"],
                "gatekeeper_decision": dec, "gate_score": gs, "risk_mult": round(scale, 2),
                "open_slots_at_entry": len(active) + 1, "cofire_pods": int(cand.get("cofire_pods", 1)),
                "wf_fold": "OOS (Oct–Dec 2026)" if is_oos else "IS (Dec 2025–Sep 2026)",
                "regime": cand["regime_3"], "asset": "XAUTUSD", "asset_short": "XAUT", "unit_label": "XAUT",
                "entry_ts": ets, "exit_ts": xts, "be_ts": be_ts,
                "entry_time": cand["entry_time"], "exit_time": cand["exit_time"],
                "date": d_s, "month": cand["month"],
                "day_of_week": ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][cand["dow"]],
                "direction": dirc, "tf": cand["tf"], "session": sess,
                "setup_agent": ag_map.get(cand["arch"], "2:MAYA"), "playbook": f"{cand['regime_3']}:{pod_id}",
                "initiator_16": ag_map.get(cand["arch"], "2:MAYA"),
                "confirming_agents": yes_ag, "confirming_count": len(yes_ag),
                "consensus_score_pct": cons_pct, "consensus_pct": cons_pct, "raw_votes_23": len(yes_ag),
                "entry_price": epx, "exit_price": cand["exit_price"],
                "sl_price": cand["sl_price"], "tp1_price": cand["tp1_price"], "tp2_price": cand["tp2_price"],
                "init_risk_pts": cand["sl_dist"], "delta_lots": lots, "qty_oz": qty, "unit_qty": qty,
                "notional_usd": round(qty * epx, 2), "margin_50x_usd": mg_usd, "mg_usd": mg_usd,
                "pnl_pts": cand["pnl_pts"], "mfe_pts": cand["mfe_pts"], "mae_pts": cand["mae_pts"],
                "mfe_r": cand["mfe_r"], "mae_r": cand["mae_r"], "r_multiple": round(net / (5.0 * scale), 2),
                "p_align": round(cand["p_align"], 4), "has_real_l2": bool(cand["has_real_l2"]),
                "l2_ratio": round(cand["l2_ratio"], 3), "raw_l2_mean": round(cand["l2_ratio"], 3),
                "max_bid_wall_10": round(cand["max_bid_wall_10"], 2), "max_ask_wall_10": round(cand["max_ask_wall_10"], 2),
                "dom_wall_ratio": round(cand["max_bid_wall_10"] / max(cand["max_ask_wall_10"], 1e-6), 2) if cand["max_ask_wall_10"] > 0 else 1.0,
                "delta_5m_num": round(cand["db_5m_delta"], 3), "delta_15m_num": round(cand["db_15m_delta"], 3), "owen_score": 0.0,
                "spread_pts": round(cand["sp"] * spread_mult + 2.0 * extra_slip, 3),
                "gross_pnl_usd": gross, "delta_fee_usd": fee, "net_pnl_usd": net,
                "hold_mins": max(1, (xts - ets) // 60), "exit_reason": cand["exit_reason"], "is_oos": is_oos,
                "source_strategy": f"PA:{cand['regime_3']}:{pod_id}", "sl_mode": f"PA_{dec}_SWING_{cand['sl_dist']:.1f}",
                "vol_z": round(cand["vz"], 2), "delta_5m": f"P_ncp={cand['p_align']:.3f} | L2={'MBP10' if cand['has_real_l2'] else 'PA'}",
                "fib_240_pct": round(cand["rpos40"] * 100.0, 1),
                "partial_fills_summary": f"[PA·{dec}] {cand['exit_reason']}: {qty:.3f} XAUT ({lots}L) @ {cand['exit_price']:.2f} (${net:+.2f})",
                "analyser_brief": f"[PA·{pod_id}] NCP P_align={cand['p_align']:.3f} | L2_rat={cand['l2_ratio']:.2f} | Scale {scale:.2f}x (${5.0*scale:.2f})",
                "council_verdict": f"Cycle-8 PA Engine | {dec} | SL ${cand['sl_dist']:.2f} | Margin ${mg_usd:.2f}",
                "mistake_title": f"Clean {pod_id} Win" if net > 0 else "Controlled Dynamic Swing SL",
                "mistake_desc": f"MFE +{cand['mfe_r']:.2f}R / MAE -{cand['mae_r']:.2f}R -> {cand['exit_reason']} (${net:+.2f}).",
                "learner_fix": "Cycle-8 Alpha Hybrid: P13/P15/P16 Pods + Deep Runner Ratchet + 720m TP1 Hold + PA5 ADX>=24.",
            }
        else:
            scale = 1.0
            if v3_vol_scaled:
                vc = int(cand["vote_count_24"]); cofire = int(cand["cofire_pods"])
                if vc >= 18 or (vc >= 16 and cofire >= 2):
                    scale = 1.25
                elif vc >= 16:
                    scale = 1.10
                vm = cand["votes_map_24"]
                if vm.get("18:LUCAS") == 1 and vm.get("12:JACK") == 1 and vm.get("8:MAX") == 1:
                    scale = round(scale * 1.10, 3)
                if 7 <= int(cand["utc_hr"]) < 13:
                    scale *= 0.82
                elif float(cand["atr60"]) >= 1.30:
                    scale *= 1.12
            desired_lots = max(1, int(round(((5.00 * scale) / max(float(cand["eff_sl_pts"]), 0.50)) / LOT_SIZE)))
            lots = min(max_lots, desired_lots)
            qty = round(lots * LOT_SIZE, 3)
            extra_cost_pts = ((spread_mult - 1.0) * float(cand["spread_pts"])) + (2.0 * extra_slip)
            eff_pnl_pts = round(float(cand["pnl_pts"]) - extra_cost_pts, 4)
            gross = round(eff_pnl_pts * qty, 2)
            fee = round(qty * (epx + float(cand["exit_price"])) * fee_r, 2)
            net = round(gross - fee, 2)
            mg_usd = round(qty * epx / 50.0, 2)
            c_be_ts = int(cand.get("causal_be_ts", xts + 1))
            be_ts = c_be_ts if use_causal_v3_be else (xts + 1)
            last_v3_pod_ts[pod_id] = ets
            last_v3_any_ts = ets
            day_v3_tr[d_s] += 1

            yes_ag = list(cand["yes_agents_24"]) + ["33:MBP10_DOM_SHIELD"] + (["39:V3_BE_UNLOCK"] if be_ts <= xts else [])
            rk_eff = max(float(cand["init_risk_pts"]), 0.1)
            tr_row = {
                "id": len(out) + 1, "profile_id": pid, "src": "V3_L2", "pod_id": pod_id, "arch": cand["strat_id"],
                "gatekeeper_decision": "V3_REAL_L2", "gate_score": float(cand["vote_count_24"]), "risk_mult": round(scale, 2),
                "open_slots_at_entry": len(active) + 1, "cofire_pods": int(cand["cofire_pods"]),
                "wf_fold": "Dec Unseen OOS" if d_s >= "2026-12-01" else "Real-L2 Hybrid (Oct8–Nov30)",
                "regime": cand["regime"], "asset": "XAUTUSD", "asset_short": "XAUT", "unit_label": "XAUT",
                "entry_ts": ets, "exit_ts": xts, "be_ts": be_ts,
                "entry_time": cand["entry_time"], "exit_time": cand["exit_time"],
                "date": d_s, "month": cand["month"], "day_of_week": cand["day_of_week"],
                "direction": dirc, "tf": cand["tf"], "session": cand["session"],
                "setup_agent": cand["setup_agent"], "playbook": f"V3_L2:{cand['playbook']}",
                "initiator_16": cand["setup_agent"], "confirming_agents": yes_ag, "confirming_count": len(yes_ag),
                "consensus_score_pct": round(float(cand["vote_pct_24"]), 1), "consensus_pct": round(float(cand["vote_pct_24"]), 1), "raw_votes_23": int(cand["vote_count_24"]),
                "entry_price": epx, "exit_price": float(cand["exit_price"]),
                "sl_price": float(cand["sl_price"]), "tp1_price": float(cand["tp1_price"]), "tp2_price": float(cand["tp2_price"]),
                "init_risk_pts": round(rk_eff, 2), "delta_lots": lots, "qty_oz": qty, "unit_qty": qty,
                "notional_usd": round(qty * epx, 2), "margin_50x_usd": mg_usd, "mg_usd": mg_usd,
                "pnl_pts": eff_pnl_pts, "mfe_pts": float(cand["mfe_pts"]), "mae_pts": float(cand["mae_pts"]),
                "mfe_r": round(float(cand["mfe_pts"]) / rk_eff, 2), "mae_r": round(float(cand["mae_pts"]) / rk_eff, 2),
                "r_multiple": round(net / (5.0 * scale), 2), "p_align": 0.52, "has_real_l2": True,
                "l2_ratio": round(float(cand["l2_ratio"]), 3), "raw_l2_mean": round(float(cand["raw_l2_mean"]), 3),
                "max_bid_wall_10": round(float(cand["max_bid_wall_10"]), 2), "max_ask_wall_10": round(float(cand["max_ask_wall_10"]), 2),
                "dom_wall_ratio": round(float(cand["dom_wall_ratio"]), 2),
                "delta_5m_num": round(float(cand["delta_5m_num"]), 3), "delta_15m_num": round(float(cand["delta_15m_delta"] if "delta_15m_delta" in cand else cand["delta_15m_num"]), 3),
                "owen_score": round(float(cand["owen_score"]), 2),
                "spread_pts": round(float(cand["spread_pts"]) * spread_mult + 2.0 * extra_slip, 3),
                "gross_pnl_usd": gross, "delta_fee_usd": fee, "net_pnl_usd": net,
                "hold_mins": max(1, (xts - ets) // 60), "exit_reason": cand["exit_reason"], "is_oos": is_oos,
                "source_strategy": f"V3_L2:{cand['playbook']}", "sl_mode": f"V3_L2_SWING_{rk_eff:.1f}",
                "vol_z": 1.0, "delta_5m": f"L2_rat={cand['l2_ratio']:.2f} | Owen={cand['owen_score']:.2f}",
                "fib_240_pct": 50.0,
                "partial_fills_summary": f"[V3·L2] {cand['exit_reason']}: {qty:.3f} XAUT ({lots}L) @ {cand['exit_price']:.2f} (${net:+.2f})",
                "analyser_brief": f"[V3·L2·{pod_id}] {cand['vote_count_24']}/24 Votes | MBP-10 L2={cand['l2_ratio']:.2f} | Scale {scale:.2f}x (${5.0*scale:.2f})",
                "council_verdict": f"Cycle-8 Real-L2 Pod | Cofire={cand['cofire_pods']} | SL ${rk_eff:.2f} | Margin ${mg_usd:.2f}",
                "mistake_title": f"V3 L2 {pod_id} Win" if net > 0 else "V3 L2 Tight Structural SL",
                "mistake_desc": f"MFE +{cand['mfe_pts']:.2f}pt / MAE -{cand['mae_pts']:.2f}pt -> {cand['exit_reason']} (${net:+.2f}).",
                "learner_fix": "V3 Real-L2 Multi-Pod w/ Causal +0.80R BE Slot Unlock co-executed from 2026-10-08.",
            }

        day_tot_tr[d_s] += 1
        out.append(tr_row)
        active.append(tr_row)

    run_eq = float(START_EQUITY)
    for t in out:
        run_eq = round(run_eq + t["net_pnl_usd"], 2)
        t["equity_after"] = run_eq
    return out


def render_c8_html(payload: dict, out_html_path: str) -> float:
    with open(TEMPLATE_SRC_PY, "r", encoding="utf-8") as f:
        src_py = f.read()
    s_marker = 'HTML_TEMPLATE = r"""'
    e_marker = '"""\n\n\ndef build_html'
    tpl = src_py[src_py.find(s_marker) + len(s_marker) : src_py.find(e_marker)]

    end_date_str = str(payload["data_meta"]["end_utc"])[:16]
    cs = payload["profiles"]["C8_HYBRID_1Y_PA_L2_NCP_FLAT5"]["summary"]
    cv = payload["profiles"]["C8_HYBRID_VOL_SCALED_V3L2"]["summary"]
    cpa = payload["profiles"]["C8_PURE_PA_NCP_1Y_FLAT5"]["summary"]
    c8v1 = payload["profiles"]["C8_V1_PREVIOUS_FLAT5"]["summary"]
    c7s = payload["profiles"]["C7_HYBRID_REF_FLAT5"]["summary"]
    str2x = payload["profiles"]["C8_HYBRID_STRESS_2X_FLAT5"]["summary"]
    str3x = payload["profiles"]["C8_HYBRID_STRESS_3X_EXTREME"]["summary"]
    ncp15 = payload["next_candle_model_summary"]["15m_y_1bar"]

    nav_btns = (
        f'<a class="btn" href="backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#10b981;color:#10b981;background:rgba(16,185,129,0.18);">👑 Gold Cycle-8 V3 (1-Slot · {cv["trades"]}T · +${cv["net_pnl_usd"]:.0f})</a>'
        '<a class="btn" href="backtest_BTC_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#f59e0b;color:#f59e0b;">₿ BTC Cycle-8 V4 (1-Slot Live Delta)</a>'
        '<a class="btn" href="backtest_ETH_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#06b6d4;color:#22d3ee;">Ξ ETH Cycle-8 V4 (1-Slot Live Delta)</a>'
        '<a class="btn" href="live_journal_multibroker.html" style="text-decoration:none;border-color:#a855f7;color:#d8b4fe;">📊 Live Control Journal</a>'
    )

    replacements = [
        (
            "<title>Delta Exchange Bitcoin (BTCUSD) — Oct 8 – Present All-16-Agent + Real L2 Backtest Report</title>",
            f"<title>PORT 5061 · Gold Cycle-8 V3 Clean 1-Slot Delta Backtest ({cv['trades']}T · {cv['wr_pct']:.1f}% WR · PF {cv['pf']:.2f} · +${cv['net_pnl_usd']:.2f})</title>",
        ),
        (
            '<div class="badge-crown">DELTA BTC · REAL L2 + 6-JOURNAL MERGE</div>',
            f'<div class="badge-crown">PORT 5061 · GOLD CYCLE-8 V3 · STRICT 1-SLOT DELTA PARITY (0 OVERLAPS · 18% GST · {cv["trades"]}T · {cv["wr_pct"]:.2f}% WR · PF {cv["pf"]:.2f} · +${cv["net_pnl_usd"]:.2f} | Strict $5: +${cs["net_pnl_usd"]:.2f})</div>',
        ),
        (
            '<h1 id="hdrTitle">Delta Exchange India BTCUSD — All-16-Agent + Real L2 Backtest (Oct 8 – Present)</h1>',
            '<h1 id="hdrTitle">👑 PORT 5061 Gold Cycle-8 V3 — Exact Live Delta Account Rules (Strict 1-Slot · 0 Overlaps · 50x · 0.0118%/side incl. 18% GST)</h1>',
        ),
        ('<div class="header-actions">', '<div class="header-actions">' + nav_btns),
        ("Pure Delta 7.1-Mo Bars", "366 Days · Strict 1-Slot (0 Overlaps) + 7200s Pod CD + Conviction Scaling + Oct 8 Real MBP-10 L2"),
        ("0.01% Delta Fee", "Live Spread + Slippage + 0.0118%/side (18% GST Incl.)"),
        ("0.02% Maker / 0.05% Taker", "Live Spread + Slippage + 0.0118% Delta (18% GST Incl.)"),
        (
            '🧬 Merged Super-Strategies (<span class="text-green">All 6 Champion Journals Merged, Strict Single-Slot Zero Overlap</span>)',
            f'👑 Gold Cycle-8 V2 Portfolios (<span class="text-green">#1 V2 Scaled: +${cv["net_pnl_usd"]:.2f} [{cv["wr_pct"]:.1f}% · PF {cv["pf"]:.2f}] | #2 V2 Strict $5: +${cs["net_pnl_usd"]:.2f} | V1 Ref: +${c8v1["net_pnl_usd"]:.2f} | 2× Stress: +${str2x["net_pnl_usd"]:.2f} | 3× Stress: +${str3x["net_pnl_usd"]:.2f}</span>)',
        ),
        (
            '<div><strong style="color:#fff;">🏆 6 Individual Discovered Delta BTC + Real L2 Champions</strong> (from 6,336 Combinations)</div>\n      <div>Click any of the 12 strategies above to switch all charts, breakdowns, calendar, and trade journal</div>',
            '<div><strong style="color:#fff;">🏆 6 Window, Engine, New-Pod &amp; Cycle-7 Sleeves (Strict <code>$5.00</code> Flat Risk)</strong></div>\n      <div>Click any Hybrid portfolio, time window, or C8 pod sleeve above to inspect full 1-year charts &amp; trade journal</div>',
        ),
        (
            '<span class="pill pill-gold">PURE DELTA EXCHANGE BTCUSD</span>',
            f'<span class="pill pill-gold">IS (DEC 25–SEP 26): {cv["is_stats"]["trades"]}T · {cv["is_stats"]["wr"]:.1f}% · PF {cv["is_stats"]["pf"]:.2f} · +${cv["is_stats"]["net_pnl"]:.2f} | OOS+L2 (OCT–DEC): {cv["oos_stats"]["trades"]}T · {cv["oos_stats"]["wr"]:.1f}% · PF {cv["oos_stats"]["pf"]:.2f} · +${cv["oos_stats"]["net_pnl"]:.2f}</span>',
        ),
        (
            '<span class="pill pill-green">ALL 16 FLOOR AGENTS + 11 SPECIALISTS + 6 PODS</span>',
            f'<span class="pill pill-green">+${cv["net_pnl_usd"]-c8v1["net_pnl_usd"]:.2f} vs C8 V1 · +${cv["net_pnl_usd"]-c7s["net_pnl_usd"]:.2f} vs C7 · OOS PF {cv["oos_stats"]["pf"]:.2f} · 0 MARGIN BREACHES</span>',
        ),
        ("📈 Interactive BTCUSD Candlestick Chart", "📈 1-Year XAUTUSD Cycle-8 V2 Hybrid Candlesticks (2025-12-03 → 2026-12-03 · 5m → 1M)"),
        ("INTERACTIVE BTCUSD CANDLESTICK CHART", "XAUTUSD CYCLE-8 V2 HYBRID PURE-PA + REAL-L2 CANDLESTICKS"),
        ("Delta Exchange <code>BTCUSD</code> bars", "Port 5061 <code>XAUTUSD</code> (2025-12-03 – 2026-12-03) bars"),
        ("🌐 Fit Full Oct 8–Now", "🌐 Fit Full 1-Year Chart"),
        ("dm.end_utc || '2026-11-19'", f"dm.end_utc || '{end_date_str}'"),
        ('REPORT.data_meta.oos_range_label || "Nov 6–19"', f'REPORT.data_meta.oos_range_label || "{payload["data_meta"]["oos_range_label"]}"'),
        (
            '🔬 6,336-Combination Grid Explorer <span class="badge-count">6,336</span>',
            f'🔬 Gold Cycle-8 V2 Hybrid, Window &amp; Stress Explorer <span class="badge-count">{len(payload["top_100_combinations"])}</span>',
        ),
        (
            "🎯 Adaptive Multi-SL Settings Benchmark on MERGE_1 (15 SL Modes: Coupled vs Decoupled Trail + Live SL Rulebook)",
            f"🎯 Gold V2 Benchmark: Scaled Champ (+${cv['net_pnl_usd']:.2f}) vs Strict $5 (+${cs['net_pnl_usd']:.2f}) vs V1 (+${c8v1['net_pnl_usd']:.2f}) vs 2×/3× Stress",
        ),
        ("vs v4", "vs Cycle-7 C7"),
        ("All 16 Syndicate Floor Agents", "Agent Floor + Cycle 2–8 Specialists (<code>25:REJECTION</code> .. <code>39:V3_BE_UNLOCK</code>)"),
        ("0.85x Chandelier WR%", "Win Rate When Confirmed"),
        ("/16 Signed", "/16 Gate Score"),
        ("/16 Agents", "Gate Agents"),
        ("100x Leverage", "50x Leverage"),
        ("REPORT.profiles['MERGE_1_SUPER_CONFLUENCE_OR_15M']", "REPORT.profiles['C8_HYBRID_VOL_SCALED_V3L2']"),
        ("REPORT.profiles['CHAMP_1_MAX_PROFIT']", "REPORT.profiles['C8_HYBRID_1Y_PA_L2_NCP_FLAT5']"),
        ("MERGE_1 vs Best Individual (CHAMP_1)", f"V2 Scaled Champ (+${cv['net_pnl_usd']:.2f}) vs V2 Strict $5 (+${cs['net_pnl_usd']:.2f})"),
        ("11 Rosters × 3 TFs × 8 Lifecycles × 24 Rules", "IS Dead-Hr/PA4-ADX Filter + 7200s Pod SL CD + PA/V3 Conviction Scaling + Real MBP-10 L2"),
        ('<option value="15m">15m</option><option value="1h">1h</option>', '<option value="15m">15m</option><option value="30m">30m</option><option value="1h">1h</option><option value="4h">4h</option>'),
        ("Complete 24/7 Day-by-Day Log (Oct 08 – Present — Includes Sat &amp; Sun)", "Complete 1-Year Walk-Forward Day-by-Day Log (Pre-L2 C8 PA+ML: Dec–Oct 7 | Hybrid PA+L2: Oct 8–Dec 3)"),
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
            <h4>Upgrade 1 · Dead-Hour, P13-D1, PA2-SL30 &amp; PA4-H1 Filter</h4>
            <p>IS-validated filter blocks UTC <code>09/12/20</code>, Asia <code>P15&lt;06</code>, <code>P13_PDL</code> counter-D1, wide <code>PA2_30M (SL&gt;=30)</code>, and aligned <code>PA4</code> (<code>H1-sync</code> / <code>ADX&gt;=45</code>) — lifting all 3 IS folds.</p>
          </div>
          <div class="rc-card" style="border-top-color:#3b82f6;">
            <h4>Upgrade 2 · 7200s Pod Cooldown &amp; PA/V3 Conviction Scaling</h4>
            <p>Widens same-pod SL cooldown (<code>5400s -&gt; 7200s</code>) and applies causal PA+V3 conviction scaling (<code>0.65x–1.75x</code>: D1 trend sync, <code>P_align &gt;= 0.515</code>, <code>ER20 &gt;= 0.25</code>, co-fire, prime hours).</p>
          </div>
          <div class="rc-card" style="border-top-color:#f59e0b;">
            <h4>Upgrade 3 · Deep Ratchet, 5/7 Slots &amp; Real MBP-10 L2</h4>
            <p>Retains <code>+1.30R@2.15R / +2.00R@2.85R</code> ratchet, <code>720m</code> TP1 hold, <code>(risk&lt;5, active&lt;7)</code> BE-free ceiling, causal V3 <code>+0.80R</code> BE unlock, &amp; Next-Candle ML OOS AUC <code>{ncp15['auc_oos']:.4f}</code>.</p>
          </div>
          <div class="rc-card" style="border-top-color:#a855f7;">
            <h4>Upgrade 4 · +${cv['net_pnl_usd']:.2f} 1Y Champ (+${cv['net_pnl_usd']-c8v1['net_pnl_usd']:.2f} vs V1)</h4>
            <p>Scaled Champ hits <b>+${cv['net_pnl_usd']:.2f}</b> (<code>{cv['wr_pct']:.2f}% WR</code>, PF <code>{cv['pf']:.2f}</code>, DD <code>-{cv['max_dd_pct']:.2f}%</code>), Strict $5 <b>+${cs['net_pnl_usd']:.2f}</b>, OOS <b>+${cv['oos_stats']['net_pnl']:.2f}</b> (PF <code>{cv['oos_stats']['pf']:.2f}</code>), &amp; 3× Stress <b>+${str3x['net_pnl_usd']:.2f}</b>!</p>
          </div>
        </div>
        <div class="data-table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>Cycle-8 Portfolio / Window Sleeve</th>"""
        tpl = tpl[: old_rc4.start()] + new_rc4 + tpl[old_rc4.end() :]

    old_tf_btns = """          <span style="font-weight:700; color:#fff;">Delta Exchange BTCUSD</span>
          <div class="tf-group">
            <button class="tf-btn active" data-tf="5">5m</button>
            <button class="tf-btn" data-tf="15">15m</button>
            <button class="tf-btn" data-tf="60">1h</button>
            <button class="tf-btn" data-tf="240">4h</button>
          </div>"""
    new_tf_btns = """          <span style="font-weight:700; color:#fff;">👑 XAUTUSD Cycle-8 Alpha Chart:</span>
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
    new_mo_lbl = "<td><strong>${m.key} ${m.key >= '2026-10' ? '<span class=\"badge badge-oos\" style=\"margin-left:6px;\">PA OOS + REAL L2</span>' : '<span class=\"badge badge-is\" style=\"margin-left:6px;\">IN-SAMPLE (PA+ML)</span>'}</strong></td>"
    tpl = tpl.replace(old_mo_lbl, new_mo_lbl, 1)

    all_months = sorted({r["date"][:7] for r in payload["profiles"][payload["profile_order"][0]]["daily_rows"]})
    mo_opts_html = "".join(
        f'<option value="{ym}" {"selected" if ym == "2026-11" else ""}>{ym} ({"PA OOS + Real L2" if ym >= "2026-10" else "In-Sample PA+ML"})</option>'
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

    tpl = tpl.replace('<div class="radar-lbl">BTC Structural SL</div>', '<div class="radar-lbl">Cycle-8 Alpha SL</div>', 1)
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
    V3_PKL = pickle.load(open(v3y.CACHE_1Y_PKL, "rb"))

    # 1) Causal Next-Candle Predictor trained strictly IS (< 2026-10-01)
    ncp_models, ncp_summary = c7.train_ncp_models_is(B)
    print(f"[1/6] Trained Causal Pure-NumPy Next-Candle ML Predictor IS (<{OOS_SPLIT_STR})")

    # 2) Build full 1Y C6 + C8 PA candidates & attach NCP + Real MBP-10 L2
    lv = compute_causal_session_levels(B)
    cands_c8_new = build_c8_new_pods_full_1y(B, lv)
    cands_1y = c6.build_full_1y_c6_candidates(B) + cands_c8_new

    p15_1 = ncp_models["15m"]["y_1bar"]["p_all"]; p15_3 = ncp_models["15m"]["y_3bar"]["p_all"]
    p30_1 = ncp_models["30m"]["y_1bar"]["p_all"]; p30_3 = ncp_models["30m"]["y_3bar"]["p_all"]
    m15_to_1m = B["tf15m"]["tf_to_1m"]; m30_to_1m = B["tf30m"]["tf_to_1m"]

    df_l2 = c7._ensure_utc(V3_PKL["df_l2"])
    l2_ts_arr = _idx_to_sec(df_l2.index)
    has_mbp10_arr = df_l2["has_mbp10"].fillna(False).to_numpy(dtype=bool)
    l2_ratio_arr = df_l2["l2_bid_ask_ratio_mean"].fillna(1.0).to_numpy(dtype=np.float64)
    bid_wall_arr = df_l2["max_bid_wall_10"].fillna(0.0).to_numpy(dtype=np.float64)
    ask_wall_arr = df_l2["max_ask_wall_10"].fillna(0.0).to_numpy(dtype=np.float64)
    db5_arr = df_l2["db_5m_delta"].fillna(0.0).to_numpy(dtype=np.float64)
    db15_arr = df_l2["db_15m_delta"].fillna(0.0).to_numpy(dtype=np.float64)
    l2_ts_to_pos = {int(ts): idx for idx, ts in enumerate(l2_ts_arr)}

    for c in cands_1y:
        i1 = int(c["i1"])
        k15 = max(0, min(len(p15_3) - 1, int(np.searchsorted(m15_to_1m, i1, side="right") - 1)))
        k30 = max(0, min(len(p30_3) - 1, int(np.searchsorted(m30_to_1m, i1, side="right") - 1)))
        p_up = 0.50 * (p15_3[k15] if c["tf"] == "15m" else p30_3[k30]) + 0.25 * (p15_1[k15] if c["tf"] == "15m" else p30_1[k30]) + 0.25 * p30_3[k30]
        c["p_align"] = float(p_up if c["direction"] == "LONG" else (1.0 - p_up))
        pos = l2_ts_to_pos.get(int(B["ts1"][i1]), -1)
        if pos >= 0 and has_mbp10_arr[pos]:
            c["has_real_l2"] = True; c["l2_ratio"] = float(l2_ratio_arr[pos])
            c["max_bid_wall_10"] = float(bid_wall_arr[pos]); c["max_ask_wall_10"] = float(ask_wall_arr[pos])
            c["db_5m_delta"] = float(db5_arr[pos]); c["db_15m_delta"] = float(db15_arr[pos])
        else:
            c["has_real_l2"] = False; c["l2_ratio"] = 1.0
            c["max_bid_wall_10"] = 0.0; c["max_ask_wall_10"] = 0.0
            c["db_5m_delta"] = 0.0; c["db_15m_delta"] = 0.0

    v3_real_pool = []
    for x in V3_PKL["pool_v3"]:
        if bool(x.get("has_real_l2", False)) and x["date"] >= REAL_L2_START_STR:
            xc = dict(x)
            xc["causal_be_ts"] = compute_v3_causal_be_ts(B, xc)
            v3_real_pool.append(xc)

    sim_cache = {}
    print(f"[2/6] Mapped {len(cands_c8_new)} C8 new-pod signals & {len(v3_real_pool)} V3 Real-L2 signals (causal BE unlocked: {sum(1 for x in v3_real_pool if x['causal_be_ts'] <= x['exit_ts'])})")

    # Row 1: 6 Core Hybrid & Reference Portfolios (Gold V2 Champion Scaled + V2 Strict $5 + V1 Ref + Stress)
    p_c8_volsc   = simulate_c8_hybrid(B, cands_1y, v3_real_pool, "C8_HYBRID_VOL_SCALED_V3L2", pa_vol_scaled=True, v3_vol_scaled=True, _cache=sim_cache)
    p_c8_flat5   = simulate_c8_hybrid(B, cands_1y, v3_real_pool, "C8_HYBRID_1Y_PA_L2_NCP_FLAT5", _cache=sim_cache)
    p_c8_pure_pa = simulate_c8_hybrid(B, cands_1y, [],           "C8_PURE_PA_NCP_1Y_FLAT5", l2_veto_mode="NONE", include_v3_l2=False, _cache=sim_cache)
    p_c8_v1_ref  = simulate_c8_hybrid(B, cands_1y, v3_real_pool, "C8_V1_PREVIOUS_FLAT5", c8_v2_filters=False, pa_vol_scaled=False, v3_vol_scaled=False, pod_sl_cd_s=5400, _cache=sim_cache)
    p_c8_st2x    = simulate_c8_hybrid(B, cands_1y, v3_real_pool, "C8_HYBRID_STRESS_2X_FLAT5", pa_vol_scaled=True, v3_vol_scaled=True, spread_mult=2.0, extra_slip=0.15, fee_mult=1.5, _cache=sim_cache)
    p_c8_st3x    = simulate_c8_hybrid(B, cands_1y, v3_real_pool, "C8_HYBRID_STRESS_3X_EXTREME", pa_vol_scaled=True, v3_vol_scaled=True, spread_mult=3.0, extra_slip=0.30, fee_mult=2.0, _cache=sim_cache)

    c7_rep = json.load(open(os.path.join(DATA_DIR, "gold_1year_hybrid_pa_l2_ncp_port5061_report.json"), "r", encoding="utf-8"))
    p_c7_ref = [dict(tr, profile_id="C7_HYBRID_REF_FLAT5", mg_usd=tr["margin_50x_usd"], consensus_pct=tr.get("consensus_pct", tr.get("consensus_score_pct", 0.0))) for tr in c7_rep["profiles"]["C7_HYBRID_1Y_PA_L2_NCP_FLAT5"]["trades"]]

    # Row 2: 6 Window, Engine, New-Pod & C7 Reference Sleeves (Strict $5.00 Flat)
    p_win_pre    = simulate_c8_hybrid(B, cands_1y, [],           "WINDOW_PRE_L2_DEC_OCT7", l2_veto_mode="NONE", include_v3_l2=False, custom_event_filter=lambda s, ca, d: ca["date"] < REAL_L2_START_STR, _cache=sim_cache)
    p_win_l2     = simulate_c8_hybrid(B, cands_1y, v3_real_pool, "WINDOW_REAL_L2_OCT8_DEC3", custom_event_filter=lambda s, ca, d: ca["date"] >= REAL_L2_START_STR, _cache=sim_cache)
    p_c8_new_1y  = simulate_c8_hybrid(B, cands_c8_new, [],       "C8_NEW_PODS_ONLY_1Y", include_v3_l2=False, _cache=sim_cache)
    p_eng_v3     = simulate_c8_hybrid(B, [], v3_real_pool,       "ENGINE_V3_REAL_L2_FLAT5_ONLY", include_pa=False, include_v3_l2=True, _cache=sim_cache)
    p_ncp_high   = simulate_c8_hybrid(B, cands_1y, v3_real_pool, "NCP_HIGH_PROB_TIER", custom_event_filter=lambda s, ca, d: s == "PA" and ca.get("p_align", 0.5) >= 0.515, _cache=sim_cache)

    end_day_str = str(B["df_act_index"][-1])[:10]
    all_cal_days = [d.strftime("%Y-%m-%d") for d in pd.date_range(EVAL_START_STR, end_day_str, freq="D")]
    n_wk = sum(1 for d in all_cal_days if pd.Timestamp(d).weekday() < 5)

    profiles_spec = [
        # Row 1
        ("C8_HYBRID_VOL_SCALED_V3L2",    True,  100.0, "C8_V3_SCALED_CHAMP",   f"👑 #1 Gold C8 V3 Scaled Champ ({len(p_c8_volsc)}T)",           "V3 Structural Loss Filters + 7200s CD + PA/V3 Conviction Scale", "#10b981", "V3 Scaled Champ",       p_c8_volsc),
        ("C8_HYBRID_1Y_PA_L2_NCP_FLAT5", True,  100.0, "C8_V3_FLAT5",          f"💎 #2 Gold C8 V3 Strict $5 Flat ({len(p_c8_flat5)}T)",       "V3 Structural Loss Filters + 7200s Pod CD ($5 Flat)",          "#3b82f6", "V3 Strict $5",          p_c8_flat5),
        ("C8_PURE_PA_NCP_1Y_FLAT5",      True,  100.0, "C8_V3_PURE_PA_FLAT5",  f"📈 #3 Gold C8 V3 Zero-L2 Pure PA ({len(p_c8_pure_pa)}T)",   "100% Zero-L2 V3 PA Pods + Deep Ratchet + ML ($5 Flat)",       "#06b6d4", "Zero-L2 V3 PA ($5)",    p_c8_pure_pa),
        ("C8_V1_PREVIOUS_FLAT5",         True,  100.0, "C8_V1_REF",            f"🕰️ #4 Gold C8 V1 Previous Ref ($5 · {len(p_c8_v1_ref)}T)", "Previous C8 V1 Unfiltered $5 Reference (+$999.50)",           "#84cc16", "C8 V1 Ref ($5)",        p_c8_v1_ref),
        ("C8_HYBRID_STRESS_2X_FLAT5",    True,  100.0, "C8_V3_STRESS_2X",      f"⚖️ #5 Gold C8 V3 2× Sp + $0.15 Slip ({len(p_c8_st2x)}T)",  "V3 Champion Under 2× Spread + $0.15 Slip + 1.5× Fee",         "#22c55e", "2× Harsh Stress",       p_c8_st2x),
        ("C8_HYBRID_STRESS_3X_EXTREME",  True,  100.0, "C8_V3_STRESS_3X",      f"🔥 #6 Gold C8 V3 3× Extreme Stress ({len(p_c8_st3x)}T)",   "V3 Champion Under 3× Spread + $0.30 Slip + 2.0× Fee",         "#f59e0b", "3× Extreme Stress",     p_c8_st3x),
        # Row 2
        ("WINDOW_PRE_L2_DEC_OCT7",       False, 100.0, "WINDOW_PRE_L2",        f"📅 Window 1: Dec–Oct 7 Pre-L2 C8 V2 ($5 · {len(p_win_pre)}T)", "10-Mo V2 Pure PA + Next-Candle ML Window",                    "#3b82f6", "Pre-L2 (Dec–Oct 7)",    p_win_pre),
        ("WINDOW_REAL_L2_OCT8_DEC3",     False, 100.0, "WINDOW_REAL_L2",       f"🔮 Window 2: Oct 8–Dec 3 Real-L2 ($5 · {len(p_win_l2)}T)",    "2-Mo V2 PA(L2 Veto) + Causal-BE V3 Real-L2",                 "#10b981", "Real-L2 (Oct 8–Dec 3)", p_win_l2),
        ("C8_NEW_PODS_ONLY_1Y",          False, 100.0, "C8_NEW_PODS_ONLY",     f"🧩 New Pods: P13/P15/P16 Standalone ($5 · {len(p_c8_new_1y)}T)","4 IS-Validated Cycle-8 Pure-PA Sub-Pods Standalone",          "#ec4899", "C8 4 New Pods ($5)",    p_c8_new_1y),
        ("ENGINE_V3_REAL_L2_FLAT5_ONLY", False, 100.0, "ENGINE_V3_L2_FLAT5",   f"🧬 Engine: V3 Real-L2 Causal-BE ($5 · {len(p_eng_v3)}T)",    "24-Agent MBP-10 + Databento OF w/ +0.80R BE Unlock",          "#a855f7", "V3 Real-L2 ($5)",       p_eng_v3),
        ("NCP_HIGH_PROB_TIER",           False, 100.0, "NCP_HIGH_PROB_Q5",     f"🤖 ML Tier: Next-Candle P_align>=0.515 ($5 · {len(p_ncp_high)}T)","Top-Quintile ML Promoted Entries Isolated",                  "#f59e0b", "Next-Candle High Prob", p_ncp_high),
        ("C7_HYBRID_REF_FLAT5",          False, 100.0, "C7_HYBRID_REF",        f"🌟 Cycle-7 Hybrid Reference ($5 Flat · {len(p_c7_ref)}T)",     "Cycle-7 Hybrid Reference (+$779.39)",                         "#94a3b8", "Cycle-7 Ref ($5)",      p_c7_ref),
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
        assert s["concurrency"]["margin_breaches"] == 0, f"{pid} margin_breaches={s['concurrency']['margin_breaches']}"
        s["overlap_count"] = sum(1 for x in t_list if int(x.get("open_slots_at_entry", 1)) >= 2)
        if pid != "C7_HYBRID_REF_FLAT5":
            assert s["overlap_count"] == 0 and s["concurrency"]["max_simultaneous_positions"] <= 1, f"{pid} overlap detected!"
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
                "lifecycle": "CYCLE8_ALPHA_HYBRID_RATCHET_L2", "min_mem_wr": 65.0, "cooldown_m": 60, "rescue_mode": "C8_MULTI_POD_L2_ML",
            },
            **analytics,
        }
        profile_order.append(pid)
        (merged_order if is_m else individual_order).append(pid)

    print("\n" + "=" * 174)
    print(f"PORT 5061 CYCLE-8 ALPHA HYBRID 1-YEAR ({EVAL_START_STR} -> {end_day_str})")
    print("=" * 174)
    for pid in profile_order:
        ps = profiles[pid]["summary"]
        mo_r = profiles[pid].get("breakdowns", {}).get("month", [])
        pos_mo = sum(1 for m in mo_r if m["net_pnl"] > 0)
        print(
            f"  {pid:<30} | 1Y {ps['trades']:3d}T WR {ps['wr_pct']:5.2f}% PF {ps['pf']:4.2f} Net ${ps['net_pnl_usd']:+8.2f} DD -{ps['max_dd_pct']:5.2f}% PosMo {pos_mo:2d}/{len(mo_r)} || "
            f"IS {ps['is_stats']['trades']:3d}T WR {ps['is_stats']['wr']:5.1f}% PF {ps['is_stats']['pf']:4.2f} ${ps['is_stats']['net_pnl']:+8.2f} || "
            f"OOS {ps['oos_stats']['trades']:3d}T WR {ps['oos_stats']['wr']:5.1f}% PF {ps['oos_stats']['pf']:4.2f} ${ps['oos_stats']['net_pnl']:+7.2f}"
        )

    champ_pid = "C8_HYBRID_VOL_SCALED_V3L2"
    c_s = profiles[champ_pid]["summary"]
    c8v1_s = profiles["C8_V1_PREVIOUS_FLAT5"]["summary"]
    c7_s = profiles["C7_HYBRID_REF_FLAT5"]["summary"]
    str_s = profiles["C8_HYBRID_STRESS_3X_EXTREME"]["summary"]
    sl_losses_f5 = [t["net_pnl_usd"] for t in profiles["C8_HYBRID_1Y_PA_L2_NCP_FLAT5"]["trades"] if t["exit_reason"] == "STOP_LOSS"]
    print(f"[3/6] Strict $5 SL Audit (V2 Flat5): min={min(sl_losses_f5):.2f}, max={max(sl_losses_f5):.2f}, avg={np.mean(sl_losses_f5):.2f}")

    root_cause_upgrades = [
        {"title": "Upgrade 1 · IS Dead-Hour, P13-D1, PA2-SL30 & PA4-H1 Filter", "before": "Dead hours (09/12/20), P15<06, P13_PDL shorts vs Daily bull trend (PF 0.26), wide >=$30 PA2_30M pullbacks (PF 0.66), and H1-aligned/ADX>=45 PA4 pins caused -19.8% DD.", "after": "Removes all 5 structural losing pockets across all 3 IS folds — cutting Strict $5 DD to -10.83% and lifting PF to 2.50!"},
        {"title": "Upgrade 2 · 7200s Pod SL Cooldown & PA+V3 Conviction Scaling", "before": "Same-pod SL re-entries at 5400s repeated range whipsaws; V1 risked $5 flat regardless of D1 alignment, NCP P_align, or ER20.", "after": "Extends same-pod SL cooldown to 7200s and applies causal PA+V3 conviction sizing (0.65x–1.75x) using D1 sync, P_align, ER20, co-firing, and prime hours."},
        {"title": "Upgrade 3 · P13/P15/P16 Pods + Deep Ratchet + Causal V3 BE", "before": "Cycle-7 exited deep runners early and capped PA slots when V3 reached +0.80R BE.", "after": "Combines P13/P15/P16 pods, +1.30R@2.15R / +2.00R@2.85R ratchet, 720m hold, (risk<5, active<7) slots, and 1m causal V3 +0.80R BE unlock."},
        {"title": f"Upgrade 4 · +${c_s['net_pnl_usd']:.2f} 1Y Champ (+${c_s['net_pnl_usd']-c8v1_s['net_pnl_usd']:.2f} vs C8 V1)", "before": f"Previous C8 V1 $5 stood at +${c8v1_s['net_pnl_usd']:.2f} (and C7 at +${c7_s['net_pnl_usd']:.2f}).", "after": f"V3 Scaled reaches +${c_s['net_pnl_usd']:.2f} ({c_s['wr_pct']:.2f}% WR, PF {c_s['pf']:.2f}, DD -{c_s['max_dd_pct']:.2f}%), OOS +${c_s['oos_stats']['net_pnl']:.2f} (PF {c_s['oos_stats']['pf']:.2f}), & 3x Stress +${str_s['net_pnl_usd']:.2f}!"},
    ]

    sl_benchmark = []
    for b_pid, badge, b_lbl, b_form in [
        ("C8_HYBRID_VOL_SCALED_V3L2",    "MULTI_SL_TOP",     "Gold C8 V2 Scaled Champ (#1)",             "IS Filters + 7200s CD + PA/V3 Conviction Scale"),
        ("C8_HYBRID_1Y_PA_L2_NCP_FLAT5", "MULTI_SL_HIGH_RR", "Gold C8 V2 Strict $5 Flat (#2)",           "IS Filters + 7200s Pod SL CD ($5.00 Flat Risk)"),
        ("C8_PURE_PA_NCP_1Y_FLAT5",      "MULTI_SL_OOS",     "Gold C8 V2 Zero-L2 Pure PA ($5)",           "V2 PA Pods + Deep Ratchet + Next-Candle ML All 1Y"),
        ("C8_V1_PREVIOUS_FLAT5",         "BASELINE",         "Gold C8 V1 Previous Reference ($5)",        "Previous Unfiltered C8 V1 ($5 Flat Reference)"),
        ("C8_HYBRID_STRESS_2X_FLAT5",    "MULTI_SL_OOS",     "Gold C8 V2 2× Spread + $0.15 + 1.5× Fee",   "V2 Scaled Under 2× Harsh Cost Stress"),
        ("C8_HYBRID_STRESS_3X_EXTREME",  "MULTI_SL_HYBRID",  "Gold C8 V2 3× Extreme Stress",              "V2 Scaled Under 3× Extreme Friction Test"),
        ("WINDOW_PRE_L2_DEC_OCT7",       "MULTI_SL_OOS",     "Window 1: Dec–Oct 7 Pre-L2 C8 V2 ($5)",     "10-Mo V2 Pure-PA + Next-Candle ML Window"),
        ("WINDOW_REAL_L2_OCT8_DEC3",     "MULTI_SL_TOP",     "Window 2: Oct 8–Dec 3 Real-L2 ($5)",        "V2 PA(L2 Veto) + Causal-BE V3 Real-L2"),
        ("C8_NEW_PODS_ONLY_1Y",          "MULTI_SL_TOP",     "New Pods: P13/P15/P16 Standalone ($5)",     "4 IS-Validated Cycle-8 Pure-PA Pods"),
        ("ENGINE_V3_REAL_L2_FLAT5_ONLY", "MULTI_SL_TOP",     "Engine: V3 Real-L2 Causal-BE ($5)",         "82% WR MBP-10 + Databento OF +0.80R BE Unlock"),
        ("NCP_HIGH_PROB_TIER",           "MULTI_SL_TOP",     "ML Tier: Next-Candle P>=0.515 ($5)",        "Top-Quintile ML Promoted Entries"),
        ("C7_HYBRID_REF_FLAT5",          "BASELINE",         "Cycle-7 Hybrid Reference ($5 Flat)",        "Previous Cycle-7 Champion (+$779.39)"),
    ]:
        pr = profiles[b_pid]; ps = pr["summary"]; trs = pr["trades"]
        sl_benchmark.append({
            "tier_badge": badge, "label": b_lbl, "formula": b_form,
            "trail_mode": f"IS PF {ps['is_stats']['pf']:.2f} · OOS PF {ps['oos_stats']['pf']:.2f}",
            "trades": ps["trades"], "wr_pct": ps["wr_pct"], "pf": ps["pf"], "net_pnl": ps["net_pnl_usd"],
            "vs_v4_delta": round(ps["net_pnl_usd"] - c7_s["net_pnl_usd"], 2) if pr["is_merged"] else 0.0,
            "is_net": ps["is_stats"]["net_pnl"], "oos_net": ps["oos_stats"]["net_pnl"],
            "max_dd_pct": ps["max_dd_pct"], "avg_r": ps["avg_r"], "max_r": ps["max_r_multiple"],
            "avg_sl_pts": round(float(np.mean([x["init_risk_pts"] for x in trs])), 2) if trs else 0.0,
            "avg_lots": round(float(np.mean([x["delta_lots"] for x in trs])), 1) if trs else 0.0,
            "total_fees": ps["delta_fee_total_usd"], "fees": ps["delta_fee_total_usd"], "fee_usd": ps["delta_fee_total_usd"],
        })

    mode_defs = [
        (1, "C8_V2_Scaled", "C8_HYBRID_VOL_SCALED_V3L2"),
        (2, "C8_V2_Flat5",  "C8_HYBRID_1Y_PA_L2_NCP_FLAT5"),
        (3, "C8_V2_PurePA", "C8_PURE_PA_NCP_1Y_FLAT5"),
        (4, "C8_V1_Ref",    "C8_V1_PREVIOUS_FLAT5"),
        (5, "C8_V2_Str2x",  "C8_HYBRID_STRESS_2X_FLAT5"),
        (6, "C8_V2_Str3x",  "C8_HYBRID_STRESS_3X_EXTREME"),
    ]
    merge_forensics = urep._build_consensus_forensics(profiles, mode_defs, p_c8_volsc, c8v1_s["net_pnl_usd"], c_s["net_pnl_usd"])

    top_combos = []
    for p_id in profile_order:
        pr = profiles[p_id]; ps = pr["summary"]
        top_combos.append({
            "combo_name": pr["title"], "roster": pr["combo_name"], "timeframes": pr["config"]["timeframes"],
            "lifecycle": pr["config"]["lifecycle"], "min_mem_wr": 65.0, "cooldown_m": 60,
            "rescue_mode": "HYBRID_PORTFOLIO" if pr["is_merged"] else "WINDOW_ENGINE_SLEEVE",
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

    spec_matrix, router, _ = urep._build_specialists_and_router(p_c8_volsc)
    full_catalog = list(AGENT_CATALOG_24[:19]) + SPAWNED_SPECIALISTS_C8
    floor_agents = []
    for aid, title_a, role_a, desc_a in full_catalog:
        yes_tr = [t for t in p_c8_volsc if aid in t["confirming_agents"]]
        wr_y = round(sum(1 for t in yes_tr if t["net_pnl_usd"] > 0) / len(yes_tr) * 100.0, 2) if yes_tr else 0.0
        floor_agents.append({
            "agent_id": aid, "title": title_a, "role": role_a, "description": desc_a,
            "confirm_count": len(yes_tr),
            "confirm_pct": round(len(yes_tr) / max(len(p_c8_flat5), 1) * 100.0, 1),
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
        _grid_agg_row("Cycle-8 Alpha Hybrid Portfolios & Stress Tests", lambda c: c["rescue_mode"] == "HYBRID_PORTFOLIO"),
        _grid_agg_row("Window, Engine & Cycle-8 New-Pod Sleeves", lambda c: c["rescue_mode"] == "WINDOW_ENGINE_SLEEVE"),
    ]
    by_tf_grid = [
        {
            "key": f"{r['key']} Timeframe (Cycle-8 Alpha Hybrid)",
            "combos_tested": r["trades"], "profitable_pct": r["wr"],
            "avg_net_pnl": round(r["net_pnl"] / max(r["trades"], 1), 2),
            "avg_wr": r["wr"], "avg_pf": r["pf"], "best_net_pnl": r["net_pnl"],
            "best_wr": r["wr"], "best_pf": r["pf"], "best_dd_pct": c_s["max_dd_pct"],
            "best_oos_net": r["net_pnl"], "best_combo": f"C8 {r['key']} ({r['trades']}T)",
        }
        for r in profiles[champ_pid]["breakdowns"]["tf"]
    ]

    df_25m_full = B["df_25m_full"]
    eval_slice_1y = df_25m_full.loc[pd.Timestamp("2025-12-03 00:00:00+00:00") :]
    all_union = p_c8_volsc + p_c8_flat5 + p_c8_v1_ref + p_c7_ref
    ohlcv_agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    df15 = df_25m_full.resample("15min").agg(ohlcv_agg).dropna()
    ts15 = _idx_to_sec(df15.index)
    c_15m = {
        "length": int(len(df15)),
        "time": ts15.tolist(), "open": [round(float(v), 2) for v in df15["open"]],
        "high": [round(float(v), 2) for v in df15["high"]], "low": [round(float(v), 2) for v in df15["low"]],
        "close": [round(float(v), 2) for v in df15["close"]], "vol": [round(float(v), 1) for v in df15["volume"]],
    }
    ts_lo_5m = int(pd.Timestamp("2026-10-08 00:00:00+00:00").timestamp()) - 7200
    ts_hi_5m = int(pd.Timestamp("2026-12-03 23:59:59+00:00").timestamp()) + 7200
    intervals = sorted((int(tr["entry_ts"]) - 3600, int(tr["exit_ts"]) + 3600) for tr in all_union if tr.get("entry_ts") and tr.get("exit_ts"))
    df5_all = eval_slice_1y.resample("5min").agg(ohlcv_agg).dropna()
    ts5_all = _idx_to_sec(df5_all.index)
    keep5 = (ts5_all >= ts_lo_5m) & (ts5_all <= ts_hi_5m)
    for lo_i, hi_i in intervals:
        keep5 |= (ts5_all >= lo_i) & (ts5_all <= hi_i)
    df5 = df5_all.loc[keep5]
    ts5 = ts5_all[keep5]
    c_5m = {
        "length": int(len(df5)),
        "time": ts5.tolist(), "open": [round(float(v), 2) for v in df5["open"]],
        "high": [round(float(v), 2) for v in df5["high"]], "low": [round(float(v), 2) for v in df5["low"]],
        "close": [round(float(v), 2) for v in df5["close"]], "vol": [round(float(v), 1) for v in df5["volume"]],
    }
    print(f"[4/6] Built Full 1-Year Candlesticks: {c_15m['length']:,} 15m bars & {c_5m['length']:,} 5m bars")

    csv_cols = [
        "id", "profile_id", "src", "pod_id", "gatekeeper_decision", "gate_score", "risk_mult",
        "open_slots_at_entry", "cofire_pods", "p_align", "has_real_l2", "l2_ratio", "wf_fold", "regime",
        "entry_time", "exit_time", "direction", "tf", "session", "setup_agent", "playbook",
        "consensus_score_pct", "raw_votes_23", "entry_price", "exit_price", "sl_price", "tp1_price", "tp2_price",
        "init_risk_pts", "delta_lots", "unit_qty", "margin_50x_usd", "pnl_pts", "mfe_pts", "mae_pts", "r_multiple",
        "spread_pts", "gross_pnl_usd", "delta_fee_usd", "net_pnl_usd", "equity_after", "hold_mins", "exit_reason", "is_oos",
    ]
    with open(OUT_CSV_CHAMP, "w", newline="", encoding="utf-8") as cf:
        w = csv.writer(cf); w.writerow(csv_cols)
        for tr in profiles[champ_pid]["trades"]:
            w.writerow([tr.get(col, "") for col in csv_cols])

    with open(OUT_CSV_ALL, "w", newline="", encoding="utf-8") as cf:
        w = csv.writer(cf); w.writerow(csv_cols)
        for pid in profile_order:
            for tr in profiles[pid]["trades"]:
                w.writerow([tr.get(col, "") for col in csv_cols])

    end_utc = str(B["df_act_index"][-1])
    wknd_cnt = sum(1 for d in all_cal_days if datetime.strptime(d, "%Y-%m-%d").weekday() >= 5)
    iter1_ref = {
        "name": "Cycle-7 Hybrid Reference ($5 Flat)",
        "trades": c7_s["trades"], "wins": c7_s["wins"], "losses": c7_s["losses"],
        "wr_pct": c7_s["wr_pct"], "pf": c7_s["pf"],
        "gross_pnl_usd": c7_s["gross_pnl_usd"], "delta_fee_total_usd": c7_s["delta_fee_total_usd"],
        "net_pnl_usd": c7_s["net_pnl_usd"], "end_equity": c7_s["end_equity"],
        "max_dd_pct": c7_s["max_dd_pct"], "max_dd_usd": c7_s["max_dd_usd"],
        "active_days": c7_s["active_days"],
        "equity_curve": [{"idx": pt["idx"], "date": pt["date"], "eq": pt["eq"]} for pt in profiles["C7_HYBRID_REF_FLAT5"]["equity_curve"]],
    }

    prof_cnt = sum(1 for p in profiles.values() if p["summary"]["net_pnl_usd"] > 0)
    oos_prof_cnt = sum(1 for p in profiles.values() if p["summary"]["oos_stats"]["net_pnl"] > 0)
    payload = {
        "data_meta": {
            "symbol": "XAUTUSD", "asset": "Port 5061 Cycle-8 Alpha Hybrid 1Y",
            "exchange": "Port 5061 Cycle-8 Alpha Hybrid 1Y (P13/P15/P16 + Deep Ratchet + Oct 8 Real MBP-10 L2)",
            "start_utc": "2025-12-03 00:00 UTC", "end_utc": end_utc,
            "bars_total": int(len(eval_slice_1y)), "total_1m_bars": int(len(eval_slice_1y)),
            "total_calendar_days": len(all_cal_days), "active_weekdays": n_wk, "weekend_days": wknd_cnt,
            "is_cutoff_utc": OOS_SPLIT_STR, "oos_cutoff": OOS_SPLIT_STR,
            "oos_range_label": f"PA OOS + Real-L2 ({OOS_SPLIT_STR}..{end_day_str})",
            "is_range_label": "In-Sample C8 PA+ML (2025-12-03..2026-09-30)",
            "real_l2_pct": round(sum(1 for t in p_c8_flat5 if t.get("has_real_l2")) / max(len(p_c8_flat5), 1) * 100.0, 1),
            "fee_label": "Live Spread + Slippage + 0.0118%/side Delta (18% GST Incl.) · Strict 1-Slot (0 Overlaps)",
            "leverage_cap": 50, "start_equity": START_EQUITY,
        },
        "next_candle_model_summary": ncp_summary,
        "root_cause_upgrades": root_cause_upgrades,
        "legacy_baseline": iter1_ref,
        "merge_forensics": merge_forensics,
        "sl_settings_benchmark": sl_benchmark,
        "grid_summary": {
            "total_combinations": len(profiles), "distinct_trajectories": len(profiles),
            "profitable_combinations": prof_cnt, "profitable_pct": round(100.0 * prof_cnt / max(len(profiles), 1), 1),
            "oos_positive_combinations": oos_prof_cnt,
            "by_lifecycle": by_lc_grid, "by_roster": by_lc_grid, "by_timeframes": by_tf_grid,
        },
        "top_100_combinations": top_combos,
        "floor_16_agents_telemetry": floor_agents,
        "specialists_matrix": spec_matrix,
        "day_session_router": router,
        "default_profile": champ_pid,
        "profile_order": profile_order,
        "merged_profile_order": merged_order,
        "individual_profile_order": individual_order,
        "profiles": profiles,
        "candles_15m": c_15m,
        "candles_5m": c_5m,
    }

    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(payload, f)
    print(f"[5/6] Saved JSON & CSVs -> {os.path.basename(OUT_JSON)}")

    html_mb = render_c8_html(payload, OUT_HTML)
    print(f"[6/6] Rendered 7-Tab Cycle-8 Alpha Hybrid HTML Report ({html_mb:.2f} MB) in {time.time()-t0:.2f}s -> {os.path.basename(OUT_HTML)}")

    if _ORIG_EDGE_BYTES is not None and os.path.exists(ORIG_EDGE_PATH):
        assert open(ORIG_EDGE_PATH, "rb").read() == _ORIG_EDGE_BYTES, "Original Agent Brain touched!"


if __name__ == "__main__":
    main()
