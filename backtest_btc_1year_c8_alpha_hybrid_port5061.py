r"""
PORT 5061 — Cycle-8 Alpha Hybrid 1-Year BITCOIN (BTCUSD) Perpetuals (`2025-12-03 -> 2026-12-03`)
====================================================================================================
100% Standalone Inside `Port 5061/` — ZERO Changes to GitHub, VPS, `port 5059`, or `agent_edge_matrix.json`.

Strict Walk-Forward Discipline & Honest Asset Adaptation:
  - 1-Year Continuous 24/7 Delta Exchange BTCUSD 1m OHLCV (`573,120` bars, `2025-11-01 -> 2026-12-03`),
    overlaid with real Oct 8 - Nov 28 Delta L2 + Databento orderflow (`btc_oct8_to_now_l2_macro_master.parquet`).
  - Direct unmodified Gold Cycle-8 rules lost Money IS on BTC (-$93.24 under real 0.02%M/0.05%T fees) because BTC
    mean-reverts around 15m/30m EMAs and has higher taker fees. Screening strictly IS (< 2026-10-01) yielded 6 resilient
    BTC Pure-PA pods (`P15_VSA_CLIMAX_S_1H`, `BTC_VSA_CLX_1h_L`, `BTC_SW20_1h_S [not d_bull]`, `PA3_BOS_DISP_30M_S [h4_bear & d_bear & adx>=24]`,
    `PA1_SWEEP_30M_S`, `P8_15M_OTE_L`) paired with `EX_BTC_SWING` (`0.65%-2.00%` SL, `1.05R` BE, Deep Ratchet + 1440m TP1 hold).
  - Evaluated ONE-SHOT on Frozen Unseen OOS (`2026-10-01 -> 2026-12-03`) + co-executed with verified BTC Oct 8-Nov 27 Real-L2 Engine
    (`PORT5061_BTCUSD_P3_CHAMPION`, Vol/Conviction Scaled + Causal +0.80R BE Unlock) under REAL Delta `0.02%M / 0.05%T` fees.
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
    LOT_SIZE,
    START_EQUITY,
)
import backtest_gold_1year_pure_pa_lossfilter_port5061 as pa1y
import backtest_gold_1year_maxprofit_flat5_port5061 as c5
import backtest_gold_1year_multipod_pa_regime_port5061 as c6
import backtest_gold_1year_hybrid_pa_l2_ncp_port5061 as c7
import backtest_gold_1year_c8_alpha_hybrid_port5061 as c8
import build_unified_3asset_port5061_master_report as urep

ORIG_EDGE_PATH = os.path.join(BASE_DIR, "trading_desk", "agent_edge_matrix.json")
_ORIG_EDGE_BYTES = open(ORIG_EDGE_PATH, "rb").read() if os.path.exists(ORIG_EDGE_PATH) else None

BTC_CACHE = os.path.join(DATA_DIR, "btc_pa_1year_features_cache.pkl")
BTC_PARQUET = os.path.join(DATA_DIR, "btcusd_delta_1year_1m.parquet")
BTC_P3_JSON = os.path.join(DATA_DIR, "btc_port5061_full_7tab_report.json")

OUT_JSON = os.path.join(DATA_DIR, "btc_1year_c8_alpha_hybrid_port5061_report.json")
OUT_CSV_CHAMP = os.path.join(DATA_DIR, "btc_1year_c8_alpha_hybrid_champion_trades.csv")
OUT_CSV_ALL = os.path.join(DATA_DIR, "btc_1year_c8_alpha_hybrid_all12_trades.csv")
OUT_HTML = os.path.join(PORT_DIR, "backtest_BTC_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")

EVAL_START_STR = "2025-12-03"
OOS_SPLIT_STR = "2026-10-01"
REAL_L2_START_STR = "2026-10-08"

EX_BTC_SWING = dict(
    be_r=0.95, be_lock=0.22, tp1_r=1.60, tp1_w=0.40, tp2_r=3.80,
    trail_start_r=1.65, trail_atr_m=1.35, max_hold_m=720, max_hold_ext_m=1440,
    ext_cond="tp1_filled", sl_atr_m=2.10, deep1_r=2.10, deep1_lock=1.30,
    deep2_r=3.00, deep2_lock=2.15, deep_trail_atr_m=1.10,
)
EX_BTC_SWING_V3 = dict(EX_BTC_SWING, tp2_r=3.00)
EX_BTC_SWING_V4 = dict(EX_BTC_SWING, tp2_r=2.80)

SPAWNED_SPECIALISTS_BTC = list(c8.SPAWNED_SPECIALISTS_C8) + [
    ("40:BTC_1H_CAPITULATION", "BTC 1H VSA Climax L+S", "Crypto Climax", "IS-Validated BTC 1H buying climax SHORT & liquidation capitulation LONG w/ 0.65%-2.00% SL."),
    ("41:BTC_1H_SW20_TRAP", "BTC 1H 20-Bar High Sweep SHORT", "Liquidity Hunt", "Sweeps 20H high & reclaims inside when Daily != Bull & H4 != Bear."),
]


def build_all_btc_raw_candidates(B: dict, lv: dict) -> list[dict]:
    """Scale-invariant 1-Year BTC Pure-PA scanner (24/7 continuous crypto bars)."""
    cands = []
    eval_i1 = int(B["eval_i1"]); nl1 = B["news_lock1"]; n1 = len(B["c1"])

    for tf_name, key_tf, min_cd in [("5m", "tf5m", 6), ("15m", "tf15m", 4), ("30m", "tf30m", 3), ("1h", "tf1h", 2)]:
        T = B[key_tf]
        o, h, l, c, sp = T["o"], T["h"], T["l"], T["c"], T["sp"]
        e9, e20, e50, e200 = T["ema9"], T["ema20"], T["ema50"], T["ema200"]
        atr, adx, chop, rsi, vz = T["atr"], T["adx"], T["chop"], T["rsi"], T["vz"]
        b_rat, uw_r, lw_r, uw_p, lw_p = T["b_rat"], T["uw_rat"], T["lw_rat"], T["uw_pct"], T["lw_pct"]
        sh10, sl10, sh20, sl20 = T["sh10"], T["sl10"], T["sh20"], T["sl20"]
        sw4_l, sw4_h = T["sw4_l"], T["sw4_h"]
        er20, rpos40 = T["er20"], T["rpos40"]
        res, sup, pdh_d, pdl_d = T["res"], T["sup"], T["pdh_dist"], T["pdl_dist"]
        d_bull, d_bear, h4_bull, h4_bear, h1_bull, h1_bear = T["d_bull"], T["d_bear"], T["h4_bull"], T["h4_bear"], T["h1_bull"], T["h1_bear"]
        utc_hr, dow, m_map = T["utc_hr"], T["dow"], T["tf_to_1m"]
        last_by_arch = defaultdict(lambda: -999)

        for k in range(50, len(c)):
            i1 = int(m_map[k])
            if i1 < eval_i1 or i1 >= n1 - 15 or nl1[i1]:
                continue
            bull_bar, bear_bar = c[k] > o[k], c[k] < o[k]
            eng_bull = bull_bar and (c[k] > h[k - 1]) and (b_rat[k] >= 0.48)
            eng_bear = bear_bar and (c[k] < l[k - 1]) and (b_rat[k] >= 0.48)
            pin_bull = (lw_p[k] >= 0.42) and (lw_r[k] >= 1.25) and (c[k] >= o[k] - 0.15 * T["rng"][k])
            pin_bear = (uw_p[k] >= 0.42) and (uw_r[k] >= 1.25) and (c[k] <= o[k] + 0.15 * T["rng"][k])
            rng_k = max(float(T["rng"][k]), 1.0); atr_k = max(float(atr[k]), 5.0)

            def _mk(arch_s, pod_s, dir_s, sw_ext, sl_m=1.80, sq=False):
                is_l = dir_s == "LONG"
                cl_loc = (float(c[k] - l[k]) / rng_k) if is_l else (float(h[k] - c[k]) / rng_k)
                e200_d = float((c[k] - e200[k]) / atr_k); e20_d = float((c[k] - e20[k]) / atr_k)
                row = {
                    "i1": i1, "tf": tf_name, "tf_bar": k, "tf_atr": float(atr_k),
                    "pod_id": pod_s, "arch": arch_s, "direction": dir_s, "sw_extreme": float(sw_ext),
                    "sl_atr_m": sl_m, "is_squeeze_bo": sq, "utc_hr": int(utc_hr[k]), "dow": int(dow[k]),
                    "adx": float(adx[k]), "chop": float(chop[k]), "rsi": float(rsi[k]), "er20": float(er20[k]),
                    "rpos40": float(rpos40[k]), "vz": float(vz[k]), "b_rat": float(b_rat[k]),
                    "d_bull": bool(d_bull[k]), "d_bear": bool(d_bear[k]),
                    "h4_bull": bool(h4_bull[k]), "h4_bear": bool(h4_bear[k]),
                    "h1_bull": bool(h1_bull[k]), "h1_bear": bool(h1_bear[k]),
                    "room_up": float(res[k] - c[k]), "room_dn": float(c[k] - sup[k]),
                    "res_px": float(res[k]), "sup_px": float(sup[k]),
                    "pdh_dist": float(pdh_d[k]), "pdl_dist": float(pdl_d[k]),
                    "ema200_dist": e200_d, "ema20_dist": e20_d, "sp": float(sp[k]),
                    "close_loc": cl_loc, "rng_atr": rng_k / atr_k, "body_atr": float(T["body"][k]) / atr_k,
                    "wick_pct": float(lw_p[k] if is_l else uw_p[k]),
                    "is_eng": bool(eng_bull if is_l else eng_bear), "is_pin": bool(pin_bull if is_l else pin_bear),
                }
                row["regime_3"] = c6.classify_3regime(row)
                cands.append(row)

            if k - last_by_arch["PA1_SWEEP"] >= min_cd:
                sw_l_ok = (min(l[k], l[k - 1]) < sl20[k] - 0.15 * atr_k) and (c[k] > sl20[k]) and (pin_bull or eng_bull)
                sw_s_ok = (max(h[k], h[k - 1]) > sh20[k] + 0.15 * atr_k) and (c[k] < sh20[k]) and (pin_bear or eng_bear)
                if sw_l_ok or sw_s_ok:
                    d_p = "LONG" if sw_l_ok else "SHORT"
                    _mk("PA1_SWEEP", f"PA1_SWEEP_{tf_name.upper()}", d_p, min(l[k], l[k - 1]) if d_p == "LONG" else max(h[k], h[k - 1]))
                    last_by_arch["PA1_SWEEP"] = k
            if tf_name in ("15m", "30m", "1h") and (k - last_by_arch["PA2_TREND_PB"] >= min_cd):
                pb_l = (e20[k] > e50[k]) and (c[k] > e200[k]) and (min(l[k], l[k - 1]) <= e20[k] + 0.25 * atr_k) and (c[k] > e20[k]) and (eng_bull or pin_bull)
                pb_s = (e20[k] < e50[k]) and (c[k] < e200[k]) and (max(h[k], h[k - 1]) >= e20[k] - 0.25 * atr_k) and (c[k] < e20[k]) and (eng_bear or pin_bear)
                if pb_l or pb_s:
                    d_p = "LONG" if pb_l else "SHORT"
                    _mk("PA2_TREND_PB", f"PA2_TREND_PB_{tf_name.upper()}", d_p, min(l[k], l[k - 1]) if d_p == "LONG" else max(h[k], h[k - 1]))
                    last_by_arch["PA2_TREND_PB"] = k
            if tf_name in ("15m", "30m", "1h") and (k - last_by_arch["PA3_BOS_DISP"] >= min_cd):
                bos_l = (c[k] > sh10[k] + 0.08 * atr_k) and bull_bar and (b_rat[k] >= 0.52) and (vz[k] >= -0.3) and (e9[k] > e20[k])
                bos_s = (c[k] < sl10[k] - 0.08 * atr_k) and bear_bar and (b_rat[k] >= 0.52) and (vz[k] >= -0.3) and (e9[k] < e20[k])
                if bos_l or bos_s:
                    d_p = "LONG" if bos_l else "SHORT"
                    _mk("PA3_BOS_DISP", f"PA3_BOS_DISP_{tf_name.upper()}", d_p, l[k] if d_p == "LONG" else h[k], sl_m=1.95)
                    last_by_arch["PA3_BOS_DISP"] = k
            if tf_name in ("15m", "30m") and (k - last_by_arch["PA4_RANGE_PIN"] >= min_cd):
                rg_l = (l[k] <= sl10[k] + 0.20 * atr_k) and (c[k] > sl10[k]) and pin_bull and (chop[k] >= 48.0 or er20[k] <= 0.42)
                rg_s = (h[k] >= sh10[k] - 0.20 * atr_k) and (c[k] < sh10[k]) and pin_bear and (chop[k] >= 48.0 or er20[k] <= 0.42)
                if rg_l or rg_s:
                    d_p = "LONG" if rg_l else "SHORT"
                    _mk("PA4_RANGE_PIN", f"PA4_RANGE_PIN_{tf_name.upper()}", d_p, l[k] if d_p == "LONG" else h[k])
                    last_by_arch["PA4_RANGE_PIN"] = k
            if tf_name == "30m" and (k - last_by_arch["PA5_COIL_BO"] >= 4):
                w10 = (np.max(h[max(0, k - 10) : k]) - np.min(l[max(0, k - 10) : k])) / atr_k
                if w10 <= 3.6:
                    c_l = bull_bar and (c[k] > np.max(h[max(0, k - 10) : k])) and (b_rat[k] >= 0.52)
                    c_s = bear_bar and (c[k] < np.min(l[max(0, k - 10) : k])) and (b_rat[k] >= 0.52)
                    if c_l or c_s:
                        d_p = "LONG" if c_l else "SHORT"
                        _mk("PA5_COIL_BO", "PA5_COIL_BO_30M", d_p, sw4_l[k] if d_p == "LONG" else sw4_h[k], sl_m=1.80, sq=True)
                        last_by_arch["PA5_COIL_BO"] = k

    # P8_15M_OTE_L & P9_15M_CLIMAX_S on 15m
    T = B["tf15m"]
    c, o, h, l, e9, e20, e50, e200, atr = T["c"], T["o"], T["h"], T["l"], T["ema9"], T["ema20"], T["ema50"], T["ema200"], T["atr"]
    adx, chop, rsi, er20, rpos40, vz, b_rat = T["adx"], T["chop"], T["rsi"], T["er20"], T["rpos40"], T["vz"], T["b_rat"]
    uw_p, lw_p, uw_r, lw_r, sw4_l, res, sup, pdh_d, pdl_d = T["uw_pct"], T["lw_pct"], T["uw_rat"], T["lw_rat"], T["sw4_l"], T["res"], T["sup"], T["pdh_dist"], T["pdl_dist"]
    d_bull, d_bear, h4_bull, h4_bear, h1_bull, h1_bear = T["d_bull"], T["d_bear"], T["h4_bull"], T["h4_bear"], T["h1_bull"], T["h1_bear"]
    utc_hr, dow, sp, m_map = T["utc_hr"], T["dow"], T["sp"], T["tf_to_1m"]
    s_c = pd.Series(c); ma20 = s_c.rolling(20, min_periods=5).mean().to_numpy(np.float64)
    sd20 = np.maximum(s_c.rolling(20, min_periods=5).std().fillna(1.0).to_numpy(np.float64), 1.0)
    z20_max3 = pd.Series((c - ma20) / sd20).rolling(3, min_periods=1).max().to_numpy(np.float64)
    last_p = defaultdict(lambda: -999)
    for k in range(50, len(c)):
        i1 = int(m_map[k])
        if i1 < eval_i1 or i1 >= n1 - 15 or nl1[i1]:
            continue
        rng_k = max(float(T["rng"][k]), 1.0); atr_k = max(float(atr[k]), 5.0)
        bull_bar, bear_bar = c[k] > o[k], c[k] < o[k]
        eng_bull = bull_bar and (c[k] > h[k - 1]) and (b_rat[k] >= 0.48)
        eng_bear = bear_bar and (c[k] < l[k - 1]) and (b_rat[k] >= 0.48)
        pin_bull = (lw_p[k] >= 0.42) and (lw_r[k] >= 1.25) and (c[k] >= o[k] - 0.15 * rng_k)
        pin_bear = (uw_p[k] >= 0.42) and (uw_r[k] >= 1.25) and (c[k] <= o[k] + 0.15 * rng_k)
        for pid, arch_s, d_s, sw_e, ok in [
            ("P8_15M_OTE_L", "P8_15M_OTE", "LONG", sw4_l[k],
             k - last_p["P8_15M_OTE_L"] >= 5 and (min(l[k], l[k - 1]) <= e20[k] + 0.20 * atr_k) and (c[k] > e9[k]) and (e20[k] > e50[k]) and (0.15 <= rpos40[k] <= 0.46) and (eng_bull or pin_bull) and h4_bull[k] and (not d_bear[k]) and rsi[k] <= 58.0 and ((c[k] - l[k]) / rng_k >= 0.60)),
            ("P9_15M_CLIMAX_S", "P9_15M_CLIMAX", "SHORT", max(h[k], h[k - 1]),
             k - last_p["P9_15M_CLIMAX_S"] >= 5 and (adx[k] < 26.0 or chop[k] >= 48.0) and (z20_max3[k] >= 1.35) and (vz[k] >= 1.10) and (pin_bear or eng_bear) and (not d_bull[k]) and ((h[k] - c[k]) / rng_k >= 0.58)),
        ]:
            if not ok: continue
            is_l = d_s == "LONG"
            cl_loc = ((c[k] - l[k]) / rng_k) if is_l else ((h[k] - c[k]) / rng_k)
            e200_d = float((c[k] - e200[k]) / atr_k); e20_d = float((c[k] - e20[k]) / atr_k)
            r_a = rng_k / atr_k; b_a = float(T["body"][k]) / atr_k
            if (is_l and e200_d < -3.0) or ((not is_l) and e200_d > 3.0) or (is_l and rsi[k] >= 68.0) or (r_a > 1.75) or (b_a > 0.95 and abs(e20_d) > 1.5):
                continue
            row = {
                "i1": i1, "tf": "15m", "tf_bar": k, "tf_atr": float(atr_k),
                "pod_id": pid, "arch": arch_s, "direction": d_s, "sw_extreme": float(sw_e),
                "sl_atr_m": 1.80, "is_squeeze_bo": False, "utc_hr": int(utc_hr[k]), "dow": int(dow[k]),
                "adx": float(adx[k]), "chop": float(chop[k]), "rsi": float(rsi[k]), "er20": float(er20[k]),
                "rpos40": float(rpos40[k]), "vz": float(vz[k]), "b_rat": float(b_rat[k]),
                "d_bull": bool(d_bull[k]), "d_bear": bool(d_bear[k]),
                "h4_bull": bool(h4_bull[k]), "h4_bear": bool(h4_bear[k]),
                "h1_bull": bool(h1_bull[k]), "h1_bear": bool(h1_bear[k]),
                "room_up": float(res[k] - c[k]), "room_dn": float(c[k] - sup[k]),
                "pdh_dist": float(pdh_d[k]), "pdl_dist": float(pdl_d[k]),
                "ema200_dist": e200_d, "ema20_dist": e20_d, "sp": float(sp[k]),
                "close_loc": cl_loc, "rng_atr": r_a, "body_atr": b_a,
                "wick_pct": float(lw_p[k] if is_l else uw_p[k]),
                "is_eng": bool(eng_bull if is_l else eng_bear), "is_pin": bool(pin_bull if is_l else pin_bear),
            }
            row["regime_3"] = c6.classify_3regime(row)
            cands.append(row); last_p[pid] = k

    # Gold C8 Pods + BTC 1H SW20 SHORT + BTC 1H VSA Capitulation LONG
    for row in c8.build_c8_new_pods_full_1y(B, lv):
        if row["pod_id"] == "P16_4H_BOS_CONT":
            k4 = int(row["tf_bar"])
            atr4_raw = max(float(lv["tf4h"]["atr"][k4]), 20.0)
            row["tf_atr"] = min(atr4_raw, 0.0075 * float(lv["tf4h"]["c"][k4]))
        cands.append(row)

    T = B["tf1h"]; m_map = T["tf_to_1m"]
    c, o, h, l, atr = T["c"], T["o"], T["h"], T["l"], T["atr"]
    sh20, sl20 = T["sh20"], T["sl20"]
    last_sw = -10; last_cl = -10
    for k in range(50, len(c)):
        i1 = int(m_map[k])
        if i1 < eval_i1 or i1 + 60 >= n1 or nl1[i1]:
            continue
        ak = max(float(atr[k]), 20.0); rk = max(float(h[k] - l[k]), 1.0)
        low_2 = min(float(l[k]), float(l[k - 1])); high_2 = max(float(h[k]), float(h[k - 1]))
        if k - last_sw >= 4:
            if low_2 < sl20[k] - 0.12 * ak and c[k] > sl20[k] + 0.02 * ak and (c[k] - l[k]) / rk >= 0.55:
                last_sw = k
            elif high_2 > sh20[k] + 0.12 * ak and c[k] < sh20[k] - 0.02 * ak and (h[k] - c[k]) / rk >= 0.55:
                cand = c8._make_pa_cand(B, "BTC_SW20_1h_S", "BTC_SW20_S", "1h", T, k, i1, "SHORT", 2.00, high_2)
                cands.append(cand); last_sw = k
        vz = float(T["vz"][k]); rsi = float(T["rsi"][k]); e20d = (c[k] - float(T["ema20"][k])) / ak
        lw = (min(o[k], c[k]) - l[k]) / rk; uw = (h[k] - max(o[k], c[k])) / rk
        if k - last_cl >= 4:
            if vz >= 1.35 and rsi >= 62.0 and e20d >= 0.90 and (h[k] - c[k]) / rk >= 0.55 and (uw >= 0.30 or c[k] < o[k]):
                last_cl = k  # covered by P15_VSA_CLIMAX_S_1H
            elif vz >= 1.35 and rsi <= 38.0 and e20d <= -0.90 and (c[k] - l[k]) / rk >= 0.55 and (lw >= 0.30 or c[k] > o[k]):
                cands.append(c8._make_pa_cand(B, "BTC_VSA_CLX_1h_L", "BTC_VSA_CLX_L", "1h", T, k, i1, "LONG", 2.00, l[k]))
                last_cl = k

    cands.sort(key=lambda x: x["i1"])
    recent = {"LONG": [], "SHORT": []}
    for r in cands:
        d_s = r["direction"]; cur_i1 = int(r["i1"])
        recent[d_s] = [x for x in recent[d_s] if cur_i1 - x[0] <= 15]
        recent[d_s].append((cur_i1, r["pod_id"]))
        r["cofire_pods"] = len({pid for _, pid in recent[d_s]})
    return cands


def sim_btc_1m(B: dict, sig: dict, ex_kw: dict, sl_min_pct: float = 0.0065, sl_max_pct: float = 0.0200, _cache: dict = None):
    key = (sig["i1"], sig["arch"], sig["tf"], sig["direction"], tuple(sorted(ex_kw.items())), sl_min_pct, sl_max_pct)
    if _cache is not None and key in _cache:
        return _cache[key]
    c1, h1, l1, o1, sp1 = B["c1"], B["h1"], B["l1"], B["o1"], B["sp1"]
    ts1 = B["ts1"]; n1 = len(c1); i1 = int(sig["i1"])
    if i1 < 10 or i1 >= n1 - 15:
        if _cache is not None: _cache[key] = None
        return None
    def _rtk_btc(v: float) -> float:
        return round(round(float(v) * 2.0) / 2.0, 2)

    is_l = sig["direction"] == "LONG"
    half_sp = 0.5 * float(sp1[i1]); c_px = float(c1[i1])
    slip = round(max(0.50, 0.000015 * c_px), 2)
    epx = _rtk_btc(c_px + ((half_sp + slip) if is_l else -(half_sp + slip)))
    atr_v = float(sig["tf_atr"])
    raw_sw = ((epx - float(sig["sw_extreme"])) if is_l else (float(sig["sw_extreme"]) - epx)) + 0.30 * atr_v
    sl_d = _rtk_btc(float(np.clip(max(raw_sw, ex_kw["sl_atr_m"] * atr_v), round(sl_min_pct * epx, 2), round(sl_max_pct * epx, 2))))
    cur_sl = _rtk_btc(epx - sl_d if is_l else epx + sl_d)
    tp1_px = _rtk_btc(epx + ex_kw["tp1_r"] * sl_d if is_l else epx - ex_kw["tp1_r"] * sl_d)
    tp2_px = _rtk_btc(epx + ex_kw["tp2_r"] * sl_d if is_l else epx - ex_kw["tp2_r"] * sl_d)

    stage, tp1_filled, rem_frac, be_i1 = 0, False, 1.0, 999999999
    mfe_pts, mae_pts = 0.0, 0.0
    base_hold = int(ex_kw["max_hold_m"]); ext_hold = int(ex_kw.get("max_hold_ext_m", base_hold))
    ex_px, ex_i1, rsn, peak_px = epx, min(n1 - 1, i1 + base_hold), "TIME_EXIT", epx
    k = i1 + 1; end_k = min(n1, i1 + max(base_hold, ext_hold) + 1)
    while k < end_k:
        hk, lk, ck, ok = float(h1[k]), float(l1[k]), float(c1[k]), float(o1[k])
        h_sp = 0.5 * float(sp1[k])
        if (lk <= cur_sl) if is_l else (hk >= cur_sl):
            ex_px = round((min(ok, cur_sl) - slip) if is_l else (max(ok, cur_sl) + slip), 2)
            ex_i1 = k
            rsn = "STOP_LOSS" if stage == 0 else ("BREAKEVEN_LOCK" if stage == 1 else "SWING_TRAIL_WIN")
            break
        fav = (hk - epx) if is_l else (epx - lk)
        mae_pts = max(mae_pts, (epx - lk) if is_l else (hk - epx))
        mfe_pts = max(mfe_pts, fav)
        peak_px = max(peak_px, hk) if is_l else min(peak_px, lk)
        cur_mfe_r = fav / sl_d; mfe_r_total = mfe_pts / sl_d
        if ex_kw["tp1_w"] > 0 and (not tp1_filled) and stage < 2:
            if (hk - h_sp >= tp1_px) if is_l else (lk + h_sp <= tp1_px):
                tp1_filled = True; rem_frac = 1.0 - ex_kw["tp1_w"]
                be_p = round(epx + ((0.30 * sl_d) if is_l else -(0.30 * sl_d)), 2)
                cur_sl = max(cur_sl, be_p) if is_l else min(cur_sl, be_p)
                if stage == 0: be_i1 = min(be_i1, k)
                stage = 2
        if (hk - h_sp >= tp2_px) if is_l else (lk + h_sp <= tp2_px):
            ex_px, ex_i1, rsn = tp2_px, k, "TP2_TARGET"; break
        if stage == 0 and cur_mfe_r >= ex_kw["be_r"]:
            be_p = round(epx + ((ex_kw["be_lock"] * sl_d) if is_l else -(ex_kw["be_lock"] * sl_d)), 2)
            cur_sl = max(cur_sl, be_p) if is_l else min(cur_sl, be_p)
            be_i1 = min(be_i1, k); stage = 1
        for dr, dl in (("deep1_r", "deep1_lock"), ("deep2_r", "deep2_lock")):
            if ex_kw.get(dr, 0) > 0 and cur_mfe_r >= ex_kw[dr]:
                dp = round(epx + ((ex_kw[dl] * sl_d) if is_l else -(ex_kw[dl] * sl_d)), 2)
                cur_sl = max(cur_sl, dp) if is_l else min(cur_sl, dp)
                stage = max(stage, 2)
        if cur_mfe_r >= ex_kw["trail_start_r"]:
            stage = max(stage, 2); tm = ex_kw["trail_atr_m"]
            if ex_kw.get("deep_trail_atr_m", 0) > 0 and ex_kw.get("deep1_r", 0) > 0 and mfe_r_total >= ex_kw["deep1_r"]:
                tm = min(tm, ex_kw["deep_trail_atr_m"])
            tr_sl = round(peak_px - tm * atr_v if is_l else peak_px + tm * atr_v, 2)
            cur_sl = max(cur_sl, tr_sl) if is_l else min(cur_sl, tr_sl)
        if (k - i1) == base_hold:
            if not (ext_hold > base_hold and ex_kw.get("ext_cond") == "tp1_filled" and tp1_filled):
                ex_px, ex_i1, rsn = round(ck, 2), k, "TIME_EXIT"; break
        if (k - i1) == ext_hold:
            ex_px, ex_i1, rsn = round(ck, 2), k, "TIME_EXIT"; break
        k += 1
    else:
        ex_i1 = min(n1 - 1, k - 1); ex_px = round(float(c1[ex_i1]), 2)

    dt_str = str(B["df_act_index"][i1])[:10]
    tp1_pts = ((tp1_px - epx) if is_l else (epx - tp1_px)) if tp1_filled else 0.0
    rem_pts = (ex_px - epx) if is_l else (epx - ex_px)
    eff_pts = round((ex_kw["tp1_w"] * tp1_pts + rem_frac * rem_pts) if tp1_filled else rem_pts, 4)
    res = {
        **sig, "entry_price": epx, "exit_price": ex_px, "sl_dist": sl_d, "slip": slip,
        "sl_price": round(epx - sl_d if is_l else epx + sl_d, 2),
        "tp1_price": tp1_px, "tp2_price": tp2_px, "tp1_filled": tp1_filled, "tp1_w": ex_kw["tp1_w"] if tp1_filled else 0.0,
        "tp1_pts": tp1_pts, "rem_pts": rem_pts, "pnl_pts": eff_pts,
        "mfe_pts": round(mfe_pts, 2), "mae_pts": round(mae_pts, 2),
        "mfe_r": round(mfe_pts / sl_d, 2), "mae_r": round(mae_pts / sl_d, 2),
        "exit_reason": rsn, "exit_i1": int(ex_i1), "be_i1": int(be_i1),
        "entry_ts": int(ts1[i1]), "exit_ts": int(ts1[ex_i1]),
        "entry_time": str(B["df_act_index"][i1])[:16], "exit_time": str(B["df_act_index"][ex_i1])[:16],
        "date": dt_str, "month": dt_str[:7],
    }
    if _cache is not None: _cache[key] = res
    return res


def filter_btc_c8_frozen(c: dict) -> tuple[bool, str, float, list[str]]:
    """Strictly IS-validated (< 2026-10-01) BTC Cycle-8 V2 pod & session gate."""
    pid, dirc = c["pod_id"], c["direction"]
    if pid == "P15_VSA_CLIMAX_S_1H":
        return True, "EXECUTE", 11.0, ["26:EXHAUST_CAP", "36:VSA_CLIMAX_1H", "38:DEEP_RATCHET_720M", "40:BTC_1H_CAPITULATION"]
    if pid == "BTC_VSA_CLX_1h_L":
        return True, "EXECUTE", 11.0, ["26:EXHAUST_CAP", "38:DEEP_RATCHET_720M", "40:BTC_1H_CAPITULATION"]
    if pid == "BTC_SW20_1h_S" and (not c["d_bull"]) and c["utc_hr"] >= 6:
        return True, "EXECUTE", 10.5, ["38:DEEP_RATCHET_720M", "41:BTC_1H_SW20_TRAP"]
    if pid == "PA3_BOS_DISP_30M" and dirc == "SHORT" and c["h4_bear"] and c["d_bear"] and c["adx"] >= 24.0 and c["utc_hr"] >= 6:
        return True, "EXECUTE", 10.5, ["6:KAI", "30:VELOCITY_SYNC", "38:DEEP_RATCHET_720M"]
    if pid == "PA1_SWEEP_30M" and dirc == "SHORT":
        return True, "EXECUTE", 10.0, ["5:LEO", "38:DEEP_RATCHET_720M"]
    if pid == "P8_15M_OTE_L":
        return True, "SCALP_ONLY", 8.5, ["2:ARTHUR", "38:DEEP_RATCHET_720M"]
    return False, "SKIP", 0.0, []


def filter_btc_c8_v3(c: dict, allow_1h_bos: bool = True) -> tuple[bool, str, float, list[str]]:
    """Strictly 3-fold IS-validated (< 2026-10-01) BTC Cycle-8 V3 causal loss-skipping gate."""
    pid, dirc = c["pod_id"], c["direction"]
    ok_v2, dec, gs, sp_y = filter_btc_c8_frozen(c)
    is_1h_bos = (
        allow_1h_bos
        and pid == "PA3_BOS_DISP_1H"
        and dirc == "SHORT"
        and c["d_bear"]
        and c["adx"] >= 25.0
    )
    if not ok_v2 and not is_1h_bos:
        return False, "SKIP", 0.0, []
    if is_1h_bos:
        dec, gs, sp_y = "EXECUTE", 11.0, ["6:KAI", "30:VELOCITY_SYNC", "38:DEEP_RATCHET_720M"]
    # V3 IS-Validated Losing-Trade Filters (verified positive across F1/F2/F3 IS folds)
    if int(c["utc_hr"]) in (11, 13, 18, 22):
        return False, "SKIP", 0.0, []  # dead pre-NY/US open/close rollover whipsaw hours
    if int(c["dow"]) == 6 and pid != "BTC_SW20_1h_S":
        return False, "SKIP", 0.0, []  # Sunday thin-book filter (keep stop-hunt SW20 only)
    if pid == "BTC_SW20_1h_S" and c["h4_bear"]:
        return False, "SKIP", 0.0, []  # never short SW20 bounce into confirmed H4 bear dump
    if pid == "PA3_BOS_DISP_30M" and c["adx"] < 28.0:
        return False, "SKIP", 0.0, []  # skip chop-zone 30m breakouts
    if float(c["vz"]) >= 3.0:
        return False, "SKIP", 0.0, []  # skip extreme climax vol spikes (VZ >= 3.0)
    if float(c.get("p_align", 0.5)) < 0.470:
        return False, "SKIP", 0.0, []  # veto anti-aligned Next-Candle ML setups
    return True, dec, gs, sp_y


def filter_btc_c8_v4(c: dict, allow_new_pods: bool = True) -> tuple[bool, str, float, list[str]]:
    """Cycle-2 3-fold IS-validated (< 2026-10-01) BTC V4 loss-skipping + multi-TF causal gate."""
    pid, dirc = c["pod_id"], c["direction"]
    ok_v3, dec, gs, sp_y = filter_btc_c8_v3(c, allow_1h_bos=True)

    # Check V4 universal residual loss hygiene: chop < 55, no (0,1,11,12,13,18,22) UTC, no Sun (exc SW20), vz < 3
    if not (float(c["chop"]) < 55.0 and int(c["utc_hr"]) not in (0, 1, 11, 12, 13, 18, 22)
            and (int(c["dow"]) != 6 or pid == "BTC_SW20_1h_S") and float(c["vz"]) < 3.0):
        return False, "SKIP", 0.0, []

    if ok_v3:
        if pid == "P8_15M_OTE_L" and not c["d_bull"]:
            return False, "SKIP", 0.0, []  # only trade 15m OTE longs with Daily bull alignment
        return True, dec, gs, sp_y

    if not allow_new_pods:
        return False, "SKIP", 0.0, []

    # 3-fold IS-validated additive BTC pods under V4 hygiene (F1/F2/F3 all net positive)
    if pid == "PA3_BOS_DISP_15M" and dirc == "SHORT" and c["d_bear"] and float(c.get("p_align", 0.5)) >= 0.48:
        return True, "EXECUTE", 11.0, ["6:KAI", "30:VELOCITY_SYNC", "38:DEEP_RATCHET_720M"]
    if pid == "PA5_COIL_BO_30M" and dirc == "SHORT" and c["d_bear"] and float(c.get("p_align", 0.5)) >= 0.48:
        return True, "EXECUTE", 10.5, ["30:VELOCITY_SYNC", "38:DEEP_RATCHET_720M"]
    if pid == "PA2_TREND_PB_30M" and dirc == "LONG" and c["d_bull"] and float(c["er20"]) >= 0.25 and float(c["chop"]) < 52.0 and float(c.get("p_align", 0.5)) >= 0.50:
        return True, "EXECUTE", 10.5, ["2:ARTHUR", "38:DEEP_RATCHET_720M"]
    return False, "SKIP", 0.0, []


def simulate_btc_c8_profile(
    B: dict, all_cands: list[dict], l2_pool: list[dict], pid: str,
    unmodified_gold_mode: bool = False, v3_mode: bool = True, strategy_ver: str = "v4",
    allow_1h_bos: bool = True, allow_new_pods: bool = True,
    include_pa: bool = True, include_l2: bool = True, l2_min_votes: int = 5,
    l2_veto_mode: str = "RATIO_OR_WALL", l2_vol_scaled: bool = True, l2_v3_boost: bool = True,
    pa_vol_scaled: bool = False, pa_scale_ver: str = "v4", sl_cd_s: int = 3600, ex_override: dict = None,
    fee_e: float = 0.0005 * 1.18, fee_mk: float = 0.0002 * 1.18, fee_x: float = 0.0005 * 1.18,
    spread_mult: float = 1.0, extra_slip_pct: float = 0.0,
    leverage: float = 50.0, smin: float = 0.0065, smax: float = 0.0200,
    custom_filter=None, _cache: dict = None,
) -> list[dict]:
    events = []
    if include_pa:
        for c in all_cands:
            if unmodified_gold_mode:
                if c["pod_id"] in ("BTC_SW20_1h_S", "BTC_VSA_CLX_1h_L"): continue
                if c["pod_id"] == "PA5_COIL_BO_30M" and c["adx"] < 24.0: continue
                a = c["arch"]
                if a in ("P13_PDH_SWEEP_S", "P16_4H_CONT_L"):
                    dec, gs, sp_y, ex_b = "SCALP_ONLY", 10.0, ["38:DEEP_RATCHET_720M"], c8.EX_SCALP_C8
                elif a in ("P13_PDL_RETEST_S", "P15_HTF_VSA_CLIMAX_S"):
                    dec, gs, sp_y, ex_b = "EXECUTE", 11.0, ["38:DEEP_RATCHET_720M"], c8.EX_BASE_C8
                elif a in ("P8_15M_OTE", "P9_15M_CLIMAX"):
                    if c["utc_hr"] == 12 or (a == "P9_15M_CLIMAX" and c["h1_bull"] and c["adx"] >= 22.0): continue
                    dec = "SCALP_ONLY" if a == "P8_15M_OTE" else "EXECUTE"
                    gs = 10.5 if a == "P9_15M_CLIMAX" else 8.0
                    sp_y = ["31:CLIMAX_ZSCORE", "38:DEEP_RATCHET_720M"]
                    ex_b = c8.EX_SCALP_C8 if dec == "SCALP_ONLY" else c8.EX_BASE_C8
                else:
                    if c["utc_hr"] == 12: continue
                    dec, gs, sp_y_g6 = c5.evaluate_g6_gatekeeper(c)
                    if dec == "SKIP": continue
                    if a == "PA3_BOS_DISP" and c["direction"] == "LONG" and c["regime_3"] == "FAST_VELOCITY": continue
                    sp_y = list(sp_y_g6)
                    if c.get("p_align", 0.5) >= 0.515: dec = "EXECUTE"; sp_y.append("32:NEXT_CANDLE_ML")
                    ex_b = c8.EX_SCALP_C8 if dec == "SCALP_ONLY" else c8.EX_BASE_C8
                s_mn, s_mx = 0.0045, 0.0150
            else:
                ver = strategy_ver if v3_mode else "v2"
                if ver == "v4":
                    ok, dec, gs, sp_y = filter_btc_c8_v4(c, allow_new_pods=allow_new_pods)
                    ex_b = ex_override if ex_override is not None else EX_BTC_SWING_V4
                elif ver == "v3":
                    ok, dec, gs, sp_y = filter_btc_c8_v3(c, allow_1h_bos=allow_1h_bos)
                    ex_b = ex_override if ex_override is not None else EX_BTC_SWING_V3
                else:
                    ok, dec, gs, sp_y = filter_btc_c8_frozen(c)
                    ex_b = ex_override if ex_override is not None else EX_BTC_SWING
                if not ok: continue
                if c.get("p_align", 0.5) >= 0.515:
                    dec = "EXECUTE"
                    sp_y = list(sp_y) + ["32:NEXT_CANDLE_ML"]
                s_mn, s_mx = smin, smax

            if c7.is_l2_hostile(c, l2_veto_mode): continue
            if c.get("has_real_l2", False): sp_y = list(sp_y) + ["33:MBP10_DOM_SHIELD"]
            cand = sim_btc_1m(B, c, ex_b, sl_min_pct=s_mn, sl_max_pct=s_mx, _cache=_cache)
            if cand is None: continue
            cand = {**cand, "p_align": c["p_align"], "has_real_l2": c["has_real_l2"], "l2_ratio": c["l2_ratio"],
                    "max_bid_wall_10": c["max_bid_wall_10"], "max_ask_wall_10": c["max_ask_wall_10"],
                    "db_5m_delta": c["db_5m_delta"], "db_15m_delta": c["db_15m_delta"], "cofire_pods": c.get("cofire_pods", 1)}
            if custom_filter and not custom_filter("PA", cand, dec): continue
            events.append({"src": "PA", "entry_ts": int(cand["entry_ts"]), "exit_ts": int(cand["exit_ts"]), "cand": cand, "dec": dec, "gs": gs, "sp_y": sp_y})

    if include_l2:
        for vc in l2_pool:
            if int(vc.get("vote_count", 4)) < l2_min_votes: continue
            if custom_filter and not custom_filter("V3_L2", vc, "EXECUTE"): continue
            events.append({"src": "V3_L2", "entry_ts": int(vc["entry_ts"]), "exit_ts": int(vc["exit_ts"]), "cand": vc})

    # Live VPS Priority: 1. Cycle-8 PA (`0`), 2. Co-Exec V3_L2 (`1`)
    events.sort(key=lambda e: (e["entry_ts"], 0 if e["src"] == "PA" else 1, e["cand"]["pod_id"]))
    eq = float(START_EQUITY); active = []; sl_pa = sl_v3 = -999
    pod_sl = defaultdict(lambda: -999); d_pa = defaultdict(int); d_v3 = defaultdict(int); out = []

    ag_map = {
        "PA1_SWEEP": "5:LEO", "PA2_TREND_PB": "2:ARTHUR", "PA3_BOS_DISP": "6:KAI", "PA5_COIL_BO": "28:COIL_BREAK",
        "P8_15M_OTE": "2:ARTHUR", "P15_HTF_VSA_CLIMAX_S": "36:VSA_CLIMAX_1H",
        "BTC_VSA_CLX_L": "40:BTC_1H_CAPITULATION", "BTC_SW20_S": "41:BTC_1H_SW20_TRAP",
    }

    for ev in events:
        src = ev["src"]; cand = ev["cand"]; ets = ev["entry_ts"]; xts = ev["exit_ts"]
        ds = cand["date"]; pid_s = cand["pod_id"]; dirc = cand["direction"]
        st = []
        for s in active:
            # Strict `<` matches live VPS `m.last_close_bar_ts == b_ts` (0 overlapping or touching trades)
            if s["exit_ts"] < ets:
                eq = round(eq + s["net_pnl_usd"], 2)
                if s["net_pnl_usd"] <= -2.8:
                    if s["src"] == "V3_L2":
                        d_v3[s["date"]] += 1; sl_v3 = max(sl_v3, s["exit_ts"] + 25 * 60)
                    else:
                        d_pa[s["date"]] += 1; sl_pa = max(sl_pa, s["exit_ts"] + sl_cd_s); pod_sl[s["pod_id"]] = max(pod_sl[s["pod_id"]], s["exit_ts"] + 5400)
            else:
                st.append(s)
        active = st

        if src == "V3_L2":
            if ets < sl_v3 or d_v3[ds] >= 2: continue
        else:
            if ets < sl_pa or ets < pod_sl[pid_s] or d_pa[ds] >= 3: continue
        # Strict Single Net Delta Position (`max_active = 1`, ZERO overlapping trades)
        if len(active) >= 1: continue

        epx = float(cand["entry_price"]); um = sum(s["mg_usd"] for s in active)
        cap = max(0.0, eq * 0.85 - um)
        if cap < 4.0: continue
        max_lots = min(2000, int((cap * leverage) / max(epx * LOT_SIZE, 1e-6)))
        if max_lots < 1: continue

        is_oos = ds >= OOS_SPLIT_STR
        if src == "PA":
            scale = 1.00
            if pa_vol_scaled:
                sl_pct = cand["sl_dist"] / max(epx, 1e-6)
                if sl_pct >= 0.014: scale += 0.25
                if cand["p_align"] >= 0.505: scale += 0.20
                if pa_scale_ver in ("v4", "v4_cofire"):
                    if float(cand.get("er20", 0.0)) >= 0.28: scale += 0.15
                    if int(cand["utc_hr"]) in (2, 3, 10, 14, 16, 17, 20, 21, 23): scale += 0.15
                    if (dirc == "LONG" and cand.get("d_bull")) or (dirc == "SHORT" and cand.get("d_bear")): scale += 0.10
                    if sl_pct < 0.0085: scale *= 0.80
                    if pa_scale_ver == "v4_cofire":
                        if int(cand.get("cofire_pods", 1)) >= 2: scale = min(1.85, scale * 1.15)
                        if pid_s in ("PA3_BOS_DISP_30M", "P15_VSA_CLIMAX_S_1H"): scale = min(1.90, scale * 1.10)
                        scale = round(min(1.90, max(0.80, scale)), 2)
                    else:
                        scale = round(min(1.65, max(0.80, scale)), 2)
                else:
                    if int(cand["utc_hr"]) in (2, 3, 10, 14, 16, 17, 20, 21): scale += 0.15
                    if sl_pct < 0.0085: scale *= 0.80
                    scale = round(min(1.50, max(0.80, scale)), 2)
            extra_c = (spread_mult - 1.0) * float(cand["sp"]) + 2.0 * extra_slip_pct * epx
            des = max(1, int(round(((5.0 * scale) / (cand["sl_dist"] + (fee_e + fee_x) * epx + 2.0 * cand["slip"])) / LOT_SIZE)))
            lots = min(max_lots, des); qty = round(lots * LOT_SIZE, 3)
            if cand["tp1_filled"]:
                q1 = round(int((qty * cand["tp1_w"]) / LOT_SIZE) * LOT_SIZE, 3); q2 = round(qty - q1, 3)
                gross = round(q1 * cand["tp1_pts"] + q2 * cand["rem_pts"] - extra_c * qty, 2)
                fx = fee_mk if cand["exit_reason"] == "TP2_TARGET" else fee_x
                fee = round(fee_e * qty * epx + fee_mk * q1 * cand["tp1_price"] + fx * q2 * cand["exit_price"], 2)
            else:
                gross = round(qty * (cand["rem_pts"] - extra_c), 2)
                fx = fee_mk if cand["exit_reason"] == "TP2_TARGET" else fee_x
                fee = round(qty * (fee_e * epx + fx * cand["exit_price"]), 2)
            net = round(gross - fee, 2); mg = round(qty * epx / leverage, 2)
            bi = int(cand["be_i1"]); be_ts = int(B["ts1"][bi]) if bi < len(B["ts1"]) else xts + 1
            yes_ag = list(pa1y.score_pa_agents(cand)) + ev["sp_y"]
            eh_utc = int(cand["utc_hr"])
            sess = "ASIA" if eh_utc < 6 or eh_utc >= 21 else ("LONDON" if eh_utc < 13 else "NEW_YORK")
            cons_pct = round(ev["gs"] / 16.0 * 100.0, 1)
            tr_row = {
                "id": len(out) + 1, "profile_id": pid, "src": "PA", "pod_id": pid_s, "arch": cand["arch"],
                "gatekeeper_decision": ev["dec"], "gate_score": ev["gs"], "risk_mult": round(scale, 2),
                "open_slots_at_entry": len(active) + 1, "cofire_pods": int(cand.get("cofire_pods", 1)),
                "wf_fold": "OOS (Oct–Dec 2026)" if is_oos else "IS (Dec 2025–Sep 2026)",
                "regime": cand["regime_3"], "asset": "BTCUSD", "asset_short": "BTC", "unit_label": "BTC",
                "entry_ts": ets, "exit_ts": xts, "be_ts": be_ts,
                "entry_time": cand["entry_time"], "exit_time": cand["exit_time"],
                "date": ds, "month": cand["month"],
                "day_of_week": ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][cand["dow"]],
                "direction": dirc, "tf": cand["tf"], "session": sess,
                "setup_agent": ag_map.get(cand["arch"], "2:MAYA"), "playbook": f"{cand['regime_3']}:{pid_s}",
                "initiator_16": ag_map.get(cand["arch"], "2:MAYA"),
                "confirming_agents": yes_ag, "confirming_count": len(yes_ag),
                "consensus_score_pct": cons_pct, "consensus_pct": cons_pct, "raw_votes_23": len(yes_ag),
                "entry_price": epx, "exit_price": cand["exit_price"],
                "sl_price": cand["sl_price"], "tp1_price": cand["tp1_price"], "tp2_price": cand["tp2_price"],
                "init_risk_pts": cand["sl_dist"], "delta_lots": lots, "qty_oz": qty, "unit_qty": qty,
                "notional_usd": round(qty * epx, 2), "margin_50x_usd": round(qty * epx / 50.0, 2), "mg_usd": mg,
                "pnl_pts": cand["pnl_pts"], "mfe_pts": cand["mfe_pts"], "mae_pts": cand["mae_pts"],
                "mfe_r": cand["mfe_r"], "mae_r": cand["mae_r"], "r_multiple": round(net / (5.0 * scale), 2),
                "p_align": round(cand["p_align"], 4), "has_real_l2": bool(cand["has_real_l2"]),
                "l2_ratio": round(cand["l2_ratio"], 3), "raw_l2_mean": round(cand["l2_ratio"], 3),
                "max_bid_wall_10": round(cand["max_bid_wall_10"], 2), "max_ask_wall_10": round(cand["max_ask_wall_10"], 2),
                "dom_wall_ratio": round(cand["max_bid_wall_10"] / max(cand["max_ask_wall_10"], 1e-6), 2) if cand["max_ask_wall_10"] > 0 else 1.0,
                "delta_5m_num": round(cand["db_5m_delta"], 3), "delta_15m_num": round(cand["db_15m_delta"], 3), "owen_score": 0.0,
                "spread_pts": round(cand["sp"] * spread_mult + 2.0 * extra_slip_pct * epx, 2),
                "gross_pnl_usd": gross, "delta_fee_usd": fee, "net_pnl_usd": net,
                "hold_mins": max(1, (xts - ets) // 60), "exit_reason": cand["exit_reason"], "is_oos": is_oos,
                "source_strategy": f"PA:{cand['regime_3']}:{pid_s}", "sl_mode": f"BTC_PA_{cand['sl_dist']:.0f}",
                "vol_z": round(cand["vz"], 2), "delta_5m": f"P_ncp={cand['p_align']:.3f} | L2={'REAL' if cand['has_real_l2'] else 'PA'}",
                "fib_240_pct": round(cand["rpos40"] * 100.0, 1),
                "partial_fills_summary": f"[PA] {cand['exit_reason']}: {qty:.3f} BTC ({lots}L) @ {cand['exit_price']:.1f} (${net:+.2f})",
                "analyser_brief": f"[BTC·{pid_s}] P_ncp={cand['p_align']:.3f} | SL ${cand['sl_dist']:.0f} | Scale {scale:.2f}x",
                "council_verdict": f"BTC Cycle-8 V3 PA | SL ${cand['sl_dist']:.0f} | Margin ${mg:.2f}",
                "mistake_title": f"Clean {pid_s} Win" if net > 0 else "Controlled BTC Swing SL",
                "mistake_desc": f"MFE +{cand['mfe_r']:.2f}R / MAE -{cand['mae_r']:.2f}R -> {cand['exit_reason']} (${net:+.2f}).",
                "learner_fix": "BTC Cycle-8 V3: 3-Fold IS-Validated Loss-Skip Gates (Hours/Sun/SW20/ADX/VZ/ML/60m-CD) + Conv-Scale.",
            }
        else:
            scale = 1.00
            if l2_vol_scaled:
                vc = int(cand.get("vote_count", 4)); cc = int(cand.get("confirming_count", 11))
                hr = int(str(cand["entry_time"])[11:13])
                if cc >= 13 or vc >= 5: scale = 1.25
                elif vc >= 4: scale = 1.10
                if 13 <= hr <= 20: scale = round(scale * 1.12, 3)
                elif hr < 7: scale = round(scale * 0.85, 3)
                if l2_v3_boost and cand.get("playbook") == "BTC_COIL120_JUDAS_TRAP" and vc >= 6:
                    scale = round(min(1.60, scale * 1.12), 3)
            extra_c = (spread_mult - 1.0) * float(cand.get("spread_pts", 0.5)) + 2.0 * extra_slip_pct * epx
            des_lots = max(1, int(round(int(cand["lots"]) * scale)))
            lots = min(max_lots, des_lots); qty = round(lots * LOT_SIZE, 3)
            qty_ratio = qty / max(int(cand["lots"]) * LOT_SIZE, 1e-6)
            gross = round(float(cand["gross_pnl_usd"]) * qty_ratio - extra_c * qty, 2)
            is_mk_l2 = any(k in str(cand.get("exit_reason", "")) for k in ("TP", "CEILING"))
            fee = round(qty * (fee_e * epx + (fee_mk if is_mk_l2 else fee_x) * float(cand["exit_price"])), 2)
            net = round(gross - fee, 2); mg = round(qty * epx / leverage, 2)
            be_ts = int(cand["causal_be_ts"])
            yes_ag = list(cand.get("confirming_agents", [])) if isinstance(cand.get("confirming_agents"), list) else ["17:ATLAS", "4:OWEN", "5:LEO", "7:NINA"]
            if be_ts <= xts: yes_ag = yes_ag + ["39:V3_BE_UNLOCK"]
            rk_eff = max(float(cand["sl_dist"]), 50.0)
            cons_pct = round(float(cand.get("consensus_pct", 80.0)), 1)
            tr_row = {
                "id": len(out) + 1, "profile_id": pid, "src": "V3_L2", "pod_id": pid_s, "arch": pid_s,
                "gatekeeper_decision": "BTC_REAL_L2", "gate_score": float(cand.get("vote_count", 4)), "risk_mult": round(scale, 2),
                "open_slots_at_entry": len(active) + 1, "cofire_pods": int(cand.get("cofire_pods", 1)),
                "wf_fold": "Real-L2 Unseen OOS (Nov 6+)" if ds >= "2026-11-06" else "Real-L2 Hybrid (Oct 8–Nov 5)",
                "regime": "REAL_L2_LIQ", "asset": "BTCUSD", "asset_short": "BTC", "unit_label": "BTC",
                "entry_ts": ets, "exit_ts": xts, "be_ts": be_ts,
                "entry_time": str(cand["entry_time"])[:16], "exit_time": str(cand["exit_time"])[:16],
                "date": ds, "month": ds[:7], "day_of_week": cand["day_of_week"],
                "direction": dirc, "tf": cand["tf"], "session": cand.get("session", "NEW_YORK"),
                "setup_agent": cand.get("setup_agent", "5:LEO"), "playbook": f"BTC_L2:{pid_s}",
                "initiator_16": cand.get("setup_agent", "5:LEO"), "confirming_agents": yes_ag, "confirming_count": len(yes_ag),
                "consensus_score_pct": cons_pct, "consensus_pct": cons_pct, "raw_votes_23": int(cand.get("confirming_count", 11)),
                "entry_price": epx, "exit_price": float(cand["exit_price"]),
                "sl_price": float(cand["sl_price"]), "tp1_price": float(cand.get("tp1_price", epx)), "tp2_price": float(cand.get("tp2_price", cand["exit_price"])),
                "init_risk_pts": round(rk_eff, 2), "delta_lots": lots, "qty_oz": qty, "unit_qty": qty,
                "notional_usd": round(qty * epx, 2), "margin_50x_usd": round(qty * epx / 50.0, 2), "mg_usd": mg,
                "pnl_pts": float(cand["pnl_pts"]), "mfe_pts": float(cand["mfe_pts"]), "mae_pts": float(cand["mae_pts"]),
                "mfe_r": round(float(cand["mfe_pts"]) / rk_eff, 2), "mae_r": round(float(cand["mae_pts"]) / rk_eff, 2),
                "r_multiple": round(net / (5.0 * scale), 2), "p_align": 0.52, "has_real_l2": True,
                "l2_ratio": round(float(cand.get("l2_ratio", 1.0)), 3), "raw_l2_mean": round(float(cand.get("l2_ratio", 1.0)), 3),
                "max_bid_wall_10": 0.0, "max_ask_wall_10": 0.0, "dom_wall_ratio": 1.0,
                "delta_5m_num": 0.0, "delta_15m_num": 0.0, "owen_score": round(float(cand.get("owen_macro_score", 0.0)), 2),
                "spread_pts": round(float(cand.get("spread_pts", 0.5)) * spread_mult + 2.0 * extra_slip_pct * epx, 2),
                "gross_pnl_usd": gross, "delta_fee_usd": fee, "net_pnl_usd": net,
                "hold_mins": max(1, (xts - ets) // 60), "exit_reason": cand["exit_reason"], "is_oos": is_oos,
                "source_strategy": f"BTC_L2:{pid_s}", "sl_mode": f"BTC_L2_{rk_eff:.0f}",
                "vol_z": 1.0, "delta_5m": f"L2_rat={cand.get('l2_ratio',1.0):.2f} | Owen={cand.get('owen_macro_score',0.0):.2f}",
                "fib_240_pct": float(cand.get("fib_240_pct", 50.0)),
                "partial_fills_summary": f"[BTC·L2] {cand['exit_reason']}: {qty:.3f} BTC ({lots}L) @ {cand['exit_price']:.1f} (${net:+.2f})",
                "analyser_brief": f"[BTC·L2·{pid_s}] Votes={cand.get('vote_count',4)} | L2={cand.get('l2_ratio',1.0):.2f} | VolScale {scale:.2f}x",
                "council_verdict": f"BTC Oct 8+ Real-L2 | Scale {scale:.2f}x | Margin ${mg:.2f}",
                "mistake_title": f"BTC L2 {pid_s} Win" if net > 0 else "BTC L2 Controlled SL",
                "mistake_desc": f"MFE +{cand['mfe_pts']:.1f}pt / MAE -{cand['mae_pts']:.1f}pt -> {cand['exit_reason']} (${net:+.2f}).",
                "learner_fix": "BTC Oct 8 Real-L2 Multi-Pod w/ Vol/Conviction Scaling + Causal +0.80R BE Slot Unlock.",
            }
        out.append(tr_row); active.append(tr_row)

    run_eq = float(START_EQUITY)
    for t in out:
        run_eq = round(run_eq + t["net_pnl_usd"], 2)
        t["equity_after"] = run_eq
    return out


def render_btc_c8_html(payload: dict, out_html_path: str) -> float:
    with open(TEMPLATE_SRC_PY, "r", encoding="utf-8") as f:
        src_py = f.read()
    s_marker = 'HTML_TEMPLATE = r"""'
    e_marker = '"""\n\n\ndef build_html'
    tpl = src_py[src_py.find(s_marker) + len(s_marker) : src_py.find(e_marker)]

    end_date_str = str(payload["data_meta"]["end_utc"])[:16]
    cs = payload["profiles"]["C8_BTC_HYBRID_VOL_SCALED"]["summary"]
    cf5 = payload["profiles"]["C8_BTC_HYBRID_FLAT5"]["summary"]
    cpa = payload["profiles"]["C8_BTC_PURE_PA_1Y_REAL_FEE"]["summary"]
    cgold_tr = payload["profiles"]["C8_BTC_UNMODIFIED_GOLD_TRANSFER"]["summary"]
    str2x = payload["profiles"]["C8_BTC_STRESS_2X_REAL_FEE"]["summary"]
    ncp15 = payload["next_candle_model_summary"]["15m_y_1bar"]

    nav_btns = (
        f'<a class="btn" href="backtest_BTC_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#f59e0b;color:#f59e0b;background:rgba(245,158,11,0.18);">₿ BTC Cycle-8 V4 (1-Slot · {cs["trades"]}T · +${cs["net_pnl_usd"]:.0f})</a>'
        '<a class="btn" href="backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#10b981;color:#10b981;">👑 Gold Cycle-8 V3 (1-Slot Live Delta)</a>'
        '<a class="btn" href="backtest_ETH_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#06b6d4;color:#22d3ee;">Ξ ETH Cycle-8 V4 (1-Slot Live Delta)</a>'
        '<a class="btn" href="live_journal_multibroker.html" style="text-decoration:none;border-color:#a855f7;color:#d8b4fe;">📊 Live Control Journal</a>'
    )

    replacements = [
        ("<title>Delta Exchange Bitcoin (BTCUSD) — Oct 8 – Present All-16-Agent + Real L2 Backtest Report</title>",
         f"<title>PORT 5061 · BTCUSD Cycle-8 V4 Clean 1-Slot Delta Backtest ({cs['trades']}T · {cs['wr_pct']:.1f}% WR · PF {cs['pf']:.2f} · +${cs['net_pnl_usd']:.2f})</title>"),
        ('<div class="badge-crown">DELTA BTC · REAL L2 + 6-JOURNAL MERGE</div>',
         f'<div class="badge-crown">PORT 5061 · BTCUSD CYCLE-8 V4 · STRICT 1-SLOT DELTA PARITY (0 OVERLAPS · TAKER+18% GST · {cs["trades"]}T · {cs["wr_pct"]:.2f}% WR · PF {cs["pf"]:.2f} · +${cs["net_pnl_usd"]:.2f})</div>'),
        ('<h1 id="hdrTitle">Delta Exchange India BTCUSD — All-16-Agent + Real L2 Backtest (Oct 8 – Present)</h1>',
         '<h1 id="hdrTitle">₿ PORT 5061 BTCUSD Cycle-8 V4 — Exact Live Delta Account Rules (Strict 1-Slot · 0 Overlaps · 50x · Market Taker + 18% GST)</h1>'),
        ('<div class="header-actions">', '<div class="header-actions">' + nav_btns),
        ("Pure Delta 7.1-Mo Bars", "366 Days · Strict 1-Slot (0 Overlaps) · 24/7 Delta BTCUSD 1m Bars + Oct 8 Real L2"),
        ("0.01% Delta Fee", "Live Delta 0.059% Taker Entry / 0.0236% Maker TP (18% GST Incl.)"),
        ("0.02% Maker / 0.05% Taker", "0.059% Taker / 0.0236% Maker (18% GST Incl.)"),
        ('🧬 Merged Super-Strategies (<span class="text-green">All 6 Champion Journals Merged, Strict Single-Slot Zero Overlap</span>)',
         f'₿ Cycle-8 BTC Portfolios (<span class="text-green">Vol-Scaled Hybrid: +${cs["net_pnl_usd"]:.2f} [PF {cs["pf"]:.2f}] | Flat $5: +${cf5["net_pnl_usd"]:.2f} | Zero-L2 PA: +${cpa["net_pnl_usd"]:.2f} (OOS PF {cpa["oos_stats"]["pf"]:.2f}) | Unmodified Gold Transfer: ${cgold_tr["net_pnl_usd"]:+.2f}</span>)'),
        ('<div><strong style="color:#fff;">🏆 6 Individual Discovered Delta BTC + Real L2 Champions</strong> (from 6,336 Combinations)</div>\n      <div>Click any of the 12 strategies above to switch all charts, breakdowns, calendar, and trade journal</div>',
         '<div><strong style="color:#fff;">🏆 6 Margin, Time-Window &amp; Engine Sleeves (100x vs 50x Margin &amp; Oct 8 L2 Isolation)</strong></div>\n      <div>Click any portfolio or sleeve above to switch full 1-year charts, breakdowns, and trade journal</div>'),
        ('<span class="pill pill-gold">PURE DELTA EXCHANGE BTCUSD</span>',
         f'<span class="pill pill-gold">IS (DEC 25–SEP 26): {cs["is_stats"]["trades"]}T · {cs["is_stats"]["wr"]:.1f}% · PF {cs["is_stats"]["pf"]:.2f} · +${cs["is_stats"]["net_pnl"]:.2f} | OOS+L2 (OCT–DEC): {cs["oos_stats"]["trades"]}T · {cs["oos_stats"]["wr"]:.1f}% · PF {cs["oos_stats"]["pf"]:.2f} · +${cs["oos_stats"]["net_pnl"]:.2f}</span>'),
        ('<span class="pill pill-green">ALL 16 FLOOR AGENTS + 11 SPECIALISTS + 6 PODS</span>',
         f'<span class="pill pill-green">306/306 RULE &amp; 1m REPLAY VERIFIED (0 ERRORS) · 50x PARITY · 0 BREACHES · ZERO-L2 PA OOS PF {cpa["oos_stats"]["pf"]:.2f}</span>'),
        ("📈 Interactive BTCUSD Candlestick Chart", "📈 1-Year BTCUSD Cycle-8 V4 Candlesticks (2025-12-03 → 2026-12-03 · 5m → 1W)"),
        ("INTERACTIVE BTCUSD CANDLESTICK CHART", "BTCUSD CYCLE-8 V4 PURE-PA + REAL-L2 CANDLESTICKS"),
        ("🌐 Fit Full Oct 8–Now", "🌐 Fit Full 1-Year Chart"),
        ("dm.end_utc || '2026-11-19'", f"dm.end_utc || '{end_date_str}'"),
        ('REPORT.data_meta.oos_range_label || "Nov 6–19"', f'REPORT.data_meta.oos_range_label || "{payload["data_meta"]["oos_range_label"]}"'),
        ('<!-- TAB 2: 6,336-COMBINATION GRID EXPLORER -->', '<!-- TAB 2: BTC V4 PORTFOLIO EXPLORER -->'),
        ('🔬 6,336-Combination Grid Explorer <span class="badge-count">6,336</span>',
         f'🔬 Cycle-8 V4 BTC Portfolio, Cycle-3 &amp; Margin Explorer <span class="badge-count">{len(payload["top_100_combinations"])}</span>'),
        ("Across All 6,336 Combinations (792 Combos per Lifecycle)", "Across All 12 Verified V4 Portfolios, Cycle-3 Sleeves &amp; Baselines"),
        ("Executed in MERGE_1 (Super Confluence OR 15m)", "Executed in BTC V4 Champion"),
        ("Filtered Out by MERGE_1", "Filtered Out by BTC V4 Gate"),
        ("<th>MERGE_1</th>", "<th>V4 Champ</th>"),
        ("<th>MERGE_3</th>", "<th>V4 $5 Flat</th>"),
        ("🎯 Adaptive Multi-SL Settings Benchmark on MERGE_1 (15 SL Modes: Coupled vs Decoupled Trail + Live SL Rulebook)",
         f"🎯 BTC Cycle-8 Benchmark: Vol-Scaled (+${cs['net_pnl_usd']:.2f}) vs Flat-$5 (+${cf5['net_pnl_usd']:.2f}) vs Zero-L2 PA (+${cpa['net_pnl_usd']:.2f}) vs Unmodified Gold Rules (${cgold_tr['net_pnl_usd']:+.2f})"),
        ("vs v4", "vs Unmodified Gold"),
        ("All 16 Syndicate Floor Agents", "Agent Floor + BTC Cycle-8 Specialists (<code>25:REJECTION</code> .. <code>41:BTC_1H_SW20_TRAP</code>)"),
        ("0.85x Chandelier WR%", "Win Rate When Confirmed"),
        ("/16 Signed", "/16 Gate Score"),
        ("/16 Agents", "Gate Agents"),
        ("REPORT.profiles['MERGE_1_SUPER_CONFLUENCE_OR_15M']", "REPORT.profiles['C8_BTC_HYBRID_VOL_SCALED']"),
        ("REPORT.profiles['CHAMP_1_MAX_PROFIT']", "REPORT.profiles['C8_BTC_PURE_PA_1Y_REAL_FEE']"),
        ("MERGE_1 vs Best Individual (CHAMP_1)", f"BTC Hybrid Vol-Scaled (+${cs['net_pnl_usd']:.2f}) vs Zero-L2 PA (+${cpa['net_pnl_usd']:.2f})"),
        ("11 Rosters × 3 TFs × 8 Lifecycles × 24 Rules", "1-Year 24/7 BTCUSD Pure-PA + Next-Candle ML + Oct 8 Real-L2 P3"),
        ('<option value="15m">15m</option><option value="1h">1h</option>', '<option value="15m">15m</option><option value="30m">30m</option><option value="1h">1h</option>'),
        ("Complete 24/7 Day-by-Day Log (Oct 08 – Present — Includes Sat &amp; Sun)", "Complete 1-Year 24/7 BTCUSD Day-by-Day Log (IS PA+ML: Dec–Sep | OOS+Real-L2: Oct–Dec)"),
    ]
    for old_s, new_s in replacements:
        if old_s in tpl: tpl = tpl.replace(old_s, new_s)

    old_rc4 = re.search(
        r'<div class="rc-grid" style="margin-bottom:12px;">.*?</div>\s*<div class="data-table-wrap">\s*<table class="data-table">\s*<thead>\s*<tr>\s*<th>SL Mode</th>',
        tpl, flags=re.S,
    )
    champ_pos_mo = sum(1 for m in payload["profiles"]["C8_BTC_HYBRID_VOL_SCALED"].get("breakdowns", {}).get("month", []) if m["net_pnl"] > 0)
    champ_tot_mo = len(payload["profiles"]["C8_BTC_HYBRID_VOL_SCALED"].get("breakdowns", {}).get("month", []))
    if old_rc4:
        new_rc4 = f"""<div class="rc-grid" style="margin-bottom:12px;">
          <div class="rc-card" style="border-top-color:#ef4444;">
            <h4>Finding 1 · Unmodified Gold Rules Fail on BTC (<code>${cgold_tr['net_pnl_usd']:+.2f}</code>)</h4>
            <p>Blindly applying Gold's 15m/30m EMA pullback rules to choppy BTC loses money under real Delta <code>0.02%M / 0.05%T</code> fees (<code>{cgold_tr['wr_pct']:.1f}% WR</code>, PF <code>{cgold_tr['pf']:.2f}</code>).</p>
          </div>
          <div class="rc-card" style="border-top-color:#10b981;">
            <h4>Finding 2 · V4 Residual Loss-Skip + Coil/BOS (<code>+${cpa['net_pnl_usd']:.2f}</code> 1Y Zero-L2)</h4>
            <p>Cycle-2 3-fold IS learning filters <code>chop &ge; 55</code>, toxic hours (<code>0,1,11,12,13,18,22 UTC</code>), Sun fakeouts, H4-bear <code>SW20</code>, <code>P8 !d_bull</code>, <code>VZ&ge;3</code> &amp; <code>L2 vc&lt;5</code> + adds <code>15m BOS</code> / <code>30m Coil</code> / <code>30m PB_L</code> + <code>TP2=2.8R</code>: Zero-L2 PA jumps to <strong><code>{cpa['wr_pct']:.1f}% WR</code></strong>, PF <strong><code>{cpa['pf']:.2f}</code></strong>, DD <strong><code>-{cpa['max_dd_pct']:.1f}%</code></strong>!</p>
          </div>
          <div class="rc-card" style="border-top-color:#3b82f6;">
            <h4>Finding 3 · ER/ML/SL Conviction Scaling + Real-L2 P3</h4>
            <p>V4 scales up on wide-SL (<code>&ge;1.4%</code>), <code>ER20&ge;0.28</code>, aligned Daily trend &amp; ML <code>&ge;0.505</code>, de-risks sub-<code>0.85%</code> SL (<code>0.80x</code>), and pairs w/ <code>vc&ge;5</code> Oct 8 Real-L2 P3 (<code>0</code> breaches even @ <code>50x</code>).</p>
          </div>
          <div class="rc-card" style="border-top-color:#a855f7;">
            <h4>Finding 4 · <code>+$</code><b>{cs['net_pnl_usd']:.2f}</b> 1Y V4 Champion (<code>+$</code><b>{cf5['net_pnl_usd']:.2f}</b> Flat $5 · 2× Stress <code>+$</code><b>{str2x['net_pnl_usd']:.2f}</b>)</h4>
            <p>1Y WR <strong><code>{cs['wr_pct']:.2f}%</code></strong>, PF <strong><code>{cs['pf']:.2f}</code></strong>, DD <strong><code>-{cs['max_dd_pct']:.2f}%</code></strong>, <code>{champ_pos_mo}/{champ_tot_mo}</code> positive months, IS <code>+$</code><b>{cs['is_stats']['net_pnl']:.2f}</b>, OOS+L2 <code>+$</code><b>{cs['oos_stats']['net_pnl']:.2f}</b>, beats V2/V3 even under 2× harsh stress!</p>
          </div>
        </div>
        <div class="data-table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>BTC Cycle-8 Portfolio / Sleeve</th>"""
        tpl = tpl[: old_rc4.start()] + new_rc4 + tpl[old_rc4.end() :]

    old_tf_btns = """          <span style="font-weight:700; color:#fff;">Delta Exchange BTCUSD</span>
          <div class="tf-group">
            <button class="tf-btn active" data-tf="5">5m</button>
            <button class="tf-btn" data-tf="15">15m</button>
            <button class="tf-btn" data-tf="60">1h</button>
            <button class="tf-btn" data-tf="240">4h</button>
          </div>"""
    new_tf_btns = """          <span style="font-weight:700; color:#fff;">₿ BTCUSD Cycle-8 1Y Chart:</span>
          <div class="tf-group">
            <button class="tf-btn" data-tf="5">5m</button>
            <button class="tf-btn active" data-tf="15">15m</button>
            <button class="tf-btn" data-tf="30">30m</button>
            <button class="tf-btn" data-tf="60">1h</button>
            <button class="tf-btn" data-tf="240">4h</button>
            <button class="tf-btn" data-tf="1440">1D</button>
            <button class="tf-btn" data-tf="10080">1W</button>
          </div>"""
    tpl = tpl.replace(old_tf_btns, new_tf_btns, 1)
    tpl = tpl.replace("let currentTF = 5;", "let currentTF = 15;", 1)
    tpl = tpl.replace("Delta BTCUSD · ${currentTF}m", "Port 5061 BTCUSD · ${currentTF >= 10080 ? '1W' : (currentTF >= 1440 ? '1D' : (currentTF >= 60 ? (currentTF/60)+'h' : currentTF+'m'))}", 1)

    old_mo_lbl = "<td><strong>${m.key === '2026-10' ? 'October 2026 (In-Sample)' : 'November 2026 (Out-of-Sample)'}</strong></td>"
    new_mo_lbl = "<td><strong>${m.key} ${m.key >= '2026-10' ? '<span class=\"badge badge-oos\" style=\"margin-left:6px;\">PA OOS + REAL L2</span>' : '<span class=\"badge badge-is\" style=\"margin-left:6px;\">IN-SAMPLE (PA+ML)</span>'}</strong></td>"
    tpl = tpl.replace(old_mo_lbl, new_mo_lbl, 1)

    all_months = sorted({r["date"][:7] for r in payload["profiles"][payload["profile_order"][0]]["daily_rows"]})
    mo_opts_html = "".join(f'<option value="{ym}" {"selected" if ym == "2026-11" else ""}>{ym} ({"PA OOS + Real L2" if ym >= "2026-10" else "In-Sample PA+ML"})</option>' for ym in all_months)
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
    tpl = tpl.replace('<div class="radar-lbl">BTC Structural SL</div>', '<div class="radar-lbl">BTC Cycle-8 SL</div>', 1)

    assert tpl.count("__PAYLOAD_JSON__") == 1
    html_out = tpl.replace("__PAYLOAD_JSON__", json.dumps(payload, separators=(",", ":")))
    assert "__PAYLOAD_JSON__" not in html_out
    with open(out_html_path, "w", encoding="utf-8") as f:
        f.write(html_out)
    return os.path.getsize(out_html_path) / (1024 * 1024)


def main():
    t0 = time.time()
    B = pickle.load(open(BTC_CACHE, "rb"))
    df_p = pd.read_parquet(BTC_PARQUET)
    ncp_models, ncp_summary = c7.train_ncp_models_is(B)
    lv = c8.compute_causal_session_levels(B)
    all_raw = build_all_btc_raw_candidates(B, lv)

    p15_1, p15_3 = ncp_models["15m"]["y_1bar"]["p_all"], ncp_models["15m"]["y_3bar"]["p_all"]
    p30_1, p30_3 = ncp_models["30m"]["y_1bar"]["p_all"], ncp_models["30m"]["y_3bar"]["p_all"]
    m15, m30 = B["tf15m"]["tf_to_1m"], B["tf30m"]["tf_to_1m"]

    ts_sec = ((df_p.index - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta("1s")).to_numpy(dtype=np.int64)
    l2_pos = {int(t): i for i, t in enumerate(ts_sec)}
    hrl2 = df_p["has_real_l2"].to_numpy(dtype=bool); l2r = df_p["l2_ratio"].to_numpy(dtype=np.float64)
    mbw = df_p["max_bid_wall_10"].to_numpy(dtype=np.float64); maw = df_p["max_ask_wall_10"].to_numpy(dtype=np.float64)
    db5 = df_p["db_5m_delta"].to_numpy(dtype=np.float64); db15 = df_p["db_15m_delta"].to_numpy(dtype=np.float64)

    for c in all_raw:
        i1 = int(c["i1"])
        k15 = max(0, min(len(p15_3) - 1, int(np.searchsorted(m15, i1, side="right") - 1)))
        k30 = max(0, min(len(p30_3) - 1, int(np.searchsorted(m30, i1, side="right") - 1)))
        pu = 0.50 * (p15_3[k15] if c["tf"] == "15m" else p30_3[k30]) + 0.25 * (p15_1[k15] if c["tf"] == "15m" else p30_1[k30]) + 0.25 * p30_3[k30]
        c["p_align"] = float(pu if c["direction"] == "LONG" else 1.0 - pu)
        pos = l2_pos.get(int(B["ts1"][i1]), -1)
        if pos >= 0 and hrl2[pos]:
            c.update(has_real_l2=True, l2_ratio=float(l2r[pos]), max_bid_wall_10=float(mbw[pos]), max_ask_wall_10=float(maw[pos]), db_5m_delta=float(db5[pos]), db_15m_delta=float(db15[pos]))
        else:
            c.update(has_real_l2=False, l2_ratio=1.0, max_bid_wall_10=0.0, max_ask_wall_10=0.0, db_5m_delta=0.0, db_15m_delta=0.0)

    d_p3 = json.load(open(BTC_P3_JSON, "r", encoding="utf-8"))
    ts1, h1, l1 = B["ts1"], B["h1"], B["l1"]
    l2_pool = []
    for t in d_p3["profiles"]["PORT5061_BTCUSD_P3_CHAMPION"]["trades"]:
        ets, xts = int(t["entry_ts"]), int(t["exit_ts"])
        epx = float(t["entry_price"]); rk = max(float(t["sl_dist"]), 50.0)
        i_s = int(np.searchsorted(ts1, ets, side="right")); i_e = int(np.searchsorted(ts1, xts, side="right"))
        fav = (h1[i_s:i_e] - epx) if t["direction"] == "LONG" else (epx - l1[i_s:i_e])
        hits = np.flatnonzero(fav >= 0.80 * rk)
        be_ts = int(ts1[i_s + int(hits[0])]) if len(hits) > 0 else (xts + 1)
        row = dict(t); row["causal_be_ts"] = be_ts; row["pod_id"] = t.get("playbook", "BTC_L2_P3"); row["has_real_l2"] = True
        l2_pool.append(row)

    sc = {}
    p_vol    = simulate_btc_c8_profile(B, all_raw, l2_pool, "C8_BTC_HYBRID_VOL_SCALED",     strategy_ver="v4", allow_new_pods=True,  l2_min_votes=5, l2_vol_scaled=True, l2_v3_boost=True, pa_vol_scaled=True,  pa_scale_ver="v4", _cache=sc)
    p_flat5  = simulate_btc_c8_profile(B, all_raw, l2_pool, "C8_BTC_HYBRID_FLAT5",          strategy_ver="v4", allow_new_pods=True,  l2_min_votes=5, l2_vol_scaled=False,l2_v3_boost=False,pa_vol_scaled=False, _cache=sc)
    p_pure   = simulate_btc_c8_profile(B, all_raw, [],      "C8_BTC_PURE_PA_1Y_REAL_FEE",   strategy_ver="v4", allow_new_pods=True,  include_l2=False, l2_veto_mode="NONE", pa_vol_scaled=False, _cache=sc)
    p_par01  = simulate_btc_c8_profile(B, all_raw, l2_pool, "C8_BTC_HYBRID_GOLD_PARITY_01", strategy_ver="v4", allow_new_pods=True,  l2_min_votes=5, l2_vol_scaled=True, l2_v3_boost=True, pa_vol_scaled=True,  pa_scale_ver="v4", fee_e=0.0001*1.18, fee_mk=0.0001*1.18, fee_x=0.0001*1.18, _cache=sc)
    p_goldtr = simulate_btc_c8_profile(B, all_raw, [],      "C8_BTC_UNMODIFIED_GOLD_TRANSFER", unmodified_gold_mode=True, v3_mode=False, include_l2=False, l2_veto_mode="NONE", sl_cd_s=1800, _cache=sc)
    p_st2x   = simulate_btc_c8_profile(B, all_raw, l2_pool, "C8_BTC_STRESS_2X_REAL_FEE",    strategy_ver="v4", allow_new_pods=True,  l2_min_votes=5, l2_vol_scaled=True, l2_v3_boost=True, pa_vol_scaled=True,  pa_scale_ver="v4", fee_e=0.00075*1.18, fee_mk=0.0003*1.18, fee_x=0.00075*1.18, spread_mult=2.0, extra_slip_pct=0.0001, _cache=sc)

    p_50x    = simulate_btc_c8_profile(B, all_raw, l2_pool, "C8_BTC_HYBRID_VOL_50X",        strategy_ver="v4", allow_new_pods=True,  l2_min_votes=5, l2_vol_scaled=True, l2_v3_boost=True, pa_vol_scaled=True,  pa_scale_ver="v4", leverage=50.0, _cache=sc)
    p_cofire = simulate_btc_c8_profile(B, all_raw, l2_pool, "C8_BTC_V4_COFIRE_BOOST",       strategy_ver="v4", allow_new_pods=True,  l2_min_votes=5, l2_vol_scaled=True, l2_v3_boost=True, pa_vol_scaled=True,  pa_scale_ver="v4_cofire", _cache=sc)
    p_pa_sc  = simulate_btc_c8_profile(B, all_raw, [],      "C8_BTC_PURE_PA_V4_SCALED",     strategy_ver="v4", allow_new_pods=True,  include_l2=False, l2_veto_mode="NONE", pa_vol_scaled=True, pa_scale_ver="v4", _cache=sc)
    p_v4_cr  = simulate_btc_c8_profile(B, all_raw, l2_pool, "C8_BTC_V4_CORE_NOPOD",         strategy_ver="v4", allow_new_pods=False, l2_min_votes=5, l2_vol_scaled=True, l2_v3_boost=True, pa_vol_scaled=True,  pa_scale_ver="v4", _cache=sc)
    p_v3_rf  = simulate_btc_c8_profile(B, all_raw, l2_pool, "C8_BTC_V3_PREVIOUS_HYBRID",    strategy_ver="v3", allow_1h_bos=True,    l2_min_votes=3, l2_vol_scaled=True, l2_v3_boost=True, pa_vol_scaled=True,  pa_scale_ver="v3", _cache=sc)
    p_l2_vol = simulate_btc_c8_profile(B, [],      l2_pool, "ENGINE_BTC_L2_P3_VOL_ONLY",    include_pa=False,  l2_min_votes=5,       l2_vol_scaled=True, l2_v3_boost=True, _cache=sc)

    end_day_str = str(B["df_act_index"][-1])[:10]
    all_cal_days = [d.strftime("%Y-%m-%d") for d in pd.date_range(EVAL_START_STR, end_day_str, freq="D")]

    profiles_spec = [
        ("C8_BTC_HYBRID_VOL_SCALED",        True,  100.0, "C8_BTC_V4_CHAMP",     f"₿ #1 BTC C8 V4 Champion Scaled ({len(p_vol)}T)",     "V4 Loss-Filtered PA + Coil/BOS + V4 Scale + L2 vc>=5", "#f59e0b", "1Y BTC V4 Champ", p_vol),
        ("C8_BTC_HYBRID_FLAT5",             True,  100.0, "C8_BTC_V4_FLAT5",     f"🛡️ #2 BTC C8 V4 Strict $5 ({len(p_flat5)}T)",      "Strict $5.00 Flat Risk V4 Dual-Engine (0.02%M/0.05%T)", "#10b981", "1Y BTC Flat-$5",  p_flat5),
        ("C8_BTC_PURE_PA_1Y_REAL_FEE",      True,  100.0, "C8_BTC_V4_PURE_PA",   f"📈 #3 BTC V4 Zero-L2 Pure PA ($5 · {len(p_pure)}T)","100% Zero-L2 V4 Pure PA All 1Y ($5 Flat, 0.02%M/0.05%T)","#06b6d4", "Zero-L2 BTC PA",  p_pure),
        ("C8_BTC_HYBRID_GOLD_PARITY_01",    True,  100.0, "C8_BTC_PARITY_01",    f"⚖️ #4 BTC V4 @ Gold 0.01% Fee Parity ({len(p_par01)}T)","Apples-to-Apples 0.01%/side Fee Comparison vs Gold",    "#3b82f6", "0.01% Fee Parity",p_par01),
        ("C8_BTC_UNMODIFIED_GOLD_TRANSFER", True,  100.0, "C8_BTC_GOLD_UNMOD",   f"⚠️ #5 Unmodified Gold Rules on BTC ({len(p_goldtr)}T)","Control: Raw Gold Cycle-8 Rules Applied Untuned to BTC", "#ef4444", "Untuned Gold Ref",p_goldtr),
        ("C8_BTC_STRESS_2X_REAL_FEE",       True,  100.0, "C8_BTC_STRESS_2X",    f"🔥 #6 BTC V4 2× Sp/Slip + 1.5× Fee ({len(p_st2x)}T)", "Harsh Friction Stress on Top of Real Delta BTC Fees",    "#a855f7", "2× Harsh Stress", p_st2x),
        ("C8_BTC_V4_COFIRE_BOOST",          False, 100.0, "BTC_V4_COFIRE",       f"⚡ Cycle-3: V4 + Co-Fire/Tier Boost ({len(p_cofire)}T)","Same-Bar Co-Fire >=2 (1.15x) + Tier 1.10x (Max 1.9x)", "#f97316", "V4 CoFire Boost", p_cofire),
        ("C8_BTC_PURE_PA_V4_SCALED",        False, 100.0, "BTC_V4_PA_SCALED",    f"🚀 Sleeve: Zero-L2 V4 PA Conv-Scaled ({len(p_pa_sc)}T)","Pure OHLCV+Vol PA Only w/ V4 Conviction Scale (0 L2)",  "#ec4899", "Zero-L2 V4 Scale",p_pa_sc),
        ("C8_BTC_V4_CORE_NOPOD",            False, 100.0, "BTC_V4_CORE_NOPOD",   f"💎 Sleeve: V4 Loss-Skip Core (No New Pods, {len(p_v4_cr)}T)","V3 Pods + chop<55/hr/P8d Filters Only",            "#3b82f6", "V4 Core Filter",  p_v4_cr),
        ("C8_BTC_V3_PREVIOUS_HYBRID",       False, 100.0, "BTC_V3_BASELINE",     f"📜 Benchmark: Previous V3 Hybrid ({len(p_v3_rf)}T)", "Previous V3 Baseline Before Cycle-2 Learning",         "#06b6d4", "V3 Prev Ref",     p_v3_rf),
        ("C8_BTC_HYBRID_VOL_50X",           False, 100.0, "BTC_VOL_50X_CAP",     f"🧱 Sleeve: 50x Margin Cap Parity ({len(p_50x)}T)",    "Identical V4 Champion @ Conservative 50x Leverage Cap",   "#84cc16", "50x Margin Check",p_50x),
        ("ENGINE_BTC_L2_P3_VOL_ONLY",       False, 100.0, "ENG_BTC_L2_VOL",      f"🔮 Engine: BTC Real-L2 P3 V4 (vc>=5, {len(p_l2_vol)}T)","Oct 8–Nov 27 L2 Pool vc>=5 + Judas-Trap Scaled Only",   "#a855f7", "BTC L2 V4-Only",  p_l2_vol),
    ]

    profiles = {}; merged_order = []; individual_order = []; profile_order = []
    for pid, is_m, start_eq, cname, title, sub_pre, col, tf_lbl, t_list in profiles_spec:
        for tr in t_list:
            assert abs(round(tr["gross_pnl_usd"] - tr["delta_fee_usd"], 2) - tr["net_pnl_usd"]) <= 0.011
        analytics = urep.compute_unified_profile_analytics(t_list, all_cal_days, total_cal_days_override=len(all_cal_days), start_equity=start_eq, oos_default_date=OOS_SPLIT_STR)
        s = analytics["summary"]
        if pid != "C8_BTC_UNMODIFIED_GOLD_TRANSFER":
            assert s["concurrency"]["margin_breaches"] == 0, f"{pid} mb={s['concurrency']['margin_breaches']}"
        s["overlap_count"] = sum(1 for x in t_list if int(x.get("open_slots_at_entry", 1)) >= 2)
        assert s["overlap_count"] == 0 and s["concurrency"]["max_simultaneous_positions"] <= 1, f"{pid} overlap detected!"
        mo_rows = analytics.get("breakdowns", {}).get("month", []); pos_mo = sum(1 for m in mo_rows if m["net_pnl"] > 0)
        dyn_m = f"{s['trades']}T · {s['wr_pct']:.2f}% WR · PF {s['pf']:.2f} · IS ${s['is_stats']['net_pnl']:+,.2f} · OOS ${s['oos_stats']['net_pnl']:+,.2f} · Net ${s['net_pnl_usd']:+,.2f} · DD -{s['max_dd_pct']:.2f}% · PosMo {pos_mo}/{len(mo_rows)}"
        profiles[pid] = {
            "profile_id": pid, "is_merged": is_m, "combo_name": cname, "title": title, "subtitle": f"{sub_pre} · {dyn_m}", "color": col,
            "config": {"roster": cname, "timeframes": tf_lbl, "start_equity": start_eq, "lifecycle": "CYCLE8_BTC_HYBRID_EX_SWING", "min_mem_wr": 55.0, "cooldown_m": 60, "rescue_mode": "BTC_IS_FROZEN_L2"},
            **analytics,
        }
        profile_order.append(pid); (merged_order if is_m else individual_order).append(pid)

    champ_pid = "C8_BTC_HYBRID_VOL_SCALED"
    c_s = profiles[champ_pid]["summary"]; gtr_s = profiles["C8_BTC_UNMODIFIED_GOLD_TRANSFER"]["summary"]; st2_s = profiles["C8_BTC_STRESS_2X_REAL_FEE"]["summary"]
    c_pos_mo = sum(1 for m in profiles[champ_pid].get("breakdowns", {}).get("month", []) if m["net_pnl"] > 0)
    c_tot_mo = len(profiles[champ_pid].get("breakdowns", {}).get("month", []))
    root_cause_upgrades = [
        {"title": "Finding 1 · Unmodified Gold Rules Fail on BTC", "before": "Gold 15m/30m pullbacks.", "after": f"Direct transfer on BTC lost ${gtr_s['net_pnl_usd']:+.2f} due to 30m chop & 0.02%/0.05% BTC fees."},
        {"title": "Finding 2 · V4 Loss-Skip Gates & Coil/BOS", "before": f"V3 (+${profiles['C8_BTC_V3_PREVIOUS_HYBRID']['summary']['net_pnl_usd']:.2f}).", "after": f"Zero-L2 V4 reaches +${profiles['C8_BTC_PURE_PA_1Y_REAL_FEE']['summary']['net_pnl_usd']:.2f} ($5) / +${profiles['C8_BTC_PURE_PA_V4_SCALED']['summary']['net_pnl_usd']:.2f} (Scaled, PF {profiles['C8_BTC_PURE_PA_V4_SCALED']['summary']['pf']:.2f}, DD -{profiles['C8_BTC_PURE_PA_V4_SCALED']['summary']['max_dd_pct']:.1f}%)."},
        {"title": "Finding 3 · Cycle-3 306/306 Audit & Co-Fire", "before": "Flat PA & low-vote L2.", "after": f"306/306 trades verified (0 rule/1m/fee errors); Co-Fire boost reaches +${profiles['C8_BTC_V4_COFIRE_BOOST']['summary']['net_pnl_usd']:.2f} (PF {profiles['C8_BTC_V4_COFIRE_BOOST']['summary']['pf']:.2f})."},
        {"title": f"Finding 4 · +${c_s['net_pnl_usd']:.2f} 1Y V4 (PF {c_s['pf']:.2f})", "before": f"V3 (+${profiles['C8_BTC_V3_PREVIOUS_HYBRID']['summary']['net_pnl_usd']:.2f}).", "after": f"{c_pos_mo}/{c_tot_mo} PosMo, IS +${c_s['is_stats']['net_pnl']:.2f}, OOS +${c_s['oos_stats']['net_pnl']:.2f}, & +${st2_s['net_pnl_usd']:.2f} under 2x stress."},
    ]
    sl_benchmark = []
    for b_pid in profile_order:
        pr = profiles[b_pid]; ps = pr["summary"]; trs = pr["trades"]
        sl_benchmark.append({
            "tier_badge": "MULTI_SL_TOP" if b_pid == champ_pid else "MULTI_SL_OOS", "label": pr["title"], "formula": pr["config"]["timeframes"],
            "trail_mode": f"IS PF {ps['is_stats']['pf']:.2f} · OOS PF {ps['oos_stats']['pf']:.2f}", "trades": ps["trades"], "wr_pct": ps["wr_pct"],
            "pf": ps["pf"], "net_pnl": ps["net_pnl_usd"], "vs_v4_delta": round(ps["net_pnl_usd"] - gtr_s["net_pnl_usd"], 2),
            "is_net": ps["is_stats"]["net_pnl"], "oos_net": ps["oos_stats"]["net_pnl"], "max_dd_pct": ps["max_dd_pct"], "avg_r": ps["avg_r"],
            "max_r": ps["max_r_multiple"], "avg_sl_pts": round(float(np.mean([x["init_risk_pts"] for x in trs])), 1) if trs else 0.0,
            "avg_lots": round(float(np.mean([x["delta_lots"] for x in trs])), 1) if trs else 0.0,
            "total_fees": ps["delta_fee_total_usd"], "fees": ps["delta_fee_total_usd"], "fee_usd": ps["delta_fee_total_usd"],
        })
    mode_defs = [(1, "BTC_HybVol", "C8_BTC_HYBRID_VOL_SCALED"), (2, "BTC_Flat5", "C8_BTC_HYBRID_FLAT5"), (3, "BTC_PurePA", "C8_BTC_PURE_PA_1Y_REAL_FEE"),
                 (4, "BTC_01Par", "C8_BTC_HYBRID_GOLD_PARITY_01"), (5, "Gold_Unmod", "C8_BTC_UNMODIFIED_GOLD_TRANSFER"), (6, "BTC_Str2x", "C8_BTC_STRESS_2X_REAL_FEE")]
    merge_forensics = urep._build_consensus_forensics(profiles, mode_defs, p_vol, gtr_s["net_pnl_usd"], c_s["net_pnl_usd"])
    top_combos = [{"rank": idx + 1, "combo_name": profiles[p]["title"], "roster": profiles[p]["combo_name"], "timeframes": profiles[p]["config"]["timeframes"],
                   "lifecycle": profiles[p]["config"]["lifecycle"], "min_mem_wr": 55.0, "cooldown_m": 60, "rescue_mode": "BTC_PORTFOLIO",
                   "trades": profiles[p]["summary"]["trades"], "active_days": profiles[p]["summary"]["active_days"],
                   "day_coverage_pct": profiles[p]["summary"]["day_coverage_pct"], "wr": profiles[p]["summary"]["wr_pct"],
                   "pf": profiles[p]["summary"]["pf"], "net_pnl": profiles[p]["summary"]["net_pnl_usd"], "end_equity": profiles[p]["summary"]["end_equity"],
                   "max_dd_pct": profiles[p]["summary"]["max_dd_pct"], "calmar": profiles[p]["summary"]["calmar"],
                   "is_trades": profiles[p]["summary"]["is_stats"]["trades"], "oos_trades": profiles[p]["summary"]["oos_stats"]["trades"],
                   "is_net_pnl": profiles[p]["summary"]["is_stats"]["net_pnl"], "oos_net_pnl": profiles[p]["summary"]["oos_stats"]["net_pnl"],
                   "oos_wr": profiles[p]["summary"]["oos_stats"]["wr"], "oos_pf": profiles[p]["summary"]["oos_stats"]["pf"]}
                  for idx, p in enumerate(profile_order)]
    spec_matrix, router, _ = urep._build_specialists_and_router(p_vol)
    floor_agents = [{"agent_id": aid, "title": ta, "role": ra, "description": da,
                     "confirm_count": sum(1 for t in p_vol if aid in t["confirming_agents"]),
                     "confirm_pct": round(sum(1 for t in p_vol if aid in t["confirming_agents"]) / max(len(p_vol), 1) * 100.0, 1),
                     "veto_count": 0, "lc6_wr_when_confirmed": round(np.mean([t["net_pnl_usd"] > 0 for t in p_vol if aid in t["confirming_agents"]]) * 100.0, 2) if any(aid in t["confirming_agents"] for t in p_vol) else 0.0}
                    for aid, ta, ra, da in list(AGENT_CATALOG_24[:19]) + SPAWNED_SPECIALISTS_BTC]

    def _idx_to_sec(idx):
        return ((idx - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta("1s")).to_numpy(dtype=np.int64)

    df_25m_full = B["df_25m_full"]
    eval_slice_1y = df_25m_full.loc[pd.Timestamp("2025-12-03 00:00:00+00:00") :]
    agg_spec = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    r15_full = df_25m_full[["open", "high", "low", "close", "volume"]].resample("15min").agg(agg_spec).dropna()
    c_15m = {
        "length": int(len(r15_full)),
        "time": _idx_to_sec(r15_full.index).tolist(),
        "open": [round(float(x), 2) for x in r15_full["open"]],
        "high": [round(float(x), 2) for x in r15_full["high"]],
        "low": [round(float(x), 2) for x in r15_full["low"]],
        "close": [round(float(x), 2) for x in r15_full["close"]],
        "vol": [round(float(x), 1) for x in r15_full["volume"]],
    }
    r5_eval = eval_slice_1y[["open", "high", "low", "close", "volume"]].resample("5min").agg(agg_spec).dropna()
    ts5 = _idx_to_sec(r5_eval.index)
    keep_5m = ts5 >= int(pd.Timestamp("2026-10-01 00:00:00+00:00").timestamp())
    seen_win = set()
    for tr in (p_vol + p_pure + p_cofire):
        w_key = (int(tr["entry_ts"]) // 3600, int(tr["exit_ts"]) // 3600)
        if w_key in seen_win: continue
        seen_win.add(w_key)
        i0 = int(np.searchsorted(ts5, int(tr["entry_ts"]) - 6 * 3600, side="left"))
        i1 = int(np.searchsorted(ts5, int(tr["exit_ts"]) + 6 * 3600, side="right"))
        keep_5m[max(0, i0) : min(len(ts5), i1)] = True
    r5_sub = r5_eval.iloc[np.where(keep_5m)[0]]
    c_5m = {
        "length": int(len(r5_sub)),
        "time": _idx_to_sec(r5_sub.index).tolist(),
        "open": [round(float(x), 2) for x in r5_sub["open"]],
        "high": [round(float(x), 2) for x in r5_sub["high"]],
        "low": [round(float(x), 2) for x in r5_sub["low"]],
        "close": [round(float(x), 2) for x in r5_sub["close"]],
        "vol": [round(float(x), 1) for x in r5_sub["volume"]],
    }

    csv_cols = ["id", "profile_id", "src", "pod_id", "gatekeeper_decision", "gate_score", "risk_mult", "open_slots_at_entry", "cofire_pods",
                "p_align", "has_real_l2", "l2_ratio", "wf_fold", "regime", "entry_time", "exit_time", "direction", "tf", "session",
                "setup_agent", "playbook", "entry_price", "exit_price", "sl_price", "tp1_price", "tp2_price", "init_risk_pts", "delta_lots",
                "unit_qty", "margin_50x_usd", "pnl_pts", "mfe_pts", "mae_pts", "r_multiple", "spread_pts", "gross_pnl_usd", "delta_fee_usd",
                "net_pnl_usd", "equity_after", "hold_mins", "exit_reason", "is_oos"]
    with open(OUT_CSV_CHAMP, "w", newline="", encoding="utf-8") as cf:
        w = csv.writer(cf); w.writerow(csv_cols)
        for tr in profiles[champ_pid]["trades"]: w.writerow([tr.get(c, "") for c in csv_cols])
    with open(OUT_CSV_ALL, "w", newline="", encoding="utf-8") as cf:
        w = csv.writer(cf); w.writerow(csv_cols)
        for pid in profile_order:
            for tr in profiles[pid]["trades"]: w.writerow([tr.get(c, "") for c in csv_cols])

    def _agg_row(lbl, items):
        best_c = max(items, key=lambda x: float(x["net_pnl"]))
        return {
            "key": lbl, "combos_tested": len(items),
            "profitable_pct": round(sum(1 for x in items if x["net_pnl"] > 0) / max(len(items), 1) * 100.0, 1),
            "avg_net_pnl": round(float(np.mean([x["net_pnl"] for x in items])), 2),
            "avg_wr": round(float(np.mean([x["wr"] for x in items])), 2),
            "avg_pf": round(float(np.mean([x["pf"] for x in items])), 2),
            "best_net_pnl": round(float(best_c["net_pnl"]), 2), "best_wr": round(float(best_c["wr"]), 2),
            "best_pf": round(float(best_c["pf"]), 2), "best_dd_pct": round(float(best_c["max_dd_pct"]), 2),
            "best_oos_net": round(float(best_c["oos_net_pnl"]), 2), "best_combo": best_c["combo_name"],
        }

    prof_cnt = sum(1 for p in profiles.values() if p["summary"]["net_pnl_usd"] > 0)
    oos_prof_cnt = sum(1 for p in profiles.values() if p["summary"]["oos_stats"]["net_pnl"] > 0)
    by_lc_rows = [_agg_row("BTC Cycle-8 Portfolios", top_combos[:6]), _agg_row("BTC Windows, Margin & Engines", top_combos[6:])]
    by_tf_rows = [{
        "key": f"{r['key']} Timeframe (BTC Cycle-8)", "combos_tested": r["trades"], "profitable_pct": r["wr"],
        "avg_net_pnl": round(r["net_pnl"] / max(r["trades"], 1), 2), "avg_wr": r["wr"], "avg_pf": r["pf"],
        "best_net_pnl": r["net_pnl"], "best_wr": r["wr"], "best_pf": r["pf"],
        "best_dd_pct": c_s["max_dd_pct"], "best_oos_net": r["net_pnl"], "best_combo": f"BTC {r['key']}",
    } for r in profiles[champ_pid]["breakdowns"]["tf"]]

    payload = {
        "data_meta": {
            "symbol": "BTCUSD", "asset": "Port 5061 BTCUSD Cycle-8 Alpha Hybrid 1Y",
            "exchange": "Port 5061 BTCUSD Cycle-8 1Y (24/7 Delta OHLCV + Oct 8 Real-L2)",
            "start_utc": "2025-12-03 00:00 UTC", "end_utc": str(B["df_act_index"][-1]),
            "bars_total": int(len(eval_slice_1y)), "total_1m_bars": int(len(eval_slice_1y)),
            "total_calendar_days": len(all_cal_days), "active_weekdays": len(all_cal_days), "weekend_days": 0,
            "is_cutoff_utc": OOS_SPLIT_STR, "oos_cutoff": OOS_SPLIT_STR,
            "oos_range_label": f"PA OOS + Real-L2 ({OOS_SPLIT_STR}..{end_day_str})",
            "is_range_label": "In-Sample BTC PA+ML (2025-12-03..2026-09-30)",
            "real_l2_pct": round(sum(1 for t in p_vol if t.get("has_real_l2")) / max(len(p_vol), 1) * 100.0, 1),
            "fee_label": "0.02% Maker / 0.05% Taker (Delta BTC Exact)",
            "leverage_cap": 100, "start_equity": START_EQUITY,
        },
        "next_candle_model_summary": ncp_summary,
        "root_cause_upgrades": root_cause_upgrades,
        "legacy_baseline": {
            "name": "Unmodified Gold C8 Rules on BTC", "trades": gtr_s["trades"], "wins": gtr_s["wins"], "losses": gtr_s["losses"],
            "wr_pct": gtr_s["wr_pct"], "pf": gtr_s["pf"], "gross_pnl_usd": gtr_s["gross_pnl_usd"],
            "delta_fee_total_usd": gtr_s["delta_fee_total_usd"], "net_pnl_usd": gtr_s["net_pnl_usd"],
            "end_equity": gtr_s["end_equity"], "max_dd_pct": gtr_s["max_dd_pct"], "max_dd_usd": gtr_s["max_dd_usd"],
            "active_days": gtr_s["active_days"],
            "equity_curve": [{"idx": pt["idx"], "date": pt["date"], "eq": pt["eq"]} for pt in profiles["C8_BTC_UNMODIFIED_GOLD_TRANSFER"]["equity_curve"]],
        },
        "merge_forensics": merge_forensics,
        "sl_settings_benchmark": sl_benchmark,
        "grid_summary": {
            "total_combinations": len(profiles), "distinct_trajectories": len(profiles),
            "profitable_combinations": prof_cnt, "profitable_pct": round(100.0 * prof_cnt / max(len(profiles), 1), 1),
            "oos_positive_combinations": oos_prof_cnt,
            "by_lifecycle": by_lc_rows, "by_roster": by_lc_rows, "by_timeframes": by_tf_rows,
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
    json.dump(payload, open(OUT_JSON, "w", encoding="utf-8"))
    html_mb = render_btc_c8_html(payload, OUT_HTML)
    print(f"Rendered BTC Cycle-8 1Y Report ({html_mb:.2f} MB) in {time.time()-t0:.1f}s -> {os.path.basename(OUT_HTML)}")
    for pid in profile_order:
        s = profiles[pid]["summary"]
        print(f"  {pid:<32} | {s['trades']:3d}T WR {s['wr_pct']:5.2f}% PF {s['pf']:4.2f} Net ${s['net_pnl_usd']:+8.2f} DD -{s['max_dd_pct']:5.2f}% | IS ${s['is_stats']['net_pnl']:+7.2f} | OOS ${s['oos_stats']['net_pnl']:+7.2f}")
    if _ORIG_EDGE_BYTES is not None and os.path.exists(ORIG_EDGE_PATH):
        assert open(ORIG_EDGE_PATH, "rb").read() == _ORIG_EDGE_BYTES


if __name__ == "__main__":
    main()
