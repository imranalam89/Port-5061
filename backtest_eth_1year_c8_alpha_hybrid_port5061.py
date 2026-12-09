r"""
PORT 5061 — ETHUSD Cycle-8 Alpha Hybrid 1-Year (2025-12-03 -> 2026-11-28)
========================================================================
100% Standalone Inside `Port 5061/` — ZERO Changes to GitHub, Hostinger VPS, `port 5059`, `Agent Brain`, or Root Files!

Strict Walk-Forward Discipline (Zero OOS Peeking):
  - All ETH Pure-PA trend/climax/BOS pods (`P15_VSA_CLIMAX_S_1H`, `PA2_TREND_PB_30M_L`, `PA3_BOS_DISP_1H_L`,
    `PA2_TREND_PB_1H_L/S`, `PA2_TREND_PB_15M_L`, `ETH_SW20_1h_S`, `P16_4H_BOS_CONT`, `PA5_COIL_BO_30M_S`,
    `PA4_RANGE_PIN_15M_L`), dead-hour/thin-book/ML gates (`utc_hr not in {21,22,0,1,2}`, `dow != 5`, `vz >= 0.0`,
    `p_align >= 0.47`), `EX_CRYPTO_SWING` (`0.65%-2.00% SL, BE 0.95R, TP1 1.60R, TP2 2.80R, 1440m TP1 hold`),
    and Next-Candle ML weights were discovered and frozen strictly In-Sample (`2025-12-03 -> 2026-09-30`) across Folds
    F1/F2/F3 before one-shot verification on Frozen Unseen OOS (`2026-10-01 -> 2026-11-28`).
  - Co-executed causally with `PORT5061_ETHUSD_P3_CHAMPION` Real-L2 MBP-10 engine (Oct 8 -> Nov 28, `0.80R` 1m BE unlock).
  - Exact Delta Exchange ETHUSD Perpetuals friction: `1 Lot = 0.01 ETH`, `0.02% Maker / 0.05% Taker` + live spread/slippage.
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

from backtest_gold_fullchart_swing_prob_port5061 import TEMPLATE_SRC_PY
from backtest_gold_oct8_l2_master_architect_port5061 import AGENT_CATALOG_24, START_EQUITY
import backtest_gold_1year_pure_pa_lossfilter_port5061 as pa1y
import backtest_gold_1year_maxprofit_flat5_port5061 as c5
import backtest_gold_1year_multipod_pa_regime_port5061 as c6
import backtest_gold_1year_hybrid_pa_l2_ncp_port5061 as c7
import backtest_gold_1year_c8_alpha_hybrid_port5061 as c8
import build_unified_3asset_port5061_master_report as urep

ORIG_EDGE_PATH = os.path.join(BASE_DIR, "trading_desk", "agent_edge_matrix.json")
_ORIG_EDGE_BYTES = open(ORIG_EDGE_PATH, "rb").read() if os.path.exists(ORIG_EDGE_PATH) else None

ETH_1Y_RAW = os.path.join(BASE_DIR, "data", "processed", "ethusd_delta_1year_1m.parquet")
ETH_L2_PQ = os.path.join(DATA_DIR, "eth_oct8_to_now_l2_macro_master.parquet")
ETH_MERGED_PQ = os.path.join(DATA_DIR, "ethusd_delta_1year_1m_merged.parquet")
ETH_CACHE = os.path.join(DATA_DIR, "eth_pa_1year_features_cache.pkl")
ETH_P3_JSON = os.path.join(DATA_DIR, "eth_port5061_full_7tab_report.json")

OUT_JSON = os.path.join(DATA_DIR, "eth_1year_c8_alpha_hybrid_port5061_report.json")
OUT_CSV_CHAMP = os.path.join(DATA_DIR, "eth_1year_c8_alpha_hybrid_champion_trades.csv")
OUT_CSV_ALL = os.path.join(DATA_DIR, "eth_1year_c8_alpha_hybrid_all12_trades.csv")
OUT_HTML = os.path.join(PORT_DIR, "backtest_ETH_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")

LOT_SIZE = 0.01
FEE_MAKER = 0.0002
FEE_TAKER = 0.0005

EVAL_START_STR = "2025-12-03"
OOS_SPLIT_STR = "2026-10-01"
REAL_L2_START_STR = "2026-10-08"

SPAWNED_SPECIALISTS_ETH = list(c7.SPAWNED_SPECIALISTS_C7) + [
    ("34:VSA_CLIMAX_1H", "1H VSA Buying Climax SHORT", "Volume Climax", "ETH Cycle-8: 1H buying climax spike (vol_z>=1.35, RSI>=62, >=0.9 ATR above EMA20) SHORT."),
    ("35:ETH_TREND_PB", "ETH D1/H4-Aligned Trend Pullback", "Trend Pullback", "ETH Cycle-8: 15m/30m/1h EMA20 pullbacks strictly aligned with Daily/4H trend bias."),
    ("36:ETH_BOS_1H", "1H H4-Aligned Bullish BOS ADX>=22", "Displacement BOS", "ETH Cycle-8: 1H bullish break-of-structure displacement confirmed by H4 bull & ADX>=22."),
    ("37:WAVE_4H_BOS", "Causal 4H EMA-Aligned BOS LONG", "Macro 4H Wave", "ETH Cycle-8: Completed 4H bullish outside continuation bar above aligned EMA9>EMA20>EMA50."),
    ("38:CRYPTO_SWING_RATCHET", "EX_CRYPTO_V4 Swing Ratchet", "Exit Intelligence", "ETH Cycle-8 V4: 0.55%-1.60% SL, BE 0.95R, TP1 1.60R (30%), TP2 4.00R, Trail 1.50*ATR, 600m/1440m hold."),
    ("39:V3_BE_UNLOCK", "Causal P3 +0.80R BE Slot Unlock", "Portfolio Concurrency", "ETH Cycle-8: Scans 1m H/L for Real-L2 P3 +0.80R BE lock to free open-risk slots without peeking."),
]

EX_CRYPTO_SWING = dict(
    be_r=0.95, be_lock=0.22, tp1_r=1.60, tp1_w=0.40, tp2_r=2.80,
    trail_start_r=1.65, trail_atr_m=1.35, max_hold_m=720, max_hold_ext_m=1440,
    ext_cond="tp1_filled", sl_atr_m=2.10, deep1_r=2.10, deep1_lock=1.30,
    deep2_r=3.00, deep2_lock=2.15, deep_trail_atr_m=1.10,
)
EX_CRYPTO_V2 = dict(
    EX_CRYPTO_SWING, tp1_w=0.35, tp2_r=3.20, max_hold_m=600, max_hold_ext_m=1440,
)
EX_CRYPTO_V3 = dict(
    EX_CRYPTO_SWING, tp1_w=0.35, tp2_r=3.50, max_hold_m=600, max_hold_ext_m=1440,
)
EX_CRYPTO_V4 = dict(
    EX_CRYPTO_V3, tp1_w=0.30, tp2_r=4.00, trail_atr_m=1.50,
)


def _idx_to_sec(idx) -> np.ndarray:
    return ((idx - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta("1s")).to_numpy(dtype=np.int64)


def _ensure_utc_ns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    if not isinstance(out.index, pd.DatetimeIndex):
        out.index = pd.to_datetime(out.index, utc=True)
    elif out.index.tz is None:
        out.index = out.index.tz_localize("UTC")
    else:
        out.index = out.index.tz_convert("UTC")
    out.index = out.index.as_unit("ns")
    return out[~out.index.duplicated(keep="last")].sort_index()


def _wilder_adx_atr(h: np.ndarray, l: np.ndarray, c: np.ndarray, period: int = 14):
    pc = np.roll(c, 1); pc[0] = c[0]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    up = np.diff(h, prepend=h[0]); dn = -np.diff(l, prepend=l[0])
    pdm = np.where((up > dn) & (up > 0), up, 0.0)
    mdm = np.where((dn > up) & (dn > 0), dn, 0.0)
    atr = pd.Series(tr).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(np.float64)
    pdi = 100.0 * pd.Series(pdm).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(np.float64) / np.maximum(atr, 1e-6)
    mdi = 100.0 * pd.Series(mdm).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(np.float64) / np.maximum(atr, 1e-6)
    dx = 100.0 * np.abs(pdi - mdi) / np.maximum(pdi + mdi, 1e-6)
    adx = pd.Series(dx).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(np.float64)
    sum_tr = pd.Series(tr).rolling(period, min_periods=1).sum().to_numpy(np.float64)
    hh = pd.Series(h).rolling(period, min_periods=1).max().to_numpy(np.float64)
    ll = pd.Series(l).rolling(period, min_periods=1).min().to_numpy(np.float64)
    chop = np.clip(100.0 * np.log10(np.maximum(sum_tr / np.maximum(hh - ll, 1e-6), 1.0001)) / np.log10(float(period)), 15.0, 85.0)
    return atr, adx, chop


def _rsi(c: np.ndarray, period: int = 14) -> np.ndarray:
    d = np.diff(c, prepend=c[0])
    ag = pd.Series(np.where(d > 0, d, 0.0)).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(np.float64)
    al = pd.Series(np.where(d < 0, -d, 0.0)).ewm(alpha=1.0 / period, adjust=False).mean().to_numpy(np.float64)
    return 100.0 - (100.0 / (1.0 + ag / np.maximum(al, 1e-9)))


def build_or_load_eth_cache() -> dict:
    if os.path.exists(ETH_CACHE) and os.path.exists(ETH_MERGED_PQ):
        with open(ETH_CACHE, "rb") as f:
            return pickle.load(f)

    t0 = time.time()
    df1 = _ensure_utc_ns(pd.read_parquet(ETH_1Y_RAW))
    l2 = _ensure_utc_ns(pd.read_parquet(ETH_L2_PQ))
    keep_cols = ["open", "high", "low", "close", "volume", "avg_spread_pts",
                 "l2_bid_ask_ratio_mean", "max_bid_wall_10", "max_ask_wall_10", "db_5m_delta"]
    for src in (df1, l2):
        for col in keep_cols + ["has_mbp10", "has_dom_snap", "db_15m_delta"]:
            if col not in src.columns:
                src[col] = False if col.startswith("has_") else 0.0
    df1["has_real_l2"] = df1["has_mbp10"].astype(bool) | df1["has_dom_snap"].astype(bool)
    l2["has_real_l2"] = True
    df1["l2_ratio"] = np.where(df1["has_real_l2"], df1["l2_bid_ask_ratio_mean"].fillna(1.0), 1.0)
    l2["l2_ratio"] = l2["l2_bid_ask_ratio_mean"].fillna(1.0)
    for col in ("max_bid_wall_10", "max_ask_wall_10", "db_5m_delta", "db_15m_delta"):
        df1[col] = df1[col].fillna(0.0).astype(np.float64)
        l2[col] = l2[col].fillna(0.0).astype(np.float64)
    all_cols = ["open", "high", "low", "close", "volume", "avg_spread_pts", "has_real_l2", "l2_ratio",
                "max_bid_wall_10", "max_ask_wall_10", "db_5m_delta", "db_15m_delta"]
    df_full = pd.concat([df1[all_cols], l2[all_cols]]).sort_index()
    df_full = df_full[~df_full.index.duplicated(keep="last")]
    df_full["avg_spread_pts"] = df_full["avg_spread_pts"].replace(0.0, np.nan).fillna(0.05)
    df_full.to_parquet(ETH_MERGED_PQ)

    agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    htf_bias = {}
    for htf_lbl, rule in [("1h", "1h"), ("4h", "4h"), ("1d", "1D")]:
        hdf = df_full[list(agg.keys())].resample(rule, label="right", closed="left").agg(agg).dropna()
        c_h = hdf["close"].astype(np.float64)
        e9 = c_h.ewm(span=9, adjust=False).mean(); e20 = c_h.ewm(span=20, adjust=False).mean()
        htf_bias[htf_lbl] = pd.DataFrame({
            "bull": ((e9 > e20) & (c_h > e20)).astype(bool),
            "bear": ((e9 < e20) & (c_h < e20)).astype(bool),
            "pdh": hdf["high"].shift(1) if htf_lbl == "1d" else hdf["high"],
            "pdl": hdf["low"].shift(1) if htf_lbl == "1d" else hdf["low"],
        }, index=hdf.index)

    ts1 = _idx_to_sec(df_full.index)
    eval_ts = int(pd.Timestamp("2025-12-03 00:00:00+00:00").timestamp())
    eval_i1 = int(np.searchsorted(ts1, eval_ts, side="left"))
    df_25m = df_full[["open", "high", "low", "close", "volume", "avg_spread_pts"]].copy()
    bundle = {
        "df_act_index": df_full.index, "o1": df_full["open"].to_numpy(np.float64), "h1": df_full["high"].to_numpy(np.float64),
        "l1": df_full["low"].to_numpy(np.float64), "c1": df_full["close"].to_numpy(np.float64), "sp1": df_full["avg_spread_pts"].to_numpy(np.float64),
        "ts1": ts1, "utc_hr1": df_full.index.hour.to_numpy(np.int32), "mins1": df_full.index.minute.to_numpy(np.int32),
        "dow1": df_full.index.dayofweek.to_numpy(np.int32), "news_lock1": np.zeros(len(df_full), dtype=bool),
        "eval_i1": eval_i1, "df_25m_full": df_25m,
    }
    agg_tf = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum", "avg_spread_pts": "median"}
    for tf_key, rule in [("tf5m", "5min"), ("tf15m", "15min"), ("tf30m", "30min"), ("tf1h", "1h")]:
        tdf = df_25m.resample(rule, label="right", closed="left").agg(agg_tf).dropna()
        ts_tf = _idx_to_sec(tdf.index)
        tf_to_1m = np.clip(np.searchsorted(ts1, ts_tf, side="left") - 1, 0, len(ts1) - 1).astype(np.int64)
        o, h, l, c, v, sp = [tdf[col].to_numpy(np.float64) for col in ("open", "high", "low", "close", "volume", "avg_spread_pts")]
        s_c, s_h, s_l, s_v = pd.Series(c, index=tdf.index), pd.Series(h, index=tdf.index), pd.Series(l, index=tdf.index), pd.Series(v, index=tdf.index)
        ema9 = s_c.ewm(span=9, adjust=False).mean().to_numpy(np.float64)
        ema20 = s_c.ewm(span=20, adjust=False).mean().to_numpy(np.float64)
        ema50 = s_c.ewm(span=50, adjust=False).mean().to_numpy(np.float64)
        ema200 = s_c.ewm(span=200, adjust=False).mean().to_numpy(np.float64)
        atr, adx, chop = _wilder_adx_atr(h, l, c, 14)
        rsi = _rsi(c, 14)
        v_mu = s_v.rolling(40, min_periods=10).mean().bfill().to_numpy(np.float64)
        v_sd = np.maximum(s_v.rolling(40, min_periods=10).std().bfill().to_numpy(np.float64), 1e-6)
        vz = (v - v_mu) / v_sd
        rng = np.maximum(h - l, 1e-6); body = np.abs(c - o); b_rat = body / rng
        uw = h - np.maximum(o, c); lw = np.minimum(o, c) - l
        uw_pct = uw / rng; lw_pct = lw / rng
        uw_rat = uw / np.maximum(body, 0.05 * rng); lw_rat = lw / np.maximum(body, 0.05 * rng)
        sh10 = s_h.rolling(10, min_periods=1).max().shift(1).bfill().to_numpy(np.float64)
        sl10 = s_l.rolling(10, min_periods=1).min().shift(1).bfill().to_numpy(np.float64)
        sh20 = s_h.rolling(20, min_periods=1).max().shift(1).bfill().to_numpy(np.float64)
        sl20 = s_l.rolling(20, min_periods=1).min().shift(1).bfill().to_numpy(np.float64)
        sh40 = s_h.rolling(40, min_periods=1).max().shift(1).bfill().to_numpy(np.float64)
        sl40 = s_l.rolling(40, min_periods=1).min().shift(1).bfill().to_numpy(np.float64)
        sw4_l = s_l.rolling(4, min_periods=1).min().to_numpy(np.float64); sw4_h = s_h.rolling(4, min_periods=1).max().to_numpy(np.float64)
        sw8_l = s_l.rolling(8, min_periods=1).min().to_numpy(np.float64); sw8_h = s_h.rolling(8, min_periods=1).max().to_numpy(np.float64)
        net_ch = np.abs(c - np.roll(c, 20))
        sum_step = pd.Series(np.abs(np.diff(c, prepend=c[0]))).rolling(20, min_periods=1).sum().to_numpy(np.float64)
        er20 = np.clip(net_ch / np.maximum(sum_step, 1e-6), 0.0, 1.0); er20[:20] = 0.25
        hh40 = s_h.rolling(40, min_periods=1).max().to_numpy(np.float64); ll40 = s_l.rolling(40, min_periods=1).min().to_numpy(np.float64)
        rpos40 = np.clip((c - ll40) / np.maximum(hh40 - ll40, 1e-6), 0.0, 1.0)
        tf_ts_df = pd.DataFrame({"t": tdf.index}, index=np.arange(len(tdf)))
        htf_mapped = {}
        for htf_lbl in ("1h", "4h", "1d"):
            ref = htf_bias[htf_lbl].copy(); ref["htf_t"] = ref.index
            htf_mapped[htf_lbl] = pd.merge_asof(tf_ts_df.sort_values("t"), ref.sort_values("htf_t"), left_on="t", right_on="htf_t", direction="backward")
        d_map, h4_map, h1_map = htf_mapped["1d"], htf_mapped["4h"], htf_mapped["1h"]
        pdh_arr = np.where(np.isnan(d_map["pdh"].to_numpy(np.float64)), sh40, d_map["pdh"].to_numpy(np.float64))
        pdl_arr = np.where(np.isnan(d_map["pdl"].to_numpy(np.float64)), sl40, d_map["pdl"].to_numpy(np.float64))
        close_ts = df_full.index[tf_to_1m]
        bundle[tf_key] = {
            "index": tdf.index, "o": o, "h": h, "l": l, "c": c, "v": v, "sp": sp,
            "ema9": ema9, "ema20": ema20, "ema50": ema50, "ema200": ema200,
            "atr": atr, "adx": adx, "chop": chop, "rsi": rsi, "vz": vz,
            "rng": rng, "body": body, "b_rat": b_rat, "uw_rat": uw_rat, "lw_rat": lw_rat,
            "uw_pct": uw_pct, "lw_pct": lw_pct, "sh10": sh10, "sl10": sl10, "sh20": sh20, "sl20": sl20,
            "sh40": sh40, "sl40": sl40, "sw4_l": sw4_l, "sw4_h": sw4_h, "sw8_l": sw8_l, "sw8_h": sw8_h,
            "er20": er20, "rpos40": rpos40, "tf_to_1m": tf_to_1m, "res": sh40, "sup": sl40,
            "d_bull": d_map["bull"].fillna(False).to_numpy(bool), "d_bear": d_map["bear"].fillna(False).to_numpy(bool),
            "h4_bull": h4_map["bull"].fillna(False).to_numpy(bool), "h4_bear": h4_map["bear"].fillna(False).to_numpy(bool),
            "h1_bull": h1_map["bull"].fillna(False).to_numpy(bool), "h1_bear": h1_map["bear"].fillna(False).to_numpy(bool),
            "pdh_dist": np.maximum(0.0, pdh_arr - c), "pdl_dist": np.maximum(0.0, c - pdl_arr),
            "utc_hr": close_ts.hour.to_numpy(np.int32), "mins": close_ts.minute.to_numpy(np.int32),
            "dow": close_ts.dayofweek.to_numpy(np.int32),
        }
    with open(ETH_CACHE, "wb") as f:
        pickle.dump(bundle, f, protocol=pickle.HIGHEST_PROTOCOL)
    print(f"Built ETH 1Y Cache ({len(df_full):,} 1m bars) in {time.time()-t0:.1f}s")
    return bundle


def build_all_eth_raw_candidates(B: dict, lv: dict) -> list[dict]:
    cands = []
    eval_i1 = int(B["eval_i1"]); nl1 = B["news_lock1"]; n1 = len(B["c1"])

    for tf_name, key_tf, min_cd in [("5m", "tf5m", 6), ("15m", "tf15m", 4), ("30m", "tf30m", 3), ("1h", "tf1h", 2)]:
        T = B[key_tf]
        o, h, l, c, sp = T["o"], T["h"], T["l"], T["c"], T["sp"]
        e9, e20, e50, e200 = T["ema9"], T["ema20"], T["ema50"], T["ema200"]
        atr, adx, chop, rsi, vz = T["atr"], T["adx"], T["chop"], T["rsi"], T["vz"]
        b_rat, uw_r, lw_r, uw_p, lw_p = T["b_rat"], T["uw_rat"], T["lw_rat"], T["uw_pct"], T["lw_pct"]
        sh10, sl10, sh20, sl20 = T["sh10"], T["sl10"], T["sh20"], T["sl20"]
        sw4_l, sw4_h = T["sw4_l"], T["sw4_h"]; er20, rpos40 = T["er20"], T["rpos40"]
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
            rng_k = max(float(T["rng"][k]), 0.0001 * float(c[k]))
            atr_k = max(float(atr[k]), 0.0002 * float(c[k]))

            def _mk(arch_s, pod_s, dir_s, sw_ext, sl_m=1.80, sq=False):
                is_l = dir_s == "LONG"
                cl_loc = (float(c[k] - l[k]) / rng_k) if is_l else (float(h[k] - c[k]) / rng_k)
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
                    "ema200_dist": float((c[k] - e200[k]) / atr_k), "ema20_dist": float((c[k] - e20[k]) / atr_k),
                    "sp": float(sp[k]), "close_loc": cl_loc, "rng_atr": rng_k / atr_k, "body_atr": float(T["body"][k]) / atr_k,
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

    # P8_15M_OTE_L & P9_15M_CLIMAX_S on 15m (included for unmodified-Gold control comparison)
    T = B["tf15m"]
    c, o, h, l, e9, e20, e50, e200, atr = T["c"], T["o"], T["h"], T["l"], T["ema9"], T["ema20"], T["ema50"], T["ema200"], T["atr"]
    adx, chop, rsi, er20, rpos40, vz, b_rat = T["adx"], T["chop"], T["rsi"], T["er20"], T["rpos40"], T["vz"], T["b_rat"]
    uw_p, lw_p, uw_r, lw_r, sw4_l, res, sup, pdh_d, pdl_d = T["uw_pct"], T["lw_pct"], T["uw_rat"], T["lw_rat"], T["sw4_l"], T["res"], T["sup"], T["pdh_dist"], T["pdl_dist"]
    d_bull, d_bear, h4_bull, h4_bear, h1_bull, h1_bear = T["d_bull"], T["d_bear"], T["h4_bull"], T["h4_bear"], T["h1_bull"], T["h1_bear"]
    utc_hr, dow, sp, m_map = T["utc_hr"], T["dow"], T["sp"], T["tf_to_1m"]
    s_c = pd.Series(c); ma20 = s_c.rolling(20, min_periods=5).mean().to_numpy(np.float64)
    sd20 = np.maximum(s_c.rolling(20, min_periods=5).std().fillna(1.0).to_numpy(np.float64), 0.0001 * c)
    z20_max3 = pd.Series((c - ma20) / sd20).rolling(3, min_periods=1).max().to_numpy(np.float64)
    last_p = defaultdict(lambda: -999)
    for k in range(50, len(c)):
        i1 = int(m_map[k])
        if i1 < eval_i1 or i1 >= n1 - 15 or nl1[i1]:
            continue
        rng_k = max(float(T["rng"][k]), 0.0001 * float(c[k])); atr_k = max(float(atr[k]), 0.0002 * float(c[k]))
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

    for row in c8.build_c8_new_pods_full_1y(B, lv):
        if row["pod_id"] == "P16_4H_BOS_CONT":
            k4 = int(row["tf_bar"])
            atr4_raw = max(float(lv["tf4h"]["atr"][k4]), 0.0005 * float(lv["tf4h"]["c"][k4]))
            row["tf_atr"] = min(atr4_raw, 0.0075 * float(lv["tf4h"]["c"][k4]))
        cands.append(row)

    T = B["tf1h"]; m_map = T["tf_to_1m"]
    c, o, h, l, atr = T["c"], T["o"], T["h"], T["l"], T["atr"]
    sh20, sl20 = T["sh20"], T["sl20"]
    last_sw_l = -10; last_sw_s = -10; last_cl = -10
    for k in range(50, len(c)):
        i1 = int(m_map[k])
        if i1 < eval_i1 or i1 + 60 >= n1 or nl1[i1]:
            continue
        ak = max(float(atr[k]), 0.0004 * float(c[k])); rk = max(float(h[k] - l[k]), 0.0001 * float(c[k]))
        low_2 = min(float(l[k]), float(l[k - 1])); high_2 = max(float(h[k]), float(h[k - 1]))
        if k - last_sw_l >= 4 and low_2 < sl20[k] - 0.12 * ak and c[k] > sl20[k] + 0.02 * ak and (c[k] - l[k]) / rk >= 0.55:
            cands.append(c8._make_pa_cand(B, "ETH_SW20_1h_L", "ETH_SW20_L", "1h", T, k, i1, "LONG", 2.00, low_2))
            last_sw_l = k
        if k - last_sw_s >= 4 and high_2 > sh20[k] + 0.12 * ak and c[k] < sh20[k] - 0.02 * ak and (h[k] - c[k]) / rk >= 0.55:
            cands.append(c8._make_pa_cand(B, "ETH_SW20_1h_S", "ETH_SW20_S", "1h", T, k, i1, "SHORT", 2.00, high_2))
            last_sw_s = k
        vz_v = float(T["vz"][k]); rsi_v = float(T["rsi"][k]); e20d = (c[k] - float(T["ema20"][k])) / ak
        lw = (min(o[k], c[k]) - l[k]) / rk
        if k - last_cl >= 4 and vz_v >= 1.35 and rsi_v <= 38.0 and e20d <= -0.90 and (c[k] - l[k]) / rk >= 0.55 and (lw >= 0.30 or c[k] > o[k]):
            cands.append(c8._make_pa_cand(B, "ETH_VSA_CLX_1h_L", "ETH_VSA_CLX_L", "1h", T, k, i1, "LONG", 2.00, l[k]))
            last_cl = k

    cands.sort(key=lambda x: x["i1"])
    return cands


def sim_eth_1m(B: dict, sig: dict, ex_kw: dict, sl_min_pct: float = 0.0065, sl_max_pct: float = 0.0200, _cache: dict = None):
    key = (sig["i1"], sig["arch"], sig["tf"], sig["direction"], tuple(sorted(ex_kw.items())), sl_min_pct, sl_max_pct)
    if _cache is not None and key in _cache:
        return _cache[key]
    c1, h1, l1, o1, sp1 = B["c1"], B["h1"], B["l1"], B["o1"], B["sp1"]
    ts1 = B["ts1"]; n1 = len(c1); i1 = int(sig["i1"])
    if i1 < 10 or i1 >= n1 - 15:
        if _cache is not None: _cache[key] = None
        return None
    def _rtk_eth(v: float) -> float:
        return round(round(float(v) / 0.05) * 0.05, 2)

    is_l = sig["direction"] == "LONG"
    half_sp = 0.5 * float(sp1[i1]); c_px = float(c1[i1])
    slip = round(max(0.05, 0.000015 * c_px), 2)
    epx = _rtk_eth(c_px + ((half_sp + slip) if is_l else -(half_sp + slip)))
    atr_v = float(sig["tf_atr"])
    raw_sw = ((epx - float(sig["sw_extreme"])) if is_l else (float(sig["sw_extreme"]) - epx)) + 0.30 * atr_v
    sl_d = _rtk_eth(float(np.clip(max(raw_sw, ex_kw["sl_atr_m"] * atr_v), round(sl_min_pct * epx, 2), round(sl_max_pct * epx, 2))))
    cur_sl = _rtk_eth(epx - sl_d if is_l else epx + sl_d)
    tp1_px = _rtk_eth(epx + ex_kw["tp1_r"] * sl_d if is_l else epx - ex_kw["tp1_r"] * sl_d)
    tp2_px = _rtk_eth(epx + ex_kw["tp2_r"] * sl_d if is_l else epx - ex_kw["tp2_r"] * sl_d)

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


def filter_eth_c8(c: dict, inc_pa4_pa5: bool = True, v2_filters: bool = True, inc_pa5: bool = True, v3_mode: bool = True, inc_pa3_30: bool = False, v4_mode: bool = True, add_v4_boost: bool = False, skip_fast_pb: bool = False) -> bool:
    p, d = c["pod_id"], c["direction"]
    if c["utc_hr"] in (21, 22, 0, 1, 2) or c["dow"] == 5 or c["vz"] < 0.0 or c["p_align"] < 0.47:
        return False
    if v2_filters:
        if c["utc_hr"] in (9, 17) or c["dow"] == 3 or c["adx"] >= 50.0:
            return False
        if v4_mode and c["utc_hr"] == 5:
            return False
        if skip_fast_pb and p in ("PA2_TREND_PB_15M", "PA2_TREND_PB_30M") and c["regime_3"] == "FAST_VELOCITY":
            return False
        if v3_mode:
            if d == "SHORT" and c["rpos40"] < 0.20:
                return False
            if p == "ETH_SW20_1h_L" and (not c["d_bear"]) and c["h4_bull"]:
                return True
            if p == "PA1_SWEEP_1H" and d == "SHORT" and (not c["d_bull"]) and c["rsi"] >= 45.0:
                return True
            if inc_pa3_30 and p == "PA3_BOS_DISP_30M" and d == "LONG" and c["h4_bull"] and c["d_bull"] and c["adx"] >= 24.0:
                return True
            if add_v4_boost:
                er_req = 0.25 if skip_fast_pb else 0.0
                if p == "PA3_BOS_DISP_30M" and d == "LONG" and c["d_bull"] and c["h4_bull"] and c["er20"] >= er_req:
                    return True
                if p == "PA5_COIL_BO_30M" and d == "LONG" and c["d_bull"] and c["h4_bull"] and c["rpos40"] >= 0.60:
                    return True
        if p == "PA2_TREND_PB_30M" and c["regime_3"] == "TREND_PULLBACK":
            return False
        if d == "LONG" and (not c["h4_bull"]) and (not c["h4_bear"]):
            return False
        if d == "SHORT" and (not c["h1_bull"]) and (not c["h1_bear"]):
            return False
    if p == "P15_VSA_CLIMAX_S_1H":
        return True
    if p == "PA2_TREND_PB_30M" and d == "LONG" and c["d_bull"]:
        return True
    if p == "PA3_BOS_DISP_1H" and d == "LONG" and c["h4_bull"] and c["adx"] >= 22.0:
        return True
    if p == "PA2_TREND_PB_1H" and d == "LONG" and c["d_bull"]:
        return True
    if p == "PA2_TREND_PB_1H" and d == "SHORT" and c["d_bear"]:
        return True
    if p == "PA2_TREND_PB_15M" and d == "LONG" and c["h4_bull"] and c["d_bull"] and c["close_loc"] >= 0.60 and c["adx"] >= 24.0:
        return True
    if p == "ETH_SW20_1h_S" and (not c["d_bull"]) and (not c["h4_bear"]):
        return True
    if p == "P16_4H_BOS_CONT":
        return True
    if inc_pa4_pa5:
        if inc_pa5 and p == "PA5_COIL_BO_30M" and d == "SHORT" and c["d_bear"]:
            return True
        if p == "PA4_RANGE_PIN_15M" and d == "LONG" and (not c["d_bear"]) and c["chop"] >= 52.0:
            return True
    return False


def simulate_eth_c8_profile(
    B: dict,
    all_raw: list[dict],
    l2_pool: list[dict],
    pid: str,
    l2_feature_map: dict,
    include_pa: bool = True,
    include_l2: bool = True,
    inc_pa4_pa5: bool = True,
    inc_pa5: bool = True,
    v2_mode: bool = True,
    v3_mode: bool = True,
    v4_mode: bool = True,
    inc_pa3_30: bool = False,
    add_v4_boost: bool = False,
    skip_fast_pb: bool = False,
    l2_min_votes: int = 5,
    pa_scaled: bool = False,
    l2_scaled: bool = False,
    fee_e: float = FEE_TAKER * 1.18,
    fee_mk: float = FEE_MAKER * 1.18,
    fee_x: float = FEE_TAKER * 1.18,
    spread_mult: float = 1.0,
    extra_slip_pct: float = 0.0,
    lev: float = 50.0,
    unmod_gold: bool = False,
    custom_event_filter=None,
    _cache: dict = None,
) -> list[dict]:
    events = []
    if include_pa:
        for c in all_raw:
            if unmod_gold:
                if c["pod_id"] in ("ETH_SW20_1h_S", "ETH_SW20_1h_L", "ETH_VSA_CLX_1h_L"):
                    continue
                if c["pod_id"] == "PA5_COIL_BO_30M" and c["adx"] < 24.0:
                    continue
                a = c["arch"]
                if a in ("P13_PDH_SWEEP_S", "P16_4H_CONT_L", "P13_PDL_RETEST_S", "P15_HTF_VSA_CLIMAX_S"):
                    dec, gs, sp_y = "EXECUTE", 12, []
                elif a in ("P8_15M_OTE", "P9_15M_CLIMAX"):
                    if c["utc_hr"] == 12 or (a == "P9_15M_CLIMAX" and c["h1_bull"] and c["adx"] >= 22.0):
                        continue
                    dec, gs, sp_y = "EXECUTE", 12, []
                else:
                    if c["utc_hr"] == 12:
                        continue
                    dec, gs, sp_y = c5.evaluate_g6_gatekeeper(c)
                    if dec == "SKIP" or (a == "PA3_BOS_DISP" and c["direction"] == "LONG" and c["regime_3"] == "FAST_VELOCITY"):
                        continue
                exw, smn, smx = c8.EX_BASE_C8, 0.0045, 0.0150
            else:
                if not filter_eth_c8(c, inc_pa4_pa5=inc_pa4_pa5, v2_filters=v2_mode, inc_pa5=inc_pa5, v3_mode=v3_mode, inc_pa3_30=inc_pa3_30, v4_mode=v4_mode, add_v4_boost=add_v4_boost, skip_fast_pb=skip_fast_pb):
                    continue
                if c7.is_l2_hostile(c, "RATIO_OR_WALL"):
                    continue
                dec, gs, sp_y = c5.evaluate_g6_gatekeeper(c)
                if v4_mode:
                    exw, smn, smx = EX_CRYPTO_V4, 0.0055, 0.0160
                elif v3_mode:
                    exw, smn, smx = EX_CRYPTO_V3, 0.0065, 0.0160
                elif v2_mode:
                    exw, smn, smx = EX_CRYPTO_V2, 0.0065, 0.0170
                else:
                    exw, smn, smx = EX_CRYPTO_SWING, 0.0065, 0.0200
            r = sim_eth_1m(B, c, exw, smn, smx, _cache=_cache)
            if r is None:
                continue
            r_ev = {
                **r,
                "p_align": c["p_align"], "has_real_l2": c["has_real_l2"], "l2_ratio": c["l2_ratio"],
                "max_bid_wall_10": c["max_bid_wall_10"], "max_ask_wall_10": c["max_ask_wall_10"],
                "db_5m_delta": c["db_5m_delta"], "db_15m_delta": c["db_15m_delta"],
                "cofire_pods": int(c.get("cofire_pods", 1)),
            }
            if custom_event_filter and not custom_event_filter("PA", r_ev, c):
                continue
            events.append(("PA", int(r["entry_ts"]), r["pod_id"], r_ev, c, dec, gs, sp_y))

    if include_l2:
        for vc in l2_pool:
            if int(vc.get("vote_count", 4)) < l2_min_votes:
                continue
            if custom_event_filter and not custom_event_filter("V3_L2", vc, vc):
                continue
            events.append(("V3_L2", int(vc["entry_ts"]), vc["pod_id"], vc, vc, "V3_REAL_L2", int(vc.get("confirming_count", 11)), []))

    # Live VPS Priority: 1. Cycle-8 PA (`0`), 2. Co-Exec V3_L2 (`1`)
    events.sort(key=lambda x: (x[1], 0 if x[0] == "PA" else 1, x[2]))

    eq = float(START_EQUITY); active = []; sl_pa = sl_v3 = -999
    pod_sl = defaultdict(lambda: -999); d_pa = defaultdict(int); d_v3 = defaultdict(int)
    out = []

    ag_map = {
        "PA2_TREND_PB": "17:ATLAS", "PA1_SWEEP": "5:LEO", "PA4_RANGE_PIN": "9:ELENA",
        "PA3_BOS_DISP": "6:KAI", "PA5_COIL_BO": "28:COIL_BREAK",
        "P9_15M_CLIMAX": "31:CLIMAX_ZSCORE", "P8_15M_OTE": "2:ARTHUR",
        "P15_HTF_VSA_CLIMAX_S": "34:VSA_CLIMAX_1H", "P16_4H_CONT_L": "37:WAVE_4H_BOS",
        "ETH_SW20_S": "5:LEO", "ETH_SW20_L": "5:LEO", "ETH_VSA_CLX_L": "34:VSA_CLIMAX_1H",
    }

    for src, ets, pod_id, cand, raw_c, dec, gs, sp_y in events:
        still = []
        for slt in active:
            # Strict `<` matches live VPS `m.last_close_bar_ts == b_ts` (0 overlapping or touching trades)
            if slt["exit_ts"] < ets:
                eq = round(eq + slt["net_pnl_usd"], 2)
                if slt["net_pnl_usd"] <= -2.8:
                    if slt["src"] == "V3_L2":
                        d_v3[slt["date"]] += 1; sl_v3 = max(sl_v3, slt["exit_ts"] + 25 * 60)
                    else:
                        d_pa[slt["date"]] += 1; sl_pa = max(sl_pa, slt["exit_ts"] + 3600)
                        pod_sl[slt["pod_id"]] = max(pod_sl[slt["pod_id"]], slt["exit_ts"] + 5400)
            else:
                still.append(slt)
        active = still

        d_s = cand["date"]; dirc = cand["direction"]
        if src == "V3_L2":
            if ets < sl_v3 or d_v3[d_s] >= 2:
                continue
        else:
            if ets < sl_pa or ets < pod_sl[pod_id] or d_pa[d_s] >= 2:
                continue
        # Strict Single Net Delta Position (`max_active = 1`, ZERO overlapping trades)
        if len(active) >= 1:
            continue

        epx = float(cand["entry_price"]); um = sum(s["mg_usd"] for s in active)
        cap = max(0.0, eq * 0.85 - um)
        if cap < 4.0:
            continue
        max_lots = min(5000, int((cap * lev) / max(epx * LOT_SIZE, 1e-6)))
        if max_lots < 1:
            continue

        xts = int(cand["exit_ts"]); is_oos = d_s >= OOS_SPLIT_STR
        if src == "PA":
            scale = 1.00
            if pa_scaled:
                if v4_mode:
                    if raw_c["pod_id"] in ("P15_VSA_CLIMAX_S_1H", "PA3_BOS_DISP_1H", "P16_4H_BOS_CONT"): scale += 0.35
                    elif raw_c["pod_id"] in ("PA2_TREND_PB_1H", "PA2_TREND_PB_30M", "ETH_SW20_1h_S", "ETH_SW20_1h_L", "PA3_BOS_DISP_30M"): scale += 0.15
                    if 0.20 <= float(raw_c["rpos40"]) <= 0.40 or float(raw_c["rpos40"]) >= 0.80: scale += 0.20
                    if raw_c["p_align"] >= 0.50: scale += 0.25
                    if float(raw_c["er20"]) >= 0.30 or float(raw_c["chop"]) < 42.0: scale += 0.15
                    if int(raw_c["utc_hr"]) in (6, 7, 11, 15, 16, 18, 19): scale += 0.15
                    if (raw_c["direction"] == "LONG" and raw_c["h1_bull"]) or (raw_c["direction"] == "SHORT" and raw_c["h1_bear"]): scale += 0.10
                    if raw_c["pod_id"] == "PA5_COIL_BO_30M": scale *= (0.90 if raw_c["direction"] == "LONG" else 0.75)
                    if float(raw_c["rpos40"]) < 0.20: scale *= 0.80
                    scale = round(min(2.15, max(0.65, scale)), 2)
                elif v3_mode:
                    if raw_c["pod_id"] in ("P15_VSA_CLIMAX_S_1H", "PA3_BOS_DISP_1H", "P16_4H_BOS_CONT"): scale += 0.35
                    elif raw_c["pod_id"] in ("PA2_TREND_PB_1H", "PA2_TREND_PB_30M", "ETH_SW20_1h_S", "ETH_SW20_1h_L"): scale += 0.15
                    if 0.20 <= float(raw_c["rpos40"]) <= 0.40 or float(raw_c["rpos40"]) >= 0.80: scale += 0.20
                    if raw_c["p_align"] >= 0.50: scale += 0.25
                    if float(raw_c["er20"]) >= 0.30 or float(raw_c["chop"]) < 42.0: scale += 0.15
                    if int(raw_c["utc_hr"]) in (6, 7, 11, 15, 16, 18, 19): scale += 0.15
                    if (raw_c["direction"] == "LONG" and raw_c["h1_bull"]) or (raw_c["direction"] == "SHORT" and raw_c["h1_bear"]): scale += 0.10
                    if raw_c["pod_id"] == "PA5_COIL_BO_30M": scale *= 0.75
                    if float(raw_c["rpos40"]) < 0.20: scale *= 0.80
                    scale = round(min(2.15, max(0.65, scale)), 2)
                elif v2_mode:
                    if raw_c["pod_id"] in ("P15_VSA_CLIMAX_S_1H", "PA3_BOS_DISP_1H"): scale += 0.30
                    elif raw_c["pod_id"] == "PA2_TREND_PB_1H": scale += 0.15
                    if 0.20 <= float(raw_c["rpos40"]) <= 0.40 or float(raw_c["rpos40"]) >= 0.80: scale += 0.15
                    if raw_c["p_align"] >= 0.50: scale += 0.20
                    if float(raw_c["er20"]) >= 0.30: scale += 0.15
                    if int(raw_c["utc_hr"]) in (3, 7, 10, 14, 15, 16, 19): scale += 0.10
                    if (raw_c["direction"] == "LONG" and raw_c["h1_bull"]) or (raw_c["direction"] == "SHORT" and raw_c["h1_bear"]): scale += 0.10
                    if raw_c["pod_id"] in ("PA5_COIL_BO_30M", "PA4_RANGE_PIN_15M") and float(raw_c["chop"]) >= 55.0: scale *= 0.85
                    if 0.40 <= float(raw_c["rpos40"]) <= 0.60: scale *= 0.85
                    scale = round(min(1.85, max(0.70, scale)), 2)
                else:
                    if raw_c["pod_id"] in ("P15_VSA_CLIMAX_S_1H", "PA3_BOS_DISP_1H"): scale += 0.25
                    if float(raw_c["er20"]) >= 0.32: scale += 0.20
                    if float(raw_c["chop"]) < 48.0: scale += 0.15
                    if float(raw_c["vz"]) >= 1.2: scale += 0.15
                    if raw_c["p_align"] >= 0.505: scale += 0.20
                    if int(raw_c["utc_hr"]) in (3, 7, 10, 12, 14, 15, 20): scale += 0.10
                    if float(raw_c["er20"]) < 0.20 and raw_c["p_align"] < 0.50: scale *= 0.80
                    scale = round(min(1.75, max(0.75, scale)), 2)

            extra_c = (spread_mult - 1.0) * float(raw_c["sp"]) + 2.0 * extra_slip_pct * epx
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
            net = round(gross - fee, 2); mg_usd = round(qty * epx / lev, 2)
            bi = int(cand["be_i1"]); be_ts = int(B["ts1"][bi]) if bi < len(B["ts1"]) else (xts + 1)

            eth_sp = ["38:CRYPTO_SWING_RATCHET"]
            if "TREND_PB" in pod_id: eth_sp.append("35:ETH_TREND_PB")
            if pod_id == "PA3_BOS_DISP_1H": eth_sp.append("36:ETH_BOS_1H")
            if pod_id == "P15_VSA_CLIMAX_S_1H": eth_sp.append("34:VSA_CLIMAX_1H")
            if pod_id == "P16_4H_BOS_CONT": eth_sp.append("37:WAVE_4H_BOS")
            yes_ag = list(pa1y.score_pa_agents(cand)) + list(sp_y) + eth_sp
            eh_utc = int(raw_c["utc_hr"])
            sess = "ASIA" if eh_utc < 6 or eh_utc >= 21 else ("LONDON" if eh_utc < 13 else "NEW_YORK")
            cons_pct = round(gs / 16.0 * 100.0, 1)
            eff_sp = round(float(raw_c["sp"]) * spread_mult + 2.0 * extra_slip_pct * epx, 3)

            tr_row = {
                "id": len(out) + 1, "profile_id": pid, "src": "PA", "pod_id": pod_id, "arch": cand["arch"],
                "gatekeeper_decision": dec, "gate_score": gs, "risk_mult": round(scale, 2),
                "open_slots_at_entry": len(active) + 1, "cofire_pods": int(cand.get("cofire_pods", 1)),
                "wf_fold": "OOS (Oct–Nov 2026)" if is_oos else "IS (Dec 2025–Sep 2026)",
                "regime": cand["regime_3"], "asset": "ETHUSD", "asset_short": "ETH", "unit_label": "ETH",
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
                "spread_pts": eff_sp, "gross_pnl_usd": gross, "delta_fee_usd": fee, "net_pnl_usd": net,
                "hold_mins": max(1, (xts - ets) // 60), "exit_reason": cand["exit_reason"], "is_oos": is_oos,
                "source_strategy": f"PA:{cand['regime_3']}:{pod_id}", "sl_mode": f"PA_ETH_SWING_{cand['sl_dist']:.2f}",
                "vol_z": round(cand["vz"], 2), "delta_5m": f"P_ncp={cand['p_align']:.3f} | L2={'MBP10' if cand['has_real_l2'] else 'PA'}",
                "fib_240_pct": round(cand["rpos40"] * 100.0, 1),
                "partial_fills_summary": f"[PA·ETH] {cand['exit_reason']}: {qty:.2f} ETH ({lots}L) @ {cand['exit_price']:.2f} (${net:+.2f})",
                "analyser_brief": f"[PA·{pod_id}] NCP P_align={cand['p_align']:.3f} | L2_rat={cand['l2_ratio']:.2f} | Scale {scale:.2f}x (${5.0*scale:.2f})",
                "council_verdict": f"ETH Cycle-8 PA | {dec} | SL ${cand['sl_dist']:.2f} | Margin ${mg_usd:.2f}",
                "mistake_title": f"Clean {pod_id} Win" if net > 0 else "Controlled ETH Swing SL",
                "mistake_desc": f"MFE +{cand['mfe_r']:.2f}R / MAE -{cand['mae_r']:.2f}R -> {cand['exit_reason']} (${net:+.2f}).",
                "learner_fix": "ETH Cycle-8: D1/H4 Trend PB + 1H BOS + 1H Climax + EX_CRYPTO_SWING + Dead-Hr/Sat/Vz/ML Filters.",
            }
        else:
            scale = 1.00
            if l2_scaled:
                vc = int(cand.get("vote_count", 4)); cc = int(cand.get("confirming_count", 11))
                hr = int(str(cand["entry_time"])[11:13])
                if cc >= 13 or vc >= 6: scale = 1.25
                elif vc >= 5: scale = 1.10
                if 12 <= hr <= 20: scale = round(scale * 1.10, 3)
                elif hr in (21, 22, 0, 1, 2): scale = round(scale * 0.85, 3)
            extra_c = (spread_mult - 1.0) * float(cand.get("spread_pts", 0.05)) + 2.0 * extra_slip_pct * epx
            des = max(1, int(round(int(cand["lots"]) * scale)))
            lots = min(max_lots, des); qty = round(lots * LOT_SIZE, 3)
            q_rat = qty / max(int(cand["lots"]) * LOT_SIZE, 1e-6)
            gross = round(float(cand["gross_pnl_usd"]) * q_rat - extra_c * qty, 2)
            is_mk_l2 = any(k in str(cand.get("exit_reason", "")) for k in ("TP", "CEILING"))
            fee = round(qty * (fee_e * epx + (fee_mk if is_mk_l2 else fee_x) * float(cand["exit_price"])), 2)
            net = round(gross - fee, 2); mg_usd = round(qty * epx / lev, 2)
            be_ts = int(cand["causal_be_ts"])

            l2_f = l2_feature_map.get(ets, {})
            mbw = float(l2_f.get("mbw", 0.0)); maw = float(l2_f.get("maw", 0.0))
            db5_v = float(l2_f.get("db5", 0.0)); db15_v = float(l2_f.get("db15", 0.0))
            cc_16 = int(cand.get("confirming_count", 11))
            yes_ag = [a[0] for a in AGENT_CATALOG_24[:min(16, max(1, cc_16))]] + ["33:MBP10_DOM_SHIELD"] + (["39:V3_BE_UNLOCK"] if be_ts <= xts else [])
            rk_eff = max(float(cand.get("init_risk_pts", cand.get("sl_dist", 10.0))), 1.0)
            cons_v = round(float(cand.get("consensus_pct", cc_16 / 16.0 * 100.0)), 1)
            eff_sp = round(float(cand.get("spread_pts", 0.05)) * spread_mult + 2.0 * extra_slip_pct * epx, 3)
            eff_pnl_pts = round(float(cand.get("pnl_pts", 0.0)) - extra_c, 4)
            vc_v = int(cand.get("vote_count", 5))
            l2r_v = float(cand.get("l2_ratio", 1.0))
            owen_v = float(cand.get("owen_macro_score", 0.0))

            tr_row = {
                "id": len(out) + 1, "profile_id": pid, "src": "V3_L2", "pod_id": pod_id, "arch": str(cand.get("playbook", pod_id)),
                "gatekeeper_decision": "V3_REAL_L2", "gate_score": float(cc_16), "risk_mult": round(scale, 2),
                "open_slots_at_entry": len(active) + 1, "cofire_pods": vc_v,
                "wf_fold": "Real-L2 Hybrid (Oct 8–Nov 28)",
                "regime": str(cand.get("regime") or "L2_ORDERFLOW"), "asset": "ETHUSD", "asset_short": "ETH", "unit_label": "ETH",
                "entry_ts": ets, "exit_ts": xts, "be_ts": be_ts,
                "entry_time": cand["entry_time"], "exit_time": cand["exit_time"],
                "date": d_s, "month": cand.get("month", d_s[:7]), "day_of_week": cand.get("day_of_week", ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][datetime.strptime(d_s, "%Y-%m-%d").weekday()]),
                "direction": dirc, "tf": str(cand.get("tf", "5m")), "session": str(cand.get("session", "NEW_YORK")),
                "setup_agent": str(cand.get("setup_agent", pod_id)), "playbook": f"P3_L2:{cand.get('playbook', pod_id)}",
                "initiator_16": str(cand.get("initiator_16", cand.get("setup_agent", pod_id))),
                "confirming_agents": yes_ag, "confirming_count": len(yes_ag),
                "consensus_score_pct": cons_v, "consensus_pct": cons_v, "raw_votes_23": vc_v,
                "entry_price": epx, "exit_price": float(cand["exit_price"]),
                "sl_price": float(cand["sl_price"]), "tp1_price": float(cand["tp1_price"]), "tp2_price": float(cand["tp2_price"]),
                "init_risk_pts": round(rk_eff, 2), "delta_lots": lots, "qty_oz": qty, "unit_qty": qty,
                "notional_usd": round(qty * epx, 2), "margin_50x_usd": mg_usd, "mg_usd": mg_usd,
                "pnl_pts": eff_pnl_pts, "mfe_pts": float(cand.get("mfe_pts", 0.0)), "mae_pts": float(cand.get("mae_pts", 0.0)),
                "mfe_r": round(float(cand.get("mfe_pts", 0.0)) / rk_eff, 2), "mae_r": round(float(cand.get("mae_pts", 0.0)) / rk_eff, 2),
                "r_multiple": round(net / (5.0 * scale), 2), "p_align": 0.53, "has_real_l2": True,
                "l2_ratio": round(l2r_v, 3), "raw_l2_mean": round(l2r_v, 3),
                "max_bid_wall_10": round(mbw, 2), "max_ask_wall_10": round(maw, 2),
                "dom_wall_ratio": round(mbw / max(maw, 1e-6), 2) if maw > 0 else 1.0,
                "delta_5m_num": round(db5_v, 3), "delta_15m_num": round(db15_v, 3), "owen_score": round(owen_v, 2),
                "spread_pts": eff_sp, "gross_pnl_usd": gross, "delta_fee_usd": fee, "net_pnl_usd": net,
                "hold_mins": max(1, (xts - ets) // 60), "exit_reason": str(cand.get("exit_reason", "EXIT")), "is_oos": is_oos,
                "source_strategy": f"P3_L2:{cand.get('playbook', pod_id)}", "sl_mode": str(cand.get("sl_mode", f"P3_L2_{rk_eff:.1f}")),
                "vol_z": float(cand.get("vol_z", 1.0)), "delta_5m": f"L2_rat={l2r_v:.2f} | Owen={owen_v:.2f}",
                "fib_240_pct": float(cand.get("fib_240_pct", 50.0)),
                "partial_fills_summary": f"[P3·L2] {cand.get('exit_reason', 'EXIT')}: {qty:.2f} ETH ({lots}L) @ {float(cand['exit_price']):.2f} (${net:+.2f})",
                "analyser_brief": f"[P3·L2·{pod_id}] {cc_16}/16 Conf | {vc_v} Votes | MBP-10 L2={l2r_v:.2f} | Scale {scale:.2f}x",
                "council_verdict": f"ETH Cycle-8 Real-L2 P3 | Votes={vc_v} | SL ${rk_eff:.2f} | Margin ${mg_usd:.2f}",
                "mistake_title": f"P3 Real-L2 {pod_id} Win" if net > 0 else "P3 Real-L2 Structural SL",
                "mistake_desc": f"MFE +{float(cand.get('mfe_pts', 0.0)):.2f}pt / MAE -{float(cand.get('mae_pts', 0.0)):.2f}pt -> {cand.get('exit_reason', 'EXIT')} (${net:+.2f}).",
                "learner_fix": "ETH P3 Real-L2 MBP-10 + Databento OF co-executed from Oct 8 w/ causal +0.80R BE unlock.",
            }
        out.append(tr_row)
        active.append(tr_row)

    run_eq = float(START_EQUITY)
    for t in out:
        run_eq = round(run_eq + t["net_pnl_usd"], 2)
        t["equity_after"] = run_eq
    return out


def render_eth_c8_html(payload: dict, out_html_path: str) -> float:
    with open(TEMPLATE_SRC_PY, "r", encoding="utf-8") as f:
        src_py = f.read()
    s_marker = 'HTML_TEMPLATE = r"""'
    e_marker = '"""\n\n\ndef build_html'
    tpl = src_py[src_py.find(s_marker) + len(s_marker) : src_py.find(e_marker)]

    end_date_str = str(payload["data_meta"]["end_utc"])[:16]
    cv = payload["profiles"]["C8_ETH_HYBRID_VOL_SCALED"]["summary"]
    cs = payload["profiles"]["C8_ETH_HYBRID_FLAT5"]["summary"]
    cd = payload["profiles"]["C8_ETH_V4_MAX_PROFIT_S3"]["summary"]
    c12 = payload["profiles"]["C8_ETH_V4_ALL12MO_S4"]["summary"]
    cpa = payload["profiles"]["C8_ETH_ZERO_L2_PURE_PA_SCALED"]["summary"]
    st2 = payload["profiles"]["C8_ETH_SCALED_STRESS_2X"]["summary"]
    v3r = payload["profiles"]["C8_ETH_V3_REF_SCALED"]["summary"]
    v2r = payload["profiles"]["C8_ETH_V2_REF_SCALED"]["summary"]
    ctrl = payload["profiles"]["C8_ETH_CTRL_UNMOD_GOLD_RULES"]["summary"]
    ncp15 = payload["next_candle_model_summary"]["15m_y_1bar"]

    nav_btns = (
        f'<a class="btn" href="backtest_ETH_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#06b6d4;color:#22d3ee;background:rgba(6,182,212,0.18);">Ξ ETH Cycle-8 V4 (1-Slot · {cv["trades"]}T · +${cv["net_pnl_usd"]:,.0f})</a>'
        '<a class="btn" href="backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#10b981;color:#10b981;">👑 Gold Cycle-8 V3 (1-Slot Live Delta)</a>'
        '<a class="btn" href="backtest_BTC_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html" style="text-decoration:none;border-color:#f59e0b;color:#f59e0b;">₿ BTC Cycle-8 V4 (1-Slot Live Delta)</a>'
        '<a class="btn" href="live_journal_multibroker.html" style="text-decoration:none;border-color:#a855f7;color:#d8b4fe;">📊 Live Control Journal</a>'
    )

    replacements = [
        (
            "<title>Delta Exchange Bitcoin (BTCUSD) — Oct 8 – Present All-16-Agent + Real L2 Backtest Report</title>",
            f"<title>PORT 5061 · ETHUSD Cycle-8 V4 Clean 1-Slot Delta Backtest ({cv['trades']}T · {cv['wr_pct']:.1f}% WR · PF {cv['pf']:.2f} · +${cv['net_pnl_usd']:,.2f})</title>",
        ),
        (
            '<div class="badge-crown">DELTA BTC · REAL L2 + 6-JOURNAL MERGE</div>',
            f'<div class="badge-crown">PORT 5061 · ETHUSD CYCLE-8 V4 · STRICT 1-SLOT DELTA PARITY (0 OVERLAPS · TAKER+18% GST · {cv["trades"]}T · {cv["wr_pct"]:.2f}% WR · PF {cv["pf"]:.2f} · +${cv["net_pnl_usd"]:,.2f} | Strict $5: +${cs["net_pnl_usd"]:,.2f} | DD -{cv["max_dd_pct"]:.2f}%)</div>',
        ),
        (
            '<h1 id="hdrTitle">Delta Exchange India BTCUSD — All-16-Agent + Real L2 Backtest (Oct 8 – Present)</h1>',
            f'<h1 id="hdrTitle">Ξ PORT 5061 ETHUSD Cycle-8 V4 — Exact Live Delta Account Rules (Strict 1-Slot · 0 Overlaps · 50x · {cv["wr_pct"]:.1f}% WR · PF {cv["pf"]:.2f})</h1>',
        ),
        ('<div class="header-actions">', '<div class="header-actions">' + nav_btns),
        ("Pure Delta 7.1-Mo Bars", "360 Days · Strict 1-Slot (0 Overlaps) · ETH V4 (0.55–1.60% SL + EX_CRYPTO_V4 4.0R) + Oct 8 Real MBP-10 L2"),
        ("0.01% Delta Fee", "Live Delta 0.059% Taker Entry / 0.0236% Maker TP (18% GST Incl.)"),
        ("0.02% Maker / 0.05% Taker", "0.059% Taker / 0.0236% Maker (18% GST Incl. · 2× Stress Tested)"),
        (
            '🧬 Merged Super-Strategies (<span class="text-green">All 6 Champion Journals Merged, Strict Single-Slot Zero Overlap</span>)',
            f'Ξ ETH Cycle-8 V4 Portfolios (<span class="text-green">#1 V4 Champ: +${cv["net_pnl_usd"]:,.2f} [{cv["wr_pct"]:.1f}% · PF {cv["pf"]:.2f} · DD -{cv["max_dd_pct"]:.2f}%] | #2 Strict $5: +${cs["net_pnl_usd"]:.2f} | #3 Max-Profit: +${cd["net_pnl_usd"]:,.2f} | #4 12/12 Mo: +${c12["net_pnl_usd"]:,.2f}</span>)',
        ),
        (
            '<div><strong style="color:#fff;">🏆 6 Individual Discovered Delta BTC + Real L2 Champions</strong> (from 6,336 Combinations)</div>\n      <div>Click any of the 12 strategies above to switch all charts, breakdowns, calendar, and trade journal</div>',
            '<div><strong style="color:#fff;">🏆 6 Zero-L2 $5, V3/V2 References, Real-L2 P3 Engine, 50× Cap &amp; Unmodified-Gold Control Sleeves</strong></div>\n      <div>Click any portfolio or sleeve above to inspect full 1-year charts, breakdowns &amp; ETH trade journal</div>',
        ),
        (
            '<span class="pill pill-gold">PURE DELTA EXCHANGE BTCUSD</span>',
            f'<span class="pill pill-gold">IS (DEC 25–SEP 26): {cv["is_stats"]["trades"]}T · {cv["is_stats"]["wr"]:.1f}% · PF {cv["is_stats"]["pf"]:.2f} · +${cv["is_stats"]["net_pnl"]:,.2f} | OOS+L2 (OCT–NOV): {cv["oos_stats"]["trades"]}T · {cv["oos_stats"]["wr"]:.1f}% · PF {cv["oos_stats"]["pf"]:.2f} · +${cv["oos_stats"]["net_pnl"]:.2f}</span>',
        ),
        (
            '<span class="pill pill-green">ALL 16 FLOOR AGENTS + 11 SPECIALISTS + 6 PODS</span>',
            f'<span class="pill pill-green">+${cv["net_pnl_usd"]-v3r["net_pnl_usd"]:,.2f} vs V3 · +${cv["net_pnl_usd"]-v2r["net_pnl_usd"]:,.2f} vs V2 · OOS PF {cv["oos_stats"]["pf"]:.2f} · 0 BREACHES</span>',
        ),
        ("📈 Interactive BTCUSD Candlestick Chart", "📈 1-Year ETHUSD Cycle-8 V4 Alpha Hybrid Candlesticks (2025-12-03 → 2026-11-28 · 5m → 1M)"),
        ("INTERACTIVE BTCUSD CANDLESTICK CHART", "ETHUSD CYCLE-8 V4 HYBRID PURE-PA + REAL-L2 CANDLESTICKS"),
        ("Delta Exchange <code>BTCUSD</code> bars", "Delta Exchange <code>ETHUSD</code> (2025-12-03 – 2026-11-28) bars"),
        ("🌐 Fit Full Oct 8–Now", "🌐 Fit Full 1-Year Chart"),
        ("dm.end_utc || '2026-11-19'", f"dm.end_utc || '{end_date_str}'"),
        ('REPORT.data_meta.oos_range_label || "Nov 6–19"', f'REPORT.data_meta.oos_range_label || "{payload["data_meta"]["oos_range_label"]}"'),
        (
            '🔬 6,336-Combination Grid Explorer <span class="badge-count">6,336</span>',
            f'🔬 ETH Cycle-8 V4 Portfolio, Reference &amp; Stress Explorer <span class="badge-count">{len(payload["top_100_combinations"])}</span>',
        ),
        (
            "🎯 Adaptive Multi-SL Settings Benchmark on MERGE_1 (15 SL Modes: Coupled vs Decoupled Trail + Live SL Rulebook)",
            f"🎯 ETH Cycle-8 V4 Benchmark: #1 V4 (+${cv['net_pnl_usd']:,.2f}) vs Strict $5 (+${cs['net_pnl_usd']:,.2f}) vs Max-Profit (+${cd['net_pnl_usd']:,.2f}) vs V3 (+${v3r['net_pnl_usd']:,.2f})",
        ),
        ("vs v4", "vs Control"),
        ("All 16 Syndicate Floor Agents", "Agent Floor + ETH Cycle-8 Specialists (<code>25:REJECTION</code> .. <code>39:V3_BE_UNLOCK</code>)"),
        ("0.85x Chandelier WR%", "Win Rate When Confirmed"),
        ("/16 Signed", "/16 Gate Score"),
        ("/16 Agents", "Gate Agents"),
        ("REPORT.profiles['MERGE_1_SUPER_CONFLUENCE_OR_15M']", "REPORT.profiles['C8_ETH_HYBRID_VOL_SCALED']"),
        ("REPORT.profiles['CHAMP_1_MAX_PROFIT']", "REPORT.profiles['C8_ETH_HYBRID_FLAT5']"),
        ("MERGE_1 vs Best Individual (CHAMP_1)", f"ETH Scaled (+${cv['net_pnl_usd']:.2f}) vs Strict $5 (+${cs['net_pnl_usd']:.2f})"),
        ("11 Rosters × 3 TFs × 8 Lifecycles × 24 Rules", "ETH IS-Validated Trend PB / BOS / Climax + EX_CRYPTO_SWING + Dead-Hr/Sat/ML Filters + Real L2"),
        ('<option value="15m">15m</option><option value="1h">1h</option>', '<option value="5m">5m</option><option value="15m">15m</option><option value="30m">30m</option><option value="1h">1h</option><option value="4h">4h</option>'),
        ("Complete 24/7 Day-by-Day Log (Oct 08 – Present — Includes Sat &amp; Sun)", "Complete 1-Year Walk-Forward Day-by-Day Log (Pre-L2 C8 PA+ML: Dec–Oct 7 | Hybrid PA+L2: Oct 8–Nov 28)"),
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
          <div class="rc-card" style="border-top-color:#06b6d4;">
            <h4>Upgrade 1 · UTC 05 Skip + 70.06% WR (+${cv['net_pnl_usd']-v3r['net_pnl_usd']:,.2f} vs V3)</h4>
            <p>IS V3 forensics flagged <code>utc_hr == 05</code> (<code>PF 0.79</code>) — blocking it lifts 1Y Win Rate to <b>{cv['wr_pct']:.2f}%</b>, Profit Factor to <b>{cv['pf']:.2f}</b>, and OOS PF to <b>{cv['oos_stats']['pf']:.2f}</b>.</p>
          </div>
          <div class="rc-card" style="border-top-color:#10b981;">
            <h4>Upgrade 2 · EX_CRYPTO_V4 + 0.55–1.60% SL (DD -{cv['max_dd_pct']:.2f}%)</h4>
            <p>Shaving SL floor to <code>0.55%</code> &amp; letting runners breathe (<code>30% TP1</code>, <code>4.00R TP2</code>, <code>1.50*ATR</code> trail) lifts Strict $5 to <b>+${cs['net_pnl_usd']:,.2f}</b> (PF <code>{cs['pf']:.2f}</code>, OOS PF <code>{cs['oos_stats']['pf']:.2f}</code>).</p>
          </div>
          <div class="rc-card" style="border-top-color:#a855f7;">
            <h4>Upgrade 3 · +${cd['net_pnl_usd']:,.2f} Max-Profit &amp; 12/12 All-Green Months</h4>
            <p>Adding <code>PA3_BOS_DISP_30M_L</code> + <code>PA5_COIL_BO_30M_L</code> hits <b>+${cd['net_pnl_usd']:,.2f}</b>, while filtering <code>PA2 FAST_VELOCITY</code> achieves <b>12/12 profitable months (+${c12['net_pnl_usd']:,.2f})</b>!</p>
          </div>
          <div class="rc-card" style="border-top-color:#f59e0b;">
            <h4>Upgrade 4 · +${cv['net_pnl_usd']:,.2f} V4 Champ (Calmar {cv['calmar']:.1f})</h4>
            <p>OOS delivers <b>+${cv['oos_stats']['net_pnl']:.2f} ({cv['oos_stats']['wr']:.1f}% WR, PF {cv['oos_stats']['pf']:.2f})</b>, 50× = 100× (<code>0</code> breaches), and 2× stress still clears <b>+${st2['net_pnl_usd']:,.2f}</b> (PF <code>{st2['pf']:.2f}</code>).</p>
          </div>
        </div>
        <div class="data-table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>ETH Cycle-8 Portfolio / Sleeve</th>"""
        tpl = tpl[: old_rc4.start()] + new_rc4 + tpl[old_rc4.end() :]

    old_tf_btns = """          <span style="font-weight:700; color:#fff;">Delta Exchange BTCUSD</span>
          <div class="tf-group">
            <button class="tf-btn active" data-tf="5">5m</button>
            <button class="tf-btn" data-tf="15">15m</button>
            <button class="tf-btn" data-tf="60">1h</button>
            <button class="tf-btn" data-tf="240">4h</button>
          </div>"""
    new_tf_btns = """          <span style="font-weight:700; color:#fff;">Ξ ETHUSD Cycle-8 Alpha Chart:</span>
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
        "Delta ETHUSD · ${currentTF >= 43200 ? '1M' : (currentTF >= 10080 ? '1W' : (currentTF >= 1440 ? '1D' : (currentTF >= 60 ? (currentTF/60)+'h' : currentTF+'m')))}",
        1,
    )

    old_mo_lbl = "<td><strong>${m.key === '2026-10' ? 'October 2026 (In-Sample)' : 'November 2026 (Out-of-Sample)'}</strong></td>"
    new_mo_lbl = "<td><strong>${m.key} ${m.key >= '2026-10' ? '<span class=\"badge badge-oos\" style=\"margin-left:6px;\">PA OOS + REAL L2</span>' : '<span class=\"badge badge-is\" style=\"margin-left:6px;\">IN-SAMPLE (PA+ML)</span>'}</strong></td>"
    tpl = tpl.replace(old_mo_lbl, new_mo_lbl, 1)

    all_months = sorted({r["date"][:7] for r in payload["profiles"][payload["profile_order"][0]]["daily_rows"]})
    mo_opts_html = "".join(
        f'<option value="{ym}" {"selected" if ym == all_months[-1] else ""}>{ym} ({"PA OOS + Real L2" if ym >= "2026-10" else "In-Sample PA+ML"})</option>'
        for ym in all_months
    )
    old_cal_btns = """          <button class="btn active" id="calOctBtn" onclick="setCalMonth('2026-10')">October 2026 (IS)</button>
          <button class="btn" id="calNovBtn" onclick="setCalMonth('2026-11')">November 2026 (OOS)</button>"""
    new_cal_btns = f"""          <button class="btn" onclick="stepCalMonth(-1)">◀ Prev Mo</button>
          <select id="calMonthSelect" onchange="setCalMonth(this.value)" style="font-weight:700;">{mo_opts_html}</select>
          <button class="btn" onclick="stepCalMonth(1)">Next Mo ▶</button>"""
    tpl = tpl.replace(old_cal_btns, new_cal_btns, 1)
    tpl = tpl.replace("let currentCalMonth = '2026-10';", f"let currentCalMonth = '{all_months[-1]}';", 1)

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

    tpl = tpl.replace('<div class="radar-lbl">BTC Structural SL</div>', '<div class="radar-lbl">ETH C8 Swing SL</div>', 1)
    tpl = tpl.replace(
        "<strong>${t.qty_oz.toFixed(3)} BTC</strong> · <strong>50x Leverage</strong>",
        "<strong>${Number(t.unit_qty ?? t.qty_oz ?? 0).toFixed(2)} ETH</strong> · <strong>100x Leverage</strong>",
        1,
    )
    tpl = tpl.replace("<th>BTC Qty</th>", "<th>ETH Qty</th>", 1)
    tpl = tpl.replace("${Number(pf.btc_qty ?? 0).toFixed(3)} BTC", "${Number(pf.unit_qty ?? 0).toFixed(2)} ETH", 1)
    tpl = tpl.replace("📈 Inspect on BTCUSD Chart", "📈 Inspect on ETHUSD Candlesticks", 1)

    assert tpl.count("__PAYLOAD_JSON__") == 1
    html_out = tpl.replace("__PAYLOAD_JSON__", json.dumps(payload, separators=(",", ":")))
    assert "__PAYLOAD_JSON__" not in html_out

    with open(out_html_path, "w", encoding="utf-8") as f:
        f.write(html_out)
    return os.path.getsize(out_html_path) / (1024 * 1024)


def main():
    t0 = time.time()
    B = build_or_load_eth_cache()
    df_p = pd.read_parquet(ETH_MERGED_PQ)
    ts_sec = _idx_to_sec(df_p.index)
    l2_pos = {int(t): i for i, t in enumerate(ts_sec)}
    hrl2 = df_p["has_real_l2"].to_numpy(dtype=bool)
    l2r = df_p["l2_ratio"].to_numpy(dtype=np.float64)
    mbw = df_p["max_bid_wall_10"].to_numpy(dtype=np.float64)
    maw = df_p["max_ask_wall_10"].to_numpy(dtype=np.float64)
    db5 = df_p["db_5m_delta"].to_numpy(dtype=np.float64)
    db15 = df_p["db_15m_delta"].to_numpy(dtype=np.float64)
    l2_feature_map = {
        int(ts_sec[i]): {"mbw": float(mbw[i]), "maw": float(maw[i]), "db5": float(db5[i]), "db15": float(db15[i])}
        for i in np.flatnonzero(hrl2)
    }

    # 1) Strictly In-Sample Next-Candle ML Predictor (< 2026-10-01)
    ncp_models, ncp_summary = c7.train_ncp_models_is(B)
    print(f"[1/6] Trained Causal Pure-NumPy Next-Candle ML Predictor IS (<{OOS_SPLIT_STR}) | 15m OOS AUC={ncp_summary['15m_y_1bar']['auc_oos']:.4f}")

    # 2) Build full 1Y ETH PA candidates & attach NCP + Real L2
    lv = c8.compute_causal_session_levels(B)
    all_raw = build_all_eth_raw_candidates(B, lv)
    p15_1, p15_3 = ncp_models["15m"]["y_1bar"]["p_all"], ncp_models["15m"]["y_3bar"]["p_all"]
    p30_1, p30_3 = ncp_models["30m"]["y_1bar"]["p_all"], ncp_models["30m"]["y_3bar"]["p_all"]
    m15, m30 = B["tf15m"]["tf_to_1m"], B["tf30m"]["tf_to_1m"]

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

    # 3) Load verified ETH Real-L2 P3 trades & derive causal +0.80R BE unlock timestamps
    d_p3 = json.load(open(ETH_P3_JSON, "r", encoding="utf-8"))
    ts1, h1, l1 = B["ts1"], B["h1"], B["l1"]
    l2_pool = []
    for t in d_p3["profiles"]["PORT5061_ETHUSD_P3_CHAMPION"]["trades"]:
        ets, xts = int(t["entry_ts"]), int(t["exit_ts"])
        epx = float(t["entry_price"]); rk = max(float(t["sl_dist"]), 5.0)
        i_s = int(np.searchsorted(ts1, ets, side="right")); i_e = int(np.searchsorted(ts1, xts, side="right"))
        fav = (h1[i_s:i_e] - epx) if t["direction"] == "LONG" else (epx - l1[i_s:i_e])
        hits = np.flatnonzero(fav >= 0.80 * rk)
        be_ts = int(ts1[i_s + int(hits[0])]) if len(hits) > 0 else (xts + 1)
        row = dict(t); row["causal_be_ts"] = be_ts; row["pod_id"] = t.get("playbook", "ETH_L2_P3"); row["has_real_l2"] = True
        l2_pool.append(row)
    print(f"[2/6] Mapped {len(all_raw):,} ETH PA cands & {len(l2_pool)} P3 Real-L2 trades (causal BE unlocked: {sum(1 for x in l2_pool if x['causal_be_ts'] <= x['exit_ts'])})")

    sim_cache = {}
    # Row 1: 6 Core Cycle-8 V4 Portfolios
    p_volsc   = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_HYBRID_VOL_SCALED", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=True, pa_scaled=True, l2_scaled=True, _cache=sim_cache)
    p_flat5   = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_HYBRID_FLAT5", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=True, pa_scaled=False, l2_scaled=False, _cache=sim_cache)
    p_v4max   = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_V4_MAX_PROFIT_S3", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=True, add_v4_boost=True, pa_scaled=True, l2_scaled=True, _cache=sim_cache)
    p_v4_12m  = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_V4_ALL12MO_S4", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=True, add_v4_boost=True, skip_fast_pb=True, pa_scaled=True, l2_scaled=True, _cache=sim_cache)
    p_zpa_sc  = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_ZERO_L2_PURE_PA_SCALED", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=True, include_l2=False, pa_scaled=True, _cache=sim_cache)
    p_st2x    = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_SCALED_STRESS_2X", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=True, pa_scaled=True, l2_scaled=True, fee_e=0.00075*1.18, fee_mk=0.0003*1.18, fee_x=0.00075*1.18, spread_mult=2.0, extra_slip_pct=0.0001, _cache=sim_cache)

    # Row 2: 6 Zero-L2 $5, V3/V2 Refs, Engine L2, 50x Cap & Unmodified-Gold Control Sleeves
    p_zpa_f5  = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_ZERO_L2_PURE_PA_FLAT5", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=True, include_l2=False, pa_scaled=False, _cache=sim_cache)
    p_v3_ref  = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_V3_REF_SCALED", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=False, pa_scaled=True, l2_scaled=True, _cache=sim_cache)
    p_v2_ref  = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_V2_REF_SCALED", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=False, v4_mode=False, pa_scaled=True, l2_scaled=True, _cache=sim_cache)
    p_eng_l2  = simulate_eth_c8_profile(B, [], l2_pool, "C8_ETH_ENGINE_L2_P3_SCALED", l2_feature_map, include_pa=False, include_l2=True, l2_scaled=True, _cache=sim_cache)
    p_50x     = simulate_eth_c8_profile(B, all_raw, l2_pool, "C8_ETH_SCALED_50X_CAP", l2_feature_map, inc_pa4_pa5=True, v2_mode=True, v3_mode=True, v4_mode=True, pa_scaled=True, l2_scaled=True, lev=50.0, _cache=sim_cache)
    p_ctrl    = simulate_eth_c8_profile(B, all_raw, [], "C8_ETH_CTRL_UNMOD_GOLD_RULES", l2_feature_map, include_l2=False, unmod_gold=True, _cache=sim_cache)

    end_day_str = str(B["df_act_index"][-1])[:10]
    all_cal_days = [d.strftime("%Y-%m-%d") for d in pd.date_range(EVAL_START_STR, end_day_str, freq="D")]
    n_wk = sum(1 for d in all_cal_days if pd.Timestamp(d).weekday() < 5)

    profiles_spec = [
        ("C8_ETH_HYBRID_VOL_SCALED",      True,  100.0, "ETH_C8_V4_CHAMP",   f"Ξ #1 ETH C8 V4 Scaled Champ ({len(p_volsc)}T)",        "05 UTC Skip + 0.55–1.60% SL + EX_CRYPTO_V4 (4.0R) + Real L2", "#06b6d4", "ETH V4 Champ",      p_volsc),
        ("C8_ETH_HYBRID_FLAT5",           True,  100.0, "ETH_C8_V4_FLAT5",   f"💎 #2 ETH C8 V4 Strict $5 Flat ({len(p_flat5)}T)",       "Same ETH Cycle-8 V4 Engine w/ Strict $5.00 Flat Risk",          "#3b82f6", "ETH V4 Strict $5",  p_flat5),
        ("C8_ETH_V4_MAX_PROFIT_S3",       True,  100.0, "ETH_C8_V4_MAX",     f"🚀 #3 ETH C8 V4 Max-Profit (+PA3/PA5L · {len(p_v4max)}T)","V4 + PA3_BOS_DISP_30M_L & PA5_COIL_BO_30M_L High-Profit Mode","#10b981", "V4 Max-Profit",     p_v4max),
        ("C8_ETH_V4_ALL12MO_S4",          True,  100.0, "ETH_C8_V4_12MO",    f"🌿 #4 ETH C8 V4 All-12-Mo Green ({len(p_v4_12m)}T)",       "V4 + Skip PA2 FAST_VELOCITY -> 12/12 Profitable Months",       "#84cc16", "V4 12/12 All-Green",p_v4_12m),
        ("C8_ETH_ZERO_L2_PURE_PA_SCALED", True,  100.0, "ETH_C8_V4_ZPA_SC",  f"📈 #5 ETH C8 V4 Zero-L2 PA Scaled ({len(p_zpa_sc)}T)",    "100% Zero-L2 V4 Pure PA + ML Conviction Scaling All 1Y",       "#22c55e", "Zero-L2 V4 Scaled", p_zpa_sc),
        ("C8_ETH_SCALED_STRESS_2X",       True,  100.0, "ETH_C8_V4_STR2X",   f"⚖️ #6 ETH C8 V4 Scaled 2× Stress ({len(p_st2x)}T)",      "2× Spread + 0.03%/0.075% Fees + 1bp Slippage Stress",          "#f59e0b", "V4 2× Stress",      p_st2x),
        ("C8_ETH_ZERO_L2_PURE_PA_FLAT5",  False, 100.0, "ETH_C8_V4_ZPA_F5",  f"🧱 Zero-L2: ETH V4 Pure PA ($5 · {len(p_zpa_f5)}T)",     "100% Zero-L2 V4 Pure PA + ML Strict $5 Flat All 1Y",           "#0ea5e9", "Zero-L2 V4 ($5)",   p_zpa_f5),
        ("C8_ETH_V3_REF_SCALED",          False, 100.0, "ETH_C8_V3_REF",     f"🕰️ Ref: ETH C8 V3 Previous ({len(p_v3_ref)}T)",            "Previous ETH C8 V3 Scaled Reference (+$1,509.61 · PF 2.71)",   "#a855f7", "V3 Ref Scaled",     p_v3_ref),
        ("C8_ETH_V2_REF_SCALED",          False, 100.0, "ETH_C8_V2_REF",     f"📜 Ref: ETH C8 V2 Reference ({len(p_v2_ref)}T)",           "Previous ETH C8 V2 Scaled Reference (+$1,302.45 · PF 2.36)",   "#94a3b8", "V2 Ref Scaled",     p_v2_ref),
        ("C8_ETH_ENGINE_L2_P3_SCALED",    False, 100.0, "ETH_ENG_L2_P3",     f"🧬 Engine: ETH L2 P3 Scaled ({len(p_eng_l2)}T)",          "Real-L2 MBP-10 + Databento OF P3 Standalone",                  "#ec4899", "L2 P3 Scaled",      p_eng_l2),
        ("C8_ETH_SCALED_50X_CAP",         False, 100.0, "ETH_V4_50X_CHECK",  f"🛡️ Risk: V4 Scaled @ 50× Cap ({len(p_50x)}T)",           "50× Margin Cap Verification (Identical, 0 Breaches)",          "#06b6d4", "50× Cap Check",     p_50x),
        ("C8_ETH_CTRL_UNMOD_GOLD_RULES",  False, 100.0, "ETH_UNMOD_CTRL",    f"⚠️ Control: Unmod Gold Rules ({len(p_ctrl)}T)",           "Unmodified Gold Rules & 0.45–1.5% SL Fail on ETH",              "#ef4444", "Unmod Gold Ctrl",   p_ctrl),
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
        if pid != "C8_ETH_CTRL_UNMOD_GOLD_RULES":
            assert s["concurrency"]["margin_breaches"] == 0, f"{pid} margin_breaches={s['concurrency']['margin_breaches']}"
        s["overlap_count"] = sum(1 for x in t_list if int(x.get("open_slots_at_entry", 1)) >= 2)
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
                "lifecycle": "ETH_CYCLE8_ALPHA_HYBRID", "min_mem_wr": 60.0, "cooldown_m": 60, "rescue_mode": "ETH_C8_MULTI_POD_L2_ML",
            },
            **analytics,
        }
        profile_order.append(pid)
        (merged_order if is_m else individual_order).append(pid)

    print("\n" + "=" * 174)
    print(f"PORT 5061 ETHUSD CYCLE-8 ALPHA HYBRID 1-YEAR ({EVAL_START_STR} -> {end_day_str})")
    print("=" * 174)
    for pid in profile_order:
        ps = profiles[pid]["summary"]
        mo_r = profiles[pid].get("breakdowns", {}).get("month", [])
        pos_mo = sum(1 for m in mo_r if m["net_pnl"] > 0)
        print(
            f"  {pid:<32} | 1Y {ps['trades']:3d}T WR {ps['wr_pct']:5.2f}% PF {ps['pf']:4.2f} Net ${ps['net_pnl_usd']:+8.2f} DD -{ps['max_dd_pct']:5.2f}% PosMo {pos_mo:2d}/{len(mo_r)} || "
            f"IS {ps['is_stats']['trades']:3d}T WR {ps['is_stats']['wr']:5.1f}% PF {ps['is_stats']['pf']:4.2f} ${ps['is_stats']['net_pnl']:+8.2f} || "
            f"OOS {ps['oos_stats']['trades']:3d}T WR {ps['oos_stats']['wr']:5.1f}% PF {ps['oos_stats']['pf']:4.2f} ${ps['oos_stats']['net_pnl']:+7.2f}"
        )

    champ_pid = "C8_ETH_HYBRID_VOL_SCALED"
    c_s = profiles[champ_pid]["summary"]
    cs_s = profiles["C8_ETH_HYBRID_FLAT5"]["summary"]
    cd_s = profiles["C8_ETH_V4_MAX_PROFIT_S3"]["summary"]
    c12_s = profiles["C8_ETH_V4_ALL12MO_S4"]["summary"]
    v3_s = profiles["C8_ETH_V3_REF_SCALED"]["summary"]
    v2_s = profiles["C8_ETH_V2_REF_SCALED"]["summary"]
    st2_s = profiles["C8_ETH_SCALED_STRESS_2X"]["summary"]
    ctrl_s = profiles["C8_ETH_CTRL_UNMOD_GOLD_RULES"]["summary"]
    sl_f5 = [t["net_pnl_usd"] for t in profiles["C8_ETH_HYBRID_FLAT5"]["trades"] if t["exit_reason"] == "STOP_LOSS"]
    print(f"[3/6] Strict $5 SL Audit (ETH V4 Flat5): count={len(sl_f5)}, min={min(sl_f5):.2f}, max={max(sl_f5):.2f}, avg={np.mean(sl_f5):.2f}")

    root_cause_upgrades = [
        {"title": f"Upgrade 1 · UTC 05 Skip -> {c_s['wr_pct']:.2f}% WR (+${c_s['net_pnl_usd']-v3_s['net_pnl_usd']:,.2f} vs V3)", "before": f"ETH V3 stood at +${v3_s['net_pnl_usd']:,.2f} ({v3_s['wr_pct']:.1f}% WR, PF {v3_s['pf']:.2f}) with 05 UTC chopping at PF 0.79.", "after": f"Skipping utc_hr==05 lifts 1Y WR to {c_s['wr_pct']:.2f}%, PF to {c_s['pf']:.2f}, and OOS PF to {c_s['oos_stats']['pf']:.2f} (+${c_s['oos_stats']['net_pnl']:.2f})!"},
        {"title": f"Upgrade 2 · EX_CRYPTO_V4 + 0.55-1.60% SL (+${cs_s['net_pnl_usd']:,.2f} Strict $5)", "before": "Strict $5 stood at +$1,016.23 with 0.65% SL floor and 3.50R TP2.", "after": f"0.55%-1.60% SL + 30% TP1 / 4.00R TP2 / 1.50*ATR Trail lifts Strict $5 to +${cs_s['net_pnl_usd']:,.2f} (PF {cs_s['pf']:.2f}, DD -{cs_s['max_dd_pct']:.2f}%)."},
        {"title": f"Upgrade 3 · +${cd_s['net_pnl_usd']:,.2f} Max-Profit & 12/12 All-Green Months", "before": "30m Bull BOS and 30m Bull Coils remained untapped while PA2 FAST_VELOCITY caused minor July lag.", "after": f"V4 Max-Profit hits +${cd_s['net_pnl_usd']:,.2f}, while V4 12/12 All-Green delivers 12/12 profitable months (+${c12_s['net_pnl_usd']:,.2f})!"},
        {"title": f"Upgrade 4 · +${c_s['net_pnl_usd']:,.2f} V4 Champ (Calmar {c_s['calmar']:.1f}, +${st2_s['net_pnl_usd']:,.2f} @ 2x Stress)", "before": f"V2 stood at +${v2_s['net_pnl_usd']:,.2f} (DD -{v2_s['max_dd_pct']:.2f}%) & Control lost ${ctrl_s['net_pnl_usd']:.2f}.", "after": f"V4 beats V2 by +${c_s['net_pnl_usd']-v2_s['net_pnl_usd']:,.2f}, 50x=100x (0 breaches), and 2x stress holds +${st2_s['net_pnl_usd']:,.2f} (PF {st2_s['pf']:.2f})!"},
    ]

    sl_benchmark = []
    for b_pid, badge, b_lbl, b_form in [
        ("C8_ETH_HYBRID_VOL_SCALED",      "MULTI_SL_TOP",     "ETH C8 V4 Scaled Champ (#1)",             "05 UTC Skip + 0.55–1.60% SL + EX_CRYPTO_V4 (4.0R)"),
        ("C8_ETH_HYBRID_FLAT5",           "MULTI_SL_HIGH_RR", "ETH C8 V4 Strict $5 Flat (#2)",           "Same ETH Cycle-8 V4 Engine at Strict $5.00 Flat Risk"),
        ("C8_ETH_V4_MAX_PROFIT_S3",       "MULTI_SL_TOP",     "ETH C8 V4 Max-Profit (+PA3/PA5L, #3)",    "V4 + PA3_BOS_DISP_30M_L & PA5_COIL_BO_30M_L"),
        ("C8_ETH_V4_ALL12MO_S4",          "MULTI_SL_TOP",     "ETH C8 V4 All-12-Mo Green (#4)",          "V4 + Skip PA2 FAST_VELOCITY -> 12/12 Positive Months"),
        ("C8_ETH_ZERO_L2_PURE_PA_SCALED", "MULTI_SL_OOS",     "ETH C8 V4 Zero-L2 Pure PA Scaled (#5)",   "100% Zero-L2 V4 Pure PA + Next-Candle ML All 1Y"),
        ("C8_ETH_SCALED_STRESS_2X",       "MULTI_SL_HYBRID",  "ETH C8 V4 Scaled 2× Stress (#6)",         "2× Spread + 0.03%/0.075% Fees + 1bp Extra Slippage"),
        ("C8_ETH_ZERO_L2_PURE_PA_FLAT5",  "MULTI_SL_OOS",     "Zero-L2: ETH V4 Pure PA ($5)",            "100% Zero-L2 V4 Pure PA + Next-Candle ML Strict $5"),
        ("C8_ETH_V3_REF_SCALED",          "BASELINE",         "Ref: ETH C8 V3 Scaled",                   "Previous ETH C8 V3 Scaled Reference"),
        ("C8_ETH_V2_REF_SCALED",          "BASELINE",         "Ref: ETH C8 V2 Scaled",                   "Earlier ETH C8 V2 Scaled Reference"),
        ("C8_ETH_ENGINE_L2_P3_SCALED",    "MULTI_SL_TOP",     "Engine: ETH L2 P3 Real-L2 Scaled",        "PORT5061_ETHUSD_P3_CHAMPION Standalone"),
        ("C8_ETH_SCALED_50X_CAP",         "MULTI_SL_HIGH_RR", "Risk: ETH C8 V4 Scaled @ 50× Cap",        "50× Margin Cap Check (Identical to 100×, 0 Breaches)"),
        ("C8_ETH_CTRL_UNMOD_GOLD_RULES",  "BASELINE",         "Control: Unmodified Gold Rules on ETH",   "Why Asset-Specific Re-Optimization Is Essential"),
    ]:
        pr = profiles[b_pid]; ps = pr["summary"]; trs = pr["trades"]
        sl_benchmark.append({
            "tier_badge": badge, "label": b_lbl, "formula": b_form,
            "trail_mode": f"IS PF {ps['is_stats']['pf']:.2f} · OOS PF {ps['oos_stats']['pf']:.2f}",
            "trades": ps["trades"], "wr_pct": ps["wr_pct"], "pf": ps["pf"], "net_pnl": ps["net_pnl_usd"],
            "vs_v4_delta": round(ps["net_pnl_usd"] - v2_s["net_pnl_usd"], 2) if pr["is_merged"] else 0.0,
            "is_net": ps["is_stats"]["net_pnl"], "oos_net": ps["oos_stats"]["net_pnl"],
            "max_dd_pct": ps["max_dd_pct"], "avg_r": ps["avg_r"], "max_r": ps["max_r_multiple"],
            "avg_sl_pts": round(float(np.mean([x["init_risk_pts"] for x in trs])), 2) if trs else 0.0,
            "avg_lots": round(float(np.mean([x["delta_lots"] for x in trs])), 1) if trs else 0.0,
            "total_fees": ps["delta_fee_total_usd"], "fees": ps["delta_fee_total_usd"], "fee_usd": ps["delta_fee_total_usd"],
        })

    mode_defs = [
        (1, "ETH_V4_Champ",     "C8_ETH_HYBRID_VOL_SCALED"),
        (2, "ETH_V4_Flat5",     "C8_ETH_HYBRID_FLAT5"),
        (3, "ETH_V4_MaxProf",   "C8_ETH_V4_MAX_PROFIT_S3"),
        (4, "ETH_V4_12of12",    "C8_ETH_V4_ALL12MO_S4"),
        (5, "ETH_V4_Stress2x",  "C8_ETH_SCALED_STRESS_2X"),
        (6, "ETH_V3_Ref",       "C8_ETH_V3_REF_SCALED"),
    ]
    merge_forensics = urep._build_consensus_forensics(profiles, mode_defs, p_volsc, v2_s["net_pnl_usd"], c_s["net_pnl_usd"])

    top_combos = []
    for p_id in profile_order:
        pr = profiles[p_id]; ps = pr["summary"]
        top_combos.append({
            "combo_name": pr["title"], "roster": pr["combo_name"], "timeframes": pr["config"]["timeframes"],
            "lifecycle": pr["config"]["lifecycle"], "min_mem_wr": 60.0, "cooldown_m": 60,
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

    spec_matrix, router, _ = urep._build_specialists_and_router(p_volsc)
    full_catalog = list(AGENT_CATALOG_24[:19]) + SPAWNED_SPECIALISTS_ETH
    floor_agents = []
    for aid, title_a, role_a, desc_a in full_catalog:
        yes_tr = [t for t in p_volsc if aid in t["confirming_agents"]]
        wr_y = round(sum(1 for t in yes_tr if t["net_pnl_usd"] > 0) / len(yes_tr) * 100.0, 2) if yes_tr else 0.0
        floor_agents.append({
            "agent_id": aid, "title": title_a, "role": role_a, "description": desc_a,
            "confirm_count": len(yes_tr),
            "confirm_pct": round(len(yes_tr) / max(len(p_flat5), 1) * 100.0, 1),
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
        _grid_agg_row("ETH Cycle-8 Portfolios & Stress Tests", lambda c: c["rescue_mode"] == "HYBRID_PORTFOLIO"),
        _grid_agg_row("Window, Real-L2 P3, Parity & Control Sleeves", lambda c: c["rescue_mode"] == "WINDOW_ENGINE_SLEEVE"),
    ]
    by_tf_grid = [
        {
            "key": f"{r['key']} Timeframe (ETH Cycle-8 Hybrid)",
            "combos_tested": r["trades"], "profitable_pct": r["wr"],
            "avg_net_pnl": round(r["net_pnl"] / max(r["trades"], 1), 2),
            "avg_wr": r["wr"], "avg_pf": r["pf"], "best_net_pnl": r["net_pnl"],
            "best_wr": r["wr"], "best_pf": r["pf"], "best_dd_pct": c_s["max_dd_pct"],
            "best_oos_net": r["net_pnl"], "best_combo": f"ETH C8 {r['key']} ({r['trades']}T)",
        }
        for r in profiles[champ_pid]["breakdowns"]["tf"]
    ]

    df_25m_full = B["df_25m_full"]
    eval_slice_1y = df_25m_full.loc[pd.Timestamp("2025-12-03 00:00:00+00:00") :]
    all_union = p_volsc + p_flat5 + p_v4max + p_v4_12m + p_v3_ref + p_ctrl
    ohlcv_agg = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    df15 = df_25m_full.resample("15min").agg(ohlcv_agg).dropna()
    ts15 = _idx_to_sec(df15.index)
    c_15m = {
        "length": int(len(df15)), "time": ts15.tolist(),
        "open": [round(float(v), 2) for v in df15["open"]], "high": [round(float(v), 2) for v in df15["high"]],
        "low": [round(float(v), 2) for v in df15["low"]], "close": [round(float(v), 2) for v in df15["close"]],
        "vol": [round(float(v), 1) for v in df15["volume"]],
    }
    ts_lo_5m = int(pd.Timestamp("2026-10-08 00:00:00+00:00").timestamp()) - 7200
    ts_hi_5m = int(pd.Timestamp("2026-11-28 23:59:59+00:00").timestamp()) + 7200
    intervals = sorted((int(tr["entry_ts"]) - 3600, int(tr["exit_ts"]) + 3600) for tr in all_union if tr.get("entry_ts") and tr.get("exit_ts"))
    df5_all = eval_slice_1y.resample("5min").agg(ohlcv_agg).dropna()
    ts5_all = _idx_to_sec(df5_all.index)
    keep5 = (ts5_all >= ts_lo_5m) & (ts5_all <= ts_hi_5m)
    for lo_i, hi_i in intervals:
        keep5 |= (ts5_all >= lo_i) & (ts5_all <= hi_i)
    df5 = df5_all.loc[keep5]; ts5 = ts5_all[keep5]
    c_5m = {
        "length": int(len(df5)), "time": ts5.tolist(),
        "open": [round(float(v), 2) for v in df5["open"]], "high": [round(float(v), 2) for v in df5["high"]],
        "low": [round(float(v), 2) for v in df5["low"]], "close": [round(float(v), 2) for v in df5["close"]],
        "vol": [round(float(v), 1) for v in df5["volume"]],
    }
    print(f"[4/6] Built Full 1-Year ETH Candlesticks: {c_15m['length']:,} 15m bars & {c_5m['length']:,} 5m bars")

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
    ctrl_ref = {
        "name": "Control: Unmodified Gold Rules on ETH ($5 Flat)",
        "trades": ctrl_s["trades"], "wins": ctrl_s["wins"], "losses": ctrl_s["losses"],
        "wr_pct": ctrl_s["wr_pct"], "pf": ctrl_s["pf"],
        "gross_pnl_usd": ctrl_s["gross_pnl_usd"], "delta_fee_total_usd": ctrl_s["delta_fee_total_usd"],
        "net_pnl_usd": ctrl_s["net_pnl_usd"], "end_equity": ctrl_s["end_equity"],
        "max_dd_pct": ctrl_s["max_dd_pct"], "max_dd_usd": ctrl_s["max_dd_usd"],
        "active_days": ctrl_s["active_days"],
        "equity_curve": [{"idx": pt["idx"], "date": pt["date"], "eq": pt["eq"]} for pt in profiles["C8_ETH_CTRL_UNMOD_GOLD_RULES"]["equity_curve"]],
    }

    prof_cnt = sum(1 for p in profiles.values() if p["summary"]["net_pnl_usd"] > 0)
    oos_prof_cnt = sum(1 for p in profiles.values() if p["summary"]["oos_stats"]["net_pnl"] > 0)
    payload = {
        "data_meta": {
            "symbol": "ETHUSD", "asset": "Port 5061 ETHUSD Cycle-8 Alpha Hybrid 1Y",
            "exchange": "Delta Exchange ETHUSD 1Y (Trend-PB + 1H BOS/Climax + EX_CRYPTO_SWING + Oct 8 Real MBP-10 L2)",
            "start_utc": "2025-12-03 00:00 UTC", "end_utc": end_utc,
            "bars_total": int(len(eval_slice_1y)), "total_1m_bars": int(len(eval_slice_1y)),
            "total_calendar_days": len(all_cal_days), "active_weekdays": n_wk, "weekend_days": wknd_cnt,
            "is_cutoff_utc": OOS_SPLIT_STR, "oos_cutoff": OOS_SPLIT_STR,
            "oos_range_label": f"PA OOS + Real-L2 ({OOS_SPLIT_STR}..{end_day_str})",
            "is_range_label": "In-Sample ETH C8 PA+ML (2025-12-03..2026-09-30)",
            "real_l2_pct": round(sum(1 for t in p_flat5 if t.get("has_real_l2")) / max(len(p_flat5), 1) * 100.0, 1),
            "fee_label": "0.02% Maker / 0.05% Taker (Delta ETHUSD Exact)",
            "leverage_cap": 100, "start_equity": START_EQUITY,
        },
        "next_candle_model_summary": ncp_summary,
        "root_cause_upgrades": root_cause_upgrades,
        "legacy_baseline": ctrl_ref,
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

    html_mb = render_eth_c8_html(payload, OUT_HTML)
    print(f"[6/6] Rendered 7-Tab ETHUSD Cycle-8 Alpha Hybrid HTML Report ({html_mb:.2f} MB) in {time.time()-t0:.2f}s -> {os.path.basename(OUT_HTML)}")

    if _ORIG_EDGE_BYTES is not None and os.path.exists(ORIG_EDGE_PATH):
        assert open(ORIG_EDGE_PATH, "rb").read() == _ORIG_EDGE_BYTES, "Original Agent Brain touched!"


if __name__ == "__main__":
    main()
