"""
STRICT IN-SAMPLE (2026-10-08 -> 2026-11-01) REAL-L2 + 5m/15m/30m + 24-AGENT V3 LAB
==================================================================================
ZERO ACCESS TO >= 2026-11-02 UNSEEN OOS DATA!
Combines:
  1. Exact Causal `live.compute_symbol_context` + `_eval_gold_16_agents` + Frozen IS (`<= Nov 1`)
     `dsa_pf` & `14:DAVID` 45-Twin k-NN Memory on `5m` and `15m` closes (zero `1m` noise!)
  2. `5m` 4H Judas Real-CVD Divergence + MBP-10 L2 Sweep (`M5_JUDAS_4H_CVD_SWEEP`)
  3. `5m` `5:LEO x 7:NINA` 5-Rule Consolidation Liquidity-Box Sniper (`M5_LEO_NINA_LIQ_BOX`)
  4. `15m` Stored `db_15m_delta` & Real-L2 Pullback/Sweep (`M15_TREND_PB_L2`, `M15_2H_SWEEP_L2OF`)
  5. `30m` `17:ATLAS` Engulfing + `30m` EMA20 Trend-Pullback & Liquidity-Sweep Wave (`M30_ATLAS_*`)
  6. `24:DOMINIC` Resting Top-10 MBP-10 DOM Wall (`max_bid_wall_10` / `max_ask_wall_10`) + `4:OWEN` Macro
  7. Institutional Runner Lifecycle (No Winner Time-Stop + Open-Air Adaptive Trail + Explicit Spread + Slippage + 0.01%/side Fee)
"""

import json
import math
import os
import sys
import time
from collections import Counter, defaultdict

import numpy as np
import pandas as pd

BASE_DIR = r"c:\Users\USER\OneDrive\Desktop\Agents Team MT"
PORT_DIR = os.path.join(BASE_DIR, "Port 5061")
for p in (BASE_DIR, PORT_DIR):
    if p not in sys.path:
        sys.path.insert(0, p)

import hostinger_delta_unified_live as live
from backtest_runner import CONFIG_PATH, load_config
from scripts.backtest_agent_2_maya_lab import compute_maya_indicators
from src.agents.syndicate_agents import precompute_features
from backtest_gold_port5061_institutional import (
    _count_distinct_touches,
    _ensure_utc,
    blocked_by_round_wall,
    build_owen_macro_matrix,
    round_number_front_run,
)

LOT_SIZE = 0.001
FEE_PER_SIDE = 0.0001
BASE_RISK_USD = 5.00
START_EQUITY = 100.00
IS_END_UTC = pd.Timestamp("2026-11-01 23:59:59+00:00")
OOS_START_UTC = pd.Timestamp("2026-11-02 00:00:00+00:00")
EVAL_START_UTC = pd.Timestamp("2026-10-08 00:00:00+00:00")


def load_fast_oct8_l2_and_htf(restrict_to_is: bool = True):
    t0 = time.time()
    df_gc = _ensure_utc(pd.read_parquet(os.path.join(BASE_DIR, "data", "processed", "GC_v0_2Year_L2_OrderFlow_Master.parquet")))
    df_1y = _ensure_utc(pd.read_parquet(os.path.join(BASE_DIR, "data", "processed", "xautusd_delta_1year_1m.parquet")))
    df_prop = _ensure_utc(pd.read_parquet(os.path.join(BASE_DIR, "data", "processed", "xautusd_gold_oct8_nov26_prop_l2_1m.parquet")))

    macro_src = os.path.join(PORT_DIR, "data", "gold_macro_oct1_nov28_5m.json")
    if not os.path.exists(macro_src):
        macro_src = os.path.join(BASE_DIR, "data", "processed", "macro_oct1_nov27_5m.json")
    with open(macro_src, "r", encoding="utf-8") as f:
        macro_raw = json.load(f)

    d_vol_prop = np.maximum(df_prop["delta_raw_volume"].astype(np.float64) / 1000.0, 1.0)
    vol_cap = float(np.percentile(d_vol_prop.loc[:IS_END_UTC] if restrict_to_is else d_vol_prop, 98.5))
    mature_med_vol = float(np.median(np.clip(d_vol_prop.loc[:IS_END_UTC] if restrict_to_is else d_vol_prop, 1.0, vol_cap)))

    # 6-month warmup from May 2026 is plenty for Monthly/Weekly/Daily S/R + EMAs and keeps loading <2s!
    t_oct1 = df_prop.index[0]
    seg_gc = df_gc.loc[(df_gc.index >= pd.Timestamp("2026-04-01 00:00:00+00:00")) & (df_gc.index < df_1y.index[0])].copy()
    seg_1y = df_1y.loc[(df_1y.index >= pd.Timestamp("2026-04-01 00:00:00+00:00")) & (df_1y.index < t_oct1)].copy()

    def _prep_warm(seg: pd.DataFrame, is_gc: bool) -> pd.DataFrame:
        out = pd.DataFrame(index=seg.index)
        for col in ("open", "high", "low", "close"):
            out[col] = seg[col].astype(np.float64)
        if is_gc and len(seg) > 0:
            med_gc = max(float(seg["volume"].median()), 1.0)
            out["delta_raw_volume"] = seg["volume"].astype(np.float64) * 1000.0
            out["volume"] = np.clip(seg["volume"].astype(np.float64) * (mature_med_vol / med_gc), 1.0, vol_cap)
        else:
            out["delta_raw_volume"] = seg["delta_raw_volume"].astype(np.float64) if "delta_raw_volume" in seg else seg["volume"].astype(np.float64)
            out["volume"] = np.clip(np.maximum(out["delta_raw_volume"] / 1000.0, 1.0), 1.0, vol_cap)
        for bcol in ("has_mbp10", "has_db_5m_of", "has_db_15m_of", "has_real_l2_or_of"):
            out[bcol] = False
        for zcol in (
            "db_5m_buy_vol", "db_5m_sell_vol", "db_5m_delta",
            "db_15m_buy_vol", "db_15m_sell_vol", "db_15m_delta",
            "max_bid_wall_10", "max_ask_wall_10",
        ):
            out[zcol] = 0.0
        out["l2_bid_ask_ratio_mean"] = np.nan
        out["l2_bid_ask_ratio_max"] = np.nan
        out["avg_spread_pts"] = 0.12
        return out

    parts = []
    if len(seg_gc) > 0:
        parts.append(_prep_warm(seg_gc, True))
    if len(seg_1y) > 0:
        parts.append(_prep_warm(seg_1y, False))

    seg_oct = df_prop.copy()
    seg_oct["volume"] = np.clip(np.maximum(seg_oct["delta_raw_volume"].astype(np.float64) / 1000.0, 1.0), 1.0, vol_cap)
    for zcol in ("max_bid_wall_10", "max_ask_wall_10", "db_15m_buy_vol", "db_15m_sell_vol", "db_15m_delta"):
        seg_oct[zcol] = seg_oct[zcol].fillna(0.0).astype(np.float64) if zcol in seg_oct.columns else 0.0
    for bcol in ("has_mbp10", "has_db_5m_of", "has_db_15m_of", "has_real_l2_or_of"):
        seg_oct[bcol] = seg_oct.get(bcol, pd.Series(False, index=seg_oct.index)).fillna(False).astype(bool)
    parts.append(seg_oct)

    if not restrict_to_is:
        tail_rows = macro_raw.get("xaut_tail_1m", [])
        tdf = pd.DataFrame(tail_rows)
        if not tdf.empty:
            tdf["timestamp"] = pd.to_datetime(tdf["time"].astype(np.int64), unit="s", utc=True)
            tdf = tdf.sort_values("timestamp").drop_duplicates("timestamp").set_index("timestamp")
            tdf.index = tdf.index.as_unit("ns")
            tdf = tdf.loc[tdf.index > seg_oct.index[-1]].copy()
            if not tdf.empty:
                parts.append(_prep_warm(tdf.assign(delta_raw_volume=tdf["volume"].astype(np.float64)), False))

    cols = [
        "open", "high", "low", "close", "volume", "delta_raw_volume",
        "has_mbp10", "has_db_5m_of", "has_db_15m_of", "has_real_l2_or_of",
        "db_5m_buy_vol", "db_5m_sell_vol", "db_5m_delta",
        "db_15m_buy_vol", "db_15m_sell_vol", "db_15m_delta",
        "l2_bid_ask_ratio_mean", "l2_bid_ask_ratio_max",
        "max_bid_wall_10", "max_ask_wall_10", "avg_spread_pts",
    ]
    df_htf = pd.concat([p[cols] for p in parts]).sort_index()
    df_htf = df_htf[~df_htf.index.duplicated(keep="last")]
    if restrict_to_is:
        df_htf = df_htf.loc[:IS_END_UTC].copy()

    # Slice active microstructure frame from Sep 20, 2026 (~25k warmup bars before Oct 8 -> fast 2s execution!)
    df_act = df_htf.loc[df_htf.index >= pd.Timestamp("2026-09-20 00:00:00+00:00")].copy()

    rng = np.maximum(df_act["high"] - df_act["low"], 1e-6)
    clv_body = (df_act["close"] - df_act["open"]) / rng
    u_wick = df_act["high"] - np.maximum(df_act["open"], df_act["close"])
    l_wick = np.minimum(df_act["open"], df_act["close"]) - df_act["low"]
    eff_bias = np.clip(0.7 * clv_body + 0.3 * ((l_wick - u_wick) / rng), -1.0, 1.0)
    clv_delta = (eff_bias * df_act["volume"] * 0.45).astype(np.float64)

    has_db5 = df_act["has_db_5m_of"].to_numpy(dtype=bool)
    has_db15 = df_act["has_db_15m_of"].to_numpy(dtype=bool)
    has_mbp = df_act["has_mbp10"].to_numpy(dtype=bool)

    bv5 = np.maximum(df_act["db_5m_buy_vol"].fillna(1.0).to_numpy(dtype=np.float64), 1e-6)
    sv5 = np.maximum(df_act["db_5m_sell_vol"].fillna(1.0).to_numpy(dtype=np.float64), 1e-6)
    imbal5 = np.clip((bv5 - sv5) / (bv5 + sv5), -0.95, 0.95)

    bv15 = np.maximum(df_act["db_15m_buy_vol"].fillna(1.0).to_numpy(dtype=np.float64), 1e-6)
    sv15 = np.maximum(df_act["db_15m_sell_vol"].fillna(1.0).to_numpy(dtype=np.float64), 1e-6)
    imbal15 = np.clip((bv15 - sv15) / (bv15 + sv15), -0.95, 0.95)

    delta_native = np.where(has_db5, 0.55 * clv_delta + 0.45 * imbal5 * df_act["volume"], clv_delta)
    df_act["bar_delta"] = delta_native
    df_act["cvd"] = pd.Series(delta_native, index=df_act.index).cumsum()

    # Preserve exact raw MBP-10 columns!
    df_act["raw_l2_ratio_mean"] = df_act["l2_bid_ask_ratio_mean"].to_numpy(dtype=np.float64)
    df_act["raw_l2_ratio_max"] = df_act["l2_bid_ask_ratio_max"].to_numpy(dtype=np.float64)

    ratio_from_of = np.where(has_db5, np.clip(bv5 / sv5, 0.35, 3.0), np.clip(1.0 + 0.65 * eff_bias, 0.45, 2.2))
    raw_mean_clean = np.nan_to_num(df_act["raw_l2_ratio_mean"].to_numpy(dtype=np.float64), nan=1.0)
    raw_max_clean = np.nan_to_num(df_act["raw_l2_ratio_max"].to_numpy(dtype=np.float64), nan=1.15)

    df_act["l2_bid_ask_ratio_mean"] = np.where(has_mbp, 0.50 * raw_mean_clean + 0.50 * ratio_from_of, ratio_from_of)
    df_act["l2_bid_ask_ratio_max"] = np.where(has_mbp, np.maximum(raw_max_clean, df_act["l2_bid_ask_ratio_mean"] * 1.12), np.maximum(1.1, df_act["l2_bid_ask_ratio_mean"] * 1.15))
    df_act["avg_spread_pts"] = np.clip(df_act["avg_spread_pts"].fillna(0.12), 0.08, 0.50)

    bid_w = df_act["max_bid_wall_10"].to_numpy(dtype=np.float64)
    ask_w = df_act["max_ask_wall_10"].to_numpy(dtype=np.float64)
    df_act["dom_wall_ratio"] = np.where(has_mbp & ((bid_w > 0) | (ask_w > 0)), (bid_w + 5.0) / (ask_w + 5.0), 1.0)
    df_act["of_15m_imbal"] = np.where(has_db15, imbal15, 0.0)

    owen = build_owen_macro_matrix(df_act, macro_raw["macro"])
    print(f"[FAST LOAD] restrict_to_is={restrict_to_is} | HTF={len(df_htf):,} | Act={len(df_act):,} -> {df_act.index[-1]} ({time.time()-t0:.2f}s)")
    return df_htf, df_act, owen


def build_all_signals(df_htf: pd.DataFrame, df_act: pd.DataFrame, OW: dict):
    t0 = time.time()
    n = len(df_act)
    idx_1m = df_act.index
    oct8_idx = int(idx_1m.searchsorted(EVAL_START_UTC, side="left"))
    split_idx = int(idx_1m.searchsorted(OOS_START_UTC, side="left"))

    # 1. HTF Monthly / Weekly / Daily S/R from `df_htf` mapped onto `df_act`
    shifted = df_htf[["open", "high", "low", "close", "volume"]].copy()
    shifted.index = df_htf.index + pd.Timedelta(hours=2)
    agg_spec = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    d_bars = shifted.resample("1D", closed="left", label="right").agg(agg_spec).dropna()
    d_bars.index = d_bars.index - pd.Timedelta(hours=2)
    w_bars = shifted.resample("W-SAT", closed="left", label="right").agg(agg_spec).dropna()
    w_bars.index = w_bars.index - pd.Timedelta(hours=2)
    m_bars = shifted.resample("ME", closed="left", label="right").agg(agg_spec).dropna()
    m_bars.index = m_bars.index - pd.Timedelta(hours=2)
    m30_bars = df_act[["open", "high", "low", "close", "volume"]].resample("30min", closed="left", label="right").agg(agg_spec).dropna()

    do, dh, dl, dc = (d_bars[k].to_numpy(dtype=np.float64) for k in ("open", "high", "low", "close"))
    d_ema10 = pd.Series(dc).ewm(span=10, adjust=False).mean().to_numpy(dtype=np.float64)
    d_ema20 = pd.Series(dc).ewm(span=20, adjust=False).mean().to_numpy(dtype=np.float64)
    d_tr = np.maximum(dh - dl, np.maximum(np.abs(dh - np.roll(dc, 1)), np.abs(dl - np.roll(dc, 1))))
    d_tr[0] = dh[0] - dl[0]
    d_atr = pd.Series(d_tr).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)

    n_d = len(d_bars)
    d_bull_candle = np.zeros(n_d, dtype=bool)
    d_bear_candle = np.zeros(n_d, dtype=bool)
    for i in range(2, n_d):
        rng_d = max(dh[i] - dl[i], 0.10)
        body_d = abs(dc[i] - do[i])
        lw_d = min(do[i], dc[i]) - dl[i]
        uw_d = dh[i] - max(do[i], dc[i])
        close_pos = (dc[i] - dl[i]) / rng_d
        prev5_low = float(np.min(dl[max(0, i - 5) : i]))
        prev5_high = float(np.max(dh[max(0, i - 5) : i]))
        if ((rng_d >= 0.45 * d_atr[i]) and (lw_d / rng_d >= 0.42) and (lw_d >= 1.55 * max(body_d, 0.5)) and (close_pos >= 0.52) and (dl[i] <= prev5_low + 0.35 * d_atr[i])) or (
            (dc[i] > do[i]) and (dc[i - 1] < do[i - 1]) and (dc[i] >= do[i - 1]) and ((dc[i] - do[i]) >= 0.85 * (do[i - 1] - dc[i - 1])) and ((dc[i] - do[i]) / rng_d >= 0.48)
        ):
            d_bull_candle[i] = True
        if ((rng_d >= 0.45 * d_atr[i]) and (uw_d / rng_d >= 0.42) and (uw_d >= 1.55 * max(body_d, 0.5)) and (close_pos <= 0.48) and (dh[i] >= prev5_high - 0.35 * d_atr[i])) or (
            (dc[i] < do[i]) and (dc[i - 1] > do[i - 1]) and (dc[i] <= do[i - 1]) and ((do[i] - dc[i]) >= 0.85 * (dc[i - 1] - do[i - 1])) and ((do[i] - dc[i]) / rng_d >= 0.48)
        ):
            d_bear_candle[i] = True

    d_pivot_highs_at, d_pivot_lows_at = [], []
    cur_ph, cur_pl = [], []
    for i in range(n_d):
        if i >= 4:
            p = i - 2
            if dh[p] >= dh[p - 1] and dh[p] >= dh[p - 2] and dh[p] >= dh[p + 1] and dh[p] >= dh[p + 2]:
                cur_ph = (cur_ph + [float(dh[p])])[-25:]
            if dl[p] <= dl[p - 1] and dl[p] <= dl[p - 2] and dl[p] <= dl[p + 1] and dl[p] <= dl[p + 2]:
                cur_pl = (cur_pl + [float(dl[p])])[-25:]
        d_pivot_highs_at.append(list(cur_ph))
        d_pivot_lows_at.append(list(cur_pl))

    wh, wl = w_bars["high"].to_numpy(dtype=np.float64), w_bars["low"].to_numpy(dtype=np.float64)
    mh_arr, ml_arr = m_bars["high"].to_numpy(dtype=np.float64), m_bars["low"].to_numpy(dtype=np.float64)
    close_ts_1m = idx_1m + pd.Timedelta(minutes=1)
    d_idx_map = np.searchsorted(d_bars.index.to_numpy(), close_ts_1m.to_numpy(), side="right") - 1
    w_idx_map = np.searchsorted(w_bars.index.to_numpy(), close_ts_1m.to_numpy(), side="right") - 1
    m_idx_map = np.searchsorted(m_bars.index.to_numpy(), close_ts_1m.to_numpy(), side="right") - 1
    m30_idx_map = np.searchsorted(m30_bars.index.to_numpy(), close_ts_1m.to_numpy(), side="right") - 1
    is_m30_close = np.asarray((idx_1m.minute == 29) | (idx_1m.minute == 59), dtype=bool)

    o30, h30, l30, c30 = (m30_bars[k].to_numpy(dtype=np.float64) for k in ("open", "high", "low", "close"))
    ema20_30 = pd.Series(c30).ewm(span=20, adjust=False).mean().to_numpy(dtype=np.float64)
    ema50_30 = pd.Series(c30).ewm(span=50, adjust=False).mean().to_numpy(dtype=np.float64)
    tr30 = np.maximum(h30 - l30, np.maximum(np.abs(h30 - np.roll(c30, 1)), np.abs(l30 - np.roll(c30, 1))))
    tr30[0] = h30[0] - l30[0]
    atr30 = pd.Series(tr30).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)
    sw3_l30 = pd.Series(l30).rolling(3, min_periods=1).min().to_numpy(dtype=np.float64)
    sw3_h30 = pd.Series(h30).rolling(3, min_periods=1).max().to_numpy(dtype=np.float64)
    box5_h30_prev = pd.Series(h30).shift(1).rolling(5, min_periods=2).max().bfill().to_numpy(dtype=np.float64)
    box5_l30_prev = pd.Series(l30).shift(1).rolling(5, min_periods=2).min().bfill().to_numpy(dtype=np.float64)
    sw4_h30_prev = pd.Series(h30).shift(1).rolling(4, min_periods=2).max().bfill().to_numpy(dtype=np.float64)
    sw4_l30_prev = pd.Series(l30).shift(1).rolling(4, min_periods=2).min().bfill().to_numpy(dtype=np.float64)

    d_ts_arr, w_ts_arr, m_ts_arr = d_bars.index.to_numpy(), w_bars.index.to_numpy(), m_bars.index.to_numpy()
    day_level_pool, day_recent_bull, day_recent_bear = {}, {}, {}
    for di in range(max(0, int(d_idx_map.min())), n_d):
        wi = int(np.searchsorted(w_ts_arr, d_ts_arr[di], side="right") - 1)
        mi = int(np.searchsorted(m_ts_arr, d_ts_arr[di], side="right") - 1)
        lvls = [float(np.max(dh[max(0, di - 4) : di + 1])), float(np.min(dl[max(0, di - 4) : di + 1]))]
        lvls.extend(d_pivot_highs_at[di])
        lvls.extend(d_pivot_lows_at[di])
        if wi >= 0:
            for kw in range(max(0, wi - 6), wi + 1):
                lvls.extend([float(wh[kw]), float(wl[kw])])
        if mi >= 0:
            for km in range(max(0, mi - 4), mi + 1):
                lvls.extend([float(mh_arr[km]), float(ml_arr[km])])
        day_level_pool[di] = np.array(sorted(set(round(x, 2) for x in lvls)), dtype=np.float64)
        day_recent_bull[di] = [
            (float(dl[ld]), float(dh[ld]))
            for ld in range(max(0, di - 2), di + 1)
            if d_bull_candle[ld] and not any(dl[c_k] <= dl[ld] for c_k in range(ld + 1, di + 1))
        ]
        day_recent_bear[di] = [
            (float(dl[ld]), float(dh[ld]))
            for ld in range(max(0, di - 2), di + 1)
            if d_bear_candle[ld] and not any(dh[c_k] >= dh[ld] for c_k in range(ld + 1, di + 1))
        ]

    h1 = df_act["high"].to_numpy(dtype=np.float64)
    l1 = df_act["low"].to_numpy(dtype=np.float64)
    c1 = df_act["close"].to_numpy(dtype=np.float64)
    o1 = df_act["open"].to_numpy(dtype=np.float64)

    pdh, pdl = np.zeros(n), np.zeros(n)
    daily_trend_bull = np.zeros(n, dtype=bool)
    daily_trend_bear = np.zeros(n, dtype=bool)
    active_d_hammer_bull = np.zeros(n, dtype=bool)
    active_d_star_bear = np.zeros(n, dtype=bool)
    active_d_bull_low = np.zeros(n)
    active_d_bear_high = np.zeros(n)
    next_htf_res = np.full(n, 5000.0)
    next_htf_sup = np.full(n, 2500.0)
    near_htf_sup = np.zeros(n, dtype=bool)
    near_htf_res = np.zeros(n, dtype=bool)
    daily_atr_1m = np.full(n, 45.0, dtype=np.float64)

    cur_di = -999
    sess_min_low, sess_max_high = 1e18, -1e18
    cur_pool = np.array([3500.0])
    cur_b_list, cur_s_list = [], []
    cur_datr = 45.0
    for i in range(n):
        di, wi, mi = int(d_idx_map[i]), int(w_idx_map[i]), int(m_idx_map[i])
        if di != cur_di:
            cur_di = di
            sess_min_low, sess_max_high = float(l1[i]), float(h1[i])
            if di in day_level_pool:
                cur_pool = day_level_pool[di]
                cur_b_list = day_recent_bull[di]
                cur_s_list = day_recent_bear[di]
                cur_datr = float(d_atr[di])
        else:
            if l1[i] < sess_min_low:
                sess_min_low = float(l1[i])
            if h1[i] > sess_max_high:
                sess_max_high = float(h1[i])
        px = float(c1[i])
        daily_atr_1m[i] = cur_datr
        if di >= 0:
            pdh[i], pdl[i] = dh[di], dl[di]
            daily_trend_bull[i] = (px > d_ema10[di]) and (d_ema10[di] >= d_ema20[di])
            daily_trend_bear[i] = (px < d_ema10[di]) and (d_ema10[di] <= d_ema20[di])
        for b_lo, _ in reversed(cur_b_list):
            if sess_min_low > b_lo:
                active_d_hammer_bull[i], active_d_bull_low[i] = True, b_lo
                break
        for _, s_hi in reversed(cur_s_list):
            if sess_max_high < s_hi:
                active_d_star_bear[i], active_d_bear_high[i] = True, s_hi
                break
        pos_idx = int(np.searchsorted(cur_pool, px + 4.50, side="left"))
        next_htf_res[i] = float(cur_pool[pos_idx]) if pos_idx < len(cur_pool) else (px + 110.0)
        neg_idx = int(np.searchsorted(cur_pool, px - 4.50, side="right")) - 1
        next_htf_sup[i] = float(cur_pool[neg_idx]) if neg_idx >= 0 else (px - 110.0)
        sr_prox = max(4.5, min(12.0, 0.22 * cur_datr))
        near_idx = int(np.searchsorted(cur_pool, px, side="left"))
        d_up = abs(cur_pool[near_idx] - px) if near_idx < len(cur_pool) else 999.0
        d_dn = abs(px - cur_pool[near_idx - 1]) if near_idx > 0 else 999.0
        pwh_v = float(wh[wi]) if wi >= 0 else -1e9
        pwl_v = float(wl[wi]) if wi >= 0 else -1e9
        pmh_v = float(mh_arr[mi]) if mi >= 0 else -1e9
        pml_v = float(ml_arr[mi]) if mi >= 0 else -1e9
        if d_dn <= sr_prox or abs(px - pdl[i]) <= sr_prox or abs(px - pwl_v) <= sr_prox or abs(px - pml_v) <= sr_prox:
            near_htf_sup[i] = True
        if d_up <= sr_prox or abs(pdh[i] - px) <= sr_prox or abs(pwh_v - px) <= sr_prox or abs(pmh_v - px) <= sr_prox:
            near_htf_res[i] = True

    # 2. Vectorized Microstructure Features
    cfg = load_config(CONFIG_PATH)
    df_feat = precompute_features(df_act.copy(), cfg)
    A = compute_maya_indicators(df_feat)

    o, h, l, c = A["o"], A["h"], A["l"], A["c"]
    ema9, ema15, ema50, ema200 = A["ema9"], A["ema15"], A["ema50"], A["ema200"]
    vz, lw, uw, b_mss, s_mss = A["vz"], A["lw"], A["uw"], A["b_mss"], A["s_mss"]
    bull_disp, bear_disp = A["bull_disp"], A["bear_disp"]
    chop, adx, atr_5m, d5, d15 = A["chop"], A["adx"], A["atr"], A["d5"], A["d15"]
    news_lock = np.asarray(A["news_lock"], dtype=bool)
    rpos60 = df_feat["range_pos_60"].to_numpy(dtype=np.float64)
    sh20, sl20 = A["sh20"], A["sl20"]
    b_abs = df_feat["bull_absorption"].to_numpy(dtype=bool)
    s_abs = df_feat["bear_absorption"].to_numpy(dtype=bool)

    spread = df_act["avg_spread_pts"].to_numpy(dtype=np.float64)
    l2_ratio = df_act["l2_bid_ask_ratio_mean"].to_numpy(dtype=np.float64)
    l2_max = df_act["l2_bid_ask_ratio_max"].to_numpy(dtype=np.float64)
    raw_l2_mean = df_act["raw_l2_ratio_mean"].to_numpy(dtype=np.float64)
    raw_l2_max = df_act["raw_l2_ratio_max"].to_numpy(dtype=np.float64)
    bid_wall = df_act["max_bid_wall_10"].to_numpy(dtype=np.float64)
    ask_wall = df_act["max_ask_wall_10"].to_numpy(dtype=np.float64)
    dom_wall_ratio = df_act["dom_wall_ratio"].to_numpy(dtype=np.float64)
    db5_delta = df_act["db_5m_delta"].to_numpy(dtype=np.float64)
    db15_delta = df_act["db_15m_delta"].to_numpy(dtype=np.float64)
    has_mbp10 = df_act["has_mbp10"].to_numpy(dtype=bool)
    has_db5 = df_act["has_db_5m_of"].to_numpy(dtype=bool)
    has_db15 = df_act["has_db_15m_of"].to_numpy(dtype=bool)
    eff_d15 = np.where(has_db15 & (np.abs(db15_delta) > 0), db15_delta, d15)

    sh_s, sl_s = pd.Series(h), pd.Series(l)
    s_rh15 = sh_s.shift(1).rolling(15).max().bfill().to_numpy(dtype=np.float64)
    s_rl15 = sl_s.shift(1).rolling(15).min().bfill().to_numpy(dtype=np.float64)
    s_rh30 = sh_s.shift(1).rolling(30).max().bfill().to_numpy(dtype=np.float64)
    s_rl30 = sl_s.shift(1).rolling(30).min().bfill().to_numpy(dtype=np.float64)
    rh60 = sh_s.rolling(60, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl60 = sl_s.rolling(60, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh120 = sh_s.rolling(120, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl120 = sl_s.rolling(120, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh240 = sh_s.rolling(240, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl240 = sl_s.rolling(240, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh360 = sh_s.rolling(360, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl360 = sl_s.rolling(360, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    sw12_l = sl_s.rolling(12, min_periods=1).min().to_numpy(dtype=np.float64)
    sw12_h = sh_s.rolling(12, min_periods=1).max().to_numpy(dtype=np.float64)
    sw60_l = sl_s.rolling(60, min_periods=5).min().to_numpy(dtype=np.float64)
    sw60_h = sh_s.rolling(60, min_periods=5).max().to_numpy(dtype=np.float64)
    bpos240 = np.clip((c - rl240) / np.maximum(rh240 - rl240, 1.0), 0.0, 1.0)

    tr1 = np.maximum(h - l, np.maximum(np.abs(h - np.roll(c, 1)), np.abs(l - np.roll(c, 1))))
    tr1[0] = h[0] - l[0]
    atr1m = pd.Series(tr1).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)

    utc_hr = np.asarray(idx_1m.hour, dtype=np.int32)
    mins = np.asarray(idx_1m.minute, dtype=np.int32)
    est_hr = ((utc_hr - 5) % 24).astype(np.int32)
    ist_min = ((utc_hr * 60 + mins + 330) % 1440).astype(np.int32)
    dow = np.asarray(idx_1m.day_of_week, dtype=np.int32)
    ts_sec = ((idx_1m - pd.Timestamp("1970-01-01", tz="UTC")).total_seconds()).astype(np.int64)
    raw_vol = df_act["delta_raw_volume"].to_numpy(dtype=np.float64)

    regime_trending = ((adx >= 24.5) & (chop <= 52.0)) | ((np.abs(ema50 - ema200) >= 6.0) & (chop <= 50.5))

    # -------------------------------------------------------------------------
    # STREAM 1: Causal 5m & 15m Live Desk Engine (`live.compute_symbol_context` + `live.evaluate_gold_signal`)
    #           using Frozen IS (`<= Nov 1`) `dsa_pf` + `14:DAVID` k-NN + Real Stored L2 Depth & DOM Walls!
    # -------------------------------------------------------------------------
    desk_by_idx: dict[int, dict] = {}
    buf = live.HUB.markets["XAUTUSD"]
    buf.bars_1m.clear()
    warm_from = max(0, oct8_idx - 3200)
    for w_i in range(warm_from, oct8_idx):
        buf.bars_1m.append({
            "time": int(ts_sec[w_i]),
            "open": float(o[w_i]), "high": float(h[w_i]), "low": float(l[w_i]), "close": float(c[w_i]),
            "volume": float(raw_vol[w_i]),
        })

    last_24h_pb_i, last_24h_2h_i = -999, -999
    for i in range(oct8_idx, n):
        buf.bars_1m.append({
            "time": int(ts_sec[i]),
            "open": float(o[i]), "high": float(h[i]), "low": float(l[i]), "close": float(c[i]),
            "volume": float(raw_vol[i]),
        })
        hm_utc = int(utc_hr[i]) * 60 + int(mins[i])
        if dow[i] == 5 or (dow[i] == 6 and hm_utc < 22 * 60 + 15) or (dow[i] == 4 and hm_utc >= 20 * 60 + 30):
            continue
        if (20 * 60 + 50) <= hm_utc <= (22 * 60 + 10):
            continue

        added_5m_15m = False
        if int(mins[i]) % 5 == 0:
            r5 = float(l2_ratio[i])
            rmax5 = float(l2_max[i])
            buf.l2_depth = {
                "ratio": r5,
                "l2_max": rmax5,
                "imbalance": round((r5 - 1.0) / max(r5 + 1.0, 1.0), 3),
                "spread": float(spread[i]),
                "timestamp": float(ts_sec[i]),
            }
            ctx = live.compute_symbol_context("XAUTUSD", bar_ts=int(ts_sec[i]))
            if ctx:
                sig = live.evaluate_gold_signal(ctx)
                if sig:
                    # Enforce pure 5m / 15m / 30m mandate: map 1m->5m (since evaluated on 5m close!) and 1h->30m!
                    raw_tf = str(sig["tf"])
                    eff_tf = "5m" if raw_tf in ("1m", "5m") else ("15m" if raw_tf == "15m" else "30m")
                    # Parabolic shield on Judas
                    if "JUDAS" in str(sig["setup_agent"]) and adx[i] >= 48.0 and chop[i] <= 30.0:
                        sig = None
                    if sig is not None:
                        sld = float(sig["sl_dist"])
                        ex_sd = float(sig["exit_sd"])
                        lt_px, bm_px = None, None
                        if "JUDAS" in str(sig["setup_agent"]) and i >= 130:
                            bh_120, bl_120 = float(rh120[i]), float(rl120[i])
                            bw_120 = bh_120 - bl_120
                            if 6.0 <= bw_120 <= 20.0:
                                if sig["direction"] == "LONG" and (c[i] <= bl_120 + 0.35 * bw_120) and ((bh_120 - c[i]) >= 2.2 * sld):
                                    lt_px, bm_px = round(bh_120 + 0.30, 2), round(0.5 * (bh_120 + bl_120), 2)
                                elif sig["direction"] == "SHORT" and (c[i] >= bh_120 - 0.35 * bw_120) and ((c[i] - bl_120) >= 2.2 * sld):
                                    lt_px, bm_px = round(bl_120 - 0.30, 2), round(0.5 * (bh_120 + bl_120), 2)
                        desk_by_idx[i] = {
                            "idx": i, "direction": sig["direction"], "tf": eff_tf,
                            "strat_id": f"{eff_tf.upper()}_{sig['playbook']}",
                            "setup_agent": str(sig["setup_agent"]),
                            "playbook": str(sig["playbook"]),
                            "sl_dist": sld, "exit_sd": ex_sd,
                            "vote_strength": int(sig.get("vote_count", 4)),
                            "david_wr": float(sig.get("david_twins_wr", 55.0)),
                            "is_atlas": False, "is_liq_box": False,
                            "liq_target_px": lt_px, "box_mid_px": bm_px, "box_edge_swept": None,
                            "htf_reason": f"REAL_L2_{eff_tf.upper()}_DESK",
                            "session_tag": str(ctx["sess"]).upper(),
                        }
                        added_5m_15m = True

        # STREAM 2: `15m` Stored `db_15m_delta` & Real-L2 Structure Patterns (`24H_TREND_PB_L2`, `24H_2H_SWEEP_L2OF`)
        if (not added_5m_15m) and not (7 <= int(utc_hr[i]) < 13) and i >= 130 and (not news_lock[i]) and spread[i] <= 0.55:
            rng_t = max(float(h[i] - l[i]), 0.10)
            is_b_t = (c[i] > o[i]) and ((c[i] - o[i]) >= 0.35 * rng_t)
            is_s_t = (c[i] < o[i]) and ((o[i] - c[i]) >= 0.35 * rng_t)
            lr_t = float(l2_ratio[i])
            dv5_t, dv15_t, ad_t = float(d5[i]), float(eff_d15[i]), float(adx[i])
            pat_dir, pat_fam, pat_ag = None, None, None
            if ad_t >= 20.0 and (i - last_24h_pb_i >= 20):
                if (ema50[i] > ema200[i] + 2.0) and (s_rh30[i] - float(np.min(l[i - 6 : i + 1])) >= 4.0) and (float(np.min(l[i - 4 : i + 1])) < s_rl15[i]) and (c[i] > s_rl15[i]) and is_b_t and lr_t >= 1.02 and dv5_t > 0:
                    pat_dir, pat_fam, pat_ag, last_24h_pb_i = "LONG", "24H_TREND_PB_L2", "8:MAX", i
                elif (ema50[i] < ema200[i] - 2.0) and (float(np.max(h[i - 6 : i + 1])) - s_rl30[i] >= 4.0) and (float(np.max(h[i - 4 : i + 1])) > s_rh15[i]) and (c[i] < s_rh15[i]) and is_s_t and lr_t <= 0.98 and dv5_t < 0:
                    pat_dir, pat_fam, pat_ag, last_24h_pb_i = "SHORT", "24H_TREND_PB_L2", "8:MAX", i
            if pat_dir is None and (i - last_24h_2h_i >= 25):
                if float(np.min(l[i - 6 : i + 1])) < float(rl120[i]) - 1.0 and c[i] > float(rl120[i]) + 0.5 and is_b_t and lr_t >= 1.04 and dv5_t > 0 and dv15_t > -0.1:
                    pat_dir, pat_fam, pat_ag, last_24h_2h_i = "LONG", "24H_2H_SWEEP_L2OF", "7:NINA", i
                elif float(np.max(h[i - 6 : i + 1])) > float(rh120[i]) + 1.0 and c[i] < float(rh120[i]) - 0.5 and is_s_t and lr_t <= 0.96 and dv5_t < 0 and dv15_t < 0.1:
                    pat_dir, pat_fam, pat_ag, last_24h_2h_i = "SHORT", "24H_2H_SWEEP_L2OF", "7:NINA", i
            if pat_dir is not None and not any(abs(i - bi) < 10 for bi in desk_by_idx):
                raw_rk = float(np.clip(float(atr1m[i]) * 2.5, 5.5, 11.0))
                sld_p = round(max(3.20, min(7.00, (raw_rk / 0.85) * 0.68)), 2)
                sess_p = "ASIA" if int(utc_hr[i]) < 7 else "NEW_YORK"
                lt_px, bm_px = None, None
                if pat_fam == "24H_2H_SWEEP_L2OF":
                    bh_120, bl_120 = float(rh120[i]), float(rl120[i])
                    if 6.0 <= (bh_120 - bl_120) <= 20.0:
                        if pat_dir == "LONG" and (bh_120 - c[i]) >= 2.2 * sld_p:
                            lt_px, bm_px = round(bh_120 + 0.30, 2), round(0.5 * (bh_120 + bl_120), 2)
                        elif pat_dir == "SHORT" and (c[i] - bl_120) >= 2.2 * sld_p:
                            lt_px, bm_px = round(bl_120 - 0.30, 2), round(0.5 * (bh_120 + bl_120), 2)
                desk_by_idx[i] = {
                    "idx": i, "direction": pat_dir, "tf": "15m",
                    "strat_id": f"15M_{pat_fam}", "setup_agent": pat_ag, "playbook": pat_fam,
                    "sl_dist": sld_p, "exit_sd": round(max(sld_p, raw_rk), 2),
                    "vote_strength": 5, "david_wr": 60.0,
                    "is_atlas": False, "is_liq_box": False,
                    "liq_target_px": lt_px, "box_mid_px": bm_px, "box_edge_swept": None,
                    "htf_reason": f"15M_REAL_L2_{pat_fam}",
                    "session_tag": sess_p,
                }

    # -------------------------------------------------------------------------
    # STREAM 3: `5m` 5:LEO x 7:NINA 5-Rule Consolidation Liquidity-Box Sniper
    # -------------------------------------------------------------------------
    liq_box_signals: list[dict] = []
    last_liq_idx = -999
    for i in np.where((mins % 5 == 4) & (np.arange(n) >= oct8_idx))[0]:
        if i - last_liq_idx < 25 or i < 200:
            continue
        hm_utc = int(utc_hr[i]) * 60 + int(mins[i])
        if dow[i] == 5 or (dow[i] == 6 and hm_utc < 22 * 60 + 15) or (dow[i] == 4 and hm_utc >= 19 * 60 + 30):
            continue
        if (20 * 60 + 45) <= hm_utc <= (22 * 60 + 15) or news_lock[i] or spread[i] > 0.50:
            continue
        in_ldn_ny_kz = (6 * 60 + 45) <= hm_utc <= (17 * 60 + 45)
        if (not in_ldn_ny_kz) and not (active_d_hammer_bull[i] or active_d_star_bear[i]):
            continue
        px = float(c[i])
        o5, h5, l5 = float(o[i - 4]), float(np.max(h[i - 4 : i + 1])), float(np.min(l[i - 4 : i + 1]))
        body5 = max(abs(px - o5), 0.25)
        b_rec = (px > o5 and (px - o5) >= 0.35 * max(h5 - l5, 0.2)) or (((min(o5, px) - l5) / body5) >= 1.25 and px >= o[i])
        s_rec = (px < o5 and (o5 - px) >= 0.35 * max(h5 - l5, 0.2)) or (((h5 - max(o5, px)) / body5) >= 1.25 and px <= o[i])
        a5 = max(float(atr_5m[i]), 1.50)
        datr = max(float(daily_atr_1m[i]), 25.0)
        sess_lbl = "ASIA" if int(utc_hr[i]) < 7 else ("LONDON" if int(utc_hr[i]) < 13 else "NEW_YORK")
        for win_len in (90, 150):
            b_start, b_end = i - 4 - win_len, i - 4
            if b_start < 10:
                continue
            h_win, l_win, c_win = h[b_start:b_end], l[b_start:b_end], c[b_start:b_end]
            box_hi, box_lo = float(np.max(h_win)), float(np.min(l_win))
            box_w = box_hi - box_lo
            if not (6.50 <= box_w <= min(18.50, 0.40 * datr)):
                continue
            if np.mean((c_win >= box_lo + 0.08 * box_w) & (c_win <= box_hi - 0.08 * box_w)) < 0.68:
                continue
            tol = max(0.60, 0.12 * box_w)
            if (l5 <= box_lo - 0.50) and (h5 <= box_hi - 0.40) and (box_lo + 0.30 <= px <= box_lo + 0.35 * box_w) and b_rec and (px >= ema9[i] - 0.30):
                eqh = _count_distinct_touches(h_win, box_hi, tol, is_high=True, min_sep=12)
                if eqh >= 3 and (l2_ratio[i] >= 1.06) and (d5[i] > 0) and (eff_d15[i] > 0 or b_abs[i]) and (vz[i] >= 0.10):
                    if ((ema50[i] > ema200[i] and px >= ema50[i] - 3.5) or active_d_hammer_bull[i] or (near_htf_sup[i] and OW["owen_gold_score"][i] >= 0.30)) and (not active_d_star_bear[i] or (active_d_bear_high[i] - px > 15.0)):
                        sl_d = round(float(np.clip((px - l5) + max(0.80, min(1.75, 0.28 * a5)), 3.20, 6.80)), 2)
                        liq_tgt = round(box_hi + 0.35, 2)
                        if (liq_tgt - px) >= max(2.40 * sl_d, 8.00):
                            liq_box_signals.append({
                                "idx": int(i), "direction": "LONG", "tf": "5m",
                                "strat_id": "5M_LIQ_BOX_SNIPER", "setup_agent": "5:LEO_x_7:NINA", "playbook": f"LIQ_BOX_SNIPER_{win_len}M",
                                "sl_dist": sl_d, "exit_sd": round(max(sl_d, sl_d / 0.85), 2),
                                "vote_strength": 5, "david_wr": 62.0,
                                "is_atlas": False, "is_liq_box": True,
                                "liq_target_px": liq_tgt, "box_mid_px": round(0.5 * (box_hi + box_lo), 2), "box_edge_swept": round(box_lo, 2),
                                "htf_reason": f"SSL_SWEPT->BSL_{eqh}xEQH", "session_tag": sess_lbl,
                            })
                            last_liq_idx = int(i)
                            break
            if (h5 >= box_hi + 0.50) and (l5 >= box_lo + 0.40) and (box_hi - 0.35 * box_w <= px <= box_hi - 0.30) and s_rec and (px <= ema9[i] + 0.30):
                eql = _count_distinct_touches(l_win, box_lo, tol, is_high=False, min_sep=12)
                if eql >= 3 and (l2_ratio[i] <= 0.94) and (d5[i] < 0) and (eff_d15[i] < 0 or s_abs[i]) and (vz[i] >= 0.10):
                    if ((ema50[i] < ema200[i] and px <= ema50[i] + 3.5) or active_d_star_bear[i] or (near_htf_res[i] and OW["owen_gold_score"][i] <= -0.30)) and (not active_d_hammer_bull[i] or (px - active_d_bull_low[i] > 15.0)):
                        sl_d = round(float(np.clip((h5 - px) + max(0.80, min(1.75, 0.28 * a5)), 3.20, 6.80)), 2)
                        liq_tgt = round(box_lo - 0.35, 2)
                        if (px - liq_tgt) >= max(2.40 * sl_d, 8.00):
                            liq_box_signals.append({
                                "idx": int(i), "direction": "SHORT", "tf": "5m",
                                "strat_id": "5M_LIQ_BOX_SNIPER", "setup_agent": "5:LEO_x_7:NINA", "playbook": f"LIQ_BOX_SNIPER_{win_len}M",
                                "sl_dist": sl_d, "exit_sd": round(max(sl_d, sl_d / 0.85), 2),
                                "vote_strength": 5, "david_wr": 62.0,
                                "is_atlas": False, "is_liq_box": True,
                                "liq_target_px": liq_tgt, "box_mid_px": round(0.5 * (box_hi + box_lo), 2), "box_edge_swept": round(box_hi, 2),
                                "htf_reason": f"BSL_SWEPT->SSL_{eql}xEQL", "session_tag": sess_lbl,
                            })
                            last_liq_idx = int(i)
                            break

    # -------------------------------------------------------------------------
    # STREAM 4: `30m` 17:ATLAS Engulfing + `30m` EMA20 Pullback & Liquidity-Sweep Wave Suite
    # -------------------------------------------------------------------------
    atlas_30m_signals: list[dict] = []
    for i in np.where(is_m30_close & (np.arange(n) >= oct8_idx))[0]:
        hm_utc = int(utc_hr[i]) * 60 + int(mins[i])
        if dow[i] == 5 or (dow[i] == 6 and hm_utc < 22 * 60 + 30) or (dow[i] == 4 and hm_utc >= 19 * 60):
            continue
        if (20 * 60 + 45) <= hm_utc <= (22 * 60 + 15) or news_lock[i] or spread[i] > 0.60:
            continue
        ist_m = int(ist_min[i])
        in_asia_5_10 = 300 <= ist_m <= 600
        in_lon_ny = 750 <= ist_m <= 1380
        if not (in_asia_5_10 or in_lon_ny):
            continue
        k30 = int(m30_idx_map[i])
        if k30 < 6:
            continue
        bo, bh, bl, bc = float(o30[k30]), float(h30[k30]), float(l30[k30]), float(c30[k30])
        po, ph, pl, pc = float(o30[k30 - 1]), float(h30[k30 - 1]), float(l30[k30 - 1]), float(c30[k30 - 1])
        rng30 = max(bh - bl, 0.10)
        body30 = abs(bc - bo)
        prev_body30 = abs(pc - po)
        eff_a30 = max(float(atr30[k30]), 0.22 * float(daily_atr_1m[i]), 6.0)
        e20_30, e50_30 = float(ema20_30[k30]), float(ema50_30[k30])
        sess_tag = "ASIA" if in_asia_5_10 else ("LONDON" if 2 <= est_hr[i] <= 7 else "NEW_YORK")

        htf_long_ok = active_d_hammer_bull[i] or (near_htf_sup[i] and (daily_trend_bull[i] or e20_30 >= e50_30) and not active_d_star_bear[i]) or (daily_trend_bull[i] and e20_30 > e50_30 and c[i] > ema200[i] and not active_d_star_bear[i])
        htf_short_ok = active_d_star_bear[i] or (near_htf_res[i] and (daily_trend_bear[i] or e20_30 <= e50_30) and not active_d_hammer_bull[i]) or (daily_trend_bear[i] and e20_30 < e50_30 and c[i] < ema200[i] and not active_d_hammer_bull[i])
        flow_long_ok = (l2_ratio[i] >= 1.01) and (d5[i] > 0 or eff_d15[i] > 0) and (vz[i] >= -0.05)
        flow_short_ok = (l2_ratio[i] <= 0.99) and (d5[i] < 0 or eff_d15[i] < 0) and (vz[i] >= -0.05)

        near_base_30m = abs(bo - e20_30) <= 0.95 * eff_a30
        bull_engulf_30m = (
            near_base_30m and (bc > bo) and (bc > ph) and (body30 / rng30 >= 0.52)
            and (0.35 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bh - bc) / rng30 <= 0.26) and (bc >= e20_30)
            and (
                ((pc <= po) and (bo <= pc + 0.20 * eff_a30) and (body30 >= 1.05 * max(prev_body30, 0.35)))
                or ((bc > float(box5_h30_prev[k30])) and ((float(box5_h30_prev[k30]) - float(box5_l30_prev[k30])) <= 1.65 * eff_a30))
            )
        )
        bear_engulf_30m = (
            near_base_30m and (bc < bo) and (bc < pl) and (body30 / rng30 >= 0.52)
            and (0.35 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bc - bl) / rng30 <= 0.26) and (bc <= e20_30)
            and (
                ((pc >= po) and (bo >= pc - 0.20 * eff_a30) and (body30 >= 1.05 * max(prev_body30, 0.35)))
                or ((bc < float(box5_l30_prev[k30])) and ((float(box5_h30_prev[k30]) - float(box5_l30_prev[k30])) <= 1.65 * eff_a30))
            )
        )
        if bull_engulf_30m and htf_long_ok and flow_long_ok:
            sl_dist = round(max(4.50, min(18.00, (bc - min(bl, pl)) + 0.60)), 2)
            if (float(next_htf_res[i]) - bc) >= max(2.0 * sl_dist, 14.0):
                atlas_30m_signals.append({
                    "idx": int(i), "direction": "LONG", "tf": "30m",
                    "strat_id": "30M_ATLAS_ENGULF_HTF", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_ENGULF_HTF",
                    "sl_dist": sl_dist, "exit_sd": sl_dist, "vote_strength": 6, "david_wr": 64.0,
                    "is_atlas": True, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_ATLAS_ENGULF_WAVE", "session_tag": sess_tag,
                })
                continue
        elif bear_engulf_30m and htf_short_ok and flow_short_ok:
            sl_dist = round(max(4.50, min(18.00, (max(bh, ph) - bc) + 0.60)), 2)
            if (bc - float(next_htf_sup[i])) >= max(2.0 * sl_dist, 14.0):
                atlas_30m_signals.append({
                    "idx": int(i), "direction": "SHORT", "tf": "30m",
                    "strat_id": "30M_ATLAS_ENGULF_HTF", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_ENGULF_HTF",
                    "sl_dist": sl_dist, "exit_sd": sl_dist, "vote_strength": 6, "david_wr": 64.0,
                    "is_atlas": True, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_ATLAS_ENGULF_WAVE", "session_tag": sess_tag,
                })
                continue

        # Additional high-precision 30m setups: `30M_ATLAS_EMA20_SWEEP_L2`
        # Requires 30m trend + sweep of prior 30m bar low/high (or 4-bar 30m low/high) + strong close inside + L2>=1.03 & Dual 5m+15m Delta!
        sw4_l, sw4_h = float(sw4_l30_prev[k30]), float(sw4_h30_prev[k30])
        lw30, uw30 = min(bo, bc) - bl, bh - max(bo, bc)
        bull_30m_pb = (
            htf_long_ok and (e20_30 > e50_30 + 1.0) and (chop[i] <= 51.5)
            and ((bl <= pl - 0.30 and bc > pl + 0.10) or (bl <= sw4_l - 0.35 and bc > sw4_l + 0.20))
            and (bc > bo) and (bc >= e20_30) and ((lw30 / rng30 >= 0.32) or (body30 / rng30 >= 0.48))
            and (l2_ratio[i] >= 1.03) and (d5[i] > 0) and (eff_d15[i] > 0) and (bpos240[i] <= 0.62)
        )
        bear_30m_pb = (
            htf_short_ok and (e20_30 < e50_30 - 1.0) and (chop[i] <= 52.0)
            and ((bh >= ph + 0.30 and bc < ph - 0.10) or (bh >= sw4_h + 0.35 and bc < sw4_h - 0.20))
            and (bc < bo) and (bc <= e20_30) and ((uw30 / rng30 >= 0.32) or (body30 / rng30 >= 0.48))
            and (l2_ratio[i] <= 0.97) and (d5[i] < 0) and (eff_d15[i] < 0) and (bpos240[i] >= 0.38)
        )
        if bull_30m_pb:
            raw_sl = max(4.20, min(11.00, (bc - bl) + 0.55))
            sl_d = round(max(3.60, min(8.20, raw_sl * 0.68)), 2)
            if (float(next_htf_res[i]) - bc) >= max(2.2 * sl_d, 13.0):
                atlas_30m_signals.append({
                    "idx": int(i), "direction": "LONG", "tf": "30m",
                    "strat_id": "30M_ATLAS_SWEEP_PB_L2", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_SWEEP_PB_L2",
                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, raw_sl * 0.85), 2), "vote_strength": 5, "david_wr": 60.0,
                    "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_EMA20_SWEEP_DUAL_OF_L2", "session_tag": sess_tag,
                })
        elif bear_30m_pb:
            raw_sl = max(4.20, min(11.00, (bh - bc) + 0.55))
            sl_d = round(max(3.60, min(8.20, raw_sl * 0.68)), 2)
            if (bc - float(next_htf_sup[i])) >= max(2.2 * sl_d, 13.0):
                atlas_30m_signals.append({
                    "idx": int(i), "direction": "SHORT", "tf": "30m",
                    "strat_id": "30M_ATLAS_SWEEP_PB_L2", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_SWEEP_PB_L2",
                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, raw_sl * 0.85), 2), "vote_strength": 5, "david_wr": 60.0,
                    "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_EMA20_SWEEP_DUAL_OF_L2", "session_tag": sess_tag,
                })

    bear_votes = (
        ((c < o) & ((uw >= 1.15) | bear_disp)).astype(np.int8)
        + ((d5 < 0) & (eff_d15 < 0)).astype(np.int8)
        + (l2_ratio <= 0.88).astype(np.int8)
        + (s_mss & (c < ema15)).astype(np.int8)
        + ((vz >= 1.15) & (c < o)).astype(np.int8)
    )
    bull_votes = (
        ((c > o) & ((lw >= 1.15) | bull_disp)).astype(np.int8)
        + ((d5 > 0) & (eff_d15 > 0)).astype(np.int8)
        + (l2_ratio >= 1.12).astype(np.int8)
        + (b_mss & (c > ema15)).astype(np.int8)
        + ((vz >= 1.15) & (c > o)).astype(np.int8)
    )
    bull_flow_ok = ((c >= ema15).astype(np.int8) + (eff_d15 >= 0).astype(np.int8) + (l2_ratio >= 0.99).astype(np.int8)) >= 2
    bear_flow_ok = ((c <= ema15).astype(np.int8) + (eff_d15 <= 0).astype(np.int8) + (l2_ratio <= 1.01).astype(np.int8)) >= 2

    # 24:DOMINIC MBP-10 DOM Wall extreme veto (`ask_wall >= 45` & `dom_wall_ratio <= 0.35` & `raw_l2_mean < 0.85`)
    dom_veto_long = has_mbp10 & (ask_wall >= 45.0) & (dom_wall_ratio <= 0.35) & (np.nan_to_num(raw_l2_mean, nan=1.0) < 0.85)
    dom_veto_short = has_mbp10 & (bid_wall >= 45.0) & (dom_wall_ratio >= 2.85) & (np.nan_to_num(raw_l2_mean, nan=1.0) > 1.18)

    H = {
        "m30_idx_map": m30_idx_map, "is_m30_close": is_m30_close, "atr30": atr30,
        "sw3_l30": sw3_l30, "sw3_h30": sw3_h30,
        "active_d_hammer_bull": active_d_hammer_bull, "active_d_star_bear": active_d_star_bear,
        "active_d_bull_low": active_d_bull_low, "active_d_bear_high": active_d_bear_high,
        "next_htf_res": next_htf_res, "next_htf_sup": next_htf_sup,
        "near_htf_sup": near_htf_sup, "near_htf_res": near_htf_res,
    }
    M = {
        "times": idx_1m, "ts_sec": ts_sec, "oct8_idx": oct8_idx, "split_idx": split_idx,
        "o": o, "h": h, "l": l, "c": c, "ema9": ema9, "ema15": ema15, "ema50": ema50, "ema200": ema200,
        "atr_5m": atr_5m, "lw": lw, "uw": uw, "b_mss": b_mss, "s_mss": s_mss,
        "d5": d5, "d15": eff_d15, "vz": vz, "chop": chop, "adx": adx,
        "l2_ratio": l2_ratio, "l2_max": l2_max, "raw_l2_mean": raw_l2_mean, "raw_l2_max": raw_l2_max,
        "bid_wall": bid_wall, "ask_wall": ask_wall, "dom_wall_ratio": dom_wall_ratio,
        "dom_veto_long": dom_veto_long, "dom_veto_short": dom_veto_short,
        "has_mbp10": has_mbp10, "has_db5": has_db5, "has_db15": has_db15,
        "rpos60": rpos60, "bpos240": bpos240, "sh20": sh20, "sl20": sl20,
        "rh60": rh60, "rl60": rl60, "rh120": rh120, "rl120": rl120,
        "rh240": rh240, "rl240": rl240, "rh360": rh360, "rl360": rl360,
        "sw12_l": sw12_l, "sw12_h": sw12_h, "sw60_l": sw60_l, "sw60_h": sw60_h,
        "utc_hr": utc_hr, "mins": mins, "dow": dow, "news_lock": news_lock, "spread": spread,
        "bear_votes": bear_votes, "bull_votes": bull_votes,
        "bull_flow_ok": bull_flow_ok, "bear_flow_ok": bear_flow_ok,
        "regime_trending": regime_trending,
    }
    desk_list = [desk_by_idx[k] for k in sorted(desk_by_idx.keys())]
    print(
        f"[SIGNALS BUILT] {time.time()-t0:.2f}s | Desk(5m/15m)={len(desk_list)} "
        f"({dict(Counter(x['tf'] for x in desk_list))}) | LiqBox(5m)={len(liq_box_signals)} | Atlas(30m)={len(atlas_30m_signals)}"
    )
    return M, H, desk_list, liq_box_signals, atlas_30m_signals


def simulate_runner_portfolio(
    M: dict,
    H: dict,
    OW: dict,
    desk_signals: list[dict],
    liq_box_signals: list[dict],
    atlas_30m_signals: list[dict],
    allowed_tfs: tuple[str, ...] = ("5m", "15m", "30m"),
    allowed_regimes: tuple[str, ...] = ("TRENDING", "SIDEWAYS"),
    use_owen_dom_gates: bool = True,
    use_liq_sniper: bool = True,
    use_scaleup: bool = True,
    use_halfcut_hybrid: bool = False,
    use_realistic_friction: bool = True,
    entry_slip_pts: float = 0.03,
    stop_slip_pts: float = 0.05,
    mkt_slip_pts: float = 0.02,
    dynamic_bayes_risk: bool = False,
    min_vote_strength: int = 1,
) -> list[dict]:
    times, ts_sec = M["times"], M["ts_sec"]
    start_idx = M["oct8_idx"]
    split_idx = M["split_idx"]
    n = len(times)
    o, h, l, c = M["o"], M["h"], M["l"], M["c"]
    ema9, ema15, atr_5m = M["ema9"], M["ema15"], M["atr_5m"]
    b_mss, s_mss, d5, d15, vz, l2_ratio = M["b_mss"], M["s_mss"], M["d5"], M["d15"], M["vz"], M["l2_ratio"]
    lw, uw, rpos60, sh20, sl20 = M["lw"], M["uw"], M["rpos60"], M["sh20"], M["sl20"]
    sw12_l, sw12_h, sw60_l, sw60_h = M["sw12_l"], M["sw12_h"], M["sw60_l"], M["sw60_h"]
    utc_hr, mins, dow, news_lock, spread = M["utc_hr"], M["mins"], M["dow"], M["news_lock"], M["spread"]
    bear_votes, bull_votes = M["bear_votes"], M["bull_votes"]
    bull_flow_ok, bear_flow_ok = M["bull_flow_ok"], M["bear_flow_ok"]

    sig_map: dict[int, dict] = {}
    scaleup_map: dict[int, dict] = {}

    def _reg_of(i: int) -> str:
        return "TRENDING" if bool(M["regime_trending"][i]) else "SIDEWAYS"

    def _gate_ok(s: dict) -> bool:
        i = s["idx"]
        if i < start_idx:
            return False
        if s["tf"] not in allowed_tfs or _reg_of(i) not in allowed_regimes:
            return False
        if int(s.get("vote_strength", 4)) < min_vote_strength:
            return False
        is_l = s["direction"] == "LONG"
        if not use_owen_dom_gates:
            return True
        if blocked_by_round_wall(float(c[i]), is_l):
            return False
        if (is_l and M["dom_veto_long"][i]) or ((not is_l) and M["dom_veto_short"][i]):
            return False
        if is_l and H["active_d_star_bear"][i] and (float(H["active_d_bear_high"][i]) - float(c[i])) <= 12.0:
            return False
        if (not is_l) and H["active_d_hammer_bull"][i] and (float(c[i]) - float(H["active_d_bull_low"][i])) <= 12.0:
            return False
        if (not is_l) and OW["safe_haven_bid"][i]:
            return False
        is_fast = (s["tf"] == "5m") and not any(x in s["setup_agent"] for x in ("JUDAS", "NINA", "MAYA", "LEO"))
        if is_fast:
            if (is_l and OW["veto_long_scalp"][i]) or ((not is_l) and OW["veto_short_scalp"][i]):
                return False
        return True

    if use_liq_sniper:
        for ls in liq_box_signals:
            if _gate_ok(ls):
                sig_map[ls["idx"]] = dict(ls)
                scaleup_map[ls["idx"]] = dict(ls)

    for ds in desk_signals:
        if _gate_ok(ds):
            sc = dict(ds)
            if not use_liq_sniper:
                sc["liq_target_px"] = None
                sc["box_mid_px"] = None
            sig_map[ds["idx"]] = sc

    for asig in atlas_30m_signals:
        if _gate_ok(asig):
            sig_map[asig["idx"]] = dict(asig)
            scaleup_map[asig["idx"]] = dict(asig)

    def _size_lots_fric(risk_usd: float, sl_d: float, epx: float, sp_pts: float, live_eq: float) -> int:
        fric_pts = (0.5 * sp_pts + stop_slip_pts) if use_realistic_friction else 0.0
        eff_sl = max(sl_d, 0.50) + (2.0 * FEE_PER_SIDE * epx) + fric_pts
        raw_l = max(1, int(round((risk_usd / eff_sl) / LOT_SIZE)))
        max_mg = max(1, int((max(live_eq, 50.0) * 50.0 * 0.85) / max(epx * LOT_SIZE, 1e-6)))
        return min(raw_l, max_mg)

    trades: list[dict] = []
    eq = START_EQUITY
    k = start_idx
    armed_spring: dict | None = None

    while k < n - 2:
        sig = None
        if use_liq_sniper and armed_spring is not None:
            if k > armed_spring["expire_idx"]:
                armed_spring = None
            elif not news_lock[k] and spread[k] <= 0.55 and ("5m" in allowed_tfs) and (_reg_of(k) in allowed_regimes):
                sp_l = armed_spring["direction"] == "LONG"
                edge_px = armed_spring["box_edge_swept"]
                if sp_l:
                    w2_lo = float(np.min(l[max(0, k - 2) : k + 1]))
                    if (w2_lo < armed_spring["prev_stop_px"] + 0.30) and (edge_px + 0.20 <= c[k] <= edge_px + 3.20) and (c[k] > o[k]) and (l2_ratio[k] >= 1.04) and (d5[k] > 0):
                        sld2 = round(float(np.clip((float(c[k]) - w2_lo) + max(0.75, 0.26 * float(atr_5m[k])), 3.00, 7.00)), 2)
                        if (armed_spring["liq_target_px"] - float(c[k])) >= 2.2 * sld2:
                            sig = {**armed_spring["base_sig"], "idx": int(k), "sl_dist": sld2, "exit_sd": round(max(sld2, sld2 / 0.85), 2), "playbook": "LIQ_2ND_SPRING_RECLAIM"}
                            armed_spring = None
                else:
                    w2_hi = float(np.max(h[max(0, k - 2) : k + 1]))
                    if (w2_hi > armed_spring["prev_stop_px"] - 0.30) and (edge_px - 3.20 <= c[k] <= edge_px - 0.20) and (c[k] < o[k]) and (l2_ratio[k] <= 0.96) and (d5[k] < 0):
                        sld2 = round(float(np.clip((w2_hi - float(c[k])) + max(0.75, 0.26 * float(atr_5m[k])), 3.00, 7.00)), 2)
                        if (float(c[k]) - armed_spring["liq_target_px"]) >= 2.2 * sld2:
                            sig = {**armed_spring["base_sig"], "idx": int(k), "sl_dist": sld2, "exit_sd": round(max(sld2, sld2 / 0.85), 2), "playbook": "LIQ_2ND_SPRING_RECLAIM"}
                            armed_spring = None

        if sig is None:
            if k not in sig_map:
                k += 1
                continue
            sig = sig_map[k]

        e_idx = k
        is_long = sig["direction"] == "LONG"
        s_mult = 1.0 if is_long else -1.0
        sp_e = float(spread[e_idx]) if use_realistic_friction else 0.0
        e_fric = (0.5 * sp_e + entry_slip_pts) if use_realistic_friction else 0.0
        e_px = round(float(c[e_idx]) + s_mult * e_fric, 2)

        sl_dist = float(sig["sl_dist"])
        exit_sd = float(sig["exit_sd"])
        is_atlas = bool(sig.get("is_atlas", False))
        is_liq_box = bool(sig.get("is_liq_box", False))
        liq_target_px = sig.get("liq_target_px")
        box_mid_px = sig.get("box_mid_px")
        has_liq_magnet = use_liq_sniper and (liq_target_px is not None)
        tf = sig["tf"]

        risk_usd = BASE_RISK_USD
        if dynamic_bayes_risk:
            vs = int(sig.get("vote_strength", 4))
            dom_fav = (M["dom_wall_ratio"][e_idx] >= 1.15) if is_long else (M["dom_wall_ratio"][e_idx] <= 0.87)
            if vs >= 5 and dom_fav:
                risk_usd = 5.65
            elif vs >= 5:
                risk_usd = 5.30
            elif vs <= 3:
                risk_usd = 4.60

        lots = _size_lots_fric(risk_usd, sl_dist, e_px, sp_e, eq)
        initial_lots = lots
        avg_entry = e_px
        fee_be_pts = 2.0 * FEE_PER_SIDE * e_px + (0.08 if use_realistic_friction else 0.0)
        realized_gross = 0.0
        realized_fees = (lots * LOT_SIZE) * e_px * FEE_PER_SIDE
        init_sl_px = round(e_px - s_mult * sl_dist, 2)
        cur_sl = init_sl_px

        if is_long:
            sr1h = (M["rh60"][e_idx] - e_px) / exit_sd
            w_cands = [sr1h, (M["rh120"][e_idx] - e_px) / exit_sd, (M["rh240"][e_idx] - e_px) / exit_sd, (M["rh360"][e_idx] - e_px) / exit_sd]
        else:
            sr1h = (e_px - M["rl60"][e_idx]) / exit_sd
            w_cands = [sr1h, (e_px - M["rl120"][e_idx]) / exit_sd, (e_px - M["rl240"][e_idx]) / exit_sd, (e_px - M["rl360"][e_idx]) / exit_sd]
        sr_walls = sorted({round(float(w), 2) for w in w_cands if 1.15 <= w <= 3.60})

        raw_htf_tp = float(H["next_htf_res"][e_idx]) if is_long else float(H["next_htf_sup"][e_idx])
        min_htf_tp = e_px + s_mult * (5.5 * exit_sd if is_atlas else 4.8 * exit_sd)
        if (is_long and raw_htf_tp < min_htf_tp) or ((not is_long) and raw_htf_tp > min_htf_tp):
            raw_htf_tp = e_px + s_mult * (8.5 * exit_sd if is_atlas else 6.5 * exit_sd)
        tp_px = round_number_front_run(e_px, raw_htf_tp, is_long)

        if has_liq_magnet:
            halfcut_px = round_number_front_run(e_px, float(liq_target_px), is_long)
        else:
            first_w = sr_walls[0] if sr_walls else 1.85
            hc_r = max(1.60, min(2.20, first_w * 0.97)) if sr_walls else 1.80
            halfcut_px = round_number_front_run(e_px, e_px + s_mult * hc_r * exit_sd, is_long)

        liq_dist_pts = max(abs(float(liq_target_px) - e_px), 4.0) if has_liq_magnet else 0.0
        liq_touched_bar = -1
        partial_done = False
        scaled_up = False
        box_hugged = False
        stall_locked = False
        stage = 0
        stage_reason = ""
        peak_fav, worst_adv = 0.0, 0.0
        peak_bar = e_idx
        exit_px = e_px
        exit_idx = e_idx + 1
        exit_reason = "STOP_LOSS"
        is_limit_exit = False
        is_hard_sl = False

        j = e_idx + 1
        while j < n:
            bars_held = j - e_idx
            hj, lj, cj, oj = float(h[j]), float(l[j]), float(c[j]), float(o[j])
            fav = (hj - avg_entry) if is_long else (avg_entry - lj)
            adv = (avg_entry - lj) if is_long else (hj - avg_entry)
            if fav > peak_fav:
                peak_fav, peak_bar = fav, j
            if adv > worst_adv:
                worst_adv = adv
            mfe_r = peak_fav / exit_sd
            cur_r = s_mult * (cj - avg_entry) / exit_sd
            sl_close_r = s_mult * (cj - avg_entry) / sl_dist

            if (lj <= cur_sl) if is_long else (hj >= cur_sl):
                exit_px = round(min(cur_sl, oj) if is_long else max(cur_sl, oj), 2)
                exit_idx = j
                exit_reason = stage_reason if stage_reason else "STOP_LOSS"
                is_hard_sl = (stage == 0)
                break

            if dow[j] == 4 and (int(utc_hr[j]) * 60 + int(mins[j])) >= (20 * 60 + 50):
                exit_px, exit_idx, exit_reason = round(cj, 2), j, "FRIDAY_WEEKEND_LOCK"
                break

            sp_j = float(spread[j]) if use_realistic_friction else 0.0
            if (hj - 0.5 * sp_j >= tp_px) if is_long else (lj + 0.5 * sp_j <= tp_px):
                exit_px, exit_idx, exit_reason, is_limit_exit = tp_px, j, "HTF_DAILY_SR_TP", True
                break

            opp_mss = bool(s_mss[j]) if is_long else bool(b_mss[j])
            opp_d5 = (d5[j] < 0) if is_long else (d5[j] > 0)
            opp_d15 = (d15[j] < 0) if is_long else (d15[j] > 0)
            ema15_lost = (cj < ema15[j]) if is_long else (cj > ema15[j])
            sw20_brk = (cj < sl20[j]) if is_long else (cj > sh20[j])
            liq_progress = (peak_fav / liq_dist_pts) if has_liq_magnet else 1.0

            if (not is_atlas) and (not partial_done):
                if stage == 0 and bars_held >= 6 and (peak_fav / sl_dist) <= 0.32 and (-0.86 <= sl_close_r <= -0.68):
                    if opp_mss and sw20_brk and opp_d5 and vz[j] >= 1.15:
                        exit_px, exit_idx, exit_reason = round(cj, 2), j, "INSTANT_PRE_SL_CUT"
                        break
                if (not is_liq_box) and stage == 0 and sr1h <= 0.15 and bars_held >= 5 and mfe_r >= 0.50 and cur_r <= -0.25 and opp_mss and ema15_lost:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "FAILED_SR_BREAK_CUT"
                    break
                if tf == "5m" and stage <= 1 and mfe_r >= (0.88 if has_liq_magnet else 0.75) and (0.18 <= cur_r <= 0.26) and opp_mss and opp_d5:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "FAST_REVERSAL_SAVE"
                    break
                st_trig = 0.72 if (has_liq_magnet or tf == "30m") else 0.54
                st_bars = 12 if (has_liq_magnet or tf == "30m") else 6
                if stage <= 1 and mfe_r >= st_trig:
                    stalled = (j - peak_bar) >= st_bars
                    if (opp_mss and opp_d5 and (not has_liq_magnet or mfe_r >= 0.85)) or (stalled and ema15_lost):
                        lock_px = round(avg_entry + s_mult * max(0.33 * exit_sd, fee_be_pts), 2)
                        if (cj >= lock_px and lock_px > cur_sl) if is_long else (cj <= lock_px and lock_px < cur_sl):
                            cur_sl, stage, stall_locked, stage_reason = lock_px, max(stage, 1), True, "SMART_STALL_LOCK"
                    elif (not has_liq_magnet) and stalled and (not ema15_lost) and (not stall_locked):
                        breath_r = min(0.40, max(0.12, mfe_r - 0.52))
                        lock_px = round(avg_entry + s_mult * max(breath_r * exit_sd, fee_be_pts), 2)
                        if (cj >= lock_px and lock_px > cur_sl) if is_long else (cj <= lock_px and lock_px < cur_sl):
                            cur_sl, stage, stage_reason = lock_px, max(stage, 1), "BREATHING_LOCK"

            opp_votes = int(bear_votes[j]) if is_long else int(bull_votes[j])
            flow_with_us = bool(bull_flow_ok[j]) if is_long else bool(bear_flow_ok[j])
            if use_owen_dom_gates:
                macro_with_us = bool(OW["macro_bull_flow"][j]) if is_long else bool(OW["macro_bear_flow"][j])
                macro_flip_against = bool(OW["macro_flip_against_long"][j]) if is_long else bool(OW["macro_flip_against_short"][j])
                if macro_flip_against:
                    opp_votes += 1
            else:
                macro_with_us, macro_flip_against = False, False

            htf_room_pts = (float(H["next_htf_res"][j]) - cj) if is_long else (cj - float(H["next_htf_sup"][j]))
            htf_room_r = htf_room_pts / exit_sd
            near_major_wall = htf_room_pts <= 4.5

            liq_pool_rejecting = False
            stop_cascade_active = False
            if has_liq_magnet:
                lt_px = float(liq_target_px)
                if stage < 2 and liq_progress >= 0.76:
                    be_liq = round(avg_entry + s_mult * 0.48 * exit_sd, 2)
                    if (be_liq > cur_sl and be_liq < cj) if is_long else (be_liq < cur_sl and be_liq > cj):
                        cur_sl, stage, stage_reason = be_liq, 2, "LIQ_BOX_RETEST_PROOF_BE"
                if liq_touched_bar < 0 and ((hj >= lt_px) if is_long else (lj <= lt_px)):
                    liq_touched_bar = j
                if liq_touched_bar >= 0:
                    beyond_pool = (cj >= lt_px - 0.15) if is_long else (cj <= lt_px + 0.15)
                    back_inside = (cj < lt_px - 0.35) if is_long else (cj > lt_px + 0.35)
                    if (beyond_pool or htf_room_r >= 2.8) and (flow_with_us or macro_with_us) and opp_votes <= 1:
                        stop_cascade_active = True
                    elif (j - liq_touched_bar <= 4) and back_inside and (
                        ((cj < oj and (uw[j] >= 1.00 or opp_d5)) if is_long else (cj > oj and (lw[j] >= 1.00 or opp_d5))) or opp_votes >= 2
                    ):
                        liq_pool_rejecting = True
                    if (s_mult * (cj - lt_px)) >= 0.85 * exit_sd:
                        sr_ret_sl = round(lt_px - s_mult * (0.42 * exit_sd), 2)
                        if (sr_ret_sl > cur_sl and sr_ret_sl < cj) if is_long else (sr_ret_sl < cur_sl and sr_ret_sl > cj):
                            cur_sl, stage, stage_reason = sr_ret_sl, 4, "LIQ_BREAK_RETEST_FLOOR"
                if liq_touched_bar < 0 and is_liq_box and bars_held >= 45 and (-0.42 <= cur_r <= 0.12) and box_mid_px is not None:
                    below_mid = (cj < float(box_mid_px)) if is_long else (cj > float(box_mid_px))
                    if below_mid and (not flow_with_us) and (opp_votes >= 3 or macro_flip_against):
                        exit_px, exit_idx, exit_reason = round(cj, 2), j, "TOXIC_COIL_SCRATCH"
                        break

            wall_rejecting = liq_pool_rejecting
            if (not has_liq_magnet or liq_touched_bar >= 0) and mfe_r >= 1.25:
                for w in sr_walls:
                    if (0.95 * w <= mfe_r <= 1.08 * w) and cur_r >= 1.10:
                        rej = (
                            (cj < oj and (d5[j] < 0 or uw[j] >= 1.05 or cj < ema9[j]))
                            or ((j - peak_bar >= 2) and cur_r >= 0.88 * w and (d5[j] < 0 or s_mss[j]))
                        ) if is_long else (
                            (cj > oj and (d5[j] > 0 or lw[j] >= 1.05 or cj > ema9[j]))
                            or ((j - peak_bar >= 2) and cur_r >= 0.88 * w and (d5[j] > 0 or b_mss[j]))
                        )
                        if rej:
                            wall_rejecting = True
                            break
                    elif mfe_r > 1.08 * w and (not partial_done) and not (has_liq_magnet and liq_touched_bar >= 0 and (j - liq_touched_bar <= 12)):
                        fl_sl = round(avg_entry + s_mult * (w * 0.86) * exit_sd, 2)
                        if (fl_sl > cur_sl and fl_sl < cj) if is_long else (fl_sl < cur_sl and fl_sl > cj):
                            cur_sl, stage, stage_reason = fl_sl, 4, "SR_FLIP_FLOOR"

            if use_halfcut_hybrid and (not partial_done) and lots >= 2 and halfcut_px is not None:
                hc_hit = (hj - 0.5 * sp_j >= halfcut_px) if is_long else (lj + 0.5 * sp_j <= halfcut_px)
                stall_hc = wall_rejecting or ((cur_r >= 1.35) and (opp_votes >= 2 or macro_flip_against))
                strong_tw = (stop_cascade_active or htf_room_r >= 3.4) and (flow_with_us or macro_with_us) and opp_votes == 0 and (not macro_flip_against) and (not liq_pool_rejecting)
                if stall_hc or (hc_hit and not strong_tw):
                    fill_hc = halfcut_px if (hc_hit and not stall_hc) else round(cj - s_mult * (0.5 * sp_j + mkt_slip_pts), 2)
                    cut_lots = max(1, lots // 2)
                    cut_qty = cut_lots * LOT_SIZE
                    realized_gross += s_mult * (fill_hc - avg_entry) * cut_qty
                    realized_fees += cut_qty * fill_hc * FEE_PER_SIDE
                    lots -= cut_lots
                    partial_done = True
                    be_run = round(avg_entry + s_mult * 0.48 * exit_sd, 2)
                    if (be_run > cur_sl and be_run < cj) if is_long else (be_run < cur_sl and be_run > cj):
                        cur_sl, stage, stage_reason = be_run, max(stage, 2), "HALFCUT_BE_RUNNER"

            if liq_pool_rejecting and (not partial_done) and (opp_votes >= 2 or macro_flip_against):
                exit_px, exit_idx, exit_reason = round(cj, 2), j, "LIQ_POOL_SPIKE_BANK_TP"
                break

            if wall_rejecting and (not partial_done) and (htf_room_r < 2.4 or opp_votes >= 3 or macro_flip_against):
                exit_px, exit_idx, exit_reason = round(cj, 2), j, "SR_WALL_MACRO_TP" if macro_flip_against else "SR_WALL_AGENT_TP"
                break

            if use_scaleup and j in scaleup_map and bars_held >= 30:
                new_sig = scaleup_map[j]
                if new_sig["direction"] == sig["direction"] and (not scaled_up):
                    new_sl_d = float(new_sig["sl_dist"])
                    cand_new_sl = round(cj - s_mult * new_sl_d, 2)
                    if (cand_new_sl > cur_sl and cand_new_sl < cj) if is_long else (cand_new_sl < cur_sl and cand_new_sl > cj):
                        existing_risk_usd = max(0.0, s_mult * (avg_entry - cand_new_sl) * (lots * LOT_SIZE))
                        freed_risk = risk_usd - existing_risk_usd
                        if freed_risk >= 1.40:
                            add_l = _size_lots_fric(freed_risk, new_sl_d, cj, sp_j, eq)
                            if add_l >= 1:
                                tot_l = lots + add_l
                                add_px = round(cj + s_mult * (0.5 * sp_j + entry_slip_pts), 2) if use_realistic_friction else round(cj, 2)
                                new_avg = round((lots * avg_entry + add_l * add_px) / tot_l, 2)
                                fee_be_new = 2.0 * FEE_PER_SIDE * new_avg
                                safe_be = (cand_new_sl >= new_avg + fee_be_new) if is_long else (cand_new_sl <= new_avg - fee_be_new)
                                if safe_be or stage == 0:
                                    cur_sl, avg_entry, fee_be_pts = cand_new_sl, new_avg, fee_be_new
                                    realized_fees += (add_l * LOT_SIZE) * add_px * FEE_PER_SIDE
                                    lots = tot_l
                                    initial_lots += add_l
                                    scaled_up = True
                                    stage_reason = "SCALEUP_COMPRESSED_SL"
                elif new_sig.get("is_atlas") and new_sig["direction"] != sig["direction"] and cur_r <= 0.70 and (not partial_done) and stage == 0:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "SCRATCH_AND_FLIP"
                    break

            in_profit_trend = (cur_r >= 0.45) or (mfe_r >= 0.95) or partial_done or (stage >= 2)
            sideways_wait = 150 if is_liq_box else 105
            stale_wait = 250 if is_liq_box else 210
            if (not in_profit_trend) and bars_held >= sideways_wait and (-0.30 <= cur_r <= 0.25) and (mfe_r < 0.70):
                htf_backing = (H["active_d_hammer_bull"][j] or H["near_htf_sup"][j]) if is_long else (H["active_d_star_bear"][j] or H["near_htf_res"][j])
                if (not flow_with_us) and (not htf_backing) and (opp_votes >= 2 or macro_flip_against):
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "SCRATCH_DEAD_SIDEWAYS"
                    break
                elif (not box_hugged) and (not is_liq_box):
                    hug_sl = round((float(sw60_l[j]) - 0.70) if is_long else (float(sw60_h[j]) + 0.70), 2)
                    if (hug_sl > cur_sl and hug_sl < cj) if is_long else (hug_sl < cur_sl and hug_sl > cj):
                        cur_sl, box_hugged, stage_reason = hug_sl, True, "SIDEWAYS_BOX_HUG_SL"

            if (not in_profit_trend) and bars_held >= stale_wait and cur_r <= 0.15:
                exit_px, exit_idx, exit_reason = round(cj, 2), j, "STALE_NON_PROFIT_EXIT"
                break

            if cur_r >= 1.20 and near_major_wall and (opp_votes >= 3 or macro_flip_against):
                exit_px, exit_idx, exit_reason = round(cj, 2), j, "HTF_SR_OWEN_MACRO_TP"
                break
            if (not partial_done) and bars_held >= 10 and mfe_r >= 1.20 and cur_r >= 0.48 and (mfe_r - cur_r >= 0.50):
                in_liq_retest_grace = has_liq_magnet and (liq_touched_bar >= 0) and (j - liq_touched_bar <= 15) and (not macro_flip_against)
                if (not in_liq_retest_grace) and opp_mss and opp_d5 and opp_d15 and (htf_room_r < 3.2 or vz[j] >= 1.25 or macro_flip_against):
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "AGENT_MACRO_PROFIT_LOCK"
                    break

            if stage < 2 and mfe_r >= 1.05:
                be_px = round(avg_entry + s_mult * 0.45 * exit_sd, 2)
                if (be_px > cur_sl and be_px < cj) if is_long else (be_px < cur_sl and be_px > cj):
                    cur_sl, stage = be_px, 2
                    if not stage_reason:
                        stage_reason = "BREAKEVEN_LOCK"

            if mfe_r >= 1.15:
                if partial_done:
                    keep_pct = 0.68 if (near_major_wall or mfe_r >= 4.5 or macro_flip_against) else (0.44 if (macro_with_us or stop_cascade_active) else 0.48)
                    cand_sl = avg_entry + s_mult * max(0.48, mfe_r * keep_pct) * exit_sd
                    if H["is_m30_close"][j]:
                        k30_now = int(H["m30_idx_map"][j])
                        if k30_now >= 4:
                            a30_now = float(H["atr30"][k30_now])
                            sw30_px = (float(H["sw3_l30"][k30_now - 1]) - 0.20 * a30_now) if is_long else (float(H["sw3_h30"][k30_now - 1]) + 0.20 * a30_now)
                            cand_sl = max(cand_sl, sw30_px) if is_long else min(cand_sl, sw30_px)
                    cand_sl = round(cand_sl, 2)
                    if (cand_sl > cur_sl and cand_sl < cj) if is_long else (cand_sl < cur_sl and cand_sl > cj):
                        cur_sl, stage, stage_reason = cand_sl, 4, "HALFCUT_RUNNER_TRAIL"
                else:
                    if is_atlas:
                        keep_pct = 0.68 if (near_major_wall or macro_flip_against or mfe_r >= 5.5) else 0.46
                        cand_sl = avg_entry + s_mult * max(0.42, mfe_r * keep_pct) * exit_sd
                        if H["is_m30_close"][j]:
                            k30_now = int(H["m30_idx_map"][j])
                            if k30_now >= 3:
                                sw30_px = (float(H["sw3_l30"][k30_now - 1]) - 0.80) if is_long else (float(H["sw3_h30"][k30_now - 1]) + 0.80)
                                cand_sl = max(cand_sl, sw30_px) if is_long else min(cand_sl, sw30_px)
                    elif has_liq_magnet and liq_touched_bar >= 0 and (j - liq_touched_bar <= 15) and (not liq_pool_rejecting) and (not macro_flip_against):
                        cand_sl = avg_entry + s_mult * max(0.48, mfe_r * 0.46) * exit_sd
                    else:
                        if (htf_room_r >= 3.2 or stop_cascade_active) and (flow_with_us or macro_with_us) and opp_votes <= 1 and not macro_flip_against:
                            keep_pct = 0.54 if macro_with_us else 0.56
                        elif near_major_wall or opp_votes >= 2 or macro_flip_against:
                            keep_pct = 0.74
                        else:
                            keep_pct = 0.63
                        cand_sl = avg_entry + s_mult * max(0.45, mfe_r * keep_pct) * exit_sd
                        if mfe_r >= 1.65 and not ((htf_room_r >= 3.2 or stop_cascade_active) and (flow_with_us or macro_with_us)):
                            sw_px = (float(sw12_l[j]) - 0.20 * exit_sd) if is_long else (float(sw12_h[j]) + 0.20 * exit_sd)
                            cand_sl = max(cand_sl, sw_px) if is_long else min(cand_sl, sw_px)
                    cand_sl = round(cand_sl, 2)
                    if (cand_sl > cur_sl and cand_sl < cj) if is_long else (cand_sl < cur_sl and cand_sl > cj):
                        cur_sl, stage, stage_reason = cand_sl, 4, "FULL_HOLD_ADAPTIVE_TRAIL"

            j += 1

        if j >= n:
            exit_idx = n - 1
            exit_px = round(float(c[-1]), 2)
            exit_reason = "END_OF_DATA"

        # Realistic exit half-spread + slippage on non-limit exits!
        if use_realistic_friction and (not is_limit_exit):
            sp_x = float(spread[exit_idx])
            ex_slp = stop_slip_pts if is_hard_sl else mkt_slip_pts
            exit_px = round(exit_px - s_mult * (0.5 * sp_x + ex_slp), 2)

        rem_qty = lots * LOT_SIZE
        rem_gross = s_mult * (exit_px - avg_entry) * rem_qty
        rem_fee = rem_qty * exit_px * FEE_PER_SIDE
        gross_usd = round(realized_gross + rem_gross, 2)
        fee_usd = round(realized_fees + rem_fee, 2)
        net_usd = round(gross_usd - fee_usd, 2)
        eq = round(eq + net_usd, 2)

        if (
            use_liq_sniper and is_liq_box and sig.get("playbook") != "LIQ_2ND_SPRING_RECLAIM"
            and exit_reason in ("STOP_LOSS", "TOXIC_COIL_SCRATCH") and (exit_idx - e_idx) <= 35 and sig.get("box_edge_swept") is not None
        ):
            armed_spring = {
                "direction": sig["direction"], "box_edge_swept": float(sig["box_edge_swept"]),
                "liq_target_px": float(sig["liq_target_px"]), "prev_stop_px": float(exit_px),
                "expire_idx": int(exit_idx + 25), "base_sig": sig,
            }

        qty_oz_tot = round(initial_lots * LOT_SIZE, 3)
        eff_exit_px = round(avg_entry + s_mult * (gross_usd / max(qty_oz_tot, 1e-6)), 2)
        pnl_pts = round(s_mult * (eff_exit_px - avg_entry), 2)
        dt_ent, dt_ext = times[e_idx], times[exit_idx]
        d_str = dt_ent.strftime("%Y-%m-%d")

        trades.append({
            "id": len(trades) + 1,
            "entry_idx": int(e_idx), "exit_idx": int(exit_idx),
            "entry_ts": int(ts_sec[e_idx]), "exit_ts": int(ts_sec[exit_idx]),
            "entry_time": dt_ent.strftime("%Y-%m-%d %H:%M UTC"),
            "exit_time": dt_ext.strftime("%Y-%m-%d %H:%M UTC"),
            "date": d_str, "month": dt_ent.strftime("%Y-%m"),
            "day_of_week": dt_ent.strftime("%a"),
            "session": sig.get("session_tag", "ASIA"),
            "is_oos": bool(e_idx >= split_idx),
            "direction": sig["direction"],
            "tf": tf,
            "regime": _reg_of(e_idx),
            "strat_id": sig.get("strat_id", sig["playbook"]),
            "setup_agent": sig["setup_agent"],
            "playbook": sig["playbook"],
            "entry_price": avg_entry, "exit_price": eff_exit_px,
            "sl_price": init_sl_px, "tp1_price": halfcut_px if halfcut_px else tp_px, "tp2_price": tp_px,
            "init_risk_pts": sl_dist,
            "qty_oz": qty_oz_tot, "delta_lots": int(initial_lots),
            "pnl_pts": pnl_pts, "r_multiple": round(net_usd / max(risk_usd, 1.0), 2),
            "mfe_pts": round(peak_fav, 2), "mae_pts": round(worst_adv, 2),
            "gross_pnl_usd": gross_usd, "delta_fee_usd": fee_usd, "net_pnl_usd": net_usd,
            "equity_after": eq,
            "exit_reason": f"50PCT_HALFCUT+{exit_reason}" if (partial_done and "HALFCUT" not in exit_reason) else exit_reason,
            "l2_ratio": round(float(l2_ratio[e_idx]), 3),
            "raw_l2_mean": round(float(M["raw_l2_mean"][e_idx]), 3) if np.isfinite(M["raw_l2_mean"][e_idx]) else None,
            "l2_max": round(float(M["l2_max"][e_idx]), 3),
            "max_bid_wall_10": round(float(M["bid_wall"][e_idx]), 1),
            "max_ask_wall_10": round(float(M["ask_wall"][e_idx]), 1),
            "dom_wall_ratio": round(float(M["dom_wall_ratio"][e_idx]), 2),
            "delta_5m": round(float(d5[e_idx]), 2),
            "delta_15m": round(float(d15[e_idx]), 2),
            "chop_15m": round(float(M["chop"][e_idx]), 1),
            "adx_15m": round(float(M["adx"][e_idx]), 1),
            "vol_z": round(float(vz[e_idx]), 2),
            "spread_pts": round(float(spread[e_idx]), 3),
            "owen_score": round(float(OW["owen_gold_score"][e_idx]), 3),
            "has_mbp10": bool(M["has_mbp10"][e_idx]),
            "has_db5": bool(M["has_db5"][e_idx]),
            "has_db15": bool(M["has_db15"][e_idx]),
        })
        k = max(e_idx + 1, exit_idx)
    return trades


def summarize(label: str, trs: list[dict], n_days: int = 17):
    if not trs:
        print(f"  {label:36s} | 0T")
        return
    w = [t for t in trs if t["net_pnl_usd"] > 0]
    ls = [t for t in trs if t["net_pnl_usd"] <= 0]
    gw = sum(t["net_pnl_usd"] for t in w)
    gl = abs(sum(t["net_pnl_usd"] for t in ls))
    pf = gw / max(gl, 0.01)
    wr = len(w) / len(trs) * 100.0
    net = sum(t["net_pnl_usd"] for t in trs)
    eq, pk, mdd = START_EQUITY, START_EQUITY, 0.0
    for t in trs:
        eq += t["net_pnl_usd"]
        pk = max(pk, eq)
        mdd = max(mdd, (pk - eq) / pk * 100.0)
    tfc = dict(Counter(t["tf"] for t in trs))
    regc = {r: round(sum(t["net_pnl_usd"] for t in trs if t["regime"] == r), 2) for r in ("TRENDING", "SIDEWAYS")}
    print(
        f"  {label:36s} | {len(trs):3d}T ({len(trs)/n_days:.2f}/d) | WR={wr:5.1f}% | PF={pf:4.2f} | "
        f"Net=${net:+7.2f} | DD={mdd:4.1f}% | TFs={tfc} | Reg={regc}"
    )


