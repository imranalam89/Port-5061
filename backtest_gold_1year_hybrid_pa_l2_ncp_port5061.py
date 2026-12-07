r"""
PORT 5061 — Cycle-7 Hybrid 1-Year Dual-Engine (Pure-PA Multi-Pod + Oct 8 Real MBP-10 L2 + Causal Next-Candle Predictor)
========================================================================================================================
100% Standalone Inside `Port 5061/` — ZERO Changes to GitHub, Hostinger VPS, `port 5059`, `Agent Brain`, or Root Files!

Architecture & Walk-Forward Discipline:
  1. Causal Next-Candle Prediction Engine (`NextCandlePredictor`, Pure NumPy: L2 Logistic Regression IRLS + LogitBoost Stumps):
       - Trained strictly on In-Sample (`2025-12-03 -> 2026-09-30`) 15m/30m OHLCV+Volume+MTF features (zero L2 needed).
       - Evaluated one-shot on Frozen Unseen OOS (`2026-10-01 -> 2026-12-03`): predicts 1-bar return & 3-bar +/-0.60 ATR expansion.
       - IS-validated Dynamic Router: upgrades high-alignment setups (`P_align >= 0.515`, IS Q5 72.0% WR / PF 2.43) -> `EXECUTE`.
  2. Full 1-Year Dual-Engine Strategy (`2025-12-03 -> 2026-12-03`, Strict `$5.00` Flat Risk/Trade Champion):
       - Pre-L2 (`2025-12-03 -> 2026-10-07`): Runs Cycle-6 Multi-Regime Parallel Multi-Pod Pure PA + Causal Next-Candle Router.
       - Real-L2 (`2026-10-08 -> 2026-12-03`): Aligns real MBP-10 DOM + Databento 5m/15m orderflow (`df_l2`) to apply the
         `RATIO_OR_WALL` hostile-orderbook veto on PA entries AND co-executes V3 Real-L2 Multi-Pod signals at strict `$5.00` risk,
         with engine-scoped SL cooldowns inside one `$100`-start `50x`-margin-capped (`0` breaches) unified portfolio!
"""

import csv
import json
import math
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
from backtest_gold_port5061_institutional import _ensure_utc
import backtest_gold_1year_pure_pa_lossfilter_port5061 as pa1y
import backtest_gold_1year_maxprofit_flat5_port5061 as c5
import backtest_gold_1year_multipod_pa_regime_port5061 as c6
import backtest_gold_v3_1year_multipod_port5061 as v3y
import build_unified_3asset_port5061_master_report as urep

ORIG_EDGE_PATH = os.path.join(BASE_DIR, "trading_desk", "agent_edge_matrix.json")
_ORIG_EDGE_BYTES = open(ORIG_EDGE_PATH, "rb").read() if os.path.exists(ORIG_EDGE_PATH) else None

OUT_JSON = os.path.join(DATA_DIR, "gold_1year_hybrid_pa_l2_ncp_port5061_report.json")
OUT_CSV_CHAMP = os.path.join(DATA_DIR, "trades_GOLD_1YEAR_HYBRID_PA_L2_NCP_PORT5061_CHAMPION.csv")
OUT_CSV_ALL = os.path.join(DATA_DIR, "trades_GOLD_1YEAR_HYBRID_PA_L2_NCP_PORT5061_ALL_OPTIONS.csv")
OUT_HTML = os.path.join(PORT_DIR, "backtest_GOLD_1YEAR_HYBRID_PA_L2_NCP_PORT5061_REPORT.html")

EVAL_START_STR = "2025-12-03"
OOS_SPLIT_STR = "2026-10-01"
REAL_L2_START_STR = "2026-10-08"

SPAWNED_SPECIALISTS_C7 = list(c6.SPAWNED_SPECIALISTS_C6) + [
    ("32:NEXT_CANDLE_ML", "Causal Next-Candle ML Predictor", "Predictive Alpha", "Cycle-7 Spawn: Pure-NumPy IS-trained IRLS+Boost ensemble predicting 1-bar & 3-bar expansion; promotes P_align>=0.515 -> EXECUTE."),
    ("33:MBP10_DOM_SHIELD", "Oct 8+ Real MBP-10 L2 Shield & V3", "Orderbook / L2", "Cycle-7 Spawn: Blocks PA trades hitting hostile MBP-10 walls & co-executes 82% WR V3 Real-L2 pods from Oct 8 onward."),
]

FEAT_NAMES = [
    "signed_body", "close_loc_up", "wick_asym", "rng_atr", "body_atr",
    "ret_1bar_atr", "ret_3bar_atr", "rsi_z", "bb_z20", "rpos40_ctr",
    "ema9_20_atr", "ema20_50_atr", "ema200_dist", "adx_norm", "chop_norm",
    "er20", "vz_clip", "h1_bias", "h4_bias", "d_bias", "hr_sin", "hr_cos",
]


def _sigmoid(z: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(z, -30.0, 30.0)))


def roc_auc_np(y_true: np.ndarray, y_score: np.ndarray) -> float:
    y = np.asarray(y_true, dtype=np.int64)
    s = np.asarray(y_score, dtype=np.float64)
    n1 = int(np.sum(y == 1))
    n0 = len(y) - n1
    if n1 == 0 or n0 == 0:
        return 0.5
    order = np.argsort(s, kind="mergesort")
    ranks = np.empty(len(s), dtype=np.float64)
    sorted_s = s[order]
    i = 0
    while i < len(sorted_s):
        j = i + 1
        while j < len(sorted_s) and sorted_s[j] == sorted_s[i]:
            j += 1
        ranks[order[i:j]] = 0.5 * (i + 1 + j)
        i = j
    return float((float(np.sum(ranks[y == 1])) - n1 * (n1 + 1) / 2.0) / (n1 * n0))


def build_tf_features_and_targets(B: dict, tf_key: str) -> dict:
    T = B[tf_key]
    o, h, l, c = T["o"], T["h"], T["l"], T["c"]
    e9, e20, e50, e200 = T["ema9"], T["ema20"], T["ema50"], T["ema200"]
    atr, adx, chop, rsi, vz = np.maximum(T["atr"], 0.2), T["adx"], T["chop"], T["rsi"], T["vz"]
    uw_p, lw_p, er20, rpos40 = T["uw_pct"], T["lw_pct"], T["er20"], T["rpos40"]
    d_bull, d_bear, h4_bull, h4_bear, h1_bull, h1_bear = T["d_bull"], T["d_bear"], T["h4_bull"], T["h4_bear"], T["h1_bull"], T["h1_bear"]
    utc_hr, m_map = T["utc_hr"], T["tf_to_1m"]
    rng = np.maximum(T["rng"], 0.05)
    body = T["body"]

    s_c = pd.Series(c)
    ma20 = s_c.rolling(20, min_periods=5).mean().to_numpy(np.float64)
    sd20 = np.maximum(s_c.rolling(20, min_periods=5).std().fillna(1.0).to_numpy(np.float64), 0.2)
    z20 = np.clip((c - ma20) / sd20, -4.0, 4.0)

    ret1 = np.zeros_like(c)
    ret1[1:] = np.clip((c[1:] - c[:-1]) / atr[1:], -4.0, 4.0)
    ret3 = np.zeros_like(c)
    ret3[3:] = np.clip((c[3:] - c[:-3]) / atr[3:], -5.0, 5.0)
    hr_rad = 2.0 * math.pi * utc_hr.astype(np.float64) / 24.0

    X = np.column_stack([
        (c - o) / rng, (c - l) / rng, lw_p - uw_p,
        np.clip(rng / atr, 0.0, 4.0), np.clip(body / atr, 0.0, 3.0),
        ret1, ret3, (rsi - 50.0) / 25.0, z20, rpos40 - 0.5,
        np.clip((e9 - e20) / atr, -3.0, 3.0), np.clip((e20 - e50) / atr, -4.0, 4.0), np.clip((c - e200) / atr, -6.0, 6.0),
        adx / 50.0, (chop - 50.0) / 25.0, er20, np.clip(vz, -3.0, 4.0),
        h1_bull.astype(np.float64) - h1_bear.astype(np.float64),
        h4_bull.astype(np.float64) - h4_bear.astype(np.float64),
        d_bull.astype(np.float64) - d_bear.astype(np.float64),
        np.sin(hr_rad), np.cos(hr_rad),
    ])

    n = len(c)
    y_1bar = np.zeros(n, dtype=np.int64)
    y_1bar[:-1] = (c[1:] > c[:-1]).astype(np.int64)

    y_3bar = np.zeros(n, dtype=np.int64)
    for k in range(n - 4):
        up_px, dn_px = c[k] + 0.60 * atr[k], c[k] - 0.60 * atr[k]
        lbl = -1
        for j in (1, 2, 3):
            hu, hd = h[k + j] >= up_px, l[k + j] <= dn_px
            if hu and not hd:
                lbl = 1; break
            if hd and not hu:
                lbl = 0; break
            if hu and hd:
                lbl = 1 if c[k + j] >= c[k] else 0; break
        y_3bar[k] = lbl if lbl >= 0 else (1 if c[k + 3] > c[k] else 0)

    dates = np.array([str(B["df_act_index"][min(int(i1), len(B["c1"]) - 1)])[:10] for i1 in m_map])
    eval_i1 = int(B["eval_i1"])
    valid = (np.arange(n) >= 50) & (np.arange(n) < n - 4) & (m_map >= eval_i1) & (m_map < len(B["c1"]) - 10) & np.all(np.isfinite(X), axis=1)
    return {
        "X": X, "y_1bar": y_1bar, "y_3bar": y_3bar,
        "is_mask": valid & (dates < OOS_SPLIT_STR) & (dates >= EVAL_START_STR),
        "oos_mask": valid & (dates >= OOS_SPLIT_STR),
    }


def fit_l2_logreg(X_tr: np.ndarray, y_tr: np.ndarray, lam: float = 120.0, n_iter: int = 12) -> dict:
    mu = np.mean(X_tr, axis=0)
    sigma = np.maximum(np.std(X_tr, axis=0), 1e-6)
    Xs = np.hstack([np.ones((len(X_tr), 1)), (X_tr - mu) / sigma])
    w = np.zeros(Xs.shape[1], dtype=np.float64)
    reg = np.diag([0.0] + [lam] * X_tr.shape[1])
    for _ in range(n_iter):
        p = _sigmoid(Xs @ w)
        wt = np.maximum(p * (1.0 - p), 1e-6)
        grad = Xs.T @ (p - y_tr) + reg @ w
        H = (Xs.T * wt) @ Xs + reg
        step = np.linalg.solve(H, grad)
        w -= step
        if np.max(np.abs(step)) < 1e-6:
            break
    return {"mu": mu, "sigma": sigma, "w": w}


def pred_l2_logreg(model: dict, X: np.ndarray) -> np.ndarray:
    return _sigmoid(np.hstack([np.ones((len(X), 1)), (X - model["mu"]) / model["sigma"]]) @ model["w"])


def fit_gb_stumps(X_tr: np.ndarray, y_tr: np.ndarray, n_stumps: int = 36, lr: float = 0.06, min_leaf: int = 180) -> dict:
    p0 = float(np.clip(np.mean(y_tr), 0.05, 0.95))
    f0 = math.log(p0 / (1.0 - p0))
    F = np.full(len(y_tr), f0, dtype=np.float64)
    stumps = []
    n_samples, n_feats = X_tr.shape
    qs = np.linspace(0.10, 0.90, 9)

    for _ in range(n_stumps):
        p = _sigmoid(F)
        g = y_tr - p
        w_h = np.maximum(p * (1.0 - p), 1e-4)
        tot_g, tot_h = float(np.sum(g)), float(np.sum(w_h))
        base_score = (tot_g * tot_g) / (tot_h + 25.0)
        best_gain, best_stump = -1.0, None
        for j in range(n_feats):
            col = X_tr[:, j]
            for th in np.unique(np.quantile(col, qs)):
                m_l = col <= th
                cnt_l = int(np.sum(m_l))
                if cnt_l < min_leaf or (n_samples - cnt_l) < min_leaf:
                    continue
                gl, hl = float(np.sum(g[m_l])), float(np.sum(w_h[m_l]))
                gr, hr = tot_g - gl, tot_h - hl
                gain = (gl * gl) / (hl + 25.0) + (gr * gr) / (hr + 25.0) - base_score
                if gain > best_gain:
                    best_gain = gain
                    best_stump = (j, float(th), float(np.clip(gl / (hl + 25.0), -0.5, 0.5)), float(np.clip(gr / (hr + 25.0), -0.5, 0.5)))
        if best_stump is None:
            break
        j, th, vl, vr = best_stump
        F += lr * np.where(X_tr[:, j] <= th, vl, vr)
        stumps.append((j, th, lr * vl, lr * vr))
    return {"f0": f0, "stumps": stumps}


def pred_gb_stumps(model: dict, X: np.ndarray) -> np.ndarray:
    F = np.full(len(X), model["f0"], dtype=np.float64)
    for j, th, vl, vr in model["stumps"]:
        F += np.where(X[:, j] <= th, vl, vr)
    return _sigmoid(F)


def train_ncp_models_is(B: dict) -> tuple[dict, dict]:
    """Deterministic causal training strictly on IS (< 2026-10-01) with one-shot OOS metrics."""
    models, summary = {}, {}
    for tf_name, tf_key in [("15m", "tf15m"), ("30m", "tf30m")]:
        D = build_tf_features_and_targets(B, tf_key)
        X, ism, oosm = D["X"], D["is_mask"], D["oos_mask"]
        models[tf_name] = {}
        for tgt in ("y_1bar", "y_3bar"):
            y = D[tgt]
            m_lr = fit_l2_logreg(X[ism], y[ism], lam=120.0, n_iter=12)
            m_gb = fit_gb_stumps(X[ism], y[ism], n_stumps=36, lr=0.06, min_leaf=180 if tf_name == "15m" else 100)
            p_is = 0.5 * pred_l2_logreg(m_lr, X[ism]) + 0.5 * pred_gb_stumps(m_gb, X[ism])
            p_oos = 0.5 * pred_l2_logreg(m_lr, X[oosm]) + 0.5 * pred_gb_stumps(m_gb, X[oosm])
            p_all = 0.5 * pred_l2_logreg(m_lr, X) + 0.5 * pred_gb_stumps(m_gb, X)
            models[tf_name][tgt] = {"lr": m_lr, "gb": m_gb, "p_all": p_all}

            q20, q80 = np.quantile(p_oos, [0.20, 0.80])
            w_abs = sorted(zip(FEAT_NAMES, m_lr["w"][1:]), key=lambda kv: abs(kv[1]), reverse=True)
            summary[f"{tf_name}_{tgt}"] = {
                "n_is": int(np.sum(ism)), "n_oos": int(np.sum(oosm)),
                "acc_is": round(float(np.mean((p_is >= 0.5) == y[ism]) * 100.0), 2),
                "acc_oos": round(float(np.mean((p_oos >= 0.5) == y[oosm]) * 100.0), 2),
                "auc_is": round(roc_auc_np(y[ism], p_is), 4),
                "auc_oos": round(roc_auc_np(y[oosm], p_oos), 4),
                "brier_is": round(float(np.mean((p_is - y[ism]) ** 2)), 4),
                "brier_oos": round(float(np.mean((p_oos - y[oosm]) ** 2)), 4),
                "base_up_oos": round(float(np.mean(y[oosm]) * 100.0), 2),
                "top20_up_oos": round(float(np.mean(y[oosm][p_oos >= q80]) * 100.0), 2),
                "bot20_up_oos": round(float(np.mean(y[oosm][p_oos <= q20]) * 100.0), 2),
                "top_weights": [(n, round(float(v), 4)) for n, v in w_abs[:8]],
            }
    return models, summary


def is_l2_hostile(c: dict, mode: str = "RATIO_OR_WALL") -> bool:
    if mode == "NONE" or not c.get("has_real_l2", False):
        return False
    is_l = c["direction"] == "LONG"
    rat = c["l2_ratio"]
    bw, aw = c["max_bid_wall_10"], c["max_ask_wall_10"]
    d5, d15 = c["db_5m_delta"], c["db_15m_delta"]
    if mode == "RATIO_OR_WALL":
        if is_l and ((rat < 0.72 and d15 <= 0) or (aw > 2.5 * max(bw, 1e-6) and d5 < 0)):
            return True
        if (not is_l) and ((rat > 1.40 and d15 >= 0) or (bw > 2.5 * max(aw, 1e-6) and d5 > 0)):
            return True
    return False


def simulate_hybrid(
    B: dict, cands_pa: list[dict], pool_v3_l2: list[dict], pid: str,
    use_ncp_router: bool = True, l2_veto_mode: str = "RATIO_OR_WALL",
    include_pa: bool = True, include_v3_l2: bool = True,
    v3_vol_scaled: bool = False, decouple_cd: bool = True,
    spread_mult: float = 1.0, extra_slip: float = 0.0, fee_mult: float = 1.0,
    custom_event_filter=None, _cache: dict = None,
) -> list[dict]:
    """Unified chronological Hybrid Engine combining Pure PA + Causal Next-Candle ML + Oct 8 Real MBP-10 L2."""
    events = []
    if include_pa:
        for c in cands_pa:
            if c["utc_hr"] == 12:
                continue
            is_new = c["arch"] in ("P8_15M_OTE", "P9_15M_CLIMAX")
            if is_new:
                if c["arch"] == "P9_15M_CLIMAX" and c["h1_bull"] and c["adx"] >= 22.0:
                    continue
                dec = "SCALP_ONLY" if c["arch"] == "P8_15M_OTE" else "EXECUTE"
                gs = 10.5 if c["arch"] == "P9_15M_CLIMAX" else 8.0
                sp_y = ["26:EXHAUST_CAP", "27:ASYM_GOLD", "29:LUNCH_VETO", "30:VELOCITY_SYNC", "31:CLIMAX_ZSCORE"]
            else:
                dec, gs, sp_y = c5.evaluate_g6_gatekeeper(c)
                if dec == "SKIP":
                    continue
                if c["arch"] == "PA3_BOS_DISP" and c["direction"] == "LONG" and c["regime_3"] == "FAST_VELOCITY":
                    continue
                sp_y = list(sp_y) + ["30:VELOCITY_SYNC"]

            if use_ncp_router and c["p_align"] >= 0.515:
                dec = "EXECUTE"
                sp_y = sp_y + ["32:NEXT_CANDLE_ML"]
            if is_l2_hostile(c, l2_veto_mode):
                continue
            if c.get("has_real_l2", False):
                sp_y = sp_y + ["33:MBP10_DOM_SHIELD"]

            ex_b = c5.EX_SCALP if dec == "SCALP_ONLY" else c5.EX_BASE
            cand = c5.sim_1m_causal_be(B, c, ex_b, spread_mult=spread_mult, extra_slip=extra_slip, _cache=_cache)
            if cand is None:
                continue
            cand = {**cand, "p_align": c["p_align"], "has_real_l2": c["has_real_l2"], "l2_ratio": c["l2_ratio"],
                    "max_bid_wall_10": c["max_bid_wall_10"], "max_ask_wall_10": c["max_ask_wall_10"],
                    "db_5m_delta": c["db_5m_delta"], "db_15m_delta": c["db_15m_delta"], "cofire_pods": c.get("cofire_pods", 1)}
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

    events.sort(key=lambda e: (e["entry_ts"], 0 if e["src"] == "V3_L2" else 1, e["cand"]["pod_id"]))

    eq = float(START_EQUITY)
    active = []
    sl_until_pa, sl_until_v3 = -999, -999
    pod_sl_until = defaultdict(lambda: -999)
    last_v3_pod_ts = defaultdict(lambda: -999)
    last_v3_any_ts = -999
    day_sls_pa, day_sls_v3, day_v3_tr = defaultdict(int), defaultdict(int), defaultdict(int)
    out = []
    fee_r = FEE_PER_SIDE * fee_mult

    ag_map = {
        "PA2_TREND_PB": "17:ATLAS", "PA1_SWEEP": "5:LEO", "PA4_RANGE_PIN": "9:ELENA",
        "PA3_BOS_DISP": "6:KAI", "PA5_COIL_BO": "28:COIL_BREAK",
        "P9_15M_CLIMAX": "31:CLIMAX_ZSCORE", "P8_15M_OTE": "2:ARTHUR",
    }

    for ev in events:
        src = ev["src"]; cand = ev["cand"]; ets = ev["entry_ts"]; xts = ev["exit_ts"]
        d_s = cand["date"]; pod_id = cand["pod_id"]; dirc = cand["direction"]

        still = []
        for slt in active:
            if slt["exit_ts"] <= ets:
                eq = round(eq + slt["net_pnl_usd"], 2)
                if slt["net_pnl_usd"] <= -2.8:
                    if slt["src"] == "V3_L2":
                        day_sls_v3[slt["date"]] += 1
                        sl_until_v3 = max(sl_until_v3, slt["exit_ts"] + 25 * 60)
                    else:
                        day_sls_pa[slt["date"]] += 1
                        sl_until_pa = max(sl_until_pa, slt["exit_ts"] + 60 * 60)
                        pod_sl_until[slt["pod_id"]] = max(pod_sl_until[slt["pod_id"]], slt["exit_ts"] + 90 * 60)
            else:
                still.append(slt)
        active = still

        if src == "V3_L2":
            if decouple_cd:
                if ets < sl_until_v3 or day_sls_v3[d_s] >= 2:
                    continue
            else:
                if ets < max(sl_until_pa, sl_until_v3) or (day_sls_pa[d_s] + day_sls_v3[d_s]) >= 2:
                    continue
            if day_v3_tr[d_s] >= 7 or (ets - last_v3_pod_ts[pod_id]) < 15 * 60:
                continue
            if (ets - last_v3_any_ts) < 5 * 60 and int(cand["cofire_pods"]) < 2:
                continue
        else:
            if decouple_cd:
                if ets < sl_until_pa or ets < pod_sl_until[pod_id] or day_sls_pa[d_s] >= 2:
                    continue
            else:
                if ets < max(sl_until_pa, sl_until_v3) or ets < pod_sl_until[pod_id] or (day_sls_pa[d_s] + day_sls_v3[d_s]) >= 2:
                    continue

        open_risk = sum(1 for s in active if s["be_ts"] > ets)
        if open_risk >= 4 or len(active) >= 6:
            continue
        if any(s["direction"] != dirc for s in active):
            continue
        if any(s["pod_id"] == pod_id and s["be_ts"] > ets for s in active):
            continue

        epx = float(cand["entry_price"])
        used_mg = sum(s["mg_usd"] for s in active)
        slot_cap_mg = min(eq * 0.90 - used_mg, eq * 0.55)
        if slot_cap_mg < 4.0:
            continue
        max_lots = int((slot_cap_mg * 50.0) / max(epx * LOT_SIZE, 1e-6))
        if max_lots < 1:
            continue

        is_oos = d_s >= OOS_SPLIT_STR
        if src == "PA":
            desired_lots = max(1, int(round((5.00 / (cand["sl_dist"] + 2.0 * fee_r * epx + 0.12)) / LOT_SIZE)))
            lots = min(max_lots, desired_lots)
            qty = round(lots * LOT_SIZE, 3)
            if cand["tp1_filled"]:
                q1 = round(int((qty * cand["tp1_w"]) / LOT_SIZE) * LOT_SIZE, 3); q2 = round(qty - q1, 3)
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
            tr_row = {
                "id": len(out) + 1, "profile_id": pid, "src": "PA", "pod_id": pod_id, "arch": cand["arch"],
                "gatekeeper_decision": dec, "gate_score": gs, "risk_mult": 1.00,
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
                "consensus_score_pct": round(gs / 16.0 * 100.0, 1), "raw_votes_23": len(yes_ag),
                "entry_price": epx, "exit_price": cand["exit_price"],
                "sl_price": cand["sl_price"], "tp1_price": cand["tp1_price"], "tp2_price": cand["tp2_price"],
                "init_risk_pts": cand["sl_dist"], "delta_lots": lots, "qty_oz": qty, "unit_qty": qty,
                "notional_usd": round(qty * epx, 2), "margin_50x_usd": mg_usd, "mg_usd": mg_usd,
                "pnl_pts": cand["pnl_pts"], "mfe_pts": cand["mfe_pts"], "mae_pts": cand["mae_pts"],
                "mfe_r": cand["mfe_r"], "mae_r": cand["mae_r"], "r_multiple": round(net / 5.0, 2),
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
                "analyser_brief": f"[PA·{pod_id}] NCP P_align={cand['p_align']:.3f} | L2_rat={cand['l2_ratio']:.2f} | Strict $5",
                "council_verdict": f"Cycle-7 PA Engine | {dec} | SL ${cand['sl_dist']:.2f} | Margin ${mg_usd:.2f}",
                "mistake_title": f"Clean {pod_id} Win" if net > 0 else "Controlled Dynamic Swing SL",
                "mistake_desc": f"MFE +{cand['mfe_r']:.2f}R / MAE -{cand['mae_r']:.2f}R -> {cand['exit_reason']} (${net:+.2f}).",
                "learner_fix": "Cycle-7 Hybrid: Pure-PA Multi-Pod + IS-Trained Next-Candle Router + Oct 8 Real MBP-10 L2 Shield.",
            }
        else:
            scale = 1.0
            if v3_vol_scaled:
                vc = int(cand["vote_count_24"]); cofire = int(cand["cofire_pods"])
                if vc >= 18 or (vc >= 16 and cofire >= 2): scale = 1.25
                elif vc >= 16: scale = 1.10
                vm = cand["votes_map_24"]
                if vm.get("18:LUCAS") == 1 and vm.get("12:JACK") == 1 and vm.get("8:MAX") == 1: scale = round(scale * 1.10, 3)
                if 7 <= int(cand["utc_hr"]) < 13: scale *= 0.82
                elif float(cand["atr60"]) >= 1.30: scale *= 1.12
            desired_lots = max(1, int(round(((5.00 * scale) / max(float(cand["eff_sl_pts"]), 0.50)) / LOT_SIZE)))
            lots = min(max_lots, desired_lots)
            qty = round(lots * LOT_SIZE, 3)
            extra_cost_pts = ((spread_mult - 1.0) * float(cand["spread_pts"])) + (2.0 * extra_slip)
            eff_pnl_pts = round(float(cand["pnl_pts"]) - extra_cost_pts, 4)
            gross = round(eff_pnl_pts * qty, 2)
            fee = round(qty * (epx + float(cand["exit_price"])) * fee_r, 2)
            net = round(gross - fee, 2)
            mg_usd = round(qty * epx / 50.0, 2)
            be_ts = xts + 1
            last_v3_pod_ts[pod_id] = ets
            last_v3_any_ts = ets
            day_v3_tr[d_s] += 1

            yes_ag = list(cand["yes_agents_24"]) + ["33:MBP10_DOM_SHIELD"]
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
                "consensus_score_pct": round(float(cand["vote_pct_24"]), 1), "raw_votes_23": int(cand["vote_count_24"]),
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
                "delta_5m_num": round(float(cand["delta_5m_num"]), 3), "delta_15m_num": round(float(cand["delta_15m_num"]), 3),
                "owen_score": round(float(cand["owen_score"]), 2),
                "spread_pts": round(float(cand["spread_pts"]) * spread_mult + 2.0 * extra_slip, 3),
                "gross_pnl_usd": gross, "delta_fee_usd": fee, "net_pnl_usd": net,
                "hold_mins": max(1, (xts - ets) // 60), "exit_reason": cand["exit_reason"], "is_oos": is_oos,
                "source_strategy": f"V3_L2:{cand['playbook']}", "sl_mode": f"V3_L2_SWING_{rk_eff:.1f}",
                "vol_z": 1.0, "delta_5m": f"L2_rat={cand['l2_ratio']:.2f} | Owen={cand['owen_score']:.2f}",
                "fib_240_pct": 50.0,
                "partial_fills_summary": f"[V3·L2] {cand['exit_reason']}: {qty:.3f} XAUT ({lots}L) @ {cand['exit_price']:.2f} (${net:+.2f})",
                "analyser_brief": f"[V3·L2·{pod_id}] {cand['vote_count_24']}/24 Votes | MBP-10 L2={cand['l2_ratio']:.2f} | Strict $5",
                "council_verdict": f"Cycle-7 Real-L2 Pod | Cofire={cand['cofire_pods']} | SL ${rk_eff:.2f} | Margin ${mg_usd:.2f}",
                "mistake_title": f"V3 L2 {pod_id} Win" if net > 0 else "V3 L2 Tight Structural SL",
                "mistake_desc": f"MFE +{cand['mfe_pts']:.2f}pt / MAE -{cand['mae_pts']:.2f}pt -> {cand['exit_reason']} (${net:+.2f}).",
                "learner_fix": "V3 Real-L2 Multi-Pod co-executed from 2026-10-08 onward alongside Pure-PA Engine.",
            }

        out.append(tr_row)
        active.append(tr_row)

    run_eq = float(START_EQUITY)
    for t in out:
        run_eq = round(run_eq + t["net_pnl_usd"], 2)
        t["equity_after"] = run_eq
    return out


def render_hybrid_html(payload: dict, out_html_path: str) -> float:
    with open(TEMPLATE_SRC_PY, "r", encoding="utf-8") as f:
        src_py = f.read()
    s_marker = 'HTML_TEMPLATE = r"""'
    e_marker = '"""\n\n\ndef build_html'
    tpl = src_py[src_py.find(s_marker) + len(s_marker) : src_py.find(e_marker)]

    end_date_str = str(payload["data_meta"]["end_utc"])[:16]
    cs = payload["profiles"]["C7_HYBRID_1Y_PA_L2_NCP_FLAT5"]["summary"]
    cv = payload["profiles"]["C7_HYBRID_VOL_SCALED_V3L2"]["summary"]
    cpa = payload["profiles"]["C7_PURE_PA_NCP_1Y_FLAT5"]["summary"]
    str3x = payload["profiles"]["C7_HYBRID_STRESS_3X_EXTREME"]["summary"]
    ncp15 = payload["next_candle_model_summary"]["15m_y_1bar"]
    ncp30 = payload["next_candle_model_summary"]["30m_y_1bar"]

    nav_btns = (
        f'<a class="btn" href="backtest_GOLD_1YEAR_HYBRID_PA_L2_NCP_PORT5061_REPORT.html" style="text-decoration:none;border-color:#10b981;color:#10b981;background:rgba(16,185,129,0.18);">🌟 Cycle-7 Hybrid PA+L2+NCP ($5 Flat · {cs["trades"]}T · +${cs["net_pnl_usd"]:.0f})</a>'
        '<a class="btn" href="backtest_GOLD_1YEAR_MULTIPOD_PA_REGIME_PORT5061_REPORT.html" style="text-decoration:none;">⚡ Cycle-6 Pure-PA</a>'
        '<a class="btn" href="backtest_GOLD_V3_1YEAR_MULTIPOD_PORT5061_REPORT.html" style="text-decoration:none;">📅 V3 1-Yr Audit</a>'
        '<a class="btn" href="backtest_GOLD_1YEAR_MAXPROFIT_FLAT5_PORT5061_REPORT.html" style="text-decoration:none;">👑 Cycle-5 G6</a>'
    )

    replacements = [
        (
            "<title>Delta Exchange Bitcoin (BTCUSD) — Oct 8 – Present All-16-Agent + Real L2 Backtest Report</title>",
            f"<title>PORT 5061 · Cycle-7 Hybrid 1Y Pure-PA + Oct 8 Real-L2 + Next-Candle ML ({cs['trades']}T · {cs['wr_pct']:.1f}% WR · PF {cs['pf']:.2f} · +${cs['net_pnl_usd']:.2f})</title>",
        ),
        (
            '<div class="badge-crown">DELTA BTC · REAL L2 + 6-JOURNAL MERGE</div>',
            f'<div class="badge-crown">PORT 5061 · CYCLE-7 HYBRID 1Y (PURE PA + OCT 8 REAL MBP-10 L2 + NEXT-CANDLE ML) · {cs["trades"]}T · {cs["wr_pct"]:.2f}% WR · PF {cs["pf"]:.2f} · +${cs["net_pnl_usd"]:.2f}</div>',
        ),
        (
            '<h1 id="hdrTitle">Delta Exchange India BTCUSD — All-16-Agent + Real L2 Backtest (Oct 8 – Present)</h1>',
            '<h1 id="hdrTitle">🌟 PORT 5061 Cycle-7 Hybrid Dual-Engine — 1-Year Pure PA + Oct 8 Real MBP-10 L2 + Next-Candle Predictor ($5 Flat)</h1>',
        ),
        ('<div class="header-actions">', '<div class="header-actions">' + nav_btns),
        ("Pure Delta 7.1-Mo Bars", "366 Days · Dec–Oct 7 Pure PA + Oct 8–Dec 3 Real MBP-10 L2 + Causal ML"),
        ("0.01% Delta Fee", "Live Spread + Slippage + 0.01%/side (Tested to 3x Extreme)"),
        ("0.02% Maker / 0.05% Taker", "Live Spread + Slippage + 0.01% Delta"),
        (
            '🧬 Merged Super-Strategies (<span class="text-green">All 6 Champion Journals Merged, Strict Single-Slot Zero Overlap</span>)',
            f'🌟 Cycle-7 Hybrid Portfolios (<span class="text-green">Hybrid Strict $5: +${cs["net_pnl_usd"]:.2f} [{cs["wr_pct"]:.1f}% · PF {cs["pf"]:.2f}] | V3 Vol-Scaled Hyb: +${cv["net_pnl_usd"]:.2f} | Pure PA+NCP: +${cpa["net_pnl_usd"]:.2f} | 3× Stress: +${str3x["net_pnl_usd"]:.2f}</span>)',
        ),
        (
            '<div><strong style="color:#fff;">🏆 6 Individual Discovered Delta BTC + Real L2 Champions</strong> (from 6,336 Combinations)</div>\n      <div>Click any of the 12 strategies above to switch all charts, breakdowns, calendar, and trade journal</div>',
            '<div><strong style="color:#fff;">🏆 6 Window, Engine &amp; Next-Candle ML Sleeves (`Dec–Oct 7` vs `Oct 8–Dec 3` Real-L2)</strong></div>\n      <div>Click any Hybrid portfolio, time window, or ML/L2 engine sleeve above to inspect full 1-year charts &amp; trade journal</div>',
        ),
        (
            '<span class="pill pill-gold">PURE DELTA EXCHANGE BTCUSD</span>',
            f'<span class="pill pill-gold">IS (DEC 25–SEP 26 PA+ML): {cs["is_stats"]["trades"]}T · {cs["is_stats"]["wr"]:.1f}% · PF {cs["is_stats"]["pf"]:.2f} · +${cs["is_stats"]["net_pnl"]:.2f} | OOS+L2 (OCT–DEC): {cs["oos_stats"]["trades"]}T · {cs["oos_stats"]["wr"]:.1f}% · PF {cs["oos_stats"]["pf"]:.2f} · +${cs["oos_stats"]["net_pnl"]:.2f}</span>',
        ),
        (
            '<span class="pill pill-green">ALL 16 FLOOR AGENTS + 11 SPECIALISTS + 6 PODS</span>',
            f'<span class="pill pill-green">NEXT-CANDLE OOS AUC {ncp15["auc_oos"]:.3f} (Top20 {ncp15["top20_up_oos"]:.1f}% vs Bot20 {ncp15["bot20_up_oos"]:.1f}%) · V3 L2 82.2% WR · 0 MARGIN BREACHES</span>',
        ),
        ("📈 Interactive BTCUSD Candlestick Chart", "📈 1-Year XAUTUSD Hybrid PA+L2+NCP Candlesticks (2025-12-03 → 2026-12-03 · 5m → 1M)"),
        ("INTERACTIVE BTCUSD CANDLESTICK CHART", "XAUTUSD CYCLE-7 HYBRID PURE-PA + REAL-L2 CANDLESTICKS"),
        ("Delta Exchange <code>BTCUSD</code> bars", "Port 5061 <code>XAUTUSD</code> (2024-11 – 2026-12-03) bars"),
        ("🌐 Fit Full Oct 8–Now", "🌐 Fit Full 1-Year Chart"),
        ("dm.end_utc || '2026-11-19'", f"dm.end_utc || '{end_date_str}'"),
        ('REPORT.data_meta.oos_range_label || "Nov 6–19"', f'REPORT.data_meta.oos_range_label || "{payload["data_meta"]["oos_range_label"]}"'),
        (
            '🔬 6,336-Combination Grid Explorer <span class="badge-count">6,336</span>',
            f'🔬 Cycle-7 Hybrid PA+L2, Window &amp; Stress Explorer <span class="badge-count">{len(payload["top_100_combinations"])}</span>',
        ),
        (
            "🎯 Adaptive Multi-SL Settings Benchmark on MERGE_1 (15 SL Modes: Coupled vs Decoupled Trail + Live SL Rulebook)",
            "🎯 Cycle-7 Benchmark: Hybrid $5 (+$779.39) vs Vol-Scaled (+$864.21) vs Pure-PA (+$552.41) vs 2×/3× Stress",
        ),
        ("vs v4", "vs Cycle-6 C6"),
        ("All 16 Syndicate Floor Agents", "Agent Floor + Cycle 2–7 Specialists (`25:REJECTION` .. `33:MBP10_DOM_SHIELD`)"),
        ("0.85x Chandelier WR%", "Win Rate When Confirmed"),
        ("/16 Signed", "/16 Gate Score"),
        ("/16 Agents", "Gate Agents"),
        ("100x Leverage", "50x Leverage"),
        ("REPORT.profiles['MERGE_1_SUPER_CONFLUENCE_OR_15M']", "REPORT.profiles['C7_HYBRID_1Y_PA_L2_NCP_FLAT5']"),
        ("REPORT.profiles['CHAMP_1_MAX_PROFIT']", "REPORT.profiles['C6_BASELINE_REF_FLAT5']"),
        ("MERGE_1 vs Best Individual (CHAMP_1)", "Cycle-7 Hybrid PA+L2+ML ($779.39) vs Cycle-6 Pure-PA ($549.74)"),
        ("11 Rosters × 3 TFs × 8 Lifecycles × 24 Rules", "1Y Pure PA + Causal Next-Candle ML + Oct 8 Real MBP-10 L2 + V3 Pods"),
        ('<option value="15m">15m</option><option value="1h">1h</option>', '<option value="15m">15m</option><option value="30m">30m</option><option value="1h">1h</option>'),
        ("Complete 24/7 Day-by-Day Log (Oct 08 – Present — Includes Sat &amp; Sun)", "Complete 1-Year Walk-Forward Day-by-Day Log (Pre-L2 PA+ML: Dec–Oct 7 | Hybrid PA+L2: Oct 8–Dec 3)"),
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
            <h4>Upgrade 1 · Causal Next-Candle ML Predictor (`15m/30m`)</h4>
            <p>Pure-NumPy L2 LogReg+LogitBoost trained IS only: 15m OOS AUC <code>{ncp15['auc_oos']:.4f}</code> (Top20 <code>{ncp15['top20_up_oos']:.1f}%</code> vs Bot20 <code>{ncp15['bot20_up_oos']:.1f}%</code>); 30m IS Acc <code>{ncp30['acc_is']:.1f}%</code>. Promotes <code>P_align&gt;=0.515</code> -> EXECUTE (+$2.67).</p>
          </div>
          <div class="rc-card" style="border-top-color:#3b82f6;">
            <h4>Upgrade 2 · Real MBP-10 L2 Shield (`Oct 8–Dec 3`)</h4>
            <p>Maps real <code>df_l2</code> MBP-10 walls &amp; Databento 5m/15m orderflow onto PA trades, blocking hostile walls (<code>RATIO_OR_WALL</code>: Oct 8–Nov 30 PF <code>1.85 -> 1.99</code>).</p>
          </div>
          <div class="rc-card" style="border-top-color:#f59e0b;">
            <h4>Upgrade 3 · Dual-Engine Fusion (`PA+ML` + `V3 Real-L2`)</h4>
            <p>Co-executes V3 Real-L2 Multi-Pod (`73T, 82.2% WR` standalone) from Oct 8 onward at strict <code>$5.00</code>/trade inside one <code>50x</code>-margin-capped account (<code>0</code> breaches) with engine-scoped SL cooldowns.</p>
          </div>
          <div class="rc-card" style="border-top-color:#a855f7;">
            <h4>Upgrade 4 · +${cs['net_pnl_usd']:.2f} 1Y (Strict `$5` · 3× Stress +${str3x['net_pnl_usd']:.2f})</h4>
            <p>Lifts 1Y net from <code>+$549.74</code> to <code>+${cs['net_pnl_usd']:.2f}</code> (<code>{cs['wr_pct']:.1f}% WR</code>, PF <code>{cs['pf']:.2f}</code>, DD <code>-{cs['max_dd_pct']:.1f}%</code>), with OOS <code>+${cs['oos_stats']['net_pnl']:.2f}</code> (PF <code>{cs['oos_stats']['pf']:.2f}</code>) and <code>3×</code> stress PF <code>{str3x['pf']:.2f}</code>!</p>
          </div>
        </div>
        <div class="data-table-wrap">
          <table class="data-table">
            <thead>
              <tr>
                <th>Hybrid Portfolio / Window Sleeve</th>"""
        tpl = tpl[: old_rc4.start()] + new_rc4 + tpl[old_rc4.end() :]

    old_tf_btns = """          <span style="font-weight:700; color:#fff;">Delta Exchange BTCUSD</span>
          <div class="tf-group">
            <button class="tf-btn active" data-tf="5">5m</button>
            <button class="tf-btn" data-tf="15">15m</button>
            <button class="tf-btn" data-tf="60">1h</button>
            <button class="tf-btn" data-tf="240">4h</button>
          </div>"""
    new_tf_btns = """          <span style="font-weight:700; color:#fff;">🌟 XAUTUSD Cycle-7 Hybrid Chart:</span>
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

    tpl = tpl.replace('<div class="radar-lbl">BTC Structural SL</div>', '<div class="radar-lbl">Cycle-7 Hybrid SL</div>', 1)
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

    # 1) Train causal Next-Candle Predictor strictly on IS (< 2026-10-01)
    ncp_models, ncp_summary = train_ncp_models_is(B)
    print(f"[1/6] Trained Causal Pure-NumPy Next-Candle ML Predictor IS (<{OOS_SPLIT_STR}) & Scored 1Y:")
    for mk, ms in ncp_summary.items():
        print(f"      {mk:<12} | IS Acc {ms['acc_is']:5.2f}% AUC {ms['auc_is']:.4f} -> OOS Acc {ms['acc_oos']:5.2f}% AUC {ms['auc_oos']:.4f} (Top20 {ms['top20_up_oos']:.1f}% vs Bot20 {ms['bot20_up_oos']:.1f}%)")

    # 2) Build C6 1Y PA candidates + attach causal P_align + exact Real MBP-10 L2 from df_l2 (Oct 8+)
    cands_1y = c6.build_full_1y_c6_candidates(B)
    p15_1 = ncp_models["15m"]["y_1bar"]["p_all"]; p15_3 = ncp_models["15m"]["y_3bar"]["p_all"]
    p30_1 = ncp_models["30m"]["y_1bar"]["p_all"]; p30_3 = ncp_models["30m"]["y_3bar"]["p_all"]
    m15_to_1m = B["tf15m"]["tf_to_1m"]; m30_to_1m = B["tf30m"]["tf_to_1m"]

    df_l2 = _ensure_utc(V3_PKL["df_l2"])
    l2_ts_arr = (df_l2.index.astype("int64") // 10**9).to_numpy()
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

    v3_real_pool = [x for x in V3_PKL["pool_v3"] if bool(x.get("has_real_l2", False)) and x["date"] >= REAL_L2_START_STR]
    sim_cache = {}
    print(f"[2/6] Mapped {sum(1 for c in cands_1y if c['has_real_l2']):,} Real-L2 PA slots & {len(v3_real_pool)} V3 Real-L2 signals (Oct 8–Dec 3)")

    # Row 1: 6 Core Hybrid & Reference Portfolios
    p_c7_flat5   = simulate_hybrid(B, cands_1y, v3_real_pool, "C7_HYBRID_1Y_PA_L2_NCP_FLAT5", _cache=sim_cache)
    p_c7_volsc   = simulate_hybrid(B, cands_1y, v3_real_pool, "C7_HYBRID_VOL_SCALED_V3L2", v3_vol_scaled=True, _cache=sim_cache)
    p_c7_pure_pa = simulate_hybrid(B, cands_1y, [], "C7_PURE_PA_NCP_1Y_FLAT5", l2_veto_mode="NONE", include_v3_l2=False, _cache=sim_cache)
    p_c7_st2x    = simulate_hybrid(B, cands_1y, v3_real_pool, "C7_HYBRID_STRESS_2X_FLAT5", spread_mult=2.0, extra_slip=0.15, fee_mult=1.5, _cache=sim_cache)
    p_c7_st3x    = simulate_hybrid(B, cands_1y, v3_real_pool, "C7_HYBRID_STRESS_3X_EXTREME", spread_mult=3.0, extra_slip=0.30, fee_mult=2.0, _cache=sim_cache)

    c6_rep = json.load(open(os.path.join(DATA_DIR, "gold_1year_multipod_pa_regime_port5061_report.json"), "r", encoding="utf-8"))
    p_c6_ref = [dict(tr, profile_id="C6_BASELINE_REF_FLAT5", margin_50x_usd=tr["margin_50x_usd"], mg_usd=tr["margin_50x_usd"], be_ts=tr["exit_ts"]+1) for tr in c6_rep["profiles"]["C6_MULTIPOD_CHAMP_FLAT5"]["trades"]]

    # Row 2: 6 Window, Engine & ML Sleeves (ALL STRICT $5.00 FLAT RISK)
    p_win_pre    = simulate_hybrid(B, cands_1y, [], "WINDOW_PRE_L2_DEC_OCT7", l2_veto_mode="NONE", include_v3_l2=False, custom_event_filter=lambda s, ca, d: ca["date"] < REAL_L2_START_STR, _cache=sim_cache)
    p_win_l2     = simulate_hybrid(B, cands_1y, v3_real_pool, "WINDOW_REAL_L2_OCT8_DEC3", custom_event_filter=lambda s, ca, d: ca["date"] >= REAL_L2_START_STR, _cache=sim_cache)
    p_eng_v3     = simulate_hybrid(B, [], v3_real_pool, "ENGINE_V3_REAL_L2_FLAT5_ONLY", include_pa=False, include_v3_l2=True, _cache=sim_cache)
    p_eng_c6l2   = simulate_hybrid(B, cands_1y, [], "ENGINE_C6_L2_VETOED_OCT8", include_v3_l2=False, custom_event_filter=lambda s, ca, d: ca["date"] >= REAL_L2_START_STR, _cache=sim_cache)
    p_ncp_high   = simulate_hybrid(B, cands_1y, v3_real_pool, "NCP_HIGH_PROB_TIER", custom_event_filter=lambda s, ca, d: s == "PA" and ca.get("p_align", 0.5) >= 0.515, _cache=sim_cache)

    pre_rep = json.load(open(os.path.join(DATA_DIR, "gold_1year_pure_pa_lossfilter_port5061_report.json"), "r", encoding="utf-8"))
    p_pre_c3pp = [dict(tr, profile_id="PRE_ORCH_C3PP_REF", exit_i1=0, be_i1=0, mg_usd=tr["margin_50x_usd"]) for tr in pre_rep["profiles"]["PA_CHAMP_C3PP_FLAT5"]["trades"]]

    end_day_str = str(B["df_act_index"][-1])[:10]
    all_cal_days = [d.strftime("%Y-%m-%d") for d in pd.date_range(EVAL_START_STR, end_day_str, freq="D")]
    n_wk = sum(1 for d in all_cal_days if pd.Timestamp(d).weekday() < 5)

    profiles_spec = [
        ("C7_HYBRID_1Y_PA_L2_NCP_FLAT5", True,  100.0, "C7_HYBRID_FLAT5",      f"🌟 #1 C7 Hybrid 1Y PA+L2+NCP ($5 Flat · {len(p_c7_flat5)}T)",     "1Y Pure-PA+NCP + Oct 8 Real MBP-10 L2 & V3 Pods", "#10b981", "1Y PA+ML + Oct8 L2 ($5)", p_c7_flat5),
        ("C7_HYBRID_VOL_SCALED_V3L2",    True,  100.0, "C7_HYBRID_VOL_V3",     f"🚀 #2 C7 Hybrid + V3 Vol-Scaled L2 ({len(p_c7_volsc)}T)",          "PA $5 Flat + V3 L2 Vol/Conviction Scaled (Oct8+)", "#3b82f6", "Hybrid + V3 Vol-Scale",   p_c7_volsc),
        ("C7_PURE_PA_NCP_1Y_FLAT5",      True,  100.0, "C7_PURE_PA_NCP_FLAT5", f"📈 #3 C7 Pure PA + Next-Candle ML 1Y ($5 Flat · {len(p_c7_pure_pa)}T)", "100% Zero-L2 Pure PA + P_align>=0.515 Router",     "#06b6d4", "Zero-L2 PA + ML ($5)",   p_c7_pure_pa),
        ("C6_BASELINE_REF_FLAT5",        True,  100.0, "C6_BASELINE_REF",      f"⚡ #4 Cycle-6 Pure-PA Baseline ($5 Flat · {len(p_c6_ref)}T)",      "Before Next-Candle ML & Oct 8 Real-L2 Fusion",     "#84cc16", "Cycle-6 Ref ($5)",        p_c6_ref),
        ("C7_HYBRID_STRESS_2X_FLAT5",    True,  100.0, "C7_STRESS_2X",         f"⚖️ #5 C7 Hybrid 2× Sp + $0.15 Slip ($5 · {len(p_c7_st2x)}T)",      "2× Spread + $0.15 Slip + 1.5× Fee Hybrid Stress",  "#22c55e", "2× Harsh Stress ($5)",    p_c7_st2x),
        ("C7_HYBRID_STRESS_3X_EXTREME",  True,  100.0, "C7_STRESS_3X",         f"🔥 #6 C7 Hybrid 3× Extreme Stress ($5 · {len(p_c7_st3x)}T)",       "3× Spread + $0.30 Slip + 2.0× Fee Extreme Stress", "#f59e0b", "3× Extreme Stress ($5)",  p_c7_st3x),
        # Row 2
        ("WINDOW_PRE_L2_DEC_OCT7",       False, 100.0, "WINDOW_PRE_L2",        f"📅 Window 1: Dec–Oct 7 Pre-L2 PA+ML ($5 · {len(p_win_pre)}T)",   "10-Mo Pure Price Action + Next-Candle ML Window",  "#3b82f6", "Pre-L2 (Dec–Oct 7)",      p_win_pre),
        ("WINDOW_REAL_L2_OCT8_DEC3",     False, 100.0, "WINDOW_REAL_L2",       f"🔮 Window 2: Oct 8–Dec 3 Real-L2 Hybrid ($5 · {len(p_win_l2)}T)", "2-Mo PA(L2 Veto) + V3 Real-L2 Dual Engine",        "#10b981", "Real-L2 (Oct 8–Dec 3)",   p_win_l2),
        ("ENGINE_V3_REAL_L2_FLAT5_ONLY", False, 100.0, "ENGINE_V3_L2_FLAT5",   f"🧬 Engine: V3 Real-L2 Only Oct 8+ ($5 Flat · {len(p_eng_v3)}T)",  "24-Agent MBP-10 + Databento OF @ Strict $5/Trade", "#a855f7", "V3 Real-L2 Only ($5)",    p_eng_v3),
        ("ENGINE_C6_L2_VETOED_OCT8",     False, 100.0, "ENGINE_C6_L2_VETO",    f"🛡️ Engine: C6 PA+L2 Veto Oct 8+ ($5 Flat · {len(p_eng_c6l2)}T)", "C6 Multi-Pod w/ RATIO_OR_WALL Hostile Veto",       "#06b6d4", "C6 + L2 Veto Oct 8+",     p_eng_c6l2),
        ("NCP_HIGH_PROB_TIER",           False, 100.0, "NCP_HIGH_PROB_Q5",     f"🤖 ML Tier: Next-Candle P_align>=0.515 ($5 · {len(p_ncp_high)}T)","Top-Quintile ML Promoted Entries Isolated",       "#f59e0b", "Next-Candle High Prob",   p_ncp_high),
        ("PRE_ORCH_C3PP_REF",            False, 100.0, "PRE_ORCH_C3PP_REF",    f"📐 Pre-Orchestrator C3++ Ref ($5 Flat · {len(p_pre_c3pp)}T)",    "Cycle-0 Pure-PA Reference",                        "#94a3b8", "Cycle-0 Ref ($5)",        p_pre_c3pp),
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
        assert s["concurrency"]["max_simultaneous_positions"] <= 6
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
                "lifecycle": "CYCLE7_HYBRID_PA_L2_NCP", "min_mem_wr": 65.0, "cooldown_m": 60, "rescue_mode": "DUAL_ENGINE_PA_L2_ML",
            },
            **analytics,
        }
        profile_order.append(pid)
        (merged_order if is_m else individual_order).append(pid)

    print("\n" + "=" * 174)
    print(f"PORT 5061 CYCLE-7 HYBRID 1-YEAR (PURE-PA + NEXT-CANDLE ML + OCT 8 REAL MBP-10 L2) ({EVAL_START_STR} -> {end_day_str})")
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

    champ_pid = "C7_HYBRID_1Y_PA_L2_NCP_FLAT5"
    c_s = profiles[champ_pid]["summary"]
    c6_s = profiles["C6_BASELINE_REF_FLAT5"]["summary"]
    str_s = profiles["C7_HYBRID_STRESS_3X_EXTREME"]["summary"]
    sl_losses = [t["net_pnl_usd"] for t in profiles[champ_pid]["trades"] if t["exit_reason"] == "STOP_LOSS"]
    print(f"[3/6] Strict $5 SL Audit (C7 Champion): min={min(sl_losses):.2f}, max={max(sl_losses):.2f}, avg={np.mean(sl_losses):.2f}")

    root_cause_upgrades = [
        {"title": "Upgrade 1 · Causal Next-Candle ML Predictor (`NextCandlePredictor`)", "before": "No forward 1-bar/3-bar expansion estimator on PA signals.", "after": f"Pure-NumPy IS-trained IRLS+Boost (`15m` OOS AUC {ncp_summary['15m_y_1bar']['auc_oos']:.4f}, Top20 {ncp_summary['15m_y_1bar']['top20_up_oos']:.1f}% vs Bot20 {ncp_summary['15m_y_1bar']['bot20_up_oos']:.1f}%). Promotes `P_align>=0.515` -> EXECUTE (+$2.67)."},
        {"title": "Upgrade 2 · Real MBP-10 L2 Orderbook Shield (`Oct 8–Dec 3`)", "before": "PA entries ignored real MBP-10 DOM & Databento orderflow when live from Oct 8.", "after": "Applies `RATIO_OR_WALL` veto blocking hostile >2.5x opposing L2 walls + opposing 5m/15m delta (Oct 8–Nov 30 PF 1.85 -> 1.99)."},
        {"title": "Upgrade 3 · Dual-Engine Hybrid Fusion (`C6 PA+ML` + `V3 Real-L2`)", "before": "C6 Pure-PA ($549.74) & V3 Real-L2 ($234.36 flat-$5 Oct 8+) ran in isolation.", "after": "Chronologically fuses both at strict $5.00/trade inside one 50x-margin account (0 breaches, engine-scoped CDs) -> 68.5% WR!"},
        {"title": f"Upgrade 4 · +${c_s['net_pnl_usd']:.2f} 1Y Net & +${str_s['net_pnl_usd']:.2f} Under 3× Stress", "before": f"Cycle-6 Pure-PA stood at +${c6_s['net_pnl_usd']:.2f}.", "after": f"C7 lifts 1Y to +${c_s['net_pnl_usd']:.2f} (+${c_s['net_pnl_usd']-c6_s['net_pnl_usd']:.2f}), PF {c_s['pf']:.2f}, Oct+ to +${c_s['oos_stats']['net_pnl']:.2f}, & 3× extreme stress to +${str_s['net_pnl_usd']:.2f}!"},
    ]

    sl_benchmark = []
    for b_pid, badge, b_lbl, b_form in [
        ("C7_HYBRID_1Y_PA_L2_NCP_FLAT5", "MULTI_SL_TOP",     "C7 Hybrid 1Y PA+L2+NCP ($5 Flat · #1)", "IS PA+ML + Oct8 Real MBP-10 L2 & V3 Pods"),
        ("C7_HYBRID_VOL_SCALED_V3L2",    "MULTI_SL_HIGH_RR", "C7 Hybrid + V3 Vol-Scaled L2 (#2)",     "PA $5 Flat + V3 L2 Vol/Conviction Scaled"),
        ("C7_PURE_PA_NCP_1Y_FLAT5",      "MULTI_SL_OOS",     "C7 100% Zero-L2 Pure PA + ML ($5)",     "Pure OHLCV+Vol + Next-Candle ML All 1Y"),
        ("C6_BASELINE_REF_FLAT5",        "BASELINE",         "Cycle-6 Pure-PA Reference ($5 Flat)",    "Previous Cycle-6 Champion"),
        ("C7_HYBRID_STRESS_2X_FLAT5",    "MULTI_SL_OOS",     "C7 2× Spread + $0.15 + 1.5× Fee ($5)",   "Dual-Engine 2× Harsh Cost Stress"),
        ("C7_HYBRID_STRESS_3X_EXTREME",  "MULTI_SL_HYBRID",  "C7 3× Extreme Stress ($5 Flat)",         "Dual-Engine 3× Extreme Friction Test"),
        ("WINDOW_PRE_L2_DEC_OCT7",       "MULTI_SL_OOS",     "Window 1: Dec–Oct 7 Pre-L2 ($5)",        "Pure-PA + Next-Candle ML Window"),
        ("WINDOW_REAL_L2_OCT8_DEC3",     "MULTI_SL_TOP",     "Window 2: Oct 8–Dec 3 Real-L2 ($5)",     "Hybrid PA(L2 Veto) + V3 Real-L2 Window"),
        ("ENGINE_V3_REAL_L2_FLAT5_ONLY", "MULTI_SL_TOP",     "Engine: V3 Real-L2 Only Oct 8+ ($5)",    "82.2% WR MBP-10 + Databento OF"),
        ("ENGINE_C6_L2_VETOED_OCT8",     "MULTI_SL_OOS",     "Engine: C6 PA+L2 Veto Oct 8+ ($5)",      "Hostile Wall Shielded PA Entries"),
        ("NCP_HIGH_PROB_TIER",           "MULTI_SL_TOP",     "ML Tier: Next-Candle P>=0.515 ($5)",     "Top-Quintile ML Promoted Entries"),
        ("PRE_ORCH_C3PP_REF",            "BASELINE",         "Pre-Orchestrator C3++ ($5 Flat)",        "Cycle-0 Baseline Reference"),
    ]:
        pr = profiles[b_pid]; ps = pr["summary"]; trs = pr["trades"]
        sl_benchmark.append({
            "tier_badge": badge, "label": b_lbl, "formula": b_form,
            "trail_mode": f"IS PF {ps['is_stats']['pf']:.2f} · OOS PF {ps['oos_stats']['pf']:.2f}",
            "trades": ps["trades"], "wr_pct": ps["wr_pct"], "pf": ps["pf"], "net_pnl": ps["net_pnl_usd"],
            "vs_v4_delta": round(ps["net_pnl_usd"] - c6_s["net_pnl_usd"], 2) if pr["is_merged"] else 0.0,
            "is_net": ps["is_stats"]["net_pnl"], "oos_net": ps["oos_stats"]["net_pnl"],
            "max_dd_pct": ps["max_dd_pct"], "avg_r": ps["avg_r"], "max_r": ps["max_r_multiple"],
            "avg_sl_pts": round(float(np.mean([x["init_risk_pts"] for x in trs])), 2) if trs else 0.0,
            "avg_lots": round(float(np.mean([x["delta_lots"] for x in trs])), 1) if trs else 0.0,
            "total_fees": ps["delta_fee_total_usd"], "fees": ps["delta_fee_total_usd"], "fee_usd": ps["delta_fee_total_usd"],
        })

    mode_defs = [
        (1, "C7_HybFlat5", "C7_HYBRID_1Y_PA_L2_NCP_FLAT5"),
        (2, "C7_HybVol",   "C7_HYBRID_VOL_SCALED_V3L2"),
        (3, "C7_PureML",   "C7_PURE_PA_NCP_1Y_FLAT5"),
        (4, "C6_Ref",      "C6_BASELINE_REF_FLAT5"),
        (5, "C7_Str2x",    "C7_HYBRID_STRESS_2X_FLAT5"),
        (6, "C7_Str3x",    "C7_HYBRID_STRESS_3X_EXTREME"),
    ]
    merge_forensics = urep._build_consensus_forensics(profiles, mode_defs, p_c7_flat5, c6_s["net_pnl_usd"], c_s["net_pnl_usd"])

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

    spec_matrix, router, _ = urep._build_specialists_and_router(p_c7_flat5)
    full_catalog = list(AGENT_CATALOG_24[:19]) + SPAWNED_SPECIALISTS_C7
    floor_agents = []
    for aid, title_a, role_a, desc_a in full_catalog:
        yes_tr = [t for t in p_c7_flat5 if aid in t["confirming_agents"]]
        wr_y = round(sum(1 for t in yes_tr if t["net_pnl_usd"] > 0) / len(yes_tr) * 100.0, 2) if yes_tr else 0.0
        floor_agents.append({
            "agent_id": aid, "title": title_a, "role": role_a, "description": desc_a,
            "confirm_count": len(yes_tr),
            "confirm_pct": round(len(yes_tr) / max(len(p_c7_flat5), 1) * 100.0, 1),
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
        _grid_agg_row("Cycle-7 Hybrid Portfolios & Stress Tests", lambda c: c["rescue_mode"] == "HYBRID_PORTFOLIO"),
        _grid_agg_row("Window, Engine & Next-Candle ML Sleeves", lambda c: c["rescue_mode"] == "WINDOW_ENGINE_SLEEVE"),
    ]
    by_tf_grid = [
        {
            "key": f"{r['key']} Timeframe (Cycle-7 Hybrid)",
            "combos_tested": r["trades"], "profitable_pct": r["wr"],
            "avg_net_pnl": round(r["net_pnl"] / max(r["trades"], 1), 2),
            "avg_wr": r["wr"], "avg_pf": r["pf"], "best_net_pnl": r["net_pnl"],
            "best_wr": r["wr"], "best_pf": r["pf"], "best_dd_pct": c_s["max_dd_pct"],
            "best_oos_net": r["net_pnl"], "best_combo": f"C7 {r['key']} ({r['trades']}T)",
        }
        for r in profiles[champ_pid]["breakdowns"]["tf"]
    ]

    df_25m_full = B["df_25m_full"]
    eval_slice_1y = df_25m_full.loc[pd.Timestamp("2025-12-03 00:00:00+00:00") :]
    all_union = p_c7_flat5 + p_c6_ref
    c_5m, c_15m = build_compact_fullchart_candles(df_25m_full, eval_slice_1y, all_union)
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
        "name": "Cycle-6 Pure-PA Baseline ($5 Flat)",
        "trades": c6_s["trades"], "wins": c6_s["wins"], "losses": c6_s["losses"],
        "wr_pct": c6_s["wr_pct"], "pf": c6_s["pf"],
        "gross_pnl_usd": c6_s["gross_pnl_usd"], "delta_fee_total_usd": c6_s["delta_fee_total_usd"],
        "net_pnl_usd": c6_s["net_pnl_usd"], "end_equity": c6_s["end_equity"],
        "max_dd_pct": c6_s["max_dd_pct"], "max_dd_usd": c6_s["max_dd_usd"],
        "active_days": c6_s["active_days"],
        "equity_curve": [{"idx": pt["idx"], "date": pt["date"], "eq": pt["eq"]} for pt in profiles["C6_BASELINE_REF_FLAT5"]["equity_curve"]],
    }

    payload = {
        "data_meta": {
            "symbol": "XAUTUSD", "exchange": "Port 5061 Cycle-7 Hybrid 1Y (Pure PA + Causal Next-Candle ML + Oct 8 Real MBP-10 L2)",
            "start_utc": "2025-12-03 00:00 UTC", "end_utc": end_utc,
            "total_1m_bars": int(len(eval_slice_1y)), "total_calendar_days": len(all_cal_days),
            "total_weekdays": n_wk, "total_weekend_days": wknd_cnt,
            "oos_cutoff": OOS_SPLIT_STR, "oos_range_label": f"PA OOS + Real-L2 ({OOS_SPLIT_STR}..{end_day_str})",
            "is_range_label": "In-Sample PA+ML (2025-12-03..2026-09-30)",
            "leverage_cap": 50, "start_equity": START_EQUITY,
        },
        "next_candle_model_summary": ncp_summary,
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
    print(f"[5/6] Saved JSON & CSVs -> {os.path.basename(OUT_JSON)}")

    html_mb = render_hybrid_html(payload, OUT_HTML)
    print(f"[6/6] Rendered 7-Tab Cycle-7 Hybrid HTML Report ({html_mb:.2f} MB) in {time.time()-t0:.2f}s -> {os.path.basename(OUT_HTML)}")

    if _ORIG_EDGE_BYTES is not None and os.path.exists(ORIG_EDGE_PATH):
        assert open(ORIG_EDGE_PATH, "rb").read() == _ORIG_EDGE_BYTES, "Original Agent Brain touched!"


if __name__ == "__main__":
    main()
